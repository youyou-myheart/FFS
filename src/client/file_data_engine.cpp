#include "client/file_data_engine.hpp"

#include "data/extent_map.hpp"

#include <algorithm>
#include <cstring>
#include <vector>

namespace ffsys::data {

FileDataEngine::FileDataEngine(meta::MetaEngine& meta,
                               backend::IChunkEngine& chunks,
                               IBufferPool& pool,
                               FileDataOptions opts)
    : meta_(meta), chunks_(chunks), pool_(pool), opts_(opts) {}

Result<Extent> FileDataEngine::WriteSlotToNewChunk(Ino ino,
                                                   std::uint64_t file_offset,
                                                   std::span<const std::byte> payload,
                                                   SpaceTier tier) {
    if (payload.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "cannot write empty chunk payload");
    }

    Status last_err = Status::Error(ErrorCode::kIoError, "chunk write failed");
    for (int attempt = 0; attempt <= opts_.max_chunk_roll_retries; ++attempt) {
        const std::uint64_t seq = op_seq_.fetch_add(1, std::memory_order_relaxed);
        const std::string blob_name =
            "ffs-ino-" + std::to_string(ino) + "-" + std::to_string(seq);
        const std::string req_id = "ffs-alloc-" + std::to_string(seq);

        auto alloc = chunks_.AllocateChunksAsync(tier, blob_name, 1, req_id).get();
        if (!alloc) {
            last_err = alloc.status();
            continue;
        }
        if (alloc.value().empty()) {
            last_err = Status::Error(ErrorCode::kIoError, "backend allocated 0 chunks");
            continue;
        }
        const auto& ch = alloc.value()[0];
        if (auto st = chunks_.CreateChunkAsync(ch).get(); !st) {
            last_err = st;
            continue;
        }

        // Stream payload in <= max_rpc_bytes (8 MiB) zero-copy aligned chunks.
        bool append_ok = true;
        std::uint64_t chunk_off = 0;
        while (chunk_off < payload.size()) {
            const std::size_t take = std::min<std::size_t>(
                opts_.max_rpc_bytes, payload.size() - static_cast<std::size_t>(chunk_off));
            BufferHandle buf = pool_.Allocate(take);
            std::memcpy(buf.data(), payload.data() + chunk_off, take);
            auto app = chunks_.AppendAsync(ch.chunk_id, chunk_off, buf).get();
            if (!app) {
                last_err = app.status();
                append_ok = false;
                break;
            }
            chunk_off += take;
        }
        if (!append_ok) {
            // Fail-Fast Chunk Rolling: abandon broken chunk and roll to a fresh chunk.
            (void)chunks_.DeleteBlob(ch.blob_seq_id);
            continue;
        }

        ChunkState final_state = ChunkState::kOpen;
        if (opts_.freeze_on_commit) {
            auto frz = chunks_.FreezeChunkAsync(ch.chunk_id, payload.size()).get();
            if (!frz) {
                last_err = frz.status();
                (void)chunks_.DeleteBlob(ch.blob_seq_id);
                continue;
            }
            final_state = ChunkState::kFrozen;
        } else {
            auto synced = chunks_.SyncChunkAsync(ch.chunk_id, payload.size()).get();
            if (!synced) {
                last_err = synced.status();
                (void)chunks_.DeleteBlob(ch.blob_seq_id);
                continue;
            }
        }

        return Extent{
            .file_offset = file_offset,
            .length = payload.size(),
            .commit_gen = 0,
            .chunk_id = ch.chunk_id,
            .chunk_offset = 0,
            .blob_seq_id = ch.blob_seq_id,
            .space_id = ch.space_id,
            .state = final_state,
            .crc32c = 0,
            .packed = false,
            .is_hole = false,
            .logical_chunk_idx = file_offset / kLogicalChunkSize,
        };
    }
    return last_err;
}

Result<std::size_t> FileDataEngine::Write(Ino ino,
                                          std::uint64_t offset,
                                          std::span<const std::byte> data,
                                          WriteOptions wopts) {
    if (data.empty()) {
        return std::size_t{0};
    }
    auto attr_res = meta_.GetAttr(ino);
    if (!attr_res) return attr_res.status();
    const InodeAttr& attr = attr_res.value();
    if (attr.type != FileType::kRegular) {
        return Status::Error(ErrorCode::kIsDirectory, "cannot write to non-regular file");
    }

    const std::uint64_t end_off = offset + data.size();
    const std::uint64_t new_size = std::max(attr.size, end_off);

    // State 1: Whole-file Inline fast path (never mixed with Chunk storage).
    if (wopts.detached_commit_gen == 0 &&
        attr.layout_type == LayoutType::kInline &&
        PflLayoutEngine::ShouldUseWholeFileInline(new_size, opts_.inline_max_bytes)) {
        auto existing = meta_.GetInline(ino);
        if (!existing) return existing.status();
        std::string buf = std::move(existing.value());
        if (buf.size() < new_size) {
            buf.resize(static_cast<std::size_t>(new_size), '\0');
        }
        std::memcpy(buf.data() + offset, data.data(), data.size());
        if (auto st = meta_.PutInline(ino, buf); !st) return st;
        return data.size();
    }

    // Promotion path: existing inline file outgrew inline_max_bytes -> promote whole file
    // out to Chunk storage and atomically delete ino:<ino>/inline!
    if (attr.layout_type == LayoutType::kInline && attr.size > 0) {
        auto existing = meta_.GetInline(ino);
        if (!existing) return existing.status();
        const std::string& old_bytes = existing.value();
        if (!old_bytes.empty()) {
            // Merge old inline bytes with new write if contiguous/overlapping inside slot 0,
            // otherwise write old inline data into slot 0 first and promote.
            if (end_off <= kLogicalChunkSize) {
                std::vector<std::byte> merged(static_cast<std::size_t>(new_size), std::byte{0});
                std::memcpy(merged.data(), old_bytes.data(), old_bytes.size());
                std::memcpy(merged.data() + offset, data.data(), data.size());
                auto ext_res = WriteSlotToNewChunk(ino, 0, merged, wopts.tier);
                if (!ext_res) return ext_res.status();
                auto prom = meta_.PromoteInlineToExtent(ino, std::move(ext_res.value()), new_size);
                if (!prom) return prom.status();
                return data.size();
            } else {
                std::span<const std::byte> old_span(
                    reinterpret_cast<const std::byte*>(old_bytes.data()), old_bytes.size());
                auto old_ext = WriteSlotToNewChunk(ino, 0, old_span, wopts.tier);
                if (!old_ext) return old_ext.status();
                auto prom = meta_.PromoteInlineToExtent(ino, std::move(old_ext.value()), attr.size);
                if (!prom) return prom.status();
            }
        }
    }

    // State 2: Fixed 64 MiB logical chunk slots. Split write along slot boundaries.
    std::vector<Extent> committed_extents;
    std::uint64_t cur_off = offset;
    std::size_t data_pos = 0;
    while (data_pos < data.size()) {
        const std::uint64_t slot_idx = cur_off / kLogicalChunkSize;
        const std::uint64_t slot_end = (slot_idx + 1) * kLogicalChunkSize;
        const std::size_t take = static_cast<std::size_t>(
            std::min<std::uint64_t>(data.size() - data_pos, slot_end - cur_off));

        auto ext_res = WriteSlotToNewChunk(ino, cur_off, data.subspan(data_pos, take), wopts.tier);
        if (!ext_res) return ext_res.status();
        committed_extents.push_back(std::move(ext_res.value()));
        cur_off += take;
        data_pos += take;
    }

    if (wopts.detached_commit_gen != 0) {
        // N-to-1 parallel checkpoint mode: write each slot extent without contending on attr CAS.
        Gen g = wopts.detached_commit_gen;
        for (auto& ext : committed_extents) {
            if (auto st = meta_.CommitExtentDetached(ino, std::move(ext), g++); !st) {
                return st;
            }
        }
        return data.size();
    }

    auto batch = meta_.CommitExtentsBatch(ino, std::move(committed_extents), new_size);
    if (!batch) return batch.status();
    return data.size();
}

Result<std::size_t> FileDataEngine::WriteString(Ino ino,
                                                std::uint64_t offset,
                                                std::string_view data,
                                                WriteOptions wopts) {
    return Write(ino, offset,
                 std::span<const std::byte>(reinterpret_cast<const std::byte*>(data.data()), data.size()),
                 wopts);
}

Result<BufferHandle> FileDataEngine::Read(Ino ino, std::uint64_t offset, std::size_t length) {
    auto attr_res = meta_.GetAttr(ino);
    if (!attr_res) return attr_res.status();
    const InodeAttr& attr = attr_res.value();
    if (attr.type != FileType::kRegular) {
        return Status::Error(ErrorCode::kIsDirectory, "cannot read non-regular file");
    }
    if (length == 0 || offset >= attr.size) {
        return BufferHandle{};
    }
    const std::size_t actual_len = static_cast<std::size_t>(
        std::min<std::uint64_t>(length, attr.size - offset));

    BufferHandle out = pool_.Allocate(actual_len);
    std::memset(out.data(), 0, actual_len);

    if (attr.layout_type == LayoutType::kInline) {
        auto inl = meta_.GetInline(ino);
        if (!inl) return inl.status();
        const std::string& bytes = inl.value();
        if (offset < bytes.size()) {
            const std::size_t copy_len =
                std::min<std::size_t>(actual_len, bytes.size() - static_cast<std::size_t>(offset));
            std::memcpy(out.data(), bytes.data() + offset, copy_len);
        }
        return out;
    }

    auto exts = meta_.ListExtentsInRange(ino, offset, actual_len);
    if (!exts) return exts.status();
    const auto segs = ExtentMap::ResolveRead(exts.value(), offset, actual_len, attr.size);

    // Launch concurrent async chunk reads across all non-hole segments.
    struct PendingRead {
        std::size_t dst_offset = 0;
        std::size_t len = 0;
        AsyncTask<Result<backend::ChunkReadResult>> task;
    };
    std::vector<PendingRead> pending;
    for (const auto& seg : segs) {
        if (seg.is_hole) continue;  // Output buffer is already zero-initialized.
        std::uint64_t sub_off = 0;
        while (sub_off < seg.length) {
            const std::size_t take = static_cast<std::size_t>(
                std::min<std::uint64_t>(opts_.max_rpc_bytes, seg.length - sub_off));
            const std::size_t dst_pos = static_cast<std::size_t>((seg.file_offset - offset) + sub_off);
            pending.push_back(PendingRead{
                .dst_offset = dst_pos,
                .len = take,
                .task = chunks_.ReadChunkAsync(seg.chunk_id, seg.chunk_offset + sub_off, take, pool_),
            });
            sub_off += take;
        }
    }

    for (auto& pr : pending) {
        auto res = pr.task.get();
        if (!res) return res.status();
        if (res.value().data.size() != pr.len) {
            return Status::Error(ErrorCode::kIoError, "short chunk read");
        }
        std::memcpy(out.data() + pr.dst_offset, res.value().data.data(), pr.len);
    }
    return out;
}

Result<std::string> FileDataEngine::ReadString(Ino ino, std::uint64_t offset, std::size_t length) {
    auto buf = Read(ino, offset, length);
    if (!buf) return buf.status();
    if (buf.value().empty()) return std::string{};
    return std::string(reinterpret_cast<const char*>(buf.value().data()), buf.value().size());
}

Status FileDataEngine::FlushBarrier(Ino ino, std::uint64_t min_file_size) {
    return meta_.AdvanceFileSize(ino, min_file_size);
}

}  // namespace ffsys::data
