#include "client/file_data_engine.hpp"

#include "data/extent_map.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <unistd.h>
#include <vector>

namespace ffsys::data {

FileWriteSession::FileWriteSession(FileDataEngine& engine,
                                   Ino ino,
                                   std::string session_id,
                                   WriteSessionOptions opts)
    : engine_(engine),
      ino_(ino),
      session_id_(std::move(session_id)),
      opts_(opts) {
    if (opts_.preallocate_chunks == 0) {
        opts_.preallocate_chunks = std::max<std::uint32_t>(1U, engine_.opts_.default_preallocate_chunks);
    }
    if (opts_.refill_chunks == 0) {
        opts_.refill_chunks = std::max<std::uint32_t>(1U, engine_.opts_.default_refill_chunks);
    }
}

FileWriteSession::~FileWriteSession() {
    if (!closed_) {
        (void)Close();
    }
}

std::uint64_t FileWriteSession::blob_seq_id() const noexcept {
    for (const auto& lane : lanes_) {
        if (lane.blob_seq_id != 0) return lane.blob_seq_id;
    }
    return 0;
}

std::vector<std::uint64_t> FileWriteSession::blob_seq_ids() const {
    std::vector<std::uint64_t> ids;
    for (const auto& lane : lanes_) {
        if (lane.blob_seq_id != 0) ids.push_back(lane.blob_seq_id);
    }
    return ids;
}

std::uint64_t FileWriteSession::allocated_chunks() const noexcept {
    std::uint64_t total = 0;
    for (const auto& lane : lanes_) {
        total += lane.allocated_chunks;
    }
    return total;
}

bool FileWriteSession::HasPendingWrites() const noexcept {
    if (!pending_extents_.empty() || !inflight_writes_.empty()) return true;
    for (const auto& lane : lanes_) {
        if (lane.write_buf_len > 0) return true;
    }
    return false;
}

void FileWriteSession::RecordPendingExtent(Extent ext) {
    if (!pending_extents_.empty()) {
        auto& prev = pending_extents_.back();
        if (!prev.is_hole && !ext.is_hole && prev.chunk_id == ext.chunk_id &&
            prev.logical_chunk_idx == ext.logical_chunk_idx &&
            prev.file_offset + prev.length == ext.file_offset &&
            prev.chunk_offset + prev.length == ext.chunk_offset) {
            prev.length += ext.length;
            prev.state = ext.state;
            return;
        }
    }
    pending_extents_.push_back(std::move(ext));
}

Status FileWriteSession::ReapOneInflight() {
    if (inflight_writes_.empty()) return Status::Ok();
    auto task = std::move(inflight_writes_.front());
    inflight_writes_.pop_front();
    auto res = task.get();
    if (!res) return res.status();
    RecordPendingExtent(std::move(res.value()));
    return Status::Ok();
}

Status FileWriteSession::ReapAllInflight() {
    Status first_err = Status::Ok();
    while (!inflight_writes_.empty()) {
        Status st = ReapOneInflight();
        if (!st && first_err.ok()) first_err = st;
    }
    return first_err;
}

Result<Extent> FileWriteSession::WriteOwnedBufferToChunk(const backend::AllocatedChunk& ch,
                                                         std::uint64_t file_offset,
                                                         BufferHandle buf,
                                                         std::size_t len) {
    // Runs on an AsyncExecutor worker thread: call synchronous IChunkEngine methods directly
    // to avoid nested AsyncExecutor::Default() thread-pool starvation deadlocks!
    if (auto st = engine_.chunks_.CreateChunk(ch); !st) {
        return st;
    }
    if (len <= engine_.opts_.max_rpc_bytes && buf.size() == len) {
        // True zero-copy fast path: pass aligned BufferHandle straight into Append
        // (backed by butil::IOBuf::append_user_data on FStore).
        auto app = engine_.chunks_.Append(ch.chunk_id, 0, buf);
        if (!app) return app.status();
    } else {
        std::uint64_t written = 0;
        while (written < len) {
            const std::size_t take = std::min<std::size_t>(
                engine_.opts_.max_rpc_bytes, len - static_cast<std::size_t>(written));
            BufferHandle slice = engine_.pool_.Allocate(take);
            std::memcpy(slice.data(), buf.data() + written, take);
            auto app = engine_.chunks_.Append(ch.chunk_id, written, slice);
            if (!app) return app.status();
            written += take;
        }
    }

    ChunkState final_state = ChunkState::kOpen;
    if (engine_.opts_.freeze_on_commit) {
        auto frz = engine_.chunks_.FreezeChunk(ch.chunk_id, len);
        if (!frz) return frz.status();
        final_state = ChunkState::kFrozen;
    } else {
        auto synced = engine_.chunks_.SyncChunk(ch.chunk_id, len);
        if (!synced) return synced.status();
    }

    return Extent{
        .file_offset = file_offset,
        .length = len,
        .commit_gen = 0,
        .chunk_id = ch.chunk_id,
        .chunk_offset = 0,
        .blob_seq_id = ch.blob_seq_id,
        .space_id = ch.space_id,
        .state = final_state,
        .crc32c = 0,
        .packed = false,
        .is_hole = false,
        .logical_chunk_idx = file_offset / effective_stripe_size_,
    };
}

Status FileWriteSession::SubmitAsyncChunkBuffer(BlobLane& lane,
                                                std::uint64_t file_offset,
                                                BufferHandle buf,
                                                std::size_t len) {
    // Reap oldest in-flight write if pipeline is full.
    const std::size_t max_in = std::max<std::uint32_t>(1U, opts_.max_inflight_writes);
    while (inflight_writes_.size() >= max_in) {
        if (auto st = ReapOneInflight(); !st) return st;
    }
    // Reuse this lane's existing Segment Blob: allocate a fresh chunk from the same Blob!
    auto ch_res = TakeNextChunk(lane);
    if (!ch_res) return ch_res.status();
    backend::AllocatedChunk ch = std::move(ch_res.value());
    inflight_writes_.push_back(AsyncExecutor::Default().Submit(
        [this, ch = std::move(ch), file_offset, buf = std::move(buf), len]() mutable {
            return WriteOwnedBufferToChunk(ch, file_offset, std::move(buf), len);
        }));
    return Status::Ok();
}

Status FileWriteSession::DrainLaneBuffer(BlobLane& lane) {
    if (lane.write_buf_len == 0) return Status::Ok();
    BufferHandle buf = std::move(lane.write_buf);
    const std::size_t len = lane.write_buf_len;
    const std::uint64_t off = lane.write_buf_file_offset;
    lane.write_buf_len = 0;
    lane.write_buf_file_offset = 0;

    // When async multi-inflight pipelining is enabled AND we have a full/large buffer
    // (or non-packed mode), dispatch straight to background Chunk pipeline across FServers!
    if (opts_.max_inflight_writes > 1 &&
        (!opts_.pack_writes_in_open_chunk || len >= opts_.write_buffer_bytes)) {
        return SubmitAsyncChunkBuffer(lane, off, std::move(buf), len);
    }

    auto ext_res = WriteSlotPayload(off, std::span<const std::byte>(buf.data(), len));
    if (!ext_res) return ext_res.status();
    RecordPendingExtent(std::move(ext_res.value()));
    return Status::Ok();
}

Status FileWriteSession::CommitPendingExtents() {
    if (pending_extents_.empty()) return Status::Ok();
    std::vector<Extent> batch;
    batch.swap(pending_extents_);
    const std::uint64_t min_size = pending_max_size_;
    if (pending_detached_gen_ != 0) {
        // Lock-free N-to-1 HPC path: commit each extent without CAS on InodeAttr!
        for (auto& ext : batch) {
            if (auto st = engine_.meta_.CommitExtentDetached(
                    ino_, std::move(ext), pending_detached_gen_++, effective_stripe_size_);
                !st) {
                return st;
            }
        }
        return Status::Ok();
    }
    auto res = engine_.meta_.CommitExtentsBatch(ino_, std::move(batch), min_size);
    if (!res) return res.status();
    if (cached_attr_.has_value()) {
        cached_attr_->layout_type = LayoutType::kExtentTree;
        if (min_size > cached_attr_->size) cached_attr_->size = min_size;
    }
    return Status::Ok();
}

void FileWriteSession::EnsureLanesInitialized(const InodeAttr& attr) {
    if (!lanes_.empty()) return;
    const std::uint32_t raw_count = (opts_.stripe_count > 0) ? opts_.stripe_count : attr.stripe_count;
    effective_stripe_count_ =
        (raw_count >= 1U && raw_count <= kMaxStripeCount) ? raw_count : 1U;
    const std::uint64_t raw_size = (opts_.stripe_size > 0) ? opts_.stripe_size : attr.stripe_size;
    effective_stripe_size_ =
        (raw_size >= kMinStripeSize && raw_size <= kMaxStripeSize) ? raw_size : kLogicalChunkSize;
    lanes_.resize(effective_stripe_count_);
    for (std::uint32_t i = 0; i < effective_stripe_count_; ++i) {
        lanes_[i].lane_idx = i;
    }
}

std::uint32_t FileWriteSession::LaneIndexForOffset(std::uint64_t file_offset) const noexcept {
    if (lanes_.size() <= 1) return 0;
    const std::uint64_t slot = file_offset / effective_stripe_size_;
    return static_cast<std::uint32_t>(slot % lanes_.size());
}

Status FileWriteSession::EnsureLaneSegmentCreated(BlobLane& lane) {
    if (lane.blob_seq_id != 0) return Status::Ok();

    const std::uint64_t seq = engine_.NextOpSeq();
    lane.blob_name = "ffs-ino-" + std::to_string(ino_) + "-" + session_id_ + "-L" +
                     std::to_string(lane.lane_idx) + "-" + engine_.InstanceId() + "-" +
                     std::to_string(seq);
    const std::string req_id = "ffs-create-seg-" + engine_.InstanceId() + "-" + std::to_string(seq);

    // Step 1: Persist crash-recovery intent BEFORE calling FStore CreateBlob so any crash
    // between CreateBlob and RegisterSegment can be deterministically reclaimed by GC.
    SegmentIntent intent{
        .blob_name = lane.blob_name,
        .tier = opts_.tier,
        .owner_session_id = session_id_,
        .lease_id = opts_.lease_id,
    };
    if (auto st = engine_.meta_.RecordSegmentIntent(ino_, intent); !st) {
        lane.blob_name.clear();
        return st;
    }

    // Step 2: Create single-writer FStore Segment Blob with initial preallocated chunks
    // and target chunk_size (effective_stripe_size_).
    auto created = engine_.chunks_
                       .CreateBlobAsync(opts_.tier, lane.blob_name, opts_.preallocate_chunks,
                                        req_id, effective_stripe_size_)
                       .get();
    if (!created) {
        (void)engine_.meta_.ClearSegmentIntent(ino_, lane.blob_name);
        lane.blob_name.clear();
        return created.status();
    }

    lane.blob_seq_id = created.value().blob_seq_id;
    lane.space_id = created.value().space_id;
    lane.allocated_chunks = created.value().chunks.size();
    for (auto& ch : created.value().chunks) {
        lane.ready_chunks.push_back(std::move(ch));
    }

    // Step 3: Atomically register seg/<blob_seq_id> and clear seg_intent/<blob_name>.
    FileSegment seg{
        .blob_seq_id = lane.blob_seq_id,
        .space_id = lane.space_id,
        .tier = opts_.tier,
        .blob_name = lane.blob_name,
        .owner_session_id = session_id_,
        .lease_id = opts_.lease_id,
        .allocated_chunks = lane.allocated_chunks,
        .state = SegmentState::kActive,
    };
    if (auto st = engine_.meta_.RegisterSegment(ino_, seg); !st) {
        // File may have been unlinked concurrently; delete the unattached Blob immediately.
        (void)engine_.chunks_.DeleteBlob(lane.blob_seq_id);
        (void)engine_.meta_.ClearSegmentIntent(ino_, lane.blob_name);
        lane.blob_seq_id = 0;
        lane.ready_chunks.clear();
        lane.blob_name.clear();
        return st;
    }
    return Status::Ok();
}

Result<backend::AllocatedChunk> FileWriteSession::TakeNextChunk(BlobLane& lane) {
    auto batch = TakeChunkBatch(lane, 1);
    if (!batch) return batch.status();
    return std::move(batch.value()[0]);
}

Result<std::vector<backend::AllocatedChunk>> FileWriteSession::TakeChunkBatch(BlobLane& lane,
                                                                              std::size_t count) {
    if (count == 0) return std::vector<backend::AllocatedChunk>{};
    if (auto st = EnsureLaneSegmentCreated(lane); !st) return st;

    while (lane.ready_chunks.size() < count) {
        const std::size_t missing = count - lane.ready_chunks.size();
        const std::uint32_t batch_n = static_cast<std::uint32_t>(
            std::min<std::size_t>(1024U, std::max<std::size_t>(opts_.refill_chunks, missing)));
        const std::uint64_t seq = engine_.NextOpSeq();
        const std::string req_id =
            "ffs-refill-seg-" + engine_.InstanceId() + "-" + std::to_string(seq);
        auto more = engine_.chunks_
                        .AllocateMoreChunksAsync(lane.blob_seq_id, batch_n, req_id)
                        .get();
        if (!more) return more.status();
        if (more.value().empty()) {
            return Status::Error(ErrorCode::kIoError, "AllocateMoreChunks returned 0 chunks");
        }
        lane.allocated_chunks += more.value().size();
        for (auto& ch : more.value()) {
            lane.ready_chunks.push_back(std::move(ch));
        }
    }

    std::vector<backend::AllocatedChunk> out;
    out.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        out.push_back(std::move(lane.ready_chunks.front()));
        lane.ready_chunks.pop_front();
    }
    return out;
}

Result<Extent> FileWriteSession::WritePayloadToChunk(const backend::AllocatedChunk& ch,
                                                     std::uint64_t file_offset,
                                                     std::span<const std::byte> payload) {
    if (auto st = engine_.chunks_.CreateChunk(ch); !st) {
        return st;
    }
    std::uint64_t written = 0;
    while (written < payload.size()) {
        const std::size_t take = std::min<std::size_t>(
            engine_.opts_.max_rpc_bytes, payload.size() - static_cast<std::size_t>(written));
        BufferHandle buf = engine_.pool_.Allocate(take);
        std::memcpy(buf.data(), payload.data() + written, take);
        auto app = engine_.chunks_.Append(ch.chunk_id, written, buf);
        if (!app) return app.status();
        written += take;
    }

    ChunkState final_state = ChunkState::kOpen;
    if (engine_.opts_.freeze_on_commit) {
        auto frz = engine_.chunks_.FreezeChunk(ch.chunk_id, payload.size());
        if (!frz) return frz.status();
        final_state = ChunkState::kFrozen;
    } else {
        auto synced = engine_.chunks_.SyncChunk(ch.chunk_id, payload.size());
        if (!synced) return synced.status();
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
        .logical_chunk_idx = file_offset / effective_stripe_size_,
    };
}

Result<Extent> FileWriteSession::WriteSlotPayload(std::uint64_t file_offset,
                                                  std::span<const std::byte> payload) {
    if (payload.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "cannot write empty chunk payload");
    }

    BlobLane& lane = lanes_[LaneIndexForOffset(file_offset)];
    Status last_err = Status::Error(ErrorCode::kIoError, "chunk write failed");
    for (int attempt = 0; attempt <= engine_.opts_.max_chunk_roll_retries; ++attempt) {
        bool using_active = false;
        backend::AllocatedChunk ch;
        std::uint64_t start_chunk_off = 0;

        if (opts_.pack_writes_in_open_chunk && lane.active_chunk.has_value()) {
            if (lane.active_chunk_offset + payload.size() <= lane.active_chunk->capacity) {
                ch = *lane.active_chunk;
                start_chunk_off = lane.active_chunk_offset;
                using_active = true;
            } else {
                // Current open chunk is full: freeze it and roll to the next preallocated chunk.
                if (auto st = FlushLane(lane); !st) {
                    last_err = st;
                    lane.active_chunk.reset();
                    lane.active_chunk_offset = 0;
                    continue;
                }
            }
        }

        if (!using_active) {
            auto next = TakeNextChunk(lane);
            if (!next) {
                last_err = next.status();
                continue;
            }
            ch = std::move(next.value());
            if (auto st = engine_.chunks_.CreateChunkAsync(ch).get(); !st) {
                last_err = st;
                continue;
            }
            start_chunk_off = 0;
        }

        // Stream payload in <= max_rpc_bytes (8 MiB) zero-copy aligned buffers.
        bool append_ok = true;
        std::uint64_t written = 0;
        while (written < payload.size()) {
            const std::size_t take = std::min<std::size_t>(
                engine_.opts_.max_rpc_bytes, payload.size() - static_cast<std::size_t>(written));
            BufferHandle buf = engine_.pool_.Allocate(take);
            std::memcpy(buf.data(), payload.data() + written, take);
            auto app = engine_.chunks_.AppendAsync(ch.chunk_id, start_chunk_off + written, buf).get();
            if (!app) {
                last_err = app.status();
                append_ok = false;
                break;
            }
            written += take;
        }
        if (!append_ok) {
            // Fail-Fast Chunk Rolling inside the same Segment Blob: abandon only this broken
            // chunk and roll to the next healthy preallocated chunk (never delete the whole
            // Segment Blob since earlier chunks in it may already be committed!).
            if (using_active) {
                lane.active_chunk.reset();
                lane.active_chunk_offset = 0;
            }
            continue;
        }

        const std::uint64_t new_tail = start_chunk_off + payload.size();
        ChunkState final_state = ChunkState::kOpen;
        if (opts_.pack_writes_in_open_chunk) {
            // In deferred-commit streaming mode, skip per-write SyncChunk; Flush()/Close()
            // will FreezeChunk once the chunk rolls over or the session flushes.
            if (!opts_.defer_extent_commit) {
                auto synced = engine_.chunks_.SyncChunkAsync(ch.chunk_id, new_tail).get();
                if (!synced) {
                    last_err = synced.status();
                    lane.active_chunk.reset();
                    lane.active_chunk_offset = 0;
                    continue;
                }
            }
            lane.active_chunk = ch;
            lane.active_chunk_offset = new_tail;
            if (lane.active_chunk_offset >= lane.active_chunk->capacity) {
                auto frz = engine_.chunks_.FreezeChunkAsync(ch.chunk_id, new_tail).get();
                if (frz) {
                    final_state = ChunkState::kFrozen;
                }
                lane.active_chunk.reset();
                lane.active_chunk_offset = 0;
            }
        } else if (engine_.opts_.freeze_on_commit) {
            auto frz = engine_.chunks_.FreezeChunkAsync(ch.chunk_id, new_tail).get();
            if (!frz) {
                last_err = frz.status();
                continue;
            }
            final_state = ChunkState::kFrozen;
        } else {
            auto synced = engine_.chunks_.SyncChunkAsync(ch.chunk_id, new_tail).get();
            if (!synced) {
                last_err = synced.status();
                continue;
            }
        }

        return Extent{
            .file_offset = file_offset,
            .length = payload.size(),
            .commit_gen = 0,
            .chunk_id = ch.chunk_id,
            .chunk_offset = start_chunk_off,
            .blob_seq_id = ch.blob_seq_id,
            .space_id = ch.space_id,
            .state = final_state,
            .crc32c = 0,
            .packed = opts_.pack_writes_in_open_chunk,
            .is_hole = false,
            .logical_chunk_idx = file_offset / effective_stripe_size_,
        };
    }
    return last_err;
}

Result<std::size_t> FileWriteSession::Write(std::uint64_t offset,
                                            std::span<const std::byte> data,
                                            Gen detached_commit_gen) {
    if (closed_) {
        return Status::Error(ErrorCode::kInvalidArgument, "write session is already closed");
    }
    if (data.empty()) {
        return std::size_t{0};
    }

    // Reuse cached inode attr inside an active deferred-commit write session once promoted
    // out of kInline, eliminating a remote GetAttr RPC on every Write() call!
    if (!opts_.defer_extent_commit || !cached_attr_.has_value() ||
        cached_attr_->layout_type == LayoutType::kInline) {
        auto attr_res = engine_.meta_.GetAttr(ino_);
        if (!attr_res) return attr_res.status();
        cached_attr_ = attr_res.value();
    }
    const InodeAttr attr = *cached_attr_;
    if (attr.type != FileType::kRegular) {
        return Status::Error(ErrorCode::kIsDirectory, "cannot write to non-regular file");
    }
    EnsureLanesInitialized(attr);

    const std::uint64_t end_off = offset + data.size();
    const std::uint64_t new_size = std::max(attr.size, end_off);

    // Layer 0 (0 Blob): Whole-file Inline fast path (never mixed with Chunk storage).
    if (detached_commit_gen == 0 &&
        attr.layout_type == LayoutType::kInline &&
        PflLayoutEngine::ShouldUseWholeFileInline(new_size, engine_.opts_.inline_max_bytes)) {
        auto existing = engine_.meta_.GetInline(ino_);
        if (!existing) return existing.status();
        std::string buf = std::move(existing.value());
        if (buf.size() < new_size) {
            buf.resize(static_cast<std::size_t>(new_size), '\0');
        }
        std::memcpy(buf.data() + offset, data.data(), data.size());
        if (auto st = engine_.meta_.PutInline(ino_, buf); !st) return st;
        cached_attr_->size = new_size;
        return data.size();
    }

    // Atomic whole-file promotion out of Inline into this session's Segment Blob.
    if (attr.layout_type == LayoutType::kInline && attr.size > 0) {
        auto existing = engine_.meta_.GetInline(ino_);
        if (!existing) return existing.status();
        const std::string& old_bytes = existing.value();
        if (!old_bytes.empty()) {
            if (end_off <= effective_stripe_size_) {
                std::vector<std::byte> merged(static_cast<std::size_t>(new_size), std::byte{0});
                const std::size_t copy_old =
                    std::min<std::size_t>(old_bytes.size(), static_cast<std::size_t>(attr.size));
                if (copy_old > 0) {
                    std::memcpy(merged.data(), old_bytes.data(), std::min(copy_old, merged.size()));
                }
                std::memcpy(merged.data() + offset, data.data(), data.size());
                auto ext_res = WriteSlotPayload(0, merged);
                if (!ext_res) return ext_res.status();
                auto prom = engine_.meta_.PromoteInlineToExtent(ino_, std::move(ext_res.value()), new_size);
                if (!prom) return prom.status();
                cached_attr_->layout_type = LayoutType::kExtentTree;
                cached_attr_->size = new_size;
                return data.size();
            } else {
                std::span<const std::byte> old_span(
                    reinterpret_cast<const std::byte*>(old_bytes.data()), old_bytes.size());
                auto old_ext = WriteSlotPayload(0, old_span);
                if (!old_ext) return old_ext.status();
                auto prom = engine_.meta_.PromoteInlineToExtent(ino_, std::move(old_ext.value()), attr.size);
                if (!prom) return prom.status();
                cached_attr_->layout_type = LayoutType::kExtentTree;
            }
        }
    }

    // Layer 1 (1:M Parallel Segment Blob Lanes): Split write along effective_stripe_size_ slots.
    struct SlotSlice {
        std::uint64_t file_offset = 0;
        std::size_t data_pos = 0;
        std::size_t length = 0;
        std::uint32_t lane_idx = 0;
    };
    std::vector<SlotSlice> slices;
    std::uint64_t cur_off = offset;
    std::size_t data_pos = 0;
    while (data_pos < data.size()) {
        const std::uint64_t slot_idx = cur_off / effective_stripe_size_;
        const std::uint64_t slot_end = (slot_idx + 1) * effective_stripe_size_;
        const std::size_t take = static_cast<std::size_t>(
            std::min<std::uint64_t>(data.size() - data_pos, slot_end - cur_off));
        slices.push_back(SlotSlice{
            .file_offset = cur_off,
            .data_pos = data_pos,
            .length = take,
            .lane_idx = LaneIndexForOffset(cur_off),
        });
        cur_off += take;
        data_pos += take;
    }

    // High-throughput zero-copy buffered + async pipelined + deferred-commit streaming write path:
    // coalesces contiguous writes in an aligned BufferHandle up to write_buffer_bytes, then
    // dispatches zero-copy async chunk writes across FServers without blocking the caller.
    // Supports BOTH normal POSIX batch commit and lock-free N-to-1 detached_commit_gen!
    if (opts_.defer_extent_commit) {
        if (detached_commit_gen != 0 && pending_detached_gen_ == 0) {
            pending_detached_gen_ = detached_commit_gen;
        }
        for (const auto& sl : slices) {
            auto sub = data.subspan(sl.data_pos, sl.length);
            BlobLane& lane = lanes_[sl.lane_idx];
            if (opts_.write_buffer_bytes > 0 && sub.size() < opts_.write_buffer_bytes) {
                const bool contiguous =
                    (lane.write_buf_len > 0) &&
                    (lane.write_buf_file_offset + lane.write_buf_len == sl.file_offset) &&
                    ((lane.write_buf_file_offset / effective_stripe_size_) ==
                     (sl.file_offset / effective_stripe_size_));
                if (lane.write_buf_len > 0 &&
                    (!contiguous || lane.write_buf_len + sub.size() > opts_.write_buffer_bytes)) {
                    if (auto st = DrainLaneBuffer(lane); !st) return st;
                }
                if (lane.write_buf_len == 0) {
                    lane.write_buf = engine_.pool_.Allocate(opts_.write_buffer_bytes);
                    lane.write_buf_file_offset = sl.file_offset;
                }
                std::memcpy(lane.write_buf.data() + lane.write_buf_len, sub.data(), sub.size());
                lane.write_buf_len += sub.size();
                if (lane.write_buf_len >= opts_.write_buffer_bytes) {
                    if (auto st = DrainLaneBuffer(lane); !st) return st;
                }
            } else {
                if (auto st = DrainLaneBuffer(lane); !st) return st;
                if (opts_.max_inflight_writes > 1) {
                    BufferHandle owned = engine_.pool_.Allocate(sub.size());
                    std::memcpy(owned.data(), sub.data(), sub.size());
                    if (auto st = SubmitAsyncChunkBuffer(lane, sl.file_offset, std::move(owned), sub.size());
                        !st) {
                        return st;
                    }
                } else {
                    auto ext_res = WriteSlotPayload(sl.file_offset, sub);
                    if (!ext_res) return ext_res.status();
                    RecordPendingExtent(std::move(ext_res.value()));
                }
            }
        }
        pending_max_size_ = std::max(pending_max_size_, new_size);
        cached_attr_->layout_type = LayoutType::kExtentTree;
        cached_attr_->size = std::max(cached_attr_->size, new_size);
        if (pending_extents_.size() >= 64U) {
            if (auto st = CommitPendingExtents(); !st) return st;
        }
        return data.size();
    }

    std::vector<Extent> committed_extents;
    committed_extents.reserve(slices.size());
    if (slices.size() > 1 && !opts_.pack_writes_in_open_chunk) {
        // Concurrent cross-stripe write pipeline: allocate chunks from each slice's target
        // Segment Blob lane (1:M parallelism) and fan out parallel chunk writes simultaneously!
        std::vector<backend::AllocatedChunk> slice_chunks;
        slice_chunks.reserve(slices.size());
        for (const auto& sl : slices) {
            auto ch_res = TakeNextChunk(lanes_[sl.lane_idx]);
            if (!ch_res) return ch_res.status();
            slice_chunks.push_back(std::move(ch_res.value()));
        }

        std::vector<AsyncTask<Result<Extent>>> tasks;
        tasks.reserve(slices.size());
        for (std::size_t i = 0; i < slices.size(); ++i) {
            const auto& sl = slices[i];
            const auto ch = slice_chunks[i];
            auto sub = data.subspan(sl.data_pos, sl.length);
            tasks.push_back(AsyncExecutor::Default().Submit(
                [this, ch, off = sl.file_offset, sub]() {
                    return WritePayloadToChunk(ch, off, sub);
                }));
        }

        for (std::size_t i = 0; i < tasks.size(); ++i) {
            auto res = tasks[i].get();
            if (!res) {
                // Fail-Fast Chunk Rolling fallback on the single failed stripe.
                const auto& sl = slices[i];
                res = WriteSlotPayload(sl.file_offset, data.subspan(sl.data_pos, sl.length));
                if (!res) return res.status();
            }
            committed_extents.push_back(std::move(res.value()));
        }
    } else {
        for (const auto& sl : slices) {
            auto ext_res = WriteSlotPayload(sl.file_offset, data.subspan(sl.data_pos, sl.length));
            if (!ext_res) return ext_res.status();
            committed_extents.push_back(std::move(ext_res.value()));
        }
    }

    if (detached_commit_gen != 0) {
        Gen g = detached_commit_gen;
        for (auto& ext : committed_extents) {
            if (auto st = engine_.meta_.CommitExtentDetached(ino_, std::move(ext), g++,
                                                             effective_stripe_size_);
                !st) {
                return st;
            }
        }
        return data.size();
    }

    auto batch = engine_.meta_.CommitExtentsBatch(ino_, std::move(committed_extents), new_size);
    if (!batch) return batch.status();
    return data.size();
}

Result<std::size_t> FileWriteSession::WriteString(std::uint64_t offset,
                                                  std::string_view data,
                                                  Gen detached_commit_gen) {
    return Write(offset,
                 std::span<const std::byte>(reinterpret_cast<const std::byte*>(data.data()), data.size()),
                 detached_commit_gen);
}

Status FileWriteSession::FlushLane(BlobLane& lane) {
    if (lane.active_chunk.has_value() && lane.active_chunk_offset > 0) {
        auto frz = engine_.chunks_.FreezeChunk(lane.active_chunk->chunk_id,
                                               lane.active_chunk_offset);
        lane.active_chunk.reset();
        lane.active_chunk_offset = 0;
        if (!frz) return frz.status();
    }
    return Status::Ok();
}

Status FileWriteSession::Flush() {
    Status first_err = Status::Ok();
    // 1. Drain any remaining partial write buffers across all lanes.
    for (auto& lane : lanes_) {
        if (auto st = DrainLaneBuffer(lane); !st && first_err.ok()) first_err = st;
    }
    // 2. Reap all concurrent in-flight chunk writes.
    if (auto st = ReapAllInflight(); !st && first_err.ok()) first_err = st;
    // 3. Freeze any remaining active open chunks across all lanes in parallel!
    std::vector<AsyncTask<Status>> freeze_tasks;
    for (auto& lane : lanes_) {
        if (lane.active_chunk.has_value() && lane.active_chunk_offset > 0) {
            if (lanes_.size() > 1) {
                freeze_tasks.push_back(AsyncExecutor::Default().Submit(
                    [this, &lane]() { return FlushLane(lane); }));
            } else {
                if (auto st = FlushLane(lane); !st && first_err.ok()) first_err = st;
            }
        }
    }
    for (auto& t : freeze_tasks) {
        if (auto st = t.get(); !st && first_err.ok()) first_err = st;
    }
    // 4. Commit all accumulated extents in ONE single CommitExtentsBatch RPC!
    if (auto st = CommitPendingExtents(); !st && first_err.ok()) first_err = st;
    return first_err;
}

Status FileWriteSession::Close() {
    if (closed_) return Status::Ok();
    Status flush_st = Flush();
    closed_ = true;
    Status first_seal_err = Status::Ok();
    std::vector<AsyncTask<Status>> seal_tasks;
    for (auto& lane : lanes_) {
        lane.ready_chunks.clear();
        if (lane.blob_seq_id != 0) {
            if (lanes_.size() > 1) {
                const std::uint64_t bid = lane.blob_seq_id;
                const std::uint64_t alloc = lane.allocated_chunks;
                seal_tasks.push_back(AsyncExecutor::Default().Submit([this, bid, alloc]() {
                    return engine_.meta_.SealSegment(ino_, bid, alloc);
                }));
            } else {
                Status seal_st =
                    engine_.meta_.SealSegment(ino_, lane.blob_seq_id, lane.allocated_chunks);
                if (!seal_st && seal_st.code() != ErrorCode::kNotFound && first_seal_err.ok()) {
                    first_seal_err = seal_st;
                }
            }
        }
    }
    for (auto& t : seal_tasks) {
        Status seal_st = t.get();
        if (!seal_st && seal_st.code() != ErrorCode::kNotFound && first_seal_err.ok()) {
            first_seal_err = seal_st;
        }
    }
    if (!flush_st) return flush_st;
    return first_seal_err;
}

FileDataEngine::FileDataEngine(meta::MetaEngine& meta,
                               backend::IChunkEngine& chunks,
                               IBufferPool& pool,
                               FileDataOptions opts,
                               cache::BlockCache* cache)
    : meta_(meta), chunks_(chunks), pool_(pool), opts_(opts), cache_(cache) {
    static std::atomic<std::uint64_t> g_engine_seq{1};
    const auto now_ns = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    instance_id_ = std::to_string(static_cast<std::uint64_t>(::getpid())) + "-" +
                   std::to_string(now_ns) + "-" +
                   std::to_string(g_engine_seq.fetch_add(1, std::memory_order_relaxed));
}

std::unique_ptr<FileWriteSession> FileDataEngine::OpenWriteSession(Ino ino,
                                                                   std::string session_id,
                                                                   WriteSessionOptions opts) {
    return std::make_unique<FileWriteSession>(*this, ino, std::move(session_id), opts);
}

Result<std::size_t> FileDataEngine::Write(Ino ino,
                                          std::uint64_t offset,
                                          std::span<const std::byte> data,
                                          WriteOptions wopts) {
    WriteSessionOptions sopts;
    sopts.tier = wopts.tier;
    sopts.preallocate_chunks = std::max<std::uint32_t>(
        1U, static_cast<std::uint32_t>(opts_.max_chunk_roll_retries + 1));
    const std::string sid = "oneshot-" + std::to_string(NextOpSeq());
    auto session = OpenWriteSession(ino, sid, sopts);
    auto wr = session->Write(offset, data, wopts.detached_commit_gen);
    Status close_st = session->Close();
    if (!wr) return wr.status();
    if (!close_st) return close_st;
    return wr;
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

    const std::uint64_t slot_size =
        (attr.stripe_size >= kMinStripeSize && attr.stripe_size <= kMaxStripeSize)
            ? attr.stripe_size
            : kLogicalChunkSize;
    auto exts = meta_.ListExtentsInRange(ino, offset, actual_len, slot_size);
    if (!exts) return exts.status();
    const auto segs = ExtentMap::ResolveRead(exts.value(), offset, actual_len, attr.size);

    // Launch concurrent async chunk reads across all non-hole segments, serving immutable
    // Frozen/Sealed blocks directly from L1 DRAM / L2 NVMe BlockCache when attached!
    struct PendingRead {
        std::size_t dst_offset = 0;
        std::size_t len = 0;
        std::string chunk_id;
        std::uint64_t chunk_offset = 0;
        std::uint64_t block_idx = 0;
        bool cacheable = false;
        AsyncTask<Result<backend::ChunkReadResult>> task;
    };
    std::vector<PendingRead> pending;
    const std::size_t cache_blk_bytes = cache_ ? cache_->BlockBytes() : 0;

    for (const auto& seg : segs) {
        if (seg.is_hole) continue;  // Output buffer is already zero-initialized.
        const bool is_immutable = (seg.chunk_state != ChunkState::kOpen);
        std::uint64_t sub_off = 0;
        while (sub_off < seg.length) {
            const std::uint64_t chunk_pos = seg.chunk_offset + sub_off;
            std::size_t take = static_cast<std::size_t>(
                std::min<std::uint64_t>(opts_.max_rpc_bytes, seg.length - sub_off));

            if (cache_ != nullptr && is_immutable && cache_blk_bytes > 0) {
                const std::uint64_t blk_idx = chunk_pos / cache_blk_bytes;
                const std::uint64_t blk_end = (blk_idx + 1) * cache_blk_bytes;
                take = static_cast<std::size_t>(
                    std::min<std::uint64_t>(take, blk_end - chunk_pos));
                const std::size_t dst_pos =
                    static_cast<std::size_t>((seg.file_offset - offset) + sub_off);

                if (auto hit = cache_->Get(seg.chunk_id, blk_idx, chunk_pos, take); hit.has_value()) {
                    const std::size_t rel = static_cast<std::size_t>(chunk_pos - hit->chunk_offset);
                    std::memcpy(out.data() + dst_pos, hit->bytes->data() + rel, take);
                    sub_off += take;
                    continue;
                }

                pending.push_back(PendingRead{
                    .dst_offset = dst_pos,
                    .len = take,
                    .chunk_id = seg.chunk_id,
                    .chunk_offset = chunk_pos,
                    .block_idx = blk_idx,
                    .cacheable = true,
                    .task = chunks_.ReadChunkAsync(seg.chunk_id, chunk_pos, take, pool_),
                });
                sub_off += take;
                continue;
            }

            const std::size_t dst_pos =
                static_cast<std::size_t>((seg.file_offset - offset) + sub_off);
            pending.push_back(PendingRead{
                .dst_offset = dst_pos,
                .len = take,
                .chunk_id = seg.chunk_id,
                .chunk_offset = chunk_pos,
                .block_idx = 0,
                .cacheable = false,
                .task = chunks_.ReadChunkAsync(seg.chunk_id, chunk_pos, take, pool_),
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
        if (pr.cacheable && cache_ != nullptr) {
            cache_->Put(pr.chunk_id, pr.block_idx, pr.chunk_offset,
                        std::span<const std::byte>(res.value().data.data(), pr.len));
        }
    }
    return out;
}

Result<std::uint64_t> FileDataEngine::WarmupFile(Ino ino) {
    if (cache_ == nullptr) {
        return Status::Error(ErrorCode::kInvalidArgument, "block cache not configured");
    }
    auto attr = meta_.GetAttr(ino);
    if (!attr) return attr.status();
    if (attr.value().type != FileType::kRegular || attr.value().size == 0) {
        return std::uint64_t{0};
    }
    const std::size_t step = std::min<std::size_t>(opts_.max_rpc_bytes, cache_->BlockBytes() * 4);
    std::uint64_t off = 0;
    std::uint64_t warmed = 0;
    while (off < attr.value().size) {
        const std::size_t take = static_cast<std::size_t>(
            std::min<std::uint64_t>(step, attr.value().size - off));
        auto buf = Read(ino, off, take);
        if (!buf) return buf.status();
        warmed += buf.value().size();
        off += take;
    }
    return warmed;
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
