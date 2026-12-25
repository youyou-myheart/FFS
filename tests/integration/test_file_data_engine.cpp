#include "backend/memory_backend.hpp"
#include "client/file_data_engine.hpp"
#include "common/buffer_pool.hpp"
#include "common/encoding.hpp"
#include "meta/meta_engine.hpp"
#include "support/unit.hpp"

#include <atomic>
#include <cstring>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace {

// Fault-injecting ChunkEngine wrapper to verify Fail-Fast Chunk Rolling inside a Segment Blob.
class FlakyChunkEngine final : public ffsys::backend::IChunkEngine {
public:
    explicit FlakyChunkEngine(ffsys::backend::IChunkEngine& inner) : inner_(inner) {}

    std::uint64_t Capabilities() const noexcept override { return inner_.Capabilities(); }

    ffsys::Result<ffsys::backend::CreatedBlob> CreateBlob(
        ffsys::SpaceTier tier, std::string_view blob_name, std::uint32_t preallocate_chunks,
        std::string_view request_id, std::uint64_t chunk_size = 0) override {
        return inner_.CreateBlob(tier, blob_name, preallocate_chunks, request_id, chunk_size);
    }
    ffsys::Result<std::vector<ffsys::backend::AllocatedChunk>> AllocateMoreChunks(
        std::uint64_t blob_seq_id, std::uint32_t count, std::string_view request_id) override {
        return inner_.AllocateMoreChunks(blob_seq_id, count, request_id);
    }
    ffsys::Result<std::optional<std::uint64_t>> LookupBlobByName(
        ffsys::SpaceTier tier, std::string_view blob_name) override {
        return inner_.LookupBlobByName(tier, blob_name);
    }
    ffsys::Result<std::vector<ffsys::backend::AllocatedChunk>> AllocateChunks(
        ffsys::SpaceTier tier, std::string_view blob_name, std::uint32_t count,
        std::string_view request_id) override {
        return inner_.AllocateChunks(tier, blob_name, count, request_id);
    }
    ffsys::Status CreateChunk(const ffsys::backend::AllocatedChunk& chunk) override {
        ++created_chunks;
        return inner_.CreateChunk(chunk);
    }
    ffsys::Result<std::uint64_t> Append(std::string_view chunk_id, std::uint64_t offset,
                                        const ffsys::BufferHandle& data,
                                        std::uint32_t wait_timeout_ms = 1000) override {
        if (fail_next_appends.load() > 0) {
            fail_next_appends.fetch_sub(1);
            return ffsys::Status::Error(ffsys::ErrorCode::kIoError, "injected slow/failed replica append");
        }
        return inner_.Append(chunk_id, offset, data, wait_timeout_ms);
    }
    ffsys::Result<std::uint64_t> SyncChunk(std::string_view chunk_id,
                                           std::optional<std::uint64_t> expected_length = std::nullopt) override {
        return inner_.SyncChunk(chunk_id, expected_length);
    }
    ffsys::Result<std::uint64_t> FreezeChunk(std::string_view chunk_id,
                                             std::uint64_t expected_length) override {
        return inner_.FreezeChunk(chunk_id, expected_length);
    }
    ffsys::Result<ffsys::backend::ChunkReadResult> ReadChunk(std::string_view chunk_id,
                                                             std::uint64_t offset,
                                                             std::size_t length,
                                                             ffsys::IBufferPool& pool) override {
        return inner_.ReadChunk(chunk_id, offset, length, pool);
    }
    ffsys::Status DeleteBlob(std::uint64_t blob_seq_id) override {
        ++deleted_blobs;
        return inner_.DeleteBlob(blob_seq_id);
    }

    std::atomic<int> fail_next_appends{0};
    std::atomic<int> created_chunks{0};
    std::atomic<int> deleted_blobs{0};

private:
    ffsys::backend::IChunkEngine& inner_;
};

void TestWholeFileInlinePromotionAndRandomOverwrite() {
    ffsys::backend::InMemoryMetaStore meta_store;
    ffsys::backend::InMemoryChunkEngine chunk_engine;
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "data-1");
    ffsys::data::FileDataEngine fs(meta, chunk_engine, pool);

    unit::check(meta.Format({.fs_name = "data-fs"}).ok(), "format");
    auto f = meta.Create(ffsys::kRootIno, "weights.bin").value();

    // 1. Small write (<= 4 KiB) stays whole-file Inline with ZERO FStore Blobs created!
    unit::check(fs.WriteString(f.ino, 0, "HEADER-1234").ok(), "small inline write");
    unit::check(meta.GetAttr(f.ino).value().layout_type == ffsys::LayoutType::kInline, "must stay inline");
    unit::check(chunk_engine.TotalBlobsCreated() == 0, "inline file must create 0 FStore Blobs");
    unit::check(fs.ReadString(f.ino, 0, 11).value() == "HEADER-1234", "inline read back");

    // 2. Grow past 4 KiB -> whole file promoted out to 128-bit Chunk, inline key deleted!
    std::string big_tail(8192, 'Z');
    unit::check(fs.WriteString(f.ino, 11, big_tail).ok(), "write exceeding 4KiB promotes file");
    auto attr = meta.GetAttr(f.ino).value();
    unit::check(attr.layout_type == ffsys::LayoutType::kExtentTree, "promoted to extent tree");
    unit::check(attr.size == 11 + 8192, "promoted size");
    unit::check(meta.GetInline(f.ino).value().empty(), "inline key must be deleted after promotion");

    auto exts = meta.ListExtents(f.ino).value();
    unit::check(exts.size() == 1 && ffsys::IsValidFStoreChunkId128(exts[0].chunk_id),
                "promoted extent must carry a valid 32-char 128-bit FStore Chunk ID");

    // 3. Random overwrite in the middle + PunchHole + Truncate shrink/extend end-to-end!
    unit::check(fs.WriteString(f.ino, 4, "XXXX").ok(), "random overwrite");
    unit::check(meta.PunchHole(f.ino, 100, 100).ok(), "punch hole");
    auto full = fs.ReadString(f.ino, 0, 250).value();
    unit::check(full.substr(0, 11) == "HEADXXXX234", "overwritten header exact match");
    unit::check(full.substr(100, 100) == std::string(100, '\0'), "punched hole reads as zero");
    unit::check(full.substr(200, 50) == std::string(50, 'Z'), "tail after hole preserved");

    // Truncate shrink to 16, then extend to 1000: [16, 1000) MUST be all zeros.
    unit::check(meta.Truncate(f.ino, 16).ok(), "truncate shrink");
    unit::check(meta.Truncate(f.ino, 1000).ok(), "truncate extend");
    auto after_trunc = fs.ReadString(f.ino, 0, 1000).value();
    unit::check(after_trunc.substr(0, 11) == "HEADXXXX234", "prefix before truncate kept");
    unit::check(after_trunc.substr(16, 984) == std::string(984, '\0'),
                "extended range after truncate must be zero");
}

void TestSingleWriterSegmentBlobReuse1To1() {
    ffsys::backend::InMemoryMetaStore meta_store;
    ffsys::backend::InMemoryChunkEngine chunk_engine;
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "single-writer");
    ffsys::data::FileDataEngine fs(meta, chunk_engine, pool);

    unit::check(meta.Format({.fs_name = "seg-fs"}).ok(), "format");
    auto f = meta.Create(ffsys::kRootIno, "model-100g.safetensors").value();

    // Single writer opens ONE FileWriteSession with preallocate=4, refill=4 and issues 10 writes
    // across 10 different 64 MiB logical slots (exceeding initial batch -> triggers AllocateMoreChunks).
    // Must create EXACTLY 1 FStore Blob (1 File : 1 Blob degeneration for single writer!).
    ffsys::data::WriteSessionOptions sopts;
    sopts.preallocate_chunks = 4;
    sopts.refill_chunks = 4;
    auto writer = fs.OpenWriteSession(f.ino, "writer-main", sopts);

    constexpr int kWrites = 10;
    constexpr std::size_t kLen = 8192;
    for (int i = 0; i < kWrites; ++i) {
        const std::uint64_t off = static_cast<std::uint64_t>(i) * ffsys::kLogicalChunkSize;
        std::string payload(kLen, static_cast<char>('0' + i));
        unit::check(writer->WriteString(off, payload).ok(), "sequential slot write in single session");
    }

    unit::check(chunk_engine.TotalBlobsCreated() == 1,
                "single writer across 10 chunks must reuse EXACTLY 1 FStore Segment Blob");
    unit::check(writer->allocated_chunks() == 12,
                "preallocate(4) + 2*refill(4) = 12 chunks under the single Blob");

    auto segs_active = meta.ListSegments(f.ino).value();
    unit::check(segs_active.size() == 1 && segs_active[0].state == ffsys::SegmentState::kActive,
                "segment must be tracked as ACTIVE while session is open");
    unit::check(meta.ListSegmentIntents(f.ino).value().empty(),
                "seg_intent must be cleared atomically upon RegisterSegment");

    unit::check(writer->Close().ok(), "close write session seals segment");
    auto segs_sealed = meta.ListSegments(f.ino).value();
    unit::check(segs_sealed.size() == 1 && segs_sealed[0].state == ffsys::SegmentState::kSealed &&
                    segs_sealed[0].allocated_chunks == 12,
                "segment must transition to SEALED on Close()");

    // Verify all 10 slots read back identically and all extents share the same blob_seq_id.
    auto exts = meta.ListExtents(f.ino).value();
    unit::check(exts.size() == kWrites, "10 extents committed");
    for (int i = 0; i < kWrites; ++i) {
        unit::check(exts[i].blob_seq_id == writer->blob_seq_id(), "every extent belongs to single Segment Blob");
        const std::uint64_t off = static_cast<std::uint64_t>(i) * ffsys::kLogicalChunkSize;
        unit::check(fs.ReadString(f.ino, off, kLen).value() == std::string(kLen, static_cast<char>('0' + i)),
                    "slot data intact");
    }

    // Also verify pack_writes_in_open_chunk packs multiple small writes into ONE Chunk of ONE Blob:
    //   - i=0 (4 KiB): stays whole-file Inline (0 Blobs created yet, lazy segment creation!)
    //   - i=1 (8 KiB total): atomically promotes [0, 8192) into 1 extent in open chunk
    //   - i=2..5: 4 additional extents appended contiguously into the SAME open chunk
    auto packed_file = meta.Create(ffsys::kRootIno, "packed-stream.log").value();
    ffsys::data::WriteSessionOptions popts;
    popts.preallocate_chunks = 4;
    popts.pack_writes_in_open_chunk = true;
    auto pwriter = fs.OpenWriteSession(packed_file.ino, "pack-sess", popts);
    for (int i = 0; i < 6; ++i) {
        std::string rec(4096, static_cast<char>('a' + i));
        unit::check(pwriter->WriteString(static_cast<std::uint64_t>(i) * 4096, rec).ok(), "packed write");
        if (i == 0) {
            unit::check(pwriter->blob_seq_id() == 0,
                        "lazy segment creation: <=4KiB inline write must create 0 Blobs");
        }
    }
    unit::check(pwriter->Close().ok(), "close packed session");
    auto pexts = meta.ListExtents(packed_file.ino).value();
    unit::check(pexts.size() == 5, "1 promoted [0,8KiB) + 4 packed 4KiB extents = 5 extents");
    for (std::size_t i = 0; i < pexts.size(); ++i) {
        unit::check(pexts[i].blob_seq_id == pwriter->blob_seq_id(),
                    "all packed extents share the session Segment Blob");
        unit::check(pexts[i].chunk_id == pexts[0].chunk_id,
                    "all sequential writes packed into ONE Chunk inside the Segment Blob");
        unit::check(pexts[i].chunk_offset == pexts[i].file_offset,
                    "contiguous chunk_offset progression inside open chunk");
    }
    auto packed_full = fs.ReadString(packed_file.ino, 0, 6 * 4096).value();
    unit::check(packed_full.substr(0, 4096) == std::string(4096, 'a') &&
                    packed_full.substr(4 * 4096, 4096) == std::string(4096, 'e') &&
                    packed_full.substr(5 * 4096, 4096) == std::string(4096, 'f'),
                "packed chunk read back exact");
}

void TestNTo1Parallel1ToWSegmentBlobsAndReclaim() {
    ffsys::backend::InMemoryMetaStore meta_store;
    ffsys::backend::InMemoryChunkEngine chunk_engine;
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "n21-coord");
    ffsys::data::FileDataEngine fs(meta, chunk_engine, pool);

    unit::check(meta.Format({.fs_name = "ckpt-fs"}).ok(), "format");
    auto dir = meta.Mkdir(ffsys::kRootIno, "checkpoints").value();
    auto ckpt = meta.Create(dir.ino, "step-1000.pt").value();

    // Verify 1-RTT dir shard cache hits on repeated lookups.
    for (int i = 0; i < 10; ++i) {
        unit::check(meta.Lookup(dir.ino, "step-1000.pt").ok(), "lookup hit");
    }
    unit::check(meta.DirCacheHits() >= 9, "dir_shard_cache must avoid redundant GetAttr RTTs");

    // 8 parallel GPU ranks each open their own exclusive FileWriteSession (1:W mapping):
    // each rank owns 1 exclusive FStore Segment Blob (zero Blob Lease contention!) and
    // writes 3 disjoint 64 MiB logical slots using CommitExtentDetached (zero attr CAS!).
    constexpr int kRanks = 8;
    constexpr int kSlotsPerRank = 3;
    constexpr std::size_t kRankPayload = 8192;
    std::vector<std::thread> threads;
    std::atomic<int> failures{0};
    for (int r = 0; r < kRanks; ++r) {
        threads.emplace_back([&, r]() {
            ffsys::data::WriteSessionOptions sopts;
            sopts.preallocate_chunks = 4;
            sopts.refill_chunks = 4;
            auto writer = fs.OpenWriteSession(ckpt.ino, "rank-" + std::to_string(r), sopts);
            for (int s = 0; s < kSlotsPerRank; ++s) {
                const std::uint64_t slot_idx = static_cast<std::uint64_t>(r * kSlotsPerRank + s);
                const std::uint64_t slot_off = slot_idx * ffsys::kLogicalChunkSize;
                std::string payload(kRankPayload, static_cast<char>('A' + r));
                const ffsys::Gen det_gen = static_cast<ffsys::Gen>(100 + r * 10 + s);
                auto res = writer->WriteString(slot_off, payload, det_gen);
                if (!res.ok() || res.value() != kRankPayload) {
                    failures.fetch_add(1);
                    return;
                }
            }
            if (!writer->Close().ok()) {
                failures.fetch_add(1);
            }
        });
    }
    for (auto& t : threads) t.join();
    unit::check(failures.load() == 0, "all 8 N-to-1 parallel 1:W sessions must succeed");

    // Strictly 1:W: 8 ranks * 3 writes = 24 chunks, but ONLY 8 FStore Blobs created!
    unit::check(chunk_engine.TotalBlobsCreated() == kRanks,
                "8 parallel writers must create exactly 8 exclusive Segment Blobs (1:W)");
    auto segs = meta.ListSegments(ckpt.ino).value();
    unit::check(segs.size() == kRanks, "8 Segment Blobs tracked in ino:<ino>/seg/*");
    for (const auto& s : segs) {
        unit::check(s.state == ffsys::SegmentState::kSealed, "every closed rank segment is SEALED");
    }

    // Single Barrier advances logical size once.
    const std::uint64_t last_slot = static_cast<std::uint64_t>(kRanks * kSlotsPerRank - 1);
    const std::uint64_t final_size = last_slot * ffsys::kLogicalChunkSize + kRankPayload;
    unit::check(fs.FlushBarrier(ckpt.ino, final_size).ok(), "flush barrier");

    // Verify every rank's slots read back exact data & gap between slots is zero hole.
    for (int r = 0; r < kRanks; ++r) {
        for (int s = 0; s < kSlotsPerRank; ++s) {
            const std::uint64_t slot_off =
                static_cast<std::uint64_t>(r * kSlotsPerRank + s) * ffsys::kLogicalChunkSize;
            auto got = fs.ReadString(ckpt.ino, slot_off, kRankPayload);
            unit::check(got.ok() && got.value() == std::string(kRankPayload, static_cast<char>('A' + r)),
                        "rank slot read mismatch");
        }
    }
    auto hole = fs.ReadString(ckpt.ino, kRankPayload, 4096);
    unit::check(hole.ok() && hole.value() == std::string(4096, '\0'), "inter-slot gap is zero");

    // Unlink file + drain Blob GC -> all 8 Segment Blobs physically deleted, 0 leaked!
    unit::check(meta.Unlink(dir.ino, "step-1000.pt").ok(), "unlink checkpoint");
    auto drained = meta.DrainPendingBlobGcs(chunk_engine);
    unit::check(drained.ok() && drained.value() == kRanks, "all 8 Segment Blobs drained via DeleteBlob");
    unit::check(chunk_engine.ActiveBlobCount() == 0, "zero leaked FStore Blobs after unlink + GC");
}

void TestTruncatePreservesSharedSegmentAndCrashIntentRecovery() {
    ffsys::backend::InMemoryMetaStore meta_store;
    ffsys::backend::InMemoryChunkEngine chunk_engine;
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "gc-safety");
    ffsys::data::FileDataEngine fs(meta, chunk_engine, pool);

    unit::check(meta.Format({.fs_name = "safe-fs"}).ok(), "format");
    auto f = meta.Create(ffsys::kRootIno, "shared-seg.dat").value();

    // 1. Writer A writes Slot 0 and Slot 1 into the SAME Segment Blob.
    auto w1 = fs.OpenWriteSession(f.ino, "writer-a");
    std::string slot0_data(8192, 'S');
    std::string slot1_data(8192, 'T');
    unit::check(w1->WriteString(0, slot0_data).ok(), "write slot 0");
    unit::check(w1->WriteString(ffsys::kLogicalChunkSize, slot1_data).ok(), "write slot 1");
    unit::check(w1->Close().ok(), "close writer A");

    // 2. Writer B writes ONLY into Slot 2 with its own Segment Blob.
    auto w2 = fs.OpenWriteSession(f.ino, "writer-b");
    unit::check(w2->WriteString(2 * ffsys::kLogicalChunkSize, std::string(8192, 'U')).ok(),
                "write slot 2");
    unit::check(w2->Close().ok(), "close writer B");
    unit::check(chunk_engine.ActiveBlobCount() == 2, "2 active segment blobs before truncate");

    // 3. Truncate down to 8192 bytes (keeps Slot 0, drops Slot 1 & Slot 2) and drain Blob GC.
    unit::check(meta.Truncate(f.ino, 8192).ok(), "truncate to slot 0");
    auto drained = meta.DrainPendingBlobGcs(chunk_engine);
    unit::check(drained.ok() && drained.value() == 1,
                "only Writer B's unreferenced slot-2 blob should be deleted");
    unit::check(chunk_engine.ActiveBlobCount() == 1, "Writer A's shared blob must remain alive");
    unit::check(fs.ReadString(f.ino, 0, 8192).value() == slot0_data,
                "Slot 0 data in shared Segment Blob must remain 100% readable after Truncate + GC!");

    // 4. Simulate writer crash AFTER RecordSegmentIntent + CreateBlob, BEFORE RegisterSegment!
    const std::string crashed_blob_name = "ffs-ino-crashed-orphan-blob";
    unit::check(meta.RecordSegmentIntent(f.ino, ffsys::SegmentIntent{
                                                    .blob_name = crashed_blob_name,
                                                    .tier = ffsys::SpaceTier::kHotReplica,
                                                    .owner_session_id = "dead-rank-9",
                                                    .lease_id = 777,
                                                })
                    .ok(),
                "record crash intent");
    auto orphan_blob = chunk_engine.CreateBlob(ffsys::SpaceTier::kHotReplica, crashed_blob_name, 4,
                                               "req-dead-rank-9");
    unit::check(orphan_blob.ok(), "orphan blob created on FStore before crash");
    unit::check(chunk_engine.ActiveBlobCount() == 2, "orphan blob occupies space before recovery");

    auto recovered = meta.RecoverAbandonedSegmentIntents(f.ino, chunk_engine);
    unit::check(recovered.ok() && recovered.value() == 1, "1 abandoned segment intent recovered");
    unit::check(meta.ListSegmentIntents(f.ino).value().empty(), "intent cleared after recovery");
    auto drained2 = meta.DrainPendingBlobGcs(chunk_engine);
    unit::check(drained2.ok() && drained2.value() == 1, "orphan blob deleted via GC");
    unit::check(chunk_engine.ActiveBlobCount() == 1, "only Writer A's live blob remains");
}

void TestFailFastChunkRollingOnAppendFailure() {
    ffsys::backend::InMemoryMetaStore meta_store;
    ffsys::backend::InMemoryChunkEngine raw_chunks;
    FlakyChunkEngine flaky(raw_chunks);
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "roll-node");
    ffsys::data::FileDataEngine fs(meta, flaky, pool);

    unit::check(meta.Format({.fs_name = "roll-fs"}).ok(), "format");
    auto f = meta.Create(ffsys::kRootIno, "resilient.dat").value();

    // Inject failure on the first 2 append attempts; FileWriteSession rolls within the SAME
    // Segment Blob to the 3rd preallocated chunk without destroying previously committed chunks.
    flaky.fail_next_appends.store(2);
    std::string data(16384, 'R');
    unit::check(fs.WriteString(f.ino, 0, data).ok(), "write succeeds via fail-fast chunk rolling");
    unit::check(raw_chunks.TotalBlobsCreated() == 1,
                "rolling across failed chunks stays inside 1 Segment Blob");
    unit::check(flaky.created_chunks.load() == 3, "2 failed chunks skipped, 3rd chunk succeeded");
    unit::check(fs.ReadString(f.ino, 0, data.size()).value() == data, "rolled data reads intact");
}

}  // namespace

int main() {
    return unit::run({
        {"WholeFileInlinePromotionAndRandomOverwrite", TestWholeFileInlinePromotionAndRandomOverwrite},
        {"SingleWriterSegmentBlobReuse1To1", TestSingleWriterSegmentBlobReuse1To1},
        {"NTo1Parallel1ToWSegmentBlobsAndReclaim", TestNTo1Parallel1ToWSegmentBlobsAndReclaim},
        {"TruncatePreservesSharedSegmentAndCrashIntentRecovery",
         TestTruncatePreservesSharedSegmentAndCrashIntentRecovery},
        {"FailFastChunkRollingOnAppendFailure", TestFailFastChunkRollingOnAppendFailure},
    });
}
