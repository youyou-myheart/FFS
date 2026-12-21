#include "backend/memory_backend.hpp"
#include "client/file_data_engine.hpp"
#include "common/buffer_pool.hpp"
#include "common/encoding.hpp"
#include "meta/meta_engine.hpp"
#include "support/unit.hpp"

#include <atomic>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

namespace {

// Fault-injecting ChunkEngine wrapper to verify Fail-Fast Chunk Rolling.
class FlakyChunkEngine final : public ffsys::backend::IChunkEngine {
public:
    explicit FlakyChunkEngine(ffsys::backend::IChunkEngine& inner) : inner_(inner) {}

    std::uint64_t Capabilities() const noexcept override { return inner_.Capabilities(); }

    ffsys::Result<std::vector<ffsys::backend::AllocatedChunk>> AllocateChunks(
        ffsys::SpaceTier tier, std::string_view blob_name, std::uint32_t count,
        std::string_view request_id) override {
        return inner_.AllocateChunks(tier, blob_name, count, request_id);
    }
    ffsys::Status CreateChunk(const ffsys::backend::AllocatedChunk& chunk) override {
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

    // 1. Small write (<= 4 KiB) stays whole-file Inline.
    unit::check(fs.WriteString(f.ino, 0, "HEADER-1234").ok(), "small inline write");
    unit::check(meta.GetAttr(f.ino).value().layout_type == ffsys::LayoutType::kInline, "must stay inline");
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

void TestNTo1ParallelDetachedCheckpointAndDirCache() {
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

    // 8 parallel GPU ranks writing disjoint 64 MiB logical slots using CommitExtentDetached
    // (zero CAS contention on ino:<ino>/attr!).
    constexpr int kRanks = 8;
    constexpr std::size_t kRankPayload = 8192;
    std::vector<std::thread> threads;
    std::atomic<int> failures{0};
    for (int r = 0; r < kRanks; ++r) {
        threads.emplace_back([&, r]() {
            const std::uint64_t slot_off = static_cast<std::uint64_t>(r) * ffsys::kLogicalChunkSize;
            std::string payload(kRankPayload, static_cast<char>('A' + r));
            ffsys::data::WriteOptions wopts;
            wopts.detached_commit_gen = static_cast<ffsys::Gen>(100 + r);
            auto res = fs.WriteString(ckpt.ino, slot_off, payload, wopts);
            if (!res.ok() || res.value() != kRankPayload) {
                failures.fetch_add(1);
            }
        });
    }
    for (auto& t : threads) t.join();
    unit::check(failures.load() == 0, "all 8 N-to-1 parallel detached writes must succeed");

    // Single Barrier advances logical size once.
    const std::uint64_t final_size =
        static_cast<std::uint64_t>(kRanks - 1) * ffsys::kLogicalChunkSize + kRankPayload;
    unit::check(fs.FlushBarrier(ckpt.ino, final_size).ok(), "flush barrier");

    // Verify every rank's slot reads back exact data & gap between slots is zero hole.
    for (int r = 0; r < kRanks; ++r) {
        const std::uint64_t slot_off = static_cast<std::uint64_t>(r) * ffsys::kLogicalChunkSize;
        auto got = fs.ReadString(ckpt.ino, slot_off, kRankPayload);
        unit::check(got.ok() && got.value() == std::string(kRankPayload, static_cast<char>('A' + r)),
                    "rank slot read mismatch");
    }
    auto hole = fs.ReadString(ckpt.ino, kRankPayload, 4096);
    unit::check(hole.ok() && hole.value() == std::string(4096, '\0'), "inter-slot gap is zero");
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

    // Inject failure on the first 2 append attempts; FileDataEngine must roll to a fresh
    // chunk and succeed on the 3rd attempt while deleting abandoned blobs.
    flaky.fail_next_appends.store(2);
    std::string data(16384, 'R');
    unit::check(fs.WriteString(f.ino, 0, data).ok(), "write succeeds via fail-fast chunk rolling");
    unit::check(flaky.deleted_blobs.load() == 2, "2 failed chunks abandoned and deleted");
    unit::check(fs.ReadString(f.ino, 0, data.size()).value() == data, "rolled data reads intact");
}

}  // namespace

int main() {
    return unit::run({
        {"WholeFileInlinePromotionAndRandomOverwrite", TestWholeFileInlinePromotionAndRandomOverwrite},
        {"NTo1ParallelDetachedCheckpointAndDirCache", TestNTo1ParallelDetachedCheckpointAndDirCache},
        {"FailFastChunkRollingOnAppendFailure", TestFailFastChunkRollingOnAppendFailure},
    });
}
