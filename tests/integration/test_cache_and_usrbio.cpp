#include "backend/memory_backend.hpp"
#include "cache/block_cache.hpp"
#include "client/file_data_engine.hpp"
#include "common/buffer_pool.hpp"
#include "meta/meta_engine.hpp"
#include "support/unit.hpp"
#include "usrbio/usrbio_ring.hpp"

#include <atomic>
#include <cstring>
#include <filesystem>
#include <string>
#include <unistd.h>
#include <vector>

namespace {

// Counting ChunkEngine wrapper to prove L1/L2 Frozen cache eliminates backend ReadChunk RPCs.
class CountingChunkEngine final : public ffsys::backend::IChunkEngine {
public:
    explicit CountingChunkEngine(ffsys::backend::IChunkEngine& inner) : inner_(inner) {}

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
        return inner_.CreateChunk(chunk);
    }
    ffsys::Result<std::uint64_t> Append(std::string_view chunk_id, std::uint64_t offset,
                                        const ffsys::BufferHandle& data,
                                        std::uint32_t wait_timeout_ms = 1000) override {
        return inner_.Append(chunk_id, offset, data, wait_timeout_ms);
    }
    ffsys::Result<std::uint64_t> SyncChunk(
        std::string_view chunk_id,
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
        ++backend_reads;
        return inner_.ReadChunk(chunk_id, offset, length, pool);
    }
    ffsys::Status DeleteBlob(std::uint64_t blob_seq_id) override {
        return inner_.DeleteBlob(blob_seq_id);
    }

    std::atomic<std::uint64_t> backend_reads{0};

private:
    ffsys::backend::IChunkEngine& inner_;
};

std::string TempDir(const char* prefix) {
    auto p = std::filesystem::temp_directory_path() /
             (std::string(prefix) + "-" + std::to_string(static_cast<std::uint64_t>(::getpid())));
    std::error_code ec;
    std::filesystem::remove_all(p, ec);
    std::filesystem::create_directories(p, ec);
    return p.string();
}

void TestL1L2ImmutableCacheAndRestartPersistence() {
    const std::string cache_dir = TempDir("ffs-l2-cache");
    ffsys::backend::InMemoryMetaStore meta_store;
    ffsys::backend::InMemoryChunkEngine raw_chunks;
    CountingChunkEngine chunks(raw_chunks);
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "cache-unit");

    ffsys::cache::BlockCacheOptions copts;
    copts.block_bytes = 64 * 1024;
    copts.l1_max_bytes = 4 * 1024 * 1024;
    copts.l2_cache_dir = cache_dir;
    ffsys::cache::BlockCache cache(copts);
    ffsys::data::FileDataEngine data(meta, chunks, pool, {}, &cache);

    unit::check(meta.Format({.fs_name = "cache-fs"}).ok(), "format");
    auto f = meta.Create(ffsys::kRootIno, "dataset.bin").value();

    // Write 192 KiB (3 aligned 64 KiB Frozen cache blocks).
    std::string payload(192 * 1024, '\0');
    for (std::size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>('A' + (i % 26));
    }
    unit::check(data.WriteString(f.ino, 0, payload).ok(), "write 192KiB frozen dataset");

    // 1. WarmupFile populates L1 + L2 in 3 backend block reads.
    auto warmed = data.WarmupFile(f.ino);
    unit::check(warmed.ok() && warmed.value() == payload.size(), "warmup 192KiB");
    const std::uint64_t reads_after_warmup = chunks.backend_reads.load();
    unit::check(reads_after_warmup == 3, "warmup issues exactly 3 64KiB backend reads");
    unit::check(cache.Stats().l2_writes == 3, "3 immutable blocks persisted to L2 NVMe dir");

    // 2. Subsequent random/full reads hit L1 DRAM with ZERO backend ReadChunk RPCs!
    auto r1 = data.ReadString(f.ino, 0, payload.size());
    unit::check(r1.ok() && r1.value() == payload, "L1 full read exact");
    auto r2 = data.ReadString(f.ino, 70000, 4096);
    unit::check(r2.ok() && r2.value() == payload.substr(70000, 4096), "L1 sub-range read exact");
    unit::check(chunks.backend_reads.load() == reads_after_warmup,
                "L1 cache hits must perform ZERO backend ReadChunk RPCs");
    unit::check(cache.Stats().l1_hits >= 4, "L1 hits recorded");

    // 3. Simulate process restart: drop L1 DRAM completely -> reads MUST hit L2 disk with ZERO backend RPCs!
    cache.ClearL1();
    auto r3 = data.ReadString(f.ino, 0, payload.size());
    unit::check(r3.ok() && r3.value() == payload, "L2 cold-restart read exact");
    unit::check(chunks.backend_reads.load() == reads_after_warmup,
                "L2 persistence hits must perform ZERO backend ReadChunk RPCs");
    unit::check(cache.Stats().l2_hits == 3, "all 3 blocks served from L2 NVMe dir");

    std::error_code ec;
    std::filesystem::remove_all(cache_dir, ec);
}

void TestCrossStripeConcurrentWritePipeline() {
    ffsys::backend::InMemoryMetaStore meta_store;
    ffsys::backend::InMemoryChunkEngine chunk_engine;
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "stripe-unit");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);

    unit::check(meta.Format({.fs_name = "stripe-fs"}).ok(), "format");
    auto f = meta.Create(ffsys::kRootIno, "cross-slot.bin").value();

    // Write 128 KiB starting at (64 MiB - 64 KiB), crossing Slot 0 and Slot 1 in ONE call!
    const std::uint64_t cross_off = ffsys::kLogicalChunkSize - 65536ULL;
    std::string payload(131072, '\0');
    for (std::size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>((i * 31) & 0x7F);
    }

    auto writer = data.OpenWriteSession(f.ino, "striped-writer");
    auto wres = writer->WriteString(cross_off, payload);
    unit::check(wres.ok() && wres.value() == payload.size(), "cross-slot concurrent write");
    unit::check(writer->Close().ok(), "close striped session");

    unit::check(chunk_engine.TotalBlobsCreated() == 1,
                "concurrent cross-slot write reuses 1 Segment Blob");
    auto exts = meta.ListExtents(f.ino).value();
    unit::check(exts.size() == 2 && exts[0].logical_chunk_idx == 0 && exts[1].logical_chunk_idx == 1,
                "split cleanly across Slot 0 and Slot 1");
    auto got = data.ReadString(f.ino, cross_off, payload.size());
    unit::check(got.ok() && got.value() == payload, "cross-slot read back 100% identical");
}

void TestUsrbioSharedMemoryZeroCopyChannel() {
    const std::string dir = TempDir("ffs-usrbio");
    const std::string shm_path = dir + "/ring0.shm";

    ffsys::backend::InMemoryMetaStore meta_store;
    ffsys::backend::InMemoryChunkEngine chunk_engine;
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "usrbio-unit");
    ffsys::cache::BlockCache cache;
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool, {}, &cache);

    unit::check(meta.Format({.fs_name = "usrbio-fs"}).ok(), "format");
    auto f = meta.Create(ffsys::kRootIno, "tensor-zero-copy.pt").value();

    auto srv_ch = ffsys::usrbio::UsrbioChannel::Create(shm_path, 256, 4 * 1024 * 1024);
    unit::check(srv_ch.ok(), "create USRBIO shared memory channel");
    auto cli_ch = ffsys::usrbio::UsrbioChannel::Attach(shm_path);
    unit::check(cli_ch.ok(), "attach USRBIO client to shared memory");

    ffsys::usrbio::UsrbioServer server(srv_ch.value(), data);
    ffsys::usrbio::UsrbioClient client(cli_ch.value());
    server.Start();

    // 1. Write 256 KiB directly from shared mmap arena via lock-free SQ/CQ!
    constexpr std::size_t kTotalBytes = 256 * 1024;
    std::string expected(kTotalBytes, '\0');
    for (std::size_t i = 0; i < kTotalBytes; ++i) {
        expected[i] = static_cast<char>('a' + (i % 23));
    }
    auto arena = client.DataBuffer();
    std::memcpy(arena.data(), expected.data(), kTotalBytes);

    unit::check(client.Submit(ffsys::usrbio::UsrbioSqe{
                                  .user_data = 1,
                                  .op = ffsys::usrbio::UsrbioOp::kWrite,
                                  .ino = f.ino,
                                  .file_offset = 0,
                                  .length = kTotalBytes,
                                  .buf_offset = 0,
                              })
                    .ok(),
                "submit USRBIO write");
    auto wcqe = client.WaitOne(1);
    unit::check(wcqe.ok() && wcqe.value().status_code == 0 &&
                    wcqe.value().bytes_transferred == kTotalBytes,
                "USRBIO write CQE OK");

    unit::check(client.Submit(ffsys::usrbio::UsrbioSqe{
                                  .user_data = 2,
                                  .op = ffsys::usrbio::UsrbioOp::kCloseWriter,
                                  .ino = f.ino,
                              })
                    .ok(),
                "submit USRBIO close writer");
    auto ccqe = client.WaitOne(2);
    unit::check(ccqe.ok() && ccqe.value().status_code == 0, "USRBIO close CQE OK");

    // 2. Fan out 32 concurrent 8 KiB reads into upper half of shared arena!
    constexpr std::size_t kBatch = 32;
    constexpr std::size_t kSlice = 8192;
    constexpr std::size_t kReadArenaBase = 1024 * 1024;
    for (std::size_t i = 0; i < kBatch; ++i) {
        unit::check(client.Submit(ffsys::usrbio::UsrbioSqe{
                                      .user_data = 100 + i,
                                      .op = ffsys::usrbio::UsrbioOp::kRead,
                                      .ino = f.ino,
                                      .file_offset = i * kSlice,
                                      .length = kSlice,
                                      .buf_offset = kReadArenaBase + i * kSlice,
                                  })
                        .ok(),
                    "submit USRBIO read batch item");
    }

    std::size_t completed = 0;
    while (completed < kBatch) {
        auto cqes = client.PollCompletions(kBatch);
        for (const auto& c : cqes) {
            unit::check(c.status_code == 0 && c.bytes_transferred == kSlice, "batch read CQE OK");
            ++completed;
        }
    }

    std::string read_back(reinterpret_cast<const char*>(arena.data() + kReadArenaBase), kTotalBytes);
    unit::check(read_back == expected, "32 concurrent USRBIO zero-copy reads match exact payload");

    server.Stop();
    unit::check(server.CompletedOps() == 2 + kBatch, "server completed ops exact");

    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
}

}  // namespace

int main() {
    return unit::run({
        {"L1L2ImmutableCacheAndRestartPersistence", TestL1L2ImmutableCacheAndRestartPersistence},
        {"CrossStripeConcurrentWritePipeline", TestCrossStripeConcurrentWritePipeline},
        {"UsrbioSharedMemoryZeroCopyChannel", TestUsrbioSharedMemoryZeroCopyChannel},
    });
}
