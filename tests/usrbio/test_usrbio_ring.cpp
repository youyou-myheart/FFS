#include "backend/memory_backend.hpp"
#include "cache/block_cache.hpp"
#include "client/file_data_engine.hpp"
#include "meta/meta_engine.hpp"
#include "support/unit.hpp"
#include "usrbio/usrbio_ring.hpp"

#include <atomic>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

using namespace ffsys;
using namespace ffsys::backend;
using namespace ffsys::meta;
using namespace ffsys::data;
using namespace ffsys::usrbio;

struct TempShm {
    std::string path;
    explicit TempShm(const std::string& tag) {
        path = (std::filesystem::temp_directory_path() /
                ("ffs_usrbio_ut_" + tag + "_" + std::to_string(::getpid()) + ".shm"))
                   .string();
        std::error_code ec;
        std::filesystem::remove(path, ec);
    }
    ~TempShm() {
        std::error_code ec;
        std::filesystem::remove(path, ec);
    }
};

FFS_TEST(ChannelCreateAttachValidationErrors) {
    TempShm shm("validate");
    // Non-power-of-two ring capacity must fail.
    FFS_EXPECT_TRUE(!UsrbioChannel::Create(shm.path, 3, 4096).ok());
    // Zero data_bytes must fail.
    FFS_EXPECT_TRUE(!UsrbioChannel::Create(shm.path, 8, 0).ok());
    // Missing backing file must fail with kNotFound.
    auto missing = UsrbioChannel::Attach(shm.path + ".missing");
    FFS_EXPECT_TRUE(!missing.ok());
    FFS_EXPECT_EQ(missing.status().code(), ErrorCode::kNotFound);

    // Corrupt header magic must fail Attach cleanly.
    {
        std::ofstream out(shm.path, std::ios::binary | std::ios::trunc);
        std::vector<char> zeros(8192, 0);
        out.write(zeros.data(), static_cast<std::streamsize>(zeros.size()));
    }
    auto corrupt = UsrbioChannel::Attach(shm.path);
    FFS_EXPECT_TRUE(!corrupt.ok());
    FFS_EXPECT_EQ(corrupt.status().code(), ErrorCode::kInvalidArgument);
}

FFS_TEST(RingBackpressureAndOutOfBoundsRejection) {
    TempShm shm("backpressure");
    auto ch = UsrbioChannel::Create(shm.path, 4, 8192);
    FFS_EXPECT_OK(ch.status());
    UsrbioClient client(ch.value());

    // Buffer range exceeding shared arena must be rejected immediately.
    auto oob = client.Submit(UsrbioSqe{
        .user_data = 1,
        .op = UsrbioOp::kRead,
        .ino = 10,
        .file_offset = 0,
        .length = 4096,
        .buf_offset = 6000,
    });
    FFS_EXPECT_TRUE(!oob.ok());
    FFS_EXPECT_EQ(oob.code(), ErrorCode::kInvalidArgument);

    // Fill SQ up to capacity (4) without server running -> 5th must return kBusy.
    for (std::uint64_t i = 1; i <= 4; ++i) {
        FFS_EXPECT_OK(client.Submit(UsrbioSqe{
            .user_data = i,
            .op = UsrbioOp::kRead,
            .ino = 10,
            .file_offset = 0,
            .length = 64,
            .buf_offset = 0,
        }));
    }
    auto full = client.Submit(UsrbioSqe{
        .user_data = 5,
        .op = UsrbioOp::kRead,
        .ino = 10,
        .file_offset = 0,
        .length = 64,
        .buf_offset = 0,
    });
    FFS_EXPECT_TRUE(!full.ok());
    FFS_EXPECT_EQ(full.code(), ErrorCode::kBusy);
}

FFS_TEST(SmallRingWrapAroundAndDetachedWrite) {
    InMemoryMetaStore store;
    InMemoryChunkEngine chunks;
    AlignedBufferPool pool(4096);
    MetaEngine meta(store, "usrbio-ut");
    FFS_EXPECT_OK(meta.Format({.fs_name = "usrbio-ut"}));

    cache::BlockCache cache({.block_bytes = 64 * 1024, .l1_max_bytes = 2 * 1024 * 1024});
    FileDataEngine engine(meta, chunks, pool, {}, &cache);

    auto f = meta.Create(kRootIno, "wrap.bin");
    FFS_EXPECT_OK(f.status());
    const Ino ino = f.value().ino;

    TempShm shm("wrap");
    // Tiny ring_capacity = 8 to force dozens of ring wrap-arounds.
    auto server_ch = UsrbioChannel::Create(shm.path, 8, 256 * 1024);
    FFS_EXPECT_OK(server_ch.status());
    auto client_ch = UsrbioChannel::Attach(shm.path);
    FFS_EXPECT_OK(client_ch.status());

    UsrbioServer server(server_ch.value(), engine);
    server.Start();
    UsrbioClient client(client_ch.value());
    auto arena = client.DataBuffer();

    constexpr int kBlocks = 120;
    constexpr std::size_t kBlkSize = 1024;
    std::vector<std::byte> expected(kBlocks * kBlkSize);
    for (int i = 0; i < kBlocks; ++i) {
        std::memset(expected.data() + i * kBlkSize, static_cast<int>(0x10 + (i % 200)), kBlkSize);
        std::memcpy(arena.data(), expected.data() + i * kBlkSize, kBlkSize);
        const std::uint64_t id = static_cast<std::uint64_t>(i + 1);
        FFS_EXPECT_OK(client.Submit(UsrbioSqe{
            .user_data = id,
            .op = UsrbioOp::kWrite,
            .ino = ino,
            .file_offset = static_cast<std::uint64_t>(i) * kBlkSize,
            .length = kBlkSize,
            .buf_offset = 0,
        }));
        auto cqe = client.WaitOne(id);
        FFS_EXPECT_OK(cqe.status());
        FFS_EXPECT_EQ(cqe.value().status_code, 0);
        FFS_EXPECT_EQ(cqe.value().bytes_transferred, kBlkSize);
    }

    // Flush and close writer.
    FFS_EXPECT_OK(client.Submit(UsrbioSqe{.user_data = 9001, .op = UsrbioOp::kFsync, .ino = ino}));
    FFS_EXPECT_EQ(client.WaitOne(9001).value().status_code, 0);
    FFS_EXPECT_OK(
        client.Submit(UsrbioSqe{.user_data = 9002, .op = UsrbioOp::kCloseWriter, .ino = ino}));
    FFS_EXPECT_EQ(client.WaitOne(9002).value().status_code, 0);

    // Batch-submit pipelined reads across multiple ring wrap-arounds (4 in flight at once).
    for (int base = 0; base < kBlocks; base += 4) {
        for (int j = 0; j < 4; ++j) {
            const int idx = base + j;
            FFS_EXPECT_OK(client.Submit(UsrbioSqe{
                .user_data = static_cast<std::uint64_t>(10000 + idx),
                .op = UsrbioOp::kRead,
                .ino = ino,
                .file_offset = static_cast<std::uint64_t>(idx) * kBlkSize,
                .length = kBlkSize,
                .buf_offset = static_cast<std::uint64_t>(j) * kBlkSize,
            }));
        }
        int got = 0;
        while (got < 4) {
            auto cqes = client.PollCompletions(8);
            for (const auto& cqe : cqes) {
                FFS_EXPECT_EQ(cqe.status_code, 0);
                FFS_EXPECT_EQ(cqe.bytes_transferred, kBlkSize);
                const int idx = static_cast<int>(cqe.user_data - 10000);
                const int slot = idx - base;
                FFS_EXPECT_EQ(
                    std::memcmp(arena.data() + slot * kBlkSize, expected.data() + idx * kBlkSize, kBlkSize),
                    0);
                ++got;
            }
            if (got < 4) std::this_thread::yield();
        }
    }

    FFS_EXPECT_TRUE(server.CompletedOps() >= static_cast<std::uint64_t>(kBlocks * 2 + 2));
    server.Stop();
}

}  // namespace

int main() {
    return ffsys::test::RunAllTests();
}
