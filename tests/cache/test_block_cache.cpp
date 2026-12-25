#include "cache/block_cache.hpp"
#include "support/unit.hpp"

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
using namespace ffsys::cache;

struct TempDir {
    std::filesystem::path path;
    explicit TempDir(const std::string& tag) {
        path = std::filesystem::temp_directory_path() /
               ("ffs_blk_cache_ut_" + tag + "_" + std::to_string(::getpid()));
        std::filesystem::remove_all(path);
        std::filesystem::create_directories(path);
    }
    ~TempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
    }
};

std::vector<std::byte> MakePattern(std::size_t n, std::uint8_t seed) {
    std::vector<std::byte> v(n);
    for (std::size_t i = 0; i < n; ++i) {
        v[i] = static_cast<std::byte>((seed + i * 31u) & 0xFFu);
    }
    return v;
}

FFS_TEST(L1SingleShardLruEvictionAndPromotion) {
    // 1 shard, 4 KiB block, 8 KiB capacity -> holds at most 2 full blocks.
    BlockCacheOptions opts;
    opts.block_bytes = 4096;
    opts.l1_max_bytes = 8192;
    opts.l1_shards = 1;
    BlockCache cache(opts);

    const auto p1 = MakePattern(4096, 1);
    const auto p2 = MakePattern(4096, 2);
    const auto p3 = MakePattern(4096, 3);

    cache.Put("c1", 0, 0, p1);
    cache.Put("c2", 0, 0, p2);
    FFS_EXPECT_EQ(cache.Stats().l1_bytes_used, 8192ULL);

    // Touch c1 so c2 becomes LRU victim.
    auto hit1 = cache.Get("c1", 0, 128, 256);
    FFS_EXPECT_TRUE(hit1.has_value());
    FFS_EXPECT_EQ(hit1->bytes->size(), 4096ULL);

    // Inserting c3 must evict c2, keeping c1 and c3.
    cache.Put("c3", 0, 0, p3);
    FFS_EXPECT_EQ(cache.Stats().l1_bytes_used, 8192ULL);
    FFS_EXPECT_TRUE(cache.Get("c1", 0, 0, 4096).has_value());
    FFS_EXPECT_TRUE(cache.Get("c3", 0, 0, 4096).has_value());
    FFS_EXPECT_TRUE(!cache.Get("c2", 0, 0, 4096).has_value());
}

FFS_TEST(PartialRangeCoverageAndBroaderReplacement) {
    BlockCacheOptions opts;
    opts.block_bytes = 8192;
    opts.l1_max_bytes = 64 * 1024;
    opts.l1_shards = 4;
    BlockCache cache(opts);

    // Cache middle slice [1024, 3072).
    const auto mid = MakePattern(2048, 0x11);
    cache.Put("chk-partial", 0, 1024, mid);

    // Inside covered slice -> hit.
    FFS_EXPECT_TRUE(cache.Get("chk-partial", 0, 1024, 2048).has_value());
    FFS_EXPECT_TRUE(cache.Get("chk-partial", 0, 1500, 500).has_value());
    // Outside covered slice -> miss.
    FFS_EXPECT_TRUE(!cache.Get("chk-partial", 0, 0, 1024).has_value());
    FFS_EXPECT_TRUE(!cache.Get("chk-partial", 0, 2048, 2048).has_value());

    // Replace with broader slice [0, 8192) -> now covers full block.
    const auto full = MakePattern(8192, 0x22);
    cache.Put("chk-partial", 0, 0, full);
    auto h = cache.Get("chk-partial", 0, 0, 8192);
    FFS_EXPECT_TRUE(h.has_value());
    FFS_EXPECT_EQ(h->chunk_offset, 0ULL);
    FFS_EXPECT_EQ(h->bytes->size(), 8192ULL);

    // Attempting to overwrite with narrower slice must preserve broader slice.
    cache.Put("chk-partial", 0, 1024, mid);
    auto h2 = cache.Get("chk-partial", 0, 0, 8192);
    FFS_EXPECT_TRUE(h2.has_value());
    FFS_EXPECT_EQ(h2->bytes->size(), 8192ULL);
}

FFS_TEST(L2PersistenceCorruptionResilienceAndSanitizedChunkId) {
    TempDir tmp("l2");
    BlockCacheOptions opts;
    opts.block_bytes = 16384;
    opts.l1_max_bytes = 64 * 1024;
    opts.l1_shards = 4;
    opts.l2_cache_dir = tmp.path.string();

    // Chunk ID with ':' (like EC chunk IDs) must sanitize safely on disk.
    const std::string cid = "ec:blob42:chunk/0";
    const auto data = MakePattern(4096, 0x5A);
    {
        BlockCache c1(opts);
        c1.Put(cid, 3, 4096, data);
        FFS_EXPECT_EQ(c1.Stats().l2_writes, 1ULL);
        c1.ClearL1();
        FFS_EXPECT_EQ(c1.Stats().l1_bytes_used, 0ULL);

        auto from_l2 = c1.Get(cid, 3, 4096, 4096);
        FFS_EXPECT_TRUE(from_l2.has_value());
        FFS_EXPECT_EQ(std::memcmp(from_l2->bytes->data(), data.data(), data.size()), 0);
        FFS_EXPECT_EQ(c1.Stats().l2_hits, 1ULL);

        // Second lookup must hit promoted L1.
        auto from_l1 = c1.Get(cid, 3, 4096, 1024);
        FFS_EXPECT_TRUE(from_l1.has_value());
        FFS_EXPECT_EQ(c1.Stats().l1_hits, 1ULL);
    }

    // Fresh BlockCache instance must recover from L2 on disk.
    {
        BlockCache c2(opts);
        auto recovered = c2.Get(cid, 3, 4096, 4096);
        FFS_EXPECT_TRUE(recovered.has_value());
        FFS_EXPECT_EQ(std::memcmp(recovered->bytes->data(), data.data(), data.size()), 0);
    }

    // Corrupt an L2 file -> Get must safely return miss (no crash/UB).
    const auto bad_dir = tmp.path / "ba";
    std::filesystem::create_directories(bad_dir);
    {
        std::ofstream bad(bad_dir / "badchk_0.blk", std::ios::binary | std::ios::trunc);
        bad << "corrupt-header";
    }
    {
        BlockCache c3(opts);
        FFS_EXPECT_TRUE(!c3.Get("badchk", 0, 0, 64).has_value());
    }
}

FFS_TEST(ConcurrentShardedL1L2Stress) {
    TempDir tmp("concurrent");
    BlockCacheOptions opts;
    opts.block_bytes = 4096;
    opts.l1_max_bytes = 64 * 1024;
    opts.l1_shards = 16;
    opts.l2_cache_dir = tmp.path.string();
    BlockCache cache(opts);

    std::atomic<bool> failed{false};
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&, t]() {
            const auto pat = MakePattern(1024, static_cast<std::uint8_t>(t + 1));
            for (int i = 0; i < 60; ++i) {
                const std::string cid = "chk-" + std::to_string(t) + "-" + std::to_string(i % 12);
                cache.Put(cid, static_cast<std::uint64_t>(i % 4), 0, pat);
                auto got = cache.Get(cid, static_cast<std::uint64_t>(i % 4), 0, 1024);
                if (got.has_value()) {
                    if (got->bytes->size() != pat.size() ||
                        std::memcmp(got->bytes->data(), pat.data(), pat.size()) != 0) {
                        failed.store(true);
                    }
                }
                if (i % 25 == 0 && t == 0) {
                    cache.ClearL1();
                }
            }
        });
    }
    for (auto& th : threads) th.join();
    FFS_EXPECT_TRUE(!failed.load());
    const auto st = cache.Stats();
    FFS_EXPECT_TRUE(st.l1_hits + st.l2_hits > 0);
}

}  // namespace

int main() {
    return ffsys::test::RunAllTests();
}
