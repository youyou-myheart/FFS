#pragma once

#include "common/status.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace ffsys::cache {

struct BlockCacheOptions {
    std::size_t block_bytes = 1ULL * 1024ULL * 1024ULL;       // 1 MiB content-addressed block granularity
    std::size_t l1_max_bytes = 256ULL * 1024ULL * 1024ULL;    // 256 MiB sharded DRAM LRU capacity
    std::size_t l1_shards = 16;                               // Sharded locks to avoid contention
    std::string l2_cache_dir;                                 // Empty = L1 DRAM only; non-empty = NVMe/dir L2
    std::size_t l2_max_bytes = 4ULL * 1024ULL * 1024ULL * 1024ULL;
};

struct CachedBlock {
    std::uint64_t chunk_offset = 0;
    std::shared_ptr<const std::vector<std::byte>> bytes;
};

struct CacheStats {
    std::uint64_t l1_hits = 0;
    std::uint64_t l2_hits = 0;
    std::uint64_t misses = 0;
    std::uint64_t l1_bytes_used = 0;
    std::uint64_t l2_writes = 0;
};

// Two-tier content-addressed cache for immutable Frozen/Sealed FStore Chunks:
//   - L1: Sharded DRAM LRU (zero-copy shared_ptr hit, sub-microsecond read latency)
//   - L2: Local NVMe directory cache (atomic tmp+rename persistence across restarts)
// Because Frozen chunks are immutable, cached blocks never require invalidation storms.
class BlockCache {
public:
    explicit BlockCache(BlockCacheOptions opts = {});

    std::size_t BlockBytes() const noexcept { return opts_.block_bytes; }

    // Looks up (chunk_id, block_idx) covering [need_offset, need_offset + need_len).
    // Checks L1 DRAM first, then L2 local directory (auto-promoting hit into L1).
    std::optional<CachedBlock> Get(std::string_view chunk_id,
                                   std::uint64_t block_idx,
                                   std::uint64_t need_offset,
                                   std::size_t need_len);

    // Inserts an immutable slice at chunk_offset for (chunk_id, block_idx) into L1 and L2.
    void Put(std::string_view chunk_id,
             std::uint64_t block_idx,
             std::uint64_t chunk_offset,
             std::span<const std::byte> data);

    // Clears L1 DRAM only (useful for testing L2 cold-restart persistence).
    void ClearL1();

    CacheStats Stats() const;

private:
    struct LruEntry {
        std::string key;
        CachedBlock block;
    };

    struct Shard {
        mutable std::mutex mu;
        std::size_t max_bytes = 0;
        std::size_t used_bytes = 0;
        std::list<LruEntry> lru;
        std::unordered_map<std::string, std::list<LruEntry>::iterator> index;
    };

    static std::string MakeKey(std::string_view chunk_id, std::uint64_t block_idx);
    std::size_t ShardFor(std::string_view key) const noexcept;
    std::string L2PathFor(std::string_view chunk_id, std::uint64_t block_idx) const;

    void PutL1(const std::string& key, CachedBlock block);
    std::optional<CachedBlock> GetL2(std::string_view chunk_id, std::uint64_t block_idx);
    void PutL2(std::string_view chunk_id,
               std::uint64_t block_idx,
               std::uint64_t chunk_offset,
               std::span<const std::byte> data);

    BlockCacheOptions opts_;
    std::vector<std::unique_ptr<Shard>> shards_;
    std::atomic<std::uint64_t> l1_hits_{0};
    std::atomic<std::uint64_t> l2_hits_{0};
    std::atomic<std::uint64_t> misses_{0};
    std::atomic<std::uint64_t> l2_writes_{0};
    std::atomic<std::uint64_t> tmp_seq_{1};
};

}  // namespace ffsys::cache
