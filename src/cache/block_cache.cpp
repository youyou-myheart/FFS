#include "cache/block_cache.hpp"

#include "common/encoding.hpp"

#include <algorithm>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <unistd.h>

namespace ffsys::cache {

namespace {
constexpr std::uint32_t kL2Magic = 0x46465343u;  // "FFSC"
}  // namespace

BlockCache::BlockCache(BlockCacheOptions opts) : opts_(std::move(opts)) {
    if (opts_.block_bytes == 0) opts_.block_bytes = 1ULL * 1024ULL * 1024ULL;
    if (opts_.l1_shards == 0) opts_.l1_shards = 16;

    const std::size_t per_shard =
        std::max<std::size_t>(opts_.block_bytes, opts_.l1_max_bytes / opts_.l1_shards);
    shards_.reserve(opts_.l1_shards);
    for (std::size_t i = 0; i < opts_.l1_shards; ++i) {
        auto sh = std::make_unique<Shard>();
        sh->max_bytes = per_shard;
        shards_.push_back(std::move(sh));
    }
    if (!opts_.l2_cache_dir.empty()) {
        std::error_code ec;
        std::filesystem::create_directories(opts_.l2_cache_dir, ec);
    }
}

std::string BlockCache::MakeKey(std::string_view chunk_id, std::uint64_t block_idx) {
    std::string k;
    k.reserve(chunk_id.size() + 1 + 16);
    k.append(chunk_id);
    k.push_back(':');
    k.append(EncodeBe64Hex(block_idx));
    return k;
}

std::size_t BlockCache::ShardFor(std::string_view key) const noexcept {
    return static_cast<std::size_t>(StableHash64(key) % shards_.size());
}

std::string BlockCache::L2PathFor(std::string_view chunk_id, std::uint64_t block_idx) const {
    std::string safe;
    safe.reserve(chunk_id.size());
    for (char c : chunk_id) {
        const bool ok = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') ||
                        (c >= 'A' && c <= 'Z') || c == '-' || c == '_';
        safe.push_back(ok ? c : '_');
    }
    const std::string sub = safe.size() >= 2 ? safe.substr(0, 2) : "00";
    std::filesystem::path p(opts_.l2_cache_dir);
    p /= sub;
    p /= safe + "_" + std::to_string(block_idx) + ".blk";
    return p.string();
}

void BlockCache::PutL1(const std::string& key, CachedBlock block) {
    if (!block.bytes || opts_.l1_max_bytes == 0) return;
    auto& sh = *shards_[ShardFor(key)];
    const std::size_t entry_sz = block.bytes->size();
    if (entry_sz > sh.max_bytes) return;

    std::lock_guard<std::mutex> lock(sh.mu);
    auto it = sh.index.find(key);
    if (it != sh.index.end()) {
        // Keep the broader slice if an existing cached block already covers more bytes.
        if (it->second->block.bytes &&
            it->second->block.chunk_offset <= block.chunk_offset &&
            it->second->block.chunk_offset + it->second->block.bytes->size() >=
                block.chunk_offset + entry_sz) {
            sh.lru.splice(sh.lru.begin(), sh.lru, it->second);
            return;
        }
        sh.used_bytes -= it->second->block.bytes->size();
        sh.lru.erase(it->second);
        sh.index.erase(it);
    }

    while (sh.used_bytes + entry_sz > sh.max_bytes && !sh.lru.empty()) {
        auto& victim = sh.lru.back();
        sh.used_bytes -= victim.block.bytes->size();
        sh.index.erase(victim.key);
        sh.lru.pop_back();
    }

    sh.lru.push_front(LruEntry{.key = key, .block = std::move(block)});
    sh.index[key] = sh.lru.begin();
    sh.used_bytes += entry_sz;
}

std::optional<CachedBlock> BlockCache::GetL2(std::string_view chunk_id, std::uint64_t block_idx) {
    if (opts_.l2_cache_dir.empty()) return std::nullopt;
    const std::string path = L2PathFor(chunk_id, block_idx);
    std::ifstream in(path, std::ios::binary);
    if (!in.is_open()) return std::nullopt;

    std::uint32_t magic = 0;
    std::uint64_t chunk_off = 0;
    std::uint64_t len = 0;
    in.read(reinterpret_cast<char*>(&magic), sizeof(magic));
    in.read(reinterpret_cast<char*>(&chunk_off), sizeof(chunk_off));
    in.read(reinterpret_cast<char*>(&len), sizeof(len));
    if (!in || magic != kL2Magic || len > opts_.block_bytes) {
        return std::nullopt;
    }

    auto vec = std::make_shared<std::vector<std::byte>>(static_cast<std::size_t>(len));
    if (len > 0) {
        in.read(reinterpret_cast<char*>(vec->data()), static_cast<std::streamsize>(len));
        if (!in) return std::nullopt;
    }
    return CachedBlock{.chunk_offset = chunk_off, .bytes = std::move(vec)};
}

void BlockCache::PutL2(std::string_view chunk_id,
                       std::uint64_t block_idx,
                       std::uint64_t chunk_offset,
                       std::span<const std::byte> data) {
    if (opts_.l2_cache_dir.empty() || data.size() > opts_.block_bytes) return;
    const std::string final_path = L2PathFor(chunk_id, block_idx);
    std::error_code ec;
    std::filesystem::create_directories(std::filesystem::path(final_path).parent_path(), ec);
    if (ec) return;

    const std::string tmp_path = final_path + ".tmp." +
                                 std::to_string(static_cast<std::uint64_t>(::getpid())) + "." +
                                 std::to_string(tmp_seq_.fetch_add(1, std::memory_order_relaxed));
    {
        std::ofstream out(tmp_path, std::ios::binary | std::ios::trunc);
        if (!out.is_open()) return;
        const std::uint32_t magic = kL2Magic;
        const std::uint64_t len = data.size();
        out.write(reinterpret_cast<const char*>(&magic), sizeof(magic));
        out.write(reinterpret_cast<const char*>(&chunk_offset), sizeof(chunk_offset));
        out.write(reinterpret_cast<const char*>(&len), sizeof(len));
        if (!data.empty()) {
            out.write(reinterpret_cast<const char*>(data.data()),
                      static_cast<std::streamsize>(data.size()));
        }
        out.flush();
        if (!out) {
            std::filesystem::remove(tmp_path, ec);
            return;
        }
    }
    std::filesystem::rename(tmp_path, final_path, ec);
    if (ec) {
        std::filesystem::remove(tmp_path, ec);
        return;
    }
    l2_writes_.fetch_add(1, std::memory_order_relaxed);
}

std::optional<CachedBlock> BlockCache::Get(std::string_view chunk_id,
                                           std::uint64_t block_idx,
                                           std::uint64_t need_offset,
                                           std::size_t need_len) {
    const std::string key = MakeKey(chunk_id, block_idx);
    const std::uint64_t need_end = need_offset + need_len;

    // 1. Check L1 DRAM sharded LRU.
    {
        auto& sh = *shards_[ShardFor(key)];
        std::lock_guard<std::mutex> lock(sh.mu);
        auto it = sh.index.find(key);
        if (it != sh.index.end()) {
            const auto& blk = it->second->block;
            if (blk.bytes && blk.chunk_offset <= need_offset &&
                blk.chunk_offset + blk.bytes->size() >= need_end) {
                sh.lru.splice(sh.lru.begin(), sh.lru, it->second);
                l1_hits_.fetch_add(1, std::memory_order_relaxed);
                return blk;
            }
        }
    }

    // 2. Check L2 local NVMe/directory cache (promote hit into L1).
    if (auto l2 = GetL2(chunk_id, block_idx); l2.has_value()) {
        if (l2->bytes && l2->chunk_offset <= need_offset &&
            l2->chunk_offset + l2->bytes->size() >= need_end) {
            l2_hits_.fetch_add(1, std::memory_order_relaxed);
            PutL1(key, *l2);
            return l2;
        }
    }

    misses_.fetch_add(1, std::memory_order_relaxed);
    return std::nullopt;
}

void BlockCache::Put(std::string_view chunk_id,
                     std::uint64_t block_idx,
                     std::uint64_t chunk_offset,
                     std::span<const std::byte> data) {
    auto vec = std::make_shared<std::vector<std::byte>>(data.begin(), data.end());
    PutL1(MakeKey(chunk_id, block_idx),
          CachedBlock{.chunk_offset = chunk_offset, .bytes = std::move(vec)});
    PutL2(chunk_id, block_idx, chunk_offset, data);
}

void BlockCache::ClearL1() {
    for (auto& sh_ptr : shards_) {
        std::lock_guard<std::mutex> lock(sh_ptr->mu);
        sh_ptr->lru.clear();
        sh_ptr->index.clear();
        sh_ptr->used_bytes = 0;
    }
}

CacheStats BlockCache::Stats() const {
    CacheStats st;
    st.l1_hits = l1_hits_.load(std::memory_order_relaxed);
    st.l2_hits = l2_hits_.load(std::memory_order_relaxed);
    st.misses = misses_.load(std::memory_order_relaxed);
    st.l2_writes = l2_writes_.load(std::memory_order_relaxed);
    for (const auto& sh_ptr : shards_) {
        std::lock_guard<std::mutex> lock(sh_ptr->mu);
        st.l1_bytes_used += sh_ptr->used_bytes;
    }
    return st;
}

}  // namespace ffsys::cache
