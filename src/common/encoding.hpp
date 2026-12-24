#pragma once

#include "common/types.hpp"

#include <cstdint>
#include <string>
#include <string_view>

namespace ffsys {

// Fixed-width big-endian lowercase hex encoding ensures lexicographical order
// matches numerical order across FMeta ScanKV range queries.
inline std::string EncodeBe64Hex(std::uint64_t value) {
    static constexpr char kHex[] = "0123456789abcdef";
    std::string out(16, '0');
    for (int i = 15; i >= 0; --i) {
        out[static_cast<std::size_t>(i)] = kHex[value & 0xFU];
        value >>= 4U;
    }
    return out;
}

inline std::string EncodeBe32Hex(std::uint32_t value) {
    static constexpr char kHex[] = "0123456789abcdef";
    std::string out(8, '0');
    for (int i = 7; i >= 0; --i) {
        out[static_cast<std::size_t>(i)] = kHex[value & 0xFU];
        value >>= 4U;
    }
    return out;
}

// Encodes a 128-bit FStore unified Chunk ID (shard:20 | local_seq:44 | space:8 | index:56)
// as 32 lowercase hex characters matching FStore chunkstore::ChunkId::str().
inline std::string EncodeFStoreChunkId128(std::uint32_t shard_id,
                                          std::uint64_t local_seq,
                                          std::uint8_t space_id,
                                          std::uint64_t index56) {
    constexpr std::uint64_t kSeqMask = (1ULL << 44U) - 1ULL;
    constexpr std::uint64_t kIdxMask = (1ULL << 56U) - 1ULL;
    const std::uint64_t high = (static_cast<std::uint64_t>(shard_id & 0xFFFFFU) << 44U) | (local_seq & kSeqMask);
    const std::uint64_t low = (static_cast<std::uint64_t>(space_id) << 56U) | (index56 & kIdxMask);
    return EncodeBe64Hex(high) + EncodeBe64Hex(low);
}

inline bool IsValidFStoreChunkId128(std::string_view id) noexcept {
    if (id.size() != kFStoreChunkIdHexLen) return false;
    for (char c : id) {
        const bool ok = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
        if (!ok) return false;
    }
    return true;
}

// Versioned deterministic FNV-1a + SplitMix64 finalizer (independent of std::hash).
inline std::uint64_t StableHash64(std::string_view input) noexcept {
    std::uint64_t h = 14695981039346656037ULL;
    for (unsigned char c : input) {
        h ^= static_cast<std::uint64_t>(c);
        h *= 1099511628211ULL;
    }
    h = (h ^ (h >> 30U)) * 0xbf58476d1ce4e5b9ULL;
    h = (h ^ (h >> 27U)) * 0x94d049bb133111ebULL;
    return h ^ (h >> 31U);
}

inline std::uint32_t DirBucketFor(std::string_view name, std::uint32_t shard_count) noexcept {
    if (shard_count <= 1U) return 0U;
    return static_cast<std::uint32_t>(StableHash64(name) % shard_count);
}

inline std::uint32_t TxBucketFor(std::string_view tx_id) noexcept {
    return static_cast<std::uint32_t>(StableHash64(tx_id) % kTxBucketCount);
}

inline std::uint32_t GcBucketFor(std::uint64_t id) noexcept {
    std::uint64_t x = id;
    x = (x ^ (x >> 30U)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27U)) * 0x94d049bb133111ebULL;
    x ^= (x >> 31U);
    return static_cast<std::uint32_t>(x % kGcBucketCount);
}

// Canonical FMeta route_key builders.
struct RouteKeys {
    static std::string Super() { return "fs:super"; }

    static std::string Dir(Ino dir_ino, std::uint32_t bucket = 0) {
        return "dir:" + EncodeBe64Hex(dir_ino) + ":" + EncodeBe32Hex(bucket);
    }

    static std::string InoGroup(Ino ino) {
        return "ino:" + EncodeBe64Hex(ino);
    }

    static std::string Tx(std::uint32_t bucket) {
        return "tx:" + EncodeBe32Hex(bucket % kTxBucketCount);
    }

    static std::string Gc(std::uint32_t bucket) {
        return "gc:" + EncodeBe32Hex(bucket % kGcBucketCount);
    }
};

// Canonical keys within each route_key domain.
struct MetaKeys {
    static std::string SuperMeta() { return "super/meta"; }
    static std::string NextIno() { return "super/next_ino"; }
    static std::string DirRenameLock() { return "super/dir_rename_lock"; }

    static std::string DirMeta() { return "meta"; }
    static std::string DentryPrefix() { return "d/"; }
    static std::string Dentry(std::string_view name) {
        std::string key;
        key.reserve(2 + name.size());
        key.append("d/");
        key.append(name);
        return key;
    }

    static std::string InodeAttr() { return "attr"; }
    static std::string OrphanMark() { return "orphan"; }
    static std::string InlineData() { return "inline"; }
    static std::string SymlinkTarget() { return "sym"; }
    static std::string Caps() { return "caps"; }

    // Fixed 64 MiB logical chunk slot indexing: extents never cross a slot boundary.
    static std::string ExtentPrefix() { return "ext/"; }
    static std::string ExtentSlotPrefix(std::uint64_t logical_chunk_idx) {
        return "ext/" + EncodeBe64Hex(logical_chunk_idx) + "/";
    }
    static std::string Extent(std::uint64_t logical_chunk_idx, Gen commit_gen) {
        return "ext/" + EncodeBe64Hex(logical_chunk_idx) + "/" + EncodeBe64Hex(commit_gen);
    }

    // 1:W File-Writer Segment Blobs & crash-recovery intents under ino:<ino>.
    static std::string SegmentPrefix() { return "seg/"; }
    static std::string Segment(std::uint64_t blob_seq_id) {
        return "seg/" + EncodeBe64Hex(blob_seq_id);
    }
    static std::string SegmentIntentPrefix() { return "seg_intent/"; }
    static std::string SegmentIntent(std::string_view blob_name) {
        std::string key;
        key.reserve(11 + blob_name.size());
        key.append("seg_intent/");
        key.append(blob_name);
        return key;
    }

    static std::string XattrPrefix() { return "x/"; }
    static std::string Xattr(std::string_view name) {
        std::string key;
        key.reserve(2 + name.size());
        key.append("x/");
        key.append(name);
        return key;
    }

    static std::string OpenPrefix() { return "open/"; }
    static std::string OpenRef(std::string_view session_id) {
        std::string key;
        key.reserve(5 + session_id.size());
        key.append("open/");
        key.append(session_id);
        return key;
    }

    static std::string LockPrefix() { return "lock/"; }
    static std::string PosixLockTable() { return "locks"; }
    static std::string TxPrefix() { return "tx/"; }
    static std::string TxIntent(std::string_view tx_id) {
        std::string key;
        key.reserve(3 + tx_id.size());
        key.append("tx/");
        key.append(tx_id);
        return key;
    }

    static std::string OrphanGcPrefix() { return "gc/orphan/"; }
    static std::string OrphanGc(Ino ino) {
        return "gc/orphan/" + EncodeBe64Hex(ino);
    }

    static std::string BlobGcPrefix() { return "gc/blob/"; }
    static std::string BlobGc(std::uint64_t seq_id) {
        return "gc/blob/" + EncodeBe64Hex(seq_id);
    }
};

}  // namespace ffsys
