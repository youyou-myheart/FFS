#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace ffsys {

using Ino = std::uint64_t;
using Gen = std::uint64_t;
using Epoch = std::uint64_t;
using LeaseId = std::uint64_t;
using SpaceId = std::uint32_t;

inline constexpr Ino kRootIno = 1;
inline constexpr std::uint64_t kLogicalChunkSize = 64ULL * 1024ULL * 1024ULL;
inline constexpr std::uint64_t kMinStripeSize = 1ULL * 1024ULL * 1024ULL;       // 1 MiB
inline constexpr std::uint64_t kMaxStripeSize = 1024ULL * 1024ULL * 1024ULL;    // 1 GiB
inline constexpr std::uint32_t kMaxStripeCount = 128U;

// Per-file / per-directory configurable striping & concurrency policy (Lustre setstripe equivalent):
//   - stripe_count (M): number of parallel Segment Blob lanes per writer (default 1 = 1:1).
//   - stripe_size (chunk_size): logical slot size & target FStore Chunk capacity (default 64 MiB).
struct StripePolicy {
    std::uint32_t stripe_count = 1;
    std::uint64_t stripe_size = kLogicalChunkSize;
};
inline constexpr std::uint64_t kDefaultInlineMaxBytes = 4ULL * 1024ULL; // 4 KiB whole-file inline cap
inline constexpr std::uint32_t kDefaultDirSplitThreshold = 32768U;
inline constexpr std::uint32_t kTxBucketCount = 64U;
inline constexpr std::uint32_t kGcBucketCount = 64U;
inline constexpr std::size_t kFStoreChunkIdHexLen = 32U; // 128-bit FStore unified Chunk ID

enum class FileType : std::uint8_t {
    kUnknown = 0,
    kRegular = 1,
    kDirectory = 2,
    kSymlink = 3,
    kFifo = 4,
    kSocket = 5,
    kCharDev = 6,
    kBlockDev = 7,
};

enum class ConsistencyMode : std::uint8_t {
    kCto = 0,        // Close-to-Open (HPC default)
    kStrict = 1,     // Strong POSIX with Caps revocation
    kImmutable = 2,  // Read-only dataset, permanent client cache
};

enum class LayoutType : std::uint8_t {
    kInline = 0,
    kStriped = 1,
    kExtentTree = 2,
};

enum class ChunkState : std::uint8_t {
    kOpen = 0,
    kFrozen = 1,
    kSealed = 2,
};

enum class SpaceTier : std::uint8_t {
    kHotReplica = 0,
    kSmallPack = 1,
    kColdEc = 2,
    kMutableSpdk = 3,
};

enum class DirShardState : std::uint8_t {
    kStable = 0,
    kSplitting = 1,
};

// File capability bitmask (inspired by CephFS Caps / Lustre LDLM).
enum CapBits : std::uint32_t {
    kCapNone = 0,
    kCapStatRead = 1U << 0,    // Fs: cached stat/attr
    kCapStatWrite = 1U << 1,   // Fx: exclusive attr mutation
    kCapDataRead = 1U << 2,    // Fr: cached data read
    kCapDataWrite = 1U << 3,   // Fw: buffered data write
    kCapImmutable = 1U << 4,   // Fi: permanent immutable Frozen read cache
};

// Progressive File Layout (Lustre PFL) component covering [start_offset, end_offset).
// end_offset == 0 means unbounded (+infinity).
struct PflComponent {
    std::uint64_t start_offset = 0;
    std::uint64_t end_offset = 0;
    LayoutType layout_type = LayoutType::kStriped;
    std::uint32_t stripe_count = 1;
    std::uint64_t stripe_size = 64ULL * 1024ULL * 1024ULL;
    SpaceTier preferred_tier = SpaceTier::kHotReplica;
};

struct PflPolicy {
    std::vector<PflComponent> components;
};

struct InodeAttr {
    Ino ino = 0;
    FileType type = FileType::kUnknown;
    std::uint32_t mode = 0644;
    std::uint32_t uid = 0;
    std::uint32_t gid = 0;
    std::uint32_t nlink = 1;
    std::uint64_t size = 0;
    std::uint64_t atime_ns = 0;
    std::uint64_t mtime_ns = 0;
    std::uint64_t ctime_ns = 0;
    Gen generation = 1;
    LayoutType layout_type = LayoutType::kInline;
    bool immutable = false;
    std::uint64_t primary_blob_seq_id = 0;
    Epoch layout_epoch = 1;
    Gen next_extent_gen = 1;
    bool orphan = false;
    std::uint32_t dir_shard_count = 1;
    DirShardState dir_shard_state = DirShardState::kStable;
    std::uint32_t dir_splitting_to = 0;
    Ino parent_ino = 0;   // Directories only: parent pointer for cycle detection
    bool deleting = false; // Directories only: frozen before rmdir / rename overwrite
    std::uint32_t stripe_count = 1;                // 1:M parallel Segment Blob lanes per writer
    std::uint64_t stripe_size = kLogicalChunkSize; // Logical slot & target FStore Chunk capacity
};

struct DirBucketMeta {
    Ino dir_ino = 0;
    std::uint32_t bucket = 0;
    std::uint32_t shard_count = 1;
    Epoch epoch = 1;
    bool deleting = false;
};

struct Dentry {
    std::string name;
    Ino child_ino = 0;
    FileType type = FileType::kUnknown;
    Gen generation = 1;
    std::string pending_tx_id;
};

struct Extent {
    std::uint64_t file_offset = 0;
    std::uint64_t length = 0;
    Gen commit_gen = 0;
    std::string chunk_id;
    std::uint64_t chunk_offset = 0;
    std::uint64_t blob_seq_id = 0;
    SpaceId space_id = 0;
    ChunkState state = ChunkState::kOpen;
    std::uint32_t crc32c = 0;
    bool packed = false;
    bool is_hole = false;                // Shadow zero/truncate/punch-hole extent
    std::uint64_t logical_chunk_idx = 0; // file_offset / kLogicalChunkSize
};

enum class SegmentState : std::uint8_t {
    kActive = 0,   // Owned exclusively by one writer session holding FStore Blob lease
    kSealed = 1,   // Writer closed/rolled; no further chunks will be allocated
    kRetired = 2,  // Unreferenced; queued for DeleteBlob physical GC
};

struct FileSegment {
    std::uint64_t blob_seq_id = 0;
    SpaceId space_id = 0;
    SpaceTier tier = SpaceTier::kHotReplica;
    std::string blob_name;
    std::string owner_session_id;
    LeaseId lease_id = 0;
    std::uint64_t allocated_chunks = 0;
    SegmentState state = SegmentState::kActive;
    std::uint64_t created_at_ns = 0;
    std::uint64_t sealed_at_ns = 0;
};

struct SegmentIntent {
    std::string blob_name;
    SpaceTier tier = SpaceTier::kHotReplica;
    std::string owner_session_id;
    LeaseId lease_id = 0;
    std::uint64_t created_at_ns = 0;
};

enum class PosixLockType : std::uint8_t {
    kRead = 0,
    kWrite = 1,
};

struct PosixLock {
    std::string owner_id;
    std::string session_id;
    LeaseId lease_id = 0;
    std::uint64_t pid = 0;
    PosixLockType type = PosixLockType::kRead;
    std::uint64_t start = 0;
    std::uint64_t end = UINT64_MAX;  // Inclusive; UINT64_MAX means EOF
};

struct CapHolder {
    std::string session_id;
    LeaseId lease_id = 0;
    Gen lease_generation = 0;
    std::uint32_t cap_mask = kCapNone;
    std::uint64_t range_start = 0;
    std::uint64_t range_end = UINT64_MAX;  // Inclusive; UINT64_MAX = whole file / EOF
    std::uint64_t granted_at_ns = 0;
    std::uint64_t expires_at_ns = 0;       // 0 = no explicit TTL expiry
};

struct CapsState {
    Epoch epoch = 0;
    std::vector<CapHolder> holders;
};

struct CapAcquireResult {
    bool granted = false;
    Epoch epoch = 0;
    std::uint32_t granted_mask = kCapNone;
    std::uint64_t granted_start = 0;
    std::uint64_t granted_end = UINT64_MAX;
    std::uint64_t group_revision = 0;
    std::vector<CapHolder> conflicting_holders;
};

enum class CrossTxnState : std::uint8_t {
    kPreparing = 0,
    kCommitted = 1,
    kAborted = 2,
};

struct CrossTxnIntent {
    std::string tx_id;
    CrossTxnState state = CrossTxnState::kPreparing;
    Ino src_parent_ino = 0;
    std::uint32_t src_bucket = 0;
    std::string src_name;
    Ino dst_parent_ino = 0;
    std::uint32_t dst_bucket = 0;
    std::string dst_name;
    Ino target_ino = 0;
    FileType target_type = FileType::kUnknown;
    Ino replaced_ino = 0;
    FileType replaced_type = FileType::kUnknown;
    std::string orig_src_dentry;
    std::string locked_src_dentry;
    bool holds_dir_lock = false;
};

}  // namespace ffsys
