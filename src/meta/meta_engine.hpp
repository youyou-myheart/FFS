#pragma once

#include "backend/interfaces.hpp"
#include "common/status.hpp"
#include "common/types.hpp"

#include <atomic>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace ffsys::meta {

struct FormatOptions {
    std::string fs_name = "default";
    std::uint64_t inline_max_bytes = kDefaultInlineMaxBytes;
    std::uint32_t dir_split_threshold = kDefaultDirSplitThreshold;
    ConsistencyMode default_consistency = ConsistencyMode::kCto;
};

enum SetAttrMask : std::uint32_t {
    kSetAttrNone = 0,
    kSetAttrMode = 1U << 0,
    kSetAttrUid = 1U << 1,
    kSetAttrGid = 1U << 2,
    kSetAttrAtime = 1U << 3,
    kSetAttrMtime = 1U << 4,
    kSetAttrSize = 1U << 5,
};

struct SetAttrRequest {
    std::uint32_t mask = kSetAttrNone;
    std::uint32_t mode = 0;
    std::uint32_t uid = 0;
    std::uint32_t gid = 0;
    std::uint64_t atime_ns = 0;
    std::uint64_t mtime_ns = 0;
    std::uint64_t size = 0;
};

struct StatFsInfo {
    std::uint64_t total_bytes = 1ULL << 50;  // 1 PiB virtual cluster view until FMaster capacity wired
    std::uint64_t free_bytes = 1ULL << 50;
    std::uint64_t total_inodes = 1ULL << 32;
    std::uint64_t free_inodes = 1ULL << 32;
    std::uint32_t block_size = 65536;
    std::uint32_t max_name_len = 255;
};

struct MetaCacheOptions {
    bool enabled = false;
    std::uint64_t ttl_ms = 1000;
    std::size_t max_inodes = 65536;
    std::size_t max_dentries = 131072;
};

struct MetaCacheStats {
    std::uint64_t attr_hits = 0;
    std::uint64_t attr_misses = 0;
    std::uint64_t dentry_hits = 0;
    std::uint64_t dentry_misses = 0;
    std::uint64_t invalidations = 0;
};

// Portable POSIX fallocate flag bits (matching Linux <linux/falloc.h>).
inline constexpr int kFallocFlKeepSize = 0x01;
inline constexpr int kFallocFlPunchHole = 0x02;
inline constexpr int kFallocFlZeroRange = 0x10;

// Core POSIX metadata state machine built strictly on single-route-key CAS
// (avoiding cross-shard transactions on all hot paths).
class MetaEngine {
public:
    explicit MetaEngine(backend::IMetaStore& store, std::string client_id = "client-0");

    Status Format(const FormatOptions& opts);

    Result<InodeAttr> GetAttr(Ino ino);
    Result<InodeAttr> SetAttr(Ino ino, const SetAttrRequest& req);
    // Configures Lustre-style per-file / per-directory striping (1:M parallel Segment Blob lanes
    // and variable logical/FStore chunk_size). Directories pass their policy down to newly created
    // children; regular files may update stripe_count anytime and stripe_size before writing data.
    Status SetStripe(Ino ino, const StripePolicy& policy);
    Result<StripePolicy> GetStripe(Ino ino);
    Result<StatFsInfo> StatFs();
    Result<Dentry> Lookup(Ino parent_ino, std::string_view name);

    // POSIX extended attributes stored under ino:<ino>/x/<name>.
    // flags: 0 = create/replace, 1 = create-only (EEXIST), 2 = replace-only (ENOENT).
    Status SetXattr(Ino ino, std::string_view name, std::string_view value, int flags = 0);
    Result<std::string> GetXattr(Ino ino, std::string_view name);
    Status RemoveXattr(Ino ino, std::string_view name);
    Result<std::vector<std::string>> ListXattr(Ino ino);
    Result<std::vector<Dentry>> Readdir(Ino dir_ino);

    Result<InodeAttr> Mkdir(Ino parent_ino, std::string_view name, std::uint32_t mode = 0755);
    Result<InodeAttr> Create(Ino parent_ino, std::string_view name, std::uint32_t mode = 0644);
    Result<InodeAttr> Symlink(Ino parent_ino, std::string_view name, std::string_view target);
    Result<std::string> Readlink(Ino ino);

    Status Link(Ino target_ino, Ino dst_parent_ino, std::string_view dst_name);
    Status Unlink(Ino parent_ino, std::string_view name);
    Status Rmdir(Ino parent_ino, std::string_view name);

    // Open/Close reference tracking supporting POSIX unlink-while-open semantics.
    Status OpenFile(Ino ino, std::string_view session_id);
    Status CloseFile(Ino ino, std::string_view session_id);

    // Same-dir same-bucket: single-group atomic CAS (1 RTT).
    // Cross-dir / cross-bucket: crash-recoverable Intent state machine with cycle
    // detection and directory freeze protection.
    Status Rename(Ino src_parent, std::string_view src_name,
                  Ino dst_parent, std::string_view dst_name);

    // Scans tx:<0..63> and deterministically rolls forward or rolls back any
    // unfinished cross-group Rename intents left behind by crashed clients.
    Result<std::size_t> RecoverPendingIntents();

    // Inline small-file data stored directly in ino:<ino>/inline.
    Status PutInline(Ino ino, std::string_view data);
    Result<std::string> GetInline(Ino ino);

    // Extent commits (automatically split across fixed 64 MiB logical chunk slots),
    // batch commits, lock-free N-to-1 detached slot commits, lossless range queries,
    // whole-file inline promotion, logical truncation with zero-shadowing, and hole punching.
    Result<Gen> CommitExtent(Ino ino, Extent extent, std::uint64_t new_file_size);
    Result<Gen> CommitExtentsBatch(Ino ino, std::vector<Extent> extents, std::uint64_t min_file_size);
    // N-to-1 parallel checkpoint fast path: writes ext/<slot>/<caller_commit_gen>
    // without contending on ino:<ino>/attr CAS; caller advances size once at Barrier.
    Status CommitExtentDetached(Ino ino,
                                Extent extent,
                                Gen caller_commit_gen,
                                std::uint64_t stripe_size = 0);
    Status AdvanceFileSize(Ino ino, std::uint64_t min_file_size);
    // Atomically promotes an inline file out to Chunk storage, deleting ino:<ino>/inline.
    Result<Gen> PromoteInlineToExtent(Ino ino, Extent extent, std::uint64_t new_file_size);

    Result<std::vector<Extent>> ListExtents(Ino ino);
    Result<std::vector<Extent>> ListExtentsInRange(Ino ino,
                                                   std::uint64_t offset,
                                                   std::uint64_t length,
                                                   std::uint64_t stripe_size = 0);
    Status Truncate(Ino ino, std::uint64_t new_size);
    Status PunchHole(Ino ino, std::uint64_t offset, std::uint64_t length);
    Status Fallocate(Ino ino, int mode, std::uint64_t offset, std::uint64_t length);
    Status CheckAccess(Ino ino, std::uint32_t uid, std::uint32_t gid, int access_mask);

    // Online dynamic directory hash sharding (e.g. 1 -> 8 -> 64 -> 256 buckets).
    // Safe & resumable: transitions dir to SPLITTING (dual-lookup), migrates entries
    // in batches without cross-shard transactions, then flips to STABLE(target_shards).
    Status SplitDirectory(Ino dir_ino, std::uint32_t target_shards);

    // Linearizable single-group POSIX byte-range locks (fcntl F_GETLK/F_SETLK/F_SETLKW & flock).
    Result<std::optional<PosixLock>> GetPosixLock(Ino ino, const PosixLock& query);
    Status SetPosixLock(Ino ino, const PosixLock& lock, bool unlock = false);
    Status SetPosixLockBlocking(Ino ino, const PosixLock& lock, std::uint32_t timeout_ms = 10000);
    Status ReleaseOwnerLocks(Ino ino, std::string_view owner_id);
    Result<std::vector<PosixLock>> ListPosixLocks(Ino ino);

    // Distributed Range-Caps capability negotiation (Fs/Fx/Fr/Fw/Fi) under ino:<ino>/caps.
    // Supports Lustre-LDLM-style byte-range grants, Lock Expansion when uncontended,
    // sub-range Shrink/Split on release, and active FMeta Watch/Notify Revoke coordination.
    Result<CapAcquireResult> AcquireCaps(Ino ino,
                                         const CapHolder& requester,
                                         bool allow_expansion = true);
    Result<CapAcquireResult> AcquireCapsWithRevoke(Ino ino,
                                                   const CapHolder& requester,
                                                   std::uint32_t timeout_ms = 3000,
                                                   bool allow_expansion = true);
    Status ReleaseCaps(Ino ino,
                       std::string_view session_id,
                       std::uint32_t release_mask = 0xFFFFFFFFU,
                       std::uint64_t range_start = 0,
                       std::uint64_t range_end = UINT64_MAX);
    Result<CapsState> GetCapsState(Ino ino);

    // Structured payload for FMeta BeginNotify/Watch Range-Cap revoke messages.
    struct CapRevokeMessage {
        Ino ino = 0;
        std::uint64_t range_start = 0;
        std::uint64_t range_end = UINT64_MAX;
        std::uint32_t revoke_mask = kCapNone;
    };
    static std::string EncodeCapRevokeMessage(const CapRevokeMessage& msg);
    static bool DecodeCapRevokeMessage(std::string_view raw, CapRevokeMessage& out);
    static std::string CapRevokeTopic(Ino ino);

    // Exposes underlying store for coordination/Watch loops (e.g. FuseFrontend revoke listener).
    backend::IMetaStore& Store() noexcept { return store_; }

    // Caps-driven client-side metadata cache (sub-microsecond GetAttr & Lookup).
    void ConfigureMetaCache(MetaCacheOptions opts);
    MetaCacheStats GetMetaCacheStats() const;
    void InvalidateInodeMetaCache(Ino ino);
    void InvalidateDentryMetaCache(Ino parent_ino, std::string_view name);
    void InvalidateAllMetaCache();

    // Directory shard metadata cache metrics (1-RTT Lookup optimization).
    std::uint64_t DirCacheHits() const noexcept { return dir_cache_hits_.load(std::memory_order_relaxed); }
    std::uint64_t DirCacheMisses() const noexcept { return dir_cache_misses_.load(std::memory_order_relaxed); }
    void InvalidateDirCache(Ino dir_ino);

    // 1:W File-Writer Segment Blob lifecycle under ino:<ino> (seg/* & seg_intent/*).
    Status RecordSegmentIntent(Ino ino, const SegmentIntent& intent);
    Status ClearSegmentIntent(Ino ino, std::string_view blob_name);
    Status RegisterSegment(Ino ino, const FileSegment& segment);
    Status SealSegment(Ino ino, std::uint64_t blob_seq_id, std::uint64_t allocated_chunks);
    Result<std::vector<FileSegment>> ListSegments(Ino ino);
    Result<std::vector<SegmentIntent>> ListSegmentIntents(Ino ino);
    // Crash recovery & safe space reclamation for abandoned/unreferenced Segment Blobs.
    Result<std::size_t> RecoverAbandonedSegmentIntents(Ino ino, backend::IChunkEngine& chunks);
    Result<std::size_t> ReclaimUnreferencedSealedSegments(Ino ino);
    // Atomically swaps old fragmented extents with compacted extents if no concurrent extent
    // commit occurred (verified via attr.next_extent_gen == expected_next_extent_gen).
    Status ReplaceExtentsForCompaction(Ino ino,
                                       Gen expected_next_extent_gen,
                                       const std::vector<Extent>& old_extents,
                                       std::vector<Extent> new_extents);

    // Inspection & execution helpers for GC worker & verification tests.
    Result<std::vector<std::uint64_t>> ListPendingBlobGcs();
    Result<std::size_t> DrainPendingBlobGcs(backend::IChunkEngine& chunks);
    Result<std::vector<Ino>> ListPendingOrphanGcs();

    // Test hook: allows deterministic crash-recovery testing by simulating client crash
    // before or after the cross-directory rename Commit Point.
    enum class RenameFaultPoint : std::uint8_t {
        kNone = 0,
        kAfterLockSrcBeforeDst = 1,
        kAfterDstCommitBeforeCleanup = 2,
    };
    void SetRenameFaultPointForTest(RenameFaultPoint point) { rename_fault_point_ = point; }

private:
    Result<Ino> AllocateIno();
    std::string NextRequestId(std::string_view tag);
    static std::uint64_t NowNs();

    Result<std::pair<DirBucketMeta, std::string>> GetDirBucketMeta(Ino dir_ino,
                                                                   std::uint32_t bucket);
    Status InitDirBucketMeta(Ino dir_ino, std::uint32_t bucket, std::uint32_t shard_count);
    Status FreezeEmptyDirectory(Ino dir_ino);
    Status UnfreezeDirectory(Ino dir_ino);
    Status DestroyFrozenDirectory(Ino dir_ino);

    Status AcquireDirRenameLock(std::string_view tx_id);
    Status ReleaseDirRenameLock(std::string_view tx_id);
    Status CheckNoCycle(Ino moving_dir_ino, Ino dst_parent_ino);
    Status UpdateDirectoryParent(Ino dir_ino, Ino new_parent_ino);

    Status CreateInodeAndDentry(Ino parent_ino,
                                std::string_view name,
                                FileType type,
                                std::uint32_t mode,
                                std::optional<std::string_view> symlink_target,
                                InodeAttr* out_attr);
    Status DecrementNlink(Ino ino);
    Status AdjustNlink(Ino ino, std::int32_t delta, bool reject_directory);
    Result<bool> HasActiveOpens(Ino ino);
    Status ReclaimInode(Ino ino);
    Status EnqueueBlobGc(std::uint64_t blob_seq_id);

    Status RenameSameBucket(Ino dir_ino, std::uint32_t bucket,
                            std::string_view src_name, std::string_view dst_name);
    Status RenameCrossGroup(Ino src_parent, std::uint32_t src_bucket, std::string_view src_name,
                            Ino dst_parent, std::uint32_t dst_bucket, std::string_view dst_name);
    Status FinishCommittedIntent(const CrossTxnIntent& intent);
    Status RollbackPreparingIntent(const CrossTxnIntent& intent);

    backend::IMetaStore& store_;
    std::string client_id_;
    std::atomic<std::uint64_t> req_seq_{1};
    RenameFaultPoint rename_fault_point_ = RenameFaultPoint::kNone;

    struct DirRoutingInfo {
        std::uint32_t shard_count = 1;
        DirShardState state = DirShardState::kStable;
        std::uint32_t splitting_to = 0;
        std::uint32_t stripe_count = 1;
        std::uint64_t stripe_size = kLogicalChunkSize;

        std::uint32_t WriteShardCount() const noexcept {
            return (state == DirShardState::kSplitting && splitting_to > shard_count)
                       ? splitting_to
                       : shard_count;
        }
        std::uint32_t ActiveBucketCount() const noexcept {
            return std::max(shard_count, WriteShardCount());
        }
    };

    Result<DirRoutingInfo> ResolveDirRouting(Ino dir_ino);
    Result<std::uint32_t> ResolveDirShardCount(Ino dir_ino);
    void CacheDirShardCount(Ino dir_ino,
                            std::uint32_t shard_count,
                            std::uint32_t stripe_count = 1,
                            std::uint64_t stripe_size = kLogicalChunkSize);

    // Client-local batched Inode ID range allocator (4096 IDs per superblock CAS).
    std::mutex ino_mu_;
    Ino ino_next_ = 0;
    Ino ino_limit_ = 0;

    // Client-local directory shard & default stripe cache (eliminates redundant GetAttr on hot Lookup/Create).
    struct DirCacheEntry {
        std::uint32_t shard_count = 1;
        std::uint32_t stripe_count = 1;
        std::uint64_t stripe_size = kLogicalChunkSize;
    };
    std::mutex dir_cache_mu_;
    std::unordered_map<Ino, DirCacheEntry> dir_shard_cache_;
    std::atomic<std::uint64_t> dir_cache_hits_{0};
    std::atomic<std::uint64_t> dir_cache_misses_{0};

    // Caps-driven client-side metadata cache (bounded TTL + instant local-mutation invalidation).
    struct CachedAttrEntry {
        InodeAttr attr;
        std::uint64_t expires_ns = 0;
    };
    struct CachedDentryEntry {
        Dentry dentry;
        std::uint64_t expires_ns = 0;
    };
    struct CachedExtentsEntry {
        std::vector<Extent> extents;
        std::uint64_t expires_ns = 0;
    };
    mutable std::mutex meta_cache_mu_;
    MetaCacheOptions meta_cache_opts_;
    std::unordered_map<Ino, CachedAttrEntry> inode_cache_;
    std::unordered_map<std::string, CachedDentryEntry> dentry_cache_;
    std::unordered_map<Ino, std::unordered_map<std::uint64_t, CachedExtentsEntry>> extent_cache_;
    std::atomic<std::uint64_t> meta_attr_hits_{0};
    std::atomic<std::uint64_t> meta_attr_misses_{0};
    std::atomic<std::uint64_t> meta_dentry_hits_{0};
    std::atomic<std::uint64_t> meta_dentry_misses_{0};
    std::atomic<std::uint64_t> meta_invalidations_{0};
};

}  // namespace ffsys::meta
