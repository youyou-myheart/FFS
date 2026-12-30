#pragma once

#include "backend/interfaces.hpp"
#include "cache/block_cache.hpp"
#include "common/buffer_pool.hpp"
#include "common/status.hpp"
#include "common/types.hpp"
#include "data/pfl_layout.hpp"
#include "meta/meta_engine.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>

namespace ffsys::data {

struct FileDataOptions {
    std::uint64_t inline_max_bytes = kDefaultInlineMaxBytes;  // Default 4 KiB whole-file inline cap
    std::size_t max_rpc_bytes = 8ULL * 1024ULL * 1024ULL;     // FStore single RPC append/read cap
    SpaceTier default_tier = SpaceTier::kHotReplica;
    bool freeze_on_commit = true;   // Freeze closed chunks for fast single-replica read
    int max_chunk_roll_retries = 2; // Fail-fast chunk rolling within segment on replica failure
    std::uint32_t default_preallocate_chunks = 8;
    std::uint32_t default_refill_chunks = 8;
};

struct WriteOptions {
    // When non-zero, uses lock-free detached extent commit (N-to-1 parallel checkpoint mode)
    // avoiding CAS contention on ino:<ino>/attr; caller calls FlushBarrier() at barrier.
    Gen detached_commit_gen = 0;
    SpaceTier tier = SpaceTier::kHotReplica;
};

struct WriteSessionOptions {
    SpaceTier tier = SpaceTier::kHotReplica;
    std::uint32_t preallocate_chunks = 0;  // 0 => use FileDataOptions::default_preallocate_chunks
    std::uint32_t refill_chunks = 0;       // 0 => use FileDataOptions::default_refill_chunks
    LeaseId lease_id = 0;
    // Optional overrides for per-writer 1:M parallelism and chunk size (0 => inherit from InodeAttr).
    std::uint32_t stripe_count = 0;
    std::uint64_t stripe_size = 0;
    // When true, appends consecutive writes into the same open Chunk inside this session's
    // Segment Blob until full or Flush()/Close(), minimizing chunk count on small sequential writes.
    bool pack_writes_in_open_chunk = false;
    // When true (typically paired with pack_writes_in_open_chunk = true), aggregates contiguous
    // writes up to write_buffer_bytes before streaming large Append RPCs and defers
    // CommitExtentsBatch until chunk rollover or Flush()/Close().
    bool defer_extent_commit = false;
    std::size_t write_buffer_bytes = 4ULL * 1024ULL * 1024ULL;
    // Maximum concurrent in-flight chunk writes pipelined across FServers when
    // defer_extent_commit == true (1 = synchronous, 4..8 = async double/multi-buffered pipeline).
    std::uint32_t max_inflight_writes = 4;
};

class FileDataEngine;

// Exclusive single-writer handle implementing the 1:W File-Writer Segment Blob mapping:
//   - Lazily creates at most ONE FStore Segment Blob for this (file, writer_session) pair
//     using crash-safe seg_intent/<blob_name> -> CreateBlob -> seg/<blob_seq_id>.
//   - Reuses the same Segment Blob via AllocateMoreChunks(blob_seq_id, batch), so single-writer
//     files degenerate cleanly to 1 File : 1 Blob while N-to-1 parallel writers hold disjoint
//     Segment Blobs with zero FStore Blob Lease contention.
//   - Seals the Segment Blob on Close() so Truncate/Unlink/Compaction can safely DeleteBlob.
class FileWriteSession {
public:
    FileWriteSession(FileDataEngine& engine,
                     Ino ino,
                     std::string session_id,
                     WriteSessionOptions opts = {});
    ~FileWriteSession();

    FileWriteSession(const FileWriteSession&) = delete;
    FileWriteSession& operator=(const FileWriteSession&) = delete;

    Result<std::size_t> Write(std::uint64_t offset,
                              std::span<const std::byte> data,
                              Gen detached_commit_gen = 0);

    Result<std::size_t> WriteString(std::uint64_t offset,
                                    std::string_view data,
                                    Gen detached_commit_gen = 0);

    // Freezes any active open chunk so all written data is immediately Frozen-readable.
    Status Flush();

    // Flushes any active chunk and marks this Segment Blob SEALED in MetaEngine.
    Status Close();

    Ino ino() const noexcept { return ino_; }
    const std::string& session_id() const noexcept { return session_id_; }
    std::uint64_t blob_seq_id() const noexcept;
    std::vector<std::uint64_t> blob_seq_ids() const;
    std::uint64_t allocated_chunks() const noexcept;
    std::uint32_t stripe_count() const noexcept { return effective_stripe_count_; }
    std::uint64_t stripe_size() const noexcept { return effective_stripe_size_; }
    bool HasPendingWrites() const noexcept;
    bool is_closed() const noexcept { return closed_; }

private:
    struct BlobLane {
        std::uint32_t lane_idx = 0;
        std::uint64_t blob_seq_id = 0;
        SpaceId space_id = 0;
        std::string blob_name;
        std::uint64_t allocated_chunks = 0;
        std::deque<backend::AllocatedChunk> ready_chunks;
        std::optional<backend::AllocatedChunk> active_chunk;
        std::uint64_t active_chunk_offset = 0;
        // Zero-copy aligned write coalescing buffer (used when defer_extent_commit == true).
        BufferHandle write_buf;
        std::size_t write_buf_len = 0;
        std::uint64_t write_buf_file_offset = 0;
    };

    void EnsureLanesInitialized(const InodeAttr& attr);
    std::uint32_t LaneIndexForOffset(std::uint64_t file_offset) const noexcept;
    Status EnsureLaneSegmentCreated(BlobLane& lane);
    Result<backend::AllocatedChunk> TakeNextChunk(BlobLane& lane);
    Result<std::vector<backend::AllocatedChunk>> TakeChunkBatch(BlobLane& lane, std::size_t count);
    Status ReapOneInflight();
    Status ReapAllInflight();
    Status SubmitAsyncChunkBuffer(BlobLane& lane,
                                  std::uint64_t file_offset,
                                  BufferHandle buf,
                                  std::size_t len);
    Status DrainLaneBuffer(BlobLane& lane);
    Status FlushLane(BlobLane& lane);
    void RecordPendingExtent(Extent ext);
    Status CommitPendingExtents();
    Result<Extent> WritePayloadToChunk(const backend::AllocatedChunk& initial_chunk,
                                       std::uint64_t file_offset,
                                       std::span<const std::byte> payload);
    Result<Extent> WriteOwnedBufferToChunk(const backend::AllocatedChunk& ch,
                                           std::uint64_t file_offset,
                                           BufferHandle buf,
                                           std::size_t len);
    Result<Extent> WriteSlotPayload(std::uint64_t file_offset,
                                    std::span<const std::byte> payload);

    FileDataEngine& engine_;
    Ino ino_ = 0;
    std::string session_id_;
    WriteSessionOptions opts_;

    std::uint32_t effective_stripe_count_ = 1;
    std::uint64_t effective_stripe_size_ = kLogicalChunkSize;
    std::optional<InodeAttr> cached_attr_;
    std::vector<BlobLane> lanes_;
    std::deque<AsyncTask<Result<Extent>>> inflight_writes_;
    std::vector<Extent> pending_extents_;
    std::uint64_t pending_max_size_ = 0;
    Gen pending_detached_gen_ = 0;
    bool closed_ = false;
};

// End-to-end file data plane connecting MetaEngine + IChunkEngine + IBufferPool + ExtentMap.
// Enforces the layered File <-> FStore Blob mapping:
//   - <= inline_max_bytes (4 KiB): 0 Blobs (whole-file Inline), atomically promoted on growth
//   - > inline_max_bytes: fixed 64 MiB logical chunk slots backed by 1:W File-Writer Segment Blobs,
//     8 MiB chunked async I/O, zero-filled holes, fail-fast chunk rolling, and detached N-to-1 writes.
class FileDataEngine {
public:
    FileDataEngine(meta::MetaEngine& meta,
                   backend::IChunkEngine& chunks,
                   IBufferPool& pool,
                   FileDataOptions opts = {},
                   cache::BlockCache* cache = nullptr);

    void SetBlockCache(cache::BlockCache* cache) noexcept { cache_ = cache; }
    cache::BlockCache* BlockCache() const noexcept { return cache_; }

    // Preloads all Frozen blocks of a file into L1/L2 cache (implements `ffs cache warmup`).
    Result<std::uint64_t> WarmupFile(Ino ino);

    // Opens a dedicated single-writer Segment Blob session for this file (recommended for
    // multi-write streams and N-to-1 parallel GPU ranks: 1 writer = 1 Segment Blob).
    std::unique_ptr<FileWriteSession> OpenWriteSession(Ino ino,
                                                       std::string session_id,
                                                       WriteSessionOptions opts = {});

    // Stateless one-shot write convenience wrapper (creates and seals a transient write session).
    Result<std::size_t> Write(Ino ino,
                              std::uint64_t offset,
                              std::span<const std::byte> data,
                              WriteOptions wopts = {});

    Result<std::size_t> WriteString(Ino ino,
                                    std::uint64_t offset,
                                    std::string_view data,
                                    WriteOptions wopts = {});

    Result<BufferHandle> Read(Ino ino, std::uint64_t offset, std::size_t length);

    Result<std::string> ReadString(Ino ino, std::uint64_t offset, std::size_t length);

    // Advances logical size once after N-to-1 parallel detached writes finish.
    Status FlushBarrier(Ino ino, std::uint64_t min_file_size);

private:
    friend class FileWriteSession;

    std::uint64_t NextOpSeq() noexcept { return op_seq_.fetch_add(1, std::memory_order_relaxed); }
    const std::string& InstanceId() const noexcept { return instance_id_; }

    meta::MetaEngine& meta_;
    backend::IChunkEngine& chunks_;
    IBufferPool& pool_;
    FileDataOptions opts_;
    cache::BlockCache* cache_ = nullptr;
    std::string instance_id_;
    std::atomic<std::uint64_t> op_seq_{1};
};

}  // namespace ffsys::data
