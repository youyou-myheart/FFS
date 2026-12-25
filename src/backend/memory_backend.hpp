#pragma once

#include "backend/interfaces.hpp"

#include <atomic>
#include <condition_variable>
#include <map>
#include <mutex>
#include <unordered_map>

namespace ffsys::backend {

// High-fidelity in-memory reference implementation of FStore FMeta semantics.
// Strictly enforces:
//   - Single route_key atomicity (no hidden cross-group transactions)
//   - Optimistic group_revision conflict checking on Scan
//   - request_id idempotent deduplication with conflict detection
//   - Lease guard validation against revoked/expired leases
class InMemoryMetaStore final : public IMetaStore {
public:
    std::uint64_t Capabilities() const noexcept override {
        return kCapSingleGroupCas | kCapCoordination;
    }

    Result<KvGetResponse> Get(std::string_view route_key,
                              std::string_view key,
                              bool allow_stale = false) override;

    Result<KvScanResponse> Scan(const KvScanRequest& req) override;

    Result<ConditionalWriteResponse> ConditionalWrite(
        const ConditionalWriteRequest& req) override;

    Result<LeaseInfo> GrantLease(std::string_view route_key,
                                 std::string_view session_id,
                                 std::uint64_t ttl_ms,
                                 std::string_view request_id) override;

    Status RevokeLease(std::string_view route_key, const LeaseGuard& guard) override;

    Result<WatchResponse> Watch(const WatchRequest& req) override;
    Result<NotificationInfo> BeginNotify(const BeginNotifyRequest& req) override;
    Result<NotificationInfo> AckNotify(const AckNotifyRequest& req) override;
    Result<NotificationInfo> GetNotify(std::string_view route_key,
                                       std::string_view notify_id) override;

private:
    struct Receipt {
        std::string fingerprint;
        ConditionalWriteResponse response;
    };

    struct RouteGroup {
        std::uint64_t revision = 0;
        std::map<std::string, std::string> kv;
        std::unordered_map<std::string, Receipt> receipts;
        std::unordered_map<LeaseId, LeaseInfo> leases;
        std::unordered_map<std::string, LeaseId> lease_req_ids;
        std::vector<WatchEvent> kv_history;
        std::vector<WatchEvent> notify_history;
        std::unordered_map<std::string, NotificationInfo> notifications;
    };

    static std::string FingerprintRequest(const ConditionalWriteRequest& req);

    std::mutex mu_;
    std::condition_variable cv_;
    std::uint64_t next_lsn_ = 1;
    LeaseId next_lease_id_ = 1;
    std::uint64_t next_notify_seq_ = 1;
    std::unordered_map<std::string, RouteGroup> groups_;
};

// High-fidelity in-memory reference implementation of FStore FServer Chunk semantics.
// Strictly enforces append-only offset continuity, capacity limits, Freeze immutability,
// and permanent deletion tombstones.
class InMemoryChunkEngine final : public IChunkEngine {
public:
    explicit InMemoryChunkEngine(std::uint64_t default_chunk_capacity = 64ULL * 1024ULL * 1024ULL);

    std::uint64_t Capabilities() const noexcept override {
        return kCapFrozenFastRead;
    }

    Result<CreatedBlob> CreateBlob(SpaceTier tier,
                                   std::string_view blob_name,
                                   std::uint32_t preallocate_chunks,
                                   std::string_view request_id,
                                   std::uint64_t chunk_size = 0) override;

    Result<std::vector<AllocatedChunk>> AllocateMoreChunks(
        std::uint64_t blob_seq_id,
        std::uint32_t count,
        std::string_view request_id) override;

    Result<std::optional<std::uint64_t>> LookupBlobByName(
        SpaceTier tier,
        std::string_view blob_name) override;

    Result<std::vector<AllocatedChunk>> AllocateChunks(
        SpaceTier tier,
        std::string_view blob_name,
        std::uint32_t count,
        std::string_view request_id) override;

    Status CreateChunk(const AllocatedChunk& chunk) override;

    Result<std::uint64_t> Append(std::string_view chunk_id,
                                 std::uint64_t offset,
                                 const BufferHandle& data,
                                 std::uint32_t wait_timeout_ms = 1000) override;

    Result<std::uint64_t> SyncChunk(
        std::string_view chunk_id,
        std::optional<std::uint64_t> expected_length = std::nullopt) override;

    Result<std::uint64_t> FreezeChunk(std::string_view chunk_id,
                                      std::uint64_t expected_length) override;

    Result<ChunkReadResult> ReadChunk(std::string_view chunk_id,
                                      std::uint64_t offset,
                                      std::size_t length,
                                      IBufferPool& pool) override;

    Status DeleteBlob(std::uint64_t blob_seq_id) override;

    // Inspection helpers for verifying 1:W File-Writer Segment Blob reuse & GC.
    std::uint64_t TotalBlobsCreated() const;
    std::size_t ActiveBlobCount() const;

private:
    struct ChunkRecord {
        std::uint64_t blob_seq_id = 0;
        std::uint64_t capacity = 0;
        ChunkState state = ChunkState::kOpen;
        bool deleted = false;
        std::vector<std::byte> bytes;
    };

    struct BlobRecord {
        std::uint64_t seq_id = 0;
        SpaceId space_id = 0;
        SpaceTier tier = SpaceTier::kHotReplica;
        std::string blob_name;
        std::uint64_t chunk_capacity = kLogicalChunkSize;
        std::uint64_t next_cursor = 1;
        bool deleted = false;
        std::vector<std::string> chunk_ids;
        std::unordered_map<std::string, std::vector<AllocatedChunk>> alloc_receipts;
    };

    mutable std::mutex mu_;
    std::uint64_t default_capacity_;
    std::uint64_t next_blob_seq_ = 1;
    std::uint64_t total_blobs_created_ = 0;
    std::unordered_map<std::string, ChunkRecord> chunks_;
    std::unordered_map<std::uint64_t, BlobRecord> blobs_;
    std::unordered_map<std::string, std::uint64_t> blob_by_name_;
    std::unordered_map<std::string, CreatedBlob> create_receipts_;
};

}  // namespace ffsys::backend
