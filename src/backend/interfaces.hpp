#pragma once

#include "common/ffs_async.hpp"
#include "common/buffer_pool.hpp"
#include "common/status.hpp"
#include "common/types.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace ffsys::backend {

// Runtime capability flags aligning FFS with current FStore (1816872+) and future
// RDMA / SPDK / Cross-Shard Txn capabilities without changing upper-layer logic.
enum CapabilityBits : std::uint64_t {
    kCapNone = 0,
    kCapSingleGroupCas = 1ULL << 0,      // FStore ConditionalWriteKV
    kCapCoordination = 1ULL << 1,        // FStore Lease / Watch / NotifyBarrier
    kCapFrozenFastRead = 1ULL << 2,      // FStore single-replica Frozen read
    kCapHedgedRead = 1ULL << 3,          // FStore ClientOptions::hedge_after_ms
    kCapRoundRobinRead = 1ULL << 4,      // FStore round-robin replica read balancing
    kCapErasureCoded = 1ULL << 5,        // FStore native FMaster EC Space (SpaceSpec.ec)
    kCapDynamicFhaSdk = 1ULL << 6,       // FStore dynamic fha-sdk (topology, membership, streaming, WorkerPool)
    kCapMetaspaceQos = 1ULL << 7,        // FStore MetaspaceQoS Express Lane isolation
    kCapRdmaZeroCopy = 1ULL << 8,        // Future FStore RDMA registered buffer transport
    kCapSpdkDirect = 1ULL << 9,          // Future FStore SPDK / io_uring O_DIRECT engine
    kCapMutableOverwrite = 1ULL << 10,   // Future FStore in-place WriteAt Space
    kCapCrossShardTxn = 1ULL << 11,      // Future FStore cross-shard transactions (opt-in)
};

struct LeaseGuard {
    LeaseId lease_id = 0;
    Gen generation = 0;
    std::string session_id;
};

struct KvCompare {
    std::string key;
    std::optional<bool> expected_exists;
    std::optional<std::string> expected_value;
};

struct KvMutation {
    enum class Op : std::uint8_t { kPut = 0, kDelete = 1 };
    Op op = Op::kPut;
    std::string key;
    std::string value;
};

struct ConditionalWriteRequest {
    std::string route_key;
    std::string request_id;
    std::vector<KvCompare> compares;
    std::vector<KvMutation> mutations;
    std::optional<LeaseGuard> lease_guard;
};

struct ConditionalWriteResponse {
    bool matched = false;
    std::uint64_t lsn = 0;
    std::uint64_t group_revision = 0;
    std::optional<std::string> failed_key;
};

struct KvGetResponse {
    std::optional<std::string> value;
    std::uint64_t group_revision = 0;
};

struct KvEntry {
    std::string key;
    std::string value;
};

struct KvScanRequest {
    std::string route_key;
    std::string prefix;
    std::string start_key;               // Inclusive if non-empty
    std::string end_key;                 // Exclusive if non-empty
    std::optional<std::string> after_key; // Exclusive pagination cursor
    std::uint32_t limit = 256;
    bool reverse = false;
    std::optional<std::uint64_t> expected_group_revision;
};

struct KvScanResponse {
    std::vector<KvEntry> entries;
    std::optional<std::string> next_after_key;
    std::uint64_t group_revision = 0;
};

struct LeaseInfo {
    LeaseId lease_id = 0;
    Gen generation = 0;
    std::string session_id;
    std::uint64_t ttl_ms = 0;
    bool active = false;
};

enum class WatchDomain : std::uint8_t {
    kKv = 0,
    kNotifications = 1,
    kLeases = 2,
};

struct WatchRequest {
    std::string route_key;
    std::string prefix;
    WatchDomain domain = WatchDomain::kKv;
    std::uint64_t from_revision = 0;
    std::uint32_t limit = 64;
    std::uint32_t wait_ms = 1000;
};

struct WatchEvent {
    KvMutation::Op op = KvMutation::Op::kPut;
    std::string key;
    std::string value;
    std::uint64_t revision = 0;
};

struct WatchResponse {
    std::uint64_t revision = 0;
    std::uint64_t next_revision = 0;
    bool more = false;
    std::vector<WatchEvent> events;
};

struct NotifyTarget {
    LeaseId lease_id = 0;
    Gen generation = 0;
};

enum class NotifyState : std::uint8_t {
    kPending = 0,
    kComplete = 1,
    kTargetExpired = 2,
    kTimedOut = 3,
};

struct NotificationInfo {
    std::string notify_id;
    std::string topic;
    std::string payload;
    NotifyState state = NotifyState::kPending;
    std::uint64_t revision = 0;
    std::vector<NotifyTarget> targets;
    std::vector<std::string> acked_sessions;
};

struct BeginNotifyRequest {
    std::string route_key;
    std::string request_id;
    std::string topic;
    std::string payload;
    std::vector<NotifyTarget> targets;
    std::uint32_t timeout_ms = 3000;
};

struct AckNotifyRequest {
    std::string route_key;
    std::string notify_id;
    LeaseGuard lease;
    std::string result;
};

// Metadata & coordination contract (mirrors FStore FMeta DistributedClient).
class IMetaStore {
public:
    virtual ~IMetaStore() = default;

    virtual std::uint64_t Capabilities() const noexcept = 0;
    bool SupportsCrossShardTxn() const noexcept {
        return (Capabilities() & kCapCrossShardTxn) != 0;
    }

    virtual Result<KvGetResponse> Get(std::string_view route_key,
                                      std::string_view key,
                                      bool allow_stale = false) = 0;

    virtual Result<KvScanResponse> Scan(const KvScanRequest& req) = 0;

    virtual Result<ConditionalWriteResponse> ConditionalWrite(
        const ConditionalWriteRequest& req) = 0;

    virtual Result<LeaseInfo> GrantLease(std::string_view route_key,
                                         std::string_view session_id,
                                         std::uint64_t ttl_ms,
                                         std::string_view request_id) = 0;

    virtual Status RevokeLease(std::string_view route_key, const LeaseGuard& guard) = 0;

    // FStore FMeta Watch & Notify coordination primitives (zero-polling wakeup & active Cap Revoke).
    virtual Result<WatchResponse> Watch(const WatchRequest& /*req*/) {
        return Status::Error(ErrorCode::kNotSupported, "Watch not implemented by backend");
    }

    virtual Result<NotificationInfo> BeginNotify(const BeginNotifyRequest& /*req*/) {
        return Status::Error(ErrorCode::kNotSupported, "BeginNotify not implemented by backend");
    }

    virtual Result<NotificationInfo> AckNotify(const AckNotifyRequest& /*req*/) {
        return Status::Error(ErrorCode::kNotSupported, "AckNotify not implemented by backend");
    }

    virtual Result<NotificationInfo> GetNotify(std::string_view /*route_key*/,
                                               std::string_view /*notify_id*/) {
        return Status::Error(ErrorCode::kNotSupported, "GetNotify not implemented by backend");
    }

    // Async primary entry points aligning with FStore's C++20 async SDK.
    virtual AsyncTask<Result<KvGetResponse>> GetAsync(std::string route_key,
                                                      std::string key,
                                                      bool allow_stale = false) {
        return AsyncTask<Result<KvGetResponse>>::Ready(Get(route_key, key, allow_stale));
    }
    virtual AsyncTask<Result<KvScanResponse>> ScanAsync(KvScanRequest req) {
        return AsyncTask<Result<KvScanResponse>>::Ready(Scan(req));
    }
    virtual AsyncTask<Result<ConditionalWriteResponse>> ConditionalWriteAsync(
        ConditionalWriteRequest req) {
        return AsyncTask<Result<ConditionalWriteResponse>>::Ready(ConditionalWrite(req));
    }
};

struct AllocatedChunk {
    std::string chunk_id;
    std::uint64_t blob_seq_id = 0;
    SpaceId space_id = 0;
    std::uint64_t capacity = 0;
};

struct CreatedBlob {
    std::uint64_t blob_seq_id = 0;
    SpaceId space_id = 0;
    std::vector<AllocatedChunk> chunks;
};

struct ChunkReadResult {
    BufferHandle data;
    ChunkState state = ChunkState::kOpen;
};

// Bulk data contract (mirrors FStore SpaceClient / SpaceChunk + future RDMA/SPDK/EC).
// Aligns strictly with FStore's Blob model: every Chunk belongs to a single-writer Blob
// created via CreateBlob and extended sequentially via AllocateMoreChunks(blob_seq_id).
class IChunkEngine {
public:
    virtual ~IChunkEngine() = default;

    virtual std::uint64_t Capabilities() const noexcept = 0;

    // Two-phase FStore Blob allocation primitives:
    //   1. CreateBlob: creates a named single-writer Blob and preallocates initial chunks.
    //      chunk_size == 0 selects the backend's default chunk capacity (kLogicalChunkSize).
    //   2. AllocateMoreChunks: extends an existing Blob sequentially without creating new Blobs.
    virtual Result<CreatedBlob> CreateBlob(SpaceTier tier,
                                           std::string_view blob_name,
                                           std::uint32_t preallocate_chunks,
                                           std::string_view request_id,
                                           std::uint64_t chunk_size = 0) {
        (void)chunk_size;
        auto chunks = AllocateChunks(tier, blob_name, preallocate_chunks, request_id);
        if (!chunks) return chunks.status();
        if (chunks.value().empty()) {
            return Status::Error(ErrorCode::kIoError, "backend created blob with 0 chunks");
        }
        return CreatedBlob{
            .blob_seq_id = chunks.value()[0].blob_seq_id,
            .space_id = chunks.value()[0].space_id,
            .chunks = std::move(chunks.value()),
        };
    }

    virtual Result<std::vector<AllocatedChunk>> AllocateMoreChunks(
        std::uint64_t blob_seq_id,
        std::uint32_t count,
        std::string_view request_id) {
        (void)blob_seq_id;
        (void)count;
        (void)request_id;
        return Status::Error(ErrorCode::kNotSupported,
                             "backend does not support AllocateMoreChunks on existing blob");
    }

    virtual Result<std::optional<std::uint64_t>> LookupBlobByName(
        SpaceTier tier,
        std::string_view blob_name) {
        (void)tier;
        (void)blob_name;
        return Status::Error(ErrorCode::kNotSupported,
                             "backend does not support LookupBlobByName");
    }

    // Convenience helper (mirrors SpaceClient::allocate_chunks(count) -> CreateBlob).
    virtual Result<std::vector<AllocatedChunk>> AllocateChunks(
        SpaceTier tier,
        std::string_view blob_name,
        std::uint32_t count,
        std::string_view request_id) = 0;

    virtual Status CreateChunk(const AllocatedChunk& chunk) = 0;

    // Append-only write at expected offset (FStore primary path).
    virtual Result<std::uint64_t> Append(std::string_view chunk_id,
                                         std::uint64_t offset,
                                         const BufferHandle& data,
                                         std::uint32_t wait_timeout_ms = 1000) = 0;

    // Optional in-place overwrite for future SPDK mutable spaces.
    virtual Status WriteAt(std::string_view chunk_id,
                           std::uint64_t offset,
                           const BufferHandle& data) {
        (void)chunk_id;
        (void)offset;
        (void)data;
        return Status::Error(ErrorCode::kNotSupported,
                             "backend does not support in-place mutable chunk overwrite");
    }

    virtual Result<std::uint64_t> SyncChunk(
        std::string_view chunk_id,
        std::optional<std::uint64_t> expected_length = std::nullopt) = 0;

    virtual Result<std::uint64_t> FreezeChunk(std::string_view chunk_id,
                                              std::uint64_t expected_length) = 0;

    virtual Result<ChunkReadResult> ReadChunk(std::string_view chunk_id,
                                              std::uint64_t offset,
                                              std::size_t length,
                                              IBufferPool& pool) = 0;

    virtual Status DeleteBlob(std::uint64_t blob_seq_id) = 0;

    // Async primary entry points enabling concurrent striped chunk pipelines & USRBIO.
    virtual AsyncTask<Result<CreatedBlob>> CreateBlobAsync(SpaceTier tier,
                                                           std::string blob_name,
                                                           std::uint32_t preallocate_chunks,
                                                           std::string request_id,
                                                           std::uint64_t chunk_size = 0) {
        return AsyncTask<Result<CreatedBlob>>::Ready(
            CreateBlob(tier, blob_name, preallocate_chunks, request_id, chunk_size));
    }
    virtual AsyncTask<Result<std::vector<AllocatedChunk>>> AllocateMoreChunksAsync(
        std::uint64_t blob_seq_id,
        std::uint32_t count,
        std::string request_id) {
        return AsyncTask<Result<std::vector<AllocatedChunk>>>::Ready(
            AllocateMoreChunks(blob_seq_id, count, request_id));
    }
    virtual AsyncTask<Result<std::vector<AllocatedChunk>>> AllocateChunksAsync(
        SpaceTier tier,
        std::string blob_name,
        std::uint32_t count,
        std::string request_id) {
        return AsyncTask<Result<std::vector<AllocatedChunk>>>::Ready(
            AllocateChunks(tier, blob_name, count, request_id));
    }
    virtual AsyncTask<Status> CreateChunkAsync(AllocatedChunk chunk) {
        return AsyncTask<Status>::Ready(CreateChunk(chunk));
    }
    virtual AsyncTask<Result<std::uint64_t>> AppendAsync(std::string chunk_id,
                                                         std::uint64_t offset,
                                                         BufferHandle data,
                                                         std::uint32_t wait_timeout_ms = 1000) {
        return AsyncTask<Result<std::uint64_t>>::Ready(
            Append(chunk_id, offset, data, wait_timeout_ms));
    }
    virtual AsyncTask<Result<std::uint64_t>> SyncChunkAsync(
        std::string chunk_id,
        std::optional<std::uint64_t> expected_length = std::nullopt) {
        return AsyncTask<Result<std::uint64_t>>::Ready(SyncChunk(chunk_id, expected_length));
    }
    virtual AsyncTask<Result<std::uint64_t>> FreezeChunkAsync(std::string chunk_id,
                                                              std::uint64_t expected_length) {
        return AsyncTask<Result<std::uint64_t>>::Ready(FreezeChunk(chunk_id, expected_length));
    }
    virtual AsyncTask<Result<ChunkReadResult>> ReadChunkAsync(std::string chunk_id,
                                                              std::uint64_t offset,
                                                              std::size_t length,
                                                              IBufferPool& pool) {
        return AsyncTask<Result<ChunkReadResult>>::Ready(ReadChunk(chunk_id, offset, length, pool));
    }
};

}  // namespace ffsys::backend
