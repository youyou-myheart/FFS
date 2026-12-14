#pragma once

#include "common/buffer_pool.hpp"
#include "common/status.hpp"
#include "common/types.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace ffsys::backend {

// Runtime capability flags allowing FFS to seamlessly adopt future FStore features
// (RDMA, SPDK, EC, Cross-Shard Transactions) without changing upper-layer logic.
enum CapabilityBits : std::uint64_t {
    kCapNone = 0,
    kCapSingleGroupCas = 1ULL << 0,      // Current FStore ConditionalWriteKV
    kCapCoordination = 1ULL << 1,        // Current FStore Lease / Watch / NotifyBarrier
    kCapFrozenFastRead = 1ULL << 2,      // Current FStore single-replica Frozen read
    kCapRdmaZeroCopy = 1ULL << 3,        // Future FStore RDMA registered buffer transport
    kCapSpdkDirect = 1ULL << 4,          // Future FStore SPDK / io_uring O_DIRECT engine
    kCapMutableOverwrite = 1ULL << 5,    // Future FStore in-place WriteAt Space
    kCapErasureCoded = 1ULL << 6,        // Future FStore RS EC Space
    kCapCrossShardTxn = 1ULL << 7,       // Future FStore cross-shard transactions (opt-in)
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
};

struct AllocatedChunk {
    std::string chunk_id;
    std::uint64_t blob_seq_id = 0;
    SpaceId space_id = 0;
    std::uint64_t capacity = 0;
};

struct ChunkReadResult {
    BufferHandle data;
    ChunkState state = ChunkState::kOpen;
};

// Bulk data contract (mirrors FStore SpaceClient / SpaceChunk + future RDMA/SPDK/EC).
class IChunkEngine {
public:
    virtual ~IChunkEngine() = default;

    virtual std::uint64_t Capabilities() const noexcept = 0;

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
};

}  // namespace ffsys::backend
