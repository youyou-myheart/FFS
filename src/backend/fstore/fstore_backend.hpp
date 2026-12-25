#pragma once

#include "backend/interfaces.hpp"

#include <memory>
#include <string>
#include <unordered_map>

namespace ffsys::backend {

struct FStoreConfig {
    std::string master_endpoint;
    std::string meta_pool;
    std::string hot_space;
    std::string pack_space;
    std::string cold_ec_space;
    std::string cold_ec_pool;             // FMeta pool bound to cold_ec_space (split deployment)
    std::unordered_map<std::uint64_t, std::string> chunk_size_pools;  // chunk_size_bytes -> FMeta pool name
    std::string meta_dir;                 // Optional dedicated WAL/metaspace device for MetaspaceQoS
    int connect_timeout_ms = 1000;
    int rpc_timeout_ms = 5000;
    int hedge_after_ms = 5;               // Speculative hedged read delay for Frozen chunks
    bool round_robin_reads = true;        // Distribute Frozen reads across all replicas
    std::uint32_t group_sync_window_us = 0;
    bool enable_native_ec_tier = true;    // Use FMaster-managed EC Space (SpaceSpec.ec)
    bool enable_fha_mds_mode = false;     // Opt-in native FHA-SDK MDS engine (future M3/M4)
    bool enable_rdma_when_available = true;
    bool enable_cross_shard_txn_when_available = false;
};

// Returns true when this binary was built with -DFFS_ENABLE_FSTORE=ON and linked to FStore SDK.
bool IsFStoreLinked() noexcept;

// Native FStore C++20 SDK adapter (built with -DFFS_ENABLE_FSTORE=ON on Linux).
// Maps IMetaStore -> chunkstore::meta::DistributedClient.
class FStoreMetaAdapter final : public IMetaStore {
public:
    explicit FStoreMetaAdapter(FStoreConfig config);
    ~FStoreMetaAdapter() override;

    std::uint64_t Capabilities() const noexcept override;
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

    // Returns the active FMeta shard ID owning route_key (useful for E2E failover scenarios).
    Result<std::uint32_t> ShardFor(std::string_view route_key);

private:
    struct Impl;
    FStoreConfig config_;
    std::unique_ptr<Impl> impl_;
};

// Native FStore C++20 SDK data-plane adapter.
// Maps IChunkEngine -> chunkstore::meta::DistributedClient (Pool Blob catalog) +
// pooled chunkstore::ReplicatedChunkClient (direct parallel FServer Chunk I/O).
class FStoreChunkAdapter final : public IChunkEngine {
public:
    explicit FStoreChunkAdapter(FStoreConfig config);
    ~FStoreChunkAdapter() override;

    std::uint64_t Capabilities() const noexcept override;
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

    // Idempotently provisions FStore's native EC Space (SpaceSpec.ec) on FMaster when
    // config_.cold_ec_space is configured. Requires >= (data_shards + parity_shards) FServers.
    Status EnsureColdEcSpace(std::uint32_t data_shards = 4,
                             std::uint32_t parity_shards = 2,
                             std::uint64_t chunk_size = 4ULL * 1024ULL * 1024ULL,
                             std::uint64_t stripe_bytes = 4ULL * 1024ULL * 1024ULL,
                             std::uint32_t initial_pgs = 16);

    // True concurrent async data-plane overrides (fan out across FServer replicas via AsyncExecutor).
    AsyncTask<Status> CreateChunkAsync(AllocatedChunk chunk) override;
    AsyncTask<Result<std::uint64_t>> AppendAsync(std::string chunk_id,
                                                 std::uint64_t offset,
                                                 BufferHandle data,
                                                 std::uint32_t wait_timeout_ms = 1000) override;
    AsyncTask<Result<std::uint64_t>> SyncChunkAsync(
        std::string chunk_id,
        std::optional<std::uint64_t> expected_length = std::nullopt) override;
    AsyncTask<Result<std::uint64_t>> FreezeChunkAsync(std::string chunk_id,
                                                      std::uint64_t expected_length) override;
    AsyncTask<Result<ChunkReadResult>> ReadChunkAsync(std::string chunk_id,
                                                      std::uint64_t offset,
                                                      std::size_t length,
                                                      IBufferPool& pool) override;

private:
    struct Impl;
    FStoreConfig config_;
    std::unique_ptr<Impl> impl_;
};

}  // namespace ffsys::backend
