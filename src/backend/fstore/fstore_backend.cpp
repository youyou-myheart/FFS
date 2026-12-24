#include "backend/fstore/fstore_backend.hpp"

#ifdef FFS_ENABLE_FSTORE
#include "sdk/chunk_client.hpp"
#include "sdk/fmaster_client.hpp"
#include "sdk/fmeta_distributed_client.hpp"
#include "sdk/replica_client_pool.hpp"

#include <butil/iobuf.h>
#include <cstring>
#include <mutex>
#include <unordered_map>
#endif

namespace ffsys::backend {

bool IsFStoreLinked() noexcept {
#ifdef FFS_ENABLE_FSTORE
    return true;
#else
    return false;
#endif
}

#ifdef FFS_ENABLE_FSTORE

namespace {

Status MapMasterCode(::fstore::master::v1::Code code, const std::string& msg) {
    using Code = ::fstore::master::v1::Code;
    switch (code) {
        case Code::OK:
            return Status::Ok();
        case Code::INVALID_ARGUMENT:
            return Status::Error(ErrorCode::kInvalidArgument, msg);
        case Code::NOT_FOUND:
            return Status::Error(ErrorCode::kNotFound, msg);
        case Code::CONFLICT:
            return Status::Error(ErrorCode::kConflict, msg);
        case Code::LEASE_EXPIRED:
            return Status::Error(ErrorCode::kLeaseExpired, msg);
        case Code::NOT_LEADER:
        case Code::WRONG_SHARD:
            return Status::Error(ErrorCode::kUnavailable, msg);
        case Code::RESOURCE_EXHAUSTED:
            return Status::Error(ErrorCode::kNoSpace, msg);
        default:
            return Status::Error(ErrorCode::kIoError, msg);
    }
}

Status MapChunkCode(::chunkstore::rpc::v1::Code code, const std::string& msg) {
    using Code = ::chunkstore::rpc::v1::Code;
    switch (code) {
        case Code::OK:
            return Status::Ok();
        case Code::INVALID_ARGUMENT:
        case Code::OUT_OF_RANGE:
        case Code::TOO_LARGE:
            return Status::Error(ErrorCode::kInvalidArgument, msg);
        case Code::NOT_FOUND:
        case Code::DELETED:
            return Status::Error(ErrorCode::kNotFound, msg);
        case Code::FROZEN:
        case Code::SEALED:
            return Status::Error(ErrorCode::kChunkFrozen, msg);
        case Code::CHUNK_FULL:
            return Status::Error(ErrorCode::kChunkFull, msg);
        case Code::OFFSET_CONFLICT:
            return Status::Error(ErrorCode::kOffsetConflict, msg);
        case Code::CAPACITY_MISMATCH:
        case Code::LENGTH_MISMATCH:
        case Code::REPAIR_CONFLICT:
        case Code::RESTORE_CONFLICT:
            return Status::Error(ErrorCode::kConflict, msg);
        case Code::WRITE_UNAVAILABLE:
        case Code::GAP_TIMEOUT:
            return Status::Error(ErrorCode::kUnavailable, msg);
        case Code::RESOURCE_EXHAUSTED:
            return Status::Error(ErrorCode::kNoSpace, msg);
        default:
            return Status::Error(ErrorCode::kIoError, msg);
    }
}

Status TranslateException(std::exception_ptr ep) {
    try {
        std::rethrow_exception(ep);
    } catch (const ::chunkstore::master::RemoteError& e) {
        return MapMasterCode(e.code(), e.what());
    } catch (const ::chunkstore::RemoteChunkError& e) {
        return MapChunkCode(e.code(), e.what());
    } catch (const ::chunkstore::ReplicaCommitError& e) {
        return Status::Error(ErrorCode::kUnavailable, e.what());
    } catch (const ::chunkstore::master::RpcError& e) {
        return Status::Error(ErrorCode::kUnavailable, e.what());
    } catch (const ::chunkstore::RpcError& e) {
        return Status::Error(ErrorCode::kUnavailable, e.what());
    } catch (const std::invalid_argument& e) {
        return Status::Error(ErrorCode::kInvalidArgument, e.what());
    } catch (const std::exception& e) {
        return Status::Error(ErrorCode::kIoError, e.what());
    }
}

}  // namespace

struct FStoreMetaAdapter::Impl {
    std::unique_ptr<::chunkstore::meta::DistributedClient> client;
    std::mutex init_mu;

    ::chunkstore::meta::DistributedClient& Client(const FStoreConfig& cfg) {
        std::lock_guard<std::mutex> lock(init_mu);
        if (!client) {
            client = std::make_unique<::chunkstore::meta::DistributedClient>(
                cfg.master_endpoint, cfg.meta_pool, cfg.connect_timeout_ms, cfg.rpc_timeout_ms);
        }
        return *client;
    }
};

FStoreMetaAdapter::FStoreMetaAdapter(FStoreConfig config)
    : config_(std::move(config)), impl_(std::make_unique<Impl>()) {}

FStoreMetaAdapter::~FStoreMetaAdapter() = default;

std::uint64_t FStoreMetaAdapter::Capabilities() const noexcept {
    return kCapSingleGroupCas | kCapCoordination | kCapDynamicFhaSdk | kCapMetaspaceQos;
}

Result<std::uint32_t> FStoreMetaAdapter::ShardFor(std::string_view route_key) {
    try {
        return impl_->Client(config_).ShardFor(route_key);
    } catch (...) {
        return TranslateException(std::current_exception());
    }
}

Result<KvGetResponse> FStoreMetaAdapter::Get(std::string_view route_key,
                                             std::string_view key,
                                             bool allow_stale) {
    try {
        ::fstore::meta::v1::KVGetRequest req;
        req.set_pool(config_.meta_pool);
        req.set_route_key(std::string(route_key));
        req.set_key(std::string(key));
        req.set_allow_stale(allow_stale);
        const auto resp = impl_->Client(config_).GetKV(std::move(req));
        KvGetResponse out;
        if (resp.found()) {
            out.value = resp.value();
        }
        out.group_revision = resp.applied_lsn();
        return out;
    } catch (...) {
        return TranslateException(std::current_exception());
    }
}

Result<KvScanResponse> FStoreMetaAdapter::Scan(const KvScanRequest& req) {
    try {
        ::fstore::meta::v1::KVScanRequest wire;
        wire.set_pool(config_.meta_pool);
        wire.set_route_key(req.route_key);
        wire.set_prefix(req.prefix);
        if (!req.start_key.empty()) wire.set_start_key(req.start_key);
        if (!req.end_key.empty()) wire.set_end_key(req.end_key);
        if (req.after_key.has_value()) wire.set_start_after(*req.after_key);
        wire.set_limit(req.limit ? req.limit : 256U);
        wire.set_reverse(req.reverse);
        if (req.expected_group_revision.has_value()) {
            wire.set_expected_group_revision(*req.expected_group_revision);
        }
        const auto resp = impl_->Client(config_).ScanKV(std::move(wire));
        KvScanResponse out;
        out.entries.reserve(static_cast<std::size_t>(resp.entries_size()));
        for (const auto& entry : resp.entries()) {
            out.entries.push_back(KvEntry{
                .key = entry.key(),
                .value = entry.value(),
            });
        }
        if (resp.has_next_after()) {
            out.next_after_key = resp.next_after();
        }
        out.group_revision = resp.group_revision();
        return out;
    } catch (...) {
        return TranslateException(std::current_exception());
    }
}

Result<ConditionalWriteResponse> FStoreMetaAdapter::ConditionalWrite(
    const ConditionalWriteRequest& req) {
    try {
        auto& cli = impl_->Client(config_);

        // FStore DistributedClient::ConditionalWrite requires >= 1 compare; route
        // unconditional single-group writes cleanly to WriteKV.
        if (req.compares.empty() && !req.lease_guard.has_value()) {
            if (req.mutations.empty()) {
                return ConditionalWriteResponse{.matched = true, .lsn = 0, .group_revision = 0};
            }
            ::fstore::meta::v1::KVWriteRequest wire;
            wire.set_pool(config_.meta_pool);
            wire.set_route_key(req.route_key);
            wire.set_request_id(req.request_id);
            for (const auto& mut : req.mutations) {
                auto* m = wire.add_mutations();
                m->set_operation(mut.op == KvMutation::Op::kPut
                                     ? ::fstore::meta::v1::KVMutation::PUT
                                     : ::fstore::meta::v1::KVMutation::DELETE);
                m->set_key(mut.key);
                if (mut.op == KvMutation::Op::kPut) {
                    m->set_value(mut.value);
                }
            }
            const auto resp = cli.WriteKV(std::move(wire));
            return ConditionalWriteResponse{
                .matched = true,
                .lsn = resp.lsn(),
                .group_revision = resp.lsn(),
            };
        }

        ::fstore::meta::v1::ConditionalWriteKVRequest wire;
        wire.set_pool(config_.meta_pool);
        wire.set_route_key(req.route_key);
        wire.set_request_id(req.request_id);
        for (const auto& cmp : req.compares) {
            auto* c = wire.add_compares();
            c->set_key(cmp.key);
            if (cmp.expected_exists.has_value()) {
                c->set_expected_exists(*cmp.expected_exists);
            }
            if (cmp.expected_value.has_value()) {
                c->set_expected_value(*cmp.expected_value);
            }
        }
        for (const auto& mut : req.mutations) {
            auto* m = wire.add_mutations();
            m->set_operation(mut.op == KvMutation::Op::kPut
                                 ? ::fstore::meta::v1::KVMutation::PUT
                                 : ::fstore::meta::v1::KVMutation::DELETE);
            m->set_key(mut.key);
            if (mut.op == KvMutation::Op::kPut) {
                m->set_value(mut.value);
            }
        }
        if (req.lease_guard.has_value()) {
            auto* lg = wire.mutable_lease_guard();
            lg->set_pool(config_.meta_pool);
            lg->set_lease_id(req.lease_guard->lease_id);
            lg->set_generation(req.lease_guard->generation);
            lg->set_session_id(req.lease_guard->session_id);
        }

        const auto resp = cli.ConditionalWrite(std::move(wire));
        ConditionalWriteResponse out;
        out.matched = resp.matched();
        out.lsn = resp.lsn();
        out.group_revision = resp.lsn();
        if (!resp.matched() && resp.has_failed_compare() &&
            resp.failed_compare() < req.compares.size()) {
            out.failed_key = req.compares[resp.failed_compare()].key;
        }
        return out;
    } catch (...) {
        return TranslateException(std::current_exception());
    }
}

Result<LeaseInfo> FStoreMetaAdapter::GrantLease(std::string_view route_key,
                                                std::string_view session_id,
                                                std::uint64_t ttl_ms,
                                                std::string_view request_id) {
    try {
        auto& cli = impl_->Client(config_);
        const std::uint32_t shard_id = cli.ShardFor(route_key);
        ::fstore::meta::v1::GrantLeaseRequest wire;
        wire.set_pool(config_.meta_pool);
        wire.set_shard_id(shard_id);
        wire.set_session_id(std::string(session_id));
        wire.set_request_id(std::string(request_id));
        wire.set_ttl_ms(static_cast<std::uint32_t>(ttl_ms));
        const auto resp = cli.GrantLease(std::move(wire));
        return LeaseInfo{
            .lease_id = resp.lease().id(),
            .generation = resp.lease().generation(),
            .session_id = resp.lease().session_id(),
            .ttl_ms = resp.lease().ttl_ms(),
            .active = (resp.lease().state() == ::fstore::meta::v1::Lease::LIVE),
        };
    } catch (...) {
        return TranslateException(std::current_exception());
    }
}

Status FStoreMetaAdapter::RevokeLease(std::string_view route_key, const LeaseGuard& guard) {
    try {
        auto& cli = impl_->Client(config_);
        const std::uint32_t shard_id = cli.ShardFor(route_key);
        ::fstore::meta::v1::LeaseRequest wire;
        wire.set_pool(config_.meta_pool);
        wire.set_shard_id(shard_id);
        wire.set_lease_id(guard.lease_id);
        wire.set_generation(guard.generation);
        wire.set_session_id(guard.session_id);
        (void)cli.RevokeLease(std::move(wire));
        return Status::Ok();
    } catch (...) {
        return TranslateException(std::current_exception());
    }
}

struct FStoreChunkAdapter::Impl {
    struct CachedChunkRoute {
        std::vector<std::string> endpoints;
        std::uint64_t pg_epoch = 0;
        std::uint64_t capacity = 0;
        std::shared_ptr<::chunkstore::ReplicatedChunkClient> client;
    };

    std::unique_ptr<::chunkstore::meta::DistributedClient> meta_client;
    std::mutex mu;
    std::unordered_map<std::string, CachedChunkRoute> chunk_routes;
    std::unordered_map<std::string, std::shared_ptr<::chunkstore::ReplicatedChunkClient>> replica_pool;

    ::chunkstore::meta::DistributedClient& Meta(const FStoreConfig& cfg) {
        std::lock_guard<std::mutex> lock(mu);
        if (!meta_client) {
            meta_client = std::make_unique<::chunkstore::meta::DistributedClient>(
                cfg.master_endpoint, cfg.meta_pool, cfg.connect_timeout_ms, cfg.rpc_timeout_ms);
        }
        return *meta_client;
    }

    std::shared_ptr<::chunkstore::ReplicatedChunkClient> ReplicaClientFor(
        const FStoreConfig& cfg,
        const std::vector<std::string>& endpoints,
        std::uint64_t pg_epoch) {
        std::string key = std::to_string(pg_epoch) + "|";
        for (const auto& ep : endpoints) {
            key += std::to_string(ep.size()) + ":" + ep + ";";
        }
        {
            std::lock_guard<std::mutex> lock(mu);
            if (auto it = replica_pool.find(key); it != replica_pool.end()) {
                return it->second;
            }
        }
        ::chunkstore::ClientOptions opts;
        opts.connect_timeout_ms = cfg.connect_timeout_ms;
        opts.timeout_ms = cfg.rpc_timeout_ms;
        opts.pg_epoch = pg_epoch;
        opts.hedge_after_ms = cfg.hedge_after_ms;
        opts.read_replica_policy = cfg.round_robin_reads
                                       ? ::chunkstore::ReadReplicaPolicy::RoundRobin
                                       : ::chunkstore::ReadReplicaPolicy::PrimaryFirst;
        auto cli = std::make_shared<::chunkstore::ReplicatedChunkClient>(endpoints, opts);
        std::lock_guard<std::mutex> lock(mu);
        auto [it, _] = replica_pool.emplace(std::move(key), std::move(cli));
        return it->second;
    }

    AllocatedChunk CacheRoute(const FStoreConfig& cfg,
                              std::uint64_t blob_seq_id,
                              SpaceId space_id,
                              const ::fstore::master::v1::ChunkRoute& route) {
        std::vector<std::string> endpoints;
        endpoints.reserve(static_cast<std::size_t>(route.pg().replicas_size()));
        for (int i = 0; i < route.pg().replicas_size(); ++i) {
            endpoints.push_back(route.pg().replicas(i).endpoint());
        }
        const std::uint64_t capacity = route.space().spec().chunk_size();
        const std::uint64_t pg_epoch = route.pg().epoch();
        auto cli = ReplicaClientFor(cfg, endpoints, pg_epoch);
        {
            std::lock_guard<std::mutex> lock(mu);
            chunk_routes[route.chunk_id()] = CachedChunkRoute{
                .endpoints = std::move(endpoints),
                .pg_epoch = pg_epoch,
                .capacity = capacity,
                .client = std::move(cli),
            };
        }
        return AllocatedChunk{
            .chunk_id = route.chunk_id(),
            .blob_seq_id = blob_seq_id,
            .space_id = space_id,
            .capacity = capacity,
        };
    }

    CachedChunkRoute Resolve(const FStoreConfig& cfg,
                             std::string_view chunk_id,
                             bool force_refresh) {
        if (!force_refresh) {
            std::lock_guard<std::mutex> lock(mu);
            if (auto it = chunk_routes.find(std::string(chunk_id)); it != chunk_routes.end()) {
                return it->second;
            }
        }
        const auto located = Meta(cfg).locate_chunk(chunk_id);
        const auto& route = located.chunk();
        std::vector<std::string> endpoints;
        endpoints.reserve(static_cast<std::size_t>(route.pg().replicas_size()));
        for (int i = 0; i < route.pg().replicas_size(); ++i) {
            endpoints.push_back(route.pg().replicas(i).endpoint());
        }
        const std::uint64_t pg_epoch = route.pg().epoch();
        const std::uint64_t capacity = route.space().spec().chunk_size();
        auto cli = ReplicaClientFor(cfg, endpoints, pg_epoch);
        CachedChunkRoute rec{
            .endpoints = std::move(endpoints),
            .pg_epoch = pg_epoch,
            .capacity = capacity,
            .client = std::move(cli),
        };
        std::lock_guard<std::mutex> lock(mu);
        chunk_routes[std::string(chunk_id)] = rec;
        return rec;
    }
};

FStoreChunkAdapter::FStoreChunkAdapter(FStoreConfig config)
    : config_(std::move(config)), impl_(std::make_unique<Impl>()) {}

FStoreChunkAdapter::~FStoreChunkAdapter() = default;

std::uint64_t FStoreChunkAdapter::Capabilities() const noexcept {
    std::uint64_t caps = kCapFrozenFastRead | kCapHedgedRead | kCapRoundRobinRead;
    if (config_.enable_native_ec_tier && !config_.cold_ec_space.empty()) {
        caps |= kCapErasureCoded;
    }
    return caps;
}

Result<CreatedBlob> FStoreChunkAdapter::CreateBlob(SpaceTier /*tier*/,
                                                   std::string_view blob_name,
                                                   std::uint32_t preallocate_chunks,
                                                   std::string_view request_id) {
    try {
        const auto resp = impl_->Meta(config_).create_blob(blob_name, preallocate_chunks, request_id);
        CreatedBlob out;
        out.blob_seq_id = resp.blob().seq_id();
        out.space_id = resp.blob().space_id();
        out.chunks.reserve(static_cast<std::size_t>(resp.chunks_size()));
        for (const auto& route : resp.chunks()) {
            out.chunks.push_back(impl_->CacheRoute(config_, out.blob_seq_id, out.space_id, route));
        }
        return out;
    } catch (...) {
        return TranslateException(std::current_exception());
    }
}

Result<std::vector<AllocatedChunk>> FStoreChunkAdapter::AllocateMoreChunks(
    std::uint64_t blob_seq_id,
    std::uint32_t count,
    std::string_view request_id) {
    try {
        const auto resp = impl_->Meta(config_).allocate_chunks(blob_seq_id, count, request_id);
        std::vector<AllocatedChunk> out;
        out.reserve(static_cast<std::size_t>(resp.chunks_size()));
        for (const auto& route : resp.chunks()) {
            const SpaceId space_id = route.space().id();
            out.push_back(impl_->CacheRoute(config_, blob_seq_id, space_id, route));
        }
        return out;
    } catch (...) {
        return TranslateException(std::current_exception());
    }
}

Result<std::optional<std::uint64_t>> FStoreChunkAdapter::LookupBlobByName(
    SpaceTier /*tier*/,
    std::string_view blob_name) {
    try {
        const auto resp = impl_->Meta(config_).get_blob(blob_name, false);
        if (resp.blob().deleted()) {
            return std::optional<std::uint64_t>{std::nullopt};
        }
        return std::optional<std::uint64_t>{resp.blob().seq_id()};
    } catch (const ::chunkstore::master::RemoteError& e) {
        if (e.code() == ::fstore::master::v1::NOT_FOUND) {
            return std::optional<std::uint64_t>{std::nullopt};
        }
        return MapMasterCode(e.code(), e.what());
    } catch (...) {
        return TranslateException(std::current_exception());
    }
}

Result<std::vector<AllocatedChunk>> FStoreChunkAdapter::AllocateChunks(
    SpaceTier tier,
    std::string_view blob_name,
    std::uint32_t count,
    std::string_view request_id) {
    auto created = CreateBlob(tier, blob_name, count, request_id);
    if (!created) return created.status();
    return std::move(created.value().chunks);
}

Status FStoreChunkAdapter::CreateChunk(const AllocatedChunk& chunk) {
    for (int attempt = 0; attempt < 2; ++attempt) {
        try {
            auto route = impl_->Resolve(config_, chunk.chunk_id, attempt > 0);
            const std::uint64_t cap = chunk.capacity ? chunk.capacity : route.capacity;
            (void)route.client->create_chunk(chunk.chunk_id, cap);
            return Status::Ok();
        } catch (const ::chunkstore::ReplicaCommitError&) {
            if (attempt == 0) continue;
            return TranslateException(std::current_exception());
        } catch (...) {
            return TranslateException(std::current_exception());
        }
    }
    return Status::Error(ErrorCode::kUnavailable, "CreateChunk failed after route refresh");
}

Result<std::uint64_t> FStoreChunkAdapter::Append(std::string_view chunk_id,
                                                 std::uint64_t offset,
                                                 const BufferHandle& data,
                                                 std::uint32_t wait_timeout_ms) {
    try {
        auto route = impl_->Resolve(config_, chunk_id, false);
        butil::IOBuf payload;
        if (!data.empty()) {
            payload.append(data.data(), data.size());
        }
        const auto res = route.client->append(chunk_id, offset, payload, wait_timeout_ms);
        return res.length;
    } catch (...) {
        return TranslateException(std::current_exception());
    }
}

Result<std::uint64_t> FStoreChunkAdapter::SyncChunk(
    std::string_view chunk_id,
    std::optional<std::uint64_t> expected_length) {
    for (int attempt = 0; attempt < 2; ++attempt) {
        try {
            auto route = impl_->Resolve(config_, chunk_id, attempt > 0);
            return route.client->sync_chunk(chunk_id, expected_length);
        } catch (const ::chunkstore::ReplicaCommitError&) {
            if (attempt == 0) continue;
            return TranslateException(std::current_exception());
        } catch (...) {
            return TranslateException(std::current_exception());
        }
    }
    return Status::Error(ErrorCode::kUnavailable, "SyncChunk failed after route refresh");
}

Result<std::uint64_t> FStoreChunkAdapter::FreezeChunk(std::string_view chunk_id,
                                                      std::uint64_t expected_length) {
    for (int attempt = 0; attempt < 2; ++attempt) {
        try {
            auto route = impl_->Resolve(config_, chunk_id, attempt > 0);
            return route.client->freeze_chunk(chunk_id, expected_length);
        } catch (const ::chunkstore::ReplicaCommitError&) {
            if (attempt == 0) continue;
            return TranslateException(std::current_exception());
        } catch (...) {
            return TranslateException(std::current_exception());
        }
    }
    return Status::Error(ErrorCode::kUnavailable, "FreezeChunk failed after route refresh");
}

Result<ChunkReadResult> FStoreChunkAdapter::ReadChunk(std::string_view chunk_id,
                                                      std::uint64_t offset,
                                                      std::size_t length,
                                                      IBufferPool& pool) {
    for (int attempt = 0; attempt < 2; ++attempt) {
        try {
            auto route = impl_->Resolve(config_, chunk_id, attempt > 0);
            const butil::IOBuf buf = route.client->read_chunk(chunk_id, offset, length);
            BufferHandle out = pool.Allocate(buf.size());
            if (!buf.empty()) {
                buf.copy_to(out.data(), buf.size());
            }
            return ChunkReadResult{.data = std::move(out), .state = ChunkState::kFrozen};
        } catch (const ::chunkstore::ReplicaCommitError&) {
            if (attempt == 0) continue;
            return TranslateException(std::current_exception());
        } catch (const ::chunkstore::RpcError&) {
            if (attempt == 0) continue;
            return TranslateException(std::current_exception());
        } catch (...) {
            return TranslateException(std::current_exception());
        }
    }
    return Status::Error(ErrorCode::kUnavailable, "ReadChunk failed after route refresh");
}

Status FStoreChunkAdapter::DeleteBlob(std::uint64_t blob_seq_id) {
    try {
        auto& cli = impl_->Meta(config_);
        try {
            (void)cli.finalize_blob(blob_seq_id);
        } catch (const ::chunkstore::master::RemoteError& e) {
            if (e.code() == ::fstore::master::v1::NOT_FOUND) {
                return Status::Ok();
            }
            // Ignore already-finalized conflicts; proceed to delete_blob.
        }
        (void)cli.delete_blob(blob_seq_id);
        return Status::Ok();
    } catch (const ::chunkstore::master::RemoteError& e) {
        if (e.code() == ::fstore::master::v1::NOT_FOUND) {
            return Status::Ok();
        }
        return MapMasterCode(e.code(), e.what());
    } catch (...) {
        return TranslateException(std::current_exception());
    }
}

#else

namespace {

Status NotLinkedStatus() {
    return Status::Error(
        ErrorCode::kNotSupported,
        "FStore C++20 SDK adapter is not wired in this build; "
        "build on Linux with -DFFS_ENABLE_FSTORE=ON -DFSTORE_SOURCE_DIR=... -DFSTORE_BUILD_DIR=...");
}

}  // namespace

struct FStoreMetaAdapter::Impl {};
struct FStoreChunkAdapter::Impl {};

FStoreMetaAdapter::FStoreMetaAdapter(FStoreConfig config)
    : config_(std::move(config)), impl_(std::make_unique<Impl>()) {}
FStoreMetaAdapter::~FStoreMetaAdapter() = default;

std::uint64_t FStoreMetaAdapter::Capabilities() const noexcept {
    return kCapSingleGroupCas | kCapCoordination | kCapDynamicFhaSdk | kCapMetaspaceQos;
}

Result<std::uint32_t> FStoreMetaAdapter::ShardFor(std::string_view) {
    return NotLinkedStatus();
}

Result<KvGetResponse> FStoreMetaAdapter::Get(std::string_view, std::string_view, bool) {
    return NotLinkedStatus();
}

Result<KvScanResponse> FStoreMetaAdapter::Scan(const KvScanRequest&) {
    return NotLinkedStatus();
}

Result<ConditionalWriteResponse> FStoreMetaAdapter::ConditionalWrite(
    const ConditionalWriteRequest&) {
    return NotLinkedStatus();
}

Result<LeaseInfo> FStoreMetaAdapter::GrantLease(std::string_view,
                                                std::string_view,
                                                std::uint64_t,
                                                std::string_view) {
    return NotLinkedStatus();
}

Status FStoreMetaAdapter::RevokeLease(std::string_view, const LeaseGuard&) {
    return NotLinkedStatus();
}

FStoreChunkAdapter::FStoreChunkAdapter(FStoreConfig config)
    : config_(std::move(config)), impl_(std::make_unique<Impl>()) {}
FStoreChunkAdapter::~FStoreChunkAdapter() = default;

std::uint64_t FStoreChunkAdapter::Capabilities() const noexcept {
    std::uint64_t caps = kCapFrozenFastRead | kCapHedgedRead | kCapRoundRobinRead;
    if (config_.enable_native_ec_tier && !config_.cold_ec_space.empty()) {
        caps |= kCapErasureCoded;
    }
    return caps;
}

Result<CreatedBlob> FStoreChunkAdapter::CreateBlob(SpaceTier,
                                                   std::string_view,
                                                   std::uint32_t,
                                                   std::string_view) {
    return NotLinkedStatus();
}

Result<std::vector<AllocatedChunk>> FStoreChunkAdapter::AllocateMoreChunks(
    std::uint64_t, std::uint32_t, std::string_view) {
    return NotLinkedStatus();
}

Result<std::optional<std::uint64_t>> FStoreChunkAdapter::LookupBlobByName(
    SpaceTier, std::string_view) {
    return NotLinkedStatus();
}

Result<std::vector<AllocatedChunk>> FStoreChunkAdapter::AllocateChunks(
    SpaceTier, std::string_view, std::uint32_t, std::string_view) {
    return NotLinkedStatus();
}

Status FStoreChunkAdapter::CreateChunk(const AllocatedChunk&) {
    return NotLinkedStatus();
}

Result<std::uint64_t> FStoreChunkAdapter::Append(std::string_view,
                                                 std::uint64_t,
                                                 const BufferHandle&,
                                                 std::uint32_t) {
    return NotLinkedStatus();
}

Result<std::uint64_t> FStoreChunkAdapter::SyncChunk(std::string_view,
                                                    std::optional<std::uint64_t>) {
    return NotLinkedStatus();
}

Result<std::uint64_t> FStoreChunkAdapter::FreezeChunk(std::string_view, std::uint64_t) {
    return NotLinkedStatus();
}

Result<ChunkReadResult> FStoreChunkAdapter::ReadChunk(std::string_view,
                                                      std::uint64_t,
                                                      std::size_t,
                                                      IBufferPool&) {
    return NotLinkedStatus();
}

Status FStoreChunkAdapter::DeleteBlob(std::uint64_t) {
    return NotLinkedStatus();
}

#endif

AsyncTask<Status> FStoreChunkAdapter::CreateChunkAsync(AllocatedChunk chunk) {
    return AsyncExecutor::Default().Submit(
        [this, ch = std::move(chunk)]() { return CreateChunk(ch); });
}

AsyncTask<Result<std::uint64_t>> FStoreChunkAdapter::AppendAsync(
    std::string chunk_id,
    std::uint64_t offset,
    BufferHandle data,
    std::uint32_t wait_timeout_ms) {
    return AsyncExecutor::Default().Submit(
        [this, cid = std::move(chunk_id), offset, buf = std::move(data), wait_timeout_ms]() {
            return Append(cid, offset, buf, wait_timeout_ms);
        });
}

AsyncTask<Result<std::uint64_t>> FStoreChunkAdapter::SyncChunkAsync(
    std::string chunk_id,
    std::optional<std::uint64_t> expected_length) {
    return AsyncExecutor::Default().Submit(
        [this, cid = std::move(chunk_id), expected_length]() {
            return SyncChunk(cid, expected_length);
        });
}

AsyncTask<Result<std::uint64_t>> FStoreChunkAdapter::FreezeChunkAsync(
    std::string chunk_id,
    std::uint64_t expected_length) {
    return AsyncExecutor::Default().Submit(
        [this, cid = std::move(chunk_id), expected_length]() {
            return FreezeChunk(cid, expected_length);
        });
}

AsyncTask<Result<ChunkReadResult>> FStoreChunkAdapter::ReadChunkAsync(
    std::string chunk_id,
    std::uint64_t offset,
    std::size_t length,
    IBufferPool& pool) {
    return AsyncExecutor::Default().Submit(
        [this, cid = std::move(chunk_id), offset, length, &pool]() {
            return ReadChunk(cid, offset, length, pool);
        });
}

}  // namespace ffsys::backend
