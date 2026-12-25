#include "backend/fstore/fstore_backend.hpp"
#include "common/encoding.hpp"

#ifdef FFS_ENABLE_FSTORE
#include "sdk/chunk_client.hpp"
#include "sdk/ec_blob_tier.hpp"
#include "sdk/fmaster_client.hpp"
#include "sdk/fmeta_distributed_client.hpp"
#include "sdk/replica_client_pool.hpp"
#include "sdk/space_client.hpp"

#include <atomic>
#include <butil/iobuf.h>
#include <chrono>
#include <cstring>
#include <mutex>
#include <unistd.h>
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

namespace {
NotificationInfo FromWireNotification(const ::fstore::meta::v1::NotifyResponse& resp) {
    NotificationInfo info;
    const auto& n = resp.notification();
    info.notify_id = n.id();
    info.topic = n.topic();
    info.payload = n.payload();
    info.revision = resp.revision();
    switch (n.state()) {
        case ::fstore::meta::v1::Notification::COMPLETE:
            info.state = NotifyState::kComplete;
            break;
        case ::fstore::meta::v1::Notification::TARGET_EXPIRED:
            info.state = NotifyState::kTargetExpired;
            break;
        case ::fstore::meta::v1::Notification::TIMED_OUT:
            info.state = NotifyState::kTimedOut;
            break;
        default:
            info.state = NotifyState::kPending;
            break;
    }
    for (const auto& t : n.targets()) {
        info.targets.push_back(NotifyTarget{.lease_id = t.lease_id(), .generation = t.generation()});
    }
    for (const auto& a : n.acknowledgements()) {
        info.acked_sessions.push_back(a.session_id());
    }
    return info;
}
}  // namespace

Result<WatchResponse> FStoreMetaAdapter::Watch(const WatchRequest& req) {
    try {
        auto& cli = impl_->Client(config_);
        const std::uint32_t shard_id = cli.ShardFor(req.route_key);
        ::fstore::meta::v1::WatchRequest wire;
        wire.set_pool(config_.meta_pool);
        wire.set_shard_id(shard_id);
        wire.set_route_key(req.route_key);
        wire.set_prefix(req.prefix);
        wire.set_from_revision(req.from_revision);
        wire.set_limit(req.limit ? req.limit : 64U);
        wire.set_wait_ms(req.wait_ms);
        switch (req.domain) {
            case WatchDomain::kNotifications:
                wire.set_domain(::fstore::meta::v1::WatchRequest::NOTIFICATIONS);
                break;
            case WatchDomain::kLeases:
                wire.set_domain(::fstore::meta::v1::WatchRequest::LEASES);
                break;
            default:
                wire.set_domain(::fstore::meta::v1::WatchRequest::KV);
                break;
        }
        const auto resp = cli.Watch(std::move(wire));
        WatchResponse out;
        out.revision = resp.revision();
        out.next_revision = resp.next_revision();
        out.more = resp.more();
        for (const auto& batch : resp.batches()) {
            for (const auto& ev : batch.events()) {
                out.events.push_back(WatchEvent{
                    .op = (ev.operation() == ::fstore::meta::v1::KVMutation::DELETE)
                              ? KvMutation::Op::kDelete
                              : KvMutation::Op::kPut,
                    .key = ev.key(),
                    .value = ev.value(),
                    .revision = batch.revision(),
                });
            }
        }
        return out;
    } catch (...) {
        return TranslateException(std::current_exception());
    }
}

Result<NotificationInfo> FStoreMetaAdapter::BeginNotify(const BeginNotifyRequest& req) {
    try {
        auto& cli = impl_->Client(config_);
        const std::uint32_t shard_id = cli.ShardFor(req.route_key);
        ::fstore::meta::v1::BeginNotifyRequest wire;
        wire.set_pool(config_.meta_pool);
        wire.set_shard_id(shard_id);
        wire.set_request_id(req.request_id);
        wire.set_topic(req.topic);
        wire.set_payload(req.payload);
        wire.set_timeout_ms(req.timeout_ms);
        for (const auto& t : req.targets) {
            auto* wt = wire.add_targets();
            wt->set_lease_id(t.lease_id);
            wt->set_generation(t.generation);
        }
        return FromWireNotification(cli.BeginNotify(std::move(wire)));
    } catch (...) {
        return TranslateException(std::current_exception());
    }
}

Result<NotificationInfo> FStoreMetaAdapter::AckNotify(const AckNotifyRequest& req) {
    try {
        auto& cli = impl_->Client(config_);
        const std::uint32_t shard_id = cli.ShardFor(req.route_key);
        ::fstore::meta::v1::AckNotifyRequest wire;
        wire.set_pool(config_.meta_pool);
        wire.set_shard_id(shard_id);
        wire.set_notify_id(req.notify_id);
        auto* lg = wire.mutable_lease();
        lg->set_pool(config_.meta_pool);
        lg->set_shard_id(shard_id);
        lg->set_lease_id(req.lease.lease_id);
        lg->set_generation(req.lease.generation);
        lg->set_session_id(req.lease.session_id);
        wire.set_result(req.result);
        return FromWireNotification(cli.AckNotify(std::move(wire)));
    } catch (...) {
        return TranslateException(std::current_exception());
    }
}

Result<NotificationInfo> FStoreMetaAdapter::GetNotify(std::string_view route_key,
                                                      std::string_view notify_id) {
    try {
        auto& cli = impl_->Client(config_);
        const std::uint32_t shard_id = cli.ShardFor(route_key);
        ::fstore::meta::v1::GetNotifyRequest wire;
        wire.set_pool(config_.meta_pool);
        wire.set_shard_id(shard_id);
        wire.set_notify_id(std::string(notify_id));
        return FromWireNotification(cli.GetNotify(std::move(wire)));
    } catch (...) {
        return TranslateException(std::current_exception());
    }
}

struct FStoreChunkAdapter::Impl {
    static constexpr std::uint64_t kEcBlobSeqBit = (1ULL << 62);
    static constexpr std::string_view kEcChunkPrefix = "ec:";

    struct CachedChunkRoute {
        std::vector<std::string> endpoints;
        std::uint64_t pg_epoch = 0;
        std::uint64_t capacity = 0;
        std::shared_ptr<::chunkstore::ReplicatedChunkClient> client;
    };

    struct EcStagedChunk {
        std::uint64_t blob_seq_id = 0;
        std::string bytes;
    };

    std::unique_ptr<::chunkstore::meta::DistributedClient> meta_client;
    std::unique_ptr<::chunkstore::meta::DistributedClient> ec_meta_client;
    std::unordered_map<std::string, std::unique_ptr<::chunkstore::meta::DistributedClient>> pool_clients;
    std::unordered_map<std::uint64_t, std::string> blob_pools;
    std::unique_ptr<::chunkstore::tier::EcBlobTier> ec_tier;
    std::mutex mu;
    std::unordered_map<std::string, CachedChunkRoute> chunk_routes;
    std::unordered_map<std::string, std::shared_ptr<::chunkstore::ReplicatedChunkClient>> replica_pool;
    std::unordered_map<std::string, EcStagedChunk> ec_staging;
    std::unordered_map<std::uint64_t, std::uint32_t> ec_blob_next_idx;
    std::unordered_map<std::string, ::chunkstore::tier::EcBlobManifest> ec_manifests;
    std::atomic<std::uint64_t> kv_req_seq{1};

    static bool IsEcChunkId(std::string_view chunk_id) noexcept {
        return chunk_id.starts_with(kEcChunkPrefix);
    }
    static bool IsEcBlobSeq(std::uint64_t blob_seq_id) noexcept {
        return (blob_seq_id & kEcBlobSeqBit) != 0;
    }
    static bool HasColdEc(const FStoreConfig& cfg) noexcept {
        return cfg.enable_native_ec_tier && !cfg.cold_ec_space.empty();
    }
    static std::string EcPoolName(const FStoreConfig& cfg) {
        return cfg.cold_ec_pool.empty() ? cfg.cold_ec_space : cfg.cold_ec_pool;
    }

    std::string NextKvReqId(std::string_view tag) {
        const auto now_ns = static_cast<std::uint64_t>(
            std::chrono::steady_clock::now().time_since_epoch().count());
        return "ffs-ec-" + std::string(tag) + "-" + std::to_string(::getpid()) + "-" +
               std::to_string(now_ns) + "-" +
               std::to_string(kv_req_seq.fetch_add(1, std::memory_order_relaxed));
    }

    ::chunkstore::meta::DistributedClient& Meta(const FStoreConfig& cfg) {
        std::lock_guard<std::mutex> lock(mu);
        if (!meta_client) {
            meta_client = std::make_unique<::chunkstore::meta::DistributedClient>(
                cfg.master_endpoint, cfg.meta_pool, cfg.connect_timeout_ms, cfg.rpc_timeout_ms);
        }
        return *meta_client;
    }

    static std::string PoolNameForChunkSize(const FStoreConfig& cfg, std::uint64_t chunk_size) {
        if (chunk_size > 0) {
            if (auto it = cfg.chunk_size_pools.find(chunk_size);
                it != cfg.chunk_size_pools.end() && !it->second.empty()) {
                return it->second;
            }
        }
        return cfg.meta_pool;
    }

    ::chunkstore::meta::DistributedClient& MetaForPool(const FStoreConfig& cfg,
                                                       const std::string& pool_name) {
        if (pool_name.empty() || pool_name == cfg.meta_pool) {
            return Meta(cfg);
        }
        std::lock_guard<std::mutex> lock(mu);
        auto& cli = pool_clients[pool_name];
        if (!cli) {
            cli = std::make_unique<::chunkstore::meta::DistributedClient>(
                cfg.master_endpoint, pool_name, cfg.connect_timeout_ms, cfg.rpc_timeout_ms);
        }
        return *cli;
    }

    ::chunkstore::meta::DistributedClient& MetaForBlob(const FStoreConfig& cfg,
                                                       std::uint64_t blob_seq_id) {
        std::string pool_name;
        {
            std::lock_guard<std::mutex> lock(mu);
            if (auto it = blob_pools.find(blob_seq_id); it != blob_pools.end()) {
                pool_name = it->second;
            }
        }
        return MetaForPool(cfg, pool_name);
    }

    ::chunkstore::meta::DistributedClient& EcMeta(const FStoreConfig& cfg) {
        std::lock_guard<std::mutex> lock(mu);
        if (!ec_meta_client) {
            ec_meta_client = std::make_unique<::chunkstore::meta::DistributedClient>(
                cfg.master_endpoint, EcPoolName(cfg), cfg.connect_timeout_ms, cfg.rpc_timeout_ms);
        }
        return *ec_meta_client;
    }

    ::chunkstore::tier::EcBlobTier& EcTier(const FStoreConfig& cfg) {
        std::lock_guard<std::mutex> lock(mu);
        if (!ec_tier) {
            ::chunkstore::ClientOptions opts;
            opts.connect_timeout_ms = cfg.connect_timeout_ms;
            opts.timeout_ms = cfg.rpc_timeout_ms;
            ec_tier = std::make_unique<::chunkstore::tier::EcBlobTier>(opts);
        }
        return *ec_tier;
    }

    void PutKv(const FStoreConfig& cfg,
               const std::string& route_key,
               const std::string& key,
               const std::string& value,
               std::string_view tag) {
        ::fstore::meta::v1::KVWriteRequest wire;
        wire.set_pool(cfg.meta_pool);
        wire.set_route_key(route_key);
        wire.set_request_id(NextKvReqId(tag));
        auto* m = wire.add_mutations();
        m->set_operation(::fstore::meta::v1::KVMutation::PUT);
        m->set_key(key);
        m->set_value(value);
        (void)Meta(cfg).WriteKV(std::move(wire));
    }

    void DeleteKv(const FStoreConfig& cfg,
                  const std::string& route_key,
                  const std::string& key,
                  std::string_view tag) {
        ::fstore::meta::v1::KVWriteRequest wire;
        wire.set_pool(cfg.meta_pool);
        wire.set_route_key(route_key);
        wire.set_request_id(NextKvReqId(tag));
        auto* m = wire.add_mutations();
        m->set_operation(::fstore::meta::v1::KVMutation::DELETE);
        m->set_key(key);
        (void)Meta(cfg).WriteKV(std::move(wire));
    }

    std::optional<std::string> GetKv(const FStoreConfig& cfg,
                                     const std::string& route_key,
                                     const std::string& key) {
        ::fstore::meta::v1::KVGetRequest req;
        req.set_pool(cfg.meta_pool);
        req.set_route_key(route_key);
        req.set_key(key);
        req.set_allow_stale(false);
        const auto resp = Meta(cfg).GetKV(std::move(req));
        if (!resp.found()) return std::nullopt;
        return resp.value();
    }

    ::chunkstore::tier::EcBlobManifest LoadEcManifest(const FStoreConfig& cfg,
                                                      std::string_view chunk_id) {
        {
            std::lock_guard<std::mutex> lock(mu);
            if (auto it = ec_manifests.find(std::string(chunk_id)); it != ec_manifests.end()) {
                return it->second;
            }
        }
        const std::string rk = "ffs_ec_m:" + std::string(chunk_id);
        auto raw = GetKv(cfg, rk, "manifest");
        if (!raw.has_value()) {
            throw ::chunkstore::master::RemoteError(
                ::fstore::master::v1::NOT_FOUND, "EC manifest not found for " + std::string(chunk_id));
        }
        auto parsed = ::chunkstore::tier::EcBlobTier::parse_manifest(*raw);
        std::lock_guard<std::mutex> lock(mu);
        ec_manifests[std::string(chunk_id)] = parsed;
        return parsed;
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

Status FStoreChunkAdapter::EnsureColdEcSpace(std::uint32_t data_shards,
                                             std::uint32_t parity_shards,
                                             std::uint64_t chunk_size,
                                             std::uint64_t stripe_bytes,
                                             std::uint32_t initial_pgs) {
    if (!Impl::HasColdEc(config_)) {
        return Status::Error(ErrorCode::kInvalidArgument, "cold_ec_space is not configured");
    }
    try {
        ::chunkstore::master::Client master(
            config_.master_endpoint, config_.connect_timeout_ms, config_.rpc_timeout_ms);
        ::fstore::master::v1::CreateSpaceRequest req;
        req.set_name(config_.cold_ec_space);
        req.set_initial_pg_count(initial_pgs);
        auto* spec = req.mutable_spec();
        spec->set_chunk_size(chunk_size);
        spec->mutable_placement_policy()->set_mode(
            ::fstore::master::v1::PlacementPolicy::SINGLE_DATACENTER);
        auto* ec = spec->mutable_ec();
        ec->set_data_shards(data_shards);
        ec->set_parity_shards(parity_shards);
        ec->set_stripe_bytes(stripe_bytes);
        (void)master.create_space(req);
        return Status::Ok();
    } catch (const ::chunkstore::master::RemoteError& e) {
        if (e.code() == ::fstore::master::v1::CONFLICT) {
            return Status::Ok();  // Space already exists.
        }
        return MapMasterCode(e.code(), e.what());
    } catch (...) {
        return TranslateException(std::current_exception());
    }
}

Result<CreatedBlob> FStoreChunkAdapter::CreateBlob(SpaceTier tier,
                                                   std::string_view blob_name,
                                                   std::uint32_t preallocate_chunks,
                                                   std::string_view request_id,
                                                   std::uint64_t chunk_size) {
    if (tier == SpaceTier::kColdEc && Impl::HasColdEc(config_)) {
        try {
            const std::uint64_t h = StableHash64(blob_name);
            const std::uint64_t ec_seq =
                Impl::kEcBlobSeqBit | ((h & ((1ULL << 62) - 1ULL)) ? (h & ((1ULL << 62) - 1ULL)) : 1ULL);
            const std::uint32_t count = std::max<std::uint32_t>(1U, preallocate_chunks);
            const std::uint64_t cap = (chunk_size > 0) ? chunk_size : kLogicalChunkSize;
            CreatedBlob out;
            out.blob_seq_id = ec_seq;
            out.space_id = 0xEC00U;
            out.chunks.reserve(count);
            {
                std::lock_guard<std::mutex> lock(impl_->mu);
                auto& next_idx = impl_->ec_blob_next_idx[ec_seq];
                for (std::uint32_t i = 0; i < count; ++i) {
                    const std::uint32_t idx = next_idx++;
                    const std::string cid =
                        std::string(Impl::kEcChunkPrefix) + EncodeBe64Hex(ec_seq) + ":" +
                        std::to_string(idx);
                    impl_->ec_staging[cid] = Impl::EcStagedChunk{.blob_seq_id = ec_seq, .bytes = {}};
                    out.chunks.push_back(AllocatedChunk{
                        .chunk_id = cid,
                        .blob_seq_id = ec_seq,
                        .space_id = out.space_id,
                        .capacity = cap,
                    });
                }
            }
            impl_->PutKv(config_, "ffs_ec_name:" + std::string(blob_name), "seq",
                         EncodeBe64Hex(ec_seq), "ec-name");
            return out;
        } catch (...) {
            return TranslateException(std::current_exception());
        }
    }
    try {
        const std::string pool_name = Impl::PoolNameForChunkSize(config_, chunk_size);
        const auto resp =
            impl_->MetaForPool(config_, pool_name).create_blob(blob_name, preallocate_chunks, request_id);
        CreatedBlob out;
        out.blob_seq_id = resp.blob().seq_id();
        out.space_id = resp.blob().space_id();
        if (pool_name != config_.meta_pool) {
            std::lock_guard<std::mutex> lock(impl_->mu);
            impl_->blob_pools[out.blob_seq_id] = pool_name;
        }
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
    if (Impl::IsEcBlobSeq(blob_seq_id) && Impl::HasColdEc(config_)) {
        const std::uint32_t n = std::max<std::uint32_t>(1U, count);
        std::vector<AllocatedChunk> out;
        out.reserve(n);
        std::lock_guard<std::mutex> lock(impl_->mu);
        auto& next_idx = impl_->ec_blob_next_idx[blob_seq_id];
        for (std::uint32_t i = 0; i < n; ++i) {
            const std::uint32_t idx = next_idx++;
            const std::string cid =
                std::string(Impl::kEcChunkPrefix) + EncodeBe64Hex(blob_seq_id) + ":" +
                std::to_string(idx);
            impl_->ec_staging[cid] = Impl::EcStagedChunk{.blob_seq_id = blob_seq_id, .bytes = {}};
            out.push_back(AllocatedChunk{
                .chunk_id = cid,
                .blob_seq_id = blob_seq_id,
                .space_id = 0xEC00U,
                .capacity = kLogicalChunkSize,
            });
        }
        return out;
    }
    try {
        const auto resp =
            impl_->MetaForBlob(config_, blob_seq_id).allocate_chunks(blob_seq_id, count, request_id);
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
    SpaceTier tier,
    std::string_view blob_name) {
    if (tier == SpaceTier::kColdEc && Impl::HasColdEc(config_)) {
        try {
            auto val = impl_->GetKv(config_, "ffs_ec_name:" + std::string(blob_name), "seq");
            if (!val.has_value() || val->empty()) return std::optional<std::uint64_t>{std::nullopt};
            char* endptr = nullptr;
            const std::uint64_t seq = std::strtoull(val->c_str(), &endptr, 16);
            if (endptr == val->c_str()) return std::optional<std::uint64_t>{std::nullopt};
            return std::optional<std::uint64_t>{seq};
        } catch (...) {
            return TranslateException(std::current_exception());
        }
    }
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
    if (Impl::IsEcChunkId(chunk.chunk_id)) {
        std::lock_guard<std::mutex> lock(impl_->mu);
        auto& st = impl_->ec_staging[chunk.chunk_id];
        if (st.blob_seq_id == 0) st.blob_seq_id = chunk.blob_seq_id;
        return Status::Ok();
    }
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
    if (Impl::IsEcChunkId(chunk_id)) {
        std::lock_guard<std::mutex> lock(impl_->mu);
        auto it = impl_->ec_staging.find(std::string(chunk_id));
        if (it == impl_->ec_staging.end()) {
            return Status::Error(ErrorCode::kNotFound, "EC staging chunk not found");
        }
        auto& buf = it->second.bytes;
        if (offset != buf.size()) {
            return Status::Error(ErrorCode::kOffsetConflict, "EC staging append offset mismatch");
        }
        if (!data.empty()) {
            buf.append(reinterpret_cast<const char*>(data.data()), data.size());
        }
        return static_cast<std::uint64_t>(buf.size());
    }
    try {
        auto route = impl_->Resolve(config_, chunk_id, false);
        butil::IOBuf payload;
        if (!data.empty()) {
            // Zero-copy view into aligned BufferHandle (safe: synchronous append completes
            // before data leaves scope; avoids host memcpy on every Append RPC).
            payload.append_user_data(
                const_cast<std::byte*>(data.data()), data.size(), [](void*) {});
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
    if (Impl::IsEcChunkId(chunk_id)) {
        std::lock_guard<std::mutex> lock(impl_->mu);
        auto it = impl_->ec_staging.find(std::string(chunk_id));
        if (it == impl_->ec_staging.end()) {
            return Status::Error(ErrorCode::kNotFound, "EC staging chunk not found");
        }
        if (expected_length.has_value() && it->second.bytes.size() != *expected_length) {
            return Status::Error(ErrorCode::kConflict, "EC staging length mismatch");
        }
        return static_cast<std::uint64_t>(it->second.bytes.size());
    }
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
    if (Impl::IsEcChunkId(chunk_id)) {
        try {
            std::string payload;
            std::uint64_t blob_seq_id = 0;
            {
                std::lock_guard<std::mutex> lock(impl_->mu);
                auto it = impl_->ec_staging.find(std::string(chunk_id));
                if (it == impl_->ec_staging.end()) {
                    return Status::Error(ErrorCode::kNotFound, "EC staging chunk not found");
                }
                if (it->second.bytes.size() != expected_length) {
                    return Status::Error(ErrorCode::kConflict, "EC freeze expected_length mismatch");
                }
                blob_seq_id = it->second.blob_seq_id;
                payload = std::move(it->second.bytes);
                impl_->ec_staging.erase(it);
            }
            // Allocate a real FMaster-managed EC PG placement via FMeta EC pool, then encode
            // and stripe RS(k+m) shards across those exact distinct FServers using EcBlobTier.
            const auto ec_alloc = impl_->EcMeta(config_).create_blob(
                "ec-" + std::string(chunk_id) + "-" + impl_->NextKvReqId("b"), 1,
                impl_->NextKvReqId("ec-alloc"));
            if (ec_alloc.chunks_size() == 0) {
                return Status::Error(ErrorCode::kIoError, "EC pool returned zero chunks");
            }
            const auto& route = ec_alloc.chunks(0);
            const auto& spec = route.space().spec();
            ::chunkstore::tier::EcPolicy policy;
            if (spec.has_ec()) {
                policy.data_shards = spec.ec().data_shards();
                policy.parity_shards = spec.ec().parity_shards();
                if (spec.ec().stripe_bytes() > 0) {
                    policy.stripe_bytes = static_cast<std::size_t>(spec.ec().stripe_bytes());
                }
            }
            std::vector<std::string> endpoints;
            endpoints.reserve(static_cast<std::size_t>(route.pg().replicas_size()));
            for (int i = 0; i < route.pg().replicas_size(); ++i) {
                endpoints.push_back(route.pg().replicas(i).endpoint());
            }
            const auto manifest = impl_->EcTier(config_).write_ec_blob(
                ec_alloc.blob().seq_id(), ec_alloc.blob().space_id(), payload, endpoints, policy);
            const std::string encoded = ::chunkstore::tier::EcBlobTier::serialize_manifest(manifest);
            impl_->PutKv(config_, "ffs_ec_m:" + std::string(chunk_id), "manifest", encoded,
                         "ec-manifest");
            if (blob_seq_id != 0) {
                impl_->PutKv(config_, "ffs_ec_b:" + EncodeBe64Hex(blob_seq_id),
                             "c/" + std::string(chunk_id), "1", "ec-blob-index");
            }
            {
                std::lock_guard<std::mutex> lock(impl_->mu);
                impl_->ec_manifests[std::string(chunk_id)] = manifest;
            }
            return expected_length;
        } catch (...) {
            return TranslateException(std::current_exception());
        }
    }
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
    if (Impl::IsEcChunkId(chunk_id)) {
        try {
            const auto manifest = impl_->LoadEcManifest(config_, chunk_id);
            const std::size_t avail =
                (offset < manifest.logical_length)
                    ? static_cast<std::size_t>(
                          std::min<std::uint64_t>(length, manifest.logical_length - offset))
                    : 0U;
            BufferHandle out = pool.Allocate(avail);
            if (avail > 0) {
                const std::string bytes = impl_->EcTier(config_).read_ec_blob(manifest, offset, avail);
                if (!bytes.empty()) {
                    std::memcpy(out.data(), bytes.data(), std::min(avail, bytes.size()));
                }
            }
            return ChunkReadResult{.data = std::move(out), .state = ChunkState::kFrozen};
        } catch (...) {
            return TranslateException(std::current_exception());
        }
    }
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
    if (Impl::IsEcBlobSeq(blob_seq_id) && Impl::HasColdEc(config_)) {
        try {
            const std::string rk = "ffs_ec_b:" + EncodeBe64Hex(blob_seq_id);
            ::fstore::meta::v1::KVScanRequest scan;
            scan.set_pool(config_.meta_pool);
            scan.set_route_key(rk);
            scan.set_prefix("c/");
            scan.set_limit(1024);
            const auto resp = impl_->Meta(config_).ScanKV(std::move(scan));
            for (const auto& entry : resp.entries()) {
                if (entry.key().size() > 2) {
                    const std::string cid = entry.key().substr(2);
                    try {
                        const auto manifest = impl_->LoadEcManifest(config_, cid);
                        impl_->EcTier(config_).delete_ec_blob(manifest, false);
                        if (manifest.seq_id != 0) {
                            auto& ec_meta = impl_->EcMeta(config_);
                            try {
                                (void)ec_meta.finalize_blob(manifest.seq_id);
                            } catch (...) {
                            }
                            try {
                                (void)ec_meta.delete_blob(manifest.seq_id);
                            } catch (...) {
                            }
                        }
                    } catch (...) {
                    }
                    impl_->DeleteKv(config_, "ffs_ec_m:" + cid, "manifest", "ec-del-m");
                    impl_->DeleteKv(config_, rk, entry.key(), "ec-del-idx");
                    std::lock_guard<std::mutex> lock(impl_->mu);
                    impl_->ec_manifests.erase(cid);
                }
            }
            return Status::Ok();
        } catch (...) {
            return TranslateException(std::current_exception());
        }
    }
    try {
        auto& cli = impl_->MetaForBlob(config_, blob_seq_id);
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

Result<WatchResponse> FStoreMetaAdapter::Watch(const WatchRequest&) {
    return NotLinkedStatus();
}

Result<NotificationInfo> FStoreMetaAdapter::BeginNotify(const BeginNotifyRequest&) {
    return NotLinkedStatus();
}

Result<NotificationInfo> FStoreMetaAdapter::AckNotify(const AckNotifyRequest&) {
    return NotLinkedStatus();
}

Result<NotificationInfo> FStoreMetaAdapter::GetNotify(std::string_view, std::string_view) {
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
                                                   std::string_view,
                                                   std::uint64_t) {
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

Status FStoreChunkAdapter::EnsureColdEcSpace(std::uint32_t,
                                             std::uint32_t,
                                             std::uint64_t,
                                             std::uint64_t,
                                             std::uint32_t) {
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
