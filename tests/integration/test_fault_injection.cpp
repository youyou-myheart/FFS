#include "backend/memory_backend.hpp"
#include "common/encoding.hpp"
#include "meta/meta_engine.hpp"
#include "support/unit.hpp"

#include <atomic>
#include <cstring>
#include <functional>
#include <string>
#include <vector>

namespace {

// Deterministic fault-injecting wrapper around IMetaStore (inspired by FStore & vecdb
// controlled fault tests). Supports dropped replies (write commits remotely then returns
// transport timeout), injected write rejections, and cross-route audit verification.
class FaultInjectingMetaStore final : public ffsys::backend::IMetaStore {
public:
    explicit FaultInjectingMetaStore(ffsys::backend::IMetaStore& inner) : inner_(inner) {}

    std::uint64_t Capabilities() const noexcept override { return inner_.Capabilities(); }

    ffsys::Result<ffsys::backend::KvGetResponse> Get(std::string_view route_key,
                                                     std::string_view key,
                                                     bool allow_stale = false) override {
        return inner_.Get(route_key, key, allow_stale);
    }

    ffsys::Result<ffsys::backend::KvScanResponse> Scan(
        const ffsys::backend::KvScanRequest& req) override {
        return inner_.Scan(req);
    }

    ffsys::Result<ffsys::backend::ConditionalWriteResponse> ConditionalWrite(
        const ffsys::backend::ConditionalWriteRequest& req) override {
        ++write_calls;
        if (on_write) {
            if (auto injected = on_write(req); injected.has_value()) {
                return *injected;
            }
        }
        auto res = inner_.ConditionalWrite(req);
        if (drop_next_reply.exchange(false)) {
            return ffsys::Status::Error(ffsys::ErrorCode::kTimeout, "injected dropped reply");
        }
        return res;
    }

    ffsys::Result<ffsys::backend::LeaseInfo> GrantLease(std::string_view route_key,
                                                        std::string_view session_id,
                                                        std::uint64_t ttl_ms,
                                                        std::string_view request_id) override {
        return inner_.GrantLease(route_key, session_id, ttl_ms, request_id);
    }

    ffsys::Status RevokeLease(std::string_view route_key,
                              const ffsys::backend::LeaseGuard& guard) override {
        return inner_.RevokeLease(route_key, guard);
    }

    std::atomic<std::uint64_t> write_calls{0};
    std::atomic<bool> drop_next_reply{false};
    std::function<std::optional<ffsys::Status>(const ffsys::backend::ConditionalWriteRequest&)>
        on_write;

private:
    ffsys::backend::IMetaStore& inner_;
};

void TestRequestIdIdempotencyOnDroppedReply() {
    ffsys::backend::InMemoryMetaStore raw;
    FaultInjectingMetaStore store(raw);

    // Commit a conditional write whose reply is dropped in transit.
    ffsys::backend::ConditionalWriteRequest req;
    req.route_key = ffsys::RouteKeys::InoGroup(42);
    req.request_id = "idemp-req-1";
    req.compares.push_back({.key = "k", .expected_exists = false});
    req.mutations.push_back({.op = ffsys::backend::KvMutation::Op::kPut, .key = "k", .value = "v1"});

    store.drop_next_reply.store(true);
    auto first = store.ConditionalWrite(req);
    unit::check(!first.ok() && first.status().code() == ffsys::ErrorCode::kTimeout,
                "first call sees dropped reply timeout");

    // Retrying with the exact same request_id + payload returns original matched receipt.
    auto retry = store.ConditionalWrite(req);
    unit::check(retry.ok() && retry.value().matched,
                "idempotent retry after dropped reply must succeed with original receipt");

    // Reusing same request_id with mutated payload must be rejected with CONFLICT.
    req.mutations[0].value = "v2-tampered";
    auto conflict = store.ConditionalWrite(req);
    unit::check(!conflict.ok() && conflict.status().code() == ffsys::ErrorCode::kConflict,
                "reused request_id with altered payload must return kConflict");
}

void TestLeaseGuardRevocationFencing() {
    ffsys::backend::InMemoryMetaStore raw;
    const std::string route = ffsys::RouteKeys::InoGroup(99);
    auto lease = raw.GrantLease(route, "client-A", 3000, "grant-1").value();
    ffsys::backend::LeaseGuard guard{
        .lease_id = lease.lease_id,
        .generation = lease.generation,
        .session_id = lease.session_id,
    };

    // Write with active lease succeeds.
    ffsys::backend::ConditionalWriteRequest w1;
    w1.route_key = route;
    w1.request_id = "w-active";
    w1.lease_guard = guard;
    w1.mutations.push_back({.op = ffsys::backend::KvMutation::Op::kPut, .key = "head", .value = "1"});
    unit::check(raw.ConditionalWrite(w1).ok(), "write with live lease succeeds");

    // Revoke lease; subsequent guarded write must be fenced (kStale).
    unit::check(raw.RevokeLease(route, guard).ok(), "revoke lease");
    ffsys::backend::ConditionalWriteRequest w2;
    w2.route_key = route;
    w2.request_id = "w-after-revoke";
    w2.lease_guard = guard;
    w2.mutations.push_back({.op = ffsys::backend::KvMutation::Op::kPut, .key = "head", .value = "2"});
    auto r2 = raw.ConditionalWrite(w2);
    unit::check(!r2.ok() && r2.status().code() == ffsys::ErrorCode::kStale,
                "write after lease revocation must be fenced with kStale");
    unit::check(raw.Get(route, "head").value().value == "1", "fenced write must not mutate state");
}

void TestCreateDentryFailureCleansUpOrphan() {
    ffsys::backend::InMemoryMetaStore raw;
    FaultInjectingMetaStore store(raw);
    ffsys::meta::MetaEngine meta(store, "fault-node");
    unit::check(meta.Format({.fs_name = "fault-fs"}).ok(), "format");

    // Inject I/O error specifically on dentry insertion; verify orphan inode & GC record cleaned.
    store.on_write = [](const ffsys::backend::ConditionalWriteRequest& req)
        -> std::optional<ffsys::Status> {
        if (req.request_id.find("create-dentry") != std::string::npos) {
            return ffsys::Status::Error(ffsys::ErrorCode::kIoError, "injected dentry write failure");
        }
        return std::nullopt;
    };

    auto created = meta.Create(ffsys::kRootIno, "doomed.bin");
    unit::check(!created.ok() && created.status().code() == ffsys::ErrorCode::kIoError,
                "create fails when dentry insert fails");

    store.on_write = nullptr;
    unit::check(!meta.Lookup(ffsys::kRootIno, "doomed.bin").ok(), "dentry absent");
    auto orphans = meta.ListPendingOrphanGcs();
    unit::check(orphans.ok() && orphans.value().empty(),
                "orphan GC registration must be cleaned up on compensation");
}

void TestCreateConcurrentWriteNoLostUpdate() {
    ffsys::backend::InMemoryMetaStore raw;
    FaultInjectingMetaStore store(raw);
    ffsys::meta::MetaEngine meta_a(store, "client-A");
    ffsys::meta::MetaEngine meta_b(raw, "client-B");
    unit::check(meta_a.Format({.fs_name = "race-fs"}).ok(), "format");

    // Simulate client B racing in right after client A inserts the dentry and BEFORE
    // client A clears its orphan marker (Step 3). Client B writes inline data; client A's
    // Step 3 must NEVER clobber Client B's size/payload!
    bool raced = false;
    store.on_write = [&](const ffsys::backend::ConditionalWriteRequest& req)
        -> std::optional<ffsys::Status> {
        if (!raced && req.request_id.find("clear-orphan-mark") != std::string::npos) {
            raced = true;
            auto d = meta_b.Lookup(ffsys::kRootIno, "raced.txt");
            unit::check(d.ok(), "client B sees dentry immediately after step 2");
            unit::check(meta_b.PutInline(d.value().child_ino, "concurrent-client-B-data").ok(),
                        "client B writes inline data before client A step 3");
        }
        return std::nullopt;
    };

    auto f = meta_a.Create(ffsys::kRootIno, "raced.txt");
    unit::check(f.ok() && raced, "create completed with concurrent writer race");

    auto attr = meta_b.GetAttr(f.value().ino);
    unit::check(attr.ok() && attr.value().size == std::strlen("concurrent-client-B-data"),
                "client A step 3 must NOT overwrite client B's attr.size (no Lost Update)");
    unit::check(meta_b.GetInline(f.value().ino).value() == "concurrent-client-B-data",
                "client B's inline payload preserved");
}

}  // namespace

int main() {
    return unit::run({
        {"RequestIdIdempotencyOnDroppedReply", TestRequestIdIdempotencyOnDroppedReply},
        {"LeaseGuardRevocationFencing", TestLeaseGuardRevocationFencing},
        {"CreateDentryFailureCleansUpOrphan", TestCreateDentryFailureCleansUpOrphan},
        {"CreateConcurrentWriteNoLostUpdate", TestCreateConcurrentWriteNoLostUpdate},
    });
}
