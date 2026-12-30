#include "backend/memory_backend.hpp"
#include "client/file_data_engine.hpp"
#include "common/buffer_pool.hpp"
#include "common/encoding.hpp"
#include "fuse/ffs_fuse.hpp"
#include "meta/meta_engine.hpp"
#include "support/unit.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <fcntl.h>
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace ffsys;

FFS_TEST(RangeCapsLockExpansionAndSubRangeSplit) {
    backend::InMemoryMetaStore store;
    meta::MetaEngine meta(store, "range-caps-test");
    FFS_EXPECT_OK(meta.Format({}));

    auto f = meta.Create(kRootIno, "shared_tensor.bin", 0644);
    FFS_EXPECT_OK(f.status());
    const Ino ino = f.value().ino;

    // 1. Client A requests Fw on [0, 4095]; because no other writer exists, Lock Expansion
    // grants [0, UINT64_MAX] so subsequent writes need zero extra Cap RPCs.
    CapHolder req_a;
    req_a.session_id = "rank-0";
    req_a.lease_id = 101;
    req_a.cap_mask = kCapDataWrite | kCapStatWrite;
    req_a.range_start = 0;
    req_a.range_end = 4095;
    auto res_a = meta.AcquireCaps(ino, req_a, /*allow_expansion=*/true);
    FFS_EXPECT_OK(res_a.status());
    FFS_EXPECT_TRUE(res_a.value().granted);
    FFS_EXPECT_EQ(res_a.value().granted_start, 0ULL);
    FFS_EXPECT_EQ(res_a.value().granted_end, UINT64_MAX);

    // 2. Client B requests Fw on [64MiB, 128MiB - 1] -> conflicts with rank-0's expanded lock.
    constexpr std::uint64_t kSeg = 64ULL << 20;
    CapHolder req_b;
    req_b.session_id = "rank-1";
    req_b.lease_id = 102;
    req_b.cap_mask = kCapDataWrite;
    req_b.range_start = kSeg;
    req_b.range_end = 2 * kSeg - 1;
    auto conflict = meta.AcquireCaps(ino, req_b, /*allow_expansion=*/true);
    FFS_EXPECT_OK(conflict.status());
    FFS_EXPECT_TRUE(!conflict.value().granted);
    FFS_EXPECT_EQ(conflict.value().conflicting_holders.size(), 1U);
    FFS_EXPECT_EQ(conflict.value().conflicting_holders[0].session_id, "rank-0");

    // 3. Client A shrinks/splits its expanded lock by releasing [64MiB, 128MiB - 1].
    // Client A should automatically keep left [0, 64MiB - 1] and right [128MiB, UINT64_MAX]!
    FFS_EXPECT_OK(meta.ReleaseCaps(ino, "rank-0", kCapDataWrite, kSeg, 2 * kSeg - 1));

    // 4. Now Client B acquires [64MiB, 128MiB - 1] with zero conflict (non-overlapping parallel Fw)!
    auto res_b = meta.AcquireCaps(ino, req_b, /*allow_expansion=*/true);
    FFS_EXPECT_OK(res_b.status());
    FFS_EXPECT_TRUE(res_b.value().granted);
    FFS_EXPECT_EQ(res_b.value().granted_start, kSeg);
    FFS_EXPECT_EQ(res_b.value().granted_end, 2 * kSeg - 1);

    // 5. Verify Client A still holds [0, 64MiB - 1] so Client C trying to write [0, 4095] conflicts!
    CapHolder req_c;
    req_c.session_id = "rank-2";
    req_c.lease_id = 103;
    req_c.cap_mask = kCapDataWrite;
    req_c.range_start = 0;
    req_c.range_end = 4095;
    auto res_c = meta.AcquireCaps(ino, req_c, /*allow_expansion=*/false);
    FFS_EXPECT_OK(res_c.status());
    FFS_EXPECT_TRUE(!res_c.value().granted);
    FFS_EXPECT_EQ(res_c.value().conflicting_holders.size(), 1U);
    FFS_EXPECT_EQ(res_c.value().conflicting_holders[0].session_id, "rank-0");
}

FFS_TEST(RangeCapsExpiredHolderAutoReclaimed) {
    backend::InMemoryMetaStore store;
    meta::MetaEngine meta(store, "range-caps-expiry");
    FFS_EXPECT_OK(meta.Format({}));

    auto f = meta.Create(kRootIno, "orphan_lock.bin", 0644);
    FFS_EXPECT_OK(f.status());
    const Ino ino = f.value().ino;

    // Dead client holds an already-expired lock (expires_at_ns = 1).
    CapHolder dead;
    dead.session_id = "crashed-rank";
    dead.lease_id = 999;
    dead.cap_mask = kCapDataWrite;
    dead.range_start = 0;
    dead.range_end = 4095;
    dead.expires_at_ns = 1;  // way in the past
    auto r1 = meta.AcquireCaps(ino, dead, /*allow_expansion=*/false);
    FFS_EXPECT_OK(r1.status());
    FFS_EXPECT_TRUE(r1.value().granted);

    // Live client immediately reclaims the range without blocking.
    CapHolder live;
    live.session_id = "healthy-rank";
    live.lease_id = 1000;
    live.cap_mask = kCapDataWrite;
    live.range_start = 0;
    live.range_end = 4095;
    auto r2 = meta.AcquireCaps(ino, live, /*allow_expansion=*/true);
    FFS_EXPECT_OK(r2.status());
    FFS_EXPECT_TRUE(r2.value().granted);
    FFS_EXPECT_EQ(r2.value().granted_start, 0ULL);
    FFS_EXPECT_EQ(r2.value().granted_end, UINT64_MAX);
}

FFS_TEST(ActiveCapRevokeViaWatchAndFuseFrontend) {
    backend::InMemoryMetaStore store;
    backend::InMemoryChunkEngine chunks;
    AlignedBufferPool pool(4096);
    meta::MetaEngine meta_a(store, "client-a");
    meta::MetaEngine meta_b(store, "client-b");
    FFS_EXPECT_OK(meta_a.Format({}));
    meta_a.ConfigureMetaCache({.enabled = true, .ttl_ms = 5000});
    data::FileDataEngine data_a(meta_a, chunks, pool);
    data::FileDataEngine data_b(meta_b, chunks, pool);
    fuse::FuseFrontend fuse_a(meta_a, data_a);

    auto created = fuse_a.CreateAndOpen(kRootIno, "active_revoke.bin", 0644, O_RDWR);
    FFS_EXPECT_OK(created.status());
    const Ino ino = created.value().first.ino;
    const std::uint64_t fh_a = created.value().second;

    // Grant a real lease for Client A so BeginNotify / AckNotify carries valid LeaseGuard.
    auto lease_a = store.GrantLease(RouteKeys::InoGroup(ino), "client-a", 10000, "req-lease-a");
    FFS_EXPECT_OK(lease_a.status());
    backend::LeaseGuard guard_a;
    guard_a.lease_id = lease_a.value().lease_id;
    guard_a.generation = lease_a.value().generation;
    guard_a.session_id = lease_a.value().session_id;

    // Client A acquires expanded Fw on [0, UINT64_MAX] and writes dirty data into its open handle.
    CapHolder cap_a;
    cap_a.session_id = "client-a";
    cap_a.lease_id = lease_a.value().lease_id;
    cap_a.lease_generation = lease_a.value().generation;
    cap_a.cap_mask = kCapDataWrite | kCapStatWrite;
    cap_a.range_start = 0;
    cap_a.range_end = 4095;
    auto acq_a = meta_a.AcquireCaps(ino, cap_a, /*allow_expansion=*/true);
    FFS_EXPECT_OK(acq_a.status());
    FFS_EXPECT_TRUE(acq_a.value().granted);

    const std::string payload = "dirty-data-flushed-on-revoke!";
    auto wr = fuse_a.Write(fh_a, 0,
                           std::span<const std::byte>(
                               reinterpret_cast<const std::byte*>(payload.data()), payload.size()));
    FFS_EXPECT_OK(wr.status());
    // Warm MetaCache on Client A.
    FFS_EXPECT_OK(meta_a.GetAttr(ino).status());

    // Spawn Client A's Watch(kNotifications) listener thread.
    std::atomic<bool> revoke_handled{false};
    std::string captured_notify_id;
    std::thread watcher([&]() {
        backend::WatchRequest wreq;
        wreq.route_key = RouteKeys::InoGroup(ino);
        wreq.domain = backend::WatchDomain::kNotifications;
        wreq.prefix = meta::MetaEngine::CapRevokeTopic(ino);
        wreq.from_revision = 0;
        wreq.wait_ms = 2000;
        auto wres = store.Watch(wreq);
        if (!wres.ok() || wres.value().events.empty()) return;
        for (const auto& ev : wres.value().events) {
            meta::MetaEngine::CapRevokeMessage msg;
            if (!meta::MetaEngine::DecodeCapRevokeMessage(ev.value, msg)) continue;
            std::string notify_id;
            if (const auto bar = ev.key.rfind('|'); bar != std::string::npos) {
                notify_id = ev.key.substr(bar + 1);
            }
            captured_notify_id = notify_id;
            auto st = fuse_a.HandleCapRevoke(msg, "client-a", guard_a, notify_id);
            if (st.ok()) {
                revoke_handled.store(true, std::memory_order_release);
                break;
            }
        }
    });

    // Give watcher thread a tiny moment to enter Watch(), then Client B calls AcquireCapsWithRevoke
    // for range [64MiB, 128MiB - 1].
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    constexpr std::uint64_t kSeg = 64ULL << 20;
    CapHolder cap_b;
    cap_b.session_id = "client-b";
    cap_b.lease_id = 202;
    cap_b.cap_mask = kCapDataWrite;
    cap_b.range_start = kSeg;
    cap_b.range_end = 2 * kSeg - 1;

    const auto t0 = std::chrono::steady_clock::now();
    auto acq_b = meta_b.AcquireCapsWithRevoke(ino, cap_b, /*timeout_ms=*/2000, /*allow_expansion=*/true);
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();

    watcher.join();

    FFS_EXPECT_TRUE(revoke_handled.load(std::memory_order_acquire));
    FFS_EXPECT_OK(acq_b.status());
    FFS_EXPECT_TRUE(acq_b.value().granted);
    FFS_EXPECT_EQ(acq_b.value().granted_start, kSeg);
    FFS_EXPECT_EQ(acq_b.value().granted_end, 2 * kSeg - 1);
    FFS_EXPECT_TRUE(elapsed_ms < 1000);

    // Verify notification transitioned to kComplete in store!
    FFS_EXPECT_TRUE(!captured_notify_id.empty());
    auto ninfo = store.GetNotify(RouteKeys::InoGroup(ino), captured_notify_id);
    FFS_EXPECT_OK(ninfo.status());
    FFS_EXPECT_EQ(static_cast<int>(ninfo.value().state), static_cast<int>(backend::NotifyState::kComplete));

    // Verify Client A's dirty write was flushed and is immediately readable by Client B!
    auto rd_b = data_b.ReadString(ino, 0, payload.size());
    FFS_EXPECT_OK(rd_b.status());
    FFS_EXPECT_EQ(rd_b.value(), payload);

    FFS_EXPECT_OK(fuse_a.Release(fh_a));
}

FFS_TEST(ZeroPollingPosixBlockingLockWakeupViaWatch) {
    backend::InMemoryMetaStore store;
    meta::MetaEngine meta(store, "watch-posix-lock");
    FFS_EXPECT_OK(meta.Format({}));

    auto f = meta.Create(kRootIno, "lock_target.bin", 0644);
    FFS_EXPECT_OK(f.status());
    const Ino ino = f.value().ino;

    PosixLock lk1;
    lk1.owner_id = "owner-1";
    lk1.session_id = "sess-1";
    lk1.type = PosixLockType::kWrite;
    lk1.start = 0;
    lk1.end = 4095;
    FFS_EXPECT_OK(meta.SetPosixLock(ino, lk1, /*unlock=*/false));

    std::atomic<bool> acquired{false};
    std::atomic<std::int64_t> wake_ms{0};
    std::thread waiter([&]() {
        PosixLock lk2;
        lk2.owner_id = "owner-2";
        lk2.session_id = "sess-2";
        lk2.type = PosixLockType::kWrite;
        lk2.start = 0;
        lk2.end = 4095;
        const auto t0 = std::chrono::steady_clock::now();
        auto st = meta.SetPosixLockBlocking(ino, lk2, /*timeout_ms=*/2000);
        wake_ms.store(
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count(),
            std::memory_order_release);
        if (st.ok()) {
            acquired.store(true, std::memory_order_release);
        }
    });

    // Release owner-1 lock after 40ms; waiter should wake up via Watch right after release.
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    FFS_EXPECT_OK(meta.ReleaseOwnerLocks(ino, "owner-1"));

    waiter.join();
    FFS_EXPECT_TRUE(acquired.load(std::memory_order_acquire));
    FFS_EXPECT_TRUE(wake_ms.load(std::memory_order_acquire) < 500);
}

FFS_TEST(ConfigurableStripe1ToMAndVariableChunkSize) {
    backend::InMemoryMetaStore store;
    backend::InMemoryChunkEngine chunks;
    AlignedBufferPool pool(4096);
    meta::MetaEngine meta(store, "stripe-test");
    FFS_EXPECT_OK(meta.Format({}));
    data::FileDataEngine data(meta, chunks, pool);

    // 1. Configure a directory with Lustre-style setstripe: M=4 parallel Segment Blob lanes,
    //    chunk_size = 4 MiB.
    auto dir = meta.Mkdir(kRootIno, "striped_dir", 0755);
    FFS_EXPECT_OK(dir.status());
    constexpr std::uint64_t k4MiB = 4ULL << 20;
    FFS_EXPECT_OK(meta.SetStripe(dir.value().ino, StripePolicy{
                                                      .stripe_count = 4,
                                                      .stripe_size = k4MiB,
                                                  }));

    // 2. Child file automatically inherits stripe_count=4, stripe_size=4MiB with zero extra RTT.
    auto f = meta.Create(dir.value().ino, "parallel_tensor.bin", 0644);
    FFS_EXPECT_OK(f.status());
    FFS_EXPECT_EQ(f.value().stripe_count, 4U);
    FFS_EXPECT_EQ(f.value().stripe_size, k4MiB);

    // 3. Write 16 MiB (4 stripes x 4 MiB) in a single FileWriteSession:
    //    must lazily create 4 distinct Segment Blobs (1:M with M=4), each with 4 MiB chunks!
    const std::size_t total_len = 4 * static_cast<std::size_t>(k4MiB);
    std::string payload(total_len, '\0');
    for (std::size_t s = 0; s < 4; ++s) {
        std::fill_n(payload.data() + s * static_cast<std::size_t>(k4MiB),
                    static_cast<std::size_t>(k4MiB), static_cast<char>('A' + s));
    }

    auto ws = data.OpenWriteSession(f.value().ino, "writer-1to4");
    auto wr = ws->WriteString(0, payload);
    FFS_EXPECT_OK(wr.status());
    FFS_EXPECT_EQ(wr.value(), total_len);
    FFS_EXPECT_EQ(ws->stripe_count(), 4U);
    FFS_EXPECT_EQ(ws->stripe_size(), k4MiB);
    FFS_EXPECT_EQ(ws->blob_seq_ids().size(), 4U);
    FFS_EXPECT_OK(ws->Close());

    // 4. Verify 4 distinct sealed segments are registered on the file and every stripe reads back
    //    byte-for-byte identical, including cross-stripe range reads!
    auto segs = meta.ListSegments(f.value().ino);
    FFS_EXPECT_OK(segs.status());
    FFS_EXPECT_EQ(segs.value().size(), 4U);

    // Cross-boundary read spanning [3.5 MiB, 12.5 MiB) across all 4 stripes.
    const std::uint64_t check_off = (3ULL << 20) + (512ULL << 10);
    const std::size_t check_len = 9ULL << 20;
    auto rd = data.ReadString(f.value().ino, check_off, check_len);
    FFS_EXPECT_OK(rd.status());
    FFS_EXPECT_EQ(rd.value(), payload.substr(static_cast<std::size_t>(check_off), check_len));

    // 5. Changing stripe_size on a file that already has extents must be rejected to protect slot indexing,
    //    while changing stripe_count (M) remains allowed!
    auto bad = meta.SetStripe(f.value().ino, StripePolicy{.stripe_count = 4, .stripe_size = 8ULL << 20});
    FFS_EXPECT_TRUE(!bad.ok());
    FFS_EXPECT_OK(meta.SetStripe(f.value().ino, StripePolicy{.stripe_count = 8, .stripe_size = k4MiB}));

    // 6. Truncate across custom 4 MiB stripe boundary (to 6 MiB) drops slots 2..3 and zero-shadows slot 1.
    FFS_EXPECT_OK(meta.Truncate(f.value().ino, 6ULL << 20));
    auto rd_trunc = data.ReadString(f.value().ino, 4ULL << 20, 2ULL << 20);
    FFS_EXPECT_OK(rd_trunc.status());
    FFS_EXPECT_EQ(rd_trunc.value(), std::string(2ULL << 20, 'B'));
}

FFS_TEST(BufferedStreamingWriteCoalescingAndDeferredCommit) {
    backend::InMemoryMetaStore store;
    backend::InMemoryChunkEngine chunks;
    AlignedBufferPool pool(4096);
    meta::MetaEngine meta(store, "stream-write-test");
    FFS_EXPECT_OK(meta.Format({}));
    data::FileDataEngine data(meta, chunks, pool);

    auto f = meta.Create(kRootIno, "stream_ckpt.bin", 0644);
    FFS_EXPECT_OK(f.status());

    data::WriteSessionOptions sopts;
    sopts.pack_writes_in_open_chunk = true;
    sopts.defer_extent_commit = true;
    sopts.write_buffer_bytes = 256ULL * 1024ULL;  // 256 KiB coalescing buffer
    sopts.max_inflight_writes = 4;                // 4-way async pipeline reusing 1 Blob
    auto ws = data.OpenWriteSession(f.value().ino, "stream-writer", sopts);

    // Stream 16 x 64 KiB = 1 MiB sequentially; dispatches 4 x 256 KiB zero-copy async chunks
    // in parallel across FServers while reusing 1 single Segment Blob!
    std::string full_payload;
    full_payload.reserve(16 * 65536);
    for (int i = 0; i < 16; ++i) {
        std::string blk(65536, static_cast<char>('a' + (i % 26)));
        auto wr = ws->WriteString(static_cast<std::uint64_t>(i) * 65536ULL, blk);
        FFS_EXPECT_OK(wr.status());
        full_payload.append(blk);
    }
    FFS_EXPECT_TRUE(ws->HasPendingWrites());
    FFS_EXPECT_OK(ws->Close());
    FFS_EXPECT_TRUE(!ws->HasPendingWrites());

    // Must have created only 1 Blob (reused across all 4 parallel chunks)!
    FFS_EXPECT_EQ(ws->blob_seq_ids().size(), 1U);
    auto exts = meta.ListExtents(f.value().ino);
    FFS_EXPECT_OK(exts.status());
    FFS_EXPECT_EQ(exts.value().size(), 4U);

    auto rd = data.ReadString(f.value().ino, 0, full_payload.size());
    FFS_EXPECT_OK(rd.status());
    FFS_EXPECT_EQ(rd.value(), full_payload);
}

}  // namespace

int main() { return ffsys::test::RunAllTests(); }
