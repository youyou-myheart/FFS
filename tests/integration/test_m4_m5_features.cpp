#include "backend/memory_backend.hpp"
#include "cache/block_cache.hpp"
#include "client/file_data_engine.hpp"
#include "common/metrics.hpp"
#include "fuse/ffs_fuse.hpp"
#include "meta/meta_engine.hpp"
#include "support/unit.hpp"
#include "worker/maintenance_worker.hpp"

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

namespace {

using namespace ffsys;
using namespace ffsys::backend;
using namespace ffsys::meta;
using namespace ffsys::data;
using namespace ffsys::worker;
using namespace ffsys::fuse;

FFS_TEST(CapsDrivenMetaCacheHitsAndInvalidation) {
    InMemoryMetaStore store;
    MetaEngine meta(store, "m4-cache");
    FFS_EXPECT_OK(meta.Format({.fs_name = "m4-fs"}));
    meta.ConfigureMetaCache({.enabled = true, .ttl_ms = 5000});

    auto dir = meta.Mkdir(kRootIno, "hotdir", 0755);
    FFS_EXPECT_OK(dir.status());
    auto f = meta.Create(dir.value().ino, "weights.bin", 0644);
    FFS_EXPECT_OK(f.status());

    // First Lookup / GetAttr -> misses, populates cache.
    FFS_EXPECT_OK(meta.Lookup(dir.value().ino, "weights.bin").status());
    FFS_EXPECT_OK(meta.GetAttr(f.value().ino).status());

    // Repeated reads must hit client-local metadata cache.
    for (int i = 0; i < 10; ++i) {
        auto lu = meta.Lookup(dir.value().ino, "weights.bin");
        FFS_EXPECT_OK(lu.status());
        FFS_EXPECT_EQ(lu.value().child_ino, f.value().ino);
        auto attr = meta.GetAttr(f.value().ino);
        FFS_EXPECT_OK(attr.status());
        FFS_EXPECT_EQ(attr.value().mode, 0644U);
    }
    const auto st1 = meta.GetMetaCacheStats();
    FFS_EXPECT_TRUE(st1.dentry_hits >= 10ULL);
    FFS_EXPECT_TRUE(st1.attr_hits >= 10ULL);

    // Local SetAttr immediately invalidates cached InodeAttr -> fresh mode visible immediately!
    SetAttrRequest sreq;
    sreq.mask = kSetAttrMode;
    sreq.mode = 0600;
    FFS_EXPECT_OK(meta.SetAttr(f.value().ino, sreq).status());
    auto fresh = meta.GetAttr(f.value().ino);
    FFS_EXPECT_OK(fresh.status());
    FFS_EXPECT_EQ(fresh.value().mode, 0600U);
    FFS_EXPECT_TRUE(meta.GetMetaCacheStats().invalidations >= 1ULL);

    // ReleaseCaps invalidates inode cache as well.
    auto cap = meta.AcquireCaps(f.value().ino, CapHolder{
                                                   .session_id = "s1",
                                                   .lease_id = 1,
                                                   .cap_mask = kCapDataRead,
                                               });
    FFS_EXPECT_OK(cap.status());
    FFS_EXPECT_TRUE(cap.value().granted);
    const auto inv_before = meta.GetMetaCacheStats().invalidations;
    FFS_EXPECT_OK(meta.ReleaseCaps(f.value().ino, "s1"));
    FFS_EXPECT_TRUE(meta.GetMetaCacheStats().invalidations > inv_before);
}

FFS_TEST(PosixAccessFallocateOAppendAndBlockingLock) {
    InMemoryMetaStore store;
    InMemoryChunkEngine chunks;
    AlignedBufferPool pool(4096);
    MetaEngine meta(store, "m4-posix");
    FFS_EXPECT_OK(meta.Format({.fs_name = "m4-posix"}));
    FileDataEngine data(meta, chunks, pool);
    MaintenanceWorker worker(meta, chunks, data);
    FuseFrontend fuse(meta, data, &worker);

    auto f = meta.Create(kRootIno, "app.log", 0640);
    FFS_EXPECT_OK(f.status());
    const Ino ino = f.value().ino;

    SetAttrRequest own;
    own.mask = kSetAttrUid | kSetAttrGid;
    own.uid = 1000;
    own.gid = 2000;
    FFS_EXPECT_OK(meta.SetAttr(ino, own).status());

    // Owner (1000) has RW, not X; group (2000) has R only; other (3000) has none; root bypasses RW.
    FFS_EXPECT_OK(fuse.Access(ino, 1000, 9999, 6 /*R|W*/));
    FFS_EXPECT_EQ(fuse.Access(ino, 1000, 9999, 1 /*X*/).code(), ErrorCode::kPermissionDenied);
    FFS_EXPECT_OK(fuse.Access(ino, 1001, 2000, 4 /*R*/));
    FFS_EXPECT_EQ(fuse.Access(ino, 1001, 2000, 2 /*W*/).code(), ErrorCode::kPermissionDenied);
    FFS_EXPECT_EQ(fuse.Access(ino, 3000, 3000, 4 /*R*/).code(), ErrorCode::kPermissionDenied);
    FFS_EXPECT_OK(fuse.Access(ino, 0, 0, 6 /*root R|W*/));

    // O_APPEND always appends to current EOF even if caller passes offset 0.
    auto fh = fuse.Open(ino, O_RDWR | O_APPEND);
    FFS_EXPECT_OK(fh.status());
    const std::string s1 = "hello-";
    const std::string s2 = "world";
    FFS_EXPECT_OK(fuse.Write(fh.value(), 0,
                             std::span<const std::byte>(
                                 reinterpret_cast<const std::byte*>(s1.data()), s1.size()))
                      .status());
    FFS_EXPECT_OK(fuse.Write(fh.value(), 0,
                             std::span<const std::byte>(
                                 reinterpret_cast<const std::byte*>(s2.data()), s2.size()))
                      .status());
    FFS_EXPECT_EQ(fuse.Read(fh.value(), 0, 11).value(), "hello-world");

    // Fallocate default extend + ZERO_RANGE + PUNCH_HOLE|KEEP_SIZE.
    FFS_EXPECT_OK(fuse.Fallocate(fh.value(), 0, 0, 8192));
    FFS_EXPECT_EQ(meta.GetAttr(ino).value().size, 8192ULL);
    FFS_EXPECT_OK(fuse.Fallocate(fh.value(), kFallocFlZeroRange, 0, 6));
    FFS_EXPECT_EQ(fuse.Read(fh.value(), 0, 11).value(), std::string(6, '\0') + "world");
    FFS_EXPECT_OK(fuse.Fallocate(fh.value(), kFallocFlPunchHole | kFallocFlKeepSize, 6, 5));
    FFS_EXPECT_EQ(fuse.Read(fh.value(), 0, 11).value(), std::string(11, '\0'));
    FFS_EXPECT_EQ(meta.GetAttr(ino).value().size, 8192ULL);
    FFS_EXPECT_OK(fuse.Release(fh.value()));

    // Blocking POSIX lock (F_SETLKW): thread B waits until thread A releases write lock!
    PosixLock lk_a{.owner_id = "rank-0", .pid = 1, .type = PosixLockType::kWrite, .start = 0, .end = 4095};
    PosixLock lk_b{.owner_id = "rank-1", .pid = 2, .type = PosixLockType::kWrite, .start = 0, .end = 4095};
    FFS_EXPECT_OK(fuse.SetLock(ino, lk_a, false, false));

    std::atomic<bool> acquired{false};
    std::thread waiter([&]() {
        auto st = fuse.SetLock(ino, lk_b, false, true /*sleep = F_SETLKW*/);
        acquired.store(st.ok());
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    FFS_EXPECT_TRUE(!acquired.load());
    FFS_EXPECT_OK(meta.ReleaseOwnerLocks(ino, "rank-0"));
    waiter.join();
    FFS_EXPECT_TRUE(acquired.load());
    FFS_EXPECT_OK(meta.ReleaseOwnerLocks(ino, "rank-1"));
}

FFS_TEST(PrometheusMetricsHttpScrapeAndFsck) {
    InMemoryMetaStore store;
    InMemoryChunkEngine chunks;
    AlignedBufferPool pool(4096);
    MetaEngine meta(store, "m5-ops");
    FFS_EXPECT_OK(meta.Format({.fs_name = "m5-fs"}));
    FileDataEngine data(meta, chunks, pool);
    MaintenanceWorker worker(meta, chunks, data);
    FuseFrontend fuse(meta, data, &worker);

    auto f = fuse.CreateAndOpen(kRootIno, "metrics.dat", 0644, O_RDWR);
    FFS_EXPECT_OK(f.status());
    const std::string payload(8192, 'M');
    FFS_EXPECT_OK(fuse.Write(f.value().second, 0,
                             std::span<const std::byte>(
                                 reinterpret_cast<const std::byte*>(payload.data()), payload.size()))
                      .status());
    FFS_EXPECT_EQ(fuse.Read(f.value().second, 0, payload.size()).value(), payload);
    FFS_EXPECT_OK(fuse.Release(f.value().second));
    FFS_EXPECT_OK(fuse.Lookup(kRootIno, "metrics.dat").status());

    // Fsck inspection + repair.
    auto fsck = worker.Fsck(true);
    FFS_EXPECT_OK(fsck.status());
    FFS_EXPECT_TRUE(fsck.value().root_ok);

    // Start Prometheus HTTP server on ephemeral loopback port (port 0) and scrape via TCP!
    metrics::PrometheusHttpServer srv(0);
    FFS_EXPECT_TRUE(srv.Start());
    FFS_EXPECT_TRUE(srv.BoundPort() > 0);

    const int sfd = ::socket(AF_INET, SOCK_STREAM, 0);
    FFS_EXPECT_TRUE(sfd >= 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(srv.BoundPort());
    FFS_EXPECT_EQ(::connect(sfd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
    const char* req = "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n";
    FFS_EXPECT_TRUE(::send(sfd, req, std::strlen(req), 0) > 0);
    std::string resp;
    char buf[1024];
    for (;;) {
        const ssize_t n = ::recv(sfd, buf, sizeof(buf), 0);
        if (n <= 0) break;
        resp.append(buf, static_cast<std::size_t>(n));
    }
    ::close(sfd);
    srv.Stop();

    FFS_EXPECT_TRUE(resp.find("HTTP/1.1 200 OK") != std::string::npos);
    FFS_EXPECT_TRUE(resp.find("ffs_meta_ops_total{op=\"lookup\"}") != std::string::npos);
    FFS_EXPECT_TRUE(resp.find("ffs_data_bytes_total{op=\"write\"}") != std::string::npos);
    FFS_EXPECT_TRUE(resp.find("ffs_op_latency_us_count{op=\"read\"}") != std::string::npos);
}

}  // namespace

int main() {
    return ffsys::test::RunAllTests();
}
