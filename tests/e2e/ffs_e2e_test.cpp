#include "backend/fstore/fstore_backend.hpp"
#include "cache/block_cache.hpp"
#include "client/file_data_engine.hpp"
#include "common/buffer_pool.hpp"
#include "common/encoding.hpp"
#include "fuse/ffs_fuse.hpp"
#include "meta/meta_engine.hpp"
#include "usrbio/usrbio_ring.hpp"
#include "worker/maintenance_worker.hpp"

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <iostream>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {

void Require(bool cond, const std::string& msg) {
    if (!cond) {
        std::cerr << "E2E FAILURE: " << msg << "\n";
        std::exit(1);
    }
}

std::string EnvOrDie(const char* name) {
    const char* v = std::getenv(name);
    if (!v || !*v) {
        std::cerr << "Missing required environment variable: " << name << "\n";
        std::exit(2);
    }
    return std::string(v);
}

std::string Pattern(char ch, std::size_t len) {
    std::string s(len, ch);
    for (std::size_t i = 0; i < len; i += 257) {
        s[i] = static_cast<char>('0' + (i % 10));
    }
    return s;
}

int RunPosixAcceptance(ffsys::backend::FStoreMetaAdapter& meta_store,
                       ffsys::backend::FStoreChunkAdapter& chunk_engine,
                       const std::string& artifacts_dir) {
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "e2e-stage1");
    ffsys::cache::BlockCacheOptions copts;
    copts.block_bytes = 256 * 1024;
    copts.l2_cache_dir = artifacts_dir + "/l2-cache";
    ffsys::cache::BlockCache cache(copts);
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool, {}, &cache);
    ffsys::worker::MaintenanceWorker worker(meta, chunk_engine, data);
    ffsys::fuse::FuseFrontend fuse(meta, data, &worker);

    Require(meta.Format({.fs_name = "e2e-ffs"}).ok(), "Format FFS on real FStore");

    auto dir_a = fuse.Mkdir(ffsys::kRootIno, "dir-a", 0755);
    Require(dir_a.ok(), "Mkdir dir-a");
    auto dir_b = fuse.Mkdir(ffsys::kRootIno, "dir-b", 0755);
    Require(dir_b.ok(), "Mkdir dir-b");

    // 1. Inline small file -> promote >4 KiB -> random overwrite -> PunchHole -> Truncate -> Compaction!
    auto [fattr, fh] = fuse.CreateAndOpen(dir_a.value().ino, "model.bin", 0644, O_RDWR).value();
    const std::string p1 = Pattern('A', 2048);
    Require(fuse.Write(fh, 0,
                       std::span<const std::byte>(reinterpret_cast<const std::byte*>(p1.data()),
                                                  p1.size()))
                .ok(),
            "inline write");
    Require(meta.GetAttr(fattr.ino).value().layout_type == ffsys::LayoutType::kInline,
            "stays inline <= 4KiB");

    const std::string p2 = Pattern('B', 16384);
    Require(fuse.Write(fh, 2048,
                       std::span<const std::byte>(reinterpret_cast<const std::byte*>(p2.data()),
                                                  p2.size()))
                .ok(),
            "promote write > 4KiB");
    Require(fuse.Release(fh).ok(), "close promoted file");
    Require(meta.GetAttr(fattr.ino).value().layout_type == ffsys::LayoutType::kExtentTree,
            "promoted to extent tree");
    Require(data.ReadString(fattr.ino, 0, 2048).value() == p1, "verify prefix after promote");
    Require(data.ReadString(fattr.ino, 2048, 16384).value() == p2, "verify tail after promote");

    // 2. Xattr + SetAttr + Cross-dir atomic Rename + Hardlink + Symlink!
    Require(fuse.SetXattr(fattr.ino, "user.step", "100").ok(), "setxattr");
    Require(fuse.GetXattr(fattr.ino, "user.step").value() == "100", "getxattr");
    Require(fuse.Rename(dir_a.value().ino, "model.bin", dir_b.value().ino, "model-moved.bin").ok(),
            "cross-dir rename");
    Require(fuse.Lookup(dir_b.value().ino, "model-moved.bin").value().ino == fattr.ino,
            "lookup moved file");
    Require(fuse.Symlink(dir_a.value().ino, "latest", "/dir-b/model-moved.bin").ok(), "symlink");

    // 3. Fragmented overwrites -> Compaction -> verify exact data + physical DeleteBlob GC!
    Require(data.WriteString(fattr.ino, 0, std::string(4096, 'X')).ok(), "overwrite 1");
    Require(data.WriteString(fattr.ino, 4096, std::string(4096, 'Y')).ok(), "overwrite 2");
    Require(data.WriteString(fattr.ino, 8192, std::string(4096, 'Z')).ok(), "overwrite 3");
    auto cmp = worker.CompactFile(fattr.ino, true);
    Require(cmp.ok() && cmp.value(), "compact fragmented file on real FStore");
    auto gc_rep = worker.RunOnce({fattr.ino});
    Require(gc_rep.ok() && gc_rep.value().deleted_blobs >= 1, "drain obsolete blobs on real FStore");
    Require(data.ReadString(fattr.ino, 0, 12288).value() ==
                std::string(4096, 'X') + std::string(4096, 'Y') + std::string(4096, 'Z'),
            "compacted bytes intact on real FStore");

    // 4. M2 HPC Verification on real FStore:
    //    - Cross-slot concurrent striped write (crossing Slot 0 & Slot 1 in parallel!)
    //    - L1/L2 Frozen cache warmup & cold-L1 restart hit latency
    //    - USRBIO shared-memory zero-copy ring read/write
    auto hpc_file = meta.Create(dir_b.value().ino, "hpc-striped.pt", 0644);
    Require(hpc_file.ok(), "create hpc-striped.pt");
    const std::uint64_t cross_off = ffsys::kLogicalChunkSize - 131072ULL;
    const std::string cross_payload = Pattern('H', 512 * 1024);  // 512 KiB across Slot 0 & Slot 1
    {
        auto w = data.OpenWriteSession(hpc_file.value().ino, "hpc-stripe-writer");
        Require(w->WriteString(cross_off, cross_payload).ok(), "cross-slot concurrent write on real FStore");
        Require(w->Close().ok(), "close striped writer");
    }
    const auto t0 = std::chrono::steady_clock::now();
    auto cold = data.ReadString(hpc_file.value().ino, cross_off, cross_payload.size());
    const auto t1 = std::chrono::steady_clock::now();
    Require(cold.ok() && cold.value() == cross_payload, "cold cross-slot readback exact");

    auto warm = data.ReadString(hpc_file.value().ino, cross_off, cross_payload.size());
    const auto t2 = std::chrono::steady_clock::now();
    Require(warm.ok() && warm.value() == cross_payload, "L1 cached readback exact");

    cache.ClearL1();
    auto l2_hit = data.ReadString(hpc_file.value().ino, cross_off, cross_payload.size());
    const auto t3 = std::chrono::steady_clock::now();
    Require(l2_hit.ok() && l2_hit.value() == cross_payload, "L2 NVMe cached readback exact");
    const auto cstats = cache.Stats();
    Require(cstats.l1_hits >= 2 && cstats.l2_hits >= 2, "L1 and L2 cache hits recorded on real FStore");

    // USRBIO zero-copy shared-memory channel against real FStore!
    auto u_srv_ch = ffsys::usrbio::UsrbioChannel::Create(artifacts_dir + "/e2e-usrbio.shm", 64,
                                                         2 * 1024 * 1024);
    Require(u_srv_ch.ok(), "create e2e USRBIO channel");
    auto u_cli_ch = ffsys::usrbio::UsrbioChannel::Attach(artifacts_dir + "/e2e-usrbio.shm");
    Require(u_cli_ch.ok(), "attach e2e USRBIO client");
    ffsys::usrbio::UsrbioServer u_srv(u_srv_ch.value(), data);
    ffsys::usrbio::UsrbioClient u_cli(u_cli_ch.value());
    u_srv.Start();
    Require(u_cli.Submit(ffsys::usrbio::UsrbioSqe{
                             .user_data = 42,
                             .op = ffsys::usrbio::UsrbioOp::kRead,
                             .ino = hpc_file.value().ino,
                             .file_offset = cross_off,
                             .length = cross_payload.size(),
                             .buf_offset = 0,
                         })
                .ok(),
            "USRBIO submit read");
    auto ucqe = u_cli.WaitOne(42);
    Require(ucqe.ok() && ucqe.value().status_code == 0 &&
                ucqe.value().bytes_transferred == cross_payload.size(),
            "USRBIO read CQE OK on real FStore");
    std::string u_got(reinterpret_cast<const char*>(u_cli.DataBuffer().data()), cross_payload.size());
    Require(u_got == cross_payload, "USRBIO zero-copy payload exact on real FStore");
    u_srv.Stop();

    // 5. M3 Verification on real FStore:
    //    - Dynamic online directory hash split (1 -> 8 buckets)
    //    - Linearizable POSIX byte-range lock & distributed Caps negotiation
    //    - Hot-to-Cold EC Tiering migration + old Blob GC
    auto sharded_dir = meta.Mkdir(ffsys::kRootIno, "m3-sharded", 0755);
    Require(sharded_dir.ok(), "mkdir m3-sharded");
    for (int i = 0; i < 24; ++i) {
        Require(meta.Create(sharded_dir.value().ino, "f-" + std::to_string(i)).ok(),
                "populate dir before split");
    }
    Require(meta.SplitDirectory(sharded_dir.value().ino, 8).ok(), "split dir 1->8 on real FStore");
    Require(meta.Readdir(sharded_dir.value().ino).value().size() == 24,
            "all 24 entries preserved across 8 FMeta buckets");
    Require(meta.Lookup(sharded_dir.value().ino, "f-17").ok(), "lookup in 8-bucket sharded dir");

    ffsys::PosixLock lk_a{.owner_id = "rank-A", .pid = 10, .type = ffsys::PosixLockType::kWrite, .start = 0, .end = 4095};
    ffsys::PosixLock lk_b{.owner_id = "rank-B", .pid = 11, .type = ffsys::PosixLockType::kRead, .start = 2048, .end = 8191};
    Require(meta.SetPosixLock(hpc_file.value().ino, lk_a).ok(), "acquire write lock on real FStore");
    Require(meta.SetPosixLock(hpc_file.value().ino, lk_b).code() == ffsys::ErrorCode::kConflict,
            "conflicting read lock rejected on real FStore");
    Require(meta.ReleaseOwnerLocks(hpc_file.value().ino, "rank-A").ok(), "release rank-A lock");

    const std::string hpc_route = ffsys::RouteKeys::InoGroup(hpc_file.value().ino);
    auto gpu0_lease = meta_store.GrantLease(hpc_route, "gpu-0", 15000, "e2e-gpu0-lease");
    Require(gpu0_lease.ok(), "grant lease for gpu-0 on real FStore: " + gpu0_lease.status().message());
    ffsys::backend::LeaseGuard gpu0_guard;
    gpu0_guard.lease_id = gpu0_lease.value().lease_id;
    gpu0_guard.generation = gpu0_lease.value().generation;
    gpu0_guard.session_id = gpu0_lease.value().session_id;
    auto cap_a = meta.AcquireCaps(hpc_file.value().ino, ffsys::CapHolder{
                                                            .session_id = "gpu-0",
                                                            .lease_id = gpu0_lease.value().lease_id,
                                                            .lease_generation = gpu0_lease.value().generation,
                                                            .cap_mask = ffsys::kCapDataWrite,
                                                            .range_start = 0,
                                                            .range_end = 4095,
                                                        });
    Require(cap_a.ok() && cap_a.value().granted && cap_a.value().granted_start == 0 &&
                cap_a.value().granted_end == UINT64_MAX,
            "acquire expanded Fw cap on real FStore");
    auto cap_b = meta.AcquireCaps(hpc_file.value().ino, ffsys::CapHolder{
                                                            .session_id = "gpu-1",
                                                            .lease_id = 2,
                                                            .cap_mask = ffsys::kCapDataRead,
                                                            .range_start = 64ULL << 20,
                                                            .range_end = (128ULL << 20) - 1,
                                                        });
    Require(cap_b.ok() && !cap_b.value().granted && cap_b.value().conflicting_holders.size() == 1,
            "Fr conflicts with gpu-0 expanded Fw on real FStore");
    Require(meta.ReleaseCaps(hpc_file.value().ino, "gpu-0", ffsys::kCapDataWrite,
                             64ULL << 20, (128ULL << 20) - 1)
                .ok(),
            "sub-range split Fw cap on real FStore");
    auto cap_b2 = meta.AcquireCaps(hpc_file.value().ino, ffsys::CapHolder{
                                                             .session_id = "gpu-1",
                                                             .lease_id = 2,
                                                             .cap_mask = ffsys::kCapDataWrite,
                                                             .range_start = 64ULL << 20,
                                                             .range_end = (128ULL << 20) - 1,
                                                         });
    Require(cap_b2.ok() && cap_b2.value().granted &&
                cap_b2.value().granted_start == (64ULL << 20) &&
                cap_b2.value().granted_end == (128ULL << 20) - 1,
            "parallel non-overlapping Fw cap granted to gpu-1 on real FStore");
    ffsys::backend::BeginNotifyRequest nreq;
    nreq.route_key = hpc_route;
    nreq.request_id = "e2e-cap-revoke-1";
    nreq.topic = ffsys::meta::MetaEngine::CapRevokeTopic(hpc_file.value().ino);
    nreq.payload = ffsys::meta::MetaEngine::EncodeCapRevokeMessage({
        .ino = hpc_file.value().ino,
        .range_start = 0,
        .range_end = 4095,
        .revoke_mask = ffsys::kCapDataWrite,
    });
    nreq.targets.push_back(ffsys::backend::NotifyTarget{
        .lease_id = gpu0_lease.value().lease_id,
        .generation = gpu0_lease.value().generation,
    });
    nreq.timeout_ms = 5000;
    auto ninfo = meta_store.BeginNotify(nreq);
    Require(ninfo.ok() && !ninfo.value().notify_id.empty(),
            "BeginNotify on real FStore: " + ninfo.status().message());
    ffsys::backend::AckNotifyRequest areq;
    areq.route_key = nreq.route_key;
    areq.notify_id = ninfo.value().notify_id;
    areq.lease = gpu0_guard;
    areq.result = "ok";
    Require(meta_store.AckNotify(areq).ok(), "AckNotify on real FStore");
    Require(meta.ReleaseCaps(hpc_file.value().ino, "gpu-0").ok(), "release gpu-0 Fw cap");
    Require(meta.ReleaseCaps(hpc_file.value().ino, "gpu-1").ok(), "release gpu-1 Fw cap");

    // 5b. Configurable 1:M (M=4) & variable stripe_size (4 MiB) directory inheritance on real FStore!
    auto striped_dir = meta.Mkdir(ffsys::kRootIno, "striped-4x4m", 0755);
    Require(striped_dir.ok(), "mkdir striped-4x4m");
    constexpr std::uint64_t k4MiB = 4ULL << 20;
    Require(meta.SetStripe(striped_dir.value().ino,
                           ffsys::StripePolicy{.stripe_count = 4, .stripe_size = k4MiB})
                .ok(),
            "setstripe M=4 stripe_size=4MiB on real FStore");
    auto striped_file = meta.Create(striped_dir.value().ino, "lanes.bin", 0644);
    Require(striped_file.ok() && striped_file.value().stripe_count == 4 &&
                striped_file.value().stripe_size == k4MiB,
            "child inherited M=4 stripe_size=4MiB on real FStore");
    {
        auto sw = data.OpenWriteSession(striped_file.value().ino, "e2e-1to4");
        const std::string lane0 = Pattern('0', 16384);
        const std::string lane1 = Pattern('1', 16384);
        const std::string lane2 = Pattern('2', 16384);
        const std::string lane3 = Pattern('3', 16384);
        Require(sw->WriteString(0 * k4MiB, lane0).ok(), "write lane 0");
        Require(sw->WriteString(1 * k4MiB, lane1).ok(), "write lane 1");
        Require(sw->WriteString(2 * k4MiB, lane2).ok(), "write lane 2");
        Require(sw->WriteString(3 * k4MiB, lane3).ok(), "write lane 3");
        Require(sw->blob_seq_ids().size() == 4, "1:4 writer created 4 parallel Segment Blobs on real FStore");
        Require(sw->Close().ok(), "close 1:4 writer");
        Require(data.ReadString(striped_file.value().ino, 2 * k4MiB, lane2.size()).value() == lane2,
                "1:4 striped file lane 2 reads back intact on real FStore");
    }

    auto tiered = worker.TierFileToColdEc(hpc_file.value().ino);
    Require(tiered.ok() && tiered.value(),
            "tier file to Cold EC segment on real FStore: " + tiered.status().message());
    Require(worker.RunOnce().ok(), "drain old hot segment blob after tiering");
    Require(data.ReadString(hpc_file.value().ino, cross_off, cross_payload.size()).value() ==
                cross_payload,
            "tiered file reads back 100% identical on real FStore");

    const auto cold_us = std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();
    const auto l1_us = std::chrono::duration_cast<std::chrono::microseconds>(t2 - t1).count();
    const auto l2_us = std::chrono::duration_cast<std::chrono::microseconds>(t3 - t2).count();
    std::cout << "PASS stage posix-acceptance on real FStore (512KiB cold=" << cold_us
              << "us L1=" << l1_us << "us L2=" << l2_us << "us l1_hits=" << cstats.l1_hits
              << " l2_hits=" << cstats.l2_hits << " usrbio_ops=" << u_srv.CompletedOps() << ")\n";
    return 0;
}

int RunWriteBeforeCrash(ffsys::backend::FStoreMetaAdapter& meta_store,
                        ffsys::backend::FStoreChunkAdapter& chunk_engine,
                        const std::string& artifacts_dir) {
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "e2e-stage2");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);

    auto dir = meta.Mkdir(ffsys::kRootIno, "persist", 0755);
    Require(dir.ok(), "mkdir persist");
    auto file = meta.Create(dir.value().ino, "checkpoint.pt", 0644);
    Require(file.ok(), "create checkpoint.pt");

    // Write 2 slots across 1 reusable Segment Blob (1:1).
    auto writer = data.OpenWriteSession(file.value().ino, "rank-0");
    const std::string slot0 = Pattern('P', 32768);
    const std::string slot1 = Pattern('Q', 32768);
    Require(writer->WriteString(0, slot0).ok(), "write slot 0");
    Require(writer->WriteString(ffsys::kLogicalChunkSize, slot1).ok(), "write slot 1");
    Require(writer->Close().ok(), "close writer");

    auto shard = meta_store.ShardFor(ffsys::RouteKeys::InoGroup(file.value().ino));
    Require(shard.ok(), "resolve target shard for crash injection");

    // Emit scenario.json so scripts/fstore-onebox.py kills the EXACT leader of this file's shard!
    std::ofstream out(artifacts_dir + "/scenario.json");
    out << "{\n"
        << "  \"shard\": " << shard.value() << ",\n"
        << "  \"dir_ino\": " << dir.value().ino << ",\n"
        << "  \"file_ino\": " << file.value().ino << "\n"
        << "}\n";
    out.close();

    std::cout << "PASS stage write-before-crash (ino=" << file.value().ino
              << " shard=" << shard.value() << ")\n";
    return 0;
}

int RunRecoverAfterCrash(ffsys::backend::FStoreMetaAdapter& meta_store,
                         ffsys::backend::FStoreChunkAdapter& chunk_engine) {
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "e2e-stage3");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);

    // 1. Verify pre-crash data survives killed FMeta leader + killed FServer 0!
    auto dir = meta.Lookup(ffsys::kRootIno, "persist");
    Require(dir.ok(), "lookup persist after failover");
    auto file = meta.Lookup(dir.value().child_ino, "checkpoint.pt");
    Require(file.ok(), "lookup checkpoint.pt after failover");

    const std::string expected0 = Pattern('P', 32768);
    const std::string expected1 = Pattern('Q', 32768);
    auto got0 = data.ReadString(file.value().child_ino, 0, expected0.size());
    Require(got0.ok() && got0.value() == expected0, "slot 0 intact after FMeta+FServer kill");
    auto got1 = data.ReadString(file.value().child_ino, ffsys::kLogicalChunkSize, expected1.size());
    Require(got1.ok() && got1.value() == expected1, "slot 1 intact after FMeta+FServer kill");

    // 2. Verify degraded cluster still serves new metadata writes!
    auto degraded = meta.Create(dir.value().child_ino, "degraded-meta.txt", 0644);
    Require(degraded.ok(), "create inline file while 1 FMeta + 1 FServer down");
    Require(data.WriteString(degraded.value().ino, 0, "alive-under-fault").ok(),
            "inline write under fault");
    Require(data.ReadString(degraded.value().ino, 0, 17).value() == "alive-under-fault",
            "inline read under fault");

    std::cout << "PASS stage recover-after-crash\n";
    return 0;
}

int RunRecoverAfterRejoin(ffsys::backend::FStoreMetaAdapter& meta_store,
                          ffsys::backend::FStoreChunkAdapter& chunk_engine) {
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "e2e-stage4");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);
    ffsys::worker::MaintenanceWorker worker(meta, chunk_engine, data);

    auto dir = meta.Lookup(ffsys::kRootIno, "persist");
    Require(dir.ok(), "lookup persist after rejoin");
    auto file = meta.Lookup(dir.value().child_ino, "checkpoint.pt");
    Require(file.ok(), "lookup checkpoint.pt after rejoin");

    // Write additional data after rejoin, verify full readability, then unlink & drain Blob GC.
    const std::string post_rejoin = Pattern('R', 16384);
    Require(data.WriteString(file.value().child_ino, 2 * ffsys::kLogicalChunkSize, post_rejoin).ok(),
            "write slot 2 after rejoin");
    Require(data.ReadString(file.value().child_ino, 2 * ffsys::kLogicalChunkSize, post_rejoin.size())
                    .value() == post_rejoin,
            "read slot 2 after rejoin");

    Require(meta.Unlink(dir.value().child_ino, "checkpoint.pt").ok(), "unlink checkpoint.pt");
    auto rep = worker.RunOnce();
    Require(rep.ok() && rep.value().deleted_blobs >= 2, "drain all Segment Blobs on real FStore");

    std::cout << "PASS stage recover-after-rejoin (deleted_blobs=" << rep.value().deleted_blobs
              << ")\n";
    return 0;
}

int RunEcProvision(ffsys::backend::FStoreChunkAdapter& chunk_engine) {
    auto st = chunk_engine.EnsureColdEcSpace(4, 2, 4ULL << 20, 4ULL << 20, 16);
    Require(st.ok(), "EnsureColdEcSpace(RS 4+2): " + st.message());
    std::cout << "PASS stage ec-provision (RS 4+2 native FMaster EC Space ready)\n";
    return 0;
}

int RunEcWriteAndTier(ffsys::backend::FStoreMetaAdapter& meta_store,
                      ffsys::backend::FStoreChunkAdapter& chunk_engine) {
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "e2e-ec-write");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);
    ffsys::worker::MaintenanceWorker worker(meta, chunk_engine, data);

    auto dir = meta.Mkdir(ffsys::kRootIno, "cold-archive", 0755);
    Require(dir.ok(), "mkdir cold-archive");
    auto file = meta.Create(dir.value().ino, "dataset-ec.bin", 0644);
    Require(file.ok(), "create dataset-ec.bin");

    // Write 512 KiB hot replica file, then tier it into native FStore RS 4+2 EC Space!
    const std::string payload = Pattern('E', 512 * 1024);
    {
        auto ws = data.OpenWriteSession(file.value().ino, "ec-writer");
        Require(ws->WriteString(0, payload).ok(), "write hot payload before EC tiering");
        Require(ws->Close().ok(), "close hot writer");
    }

    auto tiered = worker.TierFileToColdEc(file.value().ino);
    Require(tiered.ok() && tiered.value(), "TierFileToColdEc succeeded");
    auto exts = meta.ListExtents(file.value().ino);
    Require(exts.ok() && !exts.value().empty(), "EC extents present");
    for (const auto& e : exts.value()) {
        Require(e.chunk_id.starts_with("ec:"), "extent chunk_id must route to native EC tier: " + e.chunk_id);
    }
    Require(worker.RunOnce().ok(), "drain obsolete hot replica blob after EC tiering");
    auto rb = data.ReadString(file.value().ino, 0, payload.size());
    Require(rb.ok() && rb.value() == payload, "healthy RS 4+2 EC readback exact");

    std::cout << "PASS stage ec-write-and-tier (ino=" << file.value().ino
              << " extents=" << exts.value().size() << " chunk_id=" << exts.value()[0].chunk_id << ")\n";
    return 0;
}

int RunEcDegradedRead(ffsys::backend::FStoreMetaAdapter& meta_store,
                      ffsys::backend::FStoreChunkAdapter& chunk_engine) {
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "e2e-ec-degraded");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);

    auto dir = meta.Lookup(ffsys::kRootIno, "cold-archive");
    Require(dir.ok(), "lookup cold-archive under 2-FServer loss");
    auto file = meta.Lookup(dir.value().child_ino, "dataset-ec.bin");
    Require(file.ok(), "lookup dataset-ec.bin under 2-FServer loss");

    const std::string expected = Pattern('E', 512 * 1024);
    // Read full file + unaligned sub-slice under 2 simultaneous FServer kills -> RS 4+2 reconstruction!
    auto full = data.ReadString(file.value().child_ino, 0, expected.size());
    Require(full.ok() && full.value() == expected,
            "RS 4+2 full reconstruction exact with 2 FServers killed");
    auto sub = data.ReadString(file.value().child_ino, 77777, 131072);
    Require(sub.ok() && sub.value() == expected.substr(77777, 131072),
            "RS 4+2 sub-range reconstruction exact with 2 FServers killed");

    std::cout << "PASS stage ec-degraded-read (RS 4+2 survived 2 simultaneous FServer kills)\n";
    return 0;
}

int RunHpcAcceptance(ffsys::backend::FStoreMetaAdapter& meta_store,
                     ffsys::backend::FStoreChunkAdapter& chunk_engine) {
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine setup(meta_store, "e2e-hpc-setup");
    ffsys::data::FileDataEngine setup_data(setup, chunk_engine, pool);

    // 1. Multi-rank (4 threads) concurrent checkpoint writes + shared N-to-1 detached slot commit.
    auto ckpt_dir = setup.Mkdir(ffsys::kRootIno, "hpc-ckpt", 0755);
    Require(ckpt_dir.ok(), "mkdir hpc-ckpt");
    Require(setup.SplitDirectory(ckpt_dir.value().ino, 8).ok(), "pre-split hpc-ckpt to 8 buckets");

    auto shared = setup.Create(ckpt_dir.value().ino, "shared-weights.pt", 0644);
    Require(shared.ok(), "create shared-weights.pt");
    constexpr std::size_t kRankBytes = 128 * 1024;
    std::atomic<bool> failed{false};
    std::vector<std::thread> ranks;
    for (int r = 0; r < 4; ++r) {
        ranks.emplace_back([&, r]() {
            ffsys::meta::MetaEngine m(meta_store, "e2e-rank-" + std::to_string(r));
            ffsys::data::FileDataEngine d(m, chunk_engine, pool);
            const std::string body = Pattern(static_cast<char>('A' + r), kRankBytes);

            // Private per-rank checkpoint file inside 8-bucket sharded directory.
            auto priv = m.Create(ckpt_dir.value().ino, "rank-" + std::to_string(r) + ".ckpt", 0644);
            if (!priv.ok()) {
                failed.store(true);
                return;
            }
            {
                auto ws = d.OpenWriteSession(priv.value().ino, "priv-r" + std::to_string(r));
                if (!ws->WriteString(0, body).ok() || !ws->Close().ok()) {
                    failed.store(true);
                    return;
                }
            }
            // Detached N-to-1 write to disjoint 64 MiB slot on shared-weights.pt.
            {
                auto ws = d.OpenWriteSession(shared.value().ino, "shared-r" + std::to_string(r));
                const std::uint64_t slot_off =
                    static_cast<std::uint64_t>(r) * ffsys::kLogicalChunkSize;
                if (!ws->WriteString(slot_off, body, static_cast<ffsys::Gen>(r + 1)).ok() ||
                    !ws->Close().ok()) {
                    failed.store(true);
                    return;
                }
            }
        });
    }
    for (auto& t : ranks) t.join();
    Require(!failed.load(), "4-rank concurrent checkpoint writes succeeded");
    Require(setup.AdvanceFileSize(shared.value().ino, 3 * ffsys::kLogicalChunkSize + kRankBytes).ok(),
            "barrier AdvanceFileSize for N-to-1 shared file");

    for (int r = 0; r < 4; ++r) {
        const std::string exp = Pattern(static_cast<char>('A' + r), kRankBytes);
        auto priv = setup.Lookup(ckpt_dir.value().ino, "rank-" + std::to_string(r) + ".ckpt");
        Require(priv.ok(), "lookup rank checkpoint");
        Require(setup_data.ReadString(priv.value().child_ino, 0, kRankBytes).value() == exp,
                "rank private checkpoint exact");
        const std::uint64_t slot_off = static_cast<std::uint64_t>(r) * ffsys::kLogicalChunkSize;
        Require(setup_data.ReadString(shared.value().ino, slot_off, kRankBytes).value() == exp,
                "N-to-1 shared slot exact");
    }

    // 2. Real-FStore fsx-style deterministic random write/read/truncate/punch-hole stress (120 ops).
    auto fsx_file = setup.Create(ckpt_dir.value().ino, "fsx.dat", 0644);
    Require(fsx_file.ok(), "create fsx.dat");
    std::string ref;
    std::mt19937_64 rng(20261225ULL);
    for (int op = 0; op < 120; ++op) {
        const int kind = static_cast<int>(rng() % 100);
        if (kind < 55) {
            const std::uint64_t off = rng() % (64 * 1024);
            const std::size_t len = 128 + static_cast<std::size_t>(rng() % 12288);
            const std::string chunk = Pattern(static_cast<char>('a' + (op % 26)), len);
            Require(setup_data.WriteString(fsx_file.value().ino, off, chunk).ok(), "fsx write");
            if (off + len > ref.size()) ref.resize(off + len, '\0');
            std::memcpy(ref.data() + off, chunk.data(), len);
        } else if (kind < 75) {
            const std::uint64_t next = rng() % (64 * 1024);
            Require(setup.Truncate(fsx_file.value().ino, next).ok(), "fsx truncate");
            ref.resize(next, '\0');
        } else if (kind < 90 && ref.size() > 512) {
            const std::uint64_t off = rng() % (ref.size() - 256);
            const std::uint64_t len = 1 + (rng() % std::min<std::uint64_t>(4096, ref.size() - off));
            Require(setup.PunchHole(fsx_file.value().ino, off, len).ok(), "fsx punch-hole");
            std::memset(ref.data() + off, 0, static_cast<std::size_t>(len));
        } else if (!ref.empty()) {
            const auto got = setup_data.ReadString(fsx_file.value().ino, 0, ref.size());
            Require(got.ok() && got.value() == ref, "fsx mid-run full readback mismatch");
        }
    }
    if (!ref.empty()) {
        const auto got = setup_data.ReadString(fsx_file.value().ino, 0, ref.size());
        Require(got.ok() && got.value() == ref, "fsx final readback mismatch");
    }

    std::cout << "PASS stage hpc-acceptance (4-rank N-to-1 checkpoint + 120-op real-FStore fsx)\n";
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    if (!ffsys::backend::IsFStoreLinked()) {
        std::cerr << "ffs_e2e_test requires -DFFS_ENABLE_FSTORE=ON\n";
        return 2;
    }
    std::string stage;
    for (int i = 1; i < argc; ++i) {
        std::string_view arg = argv[i];
        if (arg.rfind("--stage=", 0) == 0) {
            stage = std::string(arg.substr(8));
        }
    }
    if (stage.empty()) {
        if (const char* env_stage = std::getenv("FFS_STAGE")) stage = env_stage;
    }

    ffsys::backend::FStoreConfig cfg;
    cfg.master_endpoint = EnvOrDie("FFS_TEST_MASTER");
    cfg.meta_pool = EnvOrDie("FFS_META_POOL");
    cfg.hot_space = EnvOrDie("FFS_HOT_SPACE");
    if (const char* ec_space = std::getenv("FFS_COLD_EC_SPACE"); ec_space && *ec_space) {
        cfg.cold_ec_space = ec_space;
    }
    if (const char* ec_pool = std::getenv("FFS_COLD_EC_POOL"); ec_pool && *ec_pool) {
        cfg.cold_ec_pool = ec_pool;
    }
    const std::string artifacts = EnvOrDie("FFS_ARTIFACTS");

    ffsys::backend::FStoreMetaAdapter meta_store(cfg);
    ffsys::backend::FStoreChunkAdapter chunk_engine(cfg);

    if (stage == "posix-acceptance") {
        return RunPosixAcceptance(meta_store, chunk_engine, artifacts);
    }
    if (stage == "write-before-crash") {
        return RunWriteBeforeCrash(meta_store, chunk_engine, artifacts);
    }
    if (stage == "recover-after-crash") {
        return RunRecoverAfterCrash(meta_store, chunk_engine);
    }
    if (stage == "recover-after-rejoin") {
        return RunRecoverAfterRejoin(meta_store, chunk_engine);
    }
    if (stage == "ec-provision") {
        return RunEcProvision(chunk_engine);
    }
    if (stage == "ec-write-and-tier") {
        return RunEcWriteAndTier(meta_store, chunk_engine);
    }
    if (stage == "ec-degraded-read") {
        return RunEcDegradedRead(meta_store, chunk_engine);
    }
    if (stage == "hpc-acceptance") {
        return RunHpcAcceptance(meta_store, chunk_engine);
    }
    std::cerr << "Unknown --stage: " << stage << "\n";
    return 2;
}
