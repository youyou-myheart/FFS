#include "backend/memory_backend.hpp"
#include "client/file_data_engine.hpp"
#include "common/buffer_pool.hpp"
#include "fuse/ffs_fuse.hpp"
#include "meta/meta_engine.hpp"
#include "support/unit.hpp"
#include "worker/maintenance_worker.hpp"

#include <fcntl.h>
#include <set>
#include <string>
#include <sys/file.h>
#include <vector>

namespace {

void TestDynamicDirOnlineSplit1To8To64() {
    ffsys::backend::InMemoryMetaStore meta_store;
    ffsys::backend::InMemoryChunkEngine chunk_engine;
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "split-unit");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);
    ffsys::worker::MaintenanceWorker worker(meta, chunk_engine, data);

    unit::check(meta.Format({.fs_name = "split-fs"}).ok(), "format");
    auto hot_dir = meta.Mkdir(ffsys::kRootIno, "hot-shards").value();
    unit::check(hot_dir.dir_shard_count == 1, "starts with 1 bucket");

    // Populate 120 files in the single-bucket directory.
    constexpr int kInitialFiles = 120;
    std::vector<ffsys::Ino> inos(kInitialFiles);
    for (int i = 0; i < kInitialFiles; ++i) {
        auto f = meta.Create(hot_dir.ino, "sample-" + std::to_string(i) + ".bin").value();
        inos[static_cast<std::size_t>(i)] = f.ino;
    }

    // Trigger online split 1 -> 8 buckets via MaintenanceWorker::MaybeSplitDirectory!
    auto split1 = worker.MaybeSplitDirectory(hot_dir.ino, 100, 8);
    unit::check(split1.ok() && split1.value(), "directory splits 1 -> 8 online");
    auto attr8 = meta.GetAttr(hot_dir.ino).value();
    unit::check(attr8.dir_shard_count == 8 && attr8.dir_shard_state == ffsys::DirShardState::kStable,
                "directory settled in STABLE(8)");

    // Verify every single entry is lookup-able and Readdir returns exact 120 unique entries!
    auto list8 = meta.Readdir(hot_dir.ino).value();
    unit::check(list8.size() == kInitialFiles, "readdir returns exact 120 entries after 1->8 split");
    for (int i = 0; i < kInitialFiles; ++i) {
        auto d = meta.Lookup(hot_dir.ino, "sample-" + std::to_string(i) + ".bin");
        unit::check(d.ok() && d.value().child_ino == inos[static_cast<std::size_t>(i)],
                    "entry lookup intact after 1->8 split");
    }

    // Create 20 more files, unlink 10, rename 5 across buckets, then split 8 -> 64!
    for (int i = 0; i < 20; ++i) {
        unit::check(meta.Create(hot_dir.ino, "post-" + std::to_string(i) + ".bin").ok(), "post-split create");
    }
    for (int i = 0; i < 10; ++i) {
        unit::check(meta.Unlink(hot_dir.ino, "sample-" + std::to_string(i) + ".bin").ok(), "post-split unlink");
    }
    for (int i = 10; i < 15; ++i) {
        unit::check(meta.Rename(hot_dir.ino, "sample-" + std::to_string(i) + ".bin",
                                hot_dir.ino, "renamed-" + std::to_string(i) + ".bin")
                        .ok(),
                    "cross-bucket rename inside 8-shard dir");
    }

    unit::check(meta.SplitDirectory(hot_dir.ino, 64).ok(), "split 8 -> 64 buckets");
    auto attr64 = meta.GetAttr(hot_dir.ino).value();
    unit::check(attr64.dir_shard_count == 64 && attr64.dir_shard_state == ffsys::DirShardState::kStable,
                "directory settled in STABLE(64)");

    auto list64 = meta.Readdir(hot_dir.ino).value();
    unit::check(list64.size() == 130, "120 + 20 - 10 = 130 unique entries after 8->64 split");
    unit::check(meta.Lookup(hot_dir.ino, "renamed-12.bin").ok(), "renamed file survives 8->64 split");
    unit::check(!meta.Lookup(hot_dir.ino, "sample-5.bin").ok(), "unlinked file stays deleted");
}

void TestPosixByteRangeLocksAndFlock() {
    ffsys::backend::InMemoryMetaStore meta_store;
    ffsys::backend::InMemoryChunkEngine chunk_engine;
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "lock-unit");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);
    ffsys::fuse::FuseFrontend fuse(meta, data);

    unit::check(meta.Format({.fs_name = "lock-fs"}).ok(), "format");
    auto f = meta.Create(ffsys::kRootIno, "shared-table.db").value();

    // 1. Two different owners acquire overlapping READ locks -> allowed!
    ffsys::PosixLock r1{.owner_id = "proc-A", .pid = 1001, .type = ffsys::PosixLockType::kRead, .start = 0, .end = 999};
    ffsys::PosixLock r2{.owner_id = "proc-B", .pid = 1002, .type = ffsys::PosixLockType::kRead, .start = 500, .end = 1499};
    unit::check(meta.SetPosixLock(f.ino, r1).ok(), "proc-A read lock [0,999]");
    unit::check(meta.SetPosixLock(f.ino, r2).ok(), "proc-B shared read lock [500,1499]");

    // 2. Proc-C requests overlapping WRITE lock -> conflict! GetPosixLock reports holder.
    ffsys::PosixLock w_c{.owner_id = "proc-C", .pid = 1003, .type = ffsys::PosixLockType::kWrite, .start = 400, .end = 600};
    auto conflict = meta.GetPosixLock(f.ino, w_c);
    unit::check(conflict.ok() && conflict.value().has_value() && conflict.value()->owner_id == "proc-A",
                "F_GETLK reports conflicting owner proc-A");
    unit::check(meta.SetPosixLock(f.ino, w_c).code() == ffsys::ErrorCode::kConflict,
                "F_SETLK rejects conflicting write lock");

    // 3. Disjoint WRITE lock by Proc-C [2000, 2999] succeeds!
    ffsys::PosixLock w_c2{.owner_id = "proc-C", .pid = 1003, .type = ffsys::PosixLockType::kWrite, .start = 2000, .end = 2999};
    unit::check(meta.SetPosixLock(f.ino, w_c2).ok(), "disjoint write lock succeeds");

    // 4. Same-owner partial unlock splits [2000, 2999] into [2000, 2199] and [2500, 2999]!
    ffsys::PosixLock unlk_mid{.owner_id = "proc-C", .start = 2200, .end = 2499};
    unit::check(meta.SetPosixLock(f.ino, unlk_mid, true).ok(), "partial middle unlock splits range");
    ffsys::PosixLock w_a_mid{.owner_id = "proc-A", .pid = 1001, .type = ffsys::PosixLockType::kWrite, .start = 2200, .end = 2499};
    unit::check(meta.SetPosixLock(f.ino, w_a_mid).ok(), "proc-A locks newly freed middle range");

    // 5. Release all locks for proc-A/B/C -> lock table clean.
    unit::check(meta.ReleaseOwnerLocks(f.ino, "proc-A").ok(), "release proc-A locks");
    unit::check(meta.ReleaseOwnerLocks(f.ino, "proc-B").ok(), "release proc-B locks");
    unit::check(meta.ReleaseOwnerLocks(f.ino, "proc-C").ok(), "release proc-C locks");
    unit::check(meta.ListPosixLocks(f.ino).value().empty(), "all locks released");

    // 6. FuseFrontend::Flock + automatic unlock on Release(fh)!
    auto fh1 = fuse.Open(f.ino, O_RDWR).value();
    auto fh2 = fuse.Open(f.ino, O_RDWR).value();
    unit::check(fuse.Flock(fh1, LOCK_EX | LOCK_NB).ok(), "fh1 acquires LOCK_EX");
    unit::check(fuse.Flock(fh2, LOCK_SH | LOCK_NB).code() == ffsys::ErrorCode::kConflict,
                "fh2 LOCK_SH conflicts with fh1 LOCK_EX");
    unit::check(fuse.Release(fh1).ok(), "release fh1 auto-unlocks flock");
    unit::check(fuse.Flock(fh2, LOCK_EX | LOCK_NB).ok(), "fh2 acquires LOCK_EX after fh1 closed");
    unit::check(fuse.Release(fh2).ok(), "release fh2");
}

void TestDistributedCapsNegotiation() {
    ffsys::backend::InMemoryMetaStore meta_store;
    ffsys::meta::MetaEngine meta(meta_store, "caps-unit");
    unit::check(meta.Format({.fs_name = "caps-fs"}).ok(), "format");
    auto f = meta.Create(ffsys::kRootIno, "strict-file.bin").value();

    // Client A & Client B both acquire shared Fr|Fs caps -> granted!
    auto ca = meta.AcquireCaps(f.ino, ffsys::CapHolder{
                                          .session_id = "node-A",
                                          .lease_id = 10,
                                          .lease_generation = 1,
                                          .cap_mask = ffsys::kCapStatRead | ffsys::kCapDataRead,
                                      })
                  .value();
    unit::check(ca.granted && ca.epoch == 1, "node-A granted Fr|Fs");

    auto cb = meta.AcquireCaps(f.ino, ffsys::CapHolder{
                                          .session_id = "node-B",
                                          .lease_id = 11,
                                          .lease_generation = 1,
                                          .cap_mask = ffsys::kCapStatRead | ffsys::kCapDataRead,
                                      })
                  .value();
    unit::check(cb.granted && cb.epoch == 2, "node-B co-granted Fr|Fs");

    // Client C requests exclusive Fw -> denied with exact revoke target list {node-A, node-B}!
    auto cc_deny = meta.AcquireCaps(f.ino, ffsys::CapHolder{
                                               .session_id = "node-C",
                                               .lease_id = 12,
                                               .lease_generation = 1,
                                               .cap_mask = ffsys::kCapDataWrite,
                                           })
                       .value();
    unit::check(!cc_deny.granted && cc_deny.conflicting_holders.size() == 2,
                "exclusive Fw returns both conflicting Fr holders for NotifyBarrier revocation");

    // After node-A and node-B release Fr (keep Fs), node-C acquires Fw!
    unit::check(meta.ReleaseCaps(f.ino, "node-A", ffsys::kCapDataRead).ok(), "node-A releases Fr");
    unit::check(meta.ReleaseCaps(f.ino, "node-B", ffsys::kCapDataRead).ok(), "node-B releases Fr");
    auto cc_ok = meta.AcquireCaps(f.ino, ffsys::CapHolder{
                                             .session_id = "node-C",
                                             .lease_id = 12,
                                             .lease_generation = 1,
                                             .cap_mask = ffsys::kCapDataWrite,
                                         })
                     .value();
    unit::check(cc_ok.granted, "node-C granted exclusive Fw after Fr revoked");

    // Node-A now requesting Fr conflicts with node-C's Fw!
    auto ca_deny = meta.AcquireCaps(f.ino, ffsys::CapHolder{
                                               .session_id = "node-A",
                                               .lease_id = 10,
                                               .lease_generation = 1,
                                               .cap_mask = ffsys::kCapDataRead,
                                           })
                       .value();
    unit::check(!ca_deny.granted && ca_deny.conflicting_holders.size() == 1 &&
                    ca_deny.conflicting_holders[0].session_id == "node-C",
                "Fr request detects node-C holding exclusive Fw");
}

void TestHotToColdEcTiering() {
    ffsys::backend::InMemoryMetaStore meta_store;
    ffsys::backend::InMemoryChunkEngine chunk_engine;
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "tier-unit");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);
    ffsys::worker::MaintenanceWorker worker(meta, chunk_engine, data);

    unit::check(meta.Format({.fs_name = "tier-fs"}).ok(), "format");
    auto f = meta.Create(ffsys::kRootIno, "archive-ckpt.pt").value();

    std::string payload(131072, '\0');
    for (std::size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>('A' + (i % 26));
    }
    unit::check(data.WriteString(f.ino, 0, payload).ok(), "write 128KiB on hot replica tier");
    auto hot_segs = meta.ListSegments(f.ino).value();
    unit::check(hot_segs.size() == 1 && hot_segs[0].tier == ffsys::SpaceTier::kHotReplica,
                "initially stored on Hot Replica tier");

    // Tier Hot Replica -> Cold EC Space!
    auto tiered = worker.TierFileToColdEc(f.ino);
    unit::check(tiered.ok() && tiered.value(), "tiered to Cold EC Space");
    auto rep = worker.RunOnce();
    unit::check(rep.ok() && rep.value().deleted_blobs == 1, "old Hot Replica Blob physically GC'd");

    auto cold_segs = meta.ListSegments(f.ino).value();
    unit::check(cold_segs.size() == 1 && cold_segs[0].tier == ffsys::SpaceTier::kColdEc &&
                    cold_segs[0].space_id == static_cast<ffsys::SpaceId>(ffsys::SpaceTier::kColdEc) + 1U,
                "file now backed exclusively by 1 Cold EC Segment Blob");
    unit::check(chunk_engine.ActiveBlobCount() == 1, "only the 1 Cold EC Blob remains active");

    // Idempotent second call skips already-tiered file.
    auto again = worker.TierFileToColdEc(f.ino);
    unit::check(again.ok() && !again.value(), "second tiering call is a no-op");

    unit::check(data.ReadString(f.ino, 0, payload.size()).value() == payload,
                "tiered Cold EC data reads back 100% identical");
}

}  // namespace

int main() {
    return unit::run({
        {"DynamicDirOnlineSplit1To8To64", TestDynamicDirOnlineSplit1To8To64},
        {"PosixByteRangeLocksAndFlock", TestPosixByteRangeLocksAndFlock},
        {"DistributedCapsNegotiation", TestDistributedCapsNegotiation},
        {"HotToColdEcTiering", TestHotToColdEcTiering},
    });
}
