#include "backend/memory_backend.hpp"
#include "client/file_data_engine.hpp"
#include "common/buffer_pool.hpp"
#include "fuse/ffs_fuse.hpp"
#include "meta/meta_engine.hpp"
#include "support/unit.hpp"
#include "worker/maintenance_worker.hpp"

#include <chrono>
#include <fcntl.h>
#include <string>
#include <thread>

namespace {

void TestFuseFrontendPosixHandlesSetAttrXattrAndUnlinkWhileOpen() {
    ffsys::backend::InMemoryMetaStore meta_store;
    ffsys::backend::InMemoryChunkEngine chunk_engine;
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "fuse-unit");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);
    ffsys::worker::MaintenanceWorker worker(meta, chunk_engine, data);
    ffsys::fuse::FuseFrontend fuse(meta, data, &worker);

    unit::check(meta.Format({.fs_name = "fuse-fs"}).ok(), "format");

    // 1. StatFs + Mkdir + CreateAndOpen + streaming Write via open fh (reuses 1 Segment Blob).
    auto sfs = fuse.StatFs();
    unit::check(sfs.ok() && sfs.value().block_size == 65536 && sfs.value().free_inodes > 0,
                "statfs returns valid geometry");

    auto dir = fuse.Mkdir(ffsys::kRootIno, "datasets", 0750).value();
    auto [attr, fh] = fuse.CreateAndOpen(dir.ino, "shard-0.bin", 0640, O_RDWR).value();
    unit::check(fuse.OpenHandleCount() == 1, "1 open handle tracked");

    for (int i = 0; i < 6; ++i) {
        std::string rec(4096, static_cast<char>('A' + i));
        auto w = fuse.Write(
            fh, static_cast<std::uint64_t>(i) * 4096,
            std::span<const std::byte>(reinterpret_cast<const std::byte*>(rec.data()), rec.size()));
        unit::check(w.ok() && w.value() == 4096, "fuse sequential write");
    }
    unit::check(fuse.Flush(fh).ok(), "fuse flush");
    unit::check(chunk_engine.TotalBlobsCreated() == 1,
                "open FUSE write handle must reuse 1 Segment Blob");

    // 2. SetAttr (chmod / chown / utimens / truncate) + Xattr CRUD.
    ffsys::meta::SetAttrRequest sreq;
    sreq.mask = ffsys::meta::kSetAttrMode | ffsys::meta::kSetAttrUid | ffsys::meta::kSetAttrGid |
                ffsys::meta::kSetAttrMtime;
    sreq.mode = 0600;
    sreq.uid = 1001;
    sreq.gid = 1002;
    sreq.mtime_ns = 1700000000000000000ULL;
    auto updated = fuse.SetAttr(attr.ino, sreq).value();
    unit::check(updated.mode == 0600 && updated.uid == 1001 && updated.gid == 1002 &&
                    updated.mtime_ns == 1700000000000000000ULL,
                "setattr updated mode/uid/gid/mtime");

    unit::check(fuse.SetXattr(attr.ino, "user.ffs.tier", "hot-nvme", 1 /*CREATE*/).ok(),
                "setxattr create");
    unit::check(!fuse.SetXattr(attr.ino, "user.ffs.tier", "dup", 1 /*CREATE*/).ok(),
                "setxattr CREATE fails on duplicate");
    unit::check(fuse.SetXattr(attr.ino, "user.ffs.tier", "cold-ec", 2 /*REPLACE*/).ok(),
                "setxattr replace");
    unit::check(fuse.GetXattr(attr.ino, "user.ffs.tier").value() == "cold-ec", "getxattr value");
    unit::check(fuse.ListXattr(attr.ino).value().size() == 1, "listxattr count");

    // 3. Unlink while handle is STILL OPEN: open fh must remain readable/writable until Release!
    unit::check(fuse.Unlink(dir.ino, "shard-0.bin").ok(), "unlink while open");
    unit::check(!fuse.Lookup(dir.ino, "shard-0.bin").ok(), "dentry removed immediately");
    auto read_still_open = fuse.Read(fh, 4096, 4096);
    unit::check(read_still_open.ok() && read_still_open.value() == std::string(4096, 'B'),
                "unlinked file stays readable via open FUSE fh");

    // 4. Release closes FileWriteSession + CloseFile -> reclaims inode, xattrs, extents & enqueues GC.
    unit::check(fuse.Release(fh).ok(), "release final handle");
    unit::check(fuse.OpenHandleCount() == 0, "handle table clean");
    unit::check(!fuse.GetAttr(attr.ino).ok(), "inode reclaimed after final release");
    unit::check(!fuse.GetXattr(attr.ino, "user.ffs.tier").ok(), "xattrs cleaned on reclaim");

    auto rep = worker.RunOnce();
    unit::check(rep.ok() && rep.value().deleted_blobs == 1, "worker drained unlinked Segment Blob");
    unit::check(chunk_engine.ActiveBlobCount() == 0, "zero leaked blobs");
}

void TestMaintenanceWorkerCompactionAndBackgroundLoop() {
    ffsys::backend::InMemoryMetaStore meta_store;
    ffsys::backend::InMemoryChunkEngine chunk_engine;
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "compact-unit");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);
    ffsys::worker::MaintenanceOptions wopts;
    wopts.poll_interval = std::chrono::milliseconds(20);
    wopts.min_extents_to_compact = 4;
    ffsys::worker::MaintenanceWorker worker(meta, chunk_engine, data, wopts);

    unit::check(meta.Format({.fs_name = "compact-fs"}).ok(), "format");
    auto f = meta.Create(ffsys::kRootIno, "fragmented.bin").value();

    // Perform 5 separate random overwrite sessions producing 5 fragmented Segment Blobs.
    unit::check(data.WriteString(f.ino, 0, std::string(16384, '0')).ok(), "base write");
    unit::check(data.WriteString(f.ino, 0, std::string(4096, '1')).ok(), "overwrite 1");
    unit::check(data.WriteString(f.ino, 4096, std::string(4096, '2')).ok(), "overwrite 2");
    unit::check(data.WriteString(f.ino, 8192, std::string(4096, '3')).ok(), "overwrite 3");
    unit::check(data.WriteString(f.ino, 12288, std::string(4096, '4')).ok(), "overwrite 4");

    unit::check(meta.ListSegments(f.ino).value().size() == 5, "5 fragmented segments before compact");
    unit::check(chunk_engine.ActiveBlobCount() == 5, "5 active FStore Blobs before compact");

    // Compact via background worker loop!
    worker.WatchInode(f.ino);
    worker.Start();
    bool compacted = false;
    for (int i = 0; i < 50; ++i) {
        if (meta.ListSegments(f.ino).value().size() == 1 && chunk_engine.ActiveBlobCount() == 1) {
            compacted = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
    }
    worker.Stop();

    unit::check(compacted, "background worker must compact 5 segments -> 1 clean Segment Blob & GC 5 old Blobs");
    unit::check(meta.ListExtents(f.ino).value().size() == 1, "5 fragmented extents collapsed to 1");
    auto full = data.ReadString(f.ino, 0, 16384).value();
    unit::check(full.substr(0, 4096) == std::string(4096, '1') &&
                    full.substr(4096, 4096) == std::string(4096, '2') &&
                    full.substr(8192, 4096) == std::string(4096, '3') &&
                    full.substr(12288, 4096) == std::string(4096, '4'),
                "compacted file data matches exact latest logical view");
}

}  // namespace

int main() {
    return unit::run({
        {"FuseFrontendPosixHandlesSetAttrXattrAndUnlinkWhileOpen",
         TestFuseFrontendPosixHandlesSetAttrXattrAndUnlinkWhileOpen},
        {"MaintenanceWorkerCompactionAndBackgroundLoop",
         TestMaintenanceWorkerCompactionAndBackgroundLoop},
    });
}
