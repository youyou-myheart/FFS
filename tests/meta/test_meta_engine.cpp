#include "backend/memory_backend.hpp"
#include "data/extent_map.hpp"
#include "meta/meta_engine.hpp"
#include "support/unit.hpp"

#include <algorithm>
#include <cstring>

namespace {

constexpr std::uint64_t kMiB = 1024ULL * 1024ULL;

void TestPosixNamespaceAndInlineFile() {
    ffsys::backend::InMemoryMetaStore store;
    ffsys::meta::MetaEngine meta(store, "node-1");

    unit::check(meta.Format({.fs_name = "hpc-fs"}).ok(), "format should succeed");
    unit::check(meta.Format({.fs_name = "hpc-fs"}).code() == ffsys::ErrorCode::kAlreadyExists,
                "duplicate format must fail with EEXIST");

    auto dir_a = meta.Mkdir(ffsys::kRootIno, "datasets");
    unit::check(dir_a.ok() && dir_a.value().type == ffsys::FileType::kDirectory, "mkdir datasets");
    unit::check(dir_a.value().parent_ino == ffsys::kRootIno, "mkdir sets parent_ino");

    auto f1 = meta.Create(dir_a.value().ino, "manifest.json");
    unit::check(f1.ok() && f1.value().type == ffsys::FileType::kRegular, "create manifest.json");
    unit::check(meta.Create(dir_a.value().ino, "manifest.json").status().code() ==
                    ffsys::ErrorCode::kAlreadyExists,
                "duplicate file creation must return EEXIST");

    // Verify no orphan GC leaks remain after normal Create/Mkdir.
    auto orphans = meta.ListPendingOrphanGcs();
    unit::check(orphans.ok() && orphans.value().empty(), "orphan GC queue should be clean");

    unit::check(meta.PutInline(f1.value().ino, "{\"shards\":128}").ok(), "put inline");
    auto content = meta.GetInline(f1.value().ino);
    unit::check(content.ok() && content.value() == "{\"shards\":128}", "get inline mismatch");

    // Non-empty directory cannot be removed, and must remain usable after failed rmdir.
    unit::check(meta.Rmdir(ffsys::kRootIno, "datasets").code() == ffsys::ErrorCode::kNotEmpty,
                "rmdir on non-empty dir must return ENOTEMPTY");
    unit::check(meta.Create(dir_a.value().ino, "after_failed_rmdir.txt").ok(),
                "dir must be unfrozen after failed rmdir");
}

void TestSameDirAndCrossDirRename() {
    ffsys::backend::InMemoryMetaStore store;
    ffsys::meta::MetaEngine meta(store, "node-2");
    unit::check(meta.Format({.fs_name = "rename-fs"}).ok(), "format");

    auto d1 = meta.Mkdir(ffsys::kRootIno, "staging").value();
    auto d2 = meta.Mkdir(ffsys::kRootIno, "published").value();

    auto src = meta.Create(d1.ino, "ckpt.tmp").value();
    auto old_dst = meta.Create(d2.ino, "ckpt.bin").value();
    unit::check(meta.PutInline(src.ino, "new-checkpoint-bytes").ok(), "write src");
    unit::check(meta.PutInline(old_dst.ino, "old-checkpoint-bytes").ok(), "write old dst");

    // Same-dir rename (single-group 1 RTT atomic CAS)
    unit::check(meta.Rename(d1.ino, "ckpt.tmp", d1.ino, "ckpt.ready").ok(), "same-dir rename");
    unit::check(!meta.Lookup(d1.ino, "ckpt.tmp").ok(), "old name gone");
    unit::check(meta.Lookup(d1.ino, "ckpt.ready").value().child_ino == src.ino, "new name points to src");

    // Cross-dir rename overwriting existing dst (Intent state machine, zero cross-shard txn)
    unit::check(meta.Rename(d1.ino, "ckpt.ready", d2.ino, "ckpt.bin").ok(), "cross-dir rename");
    unit::check(!meta.Lookup(d1.ino, "ckpt.ready").ok(), "src removed after cross-dir rename");
    auto moved = meta.Lookup(d2.ino, "ckpt.bin");
    unit::check(moved.ok() && moved.value().child_ino == src.ino, "dst replaced with src ino");
    unit::check(meta.GetInline(src.ino).value() == "new-checkpoint-bytes", "payload intact");
    unit::check(!meta.GetAttr(old_dst.ino).ok(), "replaced unlinked inode should be cleaned");
}

// P0-1: Truncate shrink then extend MUST NOT resurrect truncated historical data,
// and PunchHole must zero out middle ranges cleanly.
void TestTruncateShrinkThenExtendAndPunchHole() {
    ffsys::backend::InMemoryMetaStore store;
    ffsys::meta::MetaEngine meta(store, "p0-1-node");
    unit::check(meta.Format({.fs_name = "trunc-fs"}).ok(), "format");

    auto file = meta.Create(ffsys::kRootIno, "tensor.bin").value();

    // Commit a 128 MiB extent spanning slot 0 [0,64M) and slot 1 [64M,128M) under shared blob 501,
    // plus a tail-only extent in slot 1 [64M, 128M) under dedicated blob 502.
    ffsys::Extent big{
        .file_offset = 0,
        .length = 128 * kMiB,
        .chunk_id = "chunk-01",
        .chunk_offset = 0,
        .blob_seq_id = 501,
        .space_id = 1,
        .state = ffsys::ChunkState::kFrozen,
    };
    unit::check(meta.CommitExtent(file.ino, big, 128 * kMiB).ok(), "commit 128MiB extent");
    ffsys::Extent tail_only{
        .file_offset = 64 * kMiB,
        .length = 64 * kMiB,
        .chunk_id = "chunk-02",
        .chunk_offset = 0,
        .blob_seq_id = 502,
        .space_id = 1,
        .state = ffsys::ChunkState::kFrozen,
    };
    unit::check(meta.CommitExtent(file.ino, tail_only, 128 * kMiB).ok(), "commit slot-1-only extent");

    // Shrink to 1 MiB, then extend back to 128 MiB.
    unit::check(meta.Truncate(file.ino, 1 * kMiB).ok(), "truncate shrink to 1MiB");
    unit::check(meta.GetAttr(file.ino).value().size == 1 * kMiB, "size after shrink");
    unit::check(meta.Truncate(file.ino, 128 * kMiB).ok(), "truncate extend back to 128MiB");
    unit::check(meta.GetAttr(file.ino).value().size == 128 * kMiB, "size after extend");

    auto exts = meta.ListExtentsInRange(file.ino, 0, 128 * kMiB);
    unit::check(exts.ok(), "list extents in range");
    const auto segs = ffsys::data::ExtentMap::ResolveRead(exts.value(), 0, 128 * kMiB, 128 * kMiB);
    unit::check(segs.size() == 2, "expected 2 segments: [0,1M) data + [1M,128M) hole");
    unit::check(!segs[0].is_hole && segs[0].file_offset == 0 && segs[0].length == 1 * kMiB,
                "[0,1M) data preserved");
    unit::check(segs[1].is_hole && segs[1].file_offset == 1 * kMiB && segs[1].length == 127 * kMiB,
                "[1M,128M) must be zero hole - truncated data must never resurrect!");

    // Shared Segment Blob 501 is STILL referenced by slot 0 [0,1M) so MUST NOT be GC'd,
    // whereas tail-only Blob 502 has 0 live references and MUST be enqueued for DeleteBlob GC.
    auto gcs = meta.ListPendingBlobGcs();
    unit::check(gcs.ok(), "list pending blob gcs");
    unit::check(std::find(gcs.value().begin(), gcs.value().end(), 501ULL) == gcs.value().end(),
                "shared blob 501 still referenced by slot 0 must NOT be GC'd");
    unit::check(std::find(gcs.value().begin(), gcs.value().end(), 502ULL) != gcs.value().end(),
                "unreferenced tail-only blob 502 must be enqueued for GC");

    // PunchHole in [256 KiB, 512 KiB) inside remaining [0, 1 MiB) data.
    unit::check(meta.PunchHole(file.ino, 256 * 1024, 256 * 1024).ok(), "punch hole");
    auto exts2 = meta.ListExtentsInRange(file.ino, 0, 1 * kMiB);
    unit::check(exts2.ok(), "list slot 0 after punch hole");
    const auto segs2 = ffsys::data::ExtentMap::ResolveRead(exts2.value(), 0, 1 * kMiB, 1 * kMiB);
    unit::check(segs2.size() == 3, "punch hole creates 3 segments inside [0,1M)");
    unit::check(!segs2[0].is_hole && segs2[0].length == 256 * 1024, "before hole");
    unit::check(segs2[1].is_hole && segs2[1].file_offset == 256 * 1024 && segs2[1].length == 256 * 1024,
                "punched hole");
    unit::check(!segs2[2].is_hole && segs2[2].file_offset == 512 * 1024 && segs2[2].length == 512 * 1024,
                "after hole");
}

// P0-2: Fixed 64 MiB logical chunk slot indexing ensures random range scans NEVER miss
// extents starting earlier in the same slot, while skipping unrelated slots.
void TestLogicalSlotRangeScanNoMiss() {
    ffsys::backend::InMemoryMetaStore store;
    ffsys::meta::MetaEngine meta(store, "p0-2-node");
    unit::check(meta.Format({.fs_name = "slot-fs"}).ok(), "format");

    auto file = meta.Create(ffsys::kRootIno, "large.dat").value();

    // Commit extent covering [0, 100 MiB) (auto-split into slot 0 and slot 1)
    // plus a distant extent in slot 3 [192 MiB, 200 MiB).
    ffsys::Extent e1{.file_offset = 0, .length = 100 * kMiB, .chunk_id = "cA", .blob_seq_id = 10};
    ffsys::Extent e2{.file_offset = 192 * kMiB, .length = 8 * kMiB, .chunk_id = "cB", .blob_seq_id = 11};
    unit::check(meta.CommitExtent(file.ino, e1, 100 * kMiB).ok(), "commit e1");
    unit::check(meta.CommitExtent(file.ino, e2, 200 * kMiB).ok(), "commit e2");

    // Random read at [60 MiB, 60 MiB + 4 KiB): starts at 60 MiB, inside slot 0 extent [0, 64 MiB).
    auto in_slot0 = meta.ListExtentsInRange(file.ino, 60 * kMiB, 4096);
    unit::check(in_slot0.ok() && in_slot0.value().size() == 1,
                "range scan must return exactly the slot 0 extent (no miss, no slot 1/3 pollution)");
    unit::check(in_slot0.value()[0].logical_chunk_idx == 0 && in_slot0.value()[0].chunk_id == "cA",
                "slot 0 extent identity");

    const auto segs = ffsys::data::ExtentMap::ResolveRead(in_slot0.value(), 60 * kMiB, 4096, 200 * kMiB);
    unit::check(segs.size() == 1 && !segs[0].is_hole && segs[0].chunk_offset == 60 * kMiB,
                "random read inside large extent resolves accurately");
}

// P0-3: Directory cycle prevention, empty-dir overwrite cleanup, and crash recovery
// both BEFORE and AFTER the cross-dir rename Commit Point.
void TestDirCyclePreventionAndCrashRecovery() {
    ffsys::backend::InMemoryMetaStore store;
    ffsys::meta::MetaEngine meta(store, "p0-3-node");
    unit::check(meta.Format({.fs_name = "dir-fs"}).ok(), "format");

    auto a = meta.Mkdir(ffsys::kRootIno, "a").value();
    auto b = meta.Mkdir(a.ino, "b").value();
    auto c = meta.Mkdir(b.ino, "c").value();
    auto d2 = meta.Mkdir(ffsys::kRootIno, "d2").value();

    // Moving /a into /a/b/c must fail with EINVAL (cycle detection via parent_ino).
    unit::check(meta.Rename(ffsys::kRootIno, "a", c.ino, "a_loop").code() ==
                    ffsys::ErrorCode::kInvalidArgument,
                "directory cycle rename must be rejected with EINVAL");

    // Moving /a/b into /d2/b_moved updates parent_ino cleanly.
    unit::check(meta.Rename(a.ino, "b", d2.ino, "b_moved").ok(), "valid dir move");
    unit::check(meta.GetAttr(b.ino).value().parent_ino == d2.ino, "parent_ino updated after dir move");

    // Overwriting an existing empty dir must destroy the replaced dir completely (no nlink=1 leak).
    auto empty_dst = meta.Mkdir(a.ino, "empty_target").value();
    unit::check(meta.Rename(d2.ino, "b_moved", a.ino, "empty_target").ok(),
                "dir overwrite empty dir");
    unit::check(!meta.GetAttr(empty_dst.ino).ok(), "replaced empty directory must be destroyed");
    unit::check(meta.GetAttr(b.ino).value().parent_ino == a.ino, "moved dir parent_ino restored to a");

    // Crash BEFORE Commit Point -> RecoverPendingIntents deterministically rolls back.
    meta.SetRenameFaultPointForTest(ffsys::meta::MetaEngine::RenameFaultPoint::kAfterLockSrcBeforeDst);
    unit::check(!meta.Rename(a.ino, "empty_target", d2.ino, "rolled_back").ok(),
                "injected pre-commit crash");
    meta.SetRenameFaultPointForTest(ffsys::meta::MetaEngine::RenameFaultPoint::kNone);

    // Source is locked until recovery runs.
    unit::check(meta.Rename(a.ino, "empty_target", d2.ino, "blocked").code() ==
                    ffsys::ErrorCode::kBusy,
                "locked source or dir lock blocks concurrent rename before recovery");

    auto rec1 = meta.RecoverPendingIntents();
    unit::check(rec1.ok() && rec1.value() == 1, "recovered 1 pre-commit intent");
    unit::check(meta.Lookup(a.ino, "empty_target").ok(), "rolled-back source still present");
    unit::check(!meta.Lookup(d2.ino, "rolled_back").ok(), "uncommitted dst absent");

    // Crash AFTER Commit Point -> RecoverPendingIntents deterministically rolls forward.
    auto empty_dst2 = meta.Mkdir(d2.ino, "victim_dir").value();
    meta.SetRenameFaultPointForTest(ffsys::meta::MetaEngine::RenameFaultPoint::kAfterDstCommitBeforeCleanup);
    unit::check(!meta.Rename(a.ino, "empty_target", d2.ino, "victim_dir").ok(),
                "injected post-commit crash");
    meta.SetRenameFaultPointForTest(ffsys::meta::MetaEngine::RenameFaultPoint::kNone);

    auto rec2 = meta.RecoverPendingIntents();
    unit::check(rec2.ok() && rec2.value() == 1, "recovered 1 post-commit intent");
    unit::check(!meta.Lookup(a.ino, "empty_target").ok(), "roll-forward deleted source dentry");
    unit::check(meta.Lookup(d2.ino, "victim_dir").value().child_ino == b.ino,
                "roll-forward preserved dst pointing to moved dir");
    unit::check(meta.GetAttr(b.ino).value().parent_ino == d2.ino,
                "roll-forward updated parent_ino");
    unit::check(!meta.GetAttr(empty_dst2.ino).ok(),
                "roll-forward destroyed replaced victim directory");
}

// P0-4: POSIX unlink-while-open + full extent & blob GC reclamation without leaking KV.
void TestUnlinkWhileOpenAndFullReclaim() {
    ffsys::backend::InMemoryMetaStore store;
    ffsys::backend::InMemoryChunkEngine chunks;
    ffsys::AlignedBufferPool pool;
    ffsys::meta::MetaEngine meta(store, "p0-4-node");
    unit::check(meta.Format({.fs_name = "open-fs"}).ok(), "format");

    auto file = meta.Create(ffsys::kRootIno, "model.bin").value();
    unit::check(meta.Link(file.ino, ffsys::kRootIno, "model.hardlink").ok(), "hard link");
    unit::check(meta.GetAttr(file.ino).value().nlink == 2, "nlink must become 2");

    auto sym = meta.Symlink(ffsys::kRootIno, "latest", "model.bin").value();
    unit::check(meta.Readlink(sym.ino).value() == "model.bin", "readlink mismatch");

    // Write real chunk data and commit extent.
    auto alloc = chunks.AllocateChunks(ffsys::SpaceTier::kHotReplica, "model.bin", 1, "req-alloc-1");
    unit::check(alloc.ok() && alloc.value().size() == 1, "allocate chunk");
    const auto& ch = alloc.value()[0];
    unit::check(chunks.CreateChunk(ch).ok(), "create chunk");

    auto wbuf = pool.Allocate(4096);
    std::memset(wbuf.data(), 0x42, wbuf.size());
    unit::check(chunks.Append(ch.chunk_id, 0, wbuf).ok(), "append 4096 bytes");
    unit::check(chunks.FreezeChunk(ch.chunk_id, 4096).ok(), "freeze chunk");

    ffsys::Extent ext{
        .file_offset = 0,
        .length = 4096,
        .chunk_id = ch.chunk_id,
        .chunk_offset = 0,
        .blob_seq_id = ch.blob_seq_id,
        .space_id = ch.space_id,
        .state = ffsys::ChunkState::kFrozen,
    };
    unit::check(meta.CommitExtent(file.ino, ext, 4096).ok(), "commit extent");

    // Open file before unlinking all names (unlink-while-open).
    unit::check(meta.OpenFile(file.ino, "sess-alpha").ok(), "open file");
    unit::check(meta.Unlink(ffsys::kRootIno, "model.bin").ok(), "unlink first name");
    unit::check(meta.GetAttr(file.ino).value().nlink == 1, "nlink=1");
    unit::check(meta.Unlink(ffsys::kRootIno, "model.hardlink").ok(), "unlink second name");

    // Inode & extents MUST stay readable while sess-alpha keeps it open!
    auto open_attr = meta.GetAttr(file.ino);
    unit::check(open_attr.ok() && open_attr.value().nlink == 0, "unlinked open inode stays alive with nlink=0");
    auto open_exts = meta.ListExtents(file.ino);
    unit::check(open_exts.ok() && open_exts.value().size() == 1, "extents readable while open");

    // Closing last open handle reclaims inode, deletes all ext/* keys, and enqueues blob GC.
    unit::check(meta.CloseFile(file.ino, "sess-alpha").ok(), "close last open handle");
    unit::check(!meta.GetAttr(file.ino).ok(), "inode reclaimed after final close");
    unit::check(meta.ListExtents(file.ino).value().empty(), "all ext/* keys deleted (no FMeta leak)");
    auto blob_gcs = meta.ListPendingBlobGcs();
    unit::check(blob_gcs.ok() &&
                    std::find(blob_gcs.value().begin(), blob_gcs.value().end(), ch.blob_seq_id) !=
                        blob_gcs.value().end(),
                "blob_seq_id enqueued for DeleteBlob GC");
}

}  // namespace

int main() {
    return unit::run({
        {"PosixNamespaceAndInlineFile", TestPosixNamespaceAndInlineFile},
        {"SameDirAndCrossDirRename", TestSameDirAndCrossDirRename},
        {"TruncateShrinkThenExtendAndPunchHole", TestTruncateShrinkThenExtendAndPunchHole},
        {"LogicalSlotRangeScanNoMiss", TestLogicalSlotRangeScanNoMiss},
        {"DirCyclePreventionAndCrashRecovery", TestDirCyclePreventionAndCrashRecovery},
        {"UnlinkWhileOpenAndFullReclaim", TestUnlinkWhileOpenAndFullReclaim},
    });
}
