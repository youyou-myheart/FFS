#include "backend/memory_backend.hpp"
#include "data/extent_map.hpp"
#include "meta/meta_engine.hpp"
#include "support/unit.hpp"

#include <cstring>

namespace {

void TestPosixNamespaceAndInlineFile() {
    ffsys::backend::InMemoryMetaStore store;
    ffsys::meta::MetaEngine meta(store, "node-1");

    unit::check(meta.Format({.fs_name = "hpc-fs"}).ok(), "format should succeed");
    unit::check(meta.Format({.fs_name = "hpc-fs"}).code() == ffsys::ErrorCode::kAlreadyExists,
                "duplicate format must fail with EEXIST");

    auto dir_a = meta.Mkdir(ffsys::kRootIno, "datasets");
    unit::check(dir_a.ok() && dir_a.value().type == ffsys::FileType::kDirectory, "mkdir datasets");

    auto f1 = meta.Create(dir_a.value().ino, "manifest.json");
    unit::check(f1.ok() && f1.value().type == ffsys::FileType::kRegular, "create manifest.json");
    unit::check(meta.Create(dir_a.value().ino, "manifest.json").status().code() ==
                    ffsys::ErrorCode::kAlreadyExists,
                "duplicate file creation must return EEXIST");

    unit::check(meta.PutInline(f1.value().ino, "{\"shards\":128}").ok(), "put inline");
    auto content = meta.GetInline(f1.value().ino);
    unit::check(content.ok() && content.value() == "{\"shards\":128}", "get inline mismatch");

    // Non-empty directory cannot be removed.
    unit::check(meta.Rmdir(ffsys::kRootIno, "datasets").code() == ffsys::ErrorCode::kNotEmpty,
                "rmdir on non-empty dir must return ENOTEMPTY");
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

    // Cross-dir rename overwriting existing dst (6-step Intent state machine, zero cross-shard txn)
    unit::check(meta.Rename(d1.ino, "ckpt.ready", d2.ino, "ckpt.bin").ok(), "cross-dir rename");
    unit::check(!meta.Lookup(d1.ino, "ckpt.ready").ok(), "src removed after cross-dir rename");
    auto moved = meta.Lookup(d2.ino, "ckpt.bin");
    unit::check(moved.ok() && moved.value().child_ino == src.ino, "dst replaced with src ino");
    unit::check(meta.GetInline(src.ino).value() == "new-checkpoint-bytes", "payload intact");
    unit::check(!meta.GetAttr(old_dst.ino).ok(), "replaced unlinked inode should be cleaned");
}

void TestHardLinkSymlinkAndExtents() {
    ffsys::backend::InMemoryMetaStore store;
    ffsys::backend::InMemoryChunkEngine chunks;
    ffsys::AlignedBufferPool pool;
    ffsys::meta::MetaEngine meta(store, "node-3");
    unit::check(meta.Format({.fs_name = "full-fs"}).ok(), "format");

    auto file = meta.Create(ffsys::kRootIno, "model.bin").value();
    unit::check(meta.Link(file.ino, ffsys::kRootIno, "model.hardlink").ok(), "hard link");
    unit::check(meta.GetAttr(file.ino).value().nlink == 2, "nlink must become 2");

    // Symlink
    auto sym = meta.Symlink(ffsys::kRootIno, "latest", "model.bin").value();
    unit::check(meta.Readlink(sym.ino).value() == "model.bin", "readlink mismatch");

    // Allocate & append data via IChunkEngine, freeze, commit extent to MetaEngine.
    auto alloc = chunks.AllocateChunks(ffsys::SpaceTier::kHotReplica, "model.bin", 1, "req-alloc-1");
    unit::check(alloc.ok() && alloc.value().size() == 1, "allocate chunk");
    const auto& ch = alloc.value()[0];
    unit::check(chunks.CreateChunk(ch).ok(), "create chunk");

    auto wbuf = pool.Allocate(4096);
    std::memset(wbuf.data(), 0x42, wbuf.size());
    auto appended = chunks.Append(ch.chunk_id, 0, wbuf);
    unit::check(appended.ok() && appended.value() == 4096, "append 4096 bytes");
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
    auto gen = meta.CommitExtent(file.ino, ext, 4096);
    unit::check(gen.ok() && gen.value() == 1, "commit extent");

    auto list = meta.ListExtents(file.ino);
    unit::check(list.ok() && list.value().size() == 1, "list extents");
    auto segs = ffsys::data::ExtentMap::ResolveRead(list.value(), 0, 4096, 4096);
    unit::check(segs.size() == 1 && !segs[0].is_hole, "resolve read segment");

    auto rres = chunks.ReadChunk(segs[0].chunk_id, segs[0].chunk_offset, segs[0].length, pool);
    unit::check(rres.ok() && rres.value().state == ffsys::ChunkState::kFrozen, "read frozen chunk");
    unit::check(rres.value().data.data()[0] == std::byte{0x42}, "read data mismatch");

    // Unlink original name; hardlink keeps inode alive with nlink=1.
    unit::check(meta.Unlink(ffsys::kRootIno, "model.bin").ok(), "unlink first name");
    unit::check(meta.GetAttr(file.ino).value().nlink == 1, "nlink decremented to 1");
    unit::check(meta.Unlink(ffsys::kRootIno, "model.hardlink").ok(), "unlink second name");
    unit::check(!meta.GetAttr(file.ino).ok(), "inode removed after last unlink");
}

}  // namespace

int main() {
    return unit::run({
        {"PosixNamespaceAndInlineFile", TestPosixNamespaceAndInlineFile},
        {"SameDirAndCrossDirRename", TestSameDirAndCrossDirRename},
        {"HardLinkSymlinkAndExtents", TestHardLinkSymlinkAndExtents},
    });
}
