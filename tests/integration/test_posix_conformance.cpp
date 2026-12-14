#include "backend/memory_backend.hpp"
#include "data/extent_map.hpp"
#include "meta/meta_engine.hpp"
#include "support/unit.hpp"

#include <algorithm>
#include <string>
#include <vector>

namespace {

constexpr std::uint64_t kKiB = 1024ULL;
constexpr std::uint64_t kMiB = 1024ULL * 1024ULL;

void TestInvalidNamesAndBoundaries() {
    ffsys::backend::InMemoryMetaStore store;
    ffsys::meta::MetaEngine meta(store, "posix-1");
    unit::check(meta.Format({.fs_name = "posix-fs"}).ok(), "format");

    unit::check(meta.Create(ffsys::kRootIno, "").status().code() == ffsys::ErrorCode::kInvalidArgument,
                "empty name rejected");
    unit::check(meta.Create(ffsys::kRootIno, ".").status().code() == ffsys::ErrorCode::kInvalidArgument,
                "dot name rejected");
    unit::check(meta.Create(ffsys::kRootIno, "..").status().code() == ffsys::ErrorCode::kInvalidArgument,
                "dotdot name rejected");
    unit::check(meta.Create(ffsys::kRootIno, "a/b").status().code() == ffsys::ErrorCode::kInvalidArgument,
                "slash in name rejected");
    unit::check(meta.Create(ffsys::kRootIno, std::string(256, 'x')).status().code() ==
                    ffsys::ErrorCode::kInvalidArgument,
                "name > 255 bytes rejected");
    unit::check(meta.Create(ffsys::kRootIno, std::string(255, 'x')).ok(),
                "name == 255 bytes accepted");
}

void TestPosixTypeEnforcementMatrix() {
    ffsys::backend::InMemoryMetaStore store;
    ffsys::meta::MetaEngine meta(store, "posix-2");
    unit::check(meta.Format({.fs_name = "type-fs"}).ok(), "format");

    auto dir = meta.Mkdir(ffsys::kRootIno, "dir").value();
    auto reg = meta.Create(ffsys::kRootIno, "reg").value();
    auto sym = meta.Symlink(ffsys::kRootIno, "sym", "/target").value();

    // Unlink on dir -> EISDIR; Rmdir on file/symlink -> ENOTDIR
    unit::check(meta.Unlink(ffsys::kRootIno, "dir").code() == ffsys::ErrorCode::kIsDirectory,
                "unlink dir -> EISDIR");
    unit::check(meta.Rmdir(ffsys::kRootIno, "reg").code() == ffsys::ErrorCode::kNotDirectory,
                "rmdir reg -> ENOTDIR");
    unit::check(meta.Rmdir(ffsys::kRootIno, "sym").code() == ffsys::ErrorCode::kNotDirectory,
                "rmdir sym -> ENOTDIR");

    // Hard link on dir -> EISDIR
    unit::check(meta.Link(dir.ino, ffsys::kRootIno, "dir_hl").code() == ffsys::ErrorCode::kIsDirectory,
                "link dir -> EISDIR");

    // Lookup/Create under non-dir -> ENOTDIR
    unit::check(meta.Lookup(reg.ino, "child").status().code() == ffsys::ErrorCode::kNotDirectory,
                "lookup under reg -> ENOTDIR");
    unit::check(meta.Create(reg.ino, "child").status().code() == ffsys::ErrorCode::kNotDirectory,
                "create under reg -> ENOTDIR");

    // Rename type mismatch: dir over reg -> ENOTDIR, reg over dir -> EISDIR
    unit::check(meta.Rename(ffsys::kRootIno, "dir", ffsys::kRootIno, "reg").code() ==
                    ffsys::ErrorCode::kNotDirectory,
                "rename dir over file -> ENOTDIR");
    unit::check(meta.Rename(ffsys::kRootIno, "reg", ffsys::kRootIno, "dir").code() ==
                    ffsys::ErrorCode::kIsDirectory,
                "rename file over dir -> EISDIR");

    // Readlink on regular file -> EINVAL
    unit::check(meta.Readlink(reg.ino).status().code() == ffsys::ErrorCode::kInvalidArgument,
                "readlink on reg -> EINVAL");
    unit::check(meta.Readlink(sym.ino).value() == "/target", "readlink on sym");
}

void TestDeepTreeReaddirAndMultiSessionOpen() {
    ffsys::backend::InMemoryMetaStore store;
    ffsys::meta::MetaEngine meta(store, "posix-3");
    unit::check(meta.Format({.fs_name = "tree-fs"}).ok(), "format");

    // Build depth-16 directory hierarchy and verify reverse cycle rejection.
    ffsys::Ino cur = ffsys::kRootIno;
    std::vector<ffsys::Ino> chain;
    for (int i = 0; i < 16; ++i) {
        auto d = meta.Mkdir(cur, "lvl-" + std::to_string(i)).value();
        chain.push_back(d.ino);
        cur = d.ino;
    }
    unit::check(meta.Rename(ffsys::kRootIno, "lvl-0", chain.back(), "illegal").code() ==
                    ffsys::ErrorCode::kInvalidArgument,
                "deep tree cycle rejected");

    // Populate 600 entries (crosses single 512-entry ScanKV page boundary).
    for (int i = 0; i < 600; ++i) {
        unit::check(meta.Create(cur, "item-" + std::to_string(i)).ok(), "create paginated item");
    }
    auto listed = meta.Readdir(cur);
    unit::check(listed.ok() && listed.value().size() == 600,
                "readdir must paginate across >512 entries without dropping items");

    // Multi-session open + unlink-while-open semantics.
    auto shared = meta.Create(ffsys::kRootIno, "shared.dat").value();
    unit::check(meta.OpenFile(shared.ino, "s1").ok(), "open s1");
    unit::check(meta.OpenFile(shared.ino, "s1").ok(), "re-open s1 (refcount=2)");
    unit::check(meta.OpenFile(shared.ino, "s2").ok(), "open s2");
    unit::check(meta.Unlink(ffsys::kRootIno, "shared.dat").ok(), "unlink while 2 sessions open");

    unit::check(meta.CloseFile(shared.ino, "s1").ok(), "close s1 once (refcount=1)");
    unit::check(meta.GetAttr(shared.ino).ok(), "still alive with s1=1, s2=1");
    unit::check(meta.CloseFile(shared.ino, "s1").ok(), "close s1 second time");
    unit::check(meta.GetAttr(shared.ino).ok(), "still alive with s2=1");
    unit::check(meta.CloseFile(shared.ino, "s2").ok(), "close final session s2");
    unit::check(!meta.GetAttr(shared.ino).ok(), "reclaimed only after final close");
}

void TestMultiSlotSparseAndOverwriteMatrix() {
    ffsys::backend::InMemoryMetaStore store;
    ffsys::meta::MetaEngine meta(store, "posix-4");
    unit::check(meta.Format({.fs_name = "sparse-fs"}).ok(), "format");

    auto f = meta.Create(ffsys::kRootIno, "matrix.bin").value();
    // Write 3 extents across slots 0, 1, 2 with partial overwrites.
    unit::check(meta.CommitExtent(f.ino,
                                  {.file_offset = 0, .length = 80 * kMiB, .chunk_id = "c1", .blob_seq_id = 1},
                                  80 * kMiB)
                    .ok(),
                "commit 0..80M");
    unit::check(meta.CommitExtent(f.ino,
                                  {.file_offset = 60 * kMiB, .length = 10 * kMiB, .chunk_id = "c2", .blob_seq_id = 2},
                                  80 * kMiB)
                    .ok(),
                "overwrite across 64M boundary");
    unit::check(meta.PunchHole(f.ino, 62 * kMiB, 4 * kMiB).ok(), "punch hole across 64M boundary");

    // Read [58 MiB, 72 MiB): crosses slot 0 and slot 1.
    auto exts = meta.ListExtentsInRange(f.ino, 58 * kMiB, 14 * kMiB);
    unit::check(exts.ok(), "range scan across 2 slots");
    const auto segs = ffsys::data::ExtentMap::ResolveRead(exts.value(), 58 * kMiB, 14 * kMiB, 80 * kMiB);

    // Expected segments in [58M, 72M):
    //   [58M, 60M) -> c1
    //   [60M, 62M) -> c2
    //   [62M, 66M) -> hole (merged across slot boundary!)
    //   [66M, 70M) -> c2
    //   [70M, 72M) -> c1
    unit::check(segs.size() == 5, "expected 5 resolved segments across slot boundary");
    unit::check(!segs[0].is_hole && segs[0].chunk_id == "c1" && segs[0].length == 2 * kMiB, "seg0 c1");
    unit::check(!segs[1].is_hole && segs[1].chunk_id == "c2" && segs[1].length == 2 * kMiB, "seg1 c2");
    unit::check(segs[2].is_hole && segs[2].file_offset == 62 * kMiB && segs[2].length == 4 * kMiB, "seg2 hole");
    unit::check(!segs[3].is_hole && segs[3].chunk_id == "c2" && segs[3].length == 4 * kMiB, "seg3 c2");
    unit::check(!segs[4].is_hole && segs[4].chunk_id == "c1" && segs[4].length == 2 * kMiB, "seg4 c1");
    (void)kKiB;
}

}  // namespace

int main() {
    return unit::run({
        {"InvalidNamesAndBoundaries", TestInvalidNamesAndBoundaries},
        {"PosixTypeEnforcementMatrix", TestPosixTypeEnforcementMatrix},
        {"DeepTreeReaddirAndMultiSessionOpen", TestDeepTreeReaddirAndMultiSessionOpen},
        {"MultiSlotSparseAndOverwriteMatrix", TestMultiSlotSparseAndOverwriteMatrix},
    });
}
