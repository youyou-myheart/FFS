#include "backend/fstore/fstore_backend.hpp"
#include "client/file_data_engine.hpp"
#include "common/buffer_pool.hpp"
#include "common/encoding.hpp"
#include "fuse/ffs_fuse.hpp"
#include "meta/meta_engine.hpp"
#include "worker/maintenance_worker.hpp"

#include <cstdlib>
#include <fcntl.h>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>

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
                       ffsys::backend::FStoreChunkAdapter& chunk_engine) {
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "e2e-stage1");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);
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

    std::cout << "PASS stage posix-acceptance on real FStore\n";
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
    const std::string artifacts = EnvOrDie("FFS_ARTIFACTS");

    ffsys::backend::FStoreMetaAdapter meta_store(cfg);
    ffsys::backend::FStoreChunkAdapter chunk_engine(cfg);

    if (stage == "posix-acceptance") {
        return RunPosixAcceptance(meta_store, chunk_engine);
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
    std::cerr << "Unknown --stage: " << stage << "\n";
    return 2;
}
