#include "backend/fstore/fstore_backend.hpp"
#include "backend/memory_backend.hpp"
#include "client/file_data_engine.hpp"
#include "common/buffer_pool.hpp"
#include "data/pfl_layout.hpp"
#include "fuse/ffs_fuse.hpp"
#include "meta/meta_engine.hpp"
#include "worker/maintenance_worker.hpp"

#include <iostream>
#include <string>
#include <string_view>
#include <vector>

namespace {

void PrintUsage() {
    std::cout
        << "FFS (FStore File System) - High-Performance HPC Parallel Filesystem CLI\n"
        << "Build capabilities: FStoreSDK=" << (ffsys::backend::IsFStoreLinked() ? "ON" : "OFF")
        << " FUSE3=" << (ffsys::fuse::IsFuse3Linked() ? "ON" : "OFF") << "\n\n"
        << "Usage:\n"
        << "  ffs format --master <addr> --meta-pool <pool> [--hot-space <space>] <fs_name>\n"
        << "  ffs mount  --master <addr> --meta-pool <pool> [--hot-space <space>] [--debug] <mountpoint>\n"
        << "  ffs gc     --master <addr> --meta-pool <pool>\n"
        << "  ffs stripe show-default\n"
        << "  ffs selftest\n"
        << "  ffs --help\n";
}

int RunSelfTest() {
    ffsys::backend::InMemoryMetaStore meta_store;
    ffsys::backend::InMemoryChunkEngine chunk_engine;
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "cli-selftest");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);
    ffsys::worker::MaintenanceWorker worker(meta, chunk_engine, data);
    ffsys::fuse::FuseFrontend fuse(meta, data, &worker);

    if (auto st = meta.Format({.fs_name = "selftest"}); !st) {
        std::cerr << "format failed: " << st.message() << "\n";
        return 1;
    }
    auto dir = fuse.Mkdir(ffsys::kRootIno, "checkpoints", 0755);
    if (!dir) {
        std::cerr << "mkdir failed: " << dir.status().message() << "\n";
        return 1;
    }
    auto created = fuse.CreateAndOpen(dir.value().ino, "step-001.ckpt", 0644, 02 /*O_RDWR*/);
    if (!created) {
        std::cerr << "create failed: " << created.status().message() << "\n";
        return 1;
    }
    const std::string payload = "ffs-hpc-selftest-payload";
    if (auto w = fuse.Write(
            created.value().second, 0,
            std::span<const std::byte>(reinterpret_cast<const std::byte*>(payload.data()),
                                       payload.size()));
        !w) {
        std::cerr << "write failed: " << w.status().message() << "\n";
        return 1;
    }
    auto read_back = fuse.Read(created.value().second, 0, payload.size());
    if (!read_back || read_back.value() != payload) {
        std::cerr << "read verification failed\n";
        return 1;
    }
    (void)fuse.Release(created.value().second);
    if (auto st = fuse.Rename(dir.value().ino, "step-001.ckpt", dir.value().ino, "latest.ckpt"); !st) {
        std::cerr << "rename failed: " << st.message() << "\n";
        return 1;
    }
    auto looked = fuse.Lookup(dir.value().ino, "latest.ckpt");
    if (!looked || looked.value().ino != created.value().first.ino) {
        std::cerr << "lookup after rename failed\n";
        return 1;
    }
    std::cout << "FFS selftest OK: ino=" << created.value().first.ino
              << " bytes=" << payload.size() << "\n";
    return 0;
}

int ShowDefaultStripe() {
    auto policy = ffsys::data::PflLayoutEngine::DefaultHpcPolicy();
    std::cout << "Default HPC Progressive File Layout (PFL):\n";
    for (std::size_t i = 0; i < policy.components.size(); ++i) {
        const auto& c = policy.components[i];
        std::cout << "  [" << i << "] range=[" << c.start_offset << ", "
                  << (c.end_offset == 0 ? "INF" : std::to_string(c.end_offset)) << ") "
                  << "layout="
                  << (c.layout_type == ffsys::LayoutType::kInline ? "INLINE" : "STRIPED")
                  << " stripes=" << c.stripe_count << " stripe_size=" << c.stripe_size << "\n";
    }
    return 0;
}

bool ParseFStoreArgs(int argc, char** argv, int start_idx,
                     ffsys::backend::FStoreConfig& cfg,
                     std::string& positional,
                     bool& debug_flag) {
    for (int i = start_idx; i < argc; ++i) {
        const std::string_view arg = argv[i];
        if (arg == "--master" && i + 1 < argc) {
            cfg.master_endpoint = argv[++i];
        } else if (arg == "--meta-pool" && i + 1 < argc) {
            cfg.meta_pool = argv[++i];
        } else if (arg == "--hot-space" && i + 1 < argc) {
            cfg.hot_space = argv[++i];
        } else if (arg == "--debug") {
            debug_flag = true;
        } else if (!arg.empty() && arg[0] != '-') {
            positional = std::string(arg);
        } else {
            std::cerr << "Unknown or incomplete option: " << arg << "\n";
            return false;
        }
    }
    if (cfg.master_endpoint.empty() || cfg.meta_pool.empty()) {
        std::cerr << "Both --master and --meta-pool are required.\n";
        return false;
    }
    return true;
}

int RunFormat(int argc, char** argv) {
    ffsys::backend::FStoreConfig cfg;
    std::string fs_name = "default";
    bool debug = false;
    if (!ParseFStoreArgs(argc, argv, 2, cfg, fs_name, debug)) return 2;

    ffsys::backend::FStoreMetaAdapter meta_store(cfg);
    ffsys::meta::MetaEngine meta(meta_store, "ffs-format");
    auto st = meta.Format({.fs_name = fs_name});
    if (!st) {
        std::cerr << "ffs format failed: " << st.message() << "\n";
        return 1;
    }
    std::cout << "Formatted FFS '" << fs_name << "' on master=" << cfg.master_endpoint
              << " meta_pool=" << cfg.meta_pool << "\n";
    return 0;
}

int RunMount(int argc, char** argv) {
    ffsys::backend::FStoreConfig cfg;
    std::string mountpoint;
    bool debug = false;
    if (!ParseFStoreArgs(argc, argv, 2, cfg, mountpoint, debug)) return 2;
    if (mountpoint.empty()) {
        std::cerr << "Mountpoint path is required.\n";
        return 2;
    }

    ffsys::backend::FStoreMetaAdapter meta_store(cfg);
    ffsys::backend::FStoreChunkAdapter chunk_engine(cfg);
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "ffs-fuse-node");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);
    ffsys::worker::MaintenanceWorker worker(meta, chunk_engine, data);

    ffsys::fuse::FuseMountOptions mopts;
    mopts.mountpoint = mountpoint;
    mopts.debug = debug;
    ffsys::fuse::FuseFrontend frontend(meta, data, &worker, mopts);

    std::cout << "Mounting FFS on " << mountpoint << " (master=" << cfg.master_endpoint
              << " meta_pool=" << cfg.meta_pool << ")...\n";
    auto st = frontend.RunMountLoop();
    if (!st) {
        std::cerr << "ffs mount failed: " << st.message() << "\n";
        return 1;
    }
    return 0;
}

int RunGc(int argc, char** argv) {
    ffsys::backend::FStoreConfig cfg;
    std::string unused;
    bool debug = false;
    if (!ParseFStoreArgs(argc, argv, 2, cfg, unused, debug)) return 2;

    ffsys::backend::FStoreMetaAdapter meta_store(cfg);
    ffsys::backend::FStoreChunkAdapter chunk_engine(cfg);
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "ffs-gc");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);
    ffsys::worker::MaintenanceWorker worker(meta, chunk_engine, data);

    auto rep = worker.RunOnce();
    if (!rep) {
        std::cerr << "ffs gc failed: " << rep.status().message() << "\n";
        return 1;
    }
    std::cout << "FFS GC OK: intents_recovered=" << rep.value().recovered_intents
              << " blobs_deleted=" << rep.value().deleted_blobs << "\n";
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        PrintUsage();
        return 0;
    }
    const std::string_view cmd = argv[1];
    if (cmd == "--help" || cmd == "-h" || cmd == "help") {
        PrintUsage();
        return 0;
    }
    if (cmd == "selftest") {
        return RunSelfTest();
    }
    if (cmd == "stripe" && argc >= 3 && std::string_view(argv[2]) == "show-default") {
        return ShowDefaultStripe();
    }
    if (cmd == "format") {
        return RunFormat(argc, argv);
    }
    if (cmd == "mount") {
        return RunMount(argc, argv);
    }
    if (cmd == "gc") {
        return RunGc(argc, argv);
    }
    std::cerr << "Unknown command: " << cmd << "\n";
    PrintUsage();
    return 2;
}
