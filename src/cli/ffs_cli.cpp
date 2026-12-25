#include "backend/fstore/fstore_backend.hpp"
#include "backend/memory_backend.hpp"
#include "cache/block_cache.hpp"
#include "client/file_data_engine.hpp"
#include "common/buffer_pool.hpp"
#include "common/metrics.hpp"
#include "data/pfl_layout.hpp"
#include "fuse/ffs_fuse.hpp"
#include "meta/meta_engine.hpp"
#include "usrbio/usrbio_ring.hpp"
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
        << "  ffs mount  --master <addr> --meta-pool <pool> [--hot-space <space>] "
           "[--cold-ec-space <space>] [--cold-ec-pool <pool>] [--cache-dir <dir>] "
           "[--usrbio-shm <path>] [--meta-cache-ttl-ms <ms>] [--metrics-port <port>] [--debug] <mountpoint>\n"
        << "  ffs gc     --master <addr> --meta-pool <pool> [--cold-ec-space <space>] [--cold-ec-pool <pool>]\n"
        << "  ffs fsck   --master <addr> --meta-pool <pool> [--cold-ec-space <space>] [--cold-ec-pool <pool>] [--repair]\n"
        << "  ffs stat   --master <addr> --meta-pool <pool> <ino>\n"
        << "  ffs setstripe --master <addr> --meta-pool <pool> [--stripe-count <M>] [--stripe-size <bytes|4M|16M|64M>] <ino>\n"
        << "  ffs tier   --master <addr> --meta-pool <pool> --hot-space <space> --cold-ec-space <space> [--cold-ec-pool <pool>] <ino>\n"
        << "  ffs cache warmup --master <addr> --meta-pool <pool> --cache-dir <dir> <ino>\n"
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
    auto fsck = worker.Fsck(true);
    if (!fsck || !fsck.value().root_ok) {
        std::cerr << "fsck failed\n";
        return 1;
    }
    std::cout << "FFS selftest OK: ino=" << created.value().first.ino
              << " bytes=" << payload.size() << " fsck_root_ok=1\n";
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

struct CliCommonArgs {
    ffsys::backend::FStoreConfig cfg;
    std::string positional;
    std::string cache_dir;
    std::string usrbio_shm;
    std::uint64_t meta_cache_ttl_ms = 0;
    std::uint16_t metrics_port = 0;
    std::uint32_t stripe_count = 0;
    std::uint64_t stripe_size = 0;
    bool repair = false;
    bool debug = false;
};

bool ParseByteSize(std::string_view text, std::uint64_t& out) {
    if (text.empty()) return false;
    std::uint64_t mult = 1;
    std::string_view num = text;
    const char last = text.back();
    if (last == 'K' || last == 'k') {
        mult = 1024ULL;
        num.remove_suffix(1);
    } else if (last == 'M' || last == 'm') {
        mult = 1024ULL * 1024ULL;
        num.remove_suffix(1);
    } else if (last == 'G' || last == 'g') {
        mult = 1024ULL * 1024ULL * 1024ULL;
        num.remove_suffix(1);
    }
    if (num.empty()) return false;
    try {
        out = std::stoull(std::string(num)) * mult;
        return true;
    } catch (...) {
        return false;
    }
}

bool ParseFStoreArgs(int argc, char** argv, int start_idx, CliCommonArgs& out) {
    for (int i = start_idx; i < argc; ++i) {
        const std::string_view arg = argv[i];
        if (arg == "--master" && i + 1 < argc) {
            out.cfg.master_endpoint = argv[++i];
        } else if (arg == "--meta-pool" && i + 1 < argc) {
            out.cfg.meta_pool = argv[++i];
        } else if (arg == "--hot-space" && i + 1 < argc) {
            out.cfg.hot_space = argv[++i];
        } else if (arg == "--cold-ec-space" && i + 1 < argc) {
            out.cfg.cold_ec_space = argv[++i];
        } else if (arg == "--cold-ec-pool" && i + 1 < argc) {
            out.cfg.cold_ec_pool = argv[++i];
        } else if (arg == "--chunk-size-pool" && i + 1 < argc) {
            const std::string_view spec = argv[++i];
            const auto eq = spec.find('=');
            std::uint64_t sz = 0;
            if (eq == std::string_view::npos || !ParseByteSize(spec.substr(0, eq), sz) ||
                eq + 1 >= spec.size()) {
                std::cerr << "Invalid --chunk-size-pool spec (expected <size>=<pool>): " << spec << "\n";
                return false;
            }
            out.cfg.chunk_size_pools[sz] = std::string(spec.substr(eq + 1));
        } else if (arg == "--stripe-count" && i + 1 < argc) {
            out.stripe_count = static_cast<std::uint32_t>(std::stoul(argv[++i]));
        } else if (arg == "--stripe-size" && i + 1 < argc) {
            if (!ParseByteSize(argv[++i], out.stripe_size)) {
                std::cerr << "Invalid --stripe-size value\n";
                return false;
            }
        } else if (arg == "--cache-dir" && i + 1 < argc) {
            out.cache_dir = argv[++i];
        } else if (arg == "--usrbio-shm" && i + 1 < argc) {
            out.usrbio_shm = argv[++i];
        } else if (arg == "--meta-cache-ttl-ms" && i + 1 < argc) {
            out.meta_cache_ttl_ms = std::stoull(argv[++i]);
        } else if (arg == "--metrics-port" && i + 1 < argc) {
            out.metrics_port = static_cast<std::uint16_t>(std::stoul(argv[++i]));
        } else if (arg == "--repair") {
            out.repair = true;
        } else if (arg == "--debug") {
            out.debug = true;
        } else if (!arg.empty() && arg[0] != '-') {
            out.positional = std::string(arg);
        } else {
            std::cerr << "Unknown or incomplete option: " << arg << "\n";
            return false;
        }
    }
    if (out.cfg.master_endpoint.empty() || out.cfg.meta_pool.empty()) {
        std::cerr << "Both --master and --meta-pool are required.\n";
        return false;
    }
    return true;
}

int RunFormat(int argc, char** argv) {
    CliCommonArgs args;
    if (!ParseFStoreArgs(argc, argv, 2, args)) return 2;
    const std::string fs_name = args.positional.empty() ? "default" : args.positional;

    ffsys::backend::FStoreMetaAdapter meta_store(args.cfg);
    ffsys::meta::MetaEngine meta(meta_store, "ffs-format");
    auto st = meta.Format({.fs_name = fs_name});
    if (!st) {
        std::cerr << "ffs format failed: " << st.message() << "\n";
        return 1;
    }
    std::cout << "Formatted FFS '" << fs_name << "' on master=" << args.cfg.master_endpoint
              << " meta_pool=" << args.cfg.meta_pool << "\n";
    return 0;
}

int RunMount(int argc, char** argv) {
    CliCommonArgs args;
    if (!ParseFStoreArgs(argc, argv, 2, args)) return 2;
    if (args.positional.empty()) {
        std::cerr << "Mountpoint path is required.\n";
        return 2;
    }

    ffsys::backend::FStoreMetaAdapter meta_store(args.cfg);
    ffsys::backend::FStoreChunkAdapter chunk_engine(args.cfg);
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "ffs-fuse-node");
    if (args.meta_cache_ttl_ms > 0) {
        meta.ConfigureMetaCache({.enabled = true, .ttl_ms = args.meta_cache_ttl_ms});
    }

    ffsys::cache::BlockCacheOptions copts;
    copts.l2_cache_dir = args.cache_dir;
    ffsys::cache::BlockCache cache(copts);
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool, {}, &cache);
    ffsys::worker::MaintenanceWorker worker(meta, chunk_engine, data);

    std::unique_ptr<ffsys::usrbio::UsrbioChannel> usrbio_ch;
    std::unique_ptr<ffsys::usrbio::UsrbioServer> usrbio_srv;
    if (!args.usrbio_shm.empty()) {
        auto ch = ffsys::usrbio::UsrbioChannel::Create(args.usrbio_shm);
        if (!ch) {
            std::cerr << "ffs mount failed to create USRBIO ring: " << ch.status().message() << "\n";
            return 1;
        }
        usrbio_ch = std::make_unique<ffsys::usrbio::UsrbioChannel>(std::move(ch.value()));
        usrbio_srv = std::make_unique<ffsys::usrbio::UsrbioServer>(*usrbio_ch, data);
        usrbio_srv->Start();
    }

    std::unique_ptr<ffsys::metrics::PrometheusHttpServer> metrics_srv;
    if (args.metrics_port > 0) {
        metrics_srv = std::make_unique<ffsys::metrics::PrometheusHttpServer>(args.metrics_port);
        if (!metrics_srv->Start()) {
            std::cerr << "ffs mount warning: failed to bind metrics port " << args.metrics_port << "\n";
            metrics_srv.reset();
        }
    }

    ffsys::fuse::FuseMountOptions mopts;
    mopts.mountpoint = args.positional;
    mopts.debug = args.debug;
    ffsys::fuse::FuseFrontend frontend(meta, data, &worker, mopts);

    std::cout << "Mounting FFS on " << args.positional << " (master=" << args.cfg.master_endpoint
              << " meta_pool=" << args.cfg.meta_pool
              << (args.cache_dir.empty() ? "" : (" cache_dir=" + args.cache_dir))
              << (args.usrbio_shm.empty() ? "" : (" usrbio_shm=" + args.usrbio_shm))
              << (metrics_srv ? (" metrics=http://127.0.0.1:" + std::to_string(metrics_srv->BoundPort()) + "/metrics") : "")
              << ")...\n";
    auto st = frontend.RunMountLoop();
    if (metrics_srv) metrics_srv->Stop();
    if (usrbio_srv) usrbio_srv->Stop();
    if (!st) {
        std::cerr << "ffs mount failed: " << st.message() << "\n";
        return 1;
    }
    return 0;
}

int RunGc(int argc, char** argv) {
    CliCommonArgs args;
    if (!ParseFStoreArgs(argc, argv, 2, args)) return 2;

    ffsys::backend::FStoreMetaAdapter meta_store(args.cfg);
    ffsys::backend::FStoreChunkAdapter chunk_engine(args.cfg);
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

int RunFsck(int argc, char** argv) {
    CliCommonArgs args;
    if (!ParseFStoreArgs(argc, argv, 2, args)) return 2;

    ffsys::backend::FStoreMetaAdapter meta_store(args.cfg);
    ffsys::backend::FStoreChunkAdapter chunk_engine(args.cfg);
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "ffs-fsck");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);
    ffsys::worker::MaintenanceWorker worker(meta, chunk_engine, data);

    auto rep = worker.Fsck(args.repair);
    if (!rep) {
        std::cerr << "ffs fsck failed: " << rep.status().message() << "\n";
        return 1;
    }
    const auto& r = rep.value();
    std::cout << "FFS FSCK: root_ok=" << (r.root_ok ? "true" : "false")
              << " pending_blob_gcs=" << r.pending_blob_gcs
              << " pending_orphan_inos=" << r.pending_orphan_inos
              << " repaired_intents=" << r.repaired_intents
              << " repaired_blobs=" << r.repaired_blobs << "\n";
    for (const auto& w : r.warnings) {
        std::cout << "  warning: " << w << "\n";
    }
    return r.root_ok ? 0 : 1;
}

int RunStat(int argc, char** argv) {
    CliCommonArgs args;
    if (!ParseFStoreArgs(argc, argv, 2, args)) return 2;
    if (args.positional.empty()) {
        std::cerr << "Target <ino> is required for ffs stat.\n";
        return 2;
    }
    const ffsys::Ino ino = std::stoull(args.positional);

    ffsys::backend::FStoreMetaAdapter meta_store(args.cfg);
    ffsys::meta::MetaEngine meta(meta_store, "ffs-stat");
    auto attr = meta.GetAttr(ino);
    if (!attr) {
        std::cerr << "ffs stat failed: " << attr.status().message() << "\n";
        return 1;
    }
    const auto& a = attr.value();
    auto exts = meta.ListExtents(ino);
    auto segs = meta.ListSegments(ino);
    auto locks = meta.ListPosixLocks(ino);
    auto caps = meta.GetCapsState(ino);
    std::cout << "ino=" << a.ino << " size=" << a.size << " nlink=" << a.nlink
              << " mode=0" << std::oct << (a.mode & 07777U) << std::dec
              << " layout=" << (a.layout_type == ffsys::LayoutType::kInline ? "INLINE" : "EXTENT")
              << " stripe_count=" << a.stripe_count
              << " stripe_size=" << a.stripe_size
              << " dir_shards=" << a.dir_shard_count
              << " extents=" << (exts.ok() ? exts.value().size() : 0)
              << " segments=" << (segs.ok() ? segs.value().size() : 0)
              << " locks=" << (locks.ok() ? locks.value().size() : 0)
              << " cap_holders=" << (caps.ok() ? caps.value().holders.size() : 0) << "\n";
    return 0;
}

int RunSetStripe(int argc, char** argv) {
    CliCommonArgs args;
    if (!ParseFStoreArgs(argc, argv, 2, args)) return 2;
    if (args.positional.empty()) {
        std::cerr << "Target <ino> is required for ffs setstripe.\n";
        return 2;
    }
    const ffsys::Ino ino = std::stoull(args.positional);

    ffsys::backend::FStoreMetaAdapter meta_store(args.cfg);
    ffsys::meta::MetaEngine meta(meta_store, "ffs-setstripe");
    auto cur = meta.GetStripe(ino);
    if (!cur) {
        std::cerr << "ffs setstripe failed: " << cur.status().message() << "\n";
        return 1;
    }
    ffsys::StripePolicy policy = cur.value();
    if (args.stripe_count > 0) policy.stripe_count = args.stripe_count;
    if (args.stripe_size > 0) policy.stripe_size = args.stripe_size;
    auto st = meta.SetStripe(ino, policy);
    if (!st) {
        std::cerr << "ffs setstripe failed: " << st.message() << "\n";
        return 1;
    }
    std::cout << "FFS setstripe OK: ino=" << ino << " stripe_count=" << policy.stripe_count
              << " stripe_size=" << policy.stripe_size << "\n";
    return 0;
}

int RunTier(int argc, char** argv) {
    CliCommonArgs args;
    if (!ParseFStoreArgs(argc, argv, 2, args)) return 2;
    if (args.positional.empty() || args.cfg.cold_ec_space.empty()) {
        std::cerr << "--cold-ec-space and target <ino> are required for ffs tier.\n";
        return 2;
    }
    const ffsys::Ino ino = std::stoull(args.positional);

    ffsys::backend::FStoreMetaAdapter meta_store(args.cfg);
    ffsys::backend::FStoreChunkAdapter chunk_engine(args.cfg);
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "ffs-tier");
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool);
    ffsys::worker::MaintenanceWorker worker(meta, chunk_engine, data);

    auto tiered = worker.TierFileToColdEc(ino);
    if (!tiered) {
        std::cerr << "ffs tier failed: " << tiered.status().message() << "\n";
        return 1;
    }
    auto gc = worker.RunOnce();
    std::cout << "FFS tier OK: ino=" << ino << " migrated=" << (tiered.value() ? "true" : "false")
              << " drained_blobs=" << (gc.ok() ? gc.value().deleted_blobs : 0) << "\n";
    return 0;
}

int RunCacheWarmup(int argc, char** argv) {
    CliCommonArgs args;
    if (!ParseFStoreArgs(argc, argv, 3, args)) return 2;
    if (args.cache_dir.empty() || args.positional.empty()) {
        std::cerr << "--cache-dir and target <ino> are required for cache warmup.\n";
        return 2;
    }
    const ffsys::Ino ino = std::stoull(args.positional);

    ffsys::backend::FStoreMetaAdapter meta_store(args.cfg);
    ffsys::backend::FStoreChunkAdapter chunk_engine(args.cfg);
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine meta(meta_store, "ffs-warmup");
    ffsys::cache::BlockCacheOptions copts;
    copts.l2_cache_dir = args.cache_dir;
    ffsys::cache::BlockCache cache(copts);
    ffsys::data::FileDataEngine data(meta, chunk_engine, pool, {}, &cache);

    auto res = data.WarmupFile(ino);
    if (!res) {
        std::cerr << "ffs cache warmup failed: " << res.status().message() << "\n";
        return 1;
    }
    const auto st = cache.Stats();
    std::cout << "FFS cache warmup OK: ino=" << ino << " bytes=" << res.value()
              << " l2_writes=" << st.l2_writes << "\n";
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
    if (cmd == "fsck") {
        return RunFsck(argc, argv);
    }
    if (cmd == "stat") {
        return RunStat(argc, argv);
    }
    if (cmd == "setstripe") {
        return RunSetStripe(argc, argv);
    }
    if (cmd == "tier") {
        return RunTier(argc, argv);
    }
    if (cmd == "cache" && argc >= 3 && std::string_view(argv[2]) == "warmup") {
        return RunCacheWarmup(argc, argv);
    }
    std::cerr << "Unknown command: " << cmd << "\n";
    PrintUsage();
    return 2;
}
