#include "backend/fstore/fstore_backend.hpp"
#include "backend/memory_backend.hpp"
#include "cache/block_cache.hpp"
#include "client/file_data_engine.hpp"
#include "common/buffer_pool.hpp"
#include "data/extent_map.hpp"
#include "meta/meta_engine.hpp"
#include "usrbio/usrbio_ring.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

struct BenchConfig {
    std::string mode;
    int threads = 1;
    int ops_per_thread = 0;
    std::size_t payload_bytes = 0;
    std::string backend = "memory";  // "memory" or "fstore"
    std::string master;
    std::string meta_pool;
    std::string hot_space;
    std::string cold_ec_space;
    std::string cache_dir;
};

struct BenchResult {
    std::string backend = "memory";
    std::string mode;
    int threads = 1;
    int ops_per_thread = 0;
    std::size_t payload_bytes = 0;
    std::uint64_t total_ops = 0;
    std::uint64_t errors = 0;
    double elapsed_sec = 0.0;
    double ops_per_second = 0.0;
    double bytes_per_second = 0.0;
    double p50_us = 0.0;
    double p99_us = 0.0;
    double max_us = 0.0;
};

double Percentile(const std::vector<double>& sorted, double p) {
    if (sorted.empty()) return 0.0;
    const std::size_t idx =
        static_cast<std::size_t>(p * static_cast<double>(sorted.size() - 1));
    return sorted[std::min(idx, sorted.size() - 1)];
}

void PrintJson(const BenchResult& r) {
    std::cout << std::fixed << std::setprecision(2)
              << "{"
              << "\"backend\":\"" << r.backend << "\","
              << "\"mode\":\"" << r.mode << "\","
              << "\"threads\":" << r.threads << ","
              << "\"ops_per_thread\":" << r.ops_per_thread << ","
              << "\"payload_bytes\":" << r.payload_bytes << ","
              << "\"total_ops\":" << r.total_ops << ","
              << "\"errors\":" << r.errors << ","
              << "\"elapsed_sec\":" << r.elapsed_sec << ","
              << "\"ops_per_second\":" << r.ops_per_second << ","
              << "\"bytes_per_second\":" << r.bytes_per_second << ","
              << "\"p50_us\":" << r.p50_us << ","
              << "\"p99_us\":" << r.p99_us << ","
              << "\"max_us\":" << r.max_us
              << "}\n";
}

BenchResult RunBenchWithBackend(const BenchConfig& cfg,
                                ffsys::backend::IMetaStore& store,
                                ffsys::backend::IChunkEngine& chunks) {
    ffsys::AlignedBufferPool pool(4096);
    const std::string run_tag =
        "bench-" + std::to_string(::getpid()) + "-" +
        std::to_string(static_cast<std::uint64_t>(Clock::now().time_since_epoch().count()));
    ffsys::meta::MetaEngine setup_meta(store, run_tag + "-setup");

    // Format idempotently (memory backend starts empty; FStore cluster may already be formatted).
    if (auto st = setup_meta.Format({.fs_name = "bench-fs"}); !st) {
        if (!setup_meta.GetAttr(ffsys::kRootIno).ok()) {
            return BenchResult{.backend = cfg.backend, .mode = cfg.mode, .errors = 1};
        }
    }

    auto bench_root = setup_meta.Mkdir(ffsys::kRootIno, run_tag, 0755);
    if (!bench_root.ok()) {
        return BenchResult{.backend = cfg.backend, .mode = cfg.mode, .errors = 1};
    }
    const ffsys::Ino root_ino = bench_root.value().ino;

    ffsys::Ino shared_sharded_dir = 0;
    if (cfg.mode == "dir_split_create") {
        auto sd = setup_meta.Mkdir(root_ino, "sharded-64", 0755);
        if (!sd.ok() || !setup_meta.SplitDirectory(sd.value().ino, 64).ok()) {
            return BenchResult{.backend = cfg.backend, .mode = cfg.mode, .errors = 1};
        }
        shared_sharded_dir = sd.value().ino;
    }

    const int threads = cfg.threads;
    const int ops_per_thread = cfg.ops_per_thread;
    const std::size_t payload = cfg.payload_bytes;
    const std::string_view mode = cfg.mode;

    std::vector<ffsys::Ino> dirs(static_cast<std::size_t>(threads));
    std::vector<ffsys::Ino> dst_dirs(static_cast<std::size_t>(threads));
    std::vector<ffsys::Ino> files(static_cast<std::size_t>(threads));

    ffsys::cache::BlockCacheOptions copts;
    copts.block_bytes = std::max<std::size_t>(64 * 1024, payload);
    copts.l1_max_bytes = 256ULL * 1024ULL * 1024ULL;
    copts.l2_cache_dir = cfg.cache_dir;
    ffsys::cache::BlockCache l1_cache(copts);
    ffsys::data::FileDataEngine setup_data(setup_meta, chunks, pool, {}, &l1_cache);

    std::vector<std::byte> seed_payload(std::max<std::size_t>(1, payload), std::byte{0x5A});

    for (int t = 0; t < threads; ++t) {
        dirs[static_cast<std::size_t>(t)] =
            setup_meta.Mkdir(root_ino, "d-" + std::to_string(t)).value().ino;
        dst_dirs[static_cast<std::size_t>(t)] =
            setup_meta.Mkdir(root_ino, "dst-" + std::to_string(t)).value().ino;

        if (mode == "lookup" || mode == "lookup_cached" || mode == "getattr" ||
            mode == "getattr_cached" || mode == "extent_commit" || mode == "extent_scan" ||
            mode == "file_write" || mode == "file_write_stream" ||
            mode == "file_read_cold" || mode == "file_read_l1" ||
            mode == "file_read_l1_cached" || mode == "usrbio_read") {
            files[static_cast<std::size_t>(t)] =
                setup_meta.Create(dirs[static_cast<std::size_t>(t)], "hot.bin").value().ino;
        }
        if (mode == "extent_scan") {
            for (std::uint64_t slot = 0; slot < 16; ++slot) {
                ffsys::Extent ext{
                    .file_offset = slot * ffsys::kLogicalChunkSize,
                    .length = ffsys::kLogicalChunkSize,
                    .chunk_id = "c-" + std::to_string(t) + "-" + std::to_string(slot),
                    .blob_seq_id = slot + 1,
                };
                (void)setup_meta.CommitExtent(files[static_cast<std::size_t>(t)], ext,
                                              (slot + 1) * ffsys::kLogicalChunkSize);
            }
        }
        if (mode == "rename_cross") {
            for (int i = 0; i < ops_per_thread; ++i) {
                (void)setup_meta.Create(dirs[static_cast<std::size_t>(t)], "f-" + std::to_string(i));
            }
        }
        if (mode == "file_read_cold" || mode == "file_read_l1" || mode == "file_read_l1_cached" ||
            mode == "usrbio_read") {
            auto ws = setup_data.OpenWriteSession(files[static_cast<std::size_t>(t)],
                                                  "seed-" + std::to_string(t));
            if (!ws->Write(0, seed_payload).ok() || !ws->Close().ok()) {
                return BenchResult{.backend = cfg.backend, .mode = cfg.mode, .errors = 1};
            }
            if (mode == "file_read_l1" || mode == "file_read_l1_cached" || mode == "usrbio_read") {
                // Warm L1 cache before measuring cached / USRBIO hit path.
                (void)setup_data.Read(files[static_cast<std::size_t>(t)], 0, seed_payload.size());
            }
        }
    }

    // Shared single file for N-to-1 parallel write scaling benchmark (1:N Segment Blobs).
    ffsys::Ino shared_n_to_1_file = 0;
    if (mode == "file_write_n_to_1") {
        shared_n_to_1_file = setup_meta.Create(root_ino, "shared_n_to_1.ckpt").value().ino;
    }

    // Optional USRBIO server for usrbio_read mode.
    std::string shm_path;
    std::unique_ptr<ffsys::usrbio::UsrbioChannel> srv_ch;
    std::unique_ptr<ffsys::usrbio::UsrbioServer> usrbio_srv;
    std::mutex usrbio_client_mu;
    std::unique_ptr<ffsys::usrbio::UsrbioChannel> cli_ch;
    std::unique_ptr<ffsys::usrbio::UsrbioClient> usrbio_cli;
    std::atomic<std::uint64_t> usrbio_req_id{1};

    if (mode == "usrbio_read") {
        shm_path = (std::filesystem::temp_directory_path() / (run_tag + ".shm")).string();
        const std::size_t arena_bytes = std::max<std::size_t>(4ULL << 20, payload * 4);
        auto ch = ffsys::usrbio::UsrbioChannel::Create(shm_path, 256, arena_bytes);
        auto cch = ffsys::usrbio::UsrbioChannel::Attach(shm_path);
        if (!ch.ok() || !cch.ok()) {
            return BenchResult{.backend = cfg.backend, .mode = cfg.mode, .errors = 1};
        }
        srv_ch = std::make_unique<ffsys::usrbio::UsrbioChannel>(std::move(ch.value()));
        cli_ch = std::make_unique<ffsys::usrbio::UsrbioChannel>(std::move(cch.value()));
        usrbio_srv = std::make_unique<ffsys::usrbio::UsrbioServer>(*srv_ch, setup_data);
        usrbio_cli = std::make_unique<ffsys::usrbio::UsrbioClient>(*cli_ch);
        usrbio_srv->Start();
    }

    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::atomic<std::uint64_t> errors{0};
    std::vector<std::vector<double>> per_thread_lat(static_cast<std::size_t>(threads));

    auto worker = [&](int tid) {
        ffsys::meta::MetaEngine meta(store, run_tag + "-t" + std::to_string(tid));
        if (mode == "lookup_cached" || mode == "getattr_cached" || mode == "file_read_l1_cached") {
            meta.ConfigureMetaCache({.enabled = true, .ttl_ms = 60000});
        }
        ffsys::data::FileDataEngine cold_data(meta, chunks, pool, {}, nullptr);
        ffsys::data::FileDataEngine cached_data(meta, chunks, pool, {}, &l1_cache);

        auto& lats = per_thread_lat[static_cast<std::size_t>(tid)];
        lats.reserve(static_cast<std::size_t>(ops_per_thread));

        ffsys::BufferHandle write_buf;
        if (mode == "chunk_io") {
            write_buf = pool.Allocate(payload);
            std::memset(write_buf.data(), 0x33, write_buf.size());
        }
        std::vector<std::byte> file_payload;
        if (mode == "file_write" || mode == "file_write_stream" || mode == "file_write_n_to_1") {
            file_payload.assign(std::max<std::size_t>(1, payload), std::byte{0x77});
        }

        const ffsys::Ino my_dir = dirs[static_cast<std::size_t>(tid)];
        const ffsys::Ino my_dst = dst_dirs[static_cast<std::size_t>(tid)];
        const ffsys::Ino my_file = files[static_cast<std::size_t>(tid)];

        // Warm per-thread MetaCache once before the timed measurement window.
        if (mode == "lookup_cached") {
            (void)meta.Lookup(my_dir, "hot.bin");
        } else if (mode == "getattr_cached") {
            (void)meta.GetAttr(my_file);
        } else if (mode == "file_read_l1_cached") {
            (void)cached_data.Read(my_file, 0, seed_payload.size());
        }

        // For streaming write benchmark, open one reusable buffered write session per thread
        // (matching real HPC checkpoint / POSIX open -> write*N -> close workloads).
        std::unique_ptr<ffsys::data::FileWriteSession> stream_ws;
        if (mode == "file_write_stream" || mode == "file_write_n_to_1") {
            ffsys::data::WriteSessionOptions sopts;
            sopts.pack_writes_in_open_chunk = true;
            sopts.defer_extent_commit = true;
            sopts.write_buffer_bytes = 4ULL * 1024ULL * 1024ULL;
            sopts.max_inflight_writes = 4;
            sopts.preallocate_chunks = 8;
            sopts.refill_chunks = 8;
            const ffsys::Ino target_ino =
                (mode == "file_write_n_to_1") ? shared_n_to_1_file : my_file;
            stream_ws = cold_data.OpenWriteSession(
                target_ino, run_tag + "-fws-" + std::to_string(tid), sopts);
        }

        ready.fetch_add(1, std::memory_order_release);
        while (!go.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        for (int i = 0; i < ops_per_thread; ++i) {
            const auto t0 = Clock::now();
            bool ok = true;
            if (mode == "create") {
                ok = meta.Create(my_dir, "c-" + std::to_string(i)).ok();
            } else if (mode == "dir_split_create") {
                ok = meta.Create(shared_sharded_dir,
                                 "s-" + std::to_string(tid) + "-" + std::to_string(i))
                         .ok();
            } else if (mode == "lookup" || mode == "lookup_cached") {
                ok = meta.Lookup(my_dir, "hot.bin").ok();
            } else if (mode == "getattr" || mode == "getattr_cached") {
                ok = meta.GetAttr(my_file).ok();
            } else if (mode == "rename_cross") {
                const std::string name = "f-" + std::to_string(i);
                ok = meta.Rename(my_dir, name, my_dst, name).ok();
            } else if (mode == "extent_commit") {
                const std::uint64_t off = static_cast<std::uint64_t>(i) * 4096ULL;
                ffsys::Extent ext{
                    .file_offset = off,
                    .length = 4096ULL,
                    .chunk_id = "chk-" + std::to_string(tid),
                    .chunk_offset = off,
                    .blob_seq_id = static_cast<std::uint64_t>(tid + 1),
                };
                ok = meta.CommitExtent(my_file, ext, off + 4096ULL).ok();
            } else if (mode == "extent_scan") {
                const std::uint64_t slot = static_cast<std::uint64_t>(i % 16);
                const std::uint64_t off = slot * ffsys::kLogicalChunkSize + 32ULL * 1024ULL * 1024ULL;
                auto exts = meta.ListExtentsInRange(my_file, off, 4096ULL);
                if (!exts.ok() || exts.value().empty()) {
                    ok = false;
                } else {
                    const auto segs = ffsys::data::ExtentMap::ResolveRead(
                        exts.value(), off, 4096ULL, 16ULL * ffsys::kLogicalChunkSize);
                    ok = (segs.size() == 1 && !segs[0].is_hole);
                }
            } else if (mode == "chunk_io") {
                auto alloc = chunks.AllocateChunks(
                    ffsys::SpaceTier::kHotReplica,
                    run_tag + "-b-" + std::to_string(tid) + "-" + std::to_string(i), 1,
                    run_tag + "-req-" + std::to_string(tid) + "-" + std::to_string(i));
                if (!alloc.ok()) {
                    ok = false;
                } else {
                    const auto& ch = alloc.value()[0];
                    ok = chunks.CreateChunk(ch).ok() &&
                         chunks.Append(ch.chunk_id, 0, write_buf).ok() &&
                         chunks.FreezeChunk(ch.chunk_id, payload).ok() &&
                         chunks.ReadChunk(ch.chunk_id, 0, payload, pool).ok();
                }
            } else if (mode == "file_write") {
                auto ws = cold_data.OpenWriteSession(
                    my_file, run_tag + "-fw-" + std::to_string(tid) + "-" + std::to_string(i));
                const std::uint64_t off = static_cast<std::uint64_t>(i) * file_payload.size();
                ok = ws->Write(off, file_payload).ok() && ws->Close().ok();
            } else if (mode == "file_write_stream" || mode == "file_write_n_to_1") {
                const std::uint64_t base_off =
                    (mode == "file_write_n_to_1")
                        ? (static_cast<std::uint64_t>(tid) *
                           static_cast<std::uint64_t>(ops_per_thread) * file_payload.size())
                        : 0ULL;
                const ffsys::Gen detached_gen =
                    (mode == "file_write_n_to_1")
                        ? (static_cast<ffsys::Gen>(tid + 1) * 100000ULL + 1ULL)
                        : 0ULL;
                const std::uint64_t off = base_off + static_cast<std::uint64_t>(i) * file_payload.size();
                ok = stream_ws->Write(off, file_payload, detached_gen).ok();
                if (ok && i + 1 == ops_per_thread) {
                    // Include full Flush + FreezeChunk + CommitExtents + SealSegment in timed window!
                    ok = stream_ws->Close().ok();
                }
            } else if (mode == "file_read_cold") {
                auto r = cold_data.Read(my_file, 0, seed_payload.size());
                ok = r.ok() && r.value().size() == seed_payload.size();
            } else if (mode == "file_read_l1" || mode == "file_read_l1_cached") {
                auto r = cached_data.Read(my_file, 0, seed_payload.size());
                ok = r.ok() && r.value().size() == seed_payload.size();
            } else if (mode == "usrbio_read") {
                std::lock_guard<std::mutex> lock(usrbio_client_mu);
                const std::uint64_t rid = usrbio_req_id.fetch_add(1, std::memory_order_relaxed);
                auto st = usrbio_cli->Submit(ffsys::usrbio::UsrbioSqe{
                    .user_data = rid,
                    .op = ffsys::usrbio::UsrbioOp::kRead,
                    .ino = my_file,
                    .file_offset = 0,
                    .length = seed_payload.size(),
                    .buf_offset = 0,
                });
                if (!st.ok()) {
                    ok = false;
                } else {
                    auto cqe = usrbio_cli->WaitOne(rid);
                    ok = cqe.ok() && cqe.value().status_code == 0 &&
                         cqe.value().bytes_transferred == seed_payload.size();
                }
            } else {
                ok = false;
            }
            const auto t1 = Clock::now();
            if (!ok) {
                errors.fetch_add(1, std::memory_order_relaxed);
            }
            const double us =
                std::chrono::duration<double, std::micro>(t1 - t0).count();
            lats.push_back(us);
        }
    };

    std::vector<std::thread> workers;
    workers.reserve(static_cast<std::size_t>(threads));
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back(worker, t);
    }
    while (ready.load(std::memory_order_acquire) < threads) {
        std::this_thread::yield();
    }

    const auto start = Clock::now();
    go.store(true, std::memory_order_release);
    for (auto& w : workers) w.join();
    const auto end = Clock::now();

    if (usrbio_srv) {
        usrbio_srv->Stop();
        usrbio_srv.reset();
        usrbio_cli.reset();
        cli_ch.reset();
        srv_ch.reset();
        std::error_code ec;
        std::filesystem::remove(shm_path, ec);
    }

    std::vector<double> all_lats;
    all_lats.reserve(static_cast<std::size_t>(threads) * static_cast<std::size_t>(ops_per_thread));
    for (const auto& v : per_thread_lat) {
        all_lats.insert(all_lats.end(), v.begin(), v.end());
    }
    std::sort(all_lats.begin(), all_lats.end());

    const bool has_payload_bw = (mode == "chunk_io" || mode == "file_write" ||
                                 mode == "file_write_stream" || mode == "file_write_n_to_1" ||
                                 mode == "file_read_cold" || mode == "file_read_l1" ||
                                 mode == "file_read_l1_cached" || mode == "usrbio_read");
    BenchResult res;
    res.backend = cfg.backend;
    res.mode = cfg.mode;
    res.threads = threads;
    res.ops_per_thread = ops_per_thread;
    res.payload_bytes = payload;
    res.total_ops = static_cast<std::uint64_t>(threads) * static_cast<std::uint64_t>(ops_per_thread);
    res.errors = errors.load();
    res.elapsed_sec = std::max(1e-9, std::chrono::duration<double>(end - start).count());
    res.ops_per_second = static_cast<double>(res.total_ops - res.errors) / res.elapsed_sec;
    res.bytes_per_second = has_payload_bw ? (res.ops_per_second * static_cast<double>(payload)) : 0.0;
    res.p50_us = Percentile(all_lats, 0.50);
    res.p99_us = Percentile(all_lats, 0.99);
    res.max_us = all_lats.empty() ? 0.0 : all_lats.back();
    return res;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 5) {
        std::cerr << "Usage: ffs_bench <mode> <threads> <ops_per_thread> <payload_bytes> "
                     "[--backend=memory|fstore] [--master=ADDR] [--meta-pool=POOL] "
                     "[--hot-space=SPACE] [--cold-ec-space=SPACE] [--cache-dir=DIR]\n"
                     "Modes: create, dir_split_create, lookup, rename_cross, extent_commit, "
                     "extent_scan, chunk_io, file_write, file_read_cold, file_read_l1, usrbio_read\n";
        return 2;
    }
    BenchConfig cfg;
    cfg.mode = argv[1];
    cfg.threads = std::stoi(argv[2]);
    cfg.ops_per_thread = std::stoi(argv[3]);
    cfg.payload_bytes = static_cast<std::size_t>(std::stoull(argv[4]));
    for (int i = 5; i < argc; ++i) {
        const std::string_view arg = argv[i];
        if (arg.starts_with("--backend=")) {
            cfg.backend = std::string(arg.substr(10));
        } else if (arg.starts_with("--master=")) {
            cfg.master = std::string(arg.substr(9));
        } else if (arg.starts_with("--meta-pool=")) {
            cfg.meta_pool = std::string(arg.substr(12));
        } else if (arg.starts_with("--hot-space=")) {
            cfg.hot_space = std::string(arg.substr(12));
        } else if (arg.starts_with("--cold-ec-space=")) {
            cfg.cold_ec_space = std::string(arg.substr(16));
        } else if (arg.starts_with("--cache-dir=")) {
            cfg.cache_dir = std::string(arg.substr(12));
        } else {
            std::cerr << "Unknown option: " << arg << "\n";
            return 2;
        }
    }
    if (cfg.threads <= 0 || cfg.ops_per_thread <= 0) {
        std::cerr << "threads and ops_per_thread must be positive\n";
        return 2;
    }

    BenchResult res;
    if (cfg.backend == "memory") {
        ffsys::backend::InMemoryMetaStore store;
        ffsys::backend::InMemoryChunkEngine chunks;
        res = RunBenchWithBackend(cfg, store, chunks);
    } else if (cfg.backend == "fstore") {
        if (!ffsys::backend::IsFStoreLinked()) {
            std::cerr << "--backend=fstore requires building with -DFFS_ENABLE_FSTORE=ON\n";
            return 2;
        }
        if (cfg.master.empty() || cfg.meta_pool.empty()) {
            std::cerr << "--backend=fstore requires --master=... and --meta-pool=...\n";
            return 2;
        }
        ffsys::backend::FStoreConfig fcfg;
        fcfg.master_endpoint = cfg.master;
        fcfg.meta_pool = cfg.meta_pool;
        fcfg.hot_space = cfg.hot_space;
        fcfg.cold_ec_space = cfg.cold_ec_space;
        ffsys::backend::FStoreMetaAdapter store(fcfg);
        ffsys::backend::FStoreChunkAdapter chunks(fcfg);
        res = RunBenchWithBackend(cfg, store, chunks);
    } else {
        std::cerr << "Unsupported backend: " << cfg.backend << "\n";
        return 2;
    }

    PrintJson(res);
    return res.errors == 0 ? 0 : 1;
}
