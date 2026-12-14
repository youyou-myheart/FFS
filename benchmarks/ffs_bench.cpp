#include "backend/memory_backend.hpp"
#include "common/buffer_pool.hpp"
#include "data/extent_map.hpp"
#include "meta/meta_engine.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

struct BenchResult {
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

BenchResult RunBench(std::string_view mode, int threads, int ops_per_thread, std::size_t payload) {
    ffsys::backend::InMemoryMetaStore store;
    ffsys::backend::InMemoryChunkEngine chunks;
    ffsys::AlignedBufferPool pool(4096);
    ffsys::meta::MetaEngine setup_meta(store, "bench-setup");
    if (auto st = setup_meta.Format({.fs_name = "bench-fs"}); !st) {
        return BenchResult{.mode = std::string(mode), .errors = 1};
    }

    // Prepare per-thread isolated directories / files to measure concurrent core overhead.
    std::vector<ffsys::Ino> dirs(static_cast<std::size_t>(threads));
    std::vector<ffsys::Ino> dst_dirs(static_cast<std::size_t>(threads));
    std::vector<ffsys::Ino> files(static_cast<std::size_t>(threads));
    for (int t = 0; t < threads; ++t) {
        dirs[static_cast<std::size_t>(t)] =
            setup_meta.Mkdir(ffsys::kRootIno, "d-" + std::to_string(t)).value().ino;
        dst_dirs[static_cast<std::size_t>(t)] =
            setup_meta.Mkdir(ffsys::kRootIno, "dst-" + std::to_string(t)).value().ino;
        if (mode == "lookup" || mode == "extent_commit" || mode == "extent_scan") {
            files[static_cast<std::size_t>(t)] =
                setup_meta.Create(dirs[static_cast<std::size_t>(t)], "hot.bin").value().ino;
        }
        if (mode == "extent_scan") {
            // Pre-populate 16 logical 64 MiB slots (1 GiB logical file) per thread.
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
    }

    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::atomic<std::uint64_t> errors{0};
    std::vector<std::vector<double>> per_thread_lat(static_cast<std::size_t>(threads));

    auto worker = [&](int tid) {
        ffsys::meta::MetaEngine meta(store, "bench-t" + std::to_string(tid));
        auto& lats = per_thread_lat[static_cast<std::size_t>(tid)];
        lats.reserve(static_cast<std::size_t>(ops_per_thread));

        ffsys::BufferHandle write_buf;
        if (mode == "chunk_io") {
            write_buf = pool.Allocate(payload);
            std::memset(write_buf.data(), 0x33, write_buf.size());
        }

        ready.fetch_add(1, std::memory_order_release);
        while (!go.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        const ffsys::Ino my_dir = dirs[static_cast<std::size_t>(tid)];
        const ffsys::Ino my_dst = dst_dirs[static_cast<std::size_t>(tid)];
        const ffsys::Ino my_file = files[static_cast<std::size_t>(tid)];

        for (int i = 0; i < ops_per_thread; ++i) {
            const auto t0 = Clock::now();
            bool ok = true;
            if (mode == "create") {
                ok = meta.Create(my_dir, "c-" + std::to_string(i)).ok();
            } else if (mode == "lookup") {
                ok = meta.Lookup(my_dir, "hot.bin").ok();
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
                    "b-" + std::to_string(tid) + "-" + std::to_string(i), 1,
                    "req-" + std::to_string(tid) + "-" + std::to_string(i));
                if (!alloc.ok()) {
                    ok = false;
                } else {
                    const auto& ch = alloc.value()[0];
                    ok = chunks.CreateChunk(ch).ok() &&
                         chunks.Append(ch.chunk_id, 0, write_buf).ok() &&
                         chunks.FreezeChunk(ch.chunk_id, payload).ok() &&
                         chunks.ReadChunk(ch.chunk_id, 0, payload, pool).ok();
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

    std::vector<double> all_lats;
    all_lats.reserve(static_cast<std::size_t>(threads) * static_cast<std::size_t>(ops_per_thread));
    for (const auto& v : per_thread_lat) {
        all_lats.insert(all_lats.end(), v.begin(), v.end());
    }
    std::sort(all_lats.begin(), all_lats.end());

    BenchResult res;
    res.mode = std::string(mode);
    res.threads = threads;
    res.ops_per_thread = ops_per_thread;
    res.payload_bytes = payload;
    res.total_ops = static_cast<std::uint64_t>(threads) * static_cast<std::uint64_t>(ops_per_thread);
    res.errors = errors.load();
    res.elapsed_sec = std::max(1e-9, std::chrono::duration<double>(end - start).count());
    res.ops_per_second = static_cast<double>(res.total_ops - res.errors) / res.elapsed_sec;
    res.bytes_per_second = (mode == "chunk_io") ? (res.ops_per_second * static_cast<double>(payload)) : 0.0;
    res.p50_us = Percentile(all_lats, 0.50);
    res.p99_us = Percentile(all_lats, 0.99);
    res.max_us = all_lats.empty() ? 0.0 : all_lats.back();
    return res;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 5) {
        std::cerr << "Usage: ffs_bench <create|lookup|rename_cross|extent_commit|extent_scan|chunk_io> "
                     "<threads> <ops_per_thread> <payload_bytes>\n";
        return 2;
    }
    const std::string mode = argv[1];
    const int threads = std::stoi(argv[2]);
    const int ops = std::stoi(argv[3]);
    const std::size_t payload = static_cast<std::size_t>(std::stoull(argv[4]));
    if (threads <= 0 || ops <= 0) {
        std::cerr << "threads and ops_per_thread must be positive\n";
        return 2;
    }
    const auto res = RunBench(mode, threads, ops, payload);
    PrintJson(res);
    return res.errors == 0 ? 0 : 1;
}
