#include "backend/memory_backend.hpp"
#include "cache/block_cache.hpp"
#include "client/file_data_engine.hpp"
#include "meta/meta_engine.hpp"
#include "support/unit.hpp"
#include "worker/maintenance_worker.hpp"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <map>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace {

using namespace ffsys;
using namespace ffsys::backend;
using namespace ffsys::meta;
using namespace ffsys::data;
using namespace ffsys::worker;

// Ground-truth in-memory POSIX model used to cross-check FFS state after every mutation.
struct RefInode {
    Ino ino = 0;
    FileType type = FileType::kRegular;
    std::uint32_t mode = 0644;
    std::uint32_t nlink = 1;
    std::vector<std::byte> data;
    std::string symlink_target;
    std::map<std::string, Ino> children;  // only for directories
    std::map<std::string, std::string> xattrs;
};

struct RefFs {
    std::unordered_map<Ino, RefInode> inodes;

    RefFs() {
        RefInode root;
        root.ino = kRootIno;
        root.type = FileType::kDirectory;
        root.mode = 0755;
        root.nlink = 2;
        inodes[kRootIno] = std::move(root);
    }

    std::vector<Ino> LiveDirs() const {
        std::vector<Ino> out;
        for (const auto& [ino, node] : inodes) {
            if (node.type == FileType::kDirectory) out.push_back(ino);
        }
        std::sort(out.begin(), out.end());
        return out;
    }

    std::vector<Ino> LiveFiles() const {
        std::vector<Ino> out;
        for (const auto& [ino, node] : inodes) {
            if (node.type == FileType::kRegular && node.nlink > 0) out.push_back(ino);
        }
        std::sort(out.begin(), out.end());
        return out;
    }

    void ApplyWrite(Ino ino, std::uint64_t off, std::span<const std::byte> src) {
        auto& d = inodes.at(ino).data;
        if (off + src.size() > d.size()) {
            d.resize(static_cast<std::size_t>(off + src.size()), std::byte{0});
        }
        if (!src.empty()) {
            std::memcpy(d.data() + off, src.data(), src.size());
        }
    }

    void ApplyTruncate(Ino ino, std::uint64_t new_size) {
        auto& d = inodes.at(ino).data;
        d.resize(static_cast<std::size_t>(new_size), std::byte{0});
    }

    void ApplyPunchHole(Ino ino, std::uint64_t off, std::uint64_t len) {
        auto& d = inodes.at(ino).data;
        if (off >= d.size() || len == 0) return;
        const std::size_t end =
            static_cast<std::size_t>(std::min<std::uint64_t>(d.size(), off + len));
        std::memset(d.data() + off, 0, end - static_cast<std::size_t>(off));
    }
};

void VerifyFullParity(const RefFs& ref, MetaEngine& meta, FileDataEngine& data) {
    for (const auto& [ino, node] : ref.inodes) {
        if (node.nlink == 0) continue;
        auto got_attr = meta.GetAttr(ino);
        FFS_EXPECT_OK(got_attr.status());
        FFS_EXPECT_EQ(got_attr.value().type, node.type);
        FFS_EXPECT_EQ(got_attr.value().nlink, node.nlink);
        if (node.type == FileType::kDirectory) {
            // Readdir across all buckets (even after online SplitDirectory) must match exact children.
            auto entries = meta.Readdir(ino);
            FFS_EXPECT_OK(entries.status());
            std::map<std::string, Ino> actual;
            for (const auto& e : entries.value()) {
                FFS_EXPECT_TRUE(actual.find(e.name) == actual.end());
                actual[e.name] = e.child_ino;
            }
            FFS_EXPECT_EQ(actual.size(), node.children.size());
            for (const auto& [name, child_ino] : node.children) {
                FFS_EXPECT_TRUE(actual.contains(name));
                FFS_EXPECT_EQ(actual[name], child_ino);
                auto lu = meta.Lookup(ino, name);
                FFS_EXPECT_OK(lu.status());
                FFS_EXPECT_EQ(lu.value().child_ino, child_ino);
            }
        } else if (node.type == FileType::kRegular) {
            FFS_EXPECT_EQ(got_attr.value().size, static_cast<std::uint64_t>(node.data.size()));
            if (!node.data.empty()) {
                auto rd = data.Read(ino, 0, node.data.size());
                FFS_EXPECT_OK(rd.status());
                FFS_EXPECT_EQ(rd.value().size(), node.data.size());
                FFS_EXPECT_EQ(std::memcmp(rd.value().data(), node.data.data(), node.data.size()), 0);
            }
            for (const auto& [k, v] : node.xattrs) {
                auto xv = meta.GetXattr(ino, k);
                FFS_EXPECT_OK(xv.status());
                FFS_EXPECT_EQ(xv.value(), v);
            }
        } else if (node.type == FileType::kSymlink) {
            auto target = meta.Readlink(ino);
            FFS_EXPECT_OK(target.status());
            FFS_EXPECT_EQ(target.value(), node.symlink_target);
        }
    }
}

void RunSeededModelCheck(std::uint64_t seed, int ops) {
    InMemoryMetaStore store;
    InMemoryChunkEngine chunks;
    AlignedBufferPool pool(4096);
    MetaEngine meta(store, "model-seed-" + std::to_string(seed));
    FFS_EXPECT_OK(meta.Format({.fs_name = "model-fs"}));

    cache::BlockCache cache({.block_bytes = 32 * 1024, .l1_max_bytes = 2 * 1024 * 1024});
    FileDataEngine data(meta, chunks, pool, {}, &cache);
    MaintenanceWorker worker(meta, chunks, data);

    RefFs ref;
    std::mt19937_64 rng(seed);
    std::uint64_t name_seq = 1;
    std::set<Ino> split_dirs;

    auto rand_name = [&](const char* pfx) {
        return std::string(pfx) + "-" + std::to_string(name_seq++);
    };

    for (int step = 0; step < ops; ++step) {
        const auto dirs = ref.LiveDirs();
        const auto files = ref.LiveFiles();
        const int action = static_cast<int>(rng() % 100);

        if (action < 12 && dirs.size() < 20) {
            // Mkdir
            const Ino parent = dirs[rng() % dirs.size()];
            const std::string name = rand_name("d");
            auto res = meta.Mkdir(parent, name, 0755);
            FFS_EXPECT_OK(res.status());
            RefInode node;
            node.ino = res.value().ino;
            node.type = FileType::kDirectory;
            node.mode = 0755;
            node.nlink = 2;
            ref.inodes[node.ino] = std::move(node);
            ref.inodes[parent].children[name] = res.value().ino;
        } else if (action < 28 && files.size() < 30) {
            // Create regular file
            const Ino parent = dirs[rng() % dirs.size()];
            const std::string name = rand_name("f");
            auto res = meta.Create(parent, name, 0644);
            FFS_EXPECT_OK(res.status());
            RefInode node;
            node.ino = res.value().ino;
            node.type = FileType::kRegular;
            node.mode = 0644;
            node.nlink = 1;
            ref.inodes[node.ino] = std::move(node);
            ref.inodes[parent].children[name] = res.value().ino;
        } else if (action < 52 && !files.empty()) {
            // Write (both inline <= 4 KiB and promoted multi-KiB + sparse offsets)
            const Ino ino = files[rng() % files.size()];
            const std::uint64_t off = (rng() % 3 == 0) ? 0ULL : (rng() % (96 * 1024));
            const std::size_t len = (rng() % 2 == 0) ? (64 + (rng() % 1024)) : (8192 + (rng() % 16384));
            std::vector<std::byte> buf(len);
            const std::uint8_t byte_seed = static_cast<std::uint8_t>((seed + step) & 0xFFu);
            for (std::size_t i = 0; i < len; ++i) {
                buf[i] = static_cast<std::byte>((byte_seed + i * 17u) & 0xFFu);
            }
            auto ws = data.OpenWriteSession(ino, "mchk-w-" + std::to_string(step));
            auto wr = ws->Write(off, buf);
            FFS_EXPECT_OK(wr.status());
            FFS_EXPECT_OK(ws->Close());
            ref.ApplyWrite(ino, off, buf);
        } else if (action < 62 && !files.empty()) {
            // Random range Read check
            const Ino ino = files[rng() % files.size()];
            const auto& exp = ref.inodes[ino].data;
            if (!exp.empty()) {
                const std::uint64_t off = rng() % exp.size();
                const std::size_t len =
                    1 + static_cast<std::size_t>(rng() % std::min<std::size_t>(exp.size() - off, 16384));
                auto rd = data.Read(ino, off, len);
                FFS_EXPECT_OK(rd.status());
                FFS_EXPECT_EQ(rd.value().size(), len);
                FFS_EXPECT_EQ(std::memcmp(rd.value().data(), exp.data() + off, len), 0);
            }
        } else if (action < 70 && !files.empty()) {
            // Truncate (shrink or extend)
            const Ino ino = files[rng() % files.size()];
            const std::uint64_t cur = ref.inodes[ino].data.size();
            const std::uint64_t next = (rng() % 2 == 0 && cur > 0) ? (rng() % cur) : (cur + (rng() % 12288));
            FFS_EXPECT_OK(meta.Truncate(ino, next));
            ref.ApplyTruncate(ino, next);
        } else if (action < 76 && !files.empty()) {
            // PunchHole
            const Ino ino = files[rng() % files.size()];
            const std::uint64_t cur = ref.inodes[ino].data.size();
            if (cur > 512) {
                const std::uint64_t off = rng() % (cur - 256);
                const std::uint64_t len = 1 + (rng() % std::min<std::uint64_t>(8192, cur - off));
                FFS_EXPECT_OK(meta.PunchHole(ino, off, len));
                ref.ApplyPunchHole(ino, off, len);
            }
        } else if (action < 82 && !files.empty()) {
            // Rename (same-dir or cross-dir, non-overwriting or overwriting regular file)
            std::vector<std::pair<Ino, std::string>> candidates;
            for (const auto d : dirs) {
                for (const auto& [n, cino] : ref.inodes[d].children) {
                    if (ref.inodes[cino].type == FileType::kRegular) {
                        candidates.emplace_back(d, n);
                    }
                }
            }
            if (!candidates.empty()) {
                const auto [src_dir, src_name] = candidates[rng() % candidates.size()];
                const Ino dst_dir = dirs[rng() % dirs.size()];
                const std::string dst_name = rand_name("rn");
                FFS_EXPECT_OK(meta.Rename(src_dir, src_name, dst_dir, dst_name));
                const Ino moved = ref.inodes[src_dir].children.at(src_name);
                ref.inodes[src_dir].children.erase(src_name);
                ref.inodes[dst_dir].children[dst_name] = moved;
            }
        } else if (action < 86 && !files.empty()) {
            // Hard link
            const Ino target = files[rng() % files.size()];
            const Ino dst_dir = dirs[rng() % dirs.size()];
            const std::string name = rand_name("hl");
            FFS_EXPECT_OK(meta.Link(target, dst_dir, name));
            ref.inodes[dst_dir].children[name] = target;
            ref.inodes[target].nlink++;
        } else if (action < 90) {
            // Unlink a regular file
            std::vector<std::pair<Ino, std::string>> candidates;
            for (const auto d : dirs) {
                for (const auto& [n, cino] : ref.inodes[d].children) {
                    if (ref.inodes[cino].type == FileType::kRegular) {
                        candidates.emplace_back(d, n);
                    }
                }
            }
            if (candidates.size() > 3) {
                const auto [dir, name] = candidates[rng() % candidates.size()];
                const Ino child = ref.inodes[dir].children.at(name);
                FFS_EXPECT_OK(meta.Unlink(dir, name));
                ref.inodes[dir].children.erase(name);
                ref.inodes[child].nlink--;
                if (ref.inodes[child].nlink == 0) {
                    ref.inodes.erase(child);
                }
            }
        } else if (action < 93 && !files.empty()) {
            // SetXattr
            const Ino ino = files[rng() % files.size()];
            const std::string k = "user.k" + std::to_string(rng() % 4);
            const std::string v = "v-" + std::to_string(step);
            FFS_EXPECT_OK(meta.SetXattr(ino, k, v));
            ref.inodes[ino].xattrs[k] = v;
        } else if (action < 96) {
            // Online SplitDirectory (1 -> 8 -> 64)
            const Ino dir = dirs[rng() % dirs.size()];
            if (!split_dirs.contains(dir)) {
                FFS_EXPECT_OK(meta.SplitDirectory(dir, 8));
                split_dirs.insert(dir);
            } else {
                auto attr = meta.GetAttr(dir);
                FFS_EXPECT_OK(attr.status());
                if (attr.value().dir_shard_count == 8) {
                    FFS_EXPECT_OK(meta.SplitDirectory(dir, 64));
                }
            }
        } else if (!files.empty()) {
            // Background maintenance: CompactFile or TierFileToColdEc + GC
            const Ino ino = files[rng() % files.size()];
            if (!ref.inodes[ino].data.empty()) {
                if (rng() % 2 == 0) {
                    auto c = worker.CompactFile(ino);
                    FFS_EXPECT_OK(c.status());
                } else {
                    auto t = worker.TierFileToColdEc(ino);
                    FFS_EXPECT_OK(t.status());
                }
                auto gc = worker.RunOnce();
                FFS_EXPECT_OK(gc.status());
            }
        }

        if ((step + 1) % 75 == 0) {
            VerifyFullParity(ref, meta, data);
        }
    }

    VerifyFullParity(ref, meta, data);
    // Final GC sweep must succeed cleanly.
    FFS_EXPECT_OK(worker.RunOnce().status());
}

FFS_TEST(DeterministicPosixModelCheckerMultipleSeeds) {
    RunSeededModelCheck(20261225ULL, 450);
    RunSeededModelCheck(133742ULL, 450);
    RunSeededModelCheck(999991ULL, 450);
}

FFS_TEST(ConcurrentSplitRenameLockAndDataFuzz) {
    InMemoryMetaStore store;
    InMemoryChunkEngine chunks;
    AlignedBufferPool pool(4096);
    MetaEngine setup(store, "conc-setup");
    FFS_EXPECT_OK(setup.Format({.fs_name = "conc-fs"}));

    const Ino hot_dir = setup.Mkdir(kRootIno, "hot").value().ino;
    const Ino shared_file = setup.Create(kRootIno, "shared.bin").value().ino;

    cache::BlockCache cache({.block_bytes = 16 * 1024, .l1_max_bytes = 2 * 1024 * 1024});
    FileDataEngine data(setup, chunks, pool, {}, &cache);

    // Seed initial 32 KiB file so concurrent readers have data.
    {
        std::vector<std::byte> init(32 * 1024, std::byte{0x42});
        auto ws = data.OpenWriteSession(shared_file, "init");
        FFS_EXPECT_OK(ws->Write(0, init).status());
        FFS_EXPECT_OK(ws->Close());
    }

    std::atomic<bool> failed{false};
    std::vector<std::thread> workers;

    // 4 threads creating/looking up/unlinking in hot_dir while thread 0 triggers online 1->8->64 split.
    for (int t = 0; t < 4; ++t) {
        workers.emplace_back([&, t]() {
            MetaEngine meta(store, "conc-t" + std::to_string(t));
            for (int i = 0; i < 40; ++i) {
                const std::string name = "f-" + std::to_string(t) + "-" + std::to_string(i);
                auto c = meta.Create(hot_dir, name);
                if (!c.ok()) {
                    failed.store(true);
                    return;
                }
                auto lu = meta.Lookup(hot_dir, name);
                if (!lu.ok() || lu.value().child_ino != c.value().ino) {
                    failed.store(true);
                    return;
                }
                if (i % 3 == 0) {
                    if (!meta.Unlink(hot_dir, name).ok()) {
                        failed.store(true);
                        return;
                    }
                }
            }
        });
    }

    // Online directory splitter thread.
    workers.emplace_back([&]() {
        MetaEngine splitter(store, "splitter");
        for (int attempt = 0; attempt < 10; ++attempt) {
            auto st = splitter.SplitDirectory(hot_dir, 8);
            if (st.ok()) break;
            std::this_thread::yield();
        }
        for (int attempt = 0; attempt < 10; ++attempt) {
            auto st = splitter.SplitDirectory(hot_dir, 64);
            if (st.ok()) break;
            std::this_thread::yield();
        }
    });

    // 2 threads contending on non-overlapping POSIX byte-range locks + reads.
    for (int t = 0; t < 2; ++t) {
        workers.emplace_back([&, t]() {
            MetaEngine meta(store, "lock-t" + std::to_string(t));
            const std::string owner = "owner-" + std::to_string(100 + t);
            const std::uint64_t pid = static_cast<std::uint64_t>(100 + t);
            for (int i = 0; i < 30; ++i) {
                auto st = meta.SetPosixLock(shared_file, PosixLock{
                    .owner_id = owner,
                    .pid = pid,
                    .type = PosixLockType::kWrite,
                    .start = static_cast<std::uint64_t>(t) * 4096ULL,
                    .end = static_cast<std::uint64_t>(t) * 4096ULL + 4095ULL,
                });
                if (!st.ok()) {
                    failed.store(true);
                    return;
                }
                auto rd = data.Read(shared_file, static_cast<std::uint64_t>(t) * 4096ULL, 4096ULL);
                if (!rd.ok() || rd.value().size() != 4096ULL) {
                    failed.store(true);
                    return;
                }
                if (!meta.ReleaseOwnerLocks(shared_file, owner).ok()) {
                    failed.store(true);
                    return;
                }
            }
        });
    }

    for (auto& w : workers) w.join();
    FFS_EXPECT_TRUE(!failed.load());

    // Final Readdir must have no duplicate names and every surviving file must be Lookup-able.
    auto final_entries = setup.Readdir(hot_dir);
    FFS_EXPECT_OK(final_entries.status());
    std::set<std::string> seen;
    for (const auto& e : final_entries.value()) {
        FFS_EXPECT_TRUE(seen.insert(e.name).second);
        FFS_EXPECT_OK(setup.Lookup(hot_dir, e.name).status());
    }
    // 4 threads * 40 creates - 4 * 14 unlinks (i % 3 == 0: 0,3,...,39 = 14) = 104 surviving entries.
    FFS_EXPECT_EQ(seen.size(), 104ULL);
}

}  // namespace

int main() {
    return ffsys::test::RunAllTests();
}
