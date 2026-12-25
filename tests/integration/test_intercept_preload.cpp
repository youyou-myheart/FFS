#include "backend/memory_backend.hpp"
#include "cache/block_cache.hpp"
#include "client/file_data_engine.hpp"
#include "meta/meta_engine.hpp"
#include "support/unit.hpp"
#include "usrbio/usrbio_ring.hpp"

#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <iostream>
#include <string>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

namespace {

using namespace ffsys;
using namespace ffsys::backend;
using namespace ffsys::meta;
using namespace ffsys::data;
using namespace ffsys::usrbio;

int RunChildIo(const std::string& intercepted_file, const std::string& passthrough_file) {
    // 1. Intercepted path: write + pwrite + lseek + fsync + pread + read + close.
    const int fd = ::open(intercepted_file.c_str(), O_CREAT | O_RDWR, 0644);
    if (fd < 0) return 10;

    std::vector<char> payload(16384);
    for (std::size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>((i * 13 + 7) & 0x7F);
    }
    if (::write(fd, payload.data(), 8192) != 8192) return 11;
    if (::pwrite(fd, payload.data() + 8192, 8192, 8192) != 8192) return 12;
    if (::fsync(fd) != 0) return 13;

    std::vector<char> readback(16384, 0);
    if (::pread(fd, readback.data(), 8192, 0) != 8192) return 14;
    if (::lseek(fd, 8192, SEEK_SET) != 8192) return 15;
    if (::read(fd, readback.data() + 8192, 8192) != 8192) return 16;
    if (std::memcmp(payload.data(), readback.data(), payload.size()) != 0) return 17;
    if (::close(fd) != 0) return 18;

    // 2. Non-prefix passthrough path: must bypass USRBIO and hit normal host filesystem.
    const int pfd = ::open(passthrough_file.c_str(), O_CREAT | O_RDWR | O_TRUNC, 0644);
    if (pfd < 0) return 20;
    const char* msg = "host-passthrough-ok";
    const auto mlen = static_cast<ssize_t>(std::strlen(msg));
    if (::write(pfd, msg, static_cast<size_t>(mlen)) != mlen) return 21;
    char pbuf[64] = {};
    if (::pread(pfd, pbuf, static_cast<size_t>(mlen), 0) != mlen) return 22;
    if (std::memcmp(pbuf, msg, static_cast<size_t>(mlen)) != 0) return 23;
    if (::close(pfd) != 0) return 24;
    return 0;
}

std::string g_self_bin;
std::string g_intercept_so;

FFS_TEST(LdPreloadInterceptEndToEnd) {
#if !defined(__linux__)
    // macOS SIP blocks DYLD_INSERT_LIBRARIES on platform processes; full LD_PRELOAD
    // verification executes natively on Linux (CTest & 9-node FStore VM).
    std::cout << "  (skipped on non-Linux host; verified natively on Linux)\n";
    return;
#else
    if (g_intercept_so.empty() || !std::filesystem::exists(g_intercept_so)) {
        std::cout << "  (libffs_intercept.so path not supplied; skipping subprocess preload)\n";
        return;
    }

    const auto tmp_root = std::filesystem::temp_directory_path() /
                          ("ffs_intercept_test_" + std::to_string(::getpid()));
    std::filesystem::remove_all(tmp_root);
    const auto prefix_dir = tmp_root / "mnt";
    const auto other_dir = tmp_root / "other";
    std::filesystem::create_directories(prefix_dir);
    std::filesystem::create_directories(other_dir);
    const auto shm_path = (tmp_root / "usrbio.shm").string();
    const auto intercepted_file = (prefix_dir / "tensor.bin").string();
    const auto passthrough_file = (other_dir / "plain.txt").string();

    InMemoryMetaStore store;
    InMemoryChunkEngine chunks;
    AlignedBufferPool pool(4096);
    MetaEngine meta(store, "intercept-srv");
    FFS_EXPECT_OK(meta.Format({.fs_name = "intercept-fs"}));
    const Ino ffs_ino = meta.Create(kRootIno, "tensor.bin").value().ino;

    cache::BlockCache cache({.block_bytes = 32 * 1024, .l1_max_bytes = 2 * 1024 * 1024});
    FileDataEngine data(meta, chunks, pool, {}, &cache);

    auto ch = UsrbioChannel::Create(shm_path, 64, 2 * 1024 * 1024);
    FFS_EXPECT_OK(ch.status());
    UsrbioServer server(ch.value(), data);
    server.Start();

    const pid_t pid = ::fork();
    FFS_EXPECT_TRUE(pid >= 0);
    if (pid == 0) {
        ::setenv("LD_PRELOAD", g_intercept_so.c_str(), 1);
        ::setenv("FFS_INTERCEPT_PREFIX", prefix_dir.string().c_str(), 1);
        ::setenv("FFS_USRBIO_SHM", shm_path.c_str(), 1);
        ::setenv("FFS_INTERCEPT_OVERRIDE_INO", std::to_string(ffs_ino).c_str(), 1);
        ::execl(g_self_bin.c_str(), g_self_bin.c_str(), "--child", intercepted_file.c_str(),
                passthrough_file.c_str(), static_cast<char*>(nullptr));
        ::_exit(99);
    }

    int wstatus = 0;
    FFS_EXPECT_EQ(::waitpid(pid, &wstatus, 0), pid);
    FFS_EXPECT_TRUE(WIFEXITED(wstatus));
    FFS_EXPECT_EQ(WEXITSTATUS(wstatus), 0);

    // Server must have serviced write + pwrite + fsync + pread + read + close_writer (>= 6 ops).
    FFS_EXPECT_TRUE(server.CompletedOps() >= 6ULL);
    server.Stop();

    // Verify FFS backend itself holds the exact 16 KiB written by the LD_PRELOAD child!
    auto got = data.Read(ffs_ino, 0, 16384);
    FFS_EXPECT_OK(got.status());
    FFS_EXPECT_EQ(got.value().size(), 16384ULL);
    for (std::size_t i = 0; i < 16384; ++i) {
        const auto exp = static_cast<std::byte>((i * 13 + 7) & 0x7F);
        FFS_EXPECT_EQ(got.value().data()[i], exp);
    }

    // Verify passthrough file was written to local filesystem directly.
    FFS_EXPECT_EQ(std::filesystem::file_size(passthrough_file), 19ULL);

    std::error_code ec;
    std::filesystem::remove_all(tmp_root, ec);
#endif
}

}  // namespace

int main(int argc, char** argv) {
    if (argc >= 4 && std::string(argv[1]) == "--child") {
        return RunChildIo(argv[2], argv[3]);
    }
    g_self_bin = argv[0];
    if (argc >= 2) {
        g_intercept_so = argv[1];
    }
    return ffsys::test::RunAllTests();
}
