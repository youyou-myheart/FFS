#include "usrbio/usrbio_ring.hpp"

#include <atomic>
#include <cerrno>
#include <cstdarg>
#include <cstdlib>
#include <cstring>
#include <dlfcn.h>
#include <fcntl.h>
#include <memory>
#include <mutex>
#include <string>
#include <sys/stat.h>
#include <unistd.h>
#include <unordered_map>

namespace {

using OpenFn = int (*)(const char*, int, ...);
using OpenatFn = int (*)(int, const char*, int, ...);
using ReadFn = ssize_t (*)(int, void*, size_t);
using PreadFn = ssize_t (*)(int, void*, size_t, off_t);
using WriteFn = ssize_t (*)(int, const void*, size_t);
using PwriteFn = ssize_t (*)(int, const void*, size_t, off_t);
using LseekFn = off_t (*)(int, off_t, int);
using FsyncFn = int (*)(int);
using CloseFn = int (*)(int);

// Re-entrancy guard: UsrbioChannel::Attach() internally calls ::open/::close,
// which must bypass our LD_PRELOAD hooks instead of re-entering std::call_once.
thread_local bool g_in_intercept = false;

struct ScopedReentrancyGuard {
    bool prev;
    ScopedReentrancyGuard() noexcept : prev(g_in_intercept) { g_in_intercept = true; }
    ~ScopedReentrancyGuard() noexcept { g_in_intercept = prev; }
};

struct InterceptedFd {
    ffsys::Ino ino = 0;
    std::uint64_t offset = 0;
    bool writable = false;
    bool dirty = false;
};

struct InterceptState {
    std::once_flag sym_once;
    std::once_flag attach_once;
    OpenFn real_open = nullptr;
    OpenatFn real_openat = nullptr;
    ReadFn real_read = nullptr;
    PreadFn real_pread = nullptr;
    WriteFn real_write = nullptr;
    PwriteFn real_pwrite = nullptr;
    LseekFn real_lseek = nullptr;
    FsyncFn real_fsync = nullptr;
    CloseFn real_close = nullptr;

    std::string prefix;
    bool enabled = false;
    std::mutex io_mu;
    std::unique_ptr<ffsys::usrbio::UsrbioChannel> channel;
    std::unique_ptr<ffsys::usrbio::UsrbioClient> client;
    std::atomic<std::uint64_t> next_req_id{1};

    std::mutex fd_mu;
    std::unordered_map<int, InterceptedFd> fds;

    void ResolveSymbols() {
        std::call_once(sym_once, [this]() {
            real_open = reinterpret_cast<OpenFn>(::dlsym(RTLD_NEXT, "open"));
            real_openat = reinterpret_cast<OpenatFn>(::dlsym(RTLD_NEXT, "openat"));
            real_read = reinterpret_cast<ReadFn>(::dlsym(RTLD_NEXT, "read"));
            real_pread = reinterpret_cast<PreadFn>(::dlsym(RTLD_NEXT, "pread"));
            real_write = reinterpret_cast<WriteFn>(::dlsym(RTLD_NEXT, "write"));
            real_pwrite = reinterpret_cast<PwriteFn>(::dlsym(RTLD_NEXT, "pwrite"));
            real_lseek = reinterpret_cast<LseekFn>(::dlsym(RTLD_NEXT, "lseek"));
            real_fsync = reinterpret_cast<FsyncFn>(::dlsym(RTLD_NEXT, "fsync"));
            real_close = reinterpret_cast<CloseFn>(::dlsym(RTLD_NEXT, "close"));
        });
    }

    void EnsureInit() {
        ResolveSymbols();
        std::call_once(attach_once, [this]() {
            ScopedReentrancyGuard guard;
            const char* pfx = std::getenv("FFS_INTERCEPT_PREFIX");
            const char* shm = std::getenv("FFS_USRBIO_SHM");
            if (pfx && *pfx && shm && *shm) {
                auto ch = ffsys::usrbio::UsrbioChannel::Attach(shm);
                if (ch.ok()) {
                    prefix = pfx;
                    channel = std::make_unique<ffsys::usrbio::UsrbioChannel>(std::move(ch.value()));
                    client = std::make_unique<ffsys::usrbio::UsrbioClient>(*channel);
                    enabled = true;
                }
            }
        });
    }

    bool MatchesPrefix(const char* path) const noexcept {
        if (!enabled || !path) return false;
        return std::strncmp(path, prefix.c_str(), prefix.size()) == 0;
    }

    void RegisterFdIfMatched(int fd, const char* pathname, int flags) {
        if (fd < 0 || !MatchesPrefix(pathname)) return;
        struct stat sbuf;
        if (::fstat(fd, &sbuf) == 0 && S_ISREG(sbuf.st_mode)) {
            const int acc = flags & O_ACCMODE;
            ffsys::Ino ino = static_cast<ffsys::Ino>(sbuf.st_ino);
            // Optional override for standalone tests without a FUSE mount.
            if (const char* override_ino = std::getenv("FFS_INTERCEPT_OVERRIDE_INO");
                override_ino && *override_ino) {
                const auto parsed = std::strtoull(override_ino, nullptr, 10);
                if (parsed != 0) ino = static_cast<ffsys::Ino>(parsed);
            }
            std::lock_guard<std::mutex> lock(fd_mu);
            fds[fd] = InterceptedFd{
                .ino = ino,
                .offset = (flags & O_APPEND) ? static_cast<std::uint64_t>(sbuf.st_size) : 0ULL,
                .writable = (acc == O_WRONLY || acc == O_RDWR),
                .dirty = false,
            };
        }
    }

    ssize_t UsrbioPread(ffsys::Ino ino, void* dst, size_t count, std::uint64_t off) {
        std::lock_guard<std::mutex> lock(io_mu);
        auto arena = client->DataBuffer();
        const size_t max_chunk = arena.size();
        size_t done = 0;
        while (done < count) {
            const size_t take = std::min(max_chunk, count - done);
            const std::uint64_t id = next_req_id.fetch_add(1, std::memory_order_relaxed);
            auto st = client->Submit(ffsys::usrbio::UsrbioSqe{
                .user_data = id,
                .op = ffsys::usrbio::UsrbioOp::kRead,
                .ino = ino,
                .file_offset = off + done,
                .length = take,
                .buf_offset = 0,
            });
            if (!st) {
                errno = EIO;
                return -1;
            }
            auto cqe = client->WaitOne(id);
            if (!cqe || cqe.value().status_code != 0) {
                errno = EIO;
                return -1;
            }
            const size_t got = static_cast<size_t>(cqe.value().bytes_transferred);
            if (got > 0) {
                std::memcpy(static_cast<char*>(dst) + done, arena.data(), got);
                done += got;
            }
            if (got < take) break;  // EOF
        }
        return static_cast<ssize_t>(done);
    }

    ssize_t UsrbioPwrite(ffsys::Ino ino, const void* src, size_t count, std::uint64_t off) {
        std::lock_guard<std::mutex> lock(io_mu);
        auto arena = client->DataBuffer();
        const size_t max_chunk = arena.size();
        size_t done = 0;
        while (done < count) {
            const size_t take = std::min(max_chunk, count - done);
            std::memcpy(arena.data(), static_cast<const char*>(src) + done, take);
            const std::uint64_t id = next_req_id.fetch_add(1, std::memory_order_relaxed);
            auto st = client->Submit(ffsys::usrbio::UsrbioSqe{
                .user_data = id,
                .op = ffsys::usrbio::UsrbioOp::kWrite,
                .ino = ino,
                .file_offset = off + done,
                .length = take,
                .buf_offset = 0,
            });
            if (!st) {
                errno = EIO;
                return -1;
            }
            auto cqe = client->WaitOne(id);
            if (!cqe || cqe.value().status_code != 0) {
                errno = EIO;
                return -1;
            }
            done += static_cast<size_t>(cqe.value().bytes_transferred);
        }
        return static_cast<ssize_t>(done);
    }
};

InterceptState& RawState() {
    static InterceptState instance;
    instance.ResolveSymbols();
    return instance;
}

InterceptState& State() {
    auto& st = RawState();
    st.EnsureInit();
    return st;
}

}  // namespace

extern "C" {

int open(const char* pathname, int flags, ...) {
    mode_t mode = 0;
    if ((flags & O_CREAT) != 0) {
        va_list ap;
        va_start(ap, flags);
        mode = static_cast<mode_t>(va_arg(ap, int));
        va_end(ap);
    }
    if (g_in_intercept) {
        auto& raw = RawState();
        return ((flags & O_CREAT) != 0) ? raw.real_open(pathname, flags, mode)
                                        : raw.real_open(pathname, flags);
    }
    auto& st = State();
    const int fd = ((flags & O_CREAT) != 0) ? st.real_open(pathname, flags, mode)
                                            : st.real_open(pathname, flags);
    st.RegisterFdIfMatched(fd, pathname, flags);
    return fd;
}

int openat(int dirfd, const char* pathname, int flags, ...) {
    mode_t mode = 0;
    if ((flags & O_CREAT) != 0) {
        va_list ap;
        va_start(ap, flags);
        mode = static_cast<mode_t>(va_arg(ap, int));
        va_end(ap);
    }
    if (g_in_intercept) {
        auto& raw = RawState();
        return ((flags & O_CREAT) != 0) ? raw.real_openat(dirfd, pathname, flags, mode)
                                        : raw.real_openat(dirfd, pathname, flags);
    }
    auto& st = State();
    const int fd = ((flags & O_CREAT) != 0) ? st.real_openat(dirfd, pathname, flags, mode)
                                            : st.real_openat(dirfd, pathname, flags);
    if (pathname && (dirfd == AT_FDCWD || pathname[0] == '/')) {
        st.RegisterFdIfMatched(fd, pathname, flags);
    }
    return fd;
}

#if defined(__linux__)
int open64(const char* pathname, int flags, ...) {
    mode_t mode = 0;
    if ((flags & O_CREAT) != 0) {
        va_list ap;
        va_start(ap, flags);
        mode = static_cast<mode_t>(va_arg(ap, int));
        va_end(ap);
    }
    return ((flags & O_CREAT) != 0) ? open(pathname, flags, mode) : open(pathname, flags);
}

int openat64(int dirfd, const char* pathname, int flags, ...) {
    mode_t mode = 0;
    if ((flags & O_CREAT) != 0) {
        va_list ap;
        va_start(ap, flags);
        mode = static_cast<mode_t>(va_arg(ap, int));
        va_end(ap);
    }
    return ((flags & O_CREAT) != 0) ? openat(dirfd, pathname, flags, mode)
                                    : openat(dirfd, pathname, flags);
}
#endif

ssize_t pread(int fd, void* buf, size_t count, off_t offset) {
    if (g_in_intercept) return RawState().real_pread(fd, buf, count, offset);
    auto& st = State();
    ffsys::Ino ino = 0;
    {
        std::lock_guard<std::mutex> lock(st.fd_mu);
        auto it = st.fds.find(fd);
        if (it != st.fds.end()) ino = it->second.ino;
    }
    if (ino != 0) {
        return st.UsrbioPread(ino, buf, count, static_cast<std::uint64_t>(offset));
    }
    return st.real_pread(fd, buf, count, offset);
}

#if defined(__linux__)
ssize_t pread64(int fd, void* buf, size_t count, off64_t offset) {
    return pread(fd, buf, count, static_cast<off_t>(offset));
}
#endif

ssize_t read(int fd, void* buf, size_t count) {
    if (g_in_intercept) return RawState().real_read(fd, buf, count);
    auto& st = State();
    ffsys::Ino ino = 0;
    std::uint64_t off = 0;
    {
        std::lock_guard<std::mutex> lock(st.fd_mu);
        auto it = st.fds.find(fd);
        if (it != st.fds.end()) {
            ino = it->second.ino;
            off = it->second.offset;
        }
    }
    if (ino != 0) {
        const ssize_t n = st.UsrbioPread(ino, buf, count, off);
        if (n > 0) {
            std::lock_guard<std::mutex> lock(st.fd_mu);
            if (auto it = st.fds.find(fd); it != st.fds.end()) {
                it->second.offset += static_cast<std::uint64_t>(n);
            }
        }
        return n;
    }
    return st.real_read(fd, buf, count);
}

ssize_t pwrite(int fd, const void* buf, size_t count, off_t offset) {
    if (g_in_intercept) return RawState().real_pwrite(fd, buf, count, offset);
    auto& st = State();
    ffsys::Ino ino = 0;
    bool writable = false;
    {
        std::lock_guard<std::mutex> lock(st.fd_mu);
        auto it = st.fds.find(fd);
        if (it != st.fds.end()) {
            ino = it->second.ino;
            writable = it->second.writable;
        }
    }
    if (ino != 0 && writable) {
        const ssize_t n = st.UsrbioPwrite(ino, buf, count, static_cast<std::uint64_t>(offset));
        if (n > 0) {
            std::lock_guard<std::mutex> lock(st.fd_mu);
            if (auto it = st.fds.find(fd); it != st.fds.end()) it->second.dirty = true;
        }
        return n;
    }
    return st.real_pwrite(fd, buf, count, offset);
}

#if defined(__linux__)
ssize_t pwrite64(int fd, const void* buf, size_t count, off64_t offset) {
    return pwrite(fd, buf, count, static_cast<off_t>(offset));
}
#endif

ssize_t write(int fd, const void* buf, size_t count) {
    if (g_in_intercept) return RawState().real_write(fd, buf, count);
    auto& st = State();
    ffsys::Ino ino = 0;
    std::uint64_t off = 0;
    bool writable = false;
    {
        std::lock_guard<std::mutex> lock(st.fd_mu);
        auto it = st.fds.find(fd);
        if (it != st.fds.end()) {
            ino = it->second.ino;
            off = it->second.offset;
            writable = it->second.writable;
        }
    }
    if (ino != 0 && writable) {
        const ssize_t n = st.UsrbioPwrite(ino, buf, count, off);
        if (n > 0) {
            std::lock_guard<std::mutex> lock(st.fd_mu);
            if (auto it = st.fds.find(fd); it != st.fds.end()) {
                it->second.offset += static_cast<std::uint64_t>(n);
                it->second.dirty = true;
            }
        }
        return n;
    }
    return st.real_write(fd, buf, count);
}

off_t lseek(int fd, off_t offset, int whence) {
    if (g_in_intercept) return RawState().real_lseek(fd, offset, whence);
    auto& st = State();
    bool tracked = false;
    {
        std::lock_guard<std::mutex> lock(st.fd_mu);
        auto it = st.fds.find(fd);
        if (it != st.fds.end()) {
            tracked = true;
            if (whence == SEEK_SET && offset >= 0) {
                it->second.offset = static_cast<std::uint64_t>(offset);
                return offset;
            }
            if (whence == SEEK_CUR) {
                const auto next = static_cast<std::int64_t>(it->second.offset) +
                                  static_cast<std::int64_t>(offset);
                if (next < 0) {
                    errno = EINVAL;
                    return -1;
                }
                it->second.offset = static_cast<std::uint64_t>(next);
                return static_cast<off_t>(next);
            }
        }
    }
    const off_t res = st.real_lseek(fd, offset, whence);
    if (tracked && res >= 0) {
        std::lock_guard<std::mutex> lock(st.fd_mu);
        if (auto it = st.fds.find(fd); it != st.fds.end()) {
            it->second.offset = static_cast<std::uint64_t>(res);
        }
    }
    return res;
}

int fsync(int fd) {
    if (g_in_intercept) return RawState().real_fsync(fd);
    auto& st = State();
    ffsys::Ino ino = 0;
    {
        std::lock_guard<std::mutex> lock(st.fd_mu);
        auto it = st.fds.find(fd);
        if (it != st.fds.end() && it->second.dirty) ino = it->second.ino;
    }
    if (ino != 0) {
        std::lock_guard<std::mutex> lock(st.io_mu);
        const std::uint64_t id = st.next_req_id.fetch_add(1, std::memory_order_relaxed);
        if (st.client->Submit(ffsys::usrbio::UsrbioSqe{
                                  .user_data = id,
                                  .op = ffsys::usrbio::UsrbioOp::kFsync,
                                  .ino = ino,
                              })
                .ok()) {
            (void)st.client->WaitOne(id);
        }
        return 0;
    }
    return st.real_fsync(fd);
}

int close(int fd) {
    if (g_in_intercept) return RawState().real_close(fd);
    auto& st = State();
    ffsys::Ino dirty_ino = 0;
    {
        std::lock_guard<std::mutex> lock(st.fd_mu);
        auto it = st.fds.find(fd);
        if (it != st.fds.end()) {
            if (it->second.dirty) dirty_ino = it->second.ino;
            st.fds.erase(it);
        }
    }
    if (dirty_ino != 0) {
        std::lock_guard<std::mutex> lock(st.io_mu);
        const std::uint64_t id = st.next_req_id.fetch_add(1, std::memory_order_relaxed);
        if (st.client->Submit(ffsys::usrbio::UsrbioSqe{
                                  .user_data = id,
                                  .op = ffsys::usrbio::UsrbioOp::kCloseWriter,
                                  .ino = dirty_ino,
                              })
                .ok()) {
            (void)st.client->WaitOne(id);
        }
    }
    return st.real_close(fd);
}

}  // extern "C"
