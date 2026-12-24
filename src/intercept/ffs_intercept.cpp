#include "usrbio/usrbio_ring.hpp"

#include <atomic>
#include <cerrno>
#include <cstdarg>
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
using ReadFn = ssize_t (*)(int, void*, size_t);
using PreadFn = ssize_t (*)(int, void*, size_t, off_t);
using WriteFn = ssize_t (*)(int, const void*, size_t);
using PwriteFn = ssize_t (*)(int, const void*, size_t, off_t);
using FsyncFn = int (*)(int);
using CloseFn = int (*)(int);

struct InterceptedFd {
    ffsys::Ino ino = 0;
    std::uint64_t offset = 0;
    bool writable = false;
    bool dirty = false;
};

struct InterceptState {
    std::once_flag init_once;
    OpenFn real_open = nullptr;
    ReadFn real_read = nullptr;
    PreadFn real_pread = nullptr;
    WriteFn real_write = nullptr;
    PwriteFn real_pwrite = nullptr;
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

    void EnsureInit() {
        std::call_once(init_once, [this]() {
            real_open = reinterpret_cast<OpenFn>(::dlsym(RTLD_NEXT, "open"));
            real_read = reinterpret_cast<ReadFn>(::dlsym(RTLD_NEXT, "read"));
            real_pread = reinterpret_cast<PreadFn>(::dlsym(RTLD_NEXT, "pread"));
            real_write = reinterpret_cast<WriteFn>(::dlsym(RTLD_NEXT, "write"));
            real_pwrite = reinterpret_cast<PwriteFn>(::dlsym(RTLD_NEXT, "pwrite"));
            real_fsync = reinterpret_cast<FsyncFn>(::dlsym(RTLD_NEXT, "fsync"));
            real_close = reinterpret_cast<CloseFn>(::dlsym(RTLD_NEXT, "close"));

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

InterceptState& State() {
    static InterceptState instance;
    instance.EnsureInit();
    return instance;
}

}  // namespace

extern "C" {

int open(const char* pathname, int flags, ...) {
    auto& st = State();
    mode_t mode = 0;
    if ((flags & O_CREAT) != 0) {
        va_list ap;
        va_start(ap, flags);
        mode = static_cast<mode_t>(va_arg(ap, int));
        va_end(ap);
    }
    const int fd = ((flags & O_CREAT) != 0) ? st.real_open(pathname, flags, mode)
                                            : st.real_open(pathname, flags);
    if (fd >= 0 && st.MatchesPrefix(pathname)) {
        struct stat sbuf;
        if (::fstat(fd, &sbuf) == 0 && S_ISREG(sbuf.st_mode)) {
            const int acc = flags & O_ACCMODE;
            std::lock_guard<std::mutex> lock(st.fd_mu);
            st.fds[fd] = InterceptedFd{
                .ino = static_cast<ffsys::Ino>(sbuf.st_ino),
                .offset = (flags & O_APPEND) ? static_cast<std::uint64_t>(sbuf.st_size) : 0ULL,
                .writable = (acc == O_WRONLY || acc == O_RDWR),
                .dirty = false,
            };
        }
    }
    return fd;
}

ssize_t pread(int fd, void* buf, size_t count, off_t offset) {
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

ssize_t read(int fd, void* buf, size_t count) {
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

ssize_t write(int fd, const void* buf, size_t count) {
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

int fsync(int fd) {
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
