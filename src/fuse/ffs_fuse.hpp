#pragma once

#include "client/file_data_engine.hpp"
#include "common/status.hpp"
#include "common/types.hpp"
#include "meta/meta_engine.hpp"
#include "worker/maintenance_worker.hpp"

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace ffsys::fuse {

struct FuseMountOptions {
    std::string mountpoint;
    bool foreground = true;
    bool debug = false;
    bool allow_other = false;
    bool writeback_cache = true;
    bool pack_writes_in_open_chunk = true;
    std::uint32_t preallocate_chunks = 8;
    std::uint32_t refill_chunks = 8;
};

// Returns true when built on Linux with -DFFS_ENABLE_FUSE=ON (libfuse3 linked).
bool IsFuse3Linked() noexcept;

// Portable POSIX/FUSE3 Low-Level adapter managing open file handles (fh -> FileWriteSession)
// and mapping every FUSE low-level op onto MetaEngine + FileDataEngine.
// Directly unit-testable on macOS/Linux without requiring root or /dev/fuse, and binds to
// real libfuse3 (fuse_lowlevel_ops) when built with -DFFS_ENABLE_FUSE=ON on Linux.
class FuseFrontend {
public:
    FuseFrontend(meta::MetaEngine& meta,
                 data::FileDataEngine& data,
                 worker::MaintenanceWorker* maintenance = nullptr,
                 FuseMountOptions opts = {});
    ~FuseFrontend();

    FuseFrontend(const FuseFrontend&) = delete;
    FuseFrontend& operator=(const FuseFrontend&) = delete;

    // Metadata & namespace operations
    Result<InodeAttr> Lookup(Ino parent, std::string_view name);
    Result<InodeAttr> GetAttr(Ino ino);
    Result<InodeAttr> SetAttr(Ino ino, const meta::SetAttrRequest& req);
    Status Access(Ino ino, std::uint32_t uid, std::uint32_t gid, int mask);
    Status Fallocate(std::uint64_t fh, int mode, std::uint64_t offset, std::uint64_t length);
    Result<InodeAttr> Mkdir(Ino parent, std::string_view name, std::uint32_t mode);
    Result<std::pair<InodeAttr, std::uint64_t>> CreateAndOpen(Ino parent,
                                                              std::string_view name,
                                                              std::uint32_t mode,
                                                              int open_flags);
    Status Unlink(Ino parent, std::string_view name);
    Status Rmdir(Ino parent, std::string_view name);
    Result<InodeAttr> Symlink(Ino parent, std::string_view name, std::string_view target);
    Result<std::string> Readlink(Ino ino);
    Result<InodeAttr> Link(Ino target_ino, Ino new_parent, std::string_view new_name);
    Status Rename(Ino old_parent, std::string_view old_name,
                  Ino new_parent, std::string_view new_name);
    Result<std::vector<Dentry>> Readdir(Ino dir_ino);
    Result<meta::StatFsInfo> StatFs();

    // Extended attributes
    Status SetXattr(Ino ino, std::string_view name, std::string_view value, int flags = 0);
    Result<std::string> GetXattr(Ino ino, std::string_view name);
    Status RemoveXattr(Ino ino, std::string_view name);
    Result<std::vector<std::string>> ListXattr(Ino ino);

    // Open file handle lifecycle (binds each writable fh to an exclusive FileWriteSession)
    Result<std::uint64_t> Open(Ino ino, int open_flags);
    Result<std::size_t> Write(std::uint64_t fh, std::uint64_t offset, std::span<const std::byte> data);
    Result<std::string> Read(std::uint64_t fh, std::uint64_t offset, std::size_t length);
    Status Flush(std::uint64_t fh);
    Status Fsync(std::uint64_t fh);
    Status Release(std::uint64_t fh);

    // POSIX byte-range locks (fcntl F_GETLK/F_SETLK/F_SETLKW) & whole-file flock.
    Result<std::optional<PosixLock>> GetLock(Ino ino, const PosixLock& query);
    Status SetLock(Ino ino, const PosixLock& lock, bool unlock = false, bool sleep = false);
    Status Flock(std::uint64_t fh, int op);

    // Active Range-Cap Revoke handler: flushes open dirty writers for msg.ino,
    // invalidates local MetaCache, shrinks/releases the revoked byte range, and
    // optionally sends AckNotify back to FMeta.
    Status HandleCapRevoke(const meta::MetaEngine::CapRevokeMessage& msg,
                           std::string_view session_id,
                           std::optional<backend::LeaseGuard> lease = std::nullopt,
                           std::string_view notify_id = {});

    std::size_t OpenHandleCount() const;

    // Mounts mountpoint and runs the multithreaded FUSE3 low-level event loop (Linux only).
    Status RunMountLoop();

private:
    struct OpenHandle {
        std::uint64_t fh = 0;
        Ino ino = 0;
        int flags = 0;
        std::string session_id;
        std::mutex io_mu;
        std::unique_ptr<data::FileWriteSession> writer;
    };

    std::shared_ptr<OpenHandle> FindHandle(std::uint64_t fh);

    meta::MetaEngine& meta_;
    data::FileDataEngine& data_;
    worker::MaintenanceWorker* maintenance_ = nullptr;
    FuseMountOptions opts_;

    mutable std::mutex handles_mu_;
    std::atomic<std::uint64_t> next_fh_{1};
    std::unordered_map<std::uint64_t, std::shared_ptr<OpenHandle>> handles_;
};

}  // namespace ffsys::fuse
