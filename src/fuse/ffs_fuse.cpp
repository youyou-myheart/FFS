#include "fuse/ffs_fuse.hpp"
#include "common/encoding.hpp"
#include "common/metrics.hpp"

#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <sys/file.h>
#include <sys/stat.h>

#ifdef FFS_ENABLE_FUSE
#define FUSE_USE_VERSION 35
#include <fuse3/fuse_lowlevel.h>
#include <sys/statvfs.h>
#endif

namespace ffsys::fuse {

bool IsFuse3Linked() noexcept {
#ifdef FFS_ENABLE_FUSE
    return true;
#else
    return false;
#endif
}

namespace {

bool IsWritableFlags(int flags) noexcept {
    const int acc = flags & O_ACCMODE;
    return acc == O_WRONLY || acc == O_RDWR;
}

}  // namespace

FuseFrontend::FuseFrontend(meta::MetaEngine& meta,
                           data::FileDataEngine& data,
                           worker::MaintenanceWorker* maintenance,
                           FuseMountOptions opts)
    : meta_(meta), data_(data), maintenance_(maintenance), opts_(std::move(opts)) {}

FuseFrontend::~FuseFrontend() {
    std::vector<std::uint64_t> fhs;
    {
        std::lock_guard<std::mutex> lock(handles_mu_);
        fhs.reserve(handles_.size());
        for (const auto& [fh, _] : handles_) fhs.push_back(fh);
    }
    for (std::uint64_t fh : fhs) {
        (void)Release(fh);
    }
}

std::shared_ptr<FuseFrontend::OpenHandle> FuseFrontend::FindHandle(std::uint64_t fh) {
    std::lock_guard<std::mutex> lock(handles_mu_);
    auto it = handles_.find(fh);
    if (it == handles_.end()) return nullptr;
    return it->second;
}

std::size_t FuseFrontend::OpenHandleCount() const {
    std::lock_guard<std::mutex> lock(handles_mu_);
    return handles_.size();
}

Result<InodeAttr> FuseFrontend::Lookup(Ino parent, std::string_view name) {
    const auto t0 = std::chrono::steady_clock::now();
    auto& reg = metrics::MetricsRegistry::Global();
    reg.meta_lookup_ops.fetch_add(1, std::memory_order_relaxed);
    auto d = meta_.Lookup(parent, name);
    if (!d) return d.status();
    auto res = meta_.GetAttr(d.value().child_ino);
    const auto us = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - t0)
            .count());
    reg.lookup_latency.ObserveUs(us);
    return res;
}

Result<InodeAttr> FuseFrontend::GetAttr(Ino ino) {
    metrics::MetricsRegistry::Global().meta_getattr_ops.fetch_add(1, std::memory_order_relaxed);
    return meta_.GetAttr(ino);
}

Result<InodeAttr> FuseFrontend::SetAttr(Ino ino, const meta::SetAttrRequest& req) {
    return meta_.SetAttr(ino, req);
}

Status FuseFrontend::Access(Ino ino, std::uint32_t uid, std::uint32_t gid, int mask) {
    return meta_.CheckAccess(ino, uid, gid, mask);
}

Status FuseFrontend::Fallocate(std::uint64_t fh,
                               int mode,
                               std::uint64_t offset,
                               std::uint64_t length) {
    auto handle = FindHandle(fh);
    if (!handle) {
        return Status::Error(ErrorCode::kInvalidArgument, "invalid file handle");
    }
    {
        std::lock_guard<std::mutex> io_lock(handle->io_mu);
        if (!handle->writer) {
            return Status::Error(ErrorCode::kPermissionDenied, "file handle not opened for writing");
        }
        if (auto st = handle->writer->Flush(); !st) return st;
    }
    return meta_.Fallocate(handle->ino, mode, offset, length);
}

Result<InodeAttr> FuseFrontend::Mkdir(Ino parent, std::string_view name, std::uint32_t mode) {
    return meta_.Mkdir(parent, name, mode);
}

Result<std::pair<InodeAttr, std::uint64_t>> FuseFrontend::CreateAndOpen(Ino parent,
                                                                        std::string_view name,
                                                                        std::uint32_t mode,
                                                                        int open_flags) {
    auto attr = meta_.Create(parent, name, mode);
    if (!attr) return attr.status();
    // Clear O_ACCMODE bits before ORing O_RDWR (on Linux O_WRONLY=1 | O_RDWR=2 == 3!).
    const int rw_flags = (open_flags & ~O_ACCMODE) | O_RDWR;
    auto fh = Open(attr.value().ino, rw_flags);
    if (!fh) return fh.status();
    return std::make_pair(attr.value(), fh.value());
}

Status FuseFrontend::Unlink(Ino parent, std::string_view name) {
    return meta_.Unlink(parent, name);
}

Status FuseFrontend::Rmdir(Ino parent, std::string_view name) {
    return meta_.Rmdir(parent, name);
}

Result<InodeAttr> FuseFrontend::Symlink(Ino parent, std::string_view name, std::string_view target) {
    return meta_.Symlink(parent, name, target);
}

Result<std::string> FuseFrontend::Readlink(Ino ino) {
    return meta_.Readlink(ino);
}

Result<InodeAttr> FuseFrontend::Link(Ino target_ino, Ino new_parent, std::string_view new_name) {
    if (auto st = meta_.Link(target_ino, new_parent, new_name); !st) return st;
    return meta_.GetAttr(target_ino);
}

Status FuseFrontend::Rename(Ino old_parent, std::string_view old_name,
                            Ino new_parent, std::string_view new_name) {
    return meta_.Rename(old_parent, old_name, new_parent, new_name);
}

Result<std::vector<Dentry>> FuseFrontend::Readdir(Ino dir_ino) {
    return meta_.Readdir(dir_ino);
}

Result<meta::StatFsInfo> FuseFrontend::StatFs() {
    return meta_.StatFs();
}

Status FuseFrontend::SetXattr(Ino ino, std::string_view name, std::string_view value, int flags) {
    return meta_.SetXattr(ino, name, value, flags);
}

Result<std::string> FuseFrontend::GetXattr(Ino ino, std::string_view name) {
    return meta_.GetXattr(ino, name);
}

Status FuseFrontend::RemoveXattr(Ino ino, std::string_view name) {
    return meta_.RemoveXattr(ino, name);
}

Result<std::vector<std::string>> FuseFrontend::ListXattr(Ino ino) {
    return meta_.ListXattr(ino);
}

Result<std::uint64_t> FuseFrontend::Open(Ino ino, int open_flags) {
    const std::uint64_t fh = next_fh_.fetch_add(1, std::memory_order_relaxed);
    const std::string sid = "fuse-fh-" + std::to_string(fh);
    if (auto st = meta_.OpenFile(ino, sid); !st) {
        return st;
    }
    if ((open_flags & O_TRUNC) != 0 && IsWritableFlags(open_flags)) {
        if (auto st = meta_.Truncate(ino, 0); !st) {
            (void)meta_.CloseFile(ino, sid);
            return st;
        }
    }

    auto handle = std::make_shared<OpenHandle>();
    handle->fh = fh;
    handle->ino = ino;
    handle->flags = open_flags;
    handle->session_id = sid;
    if (IsWritableFlags(open_flags)) {
        data::WriteSessionOptions sopts;
        sopts.preallocate_chunks = opts_.preallocate_chunks;
        sopts.refill_chunks = opts_.refill_chunks;
        sopts.pack_writes_in_open_chunk = opts_.pack_writes_in_open_chunk;
        handle->writer = data_.OpenWriteSession(ino, sid, sopts);
    }

    {
        std::lock_guard<std::mutex> lock(handles_mu_);
        handles_[fh] = std::move(handle);
    }
    return fh;
}

Result<std::size_t> FuseFrontend::Write(std::uint64_t fh,
                                        std::uint64_t offset,
                                        std::span<const std::byte> data) {
    auto handle = FindHandle(fh);
    if (!handle) {
        return Status::Error(ErrorCode::kInvalidArgument, "invalid file handle");
    }
    std::lock_guard<std::mutex> io_lock(handle->io_mu);
    if (!handle->writer) {
        return Status::Error(ErrorCode::kPermissionDenied, "file handle not opened for writing");
    }
    std::uint64_t write_offset = offset;
    if ((handle->flags & O_APPEND) != 0) {
        auto attr = meta_.GetAttr(handle->ino);
        if (!attr) return attr.status();
        write_offset = attr.value().size;
    }
    const auto t0 = std::chrono::steady_clock::now();
    auto res = handle->writer->Write(write_offset, data);
    if (res.ok()) {
        auto& reg = metrics::MetricsRegistry::Global();
        reg.data_write_ops.fetch_add(1, std::memory_order_relaxed);
        reg.data_write_bytes.fetch_add(res.value(), std::memory_order_relaxed);
        reg.write_latency.ObserveUs(static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t0)
                .count()));
        if (maintenance_ != nullptr) {
            maintenance_->WatchInode(handle->ino);
        }
    }
    return res;
}

Result<std::string> FuseFrontend::Read(std::uint64_t fh,
                                       std::uint64_t offset,
                                       std::size_t length) {
    auto handle = FindHandle(fh);
    if (!handle) {
        return Status::Error(ErrorCode::kInvalidArgument, "invalid file handle");
    }
    {
        std::lock_guard<std::mutex> io_lock(handle->io_mu);
        if (handle->writer && handle->writer->HasPendingWrites()) {
            if (auto fl = handle->writer->Flush(); !fl) return fl;
        }
    }
    const auto t0 = std::chrono::steady_clock::now();
    auto res = data_.ReadString(handle->ino, offset, length);
    if (res.ok()) {
        auto& reg = metrics::MetricsRegistry::Global();
        reg.data_read_ops.fetch_add(1, std::memory_order_relaxed);
        reg.data_read_bytes.fetch_add(res.value().size(), std::memory_order_relaxed);
        reg.read_latency.ObserveUs(static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t0)
                .count()));
    }
    return res;
}

Status FuseFrontend::Flush(std::uint64_t fh) {
    auto handle = FindHandle(fh);
    if (!handle) return Status::Ok();
    std::lock_guard<std::mutex> io_lock(handle->io_mu);
    if (handle->writer) {
        return handle->writer->Flush();
    }
    return Status::Ok();
}

Status FuseFrontend::Fsync(std::uint64_t fh) {
    return Flush(fh);
}

Status FuseFrontend::Release(std::uint64_t fh) {
    std::shared_ptr<OpenHandle> handle;
    {
        std::lock_guard<std::mutex> lock(handles_mu_);
        auto it = handles_.find(fh);
        if (it == handles_.end()) return Status::Ok();
        handle = std::move(it->second);
        handles_.erase(it);
    }
    Status close_writer = Status::Ok();
    {
        std::lock_guard<std::mutex> io_lock(handle->io_mu);
        if (handle->writer) {
            close_writer = handle->writer->Close();
            handle->writer.reset();
        }
    }
    Status close_meta = meta_.CloseFile(handle->ino, handle->session_id);
    (void)meta_.ReleaseOwnerLocks(handle->ino, handle->session_id);
    if (!close_writer) return close_writer;
    return close_meta;
}

Result<std::optional<PosixLock>> FuseFrontend::GetLock(Ino ino, const PosixLock& query) {
    return meta_.GetPosixLock(ino, query);
}

Status FuseFrontend::SetLock(Ino ino, const PosixLock& lock, bool unlock, bool sleep) {
    if (sleep && !unlock) {
        return meta_.SetPosixLockBlocking(ino, lock);
    }
    return meta_.SetPosixLock(ino, lock, unlock);
}

Status FuseFrontend::Flock(std::uint64_t fh, int op) {
    auto handle = FindHandle(fh);
    if (!handle) {
        return Status::Error(ErrorCode::kInvalidArgument, "invalid file handle for flock");
    }
    const int base_op = op & ~LOCK_NB;
    PosixLock lk;
    lk.owner_id = handle->session_id;
    lk.session_id = handle->session_id;
    lk.start = 0;
    lk.end = UINT64_MAX;
    if (base_op == LOCK_UN) {
        return meta_.SetPosixLock(handle->ino, lk, true);
    }
    if (base_op == LOCK_SH) {
        lk.type = PosixLockType::kRead;
        return meta_.SetPosixLock(handle->ino, lk, false);
    }
    if (base_op == LOCK_EX) {
        lk.type = PosixLockType::kWrite;
        return meta_.SetPosixLock(handle->ino, lk, false);
    }
    return Status::Error(ErrorCode::kInvalidArgument, "unsupported flock operation");
}

Status FuseFrontend::HandleCapRevoke(const meta::MetaEngine::CapRevokeMessage& msg,
                                     std::string_view session_id,
                                     std::optional<backend::LeaseGuard> lease,
                                     std::string_view notify_id) {
    if (msg.ino == 0 || session_id.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "invalid cap revoke message");
    }

    // 1. Collect all open handles for this inode and flush dirty writers when write/attr caps are revoked.
    if ((msg.revoke_mask & (kCapDataWrite | kCapStatWrite)) != 0) {
        std::vector<std::shared_ptr<OpenHandle>> matching;
        {
            std::lock_guard<std::mutex> lock(handles_mu_);
            for (const auto& [fh, h] : handles_) {
                (void)fh;
                if (h && h->ino == msg.ino) {
                    matching.push_back(h);
                }
            }
        }
        for (const auto& h : matching) {
            std::lock_guard<std::mutex> io_lock(h->io_mu);
            if (h->writer) {
                auto fl = h->writer->Flush();
                if (!fl.ok()) return fl;
            }
        }
    }

    // 2. Drop stale client-side metadata cache for this inode.
    meta_.InvalidateInodeMetaCache(msg.ino);

    // 3. Shrink/Split or release the revoked byte range from FMeta.
    auto rel = meta_.ReleaseCaps(msg.ino, session_id, msg.revoke_mask, msg.range_start, msg.range_end);
    if (!rel.ok()) return rel;

    // 4. Acknowledge the FMeta notification if notify_id + lease were provided.
    if (lease.has_value() && !notify_id.empty()) {
        backend::AckNotifyRequest ack;
        ack.route_key = RouteKeys::InoGroup(msg.ino);
        ack.notify_id = std::string(notify_id);
        ack.lease = *lease;
        ack.result = "ok";
        auto ack_st = meta_.Store().AckNotify(ack);
        if (!ack_st.ok() && ack_st.status().code() != ErrorCode::kNotSupported) {
            return ack_st.status();
        }
    }
    return Status::Ok();
}

#ifdef FFS_ENABLE_FUSE

namespace {

int StatusToErrno(const Status& st) noexcept {
    if (!st.ok() && st.code() != ErrorCode::kNotFound) {
        std::cerr << "[ffs-fuse] error code=" << static_cast<int>(st.code())
                  << " msg=" << st.message() << "\n";
    }
    switch (st.code()) {
        case ErrorCode::kOk:
            return 0;
        case ErrorCode::kNotFound:
            return ENOENT;
        case ErrorCode::kAlreadyExists:
            return EEXIST;
        case ErrorCode::kNotEmpty:
            return ENOTEMPTY;
        case ErrorCode::kIsDirectory:
            return EISDIR;
        case ErrorCode::kNotDirectory:
            return ENOTDIR;
        case ErrorCode::kInvalidArgument:
            return EINVAL;
        case ErrorCode::kPermissionDenied:
            return EACCES;
        case ErrorCode::kNoSpace:
            return ENOSPC;
        case ErrorCode::kBusy:
            return EBUSY;
        case ErrorCode::kNotSupported:
            return ENOTSUP;
        case ErrorCode::kConflict:
        case ErrorCode::kUnavailable:
            return EAGAIN;
        default:
            return EIO;
    }
}

void FillStat(const InodeAttr& attr, struct stat& st) {
    std::memset(&st, 0, sizeof(st));
    st.st_ino = attr.ino;
    st.st_nlink = attr.nlink;
    st.st_uid = attr.uid;
    st.st_gid = attr.gid;
    st.st_size = static_cast<off_t>(attr.size);
    st.st_blksize = 65536;
    st.st_blocks = static_cast<blkcnt_t>((attr.size + 511) / 512);
    mode_t type_bits = S_IFREG;
    switch (attr.type) {
        case FileType::kDirectory:
            type_bits = S_IFDIR;
            break;
        case FileType::kSymlink:
            type_bits = S_IFLNK;
            break;
        case FileType::kFifo:
            type_bits = S_IFIFO;
            break;
        case FileType::kSocket:
            type_bits = S_IFSOCK;
            break;
        case FileType::kCharDev:
            type_bits = S_IFCHR;
            break;
        case FileType::kBlockDev:
            type_bits = S_IFBLK;
            break;
        default:
            type_bits = S_IFREG;
            break;
    }
    st.st_mode = type_bits | (attr.mode & 07777U);
    st.st_atim.tv_sec = static_cast<time_t>(attr.atime_ns / 1000000000ULL);
    st.st_atim.tv_nsec = static_cast<long>(attr.atime_ns % 1000000000ULL);
    st.st_mtim.tv_sec = static_cast<time_t>(attr.mtime_ns / 1000000000ULL);
    st.st_mtim.tv_nsec = static_cast<long>(attr.mtime_ns % 1000000000ULL);
    st.st_ctim.tv_sec = static_cast<time_t>(attr.ctime_ns / 1000000000ULL);
    st.st_ctim.tv_nsec = static_cast<long>(attr.ctime_ns % 1000000000ULL);
}

void FillEntryParam(const InodeAttr& attr, struct fuse_entry_param& e) {
    std::memset(&e, 0, sizeof(e));
    e.ino = attr.ino;
    e.generation = attr.generation;
    e.attr_timeout = 1.0;
    e.entry_timeout = 1.0;
    FillStat(attr, e.attr);
}

FuseFrontend* Self(fuse_req_t req) {
    return static_cast<FuseFrontend*>(fuse_req_userdata(req));
}

void LlInit(void* userdata, struct fuse_conn_info* conn) {
    (void)userdata;
    if (conn->capable & FUSE_CAP_WRITEBACK_CACHE) {
        conn->want |= FUSE_CAP_WRITEBACK_CACHE;
    }
    if (conn->capable & FUSE_CAP_ASYNC_READ) {
        conn->want |= FUSE_CAP_ASYNC_READ;
    }
#ifdef FUSE_CAP_PARALLEL_DIROPS
    if (conn->capable & FUSE_CAP_PARALLEL_DIROPS) {
        conn->want |= FUSE_CAP_PARALLEL_DIROPS;
    }
#endif
    // HPC throughput tuning: widen kernel readahead and async background queue depth.
    if (conn->max_readahead < 4U * 1024U * 1024U) {
        conn->max_readahead = 4U * 1024U * 1024U;
    }
    if (conn->max_background < 64) {
        conn->max_background = 64;
    }
    if (conn->congestion_threshold < 48) {
        conn->congestion_threshold = 48;
    }
}

void LlLookup(fuse_req_t req, fuse_ino_t parent, const char* name) {
    auto res = Self(req)->Lookup(parent, name);
    if (!res) {
        fuse_reply_err(req, StatusToErrno(res.status()));
        return;
    }
    struct fuse_entry_param e;
    FillEntryParam(res.value(), e);
    fuse_reply_entry(req, &e);
}

void LlGetAttr(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info* /*fi*/) {
    auto res = Self(req)->GetAttr(ino);
    if (!res) {
        fuse_reply_err(req, StatusToErrno(res.status()));
        return;
    }
    struct stat st;
    FillStat(res.value(), st);
    fuse_reply_attr(req, &st, 1.0);
}

void LlSetAttr(fuse_req_t req, fuse_ino_t ino, struct stat* attr, int to_set,
               struct fuse_file_info* /*fi*/) {
    meta::SetAttrRequest sreq;
    if (to_set & FUSE_SET_ATTR_MODE) {
        sreq.mask |= meta::kSetAttrMode;
        sreq.mode = attr->st_mode & 07777U;
    }
    if (to_set & FUSE_SET_ATTR_UID) {
        sreq.mask |= meta::kSetAttrUid;
        sreq.uid = attr->st_uid;
    }
    if (to_set & FUSE_SET_ATTR_GID) {
        sreq.mask |= meta::kSetAttrGid;
        sreq.gid = attr->st_gid;
    }
    if (to_set & FUSE_SET_ATTR_SIZE) {
        sreq.mask |= meta::kSetAttrSize;
        sreq.size = static_cast<std::uint64_t>(attr->st_size);
    }
    if (to_set & FUSE_SET_ATTR_ATIME) {
        sreq.mask |= meta::kSetAttrAtime;
        sreq.atime_ns = static_cast<std::uint64_t>(attr->st_atim.tv_sec) * 1000000000ULL +
                        static_cast<std::uint64_t>(attr->st_atim.tv_nsec);
    }
    if (to_set & FUSE_SET_ATTR_MTIME) {
        sreq.mask |= meta::kSetAttrMtime;
        sreq.mtime_ns = static_cast<std::uint64_t>(attr->st_mtim.tv_sec) * 1000000000ULL +
                        static_cast<std::uint64_t>(attr->st_mtim.tv_nsec);
    }
    auto res = Self(req)->SetAttr(ino, sreq);
    if (!res) {
        fuse_reply_err(req, StatusToErrno(res.status()));
        return;
    }
    struct stat st;
    FillStat(res.value(), st);
    fuse_reply_attr(req, &st, 1.0);
}

void StampCallerOwner(fuse_req_t req, InodeAttr& attr) {
    const struct fuse_ctx* ctx = fuse_req_ctx(req);
    if (!ctx || (ctx->uid == 0 && ctx->gid == 0)) return;
    meta::SetAttrRequest own;
    own.mask = meta::kSetAttrUid | meta::kSetAttrGid;
    own.uid = static_cast<std::uint32_t>(ctx->uid);
    own.gid = static_cast<std::uint32_t>(ctx->gid);
    if (auto updated = Self(req)->SetAttr(attr.ino, own); updated.ok()) {
        attr = updated.value();
    }
}

void LlMkdir(fuse_req_t req, fuse_ino_t parent, const char* name, mode_t mode) {
    auto res = Self(req)->Mkdir(parent, name, mode & 07777U);
    if (!res) {
        fuse_reply_err(req, StatusToErrno(res.status()));
        return;
    }
    InodeAttr attr = res.value();
    StampCallerOwner(req, attr);
    struct fuse_entry_param e;
    FillEntryParam(attr, e);
    fuse_reply_entry(req, &e);
}

void LlCreate(fuse_req_t req, fuse_ino_t parent, const char* name, mode_t mode,
              struct fuse_file_info* fi) {
    auto res = Self(req)->CreateAndOpen(parent, name, mode & 07777U, fi->flags);
    if (!res) {
        fuse_reply_err(req, StatusToErrno(res.status()));
        return;
    }
    InodeAttr attr = res.value().first;
    StampCallerOwner(req, attr);
    struct fuse_entry_param e;
    FillEntryParam(attr, e);
    fi->fh = res.value().second;
    fuse_reply_create(req, &e, fi);
}

void LlUnlink(fuse_req_t req, fuse_ino_t parent, const char* name) {
    fuse_reply_err(req, StatusToErrno(Self(req)->Unlink(parent, name)));
}

void LlRmdir(fuse_req_t req, fuse_ino_t parent, const char* name) {
    fuse_reply_err(req, StatusToErrno(Self(req)->Rmdir(parent, name)));
}

void LlSymlink(fuse_req_t req, const char* link, fuse_ino_t parent, const char* name) {
    auto res = Self(req)->Symlink(parent, name, link);
    if (!res) {
        fuse_reply_err(req, StatusToErrno(res.status()));
        return;
    }
    struct fuse_entry_param e;
    FillEntryParam(res.value(), e);
    fuse_reply_entry(req, &e);
}

void LlReadlink(fuse_req_t req, fuse_ino_t ino) {
    auto res = Self(req)->Readlink(ino);
    if (!res) {
        fuse_reply_err(req, StatusToErrno(res.status()));
        return;
    }
    fuse_reply_readlink(req, res.value().c_str());
}

void LlLink(fuse_req_t req, fuse_ino_t ino, fuse_ino_t newparent, const char* newname) {
    auto res = Self(req)->Link(ino, newparent, newname);
    if (!res) {
        fuse_reply_err(req, StatusToErrno(res.status()));
        return;
    }
    struct fuse_entry_param e;
    FillEntryParam(res.value(), e);
    fuse_reply_entry(req, &e);
}

void LlRename(fuse_req_t req, fuse_ino_t parent, const char* name,
              fuse_ino_t newparent, const char* newname, unsigned int flags) {
    if (flags != 0) {
        fuse_reply_err(req, EINVAL);
        return;
    }
    fuse_reply_err(req, StatusToErrno(Self(req)->Rename(parent, name, newparent, newname)));
}

void LlOpen(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info* fi) {
    auto res = Self(req)->Open(ino, fi->flags);
    if (!res) {
        fuse_reply_err(req, StatusToErrno(res.status()));
        return;
    }
    fi->fh = res.value();
    fuse_reply_open(req, fi);
}

void LlRead(fuse_req_t req, fuse_ino_t /*ino*/, size_t size, off_t off,
            struct fuse_file_info* fi) {
    auto res = Self(req)->Read(fi->fh, static_cast<std::uint64_t>(off), size);
    if (!res) {
        fuse_reply_err(req, StatusToErrno(res.status()));
        return;
    }
    fuse_reply_buf(req, res.value().data(), res.value().size());
}

void LlWrite(fuse_req_t req, fuse_ino_t /*ino*/, const char* buf, size_t size, off_t off,
             struct fuse_file_info* fi) {
    auto res = Self(req)->Write(
        fi->fh, static_cast<std::uint64_t>(off),
        std::span<const std::byte>(reinterpret_cast<const std::byte*>(buf), size));
    if (!res) {
        fuse_reply_err(req, StatusToErrno(res.status()));
        return;
    }
    fuse_reply_write(req, res.value());
}

void LlFlush(fuse_req_t req, fuse_ino_t /*ino*/, struct fuse_file_info* fi) {
    fuse_reply_err(req, StatusToErrno(Self(req)->Flush(fi->fh)));
}

void LlFsync(fuse_req_t req, fuse_ino_t /*ino*/, int /*datasync*/, struct fuse_file_info* fi) {
    fuse_reply_err(req, StatusToErrno(Self(req)->Fsync(fi->fh)));
}

void LlRelease(fuse_req_t req, fuse_ino_t /*ino*/, struct fuse_file_info* fi) {
    fuse_reply_err(req, StatusToErrno(Self(req)->Release(fi->fh)));
}

void LlReaddir(fuse_req_t req, fuse_ino_t ino, size_t size, off_t off,
               struct fuse_file_info* /*fi*/) {
    auto res = Self(req)->Readdir(ino);
    if (!res) {
        fuse_reply_err(req, StatusToErrno(res.status()));
        return;
    }
    std::string out;
    out.reserve(size);
    const auto& entries = res.value();
    for (std::size_t idx = static_cast<std::size_t>(off); idx < entries.size(); ++idx) {
        struct stat st;
        std::memset(&st, 0, sizeof(st));
        st.st_ino = entries[idx].child_ino;
        st.st_mode = (entries[idx].type == FileType::kDirectory) ? S_IFDIR : S_IFREG;
        const std::size_t need = fuse_add_direntry(req, nullptr, 0, entries[idx].name.c_str(), &st,
                                                   static_cast<off_t>(idx + 1));
        if (out.size() + need > size) break;
        const std::size_t old_len = out.size();
        out.resize(old_len + need);
        fuse_add_direntry(req, out.data() + old_len, need, entries[idx].name.c_str(), &st,
                          static_cast<off_t>(idx + 1));
    }
    fuse_reply_buf(req, out.data(), out.size());
}

void LlStatFs(fuse_req_t req, fuse_ino_t /*ino*/) {
    auto res = Self(req)->StatFs();
    if (!res) {
        fuse_reply_err(req, StatusToErrno(res.status()));
        return;
    }
    struct statvfs st;
    std::memset(&st, 0, sizeof(st));
    st.f_bsize = res.value().block_size;
    st.f_frsize = res.value().block_size;
    st.f_blocks = res.value().total_bytes / res.value().block_size;
    st.f_bfree = res.value().free_bytes / res.value().block_size;
    st.f_bavail = st.f_bfree;
    st.f_files = res.value().total_inodes;
    st.f_ffree = res.value().free_inodes;
    st.f_favail = st.f_ffree;
    st.f_namemax = res.value().max_name_len;
    fuse_reply_statfs(req, &st);
}

void LlSetXattr(fuse_req_t req, fuse_ino_t ino, const char* name, const char* value,
                size_t size, int flags) {
    fuse_reply_err(req, StatusToErrno(Self(req)->SetXattr(ino, name, std::string_view(value, size), flags)));
}

void LlGetXattr(fuse_req_t req, fuse_ino_t ino, const char* name, size_t size) {
    auto res = Self(req)->GetXattr(ino, name);
    if (!res) {
        fuse_reply_err(req, res.status().code() == ErrorCode::kNotFound ? ENODATA : StatusToErrno(res.status()));
        return;
    }
    if (size == 0) {
        fuse_reply_xattr(req, res.value().size());
        return;
    }
    if (size < res.value().size()) {
        fuse_reply_err(req, ERANGE);
        return;
    }
    fuse_reply_buf(req, res.value().data(), res.value().size());
}

void LlListXattr(fuse_req_t req, fuse_ino_t ino, size_t size) {
    auto res = Self(req)->ListXattr(ino);
    if (!res) {
        fuse_reply_err(req, StatusToErrno(res.status()));
        return;
    }
    std::string packed;
    for (const auto& n : res.value()) {
        packed.append(n);
        packed.push_back('\0');
    }
    if (size == 0) {
        fuse_reply_xattr(req, packed.size());
        return;
    }
    if (size < packed.size()) {
        fuse_reply_err(req, ERANGE);
        return;
    }
    fuse_reply_buf(req, packed.data(), packed.size());
}

void LlRemoveXattr(fuse_req_t req, fuse_ino_t ino, const char* name) {
    auto st = Self(req)->RemoveXattr(ino, name);
    fuse_reply_err(req, st.code() == ErrorCode::kNotFound ? ENODATA : StatusToErrno(st));
}

PosixLock FromFlock(const struct flock* lock, std::uint64_t lock_owner) {
    PosixLock out;
    out.owner_id = "lock-owner-" + std::to_string(lock_owner);
    out.pid = static_cast<std::uint64_t>(lock->l_pid);
    out.type = (lock->l_type == F_WRLCK) ? PosixLockType::kWrite : PosixLockType::kRead;
    out.start = lock->l_start > 0 ? static_cast<std::uint64_t>(lock->l_start) : 0ULL;
    if (lock->l_len == 0) {
        out.end = UINT64_MAX;
    } else {
        out.end = out.start + static_cast<std::uint64_t>(lock->l_len) - 1ULL;
    }
    return out;
}

void LlGetLk(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info* fi, struct flock* lock) {
    PosixLock q = FromFlock(lock, fi->lock_owner);
    auto res = Self(req)->GetLock(ino, q);
    if (!res) {
        fuse_reply_err(req, StatusToErrno(res.status()));
        return;
    }
    struct flock reply = *lock;
    if (!res.value().has_value()) {
        reply.l_type = F_UNLCK;
    } else {
        const auto& c = *res.value();
        reply.l_type = (c.type == PosixLockType::kWrite) ? F_WRLCK : F_RDLCK;
        reply.l_whence = SEEK_SET;
        reply.l_start = static_cast<off_t>(c.start);
        reply.l_len = (c.end == UINT64_MAX) ? 0 : static_cast<off_t>(c.end - c.start + 1);
        reply.l_pid = static_cast<pid_t>(c.pid);
    }
    fuse_reply_lock(req, &reply);
}

void LlSetLk(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info* fi, struct flock* lock,
             int sleep) {
    const bool unlock = (lock->l_type == F_UNLCK);
    PosixLock lk = FromFlock(lock, fi->lock_owner);
    auto st = Self(req)->SetLock(ino, lk, unlock, sleep != 0);
    fuse_reply_err(req, StatusToErrno(st));
}

void LlFlock(fuse_req_t req, fuse_ino_t /*ino*/, struct fuse_file_info* fi, int op) {
    fuse_reply_err(req, StatusToErrno(Self(req)->Flock(fi->fh, op)));
}

void LlAccess(fuse_req_t req, fuse_ino_t ino, int mask) {
    const struct fuse_ctx* ctx = fuse_req_ctx(req);
    const std::uint32_t uid = ctx ? static_cast<std::uint32_t>(ctx->uid) : 0U;
    const std::uint32_t gid = ctx ? static_cast<std::uint32_t>(ctx->gid) : 0U;
    fuse_reply_err(req, StatusToErrno(Self(req)->Access(ino, uid, gid, mask)));
}

void LlFallocate(fuse_req_t req, fuse_ino_t /*ino*/, int mode, off_t offset, off_t length,
                 struct fuse_file_info* fi) {
    if (offset < 0 || length < 0) {
        fuse_reply_err(req, EINVAL);
        return;
    }
    auto st = Self(req)->Fallocate(fi->fh, mode, static_cast<std::uint64_t>(offset),
                                   static_cast<std::uint64_t>(length));
    fuse_reply_err(req, StatusToErrno(st));
}

}  // namespace

Status FuseFrontend::RunMountLoop() {
    if (opts_.mountpoint.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "mountpoint required");
    }

    std::vector<std::string> arg_storage = {"ffs-mount"};
    if (opts_.debug) arg_storage.push_back("-d");
    if (opts_.allow_other) {
        arg_storage.push_back("-o");
        arg_storage.push_back("allow_other");
    }
    std::vector<char*> argv;
    argv.reserve(arg_storage.size());
    for (auto& s : arg_storage) argv.push_back(s.data());
    struct fuse_args args = FUSE_ARGS_INIT(static_cast<int>(argv.size()), argv.data());

    struct fuse_lowlevel_ops ops;
    std::memset(&ops, 0, sizeof(ops));
    ops.init = LlInit;
    ops.lookup = LlLookup;
    ops.getattr = LlGetAttr;
    ops.setattr = LlSetAttr;
    ops.mkdir = LlMkdir;
    ops.create = LlCreate;
    ops.unlink = LlUnlink;
    ops.rmdir = LlRmdir;
    ops.symlink = LlSymlink;
    ops.readlink = LlReadlink;
    ops.link = LlLink;
    ops.rename = LlRename;
    ops.open = LlOpen;
    ops.read = LlRead;
    ops.write = LlWrite;
    ops.flush = LlFlush;
    ops.fsync = LlFsync;
    ops.release = LlRelease;
    ops.readdir = LlReaddir;
    ops.statfs = LlStatFs;
    ops.setxattr = LlSetXattr;
    ops.getxattr = LlGetXattr;
    ops.listxattr = LlListXattr;
    ops.removexattr = LlRemoveXattr;
    ops.getlk = LlGetLk;
    ops.setlk = LlSetLk;
    ops.flock = LlFlock;
    ops.access = LlAccess;
    ops.fallocate = LlFallocate;

    struct fuse_session* se = fuse_session_new(&args, &ops, sizeof(ops), this);
    if (!se) {
        fuse_opt_free_args(&args);
        return Status::Error(ErrorCode::kIoError, "fuse_session_new failed");
    }
    if (fuse_set_signal_handlers(se) != 0) {
        fuse_session_destroy(se);
        fuse_opt_free_args(&args);
        return Status::Error(ErrorCode::kIoError, "fuse_set_signal_handlers failed");
    }
    if (fuse_session_mount(se, opts_.mountpoint.c_str()) != 0) {
        fuse_remove_signal_handlers(se);
        fuse_session_destroy(se);
        fuse_opt_free_args(&args);
        return Status::Error(ErrorCode::kIoError, "fuse_session_mount failed");
    }

    if (maintenance_ != nullptr) {
        maintenance_->Start();
    }
    struct fuse_loop_config cfg;
    std::memset(&cfg, 0, sizeof(cfg));
    cfg.clone_fd = 0;
    cfg.max_idle_threads = 16;
    const int rc = fuse_session_loop_mt(se, &cfg);
    if (maintenance_ != nullptr) {
        maintenance_->Stop();
    }

    fuse_session_unmount(se);
    fuse_remove_signal_handlers(se);
    fuse_session_destroy(se);
    fuse_opt_free_args(&args);
    if (rc != 0) {
        return Status::Error(ErrorCode::kIoError, "fuse_session_loop_mt exited with error");
    }
    return Status::Ok();
}

#else

Status FuseFrontend::RunMountLoop() {
    return Status::Error(
        ErrorCode::kNotSupported,
        "FUSE3 kernel mount is not linked in this build; build on Linux with -DFFS_ENABLE_FUSE=ON and libfuse3-dev");
}

#endif

}  // namespace ffsys::fuse
