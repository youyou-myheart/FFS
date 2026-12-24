#include "usrbio/usrbio_ring.hpp"

#include "common/ffs_async.hpp"

#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace ffsys::usrbio {

namespace {

std::size_t AlignUp(std::size_t v, std::size_t align) noexcept {
    return (v + align - 1) & ~(align - 1);
}

bool IsPowerOfTwo(std::uint32_t v) noexcept {
    return v != 0 && (v & (v - 1)) == 0;
}

}  // namespace

UsrbioChannel::~UsrbioChannel() {
    Close();
}

UsrbioChannel::UsrbioChannel(UsrbioChannel&& other) noexcept
    : backing_path_(std::move(other.backing_path_)),
      fd_(other.fd_),
      map_base_(other.map_base_),
      map_size_(other.map_size_),
      ring_capacity_(other.ring_capacity_),
      data_bytes_(other.data_bytes_) {
    other.fd_ = -1;
    other.map_base_ = nullptr;
    other.map_size_ = 0;
    other.ring_capacity_ = 0;
    other.data_bytes_ = 0;
}

UsrbioChannel& UsrbioChannel::operator=(UsrbioChannel&& other) noexcept {
    if (this != &other) {
        Close();
        backing_path_ = std::move(other.backing_path_);
        fd_ = other.fd_;
        map_base_ = other.map_base_;
        map_size_ = other.map_size_;
        ring_capacity_ = other.ring_capacity_;
        data_bytes_ = other.data_bytes_;
        other.fd_ = -1;
        other.map_base_ = nullptr;
        other.map_size_ = 0;
        other.ring_capacity_ = 0;
        other.data_bytes_ = 0;
    }
    return *this;
}

void UsrbioChannel::Close() {
    if (map_base_ != nullptr && map_base_ != MAP_FAILED) {
        ::munmap(map_base_, map_size_);
    }
    map_base_ = nullptr;
    map_size_ = 0;
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
}

Result<UsrbioChannel> UsrbioChannel::Create(const std::string& backing_path,
                                            std::uint32_t ring_capacity,
                                            std::size_t data_bytes) {
    if (backing_path.empty() || !IsPowerOfTwo(ring_capacity) || data_bytes == 0) {
        return Status::Error(ErrorCode::kInvalidArgument,
                             "USRBIO requires non-empty path, power-of-2 ring_capacity, and data_bytes > 0");
    }
    const std::size_t hdr_bytes = AlignUp(sizeof(UsrbioRingHeader), 4096);
    const std::size_t sq_bytes = AlignUp(sizeof(UsrbioSqe) * ring_capacity, 4096);
    const std::size_t cq_bytes = AlignUp(sizeof(UsrbioCqe) * ring_capacity, 4096);
    const std::size_t total_size = hdr_bytes + sq_bytes + cq_bytes + AlignUp(data_bytes, 4096);

    const int fd = ::open(backing_path.c_str(), O_CREAT | O_RDWR | O_TRUNC, 0600);
    if (fd < 0) {
        return Status::Error(ErrorCode::kIoError, "failed to create USRBIO backing file");
    }
    if (::ftruncate(fd, static_cast<off_t>(total_size)) != 0) {
        ::close(fd);
        return Status::Error(ErrorCode::kIoError, "failed to size USRBIO shared memory");
    }
    void* ptr = ::mmap(nullptr, total_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        ::close(fd);
        return Status::Error(ErrorCode::kIoError, "mmap failed for USRBIO channel");
    }
    std::memset(ptr, 0, hdr_bytes + sq_bytes + cq_bytes);

    auto* hdr = reinterpret_cast<UsrbioRingHeader*>(ptr);
    hdr->magic = kUsrbioMagic;
    hdr->version = kUsrbioVersion;
    hdr->ring_capacity = ring_capacity;
    hdr->ring_mask = ring_capacity - 1U;
    hdr->sq_offset = hdr_bytes;
    hdr->cq_offset = hdr_bytes + sq_bytes;
    hdr->data_offset = hdr_bytes + sq_bytes + cq_bytes;
    hdr->data_bytes = data_bytes;
    hdr->sq_head.store(0, std::memory_order_relaxed);
    hdr->sq_tail.store(0, std::memory_order_relaxed);
    hdr->cq_head.store(0, std::memory_order_relaxed);
    hdr->cq_tail.store(0, std::memory_order_relaxed);

    UsrbioChannel ch;
    ch.backing_path_ = backing_path;
    ch.fd_ = fd;
    ch.map_base_ = ptr;
    ch.map_size_ = total_size;
    ch.ring_capacity_ = ring_capacity;
    ch.data_bytes_ = data_bytes;
    return ch;
}

Result<UsrbioChannel> UsrbioChannel::Attach(const std::string& backing_path) {
    const int fd = ::open(backing_path.c_str(), O_RDWR);
    if (fd < 0) {
        return Status::Error(ErrorCode::kNotFound, "failed to open USRBIO backing file");
    }
    struct stat st;
    if (::fstat(fd, &st) != 0 || st.st_size < static_cast<off_t>(sizeof(UsrbioRingHeader))) {
        ::close(fd);
        return Status::Error(ErrorCode::kIoError, "invalid USRBIO backing file size");
    }
    const std::size_t total_size = static_cast<std::size_t>(st.st_size);
    void* ptr = ::mmap(nullptr, total_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        ::close(fd);
        return Status::Error(ErrorCode::kIoError, "mmap failed attaching USRBIO channel");
    }
    auto* hdr = reinterpret_cast<UsrbioRingHeader*>(ptr);
    if (hdr->magic != kUsrbioMagic || hdr->version != kUsrbioVersion ||
        !IsPowerOfTwo(hdr->ring_capacity) || hdr->data_offset + hdr->data_bytes > total_size) {
        ::munmap(ptr, total_size);
        ::close(fd);
        return Status::Error(ErrorCode::kInvalidArgument, "corrupt USRBIO ring header");
    }

    UsrbioChannel ch;
    ch.backing_path_ = backing_path;
    ch.fd_ = fd;
    ch.map_base_ = ptr;
    ch.map_size_ = total_size;
    ch.ring_capacity_ = hdr->ring_capacity;
    ch.data_bytes_ = static_cast<std::size_t>(hdr->data_bytes);
    return ch;
}

UsrbioRingHeader* UsrbioChannel::Header() noexcept {
    return reinterpret_cast<UsrbioRingHeader*>(map_base_);
}

UsrbioSqe* UsrbioChannel::SqEntries() noexcept {
    auto* base = reinterpret_cast<std::byte*>(map_base_);
    return reinterpret_cast<UsrbioSqe*>(base + Header()->sq_offset);
}

UsrbioCqe* UsrbioChannel::CqEntries() noexcept {
    auto* base = reinterpret_cast<std::byte*>(map_base_);
    return reinterpret_cast<UsrbioCqe*>(base + Header()->cq_offset);
}

std::span<std::byte> UsrbioChannel::DataBuffer() noexcept {
    auto* base = reinterpret_cast<std::byte*>(map_base_);
    auto* hdr = Header();
    return std::span<std::byte>(base + hdr->data_offset, static_cast<std::size_t>(hdr->data_bytes));
}

Status UsrbioClient::Submit(const UsrbioSqe& sqe) {
    auto* hdr = ch_.Header();
    if (sqe.buf_offset + sqe.length > hdr->data_bytes) {
        return Status::Error(ErrorCode::kInvalidArgument, "SQE buffer range exceeds shared arena");
    }
    const std::uint64_t tail = hdr->sq_tail.load(std::memory_order_relaxed);
    const std::uint64_t head = hdr->sq_head.load(std::memory_order_acquire);
    if (tail - head >= hdr->ring_capacity) {
        return Status::Error(ErrorCode::kBusy, "USRBIO submission queue full");
    }
    ch_.SqEntries()[tail & hdr->ring_mask] = sqe;
    hdr->sq_tail.store(tail + 1, std::memory_order_release);
    return Status::Ok();
}

std::vector<UsrbioCqe> UsrbioClient::PollCompletions(std::size_t max_count) {
    auto* hdr = ch_.Header();
    std::uint64_t head = hdr->cq_head.load(std::memory_order_relaxed);
    const std::uint64_t tail = hdr->cq_tail.load(std::memory_order_acquire);
    std::vector<UsrbioCqe> out;
    while (head < tail && out.size() < max_count) {
        out.push_back(ch_.CqEntries()[head & hdr->ring_mask]);
        ++head;
    }
    if (!out.empty()) {
        hdr->cq_head.store(head, std::memory_order_release);
    }
    return out;
}

Result<UsrbioCqe> UsrbioClient::WaitOne(std::uint64_t expected_user_data,
                                        std::uint32_t timeout_ms) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    int spins = 0;
    while (std::chrono::steady_clock::now() < deadline) {
        auto batch = PollCompletions(16);
        for (const auto& cqe : batch) {
            if (cqe.user_data == expected_user_data) {
                return cqe;
            }
        }
        if (++spins < 200) {
            std::this_thread::yield();
        } else {
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    }
    return Status::Error(ErrorCode::kTimeout, "USRBIO completion timed out");
}

UsrbioServer::UsrbioServer(UsrbioChannel& channel, data::FileDataEngine& data)
    : ch_(channel), data_(data) {}

UsrbioServer::~UsrbioServer() {
    Stop();
}

void UsrbioServer::Start() {
    if (running_.exchange(true)) return;
    poll_thread_ = std::thread([this]() { RunLoop(); });
}

void UsrbioServer::Stop() {
    if (!running_.exchange(false)) return;
    if (poll_thread_.joinable()) {
        poll_thread_.join();
    }
    std::lock_guard<std::mutex> lock(writers_mu_);
    for (auto& [_, w] : writers_) {
        if (w) (void)w->Close();
    }
    writers_.clear();
}

void UsrbioServer::PushCqe(const UsrbioCqe& cqe) {
    std::lock_guard<std::mutex> lock(cq_mu_);
    auto* hdr = ch_.Header();
    while (running_.load(std::memory_order_relaxed)) {
        const std::uint64_t tail = hdr->cq_tail.load(std::memory_order_relaxed);
        const std::uint64_t head = hdr->cq_head.load(std::memory_order_acquire);
        if (tail - head < hdr->ring_capacity) {
            ch_.CqEntries()[tail & hdr->ring_mask] = cqe;
            hdr->cq_tail.store(tail + 1, std::memory_order_release);
            completed_ops_.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        std::this_thread::yield();
    }
}

UsrbioCqe UsrbioServer::ExecuteSqe(const UsrbioSqe& sqe) {
    UsrbioCqe cqe;
    cqe.user_data = sqe.user_data;
    auto arena = ch_.DataBuffer();
    if (sqe.buf_offset + sqe.length > arena.size()) {
        cqe.status_code = static_cast<std::int32_t>(ErrorCode::kInvalidArgument);
        return cqe;
    }

    switch (sqe.op) {
        case UsrbioOp::kRead: {
            auto res = data_.Read(sqe.ino, sqe.file_offset, static_cast<std::size_t>(sqe.length));
            if (!res) {
                cqe.status_code = static_cast<std::int32_t>(res.status().code());
                return cqe;
            }
            const std::size_t n = res.value().size();
            if (n > 0) {
                std::memcpy(arena.data() + sqe.buf_offset, res.value().data(), n);
            }
            cqe.status_code = 0;
            cqe.bytes_transferred = n;
            return cqe;
        }
        case UsrbioOp::kWrite: {
            std::lock_guard<std::mutex> lock(writers_mu_);
            auto& w = writers_[sqe.ino];
            if (!w) {
                data::WriteSessionOptions sopts;
                sopts.preallocate_chunks = 8;
                sopts.refill_chunks = 8;
                w = data_.OpenWriteSession(sqe.ino, "usrbio-" + std::to_string(sqe.ino), sopts);
            }
            auto span = arena.subspan(static_cast<std::size_t>(sqe.buf_offset),
                                      static_cast<std::size_t>(sqe.length));
            auto res = w->Write(sqe.file_offset, span, sqe.detached_commit_gen);
            if (!res) {
                cqe.status_code = static_cast<std::int32_t>(res.status().code());
                return cqe;
            }
            cqe.status_code = 0;
            cqe.bytes_transferred = res.value();
            return cqe;
        }
        case UsrbioOp::kFsync: {
            std::lock_guard<std::mutex> lock(writers_mu_);
            if (auto it = writers_.find(sqe.ino); it != writers_.end() && it->second) {
                auto st = it->second->Flush();
                cqe.status_code = static_cast<std::int32_t>(st.code());
            }
            return cqe;
        }
        case UsrbioOp::kCloseWriter: {
            std::lock_guard<std::mutex> lock(writers_mu_);
            if (auto it = writers_.find(sqe.ino); it != writers_.end()) {
                if (it->second) {
                    auto st = it->second->Close();
                    cqe.status_code = static_cast<std::int32_t>(st.code());
                }
                writers_.erase(it);
            }
            return cqe;
        }
    }
    cqe.status_code = static_cast<std::int32_t>(ErrorCode::kInvalidArgument);
    return cqe;
}

void UsrbioServer::RunLoop() {
    auto* hdr = ch_.Header();
    int idle_spins = 0;
    while (running_.load(std::memory_order_relaxed)) {
        std::uint64_t head = hdr->sq_head.load(std::memory_order_relaxed);
        const std::uint64_t tail = hdr->sq_tail.load(std::memory_order_acquire);
        if (head == tail) {
            if (++idle_spins < 200) {
                std::this_thread::yield();
            } else {
                std::this_thread::sleep_for(std::chrono::microseconds(100));
            }
            continue;
        }
        idle_spins = 0;

        // Pop a batch of SQEs; dispatch READs concurrently via AsyncExecutor and WRITEs/CLOSEs
        // safely through ExecuteSqe.
        std::vector<UsrbioSqe> batch;
        while (head < tail && batch.size() < 32) {
            batch.push_back(ch_.SqEntries()[head & hdr->ring_mask]);
            ++head;
        }
        hdr->sq_head.store(head, std::memory_order_release);

        std::vector<AsyncTask<UsrbioCqe>> read_tasks;
        for (const auto& sqe : batch) {
            if (sqe.op == UsrbioOp::kRead) {
                read_tasks.push_back(
                    AsyncExecutor::Default().Submit([this, sqe]() { return ExecuteSqe(sqe); }));
            } else {
                // Drain in-flight reads before mutating/closing so ordering within batch is preserved.
                for (auto& t : read_tasks) PushCqe(t.get());
                read_tasks.clear();
                PushCqe(ExecuteSqe(sqe));
            }
        }
        for (auto& t : read_tasks) {
            PushCqe(t.get());
        }
    }
}

}  // namespace ffsys::usrbio
