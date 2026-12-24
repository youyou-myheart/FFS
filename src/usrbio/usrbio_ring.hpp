#pragma once

#include "client/file_data_engine.hpp"
#include "common/status.hpp"
#include "common/types.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace ffsys::usrbio {

inline constexpr std::uint32_t kUsrbioMagic = 0x55535242u;  // "USRB"
inline constexpr std::uint32_t kUsrbioVersion = 1u;

enum class UsrbioOp : std::uint32_t {
    kRead = 1,
    kWrite = 2,
    kFsync = 3,
    kCloseWriter = 4,
};

struct alignas(64) UsrbioSqe {
    std::uint64_t user_data = 0;
    UsrbioOp op = UsrbioOp::kRead;
    std::uint32_t flags = 0;
    Ino ino = 0;
    std::uint64_t file_offset = 0;
    std::uint64_t length = 0;
    std::uint64_t buf_offset = 0;       // Byte offset inside shared mmap data arena
    Gen detached_commit_gen = 0;        // Non-zero for N-to-1 detached checkpoint write
};

struct alignas(32) UsrbioCqe {
    std::uint64_t user_data = 0;
    std::int32_t status_code = 0;       // 0 = OK, else ErrorCode int
    std::uint32_t reserved = 0;
    std::uint64_t bytes_transferred = 0;
};

struct UsrbioRingHeader {
    std::uint32_t magic = 0;
    std::uint32_t version = 0;
    std::uint32_t ring_capacity = 0;    // Power of 2
    std::uint32_t ring_mask = 0;
    std::uint64_t sq_offset = 0;
    std::uint64_t cq_offset = 0;
    std::uint64_t data_offset = 0;
    std::uint64_t data_bytes = 0;

    alignas(64) std::atomic<std::uint64_t> sq_head{0};  // Consumer (server)
    alignas(64) std::atomic<std::uint64_t> sq_tail{0};  // Producer (client)
    alignas(64) std::atomic<std::uint64_t> cq_head{0};  // Consumer (client)
    alignas(64) std::atomic<std::uint64_t> cq_tail{0};  // Producer (server)
};

// Shared-memory mmap arena holding the lock-free SQ/CQ rings and registered zero-copy I/O buffer.
// Works both in-process and cross-process via MAP_SHARED backing file (RDMA-MR ready layout).
class UsrbioChannel {
public:
    UsrbioChannel() = default;
    ~UsrbioChannel();

    UsrbioChannel(const UsrbioChannel&) = delete;
    UsrbioChannel& operator=(const UsrbioChannel&) = delete;
    UsrbioChannel(UsrbioChannel&& other) noexcept;
    UsrbioChannel& operator=(UsrbioChannel&& other) noexcept;

    static Result<UsrbioChannel> Create(const std::string& backing_path,
                                        std::uint32_t ring_capacity = 256,
                                        std::size_t data_bytes = 16ULL * 1024ULL * 1024ULL);

    static Result<UsrbioChannel> Attach(const std::string& backing_path);

    UsrbioRingHeader* Header() noexcept;
    UsrbioSqe* SqEntries() noexcept;
    UsrbioCqe* CqEntries() noexcept;
    std::span<std::byte> DataBuffer() noexcept;

    std::size_t DataBytes() const noexcept { return data_bytes_; }
    std::uint32_t RingCapacity() const noexcept { return ring_capacity_; }
    const std::string& BackingPath() const noexcept { return backing_path_; }

private:
    void Close();

    std::string backing_path_;
    int fd_ = -1;
    void* map_base_ = nullptr;
    std::size_t map_size_ = 0;
    std::uint32_t ring_capacity_ = 0;
    std::size_t data_bytes_ = 0;
};

// Zero-copy client interface for AI frameworks (PyTorch DataLoader / Checkpoint) and MPI-IO.
class UsrbioClient {
public:
    explicit UsrbioClient(UsrbioChannel& channel) : ch_(channel) {}

    std::span<std::byte> DataBuffer() noexcept { return ch_.DataBuffer(); }

    Status Submit(const UsrbioSqe& sqe);
    std::vector<UsrbioCqe> PollCompletions(std::size_t max_count = 64);
    Result<UsrbioCqe> WaitOne(std::uint64_t expected_user_data,
                              std::uint32_t timeout_ms = 10000);

private:
    UsrbioChannel& ch_;
};

// Server-side polling/execution engine (embedded in ffsd or test harness) that drains SQEs,
// executes zero-copy I/O directly against FileDataEngine (bypassing FUSE kernel copies),
// and publishes CQEs back into shared memory.
class UsrbioServer {
public:
    UsrbioServer(UsrbioChannel& channel, data::FileDataEngine& data);
    ~UsrbioServer();

    UsrbioServer(const UsrbioServer&) = delete;
    UsrbioServer& operator=(const UsrbioServer&) = delete;

    void Start();
    void Stop();

    std::uint64_t CompletedOps() const noexcept {
        return completed_ops_.load(std::memory_order_relaxed);
    }

private:
    void RunLoop();
    UsrbioCqe ExecuteSqe(const UsrbioSqe& sqe);
    void PushCqe(const UsrbioCqe& cqe);

    UsrbioChannel& ch_;
    data::FileDataEngine& data_;
    std::atomic<bool> running_{false};
    std::atomic<std::uint64_t> completed_ops_{0};
    std::thread poll_thread_;

    std::mutex cq_mu_;
    std::mutex writers_mu_;
    std::unordered_map<Ino, std::unique_ptr<data::FileWriteSession>> writers_;
};

}  // namespace ffsys::usrbio
