#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>

namespace ffsys {

// Zero-copy I/O buffer descriptor shared across USRBIO, Cache, and FStore adapter.
// Today: wraps 4 KiB aligned host memory (zero-copy wrapped into butil::IOBuf).
// Future: carries RDMA Memory Region keys (mr_lkey / mr_rkey) and SPDK DMA address.
struct BufferBacking {
    void* base = nullptr;
    std::size_t capacity = 0;
    std::size_t alignment = 4096;
    std::uint32_t rdma_lkey = 0;
    std::uint32_t rdma_rkey = 0;
    std::uint64_t dma_addr = 0;
    std::int32_t io_uring_buf_id = -1;
};

class BufferHandle {
public:
    BufferHandle() = default;
    BufferHandle(std::shared_ptr<BufferBacking> backing, std::size_t offset, std::size_t length)
        : backing_(std::move(backing)), offset_(offset), length_(length) {}

    bool empty() const noexcept { return !backing_ || length_ == 0; }
    std::size_t size() const noexcept { return length_; }
    std::size_t offset() const noexcept { return offset_; }

    std::byte* data() noexcept {
        if (!backing_ || !backing_->base) return nullptr;
        return static_cast<std::byte*>(backing_->base) + offset_;
    }
    const std::byte* data() const noexcept {
        if (!backing_ || !backing_->base) return nullptr;
        return static_cast<const std::byte*>(backing_->base) + offset_;
    }

    std::span<std::byte> mutable_span() noexcept {
        return {data(), length_};
    }
    std::span<const std::byte> span() const noexcept {
        return {data(), length_};
    }

    // Zero-copy sub-slice sharing ownership of the underlying backing memory.
    BufferHandle Slice(std::size_t sub_offset, std::size_t sub_length) const;

    const BufferBacking* backing() const noexcept { return backing_.get(); }
    bool rdma_registered() const noexcept { return backing_ && backing_->rdma_lkey != 0; }

private:
    std::shared_ptr<BufferBacking> backing_;
    std::size_t offset_ = 0;
    std::size_t length_ = 0;
};

class IBufferPool {
public:
    virtual ~IBufferPool() = default;
    virtual BufferHandle Allocate(std::size_t bytes) = 0;
    virtual std::size_t Alignment() const noexcept = 0;
    virtual bool IsRdmaRegistered() const noexcept = 0;
};

// Default 4 KiB-aligned host buffer pool (ready for O_DIRECT / zero-copy IOBuf).
class AlignedBufferPool final : public IBufferPool {
public:
    explicit AlignedBufferPool(std::size_t alignment = 4096);
    BufferHandle Allocate(std::size_t bytes) override;
    std::size_t Alignment() const noexcept override { return alignment_; }
    bool IsRdmaRegistered() const noexcept override { return false; }

private:
    std::size_t alignment_;
};

}  // namespace ffsys
