#include "common/buffer_pool.hpp"

#include <cstdlib>
#include <new>
#include <stdexcept>

namespace ffsys {

BufferHandle BufferHandle::Slice(std::size_t sub_offset, std::size_t sub_length) const {
    if (sub_offset > length_ || sub_length > length_ - sub_offset) {
        throw std::out_of_range("BufferHandle::Slice out of range");
    }
    return BufferHandle(backing_, offset_ + sub_offset, sub_length);
}

AlignedBufferPool::AlignedBufferPool(std::size_t alignment) : alignment_(alignment) {
    if (alignment_ < sizeof(void*) || (alignment_ & (alignment_ - 1)) != 0) {
        throw std::invalid_argument("AlignedBufferPool alignment must be a power of two >= sizeof(void*)");
    }
}

BufferHandle AlignedBufferPool::Allocate(std::size_t bytes) {
    if (bytes == 0) {
        return {};
    }
    const std::size_t aligned_bytes = (bytes + alignment_ - 1) & ~(alignment_ - 1);
    void* raw = nullptr;
    if (::posix_memalign(&raw, alignment_, aligned_bytes) != 0 || raw == nullptr) {
        throw std::bad_alloc();
    }

    auto backing = std::shared_ptr<BufferBacking>(
        new BufferBacking{
            .base = raw,
            .capacity = aligned_bytes,
            .alignment = alignment_,
        },
        [](BufferBacking* b) {
            if (b != nullptr) {
                std::free(b->base);
                delete b;
            }
        });
    return BufferHandle(std::move(backing), 0, bytes);
}

}  // namespace ffsys
