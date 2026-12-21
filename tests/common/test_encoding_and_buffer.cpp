#include "common/buffer_pool.hpp"
#include "common/encoding.hpp"
#include "support/unit.hpp"

#include <cstdint>
#include <cstring>

namespace {

void TestBigEndianOrdering() {
    const std::string k0 = ffsys::EncodeBe64Hex(0);
    const std::string k1 = ffsys::EncodeBe64Hex(1);
    const std::string k2 = ffsys::EncodeBe64Hex(255);
    const std::string k3 = ffsys::EncodeBe64Hex(256);
    const std::string k4 = ffsys::EncodeBe64Hex(0xFFFFFFFFFFFFFFFFULL);

    unit::check(k0.size() == 16 && k4.size() == 16, "be64 hex length must be 16");
    unit::check(k0 < k1 && k1 < k2 && k2 < k3 && k3 < k4, "be64 hex must preserve numeric order");
    unit::check(ffsys::MetaKeys::Extent(0, 1) < ffsys::MetaKeys::Extent(0, 2), "extent gen order");
    unit::check(ffsys::MetaKeys::Extent(4096, 1) > ffsys::MetaKeys::Extent(0, 999), "extent offset order");
}

void TestRouteKeysAndDirBucketing() {
    unit::check(ffsys::RouteKeys::Super() == "fs:super", "super route key");
    unit::check(ffsys::RouteKeys::InoGroup(1) == "ino:0000000000000001", "root inode route key");
    unit::check(ffsys::DirBucketFor("file.bin", 1) == 0, "unsharded dir always bucket 0");

    const std::uint32_t b1 = ffsys::DirBucketFor("sample_0001.tar", 64);
    const std::uint32_t b2 = ffsys::DirBucketFor("sample_0001.tar", 64);
    unit::check(b1 == b2 && b1 < 64, "dir bucket must be deterministic and bounded");

    // Verify 128-bit (32 lowercase hex) unified FStore Chunk ID encoding & validation.
    const std::string cid128 = ffsys::EncodeFStoreChunkId128(1024U, 99ULL, 1U, 123456ULL);
    unit::check(cid128.size() == 32 && ffsys::IsValidFStoreChunkId128(cid128),
                "128-bit FStore chunk ID must be 32 lowercase hex chars");
    unit::check(!ffsys::IsValidFStoreChunkId128("0123456789abcdef0123456789abcd"),
                "legacy 30-char 120-bit chunk ID must be rejected");
}

void TestAlignedBufferPoolAndSlice() {
    ffsys::AlignedBufferPool pool(4096);
    auto buf = pool.Allocate(8192);
    unit::check(!buf.empty() && buf.size() == 8192, "buffer size mismatch");
    const auto addr = reinterpret_cast<std::uintptr_t>(buf.data());
    unit::check((addr % 4096) == 0, "buffer must be 4096-byte aligned");

    std::memset(buf.data(), 0x5A, buf.size());
    auto sub = buf.Slice(1024, 512);
    unit::check(sub.size() == 512, "slice length mismatch");
    unit::check(sub.data() == buf.data() + 1024, "slice must share zero-copy pointer");
    unit::check(sub.data()[0] == std::byte{0x5A}, "slice content mismatch");
}

}  // namespace

int main() {
    return unit::run({
        {"BigEndianOrdering", TestBigEndianOrdering},
        {"RouteKeysAndDirBucketing", TestRouteKeysAndDirBucketing},
        {"AlignedBufferPoolAndSlice", TestAlignedBufferPoolAndSlice},
    });
}
