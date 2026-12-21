#pragma once

#include "backend/interfaces.hpp"
#include "common/buffer_pool.hpp"
#include "common/status.hpp"
#include "common/types.hpp"
#include "data/pfl_layout.hpp"
#include "meta/meta_engine.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>

namespace ffsys::data {

struct FileDataOptions {
    std::uint64_t inline_max_bytes = kDefaultInlineMaxBytes; // Default 4 KiB whole-file inline cap
    std::size_t max_rpc_bytes = 8ULL * 1024ULL * 1024ULL;    // FStore single RPC append/read cap
    SpaceTier default_tier = SpaceTier::kHotReplica;
    bool freeze_on_commit = true;                            // Freeze closed chunks for fast single-replica read
    int max_chunk_roll_retries = 2;                          // Fail-fast chunk rolling on replica failure
};

struct WriteOptions {
    // When non-zero, uses lock-free detached extent commit (N-to-1 parallel checkpoint mode)
    // avoiding CAS contention on ino:<ino>/attr; caller calls FlushBarrier() at barrier.
    Gen detached_commit_gen = 0;
    SpaceTier tier = SpaceTier::kHotReplica;
};

// End-to-end file data plane connecting MetaEngine + IChunkEngine + IBufferPool + ExtentMap.
// Enforces the two-state model:
//   - Whole-file Inline (<= inline_max_bytes) with atomic promotion to Chunk on growth
//   - Fixed 64 MiB logical chunk slots with 8 MiB chunked async I/O, zero-filled holes,
//     fail-fast chunk rolling, and detached N-to-1 parallel writes.
class FileDataEngine {
public:
    FileDataEngine(meta::MetaEngine& meta,
                   backend::IChunkEngine& chunks,
                   IBufferPool& pool,
                   FileDataOptions opts = {});

    Result<std::size_t> Write(Ino ino,
                              std::uint64_t offset,
                              std::span<const std::byte> data,
                              WriteOptions wopts = {});

    Result<std::size_t> WriteString(Ino ino,
                                    std::uint64_t offset,
                                    std::string_view data,
                                    WriteOptions wopts = {});

    Result<BufferHandle> Read(Ino ino, std::uint64_t offset, std::size_t length);

    Result<std::string> ReadString(Ino ino, std::uint64_t offset, std::size_t length);

    // Advances logical size once after N-to-1 parallel detached writes finish.
    Status FlushBarrier(Ino ino, std::uint64_t min_file_size);

private:
    Result<Extent> WriteSlotToNewChunk(Ino ino,
                                       std::uint64_t file_offset,
                                       std::span<const std::byte> payload,
                                       SpaceTier tier);

    meta::MetaEngine& meta_;
    backend::IChunkEngine& chunks_;
    IBufferPool& pool_;
    FileDataOptions opts_;
    std::atomic<std::uint64_t> op_seq_{1};
};

}  // namespace ffsys::data
