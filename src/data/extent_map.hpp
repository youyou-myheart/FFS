#pragma once

#include "common/types.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace ffsys::data {

// Resolved contiguous segment produced by ExtentMap::ResolveRead().
// If is_hole is true, the caller fills [file_offset, file_offset + length) with zeros.
struct ReadSegment {
    std::uint64_t file_offset = 0;
    std::uint64_t length = 0;
    bool is_hole = true;
    std::string chunk_id;
    std::uint64_t chunk_offset = 0;
    Gen commit_gen = 0;
    ChunkState chunk_state = ChunkState::kOpen;
};

struct CompactionAdvice {
    bool recommended = false;
    std::size_t total_extents = 0;
    std::uint64_t logical_bytes = 0;
    std::uint64_t physical_bytes = 0;
    double dead_ratio = 0.0;
};

// Resolves potentially overlapping log-structured extents (created by random overwrites,
// truncates, or punch-holes on top of FStore's append-only chunks) into exact
// non-overlapping read segments. Higher commit_gen always shadows older extents
// (including is_hole=true shadow extents overriding older physical data).
class ExtentMap {
public:
    // Splits an extent so that no resulting piece crosses a fixed logical_slot_size boundary.
    static std::vector<Extent> SplitToLogicalSlots(
        const Extent& ext,
        std::uint64_t logical_slot_size = kLogicalChunkSize);

    static std::vector<ReadSegment> ResolveRead(const std::vector<Extent>& extents,
                                                std::uint64_t read_offset,
                                                std::uint64_t read_length,
                                                std::uint64_t file_size);

    // Produces a logically truncated extent list for truncate(new_size).
    static std::vector<Extent> Truncate(const std::vector<Extent>& extents,
                                        std::uint64_t new_size);

    // Evaluates whether background Extent Compaction should be triggered.
    static CompactionAdvice EvaluateCompaction(const std::vector<Extent>& extents,
                                               std::uint64_t file_size,
                                               std::size_t fragment_threshold = 32,
                                               double dead_ratio_threshold = 0.30);
};

}  // namespace ffsys::data
