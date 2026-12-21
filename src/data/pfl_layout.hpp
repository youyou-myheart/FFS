#pragma once

#include "common/status.hpp"
#include "common/types.hpp"

#include <cstdint>
#include <vector>

namespace ffsys::data {

struct StripeLocation {
    std::size_t component_index = 0;
    LayoutType layout_type = LayoutType::kStriped;
    SpaceTier tier = SpaceTier::kHotReplica;
    std::uint64_t logical_chunk_idx = 0; // Fixed 64 MiB logical slot index (matches MetaEngine)
    std::uint64_t stripe_index = 0;      // Global stripe index within component
    std::uint32_t stripe_slot = 0;       // stripe_index % stripe_count (parallel prealloc lane)
    std::uint64_t offset_in_stripe = 0;  // Byte offset inside this 64 MiB logical slot
    std::uint64_t max_contiguous = 0;    // Remaining bytes before next 64 MiB slot boundary
};

// Two-state layout engine aligned with FStore's 10M global PG placement and FFS's
// fixed 64 MiB logical chunk slot index:
//   State 1 (Whole-file Inline): files with total size <= inline_max_bytes (4 KiB default)
//     live exclusively in ino:<ino>/inline. Once a file exceeds inline_max_bytes, the
//     entire file is promoted out to Chunk storage and inline is deleted (never mixed).
//   State 2 (Fixed 64 MiB Logical Slots): all non-inline files use uniform 64 MiB slots
//     (kLogicalChunkSize). PFL components specify progressive preallocation concurrency
//     (stripe_count) and target SpaceTier across offset ranges while never violating
//     the 64 MiB logical slot boundary.
class PflLayoutEngine {
public:
    static PflPolicy DefaultHpcPolicy();

    // Returns true if a file of total size `target_file_size` qualifies for whole-file inline.
    static bool ShouldUseWholeFileInline(std::uint64_t target_file_size,
                                         std::uint64_t inline_max_bytes = kDefaultInlineMaxBytes) noexcept {
        return target_file_size <= inline_max_bytes;
    }

    // Validates that components are contiguous, aligned to kLogicalChunkSize, and start at 0.
    static Status Validate(const PflPolicy& policy);

    // Resolves a single file offset into its exact 64 MiB logical slot & prealloc concurrency lane.
    static Result<StripeLocation> Resolve(const PflPolicy& policy, std::uint64_t file_offset);

    struct IoSpan {
        std::uint64_t file_offset = 0;
        std::uint64_t length = 0;
        StripeLocation location;
    };
    static Result<std::vector<IoSpan>> SplitRange(const PflPolicy& policy,
                                                  std::uint64_t file_offset,
                                                  std::uint64_t length);
};

}  // namespace ffsys::data
