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
    std::uint64_t stripe_index = 0;      // Global stripe index within component
    std::uint32_t stripe_slot = 0;       // stripe_index % stripe_count
    std::uint64_t offset_in_stripe = 0;  // Byte offset inside this stripe
    std::uint64_t max_contiguous = 0;    // Remaining bytes before next stripe/component boundary
};

class PflLayoutEngine {
public:
    // Default HPC Progressive File Layout:
    //   [0, 64 KiB)       : Inline KV (zero chunk RPC)
    //   [64 KiB, 4 MiB)   : 1-stripe x 4 MiB (small-pack / single chunk)
    //   [4 MiB, 512 MiB)  : 4-stripe x 16 MiB (hot replica)
    //   [512 MiB, +inf)   : 64-stripe x 64 MiB (full cluster NVMe parallel striping)
    static PflPolicy DefaultHpcPolicy();

    // Validates that components are contiguous, non-overlapping, and sorted from offset 0.
    static Status Validate(const PflPolicy& policy);

    // Resolves a single file offset into its exact stripe location.
    static Result<StripeLocation> Resolve(const PflPolicy& policy, std::uint64_t file_offset);

    // Splits a file byte range [offset, offset + length) into stripe-aligned IO spans.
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
