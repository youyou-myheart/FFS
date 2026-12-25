#include "data/pfl_layout.hpp"

#include <algorithm>
#include <limits>

namespace ffsys::data {

PflPolicy PflLayoutEngine::DefaultHpcPolicy() {
    // All non-inline files use uniform 64 MiB logical slots matching MetaEngine's
    // ext/<be64(logical_chunk_idx)>/<be64(gen)> index. Progressive tiers scale
    // parallel chunk preallocation width across FStore's 10M global PGs:
    //   [0, 64 MiB)      : 1-way (single 64 MiB slot, low metadata overhead)
    //   [64 MiB, 512 MiB): 8-way parallel preallocation across hot NVMe PGs
    //   [512 MiB, +inf)  : 64-way full-cluster parallel striping for HPC checkpoints
    constexpr std::uint64_t kSlot = kLogicalChunkSize;
    return PflPolicy{
        .components = {
            PflComponent{
                .start_offset = 0,
                .end_offset = 1 * kSlot,
                .layout_type = LayoutType::kStriped,
                .stripe_count = 1,
                .stripe_size = kSlot,
                .preferred_tier = SpaceTier::kHotReplica,
            },
            PflComponent{
                .start_offset = 1 * kSlot,
                .end_offset = 8 * kSlot,
                .layout_type = LayoutType::kStriped,
                .stripe_count = 8,
                .stripe_size = kSlot,
                .preferred_tier = SpaceTier::kHotReplica,
            },
            PflComponent{
                .start_offset = 8 * kSlot,
                .end_offset = 0,  // unbounded
                .layout_type = LayoutType::kStriped,
                .stripe_count = 64,
                .stripe_size = kSlot,
                .preferred_tier = SpaceTier::kHotReplica,
            },
        },
    };
}

Status PflLayoutEngine::Validate(const PflPolicy& policy) {
    if (policy.components.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "PFL policy must contain >= 1 component");
    }
    std::uint64_t expected_start = 0;
    std::uint64_t policy_slot_size = 0;
    for (std::size_t i = 0; i < policy.components.size(); ++i) {
        const auto& c = policy.components[i];
        if (c.start_offset != expected_start) {
            return Status::Error(ErrorCode::kInvalidArgument,
                                 "PFL components must be contiguous starting at offset 0");
        }
        if (c.layout_type == LayoutType::kInline) {
            return Status::Error(ErrorCode::kInvalidArgument,
                                 "Inline is whole-file only; PFL components must be striped");
        }
        if (c.stripe_count == 0 || c.stripe_count > kMaxStripeCount ||
            c.stripe_size < kMinStripeSize || c.stripe_size > kMaxStripeSize ||
            (c.stripe_size % kMinStripeSize) != 0) {
            return Status::Error(ErrorCode::kInvalidArgument,
                                 "PFL component stripe_size must be a 1 MiB multiple in [1 MiB, 1 GiB]");
        }
        if (policy_slot_size == 0) {
            policy_slot_size = c.stripe_size;
        } else if (c.stripe_size != policy_slot_size) {
            return Status::Error(ErrorCode::kInvalidArgument,
                                 "PFL components within a file must share a uniform stripe_size");
        }
        const bool is_last = (i + 1 == policy.components.size());
        if (!is_last) {
            if (c.end_offset <= c.start_offset || (c.end_offset % c.stripe_size) != 0) {
                return Status::Error(ErrorCode::kInvalidArgument,
                                     "non-final PFL component end_offset must be a positive multiple of stripe_size");
            }
            expected_start = c.end_offset;
        } else {
            if (c.end_offset != 0 &&
                (c.end_offset <= c.start_offset || (c.end_offset % c.stripe_size) != 0)) {
                return Status::Error(ErrorCode::kInvalidArgument,
                                     "final PFL component end_offset must be 0 or aligned multiple of stripe_size");
            }
        }
    }
    return Status::Ok();
}

Result<StripeLocation> PflLayoutEngine::Resolve(const PflPolicy& policy,
                                                std::uint64_t file_offset) {
    auto status = Validate(policy);
    if (!status) return status;

    for (std::size_t i = 0; i < policy.components.size(); ++i) {
        const auto& c = policy.components[i];
        const bool unbounded = (c.end_offset == 0);
        if (file_offset >= c.start_offset && (unbounded || file_offset < c.end_offset)) {
            StripeLocation loc;
            loc.component_index = i;
            loc.layout_type = c.layout_type;
            loc.tier = c.preferred_tier;
            loc.logical_chunk_idx = file_offset / c.stripe_size;

            const std::uint64_t rel = file_offset - c.start_offset;
            const std::uint64_t comp_rem =
                unbounded ? (std::numeric_limits<std::uint64_t>::max() - file_offset)
                          : (c.end_offset - file_offset);

            loc.stripe_index = rel / c.stripe_size;
            loc.stripe_slot = static_cast<std::uint32_t>(loc.stripe_index % c.stripe_count);
            loc.offset_in_stripe = rel % c.stripe_size;
            const std::uint64_t stripe_rem = c.stripe_size - loc.offset_in_stripe;
            loc.max_contiguous = std::min(stripe_rem, comp_rem);
            return loc;
        }
    }
    return Status::Error(ErrorCode::kInvalidArgument, "file offset outside PFL policy bounds");
}

Result<std::vector<PflLayoutEngine::IoSpan>> PflLayoutEngine::SplitRange(
    const PflPolicy& policy,
    std::uint64_t file_offset,
    std::uint64_t length) {
    auto status = Validate(policy);
    if (!status) return status;

    std::vector<IoSpan> spans;
    std::uint64_t cur = file_offset;
    std::uint64_t remaining = length;
    while (remaining > 0) {
        auto loc_res = Resolve(policy, cur);
        if (!loc_res) return loc_res.status();
        const auto& loc = loc_res.value();
        const std::uint64_t take = std::min(remaining, loc.max_contiguous);
        if (take == 0) {
            return Status::Error(ErrorCode::kInvalidArgument, "zero-length stripe progression");
        }
        spans.push_back(IoSpan{
            .file_offset = cur,
            .length = take,
            .location = loc,
        });
        cur += take;
        remaining -= take;
    }
    return spans;
}

}  // namespace ffsys::data
