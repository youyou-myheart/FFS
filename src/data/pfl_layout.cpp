#include "data/pfl_layout.hpp"

#include <algorithm>
#include <limits>

namespace ffsys::data {

PflPolicy PflLayoutEngine::DefaultHpcPolicy() {
    constexpr std::uint64_t kKiB = 1024ULL;
    constexpr std::uint64_t kMiB = 1024ULL * 1024ULL;
    return PflPolicy{
        .components = {
            PflComponent{
                .start_offset = 0,
                .end_offset = 64 * kKiB,
                .layout_type = LayoutType::kInline,
                .stripe_count = 0,
                .stripe_size = 0,
                .preferred_tier = SpaceTier::kHotReplica,
            },
            PflComponent{
                .start_offset = 64 * kKiB,
                .end_offset = 4 * kMiB,
                .layout_type = LayoutType::kStriped,
                .stripe_count = 1,
                .stripe_size = 4 * kMiB,
                .preferred_tier = SpaceTier::kSmallPack,
            },
            PflComponent{
                .start_offset = 4 * kMiB,
                .end_offset = 512 * kMiB,
                .layout_type = LayoutType::kStriped,
                .stripe_count = 4,
                .stripe_size = 16 * kMiB,
                .preferred_tier = SpaceTier::kHotReplica,
            },
            PflComponent{
                .start_offset = 512 * kMiB,
                .end_offset = 0,  // unbounded
                .layout_type = LayoutType::kStriped,
                .stripe_count = 64,
                .stripe_size = 64 * kMiB,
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
    for (std::size_t i = 0; i < policy.components.size(); ++i) {
        const auto& c = policy.components[i];
        if (c.start_offset != expected_start) {
            return Status::Error(ErrorCode::kInvalidArgument,
                                 "PFL components must be contiguous starting at offset 0");
        }
        const bool is_last = (i + 1 == policy.components.size());
        if (!is_last) {
            if (c.end_offset <= c.start_offset) {
                return Status::Error(ErrorCode::kInvalidArgument,
                                     "non-final PFL component must have end_offset > start_offset");
            }
            expected_start = c.end_offset;
        } else {
            if (c.end_offset != 0 && c.end_offset <= c.start_offset) {
                return Status::Error(ErrorCode::kInvalidArgument,
                                     "final PFL component end_offset must be 0 or > start_offset");
            }
        }
        if (c.layout_type != LayoutType::kInline) {
            if (c.stripe_count == 0 || c.stripe_size == 0) {
                return Status::Error(ErrorCode::kInvalidArgument,
                                     "striped PFL component requires stripe_count > 0 and stripe_size > 0");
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

            const std::uint64_t rel = file_offset - c.start_offset;
            const std::uint64_t comp_rem =
                unbounded ? (std::numeric_limits<std::uint64_t>::max() - file_offset)
                          : (c.end_offset - file_offset);

            if (c.layout_type == LayoutType::kInline) {
                loc.stripe_index = 0;
                loc.stripe_slot = 0;
                loc.offset_in_stripe = rel;
                loc.max_contiguous = comp_rem;
                return loc;
            }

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
