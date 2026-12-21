#include "data/extent_map.hpp"
#include "data/pfl_layout.hpp"
#include "support/unit.hpp"

namespace {

void TestDefaultPflResolution() {
    const auto policy = ffsys::data::PflLayoutEngine::DefaultHpcPolicy();
    unit::check(ffsys::data::PflLayoutEngine::Validate(policy).ok(), "default PFL must be valid");
    unit::check(ffsys::data::PflLayoutEngine::ShouldUseWholeFileInline(4096), "4KiB qualifies for inline");
    unit::check(!ffsys::data::PflLayoutEngine::ShouldUseWholeFileInline(4097), ">4KiB promotes out of inline");

    // Slot 0: [0, 64 MiB), 1-way prealloc lane
    auto r0 = ffsys::data::PflLayoutEngine::Resolve(policy, 1024);
    unit::check(r0.ok() && r0.value().layout_type == ffsys::LayoutType::kStriped, "non-inline uses 64MiB slots");
    unit::check(r0.value().logical_chunk_idx == 0 && r0.value().stripe_slot == 0, "slot 0");

    // Tier 1: [64 MiB, 512 MiB), 8-way parallel prealloc on 64 MiB slots
    auto r1 = ffsys::data::PflLayoutEngine::Resolve(policy, 64ULL * 1024ULL * 1024ULL * 2 + 4096);
    unit::check(r1.ok() && r1.value().logical_chunk_idx == 2 && r1.value().stripe_slot == 1,
                "slot 2 maps to 8-way lane 1");

    // Wide HPC tier: [512 MiB, +inf), 64-way parallel striping on 64 MiB slots
    const std::uint64_t off_large = 512ULL * 1024ULL * 1024ULL + 64ULL * 1024ULL * 1024ULL * 3 + 4096;
    auto r2 = ffsys::data::PflLayoutEngine::Resolve(policy, off_large);
    unit::check(r2.ok() && r2.value().logical_chunk_idx == 11 && r2.value().stripe_slot == 3,
                "slot 11 maps to 64-way lane 3");
    unit::check(r2.value().offset_in_stripe == 4096, "offset in stripe mismatch");

    // Cross-slot range split across [60 MiB, 68 MiB) must break cleanly at 64 MiB boundary
    auto spans = ffsys::data::PflLayoutEngine::SplitRange(
        policy, 60ULL * 1024ULL * 1024ULL, 8ULL * 1024ULL * 1024ULL);
    unit::check(spans.ok() && spans.value().size() == 2, "cross-64MiB range splits into 2 spans");
    unit::check(spans.value()[0].length == 4ULL * 1024ULL * 1024ULL && spans.value()[0].location.logical_chunk_idx == 0,
                "first span ends at 64 MiB");
    unit::check(spans.value()[1].length == 4ULL * 1024ULL * 1024ULL && spans.value()[1].location.logical_chunk_idx == 1,
                "second span starts at slot 1");
}

void TestExtentOverlapAndHoles() {
    // File size 10000:
    //   [0, 1000)    -> Hole
    //   [1000, 6000) -> Chunk A (gen=1, chunk_off=0)
    //   [2500, 4000) -> Chunk B (gen=2, chunk_off=100) overwrites middle of A
    //   [6000, 8000) -> Hole
    //   [8000, 9500) -> Chunk C (gen=3, chunk_off=0)
    //   [9500,10000) -> Hole
    std::vector<ffsys::Extent> extents = {
        {.file_offset = 1000, .length = 5000, .commit_gen = 1, .chunk_id = "chunkA", .chunk_offset = 0},
        {.file_offset = 2500, .length = 1500, .commit_gen = 2, .chunk_id = "chunkB", .chunk_offset = 100},
        {.file_offset = 8000, .length = 1500, .commit_gen = 3, .chunk_id = "chunkC", .chunk_offset = 0},
    };

    const auto segs = ffsys::data::ExtentMap::ResolveRead(extents, 0, 10000, 10000);
    unit::check(segs.size() == 7, "expected 7 resolved read segments");

    unit::check(segs[0].is_hole && segs[0].file_offset == 0 && segs[0].length == 1000, "seg0 hole");
    unit::check(!segs[1].is_hole && segs[1].chunk_id == "chunkA" && segs[1].chunk_offset == 0 && segs[1].length == 1500, "seg1 A prefix");
    unit::check(!segs[2].is_hole && segs[2].chunk_id == "chunkB" && segs[2].chunk_offset == 100 && segs[2].length == 1500, "seg2 B overwrite");
    unit::check(!segs[3].is_hole && segs[3].chunk_id == "chunkA" && segs[3].chunk_offset == 3000 && segs[3].length == 2000, "seg3 A suffix");
    unit::check(segs[4].is_hole && segs[4].file_offset == 6000 && segs[4].length == 2000, "seg4 mid hole");
    unit::check(!segs[5].is_hole && segs[5].chunk_id == "chunkC" && segs[5].length == 1500, "seg5 C");
    unit::check(segs[6].is_hole && segs[6].file_offset == 9500 && segs[6].length == 500, "seg6 tail hole");

    // Truncate to 3000 drops chunk C and trims A & B
    const auto trimmed = ffsys::data::ExtentMap::Truncate(extents, 3000);
    unit::check(trimmed.size() == 2, "truncate should drop extents beyond EOF");
    unit::check(trimmed[0].length == 2000 && trimmed[1].length == 500, "truncate should clamp crossing extents");

    // Compaction evaluation detects high dead ratio when full overwrite happens
    std::vector<ffsys::Extent> overwritten = {
        {.file_offset = 0, .length = 4096, .commit_gen = 1, .chunk_id = "old"},
        {.file_offset = 0, .length = 4096, .commit_gen = 2, .chunk_id = "new"},
    };
    const auto advice = ffsys::data::ExtentMap::EvaluateCompaction(overwritten, 4096, 32, 0.30);
    unit::check(advice.recommended && advice.dead_ratio >= 0.49, "50% dead bytes must trigger compaction");

    // Zero-shadow hole extent with higher commit_gen suppresses older physical data.
    std::vector<ffsys::Extent> punched = {
        {.file_offset = 0, .length = 16384, .commit_gen = 1, .chunk_id = "c0", .chunk_offset = 0},
        {.file_offset = 4096, .length = 4096, .commit_gen = 2, .is_hole = true},
    };
    const auto psegs = ffsys::data::ExtentMap::ResolveRead(punched, 0, 16384, 16384);
    unit::check(psegs.size() == 3, "punch hole should produce 3 segments");
    unit::check(!psegs[0].is_hole && psegs[0].length == 4096, "prefix intact");
    unit::check(psegs[1].is_hole && psegs[1].file_offset == 4096 && psegs[1].length == 4096,
                "punched middle must resolve as hole");
    unit::check(!psegs[2].is_hole && psegs[2].chunk_offset == 8192 && psegs[2].length == 8192,
                "suffix intact");

    // SplitToLogicalSlots never allows an extent to cross a 64 MiB slot boundary.
    ffsys::Extent spanning{
        .file_offset = 60ULL * 1024ULL * 1024ULL,
        .length = 10ULL * 1024ULL * 1024ULL,
        .chunk_id = "big",
        .chunk_offset = 1024,
    };
    const auto split = ffsys::data::ExtentMap::SplitToLogicalSlots(spanning);
    unit::check(split.size() == 2, "spanning 64MiB boundary must split into 2 pieces");
    unit::check(split[0].logical_chunk_idx == 0 && split[0].length == 4ULL * 1024ULL * 1024ULL &&
                    split[0].chunk_offset == 1024,
                "slot 0 piece");
    unit::check(split[1].logical_chunk_idx == 1 &&
                    split[1].file_offset == 64ULL * 1024ULL * 1024ULL &&
                    split[1].length == 6ULL * 1024ULL * 1024ULL &&
                    split[1].chunk_offset == 1024 + 4ULL * 1024ULL * 1024ULL,
                "slot 1 piece");
}

}  // namespace

int main() {
    return unit::run({
        {"DefaultPflResolution", TestDefaultPflResolution},
        {"ExtentOverlapAndHoles", TestExtentOverlapAndHoles},
    });
}
