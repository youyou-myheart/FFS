#include "data/extent_map.hpp"

#include <algorithm>

namespace ffsys::data {

std::vector<Extent> ExtentMap::SplitToLogicalSlots(const Extent& ext,
                                                   std::uint64_t logical_slot_size) {
    if (ext.length == 0 || logical_slot_size == 0) {
        return {};
    }
    std::vector<Extent> parts;
    std::uint64_t cur_off = ext.file_offset;
    std::uint64_t cur_chunk_off = ext.chunk_offset;
    std::uint64_t remaining = ext.length;
    while (remaining > 0) {
        const std::uint64_t slot_idx = cur_off / logical_slot_size;
        const std::uint64_t slot_end = (slot_idx + 1) * logical_slot_size;
        const std::uint64_t take = std::min(remaining, slot_end - cur_off);

        Extent piece = ext;
        piece.file_offset = cur_off;
        piece.length = take;
        piece.logical_chunk_idx = slot_idx;
        if (!piece.is_hole) {
            piece.chunk_offset = cur_chunk_off;
        } else {
            piece.chunk_id.clear();
            piece.chunk_offset = 0;
        }
        parts.push_back(std::move(piece));

        cur_off += take;
        cur_chunk_off += take;
        remaining -= take;
    }
    return parts;
}

std::vector<ReadSegment> ExtentMap::ResolveRead(const std::vector<Extent>& extents,
                                                std::uint64_t read_offset,
                                                std::uint64_t read_length,
                                                std::uint64_t file_size) {
    if (read_length == 0 || read_offset >= file_size) {
        return {};
    }
    const std::uint64_t clamped_end =
        std::min(file_size, read_offset + std::min(read_length, file_size - read_offset));

    // Collect all boundary points inside [read_offset, clamped_end].
    std::vector<std::uint64_t> points;
    points.reserve(extents.size() * 2 + 2);
    points.push_back(read_offset);
    points.push_back(clamped_end);

    std::vector<const Extent*> overlapping;
    overlapping.reserve(extents.size());
    for (const auto& ext : extents) {
        if (ext.length == 0) continue;
        const std::uint64_t ext_start = ext.file_offset;
        const std::uint64_t ext_end = ext.file_offset + ext.length;
        if (ext_end <= read_offset || ext_start >= clamped_end) continue;
        overlapping.push_back(&ext);
        points.push_back(std::max(ext_start, read_offset));
        points.push_back(std::min(ext_end, clamped_end));
    }

    std::sort(points.begin(), points.end());
    points.erase(std::unique(points.begin(), points.end()), points.end());

    std::vector<ReadSegment> out;
    for (std::size_t i = 0; i + 1 < points.size(); ++i) {
        const std::uint64_t seg_start = points[i];
        const std::uint64_t seg_end = points[i + 1];
        if (seg_start >= seg_end) continue;

        const Extent* winner = nullptr;
        for (const Extent* ext : overlapping) {
            const std::uint64_t ext_start = ext->file_offset;
            const std::uint64_t ext_end = ext->file_offset + ext->length;
            if (ext_start <= seg_start && seg_end <= ext_end) {
                if (winner == nullptr || ext->commit_gen > winner->commit_gen) {
                    winner = ext;
                }
            }
        }

        ReadSegment seg;
        seg.file_offset = seg_start;
        seg.length = seg_end - seg_start;
        if (winner == nullptr || winner->is_hole) {
            seg.is_hole = true;
            if (winner != nullptr) {
                seg.commit_gen = winner->commit_gen;
            }
        } else {
            seg.is_hole = false;
            seg.chunk_id = winner->chunk_id;
            seg.chunk_offset = winner->chunk_offset + (seg_start - winner->file_offset);
            seg.commit_gen = winner->commit_gen;
            seg.chunk_state = winner->state;
        }

        // Merge adjacent compatible segments (holes or contiguous reads on same chunk).
        if (!out.empty()) {
            auto& prev = out.back();
            const bool contiguous = (prev.file_offset + prev.length == seg.file_offset);
            if (contiguous && prev.is_hole && seg.is_hole) {
                prev.length += seg.length;
                continue;
            }
            if (contiguous && !prev.is_hole && !seg.is_hole &&
                prev.chunk_id == seg.chunk_id &&
                prev.commit_gen == seg.commit_gen &&
                prev.chunk_offset + prev.length == seg.chunk_offset) {
                prev.length += seg.length;
                continue;
            }
        }
        out.push_back(std::move(seg));
    }

    return out;
}

std::vector<Extent> ExtentMap::Truncate(const std::vector<Extent>& extents,
                                        std::uint64_t new_size) {
    std::vector<Extent> result;
    result.reserve(extents.size());
    for (const auto& ext : extents) {
        if (ext.length == 0 || ext.file_offset >= new_size) {
            continue;
        }
        Extent copy = ext;
        if (copy.file_offset + copy.length > new_size) {
            copy.length = new_size - copy.file_offset;
        }
        result.push_back(std::move(copy));
    }
    return result;
}

CompactionAdvice ExtentMap::EvaluateCompaction(const std::vector<Extent>& extents,
                                               std::uint64_t file_size,
                                               std::size_t fragment_threshold,
                                               double dead_ratio_threshold) {
    CompactionAdvice advice;
    advice.total_extents = extents.size();
    for (const auto& ext : extents) {
        if (!ext.is_hole) {
            advice.physical_bytes += ext.length;
        }
    }

    const auto live = ResolveRead(extents, 0, file_size, file_size);
    for (const auto& seg : live) {
        if (!seg.is_hole) {
            advice.logical_bytes += seg.length;
        }
    }

    if (advice.physical_bytes > 0 && advice.physical_bytes >= advice.logical_bytes) {
        advice.dead_ratio =
            static_cast<double>(advice.physical_bytes - advice.logical_bytes) /
            static_cast<double>(advice.physical_bytes);
    }

    advice.recommended =
        (advice.total_extents >= fragment_threshold) ||
        (advice.physical_bytes > 0 && advice.dead_ratio >= dead_ratio_threshold);
    return advice;
}

}  // namespace ffsys::data
