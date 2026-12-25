#include "worker/maintenance_worker.hpp"

#include "common/metrics.hpp"
#include "data/extent_map.hpp"

#include <algorithm>
#include <cstring>
#include <unistd.h>

namespace ffsys::worker {

MaintenanceWorker::MaintenanceWorker(meta::MetaEngine& meta,
                                     backend::IChunkEngine& chunks,
                                     data::FileDataEngine& data,
                                     MaintenanceOptions opts)
    : meta_(meta), chunks_(chunks), data_(data), opts_(opts) {
    static std::atomic<std::uint64_t> g_worker_seq{1};
    const auto now_ns = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    instance_id_ = std::to_string(static_cast<std::uint64_t>(::getpid())) + "-" +
                   std::to_string(now_ns) + "-" +
                   std::to_string(g_worker_seq.fetch_add(1, std::memory_order_relaxed));
}

MaintenanceWorker::~MaintenanceWorker() {
    Stop();
}

void MaintenanceWorker::WatchInode(Ino ino) {
    std::lock_guard<std::mutex> lock(mu_);
    if (std::find(watched_inos_.begin(), watched_inos_.end(), ino) == watched_inos_.end()) {
        watched_inos_.push_back(ino);
    }
}

Result<bool> MaintenanceWorker::CompactFile(Ino ino, bool force) {
    return RewriteFileToTier(ino, opts_.compaction_tier, force, "compact");
}

Result<bool> MaintenanceWorker::TierFileToColdEc(Ino ino) {
    auto segs_res = meta_.ListSegments(ino);
    if (!segs_res) return segs_res.status();
    bool has_non_ec = false;
    for (const auto& s : segs_res.value()) {
        if (s.tier != SpaceTier::kColdEc) {
            has_non_ec = true;
            break;
        }
    }
    if (!segs_res.value().empty() && !has_non_ec) {
        return false;  // Already tiered to Cold EC Space.
    }
    return RewriteFileToTier(ino, SpaceTier::kColdEc, true, "tier-ec");
}

Result<bool> MaintenanceWorker::MaybeSplitDirectory(Ino dir_ino,
                                                    std::uint32_t split_threshold,
                                                    std::uint32_t target_shards) {
    auto attr = meta_.GetAttr(dir_ino);
    if (!attr) return attr.status();
    if (attr.value().type != FileType::kDirectory) {
        return Status::Error(ErrorCode::kNotDirectory, "target is not a directory");
    }
    if (attr.value().dir_shard_count >= target_shards &&
        attr.value().dir_shard_state == DirShardState::kStable) {
        return false;
    }
    auto entries = meta_.Readdir(dir_ino);
    if (!entries) return entries.status();
    if (entries.value().size() < split_threshold &&
        attr.value().dir_shard_state == DirShardState::kStable) {
        return false;
    }
    if (auto st = meta_.SplitDirectory(dir_ino, target_shards); !st) return st;
    return true;
}

Result<bool> MaintenanceWorker::RewriteFileToTier(Ino ino,
                                                  SpaceTier target_tier,
                                                  bool force,
                                                  std::string_view tag) {
    auto attr_res = meta_.GetAttr(ino);
    if (!attr_res) return attr_res.status();
    const InodeAttr& attr = attr_res.value();
    if (attr.type != FileType::kRegular || attr.layout_type == LayoutType::kInline || attr.size == 0) {
        return false;
    }

    auto old_exts_res = meta_.ListExtents(ino);
    if (!old_exts_res) return old_exts_res.status();
    const auto& old_exts = old_exts_res.value();
    auto segs_res = meta_.ListSegments(ino);
    if (!segs_res) return segs_res.status();

    if (!force && old_exts.size() < opts_.min_extents_to_compact && segs_res.value().size() <= 1) {
        return false;
    }

    // Resolve live non-hole ranges across [0, attr.size).
    const auto resolved = data::ExtentMap::ResolveRead(old_exts, 0, attr.size, attr.size);
    struct LiveRange {
        std::uint64_t offset = 0;
        std::uint64_t length = 0;
    };
    const std::uint64_t slot_size =
        (attr.stripe_size >= kMinStripeSize && attr.stripe_size <= kMaxStripeSize)
            ? attr.stripe_size
            : kLogicalChunkSize;
    std::vector<LiveRange> merged_ranges;
    for (const auto& seg : resolved) {
        if (seg.is_hole || seg.length == 0) continue;
        // Split each live range cleanly along the file's logical chunk slot boundaries and merge
        // adjacent non-hole subranges within the same slot.
        std::uint64_t cur = seg.file_offset;
        std::uint64_t rem = seg.length;
        while (rem > 0) {
            const std::uint64_t slot_idx = cur / slot_size;
            const std::uint64_t slot_end = (slot_idx + 1) * slot_size;
            const std::uint64_t take = std::min(rem, slot_end - cur);
            if (!merged_ranges.empty() &&
                merged_ranges.back().offset + merged_ranges.back().length == cur &&
                (merged_ranges.back().offset / slot_size) == slot_idx) {
                merged_ranges.back().length += take;
            } else {
                merged_ranges.push_back(LiveRange{.offset = cur, .length = take});
            }
            cur += take;
            rem -= take;
        }
    }

    if (merged_ranges.empty()) {
        // File is all zeros/holes: atomically drop old extents and reclaim all sealed segments!
        if (auto st = meta_.ReplaceExtentsForCompaction(ino, attr.next_extent_gen, old_exts, {});
            !st) {
            return st;
        }
        (void)meta_.ReclaimUnreferencedSealedSegments(ino);
        return true;
    }

    // Create ONE clean target Segment Blob on target_tier for all merged live slot ranges.
    const std::uint64_t op_id = seq_.fetch_add(1, std::memory_order_relaxed);
    const std::string blob_name = "ffs-" + std::string(tag) + "-" + std::to_string(ino) + "-" +
                                  instance_id_ + "-" + std::to_string(op_id);
    const std::string req_id =
        "ffs-" + std::string(tag) + "-req-" + instance_id_ + "-" + std::to_string(op_id);
    const std::uint32_t initial_chunks =
        static_cast<std::uint32_t>(std::min<std::size_t>(merged_ranges.size(), 1024U));

    if (auto st = meta_.RecordSegmentIntent(ino, SegmentIntent{
                                                     .blob_name = blob_name,
                                                     .tier = target_tier,
                                                     .owner_session_id = "maintenance-worker",
                                                 });
        !st) {
        return st;
    }

    auto created = chunks_.CreateBlob(target_tier, blob_name, initial_chunks, req_id);
    if (!created) {
        (void)meta_.ClearSegmentIntent(ino, blob_name);
        return created.status();
    }

    const std::uint64_t compact_blob_id = created.value().blob_seq_id;
    const SpaceId compact_space_id = created.value().space_id;
    std::vector<backend::AllocatedChunk> chunk_pool = std::move(created.value().chunks);
    std::size_t chunk_cursor = 0;

    if (auto st = meta_.RegisterSegment(ino, FileSegment{
                                                 .blob_seq_id = compact_blob_id,
                                                 .space_id = compact_space_id,
                                                 .tier = target_tier,
                                                 .blob_name = blob_name,
                                                 .owner_session_id = "maintenance-worker",
                                                 .allocated_chunks = chunk_pool.size(),
                                                 .state = SegmentState::kActive,
                                             });
        !st) {
        (void)chunks_.DeleteBlob(compact_blob_id);
        (void)meta_.ClearSegmentIntent(ino, blob_name);
        return st;
    }

    std::vector<Extent> new_extents;
    new_extents.reserve(merged_ranges.size());
    for (const auto& lr : merged_ranges) {
        if (chunk_cursor >= chunk_pool.size()) {
            const std::uint32_t need = static_cast<std::uint32_t>(
                std::min<std::size_t>(merged_ranges.size() - new_extents.size(), 1024U));
            auto more = chunks_.AllocateMoreChunks(
                compact_blob_id, need, req_id + "-more-" + std::to_string(chunk_cursor));
            if (!more) {
                (void)meta_.SealSegment(ino, compact_blob_id, chunk_pool.size());
                (void)meta_.ReclaimUnreferencedSealedSegments(ino);
                return more.status();
            }
            for (auto& c : more.value()) chunk_pool.push_back(std::move(c));
        }
        const auto& ch = chunk_pool[chunk_cursor++];
        if (auto st = chunks_.CreateChunk(ch); !st) {
            (void)meta_.SealSegment(ino, compact_blob_id, chunk_pool.size());
            (void)meta_.ReclaimUnreferencedSealedSegments(ino);
            return st;
        }

        // Stream live data from old extents into new clean chunk in <= max_rpc_bytes slices.
        std::uint64_t copied = 0;
        while (copied < lr.length) {
            const std::size_t take = static_cast<std::size_t>(
                std::min<std::uint64_t>(opts_.max_rpc_bytes, lr.length - copied));
            auto read_buf = data_.Read(ino, lr.offset + copied, take);
            if (!read_buf || read_buf.value().size() != take) {
                (void)meta_.SealSegment(ino, compact_blob_id, chunk_pool.size());
                (void)meta_.ReclaimUnreferencedSealedSegments(ino);
                return !read_buf ? read_buf.status()
                                 : Status::Error(ErrorCode::kIoError, "short read during compaction");
            }
            auto app = chunks_.Append(ch.chunk_id, copied, read_buf.value());
            if (!app) {
                (void)meta_.SealSegment(ino, compact_blob_id, chunk_pool.size());
                (void)meta_.ReclaimUnreferencedSealedSegments(ino);
                return app.status();
            }
            copied += take;
        }
        auto frz = chunks_.FreezeChunk(ch.chunk_id, lr.length);
        if (!frz) {
            (void)meta_.SealSegment(ino, compact_blob_id, chunk_pool.size());
            (void)meta_.ReclaimUnreferencedSealedSegments(ino);
            return frz.status();
        }

        new_extents.push_back(Extent{
            .file_offset = lr.offset,
            .length = lr.length,
            .commit_gen = 0,
            .chunk_id = ch.chunk_id,
            .chunk_offset = 0,
            .blob_seq_id = compact_blob_id,
            .space_id = compact_space_id,
            .state = ChunkState::kFrozen,
            .crc32c = 0,
            .packed = false,
            .is_hole = false,
            .logical_chunk_idx = lr.offset / slot_size,
        });
    }

    (void)meta_.SealSegment(ino, compact_blob_id, chunk_pool.size());

    // Atomically swap extent map only if no concurrent writer committed while compacting.
    Status swap_st =
        meta_.ReplaceExtentsForCompaction(ino, attr.next_extent_gen, old_exts, std::move(new_extents));
    if (!swap_st) {
        // Concurrent write raced with compaction: clean up our unused compacted Segment Blob.
        (void)meta_.ReclaimUnreferencedSealedSegments(ino);
        return swap_st;
    }

    (void)meta_.ReclaimUnreferencedSealedSegments(ino);
    return true;
}

Result<MaintenanceReport> MaintenanceWorker::RunOnce(const std::vector<Ino>& candidate_inos) {
    MaintenanceReport report;
    auto rec_intents = meta_.RecoverPendingIntents();
    if (!rec_intents) return rec_intents.status();
    report.recovered_intents = rec_intents.value();

    std::vector<Ino> targets = candidate_inos;
    {
        std::lock_guard<std::mutex> lock(mu_);
        for (Ino ino : watched_inos_) {
            if (std::find(targets.begin(), targets.end(), ino) == targets.end()) {
                targets.push_back(ino);
            }
        }
    }

    for (Ino ino : targets) {
        auto seg_int = meta_.RecoverAbandonedSegmentIntents(ino, chunks_);
        if (seg_int.ok()) report.recovered_seg_intents += seg_int.value();

        auto cmp = CompactFile(ino, false);
        if (cmp.ok() && cmp.value()) ++report.compacted_files;

        auto recl = meta_.ReclaimUnreferencedSealedSegments(ino);
        if (recl.ok()) report.reclaimed_segments += recl.value();
    }

    auto drained = meta_.DrainPendingBlobGcs(chunks_);
    if (!drained) return drained.status();
    report.deleted_blobs = drained.value();
    if (report.deleted_blobs > 0) {
        metrics::MetricsRegistry::Global().gc_deleted_blobs.fetch_add(
            report.deleted_blobs, std::memory_order_relaxed);
    }
    return report;
}

Result<FsckReport> MaintenanceWorker::Fsck(bool repair) {
    FsckReport report;
    auto root = meta_.GetAttr(kRootIno);
    if (!root.ok() || root.value().type != FileType::kDirectory) {
        report.root_ok = false;
        report.warnings.push_back("root inode missing or not a directory");
    } else {
        report.root_ok = true;
    }

    auto blobs = meta_.ListPendingBlobGcs();
    if (!blobs) return blobs.status();
    report.pending_blob_gcs = blobs.value().size();
    if (report.pending_blob_gcs > 0) {
        report.warnings.push_back("pending_blob_gcs=" + std::to_string(report.pending_blob_gcs));
    }

    auto orphans = meta_.ListPendingOrphanGcs();
    if (!orphans) return orphans.status();
    report.pending_orphan_inos = orphans.value().size();
    if (report.pending_orphan_inos > 0) {
        report.warnings.push_back("pending_orphan_inos=" +
                                  std::to_string(report.pending_orphan_inos));
    }

    if (repair) {
        auto maint = RunOnce();
        if (!maint) return maint.status();
        report.repaired_intents = maint.value().recovered_intents;
        report.repaired_blobs = maint.value().deleted_blobs;
    }
    return report;
}

void MaintenanceWorker::Start() {
    std::lock_guard<std::mutex> lock(mu_);
    if (running_) return;
    running_ = true;
    bg_thread_ = std::thread([this]() {
        std::unique_lock<std::mutex> lk(mu_);
        while (running_) {
            lk.unlock();
            (void)RunOnce();
            lk.lock();
            if (!running_) break;
            cv_.wait_for(lk, opts_.poll_interval, [this]() { return !running_; });
        }
    });
}

void MaintenanceWorker::Stop() {
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (!running_) return;
        running_ = false;
    }
    cv_.notify_all();
    if (bg_thread_.joinable()) {
        bg_thread_.join();
    }
}

}  // namespace ffsys::worker
