#pragma once

#include "backend/interfaces.hpp"
#include "client/file_data_engine.hpp"
#include "common/buffer_pool.hpp"
#include "common/status.hpp"
#include "common/types.hpp"
#include "meta/meta_engine.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <thread>
#include <vector>

namespace ffsys::worker {

struct MaintenanceOptions {
    std::chrono::milliseconds poll_interval{2000};
    std::size_t min_extents_to_compact = 4;
    std::size_t max_rpc_bytes = 8ULL * 1024ULL * 1024ULL;
    SpaceTier compaction_tier = SpaceTier::kHotReplica;
};

struct MaintenanceReport {
    std::size_t recovered_intents = 0;
    std::size_t recovered_seg_intents = 0;
    std::size_t compacted_files = 0;
    std::size_t reclaimed_segments = 0;
    std::size_t deleted_blobs = 0;
};

// Stateless background maintenance worker for M1/M2:
//   - Rolls forward / rolls back unfinished cross-directory Rename intents
//   - Reclaims abandoned Segment Blob creation intents (crash safety)
//   - Compacts fragmented multi-extent / multi-segment files into a single clean Segment Blob
//   - Reclaims unreferenced SEALED Segment Blobs and drains physical DeleteBlob GC queue
class MaintenanceWorker {
public:
    MaintenanceWorker(meta::MetaEngine& meta,
                      backend::IChunkEngine& chunks,
                      data::FileDataEngine& data,
                      MaintenanceOptions opts = {});
    ~MaintenanceWorker();

    MaintenanceWorker(const MaintenanceWorker&) = delete;
    MaintenanceWorker& operator=(const MaintenanceWorker&) = delete;

    // Compacts a single regular file into 1 clean Segment Blob if fragmented.
    // Returns true if compacted, false if skipped (not fragmented / inline / empty).
    Result<bool> CompactFile(Ino ino, bool force = false);

    // Runs one full maintenance cycle synchronously (great for tests & CLI fsck/gc).
    Result<MaintenanceReport> RunOnce(const std::vector<Ino>& candidate_inos = {});

    // Starts / stops the background maintenance loop thread.
    void Start();
    void Stop();

    // Registers an inode as a candidate for background compaction/intent checks.
    void WatchInode(Ino ino);

private:
    meta::MetaEngine& meta_;
    backend::IChunkEngine& chunks_;
    data::FileDataEngine& data_;
    MaintenanceOptions opts_;
    std::string instance_id_;

    std::atomic<std::uint64_t> seq_{1};
    std::mutex mu_;
    std::condition_variable cv_;
    bool running_ = false;
    std::thread bg_thread_;
    std::vector<Ino> watched_inos_;
};

}  // namespace ffsys::worker
