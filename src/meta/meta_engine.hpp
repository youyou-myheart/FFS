#pragma once

#include "backend/interfaces.hpp"
#include "common/status.hpp"
#include "common/types.hpp"

#include <atomic>
#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

namespace ffsys::meta {

struct FormatOptions {
    std::string fs_name = "default";
    std::uint64_t inline_max_bytes = kDefaultInlineMaxBytes;
    std::uint32_t dir_split_threshold = kDefaultDirSplitThreshold;
    ConsistencyMode default_consistency = ConsistencyMode::kCto;
};

// Core POSIX metadata state machine built strictly on single-route-key CAS
// (avoiding cross-shard transactions on all hot paths).
class MetaEngine {
public:
    explicit MetaEngine(backend::IMetaStore& store, std::string client_id = "client-0");

    Status Format(const FormatOptions& opts);

    Result<InodeAttr> GetAttr(Ino ino);
    Result<Dentry> Lookup(Ino parent_ino, std::string_view name);
    Result<std::vector<Dentry>> Readdir(Ino dir_ino);

    Result<InodeAttr> Mkdir(Ino parent_ino, std::string_view name, std::uint32_t mode = 0755);
    Result<InodeAttr> Create(Ino parent_ino, std::string_view name, std::uint32_t mode = 0644);
    Result<InodeAttr> Symlink(Ino parent_ino, std::string_view name, std::string_view target);
    Result<std::string> Readlink(Ino ino);

    Status Link(Ino target_ino, Ino dst_parent_ino, std::string_view dst_name);
    Status Unlink(Ino parent_ino, std::string_view name);
    Status Rmdir(Ino parent_ino, std::string_view name);

    // Same-dir same-bucket: single-group atomic CAS (1 RTT).
    // Cross-dir / cross-bucket: crash-recoverable 6-step Intent state machine.
    Status Rename(Ino src_parent, std::string_view src_name,
                  Ino dst_parent, std::string_view dst_name);

    // Inline small-file data stored directly in ino:<ino>/inline (<= 64 KiB).
    Status PutInline(Ino ino, std::string_view data);
    Result<std::string> GetInline(Ino ino);

    // Extent commits and logical truncation within ino:<ino>.
    Result<Gen> CommitExtent(Ino ino, Extent extent, std::uint64_t new_file_size);
    Result<std::vector<Extent>> ListExtents(Ino ino);
    Status Truncate(Ino ino, std::uint64_t new_size);

private:
    Result<Ino> AllocateIno();
    std::string NextRequestId(std::string_view tag);
    static std::uint64_t NowNs();

    Status CreateInodeAndDentry(Ino parent_ino,
                                std::string_view name,
                                FileType type,
                                std::uint32_t mode,
                                std::optional<std::string_view> symlink_target,
                                InodeAttr* out_attr);
    Status DecrementNlink(Ino ino);
    Status AdjustNlink(Ino ino, std::int32_t delta, bool reject_directory);
    Status RenameSameBucket(Ino dir_ino, std::uint32_t bucket,
                            std::string_view src_name, std::string_view dst_name);
    Status RenameCrossGroup(Ino src_parent, std::uint32_t src_bucket, std::string_view src_name,
                            Ino dst_parent, std::uint32_t dst_bucket, std::string_view dst_name);

    backend::IMetaStore& store_;
    std::string client_id_;
    std::atomic<std::uint64_t> req_seq_{1};

    // Client-local batched Inode ID range allocator (4096 IDs per superblock CAS).
    std::mutex ino_mu_;
    Ino ino_next_ = 0;
    Ino ino_limit_ = 0;
};

}  // namespace ffsys::meta
