#include "backend/memory_backend.hpp"

#include "common/encoding.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>

namespace ffsys::backend {

namespace {

bool StartsWith(std::string_view s, std::string_view prefix) {
    return s.size() >= prefix.size() && s.substr(0, prefix.size()) == prefix;
}

}  // namespace

std::string InMemoryMetaStore::FingerprintRequest(const ConditionalWriteRequest& req) {
    std::string fp;
    fp.append(req.route_key);
    fp.push_back('|');
    for (const auto& cmp : req.compares) {
        fp.append("C:");
        fp.append(cmp.key);
        fp.push_back(':');
        if (cmp.expected_exists.has_value()) {
            fp.push_back(*cmp.expected_exists ? '1' : '0');
        }
        fp.push_back(':');
        if (cmp.expected_value.has_value()) {
            fp.append(*cmp.expected_value);
        }
        fp.push_back(';');
    }
    for (const auto& mut : req.mutations) {
        fp.append(mut.op == KvMutation::Op::kPut ? "P:" : "D:");
        fp.append(mut.key);
        fp.push_back('=');
        fp.append(mut.value);
        fp.push_back(';');
    }
    return fp;
}

Result<KvGetResponse> InMemoryMetaStore::Get(std::string_view route_key,
                                             std::string_view key,
                                             bool /*allow_stale*/) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = groups_.find(std::string(route_key));
    if (it == groups_.end()) {
        return KvGetResponse{.value = std::nullopt, .group_revision = 0};
    }
    const auto& group = it->second;
    auto kv_it = group.kv.find(std::string(key));
    if (kv_it == group.kv.end()) {
        return KvGetResponse{.value = std::nullopt, .group_revision = group.revision};
    }
    return KvGetResponse{.value = kv_it->second, .group_revision = group.revision};
}

Result<KvScanResponse> InMemoryMetaStore::Scan(const KvScanRequest& req) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = groups_.find(req.route_key);
    if (it == groups_.end()) {
        if (req.expected_group_revision.has_value() && *req.expected_group_revision != 0) {
            return Status::Error(ErrorCode::kConflict, "group revision mismatch");
        }
        return KvScanResponse{.entries = {}, .next_after_key = std::nullopt, .group_revision = 0};
    }

    const auto& group = it->second;
    if (req.expected_group_revision.has_value() &&
        *req.expected_group_revision != group.revision) {
        return Status::Error(ErrorCode::kConflict, "group revision changed during scan");
    }

    std::vector<KvEntry> matched;
    for (const auto& [k, v] : group.kv) {
        if (!req.prefix.empty() && !StartsWith(k, req.prefix)) continue;
        if (!req.start_key.empty() && k < req.start_key) continue;
        if (!req.end_key.empty() && k >= req.end_key) continue;
        matched.push_back(KvEntry{k, v});
    }

    if (req.reverse) {
        std::reverse(matched.begin(), matched.end());
    }

    KvScanResponse resp;
    resp.group_revision = group.revision;
    const std::uint32_t limit = req.limit == 0 ? 256U : std::min<std::uint32_t>(req.limit, 1024U);

    for (const auto& entry : matched) {
        if (req.after_key.has_value()) {
            if (!req.reverse && entry.key <= *req.after_key) continue;
            if (req.reverse && entry.key >= *req.after_key) continue;
        }
        if (resp.entries.size() >= limit) {
            resp.next_after_key = resp.entries.back().key;
            break;
        }
        resp.entries.push_back(entry);
    }

    return resp;
}

Result<ConditionalWriteResponse> InMemoryMetaStore::ConditionalWrite(
    const ConditionalWriteRequest& req) {
    if (req.route_key.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "route_key is required");
    }
    if (req.request_id.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "request_id is required for ConditionalWrite");
    }
    if (req.compares.size() + req.mutations.size() > 4090U) {
        return Status::Error(ErrorCode::kInvalidArgument, "exceeds FStore 4090 op batch limit");
    }

    std::lock_guard<std::mutex> lock(mu_);
    auto& group = groups_[req.route_key];
    const std::string fp = FingerprintRequest(req);

    if (auto rec_it = group.receipts.find(req.request_id); rec_it != group.receipts.end()) {
        if (rec_it->second.fingerprint != fp) {
            return Status::Error(ErrorCode::kConflict, "request_id reused with different payload");
        }
        return rec_it->second.response;
    }

    if (req.lease_guard.has_value()) {
        const auto& guard = *req.lease_guard;
        auto lease_it = group.leases.find(guard.lease_id);
        if (lease_it == group.leases.end() || !lease_it->second.active ||
            lease_it->second.generation != guard.generation ||
            lease_it->second.session_id != guard.session_id) {
            return Status::Error(ErrorCode::kStale, "lease_guard invalid or revoked");
        }
    }

    ConditionalWriteResponse resp;
    resp.matched = true;
    for (const auto& cmp : req.compares) {
        auto kv_it = group.kv.find(cmp.key);
        const bool exists = (kv_it != group.kv.end());
        if (cmp.expected_exists.has_value() && exists != *cmp.expected_exists) {
            resp.matched = false;
            resp.failed_key = cmp.key;
            break;
        }
        if (cmp.expected_value.has_value()) {
            if (!exists || kv_it->second != *cmp.expected_value) {
                resp.matched = false;
                resp.failed_key = cmp.key;
                break;
            }
        }
    }

    resp.lsn = next_lsn_++;
    if (resp.matched) {
        ++group.revision;
        for (const auto& mut : req.mutations) {
            if (mut.op == KvMutation::Op::kPut) {
                group.kv[mut.key] = mut.value;
            } else {
                group.kv.erase(mut.key);
            }
            group.kv_history.push_back(WatchEvent{
                .op = mut.op,
                .key = mut.key,
                .value = (mut.op == KvMutation::Op::kPut) ? mut.value : std::string{},
                .revision = group.revision,
            });
        }
        // Keep bounded history in memory for long-running tests.
        if (group.kv_history.size() > 4096) {
            group.kv_history.erase(group.kv_history.begin(),
                                   group.kv_history.begin() +
                                       static_cast<std::ptrdiff_t>(group.kv_history.size() - 2048));
        }
    }
    resp.group_revision = group.revision;
    group.receipts[req.request_id] = Receipt{fp, resp};
    if (resp.matched) {
        cv_.notify_all();
    }
    return resp;
}

Result<LeaseInfo> InMemoryMetaStore::GrantLease(std::string_view route_key,
                                                std::string_view session_id,
                                                std::uint64_t ttl_ms,
                                                std::string_view request_id) {
    if (route_key.empty() || session_id.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "route_key and session_id required");
    }
    std::lock_guard<std::mutex> lock(mu_);
    auto& group = groups_[std::string(route_key)];
    if (!request_id.empty()) {
        if (auto it = group.lease_req_ids.find(std::string(request_id));
            it != group.lease_req_ids.end()) {
            return group.leases.at(it->second);
        }
    }
    LeaseInfo info;
    info.lease_id = next_lease_id_++;
    info.generation = 1;
    info.session_id = std::string(session_id);
    info.ttl_ms = ttl_ms;
    info.active = true;
    group.leases[info.lease_id] = info;
    if (!request_id.empty()) {
        group.lease_req_ids[std::string(request_id)] = info.lease_id;
    }
    return info;
}

Status InMemoryMetaStore::RevokeLease(std::string_view route_key, const LeaseGuard& guard) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = groups_.find(std::string(route_key));
    if (it == groups_.end()) {
        return Status::Error(ErrorCode::kNotFound, "route_key not found");
    }
    auto lease_it = it->second.leases.find(guard.lease_id);
    if (lease_it == it->second.leases.end()) {
        return Status::Error(ErrorCode::kNotFound, "lease not found");
    }
    if (lease_it->second.generation != guard.generation ||
        lease_it->second.session_id != guard.session_id) {
        return Status::Error(ErrorCode::kConflict, "lease identity mismatch");
    }
    lease_it->second.active = false;
    cv_.notify_all();
    return Status::Ok();
}

Result<WatchResponse> InMemoryMetaStore::Watch(const WatchRequest& req) {
    if (req.route_key.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "Watch requires route_key");
    }
    std::unique_lock<std::mutex> lock(mu_);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(req.wait_ms);

    auto collect = [&]() -> std::vector<WatchEvent> {
        std::vector<WatchEvent> out;
        auto it = groups_.find(req.route_key);
        if (it == groups_.end()) return out;
        const auto& hist = (req.domain == WatchDomain::kNotifications) ? it->second.notify_history
                                                                       : it->second.kv_history;
        for (const auto& ev : hist) {
            if (ev.revision < req.from_revision) continue;
            if (!req.prefix.empty() && !ev.key.starts_with(req.prefix)) continue;
            out.push_back(ev);
            if (out.size() >= req.limit) break;
        }
        return out;
    };

    std::vector<WatchEvent> events = collect();
    while (events.empty() && std::chrono::steady_clock::now() < deadline) {
        cv_.wait_until(lock, deadline);
        events = collect();
    }

    WatchResponse resp;
    if (auto it = groups_.find(req.route_key); it != groups_.end()) {
        resp.revision = it->second.revision;
    }
    resp.next_revision = events.empty() ? std::max(req.from_revision, resp.revision + 1)
                                        : (events.back().revision + 1);
    resp.events = std::move(events);
    return resp;
}

Result<NotificationInfo> InMemoryMetaStore::BeginNotify(const BeginNotifyRequest& req) {
    if (req.route_key.empty() || req.topic.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "BeginNotify requires route_key and topic");
    }
    std::lock_guard<std::mutex> lock(mu_);
    auto& group = groups_[req.route_key];
    ++group.revision;

    NotificationInfo info;
    info.notify_id = "n-" + std::to_string(next_notify_seq_++);
    info.topic = req.topic;
    info.payload = req.payload;
    info.targets = req.targets;
    info.state = req.targets.empty() ? NotifyState::kComplete : NotifyState::kPending;
    info.revision = group.revision;
    group.notifications[info.notify_id] = info;
    // Publish on notify_history with key = topic + "|" + notify_id so Watch(kNotifications, prefix=topic) wakes up!
    group.notify_history.push_back(WatchEvent{
        .op = KvMutation::Op::kPut,
        .key = req.topic + "|" + info.notify_id,
        .value = req.payload,
        .revision = group.revision,
    });
    if (group.notify_history.size() > 2048) {
        group.notify_history.erase(group.notify_history.begin(),
                                   group.notify_history.begin() +
                                       static_cast<std::ptrdiff_t>(group.notify_history.size() - 1024));
    }
    cv_.notify_all();
    return info;
}

Result<NotificationInfo> InMemoryMetaStore::AckNotify(const AckNotifyRequest& req) {
    if (req.route_key.empty() || req.notify_id.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "AckNotify requires route_key and notify_id");
    }
    std::lock_guard<std::mutex> lock(mu_);
    auto git = groups_.find(req.route_key);
    if (git == groups_.end()) {
        return Status::Error(ErrorCode::kNotFound, "route_key not found");
    }
    auto nit = git->second.notifications.find(req.notify_id);
    if (nit == git->second.notifications.end()) {
        return Status::Error(ErrorCode::kNotFound, "notification not found");
    }
    auto& info = nit->second;
    if (std::find(info.acked_sessions.begin(), info.acked_sessions.end(), req.lease.session_id) ==
        info.acked_sessions.end()) {
        info.acked_sessions.push_back(req.lease.session_id);
    }
    if (info.acked_sessions.size() >= info.targets.size()) {
        info.state = NotifyState::kComplete;
    }
    ++git->second.revision;
    info.revision = git->second.revision;
    cv_.notify_all();
    return info;
}

Result<NotificationInfo> InMemoryMetaStore::GetNotify(std::string_view route_key,
                                                      std::string_view notify_id) {
    std::lock_guard<std::mutex> lock(mu_);
    auto git = groups_.find(std::string(route_key));
    if (git == groups_.end()) {
        return Status::Error(ErrorCode::kNotFound, "route_key not found");
    }
    auto nit = git->second.notifications.find(std::string(notify_id));
    if (nit == git->second.notifications.end()) {
        return Status::Error(ErrorCode::kNotFound, "notification not found");
    }
    return nit->second;
}

InMemoryChunkEngine::InMemoryChunkEngine(std::uint64_t default_chunk_capacity)
    : default_capacity_(default_chunk_capacity) {}

Result<CreatedBlob> InMemoryChunkEngine::CreateBlob(SpaceTier tier,
                                                    std::string_view blob_name,
                                                    std::uint32_t preallocate_chunks,
                                                    std::string_view request_id,
                                                    std::uint64_t chunk_size) {
    if (preallocate_chunks == 0 || preallocate_chunks > 1024U) {
        return Status::Error(ErrorCode::kInvalidArgument, "preallocate_chunks must be in 1..1024");
    }
    const std::uint64_t effective_cap = (chunk_size > 0) ? chunk_size : default_capacity_;
    std::lock_guard<std::mutex> lock(mu_);
    if (!request_id.empty()) {
        if (auto rit = create_receipts_.find(std::string(request_id)); rit != create_receipts_.end()) {
            return rit->second;
        }
    }
    const SpaceId space_id = static_cast<SpaceId>(tier) + 1U;
    const std::string scoped_name =
        blob_name.empty() ? std::string() : (std::to_string(space_id) + "/" + std::string(blob_name));
    if (!scoped_name.empty() && blob_by_name_.count(scoped_name) > 0) {
        return Status::Error(ErrorCode::kAlreadyExists, "blob_name already exists in this Space");
    }

    const std::uint64_t seq_id = next_blob_seq_++;
    ++total_blobs_created_;
    BlobRecord rec;
    rec.seq_id = seq_id;
    rec.space_id = space_id;
    rec.tier = tier;
    rec.blob_name = std::string(blob_name);
    rec.chunk_capacity = effective_cap;
    rec.next_cursor = 1;

    CreatedBlob created;
    created.blob_seq_id = seq_id;
    created.space_id = space_id;
    created.chunks.reserve(preallocate_chunks);
    for (std::uint32_t i = 0; i < preallocate_chunks; ++i) {
        const std::uint64_t idx = rec.next_cursor++;
        // Compose 32-char lowercase hex chunk id matching FStore's unified 128-bit
        // layout: shard:20 | local_seq:44 | space:8 | index:56.
        std::string id = EncodeFStoreChunkId128(1U, seq_id, static_cast<std::uint8_t>(space_id), idx);
        created.chunks.push_back(AllocatedChunk{
            .chunk_id = id,
            .blob_seq_id = seq_id,
            .space_id = space_id,
            .capacity = effective_cap,
        });
        rec.chunk_ids.push_back(std::move(id));
    }

    if (!scoped_name.empty()) {
        blob_by_name_[scoped_name] = seq_id;
    }
    blobs_[seq_id] = std::move(rec);
    if (!request_id.empty()) {
        create_receipts_[std::string(request_id)] = created;
    }
    return created;
}

Result<std::vector<AllocatedChunk>> InMemoryChunkEngine::AllocateMoreChunks(
    std::uint64_t blob_seq_id,
    std::uint32_t count,
    std::string_view request_id) {
    if (count == 0 || count > 1024U) {
        return Status::Error(ErrorCode::kInvalidArgument, "chunk count must be in 1..1024");
    }
    std::lock_guard<std::mutex> lock(mu_);
    auto bit = blobs_.find(blob_seq_id);
    if (bit == blobs_.end() || bit->second.deleted) {
        return Status::Error(ErrorCode::kNotFound, "blob not found or already deleted");
    }
    auto& rec = bit->second;
    if (!request_id.empty()) {
        if (auto rit = rec.alloc_receipts.find(std::string(request_id)); rit != rec.alloc_receipts.end()) {
            return rit->second;
        }
    }
    std::vector<AllocatedChunk> out;
    out.reserve(count);
    for (std::uint32_t i = 0; i < count; ++i) {
        const std::uint64_t idx = rec.next_cursor++;
        std::string id =
            EncodeFStoreChunkId128(1U, rec.seq_id, static_cast<std::uint8_t>(rec.space_id), idx);
        out.push_back(AllocatedChunk{
            .chunk_id = id,
            .blob_seq_id = rec.seq_id,
            .space_id = rec.space_id,
            .capacity = rec.chunk_capacity,
        });
        rec.chunk_ids.push_back(std::move(id));
    }
    if (!request_id.empty()) {
        rec.alloc_receipts[std::string(request_id)] = out;
    }
    return out;
}

Result<std::optional<std::uint64_t>> InMemoryChunkEngine::LookupBlobByName(
    SpaceTier tier,
    std::string_view blob_name) {
    if (blob_name.empty()) {
        return std::optional<std::uint64_t>{std::nullopt};
    }
    std::lock_guard<std::mutex> lock(mu_);
    const SpaceId space_id = static_cast<SpaceId>(tier) + 1U;
    const std::string scoped_name = std::to_string(space_id) + "/" + std::string(blob_name);
    auto it = blob_by_name_.find(scoped_name);
    if (it == blob_by_name_.end()) {
        return std::optional<std::uint64_t>{std::nullopt};
    }
    auto bit = blobs_.find(it->second);
    if (bit == blobs_.end() || bit->second.deleted) {
        return std::optional<std::uint64_t>{std::nullopt};
    }
    return std::optional<std::uint64_t>{it->second};
}

Result<std::vector<AllocatedChunk>> InMemoryChunkEngine::AllocateChunks(
    SpaceTier tier,
    std::string_view blob_name,
    std::uint32_t count,
    std::string_view request_id) {
    auto created = CreateBlob(tier, blob_name, count, request_id);
    if (!created) return created.status();
    return std::move(created.value().chunks);
}

Status InMemoryChunkEngine::CreateChunk(const AllocatedChunk& chunk) {
    if (!IsValidFStoreChunkId128(chunk.chunk_id)) {
        return Status::Error(ErrorCode::kInvalidArgument,
                             "chunk_id must be a 32-char lowercase hex 128-bit FStore ID");
    }
    std::lock_guard<std::mutex> lock(mu_);
    auto it = chunks_.find(chunk.chunk_id);
    if (it != chunks_.end()) {
        if (it->second.deleted) {
            return Status::Error(ErrorCode::kNotFound, "chunk permanently deleted");
        }
        if (it->second.capacity != chunk.capacity) {
            return Status::Error(ErrorCode::kConflict, "capacity mismatch");
        }
        return Status::Ok();
    }
    chunks_[chunk.chunk_id] = ChunkRecord{
        .blob_seq_id = chunk.blob_seq_id,
        .capacity = chunk.capacity,
        .state = ChunkState::kOpen,
        .deleted = false,
        .bytes = {},
    };
    return Status::Ok();
}

Result<std::uint64_t> InMemoryChunkEngine::Append(std::string_view chunk_id,
                                                  std::uint64_t offset,
                                                  const BufferHandle& data,
                                                  std::uint32_t /*wait_timeout_ms*/) {
    if (data.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "append data cannot be empty");
    }
    if (data.size() > 8ULL * 1024ULL * 1024ULL) {
        return Status::Error(ErrorCode::kInvalidArgument, "exceeds 8 MiB single append limit");
    }
    std::lock_guard<std::mutex> lock(mu_);
    auto it = chunks_.find(std::string(chunk_id));
    if (it == chunks_.end() || it->second.deleted) {
        return Status::Error(ErrorCode::kNotFound, "chunk not found");
    }
    auto& rec = it->second;
    if (rec.state != ChunkState::kOpen) {
        return Status::Error(ErrorCode::kChunkFrozen, "cannot append to frozen/sealed chunk");
    }
    if (offset != rec.bytes.size()) {
        return Status::Error(ErrorCode::kOffsetConflict, "append offset does not match chunk tail");
    }
    if (rec.bytes.size() + data.size() > rec.capacity) {
        return Status::Error(ErrorCode::kChunkFull, "append exceeds chunk capacity");
    }
    const std::size_t old_size = rec.bytes.size();
    rec.bytes.resize(old_size + data.size());
    std::memcpy(rec.bytes.data() + old_size, data.data(), data.size());
    return static_cast<std::uint64_t>(rec.bytes.size());
}

Result<std::uint64_t> InMemoryChunkEngine::SyncChunk(
    std::string_view chunk_id,
    std::optional<std::uint64_t> expected_length) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = chunks_.find(std::string(chunk_id));
    if (it == chunks_.end() || it->second.deleted) {
        return Status::Error(ErrorCode::kNotFound, "chunk not found");
    }
    const std::uint64_t len = it->second.bytes.size();
    if (expected_length.has_value() && *expected_length != len) {
        return Status::Error(ErrorCode::kConflict, "sync expected_length mismatch");
    }
    return len;
}

Result<std::uint64_t> InMemoryChunkEngine::FreezeChunk(std::string_view chunk_id,
                                                       std::uint64_t expected_length) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = chunks_.find(std::string(chunk_id));
    if (it == chunks_.end() || it->second.deleted) {
        return Status::Error(ErrorCode::kNotFound, "chunk not found");
    }
    auto& rec = it->second;
    if (rec.bytes.size() != expected_length) {
        return Status::Error(ErrorCode::kConflict, "freeze length mismatch");
    }
    rec.state = ChunkState::kFrozen;
    return expected_length;
}

Result<ChunkReadResult> InMemoryChunkEngine::ReadChunk(std::string_view chunk_id,
                                                       std::uint64_t offset,
                                                       std::size_t length,
                                                       IBufferPool& pool) {
    if (length > 8ULL * 1024ULL * 1024ULL) {
        return Status::Error(ErrorCode::kInvalidArgument, "exceeds 8 MiB single read limit");
    }
    std::lock_guard<std::mutex> lock(mu_);
    auto it = chunks_.find(std::string(chunk_id));
    if (it == chunks_.end() || it->second.deleted) {
        return Status::Error(ErrorCode::kNotFound, "chunk not found");
    }
    const auto& rec = it->second;
    if (offset > rec.bytes.size() || length > rec.bytes.size() - offset) {
        return Status::Error(ErrorCode::kInvalidArgument, "read range out of chunk bounds");
    }
    BufferHandle buf = pool.Allocate(length);
    if (length > 0) {
        std::memcpy(buf.data(), rec.bytes.data() + offset, length);
    }
    return ChunkReadResult{.data = std::move(buf), .state = rec.state};
}

Status InMemoryChunkEngine::DeleteBlob(std::uint64_t blob_seq_id) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = blobs_.find(blob_seq_id);
    if (it == blobs_.end()) {
        return Status::Ok();
    }
    it->second.deleted = true;
    for (const auto& cid : it->second.chunk_ids) {
        auto cit = chunks_.find(cid);
        if (cit != chunks_.end()) {
            cit->second.deleted = true;
            cit->second.bytes.clear();
        }
    }
    if (!it->second.blob_name.empty()) {
        const std::string scoped_name =
            std::to_string(it->second.space_id) + "/" + it->second.blob_name;
        blob_by_name_.erase(scoped_name);
    }
    return Status::Ok();
}

std::uint64_t InMemoryChunkEngine::TotalBlobsCreated() const {
    std::lock_guard<std::mutex> lock(mu_);
    return total_blobs_created_;
}

std::size_t InMemoryChunkEngine::ActiveBlobCount() const {
    std::lock_guard<std::mutex> lock(mu_);
    std::size_t count = 0;
    for (const auto& [_, b] : blobs_) {
        if (!b.deleted) ++count;
    }
    return count;
}

}  // namespace ffsys::backend
