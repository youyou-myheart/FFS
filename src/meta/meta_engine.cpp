#include "meta/meta_engine.hpp"

#include "common/encoding.hpp"
#include "data/extent_map.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <thread>
#include <unistd.h>
#include <unordered_set>

namespace ffsys::meta {

namespace {

constexpr std::uint32_t kCodecVersion = 2;
constexpr std::uint32_t kInodeAttrCodecV3 = 3;

std::uint64_t EffectiveStripeSize(const InodeAttr& a) noexcept {
    return (a.stripe_size >= kMinStripeSize && a.stripe_size <= kMaxStripeSize)
               ? a.stripe_size
               : kLogicalChunkSize;
}

std::uint32_t EffectiveStripeCount(const InodeAttr& a) noexcept {
    return (a.stripe_count >= 1U && a.stripe_count <= kMaxStripeCount) ? a.stripe_count : 1U;
}
constexpr std::uint64_t kInoBatchSize = 4096;
constexpr std::size_t kMaxBatchDeletes = 2000;

void AppendU8(std::string& out, std::uint8_t v) { out.push_back(static_cast<char>(v)); }

void AppendU32(std::string& out, std::uint32_t v) {
    for (int i = 0; i < 4; ++i) {
        out.push_back(static_cast<char>((v >> (i * 8)) & 0xFFU));
    }
}

void AppendU64(std::string& out, std::uint64_t v) {
    for (int i = 0; i < 8; ++i) {
        out.push_back(static_cast<char>((v >> (i * 8)) & 0xFFU));
    }
}

void AppendStr(std::string& out, std::string_view s) {
    AppendU32(out, static_cast<std::uint32_t>(s.size()));
    out.append(s);
}

class Reader {
public:
    explicit Reader(std::string_view data) : data_(data) {}

    bool ReadU8(std::uint8_t& v) {
        if (pos_ + 1 > data_.size()) return false;
        v = static_cast<std::uint8_t>(data_[pos_++]);
        return true;
    }

    bool ReadU32(std::uint32_t& v) {
        if (pos_ + 4 > data_.size()) return false;
        v = 0;
        for (int i = 0; i < 4; ++i) {
            v |= static_cast<std::uint32_t>(static_cast<std::uint8_t>(data_[pos_++])) << (i * 8);
        }
        return true;
    }

    bool ReadU64(std::uint64_t& v) {
        if (pos_ + 8 > data_.size()) return false;
        v = 0;
        for (int i = 0; i < 8; ++i) {
            v |= static_cast<std::uint64_t>(static_cast<std::uint8_t>(data_[pos_++])) << (i * 8);
        }
        return true;
    }

    bool ReadStr(std::string& s) {
        std::uint32_t len = 0;
        if (!ReadU32(len) || pos_ + len > data_.size()) return false;
        s.assign(data_.substr(pos_, len));
        pos_ += len;
        return true;
    }

private:
    std::string_view data_;
    std::size_t pos_ = 0;
};

std::string EncodeU64(std::uint64_t v) {
    std::string s;
    AppendU64(s, v);
    return s;
}

bool DecodeU64(std::string_view raw, std::uint64_t& v) {
    Reader r(raw);
    return r.ReadU64(v);
}

std::string EncodeInodeAttr(const InodeAttr& a) {
    std::string out;
    AppendU32(out, kInodeAttrCodecV3);
    AppendU64(out, a.ino);
    AppendU8(out, static_cast<std::uint8_t>(a.type));
    AppendU32(out, a.mode);
    AppendU32(out, a.uid);
    AppendU32(out, a.gid);
    AppendU32(out, a.nlink);
    AppendU64(out, a.size);
    AppendU64(out, a.atime_ns);
    AppendU64(out, a.mtime_ns);
    AppendU64(out, a.ctime_ns);
    AppendU64(out, a.generation);
    AppendU8(out, static_cast<std::uint8_t>(a.layout_type));
    AppendU8(out, a.immutable ? 1 : 0);
    AppendU64(out, a.primary_blob_seq_id);
    AppendU64(out, a.layout_epoch);
    AppendU64(out, a.next_extent_gen);
    AppendU8(out, a.orphan ? 1 : 0);
    AppendU32(out, a.dir_shard_count);
    AppendU8(out, static_cast<std::uint8_t>(a.dir_shard_state));
    AppendU32(out, a.dir_splitting_to);
    AppendU64(out, a.parent_ino);
    AppendU8(out, a.deleting ? 1 : 0);
    AppendU32(out, EffectiveStripeCount(a));
    AppendU64(out, EffectiveStripeSize(a));
    return out;
}

bool DecodeInodeAttr(std::string_view raw, InodeAttr& a) {
    Reader r(raw);
    std::uint32_t ver = 0;
    std::uint8_t t = 0, lt = 0, imm = 0, orph = 0, ds = 0, del = 0;
    if (!r.ReadU32(ver) || (ver != kCodecVersion && ver != kInodeAttrCodecV3)) return false;
    if (!r.ReadU64(a.ino) || !r.ReadU8(t) || !r.ReadU32(a.mode) ||
        !r.ReadU32(a.uid) || !r.ReadU32(a.gid) || !r.ReadU32(a.nlink) ||
        !r.ReadU64(a.size) || !r.ReadU64(a.atime_ns) || !r.ReadU64(a.mtime_ns) ||
        !r.ReadU64(a.ctime_ns) || !r.ReadU64(a.generation) || !r.ReadU8(lt) ||
        !r.ReadU8(imm) || !r.ReadU64(a.primary_blob_seq_id) || !r.ReadU64(a.layout_epoch) ||
        !r.ReadU64(a.next_extent_gen) || !r.ReadU8(orph) || !r.ReadU32(a.dir_shard_count) ||
        !r.ReadU8(ds) || !r.ReadU32(a.dir_splitting_to) || !r.ReadU64(a.parent_ino) ||
        !r.ReadU8(del)) {
        return false;
    }
    a.type = static_cast<FileType>(t);
    a.layout_type = static_cast<LayoutType>(lt);
    a.immutable = (imm != 0);
    a.orphan = (orph != 0);
    a.dir_shard_state = static_cast<DirShardState>(ds);
    a.deleting = (del != 0);
    if (ver >= kInodeAttrCodecV3) {
        if (!r.ReadU32(a.stripe_count) || !r.ReadU64(a.stripe_size)) return false;
        a.stripe_count = EffectiveStripeCount(a);
        a.stripe_size = EffectiveStripeSize(a);
    } else {
        a.stripe_count = 1;
        a.stripe_size = kLogicalChunkSize;
    }
    return true;
}

std::string EncodeDirBucketMeta(const DirBucketMeta& m) {
    std::string out;
    AppendU32(out, kCodecVersion);
    AppendU64(out, m.dir_ino);
    AppendU32(out, m.bucket);
    AppendU32(out, m.shard_count);
    AppendU64(out, m.epoch);
    AppendU8(out, m.deleting ? 1 : 0);
    return out;
}

bool DecodeDirBucketMeta(std::string_view raw, DirBucketMeta& m) {
    Reader r(raw);
    std::uint32_t ver = 0;
    std::uint8_t del = 0;
    if (!r.ReadU32(ver) || ver != kCodecVersion) return false;
    if (!r.ReadU64(m.dir_ino) || !r.ReadU32(m.bucket) || !r.ReadU32(m.shard_count) ||
        !r.ReadU64(m.epoch) || !r.ReadU8(del)) {
        return false;
    }
    m.deleting = (del != 0);
    return true;
}

std::string EncodeDentry(const Dentry& d) {
    std::string out;
    AppendU32(out, kCodecVersion);
    AppendU64(out, d.child_ino);
    AppendU8(out, static_cast<std::uint8_t>(d.type));
    AppendU64(out, d.generation);
    AppendStr(out, d.pending_tx_id);
    return out;
}

bool DecodeDentry(std::string_view name, std::string_view raw, Dentry& d) {
    Reader r(raw);
    std::uint32_t ver = 0;
    std::uint8_t t = 0;
    if (!r.ReadU32(ver) || ver != kCodecVersion) return false;
    if (!r.ReadU64(d.child_ino) || !r.ReadU8(t) || !r.ReadU64(d.generation) ||
        !r.ReadStr(d.pending_tx_id)) {
        return false;
    }
    d.name.assign(name);
    d.type = static_cast<FileType>(t);
    return true;
}

std::string EncodeFileSegment(const FileSegment& s) {
    std::string out;
    AppendU32(out, kCodecVersion);
    AppendU64(out, s.blob_seq_id);
    AppendU32(out, s.space_id);
    AppendU8(out, static_cast<std::uint8_t>(s.tier));
    AppendStr(out, s.blob_name);
    AppendStr(out, s.owner_session_id);
    AppendU64(out, s.lease_id);
    AppendU64(out, s.allocated_chunks);
    AppendU8(out, static_cast<std::uint8_t>(s.state));
    AppendU64(out, s.created_at_ns);
    AppendU64(out, s.sealed_at_ns);
    return out;
}

bool DecodeFileSegment(std::string_view raw, FileSegment& s) {
    Reader r(raw);
    std::uint32_t ver = 0;
    std::uint8_t tier = 0, state = 0;
    if (!r.ReadU32(ver) || ver != kCodecVersion) return false;
    if (!r.ReadU64(s.blob_seq_id) || !r.ReadU32(s.space_id) || !r.ReadU8(tier) ||
        !r.ReadStr(s.blob_name) || !r.ReadStr(s.owner_session_id) || !r.ReadU64(s.lease_id) ||
        !r.ReadU64(s.allocated_chunks) || !r.ReadU8(state) || !r.ReadU64(s.created_at_ns) ||
        !r.ReadU64(s.sealed_at_ns)) {
        return false;
    }
    s.tier = static_cast<SpaceTier>(tier);
    s.state = static_cast<SegmentState>(state);
    return true;
}

std::string EncodeSegmentIntent(const SegmentIntent& i) {
    std::string out;
    AppendU32(out, kCodecVersion);
    AppendStr(out, i.blob_name);
    AppendU8(out, static_cast<std::uint8_t>(i.tier));
    AppendStr(out, i.owner_session_id);
    AppendU64(out, i.lease_id);
    AppendU64(out, i.created_at_ns);
    return out;
}

bool DecodeSegmentIntent(std::string_view raw, SegmentIntent& i) {
    Reader r(raw);
    std::uint32_t ver = 0;
    std::uint8_t tier = 0;
    if (!r.ReadU32(ver) || ver != kCodecVersion) return false;
    if (!r.ReadStr(i.blob_name) || !r.ReadU8(tier) || !r.ReadStr(i.owner_session_id) ||
        !r.ReadU64(i.lease_id) || !r.ReadU64(i.created_at_ns)) {
        return false;
    }
    i.tier = static_cast<SpaceTier>(tier);
    return true;
}

std::string EncodePosixLocks(const std::vector<PosixLock>& locks) {
    std::string out;
    AppendU32(out, kCodecVersion);
    AppendU32(out, static_cast<std::uint32_t>(locks.size()));
    for (const auto& lk : locks) {
        AppendStr(out, lk.owner_id);
        AppendStr(out, lk.session_id);
        AppendU64(out, lk.lease_id);
        AppendU64(out, lk.pid);
        AppendU8(out, static_cast<std::uint8_t>(lk.type));
        AppendU64(out, lk.start);
        AppendU64(out, lk.end);
    }
    return out;
}

bool DecodePosixLocks(std::string_view raw, std::vector<PosixLock>& locks) {
    Reader r(raw);
    std::uint32_t ver = 0, count = 0;
    if (!r.ReadU32(ver) || ver != kCodecVersion || !r.ReadU32(count)) return false;
    locks.clear();
    locks.reserve(count);
    for (std::uint32_t i = 0; i < count; ++i) {
        PosixLock lk;
        std::uint8_t t = 0;
        if (!r.ReadStr(lk.owner_id) || !r.ReadStr(lk.session_id) || !r.ReadU64(lk.lease_id) ||
            !r.ReadU64(lk.pid) || !r.ReadU8(t) || !r.ReadU64(lk.start) || !r.ReadU64(lk.end)) {
            return false;
        }
        lk.type = static_cast<PosixLockType>(t);
        locks.push_back(std::move(lk));
    }
    return true;
}

constexpr std::uint32_t kCapsRangeCodecVersion = 3;

std::string EncodeCapsState(const CapsState& cs) {
    std::string out;
    AppendU32(out, kCapsRangeCodecVersion);
    AppendU64(out, cs.epoch);
    AppendU32(out, static_cast<std::uint32_t>(cs.holders.size()));
    for (const auto& h : cs.holders) {
        AppendStr(out, h.session_id);
        AppendU64(out, h.lease_id);
        AppendU64(out, h.lease_generation);
        AppendU32(out, h.cap_mask);
        AppendU64(out, h.range_start);
        AppendU64(out, h.range_end);
        AppendU64(out, h.granted_at_ns);
        AppendU64(out, h.expires_at_ns);
    }
    return out;
}

bool DecodeCapsState(std::string_view raw, CapsState& cs) {
    Reader r(raw);
    std::uint32_t ver = 0, count = 0;
    if (!r.ReadU32(ver) || (ver != kCodecVersion && ver != kCapsRangeCodecVersion) ||
        !r.ReadU64(cs.epoch) || !r.ReadU32(count)) {
        return false;
    }
    cs.holders.clear();
    cs.holders.reserve(count);
    for (std::uint32_t i = 0; i < count; ++i) {
        CapHolder h;
        if (!r.ReadStr(h.session_id) || !r.ReadU64(h.lease_id) ||
            !r.ReadU64(h.lease_generation) || !r.ReadU32(h.cap_mask)) {
            return false;
        }
        if (ver == kCapsRangeCodecVersion) {
            if (!r.ReadU64(h.range_start) || !r.ReadU64(h.range_end) ||
                !r.ReadU64(h.granted_at_ns) || !r.ReadU64(h.expires_at_ns)) {
                return false;
            }
        } else {
            if (!r.ReadU64(h.granted_at_ns)) return false;
            h.range_start = 0;
            h.range_end = UINT64_MAX;
            h.expires_at_ns = 0;
        }
        cs.holders.push_back(std::move(h));
    }
    return true;
}

bool ByteRangesOverlap(std::uint64_t a_start, std::uint64_t a_end,
                       std::uint64_t b_start, std::uint64_t b_end) noexcept {
    return a_start <= b_end && b_start <= a_end;
}

bool LocksOverlap(const PosixLock& a, const PosixLock& b) noexcept {
    return a.start <= b.end && b.start <= a.end;
}

bool LocksConflict(const PosixLock& existing, const PosixLock& requested) noexcept {
    if (existing.owner_id == requested.owner_id) return false;
    if (!LocksOverlap(existing, requested)) return false;
    return existing.type == PosixLockType::kWrite || requested.type == PosixLockType::kWrite;
}

bool CapsConflict(std::uint32_t existing_mask, std::uint32_t requested_mask) noexcept {
    if ((requested_mask & kCapStatWrite) && (existing_mask & (kCapStatRead | kCapStatWrite))) {
        return true;
    }
    if ((existing_mask & kCapStatWrite) && (requested_mask & (kCapStatRead | kCapStatWrite))) {
        return true;
    }
    if ((requested_mask & kCapDataWrite) &&
        (existing_mask & (kCapDataRead | kCapDataWrite | kCapImmutable))) {
        return true;
    }
    if ((existing_mask & kCapDataWrite) &&
        (requested_mask & (kCapDataRead | kCapDataWrite | kCapImmutable))) {
        return true;
    }
    return false;
}

std::string EncodeExtent(const Extent& e) {
    std::string out;
    AppendU32(out, kCodecVersion);
    AppendU64(out, e.file_offset);
    AppendU64(out, e.length);
    AppendU64(out, e.commit_gen);
    AppendStr(out, e.chunk_id);
    AppendU64(out, e.chunk_offset);
    AppendU64(out, e.blob_seq_id);
    AppendU32(out, e.space_id);
    AppendU8(out, static_cast<std::uint8_t>(e.state));
    AppendU32(out, e.crc32c);
    AppendU8(out, e.packed ? 1 : 0);
    AppendU8(out, e.is_hole ? 1 : 0);
    AppendU64(out, e.logical_chunk_idx);
    return out;
}

bool DecodeExtent(std::string_view raw, Extent& e) {
    Reader r(raw);
    std::uint32_t ver = 0;
    std::uint8_t st = 0, pk = 0, hl = 0;
    if (!r.ReadU32(ver) || ver != kCodecVersion) return false;
    if (!r.ReadU64(e.file_offset) || !r.ReadU64(e.length) || !r.ReadU64(e.commit_gen) ||
        !r.ReadStr(e.chunk_id) || !r.ReadU64(e.chunk_offset) || !r.ReadU64(e.blob_seq_id) ||
        !r.ReadU32(e.space_id) || !r.ReadU8(st) || !r.ReadU32(e.crc32c) || !r.ReadU8(pk) ||
        !r.ReadU8(hl) || !r.ReadU64(e.logical_chunk_idx)) {
        return false;
    }
    e.state = static_cast<ChunkState>(st);
    e.packed = (pk != 0);
    e.is_hole = (hl != 0);
    return true;
}

std::string EncodeIntent(const CrossTxnIntent& in) {
    std::string out;
    AppendU32(out, kCodecVersion);
    AppendStr(out, in.tx_id);
    AppendU8(out, static_cast<std::uint8_t>(in.state));
    AppendU64(out, in.src_parent_ino);
    AppendU32(out, in.src_bucket);
    AppendStr(out, in.src_name);
    AppendU64(out, in.dst_parent_ino);
    AppendU32(out, in.dst_bucket);
    AppendStr(out, in.dst_name);
    AppendU64(out, in.target_ino);
    AppendU8(out, static_cast<std::uint8_t>(in.target_type));
    AppendU64(out, in.replaced_ino);
    AppendU8(out, static_cast<std::uint8_t>(in.replaced_type));
    AppendStr(out, in.orig_src_dentry);
    AppendStr(out, in.locked_src_dentry);
    AppendU8(out, in.holds_dir_lock ? 1 : 0);
    return out;
}

bool DecodeIntent(std::string_view raw, CrossTxnIntent& in) {
    Reader r(raw);
    std::uint32_t ver = 0;
    std::uint8_t st = 0, tt = 0, rt = 0, dl = 0;
    if (!r.ReadU32(ver) || ver != kCodecVersion) return false;
    if (!r.ReadStr(in.tx_id) || !r.ReadU8(st) || !r.ReadU64(in.src_parent_ino) ||
        !r.ReadU32(in.src_bucket) || !r.ReadStr(in.src_name) || !r.ReadU64(in.dst_parent_ino) ||
        !r.ReadU32(in.dst_bucket) || !r.ReadStr(in.dst_name) || !r.ReadU64(in.target_ino) ||
        !r.ReadU8(tt) || !r.ReadU64(in.replaced_ino) || !r.ReadU8(rt) ||
        !r.ReadStr(in.orig_src_dentry) || !r.ReadStr(in.locked_src_dentry) || !r.ReadU8(dl)) {
        return false;
    }
    in.state = static_cast<CrossTxnState>(st);
    in.target_type = static_cast<FileType>(tt);
    in.replaced_type = static_cast<FileType>(rt);
    in.holds_dir_lock = (dl != 0);
    return true;
}

bool ValidName(std::string_view name) {
    if (name.empty() || name.size() > 255 || name == "." || name == "..") return false;
    return name.find('/') == std::string_view::npos && name.find('\0') == std::string_view::npos;
}

bool ParseBe64Hex(std::string_view hex, std::uint64_t& out) {
    if (hex.size() != 16) return false;
    std::uint64_t val = 0;
    for (char c : hex) {
        val <<= 4U;
        if (c >= '0' && c <= '9') {
            val |= static_cast<std::uint64_t>(c - '0');
        } else if (c >= 'a' && c <= 'f') {
            val |= static_cast<std::uint64_t>(10 + (c - 'a'));
        } else {
            return false;
        }
    }
    out = val;
    return true;
}

}  // namespace

MetaEngine::MetaEngine(backend::IMetaStore& store, std::string client_id)
    : store_(store), client_id_(std::move(client_id)) {
    static std::atomic<std::uint64_t> g_meta_seq{1};
    client_id_ += "-" + std::to_string(static_cast<std::uint64_t>(::getpid())) + "-" +
                  std::to_string(NowNs()) + "-" +
                  std::to_string(g_meta_seq.fetch_add(1, std::memory_order_relaxed));
}

std::uint64_t MetaEngine::NowNs() {
    const auto now = std::chrono::system_clock::now().time_since_epoch();
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now).count());
}

std::string MetaEngine::NextRequestId(std::string_view tag) {
    const std::uint64_t seq = req_seq_.fetch_add(1, std::memory_order_relaxed);
    return client_id_ + ":" + std::string(tag) + ":" + std::to_string(seq);
}

Status MetaEngine::InitDirBucketMeta(Ino dir_ino,
                                     std::uint32_t bucket,
                                     std::uint32_t shard_count) {
    DirBucketMeta meta{
        .dir_ino = dir_ino,
        .bucket = bucket,
        .shard_count = shard_count,
        .epoch = 1,
        .deleting = false,
    };
    backend::ConditionalWriteRequest req;
    req.route_key = RouteKeys::Dir(dir_ino, bucket);
    req.request_id = NextRequestId("init-dir-meta");
    req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = MetaKeys::DirMeta(),
        .value = EncodeDirBucketMeta(meta),
    });
    auto wr = store_.ConditionalWrite(req);
    if (!wr) return wr.status();
    return Status::Ok();
}

Result<std::pair<DirBucketMeta, std::string>> MetaEngine::GetDirBucketMeta(
    Ino dir_ino,
    std::uint32_t bucket) {
    auto res = store_.Get(RouteKeys::Dir(dir_ino, bucket), MetaKeys::DirMeta());
    if (!res) return res.status();
    if (!res.value().value.has_value()) {
        return Status::Error(ErrorCode::kNotFound, "directory bucket meta missing");
    }
    DirBucketMeta meta;
    if (!DecodeDirBucketMeta(*res.value().value, meta)) {
        return Status::Error(ErrorCode::kIoError, "corrupt directory bucket meta");
    }
    return std::make_pair(meta, *res.value().value);
}

Status MetaEngine::FreezeEmptyDirectory(Ino dir_ino) {
    auto attr = GetAttr(dir_ino);
    if (!attr) return attr.status();
    if (attr.value().type != FileType::kDirectory) {
        return Status::Error(ErrorCode::kNotDirectory, "target is not a directory");
    }
    const std::uint32_t buckets = std::max<std::uint32_t>(1U, attr.value().dir_shard_count);

    // Step 1: Mark all buckets deleting=true via CAS so concurrent creates are rejected.
    std::vector<std::uint32_t> frozen_buckets;
    for (std::uint32_t b = 0; b < buckets; ++b) {
        auto meta_res = GetDirBucketMeta(dir_ino, b);
        if (!meta_res) {
            for (auto fb : frozen_buckets) {
                (void)UnfreezeDirectory(dir_ino);
                (void)fb;
            }
            return meta_res.status();
        }
        auto [meta, raw] = meta_res.value();
        if (meta.deleting) {
            return Status::Error(ErrorCode::kNotFound, "directory is already being removed");
        }
        meta.deleting = true;
        ++meta.epoch;

        backend::ConditionalWriteRequest req;
        req.route_key = RouteKeys::Dir(dir_ino, b);
        req.request_id = NextRequestId("freeze-dir");
        req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::DirMeta(),
            .expected_value = raw,
        });
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::DirMeta(),
            .value = EncodeDirBucketMeta(meta),
        });
        auto wr = store_.ConditionalWrite(req);
        if (!wr || !wr.value().matched) {
            (void)UnfreezeDirectory(dir_ino);
            if (!wr) return wr.status();
            return Status::Error(ErrorCode::kConflict, "concurrent directory bucket state change");
        }
        frozen_buckets.push_back(b);
    }

    // Step 2: Re-verify emptiness AFTER freezing. Because all mutations compare
    // meta.deleting == false, no new entry can be inserted after Step 1.
    auto children = Readdir(dir_ino);
    if (!children || !children.value().empty()) {
        (void)UnfreezeDirectory(dir_ino);
        if (!children) return children.status();
        return Status::Error(ErrorCode::kNotEmpty, "directory not empty");
    }
    return Status::Ok();
}

Status MetaEngine::UnfreezeDirectory(Ino dir_ino) {
    auto attr = GetAttr(dir_ino);
    if (!attr) return Status::Ok();
    const std::uint32_t buckets = std::max<std::uint32_t>(1U, attr.value().dir_shard_count);
    for (std::uint32_t b = 0; b < buckets; ++b) {
        auto meta_res = GetDirBucketMeta(dir_ino, b);
        if (!meta_res) continue;
        auto [meta, raw] = meta_res.value();
        if (!meta.deleting) continue;
        meta.deleting = false;
        ++meta.epoch;
        backend::ConditionalWriteRequest req;
        req.route_key = RouteKeys::Dir(dir_ino, b);
        req.request_id = NextRequestId("unfreeze-dir");
        req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::DirMeta(),
            .expected_value = raw,
        });
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::DirMeta(),
            .value = EncodeDirBucketMeta(meta),
        });
        (void)store_.ConditionalWrite(req);
    }
    return Status::Ok();
}

Status MetaEngine::DestroyFrozenDirectory(Ino dir_ino) {
    auto attr = GetAttr(dir_ino);
    const std::uint32_t buckets =
        attr.ok() ? std::max<std::uint32_t>(1U, attr.value().dir_shard_count) : 1U;
    for (std::uint32_t b = 0; b < buckets; ++b) {
        backend::ConditionalWriteRequest del_bucket;
        del_bucket.route_key = RouteKeys::Dir(dir_ino, b);
        del_bucket.request_id = NextRequestId("destroy-dir-bucket");
        del_bucket.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kDelete,
            .key = MetaKeys::DirMeta(),
        });
        (void)store_.ConditionalWrite(del_bucket);
    }

    backend::ConditionalWriteRequest del_ino;
    del_ino.route_key = RouteKeys::InoGroup(dir_ino);
    del_ino.request_id = NextRequestId("destroy-dir-ino");
    del_ino.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kDelete,
        .key = MetaKeys::InodeAttr(),
    });
    del_ino.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kDelete,
        .key = MetaKeys::OrphanMark(),
    });
    (void)store_.ConditionalWrite(del_ino);
    InvalidateDirCache(dir_ino);
    return Status::Ok();
}

Status MetaEngine::AcquireDirRenameLock(std::string_view tx_id) {
    backend::ConditionalWriteRequest req;
    req.route_key = RouteKeys::Super();
    req.request_id = std::string(tx_id) + ":dirlock";
    req.compares.push_back(backend::KvCompare{
        .key = MetaKeys::DirRenameLock(),
        .expected_exists = false,
    });
    req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = MetaKeys::DirRenameLock(),
        .value = std::string(tx_id),
    });
    auto wr = store_.ConditionalWrite(req);
    if (!wr) return wr.status();
    if (!wr.value().matched) {
        return Status::Error(ErrorCode::kBusy, "concurrent directory rename in progress");
    }
    return Status::Ok();
}

Status MetaEngine::ReleaseDirRenameLock(std::string_view tx_id) {
    backend::ConditionalWriteRequest req;
    req.route_key = RouteKeys::Super();
    req.request_id = std::string(tx_id) + ":dirunlock";
    req.compares.push_back(backend::KvCompare{
        .key = MetaKeys::DirRenameLock(),
        .expected_value = std::string(tx_id),
    });
    req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kDelete,
        .key = MetaKeys::DirRenameLock(),
    });
    (void)store_.ConditionalWrite(req);
    return Status::Ok();
}

Status MetaEngine::CheckNoCycle(Ino moving_dir_ino, Ino dst_parent_ino) {
    Ino cur = dst_parent_ino;
    std::unordered_set<Ino> visited;
    while (true) {
        if (cur == moving_dir_ino) {
            return Status::Error(ErrorCode::kInvalidArgument,
                                 "cannot move directory into a subdirectory of itself");
        }
        if (cur == kRootIno) {
            return Status::Ok();
        }
        if (!visited.insert(cur).second) {
            return Status::Error(ErrorCode::kIoError, "corrupt directory parent chain");
        }
        auto attr = GetAttr(cur);
        if (!attr) return attr.status();
        if (attr.value().type != FileType::kDirectory) {
            return Status::Error(ErrorCode::kNotDirectory, "ancestor is not a directory");
        }
        if (attr.value().parent_ino == 0) {
            return Status::Error(ErrorCode::kIoError, "missing directory parent_ino");
        }
        cur = attr.value().parent_ino;
    }
}

Status MetaEngine::UpdateDirectoryParent(Ino dir_ino, Ino new_parent_ino) {
    for (int attempt = 0; attempt < 8; ++attempt) {
        auto raw = store_.Get(RouteKeys::InoGroup(dir_ino), MetaKeys::InodeAttr());
        if (!raw) return raw.status();
        if (!raw.value().value.has_value()) {
            return Status::Error(ErrorCode::kNotFound, "directory inode missing");
        }
        InodeAttr attr;
        if (!DecodeInodeAttr(*raw.value().value, attr)) {
            return Status::Error(ErrorCode::kIoError, "corrupt directory attr");
        }
        if (attr.parent_ino == new_parent_ino) {
            return Status::Ok();
        }
        attr.parent_ino = new_parent_ino;
        attr.ctime_ns = NowNs();

        backend::ConditionalWriteRequest req;
        req.route_key = RouteKeys::InoGroup(dir_ino);
        req.request_id = NextRequestId("set-parent");
        req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::InodeAttr(),
            .expected_value = *raw.value().value,
        });
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::InodeAttr(),
            .value = EncodeInodeAttr(attr),
        });
        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (wr.value().matched) return Status::Ok();
    }
    return Status::Error(ErrorCode::kConflict, "contention updating directory parent_ino");
}

Status MetaEngine::Format(const FormatOptions& opts) {
    const std::uint64_t now = NowNs();

    backend::ConditionalWriteRequest super_req;
    super_req.route_key = RouteKeys::Super();
    super_req.request_id = NextRequestId("format-super");
    super_req.compares.push_back(backend::KvCompare{
        .key = MetaKeys::SuperMeta(),
        .expected_exists = false,
    });
    super_req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = MetaKeys::SuperMeta(),
        .value = opts.fs_name,
    });
    super_req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = MetaKeys::NextIno(),
        .value = EncodeU64(kRootIno + 1),
    });

    auto super_res = store_.ConditionalWrite(super_req);
    if (!super_res) return super_res.status();
    if (!super_res.value().matched) {
        return Status::Error(ErrorCode::kAlreadyExists, "filesystem already formatted");
    }

    InodeAttr root;
    root.ino = kRootIno;
    root.type = FileType::kDirectory;
    root.mode = 0755;
    root.nlink = 2;
    root.atime_ns = now;
    root.mtime_ns = now;
    root.ctime_ns = now;
    root.dir_shard_count = 1;
    root.parent_ino = kRootIno;

    backend::ConditionalWriteRequest root_req;
    root_req.route_key = RouteKeys::InoGroup(kRootIno);
    root_req.request_id = NextRequestId("format-root");
    root_req.compares.push_back(backend::KvCompare{
        .key = MetaKeys::InodeAttr(),
        .expected_exists = false,
    });
    root_req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = MetaKeys::InodeAttr(),
        .value = EncodeInodeAttr(root),
    });

    auto root_res = store_.ConditionalWrite(root_req);
    if (!root_res) return root_res.status();
    if (!root_res.value().matched) {
        return Status::Error(ErrorCode::kAlreadyExists, "root inode already exists");
    }

    return InitDirBucketMeta(kRootIno, 0, 1);
}

Result<Ino> MetaEngine::AllocateIno() {
    std::lock_guard<std::mutex> lock(ino_mu_);
    if (ino_next_ < ino_limit_) {
        return ino_next_++;
    }

    for (int attempt = 0; attempt < 8; ++attempt) {
        auto cur = store_.Get(RouteKeys::Super(), MetaKeys::NextIno());
        if (!cur) return cur.status();
        if (!cur.value().value.has_value()) {
            return Status::Error(ErrorCode::kNotFound, "filesystem not formatted");
        }
        std::uint64_t start = 0;
        if (!DecodeU64(*cur.value().value, start)) {
            return Status::Error(ErrorCode::kIoError, "corrupt super/next_ino");
        }

        backend::ConditionalWriteRequest req;
        req.route_key = RouteKeys::Super();
        req.request_id = NextRequestId("alloc-ino");
        req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::NextIno(),
            .expected_value = *cur.value().value,
        });
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::NextIno(),
            .value = EncodeU64(start + kInoBatchSize),
        });
        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (wr.value().matched) {
            ino_next_ = start + 1;
            ino_limit_ = start + kInoBatchSize;
            return start;
        }
    }
    return Status::Error(ErrorCode::kConflict, "contention allocating inode batch");
}

namespace {
std::string MakeDentryCacheKey(Ino parent_ino, std::string_view name) {
    std::string k;
    k.reserve(17 + name.size());
    k.append(EncodeBe64Hex(parent_ino));
    k.push_back('/');
    k.append(name);
    return k;
}
}  // namespace

void MetaEngine::ConfigureMetaCache(MetaCacheOptions opts) {
    std::lock_guard<std::mutex> lock(meta_cache_mu_);
    meta_cache_opts_ = opts;
    if (!opts.enabled) {
        inode_cache_.clear();
        dentry_cache_.clear();
        extent_cache_.clear();
    }
}

MetaCacheStats MetaEngine::GetMetaCacheStats() const {
    return MetaCacheStats{
        .attr_hits = meta_attr_hits_.load(std::memory_order_relaxed),
        .attr_misses = meta_attr_misses_.load(std::memory_order_relaxed),
        .dentry_hits = meta_dentry_hits_.load(std::memory_order_relaxed),
        .dentry_misses = meta_dentry_misses_.load(std::memory_order_relaxed),
        .invalidations = meta_invalidations_.load(std::memory_order_relaxed),
    };
}

void MetaEngine::InvalidateInodeMetaCache(Ino ino) {
    std::lock_guard<std::mutex> lock(meta_cache_mu_);
    const auto dropped = inode_cache_.erase(ino) + extent_cache_.erase(ino);
    if (dropped > 0) {
        meta_invalidations_.fetch_add(dropped, std::memory_order_relaxed);
    }
}

void MetaEngine::InvalidateDentryMetaCache(Ino parent_ino, std::string_view name) {
    std::lock_guard<std::mutex> lock(meta_cache_mu_);
    if (dentry_cache_.erase(MakeDentryCacheKey(parent_ino, name)) > 0) {
        meta_invalidations_.fetch_add(1, std::memory_order_relaxed);
    }
}

void MetaEngine::InvalidateAllMetaCache() {
    std::lock_guard<std::mutex> lock(meta_cache_mu_);
    const auto dropped = inode_cache_.size() + dentry_cache_.size() + extent_cache_.size();
    inode_cache_.clear();
    dentry_cache_.clear();
    extent_cache_.clear();
    if (dropped > 0) {
        meta_invalidations_.fetch_add(dropped, std::memory_order_relaxed);
    }
}

Result<InodeAttr> MetaEngine::GetAttr(Ino ino) {
    const std::uint64_t now = NowNs();
    {
        std::lock_guard<std::mutex> lock(meta_cache_mu_);
        if (meta_cache_opts_.enabled) {
            if (auto it = inode_cache_.find(ino); it != inode_cache_.end()) {
                if (now < it->second.expires_ns) {
                    meta_attr_hits_.fetch_add(1, std::memory_order_relaxed);
                    return it->second.attr;
                }
                inode_cache_.erase(it);
            }
            meta_attr_misses_.fetch_add(1, std::memory_order_relaxed);
        }
    }

    auto res = store_.Get(RouteKeys::InoGroup(ino), MetaKeys::InodeAttr());
    if (!res) return res.status();
    if (!res.value().value.has_value()) {
        return Status::Error(ErrorCode::kNotFound, "inode not found");
    }
    InodeAttr attr;
    if (!DecodeInodeAttr(*res.value().value, attr)) {
        return Status::Error(ErrorCode::kIoError, "corrupt inode attr");
    }
    {
        std::lock_guard<std::mutex> lock(meta_cache_mu_);
        if (meta_cache_opts_.enabled && meta_cache_opts_.ttl_ms > 0) {
            if (inode_cache_.size() >= meta_cache_opts_.max_inodes && !inode_cache_.empty()) {
                inode_cache_.erase(inode_cache_.begin());
            }
            inode_cache_[ino] = CachedAttrEntry{
                .attr = attr,
                .expires_ns = now + meta_cache_opts_.ttl_ms * 1000000ULL,
            };
        }
    }
    return attr;
}

void MetaEngine::CacheDirShardCount(Ino dir_ino,
                                    std::uint32_t shard_count,
                                    std::uint32_t stripe_count,
                                    std::uint64_t stripe_size) {
    std::lock_guard<std::mutex> lock(dir_cache_mu_);
    dir_shard_cache_[dir_ino] = DirCacheEntry{
        .shard_count = std::max<std::uint32_t>(1U, shard_count),
        .stripe_count = (stripe_count >= 1U && stripe_count <= kMaxStripeCount) ? stripe_count : 1U,
        .stripe_size = (stripe_size >= kMinStripeSize && stripe_size <= kMaxStripeSize)
                           ? stripe_size
                           : kLogicalChunkSize,
    };
}

void MetaEngine::InvalidateDirCache(Ino dir_ino) {
    std::lock_guard<std::mutex> lock(dir_cache_mu_);
    dir_shard_cache_.erase(dir_ino);
}

Result<MetaEngine::DirRoutingInfo> MetaEngine::ResolveDirRouting(Ino dir_ino) {
    {
        std::lock_guard<std::mutex> lock(dir_cache_mu_);
        if (auto it = dir_shard_cache_.find(dir_ino); it != dir_shard_cache_.end()) {
            dir_cache_hits_.fetch_add(1, std::memory_order_relaxed);
            return DirRoutingInfo{
                .shard_count = it->second.shard_count,
                .state = DirShardState::kStable,
                .splitting_to = 0,
                .stripe_count = it->second.stripe_count,
                .stripe_size = it->second.stripe_size,
            };
        }
    }
    dir_cache_misses_.fetch_add(1, std::memory_order_relaxed);
    auto attr = GetAttr(dir_ino);
    if (!attr) return attr.status();
    if (attr.value().type != FileType::kDirectory) {
        return Status::Error(ErrorCode::kNotDirectory, "parent is not a directory");
    }
    DirRoutingInfo info{
        .shard_count = std::max<std::uint32_t>(1U, attr.value().dir_shard_count),
        .state = attr.value().dir_shard_state,
        .splitting_to = attr.value().dir_splitting_to,
        .stripe_count = EffectiveStripeCount(attr.value()),
        .stripe_size = EffectiveStripeSize(attr.value()),
    };
    if (info.state == DirShardState::kStable) {
        CacheDirShardCount(dir_ino, info.shard_count, info.stripe_count, info.stripe_size);
    }
    return info;
}

Status MetaEngine::SetStripe(Ino ino, const StripePolicy& policy) {
    if (policy.stripe_count == 0 || policy.stripe_count > kMaxStripeCount) {
        return Status::Error(ErrorCode::kInvalidArgument,
                             "stripe_count must be in 1.." + std::to_string(kMaxStripeCount));
    }
    if (policy.stripe_size < kMinStripeSize || policy.stripe_size > kMaxStripeSize ||
        (policy.stripe_size % kMinStripeSize) != 0) {
        return Status::Error(ErrorCode::kInvalidArgument,
                             "stripe_size must be a 1 MiB multiple in [1 MiB, 1 GiB]");
    }
    InvalidateInodeMetaCache(ino);
    InvalidateDirCache(ino);
    for (int attempt = 0; attempt < 8; ++attempt) {
        auto raw = store_.Get(RouteKeys::InoGroup(ino), MetaKeys::InodeAttr());
        if (!raw) return raw.status();
        if (!raw.value().value.has_value()) {
            return Status::Error(ErrorCode::kNotFound, "inode not found");
        }
        InodeAttr attr;
        if (!DecodeInodeAttr(*raw.value().value, attr)) {
            return Status::Error(ErrorCode::kIoError, "corrupt inode attr");
        }
        if (attr.type == FileType::kRegular && attr.layout_type != LayoutType::kInline &&
            EffectiveStripeSize(attr) != policy.stripe_size) {
            return Status::Error(
                ErrorCode::kInvalidArgument,
                "cannot change stripe_size on a non-empty file that already has extents");
        }
        attr.stripe_count = policy.stripe_count;
        attr.stripe_size = policy.stripe_size;
        ++attr.layout_epoch;
        attr.ctime_ns = NowNs();

        backend::ConditionalWriteRequest req;
        req.route_key = RouteKeys::InoGroup(ino);
        req.request_id = NextRequestId("set-stripe");
        req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::InodeAttr(),
            .expected_value = *raw.value().value,
        });
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::InodeAttr(),
            .value = EncodeInodeAttr(attr),
        });
        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (wr.value().matched) {
            return Status::Ok();
        }
    }
    return Status::Error(ErrorCode::kConflict, "contention updating stripe policy");
}

Result<StripePolicy> MetaEngine::GetStripe(Ino ino) {
    auto attr = GetAttr(ino);
    if (!attr) return attr.status();
    return StripePolicy{
        .stripe_count = EffectiveStripeCount(attr.value()),
        .stripe_size = EffectiveStripeSize(attr.value()),
    };
}

Result<std::uint32_t> MetaEngine::ResolveDirShardCount(Ino dir_ino) {
    auto routing = ResolveDirRouting(dir_ino);
    if (!routing) return routing.status();
    return routing.value().WriteShardCount();
}

Result<Dentry> MetaEngine::Lookup(Ino parent_ino, std::string_view name) {
    if (!ValidName(name)) {
        return Status::Error(ErrorCode::kInvalidArgument, "invalid entry name");
    }
    const std::uint64_t now = NowNs();
    const std::string cache_key = MakeDentryCacheKey(parent_ino, name);
    {
        std::lock_guard<std::mutex> lock(meta_cache_mu_);
        if (meta_cache_opts_.enabled) {
            if (auto it = dentry_cache_.find(cache_key); it != dentry_cache_.end()) {
                if (now < it->second.expires_ns) {
                    meta_dentry_hits_.fetch_add(1, std::memory_order_relaxed);
                    return it->second.dentry;
                }
                dentry_cache_.erase(it);
            }
            meta_dentry_misses_.fetch_add(1, std::memory_order_relaxed);
        }
    }

    auto cache_dentry = [&](const Dentry& d) {
        std::lock_guard<std::mutex> lock(meta_cache_mu_);
        if (meta_cache_opts_.enabled && meta_cache_opts_.ttl_ms > 0) {
            if (dentry_cache_.size() >= meta_cache_opts_.max_dentries && !dentry_cache_.empty()) {
                dentry_cache_.erase(dentry_cache_.begin());
            }
            dentry_cache_[cache_key] = CachedDentryEntry{
                .dentry = d,
                .expires_ns = now + meta_cache_opts_.ttl_ms * 1000000ULL,
            };
        }
    };

    for (int attempt = 0; attempt < 2; ++attempt) {
        bool used_cache = false;
        {
            std::lock_guard<std::mutex> lock(dir_cache_mu_);
            used_cache = dir_shard_cache_.contains(parent_ino);
        }
        auto routing_res = ResolveDirRouting(parent_ino);
        if (!routing_res) return routing_res.status();
        const auto& routing = routing_res.value();

        const std::uint32_t primary_bucket = DirBucketFor(name, routing.WriteShardCount());
        auto res = store_.Get(RouteKeys::Dir(parent_ino, primary_bucket), MetaKeys::Dentry(name));
        if (!res) return res.status();
        if (res.value().value.has_value()) {
            Dentry d;
            if (!DecodeDentry(name, *res.value().value, d)) {
                return Status::Error(ErrorCode::kIoError, "corrupt dentry");
            }
            cache_dentry(d);
            return d;
        }

        // Dual-lookup fallback during online directory splitting.
        if (routing.state == DirShardState::kSplitting) {
            const std::uint32_t old_bucket = DirBucketFor(name, routing.shard_count);
            if (old_bucket != primary_bucket) {
                auto old_res =
                    store_.Get(RouteKeys::Dir(parent_ino, old_bucket), MetaKeys::Dentry(name));
                if (!old_res) return old_res.status();
                if (old_res.value().value.has_value()) {
                    Dentry d;
                    if (!DecodeDentry(name, *old_res.value().value, d)) {
                        return Status::Error(ErrorCode::kIoError, "corrupt dentry");
                    }
                    cache_dentry(d);
                    return d;
                }
            }
            // Retry once in case the entry moved from old_bucket to primary_bucket mid-lookup.
            if (attempt == 0) {
                InvalidateDirCache(parent_ino);
                continue;
            }
        } else if (attempt == 0 && used_cache) {
            // Heal stale client-local dir_shard_cache_ if another client split this directory.
            InvalidateDirCache(parent_ino);
            continue;
        }
        break;
    }
    return Status::Error(ErrorCode::kNotFound, "dentry not found");
}

Result<std::vector<Dentry>> MetaEngine::Readdir(Ino dir_ino) {
    auto dir_attr = GetAttr(dir_ino);
    if (!dir_attr) return dir_attr.status();
    if (dir_attr.value().type != FileType::kDirectory) {
        return Status::Error(ErrorCode::kNotDirectory, "target is not a directory");
    }

    std::vector<Dentry> entries;
    std::unordered_set<std::string> seen;
    const std::uint32_t buckets =
        (dir_attr.value().dir_shard_state == DirShardState::kSplitting &&
         dir_attr.value().dir_splitting_to > dir_attr.value().dir_shard_count)
            ? dir_attr.value().dir_splitting_to
            : std::max<std::uint32_t>(1U, dir_attr.value().dir_shard_count);
    for (std::uint32_t b = 0; b < buckets; ++b) {
        std::optional<std::string> cursor;
        while (true) {
            backend::KvScanRequest scan;
            scan.route_key = RouteKeys::Dir(dir_ino, b);
            scan.prefix = MetaKeys::DentryPrefix();
            scan.after_key = cursor;
            scan.limit = 512;

            auto page = store_.Scan(scan);
            if (!page) return page.status();
            for (const auto& kv : page.value().entries) {
                const std::string_view entry_name =
                    std::string_view(kv.key).substr(MetaKeys::DentryPrefix().size());
                Dentry d;
                if (!DecodeDentry(entry_name, kv.value, d)) {
                    return Status::Error(ErrorCode::kIoError, "corrupt dentry in readdir");
                }
                if (seen.insert(d.name).second) {
                    entries.push_back(std::move(d));
                }
            }
            if (!page.value().next_after_key.has_value()) break;
            cursor = page.value().next_after_key;
        }
    }
    return entries;
}

Status MetaEngine::CreateInodeAndDentry(Ino parent_ino,
                                        std::string_view name,
                                        FileType type,
                                        std::uint32_t mode,
                                        std::optional<std::string_view> symlink_target,
                                        InodeAttr* out_attr) {
    if (!ValidName(name)) {
        return Status::Error(ErrorCode::kInvalidArgument, "invalid entry name");
    }

    for (int split_attempt = 0; split_attempt < 4; ++split_attempt) {
        auto routing_res = ResolveDirRouting(parent_ino);
        if (!routing_res) return routing_res.status();
        const auto& routing = routing_res.value();

        const std::uint32_t write_shards = routing.WriteShardCount();
        const std::uint32_t bucket = DirBucketFor(name, write_shards);
        // During SPLITTING, prevent creating a duplicate name that still resides in the old bucket.
        if (routing.state == DirShardState::kSplitting) {
            const std::uint32_t old_bucket = DirBucketFor(name, routing.shard_count);
            if (old_bucket != bucket) {
                auto old_chk =
                    store_.Get(RouteKeys::Dir(parent_ino, old_bucket), MetaKeys::Dentry(name));
                if (!old_chk) return old_chk.status();
                if (old_chk.value().value.has_value()) {
                    return Status::Error(ErrorCode::kAlreadyExists, "dentry already exists");
                }
            }
        }
        auto parent_meta_res = GetDirBucketMeta(parent_ino, bucket);
        if (!parent_meta_res) return parent_meta_res.status();
        const auto [parent_meta, parent_meta_raw] = parent_meta_res.value();
        if (parent_meta.deleting) {
            return Status::Error(ErrorCode::kNotFound, "parent directory is being deleted");
        }
        // Fence stale local dir_shard_cache_: if SplitDirectory bumped this bucket's shard_count,
        // refresh routing and retry into the new target bucket.
        if (parent_meta.shard_count != write_shards) {
            InvalidateDirCache(parent_ino);
            continue;
        }

        auto ino_res = AllocateIno();
        if (!ino_res) return ino_res.status();
        const Ino child_ino = ino_res.value();
        const std::uint64_t now = NowNs();

        // Step 1a: Register orphan GC record BEFORE creating inode so crash at any
        // point is discoverable by GC without leaking FMeta memory.
        {
            backend::ConditionalWriteRequest gc_reg;
            gc_reg.route_key = RouteKeys::Gc(GcBucketFor(child_ino));
            gc_reg.request_id = NextRequestId("reg-orphan");
            gc_reg.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kPut,
                .key = MetaKeys::OrphanGc(child_ino),
                .value = EncodeU64(now),
            });
            if (auto r = store_.ConditionalWrite(gc_reg); !r) return r.status();
        }

        // Step 1b: Create inode with a SEPARATE "orphan" marker key so clearing the marker
        // never overwrites InodeAttr (eliminating the Lost Update race with concurrent writes).
        InodeAttr attr;
        attr.ino = child_ino;
        attr.type = type;
        attr.mode = mode;
        attr.nlink = (type == FileType::kDirectory) ? 2U : 1U;
        attr.size = symlink_target.has_value() ? symlink_target->size() : 0U;
        attr.atime_ns = now;
        attr.mtime_ns = now;
        attr.ctime_ns = now;
        attr.layout_type = LayoutType::kInline;
        attr.orphan = false;
        attr.dir_shard_count = 1;
        attr.parent_ino = (type == FileType::kDirectory) ? parent_ino : 0;
        attr.stripe_count = routing.stripe_count;
        attr.stripe_size = routing.stripe_size;

        backend::ConditionalWriteRequest ino_req;
        ino_req.route_key = RouteKeys::InoGroup(child_ino);
        ino_req.request_id = NextRequestId("create-ino");
        ino_req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::InodeAttr(),
            .expected_exists = false,
        });
        ino_req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::InodeAttr(),
            .value = EncodeInodeAttr(attr),
        });
        ino_req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::OrphanMark(),
            .value = "1",
        });
        if (symlink_target.has_value()) {
            ino_req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kPut,
                .key = MetaKeys::SymlinkTarget(),
                .value = std::string(*symlink_target),
            });
        }
        auto ino_wr = store_.ConditionalWrite(ino_req);
        if (!ino_wr || !ino_wr.value().matched) {
            backend::ConditionalWriteRequest gc_del;
            gc_del.route_key = RouteKeys::Gc(GcBucketFor(child_ino));
            gc_del.request_id = NextRequestId("del-orphan-reg");
            gc_del.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kDelete,
                .key = MetaKeys::OrphanGc(child_ino),
            });
            (void)store_.ConditionalWrite(gc_del);
            if (!ino_wr) return ino_wr.status();
            return Status::Error(ErrorCode::kConflict, "inode id collision");
        }

        if (type == FileType::kDirectory) {
            if (auto st = InitDirBucketMeta(child_ino, 0, 1); !st) return st;
        }

        // Step 2: Atomically insert dentry in parent dir bucket, comparing BOTH
        // meta (not deleting and shard_count unchanged!) and d/<name> absent.
        Dentry dentry{
            .name = std::string(name),
            .child_ino = child_ino,
            .type = type,
            .generation = attr.generation,
        };
        backend::ConditionalWriteRequest dir_req;
        dir_req.route_key = RouteKeys::Dir(parent_ino, bucket);
        dir_req.request_id = NextRequestId("create-dentry");
        dir_req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::DirMeta(),
            .expected_value = parent_meta_raw,
        });
        dir_req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::Dentry(name),
            .expected_exists = false,
        });
        dir_req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::Dentry(name),
            .value = EncodeDentry(dentry),
        });

        auto dir_wr = store_.ConditionalWrite(dir_req);
        if (!dir_wr || !dir_wr.value().matched) {
            if (type == FileType::kDirectory) {
                (void)DestroyFrozenDirectory(child_ino);
            } else {
                (void)ReclaimInode(child_ino);
            }
            backend::ConditionalWriteRequest gc_del;
            gc_del.route_key = RouteKeys::Gc(GcBucketFor(child_ino));
            gc_del.request_id = NextRequestId("del-orphan-fail");
            gc_del.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kDelete,
                .key = MetaKeys::OrphanGc(child_ino),
            });
            (void)store_.ConditionalWrite(gc_del);

            if (!dir_wr) return dir_wr.status();
            if (dir_wr.value().failed_key == MetaKeys::DirMeta()) {
                auto recheck = GetDirBucketMeta(parent_ino, bucket);
                if (recheck.ok() && !recheck.value().first.deleting &&
                    recheck.value().first.shard_count != write_shards) {
                    InvalidateDirCache(parent_ino);
                    continue;
                }
                return Status::Error(ErrorCode::kNotFound, "parent directory deleted concurrently");
            }
            return Status::Error(ErrorCode::kAlreadyExists, "dentry already exists");
        }

        // Step 3: Remove ONLY the independent "orphan" marker key & gc registration IN PARALLEL
        // (they live on disjoint route_keys: ino:<child> and gc:<bucket>, cutting 1 full Raft RTT).
        // Never touches InodeAttr, so concurrent writes to the new file are never overwritten!
        backend::ConditionalWriteRequest clear_orphan;
        clear_orphan.route_key = RouteKeys::InoGroup(child_ino);
        clear_orphan.request_id = NextRequestId("clear-orphan-mark");
        clear_orphan.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kDelete,
            .key = MetaKeys::OrphanMark(),
        });

        backend::ConditionalWriteRequest gc_del;
        gc_del.route_key = RouteKeys::Gc(GcBucketFor(child_ino));
        gc_del.request_id = NextRequestId("del-orphan-ok");
        gc_del.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kDelete,
            .key = MetaKeys::OrphanGc(child_ino),
        });

        if ((store_.Capabilities() & backend::kCapDynamicFhaSdk) != 0) {
            auto clear_task = AsyncExecutor::Default().Submit(
                [this, req = std::move(clear_orphan)]() { return store_.ConditionalWrite(req); });
            (void)store_.ConditionalWrite(gc_del);
            (void)clear_task.get();
        } else {
            (void)store_.ConditionalWrite(clear_orphan);
            (void)store_.ConditionalWrite(gc_del);
        }

        if (out_attr != nullptr) *out_attr = attr;
        InvalidateDentryMetaCache(parent_ino, name);
        InvalidateInodeMetaCache(child_ino);
        return Status::Ok();
    }
    return Status::Error(ErrorCode::kConflict, "directory shard layout changed repeatedly during create");
}

Result<InodeAttr> MetaEngine::Mkdir(Ino parent_ino, std::string_view name, std::uint32_t mode) {
    InodeAttr attr;
    auto st = CreateInodeAndDentry(parent_ino, name, FileType::kDirectory, mode, std::nullopt, &attr);
    if (!st) return st;
    return attr;
}

Result<InodeAttr> MetaEngine::Create(Ino parent_ino, std::string_view name, std::uint32_t mode) {
    InodeAttr attr;
    auto st = CreateInodeAndDentry(parent_ino, name, FileType::kRegular, mode, std::nullopt, &attr);
    if (!st) return st;
    return attr;
}

Result<InodeAttr> MetaEngine::Symlink(Ino parent_ino,
                                      std::string_view name,
                                      std::string_view target) {
    InodeAttr attr;
    auto st = CreateInodeAndDentry(parent_ino, name, FileType::kSymlink, 0777, target, &attr);
    if (!st) return st;
    return attr;
}

Result<std::string> MetaEngine::Readlink(Ino ino) {
    auto attr = GetAttr(ino);
    if (!attr) return attr.status();
    if (attr.value().type != FileType::kSymlink) {
        return Status::Error(ErrorCode::kInvalidArgument, "inode is not a symlink");
    }
    auto res = store_.Get(RouteKeys::InoGroup(ino), MetaKeys::SymlinkTarget());
    if (!res) return res.status();
    if (!res.value().value.has_value()) {
        return Status::Error(ErrorCode::kNotFound, "symlink target missing");
    }
    return *res.value().value;
}

Status MetaEngine::EnqueueBlobGc(std::uint64_t blob_seq_id) {
    if (blob_seq_id == 0) return Status::Ok();
    backend::ConditionalWriteRequest gc;
    gc.route_key = RouteKeys::Gc(GcBucketFor(blob_seq_id));
    gc.request_id = NextRequestId("enqueue-blob-gc");
    gc.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = MetaKeys::BlobGc(blob_seq_id),
        .value = EncodeU64(NowNs()),
    });
    auto wr = store_.ConditionalWrite(gc);
    return wr.ok() ? Status::Ok() : wr.status();
}

Result<bool> MetaEngine::HasActiveOpens(Ino ino) {
    backend::KvScanRequest scan;
    scan.route_key = RouteKeys::InoGroup(ino);
    scan.prefix = MetaKeys::OpenPrefix();
    scan.limit = 1;
    auto page = store_.Scan(scan);
    if (!page) return page.status();
    return !page.value().entries.empty();
}

Status MetaEngine::ReclaimInode(Ino ino) {
    // Step 1: Scan all ext/* keys, collect blob_seq_ids for physical DeleteBlob GC,
    // and delete all ext/* keys in bounded batches so no KV garbage leaks in FMeta.
    std::unordered_set<std::uint64_t> blobs_to_gc;
    while (true) {
        backend::KvScanRequest scan;
        scan.route_key = RouteKeys::InoGroup(ino);
        scan.prefix = MetaKeys::ExtentPrefix();
        scan.limit = 512;
        auto page = store_.Scan(scan);
        if (!page) return page.status();
        if (page.value().entries.empty()) break;

        backend::ConditionalWriteRequest del_ext;
        del_ext.route_key = RouteKeys::InoGroup(ino);
        del_ext.request_id = NextRequestId("reclaim-ext");
        for (const auto& kv : page.value().entries) {
            Extent ext;
            if (DecodeExtent(kv.value, ext) && !ext.is_hole && ext.blob_seq_id != 0) {
                blobs_to_gc.insert(ext.blob_seq_id);
            }
            del_ext.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kDelete,
                .key = kv.key,
            });
        }
        auto wr = store_.ConditionalWrite(del_ext);
        if (!wr) return wr.status();
    }

    // Step 1b: Scan all seg/*, seg_intent/*, and x/* keys so every 1:W File-Writer Segment Blob
    // and extended attribute owned by this file is reclaimed cleanly (zero FMeta KV leaks).
    for (const std::string& prefix :
         {MetaKeys::SegmentPrefix(), MetaKeys::SegmentIntentPrefix(), MetaKeys::XattrPrefix()}) {
        while (true) {
            backend::KvScanRequest scan;
            scan.route_key = RouteKeys::InoGroup(ino);
            scan.prefix = prefix;
            scan.limit = 512;
            auto page = store_.Scan(scan);
            if (!page) return page.status();
            if (page.value().entries.empty()) break;

            backend::ConditionalWriteRequest del_seg;
            del_seg.route_key = RouteKeys::InoGroup(ino);
            del_seg.request_id = NextRequestId("reclaim-seg");
            for (const auto& kv : page.value().entries) {
                if (prefix == MetaKeys::SegmentPrefix()) {
                    FileSegment seg;
                    if (DecodeFileSegment(kv.value, seg) && seg.blob_seq_id != 0) {
                        blobs_to_gc.insert(seg.blob_seq_id);
                    }
                }
                del_seg.mutations.push_back(backend::KvMutation{
                    .op = backend::KvMutation::Op::kDelete,
                    .key = kv.key,
                });
            }
            auto wr = store_.ConditionalWrite(del_seg);
            if (!wr) return wr.status();
        }
    }

    for (std::uint64_t seq : blobs_to_gc) {
        if (auto st = EnqueueBlobGc(seq); !st) return st;
    }

    // Step 2: Delete core inode keys.
    backend::ConditionalWriteRequest del_core;
    del_core.route_key = RouteKeys::InoGroup(ino);
    del_core.request_id = NextRequestId("reclaim-ino");
    for (const std::string& k : {MetaKeys::InodeAttr(), MetaKeys::InlineData(),
                                 MetaKeys::SymlinkTarget(), MetaKeys::OrphanMark(),
                                 MetaKeys::Caps(), MetaKeys::PosixLockTable()}) {
        del_core.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kDelete,
            .key = k,
        });
    }
    auto wr = store_.ConditionalWrite(del_core);
    if (!wr) return wr.status();

    // Clear orphan gc entry if present.
    backend::ConditionalWriteRequest del_gc;
    del_gc.route_key = RouteKeys::Gc(GcBucketFor(ino));
    del_gc.request_id = NextRequestId("clear-orphan-gc");
    del_gc.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kDelete,
        .key = MetaKeys::OrphanGc(ino),
    });
    (void)store_.ConditionalWrite(del_gc);
    return Status::Ok();
}

Status MetaEngine::OpenFile(Ino ino, std::string_view session_id) {
    if (session_id.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "session_id required");
    }
    const std::string route = RouteKeys::InoGroup(ino);
    const std::string open_key = MetaKeys::OpenRef(session_id);

    for (int attempt = 0; attempt < 8; ++attempt) {
        auto attr_raw = store_.Get(route, MetaKeys::InodeAttr());
        if (!attr_raw) return attr_raw.status();
        if (!attr_raw.value().value.has_value()) {
            return Status::Error(ErrorCode::kNotFound, "inode not found");
        }
        auto cur_open = store_.Get(route, open_key);
        if (!cur_open) return cur_open.status();

        std::uint64_t ref_count = 0;
        if (cur_open.value().value.has_value()) {
            (void)DecodeU64(*cur_open.value().value, ref_count);
        }

        backend::ConditionalWriteRequest req;
        req.route_key = route;
        req.request_id = NextRequestId("open-file");
        req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::InodeAttr(),
            .expected_exists = true,
        });
        if (cur_open.value().value.has_value()) {
            req.compares.push_back(backend::KvCompare{
                .key = open_key,
                .expected_value = *cur_open.value().value,
            });
        } else {
            req.compares.push_back(backend::KvCompare{
                .key = open_key,
                .expected_exists = false,
            });
        }
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = open_key,
            .value = EncodeU64(ref_count + 1),
        });
        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (wr.value().matched) return Status::Ok();
    }
    return Status::Error(ErrorCode::kConflict, "contention updating open ref");
}

Status MetaEngine::CloseFile(Ino ino, std::string_view session_id) {
    if (session_id.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "session_id required");
    }
    const std::string route = RouteKeys::InoGroup(ino);
    const std::string open_key = MetaKeys::OpenRef(session_id);

    for (int attempt = 0; attempt < 8; ++attempt) {
        auto cur_open = store_.Get(route, open_key);
        if (!cur_open) return cur_open.status();
        if (!cur_open.value().value.has_value()) {
            return Status::Ok();
        }
        std::uint64_t ref_count = 0;
        (void)DecodeU64(*cur_open.value().value, ref_count);

        backend::ConditionalWriteRequest req;
        req.route_key = route;
        req.request_id = NextRequestId("close-file");
        req.compares.push_back(backend::KvCompare{
            .key = open_key,
            .expected_value = *cur_open.value().value,
        });
        if (ref_count <= 1) {
            req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kDelete,
                .key = open_key,
            });
        } else {
            req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kPut,
                .key = open_key,
                .value = EncodeU64(ref_count - 1),
            });
        }
        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (wr.value().matched) {
            if (ref_count <= 1) {
                auto attr = GetAttr(ino);
                if (attr.ok() && attr.value().nlink == 0) {
                    auto opens = HasActiveOpens(ino);
                    if (opens.ok() && !opens.value()) {
                        return ReclaimInode(ino);
                    }
                }
            }
            return Status::Ok();
        }
    }
    return Status::Error(ErrorCode::kConflict, "contention closing file");
}

Status MetaEngine::AdjustNlink(Ino ino, std::int32_t delta, bool reject_directory) {
    for (int attempt = 0; attempt < 8; ++attempt) {
        auto raw = store_.Get(RouteKeys::InoGroup(ino), MetaKeys::InodeAttr());
        if (!raw) return raw.status();
        if (!raw.value().value.has_value()) {
            return Status::Error(ErrorCode::kNotFound, "inode not found");
        }
        InodeAttr attr;
        if (!DecodeInodeAttr(*raw.value().value, attr)) {
            return Status::Error(ErrorCode::kIoError, "corrupt inode attr");
        }
        if (reject_directory && attr.type == FileType::kDirectory) {
            return Status::Error(ErrorCode::kIsDirectory, "operation not permitted on directory");
        }
        const std::int64_t updated = static_cast<std::int64_t>(attr.nlink) + delta;
        attr.nlink = updated < 0 ? 0U : static_cast<std::uint32_t>(updated);
        attr.ctime_ns = NowNs();

        // Always persist nlink=0 first rather than blindly deleting attr,
        // so active open handles keep reading/writing (POSIX unlink-while-open).
        backend::ConditionalWriteRequest req;
        req.route_key = RouteKeys::InoGroup(ino);
        req.request_id = NextRequestId("adjust-nlink");
        req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::InodeAttr(),
            .expected_value = *raw.value().value,
        });
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::InodeAttr(),
            .value = EncodeInodeAttr(attr),
        });
        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (wr.value().matched) {
            if (attr.nlink == 0) {
                auto opens = HasActiveOpens(ino);
                if (!opens) return opens.status();
                if (!opens.value()) {
                    return ReclaimInode(ino);
                }
                // Still open by >=1 session: register in gc/orphan for crash recovery.
                backend::ConditionalWriteRequest gc;
                gc.route_key = RouteKeys::Gc(GcBucketFor(ino));
                gc.request_id = NextRequestId("enqueue-open-orphan");
                gc.mutations.push_back(backend::KvMutation{
                    .op = backend::KvMutation::Op::kPut,
                    .key = MetaKeys::OrphanGc(ino),
                    .value = EncodeU64(NowNs()),
                });
                (void)store_.ConditionalWrite(gc);
            }
            return Status::Ok();
        }
    }
    return Status::Error(ErrorCode::kConflict, "contention updating nlink");
}

Status MetaEngine::DecrementNlink(Ino ino) {
    return AdjustNlink(ino, -1, false);
}

Status MetaEngine::Link(Ino target_ino, Ino dst_parent_ino, std::string_view dst_name) {
    if (!ValidName(dst_name)) {
        return Status::Error(ErrorCode::kInvalidArgument, "invalid dst_name");
    }
    auto parent = GetAttr(dst_parent_ino);
    if (!parent) return parent.status();
    if (parent.value().type != FileType::kDirectory) {
        return Status::Error(ErrorCode::kNotDirectory, "destination parent is not a directory");
    }

    const std::uint32_t bucket = DirBucketFor(dst_name, parent.value().dir_shard_count);
    auto parent_meta_res = GetDirBucketMeta(dst_parent_ino, bucket);
    if (!parent_meta_res) return parent_meta_res.status();
    const auto [parent_meta, parent_meta_raw] = parent_meta_res.value();
    if (parent_meta.deleting) {
        return Status::Error(ErrorCode::kNotFound, "destination directory is being deleted");
    }

    auto target = GetAttr(target_ino);
    if (!target) return target.status();
    if (target.value().type == FileType::kDirectory) {
        return Status::Error(ErrorCode::kIsDirectory, "hard link on directory is forbidden");
    }

    auto inc = AdjustNlink(target_ino, +1, true);
    if (!inc) return inc;

    Dentry dentry{
        .name = std::string(dst_name),
        .child_ino = target_ino,
        .type = target.value().type,
        .generation = target.value().generation,
    };
    backend::ConditionalWriteRequest req;
    req.route_key = RouteKeys::Dir(dst_parent_ino, bucket);
    req.request_id = NextRequestId("link-dentry");
    req.compares.push_back(backend::KvCompare{
        .key = MetaKeys::DirMeta(),
        .expected_value = parent_meta_raw,
    });
    req.compares.push_back(backend::KvCompare{
        .key = MetaKeys::Dentry(dst_name),
        .expected_exists = false,
    });
    req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = MetaKeys::Dentry(dst_name),
        .value = EncodeDentry(dentry),
    });

    auto wr = store_.ConditionalWrite(req);
    if (!wr || !wr.value().matched) {
        (void)DecrementNlink(target_ino);
        if (!wr) return wr.status();
        if (wr.value().failed_key == MetaKeys::DirMeta()) {
            return Status::Error(ErrorCode::kNotFound, "destination directory deleted concurrently");
        }
        return Status::Error(ErrorCode::kAlreadyExists, "destination dentry already exists");
    }
    return Status::Ok();
}

Status MetaEngine::Unlink(Ino parent_ino, std::string_view name) {
    if (!ValidName(name)) {
        return Status::Error(ErrorCode::kInvalidArgument, "invalid name");
    }
    const std::string key = MetaKeys::Dentry(name);
    for (int attempt = 0; attempt < 4; ++attempt) {
        auto parent = GetAttr(parent_ino);
        if (!parent) return parent.status();
        if (parent.value().type != FileType::kDirectory) {
            return Status::Error(ErrorCode::kNotDirectory, "parent is not a directory");
        }
        const std::uint32_t write_shards =
            (parent.value().dir_shard_state == DirShardState::kSplitting &&
             parent.value().dir_splitting_to > parent.value().dir_shard_count)
                ? parent.value().dir_splitting_to
                : std::max<std::uint32_t>(1U, parent.value().dir_shard_count);
        std::uint32_t bucket = DirBucketFor(name, write_shards);
        std::string route = RouteKeys::Dir(parent_ino, bucket);

        auto cur = store_.Get(route, key);
        if (!cur) return cur.status();
        bool found_in_old = false;
        if (!cur.value().value.has_value() &&
            parent.value().dir_shard_state == DirShardState::kSplitting) {
            const std::uint32_t old_bucket = DirBucketFor(name, parent.value().dir_shard_count);
            if (old_bucket != bucket) {
                bucket = old_bucket;
                route = RouteKeys::Dir(parent_ino, bucket);
                cur = store_.Get(route, key);
                if (!cur) return cur.status();
                found_in_old = cur.value().value.has_value();
            }
        }
        if (!cur.value().value.has_value()) {
            if (parent.value().dir_shard_state == DirShardState::kSplitting && attempt < 3) {
                continue;  // Entry may have moved from old_bucket to write_bucket concurrently.
            }
            return Status::Error(ErrorCode::kNotFound, "dentry not found");
        }
        Dentry d;
        if (!DecodeDentry(name, *cur.value().value, d)) {
            return Status::Error(ErrorCode::kIoError, "corrupt dentry");
        }
        if (d.type == FileType::kDirectory) {
            return Status::Error(ErrorCode::kIsDirectory, "use rmdir to remove directories");
        }
        if (!d.pending_tx_id.empty()) {
            return Status::Error(ErrorCode::kBusy, "dentry locked by pending rename");
        }

        backend::ConditionalWriteRequest req;
        req.route_key = route;
        req.request_id = NextRequestId("unlink");
        req.compares.push_back(backend::KvCompare{
            .key = key,
            .expected_value = *cur.value().value,
        });
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kDelete,
            .key = key,
        });
        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (!wr.value().matched) {
            if (attempt < 3) {
                InvalidateDirCache(parent_ino);
                continue;  // SplitDirectory migrated the dentry; retry on the new bucket.
            }
            return Status::Error(ErrorCode::kConflict, "concurrent dentry mutation during unlink");
        }
        // If we deleted from write_bucket during SPLITTING, also best-effort remove any stale
        // copy still sitting in old_bucket so SplitDirectory never resurrects it.
        if (!found_in_old && parent.value().dir_shard_state == DirShardState::kSplitting) {
            const std::uint32_t old_bucket = DirBucketFor(name, parent.value().dir_shard_count);
            if (old_bucket != bucket) {
                backend::ConditionalWriteRequest del_old;
                del_old.route_key = RouteKeys::Dir(parent_ino, old_bucket);
                del_old.request_id = NextRequestId("unlink-old");
                del_old.mutations.push_back(backend::KvMutation{
                    .op = backend::KvMutation::Op::kDelete,
                    .key = key,
                });
                (void)store_.ConditionalWrite(del_old);
            }
        }
        InvalidateDentryMetaCache(parent_ino, name);
        InvalidateInodeMetaCache(d.child_ino);
        return DecrementNlink(d.child_ino);
    }
    return Status::Error(ErrorCode::kConflict, "concurrent dentry mutation during unlink");
}

Status MetaEngine::Rmdir(Ino parent_ino, std::string_view name) {
    InvalidateDentryMetaCache(parent_ino, name);
    auto entry = Lookup(parent_ino, name);
    if (!entry) return entry.status();
    if (entry.value().type != FileType::kDirectory) {
        return Status::Error(ErrorCode::kNotDirectory, "target is not a directory");
    }
    if (!entry.value().pending_tx_id.empty()) {
        return Status::Error(ErrorCode::kBusy, "directory locked by pending rename");
    }

    // Freeze child directory FIRST and re-verify emptiness AFTER freezing.
    // Eliminates the rmdir-vs-create TOCTOU orphan race completely.
    if (auto st = FreezeEmptyDirectory(entry.value().child_ino); !st) {
        return st;
    }

    auto parent = GetAttr(parent_ino);
    if (!parent) {
        (void)UnfreezeDirectory(entry.value().child_ino);
        return parent.status();
    }
    const std::uint32_t write_shards =
        (parent.value().dir_shard_state == DirShardState::kSplitting &&
         parent.value().dir_splitting_to > parent.value().dir_shard_count)
            ? parent.value().dir_splitting_to
            : std::max<std::uint32_t>(1U, parent.value().dir_shard_count);
    std::uint32_t bucket = DirBucketFor(name, write_shards);
    std::string route = RouteKeys::Dir(parent_ino, bucket);
    const std::string key = MetaKeys::Dentry(name);

    auto cur = store_.Get(route, key);
    if (cur.ok() && !cur.value().value.has_value() &&
        parent.value().dir_shard_state == DirShardState::kSplitting) {
        const std::uint32_t old_bucket = DirBucketFor(name, parent.value().dir_shard_count);
        if (old_bucket != bucket) {
            bucket = old_bucket;
            route = RouteKeys::Dir(parent_ino, bucket);
            cur = store_.Get(route, key);
        }
    }
    if (!cur || !cur.value().value.has_value()) {
        (void)UnfreezeDirectory(entry.value().child_ino);
        return Status::Error(ErrorCode::kNotFound, "directory entry disappeared");
    }

    backend::ConditionalWriteRequest req;
    req.route_key = route;
    req.request_id = NextRequestId("rmdir");
    req.compares.push_back(backend::KvCompare{
        .key = key,
        .expected_value = *cur.value().value,
    });
    req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kDelete,
        .key = key,
    });
    auto wr = store_.ConditionalWrite(req);
    if (!wr || !wr.value().matched) {
        (void)UnfreezeDirectory(entry.value().child_ino);
        if (!wr) return wr.status();
        return Status::Error(ErrorCode::kConflict, "concurrent mutation during rmdir");
    }

    return DestroyFrozenDirectory(entry.value().child_ino);
}

Status MetaEngine::RenameSameBucket(Ino dir_ino,
                                    std::uint32_t bucket,
                                    std::string_view src_name,
                                    std::string_view dst_name) {
    if (src_name == dst_name) return Status::Ok();

    const std::string route = RouteKeys::Dir(dir_ino, bucket);
    const std::string src_key = MetaKeys::Dentry(src_name);
    const std::string dst_key = MetaKeys::Dentry(dst_name);

    auto src_get = store_.Get(route, src_key);
    if (!src_get) return src_get.status();
    if (!src_get.value().value.has_value()) {
        return Status::Error(ErrorCode::kNotFound, "source dentry not found");
    }
    Dentry src_dentry;
    if (!DecodeDentry(src_name, *src_get.value().value, src_dentry)) {
        return Status::Error(ErrorCode::kIoError, "corrupt src dentry");
    }
    if (!src_dentry.pending_tx_id.empty()) {
        return Status::Error(ErrorCode::kBusy, "source dentry locked by pending rename");
    }

    auto dst_get = store_.Get(route, dst_key);
    if (!dst_get) return dst_get.status();

    std::optional<std::pair<Ino, FileType>> replaced;
    if (dst_get.value().value.has_value()) {
        Dentry dst_dentry;
        if (!DecodeDentry(dst_name, *dst_get.value().value, dst_dentry)) {
            return Status::Error(ErrorCode::kIoError, "corrupt dst dentry");
        }
        // POSIX type compatibility checks.
        if (src_dentry.type == FileType::kDirectory && dst_dentry.type != FileType::kDirectory) {
            return Status::Error(ErrorCode::kNotDirectory, "cannot overwrite non-dir with dir");
        }
        if (src_dentry.type != FileType::kDirectory && dst_dentry.type == FileType::kDirectory) {
            return Status::Error(ErrorCode::kIsDirectory, "cannot overwrite dir with non-dir");
        }
        if (dst_dentry.type == FileType::kDirectory) {
            if (auto st = FreezeEmptyDirectory(dst_dentry.child_ino); !st) {
                return st;
            }
        }
        replaced = std::make_pair(dst_dentry.child_ino, dst_dentry.type);
    }

    backend::ConditionalWriteRequest req;
    req.route_key = route;
    req.request_id = NextRequestId("rename-same");
    req.compares.push_back(backend::KvCompare{
        .key = src_key,
        .expected_value = *src_get.value().value,
    });
    if (dst_get.value().value.has_value()) {
        req.compares.push_back(backend::KvCompare{
            .key = dst_key,
            .expected_value = *dst_get.value().value,
        });
    } else {
        req.compares.push_back(backend::KvCompare{
            .key = dst_key,
            .expected_exists = false,
        });
    }
    req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kDelete,
        .key = src_key,
    });
    req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = dst_key,
        .value = *src_get.value().value,
    });

    auto wr = store_.ConditionalWrite(req);
    if (!wr || !wr.value().matched) {
        if (replaced.has_value() && replaced->second == FileType::kDirectory) {
            (void)UnfreezeDirectory(replaced->first);
        }
        if (!wr) return wr.status();
        return Status::Error(ErrorCode::kConflict, "concurrent modification during rename");
    }
    if (replaced.has_value()) {
        if (replaced->second == FileType::kDirectory) {
            (void)DestroyFrozenDirectory(replaced->first);
        } else {
            (void)DecrementNlink(replaced->first);
        }
    }
    return Status::Ok();
}

Status MetaEngine::FinishCommittedIntent(const CrossTxnIntent& intent) {
    const std::string src_route = RouteKeys::Dir(intent.src_parent_ino, intent.src_bucket);
    const std::string src_key = MetaKeys::Dentry(intent.src_name);
    const std::string tx_route = RouteKeys::Tx(TxBucketFor(intent.tx_id));
    const std::string tx_key = MetaKeys::TxIntent(intent.tx_id);

    // 1. If moving a directory, update its parent_ino pointer idempotently.
    if (intent.target_type == FileType::kDirectory) {
        (void)UpdateDirectoryParent(intent.target_ino, intent.dst_parent_ino);
    }

    // 2. Delete locked source dentry (compare locked value so never deletes a newer entry).
    backend::ConditionalWriteRequest del_src;
    del_src.route_key = src_route;
    del_src.request_id = intent.tx_id + ":delsrc";
    del_src.compares.push_back(backend::KvCompare{
        .key = src_key,
        .expected_value = intent.locked_src_dentry,
    });
    del_src.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kDelete,
        .key = src_key,
    });
    (void)store_.ConditionalWrite(del_src);

    // 3. Clean up replaced destination target (file vs directory handled properly).
    if (intent.replaced_ino != 0) {
        if (intent.replaced_type == FileType::kDirectory) {
            (void)DestroyFrozenDirectory(intent.replaced_ino);
        } else {
            (void)DecrementNlink(intent.replaced_ino);
        }
    }

    // 4. Release directory rename lock if held.
    if (intent.holds_dir_lock) {
        (void)ReleaseDirRenameLock(intent.tx_id);
    }

    // 5. Remove completed Intent.
    backend::ConditionalWriteRequest del_intent;
    del_intent.route_key = tx_route;
    del_intent.request_id = intent.tx_id + ":done";
    del_intent.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kDelete,
        .key = tx_key,
    });
    (void)store_.ConditionalWrite(del_intent);
    return Status::Ok();
}

Status MetaEngine::RollbackPreparingIntent(const CrossTxnIntent& intent) {
    const std::string src_route = RouteKeys::Dir(intent.src_parent_ino, intent.src_bucket);
    const std::string src_key = MetaKeys::Dentry(intent.src_name);
    const std::string tx_route = RouteKeys::Tx(TxBucketFor(intent.tx_id));
    const std::string tx_key = MetaKeys::TxIntent(intent.tx_id);

    // 1. Restore source dentry if still locked by this tx_id.
    if (!intent.locked_src_dentry.empty() && !intent.orig_src_dentry.empty()) {
        backend::ConditionalWriteRequest unlock;
        unlock.route_key = src_route;
        unlock.request_id = intent.tx_id + ":rollback";
        unlock.compares.push_back(backend::KvCompare{
            .key = src_key,
            .expected_value = intent.locked_src_dentry,
        });
        unlock.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = src_key,
            .value = intent.orig_src_dentry,
        });
        (void)store_.ConditionalWrite(unlock);
    }

    // 2. Unfreeze replaced empty directory if frozen before commit.
    if (intent.replaced_ino != 0 && intent.replaced_type == FileType::kDirectory) {
        (void)UnfreezeDirectory(intent.replaced_ino);
    }

    // 3. Release directory rename lock if held.
    if (intent.holds_dir_lock) {
        (void)ReleaseDirRenameLock(intent.tx_id);
    }

    // 4. Remove aborted Intent.
    backend::ConditionalWriteRequest del_intent;
    del_intent.route_key = tx_route;
    del_intent.request_id = intent.tx_id + ":abort-done";
    del_intent.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kDelete,
        .key = tx_key,
    });
    (void)store_.ConditionalWrite(del_intent);
    return Status::Ok();
}

Status MetaEngine::RenameCrossGroup(Ino src_parent,
                                    std::uint32_t src_bucket,
                                    std::string_view src_name,
                                    Ino dst_parent,
                                    std::uint32_t dst_bucket,
                                    std::string_view dst_name) {
    const std::string tx_id = NextRequestId("xrename");
    const std::string tx_route = RouteKeys::Tx(TxBucketFor(tx_id));
    const std::string tx_key = MetaKeys::TxIntent(tx_id);
    const std::string src_route = RouteKeys::Dir(src_parent, src_bucket);
    const std::string src_key = MetaKeys::Dentry(src_name);
    const std::string dst_route = RouteKeys::Dir(dst_parent, dst_bucket);
    const std::string dst_key = MetaKeys::Dentry(dst_name);

    // Inspect source dentry first.
    auto src_get = store_.Get(src_route, src_key);
    if (!src_get) return src_get.status();
    if (!src_get.value().value.has_value()) {
        return Status::Error(ErrorCode::kNotFound, "source dentry not found");
    }
    Dentry src_dentry;
    if (!DecodeDentry(src_name, *src_get.value().value, src_dentry)) {
        return Status::Error(ErrorCode::kIoError, "corrupt source dentry");
    }
    if (!src_dentry.pending_tx_id.empty()) {
        return Status::Error(ErrorCode::kBusy, "source dentry locked by another rename");
    }

    // Step 1: If moving a directory, serialize directory topology moves and check cycles.
    bool holds_dir_lock = false;
    if (src_dentry.type == FileType::kDirectory) {
        if (auto st = AcquireDirRenameLock(tx_id); !st) return st;
        holds_dir_lock = true;
        if (auto st = CheckNoCycle(src_dentry.child_ino, dst_parent); !st) {
            (void)ReleaseDirRenameLock(tx_id);
            return st;
        }
    }

    auto dst_meta_res = GetDirBucketMeta(dst_parent, dst_bucket);
    if (!dst_meta_res) {
        if (holds_dir_lock) (void)ReleaseDirRenameLock(tx_id);
        return dst_meta_res.status();
    }
    const auto [dst_meta, dst_meta_raw] = dst_meta_res.value();
    if (dst_meta.deleting) {
        if (holds_dir_lock) (void)ReleaseDirRenameLock(tx_id);
        return Status::Error(ErrorCode::kNotFound, "destination directory is being deleted");
    }

    Dentry locked_src = src_dentry;
    locked_src.pending_tx_id = tx_id;
    const std::string locked_src_val = EncodeDentry(locked_src);

    CrossTxnIntent intent{
        .tx_id = tx_id,
        .state = CrossTxnState::kPreparing,
        .src_parent_ino = src_parent,
        .src_bucket = src_bucket,
        .src_name = std::string(src_name),
        .dst_parent_ino = dst_parent,
        .dst_bucket = dst_bucket,
        .dst_name = std::string(dst_name),
        .target_ino = src_dentry.child_ino,
        .target_type = src_dentry.type,
        .replaced_ino = 0,
        .replaced_type = FileType::kUnknown,
        .orig_src_dentry = *src_get.value().value,
        .locked_src_dentry = locked_src_val,
        .holds_dir_lock = holds_dir_lock,
    };

    // Step 2: Persist FULL PREPARING Intent BEFORE locking source dentry.
    {
        backend::ConditionalWriteRequest intent_prep;
        intent_prep.route_key = tx_route;
        intent_prep.request_id = tx_id + ":prep";
        intent_prep.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = tx_key,
            .value = EncodeIntent(intent),
        });
        if (auto r = store_.ConditionalWrite(intent_prep); !r) {
            if (holds_dir_lock) (void)ReleaseDirRenameLock(tx_id);
            return r.status();
        }
    }

    // Step 3: Lock source dentry with pending_tx_id.
    {
        backend::ConditionalWriteRequest lock_req;
        lock_req.route_key = src_route;
        lock_req.request_id = tx_id + ":lock";
        lock_req.compares.push_back(backend::KvCompare{
            .key = src_key,
            .expected_value = intent.orig_src_dentry,
        });
        lock_req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = src_key,
            .value = locked_src_val,
        });
        auto lock_wr = store_.ConditionalWrite(lock_req);
        if (!lock_wr || !lock_wr.value().matched) {
            (void)RollbackPreparingIntent(intent);
            if (!lock_wr) return lock_wr.status();
            return Status::Error(ErrorCode::kConflict, "source dentry changed during rename lock");
        }
    }

    if (rename_fault_point_ == RenameFaultPoint::kAfterLockSrcBeforeDst) {
        return Status::Error(ErrorCode::kIoError, "injected crash before rename commit point");
    }

    // Step 4: Inspect destination and freeze empty target dir if overwriting a directory.
    auto dst_get = store_.Get(dst_route, dst_key);
    if (!dst_get) {
        (void)RollbackPreparingIntent(intent);
        return dst_get.status();
    }
    if (dst_get.value().value.has_value()) {
        Dentry old_dst;
        if (!DecodeDentry(dst_name, *dst_get.value().value, old_dst)) {
            (void)RollbackPreparingIntent(intent);
            return Status::Error(ErrorCode::kIoError, "corrupt dst dentry");
        }
        if (src_dentry.type == FileType::kDirectory && old_dst.type != FileType::kDirectory) {
            (void)RollbackPreparingIntent(intent);
            return Status::Error(ErrorCode::kNotDirectory, "cannot overwrite non-dir with dir");
        }
        if (src_dentry.type != FileType::kDirectory && old_dst.type == FileType::kDirectory) {
            (void)RollbackPreparingIntent(intent);
            return Status::Error(ErrorCode::kIsDirectory, "cannot overwrite dir with non-dir");
        }
        if (old_dst.type == FileType::kDirectory) {
            if (auto st = FreezeEmptyDirectory(old_dst.child_ino); !st) {
                (void)RollbackPreparingIntent(intent);
                return st;
            }
        }
        intent.replaced_ino = old_dst.child_ino;
        intent.replaced_type = old_dst.type;

        // Persist updated replaced target into Intent before Commit Point so crash recovery
        // knows which replaced inode to clean up or unfreeze.
        backend::ConditionalWriteRequest update_intent;
        update_intent.route_key = tx_route;
        update_intent.request_id = tx_id + ":prep-replaced";
        update_intent.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = tx_key,
            .value = EncodeIntent(intent),
        });
        if (auto r = store_.ConditionalWrite(update_intent); !r) {
            (void)RollbackPreparingIntent(intent);
            return r.status();
        }
    }

    // Step 5 (Commit Point): Atomically install destination dentry.
    Dentry new_dst = src_dentry;
    new_dst.name.assign(dst_name);
    new_dst.pending_tx_id.clear();

    backend::ConditionalWriteRequest dst_req;
    dst_req.route_key = dst_route;
    dst_req.request_id = tx_id + ":dst";
    dst_req.compares.push_back(backend::KvCompare{
        .key = MetaKeys::DirMeta(),
        .expected_value = dst_meta_raw,
    });
    if (dst_get.value().value.has_value()) {
        dst_req.compares.push_back(backend::KvCompare{
            .key = dst_key,
            .expected_value = *dst_get.value().value,
        });
    } else {
        dst_req.compares.push_back(backend::KvCompare{
            .key = dst_key,
            .expected_exists = false,
        });
    }
    dst_req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = dst_key,
        .value = EncodeDentry(new_dst),
    });

    auto dst_wr = store_.ConditionalWrite(dst_req);
    if (!dst_wr || !dst_wr.value().matched) {
        (void)RollbackPreparingIntent(intent);
        if (!dst_wr) return dst_wr.status();
        if (dst_wr.value().failed_key == MetaKeys::DirMeta()) {
            return Status::Error(ErrorCode::kNotFound, "destination directory deleted concurrently");
        }
        return Status::Error(ErrorCode::kConflict, "dst modified concurrently during rename");
    }

    if (rename_fault_point_ == RenameFaultPoint::kAfterDstCommitBeforeCleanup) {
        return Status::Error(ErrorCode::kIoError, "injected crash after rename commit point");
    }

    // Step 6: Mark Intent COMMITTED and finish cleanup idempotently.
    intent.state = CrossTxnState::kCommitted;
    backend::ConditionalWriteRequest intent_commit;
    intent_commit.route_key = tx_route;
    intent_commit.request_id = tx_id + ":commit";
    intent_commit.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = tx_key,
        .value = EncodeIntent(intent),
    });
    (void)store_.ConditionalWrite(intent_commit);

    return FinishCommittedIntent(intent);
}

Result<std::size_t> MetaEngine::RecoverPendingIntents() {
    std::size_t recovered = 0;
    for (std::uint32_t b = 0; b < kTxBucketCount; ++b) {
        backend::KvScanRequest scan;
        scan.route_key = RouteKeys::Tx(b);
        scan.prefix = MetaKeys::TxPrefix();
        scan.limit = 512;
        auto page = store_.Scan(scan);
        if (!page) return page.status();

        for (const auto& kv : page.value().entries) {
            CrossTxnIntent intent;
            if (!DecodeIntent(kv.value, intent)) {
                return Status::Error(ErrorCode::kIoError, "corrupt intent during recovery");
            }
            bool committed = (intent.state == CrossTxnState::kCommitted);
            if (!committed) {
                // Probe Commit Point: check whether destination already points to target_ino.
                const std::string dst_route = RouteKeys::Dir(intent.dst_parent_ino, intent.dst_bucket);
                const std::string dst_key = MetaKeys::Dentry(intent.dst_name);
                auto dst_get = store_.Get(dst_route, dst_key);
                if (!dst_get) return dst_get.status();
                if (dst_get.value().value.has_value()) {
                    Dentry cur_dst;
                    if (DecodeDentry(intent.dst_name, *dst_get.value().value, cur_dst) &&
                        cur_dst.child_ino == intent.target_ino) {
                        committed = true;
                    }
                }
            }
            if (committed) {
                if (auto st = FinishCommittedIntent(intent); !st) return st;
            } else {
                if (auto st = RollbackPreparingIntent(intent); !st) return st;
            }
            ++recovered;
        }
    }
    return recovered;
}

Status MetaEngine::Rename(Ino src_parent,
                          std::string_view src_name,
                          Ino dst_parent,
                          std::string_view dst_name) {
    InvalidateDentryMetaCache(src_parent, src_name);
    InvalidateDentryMetaCache(dst_parent, dst_name);
    if (!ValidName(src_name) || !ValidName(dst_name)) {
        return Status::Error(ErrorCode::kInvalidArgument, "invalid rename name");
    }
    auto sp = GetAttr(src_parent);
    if (!sp) return sp.status();
    auto dp = GetAttr(dst_parent);
    if (!dp) return dp.status();
    if (sp.value().type != FileType::kDirectory || dp.value().type != FileType::kDirectory) {
        return Status::Error(ErrorCode::kNotDirectory, "rename parent must be directory");
    }

    const auto effective_shards = [](const InodeAttr& a) {
        return (a.dir_shard_state == DirShardState::kSplitting &&
                a.dir_splitting_to > a.dir_shard_count)
                   ? a.dir_splitting_to
                   : std::max<std::uint32_t>(1U, a.dir_shard_count);
    };
    std::uint32_t src_bucket = DirBucketFor(src_name, effective_shards(sp.value()));
    if (sp.value().dir_shard_state == DirShardState::kSplitting) {
        auto probe = store_.Get(RouteKeys::Dir(src_parent, src_bucket), MetaKeys::Dentry(src_name));
        if (probe.ok() && !probe.value().value.has_value()) {
            src_bucket = DirBucketFor(src_name, sp.value().dir_shard_count);
        }
    }
    const std::uint32_t dst_bucket = DirBucketFor(dst_name, effective_shards(dp.value()));

    if (src_parent == dst_parent && src_bucket == dst_bucket) {
        return RenameSameBucket(src_parent, src_bucket, src_name, dst_name);
    }
    return RenameCrossGroup(src_parent, src_bucket, src_name, dst_parent, dst_bucket, dst_name);
}

Status MetaEngine::PutInline(Ino ino, std::string_view data) {
    InvalidateInodeMetaCache(ino);
    if (data.size() > kDefaultInlineMaxBytes) {
        return Status::Error(ErrorCode::kInvalidArgument, "inline data exceeds limit");
    }
    for (int attempt = 0; attempt < 8; ++attempt) {
        auto raw = store_.Get(RouteKeys::InoGroup(ino), MetaKeys::InodeAttr());
        if (!raw) return raw.status();
        if (!raw.value().value.has_value()) {
            return Status::Error(ErrorCode::kNotFound, "inode not found");
        }
        InodeAttr attr;
        if (!DecodeInodeAttr(*raw.value().value, attr)) {
            return Status::Error(ErrorCode::kIoError, "corrupt inode attr");
        }
        if (attr.type != FileType::kRegular) {
            return Status::Error(ErrorCode::kIsDirectory, "only regular files store inline data");
        }
        if (attr.layout_type != LayoutType::kInline) {
            return Status::Error(ErrorCode::kConflict, "file already promoted out of inline");
        }
        attr.size = data.size();
        attr.layout_type = LayoutType::kInline;
        attr.mtime_ns = NowNs();
        attr.ctime_ns = attr.mtime_ns;

        backend::ConditionalWriteRequest req;
        req.route_key = RouteKeys::InoGroup(ino);
        req.request_id = NextRequestId("put-inline");
        req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::InodeAttr(),
            .expected_value = *raw.value().value,
        });
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::InodeAttr(),
            .value = EncodeInodeAttr(attr),
        });
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::InlineData(),
            .value = std::string(data),
        });
        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (wr.value().matched) {
            InvalidateInodeMetaCache(ino);
            return Status::Ok();
        }
    }
    return Status::Error(ErrorCode::kConflict, "concurrent inode update");
}

Result<std::string> MetaEngine::GetInline(Ino ino) {
    auto res = store_.Get(RouteKeys::InoGroup(ino), MetaKeys::InlineData());
    if (!res) return res.status();
    if (!res.value().value.has_value()) {
        return std::string{};
    }
    return *res.value().value;
}

Result<Gen> MetaEngine::CommitExtent(Ino ino, Extent extent, std::uint64_t new_file_size) {
    return CommitExtentsBatch(ino, {std::move(extent)}, new_file_size);
}

Result<Gen> MetaEngine::CommitExtentsBatch(Ino ino,
                                           std::vector<Extent> extents,
                                           std::uint64_t min_file_size) {
    InvalidateInodeMetaCache(ino);
    if (extents.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "extents batch cannot be empty");
    }
    for (const auto& ext : extents) {
        if (ext.length == 0) {
            return Status::Error(ErrorCode::kInvalidArgument, "extent length must be > 0");
        }
    }

    for (int attempt = 0; attempt < 8; ++attempt) {
        auto raw = store_.Get(RouteKeys::InoGroup(ino), MetaKeys::InodeAttr());
        if (!raw) return raw.status();
        if (!raw.value().value.has_value()) {
            return Status::Error(ErrorCode::kNotFound, "inode not found");
        }
        InodeAttr attr;
        if (!DecodeInodeAttr(*raw.value().value, attr)) {
            return Status::Error(ErrorCode::kIoError, "corrupt inode attr");
        }
        const std::uint64_t slot_size = EffectiveStripeSize(attr);
        std::vector<Extent> pieces;
        pieces.reserve(extents.size());
        for (const auto& ext : extents) {
            auto split = data::ExtentMap::SplitToLogicalSlots(ext, slot_size);
            pieces.insert(pieces.end(), std::make_move_iterator(split.begin()),
                          std::make_move_iterator(split.end()));
        }
        if (pieces.size() > 4000U) {
            return Status::Error(ErrorCode::kInvalidArgument,
                                 "extent batch exceeds single-RPC mutation limit");
        }
        const Gen base_gen = attr.next_extent_gen;
        attr.next_extent_gen += pieces.size();
        attr.layout_type = LayoutType::kExtentTree;
        if (min_file_size > attr.size) {
            attr.size = min_file_size;
        }
        attr.mtime_ns = NowNs();
        attr.ctime_ns = attr.mtime_ns;

        backend::ConditionalWriteRequest req;
        req.route_key = RouteKeys::InoGroup(ino);
        req.request_id = NextRequestId("commit-ext-batch");
        req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::InodeAttr(),
            .expected_value = *raw.value().value,
        });
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::InodeAttr(),
            .value = EncodeInodeAttr(attr),
        });
        for (std::size_t i = 0; i < pieces.size(); ++i) {
            Extent piece = pieces[i];
            piece.commit_gen = base_gen + i;
            req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kPut,
                .key = MetaKeys::Extent(piece.logical_chunk_idx, piece.commit_gen),
                .value = EncodeExtent(piece),
            });
        }

        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (wr.value().matched) {
            return base_gen;
        }
    }
    return Status::Error(ErrorCode::kConflict, "contention committing extent batch");
}

Status MetaEngine::CommitExtentDetached(Ino ino,
                                        Extent extent,
                                        Gen caller_commit_gen,
                                        std::uint64_t stripe_size) {
    if (extent.length == 0 || caller_commit_gen == 0) {
        return Status::Error(ErrorCode::kInvalidArgument,
                             "extent length and caller_commit_gen must be > 0");
    }
    const std::uint64_t slot_size =
        (stripe_size >= kMinStripeSize && stripe_size <= kMaxStripeSize) ? stripe_size
                                                                         : kLogicalChunkSize;
    auto pieces = data::ExtentMap::SplitToLogicalSlots(extent, slot_size);
    backend::ConditionalWriteRequest req;
    req.route_key = RouteKeys::InoGroup(ino);
    req.request_id = NextRequestId("commit-ext-detached");
    // Only asserts inode exists (no CAS on InodeAttr value!), eliminating N-to-1
    // checkpoint CAS contention across hundreds of parallel GPU ranks.
    req.compares.push_back(backend::KvCompare{
        .key = MetaKeys::InodeAttr(),
        .expected_exists = true,
    });
    for (std::size_t i = 0; i < pieces.size(); ++i) {
        Extent piece = pieces[i];
        piece.commit_gen = caller_commit_gen + i;
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::Extent(piece.logical_chunk_idx, piece.commit_gen),
            .value = EncodeExtent(piece),
        });
    }
    auto wr = store_.ConditionalWrite(req);
    if (!wr) return wr.status();
    if (!wr.value().matched) {
        return Status::Error(ErrorCode::kNotFound, "inode missing during detached extent commit");
    }
    return Status::Ok();
}

Status MetaEngine::AdvanceFileSize(Ino ino, std::uint64_t min_file_size) {
    for (int attempt = 0; attempt < 8; ++attempt) {
        auto raw = store_.Get(RouteKeys::InoGroup(ino), MetaKeys::InodeAttr());
        if (!raw) return raw.status();
        if (!raw.value().value.has_value()) {
            return Status::Error(ErrorCode::kNotFound, "inode not found");
        }
        InodeAttr attr;
        if (!DecodeInodeAttr(*raw.value().value, attr)) {
            return Status::Error(ErrorCode::kIoError, "corrupt inode attr");
        }
        if (attr.size >= min_file_size && attr.layout_type == LayoutType::kExtentTree) {
            return Status::Ok();
        }
        if (min_file_size > attr.size) {
            attr.size = min_file_size;
        }
        attr.layout_type = LayoutType::kExtentTree;
        attr.mtime_ns = NowNs();
        attr.ctime_ns = attr.mtime_ns;

        backend::ConditionalWriteRequest req;
        req.route_key = RouteKeys::InoGroup(ino);
        req.request_id = NextRequestId("advance-size");
        req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::InodeAttr(),
            .expected_value = *raw.value().value,
        });
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::InodeAttr(),
            .value = EncodeInodeAttr(attr),
        });
        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (wr.value().matched) return Status::Ok();
    }
    return Status::Error(ErrorCode::kConflict, "contention advancing file size");
}

Result<Gen> MetaEngine::PromoteInlineToExtent(Ino ino, Extent extent, std::uint64_t new_file_size) {
    InvalidateInodeMetaCache(ino);
    if (extent.length == 0) {
        return Status::Error(ErrorCode::kInvalidArgument, "promoted extent length must be > 0");
    }
    for (int attempt = 0; attempt < 8; ++attempt) {
        auto raw = store_.Get(RouteKeys::InoGroup(ino), MetaKeys::InodeAttr());
        if (!raw) return raw.status();
        if (!raw.value().value.has_value()) {
            return Status::Error(ErrorCode::kNotFound, "inode not found");
        }
        InodeAttr attr;
        if (!DecodeInodeAttr(*raw.value().value, attr)) {
            return Status::Error(ErrorCode::kIoError, "corrupt inode attr");
        }
        auto pieces = data::ExtentMap::SplitToLogicalSlots(extent, EffectiveStripeSize(attr));
        const Gen base_gen = attr.next_extent_gen;
        attr.next_extent_gen += pieces.size();
        attr.layout_type = LayoutType::kExtentTree;
        attr.size = std::max(attr.size, new_file_size);
        attr.mtime_ns = NowNs();
        attr.ctime_ns = attr.mtime_ns;

        backend::ConditionalWriteRequest req;
        req.route_key = RouteKeys::InoGroup(ino);
        req.request_id = NextRequestId("promote-inline");
        req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::InodeAttr(),
            .expected_value = *raw.value().value,
        });
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::InodeAttr(),
            .value = EncodeInodeAttr(attr),
        });
        // Atomically delete inline payload so a file is NEVER mixed inline + chunk.
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kDelete,
            .key = MetaKeys::InlineData(),
        });
        for (std::size_t i = 0; i < pieces.size(); ++i) {
            Extent piece = pieces[i];
            piece.commit_gen = base_gen + i;
            req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kPut,
                .key = MetaKeys::Extent(piece.logical_chunk_idx, piece.commit_gen),
                .value = EncodeExtent(piece),
            });
        }
        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (wr.value().matched) {
            return base_gen;
        }
    }
    return Status::Error(ErrorCode::kConflict, "contention promoting inline file");
}

Result<std::vector<Extent>> MetaEngine::ListExtents(Ino ino) {
    std::vector<Extent> out;
    std::optional<std::string> cursor;
    std::optional<std::uint64_t> rev;
    while (true) {
        backend::KvScanRequest scan;
        scan.route_key = RouteKeys::InoGroup(ino);
        scan.prefix = MetaKeys::ExtentPrefix();
        scan.after_key = cursor;
        scan.expected_group_revision = rev;
        scan.limit = 512;

        auto page = store_.Scan(scan);
        if (!page) {
            if (page.status().code() == ErrorCode::kConflict) {
                out.clear();
                cursor.reset();
                rev.reset();
                continue;
            }
            return page.status();
        }
        rev = page.value().group_revision;
        for (const auto& kv : page.value().entries) {
            Extent ext;
            if (!DecodeExtent(kv.value, ext)) {
                return Status::Error(ErrorCode::kIoError, "corrupt extent record");
            }
            out.push_back(std::move(ext));
        }
        if (!page.value().next_after_key.has_value()) break;
        cursor = page.value().next_after_key;
    }
    return out;
}

Result<std::vector<Extent>> MetaEngine::ListExtentsInRange(Ino ino,
                                                           std::uint64_t offset,
                                                           std::uint64_t length,
                                                           std::uint64_t stripe_size) {
    if (length == 0) {
        return std::vector<Extent>{};
    }
    std::uint64_t slot_size = stripe_size;
    if (slot_size < kMinStripeSize || slot_size > kMaxStripeSize) {
        auto attr_res = GetAttr(ino);
        slot_size = attr_res.ok() ? EffectiveStripeSize(attr_res.value()) : kLogicalChunkSize;
    }
    const std::uint64_t first_slot = offset / slot_size;
    const std::uint64_t last_byte = offset + length - 1;
    const std::uint64_t last_slot = last_byte / slot_size;

    const std::uint64_t now = NowNs();
    if (first_slot == last_slot) {
        std::lock_guard<std::mutex> lock(meta_cache_mu_);
        if (meta_cache_opts_.enabled) {
            if (auto it = extent_cache_.find(ino); it != extent_cache_.end()) {
                if (auto sit = it->second.find(first_slot); sit != it->second.end()) {
                    if (now < sit->second.expires_ns) {
                        return sit->second.extents;
                    }
                    it->second.erase(sit);
                }
            }
        }
    }

    const std::string start_key = MetaKeys::ExtentSlotPrefix(first_slot);
    const std::string end_key = MetaKeys::ExtentSlotPrefix(last_slot + 1);

    std::vector<Extent> out;
    std::optional<std::string> cursor;
    std::optional<std::uint64_t> rev;
    while (true) {
        backend::KvScanRequest scan;
        scan.route_key = RouteKeys::InoGroup(ino);
        scan.prefix = MetaKeys::ExtentPrefix();
        scan.start_key = start_key;
        scan.end_key = end_key;
        scan.after_key = cursor;
        scan.expected_group_revision = rev;
        scan.limit = 512;

        auto page = store_.Scan(scan);
        if (!page) {
            if (page.status().code() == ErrorCode::kConflict) {
                out.clear();
                cursor.reset();
                rev.reset();
                continue;
            }
            return page.status();
        }
        rev = page.value().group_revision;
        for (const auto& kv : page.value().entries) {
            Extent ext;
            if (!DecodeExtent(kv.value, ext)) {
                return Status::Error(ErrorCode::kIoError, "corrupt extent record");
            }
            out.push_back(std::move(ext));
        }
        if (!page.value().next_after_key.has_value()) break;
        cursor = page.value().next_after_key;
    }

    if (first_slot == last_slot) {
        std::lock_guard<std::mutex> lock(meta_cache_mu_);
        if (meta_cache_opts_.enabled && meta_cache_opts_.ttl_ms > 0) {
            if (extent_cache_.size() >= meta_cache_opts_.max_inodes && !extent_cache_.empty()) {
                extent_cache_.erase(extent_cache_.begin());
            }
            extent_cache_[ino][first_slot] = CachedExtentsEntry{
                .extents = out,
                .expires_ns = now + meta_cache_opts_.ttl_ms * 1000000ULL,
            };
        }
    }
    return out;
}

Status MetaEngine::PunchHole(Ino ino, std::uint64_t offset, std::uint64_t length) {
    InvalidateInodeMetaCache(ino);
    if (length == 0) return Status::Ok();
    const std::string route = RouteKeys::InoGroup(ino);

    for (int attempt = 0; attempt < 8; ++attempt) {
        auto raw = store_.Get(route, MetaKeys::InodeAttr());
        if (!raw) return raw.status();
        if (!raw.value().value.has_value()) {
            return Status::Error(ErrorCode::kNotFound, "inode not found");
        }
        InodeAttr attr;
        if (!DecodeInodeAttr(*raw.value().value, attr)) {
            return Status::Error(ErrorCode::kIoError, "corrupt inode attr");
        }
        if (attr.type != FileType::kRegular) {
            return Status::Error(ErrorCode::kIsDirectory, "cannot punch hole on non-regular file");
        }

        // Preserve Inline layout when punching a hole in an Inline file: zero the target range
        // directly in InlineData() instead of switching layout_type to kExtentTree.
        if (attr.layout_type == LayoutType::kInline) {
            auto inl = GetInline(ino);
            if (!inl) return inl.status();
            std::string data = std::move(inl.value());
            if (offset < data.size()) {
                const std::size_t end = static_cast<std::size_t>(
                    std::min<std::uint64_t>(data.size(), offset + length));
                std::memset(data.data() + offset, 0, end - static_cast<std::size_t>(offset));
            }
            attr.mtime_ns = NowNs();
            attr.ctime_ns = attr.mtime_ns;
            backend::ConditionalWriteRequest req;
            req.route_key = route;
            req.request_id = NextRequestId("punch-hole-inline");
            req.compares.push_back(backend::KvCompare{
                .key = MetaKeys::InodeAttr(),
                .expected_value = *raw.value().value,
            });
            req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kPut,
                .key = MetaKeys::InodeAttr(),
                .value = EncodeInodeAttr(attr),
            });
            req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kPut,
                .key = MetaKeys::InlineData(),
                .value = std::move(data),
            });
            auto wr = store_.ConditionalWrite(req);
            if (!wr) return wr.status();
            if (wr.value().matched) return Status::Ok();
            continue;
        }
        break;
    }

    Extent hole{
        .file_offset = offset,
        .length = length,
        .is_hole = true,
    };
    auto res = CommitExtent(ino, hole, 0);
    return res.ok() ? Status::Ok() : res.status();
}

Status MetaEngine::Truncate(Ino ino, std::uint64_t new_size) {
    InvalidateInodeMetaCache(ino);
    const std::string route = RouteKeys::InoGroup(ino);

    for (int attempt = 0; attempt < 8; ++attempt) {
        auto raw = store_.Get(route, MetaKeys::InodeAttr());
        if (!raw) return raw.status();
        if (!raw.value().value.has_value()) {
            return Status::Error(ErrorCode::kNotFound, "inode not found");
        }
        InodeAttr attr;
        if (!DecodeInodeAttr(*raw.value().value, attr)) {
            return Status::Error(ErrorCode::kIoError, "corrupt inode attr");
        }
        if (attr.type != FileType::kRegular) {
            return Status::Error(ErrorCode::kIsDirectory, "cannot truncate non-regular file");
        }

        const std::uint64_t old_size = attr.size;

        // If shrinking a non-inline file, delete all tail extents in slots strictly above
        // new_size's slot (in bounded batches), and write a zero-shadow extent covering
        // [new_size, slot_end) in new_size's own slot so a subsequent extend NEVER resurrects
        // truncated data!
        if (attr.layout_type != LayoutType::kInline && new_size < old_size) {
            const std::uint64_t slot_size = EffectiveStripeSize(attr);
            const std::uint64_t boundary_slot = new_size / slot_size;
            const std::uint64_t slot_end = (boundary_slot + 1) * slot_size;
            const std::string tail_start = MetaKeys::ExtentSlotPrefix(boundary_slot + 1);

            // Step A: Delete any extents in slots strictly after boundary_slot.
            std::unordered_set<std::uint64_t> gc_blobs;
            while (true) {
                backend::KvScanRequest scan;
                scan.route_key = route;
                scan.prefix = MetaKeys::ExtentPrefix();
                scan.start_key = tail_start;
                scan.limit = 512;
                auto page = store_.Scan(scan);
                if (!page) return page.status();
                if (page.value().entries.empty()) break;

                backend::ConditionalWriteRequest del_tail;
                del_tail.route_key = route;
                del_tail.request_id = NextRequestId("trunc-del-tail");
                del_tail.compares.push_back(backend::KvCompare{
                    .key = MetaKeys::InodeAttr(),
                    .expected_value = *raw.value().value,
                });
                std::size_t count = 0;
                for (const auto& kv : page.value().entries) {
                    if (count >= kMaxBatchDeletes) break;
                    Extent ext;
                    if (DecodeExtent(kv.value, ext) && !ext.is_hole && ext.blob_seq_id != 0) {
                        gc_blobs.insert(ext.blob_seq_id);
                    }
                    del_tail.mutations.push_back(backend::KvMutation{
                        .op = backend::KvMutation::Op::kDelete,
                        .key = kv.key,
                    });
                    ++count;
                }
                auto dwr = store_.ConditionalWrite(del_tail);
                if (!dwr) return dwr.status();
                if (!dwr.value().matched) {
                    break;  // Concurrent update; outer loop will retry cleanly.
                }
            }
            // Step B: Atomically update attr.size AND insert a zero-shadow extent
            // covering [new_size, slot_end) in boundary_slot (if new_size < slot_end).
            const Gen hole_gen = attr.next_extent_gen++;
            attr.size = new_size;
            attr.mtime_ns = NowNs();
            attr.ctime_ns = attr.mtime_ns;

            backend::ConditionalWriteRequest req;
            req.route_key = route;
            req.request_id = NextRequestId("truncate-shrink");
            req.compares.push_back(backend::KvCompare{
                .key = MetaKeys::InodeAttr(),
                .expected_value = *raw.value().value,
            });
            req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kPut,
                .key = MetaKeys::InodeAttr(),
                .value = EncodeInodeAttr(attr),
            });
            if (new_size < slot_end) {
                Extent zero_shadow{
                    .file_offset = new_size,
                    .length = slot_end - new_size,
                    .commit_gen = hole_gen,
                    .is_hole = true,
                    .logical_chunk_idx = boundary_slot,
                };
                req.mutations.push_back(backend::KvMutation{
                    .op = backend::KvMutation::Op::kPut,
                    .key = MetaKeys::Extent(boundary_slot, hole_gen),
                    .value = EncodeExtent(zero_shadow),
                });
            }

            auto wr = store_.ConditionalWrite(req);
            if (!wr) return wr.status();
            if (wr.value().matched) {
                // Step C (Safe Segment Blob GC): Only enqueue a truncated blob_seq_id for
                // DeleteBlob when NO remaining live extent in [0..boundary_slot] still
                // references it AND no ACTIVE writer segment still holds its Blob lease!
                if (!gc_blobs.empty()) {
                    std::unordered_set<std::uint64_t> still_referenced;
                    auto live_exts = ListExtents(ino);
                    if (live_exts.ok()) {
                        for (const auto& e : live_exts.value()) {
                            if (!e.is_hole && e.blob_seq_id != 0) {
                                still_referenced.insert(e.blob_seq_id);
                            }
                        }
                    }
                    for (std::uint64_t seq : gc_blobs) {
                        if (still_referenced.count(seq) > 0) continue;
                        auto seg_raw = store_.Get(route, MetaKeys::Segment(seq));
                        if (seg_raw.ok() && seg_raw.value().value.has_value()) {
                            FileSegment seg;
                            if (DecodeFileSegment(*seg_raw.value().value, seg)) {
                                if (seg.state == SegmentState::kActive) {
                                    continue;  // Active writer still owns this Blob lease.
                                }
                                backend::ConditionalWriteRequest del_seg;
                                del_seg.route_key = route;
                                del_seg.request_id = NextRequestId("trunc-del-seg");
                                del_seg.mutations.push_back(backend::KvMutation{
                                    .op = backend::KvMutation::Op::kDelete,
                                    .key = MetaKeys::Segment(seq),
                                });
                                (void)store_.ConditionalWrite(del_seg);
                            }
                        }
                        (void)EnqueueBlobGc(seq);
                    }
                }
                return Status::Ok();
            }
            continue;
        }

        // Extending or inline truncate.
        attr.size = new_size;
        attr.mtime_ns = NowNs();
        attr.ctime_ns = attr.mtime_ns;

        backend::ConditionalWriteRequest req;
        req.route_key = route;
        req.request_id = NextRequestId("truncate");
        req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::InodeAttr(),
            .expected_value = *raw.value().value,
        });
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::InodeAttr(),
            .value = EncodeInodeAttr(attr),
        });

        if (attr.layout_type == LayoutType::kInline) {
            auto inl = GetInline(ino);
            if (!inl) return inl.status();
            std::string data = std::move(inl.value());
            if (new_size <= kDefaultInlineMaxBytes) {
                data.resize(static_cast<std::size_t>(new_size), '\0');
                req.mutations.push_back(backend::KvMutation{
                    .op = backend::KvMutation::Op::kPut,
                    .key = MetaKeys::InlineData(),
                    .value = std::move(data),
                });
            }
        }

        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (wr.value().matched) return Status::Ok();
    }
    return Status::Error(ErrorCode::kConflict, "concurrent modification during truncate");
}

Status MetaEngine::RecordSegmentIntent(Ino ino, const SegmentIntent& intent) {
    if (intent.blob_name.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "segment intent requires blob_name");
    }
    SegmentIntent copy = intent;
    if (copy.created_at_ns == 0) copy.created_at_ns = NowNs();

    backend::ConditionalWriteRequest req;
    req.route_key = RouteKeys::InoGroup(ino);
    req.request_id = NextRequestId("seg-intent");
    req.compares.push_back(backend::KvCompare{
        .key = MetaKeys::InodeAttr(),
        .expected_exists = true,
    });
    req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = MetaKeys::SegmentIntent(copy.blob_name),
        .value = EncodeSegmentIntent(copy),
    });
    auto wr = store_.ConditionalWrite(req);
    if (!wr) return wr.status();
    if (!wr.value().matched) {
        return Status::Error(ErrorCode::kNotFound, "inode missing when recording segment intent");
    }
    return Status::Ok();
}

Status MetaEngine::ClearSegmentIntent(Ino ino, std::string_view blob_name) {
    if (blob_name.empty()) return Status::Ok();
    backend::ConditionalWriteRequest req;
    req.route_key = RouteKeys::InoGroup(ino);
    req.request_id = NextRequestId("clear-seg-intent");
    req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kDelete,
        .key = MetaKeys::SegmentIntent(blob_name),
    });
    auto wr = store_.ConditionalWrite(req);
    if (!wr) return wr.status();
    return Status::Ok();
}

Status MetaEngine::RegisterSegment(Ino ino, const FileSegment& segment) {
    if (segment.blob_seq_id == 0) {
        return Status::Error(ErrorCode::kInvalidArgument, "segment requires non-zero blob_seq_id");
    }
    FileSegment copy = segment;
    if (copy.created_at_ns == 0) copy.created_at_ns = NowNs();

    backend::ConditionalWriteRequest req;
    req.route_key = RouteKeys::InoGroup(ino);
    req.request_id = NextRequestId("reg-seg");
    req.compares.push_back(backend::KvCompare{
        .key = MetaKeys::InodeAttr(),
        .expected_exists = true,
    });
    req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = MetaKeys::Segment(copy.blob_seq_id),
        .value = EncodeFileSegment(copy),
    });
    if (!copy.blob_name.empty()) {
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kDelete,
            .key = MetaKeys::SegmentIntent(copy.blob_name),
        });
    }
    auto wr = store_.ConditionalWrite(req);
    if (!wr) return wr.status();
    if (!wr.value().matched) {
        return Status::Error(ErrorCode::kNotFound, "inode missing when registering segment");
    }
    return Status::Ok();
}

Status MetaEngine::SealSegment(Ino ino, std::uint64_t blob_seq_id, std::uint64_t allocated_chunks) {
    if (blob_seq_id == 0) {
        return Status::Error(ErrorCode::kInvalidArgument, "blob_seq_id required");
    }
    const std::string route = RouteKeys::InoGroup(ino);
    const std::string key = MetaKeys::Segment(blob_seq_id);
    for (int attempt = 0; attempt < 8; ++attempt) {
        auto raw = store_.Get(route, key);
        if (!raw) return raw.status();
        if (!raw.value().value.has_value()) {
            return Status::Error(ErrorCode::kNotFound, "segment not found");
        }
        FileSegment seg;
        if (!DecodeFileSegment(*raw.value().value, seg)) {
            return Status::Error(ErrorCode::kIoError, "corrupt file segment record");
        }
        seg.state = SegmentState::kSealed;
        seg.allocated_chunks = std::max(seg.allocated_chunks, allocated_chunks);
        if (seg.sealed_at_ns == 0) seg.sealed_at_ns = NowNs();

        backend::ConditionalWriteRequest req;
        req.route_key = route;
        req.request_id = NextRequestId("seal-seg");
        req.compares.push_back(backend::KvCompare{
            .key = key,
            .expected_value = *raw.value().value,
        });
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = key,
            .value = EncodeFileSegment(seg),
        });
        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (wr.value().matched) return Status::Ok();
    }
    return Status::Error(ErrorCode::kConflict, "contention sealing file segment");
}

Result<std::vector<FileSegment>> MetaEngine::ListSegments(Ino ino) {
    std::vector<FileSegment> out;
    std::optional<std::string> cursor;
    while (true) {
        backend::KvScanRequest scan;
        scan.route_key = RouteKeys::InoGroup(ino);
        scan.prefix = MetaKeys::SegmentPrefix();
        scan.after_key = cursor;
        scan.limit = 512;
        auto page = store_.Scan(scan);
        if (!page) return page.status();
        for (const auto& kv : page.value().entries) {
            FileSegment seg;
            if (!DecodeFileSegment(kv.value, seg)) {
                return Status::Error(ErrorCode::kIoError, "corrupt segment entry");
            }
            out.push_back(std::move(seg));
        }
        if (!page.value().next_after_key.has_value()) break;
        cursor = page.value().next_after_key;
    }
    return out;
}

Result<std::vector<SegmentIntent>> MetaEngine::ListSegmentIntents(Ino ino) {
    std::vector<SegmentIntent> out;
    std::optional<std::string> cursor;
    while (true) {
        backend::KvScanRequest scan;
        scan.route_key = RouteKeys::InoGroup(ino);
        scan.prefix = MetaKeys::SegmentIntentPrefix();
        scan.after_key = cursor;
        scan.limit = 512;
        auto page = store_.Scan(scan);
        if (!page) return page.status();
        for (const auto& kv : page.value().entries) {
            SegmentIntent intent;
            if (!DecodeSegmentIntent(kv.value, intent)) {
                return Status::Error(ErrorCode::kIoError, "corrupt segment intent entry");
            }
            out.push_back(std::move(intent));
        }
        if (!page.value().next_after_key.has_value()) break;
        cursor = page.value().next_after_key;
    }
    return out;
}

Result<std::size_t> MetaEngine::RecoverAbandonedSegmentIntents(Ino ino,
                                                               backend::IChunkEngine& chunks) {
    auto intents = ListSegmentIntents(ino);
    if (!intents) return intents.status();
    std::size_t recovered = 0;
    for (const auto& intent : intents.value()) {
        auto found = chunks.LookupBlobByName(intent.tier, intent.blob_name);
        if (!found) return found.status();
        if (found.value().has_value()) {
            // Writer crashed after CreateBlob succeeded but before RegisterSegment;
            // no extents were ever committed for it, so safely enqueue physical DeleteBlob.
            if (auto st = EnqueueBlobGc(*found.value()); !st) return st;
        }
        if (auto st = ClearSegmentIntent(ino, intent.blob_name); !st) return st;
        ++recovered;
    }
    return recovered;
}

Result<std::size_t> MetaEngine::ReclaimUnreferencedSealedSegments(Ino ino) {
    auto segs = ListSegments(ino);
    if (!segs) return segs.status();
    auto exts = ListExtents(ino);
    if (!exts) return exts.status();

    std::unordered_set<std::uint64_t> referenced;
    for (const auto& e : exts.value()) {
        if (!e.is_hole && e.blob_seq_id != 0) {
            referenced.insert(e.blob_seq_id);
        }
    }

    std::size_t reclaimed = 0;
    const std::string route = RouteKeys::InoGroup(ino);
    for (const auto& seg : segs.value()) {
        if (seg.state == SegmentState::kActive) continue;
        if (referenced.count(seg.blob_seq_id) > 0) continue;

        backend::ConditionalWriteRequest del_seg;
        del_seg.route_key = route;
        del_seg.request_id = NextRequestId("reclaim-sealed-seg");
        del_seg.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kDelete,
            .key = MetaKeys::Segment(seg.blob_seq_id),
        });
        auto wr = store_.ConditionalWrite(del_seg);
        if (!wr) return wr.status();
        if (auto st = EnqueueBlobGc(seg.blob_seq_id); !st) return st;
        ++reclaimed;
    }
    return reclaimed;
}

Result<InodeAttr> MetaEngine::SetAttr(Ino ino, const SetAttrRequest& req) {
    InvalidateInodeMetaCache(ino);
    if ((req.mask & kSetAttrSize) != 0) {
        if (auto st = Truncate(ino, req.size); !st) return st;
    }
    const std::uint32_t meta_mask = req.mask & ~kSetAttrSize;
    if (meta_mask == kSetAttrNone) {
        return GetAttr(ino);
    }

    const std::string route = RouteKeys::InoGroup(ino);
    for (int attempt = 0; attempt < 8; ++attempt) {
        auto raw = store_.Get(route, MetaKeys::InodeAttr());
        if (!raw) return raw.status();
        if (!raw.value().value.has_value()) {
            return Status::Error(ErrorCode::kNotFound, "inode not found");
        }
        InodeAttr attr;
        if (!DecodeInodeAttr(*raw.value().value, attr)) {
            return Status::Error(ErrorCode::kIoError, "corrupt inode attr");
        }
        if ((meta_mask & kSetAttrMode) != 0) attr.mode = req.mode;
        if ((meta_mask & kSetAttrUid) != 0) attr.uid = req.uid;
        if ((meta_mask & kSetAttrGid) != 0) attr.gid = req.gid;
        if ((meta_mask & kSetAttrAtime) != 0) attr.atime_ns = req.atime_ns;
        if ((meta_mask & kSetAttrMtime) != 0) attr.mtime_ns = req.mtime_ns;
        attr.ctime_ns = NowNs();

        backend::ConditionalWriteRequest wr_req;
        wr_req.route_key = route;
        wr_req.request_id = NextRequestId("setattr");
        wr_req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::InodeAttr(),
            .expected_value = *raw.value().value,
        });
        wr_req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::InodeAttr(),
            .value = EncodeInodeAttr(attr),
        });
        auto wr = store_.ConditionalWrite(wr_req);
        if (!wr) return wr.status();
        if (wr.value().matched) return attr;
    }
    return Status::Error(ErrorCode::kConflict, "contention updating inode attr");
}

Result<StatFsInfo> MetaEngine::StatFs() {
    StatFsInfo info;
    auto next_res = store_.Get(RouteKeys::Super(), MetaKeys::NextIno());
    if (next_res.ok() && next_res.value().value.has_value()) {
        std::uint64_t allocated = 0;
        if (ParseBe64Hex(*next_res.value().value, allocated) && allocated < info.total_inodes) {
            info.free_inodes = info.total_inodes - allocated;
        }
    }
    return info;
}

Status MetaEngine::SetXattr(Ino ino, std::string_view name, std::string_view value, int flags) {
    if (name.empty() || name.size() > 255) {
        return Status::Error(ErrorCode::kInvalidArgument, "invalid xattr name");
    }
    const std::string route = RouteKeys::InoGroup(ino);
    const std::string key = MetaKeys::Xattr(name);

    backend::ConditionalWriteRequest req;
    req.route_key = route;
    req.request_id = NextRequestId("setxattr");
    req.compares.push_back(backend::KvCompare{
        .key = MetaKeys::InodeAttr(),
        .expected_exists = true,
    });
    if (flags == 1) {
        req.compares.push_back(backend::KvCompare{
            .key = key,
            .expected_exists = false,
        });
    } else if (flags == 2) {
        req.compares.push_back(backend::KvCompare{
            .key = key,
            .expected_exists = true,
        });
    }
    req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = key,
        .value = std::string(value),
    });
    auto wr = store_.ConditionalWrite(req);
    if (!wr) return wr.status();
    if (!wr.value().matched) {
        if (wr.value().failed_key == MetaKeys::InodeAttr()) {
            return Status::Error(ErrorCode::kNotFound, "inode not found");
        }
        return flags == 1 ? Status::Error(ErrorCode::kAlreadyExists, "xattr already exists")
                          : Status::Error(ErrorCode::kNotFound, "xattr not found");
    }
    return Status::Ok();
}

Result<std::string> MetaEngine::GetXattr(Ino ino, std::string_view name) {
    if (name.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "xattr name required");
    }
    auto res = store_.Get(RouteKeys::InoGroup(ino), MetaKeys::Xattr(name));
    if (!res) return res.status();
    if (!res.value().value.has_value()) {
        return Status::Error(ErrorCode::kNotFound, "xattr not found");
    }
    return *res.value().value;
}

Status MetaEngine::RemoveXattr(Ino ino, std::string_view name) {
    if (name.empty()) {
        return Status::Error(ErrorCode::kInvalidArgument, "xattr name required");
    }
    const std::string key = MetaKeys::Xattr(name);
    backend::ConditionalWriteRequest req;
    req.route_key = RouteKeys::InoGroup(ino);
    req.request_id = NextRequestId("rmxattr");
    req.compares.push_back(backend::KvCompare{
        .key = key,
        .expected_exists = true,
    });
    req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kDelete,
        .key = key,
    });
    auto wr = store_.ConditionalWrite(req);
    if (!wr) return wr.status();
    if (!wr.value().matched) {
        return Status::Error(ErrorCode::kNotFound, "xattr not found");
    }
    return Status::Ok();
}

Result<std::vector<std::string>> MetaEngine::ListXattr(Ino ino) {
    std::vector<std::string> names;
    std::optional<std::string> cursor;
    const std::string prefix = MetaKeys::XattrPrefix();
    while (true) {
        backend::KvScanRequest scan;
        scan.route_key = RouteKeys::InoGroup(ino);
        scan.prefix = prefix;
        scan.after_key = cursor;
        scan.limit = 512;
        auto page = store_.Scan(scan);
        if (!page) return page.status();
        for (const auto& kv : page.value().entries) {
            if (kv.key.size() > prefix.size()) {
                names.push_back(kv.key.substr(prefix.size()));
            }
        }
        if (!page.value().next_after_key.has_value()) break;
        cursor = page.value().next_after_key;
    }
    return names;
}

Status MetaEngine::ReplaceExtentsForCompaction(Ino ino,
                                               Gen expected_next_extent_gen,
                                               const std::vector<Extent>& old_extents,
                                               std::vector<Extent> new_extents) {
    InvalidateInodeMetaCache(ino);
    const std::string route = RouteKeys::InoGroup(ino);
    auto raw = store_.Get(route, MetaKeys::InodeAttr());
    if (!raw) return raw.status();
    if (!raw.value().value.has_value()) {
        return Status::Error(ErrorCode::kNotFound, "inode not found");
    }
    InodeAttr attr;
    if (!DecodeInodeAttr(*raw.value().value, attr)) {
        return Status::Error(ErrorCode::kIoError, "corrupt inode attr");
    }
    const std::uint64_t slot_size = EffectiveStripeSize(attr);
    std::vector<Extent> split_new;
    split_new.reserve(new_extents.size());
    for (const auto& ext : new_extents) {
        auto pieces = data::ExtentMap::SplitToLogicalSlots(ext, slot_size);
        split_new.insert(split_new.end(), std::make_move_iterator(pieces.begin()),
                         std::make_move_iterator(pieces.end()));
    }
    if (old_extents.size() + split_new.size() > 4000U) {
        return Status::Error(ErrorCode::kInvalidArgument,
                             "compaction batch exceeds single-RPC mutation limit");
    }
    if (attr.next_extent_gen != expected_next_extent_gen) {
        return Status::Error(ErrorCode::kConflict,
                             "concurrent write detected during compaction; retry compaction");
    }

    const Gen base_gen = attr.next_extent_gen;
    attr.next_extent_gen += std::max<std::size_t>(1U, split_new.size());
    attr.ctime_ns = NowNs();

    backend::ConditionalWriteRequest req;
    req.route_key = route;
    req.request_id = NextRequestId("compact-ext");
    req.compares.push_back(backend::KvCompare{
        .key = MetaKeys::InodeAttr(),
        .expected_value = *raw.value().value,
    });
    req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = MetaKeys::InodeAttr(),
        .value = EncodeInodeAttr(attr),
    });
    for (const auto& old_e : old_extents) {
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kDelete,
            .key = MetaKeys::Extent(old_e.logical_chunk_idx, old_e.commit_gen),
        });
    }
    for (std::size_t i = 0; i < split_new.size(); ++i) {
        Extent piece = split_new[i];
        piece.commit_gen = base_gen + i;
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::Extent(piece.logical_chunk_idx, piece.commit_gen),
            .value = EncodeExtent(piece),
        });
    }
    auto wr = store_.ConditionalWrite(req);
    if (!wr) return wr.status();
    if (!wr.value().matched) {
        return Status::Error(ErrorCode::kConflict, "inode mutated concurrently during compaction");
    }
    return Status::Ok();
}

Status MetaEngine::SplitDirectory(Ino dir_ino, std::uint32_t target_shards) {
    if (target_shards < 2U || target_shards > 256U) {
        return Status::Error(ErrorCode::kInvalidArgument, "target_shards must be in 2..256");
    }

    const std::string ino_route = RouteKeys::InoGroup(dir_ino);
    std::uint32_t old_shards = 1;
    std::uint32_t new_shards = target_shards;

    // Phase 1: Transition directory attr to SPLITTING(old_shards -> new_shards) after
    // initializing all target bucket metadata records.
    for (int attempt = 0; attempt < 8; ++attempt) {
        auto raw = store_.Get(ino_route, MetaKeys::InodeAttr());
        if (!raw) return raw.status();
        if (!raw.value().value.has_value()) {
            return Status::Error(ErrorCode::kNotFound, "directory not found");
        }
        InodeAttr attr;
        if (!DecodeInodeAttr(*raw.value().value, attr)) {
            return Status::Error(ErrorCode::kIoError, "corrupt directory attr");
        }
        if (attr.type != FileType::kDirectory) {
            return Status::Error(ErrorCode::kNotDirectory, "cannot split non-directory");
        }
        if (attr.dir_shard_state == DirShardState::kSplitting) {
            old_shards = std::max<std::uint32_t>(1U, attr.dir_shard_count);
            new_shards = std::max(target_shards, attr.dir_splitting_to);
            break;
        }
        old_shards = std::max<std::uint32_t>(1U, attr.dir_shard_count);
        if (target_shards <= old_shards) {
            return Status::Ok();  // Already at or above target shard count.
        }
        new_shards = target_shards;

        // Initialize new buckets [old_shards, new_shards) before advertising SPLITTING.
        for (std::uint32_t b = old_shards; b < new_shards; ++b) {
            auto st = InitDirBucketMeta(dir_ino, b, new_shards);
            if (!st) return st;
        }

        attr.dir_shard_state = DirShardState::kSplitting;
        attr.dir_splitting_to = new_shards;
        attr.ctime_ns = NowNs();

        backend::ConditionalWriteRequest req;
        req.route_key = ino_route;
        req.request_id = NextRequestId("dir-split-begin");
        req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::InodeAttr(),
            .expected_value = *raw.value().value,
        });
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::InodeAttr(),
            .value = EncodeInodeAttr(attr),
        });
        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (wr.value().matched) {
            InvalidateDirCache(dir_ino);
            break;
        }
        if (attempt == 7) {
            return Status::Error(ErrorCode::kConflict, "contention starting directory split");
        }
    }

    // Phase 1b: Fence all old buckets [0..old_shards) by updating their DirBucketMeta.shard_count
    // to new_shards BEFORE scanning/migrating entries. Any concurrent client holding a stale
    // dir_shard_cache_ immediately fails its DirMeta CAS and retries against new_shards!
    for (std::uint32_t old_b = 0; old_b < old_shards; ++old_b) {
        auto bm = GetDirBucketMeta(dir_ino, old_b);
        if (!bm) return bm.status();
        DirBucketMeta updated = bm.value().first;
        if (updated.deleting) {
            return Status::Error(ErrorCode::kNotFound, "directory is being deleted");
        }
        if (updated.shard_count != new_shards) {
            updated.shard_count = new_shards;
            backend::ConditionalWriteRequest fence_req;
            fence_req.route_key = RouteKeys::Dir(dir_ino, old_b);
            fence_req.request_id = NextRequestId("dir-split-fence");
            fence_req.compares.push_back(backend::KvCompare{
                .key = MetaKeys::DirMeta(),
                .expected_value = bm.value().second,
            });
            fence_req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kPut,
                .key = MetaKeys::DirMeta(),
                .value = EncodeDirBucketMeta(updated),
            });
            auto fwr = store_.ConditionalWrite(fence_req);
            if (!fwr) return fwr.status();
        }
    }

    // Phase 2: Idempotently migrate dentries from old buckets [0..old_shards) whose hash
    // now maps to a different bucket under new_shards.
    for (std::uint32_t old_b = 0; old_b < old_shards; ++old_b) {
        std::optional<std::string> cursor;
        while (true) {
            backend::KvScanRequest scan;
            scan.route_key = RouteKeys::Dir(dir_ino, old_b);
            scan.prefix = MetaKeys::DentryPrefix();
            scan.after_key = cursor;
            scan.limit = 512;
            auto page = store_.Scan(scan);
            if (!page) return page.status();
            if (page.value().entries.empty()) break;

            for (const auto& kv : page.value().entries) {
                const std::string_view entry_name =
                    std::string_view(kv.key).substr(MetaKeys::DentryPrefix().size());
                const std::uint32_t dst_b = DirBucketFor(entry_name, new_shards);
                if (dst_b == old_b) continue;

                // Step A: Insert into destination bucket if absent (preserves newer entry).
                backend::ConditionalWriteRequest put_dst;
                put_dst.route_key = RouteKeys::Dir(dir_ino, dst_b);
                put_dst.request_id = NextRequestId("dir-split-put");
                put_dst.compares.push_back(backend::KvCompare{
                    .key = kv.key,
                    .expected_exists = false,
                });
                put_dst.mutations.push_back(backend::KvMutation{
                    .op = backend::KvMutation::Op::kPut,
                    .key = kv.key,
                    .value = kv.value,
                });
                auto pwr = store_.ConditionalWrite(put_dst);
                if (!pwr) return pwr.status();

                // Step B: Delete from old bucket ONLY if the exact same dentry value is still there.
                backend::ConditionalWriteRequest del_old;
                del_old.route_key = RouteKeys::Dir(dir_ino, old_b);
                del_old.request_id = NextRequestId("dir-split-del");
                del_old.compares.push_back(backend::KvCompare{
                    .key = kv.key,
                    .expected_value = kv.value,
                });
                del_old.mutations.push_back(backend::KvMutation{
                    .op = backend::KvMutation::Op::kDelete,
                    .key = kv.key,
                });
                auto dwr = store_.ConditionalWrite(del_old);
                if (!dwr) return dwr.status();

                // Step C (Anti-Resurrection): If del_old did not match, a concurrent Unlink/Rename
                // already removed kv from old_b before our put_dst. Roll back our copy in dst_b
                // (only if it still has the exact same value, never touching a newly created file).
                if (!dwr.value().matched && pwr.value().matched) {
                    backend::ConditionalWriteRequest rb_dst;
                    rb_dst.route_key = RouteKeys::Dir(dir_ino, dst_b);
                    rb_dst.request_id = NextRequestId("dir-split-rb");
                    rb_dst.compares.push_back(backend::KvCompare{
                        .key = kv.key,
                        .expected_value = kv.value,
                    });
                    rb_dst.mutations.push_back(backend::KvMutation{
                        .op = backend::KvMutation::Op::kDelete,
                        .key = kv.key,
                    });
                    (void)store_.ConditionalWrite(rb_dst);
                }
            }

            if (!page.value().next_after_key.has_value()) break;
            cursor = page.value().next_after_key;
        }
    }

    // Phase 3: Commit STABLE(new_shards) and refresh directory shard cache.
    for (int attempt = 0; attempt < 8; ++attempt) {
        auto raw = store_.Get(ino_route, MetaKeys::InodeAttr());
        if (!raw) return raw.status();
        if (!raw.value().value.has_value()) {
            return Status::Error(ErrorCode::kNotFound, "directory disappeared during split");
        }
        InodeAttr attr;
        if (!DecodeInodeAttr(*raw.value().value, attr)) {
            return Status::Error(ErrorCode::kIoError, "corrupt directory attr");
        }
        attr.dir_shard_count = new_shards;
        attr.dir_shard_state = DirShardState::kStable;
        attr.dir_splitting_to = 0;
        attr.ctime_ns = NowNs();

        backend::ConditionalWriteRequest req;
        req.route_key = ino_route;
        req.request_id = NextRequestId("dir-split-done");
        req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::InodeAttr(),
            .expected_value = *raw.value().value,
        });
        req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::InodeAttr(),
            .value = EncodeInodeAttr(attr),
        });
        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (wr.value().matched) {
            CacheDirShardCount(dir_ino, new_shards);
            return Status::Ok();
        }
    }
    return Status::Error(ErrorCode::kConflict, "contention finalizing directory split");
}

Result<std::vector<PosixLock>> MetaEngine::ListPosixLocks(Ino ino) {
    auto res = store_.Get(RouteKeys::InoGroup(ino), MetaKeys::PosixLockTable());
    if (!res) return res.status();
    std::vector<PosixLock> locks;
    if (res.value().value.has_value() && !res.value().value->empty()) {
        if (!DecodePosixLocks(*res.value().value, locks)) {
            return Status::Error(ErrorCode::kIoError, "corrupt posix lock table");
        }
    }
    return locks;
}

Result<std::optional<PosixLock>> MetaEngine::GetPosixLock(Ino ino, const PosixLock& query) {
    if (query.start > query.end) {
        return Status::Error(ErrorCode::kInvalidArgument, "lock start > end");
    }
    auto locks = ListPosixLocks(ino);
    if (!locks) return locks.status();
    for (const auto& lk : locks.value()) {
        if (LocksConflict(lk, query)) {
            return std::optional<PosixLock>{lk};
        }
    }
    return std::optional<PosixLock>{std::nullopt};
}

Status MetaEngine::SetPosixLock(Ino ino, const PosixLock& req_lock, bool unlock) {
    if (req_lock.owner_id.empty() || req_lock.start > req_lock.end) {
        return Status::Error(ErrorCode::kInvalidArgument, "invalid posix lock request");
    }
    const std::string route = RouteKeys::InoGroup(ino);
    const std::string key = MetaKeys::PosixLockTable();

    for (int attempt = 0; attempt < 8; ++attempt) {
        auto raw = store_.Get(route, key);
        if (!raw) return raw.status();
        std::vector<PosixLock> locks;
        const bool existed = raw.value().value.has_value();
        if (existed && !raw.value().value->empty()) {
            if (!DecodePosixLocks(*raw.value().value, locks)) {
                return Status::Error(ErrorCode::kIoError, "corrupt posix lock table");
            }
        }

        if (!unlock) {
            for (const auto& lk : locks) {
                if (LocksConflict(lk, req_lock)) {
                    return Status::Error(ErrorCode::kConflict,
                                         "posix byte-range lock held by another owner");
                }
            }
        }

        // Subtract [req_lock.start, req_lock.end] from any existing locks owned by req_lock.owner_id
        // (supports unlock, upgrade, downgrade, and range splitting cleanly).
        std::vector<PosixLock> updated;
        updated.reserve(locks.size() + 2);
        for (const auto& lk : locks) {
            if (lk.owner_id != req_lock.owner_id || !LocksOverlap(lk, req_lock)) {
                updated.push_back(lk);
                continue;
            }
            if (lk.start < req_lock.start) {
                PosixLock left = lk;
                left.end = req_lock.start - 1;
                updated.push_back(std::move(left));
            }
            if (lk.end > req_lock.end) {
                PosixLock right = lk;
                right.start = req_lock.end + 1;
                updated.push_back(std::move(right));
            }
        }
        if (!unlock) {
            updated.push_back(req_lock);
        }

        // Coalesce adjacent/same-type intervals for the same owner to keep lock table compact.
        std::sort(updated.begin(), updated.end(), [](const PosixLock& a, const PosixLock& b) {
            if (a.owner_id != b.owner_id) return a.owner_id < b.owner_id;
            return a.start < b.start;
        });
        std::vector<PosixLock> merged;
        merged.reserve(updated.size());
        for (auto& lk : updated) {
            if (!merged.empty()) {
                auto& prev = merged.back();
                if (prev.owner_id == lk.owner_id && prev.type == lk.type &&
                    (prev.end == UINT64_MAX || prev.end + 1 >= lk.start)) {
                    prev.end = std::max(prev.end, lk.end);
                    continue;
                }
            }
            merged.push_back(std::move(lk));
        }

        backend::ConditionalWriteRequest wr_req;
        wr_req.route_key = route;
        wr_req.request_id = NextRequestId(unlock ? "posix-unlock" : "posix-lock");
        wr_req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::InodeAttr(),
            .expected_exists = true,
        });
        if (existed) {
            wr_req.compares.push_back(backend::KvCompare{
                .key = key,
                .expected_value = *raw.value().value,
            });
        } else {
            wr_req.compares.push_back(backend::KvCompare{
                .key = key,
                .expected_exists = false,
            });
        }
        if (merged.empty()) {
            wr_req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kDelete,
                .key = key,
            });
        } else {
            wr_req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kPut,
                .key = key,
                .value = EncodePosixLocks(merged),
            });
        }
        auto wr = store_.ConditionalWrite(wr_req);
        if (!wr) return wr.status();
        if (wr.value().matched) return Status::Ok();
        if (wr.value().failed_key == MetaKeys::InodeAttr()) {
            return Status::Error(ErrorCode::kNotFound, "inode not found");
        }
    }
    return Status::Error(ErrorCode::kConflict, "contention updating posix lock table");
}

Status MetaEngine::ReleaseOwnerLocks(Ino ino, std::string_view owner_id) {
    PosixLock all;
    all.owner_id = std::string(owner_id);
    all.start = 0;
    all.end = UINT64_MAX;
    auto st = SetPosixLock(ino, all, true);
    if (st.code() == ErrorCode::kNotFound) return Status::Ok();
    return st;
}

Result<CapsState> MetaEngine::GetCapsState(Ino ino) {
    auto res = store_.Get(RouteKeys::InoGroup(ino), MetaKeys::Caps());
    if (!res) return res.status();
    CapsState cs;
    if (res.value().value.has_value() && !res.value().value->empty()) {
        if (!DecodeCapsState(*res.value().value, cs)) {
            return Status::Error(ErrorCode::kIoError, "corrupt caps state");
        }
    }
    return cs;
}

std::string MetaEngine::EncodeCapRevokeMessage(const CapRevokeMessage& msg) {
    std::string out;
    AppendU32(out, 1U);
    AppendU64(out, msg.ino);
    AppendU64(out, msg.range_start);
    AppendU64(out, msg.range_end);
    AppendU32(out, msg.revoke_mask);
    return out;
}

bool MetaEngine::DecodeCapRevokeMessage(std::string_view raw, CapRevokeMessage& out) {
    Reader r(raw);
    std::uint32_t ver = 0;
    return r.ReadU32(ver) && ver == 1U && r.ReadU64(out.ino) &&
           r.ReadU64(out.range_start) && r.ReadU64(out.range_end) &&
           r.ReadU32(out.revoke_mask);
}

std::string MetaEngine::CapRevokeTopic(Ino ino) {
    return "ffs/revoke/" + EncodeBe64Hex(ino);
}

Result<CapAcquireResult> MetaEngine::AcquireCaps(Ino ino,
                                                 const CapHolder& requester,
                                                 bool allow_expansion) {
    if (requester.session_id.empty() || requester.cap_mask == kCapNone) {
        return Status::Error(ErrorCode::kInvalidArgument, "session_id and cap_mask required");
    }
    if (requester.range_start > requester.range_end) {
        return Status::Error(ErrorCode::kInvalidArgument, "invalid cap byte range");
    }
    const std::string route = RouteKeys::InoGroup(ino);
    const std::string key = MetaKeys::Caps();

    for (int attempt = 0; attempt < 8; ++attempt) {
        auto raw = store_.Get(route, key);
        if (!raw) return raw.status();
        const std::uint64_t cur_rev = raw.value().group_revision;
        CapsState cs;
        const bool existed = raw.value().value.has_value();
        if (existed && !raw.value().value->empty()) {
            if (!DecodeCapsState(*raw.value().value, cs)) {
                return Status::Error(ErrorCode::kIoError, "corrupt caps state");
            }
        }

        // Prune expired lease holders so dead/partitioned clients never stall the file.
        const std::uint64_t now = NowNs();
        std::vector<CapHolder> live_holders;
        live_holders.reserve(cs.holders.size());
        for (auto& h : cs.holders) {
            if (h.expires_at_ns != 0 && h.expires_at_ns <= now) continue;
            live_holders.push_back(std::move(h));
        }
        cs.holders = std::move(live_holders);

        // Check byte-range + capability conflict against other sessions.
        std::vector<CapHolder> conflicts;
        for (const auto& h : cs.holders) {
            if (h.session_id == requester.session_id) continue;
            if (!CapsConflict(h.cap_mask, requester.cap_mask)) continue;
            if (ByteRangesOverlap(h.range_start, h.range_end,
                                  requester.range_start, requester.range_end)) {
                conflicts.push_back(h);
            }
        }
        if (!conflicts.empty()) {
            return CapAcquireResult{
                .granted = false,
                .epoch = cs.epoch,
                .granted_mask = kCapNone,
                .granted_start = 0,
                .granted_end = 0,
                .group_revision = cur_rev,
                .conflicting_holders = std::move(conflicts),
            };
        }

        // Lustre-LDLM-style Lock Expansion: when uncontended (or bounded by non-overlapping
        // conflicting holders), expand the grant as wide as safely possible so subsequent
        // sequential I/O requires 0 metadata RPCs!
        std::uint64_t grant_start = requester.range_start;
        std::uint64_t grant_end = requester.range_end;
        if (allow_expansion) {
            std::uint64_t exp_start = 0;
            std::uint64_t exp_end = UINT64_MAX;
            for (const auto& h : cs.holders) {
                if (h.session_id == requester.session_id) continue;
                if (!CapsConflict(h.cap_mask, requester.cap_mask)) continue;
                if (h.range_end < requester.range_start) {
                    exp_start = std::max(exp_start, h.range_end + 1);
                } else if (h.range_start > requester.range_end) {
                    exp_end = std::min(exp_end, h.range_start - 1);
                }
            }
            grant_start = exp_start;
            grant_end = exp_end;
        }

        // Merge with an identical-range entry for this session if present, else append.
        bool merged = false;
        std::uint32_t final_mask = requester.cap_mask;
        for (auto& h : cs.holders) {
            if (h.session_id == requester.session_id &&
                h.range_start == grant_start && h.range_end == grant_end) {
                h.cap_mask |= requester.cap_mask;
                h.lease_id = requester.lease_id;
                h.lease_generation = requester.lease_generation;
                h.granted_at_ns = now;
                h.expires_at_ns = requester.expires_at_ns;
                final_mask = h.cap_mask;
                merged = true;
                break;
            }
        }
        if (!merged) {
            CapHolder copy = requester;
            copy.range_start = grant_start;
            copy.range_end = grant_end;
            copy.granted_at_ns = now;
            cs.holders.push_back(std::move(copy));
        }
        ++cs.epoch;

        backend::ConditionalWriteRequest wr_req;
        wr_req.route_key = route;
        wr_req.request_id = NextRequestId("acquire-caps");
        wr_req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::InodeAttr(),
            .expected_exists = true,
        });
        if (existed) {
            wr_req.compares.push_back(backend::KvCompare{
                .key = key,
                .expected_value = *raw.value().value,
            });
        } else {
            wr_req.compares.push_back(backend::KvCompare{
                .key = key,
                .expected_exists = false,
            });
        }
        wr_req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = key,
            .value = EncodeCapsState(cs),
        });
        auto wr = store_.ConditionalWrite(wr_req);
        if (!wr) return wr.status();
        if (wr.value().matched) {
            return CapAcquireResult{
                .granted = true,
                .epoch = cs.epoch,
                .granted_mask = final_mask,
                .granted_start = grant_start,
                .granted_end = grant_end,
                .group_revision = wr.value().group_revision,
                .conflicting_holders = {},
            };
        }
        if (wr.value().failed_key == MetaKeys::InodeAttr()) {
            return Status::Error(ErrorCode::kNotFound, "inode not found");
        }
    }
    return Status::Error(ErrorCode::kConflict, "contention acquiring caps");
}

Result<CapAcquireResult> MetaEngine::AcquireCapsWithRevoke(Ino ino,
                                                           const CapHolder& requester,
                                                           std::uint32_t timeout_ms,
                                                           bool allow_expansion) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    const std::string route = RouteKeys::InoGroup(ino);
    bool notified = false;

    while (true) {
        auto acq = AcquireCaps(ino, requester, allow_expansion);
        if (!acq) return acq.status();
        if (acq.value().granted) return acq;

        // Send active FMeta BeginNotify revoke to conflicting holders on first conflict.
        if (!notified && !acq.value().conflicting_holders.empty()) {
            notified = true;
            backend::BeginNotifyRequest nreq;
            nreq.route_key = route;
            nreq.request_id = NextRequestId("cap-revoke");
            nreq.topic = CapRevokeTopic(ino);
            nreq.payload = EncodeCapRevokeMessage(CapRevokeMessage{
                .ino = ino,
                .range_start = requester.range_start,
                .range_end = requester.range_end,
                .revoke_mask = requester.cap_mask | kCapDataWrite | kCapDataRead,
            });
            nreq.timeout_ms = timeout_ms;
            for (const auto& h : acq.value().conflicting_holders) {
                if (h.lease_id != 0) {
                    nreq.targets.push_back(backend::NotifyTarget{
                        .lease_id = h.lease_id,
                        .generation = h.lease_generation,
                    });
                }
            }
            // Best-effort notify (even if targets is empty, notify_history still carries the topic).
            (void)store_.BeginNotify(nreq);
        }

        const auto now_tp = std::chrono::steady_clock::now();
        if (now_tp >= deadline) {
            return acq;  // Return last conflict state on timeout.
        }
        const auto rem_ms = static_cast<std::uint32_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now_tp).count());
        const auto w = store_.Watch(backend::WatchRequest{
            .route_key = route,
            .prefix = MetaKeys::Caps(),
            .domain = backend::WatchDomain::kKv,
            .from_revision = acq.value().group_revision + 1,
            .limit = 16,
            .wait_ms = std::min<std::uint32_t>(rem_ms, 500U),
        });
        if (!w && w.status().code() == ErrorCode::kNotSupported) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    }
}

Status MetaEngine::ReleaseCaps(Ino ino,
                               std::string_view session_id,
                               std::uint32_t release_mask,
                               std::uint64_t range_start,
                               std::uint64_t range_end) {
    InvalidateInodeMetaCache(ino);
    if (session_id.empty()) return Status::Ok();
    if (range_start > range_end) {
        return Status::Error(ErrorCode::kInvalidArgument, "invalid release cap range");
    }
    const std::string route = RouteKeys::InoGroup(ino);
    const std::string key = MetaKeys::Caps();

    for (int attempt = 0; attempt < 8; ++attempt) {
        auto raw = store_.Get(route, key);
        if (!raw) return raw.status();
        if (!raw.value().value.has_value() || raw.value().value->empty()) {
            return Status::Ok();
        }
        CapsState cs;
        if (!DecodeCapsState(*raw.value().value, cs)) {
            return Status::Error(ErrorCode::kIoError, "corrupt caps state");
        }

        std::vector<CapHolder> remaining;
        remaining.reserve(cs.holders.size() + 2);
        bool changed = false;
        for (auto& h : cs.holders) {
            if (h.session_id != session_id ||
                !ByteRangesOverlap(h.range_start, h.range_end, range_start, range_end)) {
                remaining.push_back(std::move(h));
                continue;
            }
            const std::uint32_t next_mask = h.cap_mask & ~release_mask;
            if (next_mask == h.cap_mask) {
                remaining.push_back(std::move(h));
                continue;
            }
            changed = true;
            // Preserve non-overlapping left remainder [h.range_start, range_start - 1].
            if (h.range_start < range_start) {
                CapHolder left = h;
                left.range_end = range_start - 1;
                remaining.push_back(std::move(left));
            }
            // Overlapping middle slice with reduced capability mask (if any bits remain).
            if (next_mask != kCapNone) {
                CapHolder mid = h;
                mid.range_start = std::max(h.range_start, range_start);
                mid.range_end = std::min(h.range_end, range_end);
                mid.cap_mask = next_mask;
                remaining.push_back(std::move(mid));
            }
            // Preserve non-overlapping right remainder [range_end + 1, h.range_end].
            if (h.range_end > range_end && range_end < UINT64_MAX) {
                CapHolder right = h;
                right.range_start = range_end + 1;
                remaining.push_back(std::move(right));
            }
        }
        if (!changed) return Status::Ok();
        cs.holders = std::move(remaining);
        ++cs.epoch;

        backend::ConditionalWriteRequest wr_req;
        wr_req.route_key = route;
        wr_req.request_id = NextRequestId("release-caps");
        wr_req.compares.push_back(backend::KvCompare{
            .key = key,
            .expected_value = *raw.value().value,
        });
        if (cs.holders.empty()) {
            wr_req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kDelete,
                .key = key,
            });
        } else {
            wr_req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kPut,
                .key = key,
                .value = EncodeCapsState(cs),
            });
        }
        auto wr = store_.ConditionalWrite(wr_req);
        if (!wr) return wr.status();
        if (wr.value().matched) return Status::Ok();
    }
    return Status::Error(ErrorCode::kConflict, "contention releasing caps");
}

Result<std::vector<std::uint64_t>> MetaEngine::ListPendingBlobGcs() {
    std::vector<std::uint64_t> seqs;
    for (std::uint32_t b = 0; b < kGcBucketCount; ++b) {
        backend::KvScanRequest scan;
        scan.route_key = RouteKeys::Gc(b);
        scan.prefix = MetaKeys::BlobGcPrefix();
        scan.limit = 512;
        auto page = store_.Scan(scan);
        if (!page) return page.status();
        for (const auto& kv : page.value().entries) {
            std::uint64_t seq = 0;
            const std::string_view hex =
                std::string_view(kv.key).substr(MetaKeys::BlobGcPrefix().size());
            if (ParseBe64Hex(hex, seq)) {
                seqs.push_back(seq);
            }
        }
    }
    return seqs;
}

Result<std::size_t> MetaEngine::DrainPendingBlobGcs(backend::IChunkEngine& chunks) {
    auto pending = ListPendingBlobGcs();
    if (!pending) return pending.status();
    std::size_t drained = 0;
    for (std::uint64_t seq : pending.value()) {
        if (auto st = chunks.DeleteBlob(seq); !st) return st;
        backend::ConditionalWriteRequest del_gc;
        del_gc.route_key = RouteKeys::Gc(GcBucketFor(seq));
        del_gc.request_id = NextRequestId("drain-blob-gc");
        del_gc.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kDelete,
            .key = MetaKeys::BlobGc(seq),
        });
        auto wr = store_.ConditionalWrite(del_gc);
        if (!wr) return wr.status();
        ++drained;
    }
    return drained;
}

Result<std::vector<Ino>> MetaEngine::ListPendingOrphanGcs() {
    std::vector<Ino> inos;
    for (std::uint32_t b = 0; b < kGcBucketCount; ++b) {
        backend::KvScanRequest scan;
        scan.route_key = RouteKeys::Gc(b);
        scan.prefix = MetaKeys::OrphanGcPrefix();
        scan.limit = 512;
        auto page = store_.Scan(scan);
        if (!page) return page.status();
        for (const auto& kv : page.value().entries) {
            std::uint64_t ino = 0;
            const std::string_view hex =
                std::string_view(kv.key).substr(MetaKeys::OrphanGcPrefix().size());
            if (ParseBe64Hex(hex, ino)) {
                inos.push_back(ino);
            }
        }
    }
    return inos;
}

Status MetaEngine::CheckAccess(Ino ino, std::uint32_t uid, std::uint32_t gid, int access_mask) {
    auto attr_res = GetAttr(ino);
    if (!attr_res) return attr_res.status();
    const InodeAttr& attr = attr_res.value();
    if (access_mask == 0) return Status::Ok();  // F_OK: existence check only.

    // Root (uid == 0) bypasses R/W checks; X requires directory or any execute bit set.
    if (uid == 0) {
        if ((access_mask & 1 /*X_OK*/) != 0 && attr.type != FileType::kDirectory &&
            (attr.mode & 0111U) == 0) {
            return Status::Error(ErrorCode::kPermissionDenied, "execute permission denied");
        }
        return Status::Ok();
    }

    std::uint32_t perm_bits = 0;
    if (uid == attr.uid) {
        perm_bits = (attr.mode >> 6) & 07U;
    } else if (gid == attr.gid) {
        perm_bits = (attr.mode >> 3) & 07U;
    } else {
        perm_bits = attr.mode & 07U;
    }
    const std::uint32_t need = static_cast<std::uint32_t>(access_mask & 07);
    if ((perm_bits & need) != need) {
        return Status::Error(ErrorCode::kPermissionDenied, "access permission denied");
    }
    return Status::Ok();
}

Status MetaEngine::Fallocate(Ino ino, int mode, std::uint64_t offset, std::uint64_t length) {
    if (length == 0) return Status::Ok();
    const int allowed = kFallocFlKeepSize | kFallocFlPunchHole | kFallocFlZeroRange;
    if ((mode & ~allowed) != 0) {
        return Status::Error(ErrorCode::kNotSupported, "unsupported fallocate mode flags");
    }
    auto attr_res = GetAttr(ino);
    if (!attr_res) return attr_res.status();
    if (attr_res.value().type != FileType::kRegular) {
        return Status::Error(ErrorCode::kIsDirectory, "fallocate requires regular file");
    }

    const bool keep_size = (mode & kFallocFlKeepSize) != 0;
    const bool punch_hole = (mode & kFallocFlPunchHole) != 0;
    const bool zero_range = (mode & kFallocFlZeroRange) != 0;

    if (punch_hole) {
        if (!keep_size) {
            return Status::Error(ErrorCode::kInvalidArgument,
                                 "FALLOC_FL_PUNCH_HOLE requires FALLOC_FL_KEEP_SIZE");
        }
        return PunchHole(ino, offset, length);
    }

    if (zero_range) {
        if (auto st = PunchHole(ino, offset, length); !st) return st;
        if (!keep_size && offset + length > attr_res.value().size) {
            return Truncate(ino, offset + length);
        }
        return Status::Ok();
    }

    // Default allocate (or FALLOC_FL_KEEP_SIZE pre-reserve).
    if (!keep_size && offset + length > attr_res.value().size) {
        return Truncate(ino, offset + length);
    }
    return Status::Ok();
}

Status MetaEngine::SetPosixLockBlocking(Ino ino,
                                        const PosixLock& lock,
                                        std::uint32_t timeout_ms) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    const std::string route = RouteKeys::InoGroup(ino);
    std::uint32_t fallback_backoff_ms = 1;

    while (true) {
        auto pre = store_.Get(route, MetaKeys::PosixLockTable());
        const std::uint64_t cur_rev = pre.ok() ? pre.value().group_revision : 0;

        auto st = SetPosixLock(ino, lock, false);
        if (st.ok() || st.code() != ErrorCode::kConflict) {
            return st;
        }
        const auto now_tp = std::chrono::steady_clock::now();
        if (now_tp >= deadline) {
            return Status::Error(ErrorCode::kTimeout, "timed out waiting for POSIX lock");
        }
        const auto rem_ms = static_cast<std::uint32_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now_tp).count());

        // Zero-polling event wakeup via FMeta Watch on ino:<ino>/locks!
        auto w = store_.Watch(backend::WatchRequest{
            .route_key = route,
            .prefix = MetaKeys::PosixLockTable(),
            .domain = backend::WatchDomain::kKv,
            .from_revision = cur_rev + 1,
            .limit = 16,
            .wait_ms = std::min<std::uint32_t>(rem_ms, 500U),
        });
        if (!w && w.status().code() == ErrorCode::kNotSupported) {
            std::this_thread::sleep_for(std::chrono::milliseconds(fallback_backoff_ms));
            fallback_backoff_ms = std::min<std::uint32_t>(10U, fallback_backoff_ms * 2U);
        }
    }
}

}  // namespace ffsys::meta
