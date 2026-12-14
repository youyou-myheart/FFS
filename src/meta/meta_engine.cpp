#include "meta/meta_engine.hpp"

#include "common/encoding.hpp"

#include <chrono>
#include <cstring>

namespace ffsys::meta {

namespace {

constexpr std::uint32_t kCodecVersion = 1;
constexpr std::uint64_t kInoBatchSize = 4096;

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

std::string EncodeInodeAttr(const InodeAttr& a) {
    std::string out;
    AppendU32(out, kCodecVersion);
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
    return out;
}

bool DecodeInodeAttr(std::string_view raw, InodeAttr& a) {
    Reader r(raw);
    std::uint32_t ver = 0;
    std::uint8_t t = 0, lt = 0, imm = 0, orph = 0, ds = 0;
    if (!r.ReadU32(ver) || ver != kCodecVersion) return false;
    if (!r.ReadU64(a.ino) || !r.ReadU8(t) || !r.ReadU32(a.mode) ||
        !r.ReadU32(a.uid) || !r.ReadU32(a.gid) || !r.ReadU32(a.nlink) ||
        !r.ReadU64(a.size) || !r.ReadU64(a.atime_ns) || !r.ReadU64(a.mtime_ns) ||
        !r.ReadU64(a.ctime_ns) || !r.ReadU64(a.generation) || !r.ReadU8(lt) ||
        !r.ReadU8(imm) || !r.ReadU64(a.primary_blob_seq_id) || !r.ReadU64(a.layout_epoch) ||
        !r.ReadU64(a.next_extent_gen) || !r.ReadU8(orph) || !r.ReadU32(a.dir_shard_count) ||
        !r.ReadU8(ds) || !r.ReadU32(a.dir_splitting_to)) {
        return false;
    }
    a.type = static_cast<FileType>(t);
    a.layout_type = static_cast<LayoutType>(lt);
    a.immutable = (imm != 0);
    a.orphan = (orph != 0);
    a.dir_shard_state = static_cast<DirShardState>(ds);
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
    return out;
}

bool DecodeExtent(std::string_view raw, Extent& e) {
    Reader r(raw);
    std::uint32_t ver = 0;
    std::uint8_t st = 0, pk = 0;
    if (!r.ReadU32(ver) || ver != kCodecVersion) return false;
    if (!r.ReadU64(e.file_offset) || !r.ReadU64(e.length) || !r.ReadU64(e.commit_gen) ||
        !r.ReadStr(e.chunk_id) || !r.ReadU64(e.chunk_offset) || !r.ReadU64(e.blob_seq_id) ||
        !r.ReadU32(e.space_id) || !r.ReadU8(st) || !r.ReadU32(e.crc32c) || !r.ReadU8(pk)) {
        return false;
    }
    e.state = static_cast<ChunkState>(st);
    e.packed = (pk != 0);
    return true;
}

std::string EncodeU64(std::uint64_t v) {
    std::string s;
    AppendU64(s, v);
    return s;
}

bool DecodeU64(std::string_view raw, std::uint64_t& v) {
    Reader r(raw);
    return r.ReadU64(v);
}

bool ValidName(std::string_view name) {
    if (name.empty() || name.size() > 255 || name == "." || name == "..") return false;
    return name.find('/') == std::string_view::npos && name.find('\0') == std::string_view::npos;
}

}  // namespace

MetaEngine::MetaEngine(backend::IMetaStore& store, std::string client_id)
    : store_(store), client_id_(std::move(client_id)) {}

std::uint64_t MetaEngine::NowNs() {
    const auto now = std::chrono::system_clock::now().time_since_epoch();
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now).count());
}

std::string MetaEngine::NextRequestId(std::string_view tag) {
    const std::uint64_t seq = req_seq_.fetch_add(1, std::memory_order_relaxed);
    return client_id_ + ":" + std::string(tag) + ":" + std::to_string(seq);
}

Status MetaEngine::Format(const FormatOptions& opts) {
    const std::uint64_t now = NowNs();

    // 1. Initialize superblock in fs:super (idempotent check via expected_exists=false).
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

    // 2. Initialize root inode in ino:1.
    InodeAttr root;
    root.ino = kRootIno;
    root.type = FileType::kDirectory;
    root.mode = 0755;
    root.nlink = 2;
    root.atime_ns = now;
    root.mtime_ns = now;
    root.ctime_ns = now;
    root.dir_shard_count = 1;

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

    // 3. Initialize root directory bucket 0 metadata.
    backend::ConditionalWriteRequest dir_req;
    dir_req.route_key = RouteKeys::Dir(kRootIno, 0);
    dir_req.request_id = NextRequestId("format-rootdir");
    dir_req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = MetaKeys::DirMeta(),
        .value = EncodeU64(1),
    });
    auto dir_res = store_.ConditionalWrite(dir_req);
    if (!dir_res) return dir_res.status();
    return Status::Ok();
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

Result<InodeAttr> MetaEngine::GetAttr(Ino ino) {
    auto res = store_.Get(RouteKeys::InoGroup(ino), MetaKeys::InodeAttr());
    if (!res) return res.status();
    if (!res.value().value.has_value()) {
        return Status::Error(ErrorCode::kNotFound, "inode not found");
    }
    InodeAttr attr;
    if (!DecodeInodeAttr(*res.value().value, attr)) {
        return Status::Error(ErrorCode::kIoError, "corrupt inode attr");
    }
    return attr;
}

Result<Dentry> MetaEngine::Lookup(Ino parent_ino, std::string_view name) {
    if (!ValidName(name)) {
        return Status::Error(ErrorCode::kInvalidArgument, "invalid entry name");
    }
    auto parent = GetAttr(parent_ino);
    if (!parent) return parent.status();
    if (parent.value().type != FileType::kDirectory) {
        return Status::Error(ErrorCode::kNotDirectory, "parent is not a directory");
    }

    const std::uint32_t bucket = DirBucketFor(name, parent.value().dir_shard_count);
    auto res = store_.Get(RouteKeys::Dir(parent_ino, bucket), MetaKeys::Dentry(name));
    if (!res) return res.status();
    if (!res.value().value.has_value()) {
        return Status::Error(ErrorCode::kNotFound, "dentry not found");
    }
    Dentry d;
    if (!DecodeDentry(name, *res.value().value, d)) {
        return Status::Error(ErrorCode::kIoError, "corrupt dentry");
    }
    return d;
}

Result<std::vector<Dentry>> MetaEngine::Readdir(Ino dir_ino) {
    auto dir_attr = GetAttr(dir_ino);
    if (!dir_attr) return dir_attr.status();
    if (dir_attr.value().type != FileType::kDirectory) {
        return Status::Error(ErrorCode::kNotDirectory, "target is not a directory");
    }

    std::vector<Dentry> entries;
    const std::uint32_t buckets = std::max<std::uint32_t>(1U, dir_attr.value().dir_shard_count);
    for (std::uint32_t b = 0; b < buckets; ++b) {
        std::optional<std::string> cursor;
        std::optional<std::uint64_t> rev;
        while (true) {
            backend::KvScanRequest scan;
            scan.route_key = RouteKeys::Dir(dir_ino, b);
            scan.prefix = MetaKeys::DentryPrefix();
            scan.after_key = cursor;
            scan.expected_group_revision = rev;
            scan.limit = 512;

            auto page = store_.Scan(scan);
            if (!page) {
                if (page.status().code() == ErrorCode::kConflict) {
                    // Optimistic scan conflict: restart current bucket scan.
                    cursor.reset();
                    rev.reset();
                    entries.clear();
                    b = 0;
                    break;
                }
                return page.status();
            }
            rev = page.value().group_revision;
            for (const auto& kv : page.value().entries) {
                const std::string_view entry_name =
                    std::string_view(kv.key).substr(MetaKeys::DentryPrefix().size());
                Dentry d;
                if (!DecodeDentry(entry_name, kv.value, d)) {
                    return Status::Error(ErrorCode::kIoError, "corrupt dentry in readdir");
                }
                entries.push_back(std::move(d));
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
    auto parent = GetAttr(parent_ino);
    if (!parent) return parent.status();
    if (parent.value().type != FileType::kDirectory) {
        return Status::Error(ErrorCode::kNotDirectory, "parent is not a directory");
    }

    auto ino_res = AllocateIno();
    if (!ino_res) return ino_res.status();
    const Ino child_ino = ino_res.value();
    const std::uint64_t now = NowNs();

    // Step 1: Create orphan-marked inode in its own route_key = ino:<child_ino>.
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
    attr.orphan = true;
    attr.dir_shard_count = 1;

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
    if (symlink_target.has_value()) {
        ino_req.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = MetaKeys::SymlinkTarget(),
            .value = std::string(*symlink_target),
        });
    }
    auto ino_wr = store_.ConditionalWrite(ino_req);
    if (!ino_wr) return ino_wr.status();
    if (!ino_wr.value().matched) {
        return Status::Error(ErrorCode::kConflict, "inode id collision");
    }

    // Step 2: Atomically insert dentry in parent dir bucket (single-group CAS).
    const std::uint32_t bucket = DirBucketFor(name, parent.value().dir_shard_count);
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
        // Compensate: remove unlinked orphan inode.
        backend::ConditionalWriteRequest cleanup;
        cleanup.route_key = RouteKeys::InoGroup(child_ino);
        cleanup.request_id = NextRequestId("cleanup-orphan");
        cleanup.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kDelete,
            .key = MetaKeys::InodeAttr(),
        });
        (void)store_.ConditionalWrite(cleanup);
        if (!dir_wr) return dir_wr.status();
        return Status::Error(ErrorCode::kAlreadyExists, "dentry already exists");
    }

    // Step 3: Clear orphan flag on child inode.
    attr.orphan = false;
    backend::ConditionalWriteRequest clear_orphan;
    clear_orphan.route_key = RouteKeys::InoGroup(child_ino);
    clear_orphan.request_id = NextRequestId("clear-orphan");
    clear_orphan.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = MetaKeys::InodeAttr(),
        .value = EncodeInodeAttr(attr),
    });
    (void)store_.ConditionalWrite(clear_orphan);

    if (out_attr != nullptr) *out_attr = attr;
    return Status::Ok();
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

        backend::ConditionalWriteRequest req;
        req.route_key = RouteKeys::InoGroup(ino);
        req.request_id = NextRequestId("adjust-nlink");
        req.compares.push_back(backend::KvCompare{
            .key = MetaKeys::InodeAttr(),
            .expected_value = *raw.value().value,
        });
        if (attr.nlink == 0) {
            req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kDelete,
                .key = MetaKeys::InodeAttr(),
            });
            req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kDelete,
                .key = MetaKeys::InlineData(),
            });
            req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kDelete,
                .key = MetaKeys::SymlinkTarget(),
            });
        } else {
            req.mutations.push_back(backend::KvMutation{
                .op = backend::KvMutation::Op::kPut,
                .key = MetaKeys::InodeAttr(),
                .value = EncodeInodeAttr(attr),
            });
        }
        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (wr.value().matched) {
            if (attr.nlink == 0) {
                backend::ConditionalWriteRequest gc;
                gc.route_key = RouteKeys::Gc(GcBucketFor(ino));
                gc.request_id = NextRequestId("enqueue-gc");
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

    auto target = GetAttr(target_ino);
    if (!target) return target.status();
    if (target.value().type == FileType::kDirectory) {
        return Status::Error(ErrorCode::kIsDirectory, "hard link on directory is forbidden");
    }

    // Step 1: Increment nlink on target_ino first.
    auto inc = AdjustNlink(target_ino, +1, true);
    if (!inc) return inc;

    // Step 2: Atomically insert destination dentry.
    const std::uint32_t bucket = DirBucketFor(dst_name, parent.value().dir_shard_count);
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
        return Status::Error(ErrorCode::kAlreadyExists, "destination dentry already exists");
    }
    return Status::Ok();
}

Status MetaEngine::Unlink(Ino parent_ino, std::string_view name) {
    if (!ValidName(name)) {
        return Status::Error(ErrorCode::kInvalidArgument, "invalid name");
    }
    auto parent = GetAttr(parent_ino);
    if (!parent) return parent.status();
    if (parent.value().type != FileType::kDirectory) {
        return Status::Error(ErrorCode::kNotDirectory, "parent is not a directory");
    }
    const std::uint32_t bucket = DirBucketFor(name, parent.value().dir_shard_count);
    const std::string route = RouteKeys::Dir(parent_ino, bucket);
    const std::string key = MetaKeys::Dentry(name);

    auto cur = store_.Get(route, key);
    if (!cur) return cur.status();
    if (!cur.value().value.has_value()) {
        return Status::Error(ErrorCode::kNotFound, "dentry not found");
    }
    Dentry d;
    if (!DecodeDentry(name, *cur.value().value, d)) {
        return Status::Error(ErrorCode::kIoError, "corrupt dentry");
    }
    if (d.type == FileType::kDirectory) {
        return Status::Error(ErrorCode::kIsDirectory, "use rmdir to remove directories");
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
        return Status::Error(ErrorCode::kConflict, "concurrent dentry mutation during unlink");
    }
    return DecrementNlink(d.child_ino);
}

Status MetaEngine::Rmdir(Ino parent_ino, std::string_view name) {
    auto entry = Lookup(parent_ino, name);
    if (!entry) return entry.status();
    if (entry.value().type != FileType::kDirectory) {
        return Status::Error(ErrorCode::kNotDirectory, "target is not a directory");
    }
    auto children = Readdir(entry.value().child_ino);
    if (!children) return children.status();
    if (!children.value().empty()) {
        return Status::Error(ErrorCode::kNotEmpty, "directory not empty");
    }

    auto parent = GetAttr(parent_ino);
    if (!parent) return parent.status();
    const std::uint32_t bucket = DirBucketFor(name, parent.value().dir_shard_count);
    const std::string route = RouteKeys::Dir(parent_ino, bucket);
    const std::string key = MetaKeys::Dentry(name);

    auto cur = store_.Get(route, key);
    if (!cur || !cur.value().value.has_value()) {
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
    if (!wr) return wr.status();
    if (!wr.value().matched) {
        return Status::Error(ErrorCode::kConflict, "concurrent mutation during rmdir");
    }

    // Remove directory inode.
    backend::ConditionalWriteRequest del_ino;
    del_ino.route_key = RouteKeys::InoGroup(entry.value().child_ino);
    del_ino.request_id = NextRequestId("rmdir-ino");
    del_ino.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kDelete,
        .key = MetaKeys::InodeAttr(),
    });
    (void)store_.ConditionalWrite(del_ino);
    return Status::Ok();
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
    auto dst_get = store_.Get(route, dst_key);
    if (!dst_get) return dst_get.status();

    std::optional<Ino> replaced_ino;
    if (dst_get.value().value.has_value()) {
        Dentry dst_dentry;
        if (!DecodeDentry(dst_name, *dst_get.value().value, dst_dentry)) {
            return Status::Error(ErrorCode::kIoError, "corrupt dst dentry");
        }
        if (dst_dentry.type == FileType::kDirectory) {
            auto children = Readdir(dst_dentry.child_ino);
            if (!children) return children.status();
            if (!children.value().empty()) {
                return Status::Error(ErrorCode::kNotEmpty, "target directory not empty");
            }
        }
        replaced_ino = dst_dentry.child_ino;
    }

    // Single-group atomic CAS: move src -> dst in 1 RTT!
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
    if (!wr) return wr.status();
    if (!wr.value().matched) {
        return Status::Error(ErrorCode::kConflict, "concurrent modification during rename");
    }
    if (replaced_ino.has_value()) {
        (void)DecrementNlink(*replaced_ino);
    }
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

    // Step 1: Persist PREPARING Intent in tx:<bucket>.
    backend::ConditionalWriteRequest intent_prep;
    intent_prep.route_key = tx_route;
    intent_prep.request_id = tx_id + ":prep";
    intent_prep.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = tx_key,
        .value = "PREPARING",
    });
    if (auto r = store_.ConditionalWrite(intent_prep); !r) return r.status();

    // Step 2: Lock source dentry with pending_tx_id.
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
    Dentry locked_src = src_dentry;
    locked_src.pending_tx_id = tx_id;
    const std::string locked_src_val = EncodeDentry(locked_src);

    backend::ConditionalWriteRequest lock_req;
    lock_req.route_key = src_route;
    lock_req.request_id = tx_id + ":lock";
    lock_req.compares.push_back(backend::KvCompare{
        .key = src_key,
        .expected_value = *src_get.value().value,
    });
    lock_req.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = src_key,
        .value = locked_src_val,
    });
    auto lock_wr = store_.ConditionalWrite(lock_req);
    if (!lock_wr) return lock_wr.status();
    if (!lock_wr.value().matched) {
        return Status::Error(ErrorCode::kConflict, "source dentry changed during rename lock");
    }

    // Step 3 (Commit Point): Atomically install destination dentry.
    auto dst_get = store_.Get(dst_route, dst_key);
    if (!dst_get) return dst_get.status();
    std::optional<Ino> replaced_ino;
    if (dst_get.value().value.has_value()) {
        Dentry old_dst;
        if (!DecodeDentry(dst_name, *dst_get.value().value, old_dst)) {
            return Status::Error(ErrorCode::kIoError, "corrupt dst dentry");
        }
        if (old_dst.type == FileType::kDirectory) {
            auto children = Readdir(old_dst.child_ino);
            if (!children) return children.status();
            if (!children.value().empty()) {
                // Rollback lock on source before returning ENOTEMPTY.
                backend::ConditionalWriteRequest unlock;
                unlock.route_key = src_route;
                unlock.request_id = tx_id + ":unlock";
                unlock.compares.push_back(backend::KvCompare{
                    .key = src_key,
                    .expected_value = locked_src_val,
                });
                unlock.mutations.push_back(backend::KvMutation{
                    .op = backend::KvMutation::Op::kPut,
                    .key = src_key,
                    .value = *src_get.value().value,
                });
                (void)store_.ConditionalWrite(unlock);
                return Status::Error(ErrorCode::kNotEmpty, "target directory not empty");
            }
        }
        replaced_ino = old_dst.child_ino;
    }

    Dentry new_dst = src_dentry;
    new_dst.name.assign(dst_name);
    new_dst.pending_tx_id.clear();

    backend::ConditionalWriteRequest dst_req;
    dst_req.route_key = dst_route;
    dst_req.request_id = tx_id + ":dst";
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
        // Rollback lock on src.
        backend::ConditionalWriteRequest unlock;
        unlock.route_key = src_route;
        unlock.request_id = tx_id + ":rollback";
        unlock.compares.push_back(backend::KvCompare{
            .key = src_key,
            .expected_value = locked_src_val,
        });
        unlock.mutations.push_back(backend::KvMutation{
            .op = backend::KvMutation::Op::kPut,
            .key = src_key,
            .value = *src_get.value().value,
        });
        (void)store_.ConditionalWrite(unlock);
        if (!dst_wr) return dst_wr.status();
        return Status::Error(ErrorCode::kConflict, "dst modified concurrently during rename");
    }

    // Step 4: Mark Intent COMMITTED.
    backend::ConditionalWriteRequest intent_commit;
    intent_commit.route_key = tx_route;
    intent_commit.request_id = tx_id + ":commit";
    intent_commit.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kPut,
        .key = tx_key,
        .value = "COMMITTED",
    });
    (void)store_.ConditionalWrite(intent_commit);

    // Step 5a: Delete locked source dentry.
    backend::ConditionalWriteRequest del_src;
    del_src.route_key = src_route;
    del_src.request_id = tx_id + ":delsrc";
    del_src.compares.push_back(backend::KvCompare{
        .key = src_key,
        .expected_value = locked_src_val,
    });
    del_src.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kDelete,
        .key = src_key,
    });
    (void)store_.ConditionalWrite(del_src);

    // Step 5b: Decrement nlink on replaced destination inode if any.
    if (replaced_ino.has_value()) {
        (void)DecrementNlink(*replaced_ino);
    }

    // Step 6: Remove completed Intent.
    backend::ConditionalWriteRequest del_intent;
    del_intent.route_key = tx_route;
    del_intent.request_id = tx_id + ":done";
    del_intent.mutations.push_back(backend::KvMutation{
        .op = backend::KvMutation::Op::kDelete,
        .key = tx_key,
    });
    (void)store_.ConditionalWrite(del_intent);
    return Status::Ok();
}

Status MetaEngine::Rename(Ino src_parent,
                          std::string_view src_name,
                          Ino dst_parent,
                          std::string_view dst_name) {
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

    const std::uint32_t src_bucket = DirBucketFor(src_name, sp.value().dir_shard_count);
    const std::uint32_t dst_bucket = DirBucketFor(dst_name, dp.value().dir_shard_count);

    if (src_parent == dst_parent && src_bucket == dst_bucket) {
        return RenameSameBucket(src_parent, src_bucket, src_name, dst_name);
    }
    return RenameCrossGroup(src_parent, src_bucket, src_name, dst_parent, dst_bucket, dst_name);
}

Status MetaEngine::PutInline(Ino ino, std::string_view data) {
    if (data.size() > kDefaultInlineMaxBytes) {
        return Status::Error(ErrorCode::kInvalidArgument, "inline data exceeds 64 KiB limit");
    }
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
    if (!wr.value().matched) {
        return Status::Error(ErrorCode::kConflict, "concurrent inode update");
    }
    return Status::Ok();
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
        const Gen gen = attr.next_extent_gen++;
        extent.commit_gen = gen;
        attr.layout_type = LayoutType::kExtentTree;
        if (new_file_size > attr.size) {
            attr.size = new_file_size;
        }
        attr.mtime_ns = NowNs();
        attr.ctime_ns = attr.mtime_ns;

        backend::ConditionalWriteRequest req;
        req.route_key = RouteKeys::InoGroup(ino);
        req.request_id = NextRequestId("commit-ext");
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
            .key = MetaKeys::Extent(extent.file_offset, gen),
            .value = EncodeExtent(extent),
        });
        auto wr = store_.ConditionalWrite(req);
        if (!wr) return wr.status();
        if (wr.value().matched) {
            return gen;
        }
    }
    return Status::Error(ErrorCode::kConflict, "contention committing extent");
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

Status MetaEngine::Truncate(Ino ino, std::uint64_t new_size) {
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
        return Status::Error(ErrorCode::kIsDirectory, "cannot truncate non-regular file");
    }

    attr.size = new_size;
    attr.mtime_ns = NowNs();
    attr.ctime_ns = attr.mtime_ns;

    backend::ConditionalWriteRequest req;
    req.route_key = RouteKeys::InoGroup(ino);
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
    if (!wr.value().matched) {
        return Status::Error(ErrorCode::kConflict, "concurrent modification during truncate");
    }
    return Status::Ok();
}

}  // namespace ffsys::meta
