#include "backend/fstore/fstore_backend.hpp"

namespace ffsys::backend {

namespace {

Status NotLinkedStatus() {
    return Status::Error(
        ErrorCode::kNotSupported,
        "FStore C++20 SDK adapter is not wired in this build; "
        "build on Linux with -DFFS_ENABLE_FSTORE=ON and link FStore sdk targets");
}

}  // namespace

FStoreMetaAdapter::FStoreMetaAdapter(FStoreConfig config) : config_(std::move(config)) {}
FStoreMetaAdapter::~FStoreMetaAdapter() = default;

std::uint64_t FStoreMetaAdapter::Capabilities() const noexcept {
    std::uint64_t caps = kCapSingleGroupCas | kCapCoordination | kCapDynamicFhaSdk | kCapMetaspaceQos;
    return caps;
}

Result<KvGetResponse> FStoreMetaAdapter::Get(std::string_view, std::string_view, bool) {
    return NotLinkedStatus();
}

Result<KvScanResponse> FStoreMetaAdapter::Scan(const KvScanRequest&) {
    return NotLinkedStatus();
}

Result<ConditionalWriteResponse> FStoreMetaAdapter::ConditionalWrite(
    const ConditionalWriteRequest&) {
    return NotLinkedStatus();
}

Result<LeaseInfo> FStoreMetaAdapter::GrantLease(std::string_view,
                                                std::string_view,
                                                std::uint64_t,
                                                std::string_view) {
    return NotLinkedStatus();
}

Status FStoreMetaAdapter::RevokeLease(std::string_view, const LeaseGuard&) {
    return NotLinkedStatus();
}

FStoreChunkAdapter::FStoreChunkAdapter(FStoreConfig config) : config_(std::move(config)) {}
FStoreChunkAdapter::~FStoreChunkAdapter() = default;

std::uint64_t FStoreChunkAdapter::Capabilities() const noexcept {
    std::uint64_t caps = kCapFrozenFastRead | kCapHedgedRead | kCapRoundRobinRead;
    if (config_.enable_native_ec_tier && !config_.cold_ec_space.empty()) {
        caps |= kCapErasureCoded;
    }
    return caps;
}

Result<CreatedBlob> FStoreChunkAdapter::CreateBlob(SpaceTier,
                                                   std::string_view,
                                                   std::uint32_t,
                                                   std::string_view) {
    return NotLinkedStatus();
}

Result<std::vector<AllocatedChunk>> FStoreChunkAdapter::AllocateMoreChunks(
    std::uint64_t, std::uint32_t, std::string_view) {
    return NotLinkedStatus();
}

Result<std::optional<std::uint64_t>> FStoreChunkAdapter::LookupBlobByName(
    SpaceTier, std::string_view) {
    return NotLinkedStatus();
}

Result<std::vector<AllocatedChunk>> FStoreChunkAdapter::AllocateChunks(
    SpaceTier, std::string_view, std::uint32_t, std::string_view) {
    return NotLinkedStatus();
}

Status FStoreChunkAdapter::CreateChunk(const AllocatedChunk&) {
    return NotLinkedStatus();
}

Result<std::uint64_t> FStoreChunkAdapter::Append(std::string_view,
                                                 std::uint64_t,
                                                 const BufferHandle&,
                                                 std::uint32_t) {
    return NotLinkedStatus();
}

Result<std::uint64_t> FStoreChunkAdapter::SyncChunk(std::string_view,
                                                    std::optional<std::uint64_t>) {
    return NotLinkedStatus();
}

Result<std::uint64_t> FStoreChunkAdapter::FreezeChunk(std::string_view, std::uint64_t) {
    return NotLinkedStatus();
}

Result<ChunkReadResult> FStoreChunkAdapter::ReadChunk(std::string_view,
                                                      std::uint64_t,
                                                      std::size_t,
                                                      IBufferPool&) {
    return NotLinkedStatus();
}

Status FStoreChunkAdapter::DeleteBlob(std::uint64_t) {
    return NotLinkedStatus();
}

}  // namespace ffsys::backend
