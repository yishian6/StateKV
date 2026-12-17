/**
 * @file wal_storage.cpp
 * @brief 实现单 WAL 文件与代际快照的崩溃一致存储。
 */

#include "statekv/storage/wal_storage.h"

#include <cerrno>
#include <filesystem>
#include <fcntl.h>
#include <algorithm>
#include <limits>
#include <string_view>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>

#include "io.h"
#include "statekv/storage/manifest.h"
#include "statekv/storage/snapshot_store.h"
#include "wal.pb.h"

namespace statekv {
namespace {

using storage_detail::joinPath;

std::string walName(std::uint64_t generation) { return "wal." + std::to_string(generation); }
std::string snapshotName(std::uint64_t generation) {
    return "snapshot." + std::to_string(generation);
}

bool generationFile(std::string_view name) {
    if (name.substr(0, 4) == "wal.") {
        name.remove_prefix(4);
    } else if (name.substr(0, 9) == "snapshot.") {
        name.remove_prefix(9);
    } else {
        return false;
    }
    return !name.empty() && name.find_first_not_of("0123456789") == std::string_view::npos;
}

bool storageTemporary(std::string_view name) {
    if (name == "manifest.tmp" || name == "snapshot.receiving.tmp") {
        return true;
    }
    return name.size() > 4 && name.substr(name.size() - 4) == ".tmp" &&
           generationFile(name.substr(0, name.size() - 4));
}

Term lastLogTerm(SnapshotMeta base, const std::vector<proto::LogEntry>& entries) {
    return entries.empty() ? base.lastIncludedTerm : entries.back().term();
}

Status validateBatchAgainst(SnapshotMeta base, Index truncateFrom,
                            const std::vector<proto::LogEntry>& entries,
                            const std::vector<proto::LogEntry>& batch) {
    const Index last = entries.empty() ? base.lastIncludedIndex : entries.back().index();
    if (truncateFrom != 0) {
        if (truncateFrom <= base.lastIncludedIndex) {
            return Status::InvalidRequest;
        }
        if (truncateFrom > last && truncateFrom - last != 1) {
            return Status::InvalidRequest;
        }
    }

    Index expected = truncateFrom != 0 ? truncateFrom : last + 1;
    Term previous = 0;
    if (truncateFrom != 0) {
        if (truncateFrom - 1 == base.lastIncludedIndex) {
            previous = base.lastIncludedTerm;
        } else {
            previous = entries[truncateFrom - 1 - base.lastIncludedIndex - 1].term();
        }
    } else {
        previous = lastLogTerm(base, entries);
    }

    for (const auto& entry : batch) {
        if (entry.index() != expected || entry.term() == 0 || entry.term() < previous) {
            return Status::InvalidRequest;
        }
        expected = entry.index() + 1;
        previous = entry.term();
    }
    return Status::Ok;
}

void applyBatchToVector(Index truncateFrom,
                        const std::vector<proto::LogEntry>& batch,
                        std::vector<proto::LogEntry>* entries) {
    if (truncateFrom != 0) {
        entries->erase(std::remove_if(entries->begin(), entries->end(),
                                      [truncateFrom](const proto::LogEntry& entry) {
                                          return entry.index() >= truncateFrom;
                                      }),
                       entries->end());
    }
    entries->insert(entries->end(), batch.begin(), batch.end());
}

template <typename Message>
bool serialize(const Message& message, std::string* out) {
    return message.SerializeToString(out);
}

Status makeWalRecord(WalRecordType type, const google::protobuf::Message& message,
                     std::string* bytes) {
    std::string payload;
    if (!serialize(message, &payload)) {
        return Status::Corruption;
    }
    if (payload.size() > kMaxWalRecordBytes) {
        return Status::Corruption;
    }
    *bytes += encodeWalRecord(type, payload);
    return Status::Ok;
}

}  // namespace

WalStorage::WalStorage(OpenKey, std::string dataDir, UniqueFd dirFd)
    : dataDir_(std::move(dataDir)),
      dirFd_(std::move(dirFd)),
      snapshotReceiver_(path("snapshot.receiving.tmp")) {}

std::string WalStorage::path(const std::string& name) const { return joinPath(dataDir_, name); }

std::string WalStorage::walPath(std::uint64_t generation) const {
    return path(walName(generation));
}

std::string WalStorage::snapshotPath(std::uint64_t generation) const {
    return path(snapshotName(generation));
}

std::string WalStorage::manifestPath() const { return path("manifest"); }

StatusOr<std::unique_ptr<WalStorage>> WalStorage::open(std::string dataDir) {
    Status status = storage_detail::ensureDirectory(dataDir);
    if (status != Status::Ok) {
        return StatusOr<std::unique_ptr<WalStorage>>(status);
    }
    UniqueFd dirFd(::open(dataDir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    // 在清理临时文件或恢复 WAL 前独占目录。描述符关闭时由内核释放。
    if (!dirFd || ::flock(dirFd.get(), LOCK_EX | LOCK_NB) != 0) {
        return StatusOr<std::unique_ptr<WalStorage>>(Status::Unavailable);
    }
    auto storage = std::make_unique<WalStorage>(OpenKey{}, std::move(dataDir), std::move(dirFd));
    status = storage->loadOrInitialize();
    if (status != Status::Ok) {
        return StatusOr<std::unique_ptr<WalStorage>>(status);
    }
    return StatusOr<std::unique_ptr<WalStorage>>(std::move(storage));
}

Status WalStorage::loadOrInitialize() {
    struct stat info {};
    const bool published = ::lstat(manifestPath().c_str(), &info) == 0;
    if (!published && errno != ENOENT) {
        return Status::Unavailable;
    }
    if (published && !S_ISREG(info.st_mode)) {
        return Status::Corruption;
    }

    std::error_code error;
    bool removed = false;
    bool initialWal = false;
    for (std::filesystem::directory_iterator it(dataDir_, error), end;
         !error && it != end; it.increment(error)) {
        const std::string name = it->path().filename().string();
        if (storageTemporary(name)) {
            const Status status = storage_detail::removeFile(path(name));
            if (status != Status::Ok) {
                return status;
            }
            removed = true;
        } else if (!published && generationFile(name)) {
            if (name != "wal.0" || !std::filesystem::is_regular_file(it->symlink_status(error))) {
                return error ? Status::Unavailable : Status::Corruption;
            }
            initialWal = true;
        }
    }
    if (error) {
        return Status::Unavailable;
    }
    if (removed && storage_detail::syncDirectory(dirFd_.get()) != Status::Ok) {
        return Status::Unavailable;
    }
    if (!published) {
        const Status status = initializeEmpty(initialWal);
        if (status != Status::Ok) {
            return status;
        }
    }
    return loadCurrentGeneration();
}

Status WalStorage::initializeEmpty(bool initialWal) {
    std::string walBytes = encodeWalFileHeader(0);
    proto::WalHardState hardState;
    Status status = makeWalRecord(WalRecordType::HardState, hardState, &walBytes);
    if (status != Status::Ok) {
        return status;
    }
    if (initialWal) {
        // 首次发布可能在 wal.0 改名后中断。仅逐字节等于空代的文件可补发 manifest。
        std::string existing;
        status = storage_detail::readFile(walPath(0), walBytes.size(), &existing);
        if (status != Status::Ok) {
            return status;
        }
        if (existing != walBytes) {
            return Status::Corruption;
        }
    } else {
        const std::string walTmp = walPath(0) + ".tmp";
        status = storage_detail::writeFileSync(walTmp, walBytes);
        if (status != Status::Ok) {
            return status;
        }
        status = storage_detail::renamePath(walTmp, walPath(0));
        if (status != Status::Ok) {
            return status;
        }
    }
    status = storage_detail::syncDirectory(dirFd_.get());
    if (status != Status::Ok) {
        return status;
    }

    const std::string manifestTmp = manifestPath() + ".tmp";
    status = storage_detail::writeFileSync(manifestTmp, encodeManifest(Manifest{0}));
    if (status != Status::Ok) {
        return status;
    }
    status = storage_detail::renamePath(manifestTmp, manifestPath());
    if (status != Status::Ok) {
        return status;
    }
    return storage_detail::syncDirectory(dirFd_.get());
}

Status WalStorage::loadCurrentGeneration() {
    std::string manifestBytes;
    Status status = storage_detail::readFile(manifestPath(), kManifestBytes, &manifestBytes);
    if (status != Status::Ok) {
        return status == Status::NotFound ? Status::Corruption : status;
    }
    Manifest manifest;
    if (decodeManifest(manifestBytes, &manifest) != Status::Ok) {
        return Status::Corruption;
    }

    Snapshot snapshot;
    if (manifest.generation > 0) {
        std::string snapshotBytes;
        const std::size_t maxBytes = static_cast<std::size_t>(
            kMaxSnapshotFileBytes + kSnapshotHeaderBytes + kSnapshotTrailerBytes);
        status = storage_detail::readFile(snapshotPath(manifest.generation), maxBytes,
                                          &snapshotBytes);
        if (status != Status::Ok) {
            return status == Status::NotFound ? Status::Corruption : status;
        }
        SnapshotFile file;
        if (decodeSnapshotFile(snapshotBytes, &file) != Status::Ok ||
            file.generation != manifest.generation) {
            return Status::Corruption;
        }
        snapshot = std::move(file.snapshot);
    }

    HardState hardState;
    std::vector<proto::LogEntry> entries;
    status = readWal(manifest.generation, snapshot.meta, &hardState, &entries);
    if (status != Status::Ok) {
        return status;
    }
    const auto lastTerm = entries.empty() ? snapshot.meta.lastIncludedTerm
                                          : entries.back().term();
    if (hardState.currentTerm < lastTerm) {
        return Status::Corruption;
    }

    generation_ = manifest.generation;
    hardState_ = hardState;
    snapshot_ = std::move(snapshot);
    entries_ = std::move(entries);
    return openWalAppend(generation_);
}

Status WalStorage::readWal(std::uint64_t generation, SnapshotMeta expectedBase,
                           HardState* hardState, std::vector<proto::LogEntry>* entries) {
    UniqueFd fd(::open(walPath(generation).c_str(), O_RDWR | O_CLOEXEC));
    if (!fd) {
        return errno == ENOENT ? Status::Corruption : Status::Unavailable;
    }

    std::string fileHeader(kWALFileHeaderBytes, '\0');
    std::size_t got = 0;
    Status status = storage_detail::readExact(fd.get(), fileHeader.data(), fileHeader.size(), &got);
    if (status != Status::Ok || got != fileHeader.size()) {
        return status == Status::Ok ? Status::Corruption : status;
    }
    std::uint64_t headerGeneration = 0;
    if (decodeWalFileHeader(fileHeader, &headerGeneration) != Status::Ok ||
        headerGeneration != generation) {
        return Status::Corruption;
    }

    SnapshotMeta base{0, 0};
    Term previousHardTerm = 0;
    bool sawBase = false;
    bool sawRecord = false;
    std::uint64_t offset = kWALFileHeaderBytes;
    bool truncatedTail = false;

    while (true) {
        std::string recordHeader(kWALRecordHeaderBytes, '\0');
        status = storage_detail::readExact(fd.get(), recordHeader.data(), recordHeader.size(), &got);
        if (status != Status::Ok) {
            return status;
        }
        if (got == 0) {
            break;
        }
        if (got != recordHeader.size()) {
            truncatedTail = true;
            break;
        }

        WalRecordHeader header;
        if (decodeWalRecordHeader(recordHeader, &header) != Status::Ok) {
            return Status::Corruption;
        }
        std::string payload(header.payloadLength, '\0');
        status = storage_detail::readExact(fd.get(), payload.data(), payload.size(), &got);
        if (status != Status::Ok) {
            return status;
        }
        if (got != payload.size()) {
            truncatedTail = true;
            break;
        }
        if (verifyWalRecord(header, payload) != Status::Ok) {
            return Status::Corruption;
        }
        offset += kWALRecordHeaderBytes + payload.size();

        if (header.type == WalRecordType::SnapshotBase) {
            if (generation == 0 || sawRecord || sawBase) {
                return Status::Corruption;
            }
            proto::WalSnapshotBase message;
            if (!message.ParseFromString(payload) || message.last_included_index() == 0 ||
                message.last_included_term() == 0) {
                return Status::Corruption;
            }
            base = {message.last_included_index(), message.last_included_term()};
            sawBase = true;
        } else if (header.type == WalRecordType::HardState) {
            proto::WalHardState message;
            if (!message.ParseFromString(payload) ||
                message.current_term() < previousHardTerm) {
                return Status::Corruption;
            }
            previousHardTerm = message.current_term();
            hardState->currentTerm = message.current_term();
            hardState->votedFor = message.voted_for();
        } else if (header.type == WalRecordType::LogBatch) {
            proto::WalLogBatch message;
            if (!message.ParseFromString(payload)) {
                return Status::Corruption;
            }
            std::vector<proto::LogEntry> batch;
            batch.reserve(static_cast<std::size_t>(message.entries_size()));
            for (const auto& entry : message.entries()) {
                batch.push_back(entry);
            }
            if (validateBatchAgainst(base, message.truncate_from(), *entries, batch) !=
                Status::Ok) {
                return Status::Corruption;
            }
            applyBatchToVector(message.truncate_from(), batch, entries);
        } else {
            return Status::Corruption;
        }
        sawRecord = true;
    }

    if (truncatedTail) {
        if (::ftruncate(fd.get(), static_cast<off_t>(offset)) != 0) {
            return Status::Unavailable;
        }
        status = storage_detail::syncData(fd.get());
        if (status != Status::Ok) {
            return status;
        }
    }

    if (generation > 0) {
        if (!sawBase || base != expectedBase) {
            return Status::Corruption;
        }
    } else if (sawBase || base != SnapshotMeta{0, 0}) {
        return Status::Corruption;
    }

    const auto lastTerm = entries->empty() ? base.lastIncludedTerm : entries->back().term();
    if (hardState->currentTerm < lastTerm) {
        return Status::Corruption;
    }
    return Status::Ok;
}

Status WalStorage::openWalAppend(std::uint64_t generation) {
    UniqueFd fd(::open(walPath(generation).c_str(), O_RDWR | O_APPEND | O_CLOEXEC));
    if (!fd) {
        return errno == ENOENT ? Status::Corruption : Status::Unavailable;
    }
    walFd_ = std::move(fd);
    return Status::Ok;
}

Status WalStorage::appendRecord(WalRecordType type, std::string_view payload) {
    if (!walFd_) {
        return Status::Unavailable;
    }
    if (payload.size() > kMaxWalRecordBytes) {
        return Status::Corruption;
    }
    const std::string bytes = encodeWalRecord(type, payload);
    Status status = storage_detail::writeAll(walFd_.get(), bytes);
    if (status != Status::Ok) {
        return status;
    }
    return storage_detail::syncData(walFd_.get());
}

Status WalStorage::saveHardState(const HardState& hardState) {
    const Term lastTerm = lastLogTerm(snapshot_.meta, entries_);
    if (hardState.currentTerm < lastTerm || hardState.currentTerm < hardState_.currentTerm) {
        return Status::Corruption;
    }
    proto::WalHardState message;
    message.set_current_term(hardState.currentTerm);
    message.set_voted_for(hardState.votedFor);
    std::string payload;
    if (!message.SerializeToString(&payload)) {
        return Status::Corruption;
    }
    Status status = appendRecord(WalRecordType::HardState, payload);
    if (status != Status::Ok) {
        return status;
    }
    hardState_ = hardState;
    return Status::Ok;
}

Status WalStorage::validateBatch(Index truncateFrom,
                                 const std::vector<proto::LogEntry>& entries) const {
    return validateBatchAgainst(snapshot_.meta, truncateFrom, entries_, entries);
}

void WalStorage::applyBatchInMemory(Index truncateFrom,
                                    const std::vector<proto::LogEntry>& entries) {
    applyBatchToVector(truncateFrom, entries, &entries_);
}

Status WalStorage::appendBatch(Index truncateFrom,
                               const std::vector<proto::LogEntry>& entries) {
    if (entries.empty() && truncateFrom == 0) {
        return Status::Ok;
    }
    const Status validation = validateBatch(truncateFrom, entries);
    if (validation != Status::Ok) {
        return Status::InvalidRequest;
    }
    proto::WalLogBatch message;
    message.set_truncate_from(truncateFrom);
    for (const auto& entry : entries) {
        *message.add_entries() = entry;
    }
    std::string payload;
    if (!message.SerializeToString(&payload)) {
        return Status::Corruption;
    }
    Status status = appendRecord(WalRecordType::LogBatch, payload);
    if (status != Status::Ok) {
        return status;
    }
    applyBatchInMemory(truncateFrom, entries);
    return Status::Ok;
}

Status WalStorage::saveSnapshot(const Snapshot& snapshot,
                                const std::vector<proto::LogEntry>& retained) {
    return publishSnapshot(snapshot, retained);
}

Status WalStorage::publishSnapshot(const Snapshot& snapshot,
                                   const std::vector<proto::LogEntry>& retained) {
    if (snapshot.meta.lastIncludedIndex <= snapshot_.meta.lastIncludedIndex ||
        snapshot.meta.lastIncludedTerm == 0 ||
        snapshot.meta.lastIncludedIndex == 0 ||
        snapshot.data.size() > kMaxSnapshotFileBytes ||
        hardState_.currentTerm < snapshot.meta.lastIncludedTerm) {
        return Status::InvalidRequest;
    }
    const Index last = entries_.empty() ? snapshot_.meta.lastIncludedIndex
                                        : entries_.back().index();
    // 安装快照允许越过本地日志末尾；此时没有可保留的本地后缀。
    if (snapshot.meta.lastIncludedIndex > last && !retained.empty()) {
        return Status::InvalidRequest;
    }
    Index expected = snapshot.meta.lastIncludedIndex + 1;
    Term previous = snapshot.meta.lastIncludedTerm;
    for (const auto& entry : retained) {
        if (entry.index() != expected || entry.term() == 0 || entry.term() < previous) {
            return Status::InvalidRequest;
        }
        // 保留后缀必须来自当前内存日志，不能凭空写入未复制过的条目。
        if (entry.index() > last ||
            entries_[entry.index() - snapshot_.meta.lastIncludedIndex - 1].SerializeAsString() !=
                entry.SerializeAsString()) {
            return Status::InvalidRequest;
        }
        expected = entry.index() + 1;
        previous = entry.term();
    }

    const std::uint64_t oldGeneration = generation_;
    const std::uint64_t newGeneration = oldGeneration + 1;
    const std::string snapshotTmp = snapshotPath(newGeneration) + ".tmp";
    const std::string walTmp = walPath(newGeneration) + ".tmp";

    Status status = storage_detail::writeFileSync(
        snapshotTmp, encodeSnapshotFile(newGeneration, snapshot));
    if (status != Status::Ok) {
        return status;
    }
    notify(StorageFaultPoint::SnapshotTmpSynced);

    std::string walBytes = encodeWalFileHeader(newGeneration);
    proto::WalSnapshotBase snapshotBase;
    snapshotBase.set_last_included_index(snapshot.meta.lastIncludedIndex);
    snapshotBase.set_last_included_term(snapshot.meta.lastIncludedTerm);
    status = makeWalRecord(WalRecordType::SnapshotBase, snapshotBase, &walBytes);
    if (status != Status::Ok) {
        return status;
    }
    proto::WalHardState hardState;
    hardState.set_current_term(hardState_.currentTerm);
    hardState.set_voted_for(hardState_.votedFor);
    status = makeWalRecord(WalRecordType::HardState, hardState, &walBytes);
    if (status != Status::Ok) {
        return status;
    }
    if (!retained.empty()) {
        proto::WalLogBatch batch;
        batch.set_truncate_from(snapshot.meta.lastIncludedIndex + 1);
        for (const auto& entry : retained) {
            *batch.add_entries() = entry;
        }
        status = makeWalRecord(WalRecordType::LogBatch, batch, &walBytes);
        if (status != Status::Ok) {
            return status;
        }
    }
    status = storage_detail::writeFileSync(walTmp, walBytes);
    if (status != Status::Ok) {
        return status;
    }
    notify(StorageFaultPoint::WalTmpSynced);

    status = storage_detail::renamePath(snapshotTmp, snapshotPath(newGeneration));
    if (status != Status::Ok) {
        return status;
    }
    notify(StorageFaultPoint::SnapshotRenamed);
    status = storage_detail::renamePath(walTmp, walPath(newGeneration));
    if (status != Status::Ok) {
        return status;
    }
    notify(StorageFaultPoint::WalRenamed);
    status = storage_detail::syncDirectory(dirFd_.get());
    if (status != Status::Ok) {
        return status;
    }
    notify(StorageFaultPoint::FilesDirSynced);

    UniqueFd newWal(::open(walPath(newGeneration).c_str(), O_RDWR | O_APPEND | O_CLOEXEC));
    if (!newWal) {
        return Status::Unavailable;
    }

    const std::string manifestTmp = manifestPath() + ".tmp";
    status = storage_detail::writeFileSync(manifestTmp, encodeManifest(Manifest{newGeneration}));
    if (status != Status::Ok) {
        return status;
    }
    notify(StorageFaultPoint::ManifestTmpSynced);
    status = storage_detail::renamePath(manifestTmp, manifestPath());
    if (status != Status::Ok) {
        return status;
    }
    notify(StorageFaultPoint::ManifestRenamed);
    status = storage_detail::syncDirectory(dirFd_.get());
    if (status != Status::Ok) {
        return status;
    }
    notify(StorageFaultPoint::ManifestDirSynced);

    // manifest 已经指向新代，从这里开始切换内存状态。
    walFd_ = std::move(newWal);
    generation_ = newGeneration;
    snapshot_ = snapshot;
    entries_ = retained;

    if (oldGeneration > 0) {
        status = storage_detail::removeFile(snapshotPath(oldGeneration));
        if (status != Status::Ok) {
            return status;
        }
    }
    status = storage_detail::removeFile(walPath(oldGeneration));
    if (status != Status::Ok) {
        return status;
    }
    status = storage_detail::syncDirectory(dirFd_.get());
    if (status != Status::Ok) {
        return status;
    }
    notify(StorageFaultPoint::OldFilesRemoved);
    return Status::Ok;
}

void WalStorage::notify(StorageFaultPoint point) {
    if (faultHook_) {
        faultHook_(point);
    }
}

Status WalStorage::stageSnapshotChunk(const proto::InstallSnapshotRequest& request,
                                      SnapshotStageResult* result) {
    return snapshotReceiver_.feed(request, result);
}

StatusOr<RecoveryState> WalStorage::recover() {
    RecoveryState state;
    state.hardState = hardState_;
    state.snapshot = snapshot_;
    state.entries = entries_;
    return StatusOr<RecoveryState>(std::move(state));
}

void WalStorage::setFaultHookForTesting(std::function<void(StorageFaultPoint)> hook) {
    faultHook_ = std::move(hook);
}

}  // namespace statekv
