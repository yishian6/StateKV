/**
 * @file state_machine.cpp
 * @brief 实现 V4 状态机：确定性 apply、写去重与同批持久化。
 */

#include "../common/write_trace.h"
#include "statekv/kv/state_machine.h"

#include <array>
#include <chrono>
#include <cstring>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include <rocksdb/db.h>
#include <rocksdb/iterator.h>
#include <rocksdb/options.h>
#include <rocksdb/utilities/checkpoint.h>
#include <rocksdb/write_batch.h>
#include <rocksdb/utilities/write_batch_with_index.h>

#include <openssl/evp.h>

#include "command.pb.h"

namespace statekv {
namespace {

// 版本 3 将节点身份和已应用日志前缀摘要与业务结果原子持久化。
constexpr std::uint8_t kRecordVersion = 3;
constexpr std::size_t kDigestBytes = 32;
using Digest = std::array<unsigned char, kDigestBytes>;
constexpr char kMetaPrefix = '\x00';
constexpr char kDataPrefix = '\x01';
constexpr char kDedupPrefix = '\x02';

// 内部记录的字段顺序在解码时逐个校验，版本变化必须同步修改记录版本。
void AppendUint32(std::string& out, std::uint32_t value) {
    for (int byte = 0; byte < 4; ++byte) {
        out.push_back(static_cast<char>(value & 0xffU));
        value >>= 8;
    }
}

void AppendUint64(std::string& out, std::uint64_t value) {
    for (int byte = 0; byte < 8; ++byte) {
        out.push_back(static_cast<char>(value & 0xffU));
        value >>= 8;
    }
}

bool ReadUint32(std::string_view bytes, std::size_t& offset, std::uint32_t& value) {
    if (offset > bytes.size() || bytes.size() - offset < 4) {
        return false;
    }
    value = 0;
    for (int byte = 0; byte < 4; ++byte) {
        const auto current = static_cast<unsigned char>(bytes[offset + byte]);
        value |= static_cast<std::uint32_t>(current) << (8 * byte);
    }
    offset += 4;
    return true;
}

bool ReadUint64(std::string_view bytes, std::size_t& offset, std::uint64_t& value) {
    if (offset > bytes.size() || bytes.size() - offset < 8) {
        return false;
    }
    value = 0;
    for (int byte = 0; byte < 8; ++byte) {
        const auto current = static_cast<unsigned char>(bytes[offset + byte]);
        value |= static_cast<std::uint64_t>(current) << (8 * byte);
    }
    offset += 8;
    return true;
}

bool AppendBytes(std::string& out, std::string_view bytes) {
    if (bytes.size() > std::numeric_limits<std::uint32_t>::max()) {
        return false;
    }
    AppendUint32(out, static_cast<std::uint32_t>(bytes.size()));
    out.append(bytes);
    return true;
}

std::string MetaKey() { return std::string(1, kMetaPrefix); }

std::string DataKey(std::string_view key) {
    std::string result(1, kDataPrefix);
    result.append(key);
    return result;
}

std::string DedupKey(std::string_view client_id) {
    std::string result(1, kDedupPrefix);
    result.append(client_id);
    return result;
}

struct ClientRecord {
    std::uint64_t last_request_id = 0;
    Digest digest{};
    ApplyResult result;
};

Status storageFailure(const rocksdb::Status& status) {
    return status.IsCorruption() ? Status::Corruption : Status::Unavailable;
}

std::string EncodeMeta(Index applied_index, std::uint64_t client_count,
                       const Digest& prefix, const std::string& identity) {
    std::string out;
    out.push_back(static_cast<char>(kRecordVersion));
    AppendUint64(out, applied_index);
    AppendUint64(out, client_count);
    out.append(reinterpret_cast<const char*>(prefix.data()), prefix.size());
    out.append(identity);
    return out;
}

bool DecodeMeta(std::string_view bytes, Index& applied_index, std::uint64_t& client_count,
                Digest& prefix, const std::string& identity) {
    if (bytes.size() != 17 + prefix.size() + identity.size() ||
        static_cast<unsigned char>(bytes[0]) != kRecordVersion) return false;
    std::size_t offset = 1;
    if (!ReadUint64(bytes, offset, applied_index) ||
        !ReadUint64(bytes, offset, client_count)) return false;
    std::memcpy(prefix.data(), bytes.data() + offset, prefix.size());
    return applied_index != 0 && bytes.substr(offset + prefix.size()) == identity;
}

std::string EncodeValue(const ValueEntry& entry) {
    std::string out;
    out.push_back(static_cast<char>(kRecordVersion));
    AppendUint64(out, entry.revision);
    out.append(entry.value);
    return out;
}

bool DecodeValue(std::string_view bytes, ValueEntry& entry) {
    if (bytes.size() < 9 || bytes.size() - 9 > kMaxValueBytes ||
        static_cast<unsigned char>(bytes[0]) != kRecordVersion) {
        return false;
    }
    std::size_t offset = 1;
    if (!ReadUint64(bytes, offset, entry.revision) || entry.revision == 0) {
        return false;
    }
    entry.value.assign(bytes.data() + offset, bytes.size() - offset);
    return true;
}

bool EncodeClientRecord(const ClientRecord& record, std::string& out) {
    out.push_back(static_cast<char>(kRecordVersion));
    AppendUint64(out, record.last_request_id);
    out.append(reinterpret_cast<const char*>(record.digest.data()), record.digest.size());
    out.push_back(static_cast<char>(record.result.status));
    AppendUint64(out, record.result.revision);
    return AppendBytes(out, record.result.value);
}

bool DecodeClientRecord(std::string_view bytes, ClientRecord& record) {
    if (bytes.size() < 1 + 8 + record.digest.size() + 1 + 8 + 4 ||
        static_cast<unsigned char>(bytes[0]) != kRecordVersion) {
        return false;
    }
    std::size_t offset = 1;
    if (!ReadUint64(bytes, offset, record.last_request_id) || record.last_request_id == 0) {
        return false;
    }
    bytes.copy(reinterpret_cast<char*>(record.digest.data()), record.digest.size(), offset);
    offset += record.digest.size();
    const auto status = static_cast<unsigned char>(bytes[offset]);
    ++offset;
    // 仅执行过的写请求可以产生可重放的结果，内部错误不能进入去重表。
    if (status != static_cast<unsigned char>(Status::Ok) &&
        status != static_cast<unsigned char>(Status::NotFound) &&
        status != static_cast<unsigned char>(Status::Conflict)) {
        return false;
    }
    record.result.status = static_cast<Status>(status);
    if (!ReadUint64(bytes, offset, record.result.revision)) {
        return false;
    }
    std::uint32_t value_size = 0;
    if (!ReadUint32(bytes, offset, value_size) || value_size > kMaxValueBytes ||
        bytes.size() - offset != value_size) {
        return false;
    }
    record.result.value.assign(bytes.data() + offset, value_size);
    return true;
}

bool CommandDigest(const statekv::v4::Command& command, Digest& digest) {
    std::string canonical;
    canonical.reserve(36 + command.key().size() + command.value().size() + command.client_id().size());
    AppendUint32(canonical, command.format_version());
    AppendUint32(canonical, static_cast<std::uint32_t>(command.op()));
    if (!AppendBytes(canonical, command.key()) || !AppendBytes(canonical, command.value()) ||
        !AppendBytes(canonical, command.client_id())) {
        return false;
    }
    AppendUint64(canonical, command.request_id());
    AppendUint64(canonical, command.expected_revision());
    unsigned int digest_size = 0;
    return EVP_Digest(canonical.data(), canonical.size(), digest.data(), &digest_size,
                      EVP_sha256(), nullptr) == 1 &&
           digest_size == digest.size();
}

struct ReadView {
    rocksdb::DB& db;
    rocksdb::WriteBatchWithIndex* pending;
};

Status ReadRaw(ReadView view, const std::string& key, std::string& bytes, bool& found) {
    const auto status = view.pending
        ? view.pending->GetFromBatchAndDB(&view.db, rocksdb::ReadOptions(), key, &bytes)
        : view.db.Get(rocksdb::ReadOptions(), key, &bytes);
    if (status.IsNotFound()) {
        found = false;
        return Status::Ok;
    }
    if (!status.ok()) {
        return Status::Unavailable;
    }
    found = true;
    return Status::Ok;
}

Status ReadValue(ReadView db, std::string_view key, ValueEntry& entry, bool& found) {
    std::string bytes;
    const auto status = ReadRaw(db, DataKey(key), bytes, found);
    if (status != Status::Ok || !found) {
        return status;
    }
    return DecodeValue(bytes, entry) ? Status::Ok : Status::Corruption;
}

StatusOr<std::vector<ApplyResult>> ReadValues(rocksdb::DB& db,
        const std::vector<std::string_view>& keys, Index boundary) {
    using Result = StatusOr<std::vector<ApplyResult>>;
    std::vector<std::string> encoded;
    encoded.reserve(keys.size());
    for (const auto key : keys) encoded.push_back(DataKey(key));
    std::vector<rocksdb::Slice> slices;
    slices.reserve(keys.size());
    for (const auto& key : encoded) slices.emplace_back(key);

    std::vector<rocksdb::PinnableSlice> values(keys.size());
    std::vector<rocksdb::Status> statuses(keys.size());
    db.MultiGet({}, db.DefaultColumnFamily(), keys.size(), slices.data(), values.data(), statuses.data());
    std::vector<ApplyResult> results;
    results.reserve(keys.size());
    for (std::size_t i = 0; i < keys.size(); ++i) {
        if (statuses[i].IsNotFound()) {
            results.push_back({Status::NotFound, {}, 0, 0});
            continue;
        }
        if (!statuses[i].ok()) return Result(storageFailure(statuses[i]));
        ValueEntry entry;
        if (!DecodeValue({values[i].data(), values[i].size()}, entry) || entry.revision > boundary) {
            return Result(Status::Corruption);
        }
        results.push_back({Status::Ok, std::move(entry.value), entry.revision, 0});
    }
    return Result(std::move(results));
}

Status ReadClientRecord(ReadView db, std::string_view client_id, ClientRecord& record,
                        bool& found) {
    std::string bytes;
    const auto status = ReadRaw(db, DedupKey(client_id), bytes, found);
    if (status != Status::Ok || !found) {
        return status;
    }
    return DecodeClientRecord(bytes, record) ? Status::Ok : Status::Corruption;
}

Status ExecuteWrite(const statekv::v4::Command& command, Index index, ReadView db,
                    rocksdb::WriteBatchBase& batch, ApplyResult& result) {
    ValueEntry existing;
    bool found = false;
    const auto status = ReadValue(db, command.key(), existing, found);
    if (status != Status::Ok) {
        return status;
    }

    switch (command.op()) {
        case statekv::v4::Command::OP_PUT:
            result.status = Status::Ok;
            result.revision = index;
            if (!batch.Put(DataKey(command.key()), EncodeValue({command.value(), index})).ok()) {
                return Status::Unavailable;
            }
            return Status::Ok;
        case statekv::v4::Command::OP_DELETE:
            if (!found) {
                result.status = Status::NotFound;
                return Status::Ok;
            }
            result.status = Status::Ok;
            result.revision = index;
            if (!batch.Delete(DataKey(command.key())).ok()) {
                return Status::Unavailable;
            }
            return Status::Ok;
        case statekv::v4::Command::OP_CAS: {
            // step.1 仅在 apply 阶段用当前版本判断 CAS，0 表示仅当键不存在时创建。
            const bool matched =
                command.expected_revision() == 0
                    ? !found
                    : found && existing.revision == command.expected_revision();
            if (matched) {
                result.status = Status::Ok;
                result.revision = index;
                if (!batch.Put(DataKey(command.key()), EncodeValue({command.value(), index})).ok()) {
                    return Status::Unavailable;
                }
            } else {
                result.status = Status::Conflict;
                // 返回当前业务版本，供客户端重新读取后再决定是否发起新请求。
                result.revision = found ? existing.revision : 0;
            }
            return Status::Ok;
        }
        default:
            return Status::Corruption;
    }
}

}  // namespace

KVStateMachine::KVStateMachine(std::unique_ptr<rocksdb::DB> db, Options options)
    : db_(std::move(db)),
      max_clients_(options.max_clients),
      before_batch_write_(std::move(options.before_batch_write)),
      batch_byte_limit_(options.batch_byte_limit) {}

KVStateMachine::~KVStateMachine() = default;

bool KVStateMachine::extendPrefix(Prefix& prefix, Index index, Term term,
                                  bool configuration, std::string_view payload) {
    if (payload.size() > std::numeric_limits<std::uint32_t>::max()) return false;
    // 固定头依次为前缀、索引、任期、配置标记和长度。避免逐字段扩容。
    std::string encoded;
    encoded.reserve(prefix.size() + 8 + 8 + 1 + 4 + payload.size());
    encoded.append(reinterpret_cast<const char*>(prefix.data()), prefix.size());
    AppendUint64(encoded, index);
    AppendUint64(encoded, term);
    encoded.push_back(configuration ? 1 : 0);
    if (!AppendBytes(encoded, payload)) return false;
    unsigned int size = 0;
    return EVP_Digest(encoded.data(), encoded.size(), prefix.data(), &size,
                      EVP_sha256(), nullptr) == 1 && size == prefix.size();
}

StatusOr<std::unique_ptr<KVStateMachine>> KVStateMachine::open(Options options) {
    if (options.db_path.empty() || options.cluster_id.empty() != (options.node_id == 0)) {
        return StatusOr<std::unique_ptr<KVStateMachine>>(Status::InvalidRequest);
    }

    rocksdb::Options db_options;
    db_options.create_if_missing = !options.require_existing;
    db_options.error_if_exists = !options.cluster_id.empty() && !options.require_existing;
    std::unique_ptr<rocksdb::DB> db;
    const auto open_status = rocksdb::DB::Open(db_options, options.db_path, &db);
    if (!open_status.ok()) {
        return StatusOr<std::unique_ptr<KVStateMachine>>(Status::Unavailable);
    }

    Index applied_index = 0;
    std::uint64_t client_count = 0;
    Digest prefix{};
    std::string identity;
    AppendUint32(identity, options.node_id);
    identity.append(options.cluster_id);
    std::string meta_bytes;
    const auto meta_status = db->Get(rocksdb::ReadOptions(), MetaKey(), &meta_bytes);
    if (meta_status.ok()) {
        if (!DecodeMeta(meta_bytes, applied_index, client_count, prefix, identity)) {
            return StatusOr<std::unique_ptr<KVStateMachine>>(Status::Corruption);
        }
    } else if (meta_status.IsNotFound()) {
        if (options.require_existing) {
            return StatusOr<std::unique_ptr<KVStateMachine>>(Status::Corruption);
        }
        // 空库才允许首次初始化；存在任何业务/去重数据但缺少元数据，不能静默重建。
        std::unique_ptr<rocksdb::Iterator> iterator(db->NewIterator(rocksdb::ReadOptions()));
        iterator->SeekToFirst();
        if (iterator->Valid()) {
            return StatusOr<std::unique_ptr<KVStateMachine>>(Status::Corruption);
        }
        if (!iterator->status().ok()) {
            return StatusOr<std::unique_ptr<KVStateMachine>>(Status::Unavailable);
        }
    } else {
        return StatusOr<std::unique_ptr<KVStateMachine>>(Status::Unavailable);
    }

    auto machine =
        std::unique_ptr<KVStateMachine>(new KVStateMachine(std::move(db), std::move(options)));
    machine->identity_ = std::move(identity);
    machine->prefix_ = prefix;
    machine->applied_index_ = applied_index;
    machine->client_count_ = client_count;
    return StatusOr<std::unique_ptr<KVStateMachine>>(std::move(machine));
}

Status KVStateMachine::createCheckpoint(Index expected, const std::string& path,
                                        std::int64_t* verification_us) {
    auto captured = captureCheckpoint(expected, path);
    if (captured.status() != Status::Ok) return captured.status();
    const auto start = std::chrono::steady_clock::now();
    const auto status = verifyCheckpoint(path, expected, prefix_);
    if (verification_us) {
        *verification_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - start).count();
    }
    return status;
}

StatusOr<KVStateMachine::CheckpointView> KVStateMachine::captureCheckpoint(
        Index expected, const std::string& path) {
    using Result = StatusOr<CheckpointView>;
    if (expected == 0 || path.empty() || path.front() != '/' ||
        path.find('\0') != std::string::npos) {
        return Result(Status::InvalidRequest);
    }
    if (expected != applied_index_) return Result(Status::Conflict);

    rocksdb::Checkpoint* raw = nullptr;
    const auto created = rocksdb::Checkpoint::Create(db_.get(), &raw);
    std::unique_ptr<rocksdb::Checkpoint> checkpoint(raw);
    if (!created.ok()) return Result(storageFailure(created));
    const auto saved = checkpoint->CreateCheckpoint(path);
    if (!saved.ok()) return Result(storageFailure(saved));

    return Result(CheckpointView{expected, prefix_, identity_, client_count_});
}

static Status verifyCopy(const std::string& path, Index expected,
                         const KVStateMachine::Prefix& prefix, const std::string& identity,
                         std::uint64_t limit, bool exact) {
    // 只读复核，避免正常打开流程在副本缺失时初始化空库。
    std::unique_ptr<rocksdb::DB> copy;
    const auto opened = rocksdb::DB::OpenForReadOnly(rocksdb::Options(), path, &copy);
    if (!opened.ok()) return storageFailure(opened);
    const auto verified = copy->VerifyChecksum(rocksdb::ReadOptions());
    if (!verified.ok()) return storageFailure(verified);
    std::string meta;
    const auto read = copy->Get(rocksdb::ReadOptions(), MetaKey(), &meta);
    if (read.IsNotFound()) return Status::Corruption;
    if (!read.ok()) return storageFailure(read);
    Index index = 0;
    std::uint64_t clients = 0;
    KVStateMachine::Prefix stored{};
    if (!DecodeMeta(meta, index, clients, stored, identity) || index != expected ||
        stored != prefix || clients > limit ||
        (exact && clients != limit)) {
        return Status::Corruption;
    }
    return Status::Ok;
}

Status KVStateMachine::CheckpointView::verify(
        const std::string& path, Index expected, const Prefix& digest) const {
    if (expected > index || (expected == index && digest != prefix)) return Status::Corruption;
    return verifyCopy(path, expected, digest, identity, clients, expected == index);
}

Status KVStateMachine::verifyCheckpoint(const std::string& path, Index expected,
                                        const Prefix& prefix) const {
    return verifyCopy(path, expected, prefix, identity_, client_count_, expected == applied_index_);
}

Status KVStateMachine::verifyIncomingCheckpoint(const Options& source, Index expected,
                                               const Prefix& prefix) {
    if (!source.node_id || source.cluster_id.empty() || source.db_path.empty() || !expected)
        return Status::InvalidRequest;
    std::string identity;
    AppendUint32(identity, source.node_id);
    identity.append(source.cluster_id);
    return verifyCopy(source.db_path, expected, prefix, identity, source.max_clients, false);
}

Status KVStateMachine::rebindIncoming(Options source, NodeId receiver, Index expected,
                                      const Prefix& prefix, const std::string& checkpoint) {
    if (!receiver || receiver == source.node_id) return Status::InvalidRequest;
    auto status = verifyIncomingCheckpoint(source, expected, prefix);
    if (status != Status::Ok) return status;
    source.require_existing = true;
    auto opened = open(source);
    if (opened.status() != Status::Ok) return opened.status();
    auto& copy = *opened.value();
    if (copy.applied_index_ != expected || copy.prefix_ != prefix) return Status::Corruption;
    std::string identity;
    AppendUint32(identity, receiver);
    identity.append(source.cluster_id);
    rocksdb::WriteOptions sync;
    sync.sync = true;
    if (!copy.db_->Put(sync, MetaKey(),
                       EncodeMeta(expected, copy.client_count_, prefix, identity)).ok())
        return Status::Unavailable;
    copy.identity_ = std::move(identity);
    return copy.createCheckpoint(expected, checkpoint);
}

Status KVStateMachine::activateCheckpoint(Options options, Index expected, const Prefix& prefix) {
    if (expected <= applied_index_) return Status::StaleRequest;
    options.require_existing = true;
    options.max_clients = max_clients_;
    auto opened = open(std::move(options));
    if (opened.status() != Status::Ok) return opened.status();
    auto& copy = *opened.value();
    if (copy.identity_ != identity_ || copy.applied_index_ != expected ||
        copy.prefix_ != prefix || copy.client_count_ < client_count_ ||
        copy.client_count_ > max_clients_) return Status::Corruption;
    db_.swap(copy.db_);
    applied_index_ = expected;
    prefix_ = prefix;
    client_count_ = copy.client_count_;
    return Status::Ok;
}

StatusOr<KVStateMachine::AppliedRead> KVStateMachine::readApplied(
        Index minimum_index, const std::vector<std::string_view>& keys) const {
    using Result = StatusOr<AppliedRead>;
    if (!minimum_index || keys.empty() || keys.size() > kMaxReadBatch) {
        return Result(Status::InvalidRequest);
    }
    for (const auto key : keys) {
        if (key.empty() || key.size() > kMaxKeyBytes) return Result(Status::InvalidRequest);
    }
    const auto boundary = applied_index_;
    if (boundary < minimum_index) return Result(Status::Busy);

    // 所有者串行调用，MultiGet 期间不会换库或推进边界。
    auto results = ReadValues(*db_, keys, boundary);
    if (results.status() != Status::Ok) return Result(results.status());
    return Result(AppliedRead{boundary, std::move(results).value()});
}

namespace {
StatusOr<ApplyResult> StageCommand(ReadView view, rocksdb::WriteBatchBase& batch,
                                   Index index, const std::string& bytes,
                                   std::uint64_t& clients, std::size_t max_clients) {
    statekv::v4::Command command;
    if (!command.ParseFromString(bytes) || command.format_version() != kCommandFormatVersion ||
        command.key().size() > kMaxKeyBytes || command.value().size() > kMaxValueBytes ||
        command.client_id().size() > kMaxClientIdBytes) {
        return StatusOr<ApplyResult>(Status::Corruption);
    }

    switch (command.op()) {
        case statekv::v4::Command::OP_GET:
            if (command.key().empty()) {
                return StatusOr<ApplyResult>(Status::Corruption);
            }
            break;
        case statekv::v4::Command::OP_NOOP:
            break;
        case statekv::v4::Command::OP_PUT:
        case statekv::v4::Command::OP_DELETE:
        case statekv::v4::Command::OP_CAS:
            if (command.key().empty() || command.client_id().empty() ||
                command.request_id() == 0) {
                return StatusOr<ApplyResult>(Status::Corruption);
            }
            break;
        default:
            return StatusOr<ApplyResult>(Status::Corruption);
    }

    ApplyResult result;

    if (command.op() == statekv::v4::Command::OP_GET) {
        ValueEntry entry;
        bool found = false;
        const auto status = ReadValue(view, command.key(), entry, found);
        if (status != Status::Ok) {
            return StatusOr<ApplyResult>(status);
        }
        if (found) {
            result.status = Status::Ok;
            result.value = std::move(entry.value);
            result.revision = entry.revision;
        } else {
            result.status = Status::NotFound;
        }
    } else if (command.op() == statekv::v4::Command::OP_NOOP) {
        result.status = Status::Ok;
    } else {
        // step.1 只有外部写检查 client 序号与摘要；Get/Noop 不进入去重表。
        Digest digest{};
        if (!CommandDigest(command, digest)) {
            return StatusOr<ApplyResult>(Status::Unavailable);
        }
        ClientRecord record;
        bool registered = false;
        const auto status = ReadClientRecord(view, command.client_id(), record, registered);
        if (status != Status::Ok) {
            return StatusOr<ApplyResult>(status);
        }

        bool execute = false;
        bool register_client = false;
        if (registered) {
            if (command.request_id() == record.last_request_id) {
                if (digest == record.digest) {
                    result = record.result;
                } else {
                    result = ApplyResult{Status::InvalidRequest, {}, 0};
                }
            } else if (command.request_id() < record.last_request_id) {
                result = ApplyResult{Status::StaleRequest, {}, 0};
            } else if (command.request_id() == record.last_request_id + 1) {
                execute = true;
            } else {
                result = ApplyResult{Status::InvalidRequest, {}, 0};
            }
        } else if (command.request_id() != 1) {
            result = ApplyResult{Status::InvalidRequest, {}, 0};
        } else if (clients >= max_clients) {
            result = ApplyResult{Status::Busy, {}, 0};
        } else {
            execute = true;
            register_client = true;
        }

        if (execute) {
            // step.2 业务变更、去重记录和进度在同一个 WriteBatch 中同步提交。
            const auto execute_status =
                ExecuteWrite(command, index, view, batch, result);
            if (execute_status != Status::Ok) {
                return StatusOr<ApplyResult>(execute_status);
            }
            record.last_request_id = command.request_id();
            record.digest = digest;
            record.result = result;
            std::string encoded;
            if (!EncodeClientRecord(record, encoded) ||
                !batch.Put(DedupKey(command.client_id()), encoded).ok()) {
                return StatusOr<ApplyResult>(Status::Unavailable);
            }
            if (register_client) {
                ++clients;
            }
        }
    }

    return StatusOr<ApplyResult>(std::move(result));
}
}  // namespace

StatusOr<ApplyResult> KVStateMachine::apply(Index index, const std::string& bytes, Term term) {
    if (index == 0 || index != applied_index_ + 1) {
        return StatusOr<ApplyResult>(Status::Corruption);
    }

    rocksdb::WriteBatch batch;
    batch.SetMaxBytes(batch_byte_limit_);
    auto clients = client_count_;
    auto result = StageCommand({*db_, nullptr}, batch, index, bytes, clients, max_clients_);
    if (result.status() != Status::Ok) return result;
    auto prefix = prefix_;
    if (!extendPrefix(prefix, index, term, false, bytes)) {
        return StatusOr<ApplyResult>(Status::Unavailable);
    }
    const auto status = persist(batch, index, prefix, clients);
    if (status != Status::Ok) return StatusOr<ApplyResult>(status);
    return result;
}

StatusOr<std::vector<ApplyResult>> KVStateMachine::applyBatch(
    const std::vector<Committed>& entries) {
    using Results = StatusOr<std::vector<ApplyResult>>;
    if (entries.empty() || entries.size() > kMaxApplyBatch) return Results(Status::InvalidRequest);
    rocksdb::WriteBatchWithIndex batch(rocksdb::BytewiseComparator(), 0, true);
    batch.SetMaxBytes(batch_byte_limit_);
    auto clients = client_count_;
    auto prefix = prefix_;
    auto last = applied_index_;
    std::vector<ApplyResult> results;
    results.reserve(entries.size());
    for (const auto& entry : entries) {
        if (!entry.index || entry.index != last + 1) return Results(Status::Corruption);
        auto result = StageCommand({*db_, &batch}, batch, entry.index, entry.bytes,
                                   clients, max_clients_);
        if (result.status() != Status::Ok) return Results(result.status());
        if (!extendPrefix(prefix, entry.index, entry.term, false, entry.bytes)) {
            return Results(Status::Unavailable);
        }
        results.push_back(std::move(result).value());
        last = entry.index;
    }
    const auto status = persist(*batch.GetWriteBatch(), last, prefix, clients);
    if (status != Status::Ok) return Results(status);
    return Results(std::move(results));
}

Status KVStateMachine::persist(rocksdb::WriteBatch& batch, Index index, const Prefix& prefix,
                               std::uint64_t clients) {
    // 即使最后一条是重复、冲突或只读，也要持久化完整前缀和最终进度。
    if (!batch.Put(MetaKey(), EncodeMeta(index, clients, prefix, identity_)).ok()) {
        return Status::Unavailable;
    }
    if (before_batch_write_) {
        const auto injected = before_batch_write_();
        if (injected != Status::Ok) {
            return injected;
        }
    }

    rocksdb::WriteOptions write_options;
    write_options.sync = true;
    trace::mark('K', index);
    const auto write_status = db_->Write(write_options, &batch);
    trace::mark('V', index);
    if (!write_status.ok()) {
        return Status::Unavailable;
    }

    prefix_ = prefix;
    applied_index_ = index;
    client_count_ = clients;
    return Status::Ok;
}

Status KVStateMachine::advanceAppliedIndex(Index index, Term term, std::string_view config) {
    if (index == 0 || index != applied_index_ + 1) {
        return Status::Corruption;
    }

    rocksdb::WriteBatch batch;
    batch.SetMaxBytes(batch_byte_limit_);
    auto next_prefix = prefix_;
    if (!extendPrefix(next_prefix, index, term, true, config) ||
        !batch.Put(MetaKey(), EncodeMeta(index, client_count_, next_prefix, identity_)).ok()) {
        return Status::Unavailable;
    }

    if (before_batch_write_) {
        const auto injected = before_batch_write_();
        if (injected != Status::Ok) {
            return injected;
        }
    }

    rocksdb::WriteOptions write_options;
    write_options.sync = true;
    if (!db_->Write(write_options, &batch).ok()) {
        return Status::Unavailable;
    }
    prefix_ = next_prefix;
    applied_index_ = index;
    return Status::Ok;
}

}  // namespace statekv
