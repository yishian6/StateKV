/**
 * @file kv_state_machine.cpp
 * @brief 实现确定性 KV 操作、客户端去重和快照恢复。
 */

#include "statekv/kv/kv_state_machine.h"

#include <utility>

#include "statekv/common/crc32.h"

namespace statekv {
namespace {

// 固定容量参与命令裁决，确保同一日志在各副本上产生相同结果。
constexpr std::size_t maxKeyBytes = 256;
constexpr std::size_t maxClientIdBytes = 256;
constexpr std::size_t maxValueBytes = 64 * 1024;
constexpr std::size_t maxEntries = 65536;
constexpr std::size_t maxEntryBytes = 64 * 1024 * 1024;
constexpr std::size_t maxClients = 1024;
// 快照包含 KV 内容以及单独计入预算的请求和响应缓存。
constexpr std::size_t maxSnapshotBytes = 256 * 1024 * 1024;
constexpr std::uint32_t snapshotVersion = 1;

proto::KvResponse response(proto::KvStatus status, Index revision = 0) {
    proto::KvResponse result;
    result.set_status(status);
    result.set_revision(revision);
    return result;
}

bool validKey(const std::string& key) {
    return !key.empty() && key.size() <= maxKeyBytes;
}

}  // namespace

bool KVStateMachine::validRequest(const proto::KvRequest& request) {
    // P0 还没有 TTL 应用语义。拒绝非零 TTL，避免请求被当作永久写入。
    if (request.client_id().empty() || request.client_id().size() > maxClientIdBytes ||
        request.request_id() == 0 || !validKey(request.key()) ||
        request.value().size() > maxValueBytes || request.ttl_ms() != 0) {
        return false;
    }

    // 排除对当前操作无意义的字段，避免它们影响同 ID 重试的比较。
    switch (request.op()) {
        case proto::KV_OP_GET:
        case proto::KV_OP_DELETE:
            return request.value().empty() && request.expected_revision() == 0;
        case proto::KV_OP_PUT:
            return request.expected_revision() == 0;
        case proto::KV_OP_CAS:
            return true;
        default:
            return false;
    }
}

namespace {
bool sameCommand(const proto::KvRequest& left, const proto::KvRequest& right) {
    // 调用方已匹配 client_id 和 request_id。直接比较逻辑字段，避免摘要碰撞。
    return left.op() == right.op() && left.key() == right.key() &&
           left.value() == right.value() && left.expected_revision() == right.expected_revision();
}

bool validResult(const proto::KvRequest& request, const proto::KvResponse& result, Index index) {
    // 去重表持久化的是已经应用的业务结果。连接状态和 Leader 提示由外层处理。
    if (result.revision() > index || result.value().size() > maxValueBytes ||
        result.leader_hint() != 0 || !result.message().empty()) {
        return false;
    }

    switch (result.status()) {
        case proto::KV_STATUS_OK:
            return result.revision() != 0 &&
                   (request.op() == proto::KV_OP_GET || result.value().empty());
        case proto::KV_STATUS_CONFLICT:
            return request.op() == proto::KV_OP_CAS && result.value().empty() &&
                   result.revision() != request.expected_revision();
        case proto::KV_STATUS_NOT_FOUND:
            return (request.op() == proto::KV_OP_GET || request.op() == proto::KV_OP_DELETE) &&
                   result.revision() == 0 && result.value().empty();
        case proto::KV_STATUS_CAPACITY_EXCEEDED:
            return (request.op() == proto::KV_OP_PUT || request.op() == proto::KV_OP_CAS) &&
                   result.revision() == 0 && result.value().empty();
        default:
            return false;
    }
}

}  // namespace

Status KVStateMachine::applyNoop(Index index) {
    // 先排除旧索引再做无符号减法，避免用 lastApplied_ + 1 造成回绕。
    if (index <= lastApplied_ || index - lastApplied_ != 1) {
        return Status::InvalidRequest;
    }
    lastApplied_ = index;
    return Status::Ok;
}

proto::KvResponse KVStateMachine::apply(Index index, const proto::KvRequest& request) {
    // step.1 确认日志连续并推进进度。已提交的无效请求同样占用一个索引。
    if (applyNoop(index) != Status::Ok || !validRequest(request)) {
        return response(proto::KV_STATUS_INVALID_REQUEST);
    }

    // step.2 用客户端自己的连续序号裁决本条请求是否允许执行。
    auto client = clients_.find(request.client_id());
    if (client == clients_.end()) {
        if (request.request_id() != 1) {
            return response(proto::KV_STATUS_INVALID_REQUEST);
        }
        if (clients_.size() >= maxClients) {
            // 保留现有去重记录，否则重放可能再次执行已完成的请求。
            return response(proto::KV_STATUS_CAPACITY_EXCEEDED);
        }
    } else {
        const auto& previous = client->second;
        const auto lastId = previous.request.request_id();
        if (request.request_id() < lastId) {
            // 当前仅缓存最新响应，旧序号没有可安全返回的结果。
            return response(proto::KV_STATUS_STALE_REQUEST);
        }
        if (request.request_id() == lastId) {
            // 同一序号只能对应一组逻辑参数。合法重试直接取首次响应。
            if (sameCommand(request, previous.request)) {
                return previous.result;
            }
            return response(proto::KV_STATUS_INVALID_REQUEST);
        }
        if (request.request_id() - lastId != 1) {
            // 跳号时保留原进度，客户端仍可补交缺失的请求。
            return response(proto::KV_STATUS_INVALID_REQUEST);
        }
    }

    // step.3 执行新请求并缓存结果。快照只保存当前协议认识的字段。
    proto::KvRequest canonical = request;
    canonical.DiscardUnknownFields();
    auto result = execute(index, canonical);
    // 读结果和 CAS 冲突也需要缓存，重试时仍返回首次执行的结果。
    clients_.insert_or_assign(request.client_id(), ClientRecord{std::move(canonical), result});
    return result;
}

proto::KvResponse KVStateMachine::execute(Index index, const proto::KvRequest& request) {
    auto entry = entries_.find(request.key());
    const bool exists = entry != entries_.end();
    const Index revision = exists ? entry->second.revision : 0;  // CAS 的 0 表示键不存在。

    if (request.op() == proto::KV_OP_GET) {
        if (!exists) {
            return response(proto::KV_STATUS_NOT_FOUND);
        }
        auto result = response(proto::KV_STATUS_OK, revision);
        result.set_value(entry->second.value);
        return result;
    }
    if (request.op() == proto::KV_OP_DELETE) {
        if (!exists) {
            return response(proto::KV_STATUS_NOT_FOUND);
        }
        entryBytes_ -= entry->first.size() + entry->second.value.size();
        entries_.erase(entry);
        return response(proto::KV_STATUS_OK, index);
    }
    // 用应用时的值比较版本，才能让多个并发 CAS 按日志顺序裁决。
    if (request.op() == proto::KV_OP_CAS && request.expected_revision() != revision) {
        return response(proto::KV_STATUS_CONFLICT, revision);
    }

    // 覆盖时先抵扣旧键值的字节数，键数量上限只约束新建。
    const std::size_t oldBytes = exists ? request.key().size() + entry->second.value.size() : 0;
    const std::size_t newBytes = entryBytes_ - oldBytes + request.key().size() + request.value().size();
    if ((!exists && entries_.size() >= maxEntries) || newBytes > maxEntryBytes) {
        return response(proto::KV_STATUS_CAPACITY_EXCEEDED);
    }

    // 以全局日志索引分配 revision，删除后重建也不会复用旧值。
    entries_.insert_or_assign(request.key(), ValueEntry{request.value(), index});
    entryBytes_ = newBytes;
    return response(proto::KV_STATUS_OK, index);
}

StatusOr<std::string> KVStateMachine::serializeSnapshot() const {
    // step.1 在同一应用边界收集数据和去重记录，按键及客户端 ID 的顺序输出。
    proto::KvSnapshotData data;
    data.set_format_version(snapshotVersion);
    data.set_last_applied(lastApplied_);
    for (const auto& [key, entry] : entries_) {
        auto* stored = data.add_entries();
        stored->set_key(key);
        stored->set_value(entry.value);
        stored->set_revision(entry.revision);
    }
    for (const auto& item : clients_) {
        auto* stored = data.add_clients();
        *stored->mutable_request() = item.second.request;
        *stored->mutable_result() = item.second.result;
    }

    // step.2 对序列化后的载荷计算校验和，供读取时校验原始字节。
    proto::KvSnapshot snapshot;
    if (!data.SerializeToString(snapshot.mutable_payload())) {
        return StatusOr<std::string>(Status::Corruption);
    }
    snapshot.set_checksum(crc32(snapshot.payload()));
    std::string bytes;
    if (!snapshot.SerializeToString(&bytes) || bytes.size() > maxSnapshotBytes) {
        return StatusOr<std::string>(Status::Corruption);
    }
    return StatusOr<std::string>(std::move(bytes));
}

Status KVStateMachine::restoreSnapshot(std::string_view bytes) {
    // step.1 解析外层并校验载荷。输入上限保证长度可以安全转换为 int。
    proto::KvSnapshot snapshot;
    proto::KvSnapshotData data;
    if (bytes.empty() || bytes.size() > maxSnapshotBytes ||
        !snapshot.ParseFromArray(bytes.data(), static_cast<int>(bytes.size())) ||
        snapshot.checksum() != crc32(snapshot.payload()) ||
        !data.ParseFromString(snapshot.payload()) || data.format_version() != snapshotVersion ||
        static_cast<std::size_t>(data.entries_size()) > maxEntries ||
        static_cast<std::size_t>(data.clients_size()) > maxClients) {
        return Status::Corruption;
    }
    // 一个已开始应用的副本只接受边界更新的快照。
    if (lastApplied_ != 0 && data.last_applied() <= lastApplied_) {
        return Status::InvalidRequest;
    }

    // step.2 在候选状态中校验并恢复键值及去重记录。
    KVStateMachine candidate;
    candidate.lastApplied_ = data.last_applied();
    // step.2.1 重建键值和容量计数，拒绝越界 revision 与重复键。
    for (const auto& entry : data.entries()) {
        if (!validKey(entry.key()) || entry.value().size() > maxValueBytes || entry.revision() == 0 ||
            entry.revision() > candidate.lastApplied_) {
            return Status::Corruption;
        }
        candidate.entryBytes_ += entry.key().size() + entry.value().size();
        if (candidate.entryBytes_ > maxEntryBytes ||
            !candidate.entries_.emplace(entry.key(), ValueEntry{entry.value(), entry.revision()}).second) {
            return Status::Corruption;
        }
    }
    // step.2.2 恢复最新请求及其结果，并拒绝重复 client_id。
    for (auto& record : *data.mutable_clients()) {
        if (candidate.lastApplied_ == 0 || !validRequest(record.request()) ||
            !validResult(record.request(), record.result(), candidate.lastApplied_)) {
            return Status::Corruption;
        }
        record.DiscardUnknownFields();
        const auto inserted = candidate.clients_.emplace(
            record.request().client_id(), ClientRecord{record.request(), record.result()});
        if (!inserted.second) {
            return Status::Corruption;
        }
    }

    // step.3 全部记录通过校验后，一次性替换当前状态。
    *this = std::move(candidate);
    return Status::Ok;
}

}  // namespace statekv
