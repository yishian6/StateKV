#include "kv_service.h"

#include <stdexcept>

namespace statekv::server {
namespace {
proto::KvStatus availability(const RaftCore& core) {
    if (core.failed()) {
        return proto::KV_STATUS_UNAVAILABLE;
    }
    return core.role() == Role::Leader ? proto::KV_STATUS_OK : proto::KV_STATUS_NOT_LEADER;
}
}  // namespace

void KvService::reject(net::ConnectionToken token, proto::KvStatus status, NodeId hint) {
    proto::KvResponse result;
    result.set_status(status);
    if (status == proto::KV_STATUS_NOT_LEADER) {
        result.set_leader_hint(hint);
    }
    emit_({std::move(token), std::move(result)});
}

void KvService::propose(RaftCore& core, const ClientRequest& request) {
    if (request.token.connection.expired()) {
        return;
    }
    const auto status = availability(core);
    if (status != proto::KV_STATUS_OK) {
        return reject(request.token, status, core.leaderId());
    }
    if (request.deadline <= std::chrono::steady_clock::now()) {
        return reject(request.token, proto::KV_STATUS_TIMEOUT);
    }
    // 等待者会超时，日志却可能一直未提交。两项预算必须独立计算。
    if (pending_.full() || core.log().lastIndex() - core.commitIndex() >= maxUncommitted_) {
        return reject(request.token, proto::KV_STATUS_BUSY);
    }
    auto index = core.propose(request.command);
    if (index.status() != Status::Ok) {
        return reject(request.token, proto::KV_STATUS_UNAVAILABLE);
    }
    if (!pending_.add(index.value(), {core.currentTerm(), request.token, request.deadline})) {
        throw std::logic_error("duplicate pending log index");
    }
}

void KvService::apply(const RaftCore& core, const proto::LogEntry& entry) {
    if (entry.index() != machine_.lastApplied() + 1) {
        throw std::logic_error("non-contiguous apply");
    }
    if (entry.payload_case() == proto::LogEntry::kNoop) {
        if (machine_.applyNoop(entry.index()) != Status::Ok) {
            throw std::logic_error("invalid noop");
        }
        return;
    }
    if (!entry.has_command()) {
        throw std::logic_error("missing KV command");
    }
    auto result = machine_.apply(entry.index(), entry.command());
    auto waiter = pending_.take(entry.index(), entry.term());
    if (!waiter || waiter->token.connection.expired()) {
        return;
    }
    if (core.role() != Role::Leader || core.currentTerm() != waiter->term) {
        return reject(waiter->token, proto::KV_STATUS_NOT_LEADER, core.leaderId());
    }
    if (waiter->deadline <= std::chrono::steady_clock::now()) {
        return reject(waiter->token, proto::KV_STATUS_TIMEOUT);
    }
    emit_({waiter->token, std::move(result)});
}

void KvService::poll(const RaftCore& core) {
    pending_.sweep(std::chrono::steady_clock::now(), core.currentTerm(), availability(core),
                   [&](net::ConnectionToken token, proto::KvStatus status) {
                       reject(token, status, core.leaderId());
                   });
}
}  // namespace statekv::server
