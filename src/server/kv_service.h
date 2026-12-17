#pragma once

#include "statekv/kv/kv_state_machine.h"
#include "statekv/raft/raft_core.h"
#include "statekv/server/pending_table.h"

namespace statekv::server {

struct ClientRequest {
    net::ConnectionToken token;
    proto::KvRequest command;
    Deadline deadline;
};

struct ClientReply {
    net::ConnectionToken token;
    proto::KvResponse result;
};

// 由 Raft Owner 构造和调用，emit 只向出站队列投递值对象。
class KvService {
public:
    using Emit = std::function<void(ClientReply)>;
    KvService(std::size_t pending, std::size_t uncommitted, Emit emit)
        : pending_(pending), maxUncommitted_(uncommitted), emit_(std::move(emit)) {}

    void propose(RaftCore& core, const ClientRequest& request);
    void apply(const RaftCore& core, const proto::LogEntry& entry);
    void poll(const RaftCore& core);
    KVStateMachine& machine() { return machine_; }

private:
    void reject(net::ConnectionToken token, proto::KvStatus status, NodeId hint = 0);
    PendingTable pending_;
    std::size_t maxUncommitted_;
    Emit emit_;
    KVStateMachine machine_;
};
}  // namespace statekv::server
