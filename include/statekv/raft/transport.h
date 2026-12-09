/**
 * @file transport.h
 * @brief 定义 Raft 向固定集群成员投递消息的抽象接口。
 */

#pragma once

#include "raft.pb.h"
#include "statekv/common/types.h"

namespace statekv {

class Transport {
public:
    virtual ~Transport() = default;

    /**
     * @brief 将消息所有权交给传输层，供异步投递或模拟入队。
     * @param peer 集群目标节点。
     * @param message 包含消息类型和载荷的协议值对象。
     * @note 调用不等待对端，也不应同步重入 Raft 核心。消息可能丢失。
     */
    virtual void send(NodeId peer, proto::Envelope message) = 0;
};

}  // namespace statekv
