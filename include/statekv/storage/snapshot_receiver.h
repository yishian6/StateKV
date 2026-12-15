/**
 * @file snapshot_receiver.h
 * @brief 把 InstallSnapshot 分块落到受限临时文件的接收器。
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

#include "statekv/common/status.h"
#include "statekv/common/unique_fd.h"
#include "statekv/raft/storage.h"

namespace statekv {

/**
 * @brief 单次快照传输的临时文件接收器。
 * @details 只接受相邻 offset；新 snapshot_id 会丢弃旧临时文件；完成时校验
 * 总大小与 CRC 后把完整字节交给 RaftCore，由存储层正式发布新代。
 */
class SnapshotReceiver {
public:
    explicit SnapshotReceiver(std::string tempPath);
    ~SnapshotReceiver();

    SnapshotReceiver(const SnapshotReceiver&) = delete;
    SnapshotReceiver& operator=(const SnapshotReceiver&) = delete;

    /// 丢弃当前传输并删除临时文件。
    void reset();

    /**
     * @brief 接收一个分块。
     * @return 仅 I/O 失败返回非 Ok；偏移/CRC 问题用 accepted=false 表达。
     */
    Status feed(const proto::InstallSnapshotRequest& request, SnapshotStageResult* result);

private:
    std::string tempPath_;
    UniqueFd fd_;
    std::string id_;
    Index index_ = 0;
    Term term_ = 0;
    std::size_t total_ = 0;
    std::size_t written_ = 0;
};

}  // namespace statekv
