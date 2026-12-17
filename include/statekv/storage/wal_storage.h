/**
 * @file wal_storage.h
 * @brief 定义基于单 WAL 文件与代际快照的 POSIX Storage 实现。
 */

#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "statekv/common/status.h"
#include "statekv/common/unique_fd.h"
#include "statekv/raft/storage.h"
#include "statekv/storage/snapshot_receiver.h"
#include "statekv/storage/wal_codec.h"

namespace statekv {

/// 快照发布过程中可注入的崩溃点，仅供故障测试使用。
enum class StorageFaultPoint {
    SnapshotTmpSynced,
    WalTmpSynced,
    SnapshotRenamed,
    WalRenamed,
    FilesDirSynced,
    ManifestTmpSynced,
    ManifestRenamed,
    ManifestDirSynced,
    OldFilesRemoved,
};

/**
 * @brief 真实磁盘版 Storage。
 * @details 所有写操作在返回 Ok 前完成 fdatasync；快照通过新代 WAL + 新代
 * snapshot + manifest 原子发布。实例由 Raft 所有者线程独占。
 */
class WalStorage final : public Storage {
    // 限制构造入口，只有 open() 能提供 make_unique 所需的构造凭证。
    struct OpenKey {
        explicit OpenKey() = default;
    };

public:
    WalStorage(OpenKey, std::string dataDir, UniqueFd dirFd);

    /**
     * @brief 打开或初始化数据目录。
     * @details 目录不存在时递归创建；空目录初始化 generation=0；存在 manifest
     * 时读取当前代，清理未发布临时文件。
     */
    static StatusOr<std::unique_ptr<WalStorage>> open(std::string dataDir);

    ~WalStorage() override = default;

    Status saveHardState(const HardState& hardState) override;
    Status appendBatch(Index truncateFrom, const std::vector<proto::LogEntry>& entries) override;
    Status saveSnapshot(const Snapshot& snapshot,
                        const std::vector<proto::LogEntry>& retained) override;
    StatusOr<RecoveryState> recover() override;
    bool supportsSnapshotStaging() const override { return true; }
    Status stageSnapshotChunk(const proto::InstallSnapshotRequest& request,
                              SnapshotStageResult* result) override;

    std::uint64_t generation() const noexcept { return generation_; }

    /// @brief 仅测试使用：在快照发布的关键步骤后调用；抛异常即模拟进程崩溃。
    void setFaultHookForTesting(std::function<void(StorageFaultPoint)> hook);

private:
    Status loadOrInitialize();
    Status initializeEmpty(bool initialWal);
    Status loadCurrentGeneration();
    Status readWal(std::uint64_t generation, SnapshotMeta expectedBase, HardState* hardState,
                   std::vector<proto::LogEntry>* entries);
    Status openWalAppend(std::uint64_t generation);
    Status appendRecord(WalRecordType type, std::string_view payload);

    Status validateBatch(Index truncateFrom, const std::vector<proto::LogEntry>& entries) const;
    void applyBatchInMemory(Index truncateFrom, const std::vector<proto::LogEntry>& entries);

    Status publishSnapshot(const Snapshot& snapshot,
                           const std::vector<proto::LogEntry>& retained);
    void notify(StorageFaultPoint point);

    std::string walPath(std::uint64_t generation) const;
    std::string snapshotPath(std::uint64_t generation) const;
    std::string manifestPath() const;
    std::string path(const std::string& name) const;

    std::string dataDir_;
    UniqueFd dirFd_;
    UniqueFd walFd_;
    std::uint64_t generation_ = 0;
    HardState hardState_;
    Snapshot snapshot_;
    std::vector<proto::LogEntry> entries_;
    std::function<void(StorageFaultPoint)> faultHook_;
    SnapshotReceiver snapshotReceiver_;
};

}  // namespace statekv
