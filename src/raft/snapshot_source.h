#pragma once

#include <utility>
#include "snapshot_stream.h"

namespace statekv {

// 一次原子发布同时替换快照描述和读取器。每个对端由 NuRaft 独占其 ctx，
// 超时或传输结束时由 free_user_snp_ctx 调用 release。
class SnapshotSource {
    struct Published {
        nuraft::ptr<nuraft::snapshot> snapshot;
        std::unique_ptr<SnapshotStream> stream;
    };
    using Pin = std::shared_ptr<const Published>;
    Pin published_;
    std::string active_work_;
    // 调用方串行执行后台发布、回收和远端安装。读取线程持 Pin，不接触此列表。
    std::vector<std::pair<std::string, std::weak_ptr<const Published>>> retired_;

public:
    // 仅在启动恢复完成、尚未开始发送时调用。工作库可以早于最新本地快照。
    void restoreWork(const std::string& generation, const std::string& latest) {
        active_work_ = generation;
        if (!generation.empty() && generation != latest)
            retired_.emplace_back(generation, std::weak_ptr<const Published>{});
    }

    // 调用者已切换 RocksDB、持久化 installed 并清除安装意图。
    void installed(nuraft::ptr<nuraft::snapshot> snapshot, std::unique_ptr<SnapshotStream> stream) {
        active_work_ = stream->generation();
        publish(std::move(snapshot), std::move(stream));
    }

    void publish(nuraft::ptr<nuraft::snapshot> snapshot, std::unique_ptr<SnapshotStream> stream) {
        Pin next = std::make_shared<Published>(Published{std::move(snapshot), std::move(stream)});
        auto old = std::atomic_exchange(&published_, next);
        if (old && old->stream->generation() != next->stream->generation())
            retired_.emplace_back(old->stream->generation(), old);
    }

    Status collect(const SnapshotStore& store) {
        for (auto it = retired_.begin(); it != retired_.end();) {
            if (it->first == active_work_ || !it->second.expired()) {
                ++it;
                continue;
            }
            const auto status = store.retire(it->first, active_work_);
            if (status != Status::Ok) return status;
            it = retired_.erase(it);
        }
        return Status::Ok;
    }

    nuraft::ptr<nuraft::snapshot> latest() const {
        auto current = std::atomic_load(&published_);
        return current ? current->snapshot : nullptr;
    }

    int read(nuraft::snapshot& s, void*& ctx, nuraft::ulong id,
             nuraft::ptr<nuraft::buffer>& out, bool& last) const {
        if (!ctx) {
            auto current = std::atomic_load(&published_);
            if (!current) return -1;
            ctx = std::make_unique<Pin>(std::move(current)).release();
        }
        const auto& pinned = *static_cast<Pin*>(ctx);
        return pinned->stream->read(s, id, out, last) == Status::Ok ? 0 : -1;
    }

    static void release(void*& ctx) {
        std::unique_ptr<Pin> pin(static_cast<Pin*>(std::exchange(ctx, nullptr)));
    }
};

}  // namespace statekv
