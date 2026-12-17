/**
 * @file snapshot_receiver.cpp
 * @brief 实现分块快照的临时文件接收与完成校验。
 */

#include "statekv/storage/snapshot_receiver.h"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <utility>

#include "io.h"
#include "statekv/common/crc32.h"
#include "statekv/storage/snapshot_store.h"

namespace statekv {

SnapshotReceiver::SnapshotReceiver(std::string tempPath) : tempPath_(std::move(tempPath)) {}

SnapshotReceiver::~SnapshotReceiver() { reset(); }

void SnapshotReceiver::reset() {
    fd_.reset();
    if (!tempPath_.empty()) {
        (void)storage_detail::removeFile(tempPath_);
    }
    id_.clear();
    index_ = 0;
    term_ = 0;
    total_ = 0;
    written_ = 0;
}

Status SnapshotReceiver::feed(const proto::InstallSnapshotRequest& request,
                              SnapshotStageResult* result) {
    *result = SnapshotStageResult{};
    const std::size_t total = static_cast<std::size_t>(request.total_size());
    const std::size_t offset = static_cast<std::size_t>(request.offset());
    if (request.snapshot_id().empty() || request.last_included_index() == 0 ||
        request.last_included_term() == 0 || total == 0 || total > kMaxSnapshotFileBytes ||
        offset > total || request.data().size() > total - offset) {
        result->accepted = false;
        result->nextOffset = 0;
        reset();
        return Status::Ok;
    }

    const bool newTransfer = id_ != request.snapshot_id() ||
                             index_ != request.last_included_index() ||
                             term_ != request.last_included_term() || total_ != total;
    if (newTransfer) {
        reset();
        if (offset != 0) {
            // 要求 Leader 从 0 重新开始，避免把两个传输的字节拼在一起。
            result->accepted = true;
            result->nextOffset = 0;
            return Status::Ok;
        }
        UniqueFd fd(::open(tempPath_.c_str(), O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0600));
        if (!fd) {
            return Status::Unavailable;
        }
        fd_ = std::move(fd);
        id_ = request.snapshot_id();
        index_ = request.last_included_index();
        term_ = request.last_included_term();
        total_ = total;
        written_ = 0;
    }

    if (offset != written_) {
        result->accepted = true;
        result->nextOffset = written_;
        return Status::Ok;
    }
    if (request.data().size() > total_ - written_) {
        reset();
        result->accepted = false;
        result->nextOffset = 0;
        return Status::Ok;
    }
    if (!request.data().empty()) {
        const Status status = storage_detail::writeAll(fd_.get(), request.data());
        if (status != Status::Ok) {
            return status;
        }
        written_ += request.data().size();
    }

    if (!request.done()) {
        if (written_ == total_) {
            // 没有 done 却已凑满 total：不能确认完成，要求 Leader 重新发结束分块。
            reset();
            result->accepted = false;
            result->nextOffset = 0;
            return Status::Ok;
        }
        result->accepted = true;
        result->nextOffset = written_;
        return Status::Ok;
    }
    if (written_ != total_) {
        result->accepted = false;
        result->nextOffset = written_;
        return Status::Ok;
    }

    // 临时文件只用于传输；完成时一次性读入内存交给 RaftCore 安装。
    std::string data(total_, '\0');
    if (::lseek(fd_.get(), 0, SEEK_SET) < 0) {
        return Status::Unavailable;
    }
    std::size_t got = 0;
    const Status status =
        storage_detail::readExact(fd_.get(), data.data(), data.size(), &got);
    if (status != Status::Ok || got != data.size()) {
        reset();
        result->accepted = false;
        result->nextOffset = 0;
        return status == Status::Ok ? Status::Unavailable : status;
    }
    if (crc32(data) != request.checksum()) {
        reset();
        result->accepted = false;
        result->nextOffset = 0;
        return Status::Ok;
    }

    result->accepted = true;
    result->complete = true;
    result->nextOffset = total_;
    result->data = std::move(data);
    reset();
    return Status::Ok;
}

}  // namespace statekv
