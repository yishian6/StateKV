/**
 * @file brpc_service.cpp
 * @brief 实现对外 KV 请求校验、命令构造、响应映射与完成权交接。
 */

#include "statekv/rpc/brpc_service.h"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "command.pb.h"
#include "statekv/common/status.h"
#include "statekv/kv/state_machine.h"

namespace statekv {
namespace {

bool BuildCommand(const statekv::v4::KvRequest& request, bool read,
                  statekv::v4::Command& command) {
    if (request.key().empty() || request.key().size() > kMaxKeyBytes ||
        request.value().size() > kMaxValueBytes || request.client_id().size() > kMaxClientIdBytes) {
        return false;
    }

    command.set_format_version(kCommandFormatVersion);
    command.set_key(request.key());

    if (read) {
        if (request.op() != statekv::v4::KvRequest::OP_GET || request.request_id() != 0) {
            return false;
        }
        command.set_op(statekv::v4::Command::OP_GET);
        return true;
    }

    if (request.client_id().empty() || request.request_id() == 0) {
        return false;
    }
    switch (request.op()) {
        case statekv::v4::KvRequest::OP_PUT:
            command.set_op(statekv::v4::Command::OP_PUT);
            break;
        case statekv::v4::KvRequest::OP_DELETE:
            command.set_op(statekv::v4::Command::OP_DELETE);
            break;
        case statekv::v4::KvRequest::OP_CAS:
            command.set_op(statekv::v4::Command::OP_CAS);
            break;
        default:
            return false;
    }
    command.set_value(request.value());
    command.set_client_id(request.client_id());
    command.set_request_id(request.request_id());
    command.set_expected_revision(request.expected_revision());
    return true;
}

statekv::v4::KvResponse::Status ToProtoStatus(Status status) {
    switch (status) {
        case Status::Ok:
            return statekv::v4::KvResponse::OK;
        case Status::NotFound:
            return statekv::v4::KvResponse::NOT_FOUND;
        case Status::Conflict:
            return statekv::v4::KvResponse::CONFLICT;
        case Status::NotLeader:
            return statekv::v4::KvResponse::NOT_LEADER;
        case Status::Timeout:
            return statekv::v4::KvResponse::TIMEOUT;
        case Status::Busy:
            return statekv::v4::KvResponse::BUSY;
        case Status::InvalidRequest:
            return statekv::v4::KvResponse::INVALID;
        case Status::Unavailable:
            return statekv::v4::KvResponse::UNAVAILABLE;
        case Status::StaleRequest:
            return statekv::v4::KvResponse::STALE_REQUEST;
        case Status::Corruption:
            return statekv::v4::KvResponse::UNAVAILABLE;
    }
    return statekv::v4::KvResponse::UNAVAILABLE;
}

/// 唯一完成权：赢家填写响应并调用 done，之后不再访问任何 RPC 对象。
class CompletionCall {
public:
    CompletionCall(statekv::v4::KvResponse* response, google::protobuf::Closure* done)
        : response_(response), done_(done) {}

    void Finish(const ApplyResult& result) {
        if (finished_.exchange(true, std::memory_order_acq_rel)) {
            return;
        }
        response_->set_status(ToProtoStatus(result.status));
        response_->set_value(result.value);
        response_->set_revision(result.revision);
        response_->set_leader_hint(result.leader_hint);
        if (result.status == Status::Corruption) {
            response_->set_message("internal state error");
        }
        google::protobuf::Closure* done = done_;
        done_ = nullptr;
        if (done != nullptr) {
            done->Run();
        }
    }

    void FinishStatus(Status status) { Finish(ApplyResult{status, {}, 0}); }

private:
    statekv::v4::KvResponse* response_;
    google::protobuf::Closure* done_;
    std::atomic<bool> finished_{false};
};

}  // namespace

BrpcKvService::BrpcKvService(statekv::CommandService& service) : service_(service) {}

void BrpcKvService::Read(google::protobuf::RpcController*, const statekv::v4::KvRequest* request,
                         statekv::v4::KvResponse* response, google::protobuf::Closure* done) {
    handle(*request, *response, done, true);
}

void BrpcKvService::Mutate(google::protobuf::RpcController*,
                           const statekv::v4::KvRequest* request,
                           statekv::v4::KvResponse* response,
                           google::protobuf::Closure* done) {
    handle(*request, *response, done, false);
}

void BrpcKvService::handle(const statekv::v4::KvRequest& request,
                           statekv::v4::KvResponse& response, google::protobuf::Closure* done,
                           bool read) {
    // step.1 在 brpc 线程内只做校验与值复制，不访问磁盘和状态机。
    statekv::v4::Command command;
    if (!BuildCommand(request, read, command)) {
        response.set_status(statekv::v4::KvResponse::INVALID);
        response.set_message("invalid request");
        if (done != nullptr) {
            done->Run();
        }
        return;
    }

    std::string bytes;
    if (!command.SerializeToString(&bytes)) {
        response.set_status(statekv::v4::KvResponse::UNAVAILABLE);
        response.set_message("command serialization failed");
        if (done != nullptr) {
            done->Run();
        }
        return;
    }

    // step.2 若入队失败由本线程返回拒绝原因；成功后 done 的所有权交给 worker 完成路径。
    auto call = std::make_shared<CompletionCall>(&response, done);
    const SubmitOutcome admission =
        service_.trySubmit(std::move(bytes), [call](const ApplyResult& result) {
            call->Finish(result);
        });
    if (admission.status != Status::Ok) {
        call->Finish(ApplyResult{admission.status, {}, 0, admission.leader_hint});
    }
}

}  // namespace statekv
