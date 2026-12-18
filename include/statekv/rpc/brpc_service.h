/**
 * @file brpc_service.h
 * @brief 将 statekv.v4 KVService 协议适配到请求队列服务核心。
 */

#pragma once

#include "kv.pb.h"
#include "statekv/service/command_service.h"

namespace statekv {

/**
 * @brief brpc 服务端适配器。
 *
 * Read/Mutate 在 brpc 线程只做校验、复制与入队，不等待 apply 或磁盘。
 * 响应与 done 的所有权转给请求完成对象，由真正赢得完成权的一方调用 done 一次。
 */
class BrpcKvService final : public statekv::v4::KVService {
public:
    explicit BrpcKvService(statekv::CommandService& service);

    void Read(google::protobuf::RpcController* controller,
              const statekv::v4::KvRequest* request, statekv::v4::KvResponse* response,
              google::protobuf::Closure* done) override;
    void Mutate(google::protobuf::RpcController* controller,
                const statekv::v4::KvRequest* request, statekv::v4::KvResponse* response,
                google::protobuf::Closure* done) override;

private:
    void handle(const statekv::v4::KvRequest& request, statekv::v4::KvResponse& response,
                google::protobuf::Closure* done, bool read);

    statekv::CommandService& service_;
};

}  // namespace statekv
