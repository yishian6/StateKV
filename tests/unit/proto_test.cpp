/**
 * @file proto_test.cpp
 * @brief 验证协议默认值与二进制载荷的编解码。
 */

#include <gtest/gtest.h>

#include "kv.pb.h"
#include "raft.pb.h"

namespace statekv {
namespace {

TEST(Proto, DefaultMessageDoesNotRepresentAnOperationOrSuccess) {
    // 缺省字段不能被误认为一次 GET 或一次成功响应。
    EXPECT_EQ(proto::KvRequest{}.op(), proto::KV_OP_UNSPECIFIED);
    EXPECT_EQ(proto::KvResponse{}.status(), proto::KV_STATUS_UNSPECIFIED);
    EXPECT_EQ(proto::Envelope{}.method(), proto::RPC_METHOD_UNSPECIFIED);
}

TEST(Proto, RaftRoundTripPreservesBinaryCommandAndClientIdentity) {
    proto::KvRequest command;
    command.set_client_id("client");
    command.set_request_id(9);
    command.set_op(proto::KV_OP_CAS);
    command.set_value("a\0b", 3);

    proto::AppendEntriesRequest append;
    append.set_term(8);
    auto* entry = append.add_entries();
    entry->set_index(11);
    *entry->mutable_command() = command;
    proto::Envelope envelope;
    envelope.set_rpc_id(123);
    envelope.set_from(7);
    envelope.set_method(proto::RPC_METHOD_APPEND_ENTRIES);
    ASSERT_TRUE(append.SerializeToString(envelope.mutable_body()));

    proto::Envelope decoded;
    ASSERT_TRUE(decoded.ParseFromString(envelope.SerializeAsString()));
    ASSERT_TRUE(append.ParseFromString(decoded.body()));
    // 将连接序号和业务序号设为不同值，验证经过多层编解码后仍独立。
    EXPECT_EQ(decoded.rpc_id(), 123U);
    EXPECT_EQ(decoded.from(), 7U);
    ASSERT_EQ(append.entries_size(), 1);
    EXPECT_EQ(append.entries(0).index(), 11U);
    EXPECT_EQ(append.entries(0).command().request_id(), 9U);
    EXPECT_EQ(append.entries(0).command().value(), std::string("a\0b", 3));
}

}  // namespace
}  // namespace statekv
