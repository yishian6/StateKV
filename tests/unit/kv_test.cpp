/**
 * @file kv_test.cpp
 * @brief 验证 CAS、请求重试和快照故障路径的业务语义。
 */

#include <gtest/gtest.h>

#include "statekv/common/crc32.h"
#include "statekv/kv/kv_state_machine.h"

namespace statekv {
namespace {

proto::KvRequest request(const char* client, std::uint64_t id, proto::KvOperation operation,
                         const char* value = "", Index expected = 0) {
    proto::KvRequest message;
    message.set_client_id(client);
    message.set_request_id(id);
    message.set_op(operation);
    message.set_key("key");
    message.set_value(value);
    message.set_expected_revision(expected);
    return message;
}

TEST(KvStateMachine, ReadsDeletesAndAppliesCasUsingLogRevisions) {
    KVStateMachine state;
    const auto create = state.apply(1, request("a", 1, proto::KV_OP_CAS, "first"));
    EXPECT_EQ(create.status(), proto::KV_STATUS_OK);
    EXPECT_EQ(create.revision(), 1U);
    EXPECT_EQ(state.applyNoop(2), Status::Ok);
    EXPECT_EQ(state.apply(3, request("a", 2, proto::KV_OP_DELETE)).status(), proto::KV_STATUS_OK);
    EXPECT_EQ(state.apply(4, request("a", 3, proto::KV_OP_GET)).status(), proto::KV_STATUS_NOT_FOUND);

    // 删除再建后使用旧 revision 发 CAS，验证它不会写到新创建的键。
    EXPECT_EQ(state.apply(5, request("a", 4, proto::KV_OP_PUT, "second")).revision(), 5U);
    const auto conflict = state.apply(6, request("a", 5, proto::KV_OP_CAS, "bad", 1));
    EXPECT_EQ(conflict.status(), proto::KV_STATUS_CONFLICT);
    EXPECT_EQ(conflict.revision(), 5U);
    const auto read = state.apply(7, request("a", 6, proto::KV_OP_GET));
    EXPECT_EQ(read.value(), "second");
    EXPECT_EQ(read.revision(), 5U);
    EXPECT_EQ(state.apply(8, request("a", 7, proto::KV_OP_CAS, "third", 5)).revision(), 8U);
}

TEST(KvStateMachine, RejectsStaleSkippedAndConflictingIds) {
    KVStateMachine state;
    const auto put = request("a", 1, proto::KV_OP_PUT, "original");
    EXPECT_EQ(state.apply(1, put).revision(), 1U);
    EXPECT_EQ(state.apply(2, put).revision(), 1U);
    EXPECT_EQ(state.apply(3, request("a", 1, proto::KV_OP_PUT, "changed")).status(),
              proto::KV_STATUS_INVALID_REQUEST);
    EXPECT_EQ(state.apply(4, request("a", 3, proto::KV_OP_GET)).status(),
              proto::KV_STATUS_INVALID_REQUEST);
    // 已有客户端跳号与新客户端首个请求不是 1，是两条独立拒绝路径。
    EXPECT_EQ(state.apply(5, request("b", 2, proto::KV_OP_GET)).status(),
              proto::KV_STATUS_INVALID_REQUEST);
    const auto read = state.apply(6, request("a", 2, proto::KV_OP_GET));
    EXPECT_EQ(read.value(), "original");
    EXPECT_EQ(read.revision(), 1U);
    EXPECT_EQ(state.apply(7, put).status(), proto::KV_STATUS_STALE_REQUEST);
}

TEST(KvStateMachine, RepeatedReadsAndConflictsReturnTheirOriginalResult) {
    KVStateMachine state;
    const auto get = request("reader", 1, proto::KV_OP_GET);
    const auto conflict = request("cas", 1, proto::KV_OP_CAS, "bad", 999);
    EXPECT_EQ(state.apply(1, get).status(), proto::KV_STATUS_NOT_FOUND);
    EXPECT_EQ(state.apply(2, conflict).revision(), 0U);
    EXPECT_EQ(state.apply(3, request("writer", 1, proto::KV_OP_PUT, "now")).revision(), 3U);
    // 写入改变了当前值，两条重试仍必须观察到各自首次执行的结果。
    EXPECT_EQ(state.apply(4, get).status(), proto::KV_STATUS_NOT_FOUND);
    const auto replay = state.apply(5, conflict);
    EXPECT_EQ(replay.status(), proto::KV_STATUS_CONFLICT);
    EXPECT_EQ(replay.revision(), 0U);
}

TEST(KvStateMachine, RejectsInvalidRequestsAndOutOfOrderLogIndices) {
    KVStateMachine state;
    auto put = request("a", 1, proto::KV_OP_PUT, "value");
    EXPECT_EQ(state.apply(2, put).status(), proto::KV_STATUS_INVALID_REQUEST);
    // 缺失日志索引应被拒绝。合法索引里的无效请求则会占用该索引。
    auto invalid = put;
    invalid.clear_key();
    EXPECT_EQ(state.apply(1, invalid).status(), proto::KV_STATUS_INVALID_REQUEST);
    EXPECT_EQ(state.apply(2, put).status(), proto::KV_STATUS_OK);
    EXPECT_EQ(state.applyNoop(2), Status::InvalidRequest);
    EXPECT_EQ(state.applyNoop(3), Status::Ok);
    EXPECT_EQ(state.lastApplied(), 3U);
}

TEST(KvStateMachine, RestoresSnapshotAndDedupWithoutReapplyingWrites) {
    KVStateMachine state;
    const auto first = request("client", 1, proto::KV_OP_PUT, "a");
    ASSERT_EQ(state.apply(1, first).status(), proto::KV_STATUS_OK);
    ASSERT_EQ(state.apply(2, request("other", 1, proto::KV_OP_PUT, "b")).status(), proto::KV_STATUS_OK);
    const auto snapshot = state.serializeSnapshot();
    ASSERT_EQ(snapshot.status(), Status::Ok);

    KVStateMachine recovered;
    ASSERT_EQ(recovered.restoreSnapshot(snapshot.value()), Status::Ok);
    EXPECT_EQ(recovered.lastApplied(), 2U);
    ASSERT_EQ(recovered.serializeSnapshot().status(), Status::Ok);
    EXPECT_EQ(recovered.serializeSnapshot().value(), snapshot.value());
    // 重试旧写入后再读，能同时捕捉去重记录丢失和错误覆盖新值。
    EXPECT_EQ(recovered.apply(3, first).revision(), 1U);
    EXPECT_EQ(recovered.apply(4, request("client", 2, proto::KV_OP_GET)).value(), "b");

    std::string corrupt = snapshot.value();
    corrupt.back() ^= 1;
    EXPECT_EQ(recovered.restoreSnapshot(corrupt), Status::Corruption);
    EXPECT_EQ(recovered.restoreSnapshot(snapshot.value()), Status::InvalidRequest);
    EXPECT_EQ(recovered.lastApplied(), 4U);
    EXPECT_EQ(recovered.apply(5, request("client", 3, proto::KV_OP_GET)).value(), "b");
}

TEST(KvStateMachine, RejectsMalformedSnapshotWithoutChangingCurrentState) {
    KVStateMachine state;
    ASSERT_EQ(state.apply(1, request("client", 1, proto::KV_OP_PUT, "safe")).status(),
              proto::KV_STATUS_OK);
    const auto original = state.serializeSnapshot();
    ASSERT_EQ(original.status(), Status::Ok);
    proto::KvSnapshot snapshot;
    proto::KvSnapshotData data;
    ASSERT_TRUE(snapshot.ParseFromString(original.value()));
    ASSERT_TRUE(data.ParseFromString(snapshot.payload()));
    data.set_last_applied(2);
    const auto duplicate = data.clients(0);
    *data.add_clients() = duplicate;
    ASSERT_TRUE(data.SerializeToString(snapshot.mutable_payload()));
    // 重新计算校验和，确保拒绝来自重复客户端记录这一语义错误。
    snapshot.set_checksum(crc32(snapshot.payload()));

    EXPECT_EQ(state.restoreSnapshot(snapshot.SerializeAsString()), Status::Corruption);
    EXPECT_EQ(state.lastApplied(), 1U);
    EXPECT_EQ(state.apply(2, request("client", 2, proto::KV_OP_GET)).value(), "safe");
}

TEST(KvStateMachine, ClientCapacityPreservesExistingDedupResults) {
    KVStateMachine state;
    auto operation = request("first", 1, proto::KV_OP_PUT, "still here");
    ASSERT_EQ(state.apply(1, operation).revision(), 1U);
    for (Index index = 2; index <= 1024; ++index) {
        auto next = request("other", 1, proto::KV_OP_GET);
        next.set_client_id(std::to_string(index));
        ASSERT_EQ(state.apply(index, next).status(), proto::KV_STATUS_OK);
    }
    // 达到容量后拒绝新客户端，已有客户端仍可重试并继续提交。
    EXPECT_EQ(state.apply(1025, request("overflow", 1, proto::KV_OP_GET)).status(),
              proto::KV_STATUS_CAPACITY_EXCEEDED);
    EXPECT_EQ(state.apply(1026, operation).revision(), 1U);
    EXPECT_EQ(state.apply(1027, request("first", 2, proto::KV_OP_GET)).value(), "still here");
}

}  // namespace
}  // namespace statekv
