#include "statekv/net/codec.h"
#include <gtest/gtest.h>

namespace statekv::net {
namespace {
using namespace std::string_view_literals;

TEST(Codec, BigEndianLengthExcludesHeader) {
    proto::Envelope message;
    message.set_protocol_version(1);
    message.set_rpc_id(7);
    message.set_method(proto::RPC_METHOD_KV_EXECUTE);
    message.set_body(std::string(256, '\0'));
    auto encoded = Codec::encode(message);
    ASSERT_EQ(encoded.status(), Status::Ok);
    auto bytes = std::string_view(encoded.value());
    EXPECT_EQ(bytes.substr(0, 4), "\x00\x00\x01\x09"sv);
    auto decoded = Codec::decodeBody(bytes.substr(4));
    ASSERT_EQ(decoded.status(), Status::Ok);
    EXPECT_EQ(decoded.value().SerializeAsString(), message.SerializeAsString());
    message.set_body(std::string(Codec::maxFrameBytes, 'a'));
    EXPECT_EQ(Codec::encode(message).status(), Status::InvalidRequest);
}

TEST(Codec, LengthBounds) {
    for (auto bytes : {""sv, "abc"sv, "abcde"sv, "\0\0\0\0"sv, "\0\x40\0\1"sv,
                       "\xff\xff\xff\xff"sv}) {
        EXPECT_EQ(Codec::decodeLength(bytes).status(), Status::InvalidRequest);
    }
    auto maximum = Codec::decodeLength("\0\x40\0\0"sv);
    ASSERT_EQ(maximum.status(), Status::Ok);
    EXPECT_EQ(maximum.value(), Codec::maxFrameBytes);
}

TEST(Codec, RejectsMalformedOrIncompleteEnvelope) {
    EXPECT_EQ(Codec::decodeBody("\xff").status(), Status::InvalidRequest);
    proto::Envelope message;
    message.set_protocol_version(1);
    message.set_rpc_id(1);
    EXPECT_EQ(Codec::decodeBody(message.SerializeAsString()).status(), Status::InvalidRequest);
    message.set_method(proto::RPC_METHOD_REQUEST_VOTE);
    message.set_rpc_id(0);
    EXPECT_EQ(Codec::encode(message).status(), Status::InvalidRequest);
    message.set_rpc_id(3);
    message.set_protocol_version(2);
    EXPECT_EQ(Codec::decodeBody(message.SerializeAsString()).status(), Status::InvalidRequest);
}
}  // namespace
}  // namespace statekv::net
