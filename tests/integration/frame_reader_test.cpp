#include "statekv/net/frame_reader.h"
#include <boost/asio/write.hpp>
#include <gtest/gtest.h>
#include <vector>

namespace statekv::net {
namespace {
namespace asio = boost::asio;
using asio::ip::tcp;

class FrameReader : public ::testing::Test {
protected:
    asio::io_context io;
    tcp::acceptor listener{io, {asio::ip::address_v4::loopback(), 0}};
    tcp::socket writer{io};
    std::shared_ptr<tcp::socket> reader = std::make_shared<tcp::socket>(io);
    std::vector<StatusOr<proto::Envelope>> results;

    void SetUp() override {
        writer.connect(listener.local_endpoint());
        listener.accept(*reader);
    }

    void read() {
        asyncReadFrame(reader, [this](auto result) { results.push_back(std::move(result)); });
    }

    void send(std::string_view bytes) {
        ASSERT_EQ(asio::write(writer, asio::buffer(bytes.data(), bytes.size())), bytes.size());
    }
};

TEST_F(FrameReader, N01FragmentedHeaderBodyAndCoalescedFrames) {
    proto::Envelope message;
    message.set_protocol_version(1);
    message.set_method(proto::RPC_METHOD_APPEND_ENTRIES);
    message.set_rpc_id(1);
    auto first = Codec::encode(message);
    ASSERT_EQ(first.status(), Status::Ok);
    message.set_rpc_id(2);
    auto second = Codec::encode(message);
    ASSERT_EQ(second.status(), Status::Ok);
    read();
    send(first.value().substr(0, 2));
    io.poll();
    EXPECT_TRUE(results.empty());
    send(first.value().substr(2, 3));
    io.poll();
    EXPECT_TRUE(results.empty());
    send(first.value().substr(5) + second.value());
    io.run();
    ASSERT_EQ(results.size(), 1U);
    ASSERT_EQ(results[0].status(), Status::Ok);
    EXPECT_EQ(results[0].value().rpc_id(), 1U);
    io.restart();
    read();
    io.run();
    ASSERT_EQ(results.size(), 2U);
    ASSERT_EQ(results[1].status(), Status::Ok);
    EXPECT_EQ(results[1].value().rpc_id(), 2U);
}

TEST_F(FrameReader, N01RejectsOversizeWithoutWaitingForPayload) {
    read();
    send(std::string_view("\0\x40\0\1", 4));
    io.run();
    ASSERT_EQ(results.size(), 1U);
    EXPECT_EQ(results.front().status(), Status::InvalidRequest);
}

TEST_F(FrameReader, DisconnectDuringBody) {
    read();
    send(std::string_view("\0\0\0\x08x", 5));
    writer.close();
    io.run();
    ASSERT_EQ(results.size(), 1U);
    EXPECT_EQ(results.front().status(), Status::Unavailable);
}
}  // namespace
}  // namespace statekv::net
