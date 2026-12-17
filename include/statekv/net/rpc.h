#pragma once

#include <chrono>
#include <functional>
#include <memory>
#include <boost/asio/ip/tcp.hpp>

#include "statekv/net/codec.h"
#include "statekv/common/types.h"

namespace statekv::net {

struct RpcLimits {
    std::size_t connections = 64;
    std::size_t inFlight = 64;
    std::size_t queuedBytes = 8 * 1024 * 1024;
    std::chrono::milliseconds timeout{3000};
    std::chrono::milliseconds idle{30000};
    std::chrono::milliseconds retryMin{50};
    std::chrono::milliseconds retryMax{2000};
};

enum class RpcPort { Peer, Client };
class Channel;

// 可随请求跨线程传递。回复必须交回原 I/O 线程执行，断线后令牌失效。
struct ConnectionToken {
    std::weak_ptr<Channel> connection;
    std::uint64_t rpcId;
};

// 每个实例由一个 io_context 线程独占，析构时停止监听并关闭现有连接。
class RpcServer {
public:
    using Handler = std::function<void(ConnectionToken, proto::Envelope)>;
    RpcServer(boost::asio::io_context& io, boost::asio::ip::tcp::endpoint bind,
              RpcPort port, Handler handler, RpcLimits limits = {});
    ~RpcServer();
    RpcServer(const RpcServer&) = delete;
    RpcServer& operator=(const RpcServer&) = delete;

    boost::asio::ip::tcp::endpoint endpoint() const;
    std::size_t connections() const;
    static Status reply(const ConnectionToken& token, const proto::Envelope& response);

private:
    struct Listener;
    std::shared_ptr<Listener> listener_;
};

class RpcClient {
public:
    using Callback = std::function<void(StatusOr<proto::Envelope>)>;
    RpcClient(boost::asio::io_context& io, boost::asio::ip::tcp::endpoint remote,
              NodeId peer, RpcLimits limits = {});
    ~RpcClient();
    RpcClient(const RpcClient&) = delete;
    RpcClient& operator=(const RpcClient&) = delete;

    bool connected() const;
    // 每条连接的请求 ID 严格递增。仅 Ok 表示已接收并将回调一次。
    // 断线不会重放请求。析构时会同步通知尚未完成的调用。
    Status call(const proto::Envelope& request, Callback callback);

private:
    struct Peer;
    std::shared_ptr<Peer> peer_;
};

}  // namespace statekv::net
