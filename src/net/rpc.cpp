#include "statekv/net/rpc.h"

#include <algorithm>
#include <deque>
#include <map>
#include <stdexcept>
#include <utility>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/write.hpp>
#include "statekv/net/frame_reader.h"

namespace statekv::net {
namespace asio = boost::asio;
using asio::ip::tcp;
using Error = boost::system::error_code;
using Result = StatusOr<proto::Envelope>;
using Timer = asio::steady_timer;

namespace {
RpcLimits checked(RpcLimits limits) {
    if (!limits.inFlight || !limits.connections || !limits.queuedBytes ||
        limits.timeout.count() <= 0 || limits.idle.count() <= 0 ||
        limits.retryMin.count() <= 0 || limits.retryMin > limits.retryMax) {
        throw std::invalid_argument("invalid RPC limits");
    }
    return limits;
}
}  // namespace

// 每次连接建立都产生新对象。读、写和定时器回调只访问本代连接。
class Channel : public std::enable_shared_from_this<Channel> {
public:
    Channel(asio::io_context& io, std::shared_ptr<tcp::socket> socket, RpcLimits limits,
            std::function<void(Channel*)> closed)
        : io_(io), socket_(std::move(socket)), limits_(limits), onClose_(std::move(closed)),
          readTimer_(io), writeTimer_(io) {}

    void serve(RpcPort port, RpcServer::Handler handler) {
        port_ = port;
        handler_ = std::move(handler);
        read();
    }

    void start(NodeId peer) {
        peer_ = peer;
        read();
    }

    void close(Status reason = Status::Unavailable) {
        if (!socket_->is_open()) {
            return;
        }
        Error ignored;
        socket_->close(ignored);
        readTimer_.cancel();
        writeTimer_.cancel();
        auto pending = std::move(pending_);
        onClose_(this);
        for (auto& item : pending) {
            if (item.second.callback) {
                item.second.callback(Result(reason));
            }
        }
    }

    Status call(const proto::Envelope& request, RpcClient::Callback callback) {
        if (!callback || request.response() || request.rpc_id() <= lastId_) {
            return Status::InvalidRequest;
        }
        if (pending_.size() >= limits_.inFlight) {
            return Status::Busy;
        }
        const auto status = enqueue(request);
        if (status == Status::Ok) {
            track(request, std::move(callback));
        }
        return status;
    }

    Status reply(std::uint64_t id, const proto::Envelope& response) {
        if (!socket_->is_open()) {
            return Status::Unavailable;
        }
        auto it = pending_.find(id);
        if (!handler_ || it == pending_.end() || !response.response() ||
            response.rpc_id() != id || response.method() != it->second.method) {
            return Status::InvalidRequest;
        }
        const auto status = enqueue(response);
        if (status != Status::Ok) {
            close();
            return status;
        }
        pending_.erase(it);
        return Status::Ok;
    }

private:
    struct Pending {
        proto::RpcMethod method;
        RpcClient::Callback callback;
        Timer timer;
    };

    void track(const proto::Envelope& message, RpcClient::Callback callback) {
        lastId_ = message.rpc_id();
        auto it = pending_.emplace(lastId_, Pending{message.method(), std::move(callback),
                                                  Timer(io_, limits_.timeout)}).first;
        it->second.timer.async_wait([weak = weak_from_this(), id = lastId_](Error ec) {
            auto self = weak.lock();
            if (ec || !self) {
                return;
            }
            auto found = self->pending_.find(id);
            if (found == self->pending_.end()) {
                return;
            }
            auto done = std::move(found->second.callback);
            self->pending_.erase(found);
            if (done) {
                done(Result(Status::Timeout));
            } else {
                self->close();
            }
        });
    }

    void arm(Timer& timer, std::chrono::milliseconds duration) {
        timer.expires_after(duration);
        timer.async_wait([weak = weak_from_this(), deadline = timer.expiry(), &timer](Error ec) {
            auto self = weak.lock();
            if (self && !ec && timer.expiry() == deadline) {
                self->close(Status::Timeout);
            }
        });
    }

    void read() {
        arm(readTimer_, limits_.idle);
        asyncReadFrame(socket_, [self = shared_from_this()](Result result) {
            if (!self->socket_->is_open()) {
                return;
            }
            if (result.status() != Status::Ok) {
                self->close();
                return;
            }
            self->dispatch(std::move(result).value());
            if (self->socket_->is_open()) {
                self->read();
            }
        });
    }

    void dispatch(proto::Envelope message) {
        if (handler_) {
            const bool kv = message.method() == proto::RPC_METHOD_KV_EXECUTE;
            if (message.response() || kv != (port_ == RpcPort::Client) ||
                (!kv && message.from() == 0) || message.rpc_id() <= lastId_ ||
                pending_.size() >= limits_.inFlight) {
                close();
                return;
            }
            track(message, {});
            handler_({weak_from_this(), lastId_}, std::move(message));
            return;
        }
        if (!message.response() || message.from() != peer_) {
            close();
            return;
        }
        auto it = pending_.find(message.rpc_id());
        if (it == pending_.end()) {
            return;  // 已超时或重复响应。
        }
        if (message.method() != it->second.method) {
            close();
            return;
        }
        auto done = std::move(it->second.callback);
        pending_.erase(it);
        done(Result(std::move(message)));
    }

    Status enqueue(const proto::Envelope& message) {
        if (writes_.size() >= limits_.inFlight ||
            message.ByteSizeLong() + 4 > limits_.queuedBytes - queued_) {
            return Status::Busy;
        }
        auto frame = Codec::encode(message);
        if (frame.status() != Status::Ok) {
            return frame.status();
        }
        writes_.push_back(std::move(frame).value());
        queued_ += writes_.back().size();
        if (writes_.size() == 1) {
            write();
        }
        return Status::Ok;
    }

    void write() {
        arm(writeTimer_, limits_.timeout);
        asio::async_write(*socket_, asio::buffer(writes_.front()),
            [self = shared_from_this()](Error ec, std::size_t) {
                if (ec || !self->socket_->is_open()) {
                    self->close();
                    return;
                }
                self->writeTimer_.cancel();
                self->queued_ -= self->writes_.front().size();
                self->writes_.pop_front();
                if (!self->writes_.empty()) {
                    self->write();
                }
            });
    }

    asio::io_context& io_;
    std::shared_ptr<tcp::socket> socket_;
    RpcLimits limits_;
    std::function<void(Channel*)> onClose_;
    Timer readTimer_, writeTimer_;
    RpcPort port_ = RpcPort::Peer;
    RpcServer::Handler handler_;
    NodeId peer_ = 0;
    std::uint64_t lastId_ = 0;
    std::map<std::uint64_t, Pending> pending_;
    std::deque<std::string> writes_;
    std::size_t queued_ = 0;
};

struct RpcServer::Listener : std::enable_shared_from_this<Listener> {
    asio::io_context& io;
    RpcLimits limits;
    tcp::acceptor acceptor;
    Timer retry;
    RpcPort port;
    Handler handler;
    std::map<Channel*, std::shared_ptr<Channel>> active;

    Listener(asio::io_context& context, tcp::endpoint bind, RpcPort kind, Handler receive,
             RpcLimits config)
        : io(context), limits(checked(config)), acceptor(io, bind), retry(io),
          port(kind), handler(std::move(receive)) {
        if (!handler) {
            throw std::invalid_argument("empty RPC handler");
        }
    }

    void accept() {
        auto socket = std::make_shared<tcp::socket>(io);
        acceptor.async_accept(*socket, [weak = weak_from_this(), socket](Error ec) {
            auto self = weak.lock();
            if (!self) {
                return;
            }
            if (ec) {
                self->retry.expires_after(self->limits.retryMin);
                self->retry.async_wait([weak](Error error) {
                    if (auto listener = weak.lock(); listener && !error) {
                        listener->accept();
                    }
                });
                return;
            }
            if (self->active.size() < self->limits.connections) {
                auto channel = std::make_shared<Channel>(self->io, socket, self->limits,
                    [weak](Channel* key) {
                        if (auto owner = weak.lock()) {
                            owner->active.erase(key);
                        }
                    });
                self->active.emplace(channel.get(), channel);
                channel->serve(self->port, self->handler);
            }
            self->accept();
        });
    }

    ~Listener() {
        for (auto& entry : active) {
            entry.second->close();
        }
    }
};

RpcServer::RpcServer(asio::io_context& io, tcp::endpoint bind, RpcPort port,
                     Handler handler, RpcLimits limits)
    : listener_(std::make_shared<Listener>(io, bind, port, std::move(handler), limits)) {
    listener_->accept();
}

RpcServer::~RpcServer() = default;
tcp::endpoint RpcServer::endpoint() const { return listener_->acceptor.local_endpoint(); }
std::size_t RpcServer::connections() const { return listener_->active.size(); }

Status RpcServer::reply(const ConnectionToken& token, const proto::Envelope& response) {
    auto channel = token.connection.lock();
    return channel ? channel->reply(token.rpcId, response) : Status::Unavailable;
}

struct RpcClient::Peer : std::enable_shared_from_this<Peer> {
    asio::io_context& io;
    tcp::endpoint remote;
    NodeId id;
    RpcLimits limits;
    Timer timer;
    std::chrono::milliseconds delay;
    std::shared_ptr<tcp::socket> connecting;
    std::shared_ptr<Channel> channel;

    Peer(asio::io_context& context, tcp::endpoint endpoint, NodeId peer, RpcLimits config)
        : io(context), remote(endpoint), id(peer), limits(checked(config)),
          timer(io), delay(limits.retryMin) {}

    void retry() {
        timer.expires_after(delay);
        delay += std::min(delay, limits.retryMax - delay);
        timer.async_wait([weak = weak_from_this()](Error ec) {
            if (auto self = weak.lock(); self && !ec) {
                self->connect();
            }
        });
    }

    void connect() {
        connecting = std::make_shared<tcp::socket>(io);
        timer.expires_after(limits.timeout);
        timer.async_wait([weak = weak_from_this(), socket = connecting](Error ec) {
            auto self = weak.lock();
            if (!ec && self && self->connecting == socket) {
                Error ignored;
                socket->close(ignored);
            }
        });
        connecting->async_connect(remote, [weak = weak_from_this()](Error ec) {
            auto self = weak.lock();
            if (!self) {
                return;
            }
            self->timer.cancel();
            auto socket = std::move(self->connecting);
            if (ec || !socket->is_open()) {
                self->retry();
                return;
            }
            self->delay = self->limits.retryMin;
            self->channel = std::make_shared<Channel>(self->io, socket, self->limits,
                [weak](Channel*) {
                    if (auto owner = weak.lock()) {
                        owner->channel.reset();
                        owner->retry();
                    }
                });
            self->channel->start(self->id);
        });
    }

    ~Peer() {
        if (connecting) {
            Error ignored;
            connecting->close(ignored);
        }
        if (channel) {
            channel->close();
        }
    }
};

RpcClient::RpcClient(asio::io_context& io, tcp::endpoint remote, NodeId peer, RpcLimits limits)
    : peer_(std::make_shared<Peer>(io, remote, peer, limits)) {
    peer_->connect();
}

RpcClient::~RpcClient() = default;
bool RpcClient::connected() const { return static_cast<bool>(peer_->channel); }

Status RpcClient::call(const proto::Envelope& request, Callback callback) {
    return connected() ? peer_->channel->call(request, std::move(callback)) : Status::Unavailable;
}
}  // namespace statekv::net
