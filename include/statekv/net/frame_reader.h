#pragma once

#include <functional>
#include <memory>
#include <boost/asio/ip/tcp.hpp>

#include "statekv/net/codec.h"

namespace statekv::net {

// 每个 socket 同时只能读一帧。失败后调用方关闭连接，避免从错误位置继续解析。
using FrameHandler = std::function<void(StatusOr<proto::Envelope>)>;
void asyncReadFrame(std::shared_ptr<boost::asio::ip::tcp::socket> socket, FrameHandler done);

}  // namespace statekv::net
