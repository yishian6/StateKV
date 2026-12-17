#include "statekv/net/frame_reader.h"

#include <array>
#include <utility>
#include <boost/asio/read.hpp>

namespace statekv::net {
namespace asio = boost::asio;

void asyncReadFrame(std::shared_ptr<asio::ip::tcp::socket> socket, FrameHandler done) {
    auto header = std::make_shared<std::array<char, 4>>();
    asio::async_read(*socket, asio::buffer(*header),
        [socket, header, done = std::move(done)](boost::system::error_code ec, std::size_t) {
            if (ec) {
                return done(StatusOr<proto::Envelope>(Status::Unavailable));
            }
            auto size = Codec::decodeLength({header->data(), header->size()});
            if (size.status() != Status::Ok) {
                return done(StatusOr<proto::Envelope>(size.status()));
            }
            // 只在长度校验通过后分配。精确读取本帧，下一帧留在 socket 中。
            auto body = std::make_shared<std::string>(size.value(), '\0');
            asio::async_read(*socket, asio::buffer(*body),
                [socket, body, done](boost::system::error_code error, std::size_t) {
                    if (error) {
                        return done(StatusOr<proto::Envelope>(Status::Unavailable));
                    }
                    done(Codec::decodeBody(*body));
                });
        });
}
}  // namespace statekv::net
