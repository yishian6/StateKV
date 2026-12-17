#include "statekv/net/codec.h"

#include <utility>

namespace statekv::net {
namespace {
bool valid(const proto::Envelope& message) {
    return message.protocol_version() == 1 && message.rpc_id() != 0 &&
           proto::RpcMethod_IsValid(message.method()) &&
           message.method() != proto::RPC_METHOD_UNSPECIFIED;
}
}  // namespace

StatusOr<std::string> Codec::encode(const proto::Envelope& message) {
    const auto size = message.ByteSizeLong();
    if (!valid(message) || size > maxFrameBytes) {
        return StatusOr<std::string>(Status::InvalidRequest);
    }
    std::string frame(4 + size, '\0');
    for (unsigned i = 0; i < 4; ++i) {
        frame[i] = static_cast<char>((size >> (24 - 8 * i)) & 0xff);
    }
    if (!message.SerializeToArray(frame.data() + 4, static_cast<int>(size))) {
        return StatusOr<std::string>(Status::Corruption);
    }
    return StatusOr<std::string>(std::move(frame));
}

StatusOr<std::uint32_t> Codec::decodeLength(std::string_view header) {
    if (header.size() != 4) {
        return StatusOr<std::uint32_t>(Status::InvalidRequest);
    }
    std::uint32_t length = 0;
    for (unsigned char byte : header) {
        length = (length << 8) | byte;
    }
    if (length == 0 || length > maxFrameBytes) {
        return StatusOr<std::uint32_t>(Status::InvalidRequest);
    }
    return StatusOr<std::uint32_t>(length);
}

StatusOr<proto::Envelope> Codec::decodeBody(std::string_view bytes) {
    proto::Envelope message;
    if (bytes.empty() || bytes.size() > maxFrameBytes ||
        !message.ParseFromArray(bytes.data(), static_cast<int>(bytes.size())) || !valid(message)) {
        return StatusOr<proto::Envelope>(Status::InvalidRequest);
    }
    return StatusOr<proto::Envelope>(std::move(message));
}
}  // namespace statekv::net
