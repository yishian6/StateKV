#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include "raft.pb.h"
#include "statekv/common/status.h"

namespace statekv::net {

// 长度只计 Envelope。body 的具体消息类型由 RPC 分发层校验。
struct Codec {
    static constexpr std::uint32_t maxFrameBytes = 4U * 1024 * 1024;
    static StatusOr<std::string> encode(const proto::Envelope& message);
    static StatusOr<std::uint32_t> decodeLength(std::string_view header);
    static StatusOr<proto::Envelope> decodeBody(std::string_view bytes);
};

}  // namespace statekv::net
