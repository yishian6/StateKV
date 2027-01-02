#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

#include "command.pb.h"
#include "statekv/kv/state_machine.h"

namespace statekv::test {

using v4::Command;

inline std::string Encode(const Command& command) {
    std::string bytes;
    if (!command.SerializeToString(&bytes)) {
        throw std::runtime_error("serialize command failed");
    }
    return bytes;
}

inline Command MakeCommand(Command::Op op, std::string key = {}, std::string value = {},
                           std::string client_id = {}, std::uint64_t request_id = 0,
                           std::uint64_t expected_revision = 0) {
    Command command;
    command.set_format_version(1);
    command.set_op(op);
    command.set_key(std::move(key));
    command.set_value(std::move(value));
    command.set_client_id(std::move(client_id));
    command.set_request_id(request_id);
    command.set_expected_revision(expected_revision);
    return command;
}

inline std::unique_ptr<KVStateMachine> Open(KVStateMachine::Options options) {
    auto opened = KVStateMachine::open(std::move(options));
    if (opened.status() != Status::Ok) {
        throw std::runtime_error("open state machine failed");
    }
    return std::move(opened).value();
}

inline std::unique_ptr<KVStateMachine> Open(
        const std::string& path, std::size_t max_clients = 1024,
        std::function<Status()> before_batch_write = {}) {
    KVStateMachine::Options options;
    options.db_path = path;
    options.max_clients = max_clients;
    options.before_batch_write = std::move(before_batch_write);
    return Open(std::move(options));
}

}  // namespace statekv::test
