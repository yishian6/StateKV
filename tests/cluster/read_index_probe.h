#pragma once

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>

namespace statekv {

inline bool readIndexProbeEnabled() {
    const auto* scenario = std::getenv("SKV_FAULT");
    return scenario && (std::string_view(scenario) == "read_index" ||
                        std::string_view(scenario) == "read_index_rpc");
}

inline std::string readIndexProbePath(std::string_view suffix) {
    const auto* trigger = std::getenv("SKV_TRIGGER");
    return trigger ? std::string(trigger) + std::string(suffix) : std::string{};
}

inline bool readIndexProbeFlag(std::string_view suffix) {
    const auto path = readIndexProbePath(suffix);
    return !path.empty() && std::filesystem::exists(path);
}

// Test-only gate with a deadline. The marker belongs to the process under test.
inline void pauseReadIndexProbe(std::string_view suffix) {
    const auto path = readIndexProbePath(suffix);
    if (path.empty() || std::rename(path.c_str(), (path + ".hit").c_str()) != 0) return;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (!std::filesystem::exists(path + ".release")) {
        if (std::chrono::steady_clock::now() >= deadline)
            throw std::runtime_error("read index test gate timed out");
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

}  // namespace statekv
