#pragma once

#include <algorithm>
#include <cstdint>

namespace bench {
struct RetryRoute {
    int node;
    int delay_us;
};

// node 从 0 开始，hint 从 1 开始。有效新提示直达，缺失或循环提示时轮询并退避。
inline RetryRoute redirect(int node, unsigned hint, unsigned visited, int attempt,
                           int64_t remaining_us) {
    if (hint >= 1 && hint <= 3 && !(visited & (1U << (hint - 1))))
        return {static_cast<int>(hint - 1), 0};
    int next = (node + 1) % 3;
    if (visited != 7 && (visited & (1U << next))) next = (next + 1) % 3;
    const int delay = 5000 << std::min(attempt, 3);
    return {next, static_cast<int>(std::clamp<int64_t>(remaining_us, 0, delay))};
}
}  // namespace bench
