#pragma once

#include <cstdint>
#ifdef STATEKV_WRITE_TRACE
#include <chrono>
#endif

namespace statekv::trace {

// 仅诊断构建由压测包提供采集函数。记录单调时间和数字标识，不保留业务内容。
// 单条提案在本线程同步进入 DiskLogStore::append，匹配后按日志索引离线关联。
#ifdef STATEKV_WRITE_TRACE
extern "C" void statekv_trace_event(char kind, std::uint64_t id, std::uint64_t value)
    __attribute__((weak));

// NuRaft 3.0 在应用线程上先 entry_at 再 commit。只在同线程同索引
// 的 commit 中输出时间，排除复制、快照等路径对相同索引的读取。
struct ApplyRead {
    std::uint64_t index, start, locked, end;
};
inline thread_local ApplyRead last_read{};
inline std::uint64_t nowNs() noexcept {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}
inline thread_local std::uint64_t proposal_id = 0;
inline void proposal(std::uint64_t id) noexcept { proposal_id = id; }
inline void mark(char kind, std::uint64_t id, std::uint64_t value = 0) noexcept {
    if (statekv_trace_event) statekv_trace_event(kind, id, value);
}
inline void append(std::uint64_t index) noexcept { mark('W', index, proposal_id); }
#else
inline void proposal(std::uint64_t) noexcept {}
inline void mark(char, std::uint64_t, std::uint64_t = 0) noexcept {}
inline void append(std::uint64_t) noexcept {}
#endif

// 配置日志也同步写入，但不参与业务请求的耗时统计。
template <typename Write>
auto write(std::uint64_t index, bool enabled, Write operation) {
    if (!enabled) return operation();
    mark('K', index);
    auto result = operation();
    mark('V', index);
    return result;
}

}  // namespace statekv::trace
