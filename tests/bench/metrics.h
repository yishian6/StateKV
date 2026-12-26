#pragma once
#include <hdr/hdr_histogram.h>
#include <hdr/hdr_histogram_log.h>
#include <cstdlib>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

namespace bench {
struct Histogram {
    std::unique_ptr<hdr_histogram, decltype(&hdr_close)> data{nullptr, hdr_close};
    Histogram() {
        hdr_histogram* h = nullptr;
        if (hdr_init(1, 60000000, 3, &h)) throw std::runtime_error("hdr_init");
        data.reset(h);
    }
    void record(int64_t us) {
        if (us < 0 || us > 60000000 || !hdr_record_value(data.get(), us))
            throw std::runtime_error("latency outside histogram range");
    }
    void merge(const Histogram& src) {
        if (hdr_add(data.get(), src.data.get())) throw std::runtime_error("hdr_add dropped samples");
    }
    int64_t percentile(double p) const {
        return hdr_value_at_percentile(data.get(), p);
    }
    std::string encoded() const {
        char* s = nullptr;
        if (hdr_log_encode(data.get(), &s)) throw std::runtime_error("hdr_log_encode");
        std::unique_ptr<char, decltype(&std::free)> owner(s, std::free);
        return s;
    }
};

struct Second {
    int started = 0, completed_ok = 0, failed = 0, timeout = 0, unknown = 0;
    int retries = 0, redirects = 0, busy = 0, rpc_timeouts = 0;
    void add(const Second& s) {
        started += s.started;
        completed_ok += s.completed_ok;
        failed += s.failed;
        timeout += s.timeout;
        unknown += s.unknown;
        retries += s.retries;
        redirects += s.redirects;
        busy += s.busy;
        rpc_timeouts += s.rpc_timeouts;
    }
};

struct Metrics {
    std::vector<Second> seconds;
    Histogram latency[4]; // get all, get OK, put all, put OK
    explicit Metrics(int duration) : seconds(duration) {}
    void finish(int64_t begin, int64_t end, bool put, bool ok, Second counters) {
        const int64_t limit = static_cast<int64_t>(seconds.size()) * 1000000;
        if (ok && end >= 0 && end < limit) ++seconds[end / 1000000].completed_ok;
        if (begin < 0 || begin >= limit) return;
        counters.started = 1;
        counters.failed = !ok;
        seconds[begin / 1000000].add(counters);
        latency[put * 2].record(end - begin);
        if (ok) latency[put * 2 + 1].record(end - begin);
    }
    void merge(const Metrics& other) {
        for (size_t i = 0; i < seconds.size(); ++i) seconds[i].add(other.seconds.at(i));
        for (int i = 0; i < 4; ++i) latency[i].merge(other.latency[i]);
    }
};
} // namespace bench
