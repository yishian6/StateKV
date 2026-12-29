// Closed-loop B2 driver. One synchronous owner per client, shared brpc channels.
#include <brpc/channel.h>
#include <brpc/controller.h>
#include <bthread/bthread.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <random>
#include <sstream>
#include <thread>
#include "kv.pb.h"
#include "metrics.h"
#include "retry.h"

namespace {
using Request = statekv::v4::KvRequest;
using Reply = statekv::v4::KvResponse;
using namespace std::chrono;
using namespace bench;
namespace fs = std::filesystem;
int64_t now() { return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count(); }

std::ofstream file(const fs::path& path) {
    std::ofstream out;
    out.exceptions(std::ios::badbit | std::ios::failbit);
    out.open(path);
    return out;
}

struct Config {
    std::map<std::string, std::string> args{
        {"nodes",""}, {"mode","closed"}, {"clients","1"}, {"threads","4"}, {"workload","put"},
        {"keys","100000"}, {"key-bytes","16"}, {"value-bytes","256"}, {"seed","42"},
        {"warmup-sec","30"}, {"duration-sec","120"}, {"deadline-ms","2000"},
        {"max-retries","2"}, {"output",""}, {"leader","1"}, {"pause-us","0"}, {"verify",""}, {"resume",""}};
    int number(const std::string& key, int low, int high) const {
        const auto& s = args.at(key);
        int n = 0;
        auto r = std::from_chars(s.data(), s.data() + s.size(), n);
        if (r.ec != std::errc() || r.ptr != s.data()+s.size() || n < low || n > high)
            throw std::runtime_error(key);
        return n;
    }
    void parse(int argc, char** argv) {
        for (int i = 1; i < argc; ++i) {
            std::string s(argv[i]);
            auto pos = s.find('=');
            if (s.substr(0,2) != "--" || pos == std::string::npos || pos < 3 ||
                s.find_first_of("\"\\\n\r\t") != std::string::npos) throw std::runtime_error(s);
            args.at(s.substr(2,pos-2)) = s.substr(pos+1);
        }
    }
};

std::string payload(int bytes, uint64_t seed) {
    std::mt19937_64 rng(seed);
    std::string s(bytes, 0);
    for (int i = 0; i < bytes; i += 8) {
        const auto word = rng();
        for (int j = 0; j < 8 && i+j < bytes; ++j) s[i+j] = static_cast<char>(word >> (8*j));
    }
    return s;
}

struct Driver {
    std::array<brpc::Channel,3> channels;
    fs::path dir;
    std::string workload;
    int clients, keys, kb, vb, seed, warm, duration, deadline, retries, pause, leader;
    int64_t start = 0;
    std::vector<std::pair<int,uint64_t>> confirmed;
    std::vector<int> offsets;
    std::atomic<bool> failed{false};

    explicit Driver(const Config& c) :
        dir(c.args.at("output")), workload(c.args.at("workload")),
        clients(c.number("clients",1,128)), keys(c.number("keys",1,100000000)),
        kb(c.number("key-bytes",10,256)), vb(c.number("value-bytes",1,65536)),
        seed(c.number("seed",0,1000000000)), warm(c.number("warmup-sec",0,3600)),
        duration(c.number("duration-sec",1,3600)), deadline(c.number("deadline-ms",1,30000)),
        retries(c.number("max-retries",0,100)), pause(c.number("pause-us",0,1000000)),
        leader(c.number("leader",1,3)-1) {
        if (c.args.at("mode") != "closed" || dir.empty() ||
            (workload != "put" && workload != "get" && workload != "mixed" &&
             workload != "prefill" && workload != "fault" && workload != "verify"))
            throw std::runtime_error("invalid mode, workload or output");
        offsets.assign(clients, 0);
        if (!c.args.at("resume").empty()) {
            std::istringstream input(c.args.at("resume"));
            for (int& n : offsets) {
                if (workload != "prefill" || !(input >> n) || n < 0 || n > (keys+clients-1)/clients)
                    throw std::runtime_error("invalid prefill offsets");
            }
            std::string extra;
            if (input >> extra) throw std::runtime_error("extra offsets");
        }
        if (workload == "verify") {
            std::ifstream in(c.args.at("verify"));
            int key;
            uint64_t revision;
            while (in >> key >> revision) {
                confirmed.emplace_back(key, revision);
                std::string extra;
                std::getline(in, extra);
            }
            if (!in.eof() || confirmed.empty()) throw std::runtime_error("invalid confirmation file");
        }
        if (bthread_setconcurrency(c.number("threads",4,128))) throw std::runtime_error("threads");
        std::istringstream input(c.args.at("nodes"));
        brpc::ChannelOptions opts;
        opts.max_retry = 0;
        std::string address;
        for (auto& ch : channels)
            if (!std::getline(input,address,',') || ch.Init(address.c_str(), &opts))
                throw std::runtime_error("expected three addresses in node ID order");
        if (std::getline(input,address,',')) throw std::runtime_error("extra address");
        if (!fs::create_directories(dir)) throw std::runtime_error("output exists");
        auto config = file(dir/"config.json");
        config << "{";
        for (const auto& [k,v] : c.args) config << "\"" << k << "\":\"" << v << "\",";
        config << "\"clock\":\"monotonic_us\"}\n";
        config.close();
    }

    void worker(int id, Metrics& stats) {
        const bool fill = workload == "prefill", verify = workload == "verify", fault = workload == "fault";
        auto errors = file(dir/("errors-" + std::to_string(id)));
        auto ack = file(dir/("ack-" + std::to_string(id)));
        int node = leader, epoch = 0;
        uint64_t seq = offsets[id];
        std::mt19937_64 random(seed + id);
        const auto end = start + duration * 1000000LL;
        for (int64_t i = id + int64_t(offsets[id])*clients; !failed.load(); i += clients) {
            if ((fill && i >= keys) || (verify && i >= static_cast<int64_t>(confirmed.size()))) break;
            if (!fill && !verify && now() >= end) break;
            const bool write = !verify && workload != "get" && (workload != "mixed" || random()%5 == 0);
            const auto key = verify ? confirmed[i].first : (fill || fault ? i : random()%keys);
            if (key >= static_cast<uint64_t>(keys)) throw std::runtime_error("key range exhausted");
            Request req;
            const auto digits = std::to_string(key);
            req.set_key(std::string(kb - digits.size(), '0') + digits);
            req.set_op(write ? Request::OP_PUT : Request::OP_GET);
            if (write) {
                req.set_client_id(workload + "-" + std::to_string(id) + "-" + std::to_string(epoch));
                req.set_request_id(++seq);
                req.set_value(payload(vb, (uint64_t(seed) << 32) + i));
            }
            const auto begin = now();
            Reply reply;
            Second counters;
            bool uncertain = false;
            unsigned visited = 0;
            for (int attempt = 0; ; ++attempt) {
                const auto remaining = deadline * 1000LL - (now() - begin);
                if (remaining <= 0) {
                    reply.Clear();
                    reply.set_status(Reply::TIMEOUT);
                    break;
                }
                if (attempt) ++counters.retries;
                visited |= 1U << node;
                brpc::Controller ctl;
                ctl.set_timeout_ms((remaining + 999)/1000);
                statekv::v4::KVService_Stub stub(&channels[node]);
                reply.Clear();
                if (write) stub.Mutate(&ctl, &req, &reply, nullptr);
                else stub.Read(&ctl, &req, &reply, nullptr);
                if (ctl.Failed()) {
                    reply.Clear();
                    reply.set_status(ctl.ErrorCode() == brpc::ERPCTIMEDOUT ? Reply::TIMEOUT : Reply::UNAVAILABLE);
                }
                auto s = reply.status();
                if (s == Reply::OK) break;
                counters.busy += s == Reply::BUSY;
                counters.redirects += s == Reply::NOT_LEADER;
                counters.rpc_timeouts += s == Reply::TIMEOUT;
                uncertain |= write && (s == Reply::TIMEOUT || s == Reply::UNAVAILABLE);
                errors << "{\"us\":" << now() << ",\"client\":\"" << req.client_id()
                       << "\",\"request\":" << seq << ",\"key\":" << key << ",\"attempt\":" << attempt
                       << ",\"leader_hint\":" << reply.leader_hint() << ",\"node\":" << node+1 << ",\"status\":\"" << Reply::Status_Name(s) << "\"}\n";
                if (s != Reply::BUSY && s != Reply::TIMEOUT && s != Reply::UNAVAILABLE &&
                    s != Reply::NOT_LEADER) break;
                const auto left = deadline * 1000LL - (now() - begin);
                const auto route = redirect(node, reply.leader_hint(), visited, attempt, left);
                node = route.node;
                if (attempt == retries) break;
                const auto delay = s == Reply::NOT_LEADER ? route.delay_us : std::min(5000LL, left);
                if (delay > 0) std::this_thread::sleep_for(microseconds(delay));
                if (visited == 7) visited = 0;
            }
            const auto done = now();
            const bool ok = reply.status() == Reply::OK;
            counters.timeout = reply.status() == Reply::TIMEOUT;
            counters.unknown = uncertain && !ok;
            stats.finish(begin-start, done-start, write, ok, counters);
            if (ok && (!reply.revision() || (!write && reply.value().size() != size_t(vb))))
                throw std::runtime_error("bad response");
            if (fault && ok) ack << key << ' ' << reply.revision() << ' ' << done << ' ' << node+1 << '\n';
            if (verify && (!ok || reply.revision() != confirmed[i].second ||
                           reply.value() != payload(vb, (uint64_t(seed)<<32) + key)))
                throw std::runtime_error("confirmed write mismatch " + digits);
            if (!ok && (fill || reply.status() == Reply::INVALID || reply.status() == Reply::STALE_REQUEST ||
                        reply.status() == Reply::NOT_FOUND || reply.status() == Reply::CONFLICT))
                throw std::runtime_error("unexpected result " + Reply::Status_Name(reply.status()));
            // Retire unresolved sequences instead of jumping over an unknown write.
            if (!ok && write) { ++epoch; seq = 0; }
            if (pause) std::this_thread::sleep_for(microseconds(pause));
        }
        ack.close();
        errors.close();
    }

    void report(const Metrics& stats) {
        auto timeline = file(dir/"timeline.csv");
        timeline << "second,started,completed_ok,failed,timeout,unknown,retries,redirects,busy,rpc_timeouts\n";
        int i = 0;
        Second total;
        for (const auto& s : stats.seconds) {
            total.add(s);
            timeline << i++ << ',' << s.started << ',' << s.completed_ok << ',' << s.failed << ','
                     << s.timeout << ',' << s.unknown << ',' << s.retries << ',' << s.redirects << ','
                     << s.busy << ',' << s.rpc_timeouts << '\n';
        }
        timeline.close();
        auto out = file(dir/"summary.json");
        auto hdr = file(dir/"latency.hdr");
        out << "{\"start_us\":" << start << ",\"started\":" << total.started
            << ",\"completed_ok\":" << total.completed_ok << ",\"failed\":" << total.failed
            << ",\"unknown\":" << total.unknown << ",\"timeouts\":" << total.timeout
            << ",\"qps\":" << double(total.completed_ok)/duration;
        const char* tags[] = {"get_all","get_ok","put_all","put_ok"};
        for (int j = 0; j < 4; ++j) {
            const auto& h = stats.latency[j];
            out << ",\"" << tags[j] << "\":{\"count\":" << h.data->total_count
                << ",\"p50\":" << h.percentile(50) << ",\"p95\":" << h.percentile(95)
                << ",\"p99\":" << h.percentile(99) << ",\"p999\":" << h.percentile(99.9) << "}";
            hdr << "Tag=" << tags[j] << ",0.000," << duration << ".000," << hdr_max(h.data.get())
                << "," << h.encoded() << '\n';
        }
        out << "}\n";
        out.close();
        hdr.close();
        for (std::string prefix : {"errors", "ack"}) {
            auto merged = file(dir/(prefix == "errors" ? "errors.jsonl" : "confirmed.csv"));
            for (int n = 0; n < clients; ++n) {
                const auto path = dir/(prefix + "-" + std::to_string(n));
                std::ifstream in(path);
                std::string line;
                while (std::getline(in,line)) merged << line << '\n';
                if (!in.eof()) throw std::runtime_error("reading worker output");
                fs::remove(path);
            }
            merged.close();
        }
    }

    void run() {
        std::vector<Metrics> metrics;
        for (int i = 0; i < clients; ++i) metrics.emplace_back(duration);
        std::vector<std::thread> pool;
        start = now() + warm * 1000000LL;
        auto clock = file(dir/"clock");
        clock << start << '\n';
        clock.close();
        try {
            for (int i = 0; i < clients; ++i) pool.emplace_back([&,i] {
                try { worker(i, metrics[i]); }
                catch (const std::exception& e) {
                    failed.store(true);
                    std::cerr << e.what() << '\n';
                }
            });
        } catch (...) {
            failed.store(true);
            for (auto& t : pool) t.join();
            throw;
        }
        for (auto& t : pool) t.join();
        Metrics total(duration);
        for (auto& m : metrics) total.merge(m);
        report(total);
        if (failed.load()) throw std::runtime_error("benchmark aborted");
    }
};
} // namespace

int main(int argc, char** argv) try {
    Config c;
    c.parse(argc,argv);
    Driver(c).run();
    return 0;
} catch (const std::exception& ex) {
    std::cerr << ex.what() << '\n';
    return 1;
}
