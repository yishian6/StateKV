#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>

#include <boost/asio/post.hpp>
#include <boost/asio/thread_pool.hpp>
#include <brpc/channel.h>
#include <brpc/closure_guard.h>
#include <brpc/server.h>
#include <rocksdb/db.h>
#include "probe.pb.h"

void probeRaft(int port);

namespace {
using namespace statekv::m0;

void check(const rocksdb::Status& status) {
    if (!status.ok()) {
        throw std::runtime_error(status.ToString());
    }
}

// M0 only. Verify persistence and closure lifetime without involving the production KV protocol.
class Writer final : public Probe {
public:
    explicit Writer(rocksdb::DB& db) : db_(db) {}
    ~Writer() override { worker_.join(); }

    std::promise<void> rejected;
    std::promise<void> pending;
    std::promise<void> resume;

    void Write(google::protobuf::RpcController*, const WriteRequest* request, WriteReply* reply,
               google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done);
        if (request->key().empty()) {
            reply->set_code(WriteReply::INVALID);
            rejected.set_value();
            return;
        }
        guard.release();
        boost::asio::post(worker_, [this, command = *request, reply, done] {
            brpc::ClosureGuard completion(done);
            resume.get_future().wait();
            rocksdb::WriteOptions options;
            options.sync = true;
            rocksdb::WriteBatch batch;
            const bool ok = batch.Put(command.key(), command.value()).ok() &&
                            batch.Put("dedup", "result-1").ok() &&
                            batch.Put("progress", "1").ok() && db_.Write(options, &batch).ok();
            reply->set_code(ok ? WriteReply::OK : WriteReply::WRITE_FAILED);
        });
        // Stop may race the submitter if the worker signals before post returns.
        pending.set_value();
    }

private:
    rocksdb::DB& db_;
    boost::asio::thread_pool worker_{1};
};

// Each call owns its buffers through completion, including during Stop/Join.
class Call final : public google::protobuf::Closure {
public:
    void start(Probe_Stub& stub, const std::string& key, bool readOnly) {
        request_.set_key(key);
        request_.set_value(readOnly ? "forbidden" : "persisted");
        stub.Write(&controller_, &request_, &reply_, this);
    }
    void Run() override { finished_.set_value(); }

    void verify(WriteReply::Code expected) {
        ready_.get();
        brpc::Join(controller_.call_id());
        if (controller_.Failed() || reply_.code() != expected) {
            throw std::runtime_error("unexpected RPC result: " + controller_.ErrorText());
        }
        std::cout << "RPC " << WriteReply::Code_Name(reply_.code()) << std::endl;
    }

private:
    brpc::Controller controller_;
    WriteRequest request_;
    WriteReply reply_;
    std::promise<void> finished_;
    std::future<void> ready_ = finished_.get_future();
};

void loopback(rocksdb::DB& db, bool readOnly) {
    Call invalid;
    Call write;
    Writer writer(db);
    brpc::Server server;
    brpc::ServerOptions options;
    options.has_builtin_services = false;
    if (server.AddService(&writer, brpc::SERVER_DOESNT_OWN_SERVICE) != 0 ||
        server.Start("127.0.0.1:0", &options) != 0) {
        throw std::runtime_error("cannot start brpc loopback");
    }
    brpc::Channel channel;
    brpc::ChannelOptions config;
    config.max_retry = 0;
    config.timeout_ms = 3000;
    if (channel.Init(server.listen_address(), &config) != 0) {
        throw std::runtime_error("cannot initialize channel");
    }
    Probe_Stub stub(&channel);
    invalid.start(stub, "", readOnly);
    invalid.verify(WriteReply::INVALID);
    writer.rejected.get_future().get();
    // Keep one RPC in flight until the server has stopped accepting new requests.
    write.start(stub, "data", readOnly);
    const auto pending = writer.pending.get_future().wait_for(std::chrono::seconds(2));
    const int stopped = server.Stop(0);
    writer.resume.set_value();
    const int joined = server.Join();
    write.verify(readOnly ? WriteReply::WRITE_FAILED : WriteReply::OK);
    if (pending != std::future_status::ready || stopped != 0 || joined != 0) {
        throw std::runtime_error("brpc shutdown failed");
    }
}
}  // namespace

int main(int argc, char** argv) {
    try {
        const bool write = argc == 4 && std::string(argv[1]) == "write";
        if (!write && !(argc == 3 && std::string(argv[1]) == "reopen")) {
            throw std::invalid_argument("expected write DIR PORT or reopen DIR");
        }
        rocksdb::Options options;
        options.create_if_missing = write;
        options.error_if_exists = write;
        std::unique_ptr<rocksdb::DB> db;
        if (write) {
            check(rocksdb::DB::Open(options, argv[2], &db));
            probeRaft(std::stoi(argv[3]));
        } else {
            check(rocksdb::DB::OpenForReadOnly(options, argv[2], &db));
        }
        loopback(*db, !write);
        if (!write) {
            for (const auto& item : {std::pair{"data", "persisted"}, {"dedup", "result-1"},
                                     {"progress", "1"}}) {
                std::string value;
                check(db->Get({}, item.first, &value));
                if (value != item.second) {
                    throw std::runtime_error(std::string("unexpected value for ") + item.first);
                }
            }
            std::cout << "verified data, dedup and progress after process restart\n";
        }
        check(db->Close());
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
