// 进程退出、系统调用错误与丢弃未同步写的断电模型。
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <stdexcept>
#include <sys/stat.h>
#include <cerrno>
#include <sys/wait.h>
#include <unistd.h>
#include <gtest/gtest.h>
#include "support/temp_dir.h"
#include "wal/segmented_wal.h"
#include "wal/group_commit.h"

namespace {
using namespace statekv;
enum class Operation { Append, Replace, Compact, Prepared, Install, Pack, Batch, PlainAppend };
enum Exit { BeforePublish = 40, Published, Rejected, Finished, Unexpected };
thread_local int pread_count = 0;
thread_local int pwrite_count = 0;
thread_local int sync_count = 0;
struct SyncGate {
    std::promise<void> entered;
    std::promise<void> release;
};
thread_local SyncGate* prepare_gate = nullptr;
SyncGate* gate = nullptr;  // 仅在写线程创建前设置，join 后清除。
int remaining = 0;
bool inject_error = false;
bool published = false;

// 单次变更期间以 inode 区分同名清单的不同版本。文件同步只提交内容，
// 目录同步只提交名字与 inode 的对应关系。未同步写入在每个断电点全部丢弃。
namespace fs = std::filesystem;
using Image = std::map<std::string, std::string>;
struct Cut {
    Image image;
    bool manifest_synced;
    bool append_synced;
};

class PowerModel {
public:
    explicit PowerModel(const std::string& dir) : dir_(dir) {
        syncNames();
        for (const auto& item : names_) contents_[item.second] = read(dir_ / item.first);
    }

    void observe(int fd, bool rename, bool data_only) {
        if (rename) renamed_ = true;
        if (fd >= 0) {
            struct stat info {};
            if (::fstat(fd, &info) != 0) throw std::runtime_error("fstat");
            if (S_ISDIR(info.st_mode)) {
                syncNames();
                manifest_synced_ = renamed_;
            } else {
                contents_[info.st_ino] = read("/proc/self/fd/" + std::to_string(fd));
                if (data_only) append_synced_ = true;
            }
        }
        Image image;
        for (const auto& item : names_) image[item.first] = contents_[item.second];
        cuts.push_back({std::move(image), manifest_synced_, append_synced_});
    }

    std::vector<Cut> cuts;
private:
    static std::string read(const fs::path& path) {
        std::ifstream in(path, std::ios::binary);
        if (!in) throw std::runtime_error("open image");
        std::string bytes(std::istreambuf_iterator<char>{in}, {});
        if (in.bad()) throw std::runtime_error("read image");
        return bytes;
    }
    void syncNames() {
        names_.clear();
        for (const auto& file : fs::directory_iterator(dir_)) {
            struct stat info {};
            if (::stat(file.path().c_str(), &info) != 0) throw std::runtime_error("stat");
            names_[file.path().filename().string()] = info.st_ino;
        }
    }
    fs::path dir_;
    std::map<std::string, ino_t> names_;
    std::map<ino_t, std::string> contents_;
    bool renamed_ = false;
    bool manifest_synced_ = false;
    bool append_synced_ = false;
};

thread_local PowerModel* model = nullptr;
struct Observe {
    explicit Observe(PowerModel& current) { model = &current; }
    ~Observe() { model = nullptr; }
};

template<class F>
auto intercept(F call, int error, bool publishing = false, int sync_fd = -1, bool data_only = false) {
    if (model) {
        const auto result = call();
        if (result >= 0) model->observe(sync_fd, publishing, data_only);
        return result;
    }
    if (!remaining) return call();
    const bool hit = --remaining == 0;
    if (hit && inject_error) {
        errno = error;
        return static_cast<decltype(call())>(-1);
    }
    const auto result = call();
    if (result < 0) ::_exit(Unexpected);
    if (publishing) published = true;
    if (hit) ::_exit(published ? Published : BeforePublish);
    return result;
}
}  // namespace

extern "C" {
ssize_t __real_pread(int, void*, size_t, off_t);
ssize_t __wrap_pread(int fd, void* data, size_t size, off_t offset) {
    ++pread_count;
    return __real_pread(fd, data, size, offset);
}
ssize_t __real_pwrite(int, const void*, size_t, off_t);
ssize_t __real_write(int, const void*, size_t);
int __real_fsync(int);
int __real_fdatasync(int);
int __real_rename(const char*, const char*);
int __real_unlink(const char*);
ssize_t __wrap_pwrite(int fd, const void* p, size_t n, off_t off) {
    ++pwrite_count;
    return intercept([&] { return __real_pwrite(fd, p, n, off); }, ENOSPC);
}
ssize_t __wrap_write(int fd, const void* p, size_t n) {
    return intercept([&] { return __real_write(fd, p, n); }, ENOSPC);
}
int __wrap_fsync(int fd) {
    if (prepare_gate) {
        auto* current = prepare_gate;
        prepare_gate = nullptr;
        current->entered.set_value();
        current->release.get_future().wait();
    }
    return intercept([&] { return __real_fsync(fd); }, EIO, false, fd);
}
int __wrap_fdatasync(int fd) {
    ++sync_count;
    if (gate) {
        gate->entered.set_value();
        gate->release.get_future().wait();
        errno = EIO;
        return -1;
    }
    return intercept([&] { return __real_fdatasync(fd); }, EIO, false, fd, true);
}
int __wrap_rename(const char* from, const char* to) {
    return intercept([&] { return __real_rename(from, to); }, EIO, true);
}
int __wrap_unlink(const char* name) {
    return intercept([&] { return __real_unlink(name); }, EIO);
}
}

namespace {
using namespace statekv;

Status mutate(SegmentedWal& wal, Operation op) {
    switch (op) {
        case Operation::Batch:
            return wal.appendBatch({{1, 1, "7"}, {1, 1, "8"}, {1, 1, "9"}}).status();
        case Operation::PlainAppend:
        case Operation::Append: return wal.append({1, 1, "7"});
        case Operation::Replace: return wal.writeAt(4, {2, 1, "4"});
        case Operation::Install: return wal.installSnapshotBoundary(9, 3);
        case Operation::Prepared: {
            const auto status = wal.prepareCompact(3);
            return status == Status::Ok ? wal.compact(3) : status;
        }
        case Operation::Compact: return wal.compact(3);
        case Operation::Pack: return wal.replaceSuffix(4, {{2, 1, "4"}, {2, 1, "5"}});
    }
    return Status::InvalidRequest;
}

void exercise(Operation op, bool error) {
    for (int point = 1; point <= 100; ++point) {
        SCOPED_TRACE(point);
        test::TempDir root;
        SegmentedWal::Options options;
        options.directory = root.path();
        options.cluster_id = "fault-test";
        options.node_id = 1;
        options.segment_size = op == Operation::Prepared ? 4096 : 110;
        bool fatal = false;
        options.on_failure = [&] { fatal = true; };
        {
            auto initial = SegmentedWal::open(options);
            ASSERT_EQ(initial.status(), Status::Ok);
            for (int i = 1; i <= 6; ++i) {
                ASSERT_EQ(initial.value()->append({1, 1, std::to_string(i)}), Status::Ok);
            }
        }
        const auto pid = ::fork();
        ASSERT_GE(pid, 0);
        if (pid == 0) {
            auto opened = SegmentedWal::open(options);
            if (opened.status() != Status::Ok) ::_exit(Unexpected);
            auto& wal = *opened.value();
            inject_error = error;
            remaining = point;
            const auto result = mutate(wal, op);
            if (remaining > 0) ::_exit(result == Status::Ok ? Finished : Unexpected);
            const bool stopped = result != Status::Ok && fatal && wal.failed() &&
                wal.append({3, 1, "unexpected"}) != Status::Ok;
            ::_exit(stopped ? Rejected : Unexpected);
        }
        int status = 0;
        ASSERT_EQ(::waitpid(pid, &status, 0), pid);
        ASSERT_TRUE(WIFEXITED(status));
        const auto code = WEXITSTATUS(status);
        if (code == Finished) {
            ASSERT_GT(point, 1);
            return;
        }
        if (error) {
            ASSERT_EQ(code, Rejected);
        } else {
            ASSERT_TRUE(code == Published || code == BeforePublish);
        }
        auto opened = SegmentedWal::open(options);
        ASSERT_EQ(opened.status(), Status::Ok);
        const auto& wal = *opened.value();
        const bool changed = wal.startIndex() != 1 || wal.nextIndex() != 7;
        if (!error && op != Operation::Append && op != Operation::Batch) {
            ASSERT_EQ(changed, code == Published);
        }
        if (changed && op == Operation::Install) {
            ASSERT_EQ(wal.startIndex(), 10U);
            ASSERT_EQ(wal.nextIndex(), 10U);
            ASSERT_EQ(wal.termAt(9).value(), 3U);
            continue;
        }
        const Index end = op == Operation::Append ? 8 : op == Operation::Replace ? 5 :
                          op == Operation::Pack ? 6 : 7;
        ASSERT_EQ(wal.startIndex(), changed && (op == Operation::Compact || op == Operation::Prepared) ? 4U : 1U);
        if (op == Operation::Batch) {
            ASSERT_TRUE(wal.nextIndex() == 7 || wal.nextIndex() == 9 || wal.nextIndex() == 10);
        } else {
            ASSERT_EQ(wal.nextIndex(), changed ? end : 7U);
        }
        for (Index i = wal.startIndex(); i < wal.nextIndex(); ++i) {
            const auto entry = wal.entryAt(i);
            ASSERT_EQ(entry.status(), Status::Ok);
            const bool replaced = changed && i >= 4 &&
                (op == Operation::Replace || op == Operation::Pack);
            EXPECT_EQ(entry.value().term, replaced ? 2U : 1U);
            EXPECT_EQ(entry.value().payload, std::to_string(i));
        }
    }
    FAIL() << "fault iteration limit";
}

TEST(WalFault, PublicationAndFailStop) {
    for (auto op : {Operation::Append, Operation::Replace, Operation::Compact, Operation::Prepared,
                    Operation::Install, Operation::Pack, Operation::Batch}) {
        SCOPED_TRACE(static_cast<int>(op));
        exercise(op, false);
        exercise(op, true);
    }
}

TEST(WalFault, LoseUnsyncedDataAndDirectoryEntries) {
    std::size_t checked = 0;
    for (auto op : {Operation::Append, Operation::Replace, Operation::Compact, Operation::Prepared,
                    Operation::Install, Operation::Pack, Operation::Batch,
                    Operation::PlainAppend}) {
        SCOPED_TRACE(static_cast<int>(op));
        test::TempDir live;
        SegmentedWal::Options options;
        options.directory = live.path();
        options.cluster_id = "power";
        options.node_id = 1;
        options.segment_size = (op == Operation::PlainAppend || op == Operation::Prepared) ? 4096 : 110;
        auto opened = SegmentedWal::open(options);
        ASSERT_EQ(opened.status(), Status::Ok);
        for (int i = 1; i <= 6; ++i) {
            ASSERT_EQ(opened.value()->append({1, 1, std::to_string(i)}), Status::Ok);
        }
        PowerModel disk(live.path());
        {
            Observe trace(disk);
            ASSERT_EQ(mutate(*opened.value(), op), Status::Ok);
        }
        const bool append = op == Operation::Append || op == Operation::PlainAppend ||
                            op == Operation::Batch;
        ASSERT_FALSE(disk.cuts.empty());
        ASSERT_EQ(disk.cuts.back().manifest_synced, op != Operation::PlainAppend);
        ASSERT_EQ(disk.cuts.back().append_synced, append);
        bool saw_old = false;
        for (const auto& cut : disk.cuts) {
            SCOPED_TRACE(++checked);
            test::TempDir restored;
            for (const auto& file : cut.image) {
                std::ofstream out(fs::path(restored.path()) / file.first, std::ios::binary);
                out << file.second;
                out.close();
                ASSERT_TRUE(out.good());
            }
            options.directory = restored.path();
            auto reboot = SegmentedWal::open(options);
            ASSERT_EQ(reboot.status(), Status::Ok);
            const auto& wal = *reboot.value();
            const bool changed = append ? cut.append_synced : cut.manifest_synced;
            saw_old |= !changed;
            if (changed && op == Operation::Install) {
                ASSERT_EQ(wal.startIndex(), 10U);
                ASSERT_EQ(wal.nextIndex(), 10U);
                ASSERT_EQ(wal.termAt(9).value(), 3U);
                continue;
            }
            const Index end = append ? 8 : op == Operation::Replace ? 5 :
                              op == Operation::Pack ? 6 : 7;
            ASSERT_EQ(wal.startIndex(), changed && (op == Operation::Compact || op == Operation::Prepared) ? 4U : 1U);
            if (op == Operation::Batch) {
                if (!cut.append_synced) ASSERT_EQ(wal.nextIndex(), 7U);
                else ASSERT_TRUE(wal.nextIndex() == 9 || wal.nextIndex() == 10);
                if (&cut == &disk.cuts.back()) { ASSERT_EQ(wal.nextIndex(), 10U); }
            } else {
                ASSERT_EQ(wal.nextIndex(), changed ? end : 7U);
            }
            for (Index i = wal.startIndex(); i < wal.nextIndex(); ++i) {
                auto item = wal.entryAt(i);
                ASSERT_EQ(item.status(), Status::Ok);
                const bool replaced = changed && i >= 4 &&
                    (op == Operation::Replace || op == Operation::Pack);
                EXPECT_EQ(item.value().term, replaced ? 2U : 1U);
                EXPECT_EQ(item.value().payload, std::to_string(i));
            }
        }
        EXPECT_TRUE(saw_old);
    }
    RecordProperty("power_cuts", static_cast<int>(checked));
}
}  // namespace

TEST(WalFault, RewriteGroupsRecordsAndPreservesOffsets) {
    using namespace statekv;
    test::TempDir root;
    SegmentedWal::Options options;
    options.directory = root.path();
    options.cluster_id = "rewrite";
    options.node_id = 1;
    options.segment_size = 1024 * 1024;
    std::vector<WalEntry> batch(32, {1, 1, "record"});
    batch.push_back({2, 1, std::string(SegmentedWal::kGroupBytes, 'x')});
    batch.push_back({3, 1, "tail"});
    {
        auto opened = SegmentedWal::open(options);
        ASSERT_EQ(opened.status(), Status::Ok);
        pwrite_count = 0;
        ASSERT_EQ(opened.value()->replaceSuffix(1, batch), Status::Ok);
        EXPECT_EQ(pwrite_count, 4);  // 段头、小记录组、超限单条、尾组。
        EXPECT_EQ(opened.value()->entryAt(34).value().payload, "tail");
    }
    auto reopened = SegmentedWal::open(options);
    ASSERT_EQ(reopened.status(), Status::Ok);
    for (Index i = 1; i <= batch.size(); ++i) {
        auto record = reopened.value()->entryAt(i);
        ASSERT_EQ(record.status(), Status::Ok);
        EXPECT_EQ(record.value().payload, batch[i - 1].payload);
        EXPECT_EQ(record.value().term, batch[i - 1].term);
    }
}

TEST(WalFault, BatchSyncCountAndFailedSync) {
    statekv::test::TempDir root;
    statekv::SegmentedWal::Options options;
    options.directory = root.path();
    options.cluster_id = "batch";
    options.node_id = 1;
    auto opened = statekv::SegmentedWal::open(options);
    ASSERT_EQ(opened.status(), statekv::Status::Ok);
    auto& wal = *opened.value();
    const std::vector<statekv::WalEntry> batch(32, {1, 1, "record"});
    sync_count = 0;
    ASSERT_EQ(wal.appendBatch(batch).status(), statekv::Status::Ok);
    EXPECT_EQ(sync_count, 1);
    inject_error = true;
    remaining = 2;  // pwrite succeeds, fdatasync fails.
    const auto result = wal.appendBatch(batch);
    remaining = 0;
    inject_error = false;
    EXPECT_EQ(result.status(), statekv::Status::Unavailable);
    EXPECT_EQ(wal.nextIndex(), 33U);
    EXPECT_TRUE(wal.failed());
    EXPECT_EQ(wal.appendBatch(batch).status(), statekv::Status::Unavailable);
}

TEST(WalFault, NoEarlyReplyAndRejectWaitingAfterSyncFailure) {
    using namespace statekv;
    test::TempDir root;
    SegmentedWal::Options options;
    options.directory = root.path();
    options.cluster_id = "gate";
    options.node_id = 1;
    auto opened = SegmentedWal::open(options);
    ASSERT_EQ(opened.status(), Status::Ok);
    SyncGate block;
    gate = &block;
    GroupCommitWriter writer(std::move(opened).value());
    auto first = writer.submit({1, 1, "first"});
    block.entered.get_future().wait();
    EXPECT_EQ(first.wait_for(std::chrono::seconds(0)), std::future_status::timeout);
    std::vector<std::future<StatusOr<Index>>> waiting;
    for (int i = 0; i < 128; ++i) waiting.push_back(writer.submit({1, 1, "pending"}));
    EXPECT_EQ(writer.submit({1, 1, "overflow"}).get().status(), Status::Busy);
    block.release.set_value();
    writer.close();
    gate = nullptr;
    EXPECT_EQ(first.get().status(), Status::Unavailable);
    for (auto& reply : waiting) EXPECT_EQ(reply.get().status(), Status::Unavailable);
}

TEST(WalFault, CompactionReadsContiguousBlocks) {
    using namespace statekv;
    test::TempDir root;
    SegmentedWal::Options options;
    options.directory = root.path();
    options.cluster_id = "scan";
    options.node_id = 1;
    options.segment_size = 8 * 1024 * 1024;
    auto opened = SegmentedWal::open(options);
    ASSERT_EQ(opened.status(), Status::Ok);
    auto& wal = *opened.value();
    std::vector<WalEntry> records(15000, {1, 1, std::string(256, 'v')});
    ASSERT_EQ(wal.replaceSuffix(1, records), Status::Ok);
    pread_count = 0;
    ASSERT_EQ(wal.entries(1, 15001).status(), Status::Ok);
    ASSERT_EQ(wal.compact(10000), Status::Ok);
    EXPECT_LE(pread_count, 24);
    EXPECT_EQ(wal.startIndex(), 10001U);
    EXPECT_EQ(wal.nextIndex(), 15001U);
}

TEST(WalFault, PreparedCutoverOnlyCopiesConcurrentTail) {
    using namespace statekv;
    test::TempDir root;
    SegmentedWal::Options options;
    options.directory = root.path();
    options.cluster_id = "prepare";
    options.node_id = 1;
    {
        auto opened = SegmentedWal::open(options);
        ASSERT_EQ(opened.status(), Status::Ok);
        auto& wal = *opened.value();
        ASSERT_EQ(wal.replaceSuffix(1, std::vector<WalEntry>(5010, {1, 1, std::string(320, 'x')})),
                  Status::Ok);
        ASSERT_EQ(wal.prepareCompact(10), Status::Ok);
        ASSERT_EQ(wal.startIndex(), 1U);
        ASSERT_EQ(wal.append({2, 1, "tail"}), Status::Ok);
        pread_count = pwrite_count = 0;
        ASSERT_EQ(wal.compact(10), Status::Ok);
        EXPECT_EQ(pread_count, 1);
        EXPECT_EQ(pwrite_count, 1);
    }
    auto reopened = SegmentedWal::open(options);
    ASSERT_EQ(reopened.status(), Status::Ok);
    EXPECT_EQ(reopened.value()->startIndex(), 11U);
    EXPECT_EQ(reopened.value()->entryAt(5010).value().payload, std::string(320, 'x'));
    EXPECT_EQ(reopened.value()->entryAt(5011).value().payload, "tail");
}

TEST(WalFault, BackgroundSegmentSyncDoesNotBlockAppend) {
    using namespace statekv;
    using namespace std::chrono_literals;
    test::TempDir root;
    SegmentedWal::Options options;
    options.directory = root.path();
    options.cluster_id = "concurrent";
    options.node_id = 1;
    auto opened = SegmentedWal::open(options);
    ASSERT_EQ(opened.status(), Status::Ok);
    auto& wal = *opened.value();
    ASSERT_EQ(wal.appendBatch({{1, 1, "first"}, {1, 1, "second"}}).status(), Status::Ok);
    SyncGate barrier;
    auto entered = barrier.entered.get_future();
    auto stage = std::async(std::launch::async, [&] {
        prepare_gate = &barrier;
        return wal.prepareCompact(1);
    });
    EXPECT_EQ(entered.wait_for(5s), std::future_status::ready);
    auto append = std::async(std::launch::async, [&] { return wal.append({2, 1, "third"}); });
    EXPECT_EQ(append.wait_for(2s), std::future_status::ready);
    barrier.release.set_value();
    ASSERT_EQ(append.get(), Status::Ok);
    ASSERT_EQ(stage.get(), Status::Ok);
    EXPECT_EQ(wal.startIndex(), 1U);
    ASSERT_EQ(wal.compact(1), Status::Ok);
    EXPECT_EQ(wal.entryAt(3).value().payload, "third");
}

TEST(WalFault, PreparedCutoverKeepsAcknowledgedTailAcrossPowerCuts) {
    using namespace statekv;
    test::TempDir live;
    SegmentedWal::Options options;
    options.directory = live.path();
    options.cluster_id = "prepared-tail";
    options.node_id = 1;
    auto opened = SegmentedWal::open(options);
    ASSERT_EQ(opened.status(), Status::Ok);
    auto& wal = *opened.value();
    ASSERT_EQ(wal.appendBatch({{1, 1, "base"}, {1, 1, "kept"}}).status(), Status::Ok);
    PowerModel disk(live.path());
    {
        Observe trace(disk);
        ASSERT_EQ(wal.prepareCompact(1), Status::Ok);
        ASSERT_EQ(wal.append({2, 1, "ack"}), Status::Ok);
        ASSERT_EQ(wal.compact(1), Status::Ok);
    }
    ASSERT_FALSE(disk.cuts.empty());
    EXPECT_TRUE(disk.cuts.back().manifest_synced);
    for (const auto& cut : disk.cuts) {
        if (!cut.append_synced) continue;
        test::TempDir restored;
        for (const auto& file : cut.image) {
            std::ofstream out(fs::path(restored.path()) / file.first, std::ios::binary);
            out << file.second;
            out.close();
            ASSERT_TRUE(out.good());
        }
        options.directory = restored.path();
        auto reboot = SegmentedWal::open(options);
        ASSERT_EQ(reboot.status(), Status::Ok);
        EXPECT_EQ(reboot.value()->startIndex(), cut.manifest_synced ? 2U : 1U);
        EXPECT_EQ(reboot.value()->entryAt(2).value().payload, "kept");
        EXPECT_EQ(reboot.value()->entryAt(3).value().payload, "ack");
    }
}
