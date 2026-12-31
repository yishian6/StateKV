#include "snapshot_store.h"
#include "snapshot_install.h"
#include "log_compaction.h"
#include <rocksdb/write_batch.h>
#include "snapshot_stream.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <vector>

#include "snapshot.pb.h"
#include "statekv/common/crc32c.h"
#include "statekv/common/unique_fd.h"

namespace statekv {
namespace {
namespace fs = std::filesystem;
using Manifest = v4::SnapshotManifest;
using Result = StatusOr<SnapshotBoundary>;
constexpr std::size_t kMaxManifest = 4 * 1024 * 1024;
constexpr std::size_t kMaxFiles = 16384;

bool syncDir(const fs::path& path) {
    UniqueFd fd(::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC));
    return fd && ::fsync(fd.get()) == 0;
}

bool validBoundary(const SnapshotBoundary& b) {
    return b.index && b.term && b.config_index && b.config_index <= b.index &&
           !b.config.empty() && b.config.size() <= 1024 * 1024;
}

// 目录名只允许本模块 mkdtemp 生成的形式。清单内的文件名只用于比较，不拼接路径。
bool generationName(const std::string& name) {
    return name.size() == 10 && name.compare(0, 4, "gen-") == 0 &&
           name.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789",
                                  4) == std::string::npos;
}

Status inventory(const fs::path& db, Manifest& manifest, bool publish) {
    if (!fs::is_directory(fs::symlink_status(db))) return Status::Corruption;
    std::vector<fs::path> files;
    for (const auto& entry : fs::directory_iterator(db)) {
        if (!fs::is_regular_file(entry.symlink_status()) || files.size() >= kMaxFiles)
            return Status::Corruption;
        files.push_back(entry.path());
    }
    std::sort(files.begin(), files.end());
    if (files.empty() || (!publish && files.size() != std::size_t(manifest.files_size())))
        return Status::Corruption;

    std::array<char, 65536> buffer;
    for (std::size_t i = 0; i < files.size(); ++i) {
        const auto& path = files[i];
        UniqueFd fd(::open(path.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC));
        if (!fd) return Status::Unavailable;
        std::uint64_t size = 0;
        std::uint32_t crc = 0;
        for (;;) {
            const auto n = ::read(fd.get(), buffer.data(), buffer.size());
            if (n < 0 && errno == EINTR) continue;
            if (n < 0) return Status::Unavailable;
            if (!n) break;
            size += n;
            crc = crc32cExtend(crc, {buffer.data(), static_cast<std::size_t>(n)});
        }
        if (publish) {
            if (::fsync(fd.get()) != 0) return Status::Unavailable;
            auto* file = manifest.add_files();
            file->set_name(path.filename().string());
            file->set_size(size);
            file->set_crc(crc);
        } else {
            const auto& file = manifest.files(static_cast<int>(i));
            if (file.name() != path.filename().string() || file.size() != size || file.crc() != crc)
                return Status::Corruption;
        }
    }
    return Status::Ok;
}

Status readManifest(const fs::path& path, Manifest& manifest) {
    UniqueFd fd(::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK));
    if (!fd) return errno == ENOENT ? Status::NotFound : Status::Unavailable;
    struct stat st{};
    if (::fstat(fd.get(), &st)) return Status::Unavailable;
    if (!S_ISREG(st.st_mode) || st.st_size <= 4 || st.st_size > off_t(kMaxManifest))
        return Status::Corruption;
    std::string data(st.st_size, '\0');
    std::size_t pos = 0;
    while (pos < data.size()) {
        const auto n = ::read(fd.get(), data.data() + pos, data.size() - pos);
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) return Status::Unavailable;
        if (!n) return Status::Corruption;
        pos += n;
    }
    std::uint32_t crc = 0;
    for (int i = 0; i < 4; ++i) {
        crc = (crc << 8) | static_cast<unsigned char>(data.back());
        data.pop_back();
    }
    if (crc != crc32c(data) || !manifest.ParseFromString(data)) return Status::Corruption;
    return Status::Ok;
}

Status commit(const fs::path& dir, const Manifest& manifest) {
    std::string data;
    if (manifest.ByteSizeLong() > kMaxManifest - 4 || !manifest.SerializeToString(&data))
        return Status::Unavailable;
    const auto crc = crc32c(data);
    for (int i = 0; i < 4; ++i) data.push_back(static_cast<char>(crc >> (8 * i)));
    auto tmp = (dir / "manifest-XXXXXX").string();
    UniqueFd fd(::mkstemp(tmp.data()));
    if (!fd) return Status::Unavailable;
    std::size_t pos = 0;
    while (pos < data.size()) {
        const auto n = ::write(fd.get(), data.data() + pos, data.size() - pos);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return Status::Unavailable;
        pos += n;
    }
    // rename 后目录同步失败时发布结果不确定，不能回删任一代。
    if (::fsync(fd.get()) || ::rename(tmp.c_str(), (dir / "MANIFEST").c_str()) ||
        !syncDir(dir)) return Status::Unavailable;
    return Status::Ok;
}
}  // namespace

Result SnapshotStore::loadLatest() const {
    Manifest m;
    return loadVerified(m);
}

Result SnapshotStore::loadVerified(Manifest& m,
        const KVStateMachine::CheckpointView* view) const try {
    const auto dir = fs::absolute(root_) / "snapshots";
    const auto type = fs::symlink_status(dir);
    if (type.type() == fs::file_type::not_found) return Result(Status::NotFound);
    if (!fs::is_directory(type)) return Result(Status::Corruption);
    auto status = readManifest(dir / "MANIFEST", m);
    if (status != Status::Ok) return Result(status);
    SnapshotBoundary b{m.index(), m.term(), m.config_index(), m.config(), {}};
    if (m.version() != 1 || m.cluster() != cluster_ || m.node() != node_ ||
        !generationName(m.generation()) || !validBoundary(b) ||
        b.index > (view ? view->index : machine_.appliedIndex()) || m.prefix().size() != b.prefix.size())
        return Result(Status::Corruption);
    std::memcpy(b.prefix.data(), m.prefix().data(), b.prefix.size());
    const auto gen = dir / m.generation();
    if (!fs::is_directory(fs::symlink_status(gen))) return Result(Status::Corruption);
    status = inventory(gen / "db", m, false);
    if (status != Status::Ok) return Result(status);
    status = view ? view->verify((gen / "db").string(), b.index, b.prefix)
                  : machine_.verifyCheckpoint((gen / "db").string(), b.index, b.prefix);
    if (status != Status::Ok) return Result(status);
    return Result(std::move(b));
} catch (const fs::filesystem_error&) {
    return Result(Status::Unavailable);
}

Status SnapshotStore::retire(const std::string& generation, const std::string& active_work) const try {
    if (!generationName(generation)) return Status::InvalidRequest;
    const auto dir = fs::absolute(root_) / "snapshots";
    Manifest current;
    const auto status = readManifest(dir / "MANIFEST", current);
    if (status != Status::Ok) return status;
    if (current.generation() == generation) return Status::Conflict;
    const auto path = dir / generation;
    if (!fs::is_directory(fs::symlink_status(path))) return Status::Corruption;
    if (fs::exists(fs::symlink_status(path / "work"))) {
        // 本地发布只切换发送代，不会切换活动库。旧版本未写代内清单的目录保守保留。
        if (generation == active_work || !generationName(active_work)) return Status::Ok;
        Manifest marker;
        if (readManifest(path / "MANIFEST", marker) != Status::Ok ||
            marker.version() != 1 || marker.generation() != generation ||
            marker.cluster() != cluster_ || marker.node() != node_ ||
            !marker.index() || marker.index() >= current.index()) return Status::Ok;
    }
    fs::remove_all(path);
    return syncDir(dir) ? Status::Ok : Status::Unavailable;
} catch (const fs::filesystem_error&) {
    return Status::Unavailable;
}

Status SnapshotStore::collectOnStartup(const std::string& verified_generation,
                                       const std::string& active_work) const try {
    const auto dir = fs::absolute(root_) / "snapshots";
    // 保留已核验的发送代。retire 删除每个候选前还会检查磁盘上的当前代。
    if (!generationName(verified_generation)) return Status::InvalidRequest;
    // 即使上次在 rename 后退出，也须先将当前目录项持久化再清理旧代。
    if (!syncDir(dir)) return Status::Unavailable;
    for (const auto& entry : fs::directory_iterator(dir)) {
        const auto name = entry.path().filename().string();
        if (name == verified_generation || name == active_work || !generationName(name) ||
            !fs::is_directory(entry.symlink_status())) continue;
        Manifest marker;
        if (readManifest(entry.path() / "MANIFEST", marker) != Status::Ok ||
            marker.generation() != name || marker.node() != node_ ||
            marker.cluster() != cluster_ || marker.version() != 1) continue;
        const auto removed = retire(name, active_work);
        if (removed != Status::Ok) return removed;
    }
    return Status::Ok;
} catch (const fs::filesystem_error&) {
    return Status::Unavailable;
}

StatusOr<SnapshotStore::Capture> SnapshotStore::capture(const SnapshotBoundary& b) try {
    using Captured = StatusOr<Capture>;
    if (!validBoundary(b) || !node_ || cluster_.empty()) return Captured(Status::InvalidRequest);
    if (b.index != machine_.appliedIndex() || b.prefix != machine_.appliedPrefix())
        return Captured(Status::Conflict);
    const auto dir = fs::absolute(root_) / "snapshots";
    fs::create_directory(dir);
    if (!syncDir(root_)) return Captured(Status::Unavailable);
    auto name = (dir / "gen-XXXXXX").string();
    if (!::mkdtemp(name.data())) return Captured(Status::Unavailable);
    auto view = machine_.captureCheckpoint(b.index, name + "/db");
    if (view.status() != Status::Ok) return Captured(view.status());
    Capture captured;
    captured.view_ = std::move(view).value();
    captured.boundary_ = b;
    captured.generation_ = fs::path(name).filename().string();
    return Captured(std::move(captured));
} catch (const fs::filesystem_error&) {
    return StatusOr<Capture>(Status::Unavailable);
}

Status SnapshotStore::publish(const SnapshotBoundary& b) {
    auto captured = capture(b);
    if (captured.status() != Status::Ok) return captured.status();
    Manifest manifest;
    return publishImpl(captured.value(), manifest, false, nullptr);
}

Status SnapshotStore::publishImpl(const Capture& captured, Manifest& m,
                                  bool automatic, SnapshotTimings* timings) try {
    using Clock = std::chrono::steady_clock;
    auto mark = Clock::now();
    const auto elapsed = [&mark] {
        const auto now = Clock::now();
        const auto us = std::chrono::duration_cast<std::chrono::microseconds>(now - mark).count();
        mark = now;
        return us;
    };
    SnapshotTimings phases;
    if (timings) phases.checkpoint_us = timings->checkpoint_us;
    const auto& b = captured.boundary_;
    const auto dir = fs::absolute(root_) / "snapshots";
    const auto gen = dir / captured.generation_;
    const auto db = gen / "db";
    Manifest previous;
    const auto old = loadVerified(previous, &captured.view_);
    phases.previous_us = elapsed();
    if (old.status() == Status::Ok) {
        const auto& prev = old.value();
        if (prev.index >= b.index || prev.term > b.term || prev.config_index > b.config_index ||
            (prev.config_index == b.config_index && prev.config != b.config)) {
            if (previous.generation() != captured.generation_) fs::remove_all(gen);
            return Status::Conflict;
        }
    } else if (old.status() != Status::NotFound) {
        return old.status();
    }

    auto status = captured.view_.verify(db.string(), b.index, b.prefix);
    phases.verify_us = elapsed();
    if (status != Status::Ok) return status;

    m.set_version(1);
    m.set_generation(gen.filename().string());
    m.set_cluster(cluster_);
    m.set_node(node_);
    m.set_index(b.index);
    m.set_term(b.term);
    m.set_config_index(b.config_index);
    m.set_config(b.config);
    m.set_prefix(b.prefix.data(), b.prefix.size());
    status = inventory(db, m, true);
    phases.inventory_us = elapsed();
    if (status != Status::Ok) return status;
    if (!syncDir(db) || !syncDir(gen) || !syncDir(dir)) return Status::Unavailable;
    // 代内清单只标记自动生成的目录归属，唯一发布点仍是外层 MANIFEST。
    if (automatic && commit(gen, m) != Status::Ok) return Status::Unavailable;
    status = commit(dir, m);
    phases.manifest_us = elapsed();
    if (timings) *timings = phases;
    return status;
} catch (const fs::filesystem_error&) {
    return Status::Unavailable;
}

namespace {
constexpr std::uint64_t kChunk = 64 * 1024;
constexpr std::uint64_t kMaxTransfer = 64ULL << 30;

bool matches(const nuraft::snapshot& s, const Manifest& m) {
    const auto& config = s.get_last_config();
    if (s.get_type() != nuraft::snapshot::logical_object || !config ||
        s.get_last_log_idx() != m.index() || s.get_last_log_term() != m.term() ||
        config->get_log_idx() != m.config_index()) return false;
    const auto bytes = config->serialize();
    return bytes && bytes->size() == m.config().size() &&
           !std::memcmp(bytes->data_begin(), m.config().data(), bytes->size());
}

// 对象 0 是清单。后续块的文件号与偏移由清单唯一决定，CRC 同时绑定清单和对象号。
std::uint32_t checksum(Index id, std::uint32_t tag, std::string_view payload) {
    char key[8];
    for (unsigned i = 0; i < 8; ++i) key[i] = static_cast<char>(id >> (8 * i));
    return crc32cExtend(crc32cExtend(tag, {key, sizeof key}), payload);
}

struct Block {
    fs::path path;
    std::uint64_t offset;
    std::size_t size;
};

Block locate(const Manifest& m, const std::vector<Index>& starts, Index id,
             const std::string& db) {
    const auto i = std::upper_bound(starts.begin(), starts.end(), id) - starts.begin() - 1;
    const auto& f = m.files(static_cast<int>(i));
    const auto offset = (id - starts[i]) * kChunk;
    return {fs::path(db) / f.name(), offset, std::min(kChunk, f.size() - offset)};
}

Status readBlock(const Block& b, std::string& out) {
    UniqueFd fd(::open(b.path.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK));
    struct stat st{};
    if (!fd || ::fstat(fd.get(), &st)) return Status::Unavailable;
    if (!S_ISREG(st.st_mode)) return Status::Corruption;
    out.resize(b.size);
    for (std::size_t pos = 0; pos < b.size;) {
        const auto n = ::pread(fd.get(), out.data() + pos, b.size - pos, b.offset + pos);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return Status::Unavailable;
        pos += n;
    }
    return Status::Ok;
}
}  // namespace

SnapshotStream::SnapshotStream(KVStateMachine::Options source, Index applied)
    : source_(std::move(source)), applied_(applied) {}

SnapshotStream::~SnapshotStream() {
    if (!staging_.empty()) {
        std::error_code ec;
        fs::remove_all(staging_, ec);
        if (ec) std::fprintf(stderr, "snapshot staging cleanup failed: %s\n", staging_.c_str());
    }
}

Status SnapshotStream::layout() {
    const auto& m = manifest_;
    if (m.version() != 1 || !generationName(m.generation()) || !m.node() ||
        m.cluster().empty() || !m.index() || !m.term() || !m.config_index() ||
        m.config_index() > m.index() || m.config().empty() || m.config().size() > 1024 * 1024 ||
        m.prefix().size() != KVStateMachine::Prefix{}.size() || !m.files_size() ||
        std::size_t(m.files_size()) > kMaxFiles) return Status::Corruption;
    Index first = 1;
    std::uint64_t total = 0;
    std::string prev;
    for (const auto& file : m.files()) {
        const auto& name = file.name();
        if (name <= prev || name.size() > 255 || name.front() == '.' ||
            name.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.")
                != std::string::npos || file.size() > kMaxTransfer - total)
            return Status::Corruption;
        prev = name;
        starts_.push_back(first);
        first += std::max<Index>(1, (file.size() + kChunk - 1) / kChunk);
        total += file.size();
    }
    starts_.push_back(first);
    tag_ = crc32c(header_);
    return Status::Ok;
}

StatusOr<std::unique_ptr<SnapshotStream>> SnapshotStream::sender(const SnapshotStore& store) {
    using Open = StatusOr<std::unique_ptr<SnapshotStream>>;
    std::unique_ptr<SnapshotStream> stream;
    const auto boundary = restore(store, stream);
    if (boundary.status() != Status::Ok) return Open(boundary.status());
    return Open(std::move(stream));
}

Result SnapshotStream::restore(const SnapshotStore& store, std::unique_ptr<SnapshotStream>& sender) {
    auto stream = std::make_unique<SnapshotStream>(KVStateMachine::Options{}, 0);
    auto verified = store.loadVerified(stream->manifest_);
    if (verified.status() != Status::Ok) return verified;
    const auto status = stream->initSender(store);
    if (status != Status::Ok) return Result(status);
    sender = std::move(stream);
    return verified;
}

Status SnapshotStream::confirmCurrent(const SnapshotStore& store) const {
    Manifest persisted;
    const auto read = readManifest(fs::path(store.root_) / "snapshots" / "MANIFEST", persisted);
    if (read != Status::Ok) return read == Status::NotFound ? Status::Corruption : read;
    return persisted.SerializeAsString() == header_ ? Status::Ok : Status::Corruption;
}

StatusOr<std::unique_ptr<SnapshotStream>> SnapshotStream::publishSender(
        SnapshotStore& store, const SnapshotBoundary& boundary, SnapshotTimings& timings) {
    const auto start = std::chrono::steady_clock::now();
    auto captured = store.capture(boundary);
    if (captured.status() != Status::Ok)
        return StatusOr<std::unique_ptr<SnapshotStream>>(captured.status());
    timings.checkpoint_us = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - start).count();
    return finishSender(store, captured.value(), timings);
}

StatusOr<std::unique_ptr<SnapshotStream>> SnapshotStream::finishSender(
        SnapshotStore& store, const SnapshotStore::Capture& captured, SnapshotTimings& timings) {
    using Open = StatusOr<std::unique_ptr<SnapshotStream>>;
    auto stream = std::make_unique<SnapshotStream>(KVStateMachine::Options{}, 0);
    const auto status = store.publishImpl(captured, stream->manifest_, true, &timings);
    if (status != Status::Ok) return Open(status);

    // 本次发布已校验检查点并逐文件生成 CRC。只回读正式清单，重启仍走 loadVerified。
    const auto start = std::chrono::steady_clock::now();
    const auto initialized = stream->initSender(store);
    if (initialized != Status::Ok) return Open(initialized);
    const auto confirmed = stream->confirmCurrent(store);
    if (confirmed != Status::Ok) return Open(confirmed);
    timings.sender_us = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - start).count();
    return Open(std::move(stream));
}

Status SnapshotStream::initSender(const SnapshotStore& store) {
    if (!manifest_.SerializeToString(&header_) || layout() != Status::Ok)
        return Status::Corruption;
    db_ = (fs::path(store.root_) / "snapshots" / manifest_.generation() / "db").string();
    sending_ = true;
    return Status::Ok;
}

Status SnapshotStream::read(const nuraft::snapshot& s, Index id,
                            nuraft::ptr<nuraft::buffer>& data, bool& last) const {
    if (!sending_ || id >= starts_.back() || !matches(s, manifest_)) return Status::InvalidRequest;
    std::string payload;
    if (!id) {
        payload = header_;
    } else {
        auto status = readBlock(locate(manifest_, starts_, id, db_), payload);
        if (status != Status::Ok) return status;
    }
    auto out = nuraft::buffer::alloc(payload.size() + 4);
    const auto crc = checksum(id, id ? tag_ : 0, payload);
    for (unsigned i = 0; i < 4; ++i) out->data_begin()[i] = crc >> (8 * i);
    std::memcpy(out->data_begin() + 4, payload.data(), payload.size());
    last = id + 1 == starts_.back();
    data = std::move(out);
    return Status::Ok;
}

Status SnapshotStream::save(const nuraft::snapshot& s, Index& id, const nuraft::buffer& data,
                            bool first, bool last) {
    if (sending_ || failed_) return Status::InvalidRequest;
    failed_ = true;
    ready_ = false;
    const auto status = receive(s, id, data, first, last);
    if (status != Status::Ok) return status;
    if (id == next_) ++next_;
    id = next_;
    ready_ = next_ == starts_.back();
    failed_ = false;
    return Status::Ok;
}

Status SnapshotStream::receive(const nuraft::snapshot& s, Index id, const nuraft::buffer& data,
                               bool first, bool last) try {
    if (id > next_ || first != (id == 0) || data.size() < 4 ||
        data.size() - 4 > (id ? kChunk : kMaxManifest - 4)) return Status::Corruption;
    const auto* p = data.data_begin();
    std::string_view payload(reinterpret_cast<const char*>(p + 4), data.size() - 4);
    const auto crc = checksum(id, id ? tag_ : 0, payload);
    for (unsigned i = 0; i < 4; ++i)
        if (p[i] != static_cast<unsigned char>(crc >> (8 * i))) return Status::Corruption;

    if (!id) {
        if (last) return Status::Corruption;
        if (next_) return payload == header_ && matches(s, manifest_) ? Status::Ok : Status::Corruption;
        header_.assign(payload);
        if (!manifest_.ParseFromString(header_) || layout() != Status::Ok ||
            manifest_.cluster() != source_.cluster_id || manifest_.node() != source_.node_id ||
            !matches(s, manifest_)) return Status::Corruption;
        if (manifest_.index() <= applied_) return Status::StaleRequest;
        if (source_.db_path.empty()) return Status::InvalidRequest;
        auto tmp = (fs::absolute(source_.db_path) / "incoming-XXXXXX").string();
        if (!::mkdtemp(tmp.data())) return Status::Unavailable;
        staging_ = std::move(tmp);
        db_ = staging_ + "/db";
        return fs::create_directory(db_) ? Status::Ok : Status::Unavailable;
    }
    if (id >= starts_.back() || last != (id + 1 == starts_.back()) || !matches(s, manifest_))
        return Status::Corruption;
    const auto block = locate(manifest_, starts_, id, db_);
    if (payload.size() != block.size) return Status::Corruption;
    if (id < next_) {
        std::string previous;
        const auto status = readBlock(block, previous);
        if (status != Status::Ok) return status;
        return previous == payload ? Status::Ok : Status::Corruption;
    }
    UniqueFd fd(::open(block.path.c_str(), O_WRONLY | O_CLOEXEC | O_NOFOLLOW |
                      (block.offset ? 0 : O_CREAT | O_EXCL), 0600));
    if (!fd) return Status::Unavailable;
    for (std::size_t pos = 0; pos < block.size;) {
        const auto n = ::pwrite(fd.get(), payload.data() + pos, block.size - pos, block.offset + pos);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return Status::Unavailable;
        pos += n;
    }
    if (std::binary_search(starts_.begin(), starts_.end(), id + 1) && ::fsync(fd.get()))
        return Status::Unavailable;
    if (!last) return Status::Ok;
    const auto status = inventory(db_, manifest_, false);
    if (status != Status::Ok) return status;
    KVStateMachine::Prefix prefix{};
    std::memcpy(prefix.data(), manifest_.prefix().data(), prefix.size());
    auto options = source_;
    options.db_path = db_;
    return KVStateMachine::verifyIncomingCheckpoint(options, manifest_.index(), prefix);
} catch (const fs::filesystem_error&) {
    return Status::Unavailable;
}

using Candidate = StatusOr<v4::SnapshotManifest>;

Candidate SnapshotStream::stage(NodeId receiver) try {
    if (!ready_ || !receiver || receiver == source_.node_id) return Candidate(Status::InvalidRequest);
    ready_ = false;
    failed_ = true;
    const auto root = fs::absolute(source_.db_path);
    const auto dir = root / "snapshots";
    fs::create_directory(dir);
    if (!fs::is_directory(fs::symlink_status(dir)) || !syncDir(root))
        return Candidate(Status::Unavailable);
    auto name = (dir / "gen-XXXXXX").string();
    if (!::mkdtemp(name.data())) return Candidate(Status::Unavailable);
    const fs::path gen(name);
    const auto work = gen / "work";
    const auto db = gen / "db";
    auto status = inventory(db_, manifest_, false);
    if (status != Status::Ok) return Candidate(status);
    if (::rename(db_.c_str(), work.c_str())) return Candidate(Status::Unavailable);
    KVStateMachine::Prefix prefix{};
    std::memcpy(prefix.data(), manifest_.prefix().data(), prefix.size());
    auto source = source_;
    source.db_path = work.string();
    status = KVStateMachine::rebindIncoming(source, receiver, manifest_.index(), prefix, db.string());
    if (status != Status::Ok) return Candidate(status);
    Manifest candidate = manifest_;
    candidate.set_generation(gen.filename().string());
    candidate.set_node(receiver);
    candidate.clear_files();
    status = inventory(db, candidate, true);
    if (status != Status::Ok) return Candidate(status);
    Manifest working;
    status = inventory(work, working, true);
    if (status != Status::Ok) return Candidate(status);
    // 代内清单仅标识目录归属；安装意图与外层清单仍由 prepare/finish 发布。
    if (!syncDir(work) || !syncDir(db) || commit(gen, candidate) != Status::Ok ||
        !syncDir(dir) || !syncDir(staging_))
        return Candidate(Status::Unavailable);
    return Candidate(std::move(candidate));
} catch (const fs::filesystem_error&) {
    return Candidate(Status::Unavailable);
}

namespace {
bool getMeta(rocksdb::DB& meta, const char* key, std::string& value) {
    return meta.Get(rocksdb::ReadOptions(), key, &value).ok();
}

// NuRaft 换主会重写配置。前两个 uint64 是当前及前一配置索引，其余内容必须逐字节相同。
Status validateGeneration(rocksdb::DB& meta, const RaftNodeOptions& o, Manifest& m,
                          bool check_work) try {
    std::string identity, config, state;
    const auto expected = "v1/" + std::to_string(o.node_id) + "/" + o.cluster_id;
    if (!getMeta(meta, "identity", identity) || identity != expected ||
        !getMeta(meta, "config", config) || config.size() != m.config().size() ||
        !getMeta(meta, "state", state) || state.size() != nuraft::srv_state().serialize()->size() ||
        m.version() != 1 || m.cluster() != o.cluster_id || m.node() != o.node_id ||
        !generationName(m.generation()) || m.ByteSizeLong() > kMaxManifest - 4 ||
        !validBoundary({m.index(), m.term(), m.config_index(), config, {}}) ||
        m.prefix().size() != KVStateMachine::Prefix{}.size()) return Status::Corruption;
    auto buf = nuraft::buffer::alloc(state.size());
    std::memcpy(buf->data_begin(), state.data(), state.size());
    if (nuraft::srv_state::deserialize(*buf)->get_term() < m.term()) return Status::Corruption;
    constexpr auto header = sizeof(nuraft::ulong) * 2;
    if (config.size() <= header ||
        config.compare(header, std::string::npos, m.config(), header) != 0)
        return Status::Corruption;
    auto encoded = nuraft::buffer::alloc(config.size());
    std::memcpy(encoded->data_begin(), config.data(), config.size());
    const auto current = encoded->get_ulong();
    std::memcpy(encoded->data_begin(), m.config().data(), config.size());
    encoded->pos(0);
    if (encoded->get_ulong() != m.config_index() || encoded->get_ulong() >= m.config_index() ||
        (current == m.config_index() && config != m.config()) ||
        (check_work ? current > m.config_index() : current < m.config_index()))
        return Status::Corruption;
    const auto dir = fs::absolute(o.data_dir) / "snapshots";
    const auto gen = dir / m.generation();
    if (!fs::is_directory(fs::symlink_status(dir)) ||
        !fs::is_directory(fs::symlink_status(gen)) ||
        !fs::is_directory(fs::symlink_status(gen / "work"))) return Status::Corruption;
    auto status = inventory(gen / "db", m, false);
    if (status != Status::Ok) return status;
    KVStateMachine::Prefix prefix{};
    std::memcpy(prefix.data(), m.prefix().data(), prefix.size());
    KVStateMachine::Options opts;
    opts.node_id = o.node_id;
    opts.cluster_id = o.cluster_id;
    opts.db_path = (gen / "db").string();
    status = KVStateMachine::verifyIncomingCheckpoint(opts, m.index(), prefix);
    if (status != Status::Ok || !check_work) return status;
    opts.db_path = (gen / "work").string();
    return KVStateMachine::verifyIncomingCheckpoint(opts, m.index(), prefix);
} catch (const std::exception&) {
    return Status::Unavailable;
}
}  // namespace

Candidate SnapshotInstall::active(rocksdb::DB& meta, const RaftNodeOptions& o) {
    std::string bytes;
    const auto read = meta.Get(rocksdb::ReadOptions(), "installed", &bytes);
    if (read.IsNotFound()) return Candidate(Status::NotFound);
    if (!read.ok()) return Candidate(Status::Unavailable);
    Manifest m;
    if (bytes.size() > kMaxManifest - 4 || !m.ParseFromString(bytes))
        return Candidate(Status::Corruption);
    const auto status = validateGeneration(meta, o, m, false);
    if (status != Status::Ok) return Candidate(status);
    return Candidate(std::move(m));
}

Status SnapshotInstall::prepare(rocksdb::DB& meta, const RaftNodeOptions& o,
                                const Manifest& candidate, Index applied) {
    std::string pending;
    if (!getMeta(meta, "install", pending) || pending != "none") return Status::Conflict;
    if (candidate.index() <= applied) return Status::StaleRequest;
    auto m = candidate;
    const auto status = validateGeneration(meta, o, m, true);
    if (status != Status::Ok) return status;
    auto old = active(meta, o);
    if (old.status() == Status::Ok) {
        if (old.value().index() > applied || old.value().term() > m.term() ||
            old.value().generation() == m.generation()) return Status::Conflict;
    } else if (old.status() != Status::NotFound) return old.status();
    std::string bytes;
    if (!m.SerializeToString(&bytes)) return Status::Corruption;
    rocksdb::WriteOptions sync;
    sync.sync = true;
    return meta.Put(sync, "install", bytes).ok() ? Status::Ok : Status::Unavailable;
}

Status SnapshotInstall::recover(rocksdb::DB& meta, const RaftNodeOptions& o, SegmentedWal& wal) {
    std::string pending;
    if (!getMeta(meta, "install", pending)) return Status::Corruption;
    if (pending == "none") return Status::Ok;
    Manifest m;
    if (pending.size() > kMaxManifest - 4 || !m.ParseFromString(pending)) return Status::Corruption;
    auto status = validateGeneration(meta, o, m, true);
    if (status != Status::Ok) return status;
    const auto previous = active(meta, o);
    if (previous.status() != Status::Ok && previous.status() != Status::NotFound)
        return previous.status();
    const auto base = previous.status() == Status::Ok ? previous.value().index() : 0;
    const auto term = previous.status() == Status::Ok ? previous.value().term() : 0;
    if (m.index() <= base || m.term() < term) return Status::Corruption;
    // 仅接受旧边界或本次安装已经切换的边界，不能用意图覆盖无关的日志代。
    if (wal.startIndex() - 1 != m.index()) {
        const Index actual = wal.startIndex() - 1;
        const auto local = wal.termAt(actual);
        if (actual < base || actual >= m.index() || local.status() != Status::Ok ||
            loadLogBoundary(meta, actual, local.value()).status() != Status::Ok)
            return Status::Corruption;
    }
    status = wal.installSnapshotBoundary(m.index(), m.term());
    if (status != Status::Ok) return status;
    return finish(meta, o, m);
}

Status SnapshotInstall::finish(rocksdb::DB& meta, const RaftNodeOptions& o, const Manifest& m) {
    std::string pending, encoded;
    if (!getMeta(meta, "install", pending) || !m.SerializeToString(&encoded) ||
        pending != encoded) return Status::Corruption;
    const auto status = commit(fs::path(o.data_dir) / "snapshots", m);
    if (status != Status::Ok) return status;
    // 旧业务库始终保留。新路径与清除意图在同一批写入内生效。
    rocksdb::WriteBatch batch;
    rocksdb::WriteOptions sync;
    sync.sync = true;
    if (!batch.Delete("compact_base").ok() || !batch.Delete("compact_previous").ok() ||
        !batch.Put("config", m.config()).ok() ||
        !batch.Put("installed", pending).ok() || !batch.Put("install", "none").ok() ||
        !meta.Write(sync, &batch).ok()) return Status::Unavailable;
    return Status::Ok;
}

}  // namespace statekv
