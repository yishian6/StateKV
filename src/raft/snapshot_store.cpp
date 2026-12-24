#include "snapshot_store.h"

#include <algorithm>
#include <array>
#include <cerrno>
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

Result SnapshotStore::loadLatest() const try {
    const auto dir = fs::absolute(root_) / "snapshots";
    const auto type = fs::symlink_status(dir);
    if (type.type() == fs::file_type::not_found) return Result(Status::NotFound);
    if (!fs::is_directory(type)) return Result(Status::Corruption);
    Manifest m;
    auto status = readManifest(dir / "MANIFEST", m);
    if (status != Status::Ok) return Result(status);
    SnapshotBoundary b{m.index(), m.term(), m.config_index(), m.config(), {}};
    if (m.version() != 1 || m.cluster() != cluster_ || m.node() != node_ ||
        !generationName(m.generation()) || !validBoundary(b) ||
        b.index > machine_.appliedIndex() || m.prefix().size() != b.prefix.size())
        return Result(Status::Corruption);
    std::memcpy(b.prefix.data(), m.prefix().data(), b.prefix.size());
    const auto gen = dir / m.generation();
    if (!fs::is_directory(fs::symlink_status(gen))) return Result(Status::Corruption);
    status = inventory(gen / "db", m, false);
    if (status != Status::Ok) return Result(status);
    status = machine_.verifyCheckpoint((gen / "db").string(), b.index, b.prefix);
    if (status != Status::Ok) return Result(status);
    return Result(std::move(b));
} catch (const fs::filesystem_error&) {
    return Result(Status::Unavailable);
}

Status SnapshotStore::publish(const SnapshotBoundary& b) try {
    if (!validBoundary(b) || !node_ || cluster_.empty()) return Status::InvalidRequest;
    if (b.index != machine_.appliedIndex() || b.prefix != machine_.appliedPrefix())
        return Status::Conflict;
    const auto old = loadLatest();
    if (old.status() == Status::Ok) {
        const auto& prev = old.value();
        if (prev.index >= b.index || prev.term > b.term || prev.config_index > b.config_index ||
            (prev.config_index == b.config_index && prev.config != b.config))
            return Status::Conflict;
    } else if (old.status() != Status::NotFound) {
        return old.status();
    }

    const auto dir = fs::absolute(root_) / "snapshots";
    fs::create_directory(dir);
    if (!syncDir(root_)) return Status::Unavailable;
    auto name = (dir / "gen-XXXXXX").string();
    if (!::mkdtemp(name.data())) return Status::Unavailable;
    const fs::path gen(name);
    const auto db = gen / "db";
    auto status = machine_.createCheckpoint(b.index, db.string());
    if (status != Status::Ok) return status;

    Manifest m;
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
    if (status != Status::Ok) return status;
    if (!syncDir(db) || !syncDir(gen) || !syncDir(dir)) return Status::Unavailable;
    return commit(dir, m);
} catch (const fs::filesystem_error&) {
    return Status::Unavailable;
}

}  // namespace statekv
