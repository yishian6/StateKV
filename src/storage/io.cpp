/**
 * @file io.cpp
 * @brief 实现存储层 POSIX I/O 辅助。
 */

#include "io.h"

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "statekv/common/unique_fd.h"

namespace statekv {
namespace storage_detail {
namespace {

Status errnoStatus() {
    if (errno == ENOENT) {
        return Status::NotFound;
    }
    return Status::Unavailable;
}

bool directoryExists(const std::string& path) {
    struct stat info {};
    return ::stat(path.c_str(), &info) == 0 && S_ISDIR(info.st_mode);
}

}  // namespace

Status writeAll(int fd, std::string_view bytes) {
    std::size_t written = 0;
    while (written < bytes.size()) {
        const ssize_t result = ::write(fd, bytes.data() + written, bytes.size() - written);
        if (result < 0) {
            if (errno == EINTR) {
                continue;
            }
            return Status::Unavailable;
        }
        if (result == 0) {
            return Status::Unavailable;
        }
        written += static_cast<std::size_t>(result);
    }
    return Status::Ok;
}

Status readExact(int fd, void* buffer, std::size_t len, std::size_t* got) {
    *got = 0;
    auto* bytes = static_cast<std::uint8_t*>(buffer);
    while (*got < len) {
        const ssize_t result = ::read(fd, bytes + *got, len - *got);
        if (result < 0) {
            if (errno == EINTR) {
                continue;
            }
            return Status::Unavailable;
        }
        if (result == 0) {
            return Status::Ok;  // EOF，由调用方根据 got 判断是否为尾部截断。
        }
        *got += static_cast<std::size_t>(result);
    }
    return Status::Ok;
}

Status syncData(int fd) {
    while (::fdatasync(fd) != 0) {
        if (errno == EINTR) {
            continue;
        }
        return Status::Unavailable;
    }
    return Status::Ok;
}

Status syncDirectory(int dirFd) {
    while (::fsync(dirFd) != 0) {
        if (errno == EINTR) {
            continue;
        }
        return Status::Unavailable;
    }
    return Status::Ok;
}

Status syncDirectory(const std::string& dir) {
    UniqueFd fd(::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    if (!fd) {
        return Status::Unavailable;
    }
    return syncDirectory(fd.get());
}

Status ensureDirectory(const std::string& dir) {
    if (dir.empty()) {
        return Status::InvalidRequest;
    }
    std::string current;
    std::size_t start = 0;
    if (dir.front() == '/') {
        current = "/";
        start = 1;
    }
    while (start <= dir.size()) {
        const std::size_t slash = dir.find('/', start);
        const std::string part =
            dir.substr(start, slash == std::string::npos ? std::string::npos : slash - start);
        if (!part.empty()) {
            const std::string parent = current.empty() ? "." : current;
            if (!current.empty() && current.back() != '/') {
                current.push_back('/');
            }
            current += part;
            if (::mkdir(current.c_str(), 0755) == 0) {
                if (syncDirectory(parent) != Status::Ok) {
                    return Status::Unavailable;
                }
            } else if (errno != EEXIST) {
                return Status::Unavailable;
            }
            if (!directoryExists(current)) {
                return Status::Unavailable;
            }
        }
        if (slash == std::string::npos) {
            break;
        }
        start = slash + 1;
    }
    return Status::Ok;
}

Status removeFile(const std::string& path) {
    if (::unlink(path.c_str()) != 0 && errno != ENOENT) {
        return Status::Unavailable;
    }
    return Status::Ok;
}

Status renamePath(const std::string& from, const std::string& to) {
    if (::rename(from.c_str(), to.c_str()) != 0) {
        return Status::Unavailable;
    }
    return Status::Ok;
}

Status readFile(const std::string& path, std::size_t maxBytes, std::string* out) {
    UniqueFd fd(::open(path.c_str(), O_RDONLY | O_CLOEXEC));
    if (!fd) {
        return errnoStatus();
    }
    struct stat info {};
    if (::fstat(fd.get(), &info) != 0 || info.st_size < 0) {
        return Status::Unavailable;
    }
    const auto size = static_cast<std::uint64_t>(info.st_size);
    if (size > maxBytes) {
        return Status::Corruption;
    }
    out->resize(static_cast<std::size_t>(size));
    std::size_t got = 0;
    const Status status = readExact(fd.get(), out->data(), out->size(), &got);
    if (status != Status::Ok || got != out->size()) {
        return status == Status::Ok ? Status::Unavailable : status;
    }
    return Status::Ok;
}

Status writeFileSync(const std::string& path, std::string_view bytes) {
    UniqueFd fd(::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644));
    if (!fd) {
        return Status::Unavailable;
    }
    Status status = writeAll(fd.get(), bytes);
    if (status == Status::Ok) {
        status = syncData(fd.get());
    }
    return status;
}


std::string joinPath(const std::string& dir, const std::string& name) {
    if (dir.empty()) {
        return name;
    }
    if (dir.back() == '/') {
        return dir + name;
    }
    return dir + "/" + name;
}

}  // namespace storage_detail
}  // namespace statekv
