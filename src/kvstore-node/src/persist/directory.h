// Directory — makes a create, rename or delete in a directory survive a crash.
#pragma once

#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <string>

namespace kvcache::node::persist {

// Construct it before the change, so that a directory that cannot be opened
// stops the change instead of leaving it half done.
class Directory {
   public:
    explicit Directory(std::string path)
        : path_(std::move(path)), fd_(::open(path_.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC)) {
        if (fd_ < 0) error_ = errno;
    }
    // The directory that contains `file`.
    static Directory Of(const std::string& file) {
        const auto slash = file.find_last_of('/');
        return Directory(slash == std::string::npos ? "." : file.substr(0, slash + 1));
    }
    ~Directory() {
        if (fd_ >= 0) ::close(fd_);
    }
    Directory(const Directory&)            = delete;
    Directory& operator=(const Directory&) = delete;

    bool IsOpen(std::string* err) const { return fd_ >= 0 || Fail("open", error_, err); }

    // On failure the changes may or may not survive a crash, and a later call
    // that succeeds does not tell: the system reports a lost write only once.
    bool Sync(std::string* err) const {
        if (!IsOpen(err)) return false;
        if (::fsync(fd_) == 0) return true;
        if (errno != EINVAL && errno != ENOTSUP) return Fail("fsync", errno, err);
        // Not an error: this file system has no sync for directories.
        static std::atomic_flag warned = ATOMIC_FLAG_INIT;
        if (!warned.test_and_set()) {
            std::fprintf(stderr,
                         "warning: the file system cannot sync directory %s; a power loss may undo "
                         "acknowledged changes\n",
                         path_.c_str());
        }
        return true;
    }

   private:
    bool Fail(const char* what, int e, std::string* err) const {
        if (err) *err = std::string(what) + " directory " + path_ + ": " + std::strerror(e);
        return false;
    }

    std::string path_;
    int         fd_;
    int         error_ = 0;
};

}  // namespace kvcache::node::persist
