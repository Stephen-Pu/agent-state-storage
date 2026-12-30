// AppendRecord — add one record to a log so that a failure cannot harm the next.
//
// Replay stops at the first damaged record and drops what follows it. A record
// that reached the disk only in part must therefore be cut off before another
// is accepted, or records acknowledged later are lost at the next start.
#pragma once

#include <unistd.h>

#include <cerrno>
#include <cstddef>
#include <cstring>
#include <string>

namespace kvcache::node::persist {

// Append the `n` bytes at `rec` to the end of `fd`, then call `sync` on it
// (nullptr = do not sync). The log must have a single writer.
//
// On failure returns false with *err set, and the file ends where it did
// before. If even that cannot be restored, *broken is set and every later call
// is refused; reopening the log, which truncates a damaged tail, clears it.
inline bool AppendRecord(int fd, const void* rec, std::size_t n, int (*sync)(int), bool* broken,
                         std::string* err) {
    if (*broken) {
        if (err) *err = "log is read-only after an earlier write error, until a restart";
        return false;
    }
    const off_t end = ::lseek(fd, 0, SEEK_END);
    if (end < 0) {
        if (err) *err = std::string("lseek: ") + std::strerror(errno);
        return false;
    }
    const char* what = nullptr;
    const char* p    = static_cast<const char*>(rec);
    while (n > 0 && what == nullptr) {
        const ssize_t w = ::write(fd, p, n);
        if (w > 0) {
            p += w;
            n -= static_cast<std::size_t>(w);
        } else if (w == 0) {
            errno = EIO;
            what  = "write: ";
        } else if (errno != EINTR) {
            what = "write: ";
        }
    }
    if (what == nullptr && sync != nullptr && sync(fd) != 0) what = "fsync: ";
    if (what == nullptr) return true;

    if (err) *err = std::string(what) + std::strerror(errno);
    if (::ftruncate(fd, end) != 0) {
        *broken = true;
        if (err) *err += std::string("; could not undo it: ") + std::strerror(errno);
    }
    return false;
}

}  // namespace kvcache::node::persist
