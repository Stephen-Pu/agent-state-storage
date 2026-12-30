// ReadWholeFile — load a log for replay, telling a failed read from a short file.
//
// The logs truncate whatever they cannot parse at the tail, so a read error
// that looked like end-of-file would delete records that are intact on disk.
#pragma once

#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

namespace kvcache::node::persist {

// Read all of `fd` into *out. Returns false with *err set (it names `path`) if
// any part cannot be read; the caller must then leave the file alone.
inline bool ReadWholeFile(int fd, const std::string& path, std::vector<uint8_t>* out,
                          std::string* err) {
    // macOS fails a single read of more than INT_MAX bytes with EINVAL.
    constexpr std::size_t kMaxRead = std::size_t{1} << 30;
    auto fail = [&](const char* why) {
        if (err) *err = "read " + path + ": " + why;
        return false;
    };
    struct stat st {};
    if (::fstat(fd, &st) != 0) return fail(std::strerror(errno));
    out->resize(static_cast<std::size_t>(st.st_size));
    std::size_t got = 0;
    while (got < out->size()) {
        const ssize_t r = ::pread(fd, out->data() + got, std::min(kMaxRead, out->size() - got),
                                  static_cast<off_t>(got));
        if (r < 0 && errno == EINTR) continue;
        if (r < 0) return fail(std::strerror(errno));
        if (r == 0) return fail("file shrank while it was being read");
        got += static_cast<std::size_t>(r);
    }
    return true;
}

}  // namespace kvcache::node::persist
