// IsTornTail — may a log be cut at a record that cannot be read?
//
// A crash while the last record is appended leaves part of it, and that record
// was never acknowledged. Every other record was, so damage to one must not be
// taken for a crash: a cut would delete it, and all that follow, without a word.
#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

namespace kvcache::node::persist {

// A write that did not finish leaves whole blocks of zeros.
inline bool HasUnwrittenBlock(const std::vector<uint8_t>& buf, std::size_t off) {
    constexpr std::size_t kBlock = 512;
    while (off < buf.size()) {
        const std::size_t end = std::min(buf.size(), (off / kBlock + 1) * kBlock);
        if (std::all_of(buf.begin() + static_cast<std::ptrdiff_t>(off),
                        buf.begin() + static_cast<std::ptrdiff_t>(end),
                        [](uint8_t b) { return b == 0; })) {
            return true;
        }
        off = end;
    }
    return false;
}

// `off` is where the unreadable record starts, `rec_len` the length it claims
// and `min_len` that of the shortest record. `cut_short` says that the content
// makes sense up to the end of the file, where a record of `rec_len` bytes is
// not complete.
inline bool IsTornTail(const std::vector<uint8_t>& buf, std::size_t off, std::size_t rec_len,
                       std::size_t min_len, bool cut_short) {
    if (rec_len < min_len) {
        // The file grew, but nothing of the record was written.
        return std::all_of(buf.begin() + static_cast<std::ptrdiff_t>(off), buf.end(),
                           [](uint8_t b) { return b == 0; });
    }
    if (rec_len < buf.size() - off) return false;  // records follow
    return cut_short || HasUnwrittenBlock(buf, off);
}

// Why a log with an unreadable record at `off` is not opened.
inline std::string DamagedLog(const std::string& path, std::size_t off, std::size_t rec_len,
                              std::size_t size) {
    const std::string at = std::to_string(off);
    if (rec_len == size - off) {
        return path + ": the last record, at offset " + at + ", is damaged. It may have been " +
               "acknowledged, so nothing is deleted. Restore the log from a backup, or, to give up " +
               "this record only, cut the file to " + at + " bytes.";
    }
    return path + " is corrupt at offset " + at + "; records may follow it, so nothing is deleted. Restore the log from a backup.";
}

inline void WarnTornTail(const std::string& path, std::size_t off, std::size_t size) {
    std::fprintf(stderr, "%s: dropped %zu bytes at offset %zu, a record that was not completely written\n",
                 path.c_str(), size - off, off);
}

}  // namespace kvcache::node::persist
