// IsTornTail — may a log be cut at a record that cannot be read?
//
// A crash while the last record is appended leaves part of it, and that record
// was never acknowledged. Damage anywhere else has acknowledged records after
// it, which a cut would delete.
#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace kvcache::node::persist {

// `off` is where the unreadable record starts, `rec_len` the length it claims
// and `min_len` that of the shortest record.
inline bool IsTornTail(const std::vector<uint8_t>& buf, std::size_t off, std::size_t rec_len,
                       std::size_t min_len) {
    if (rec_len >= min_len) return rec_len >= buf.size() - off;
    // The file grew, but nothing of the record was written.
    return std::all_of(buf.begin() + static_cast<std::ptrdiff_t>(off), buf.end(),
                       [](uint8_t b) { return b == 0; });
}

}  // namespace kvcache::node::persist
