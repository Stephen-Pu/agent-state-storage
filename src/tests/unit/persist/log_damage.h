// Read and write whole log files, to damage them in tests.
#pragma once

#include <gtest/gtest.h>

#include <algorithm>
#include <fstream>
#include <iterator>
#include <string>
#include <vector>

namespace kvcache::test {

inline std::string ReadLog(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

inline void WriteLog(const std::string& path, const std::string& bytes) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    out << bytes;
    ASSERT_TRUE(out.flush());
}

// What a crash can leave of a record that starts at `from`, the last of `log`:
// a part of it, or all of it with blocks that were never written.
inline std::vector<std::string> Unfinished(const std::string& log, std::size_t from) {
    std::vector<std::string> out;
    for (std::size_t end = from + 1; end < log.size(); ++end) out.push_back(log.substr(0, end));
    for (std::size_t b = from / 512 * 512; b < log.size(); b += 512) {
        const std::size_t begin = std::max(b, from), end = std::min(b + 512, log.size());
        std::string one = log, rest = log;
        std::fill(one.begin() + begin, one.begin() + end, '\0');
        std::fill(rest.begin() + begin, rest.end(), '\0');
        out.push_back(rest);
        if (begin != from) out.push_back(one);
    }
    return out;
}

}  // namespace kvcache::test
