#include "runtime/cache_size.h"

#include <cstdlib>
#ifdef __GLIBC__
#include <malloc.h>
#endif

#include <unistd.h>

#include <algorithm>
#include <charconv>
#include <fstream>
#include <limits>
#include <utility>

namespace kvcache::node::runtime {

namespace {

constexpr uint64_t kMax = std::numeric_limits<uint64_t>::max();
constexpr uint64_t kPage = 4096;

// The limits in `file` of the group `path` and of every group above it.
uint64_t LowestLimit(const std::string& base, std::string path, const char* file) {
    uint64_t lowest = kMax;
    // A group outside the namespace of the process: only the top is visible.
    if (path.find("..") != std::string::npos) path.clear();
    while (true) {
        while (!path.empty() && path.back() == '/') path.pop_back();
        std::ifstream in(base + path + "/" + file);
        uint64_t limit = 0;
        if (in >> limit) lowest = std::min(lowest, limit);  // not "max"
        if (path.empty()) return lowest;
        path.erase(path.rfind('/') == std::string::npos ? 0 : path.rfind('/'));
    }
}

std::string InMi(uint64_t bytes) {
    return std::to_string(bytes >> 20) + " MiB";
}

}  // namespace

std::optional<uint64_t> ParseBytes(std::string_view text) {
    uint64_t n = 0;
    const char* const end = text.data() + text.size();
    const auto [rest, bad] = std::from_chars(text.data(), end, n);
    if (bad != std::errc{} || n == 0) return std::nullopt;
    const std::string_view unit(rest, static_cast<std::size_t>(end - rest));
    constexpr std::pair<std::string_view, uint64_t> kUnits[] = {
        {"", 1},           {"k", 1000},       {"M", 1000000},    {"G", 1000000000},
        {"T", 1000000000000}, {"Ki", 1ull << 10}, {"Mi", 1ull << 20}, {"Gi", 1ull << 30},
        {"Ti", 1ull << 40}};
    for (const auto& [name, factor] : kUnits) {
        if (unit == name) return n <= kMax / factor ? std::optional(n * factor) : std::nullopt;
    }
    return std::nullopt;
}

uint64_t MemoryLimit(const std::string& root, uint64_t machine_bytes) {
    uint64_t lowest = machine_bytes;
    std::ifstream groups(root + "/proc/self/cgroup");
    // "<id>:<controllers>:<path>"; version 2 has no controllers.
    for (std::string line; std::getline(groups, line);) {
        const auto a = line.find(':');
        const auto b = a == std::string::npos ? a : line.find(':', a + 1);
        if (b == std::string::npos) continue;
        const std::string controllers = line.substr(a + 1, b - a - 1), path = line.substr(b + 1);
        if (controllers.empty()) {
            lowest = std::min(lowest, LowestLimit(root + "/sys/fs/cgroup", path, "memory.max"));
        } else if (controllers == "memory") {
            lowest = std::min(lowest, LowestLimit(root + "/sys/fs/cgroup/memory", path,
                                                  "memory.limit_in_bytes"));
        }
    }
    return lowest;
}

uint64_t MemoryLimit() {
    const long pages = ::sysconf(_SC_PHYS_PAGES), page = ::sysconf(_SC_PAGESIZE);
    if (pages <= 0 || page <= 0) return 0;
    return MemoryLimit("", static_cast<uint64_t>(pages) * static_cast<uint64_t>(page));
}

bool ReadCacheSize(const std::function<const char*(const char*)>& getenv,
                   uint64_t memory_bytes, CacheSize* out, std::string* err) {
    CacheSize size;
    bool any = false;
    for (const auto& [name, field] : {std::pair{"KVCACHE_TIER_PINNED_BYTES", &size.write_buffer_bytes},
                                      std::pair{"KVCACHE_TIER_DRAM_BYTES", &size.dram_bytes},
                                      std::pair{"KVCACHE_MAX_ENTRY_BYTES", &size.max_entry_bytes}}) {
        const char* text = getenv(name);
        if (!text || !*text) continue;
        const auto bytes = ParseBytes(text);
        if (!bytes) {
            *err = std::string(name) + " is '" + text +
                   "', not a size: give a whole number, such as 67108864, 64Mi or 8Gi";
            return false;
        }
        *field = *bytes;
        any = true;
    }
    if (size.max_entry_bytes < kPage) {
        *err = "KVCACHE_MAX_ENTRY_BYTES must be at least " + std::to_string(kPage);
        return false;
    }
    if (size.write_buffer_bytes % size.max_entry_bytes != 0) {
        // Also when it is smaller than one entry.
        *err = "KVCACHE_TIER_PINNED_BYTES (" + std::to_string(size.write_buffer_bytes) +
               ") must be a multiple of KVCACHE_MAX_ENTRY_BYTES (" +
               std::to_string(size.max_entry_bytes) + "): each write takes one such piece";
        return false;
    }
    if (size.dram_bytes < size.max_entry_bytes) {
        *err = "KVCACHE_TIER_DRAM_BYTES (" + std::to_string(size.dram_bytes) +
               ") must hold at least one entry of KVCACHE_MAX_ENTRY_BYTES (" +
               std::to_string(size.max_entry_bytes) + ")";
        return false;
    }
    if (any && memory_bytes != 0) {
        const uint64_t usable = memory_bytes - memory_bytes / 10;
        if (size.write_buffer_bytes > usable || size.dram_bytes > usable - size.write_buffer_bytes) {
            *err = "KVCACHE_TIER_PINNED_BYTES (" + InMi(size.write_buffer_bytes) +
                   ") and KVCACHE_TIER_DRAM_BYTES (" + InMi(size.dram_bytes) +
                   ") together must leave a tenth of the memory free; this node may use " +
                   InMi(memory_bytes);
            return false;
        }
    }
    *out = size;
    return true;
}

void GiveBackLargeBlocks() {
#ifdef __GLIBC__
    // A threshold that has been set stays where it is.
    mallopt(M_MMAP_THRESHOLD, 1 << 20);
    // Each such block may be a mapping of its own. Linux allows a process 65530,
    // and threads need some. Further blocks come from the heap.
    mallopt(M_MMAP_MAX, 32768);
#endif
}

}  // namespace kvcache::node::runtime
