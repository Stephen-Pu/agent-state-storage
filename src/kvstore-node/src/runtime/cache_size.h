// How much memory the node takes for cached KV. The Helm chart and the operator
// pass the sizes as environment variables. A size that is wrong stops the node:
// one that is ignored would leave it with a cache nobody asked for.
#pragma once

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>

namespace kvcache::node::runtime {

// Without settings a node stays small, for tests and laptops.
struct CacheSize {
    uint64_t write_buffer_bytes = 32ull << 20;  // KVCACHE_TIER_PINNED_BYTES
    uint64_t dram_bytes         = 64ull << 20;  // KVCACHE_TIER_DRAM_BYTES
    uint64_t max_entry_bytes    = 4ull << 20;   // KVCACHE_MAX_ENTRY_BYTES
};

// "67108864", "64Mi" or "64M". A whole number above 0; nullopt for anything else.
std::optional<uint64_t> ParseBytes(std::string_view text);

// The memory this process may use: `machine_bytes`, or the lowest limit of its
// control groups if that is less. `root` is "" except in tests.
uint64_t MemoryLimit(const std::string& root, uint64_t machine_bytes);
uint64_t MemoryLimit();

// False with `err` if a setting cannot be read, the sizes do not fit together,
// or they need more than nine tenths of `memory_bytes` (0 = unknown).
bool ReadCacheSize(const std::function<const char*(const char*)>& getenv,
                   uint64_t memory_bytes, CacheSize* out, std::string* err);

// Call once, before the first entry. An evicted entry then gives its memory back
// to the system. By default glibc soon takes blocks of up to 32 MiB from its
// heap, where they leave holes: a cache of 1 GiB took 2 GiB.
void GiveBackLargeBlocks();

}  // namespace kvcache::node::runtime
