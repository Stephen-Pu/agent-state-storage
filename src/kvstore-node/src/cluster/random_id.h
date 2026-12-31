#pragma once

#include <cstdio>
#include <random>
#include <string>

namespace kvcache::node::cluster {

// 128 random bits as 32 hex digits.
inline std::string RandomId() {
    std::random_device random;
    char               out[33];
    std::snprintf(out, sizeof(out), "%08x%08x%08x%08x", random(), random(), random(), random());
    return out;
}

}  // namespace kvcache::node::cluster
