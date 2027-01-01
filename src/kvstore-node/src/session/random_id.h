// RandomId — an identifier that nobody has used before: 128 random bits of the system, in hex.
#pragma once

#include <cstdint>
#include <random>
#include <string>

namespace kvcache::node::session {

inline std::string RandomId() {
    static constexpr char kHex[] = "0123456789abcdef";
    std::random_device    random;
    std::string           id;
    for (int word = 0; word < 4; ++word) {
        const auto bits = static_cast<uint32_t>(random());
        for (int i = 0; i < 8; ++i) id.push_back(kHex[(bits >> (4 * i)) & 15]);
    }
    return id;
}

}  // namespace kvcache::node::session
