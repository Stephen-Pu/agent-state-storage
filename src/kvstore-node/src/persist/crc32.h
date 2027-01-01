// Crc32 — IEEE 802.3, eight bytes at a time.
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

namespace kvcache::node::persist {

namespace detail {
constexpr std::array<std::array<uint32_t, 256>, 8> MakeCrcTables() {
    std::array<std::array<uint32_t, 256>, 8> t{};
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (int k = 0; k < 8; ++k) c = (c >> 1) ^ (0xEDB88320u & (0u - (c & 1u)));
        t[0][i] = c;
    }
    for (std::size_t i = 0; i < 256; ++i) {
        for (std::size_t n = 1; n < 8; ++n) t[n][i] = (t[n - 1][i] >> 8) ^ t[0][t[n - 1][i] & 0xFF];
    }
    return t;
}
inline constexpr auto kCrcTables = MakeCrcTables();
}  // namespace detail

inline uint32_t Crc32(const uint8_t* p, std::size_t n) {
    const auto& t = detail::kCrcTables;
    uint32_t    c = 0xFFFFFFFFu;
    for (; n >= 8; p += 8, n -= 8) {
        c ^= static_cast<uint32_t>(p[0]) | (static_cast<uint32_t>(p[1]) << 8) |
             (static_cast<uint32_t>(p[2]) << 16) | (static_cast<uint32_t>(p[3]) << 24);
        c = t[7][c & 0xFF] ^ t[6][(c >> 8) & 0xFF] ^ t[5][(c >> 16) & 0xFF] ^ t[4][c >> 24] ^
            t[3][p[4]] ^ t[2][p[5]] ^ t[1][p[6]] ^ t[0][p[7]];
    }
    for (; n > 0; ++p, --n) c = t[0][(c ^ *p) & 0xFF] ^ (c >> 8);
    return ~c;
}

}  // namespace kvcache::node::persist
