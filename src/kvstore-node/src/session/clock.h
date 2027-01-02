// The time that is written to the store. Tests bring their own.
#pragma once

#include <chrono>
#include <cstdint>
#include <functional>

namespace kvcache::node::session {

using Clock = std::function<int64_t()>;  // milliseconds since 1970

inline int64_t SystemTime() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

}  // namespace kvcache::node::session
