// A steady clock that goes on while the machine sleeps. The one of Linux in the
// standard library stands still then, and what is valid for a time would be longer.
#pragma once

#include <chrono>
#include <ctime>

namespace kvcache::node::security {

struct BootClock {
    using duration                  = std::chrono::nanoseconds;
    using rep                       = duration::rep;
    using period                    = duration::period;
    using time_point                = std::chrono::time_point<BootClock>;
    static constexpr bool is_steady = true;

    static time_point now() noexcept {
#ifdef CLOCK_BOOTTIME
        constexpr clockid_t kClock = CLOCK_BOOTTIME;
#else
        constexpr clockid_t kClock = CLOCK_MONOTONIC;  // of macOS: does the same
#endif
        timespec t{};
        clock_gettime(kClock, &t);
        return time_point(std::chrono::seconds(t.tv_sec) + std::chrono::nanoseconds(t.tv_nsec));
    }
};

}  // namespace kvcache::node::security
