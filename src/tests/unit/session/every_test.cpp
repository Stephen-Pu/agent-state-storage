#include "session/every.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <thread>

using kvcache::node::session::Every;
using namespace std::chrono_literals;

TEST(Every, CallsNowAndAgain) {
    std::atomic<int> calls{0};
    Every            e(5ms, [&] { ++calls; });
    for (int i = 0; calls < 3 && i < 1000; ++i) std::this_thread::sleep_for(5ms);
    EXPECT_GE(calls, 3);
}

TEST(Every, TheFirstCallDoesNotWaitAndTheEndNeither) {
    const auto       start = std::chrono::steady_clock::now();
    std::atomic<int> calls{0};
    {
        Every e(1h, [&] { ++calls; });
        for (int i = 0; calls == 0 && i < 1000; ++i) std::this_thread::sleep_for(5ms);
        std::this_thread::sleep_for(50ms);
    }
    EXPECT_EQ(calls, 1);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 1min);
}

TEST(Every, NoCallIsRunningAfterTheEnd) {
    std::atomic<bool> running{false}, began{false};
    {
        Every e(1ms, [&] {
            running = began = true;
            std::this_thread::sleep_for(50ms);
            running = false;
        });
        while (!began) std::this_thread::sleep_for(1ms);
    }
    EXPECT_FALSE(running);
}
