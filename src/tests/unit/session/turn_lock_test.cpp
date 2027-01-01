// TurnLock — first come, first served.
#include "session/turn_lock.h"

#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

using kvcache::node::session::TurnLock;
using namespace std::chrono_literals;

namespace {

TEST(TurnLock, OneAtATime) {
    TurnLock                 lock;
    int                      n = 0;  // not atomic
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < 20000; ++i) {
                t == 0 ? lock.lock_next() : lock.lock();
                ++n;
                lock.unlock();
            }
        });
    }
    for (auto& t : threads) t.join();
    EXPECT_EQ(n, 160000);
}

TEST(TurnLock, InTheOrderInWhichTheyCame) {
    TurnLock                 lock;
    std::string              order;
    std::vector<std::thread> threads;
    lock.lock();
    for (const char c : {'a', 'b', 'c', 'X', 'd'}) {
        threads.emplace_back([&, c] {
            c == 'X' ? lock.lock_next() : lock.lock();
            order += c;
            std::this_thread::sleep_for(2ms);
            lock.unlock();
        });
        std::this_thread::sleep_for(50ms);  // it waits by now
    }
    lock.unlock();
    for (auto& t : threads) t.join();
    EXPECT_EQ(order, "Xabcd");
}

// Threads that lock again at once must not keep another one from it.
TEST(TurnLock, ABusyThreadLeavesItToOthers) {
    TurnLock          lock;
    std::atomic<bool> stop{false};
    std::atomic<int>  turns{0};
    std::thread       busy([&] {
        while (!stop) {
            lock.lock();
            ++turns;
            std::this_thread::sleep_for(1ms);
            lock.unlock();
        }
    });
    while (turns == 0) std::this_thread::yield();
    for (int i = 0; i < 20; ++i) {
        const int before = turns;
        lock.lock();
        EXPECT_LE(turns, before + 2) << i;
        lock.unlock();
        std::this_thread::sleep_for(1ms);
    }
    stop = true;
    busy.join();
}

}  // namespace
