// Every — calls a function now and again after each `period`, on a thread of its own, until it
// is destroyed. That waits for a call that is running: the thread holds the lock during it.
#pragma once

#include <chrono>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <thread>
#include <utility>

namespace kvcache::node::session {

class Every {
   public:
    Every(std::chrono::milliseconds period, std::function<void()> call)
        : thread_([this, period, call = std::move(call)] {
              std::unique_lock<std::mutex> lk(mu_);
              while (!stop_) {
                  call();
                  cv_.wait_for(lk, period, [this] { return stop_; });
              }
          }) {}
    ~Every() {
        {
            std::lock_guard<std::mutex> lk(mu_);
            stop_ = true;
        }
        cv_.notify_all();
        thread_.join();
    }
    Every(const Every&)            = delete;
    Every& operator=(const Every&) = delete;

   private:
    std::mutex              mu_;
    std::condition_variable cv_;
    bool                    stop_ = false;
    std::thread             thread_;  // last, as it uses the others
};

}  // namespace kvcache::node::session
