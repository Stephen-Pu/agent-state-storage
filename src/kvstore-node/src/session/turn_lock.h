// TurnLock — a lock that goes to those who wait for it in the order in which they came.
//
// With std::mutex a thread that locks again at once mostly gets it again: the one that it woke
// is not running yet. The log store holds its lock during an fsync, so a busy writer kept
// others waiting for seconds.
#pragma once

#include <condition_variable>
#include <deque>
#include <mutex>

namespace kvcache::node::session {

class TurnLock {
   public:
    void lock() { Enter(/*next=*/false); }
    void lock_next() { Enter(/*next=*/true); }  // before all that wait

    void unlock() {
        std::lock_guard<std::mutex> lk(mu_);
        if (queue_.empty()) {
            held_ = false;
            return;
        }
        Waiter* w = queue_.front();
        queue_.pop_front();
        w->has_it = true;
        w->cv.notify_one();  // under mu_: *w is gone as soon as its thread goes on
    }

   private:
    struct Waiter {
        std::condition_variable cv;
        bool                    has_it = false;
    };

    void Enter(bool next) {
        std::unique_lock<std::mutex> lk(mu_);
        if (!held_) {
            held_ = true;
            return;
        }
        Waiter w;
        if (next) {
            queue_.push_front(&w);
        } else {
            queue_.push_back(&w);
        }
        w.cv.wait(lk, [&w] { return w.has_it; });
    }

    std::mutex          mu_;  // only for the members below, never held for long
    bool                held_ = false;
    std::deque<Waiter*> queue_;
};

}  // namespace kvcache::node::session
