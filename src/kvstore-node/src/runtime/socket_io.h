// Read from and write to a connected socket, whatever the other side does: a
// peer that has gone is an error and not a SIGPIPE, one that stays silent is an
// error after the timeout, and `stop` ends the call within kStopCheck.
#pragma once

#include <poll.h>
#include <sys/socket.h>
#include <sys/types.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <thread>

namespace kvcache::node::runtime {

inline constexpr std::chrono::milliseconds kStopCheck{100};

// The next connection, or -1 once `stop` is set. An error of one connection, or
// no descriptor left for it, does not end the listener. `listener` must not
// block: a client can be gone between poll and accept.
inline int AcceptNext(int listener, const std::atomic<bool>& stop) {
    while (!stop.load(std::memory_order_acquire)) {
        pollfd p{listener, POLLIN, 0};
        if (::poll(&p, 1, static_cast<int>(kStopCheck.count())) <= 0) continue;
        const int conn = ::accept(listener, nullptr, nullptr);
        if (conn >= 0) return conn;
        if (errno != EINTR && errno != EAGAIN) std::this_thread::sleep_for(kStopCheck);
    }
    return -1;
}

class SocketIo {
   public:
    using Clock = std::chrono::steady_clock;

    // `idle` is the longest time without any progress. `stop` may be null.
    SocketIo(int fd, std::chrono::milliseconds idle, const std::atomic<bool>* stop)
        : fd_(fd), idle_(idle), stop_(stop) {
#ifdef SO_NOSIGPIPE
        const int yes = 1;
        // Fails when the peer has reset the connection already.
        gone_ = ::setsockopt(fd_, SOL_SOCKET, SO_NOSIGPIPE, &yes, sizeof(yes)) != 0;
#endif
    }

    // What is there, up to n bytes. 0 or less: closed, failed, timed out or stopped.
    ssize_t ReadSome(void* buf, std::size_t n) const { return ReadSome(buf, n, Clock::now() + idle_); }
    ssize_t ReadSome(void* buf, std::size_t n, Clock::time_point deadline) const {
        while (WaitFor(POLLIN, deadline)) {
            const ssize_t r = ::recv(fd_, buf, n, MSG_DONTWAIT);
            if (r >= 0 || !Again()) return r;
        }
        return -1;
    }

    bool ReadAll(void* buf, std::size_t n) const {
        for (auto* p = static_cast<char*>(buf); n > 0;) {
            const ssize_t r = ReadSome(p, n);
            if (r <= 0) return false;
            p += r;
            n -= static_cast<std::size_t>(r);
        }
        return true;
    }

    bool WriteAll(const void* buf, std::size_t n) const {
#ifdef __linux__
        constexpr int kFlags = MSG_DONTWAIT | MSG_NOSIGNAL;
#else
        constexpr int kFlags = MSG_DONTWAIT;
#endif
        auto deadline = Clock::now() + idle_;
        for (auto* p = static_cast<const char*>(buf); n > 0;) {
            if (!WaitFor(POLLOUT, deadline)) return false;
            const ssize_t w = ::send(fd_, p, n, kFlags);
            if (w < 0 && !Again()) return false;
            if (w > 0) {
                p += w;
                n -= static_cast<std::size_t>(w);
                deadline = Clock::now() + idle_;
            }
        }
        return true;
    }

   private:
    static bool Again() { return errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR; }

    bool WaitFor(short events, Clock::time_point deadline) const {
        while (!gone_ && !(stop_ && stop_->load(std::memory_order_acquire))) {
            const auto left =
                std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
            if (left.count() <= 0) return false;
            pollfd p{fd_, events, 0};
            const int r = ::poll(&p, 1, static_cast<int>(std::min(left, kStopCheck).count()));
            if (r > 0) return true;  // also on an error: the next call reports it
            if (r < 0 && errno != EINTR) return false;
        }
        return false;
    }

    int                       fd_;
    std::chrono::milliseconds idle_;
    const std::atomic<bool>*  stop_;
    bool                      gone_ = false;
};

}  // namespace kvcache::node::runtime
