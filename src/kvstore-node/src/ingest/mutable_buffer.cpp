// LLD §3.4 — Mutable buffer pool implementation.
#include "ingest/mutable_buffer.h"

#include <utility>

namespace kvcache::node::ingest {

MutableBufferPool::MutableBufferPool(tier::TierManager* tm, const Options& opts)
    : tm_(tm), opts_(opts) {
    if (opts_.start_sweeper) {
        sweeper_ = std::thread([this] { SweeperLoop(); });
    }
}

MutableBufferPool::~MutableBufferPool() { StopSweeper(); }

void MutableBufferPool::StopSweeper() {
    if (sweeper_.joinable()) {
        {
            std::lock_guard lk(stop_mu_);
            stop_ = true;
        }
        stop_cv_.notify_all();
        sweeper_.join();
    }
}

IngestHandle MutableBufferPool::Reserve(std::chrono::seconds ttl) {
    auto slot = tm_->AcquirePinnedSlot();
    if (!slot) {
        SweepOnce();
        slot = tm_->AcquirePinnedSlot();
    }
    if (!slot) return kInvalidIngestHandle;
    if (ttl.count() == 0) ttl = opts_.default_ttl;
    const IngestHandle h = next_handle_.fetch_add(1, std::memory_order_relaxed);
    std::lock_guard lk(mu_);
    active_[h] = Entry{*slot, ttl, std::chrono::steady_clock::now() + ttl};
    return h;
}

bool MutableBufferPool::Renew(IngestHandle h) {
    const auto now = std::chrono::steady_clock::now();
    std::lock_guard lk(mu_);
    auto it = active_.find(h);
    if (it == active_.end() || it->second.deadline <= now) return false;
    if (it->second.deadline != std::chrono::steady_clock::time_point::max()) {
        it->second.deadline = now + it->second.ttl;
    }
    return true;
}

std::optional<IngestSlot> MutableBufferPool::Hold(IngestHandle h) {
    std::lock_guard lk(mu_);
    auto it = active_.find(h);
    if (it == active_.end() || it->second.deadline <= std::chrono::steady_clock::now()) {
        return std::nullopt;
    }
    it->second.deadline = std::chrono::steady_clock::time_point::max();
    const tier::SlotDesc& d = it->second.slot;
    return IngestSlot{d.addr, d.bytes, d.mr_key};
}

std::vector<IngestHandle> MutableBufferPool::TakeExpired() {
    std::lock_guard lk(mu_);
    return std::exchange(expired_, {});
}

std::optional<IngestSlot> MutableBufferPool::GetSlot(IngestHandle h) const {
    std::lock_guard lk(mu_);
    auto it = active_.find(h);
    if (it == active_.end()) return std::nullopt;
    IngestSlot s{};
    s.addr   = it->second.slot.addr;
    s.bytes  = it->second.slot.bytes;
    s.mr_key = it->second.slot.mr_key;
    return s;
}

bool MutableBufferPool::Release(IngestHandle h) {
    tier::SlotId id;
    {
        std::lock_guard lk(mu_);
        auto it = active_.find(h);
        if (it == active_.end()) return false;
        id = it->second.slot.id;
        active_.erase(it);
    }
    tm_->ReleasePinnedSlot(id);
    return true;
}

std::size_t MutableBufferPool::ActiveCount() const noexcept {
    std::lock_guard lk(mu_);
    return active_.size();
}

void MutableBufferPool::SweepOnce() {
    std::vector<tier::SlotId> to_free;
    const auto now = std::chrono::steady_clock::now();
    {
        std::lock_guard lk(mu_);
        for (auto it = active_.begin(); it != active_.end(); ) {
            if (it->second.deadline <= now) {
                to_free.push_back(it->second.slot.id);
                expired_.push_back(it->first);
                it = active_.erase(it);
            } else {
                ++it;
            }
        }
    }
    for (auto id : to_free) tm_->ReleasePinnedSlot(id);
}

void MutableBufferPool::SweeperLoop() {
    std::unique_lock lk(stop_mu_);
    while (!stop_cv_.wait_for(lk, opts_.sweep_interval, [this] { return stop_; })) {
        SweepOnce();
    }
}

}  // namespace kvcache::node::ingest
