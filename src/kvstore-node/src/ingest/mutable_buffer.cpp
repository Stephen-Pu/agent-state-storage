// LLD §3.4 — Mutable buffer pool implementation.
#include "ingest/mutable_buffer.h"

#include <cstring>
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

MutableBufferPool::Entries::iterator MutableBufferPool::Find(IngestHandle h) {
    auto it = active_.find(h);
    return it != active_.end() && it->second.released ? active_.end() : it;
}

bool MutableBufferPool::Write(IngestHandle h, uint64_t offset, const void* data, std::size_t n) {
    constexpr auto kHeld = std::chrono::steady_clock::time_point::max();
    Entry*         e     = nullptr;  // stays where it is while writers > 0
    {
        std::lock_guard lk(mu_);
        auto            it = Find(h);
        if (it == active_.end() || it->second.deadline == kHeld ||
            it->second.deadline <= std::chrono::steady_clock::now() ||
            offset > it->second.slot.bytes || n > it->second.slot.bytes - offset) {
            return false;
        }
        e = &it->second;
        ++e->writers;
    }
    std::memcpy(static_cast<char*>(e->slot.addr) + offset, data, n);
    tier::SlotId id;
    {
        std::lock_guard lk(mu_);
        e->deadline = std::chrono::steady_clock::now() + e->ttl;
        if (--e->writers > 0 || !e->released) return true;
        id = e->slot.id;
        active_.erase(h);
    }
    tm_->ReleasePinnedSlot(id);
    return true;
}

bool MutableBufferPool::Renew(IngestHandle h) {
    const auto now = std::chrono::steady_clock::now();
    std::lock_guard lk(mu_);
    auto it = Find(h);
    if (it == active_.end() || it->second.deadline <= now) return false;
    if (it->second.deadline != std::chrono::steady_clock::time_point::max()) {
        it->second.deadline = now + it->second.ttl;
    }
    return true;
}

std::optional<IngestSlot> MutableBufferPool::Hold(IngestHandle h) {
    std::lock_guard lk(mu_);
    auto it = Find(h);
    if (it == active_.end() || it->second.writers > 0 ||
        it->second.deadline <= std::chrono::steady_clock::now()) {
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

std::optional<IngestSlot> MutableBufferPool::GetSlot(IngestHandle h) {
    std::lock_guard lk(mu_);
    auto it = Find(h);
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
        auto it = Find(h);
        if (it == active_.end()) return false;
        if (it->second.writers > 0) {
            it->second.released = true;
            return true;
        }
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
            if (it->second.deadline <= now && it->second.writers == 0) {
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
