// LLD §3.2 — Epoch-Based Reclamation implementation.
#include "prefix/epoch.h"

#include <thread>

namespace kvcache::node::prefix {

// ---------------------------------------------------------------------------
// EpochManager
// ---------------------------------------------------------------------------

EpochManager::EpochManager()  = default;
EpochManager::~EpochManager() {
    // Drain anything pending. If there are still active readers at this
    // point, that's an application bug; ForceReclaimAll() runs deleters
    // regardless, which is what we want during destruction.
    ForceReclaimAll();
}

std::size_t EpochManager::EnterRead() noexcept {
    // Where to look first. A thread comes back to the slot it had last, so
    // threads rarely meet.
    static std::atomic<std::size_t> next{0};
    thread_local std::size_t        first = next.fetch_add(1, std::memory_order_relaxed);
    for (std::size_t i = first;; ++i) {
        auto&    epoch = slots_[i % kMaxReaders].epoch;
        uint64_t free  = kQuiescent;
        if (epoch.load(std::memory_order_relaxed) == kQuiescent &&
            epoch.compare_exchange_strong(free, global_epoch_.load(std::memory_order_seq_cst),
                                          std::memory_order_seq_cst)) {
            // Pairs with the one in Reclaim(): either that sees this slot taken,
            // or we see the tree without what it frees.
            std::atomic_thread_fence(std::memory_order_seq_cst);
            first = i;
            return i % kMaxReaders;
        }
        if ((i + 1 - first) % kMaxReaders == 0) std::this_thread::yield();
    }
}

void EpochManager::ExitRead(std::size_t slot) noexcept {
    // Reset to quiescent. The fence ensures the reader's last load is
    // sequenced before this store, so Reclaim() seeing us at kQuiescent
    // genuinely means we're no longer touching the structure.
    std::atomic_thread_fence(std::memory_order_seq_cst);
    slots_[slot].epoch.store(kQuiescent, std::memory_order_seq_cst);
}

void EpochManager::Retire(std::function<void()> deleter) {
    // Bump first, then record. The bump's effect is that any reader
    // entering AFTER this point will witness the new (post-bump) epoch
    // and will not be a concern for this retire — they'll only see the
    // post-mutation tree state, no dangling ref to the retired pointer.
    const uint64_t e =
        global_epoch_.fetch_add(1, std::memory_order_acq_rel) + 1;
    std::lock_guard lk(retired_mu_);
    retired_.push_back({e, std::move(deleter)});
}

uint64_t EpochManager::MinActiveEpochLocked() const noexcept {
    uint64_t min_e = kQuiescent;
    for (const auto& slot : slots_) {
        const uint64_t v = slot.epoch.load(std::memory_order_acquire);
        if (v < min_e) min_e = v;
    }
    return min_e;
}

std::size_t EpochManager::Reclaim() {
    // Nothing may be retired between the look at the readers and the walk: a
    // reader that came in between could still see it.
    std::lock_guard lk(retired_mu_);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    const uint64_t safe = MinActiveEpochLocked();
    std::size_t freed = 0;
    // Safety condition: retire_at <= min_active. Reasoning — a reader that
    // observed `global_epoch == X` has, by the acquire/release pairing on
    // global_epoch and the children atoms, also observed every writer store
    // that preceded the bump-to-X. So a reader with witness X cannot hold
    // a stale pointer to a node retired AT epoch X (the writer stored the
    // replacement before bumping). Strict less-than would be too
    // conservative and leave items dangling forever when retire_at equals
    // the only reader's witness.
    auto last = retired_.size();
    for (std::size_t i = 0; i < last; ) {
        if (retired_[i].epoch <= safe) {
            retired_[i].deleter();
            retired_[i] = std::move(retired_[last - 1]);
            --last;
            ++freed;
        } else {
            ++i;
        }
    }
    retired_.resize(last);
    return freed;
}

std::size_t EpochManager::ForceReclaimAll() {
    std::lock_guard lk(retired_mu_);
    const std::size_t n = retired_.size();
    for (auto& r : retired_) r.deleter();
    retired_.clear();
    return n;
}

std::size_t EpochManager::PendingRetires() const noexcept {
    std::lock_guard lk(retired_mu_);
    return retired_.size();
}

std::size_t EpochManager::ActiveReaders() const noexcept {
    std::size_t n = 0;
    for (const auto& slot : slots_) {
        if (slot.epoch.load(std::memory_order_acquire) != kQuiescent) ++n;
    }
    return n;
}

// ---------------------------------------------------------------------------
// EpochGuard
// ---------------------------------------------------------------------------

EpochGuard::EpochGuard(EpochManager& mgr) noexcept : mgr_(&mgr), slot_(mgr.EnterRead()) {}

EpochGuard::~EpochGuard() {
    if (mgr_) mgr_->ExitRead(slot_);
}

EpochGuard::EpochGuard(EpochGuard&& o) noexcept : mgr_(o.mgr_), slot_(o.slot_) {
    o.mgr_ = nullptr;
}

EpochGuard& EpochGuard::operator=(EpochGuard&& o) noexcept {
    if (this != &o) {
        if (mgr_) mgr_->ExitRead(slot_);
        mgr_  = o.mgr_;
        slot_ = o.slot_;
        o.mgr_ = nullptr;
    }
    return *this;
}

}  // namespace kvcache::node::prefix
