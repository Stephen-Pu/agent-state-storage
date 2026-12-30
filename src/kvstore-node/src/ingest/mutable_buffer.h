// LLD §3.4 — Mutable buffer pool for streaming write.
//
// One `IngestHandle` per in-flight streaming write. Each handle owns:
//   * a Pinned tier slot (acquired at Reserve)
//   * a watermark (managed by ingest/watermark.h)
//   * a TTL deadline; the sweeper drops unsealed handles after the TTL
//
// Lifecycle:
//
//   Reserve  ──▶ active ──Seal──▶ sealed (handle remains valid until Release)
//                  │
//                  └──TTL expiry──▶ aborted (slot released; bytes discarded)
//
// MVP simplifications:
//   * No CrossNUMA placement — one PinnedTier pool, one NUMA domain.
//   * No partial-seal — each handle seals exactly one ART leaf.
//   * The sweeper is a thread on the manager; it scans active handles every
//     `sweep_interval_seconds` and frees expired entries.
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <unordered_map>
#include <vector>

#include "tier/tier_manager.h"

namespace kvcache::node::ingest {

using IngestHandle = uint64_t;
inline constexpr IngestHandle kInvalidIngestHandle = 0;

struct IngestSlot {
    void*    addr     = nullptr;
    uint64_t bytes    = 0;
    uint32_t mr_key   = 0;
};

class MutableBufferPool {
   public:
    struct Options {
        std::chrono::seconds default_ttl       {300};   // 5 min, LLD §3.4
        std::chrono::seconds sweep_interval    {30};
        bool                 start_sweeper     = true;
    };

    MutableBufferPool(tier::TierManager* tm, const Options& opts);
    ~MutableBufferPool();
    MutableBufferPool(const MutableBufferPool&)            = delete;
    MutableBufferPool& operator=(const MutableBufferPool&) = delete;

    // Reserve a new ingest handle, which expires when it is not renewed for
    // `ttl` (zero: default_ttl). Returns kInvalidIngestHandle if the
    // pinned-tier pool is exhausted, even without what has expired.
    IngestHandle Reserve(std::chrono::seconds ttl = std::chrono::seconds::zero());

    // Look up the slot for an outstanding handle. Returns nullopt if the
    // handle is unknown (released, aborted, or never issued).
    std::optional<IngestSlot> GetSlot(IngestHandle h);

    // Start the ttl again. False if the handle is gone or has expired.
    bool Renew(IngestHandle h);

    // Copy bytes into the slot and start the ttl again. Nobody else gets the
    // slot before that has ended, also if the handle is released meanwhile.
    // False if the handle is gone, has expired or is held, or if the bytes do
    // not fit in.
    bool Write(IngestHandle h, uint64_t offset, const void* data, std::size_t n);

    // Like GetSlot, and from now on the handle does not expire: the slot is
    // the caller's until Release. nullopt if it is gone, has expired or is being
    // written.
    std::optional<IngestSlot> Hold(IngestHandle h);

    // The handles swept since the last call, for whoever keeps state by handle.
    std::vector<IngestHandle> TakeExpired();

    // Caller-side abort or post-seal release. Returns true if the handle was
    // active and is now gone.
    bool Release(IngestHandle h);

    // Pause / resume the background sweeper (tests use this).
    void StopSweeper();
    void SweepOnce();  // visible for tests

    std::size_t ActiveCount() const noexcept;

   private:
    struct Entry {
        tier::SlotDesc slot;
        std::chrono::seconds                  ttl;
        std::chrono::steady_clock::time_point deadline;  // max(): held
        int  writers  = 0;      // calls of Write under way
        bool released = false;  // goes when the last of them ends
    };
    using Entries = std::unordered_map<IngestHandle, Entry>;
    // The entry of a handle that has not been released. Needs mu_.
    Entries::iterator       Find(IngestHandle h);

    void SweeperLoop();

    tier::TierManager*   tm_;
    Options              opts_;
    mutable std::mutex   mu_;
    Entries              active_;
    std::vector<IngestHandle>               expired_;
    std::atomic<IngestHandle> next_handle_{1};

    std::mutex              stop_mu_;
    std::condition_variable stop_cv_;
    bool                    stop_ = false;  // guarded by stop_mu_
    std::thread          sweeper_;
};

}  // namespace kvcache::node::ingest
