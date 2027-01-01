// OrderedLogStore — the ordered key space behind the agentstate.v1 service (M1).
//
// An in-memory std::map holds every live key; an append-only log file makes
// it durable. Commits that wait for the disk go there together: as ONE record with all of
// their batches, so that after a crash all of them are there or none. In V2 a mark at the
// beginning of the file then says that the log is acknowledged up to there, with a sync of
// its own. Nobody sees or hears of a change before that. Open() replays the log. An append
// that a crash cut off is truncated and every record before it is kept; a damaged record
// makes Open fail, also when it is the last one. V2 tells the two apart by the mark, V1 by
// what the bytes look like (see persist/torn_tail.h).
//
// The bytes on disk are described in log_format.h.
//
// A thread rewrites the log from the live map once it is longer than compact_min_bytes and
// twice what the live data takes. Writes go on meanwhile: the thread copies the map part by
// part, and after each part it adds the batches that were committed since. Every batch sets
// or deletes whole values, so the last change of a key always comes last in the new file.
// At the end, with the lock: the rest, fsync, rename. A new V1 log ends with a record of no
// mutations, so that live data is never in the last one. An empty path keeps everything in
// memory only.
#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "session/log_format.h"
#include "session/state_store.h"
#include "session/turn_lock.h"

namespace kvcache::node::session {

class NewLog;

// Writes a log to `path`, over what is there: the batches of `next` until it returns false.
// Then all of it is on the disk, but its name may not be.
bool WriteLog(const std::string& path, LogFormat format, const std::function<bool(std::vector<Mutation>*)>& next,
              std::string* err);

class OrderedLogStore : public StateStore {
   public:
    static constexpr std::size_t kDefaultCompactMinBytes = 64u << 20;

    // Open (create if absent) the log at `path` and replay it. An empty path
    // gives a non-durable in-memory store. Returns nullptr with *err set, and
    // the file untouched, when it cannot be opened, created or read in full,
    // is in use by another process, is damaged, or has another format.
    static std::unique_ptr<OrderedLogStore> Open(const std::string& path, LogFormat format,
                                                 std::string* err,
                                                 std::size_t  compact_min_bytes =
                                                     kDefaultCompactMinBytes);
    static std::unique_ptr<OrderedLogStore> Open(const std::string& path, std::string* err,
                                                 std::size_t compact_min_bytes =
                                                     kDefaultCompactMinBytes) {
        return Open(path, LogFormat::kV1, err, compact_min_bytes);
    }

    ~OrderedLogStore() override;
    OrderedLogStore(const OrderedLogStore&)            = delete;
    OrderedLogStore& operator=(const OrderedLogStore&) = delete;

    // For a V2 log that Open refuses because of its end: gives up what comes after the last
    // record that can be read, and puts `instead` there. Until all of this is done, Open refuses
    // the log. Fails if the end is good, or if records follow the damage.
    static bool DropDamagedEnd(const std::string& path, const std::vector<Mutation>& instead, std::string* err);

    // If the remains of a failed write cannot be removed, or the mark cannot be written, every
    // later change is refused (kUnknown) until the log is opened again.
    CommitResult Commit(const std::vector<Check>& checks, const std::vector<Mutation>& batch,
                        std::string* err) override;
    std::optional<std::string> Get(const std::string& key) const override;
    std::vector<KV>            Scan(const ScanOptions& o, bool* has_more) const override;
    std::size_t                DeletePrefix(const std::string& prefix, std::string* err) override;

    // Waits for a compaction that begins after this call, so what was deleted before is not in
    // the log file any more. On failure the log stays as it is.
    bool CompactNow(std::string* err);
    // One is running or about to.
    bool CompactionRunning() const;

    std::size_t LiveBytes() const;  // sum of key + value sizes in the map
    std::size_t LogBytes() const;   // current log file size; 0 in memory

   private:
    using Map = std::map<std::string, std::string>;
    struct Request;

    OrderedLogStore() = default;

    Map::const_iterator EndOfPrefix(const std::string& prefix) const;
    bool HoldsLocked(const Check& c) const;
    void LeadCommits() noexcept;
    void CommitLocked(const std::vector<Request*>& group);
    bool AppendLocked(const std::vector<const std::vector<Mutation>*>& batches, std::string* err);
    bool MarkLocked(std::string* err);
    void ApplyToMapLocked(const std::vector<Mutation>& batch, std::vector<Mutation>* undo = nullptr);
    void WaitForRoom(std::unique_lock<TurnLock>& lk);

    void CompactorLoop();
    bool Compact(std::string* err);
    bool CopyLive(NewLog& to, std::string* err);
    std::vector<std::vector<Mutation>> TakePendingLocked();

    mutable TurnLock   mu_;
    Map                map_;
    std::string        path_;
    LogFormat          format_ = LogFormat::kV1;
    LogHeader          header_;            // V2 only
    int                mark_              = 0;  // V2 only: which one is the newer
    uint64_t           next_number_       = 1;
    int                fd_                = -1;
    bool               broken_            = false;
    std::size_t        log_bytes_         = 0;
    std::size_t        live_bytes_        = 0;
    std::size_t        compact_min_bytes_ = kDefaultCompactMinBytes;

    // Commits that wait. The first one takes as many as it can along, and then the next one
    // that still waits does the same. Taken with mu_ or without it, never the other way round.
    std::mutex           queue_mu_;
    std::deque<Request*> queue_;
    bool                 leading_ = false;

    // Of the compaction. Each request has a number; one run serves all that came before it.
    std::thread                 compactor_;
    std::condition_variable_any wake_;      // the thread: there is a request, or stop_
    std::condition_variable_any finished_;  // CompactNow
    std::condition_variable_any room_;      // see WaitForRoom
    uint64_t                    requested_ = 0;
    uint64_t                    served_    = 0;
    std::string                 last_error_;  // of the last run; empty = it went well
    std::chrono::steady_clock::time_point not_before_{};  // after a failure
    bool                                  stop_      = false;
    bool                                  recording_ = false;  // commits go to pending_, too
    std::vector<std::vector<Mutation>>    pending_;
    std::size_t                           pending_bytes_ = 0;
};

}  // namespace kvcache::node::session
