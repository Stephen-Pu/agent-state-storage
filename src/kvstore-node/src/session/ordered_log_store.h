// OrderedLogStore — the ordered key space behind the agentstate.v1 service (M1).
//
// An in-memory std::map holds every live key; an append-only log file makes
// it durable. Each Commit() writes ONE record holding the whole batch, fsyncs
// it, and only then updates the map, so a batch is all-or-nothing across a
// crash. Open() replays the log. An append that a crash cut off is truncated and
// every record before it is kept; a damaged record makes Open fail, also when it
// is the last one (same discipline as StateWal, see persist/torn_tail.h).
//
// The bytes on disk are described in log_format.h.
//
// The log is rewritten from the live map (temp file + fsync + rename) once it
// exceeds max(compact_min_bytes, 2 x live bytes). It then ends with a record of
// no mutations, so that live data is never in the last one. An empty path keeps
// everything in memory only.
#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "session/log_format.h"
#include "session/state_store.h"

namespace kvcache::node::session {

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

    // If the remains of a failed write cannot be removed, every later change is refused
    // (kUnknown) until the log is opened again.
    CommitResult Commit(const std::vector<Check>& checks, const std::vector<Mutation>& batch,
                        std::string* err) override;
    std::optional<std::string> Get(const std::string& key) const override;
    std::vector<KV>            Scan(const ScanOptions& o, bool* has_more) const override;
    std::size_t                DeletePrefix(const std::string& prefix, std::string* err) override;

    std::size_t LiveBytes() const;  // sum of key + value sizes in the map
    std::size_t LogBytes() const;   // current log file size; 0 in memory

   private:
    using Map = std::map<std::string, std::string>;

    OrderedLogStore() = default;

    Map::const_iterator EndOfPrefix(const std::string& prefix) const;
    bool HoldsLocked(const Check& c) const;
    bool CommitLocked(const std::vector<Mutation>& batch, std::string* err);
    bool AppendLocked(const std::vector<Mutation>& batch, std::string* err);
    void ApplyToMapLocked(const std::vector<Mutation>& batch);
    bool MaybeCompactLocked(std::string* err);

    mutable std::mutex mu_;
    Map                map_;
    std::string        path_;
    LogFormat          format_ = LogFormat::kV1;
    LogHeader          header_;            // V2 only
    uint64_t           next_number_       = 1;
    int                fd_                = -1;
    bool               broken_            = false;
    std::size_t        log_bytes_         = 0;
    std::size_t        live_bytes_        = 0;
    std::size_t        compact_min_bytes_ = kDefaultCompactMinBytes;
};

}  // namespace kvcache::node::session
