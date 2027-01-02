// StateStore — what the session service needs from its storage: an ordered key space and
// one step that checks and changes it. The service knows nothing else of it, so that
// another store can take the place of the log of a node.
#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace kvcache::node::session {

struct Mutation {
    enum Op : uint8_t { kPut = 1, kDel = 2 };
    Op          op = kPut;
    std::string key;
    std::string value;
};

// What must be true for a change to be made.
struct Check {
    enum Kind {
        kAbsent,     // there is no `key`
        kEquals,     // `key` is there, with `value`
        kNoneUnder,  // no key starts with `key`
    };
    Kind        kind = kAbsent;
    std::string key;
    std::string value;
};

enum class CommitResult {
    kDone,
    kConflict,  // a check does not hold; nothing was changed
    kUnknown,   // an I/O error; the change may be there after a restart
};

struct ScanOptions {
    std::string prefix{};
    std::string start_after{};  // exclusive; empty = from the start of the prefix
    std::string end_before{};   // exclusive; empty = to the end of the prefix
    std::size_t limit     = 0;  // 0 = no limit
    std::size_t max_bytes = 0;  // stop once keys + values would exceed this; 0 = no cap.
                                // At least one entry is always returned.
    bool        reverse   = false;
    bool        keys_only = false;  // leave the values empty
};

struct KV {
    std::string key;
    std::string value;
};

class StateStore {
   public:
    virtual ~StateStore() = default;

    // If every check holds, make the whole batch durable. No other change comes in between,
    // and a crash leaves all of it or nothing. kUnknown sets *err; readers do not see the
    // change then.
    virtual CommitResult Commit(const std::vector<Check>& checks, const std::vector<Mutation>& batch,
                                std::string* err) = 0;

    // Commit without checks. False with *err set if the result is not kDone.
    bool Apply(const std::vector<Mutation>& batch, std::string* err) {
        return Commit({}, batch, err) == CommitResult::kDone;
    }

    virtual std::optional<std::string> Get(const std::string& key) const = 0;

    // Keys under o.prefix strictly between o.start_after and o.end_before, in
    // key order (descending when o.reverse). *has_more is true when o.limit
    // or o.max_bytes cut the result short.
    virtual std::vector<KV> Scan(const ScanOptions& o, bool* has_more) const = 0;

    // Delete every key under `prefix` in one batch. Returns the count deleted;
    // 0 with *err set on failure.
    virtual std::size_t DeletePrefix(const std::string& prefix, std::string* err) = 0;
};

}  // namespace kvcache::node::session
