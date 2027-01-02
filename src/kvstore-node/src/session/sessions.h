// Sessions — what the items of sessions can do. There is one implementation for each format
// of the state directory: SessionsV1, which stays as it was in M1, and SessionTree.
//
// A writer numbers its requests 1, 2, 3, ... and sends the next one only after the answer.
// If the answer is lost, it sends the same request with the same number: either the first copy
// was carried out and the answer comes again, or this one is carried out.
#pragma once

#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace kvcache::node::session {

struct SessionName {
    std::string tenant;
    std::string session;
};

// Receipts keep these numbers, so they must not change.
enum class Reason : uint8_t {
    kNone           = 0,
    kConflict       = 1,  // the session is not as the request expects it
    kStaleWriter    = 2,  // no such writer, or not any more
    kNumberGap      = 3,
    kContentDiffers = 4,  // another request had this number
    kOtherStore     = 5,
    kOldFormat      = 6,
    kUnknownOutcome = 7,  // it may have been carried out, or not
    kNotEmpty       = 8,  // the target of a fork
    kDamaged        = 9,
};

struct [[nodiscard]] Answer {
    Reason      reason = Reason::kNone;
    std::string why;  // for people

    bool ok() const { return reason == Reason::kNone; }
};
inline Answer OldFormat() {
    return {Reason::kOldFormat, "the state directory has the old format. --upgrade-state brings it to the new one"};
}

// Without a writer a request cannot be told from a second copy of it.
struct WriteId {
    std::string writer;
    uint64_t    number = 0;  // from 1

    bool given() const { return !writer.empty(); }
};

struct SessionInfo {
    bool     exists     = false;
    uint64_t generation = 0;
    uint64_t last_seq   = 0;  // of the last item that is there; 0 = none
};

struct ItemPage {
    std::vector<std::string> items;          // oldest first
    std::vector<uint64_t>    seqs;           // their numbers; in V1 only that of the first one
    bool                     has_more   = false;  // older ones remain
    uint64_t                 generation = 0;      // 0 in V1
};

struct Popped {
    bool        found = false;
    uint64_t    seq   = 0;  // 0 in V1
    std::string item;       // empty if the caller knew its number
};

struct Cleared {
    uint64_t removed    = 0;
    uint64_t generation = 0;  // the new one; 0 in V1
};

class Sessions {
   public:
    // Of the items of one page, which has at least one.
    static constexpr std::size_t kMaxPageBytes = 4u << 20;

    virtual ~Sessions() = default;

    virtual Answer OpenWriter(const SessionName& s, std::string* writer, uint64_t* generation) = 0;
    virtual Answer Get(const SessionName& s, SessionInfo* info) const = 0;

    virtual Answer Append(const SessionName& s, const std::vector<std::string_view>& items, const WriteId& id,
                          uint64_t* next_seq) = 0;
    // The last `limit` items before `before_seq`. 0 = no limit, and from the end.
    virtual Answer Items(const SessionName& s, std::size_t limit, uint64_t before_seq, ItemPage* page) const = 0;
    // `expect_seq` is the number of the last item as far as the caller knows. 0 = whatever it
    // is, which only a request without a number may say: its receipt does not keep the item.
    virtual Answer Pop(const SessionName& s, uint64_t expect_seq, const WriteId& id, Popped* popped) = 0;
    // Other writers of the session have to open again.
    virtual Answer Clear(const SessionName& s, uint64_t expect_generation, const WriteId& id, Cleared* cleared) = 0;
    virtual Answer Fork(const SessionName& source, const SessionName& target, uint64_t* copied) = 0;

    // Forgets the writers that have written nothing for so long. Returns how many; *err is set
    // if not all could be looked at.
    virtual std::size_t DropIdleWriters(std::chrono::milliseconds idle, std::string* err) = 0;
};

}  // namespace kvcache::node::session
