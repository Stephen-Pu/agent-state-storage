// SessionsV1 — the sessions of a V1 directory, as in M1. What M2 added needs the new format.
#pragma once

#include <array>
#include <mutex>

#include "session/sessions.h"
#include "session/state_store.h"

namespace kvcache::node::session {

class SessionsV1 final : public Sessions {
   public:
    // The store is borrowed.
    explicit SessionsV1(StateStore* store) : store_(store) {}

    Answer OpenWriter(const SessionName& s, std::string* writer, uint64_t* generation) override;
    Answer Get(const SessionName& s, SessionInfo* info) const override;
    Answer Append(const SessionName& s, const std::vector<std::string_view>& items, const WriteId& id,
                  uint64_t* next_seq) override;
    Answer Items(const SessionName& s, std::size_t limit, uint64_t before_seq, ItemPage* page) const override;
    Answer Pop(const SessionName& s, uint64_t expect_seq, const WriteId& id, Popped* popped) override;
    Answer Clear(const SessionName& s, uint64_t expect_generation, const WriteId& id, Cleared* cleared) override;
    Answer Fork(const SessionName& source, const SessionName& target, uint64_t* copied) override;
    std::size_t DropIdleWriters(std::chrono::milliseconds, std::string*) override { return 0; }

   private:
    std::mutex& StripeFor(const SessionName& s);

    StateStore*                store_;
    std::array<std::mutex, 64> stripes_;
};

}  // namespace kvcache::node::session
