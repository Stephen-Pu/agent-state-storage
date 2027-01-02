// SessionTree — the sessions of a V2 directory.
//
// A commit checks the head of the session and the receipt of the writer, and changes them
// together with the items. So this holds even if others work on the same store; the locks only
// spare them the repetition.
#pragma once

#include <array>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "session/session_keys.h"
#include "session/sessions.h"
#include "session/state_store.h"

namespace kvcache::node::session {

class SessionTree final : public Sessions {
   public:
    using Clock = std::function<int64_t()>;  // milliseconds since 1970

    // The store is borrowed.
    explicit SessionTree(StateStore* store, Clock now = SystemTime);

    Answer OpenWriter(const SessionName& s, std::string* writer, uint64_t* generation) override;
    Answer Get(const SessionName& s, SessionInfo* info) const override;
    Answer Append(const SessionName& s, const std::vector<std::string_view>& items, const WriteId& id,
                  uint64_t* next_seq) override;
    Answer Items(const SessionName& s, std::size_t limit, uint64_t before_seq, ItemPage* page) const override;
    Answer Pop(const SessionName& s, uint64_t expect_seq, const WriteId& id, Popped* popped) override;
    Answer Clear(const SessionName& s, uint64_t expect_generation, const WriteId& id, Cleared* cleared) override;
    Answer Fork(const SessionName& source, const SessionName& target, uint64_t* copied) override;
    std::size_t DropIdleWriters(std::chrono::milliseconds idle, std::string* err) override;

    static int64_t SystemTime();

   private:
    static constexpr std::size_t kStripes = 1024;

    using Digest = std::array<uint8_t, 32>;
    // One change of a session, and what the writer hears of it.
    struct Edit {
        bool                  exists  = false;  // the session, before
        SessionHead           head;
        bool                  changes = false;
        std::vector<Mutation> batch;
        std::vector<uint64_t> result;
    };
    // Refuses before it changes the edit, or not at all.
    using Plan = std::function<Answer(Edit*)>;

    // Carries out what `plan` says, or gives the answer that the request had before. `plan`
    // runs again if something else came first.
    Answer Change(const SessionName& s, const WriteId& id, const Digest& request, const Plan& plan,
                  std::vector<uint64_t>* result);
    // Calls `read` with the head, if the session is there, and again if a clear came in between.
    // So what it reads belongs to the generation that it was told.
    Answer Read(const SessionName& s, const std::function<void(const SessionHead&)>& read) const;
    std::vector<KV> Last(const SessionName& s, uint64_t generation, bool keys_only) const;
    std::mutex& StripeFor(const SessionName& s);

    StateStore*                      store_;
    const Clock                      now_;
    std::array<std::mutex, kStripes> stripes_;
};

}  // namespace kvcache::node::session
