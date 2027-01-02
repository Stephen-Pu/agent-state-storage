// DeletedNames — keeps a late copy of an upload from bringing back what was deleted.
//
// "Only if there is no such blob" is not enough for an upload that may come late: after a
// delete the name is free again. So who finds no blob is told how many blobs the tenant has
// deleted so far, and each copy of the upload says this number. It is refused if the name was
// deleted after that. To make a blob does not count, as only a delete frees a name.
//
// The entry of a name can go after a while. Then its number becomes the floor of the tenant:
// an upload that says less is refused, whatever its name is. So an upload can be refused
// without need if its number is old, and its client has to ask again.
#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>

#include "session/clock.h"
#include "session/state_store.h"

namespace kvcache::node::session {

class DeletedNames {
   public:
    // The store is borrowed.
    explicit DeletedNames(StateStore* store, Clock now = SystemTime);

    // What an upload has to say that starts now, at least 1. Ask after the name was found to
    // be free. Nothing with *err set if the entry of the tenant cannot be read.
    std::optional<uint64_t> Count(const std::string& tenant, std::string* err) const;

    // kDone if the name was not deleted since then. kUnknown with *err set as above.
    CommitResult FreeSince(const std::string& tenant, const std::string& name, uint64_t count, std::string* err) const;

    // To be called before the blob is deleted, with the lock of its name.
    CommitResult Add(const std::string& tenant, const std::string& name, std::string* err);

    // Lets the entries go that are older than this. Returns how many; *err is set if not all
    // could be looked at.
    std::size_t Forget(std::chrono::milliseconds age, std::string* err);

   private:
    std::mutex& StripeFor(const std::string& tenant);

    StateStore* const          store_;
    const Clock                now_;
    std::array<std::mutex, 64> stripes_;  // spare those who delete at the same time the repetition
};

}  // namespace kvcache::node::session
