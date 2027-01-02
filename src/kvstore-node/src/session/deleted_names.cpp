// DeletedNames — see deleted_names.h.
#include "session/deleted_names.h"

#include <algorithm>
#include <functional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "b3_facade.h"
#include "session/session_keys.h"

namespace kvcache::node::session {

namespace {

constexpr std::size_t kAtOnce = 1000;  // of Forget, in one commit

using Pair = std::pair<uint64_t, uint64_t>;  // of a tenant: count, floor. Of a name: number, time

std::string Encode(const Pair& p) {
    std::string out;
    PutU64BE(&out, p.first);
    PutU64BE(&out, p.second);
    return out;
}
std::optional<Pair> Decode(std::string_view s) {
    if (s.size() != 16) return std::nullopt;
    return Pair{GetU64BE(s), GetU64BE(s.substr(8))};
}

std::string TenantKey(const std::string& tenant) { return EncodeKey(tenant, 'E', ""); }

// Not the name itself, which may say something about a person.
std::string NameKey(const std::string& tenant, const std::string& name) {
    const std::string whole = EncodeKey(tenant, 'T', name);
    const auto        d     = hash::Blake3_256({reinterpret_cast<const uint8_t*>(whole.data()), whole.size()});
    return EncodeKey(tenant, 'T', {reinterpret_cast<const char*>(d.data()), d.size()});
}

// Of a tenant that has deleted nothing yet: 1 and no floor, as 0 means "not given" in a request.
std::optional<Pair> OfTenant(const std::optional<std::string>& value) { return value ? Decode(*value) : Pair{1, 0}; }

Check Unchanged(const std::string& key, const std::optional<std::string>& value) {
    return value ? Check{Check::kEquals, key, *value} : Check{Check::kAbsent, key, {}};
}

const char kUnreadable[] = "the count of deleted blobs cannot be read";

}  // namespace

DeletedNames::DeletedNames(StateStore* store, Clock now) : store_(store), now_(std::move(now)) {}

std::mutex& DeletedNames::StripeFor(const std::string& tenant) {
    return stripes_[std::hash<std::string>{}(tenant) % stripes_.size()];
}

std::optional<uint64_t> DeletedNames::Count(const std::string& tenant, std::string* err) const {
    const auto t = OfTenant(store_->Get(TenantKey(tenant)));
    if (!t) return *err = kUnreadable, std::nullopt;
    return t->first;
}

CommitResult DeletedNames::FreeSince(const std::string& tenant, const std::string& name, uint64_t count,
                                     std::string* err) const {
    // The name first. Its entry goes in the same commit that raises the floor.
    if (const auto value = store_->Get(NameKey(tenant, name))) {
        const auto last = Decode(*value);
        if (!last) return *err = kUnreadable, CommitResult::kUnknown;
        if (last->first > count) return CommitResult::kConflict;
    }
    const auto t = OfTenant(store_->Get(TenantKey(tenant)));
    if (!t) return *err = kUnreadable, CommitResult::kUnknown;
    // More than there were: nobody was told that.
    return count < t->second || count > t->first ? CommitResult::kConflict : CommitResult::kDone;
}

CommitResult DeletedNames::Add(const std::string& tenant, const std::string& name, std::string* err) {
    const std::string                 key = TenantKey(tenant);
    const std::lock_guard<std::mutex> lk(StripeFor(tenant));
    for (;;) {
        const auto was = store_->Get(key);
        auto       t   = OfTenant(was);
        if (!t) return *err = kUnreadable, CommitResult::kUnknown;
        ++t->first;
        const auto done = store_->Commit({Unchanged(key, was)},
                                         {{Mutation::kPut, key, Encode(*t)},
                                          {Mutation::kPut, NameKey(tenant, name),
                                           Encode({t->first, static_cast<uint64_t>(now_())})}},
                                         err);
        if (done != CommitResult::kConflict) return done;
    }
}

std::size_t DeletedNames::Forget(std::chrono::milliseconds age, std::string* err) {
    const int64_t before    = now_() - age.count();
    std::size_t   forgotten = 0;
    err->clear();
    for (auto tenant = NextTenant(*store_, std::nullopt); tenant; tenant = NextTenant(*store_, tenant)) {
        const std::string key = TenantKey(*tenant);
        ScanOptions       o;
        o.prefix  = EncodeKey(*tenant, 'T', "");
        o.limit   = kAtOnce;
        bool more = true;
        while (more) {
            // Who adds an entry changes that of the tenant. So if this one is as it was, all are.
            const std::lock_guard<std::mutex> lk(StripeFor(*tenant));
            const auto                        was  = store_->Get(key);
            auto                              t    = OfTenant(was);
            const auto                        page = store_->Scan(o, &more);
            std::vector<Mutation>             batch;
            for (const auto& kv : page) {
                const auto last = Decode(kv.value);
                if (!t || !last) {
                    *err = kUnreadable;
                } else if (static_cast<int64_t>(last->second) < before) {
                    t->second = std::max(t->second, last->first);
                    batch.push_back({Mutation::kDel, kv.key, {}});
                }
            }
            if (!batch.empty()) {
                const std::size_t n = batch.size();
                batch.push_back({Mutation::kPut, key, Encode(*t)});
                const auto done = store_->Commit({Unchanged(key, was)}, batch, err);
                if (done == CommitResult::kUnknown) return forgotten;
                if (done == CommitResult::kConflict) {
                    more = true;
                    continue;
                }
                forgotten += n;
            }
            if (!page.empty()) o.start_after = page.back().key;
        }
    }
    return forgotten;
}

}  // namespace kvcache::node::session
