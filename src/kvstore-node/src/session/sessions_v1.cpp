// SessionsV1 — see sessions_v1.h.
#include "session/sessions_v1.h"

#include <algorithm>
#include <functional>
#include <utility>

#include "session/session_keys.h"

namespace kvcache::node::session {

namespace {

Answer OldFormat() {
    return {Reason::kOldFormat, "the state directory has the old format. --upgrade-state brings it to the new one"};
}
Answer Done(bool ok, std::string err) { return ok ? Answer{} : Answer{Reason::kUnknownOutcome, std::move(err)}; }

}  // namespace

std::mutex& SessionsV1::StripeFor(const SessionName& s) {
    const std::size_t h = std::hash<std::string>{}(s.tenant) * 31 + std::hash<std::string>{}(s.session);
    return stripes_[h % stripes_.size()];
}

Answer SessionsV1::OpenWriter(const SessionName&, std::string*, uint64_t*) { return OldFormat(); }
Answer SessionsV1::Get(const SessionName&, SessionInfo*) const { return OldFormat(); }

Answer SessionsV1::Append(const SessionName& s, const std::vector<std::string_view>& items, const WriteId& id,
                          uint64_t* next_seq) {
    if (id.given()) return OldFormat();
    const std::string           prefix = SessionKey(s, 'I');
    std::lock_guard<std::mutex> lk(StripeFor(s));
    ScanOptions last;
    last.prefix     = prefix;
    last.limit      = 1;
    last.reverse    = true;
    bool       more = false;
    const auto tail = store_->Scan(last, &more);
    uint64_t   seq  = tail.empty() ? 1 : NumberOf(tail[0].key) + 1;
    std::vector<Mutation> batch;
    batch.reserve(items.size());
    for (const auto item : items) {
        std::string key = prefix;
        PutU64BE(&key, seq++);
        batch.push_back({Mutation::kPut, std::move(key), std::string(item)});
    }
    std::string err;
    if (!store_->Apply(batch, &err)) return Done(false, err);
    *next_seq = seq;
    return {};
}

Answer SessionsV1::Items(const SessionName& s, std::size_t limit, uint64_t before_seq, ItemPage* page) const {
    *page = ReadPage(*store_, SessionKey(s, 'I'), limit, before_seq);
    // V1 uses a number again after a pop, so it is good for the next page only.
    page->seqs.resize(std::min<std::size_t>(page->seqs.size(), 1));
    return {};
}

Answer SessionsV1::Pop(const SessionName& s, uint64_t expect_seq, const WriteId& id, Popped* popped) {
    *popped = {};
    if (id.given() || expect_seq != 0) return OldFormat();
    std::lock_guard<std::mutex> lk(StripeFor(s));
    ScanOptions o;
    o.prefix  = SessionKey(s, 'I');
    o.limit   = 1;
    o.reverse = true;
    bool more = false;
    auto kvs  = store_->Scan(o, &more);
    if (kvs.empty()) return {};
    std::string err;
    if (!store_->Apply({{Mutation::kDel, kvs[0].key, {}}}, &err)) return Done(false, err);
    popped->found = true;
    popped->item  = std::move(kvs[0].value);
    return {};
}

Answer SessionsV1::Clear(const SessionName& s, uint64_t expect_generation, const WriteId& id, Cleared* cleared) {
    *cleared = {};
    if (id.given() || expect_generation != 0) return OldFormat();
    std::lock_guard<std::mutex> lk(StripeFor(s));
    std::string err;
    cleared->removed = store_->DeletePrefix(SessionKey(s, 'I'), &err);
    return Done(err.empty(), err);
}

Answer SessionsV1::Fork(const SessionName& source, const SessionName& target, uint64_t* copied) {
    *copied = 0;
    // In the order of their addresses, so that two forks the other way round do not wait for each other.
    std::mutex* a = &StripeFor(source);
    std::mutex* b = &StripeFor(target);
    if (std::less<>{}(b, a)) std::swap(a, b);
    std::unique_lock<std::mutex> la(*a), lb;
    if (b != a) lb = std::unique_lock<std::mutex>(*b);

    const std::string src = SessionKey(source, 'I'), dst = SessionKey(target, 'I');
    bool        more = false;
    ScanOptions probe;
    probe.prefix = dst;
    probe.limit  = 1;
    if (!store_->Scan(probe, &more).empty()) return {Reason::kNotEmpty, "target session is not empty"};
    ScanOptions all;
    all.prefix = src;
    std::vector<Mutation> batch;
    for (auto& kv : store_->Scan(all, &more)) {
        batch.push_back({Mutation::kPut, dst + kv.key.substr(src.size()), std::move(kv.value)});
    }
    std::string err;
    if (!store_->Apply(batch, &err)) return Done(false, err);
    *copied = batch.size();
    return {};
}

}  // namespace kvcache::node::session
