// SessionTree — see session_tree.h.
#include "session/session_tree.h"

#include <functional>
#include <utility>

#include "b3_facade.h"
#include "session/random_id.h"

namespace kvcache::node::session {

namespace {

// Of DropIdleWriters, in one commit.
constexpr std::size_t kReceiptsAtOnce = 1000;

std::span<const uint8_t> Bytes(std::string_view s) { return {reinterpret_cast<const uint8_t*>(s.data()), s.size()}; }

std::string ReceiptKey(const SessionName& s, const std::string& writer) { return SessionKey(s, 'W') + writer; }

// What makes a request the same one. Each part comes with its length.
std::array<uint8_t, 32> DigestOf(char kind, const std::vector<std::string_view>& parts) {
    hash::Hasher h;
    h.Update(Bytes({&kind, 1}));
    for (const auto part : parts) {
        std::string n;
        PutU64BE(&n, part.size());
        h.Update(Bytes(n));
        h.Update(Bytes(part));
    }
    return h.Finalize256();
}
std::array<uint8_t, 32> DigestOf(char kind, uint64_t expected) {
    std::string n;
    PutU64BE(&n, expected);
    return DigestOf(kind, {n});
}

Answer Damaged(const std::string& what) { return {Reason::kDamaged, what + " cannot be read"}; }

// The next tenant after `*tenant`, in the order of the keys. Nothing if there is none.
std::optional<std::string> NextTenant(const StateStore& store, const std::optional<std::string>& tenant) {
    ScanOptions o;
    o.limit     = 1;
    o.keys_only = true;
    if (tenant) o.start_after = EncodeKey(*tenant, '\xff', "");  // no kind comes after this
    bool       more = false;
    const auto next = store.Scan(o, &more);
    if (next.empty()) return std::nullopt;
    const std::string_view key(next[0].key);
    const std::size_t      n = static_cast<std::size_t>(GetU64BE(std::string(4, '\0') + std::string(key.substr(0, 4))));
    return std::string(key.substr(4, n));
}

}  // namespace

// ---- Values ---------------------------------------------------------------

std::string EncodeHead(const SessionHead& h) {
    std::string out;
    for (const uint64_t v : {h.generation, h.next_seq, h.changes}) PutU64BE(&out, v);
    return out;
}

std::optional<SessionHead> DecodeHead(std::string_view s) {
    if (s.size() != 24) return std::nullopt;
    return SessionHead{GetU64BE(s), GetU64BE(s.substr(8)), GetU64BE(s.substr(16))};
}

std::string EncodeReceipt(const WriterReceipt& r) {
    std::string out;
    PutU64BE(&out, r.number);
    PutU64BE(&out, static_cast<uint64_t>(r.used_ms));
    out.push_back(static_cast<char>(r.refused));
    out.append(reinterpret_cast<const char*>(r.request.data()), r.request.size());
    for (const uint64_t v : r.result) PutU64BE(&out, v);
    return out;
}

std::optional<WriterReceipt> DecodeReceipt(std::string_view s) {
    constexpr std::size_t kFixed = 8 + 8 + 1 + 32;
    if (s.size() < kFixed || (s.size() - kFixed) % 8 != 0) return std::nullopt;
    WriterReceipt r;
    r.number  = GetU64BE(s);
    r.used_ms = static_cast<int64_t>(GetU64BE(s.substr(8)));
    r.refused = static_cast<Reason>(s[16]);
    for (std::size_t i = 0; i < r.request.size(); ++i) r.request[i] = static_cast<uint8_t>(s[17 + i]);
    for (std::size_t at = kFixed; at < s.size(); at += 8) r.result.push_back(GetU64BE(s.substr(at)));
    return r;
}

// ---- SessionTree ----------------------------------------------------------

SessionTree::SessionTree(StateStore* store, Clock now) : store_(store), now_(std::move(now)) {}

int64_t SessionTree::SystemTime() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

std::mutex& SessionTree::StripeFor(const SessionName& s) {
    return stripes_[std::hash<std::string>{}(SessionKey(s, 'H')) % kStripes];
}

Answer SessionTree::Change(const SessionName& s, const WriteId& id, const Digest& request, const Plan& plan,
                           std::vector<uint64_t>* result) {
    const std::string           head_key    = SessionKey(s, 'H');
    const std::string           receipt_key = ReceiptKey(s, id.writer);
    std::lock_guard<std::mutex> lk(StripeFor(s));
    for (;;) {
        // The receipt first. If it changes after this, the commit fails.
        std::optional<std::string> receipt;
        if (id.given()) {
            receipt = store_->Get(receipt_key);
            if (!receipt) return {Reason::kStaleWriter, "the session has no such writer, or not any more"};
            auto last = DecodeReceipt(*receipt);
            if (!last) return Damaged("the receipt of the writer");
            if (id.number == last->number) {
                if (request != last->request) return {Reason::kContentDiffers, "another request had this number"};
                *result = std::move(last->result);
                return {last->refused, last->refused == Reason::kNone ? "" : "refused, as it was the first time"};
            }
            if (id.number != last->number + 1) {
                return {Reason::kNumberGap, "the last request of this writer was number " + std::to_string(last->number)};
            }
        }

        Edit       e;
        const auto head = store_->Get(head_key);
        if (head) {
            const auto h = DecodeHead(*head);
            if (!h) return Damaged("the session");
            e.exists = true;
            e.head   = *h;
        }
        Answer             a = plan(&e);
        std::vector<Check> checks;
        if (!a.ok()) {
            // Without a receipt of this answer, a late copy could still be carried out.
            if (!id.given()) return a;
        } else if (e.changes) {
            checks.push_back(head ? Check{Check::kEquals, head_key, *head} : Check{Check::kAbsent, head_key, {}});
            ++e.head.changes;
            e.batch.push_back({Mutation::kPut, head_key, EncodeHead(e.head)});
        }
        if (id.given()) {
            checks.push_back({Check::kEquals, receipt_key, *receipt});
            e.batch.push_back({Mutation::kPut, receipt_key, EncodeReceipt({id.number, now_(), a.reason, request, e.result})});
        }
        if (!e.batch.empty()) {
            std::string err;
            const auto  done = store_->Commit(checks, e.batch, &err);
            if (done == CommitResult::kConflict) continue;
            if (done == CommitResult::kUnknown) return {Reason::kUnknownOutcome, err};
        }
        *result = std::move(e.result);
        return a;
    }
}

Answer SessionTree::Read(const SessionName& s, const std::function<void(const SessionHead&)>& read) const {
    for (uint64_t generation = 0;;) {
        const auto value = store_->Get(SessionKey(s, 'H'));
        if (!value) return {};
        const auto head = DecodeHead(*value);
        if (!head) return Damaged("the session");
        if (head->generation == generation) return {};
        generation = head->generation;
        read(*head);
    }
}

std::vector<KV> SessionTree::Last(const SessionName& s, uint64_t generation, bool keys_only) const {
    ScanOptions o;
    o.prefix    = ItemPrefix(s, generation);
    o.limit     = 1;
    o.reverse   = true;
    o.keys_only = keys_only;
    bool more   = false;
    return store_->Scan(o, &more);
}

Answer SessionTree::OpenWriter(const SessionName& s, std::string* writer, uint64_t* generation) {
    const std::string     id = RandomId();
    std::vector<uint64_t> result;
    // Changes the head, so that a clear at the same time sees the new writer.
    const Answer a = Change(s, {}, {}, [&](Edit* e) {
        e->batch.push_back({Mutation::kPut, ReceiptKey(s, id), EncodeReceipt({.used_ms = now_()})});
        e->changes = true;
        e->result  = {e->head.generation};
        return Answer{};
    }, &result);
    if (!a.ok()) return a;
    *writer     = id;
    *generation = result[0];
    return a;
}

Answer SessionTree::Get(const SessionName& s, SessionInfo* info) const {
    *info = {};
    return Read(s, [&](const SessionHead& head) {
        const auto last = Last(s, head.generation, /*keys_only=*/true);
        *info           = {true, head.generation, last.empty() ? 0 : NumberOf(last[0].key)};
    });
}

Answer SessionTree::Append(const SessionName& s, const std::vector<std::string_view>& items, const WriteId& id,
                           uint64_t* next_seq) {
    std::vector<uint64_t> result;
    const Answer a = Change(s, id, id.given() ? DigestOf('A', items) : Digest{}, [&](Edit* e) {
        const std::string prefix = ItemPrefix(s, e->head.generation);
        e->batch.reserve(items.size() + 2);
        for (const auto item : items) {
            std::string key = prefix;
            PutU64BE(&key, e->head.next_seq++);
            e->batch.push_back({Mutation::kPut, std::move(key), std::string(item)});
        }
        e->changes = !items.empty();
        e->result  = {e->head.next_seq};
        return Answer{};
    }, &result);
    if (a.ok()) *next_seq = result.at(0);
    return a;
}

Answer SessionTree::Items(const SessionName& s, std::size_t limit, uint64_t before_seq, ItemPage* page) const {
    *page = {};
    return Read(s, [&](const SessionHead& head) {
        *page            = ReadPage(*store_, ItemPrefix(s, head.generation), limit, before_seq);
        page->generation = head.generation;
    });
}

Answer SessionTree::Pop(const SessionName& s, uint64_t expect_seq, const WriteId& id, Popped* popped) {
    std::vector<uint64_t> result;
    std::string           item;
    const Answer a = Change(s, id, DigestOf('P', expect_seq), [&](Edit* e) {
        auto last = Last(s, e->head.generation, /*keys_only=*/expect_seq != 0);
        if (expect_seq != 0 && (last.empty() || NumberOf(last[0].key) != expect_seq)) {
            return Answer{Reason::kConflict, "item " + std::to_string(expect_seq) + " is not the last one"};
        }
        if (last.empty()) return Answer{};
        e->result  = {NumberOf(last[0].key)};
        e->changes = true;
        e->batch.push_back({Mutation::kDel, std::move(last[0].key), {}});
        item = std::move(last[0].value);
        return Answer{};
    }, &result);
    *popped = {};
    if (a.ok() && !result.empty()) *popped = {true, result[0], std::move(item)};
    return a;
}

Answer SessionTree::Clear(const SessionName& s, uint64_t expect_generation, const WriteId& id, Cleared* cleared) {
    std::vector<uint64_t> result;
    const Answer a = Change(s, id, DigestOf('C', expect_generation), [&](Edit* e) {
        if (expect_generation != 0 && (!e->exists || e->head.generation != expect_generation)) {
            return Answer{Reason::kConflict, "the session is not at generation " + std::to_string(expect_generation)};
        }
        e->result = {0, 0};
        if (!e->exists) return Answer{};
        ScanOptions o;
        o.keys_only = true;
        bool more   = false;
        o.prefix    = ItemPrefix(s, e->head.generation);
        for (auto& kv : store_->Scan(o, &more)) e->batch.push_back({Mutation::kDel, std::move(kv.key), {}});
        e->result = {e->batch.size(), ++e->head.generation};
        o.prefix  = SessionKey(s, 'W');
        // Also that of this writer. It gets its new one after this, in the same commit.
        for (auto& kv : store_->Scan(o, &more)) e->batch.push_back({Mutation::kDel, std::move(kv.key), {}});
        e->changes = true;
        return Answer{};
    }, &result);
    *cleared = {};
    if (a.ok()) *cleared = {result.at(0), result.at(1)};
    return a;
}

Answer SessionTree::Fork(const SessionName& source, const SessionName& target, uint64_t* copied) {
    *copied = 0;
    // In the order of their addresses, so that two forks the other way round do not wait for each other.
    std::mutex* a = &StripeFor(source);
    std::mutex* b = &StripeFor(target);
    if (std::less<>{}(b, a)) std::swap(a, b);
    std::unique_lock<std::mutex> la(*a), lb;
    if (b != a) lb = std::unique_lock<std::mutex>(*b);

    const std::string from_key = SessionKey(source, 'H'), to_key = SessionKey(target, 'H');
    for (;;) {
        const auto  from = store_->Get(from_key), to = store_->Get(to_key);
        SessionHead head;
        if (to) {
            const auto h = DecodeHead(*to);
            if (!h) return Damaged("the target session");
            head = *h;
            if (!Last(target, head.generation, /*keys_only=*/true).empty()) {
                return {Reason::kNotEmpty, "target session is not empty"};
            }
        }
        if (!from) return {};
        const auto h = DecodeHead(*from);
        if (!h) return Damaged("the source session");

        ScanOptions all;
        all.prefix = ItemPrefix(source, h->generation);
        const std::string     prefix = ItemPrefix(target, head.generation);
        std::vector<Mutation> batch;
        bool                  more = false;
        for (auto& kv : store_->Scan(all, &more)) {
            std::string key = prefix;
            PutU64BE(&key, head.next_seq++);
            batch.push_back({Mutation::kPut, std::move(key), std::move(kv.value)});
        }
        if (batch.empty()) return {};
        const uint64_t n = batch.size();
        ++head.changes;
        batch.push_back({Mutation::kPut, to_key, EncodeHead(head)});
        std::string err;
        const auto  done = store_->Commit({{Check::kEquals, from_key, *from},
                                           to ? Check{Check::kEquals, to_key, *to} : Check{Check::kAbsent, to_key, {}}},
                                          batch, &err);
        if (done == CommitResult::kConflict) continue;
        if (done == CommitResult::kUnknown) return {Reason::kUnknownOutcome, err};
        *copied = n;
        return {};
    }
}

std::size_t SessionTree::DropIdleWriters(std::chrono::milliseconds idle, std::string* err) {
    const int64_t before  = now_() - idle.count();
    std::size_t   dropped = 0;
    err->clear();
    // A receipt that was used in between is not equal any more, and stays.
    const auto drop = [&](const std::vector<KV>& receipts) {
        std::vector<Check>    checks;
        std::vector<Mutation> batch;
        for (const auto& r : receipts) {
            checks.push_back({Check::kEquals, r.key, r.value});
            batch.push_back({Mutation::kDel, r.key, {}});
        }
        const auto done = store_->Commit(checks, batch, err);
        if (done == CommitResult::kDone) dropped += receipts.size();
        return done;
    };
    for (auto tenant = NextTenant(*store_, std::nullopt); tenant; tenant = NextTenant(*store_, tenant)) {
        ScanOptions o;
        o.prefix  = EncodeKey(*tenant, 'W', "");
        o.limit   = kReceiptsAtOnce;
        bool more = true;
        while (more) {
            std::vector<KV> idle_ones;
            for (auto& kv : store_->Scan(o, &more)) {
                o.start_after = kv.key;
                const auto r  = DecodeReceipt(kv.value);
                if (!r) *err = "the receipt of a writer cannot be read";
                else if (r->used_ms < before) idle_ones.push_back(std::move(kv));
            }
            if (idle_ones.empty()) continue;
            auto done = drop(idle_ones);
            if (done == CommitResult::kConflict) {
                for (auto& one : idle_ones) {
                    if ((done = drop({one})) == CommitResult::kUnknown) break;
                }
            }
            if (done == CommitResult::kUnknown) return dropped;
        }
    }
    return dropped;
}

}  // namespace kvcache::node::session
