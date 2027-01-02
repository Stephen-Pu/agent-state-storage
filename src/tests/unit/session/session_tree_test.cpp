// SessionTree: numbered requests are carried out once, whatever is lost, repeated or late.
#include "session/session_tree.h"

#include <unistd.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <deque>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "session/ordered_log_store.h"

namespace {

namespace fs = std::filesystem;
using namespace kvcache::node::session;
using std::chrono::hours;

using Strings = std::vector<std::string>;
const SessionName kS{"acme", "s"};

// Lets somebody else come first, or fails.
class Meddling final : public StateStore {
   public:
    explicit Meddling(StateStore* under) : under_(under) {}

    std::function<void()>         before_commit;  // once
    mutable std::function<void()> before_scan;    // once
    bool                  fail    = false;
    int                   commits = 0;

    CommitResult Commit(const std::vector<Check>& checks, const std::vector<Mutation>& batch, std::string* err) override {
        ++commits;
        if (auto f = std::exchange(before_commit, nullptr)) f();
        if (fail) return *err = "the disk is gone", CommitResult::kUnknown;
        return under_->Commit(checks, batch, err);
    }
    std::optional<std::string> Get(const std::string& key) const override { return under_->Get(key); }
    std::vector<KV> Scan(const ScanOptions& o, bool* more) const override {
        if (auto f = std::exchange(before_scan, nullptr)) f();
        return under_->Scan(o, more);
    }
    std::size_t DeletePrefix(const std::string& p, std::string* err) override { return under_->DeletePrefix(p, err); }

   private:
    StateStore* under_;
};

std::string Name(const ::testing::TestParamInfo<bool>& p) { return p.param ? "Restarted" : "GoesOn"; }

// With the parameter, Pause() compacts the log and opens it again.
class SessionTreeTest : public ::testing::TestWithParam<bool> {
   protected:
    void SetUp() override {
        std::string name = ::testing::UnitTest::GetInstance()->current_test_info()->name();
        std::replace(name.begin(), name.end(), '/', '_');
        dir_ = fs::temp_directory_path() / ("session_tree_test_" + std::to_string(::getpid()) + "_" + name);
        fs::remove_all(dir_);
        fs::create_directories(dir_);
        Start();
    }
    void TearDown() override {
        tree.reset();
        store.reset();
        fs::remove_all(dir_);
    }
    void Start() {
        tree.reset();
        store.reset();
        std::string err;
        store = OrderedLogStore::Open((dir_ / "state.log").string(), LogFormat::kV2, &err);
        ASSERT_TRUE(store) << err;
        tree = Another(store.get());
    }
    void Pause() {
        if (!GetParam()) return;
        std::string err;
        ASSERT_TRUE(store->CompactNow(&err)) << err;
        Start();
    }
    // With locks of its own, as if it were in another process.
    std::unique_ptr<SessionTree> Another(StateStore* on) {
        return std::make_unique<SessionTree>(on, [this] { return now; });
    }

    fs::path                         dir_;
    int64_t                          now = 1'000'000'000;
    std::unique_ptr<OrderedLogStore> store;
    std::unique_ptr<SessionTree>     tree;
};

std::string NewWriter(SessionTree& t, const SessionName& s = kS) {
    std::string w;
    uint64_t    generation = 0;
    const auto  a          = t.OpenWriter(s, &w, &generation);
    EXPECT_TRUE(a.ok()) << a.why;
    EXPECT_EQ(w.size(), 32u);
    return w;
}

// 0 if it was refused; then *reason says why.
uint64_t Append(SessionTree& t, const Strings& items, const WriteId& id = {}, Reason* reason = nullptr,
                const SessionName& s = kS) {
    uint64_t   next = 0;
    const auto a    = t.Append(s, {items.begin(), items.end()}, id, &next);
    if (reason) *reason = a.reason;
    else EXPECT_TRUE(a.ok()) << a.why;
    return a.ok() ? next : 0;
}

struct Pop {
    Reason      reason = Reason::kNone;
    Popped      popped;
    bool        operator==(const Pop& o) const {
        return reason == o.reason && popped.found == o.popped.found && popped.seq == o.popped.seq && popped.item == o.popped.item;
    }
};
Pop PopIt(SessionTree& t, uint64_t expect_seq = 0, const WriteId& id = {}, const SessionName& s = kS) {
    Pop p;
    p.reason = t.Pop(s, expect_seq, id, &p.popped).reason;
    return p;
}

struct Clear {
    Reason  reason = Reason::kNone;
    Cleared cleared;
};
Clear ClearIt(SessionTree& t, uint64_t expect_generation = 0, const WriteId& id = {}, const SessionName& s = kS) {
    Clear c;
    c.reason = t.Clear(s, expect_generation, id, &c.cleared).reason;
    return c;
}

ItemPage Page(const SessionTree& t, std::size_t limit = 0, uint64_t before = 0, const SessionName& s = kS) {
    ItemPage   p;
    const auto a = t.Items(s, limit, before, &p);
    EXPECT_TRUE(a.ok()) << a.why;
    EXPECT_EQ(p.items.size(), p.seqs.size());
    return p;
}
Strings Items(const SessionTree& t, const SessionName& s = kS) { return Page(t, 0, 0, s).items; }

SessionInfo Info(const SessionTree& t, const SessionName& s = kS) {
    SessionInfo i;
    const auto  a = t.Get(s, &i);
    EXPECT_TRUE(a.ok()) << a.why;
    return i;
}

}  // namespace

INSTANTIATE_TEST_SUITE_P(, SessionTreeTest, ::testing::Bool(), Name);

TEST_P(SessionTreeTest, NumbersAreNeverUsedTwice) {
    EXPECT_FALSE(Info(*tree).exists);
    EXPECT_EQ(Append(*tree, {"a", "b", "c"}), 4u);
    EXPECT_EQ(PopIt(*tree).popped.item, "c");
    Pause();
    EXPECT_EQ(Append(*tree, {"d"}), 5u);
    EXPECT_EQ(Page(*tree).seqs, (std::vector<uint64_t>{1, 2, 4}));
    EXPECT_EQ(Info(*tree).last_seq, 4u);

    const auto c = ClearIt(*tree);
    EXPECT_EQ(c.cleared.removed, 3u);
    EXPECT_EQ(c.cleared.generation, 2u);
    Pause();
    EXPECT_TRUE(Items(*tree).empty());
    bool more = false;
    EXPECT_TRUE(store->Scan({.prefix = SessionKey(kS, 'I')}, &more).empty());  // not only out of sight
    EXPECT_TRUE(Info(*tree).exists);
    EXPECT_EQ(Info(*tree).last_seq, 0u);
    EXPECT_EQ(Append(*tree, {"e"}), 6u);
    EXPECT_EQ(Page(*tree).seqs, (std::vector<uint64_t>{5}));
    EXPECT_EQ(Page(*tree).generation, 2u);
    EXPECT_EQ(Info(*tree).generation, 2u);
}

// Until the last line of each of these, the writer has not heard the first answer.
TEST_P(SessionTreeTest, RetryAfterALostReplyAppendsOnce) {
    const std::string w = NewWriter(*tree);
    EXPECT_EQ(Append(*tree, {"a", "b"}, {w, 1}), 3u);
    Pause();
    Append(*tree, {"of somebody else"});
    Pause();
    EXPECT_EQ(Append(*tree, {"a", "b"}, {w, 1}), 3u);
    EXPECT_EQ(Items(*tree), (Strings{"a", "b", "of somebody else"}));
    EXPECT_EQ(Append(*tree, {"c"}, {w, 2}), 5u);
}

TEST_P(SessionTreeTest, RetryAfterALostReplyPopsOnce) {
    Append(*tree, {"a", "b"});
    const std::string w     = NewWriter(*tree);
    const Pop         first = PopIt(*tree, 2, {w, 1});
    EXPECT_EQ(first.reason, Reason::kNone);
    EXPECT_TRUE(first.popped.found);
    EXPECT_EQ(first.popped.seq, 2u);
    EXPECT_EQ(first.popped.item, "");  // the writer has read it, or could not say its number
    Pause();
    Append(*tree, {"of somebody else"});
    Pause();
    EXPECT_EQ(PopIt(*tree, 2, {w, 1}), first);
    EXPECT_EQ(Items(*tree), (Strings{"a", "of somebody else"}));
}

TEST_P(SessionTreeTest, RetryAfterALostReplyClearsOnce) {
    Append(*tree, {"a", "b"});
    const std::string w = NewWriter(*tree);
    EXPECT_EQ(ClearIt(*tree, 1, {w, 1}).cleared.removed, 2u);
    Pause();
    Append(*tree, {"of somebody else"});
    Pause();
    const auto again = ClearIt(*tree, 1, {w, 1});
    EXPECT_EQ(again.reason, Reason::kNone);
    EXPECT_EQ(again.cleared.removed, 2u);
    EXPECT_EQ(again.cleared.generation, 2u);
    EXPECT_EQ(Items(*tree), (Strings{"of somebody else"}));
    EXPECT_EQ(Append(*tree, {"c"}, {w, 2}), 5u);  // it did this itself, so it may go on
}

TEST_P(SessionTreeTest, PopRefusesWhenTheLastItemChanged) {
    Append(*tree, {"a", "b"});
    const uint64_t b = Info(*tree).last_seq;
    Append(*tree, {"c"});
    Pause();
    EXPECT_EQ(PopIt(*tree, b).reason, Reason::kConflict);
    EXPECT_EQ(PopIt(*tree, b, {NewWriter(*tree), 1}).reason, Reason::kConflict);
    EXPECT_EQ(Items(*tree), (Strings{"a", "b", "c"}));
    EXPECT_EQ(PopIt(*tree, b + 1).popped.seq, b + 1);
    ClearIt(*tree);
    EXPECT_EQ(PopIt(*tree, b).reason, Reason::kConflict);
    EXPECT_EQ(PopIt(*tree, 1, {}, {"acme", "no such session"}).reason, Reason::kConflict);
    EXPECT_FALSE(PopIt(*tree).popped.found);
    EXPECT_FALSE(PopIt(*tree, 0, {}, {"acme", "no such session"}).popped.found);
    EXPECT_FALSE(Info(*tree, {"acme", "no such session"}).exists);
}

TEST_P(SessionTreeTest, ClearRefusesAnotherGeneration) {
    Append(*tree, {"a"});
    const std::string w = NewWriter(*tree);
    EXPECT_EQ(ClearIt(*tree, 2).reason, Reason::kConflict);
    EXPECT_EQ(ClearIt(*tree, 2, {w, 1}).reason, Reason::kConflict);
    EXPECT_EQ(ClearIt(*tree, 1, {}, {"acme", "no such session"}).reason, Reason::kConflict);
    EXPECT_EQ(ClearIt(*tree, 0, {}, {"acme", "no such session"}).cleared.removed, 0u);
    EXPECT_FALSE(Info(*tree, {"acme", "no such session"}).exists);
    Pause();
    EXPECT_EQ(Items(*tree), (Strings{"a"}));
    EXPECT_EQ(ClearIt(*tree, 1, {w, 2}).cleared.generation, 2u);
    EXPECT_EQ(ClearIt(*tree, 1, {w, 1}).reason, Reason::kNumberGap);
}

TEST_P(SessionTreeTest, AnotherContentUnderTheSameNumberIsRefused) {
    const std::string w = NewWriter(*tree);
    Append(*tree, {"ab", "c"}, {w, 1});
    Pause();
    Reason r;
    for (const Strings& other : {Strings{"a", "bc"}, Strings{"ab"}, Strings{"ab", "c", ""}, Strings{}, Strings{"ab", "d"}}) {
        Append(*tree, other, {w, 1}, &r);
        EXPECT_EQ(r, Reason::kContentDiffers);
    }
    EXPECT_EQ(PopIt(*tree, 2, {w, 1}).reason, Reason::kContentDiffers);
    EXPECT_EQ(ClearIt(*tree, 1, {w, 1}).reason, Reason::kContentDiffers);
    EXPECT_EQ(Items(*tree), (Strings{"ab", "c"}));

    EXPECT_EQ(PopIt(*tree, 2, {w, 2}).reason, Reason::kNone);
    EXPECT_EQ(PopIt(*tree, 1, {w, 2}).reason, Reason::kContentDiffers);
    EXPECT_EQ(ClearIt(*tree, 2, {w, 2}).reason, Reason::kContentDiffers);
    EXPECT_EQ(ClearIt(*tree, 1, {w, 3}).reason, Reason::kNone);
    EXPECT_EQ(ClearIt(*tree, 2, {w, 3}).reason, Reason::kContentDiffers);
    // The answer has to be right for the whole request.
    EXPECT_EQ(Append(*tree, {}, {w, 4}), 3u);
    EXPECT_EQ(Append(*tree, {}, {w, 4}), 3u);
}

TEST_P(SessionTreeTest, AGapIsRefused) {
    const std::string w = NewWriter(*tree);
    for (const uint64_t n : {1, 2, 3}) Append(*tree, {"item " + std::to_string(n)}, {w, n});
    Pause();
    Reason r;
    for (const uint64_t n : {uint64_t{1}, uint64_t{2}, uint64_t{5}, ~uint64_t{0}}) {
        Append(*tree, {"item " + std::to_string(n)}, {w, n}, &r);
        EXPECT_EQ(r, Reason::kNumberGap) << n;
        EXPECT_EQ(PopIt(*tree, 3, {w, n}).reason, Reason::kNumberGap) << n;
        EXPECT_EQ(ClearIt(*tree, 1, {w, n}).reason, Reason::kNumberGap) << n;
    }
    EXPECT_EQ(Items(*tree).size(), 3u);
    EXPECT_EQ(Append(*tree, {"d"}, {w, 4}), 5u);
}

TEST_P(SessionTreeTest, AWriterIsForItsSessionOnly) {
    const std::string w = NewWriter(*tree);
    EXPECT_NE(NewWriter(*tree), w);
    Reason r;
    for (const SessionName& s : {SessionName{"acme", "t"}, SessionName{"other", "s"}}) {
        Append(*tree, {"a"}, {w, 1}, &r, s);
        EXPECT_EQ(r, Reason::kStaleWriter);
        EXPECT_FALSE(Info(*tree, s).exists);
    }
    for (const std::string& id : {w.substr(1), w + "0", std::string("x")}) {
        Append(*tree, {"a"}, {id, 1}, &r);
        EXPECT_EQ(r, Reason::kStaleWriter);
    }
}

TEST_P(SessionTreeTest, AWriterOfTheOldGenerationIsRefused) {
    const std::string w = NewWriter(*tree), other = NewWriter(*tree), elsewhere = NewWriter(*tree, {"acme", "t"});
    Append(*tree, {"a"}, {other, 1});
    EXPECT_EQ(ClearIt(*tree, 1, {w, 1}).reason, Reason::kNone);
    Pause();
    Reason r;
    for (const uint64_t n : {1, 2}) {
        Append(*tree, {"a"}, {other, n}, &r);
        EXPECT_EQ(r, Reason::kStaleWriter);
    }
    EXPECT_EQ(Append(*tree, {"b"}, {w, 2}), 3u);
    EXPECT_EQ(Append(*tree, {"b"}, {elsewhere, 1}, nullptr, {"acme", "t"}), 2u);
    ClearIt(*tree);  // by a client without a number
    Append(*tree, {"c"}, {w, 3}, &r);
    EXPECT_EQ(r, Reason::kStaleWriter);
}

TEST_P(SessionTreeTest, AnExpiredWriterIsRefused) {
    const std::string w = NewWriter(*tree), busy = NewWriter(*tree);
    Append(*tree, {"a"}, {w, 1});
    now += hours(20) / std::chrono::milliseconds(1);
    Append(*tree, {"b"}, {busy, 1});
    std::string err;
    EXPECT_EQ(tree->DropIdleWriters(hours(24), &err), 0u) << err;
    now += hours(5) / std::chrono::milliseconds(1);
    EXPECT_EQ(tree->DropIdleWriters(hours(24), &err), 1u) << err;
    now = 0;  // the clock is set back
    Pause();
    Reason r;
    for (const uint64_t n : {1, 2}) {
        Append(*tree, {"a"}, {w, n}, &r);
        EXPECT_EQ(r, Reason::kStaleWriter);
    }
    EXPECT_EQ(Append(*tree, {"c"}, {busy, 2}), 4u);
    EXPECT_EQ(Items(*tree), (Strings{"a", "b", "c"}));
}

// 7 pops B, and there are two copies of it. Somebody appends C before the first one arrives,
// and takes it away before the second one does.
TEST_P(SessionTreeTest, AConflictUsesUpTheNumber) {
    const std::string w = NewWriter(*tree);
    for (uint64_t n = 1; n <= 6; ++n) Append(*tree, {n == 6 ? "B" : "a"}, {w, n});
    Append(*tree, {"C"});
    EXPECT_EQ(PopIt(*tree, 6, {w, 7}).reason, Reason::kConflict);
    Pause();
    EXPECT_EQ(PopIt(*tree).popped.item, "C");
    Pause();
    EXPECT_EQ(PopIt(*tree, 6, {w, 7}).reason, Reason::kConflict);
    EXPECT_EQ(Items(*tree).back(), "B");
    EXPECT_EQ(PopIt(*tree, 6, {w, 8}).popped.seq, 6u);
    EXPECT_EQ(PopIt(*tree, 6, {w, 8}).popped.seq, 6u);
    EXPECT_EQ(Items(*tree).size(), 5u);

    EXPECT_EQ(ClearIt(*tree, 2, {w, 9}).reason, Reason::kConflict);
    EXPECT_EQ(ClearIt(*tree, 2, {w, 9}).reason, Reason::kConflict);
    EXPECT_EQ(ClearIt(*tree, 1, {w, 9}).reason, Reason::kContentDiffers);
}

// B is in one place at the end: in the session, with the writer, or with somebody else.
TEST_P(SessionTreeTest, LateCopiesInEveryOrder) {
    enum { kFirst, kSecond, kAppendC, kPopLast, kDoItAgain, kSteps };
    std::vector<int> order(kSteps);
    for (int i = 0; i < kSteps; ++i) order[i] = i;
    int orders = 0;
    do {
        const auto at = [&](int step) { return std::find(order.begin(), order.end(), step) - order.begin(); };
        if (at(kDoItAgain) < at(kFirst) || at(kPopLast) < at(kAppendC)) continue;
        ++orders;
        const SessionName s{"acme", "order " + std::to_string(orders)};
        Append(*tree, {"A", "B"}, {}, nullptr, s);
        const std::string w = NewWriter(*tree, s);
        bool              with_writer = false, with_other = false;
        for (const int step : order) {
            if (orders % 7 == 0) Pause();
            switch (step) {
                case kFirst: with_writer = PopIt(*tree, 2, {w, 1}, s).reason == Reason::kNone; break;
                case kSecond: PopIt(*tree, 2, {w, 1}, s); break;  // nobody hears the answer
                case kAppendC: Append(*tree, {"C"}, {}, nullptr, s); break;
                case kPopLast: with_other = PopIt(*tree, 0, {}, s).popped.item == "B"; break;
                case kDoItAgain:
                    if (!with_writer && Info(*tree, s).last_seq == 2) {
                        with_writer = PopIt(*tree, 2, {w, 2}, s).reason == Reason::kNone;
                    }
                    break;
            }
        }
        const auto items = Items(*tree, s);
        const int  there = static_cast<int>(std::count(items.begin(), items.end(), "B"));
        EXPECT_EQ(there + with_writer + with_other, 1) << ::testing::PrintToString(order);
    } while (std::next_permutation(order.begin(), order.end()));
    EXPECT_EQ(orders, 30);
}

// Else the second copy could be carried out after the writer has given up.
TEST_P(SessionTreeTest, ARefusalThatIsNotSavedIsUnknown) {
    Append(*tree, {"a", "b"});
    const std::string w = NewWriter(*tree);
    Meddling          m(store.get());
    const auto        t = Another(&m);
    m.fail              = true;
    EXPECT_EQ(PopIt(*t, 1, {w, 1}).reason, Reason::kUnknownOutcome);
    EXPECT_EQ(ClearIt(*t, 7, {w, 1}).reason, Reason::kUnknownOutcome);
    EXPECT_EQ(PopIt(*t, 1).reason, Reason::kConflict);  // this one cannot be repeated anyway
    uint64_t   next = 0;
    const auto a    = t->Append(kS, {"c"}, {w, 1}, &next);
    EXPECT_EQ(a.reason, Reason::kUnknownOutcome);
    EXPECT_NE(a.why.find("the disk is gone"), std::string::npos) << a.why;
    m.fail = false;
    Pause();
    EXPECT_EQ(PopIt(*tree, 1, {w, 1}).reason, Reason::kConflict);
    EXPECT_EQ(Items(*tree), (Strings{"a", "b"}));
}

// Both copies have seen the session, and not the receipt of the other one.
TEST_P(SessionTreeTest, TwoCopiesAtOnceGetOneAnswer) {
    for (const bool conflict_first : {false, true}) {
        const SessionName s{"acme", conflict_first ? "conflict" : "done"};
        Append(*tree, {"a", "b"}, {}, nullptr, s);
        const std::string w = NewWriter(*tree, s);
        if (!conflict_first) Append(*tree, {"c"}, {}, nullptr, s);
        Meddling   m(store.get());
        const auto slow   = Another(&m);
        Pop        other;
        m.before_commit = [&] {
            if (conflict_first) Append(*tree, {"c"}, {}, nullptr, s);
            else EXPECT_EQ(PopIt(*tree, 3, {}, s).popped.seq, 3u);
            other = PopIt(*tree, 2, {w, 1}, s);
        };
        const Pop mine = PopIt(*slow, 2, {w, 1}, s);
        EXPECT_EQ(other.reason, conflict_first ? Reason::kConflict : Reason::kNone);
        EXPECT_EQ(mine, other);
        EXPECT_EQ(Items(*tree, s).size(), conflict_first ? 3u : 1u);
        Pause();
        EXPECT_EQ(PopIt(*tree, 2, {w, 1}, s), other);
    }
}

// Whoever works on the same store without the same locks.
TEST_P(SessionTreeTest, WhatCameFirstCounts) {
    Append(*tree, {"a", "b"});
    Meddling   m(store.get());
    const auto slow = Another(&m);

    m.before_commit = [&] { Append(*tree, {"first"}); };
    EXPECT_EQ(Append(*slow, {"second"}), 5u);
    m.before_commit = [&] { Append(*tree, {"last"}); };
    EXPECT_EQ(PopIt(*slow).popped.item, "last");
    m.before_commit = [&] { PopIt(*tree); };
    EXPECT_EQ(PopIt(*slow).popped.item, "first");
    EXPECT_EQ(Items(*tree), (Strings{"a", "b"}));

    // A new writer, and a clear that did not see it.
    std::string w;
    m.before_commit = [&] { w = NewWriter(*tree); };
    EXPECT_EQ(ClearIt(*slow).cleared.removed, 2u);
    Reason r;
    Append(*tree, {"c"}, {w, 1}, &r);
    EXPECT_EQ(r, Reason::kStaleWriter);
    m.before_commit = [&] { ClearIt(*tree); };
    uint64_t generation = 0;
    EXPECT_TRUE(slow->OpenWriter(kS, &w, &generation).ok());
    EXPECT_EQ(generation, 3u);
    EXPECT_EQ(Append(*tree, {"c"}, {w, 1}), 7u);

    m.before_commit = [&] { Append(*tree, {"d"}); };
    EXPECT_EQ(ClearIt(*slow).cleared.removed, 2u);
    EXPECT_TRUE(Items(*tree).empty());
    // The session is new for both.
    const SessionName n{"acme", "new"};
    m.before_commit = [&] { Append(*tree, {"first"}, {}, nullptr, n); };
    EXPECT_EQ(Append(*slow, {"second"}, {}, nullptr, n), 3u);

    uint64_t copied = 0;
    const SessionName to{"acme", "fork"};
    m.before_commit = [&] { Append(*tree, {"third"}, {}, nullptr, n); };
    EXPECT_TRUE(slow->Fork(n, to, &copied).ok());
    EXPECT_EQ(Items(*tree, to), (Strings{"first", "second", "third"}));
    m.before_commit = [&] { Append(*tree, {"taken"}, {}, nullptr, {"acme", "fork 2"}); };
    EXPECT_EQ(slow->Fork(n, {"acme", "fork 2"}, &copied).reason, Reason::kNotEmpty);
    EXPECT_EQ(Items(*tree, {"acme", "fork 2"}), (Strings{"taken"}));
}

TEST_P(SessionTreeTest, AWriterThatCameBackIsNotForgotten) {
    const std::string w = NewWriter(*tree), idle = NewWriter(*tree);
    now += hours(25) / std::chrono::milliseconds(1);
    Meddling   m(store.get());
    const auto slow = Another(&m);
    m.before_commit = [&] { Append(*tree, {"a"}, {w, 1}); };
    std::string err;
    EXPECT_EQ(slow->DropIdleWriters(hours(24), &err), 1u) << err;
    EXPECT_EQ(Append(*tree, {"b"}, {w, 2}), 3u);
    Reason r;
    Append(*tree, {"b"}, {idle, 1}, &r);
    EXPECT_EQ(r, Reason::kStaleWriter);

    now += hours(25) / std::chrono::milliseconds(1);
    m.fail = true;
    EXPECT_EQ(slow->DropIdleWriters(hours(24), &err), 0u);
    EXPECT_NE(err.find("the disk is gone"), std::string::npos) << err;
}

TEST_P(SessionTreeTest, IdleWritersOfAllTenantsAreForgotten) {
    std::set<std::string> tenants = {"", "a", "aa", "b", std::string("a\0b", 3), "\xff\xff", std::string(300, 'x')};
    for (const auto& t : tenants) {
        for (int i = 0; i < 3; ++i) NewWriter(*tree, {t, "s" + std::to_string(i)});
        Append(*tree, {"an item"}, {}, nullptr, {t, "s0"});
        std::string err;
        ASSERT_TRUE(store->Apply({{Mutation::kPut, EncodeKey(t, 'R', "W"), "a record"}}, &err)) << err;
    }
    for (int i = 0; i < 2500; ++i) NewWriter(*tree, {"many", "s"});
    Pause();
    now += 1000;
    std::string err;
    EXPECT_EQ(tree->DropIdleWriters(std::chrono::milliseconds(1000), &err), 0u) << err;
    now += 1;
    EXPECT_EQ(tree->DropIdleWriters(std::chrono::milliseconds(1000), &err), 3 * tenants.size() + 2500) << err;
    EXPECT_EQ(err, "");
    for (const auto& t : tenants) {
        EXPECT_EQ(Items(*tree, {t, "s0"}), (Strings{"an item"}));
        EXPECT_TRUE(store->Get(EncodeKey(t, 'R', "W")).has_value());
    }
    EXPECT_EQ(tree->DropIdleWriters(std::chrono::milliseconds(0), &err), 0u);
}

TEST_P(SessionTreeTest, PagesGoBackToTheFirstItem) {
    Strings all;
    for (int i = 0; i < 10; ++i) all.push_back("item " + std::to_string(i));
    Append(*tree, all);
    PopIt(*tree);
    all.back() = "after a gap";
    Append(*tree, {all.back()});
    Append(*tree, {"of another session"}, {}, nullptr, {"acme", "s2"});
    Pause();
    Strings  got;
    uint64_t before = 0;
    for (bool more = true; more;) {
        const ItemPage p = Page(*tree, 3, before);
        EXPECT_LE(p.items.size(), 3u);
        got.insert(got.begin(), p.items.begin(), p.items.end());
        EXPECT_TRUE(std::is_sorted(p.seqs.begin(), p.seqs.end()));
        before = p.seqs.front();
        more   = p.has_more;
    }
    EXPECT_EQ(got, all);
    EXPECT_EQ(before, 1u);
    EXPECT_TRUE(Page(*tree, 0, 1).items.empty());
    const ItemPage none = Page(*tree, 0, 0, {"acme", "no such session"});
    EXPECT_TRUE(none.items.empty() && !none.has_more && none.generation == 0);

    const SessionName big{"acme", "big"};
    for (char c : {'x', 'y', 'z'}) Append(*tree, {std::string(3u << 20, c)}, {}, nullptr, big);
    const ItemPage p = Page(*tree, 0, 0, big);
    EXPECT_EQ(p.seqs, (std::vector<uint64_t>{3}));
    EXPECT_TRUE(p.has_more);
}

// Else a page would look like the end of a session that was cleared in the middle of it.
TEST_P(SessionTreeTest, WhatIsReadIsOfTheGenerationThatIsNamed) {
    Append(*tree, {"a", "b", "c"});
    Meddling   m(store.get());
    const auto slow  = Another(&m);
    const auto clear = [&] {
        ClearIt(*tree);
        Append(*tree, {"new"});
    };
    m.before_scan    = clear;
    const ItemPage p = Page(*slow, 0, 3);
    EXPECT_EQ(p.generation, 2u);
    EXPECT_TRUE(p.items.empty());
    m.before_scan       = clear;
    const SessionInfo i = Info(*slow);
    EXPECT_EQ(i.generation, 3u);
    EXPECT_EQ(i.last_seq, 5u);
}

TEST_P(SessionTreeTest, AForkIsACopy) {
    Append(*tree, {"a", "b", "c"});
    PopIt(*tree);
    Append(*tree, {"d"});
    const SessionName to{"acme", "fork"};
    uint64_t          copied = 0;
    EXPECT_TRUE(tree->Fork(kS, to, &copied).ok());
    EXPECT_EQ(copied, 3u);
    Pause();
    PopIt(*tree);
    EXPECT_EQ(Items(*tree, to), (Strings{"a", "b", "d"}));
    EXPECT_EQ(tree->Fork(kS, to, &copied).reason, Reason::kNotEmpty);
    EXPECT_EQ(copied, 0u);

    // Into a session that was there: none of its numbers comes back.
    const uint64_t last = Info(*tree, to).last_seq;
    ClearIt(*tree, 0, {}, to);
    EXPECT_TRUE(tree->Fork(kS, to, &copied).ok());
    EXPECT_EQ(Items(*tree, to), (Strings{"a", "b"}));
    EXPECT_GT(Page(*tree, 0, 0, to).seqs.front(), last);
    const uint64_t next = Append(*tree, {"e"}, {}, nullptr, to);
    EXPECT_EQ(Page(*tree, 0, 0, to).seqs.back() + 1, next);

    EXPECT_TRUE(tree->Fork({"acme", "no such session"}, {"acme", "x"}, &copied).ok());
    EXPECT_EQ(copied, 0u);
    EXPECT_FALSE(Info(*tree, {"acme", "x"}).exists);
    ClearIt(*tree);
    EXPECT_TRUE(tree->Fork(kS, {"acme", "x"}, &copied).ok());
    EXPECT_EQ(copied, 0u);
    EXPECT_FALSE(Info(*tree, {"acme", "x"}).exists);
    Append(*tree, {"f"});
    EXPECT_TRUE(tree->Fork(kS, {"acme", "x"}, &copied).ok());
    EXPECT_EQ(Items(*tree, {"acme", "x"}), (Strings{"f"}));
}

TEST_P(SessionTreeTest, AnAppendOfNothingMakesNoSession) {
    EXPECT_EQ(Append(*tree, {}), 1u);
    EXPECT_FALSE(Info(*tree).exists);
    Append(*tree, {"a"});
    EXPECT_EQ(Append(*tree, {}), 2u);
}

TEST_P(SessionTreeTest, NamesThatAreTheBeginningOfOthersDoNotMix) {
    std::string generation;
    PutU64BE(&generation, 1);
    const std::vector<SessionName> all = {{"t", "s"}, {"t", "s" + generation}, {"t", "s" + generation + generation},
                                          {"t", "sa"}, {"ts", "a"}, {"", "ts"}};
    std::vector<std::string> writers;
    for (const auto& s : all) {
        writers.push_back(NewWriter(*tree, s));
        Append(*tree, {"of " + s.tenant + "/" + s.session}, {writers.back(), 1}, nullptr, s);
    }
    Pause();
    for (std::size_t i = 0; i < all.size(); ++i) {
        EXPECT_EQ(Items(*tree, all[i]), (Strings{"of " + all[i].tenant + "/" + all[i].session}));
        EXPECT_EQ(Append(*tree, {"b"}, {writers[i], 2}, nullptr, all[i]), 3u);  // no clear before has met it
        EXPECT_EQ(ClearIt(*tree, 0, {}, all[i]).cleared.removed, 2u);
    }
}

TEST_P(SessionTreeTest, WhatCannotBeReadIsNotOverwritten) {
    Append(*tree, {"a"});
    const std::string w = NewWriter(*tree), head = SessionKey(kS, 'H');
    const auto        put = [&](const std::string& key, const std::string& value) {
        std::string err;
        ASSERT_TRUE(store->Apply({{Mutation::kPut, key, value}}, &err)) << err;
    };
    const std::string good = *store->Get(head);
    for (const std::string& bad : {std::string(), good.substr(1), good + "x"}) {
        put(head, bad);
        Reason r;
        Append(*tree, {"b"}, {}, &r);
        EXPECT_EQ(r, Reason::kDamaged);
        Append(*tree, {"b"}, {w, 1}, &r);
        EXPECT_EQ(r, Reason::kDamaged);
        EXPECT_EQ(PopIt(*tree).reason, Reason::kDamaged);
        EXPECT_EQ(ClearIt(*tree).reason, Reason::kDamaged);
        SessionInfo i;
        ItemPage    p;
        uint64_t    copied = 0, generation = 0;
        std::string writer;
        EXPECT_EQ(tree->Get(kS, &i).reason, Reason::kDamaged);
        EXPECT_EQ(tree->Items(kS, 0, 0, &p).reason, Reason::kDamaged);
        EXPECT_EQ(tree->OpenWriter(kS, &writer, &generation).reason, Reason::kDamaged);
        EXPECT_EQ(tree->Fork(kS, {"acme", "x"}, &copied).reason, Reason::kDamaged);
        EXPECT_EQ(tree->Fork({"acme", "x"}, kS, &copied).reason, Reason::kDamaged);
        EXPECT_EQ(store->Get(head), bad);
    }
    put(head, good);
    const std::string receipt = SessionKey(kS, 'W') + w, was = *store->Get(receipt);
    for (const std::string& bad : {std::string(), was.substr(1), was.substr(8), was + "x"}) {
        put(receipt, bad);
        Reason r;
        Append(*tree, {"b"}, {w, 1}, &r);
        EXPECT_EQ(r, Reason::kDamaged);
        EXPECT_EQ(store->Get(receipt), bad);
    }
    now += 1;
    std::string err;
    EXPECT_EQ(tree->DropIdleWriters(std::chrono::milliseconds(0), &err), 0u);
    EXPECT_NE(err, "");
    put(receipt, was);
    EXPECT_EQ(Append(*tree, {"b"}, {w, 1}), 3u);
}

TEST_P(SessionTreeTest, EveryWriterGetsItsItemsInOnce) {
    constexpr int kWriters = 6, kItems = 60;
    std::vector<std::thread> threads;
    for (int i = 0; i < kWriters; ++i) {
        threads.emplace_back([&, i] {
            const auto        mine = Another(store.get());  // without the locks of the others
            const std::string w    = NewWriter(*mine);
            for (int n = 1; n <= kItems; ++n) {
                const Strings  item = {std::to_string(i) + "/" + std::to_string(n)};
                const uint64_t seq  = Append(*mine, item, {w, static_cast<uint64_t>(n)});
                // A second copy, now and then from another process.
                EXPECT_EQ(Append(n % 2 ? *mine : *tree, item, {w, static_cast<uint64_t>(n)}), seq);
            }
        });
    }
    for (auto& t : threads) t.join();
    Pause();
    const ItemPage   p = Page(*tree);
    std::vector<int> last(kWriters);
    ASSERT_EQ(p.items.size(), static_cast<std::size_t>(kWriters * kItems));
    for (const auto& item : p.items) {
        const int i = std::stoi(item), n = std::stoi(item.substr(item.find('/') + 1));
        EXPECT_EQ(n, ++last[static_cast<std::size_t>(i)]) << item;
    }
    for (std::size_t i = 0; i < p.seqs.size(); ++i) ASSERT_EQ(p.seqs[i], i + 1);
}

// Two writers and a client without a number, against the simplest thing that is right.
TEST_P(SessionTreeTest, RandomCallsMatchAModel) {
    struct Request {
        int      kind = 0;  // append, pop, clear
        Strings  items;
        uint64_t expect                       = 0;
        bool     operator==(const Request&) const = default;
    };
    struct Result {
        Reason                reason = Reason::kNone;
        std::vector<uint64_t> numbers;
        bool                  operator==(const Result&) const = default;
    };
    struct Writer {
        std::string id;
        bool        stale = false;
        uint64_t    number = 0;
        Request     last;
        Result      result;
    };
    std::vector<std::pair<uint64_t, std::string>> items;
    uint64_t            generation = 1, next = 1;
    std::vector<Writer> writers;
    std::mt19937        random(GetParam() ? 7 : 8);
    const auto          pick = [&](int n) { return static_cast<int>(random() % static_cast<unsigned>(n)); };

    const auto carry_out = [&](const Request& q, std::size_t by) -> Result {
        if (q.kind == 0) {
            for (const auto& i : q.items) items.emplace_back(next++, i);
            return {Reason::kNone, {next}};
        }
        if (q.kind == 1) {
            if (items.empty() || items.back().first != q.expect) return {Reason::kConflict, {}};
            items.pop_back();
            return {Reason::kNone, {q.expect}};
        }
        if (q.expect != generation) return {Reason::kConflict, {}};
        const uint64_t n = items.size();
        items.clear();
        for (std::size_t i = 0; i < writers.size(); ++i) writers[i].stale |= i != by;
        return {Reason::kNone, {n, ++generation}};
    };
    const auto model = [&](const Request& q, std::size_t by, uint64_t number) -> Result {
        if (by == writers.size()) return carry_out(q, by);
        Writer& w = writers[by];
        if (w.stale) return {Reason::kStaleWriter, {}};
        if (number == w.number) return q == w.last ? w.result : Result{Reason::kContentDiffers, {}};
        if (number != w.number + 1) return {Reason::kNumberGap, {}};
        const Result r = carry_out(q, by);
        w.number       = number;
        w.last         = q;
        w.result       = r;
        return r;
    };
    const auto real = [&](const Request& q, const WriteId& id) -> Result {
        if (q.kind == 0) {
            Reason         r;
            const uint64_t n = Append(*tree, q.items, id, &r);
            return {r, r == Reason::kNone ? std::vector<uint64_t>{n} : std::vector<uint64_t>{}};
        }
        if (q.kind == 1) {
            const Pop p = PopIt(*tree, q.expect, id);
            return {p.reason, p.popped.found ? std::vector<uint64_t>{p.popped.seq} : std::vector<uint64_t>{}};
        }
        const auto c = ClearIt(*tree, q.expect, id);
        return {c.reason, c.reason == Reason::kNone ? std::vector<uint64_t>{c.cleared.removed, c.cleared.generation}
                                                    : std::vector<uint64_t>{}};
    };

    NewWriter(*tree);  // so that the session is there
    std::map<Reason, int> seen;
    for (int step = 0; step < 4000; ++step) {
        for (std::size_t i = 0; i < 2; ++i) {
            if (i < writers.size() && !(writers[i].stale && pick(3) == 0)) continue;
            Writer w;
            w.id = NewWriter(*tree);
            if (i < writers.size()) writers[i] = w;
            else writers.push_back(w);
        }
        const std::size_t by     = static_cast<std::size_t>(pick(3));
        uint64_t          number = by < 2 ? writers[by].number + 1 : 0;
        Request           q;
        q.kind = pick(20) == 0 ? 2 : pick(2);
        if (q.kind == 0) {
            for (int i = pick(3); i >= 0; --i) q.items.push_back("item " + std::to_string(pick(5)));
        } else if (q.kind == 1) {
            q.expect = (items.empty() ? next : items.back().first) + (pick(4) == 0 ? 1 : 0);
        } else {
            q.expect = generation + (pick(4) == 0 ? 1 : 0);
        }
        if (by < 2 && writers[by].number > 0) {
            const int late = pick(10);
            if (late < 4) number = writers[by].number;
            if (late < 3) q = writers[by].last;
            if (late == 4) number -= static_cast<uint64_t>(pick(3));
            if (late == 5) ++number;
        }
        const Result expected = model(q, by, number);
        ++seen[expected.reason];
        ASSERT_EQ(real(q, by < 2 ? WriteId{writers[by].id, number} : WriteId{}), expected) << "step " << step;
        if (step % 50 == 0) {
            if (step % 500 == 0) Pause();
            const ItemPage p = Page(*tree);
            ASSERT_EQ(p.items.size(), items.size()) << "step " << step;
            for (std::size_t i = 0; i < items.size(); ++i) {
                ASSERT_EQ(p.seqs[i], items[i].first);
                ASSERT_EQ(p.items[i], items[i].second);
            }
            ASSERT_EQ(Info(*tree).generation, generation);
        }
    }
    for (const Reason r : {Reason::kNone, Reason::kConflict, Reason::kStaleWriter, Reason::kNumberGap, Reason::kContentDiffers}) {
        EXPECT_GT(seen[r], 20) << static_cast<int>(r);
    }
}
