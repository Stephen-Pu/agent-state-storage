// M1 — OrderedLogStore: ordered map + append-only batch log for agent state.
#include "session/ordered_log_store.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <gtest/gtest.h>
#include <chrono>
#include <cstdio>
#include <map>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "../persist/log_damage.h"
#include "session/log_format.h"

using kvcache::node::session::Check;
using kvcache::node::session::CommitResult;
using kvcache::node::session::kFirstRecordV2;
using kvcache::node::session::KV;
using kvcache::node::session::LogFormat;
using kvcache::node::session::LogReader;
using kvcache::node::session::MarkOffset;
using kvcache::node::session::Mutation;
using kvcache::node::session::OrderedLogStore;
using kvcache::node::session::ScanOptions;

namespace {
Mutation Put(std::string k, std::string v) { return {Mutation::kPut, std::move(k), std::move(v)}; }
Mutation Del(std::string k) { return {Mutation::kDel, std::move(k), {}}; }
std::vector<std::string> Keys(const std::vector<KV>& kvs) {
    std::vector<std::string> out;
    for (const auto& kv : kvs) out.push_back(kv.key);
    return out;
}

const std::map<std::string, std::string> kSessions = {
    {"s1", std::string(700, 'a')}, {"s2", "b"}, {"s3", std::string(300, 'c')}, {"s4", "d"}, {"s5", "e"}};

// A compaction runs in its own thread.
bool ApplyAndSettle(OrderedLogStore& s, const std::vector<Mutation>& batch, std::string* err) {
    const bool ok = s.Apply(batch, err);
    while (s.CompactionRunning()) std::this_thread::sleep_for(std::chrono::microseconds(50));
    return ok;
}

// Every test runs with both formats of the log.
class OrderedLogStoreTest : public ::testing::TestWithParam<LogFormat> {
   protected:
    static bool V2() { return GetParam() == LogFormat::kV2; }
    static std::string TempLogPath(const char* tag) {
        return std::string("ordered_log_store_test_") + tag + (V2() ? "_v2" : "_v1") + ".log";
    }
    static std::unique_ptr<OrderedLogStore> Open(const std::string& path, std::string* err,
                                                 std::size_t compact_min_bytes = 1u << 20) {
        return OrderedLogStore::Open(path, GetParam(), err, compact_min_bytes);
    }

    // Make a log of five sessions and return its bytes. Compacting it leaves one
    // record with all of them.
    // Without what is before the first record.
    static std::size_t RecordBytes(std::size_t log_bytes) { return log_bytes - (V2() ? kFirstRecordV2 : 0); }
    // The places in such a log where something is.
    static std::vector<std::size_t> Used(const std::string& log, std::size_t step) {
        std::vector<std::size_t> out;
        const auto add = [&](std::size_t from, std::size_t to) {
            for (; from < to; from += step) out.push_back(from);
        };
        if (V2()) {
            add(0, 64);
            for (const int which : {0, 1}) add(MarkOffset(which), MarkOffset(which) + 64);
        }
        add(V2() ? kFirstRecordV2 : 0, log.size());
        return out;
    }
    static std::string FiveSessions(const std::string& path, bool compacted) {
        std::remove(path.c_str());
        std::string err;
        auto s = Open(path, &err, compacted ? 4096 : 1 << 20);
        EXPECT_NE(s, nullptr) << err;
        for (const auto& [k, v] : kSessions) EXPECT_TRUE(s->Apply({Put(k, v)}, &err)) << err;
        std::size_t before = 0;
        while (compacted && s->LogBytes() >= before) {
            before = s->LogBytes();
            EXPECT_TRUE(ApplyAndSettle(*s, {Put("s2", "b")}, &err)) << err;
        }
        return kvcache::test::ReadLog(path);
    }

    // Acknowledged sessions must never disappear without a word: Open gives all of
    // them back, or it refuses and leaves the file as it is.
    static void ExpectAllOrRefused(const std::string& path, const std::string& log) {
        kvcache::test::WriteLog(path, log);
        std::string err;
        auto s = Open(path, &err);
        if (s == nullptr) {
            EXPECT_NE(err.find(path), std::string::npos) << err;
        } else {
            for (const auto& [k, v] : kSessions) EXPECT_TRUE(s->Get(k) == v) << k << " is gone";
        }
        // A damaged mark is written anew. Nothing else may change.
        const std::size_t from = s && V2() ? kFirstRecordV2 : 0;
        EXPECT_TRUE(kvcache::test::ReadLog(path).substr(from) == log.substr(from)) << "the file changed";
    }
};
INSTANTIATE_TEST_SUITE_P(Formats, OrderedLogStoreTest, ::testing::Values(LogFormat::kV1, LogFormat::kV2),
                         [](const auto& i) { return std::string(i.param == LogFormat::kV1 ? "V1" : "V2"); });
}  // namespace

TEST_P(OrderedLogStoreTest, PutGetDelete) {
    std::string err;
    auto s = Open("", &err);
    ASSERT_NE(s, nullptr) << err;
    ASSERT_TRUE(s->Apply({Put("a", "1"), Put("b", "2")}, &err)) << err;
    EXPECT_EQ(s->Get("a").value_or("?"), "1");
    ASSERT_TRUE(s->Apply({Del("a")}, &err)) << err;
    EXPECT_FALSE(s->Get("a").has_value());
    EXPECT_EQ(s->Get("b").value_or("?"), "2");
}

TEST_P(OrderedLogStoreTest, ScanPrefixForwardAndReverseWithLimit) {
    std::string err;
    auto s = Open("", &err);
    ASSERT_NE(s, nullptr) << err;
    ASSERT_TRUE(s->Apply({Put("p/1", "a"), Put("p/2", "b"), Put("p/3", "c"), Put("q/1", "d")}, &err));

    bool more = true;
    ScanOptions o;
    o.prefix = "p/";
    EXPECT_EQ(Keys(s->Scan(o, &more)), (std::vector<std::string>{"p/1", "p/2", "p/3"}));
    EXPECT_FALSE(more);

    o.limit = 2;
    EXPECT_EQ(Keys(s->Scan(o, &more)), (std::vector<std::string>{"p/1", "p/2"}));
    EXPECT_TRUE(more);

    o.reverse = true;
    EXPECT_EQ(Keys(s->Scan(o, &more)), (std::vector<std::string>{"p/3", "p/2"}));
    EXPECT_TRUE(more);

    o.limit = 3;
    EXPECT_EQ(Keys(s->Scan(o, &more)), (std::vector<std::string>{"p/3", "p/2", "p/1"}));
    EXPECT_FALSE(more);
}

TEST_P(OrderedLogStoreTest, ScanBoundsAreExclusive) {
    std::string err;
    auto s = Open("", &err);
    ASSERT_NE(s, nullptr) << err;
    ASSERT_TRUE(s->Apply({Put("k1", ""), Put("k2", ""), Put("k3", ""), Put("k4", "")}, &err));
    bool more = false;
    ScanOptions o;
    o.prefix      = "k";
    o.start_after = "k1";
    o.end_before  = "k4";
    EXPECT_EQ(Keys(s->Scan(o, &more)), (std::vector<std::string>{"k2", "k3"}));
    o.reverse = true;
    EXPECT_EQ(Keys(s->Scan(o, &more)), (std::vector<std::string>{"k3", "k2"}));
}

TEST_P(OrderedLogStoreTest, ReopenReplaysLog) {
    const std::string path = TempLogPath("replay");
    std::remove(path.c_str());
    std::string err;
    {
        auto s = Open(path, &err);
        ASSERT_NE(s, nullptr) << err;
        ASSERT_TRUE(s->Apply({Put("x", "1"), Put("y", "2")}, &err));
        ASSERT_TRUE(s->Apply({Del("x"), Put("z", std::string("\0bin\xff", 5))}, &err));
    }
    auto s = Open(path, &err);
    ASSERT_NE(s, nullptr) << err;
    EXPECT_FALSE(s->Get("x").has_value());
    EXPECT_EQ(s->Get("y").value_or("?"), "2");
    EXPECT_EQ(s->Get("z").value_or("?"), std::string("\0bin\xff", 5));
    std::remove(path.c_str());
}

TEST_P(OrderedLogStoreTest, BatchIsAtomicAcrossReopen) {
    const std::string path = TempLogPath("atomic");
    std::remove(path.c_str());
    std::string err;
    off_t first_batch_end = 0;
    std::string marks;
    {
        auto s = Open(path, &err);
        ASSERT_NE(s, nullptr) << err;
        ASSERT_TRUE(s->Apply({Put("a", "1")}, &err));
        first_batch_end = static_cast<off_t>(s->LogBytes());
        marks           = kvcache::test::ReadLog(path).substr(0, V2() ? kFirstRecordV2 : 0);
        ASSERT_TRUE(s->Apply({Put("b", "2"), Put("c", "3"), Put("d", "4")}, &err));
    }
    // Cut the file in the middle of the second batch: none of b/c/d may survive.
    std::string log = kvcache::test::ReadLog(path).substr(0, static_cast<std::size_t>(first_batch_end) + 20);
    log.replace(0, marks.size(), marks);
    kvcache::test::WriteLog(path, log);
    auto s = Open(path, &err);
    ASSERT_NE(s, nullptr) << err;
    EXPECT_EQ(s->Get("a").value_or("?"), "1");
    EXPECT_FALSE(s->Get("b").has_value());
    EXPECT_FALSE(s->Get("c").has_value());
    EXPECT_FALSE(s->Get("d").has_value());
    std::remove(path.c_str());
}

// A crash during the last append. That record was not acknowledged.
TEST_P(OrderedLogStoreTest, UnfinishedLastRecordIsDropped) {
    const std::string path = TempLogPath("torn");
    std::remove(path.c_str());
    std::string err;
    std::size_t first_end = 0;
    std::string marks_before;
    {
        auto s = Open(path, &err);
        ASSERT_NE(s, nullptr) << err;
        ASSERT_TRUE(s->Apply({Put("keep", "v")}, &err));
        first_end = s->LogBytes();
        marks_before = kvcache::test::ReadLog(path).substr(0, kFirstRecordV2);
        ASSERT_TRUE(s->Apply({Put("torn", std::string(1200, 'x')), Put("torn2", "y"), Del("keep")}, &err));
    }
    std::string whole = kvcache::test::ReadLog(path);
    if (V2()) whole.replace(0, kFirstRecordV2, marks_before);
    int n = 0;
    for (const std::string& log : kvcache::test::Unfinished(whole, first_end)) {
        SCOPED_TRACE("case " + std::to_string(n++) + ", " + std::to_string(log.size()) + " bytes");
        kvcache::test::WriteLog(path, log);
        auto s = Open(path, &err);
        ASSERT_NE(s, nullptr) << err;
        EXPECT_EQ(s->Get("keep").value_or("?"), "v");
        EXPECT_FALSE(s->Get("torn").has_value());
        EXPECT_EQ(s->LogBytes(), first_end);
        ASSERT_TRUE(s->Apply({Put("after", "w")}, &err)) << err;
        s.reset();
        s = Open(path, &err);
        ASSERT_NE(s, nullptr) << err;
        EXPECT_EQ(s->Get("after").value_or("?"), "w");
    }
    EXPECT_GT(n, 1200);
    std::remove(path.c_str());
}

TEST_P(OrderedLogStoreTest, OneDamagedByteLosesNoSession) {
    const std::string path = TempLogPath("badbyte");
    for (const bool compacted : {false, true}) {
        const std::string whole = FiveSessions(path, compacted);
        for (const std::size_t i : Used(whole, 1)) {
            for (const char mask : {'\x01', '\x80', '\xFF'}) {
                SCOPED_TRACE(std::string(compacted ? "compacted" : "appended") + ", byte " + std::to_string(i));
                std::string log = whole;
                log[i] ^= mask;
                ExpectAllOrRefused(path, log);
                if (HasFailure()) return;
            }
        }
    }
    std::remove(path.c_str());
}

// A bad block can cover the length and the content of a record.
TEST_P(OrderedLogStoreTest, OneDamagedBlockLosesNoSession) {
    const std::string path = TempLogPath("badblock");
    std::mt19937 rng(1);
    for (const bool compacted : {false, true}) {
        const std::string whole = FiveSessions(path, compacted);
        ASSERT_GT(whole.size(), 1024u);
        for (const std::size_t b : Used(whole, 512)) {
            for (int round = 0; round < 3000; ++round) {
                SCOPED_TRACE(std::string(compacted ? "compacted" : "appended") + ", block at " +
                             std::to_string(b) + ", round " + std::to_string(round));
                std::string log = whole;
                for (std::size_t i = b; i < std::min(b + 512, log.size()); ++i) {
                    log[i] = round == 0 ? '\xFF' : static_cast<char>(rng());
                }
                // The end of an appended V1 log may be a record that was never
                // written; that of a compacted one may not.
                if (round == 1 && (compacted || V2())) std::fill_n(log.begin() + b, std::min<std::size_t>(512, log.size() - b), '\0');
                ExpectAllOrRefused(path, log);
                if (HasFailure()) return;
            }
        }
    }
    std::remove(path.c_str());
}

TEST_P(OrderedLogStoreTest, CompactionKeepsLiveData) {
    const std::string path = TempLogPath("compact");
    std::remove(path.c_str());
    std::string err;
    std::size_t peak = 0;
    {
        auto s = Open(path, &err, /*compact_min_bytes=*/1024);
        ASSERT_NE(s, nullptr) << err;
        for (int i = 0; i < 500; ++i) {
            ASSERT_TRUE(ApplyAndSettle(*s, {Put("hot", std::string(100, static_cast<char>('a' + i % 26))),
                                            Put("k" + std::to_string(i % 5), std::to_string(i))},
                                       &err))
                << err;
            peak = std::max(peak, RecordBytes(s->LogBytes()));
        }
        EXPECT_LT(RecordBytes(s->LogBytes()), 4096u);  // 500 overwrites would be ~60 KiB uncompacted
        EXPECT_LT(peak, 8192u);
    }
    auto s = Open(path, &err, 1024);
    ASSERT_NE(s, nullptr) << err;
    EXPECT_EQ(s->Get("hot").value_or("?"), std::string(100, static_cast<char>('a' + 499 % 26)));
    for (int j = 0; j < 5; ++j) {
        EXPECT_EQ(s->Get("k" + std::to_string(j)).value_or("?"), std::to_string(495 + j));
    }
    std::remove(path.c_str());
}

// A crash during a compaction leaves its file.
TEST_P(OrderedLogStoreTest, TheFileOfAnEarlierCompactionIsNotUsed) {
    const std::string path = TempLogPath("leftover");
    std::remove(path.c_str());
    std::string err;
    const auto leave = [&] { kvcache::test::WriteLog(path + ".compact", std::string(20000, 'x')); };
    leave();
    auto s = Open(path, &err, 1024);
    ASSERT_NE(s, nullptr) << err;
    ASSERT_TRUE(s->Apply({Put("a", "1")}, &err)) << err;
    leave();
    for (std::size_t before = 0; s->LogBytes() >= before;) {
        before = s->LogBytes();
        ASSERT_TRUE(ApplyAndSettle(*s, {Put("k", std::string(100, 'x'))}, &err)) << err;
    }
    EXPECT_EQ(kvcache::test::ReadLog(path).size(), s->LogBytes());
    s.reset();
    s = Open(path, &err);
    ASSERT_NE(s, nullptr) << err;
    EXPECT_EQ(s->Get("a").value_or("?"), "1");
    std::remove(path.c_str());
    std::remove((path + ".compact").c_str());
}

TEST_P(OrderedLogStoreTest, InMemoryModeNeedsNoFile) {
    std::string err;
    auto s = Open("", &err);
    ASSERT_NE(s, nullptr) << err;
    ASSERT_TRUE(s->Apply({Put("a", "1")}, &err));
    EXPECT_EQ(s->LogBytes(), 0u);
    EXPECT_EQ(s->LiveBytes(), 2u);
}

TEST_P(OrderedLogStoreTest, DeletePrefixRemovesOnlyThatPrefix) {
    const std::string path = TempLogPath("delprefix");
    std::remove(path.c_str());
    std::string err;
    {
        auto s = Open(path, &err);
        ASSERT_NE(s, nullptr) << err;
        ASSERT_TRUE(s->Apply({Put("t/a", "1"), Put("t/b", "2"), Put("t", "3"), Put("u/a", "4")}, &err));
        EXPECT_EQ(s->DeletePrefix("t/", &err), 2u);
    }
    auto s = Open(path, &err);
    ASSERT_NE(s, nullptr) << err;
    EXPECT_FALSE(s->Get("t/a").has_value());
    EXPECT_FALSE(s->Get("t/b").has_value());
    EXPECT_EQ(s->Get("t").value_or("?"), "3");
    EXPECT_EQ(s->Get("u/a").value_or("?"), "4");
    std::remove(path.c_str());
}

TEST_P(OrderedLogStoreTest, OpenFailsForUnwritablePath) {
    std::string err;
    auto s = Open("/nonexistent-dir-m1/x.log", &err);
    EXPECT_EQ(s, nullptr);
    EXPECT_FALSE(err.empty());
}

TEST_P(OrderedLogStoreTest, SecondOpenOfSameLogFails) {
    const std::string path = TempLogPath("locked");
    std::remove(path.c_str());
    std::string err;
    auto first = Open(path, &err);
    ASSERT_NE(first, nullptr) << err;
    ASSERT_TRUE(first->Apply({Put("a", "1")}, &err));
    std::string err2;
    auto second = Open(path, &err2);
    EXPECT_EQ(second, nullptr);
    EXPECT_NE(err2.find("in use"), std::string::npos) << err2;
    first.reset();
    auto third = Open(path, &err);  // lock released on close
    ASSERT_NE(third, nullptr) << err;
    EXPECT_EQ(third->Get("a").value_or("?"), "1");
    std::remove(path.c_str());
}

TEST_P(OrderedLogStoreTest, CorruptRecordInMiddleRefusesToOpen) {
    const std::string path = TempLogPath("midcorrupt");
    std::remove(path.c_str());
    std::string err;
    off_t size = 0;
    {
        auto s = Open(path, &err);
        ASSERT_NE(s, nullptr) << err;
        ASSERT_TRUE(s->Apply({Put("a", "first-value")}, &err));
        ASSERT_TRUE(s->Apply({Put("b", "second")}, &err));
        ASSERT_TRUE(s->Apply({Put("c", "third")}, &err));
        size = static_cast<off_t>(s->LogBytes());
    }
    {
        // Flip a byte inside the FIRST record's value: complete records follow it.
        const off_t at = V2() ? kFirstRecordV2 + 32 + 16 : 20;
        const int fd = ::open(path.c_str(), O_RDWR);
        ASSERT_GE(fd, 0);
        char c = 0;
        ASSERT_EQ(::pread(fd, &c, 1, at), 1);
        c ^= 0x5A;
        ASSERT_EQ(::pwrite(fd, &c, 1, at), 1);
        ::close(fd);
    }
    std::string err2;
    auto s = Open(path, &err2);
    EXPECT_EQ(s, nullptr);
    EXPECT_NE(err2.find("corrupt"), std::string::npos) << err2;
    struct stat st {};
    ASSERT_EQ(::stat(path.c_str(), &st), 0);
    EXPECT_EQ(st.st_size, size);  // nothing truncated
    std::remove(path.c_str());
}

// A damaged length can point past the end of the file, like that of a record
// that was cut off by a crash. The record is still whole, and so are those after
// it.
TEST_P(OrderedLogStoreTest, DamagedLengthLosesNothing) {
    if (V2()) GTEST_SKIP() << "the length has a checksum; see OneDamagedByteLosesNoSession";
    const std::string path = TempLogPath("badlength");
    for (const int damaged : {0, 1, 2}) {
        for (const char high : {'\x40', '\x00'}) {
            SCOPED_TRACE("record " + std::to_string(damaged) + (high ? " too long" : " too short"));
            std::remove(path.c_str());
            std::string err;
            off_t at[4] = {};
            {
                auto s = Open(path, &err);
                ASSERT_NE(s, nullptr) << err;
                for (int i = 0; i < 3; ++i) {
                    ASSERT_TRUE(s->Apply({Put("k" + std::to_string(i), "v")}, &err)) << err;
                    at[i + 1] = static_cast<off_t>(s->LogBytes());
                }
            }
            const int fd = ::open(path.c_str(), O_RDWR);
            ASSERT_GE(fd, 0);
            ASSERT_EQ(::pwrite(fd, &high, 1, at[damaged] + (high ? 3 : 0)), 1);
            ::close(fd);

            auto s = Open(path, &err);
            ASSERT_NE(s, nullptr) << err;
            for (int i = 0; i < 3; ++i) {
                EXPECT_EQ(s->Get("k" + std::to_string(i)).value_or("?"), "v") << i;
            }
            EXPECT_EQ(static_cast<off_t>(s->LogBytes()), at[3]);
        }
    }
    std::remove(path.c_str());
}

// The last record is whole, so it may have been acknowledged.
TEST_P(OrderedLogStoreTest, DamagedLastRecordRefusesToOpen) {
    const std::string path = TempLogPath("lastcorrupt");
    std::remove(path.c_str());
    std::string err;
    std::size_t first_end = 0;
    {
        auto s = Open(path, &err);
        ASSERT_NE(s, nullptr) << err;
        ASSERT_TRUE(s->Apply({Put("keep", "v")}, &err));
        first_end = s->LogBytes();
        ASSERT_TRUE(s->Apply({Put("last", "w")}, &err));
    }
    std::string log = kvcache::test::ReadLog(path);
    log[first_end + 14] ^= 0x5A;
    kvcache::test::WriteLog(path, log);
    EXPECT_EQ(Open(path, &err), nullptr);
    // What the message offers works, and gives up only that record.
    if (V2()) {
        EXPECT_NE(err.find("--drop-damaged-end"), std::string::npos) << err;
        ASSERT_TRUE(OrderedLogStore::DropDamagedEnd(path, {Put("dropped", "1")}, &err)) << err;
    } else {
        EXPECT_NE(err.find("cut the file to " + std::to_string(first_end) + " bytes"), std::string::npos) << err;
        ASSERT_EQ(::truncate(path.c_str(), static_cast<off_t>(first_end)), 0);
    }
    auto s = Open(path, &err);
    ASSERT_NE(s, nullptr) << err;
    EXPECT_EQ(s->Get("keep").value_or("?"), "v");
    EXPECT_FALSE(s->Get("last").has_value());
    EXPECT_EQ(s->Get("dropped").has_value(), V2());
    std::remove(path.c_str());
}

TEST_P(OrderedLogStoreTest, LockSurvivesCompaction) {
    const std::string path = TempLogPath("lockcompact");
    std::remove(path.c_str());
    std::string err;
    auto s = Open(path, &err, /*compact_min_bytes=*/1024);
    ASSERT_NE(s, nullptr) << err;
    for (int i = 0; i < 100; ++i) {
        ASSERT_TRUE(ApplyAndSettle(*s, {Put("hot", std::string(100, 'x'))}, &err)) << err;
    }
    ASSERT_LT(RecordBytes(s->LogBytes()), 2048u);  // compaction has run
    std::string err2;
    EXPECT_EQ(Open(path, &err2, 1024), nullptr);
    ASSERT_TRUE(s->Apply({Put("after", "1")}, &err)) << err;
    s.reset();
    auto r = Open(path, &err, 1024);
    ASSERT_NE(r, nullptr) << err;
    EXPECT_EQ(r->Get("after").value_or("?"), "1");
    std::remove(path.c_str());
}

// --- conditional commits

TEST_P(OrderedLogStoreTest, CommitChecksWhatIsThere) {
    std::string err;
    auto s = Open("", &err);
    ASSERT_NE(s, nullptr) << err;
    ASSERT_TRUE(s->Apply({Put("a", "1"), Put("bc", "2")}, &err));
    struct Case { Check check; bool holds; };
    for (const auto& [check, holds] : std::vector<Case>{
             {{Check::kAbsent, "b", ""}, true},
             {{Check::kAbsent, "a", ""}, false},
             {{Check::kEquals, "a", "1"}, true},
             {{Check::kEquals, "a", "2"}, false},
             {{Check::kEquals, "b", ""}, false},   // not there is not empty
             {{Check::kEquals, "b", "2"}, false},  // that is the next key
         }) {
        SCOPED_TRACE(check.key + " " + std::to_string(check.kind) + " " + check.value);
        EXPECT_EQ(s->Commit({check}, {Put("n", "x")}, &err), holds ? CommitResult::kDone : CommitResult::kConflict);
        EXPECT_EQ(s->Get("n").has_value(), holds);
        ASSERT_TRUE(s->Apply({Del("n")}, &err));
    }
    // All of them must hold.
    EXPECT_EQ(s->Commit({{Check::kEquals, "a", "1"}, {Check::kAbsent, "a", ""}}, {Put("n", "x")}, &err), CommitResult::kConflict);
    EXPECT_FALSE(s->Get("n").has_value());
    // Without a change it is a question.
    EXPECT_EQ(s->Commit({{Check::kEquals, "a", "1"}}, {}, &err), CommitResult::kDone);
    EXPECT_EQ(s->Commit({{Check::kAbsent, "a", ""}}, {}, &err), CommitResult::kConflict);
}

TEST_P(OrderedLogStoreTest, NoneUnderSeesOnlyThatPrefix) {
    std::string err;
    auto s = Open("", &err);
    ASSERT_NE(s, nullptr) << err;
    ASSERT_TRUE(s->Apply({Put("a", ""), Put("b/1", ""), Put("b0", "")}, &err));
    for (const auto& [prefix, none] : std::map<std::string, bool>{
             {"b/", false}, {"b", false}, {"a/", true}, {"b/1", false}, {"b/2", true}, {"c", true}, {"", false}}) {
        EXPECT_EQ(s->Commit({{Check::kNoneUnder, prefix, ""}}, {}, &err),
                  none ? CommitResult::kDone : CommitResult::kConflict)
            << "'" << prefix << "'";
    }
}

TEST_P(OrderedLogStoreTest, AConflictWritesNothing) {
    const std::string path = TempLogPath("conflict");
    std::remove(path.c_str());
    std::string err;
    auto s = Open(path, &err);
    ASSERT_NE(s, nullptr) << err;
    ASSERT_TRUE(s->Apply({Put("a", "1")}, &err));
    const std::string before = kvcache::test::ReadLog(path);
    EXPECT_EQ(s->Commit({{Check::kAbsent, "a", ""}}, {Put("a", "2"), Put("b", "3")}, &err), CommitResult::kConflict);
    EXPECT_TRUE(kvcache::test::ReadLog(path) == before);
    EXPECT_EQ(s->LogBytes(), before.size());
    EXPECT_EQ(s->Get("a").value_or("?"), "1");
    EXPECT_FALSE(s->Get("b").has_value());
    std::remove(path.c_str());
}

TEST_P(OrderedLogStoreTest, ChecksAndChangesAreOneStep) {
    const std::string path = TempLogPath("onestep");
    std::remove(path.c_str());
    std::string err;
    auto s = Open(path, &err, /*compact_min_bytes=*/4096);  // compacted many times on the way
    ASSERT_NE(s, nullptr) << err;
    ASSERT_TRUE(s->Apply({Put("n", "0")}, &err));
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&s] {
            for (int done = 0; done < 200;) {
                std::string e;
                const std::string n = *s->Get("n");
                const auto r = s->Commit({{Check::kEquals, "n", n}}, {Put("n", std::to_string(std::stoi(n) + 1))}, &e);
                ASSERT_NE(r, CommitResult::kUnknown) << e;
                done += r == CommitResult::kDone;
            }
        });
    }
    for (auto& t : threads) t.join();
    EXPECT_EQ(s->Get("n").value_or("?"), "1600");
    s.reset();
    s = Open(path, &err);
    ASSERT_NE(s, nullptr) << err;
    EXPECT_EQ(s->Get("n").value_or("?"), "1600");
    std::remove(path.c_str());
}

// --- scans

TEST_P(OrderedLogStoreTest, ReverseScanFindsTheEndOfThePrefix) {
    std::string err;
    auto s = Open("", &err);
    ASSERT_NE(s, nullptr) << err;
    const std::string ff("\xff", 1);
    ASSERT_TRUE(s->Apply({Put("a", ""), Put("p", ""), Put("p" + ff, ""), Put("p" + ff + ff + "z", ""), Put("q", ""),
                          Put(ff, ""), Put(ff + ff, "")}, &err));
    bool more = false;
    const auto last = [&](const std::string& prefix, const std::string& before = "") {
        ScanOptions o;
        o.prefix = prefix, o.end_before = before, o.limit = 1, o.reverse = true;
        const auto r = s->Scan(o, &more);
        return r.empty() ? std::string("none") : r[0].key;
    };
    EXPECT_EQ(last("p"), "p" + ff + ff + "z");
    EXPECT_EQ(last("p" + ff), "p" + ff + ff + "z");
    EXPECT_EQ(last("a"), "a");
    EXPECT_EQ(last(ff), ff + ff);  // nothing is above it
    EXPECT_EQ(last(""), ff + ff);
    EXPECT_EQ(last("b"), "none");
    EXPECT_EQ(last("zz"), "none");
    EXPECT_EQ(last("p", "p" + ff), "p");
    EXPECT_EQ(last("p", "q"), "p" + ff + ff + "z");
    EXPECT_EQ(last("p", "z"), "p" + ff + ff + "z") << "a bound behind the prefix";
    EXPECT_EQ(last("p", "a"), "none") << "a bound before it";
}

// An append reads the last item of its session. It must not take longer for a
// long session.
TEST_P(OrderedLogStoreTest, ReverseScanDoesNotWalkTheWholePrefix) {
    std::string err;
    auto s = Open("", &err);
    ASSERT_NE(s, nullptr) << err;
    std::vector<Mutation> batch;
    for (int i = 100000; i < 200000; ++i) batch.push_back(Put("s/" + std::to_string(i), "v"));
    batch.push_back(Put("t", ""));
    ASSERT_TRUE(s->Apply(batch, &err));
    ScanOptions o;
    o.prefix = "s/", o.limit = 1, o.reverse = true;
    auto best = std::chrono::nanoseconds::max();  // the machine can be busy
    for (int i = 0; i < 20; ++i) {
        bool more = false;
        const auto start = std::chrono::steady_clock::now();
        const auto r     = s->Scan(o, &more);
        best = std::min<std::chrono::nanoseconds>(best, std::chrono::steady_clock::now() - start);
        ASSERT_EQ(Keys(r), std::vector<std::string>{"s/199999"});
        EXPECT_TRUE(more);
    }
    EXPECT_LT(best, std::chrono::microseconds(100));
}

// --- the new format

// Each file is told from the one before it.
// A V2 log with the keys 0 to 4, one record each, and where these end.
class OrderedLogMarks : public ::testing::Test {
   protected:
    void SetUp() override {
        std::remove(path_.c_str());
        auto s = OrderedLogStore::Open(path_, LogFormat::kV2, &err_);
        ASSERT_NE(s, nullptr) << err_;
        for (int i = 0; i < 5; ++i) {
            ASSERT_TRUE(s->Apply({Put(std::to_string(i), std::string(100, 'v'))}, &err_)) << err_;
            ends_.push_back(s->LogBytes());
        }
        s.reset();
        log_ = kvcache::test::ReadLog(path_);
    }
    void TearDown() override { std::remove(path_.c_str()); }
    std::optional<LogReader> Read(const std::string& log) {
        auto r = LogReader::Open(LogFormat::kV2, path_, {reinterpret_cast<const uint8_t*>(log.data()), log.size()}, &err_);
        for (std::vector<Mutation> batch; r && r->Read(&batch) == LogReader::Next::kBatch;) {}
        return r;
    }
    // How many of the keys are there. -1 = the log is refused.
    int Keys() {
        auto s = OrderedLogStore::Open(path_, LogFormat::kV2, &err_);
        if (!s) return -1;
        int n = 0;
        while (s->Get(std::to_string(n))) ++n;
        return n;
    }
    const std::string        path_ = "ordered_log_store_test_marks_" + std::to_string(::getpid()) + ".log";
    std::string              err_, log_;
    std::vector<std::size_t> ends_;
};

// After a crash the last record may be there without its mark. Then it is read, so it must not
// be dropped later. And a bad mark must not stay, or the next crash would look like damage.
TEST_F(OrderedLogMarks, AStartMarksAllThatItReads) {
    for (const int bad : {-1, 0, 1}) {
        std::string log = log_;
        if (bad >= 0) log.replace(MarkOffset(bad), 40, 40, '\0');
        kvcache::test::WriteLog(path_, log);
        ASSERT_EQ(Keys(), 5) << err_;
        log    = kvcache::test::ReadLog(path_);
        auto r = Read(log);
        ASSERT_TRUE(r) << err_;
        EXPECT_TRUE(r->marks_good()) << bad;
        EXPECT_EQ(r->mark().number, 5u) << bad;
        EXPECT_EQ(r->mark().end, ends_[4]);
        EXPECT_EQ(log.substr(kFirstRecordV2), log_.substr(kFirstRecordV2));
    }
}

// A mark is written over the older one. So if the newer one is damaged later, the other still
// covers all but the last record.
TEST_F(OrderedLogMarks, TheOtherMarkIsOneRecordOlder) {
    const auto numbers = [&] {
        const std::string log = kvcache::test::ReadLog(path_);
        std::set<uint64_t> n;
        for (const int which : {0, 1}) {
            std::string one = log;
            one.replace(MarkOffset(1 - which), 40, 40, '\0');
            auto r = Read(one);
            if (r && r->which_mark() == which) n.insert(r->mark().number);
        }
        return n;
    };
    using Two = std::set<uint64_t>;
    EXPECT_EQ(numbers(), (Two{4, 5}));
    auto s = OrderedLogStore::Open(path_, LogFormat::kV2, &err_);
    ASSERT_NE(s, nullptr) << err_;
    EXPECT_EQ(numbers(), (Two{5}));
    for (uint64_t n = 6; n < 9; ++n) {
        ASSERT_TRUE(s->Apply({Put("k", std::to_string(n))}, &err_)) << err_;
        EXPECT_EQ(numbers(), (Two{n - 1, n}));
    }
    for (int round = 0; round < 2; ++round) {
        ASSERT_TRUE(s->CompactNow(&err_)) << err_;
        const uint64_t first = *numbers().rbegin();  // of the records that the compaction wrote
        EXPECT_EQ(numbers(), (Two{0, first}));
        for (uint64_t n = first + 1; n < first + 4; ++n) {
            ASSERT_TRUE(s->Apply({Put("k", std::to_string(n))}, &err_)) << err_;
            EXPECT_EQ(numbers(), (Two{n - 1, n}));
        }
    }
}

TEST_F(OrderedLogMarks, WhatWasAcknowledgedAndIsMissingIsNoticed) {
    for (int left = 0; left < 5; ++left) {
        kvcache::test::WriteLog(path_, log_.substr(0, left == 0 ? kFirstRecordV2 : ends_[left - 1]));
        const std::string log = kvcache::test::ReadLog(path_);
        EXPECT_EQ(Keys(), -1) << left;
        EXPECT_EQ(kvcache::test::ReadLog(path_), log);
        ASSERT_TRUE(OrderedLogStore::DropDamagedEnd(path_, {Put("with", "1")}, &err_)) << err_;
        EXPECT_EQ(Keys(), left);
        auto s = OrderedLogStore::Open(path_, LogFormat::kV2, &err_);
        ASSERT_NE(s, nullptr) << err_;
        EXPECT_TRUE(s->Get("with").has_value());
        EXPECT_TRUE(s->Apply({Put("more", "1")}, &err_)) << err_;
    }
}

TEST_F(OrderedLogMarks, WithoutMarksTheLogCanStillBeUsed) {
    for (const int which : {0, 1}) log_.replace(MarkOffset(which), 40, 40, '\0');
    kvcache::test::WriteLog(path_, log_ + std::string(3000, 'x'));
    EXPECT_EQ(Keys(), -1);
    ASSERT_TRUE(OrderedLogStore::DropDamagedEnd(path_, {Put("with", "1")}, &err_)) << err_;
    const std::string log = kvcache::test::ReadLog(path_);
    EXPECT_LT(log.size(), log_.size() + 1000) << "some of what was dropped is still there";
    EXPECT_TRUE(Read(log)->marks_good());
    EXPECT_EQ(Keys(), 5) << err_;
}

TEST_F(OrderedLogMarks, OnlyADamagedEndIsDropped) {
    const auto refused = [&](const std::string& log, const std::string& why) {
        kvcache::test::WriteLog(path_, log);
        err_.clear();
        EXPECT_FALSE(OrderedLogStore::DropDamagedEnd(path_, {Put("with", "1")}, &err_));
        EXPECT_NE(err_.find(why), std::string::npos) << err_;
        EXPECT_EQ(kvcache::test::ReadLog(path_), log);
    };
    refused(log_, "not damaged");
    std::string log = log_;
    log[ends_[2] + 40] ^= 1;
    refused(log, "records may follow");
    log = log_;
    log[3] ^= 1;  // the header of the file
    refused(log, "the beginning of the log is damaged");
    kvcache::test::WriteLog(path_, log_);
    auto s = OrderedLogStore::Open(path_, LogFormat::kV2, &err_);
    ASSERT_NE(s, nullptr) << err_;
    EXPECT_FALSE(OrderedLogStore::DropDamagedEnd(path_, {}, &err_));
    EXPECT_NE(err_.find("in use"), std::string::npos) << err_;
    s.reset();
    std::remove(path_.c_str());
    EXPECT_FALSE(OrderedLogStore::DropDamagedEnd(path_, {}, &err_));
    EXPECT_TRUE(kvcache::test::ReadLog(path_).empty());
}

TEST(OrderedLogStoreV2, ACompactedLogHasTheNextEpoch) {
    const std::string path = "ordered_log_store_test_epoch.log";
    std::remove(path.c_str());
    std::string err;
    const auto epoch = [&] {
        const std::string b = kvcache::test::ReadLog(path);
        auto r = LogReader::Open(LogFormat::kV2, path, {reinterpret_cast<const uint8_t*>(b.data()), b.size()}, &err);
        return r ? r->header().epoch : 0;
    };
    for (uint64_t round = 1; round <= 3; ++round) {
        auto s = OrderedLogStore::Open(path, LogFormat::kV2, &err, 1024);
        ASSERT_NE(s, nullptr) << err;
        ASSERT_EQ(epoch(), 2 * round - 1) << err;
        for (int times = 0; times < 2; ++times) {
            for (std::size_t before = 0; s->LogBytes() >= before;) {
                before = s->LogBytes();
                ASSERT_TRUE(ApplyAndSettle(*s, {Put("k", std::string(100, 'x'))}, &err)) << err;
            }
        }
        ASSERT_EQ(epoch(), 2 * round + 1) << err;
        ASSERT_TRUE(s->Apply({Put("round", std::to_string(round))}, &err)) << err;
    }
    std::remove(path.c_str());
}

TEST(OrderedLogStoreV2, AnEmptyFileIsNotANewLog) {
    const std::string path = "ordered_log_store_test_emptyfile.log";
    kvcache::test::WriteLog(path, "");
    std::string err;
    EXPECT_EQ(OrderedLogStore::Open(path, LogFormat::kV2, &err), nullptr);
    EXPECT_NE(err.find(path), std::string::npos) << err;
    EXPECT_EQ(kvcache::test::ReadLog(path), "");
    std::remove(path.c_str());
}

TEST(OrderedLogStoreV2, NeitherFormatOpensTheOther) {
    const std::string path = "ordered_log_store_test_other.log";
    for (const auto format : {LogFormat::kV1, LogFormat::kV2}) {
        std::remove(path.c_str());
        std::string err;
        {
            auto s = OrderedLogStore::Open(path, format, &err);
            ASSERT_NE(s, nullptr) << err;
            ASSERT_TRUE(s->Apply({Put("zeros", std::string(4000, '\0'))}, &err)) << err;
        }
        const std::string before = kvcache::test::ReadLog(path);
        EXPECT_EQ(OrderedLogStore::Open(path, format == LogFormat::kV1 ? LogFormat::kV2 : LogFormat::kV1, &err), nullptr);
        EXPECT_TRUE(kvcache::test::ReadLog(path) == before);
    }
    std::remove(path.c_str());
}
