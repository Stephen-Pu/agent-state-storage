// Writers that wait for the disk share the next sync, and still each of them gets its own
// answer: as if they had come one after the other.
//
// This binary replaces the sync calls, to hold them or to let them fail.
#include <dlfcn.h>
#include <sys/stat.h>
#include <unistd.h>

#include <gtest/gtest.h>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "log_damage.h"
#include "session/log_format.h"
#include "session/ordered_log_store.h"

namespace {

std::function<int()> g_sync;  // before a sync; not 0 = it fails with this errno

int Sync(int fd, const char* name) {
    if (g_sync) {
        if (const int e = g_sync()) return errno = e, -1;
    }
    return reinterpret_cast<int (*)(int)>(::dlsym(RTLD_NEXT, name))(fd);
}

}  // namespace

extern "C" int fsync(int fd) { return Sync(fd, "fsync"); }
#if defined(__linux__)
extern "C" int fdatasync(int fd) { return Sync(fd, "fdatasync"); }
#endif

namespace {

using namespace std::chrono_literals;
using kvcache::node::session::Check;
using kvcache::node::session::CommitResult;
using kvcache::node::session::LogFormat;
using kvcache::node::session::LogReader;
using kvcache::node::session::Mutation;
using kvcache::node::session::OrderedLogStore;

Mutation Put(std::string k, std::string v) { return {Mutation::kPut, std::move(k), std::move(v)}; }
Mutation Del(std::string k) { return {Mutation::kDel, std::move(k), {}}; }

struct Answer {
    CommitResult result;
    std::string  err;
};

class LogGroupCommit : public ::testing::TestWithParam<LogFormat> {
   protected:
    void SetUp() override { Open(); }
    void TearDown() override {
        Release();
        answers_.clear();
        g_sync = nullptr;
        s_.reset();
        std::remove(path_.c_str());
    }
    void Open() {
        s_.reset();
        s_ = OrderedLogStore::Open(path_, GetParam(), &err_, std::size_t{1} << 40);
        ASSERT_NE(s_, nullptr) << err_;
    }
    // Commits one change and holds it at its sync. Those that Send() sends then have to wait.
    // `fails` tells which of the later syncs fail.
    void Hold(std::function<bool(int)> fails = {}) {
        syncs_ = 0;
        g_sync = [this, fails] {
            std::unique_lock<std::mutex> lk(mu_);
            const int n = ++syncs_;
            cv_.notify_all();
            if (n == 1) cv_.wait(lk, [this] { return released_; });
            return fails && fails(n) ? EIO : 0;
        };
        first_ = std::async(std::launch::async, [this] { return s_->Apply({Put("first", "1")}, &first_err_); });
        std::unique_lock<std::mutex> lk(mu_);
        ASSERT_TRUE(cv_.wait_for(lk, 20s, [this] { return syncs_ == 1; }));
    }
    // They wait in this order.
    void Send(std::vector<Check> checks, std::vector<Mutation> batch) {
        answers_.push_back(std::async(std::launch::async, [this, checks = std::move(checks), batch = std::move(batch)] {
            Answer a;
            a.result = s_->Commit(checks, batch, &a.err);
            return a;
        }));
        std::this_thread::sleep_for(30ms);
    }
    void Release() {
        std::lock_guard<std::mutex> lk(mu_);
        released_ = true;
        cv_.notify_all();
    }
    std::vector<Answer> Answers() {
        Release();
        EXPECT_TRUE(first_.get()) << first_err_;
        std::vector<Answer> out;
        for (auto& a : answers_) out.push_back(a.get());
        answers_.clear();
        return out;
    }
    std::size_t Records() const {
        const std::string log = kvcache::test::ReadLog(path_);
        std::string       err;
        auto r = LogReader::Open(GetParam(), path_, {reinterpret_cast<const uint8_t*>(log.data()), log.size()}, &err);
        std::vector<Mutation> batch;
        std::size_t           n = 0;
        while (r && r->Read(&batch) == LogReader::Next::kBatch) ++n;
        return n;
    }
    // Of one record: with its mark in V2.
    static int SyncsOfOne() { return GetParam() == LogFormat::kV2 ? 2 : 1; }
    std::string Value(const std::string& k) const { return s_->Get(k).value_or("(none)"); }

    const std::string path_ = std::string("log_group_commit_test_") + (GetParam() == LogFormat::kV2 ? "v2_" : "v1_") +
                              std::to_string(::getpid()) + ".log";
    std::unique_ptr<OrderedLogStore> s_;
    std::string                      err_, first_err_;
    std::mutex                       mu_;
    std::condition_variable          cv_;
    int                              syncs_    = 0;
    bool                             released_ = false;
    std::future<bool>                first_;
    std::vector<std::future<Answer>> answers_;
};
INSTANTIATE_TEST_SUITE_P(Formats, LogGroupCommit, ::testing::Values(LogFormat::kV1, LogFormat::kV2),
                         [](const auto& i) { return std::string(i.param == LogFormat::kV1 ? "V1" : "V2"); });

TEST_P(LogGroupCommit, ThoseThatWaitShareOneSync) {
    Hold();
    for (int i = 0; i < 8; ++i) Send({}, {Put("k" + std::to_string(i), std::to_string(i))});
    for (const auto& a : Answers()) EXPECT_EQ(a.result, CommitResult::kDone) << a.err;
    EXPECT_EQ(syncs_, 2 * SyncsOfOne());
    // One record: of several, a power loss could leave a later one and not an earlier one.
    EXPECT_EQ(Records(), 2u);
    g_sync = nullptr;
    Open();
    EXPECT_EQ(Value("first"), "1");
    for (int i = 0; i < 8; ++i) EXPECT_EQ(Value("k" + std::to_string(i)), std::to_string(i));
}

TEST_P(LogGroupCommit, EachSeesThoseBeforeIt) {
    ASSERT_TRUE(s_->Apply({Put("dir/a", "1")}, &err_));
    Hold();
    Send({{Check::kAbsent, "x", ""}}, {Put("x", "1")});
    Send({{Check::kAbsent, "x", ""}}, {Put("x", "other")});        // too late
    Send({{Check::kEquals, "x", "1"}}, {Put("x", "2")});
    Send({{Check::kEquals, "x", "1"}}, {Put("x", "other")});       // too late
    Send({{Check::kNoneUnder, "dir/", ""}}, {Put("empty", "1")});  // not yet
    Send({}, {Del("dir/a")});
    Send({{Check::kNoneUnder, "dir/", ""}}, {Put("empty", "2")});
    Send({{Check::kEquals, "x", "2"}}, {});                        // only looks
    Send({}, {Del("x"), Put("y", "1")});
    Send({{Check::kAbsent, "x", ""}, {Check::kEquals, "y", "1"}}, {Put("y", "2")});
    const auto        answers = Answers();
    std::string       got;
    for (const auto& a : answers) got += a.result == CommitResult::kDone ? 'd' : a.result == CommitResult::kConflict ? 'c' : 'u';
    EXPECT_EQ(got, "dcdccddddd");
    EXPECT_EQ(syncs_, 2 * SyncsOfOne());
    g_sync = nullptr;
    for (int restart = 0; restart < 2; ++restart) {
        EXPECT_EQ(Value("x"), "(none)");
        EXPECT_EQ(Value("y"), "2");
        EXPECT_EQ(Value("empty"), "2");
        EXPECT_EQ(Value("dir/a"), "(none)");
        Open();
    }
}

// Nobody may hear "done", and not "conflict" with a change that did not come to be. What was
// there before is there again.
TEST_P(LogGroupCommit, IfTheSyncFailsNoneOfThemIsDone) {
    ASSERT_TRUE(s_->Apply({Put("a", "old"), Put("b", std::string(100, 'b')), Put("c", "")}, &err_));
    const std::size_t live = s_->LiveBytes(), records = Records();
    Hold([](int n) { return n == 1 + SyncsOfOne(); });  // the record of the group
    Send({{Check::kAbsent, "a", ""}}, {Put("a", "never")});  // a conflict with what is on the disk
    Send({{Check::kEquals, "a", "old"}}, {});
    Send({{Check::kEquals, "a", "old"}}, {Put("a", "new"), Del("b")});
    Send({{Check::kEquals, "a", "old"}}, {Put("a", "newer")});  // a conflict with the one before
    Send({{Check::kAbsent, "b", ""}}, {});
    Send({}, {Put("b", "1"), Del("b"), Put("b", "2"), Put("d", "1"), Del("c"), Del("e")});
    const auto answers = Answers();
    std::string got;
    for (const auto& a : answers) {
        got += a.result == CommitResult::kDone ? 'd' : a.result == CommitResult::kConflict ? 'c' : 'u';
        EXPECT_EQ(a.err.empty(), a.result != CommitResult::kUnknown);
    }
    EXPECT_EQ(got, "cduuuu");
    g_sync = nullptr;
    EXPECT_EQ(s_->LiveBytes(), live + 6);
    for (int restart = 0; restart < 2; ++restart) {
        EXPECT_EQ(Value("a"), "old");
        EXPECT_EQ(Value("b"), std::string(100, 'b'));
        EXPECT_EQ(Value("c"), "");
        EXPECT_EQ(Value("d"), "(none)");
        EXPECT_EQ(Value("first"), "1");
        EXPECT_EQ(Records(), records + 1);
        Open();
    }
    EXPECT_TRUE(s_->Apply({Put("a", "new")}, &err_)) << err_;
}

// Else one sync could take as long as all that is sent.
TEST_P(LogGroupCommit, AGroupHasALimit) {
    Hold();
    for (int i = 0; i < 5; ++i) Send({}, {Put("k" + std::to_string(i), std::string(600 << 10, 'v'))});
    for (const auto& a : Answers()) EXPECT_EQ(a.result, CommitResult::kDone) << a.err;
    EXPECT_EQ(Records(), 1u + 3u);  // two, two, one
    g_sync = nullptr;
    Open();
    for (int i = 0; i < 5; ++i) EXPECT_EQ(Value("k" + std::to_string(i)).size(), 600u << 10);
}

// What is read must not be gone after a crash.
TEST_P(LogGroupCommit, NobodyReadsAChangeBeforeItIsOnTheDisk) {
    Hold();
    auto read = std::async(std::launch::async, [this] { return Value("first"); });
    if (read.wait_for(200ms) == std::future_status::ready) {
        EXPECT_EQ(read.get(), "(none)");
        read = {};
    }
    EXPECT_TRUE(Answers().empty());
    if (read.valid()) {
        EXPECT_EQ(read.get(), "1");
    }
}

TEST_P(LogGroupCommit, ManyWritersCountTogether) {
    g_sync = nullptr;
    ASSERT_TRUE(s_->Apply({Put("sum", "0")}, &err_));
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < 200;) {
                std::string       e;
                const std::string now = *s_->Get("sum");
                const auto r = s_->Commit({{Check::kEquals, "sum", now}},
                                          {Put("sum", std::to_string(std::stoi(now) + 1)), Put("t" + std::to_string(t), std::to_string(i))}, &e);
                ASSERT_NE(r, CommitResult::kUnknown) << e;
                i += r == CommitResult::kDone;
            }
        });
    }
    for (auto& t : threads) t.join();
    for (int restart = 0; restart < 2; ++restart) {
        EXPECT_EQ(Value("sum"), "1600");
        for (int t = 0; t < 8; ++t) EXPECT_EQ(Value("t" + std::to_string(t)), "199");
        Open();
    }
}

}  // namespace
