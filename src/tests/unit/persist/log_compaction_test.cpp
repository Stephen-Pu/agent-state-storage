// A compaction of the session log copies all live data while writes go on. None of them may
// be lost, whenever the process ends, and the log must stay as it is when the copy fails.
//
// This binary replaces write(), fsync(), rename() and ftruncate(), to stop a compaction at a
// certain step, to let it fail there, or to end the process.
#include <dlfcn.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "log_damage.h"
#include "session/log_format.h"
#include "session/ordered_log_store.h"

namespace {

enum class Step { kWrite, kSync, kRename };

// Before each step of a compaction on its own file. Not 0 = the step fails with this errno.
// Set it only while no compaction runs.
std::function<int(Step)> g_step;
std::string              g_new_file;  // "" = no steps are watched
std::atomic<int>         g_full{0};   // errno of a write() to any other file than stderr
std::atomic<bool>        g_trunc_fails{false};

template <typename Fn>
Fn Real(const char* name) {
    return reinterpret_cast<Fn>(::dlsym(RTLD_NEXT, name));
}
int Before(Step s) { return g_step ? g_step(s) : 0; }
bool IsNewFile(int fd) {
    struct stat a {}, b {};
    return !g_new_file.empty() && ::fstat(fd, &a) == 0 && ::stat(g_new_file.c_str(), &b) == 0 &&
           a.st_ino == b.st_ino && a.st_dev == b.st_dev;
}

}  // namespace

extern "C" {
ssize_t write(int fd, const void* buf, size_t n) {
    static const auto real = Real<ssize_t (*)(int, const void*, size_t)>("write");
    if (fd > 2 && IsNewFile(fd)) {
        if (const int e = Before(Step::kWrite)) return errno = e, -1;
    } else if (fd > 2 && g_full != 0) {
        return errno = g_full, -1;
    }
    return real(fd, buf, n);
}
int fsync(int fd) {
    static const auto real = Real<int (*)(int)>("fsync");
    if (IsNewFile(fd)) {
        if (const int e = Before(Step::kSync)) return errno = e, -1;
    }
    return real(fd);
}
int rename(const char* from, const char* to) {
    static const auto real = Real<int (*)(const char*, const char*)>("rename");
    if (from == g_new_file) {
        if (const int e = Before(Step::kRename)) return errno = e, -1;
    }
    return real(from, to);
}
int ftruncate(int fd, off_t len) {
    static const auto real = Real<int (*)(int, off_t)>("ftruncate");
    if (g_trunc_fails) return errno = EIO, -1;
    return real(fd, len);
}
}

namespace {

using namespace std::chrono_literals;
using kvcache::node::session::LogFormat;
using kvcache::node::session::Mutation;
using kvcache::node::session::OrderedLogStore;
using kvcache::node::session::ScanOptions;
using Model = std::map<std::string, std::string>;

Mutation Put(std::string k, std::string v) { return {Mutation::kPut, std::move(k), std::move(v)}; }
Mutation Del(std::string k) { return {Mutation::kDel, std::move(k), {}}; }

// Holds a compaction at the n-th step of a kind until Release().
class Gate {
   public:
    Gate(Step at, int nth) : at_(at), nth_(nth) {
        g_step = [this](Step s) {
            std::unique_lock<std::mutex> lk(mu_);
            if (s != at_ || ++seen_ != nth_) return 0;
            reached_ = true;
            cv_.notify_all();
            cv_.wait(lk, [this] { return released_; });
            return 0;
        };
    }
    ~Gate() { Release(); }
    bool Reached() {
        std::unique_lock<std::mutex> lk(mu_);
        return cv_.wait_for(lk, 20s, [this] { return reached_; });
    }
    void Release() {
        std::lock_guard<std::mutex> lk(mu_);
        released_ = true;
        cv_.notify_all();
    }

   private:
    const Step              at_;
    const int               nth_;
    std::mutex              mu_;
    std::condition_variable cv_;
    int                     seen_     = 0;
    bool                    reached_  = false;
    bool                    released_ = false;
};

class LogCompaction : public ::testing::TestWithParam<LogFormat> {
   protected:
    void SetUp() override {
        Clean();
        g_new_file = path_ + ".compact";
    }
    void TearDown() override {
        s_.reset();
        g_step        = nullptr;
        g_full        = 0;
        g_trunc_fails = false;
        g_new_file.clear();
        Clean();
    }
    void Clean() const {
        std::remove(path_.c_str());
        std::remove((path_ + ".compact").c_str());
    }
    void Open(std::size_t compact_min_bytes = std::size_t{1} << 40) {
        s_.reset();
        s_ = OrderedLogStore::Open(path_, GetParam(), &err_, compact_min_bytes);
        ASSERT_NE(s_, nullptr) << err_;
    }
    // "k00000" and so on. By default many parts of a compaction, with syncs in between.
    // kOneSync: some parts, and the first sync is the one after all of them.
    static constexpr int kOneSync = 4000;
    void Fill(int keys = 30000) {
        std::vector<Mutation> batch;
        for (int i = 0; i < keys; ++i) batch.push_back(Put(Key(i), std::string(200, static_cast<char>('a' + i % 26))));
        ASSERT_TRUE(s_->Apply(batch, &err_)) << err_;
    }
    static std::string Key(int i) {
        char k[16];
        std::snprintf(k, sizeof k, "k%05d", i);
        return k;
    }
    Model All() const {
        Model m;
        bool  more = false;
        for (auto& kv : s_->Scan(ScanOptions{}, &more)) m.emplace(std::move(kv.key), std::move(kv.value));
        return m;
    }
    void ExpectSameAfterRestart() {
        const Model before = All();
        Open();
        EXPECT_TRUE(All() == before) << "the log is not what was in memory";
    }
    std::future<bool> CompactInBackground() {
        return std::async(std::launch::async, [this] { return s_->CompactNow(&compact_err_); });
    }
    // false = it did not come back in time. `done` is then still waiting.
    template <typename Fn>
    static bool InTime(Fn f, std::future<bool>* done) {
        *done = std::async(std::launch::async, f);
        return done->wait_for(10s) == std::future_status::ready;
    }
    bool IsThere(const std::string& p) const {
        struct stat st {};
        return ::stat(p.c_str(), &st) == 0;
    }
    ino_t File() const {
        struct stat st {};
        return ::stat(path_.c_str(), &st) == 0 ? st.st_ino : 0;
    }

    const std::string path_ = std::string("log_compaction_test_") + (GetParam() == LogFormat::kV2 ? "v2_" : "v1_") +
                              std::to_string(::getpid()) + ".log";
    std::unique_ptr<OrderedLogStore> s_;
    std::string                      err_, compact_err_;
};

TEST_P(LogCompaction, AWriteDoesNotWaitForIt) {
    for (const auto& [step, nth] : std::vector<std::pair<Step, int>>{{Step::kWrite, 2}, {Step::kSync, 1}}) {
        SCOPED_TRACE(step == Step::kWrite ? "while it writes" : "while it syncs");
        Clean();
        Open();
        Fill();
        Gate gate(step, nth);
        auto compaction = CompactInBackground();
        ASSERT_TRUE(gate.Reached());
        std::future<bool> write;
        EXPECT_TRUE(InTime([&] { return s_->Apply({Put("new", "1")}, &err_) && s_->Get("new") == "1"; }, &write));
        gate.Release();
        EXPECT_TRUE(write.get()) << err_;
        EXPECT_TRUE(compaction.get()) << compact_err_;
        ExpectSameAfterRestart();
        EXPECT_EQ(s_->Get("new").value_or("?"), "1");
        g_step = nullptr;
    }
}

// The first keys are copied, the last ones are not.
TEST_P(LogCompaction, ChangesOnBothSidesOfTheCopySurvive) {
    Open();
    Fill();
    const std::string first = Key(0), second = Key(1), third = Key(2), fourth = Key(3), last = Key(29999),
                      before_last = Key(29998);
    Gate gate(Step::kWrite, GetParam() == LogFormat::kV2 ? 3 : 2);
    auto compaction = CompactInBackground();
    ASSERT_TRUE(gate.Reached());
    std::future<bool> writes;
    const bool in_time = InTime([&] {
        std::string e;
        return s_->Apply({Put(first, "1")}, &e) && s_->Apply({Put(first, "2"), Del(second)}, &e) &&
               s_->Apply({Del(third)}, &e) && s_->Apply({Put(third, "again")}, &e) && s_->Apply({Del(fourth)}, &e) &&
               s_->Apply({Put(last, "1")}, &e) && s_->Apply({Put(last, "2"), Del(before_last)}, &e) &&
               s_->Apply({Put("a", "before all"), Put("z", "after all")}, &e);
    }, &writes);
    gate.Release();
    EXPECT_TRUE(in_time);
    EXPECT_TRUE(writes.get());
    EXPECT_TRUE(compaction.get()) << compact_err_;
    const std::size_t size = s_->LogBytes();
    EXPECT_EQ(kvcache::test::ReadLog(path_).size(), size);
    ExpectSameAfterRestart();
    EXPECT_EQ(s_->LogBytes(), size);
    EXPECT_EQ(s_->Get(first).value_or("?"), "2");
    EXPECT_FALSE(s_->Get(second).has_value());
    EXPECT_EQ(s_->Get(third).value_or("?"), "again");
    EXPECT_FALSE(s_->Get(fourth).has_value());
    EXPECT_EQ(s_->Get(last).value_or("?"), "2");
    EXPECT_FALSE(s_->Get(before_last).has_value());
    EXPECT_EQ(s_->Get("a").value_or("?"), "before all");
    EXPECT_EQ(s_->Get("z").value_or("?"), "after all");
    EXPECT_EQ(All().size(), 29999u);
}

// More is committed during the sync than what it writes with the lock, so it takes another round.
TEST_P(LogCompaction, ManyWritesDuringTheSyncSurvive) {
    Open();
    Fill(kOneSync);
    Gate gate(Step::kSync, 1);
    auto compaction = CompactInBackground();
    ASSERT_TRUE(gate.Reached());
    std::future<bool> writes;
    const bool        in_time = InTime([&] {
        std::string e;
        for (int i = 0; i < 40; ++i) {
            if (!s_->Apply({Put("m" + std::to_string(i), std::string(100000, 'm')), Del(Key(i))}, &e)) return false;
        }
        return true;
    }, &writes);
    gate.Release();
    EXPECT_TRUE(in_time);
    EXPECT_TRUE(writes.get());
    EXPECT_TRUE(compaction.get()) << compact_err_;
    ExpectSameAfterRestart();
    EXPECT_EQ(All().size(), static_cast<std::size_t>(kOneSync));
    for (int i = 0; i < 40; ++i) {
        EXPECT_EQ(s_->Get("m" + std::to_string(i)).value_or("?").size(), 100000u) << i;
        EXPECT_FALSE(s_->Get(Key(i)).has_value()) << i;
    }
}

TEST_P(LogCompaction, WritesDuringItSurvive) {
    Open();
    Fill(5000);
    std::atomic<bool>        stop{false};
    std::atomic<int>         written{0};
    std::vector<Model>       models(8);
    std::vector<std::thread> writers;
    for (int t = 0; t < 8; ++t) {
        writers.emplace_back([&, t] {
            std::mt19937 rng(static_cast<unsigned>(t));
            Model&       m = models[static_cast<std::size_t>(t)];
            for (int i = 0; !stop; ++i) {
                // Between the others in key order: copied and not yet copied ones.
                const std::string k = Key(static_cast<int>(rng() % 5000)) + "/" + std::to_string(t);
                std::string       e;
                if (rng() % 3 == 0) {
                    ASSERT_TRUE(s_->Apply({Del(k)}, &e)) << e;
                    m.erase(k);
                } else {
                    ASSERT_TRUE(s_->Apply({Put(k, std::to_string(i))}, &e)) << e;
                    m[k] = std::to_string(i);
                }
                ++written;
                if (i % 50 == 0) std::this_thread::sleep_for(1ms);
            }
        });
    }
    bool ok = true;
    for (int i = 0; ok && (i < 10 || written < 2000); ++i) ok = s_->CompactNow(&err_);
    stop = true;
    for (auto& w : writers) w.join();
    EXPECT_TRUE(ok) << err_;
    Model want;
    for (const auto& m : models) want.insert(m.begin(), m.end());
    EXPECT_GT(want.size(), 100u);
    const auto mine = [&] {
        Model m;
        for (auto& [k, v] : All()) {
            if (k.find('/') != std::string::npos) m.emplace(k, v);
        }
        return m;
    };
    EXPECT_TRUE(mine() == want);
    ExpectSameAfterRestart();
    EXPECT_TRUE(mine() == want);
}

// Each is more than what is copied at a time.
TEST_P(LogCompaction, LargeValuesAreCopied) {
    Open();
    for (const char c : {'a', 'b', 'c'}) ASSERT_TRUE(s_->Apply({Put(std::string(1, c), std::string(3 << 20, c))}, &err_)) << err_;
    std::future<bool> compaction;
    ASSERT_TRUE(InTime([&] { return s_->CompactNow(&compact_err_); }, &compaction));
    EXPECT_TRUE(compaction.get()) << compact_err_;
    ExpectSameAfterRestart();
    EXPECT_EQ(s_->LiveBytes(), 3u * ((3u << 20) + 1));
}

// The client heard that the result is unknown and will ask again.
TEST_P(LogCompaction, AFailedWriteDuringItIsNotInTheNewLog) {
    Open();
    Fill(kOneSync);
    Gate gate(Step::kSync, 1);
    auto compaction = CompactInBackground();
    ASSERT_TRUE(gate.Reached());
    std::future<bool> writes;
    const bool        in_time = InTime([&] {
        std::string e;
        g_full          = ENOSPC;
        const bool lost = s_->Apply({Put("lost", "1")}, &e);
        g_full          = 0;
        return !lost && s_->Apply({Put("kept", "1")}, &e);
    }, &writes);
    gate.Release();
    EXPECT_TRUE(in_time);
    EXPECT_TRUE(writes.get());
    EXPECT_TRUE(compaction.get()) << compact_err_;
    ExpectSameAfterRestart();
    EXPECT_FALSE(s_->Get("lost").has_value());
    EXPECT_EQ(s_->Get("kept").value_or("?"), "1");
}

// --- what must be gone is gone

// The old file takes its space on the disk until it is closed.
TEST_P(LogCompaction, NoFileStaysOpen) {
    const auto open_files = [] {
        int n = 0;
        for (int fd = 0; fd < 256; ++fd) n += ::fcntl(fd, F_GETFD) != -1;
        return n;
    };
    Open();
    Fill(100);
    const int before = open_files();
    for (int i = 0; i < 3; ++i) ASSERT_TRUE(s_->CompactNow(&err_)) << err_;
    EXPECT_EQ(open_files(), before);
    g_step = [](Step s) { return s == Step::kRename ? EIO : 0; };
    for (int i = 0; i < 3; ++i) EXPECT_FALSE(s_->CompactNow(&err_));
    EXPECT_EQ(open_files(), before);
}

TEST_P(LogCompaction, CompactNowRemovesDeletedBytes) {
    const std::string secret = "do not keep this";
    Open();
    ASSERT_TRUE(s_->Apply({Put("s", secret), Put("t", "stays")}, &err_));
    ASSERT_TRUE(s_->Apply({Del("s")}, &err_));
    ASSERT_NE(kvcache::test::ReadLog(path_).find(secret), std::string::npos);
    EXPECT_TRUE(s_->CompactNow(&err_)) << err_;
    EXPECT_EQ(kvcache::test::ReadLog(path_).find(secret), std::string::npos);
    EXPECT_EQ(s_->Get("t").value_or("?"), "stays");
}

// The one under way has copied it already, so it takes another one.
TEST_P(LogCompaction, CompactNowRemovesWhatTheCurrentOneHasCopied) {
    const std::string secret = "do not keep this";
    Open();
    ASSERT_TRUE(s_->Apply({Put("a", secret)}, &err_));
    Fill();
    Gate gate(Step::kWrite, GetParam() == LogFormat::kV2 ? 3 : 2);
    auto first = CompactInBackground();
    ASSERT_TRUE(gate.Reached());
    ASSERT_NE(kvcache::test::ReadLog(path_ + ".compact").find(secret), std::string::npos);
    std::string       e;
    std::future<bool> deleted;
    EXPECT_TRUE(InTime([&] { return s_->Apply({Del("a")}, &e); }, &deleted));
    auto second = std::async(std::launch::async, [&] { return deleted.get() && s_->CompactNow(&e); });
    std::this_thread::sleep_for(200ms);  // so that the call begins before the first one goes on
    gate.Release();
    EXPECT_TRUE(second.get()) << e;
    EXPECT_EQ(kvcache::test::ReadLog(path_).find(secret), std::string::npos);
    EXPECT_TRUE(first.get()) << compact_err_;
}

// --- failures

TEST_P(LogCompaction, AFailedOneLeavesTheLog) {
    for (const auto& [step, nth] : std::vector<std::pair<Step, int>>{
             {Step::kWrite, 1}, {Step::kWrite, 3}, {Step::kSync, 1}, {Step::kSync, 2}, {Step::kRename, 1}}) {
        SCOPED_TRACE(std::to_string(static_cast<int>(step)) + " " + std::to_string(nth));
        Clean();
        Open();
        Fill(kOneSync);
        int seen = 0;
        g_step = [&, step = step, nth = nth](Step s) {
            return s == step && ++seen == nth ? ENOSPC : 0;
        };
        const ino_t before = File();
        err_.clear();
        EXPECT_FALSE(s_->CompactNow(&err_));
        EXPECT_NE(err_.find("No space"), std::string::npos) << err_;
        EXPECT_EQ(File(), before);
        EXPECT_FALSE(IsThere(path_ + ".compact")) << "a file is left";
        EXPECT_TRUE(s_->Apply({Put("after", "1")}, &err_)) << err_;
        EXPECT_TRUE(s_->CompactNow(&err_)) << err_;  // the next one works
        EXPECT_NE(File(), before);
        EXPECT_TRUE(s_->Apply({Put("after", "2")}, &err_)) << err_;
        ExpectSameAfterRestart();
        EXPECT_EQ(s_->Get("after").value_or("?"), "2");
        g_step = nullptr;
    }
}

// It reads and writes all live data. On a full disk that must not happen for each write.
TEST_P(LogCompaction, AFailedOneIsNotRepeatedAtOnce) {
    Open(/*compact_min_bytes=*/1024);
    std::atomic<int> tries{0};
    g_step = [&](Step s) { return s == Step::kWrite && ++tries ? ENOSPC : 0; };
    for (int i = 0; i < 300; ++i) {
        ASSERT_TRUE(s_->Apply({Put("k", std::string(100, 'x'))}, &err_)) << err_;
        while (s_->CompactionRunning()) std::this_thread::sleep_for(100us);
    }
    EXPECT_EQ(tries, 1);
    EXPECT_FALSE(s_->CompactNow(&err_));
    EXPECT_EQ(tries, 2) << "but when it is asked for";
}

// A name that a crash leaves on an empty or half written file would cost everything.
TEST_P(LogCompaction, TheNewLogIsOnTheDiskBeforeItGetsTheName) {
    Open();
    Fill();
    std::atomic<bool> synced{false}, renamed{false};
    g_step = [&](Step s) {
        if (s == Step::kRename) {
            renamed = true;
            EXPECT_TRUE(synced);
        }
        synced = s == Step::kSync;
        return 0;
    };
    std::atomic<bool> stop{false};
    std::thread       writer([&] {
        std::string e;
        for (int i = 0; !stop; ++i) EXPECT_TRUE(s_->Apply({Put("n", std::to_string(i))}, &e)) << e;
    });
    EXPECT_TRUE(s_->CompactNow(&err_)) << err_;
    stop = true;
    writer.join();
    EXPECT_TRUE(renamed);
}

// Nothing that was acknowledged is lost, at whatever step the process ends. Every one of these
// steps comes, however fast the writer is.
TEST_P(LogCompaction, AKillDuringItLosesNothing) {
    struct Place {
        Step step;
        int  nth;
        int  after_syncs;
        int  keys;
    };
    std::vector<Place> places;
    for (int n = 1; n <= 20; ++n) places.push_back({Step::kWrite, n, 0, 20000});
    places.push_back({Step::kSync, 2, 0, 20000});
    places.push_back({Step::kSync, 1, 0, kOneSync});
    places.push_back({Step::kWrite, 1, 1, kOneSync});
    places.push_back({Step::kSync, 1, 1, kOneSync});
    places.push_back({Step::kRename, 1, 2, kOneSync});
    for (const auto& place : places) {
        const int keys = place.keys;
        SCOPED_TRACE("step " + std::to_string(static_cast<int>(place.step)) + " number " + std::to_string(place.nth) +
                     " after " + std::to_string(place.after_syncs) + " syncs");
        Clean();
        int pipe_fds[2];
        ASSERT_EQ(::pipe(pipe_fds), 0);
        const pid_t child = ::fork();
        ASSERT_GE(child, 0);
        if (child == 0) {
            std::string e;
            int         seen = 0, syncs = 0;
            auto        s = OrderedLogStore::Open(path_, GetParam(), &e, std::size_t{1} << 40);
            if (!s) ::_exit(3);
            std::vector<Mutation> batch;
            for (int i = 0; i < keys; ++i) batch.push_back(Put(Key(i), std::string(200, 'v')));
            if (!s->Apply(batch, &e)) ::_exit(3);
            g_step = [&](Step step) {
                // With more syncs than these it is a later round, which is as good.
                if (step == place.step && syncs >= place.after_syncs && ++seen == place.nth) ::_exit(0);
                syncs += step == Step::kSync;
                return 0;
            };
            std::thread writer([&] {
                std::string we;
                for (int i = 1;; ++i) {
                    if (!s->Apply({Put("n", std::to_string(i)), Put(Key(i % keys), std::to_string(i))}, &we)) ::_exit(3);
                    if (::write(pipe_fds[1], &i, sizeof i) != sizeof i) ::_exit(3);
                }
            });
            (void)s->CompactNow(&e);
            ::_exit(7);  // it did not come there
        }
        ::close(pipe_fds[1]);
        int acked = 0;
        for (int n; ::read(pipe_fds[0], &n, sizeof n) == sizeof n;) acked = n;
        ::close(pipe_fds[0]);
        int status = 0;
        ASSERT_EQ(::waitpid(child, &status, 0), child);
        ASSERT_TRUE(WIFEXITED(status));
        ASSERT_EQ(WEXITSTATUS(status), 0);

        Open();
        const int n = std::stoi(s_->Get("n").value_or("0"));
        EXPECT_GE(n, acked);
        EXPECT_LE(n, acked + 1);  // written, and the process ended before it could say so
        EXPECT_EQ(All().size(), static_cast<std::size_t>(keys) + (n > 0));
        for (int i = std::max(1, n - 50); i <= n; ++i) EXPECT_EQ(s_->Get(Key(i % keys)).value_or("?"), std::to_string(i));
        ASSERT_TRUE(s_->CompactNow(&err_)) << err_;  // in spite of the file that was left
        ExpectSameAfterRestart();
        s_.reset();
    }
}

TEST_P(LogCompaction, ClosingStopsIt) {
    Open(/*compact_min_bytes=*/1024);
    std::atomic<int> parts{0};
    // Some seconds for all of it.
    g_step = [&](Step s) {
        if (s == Step::kWrite) ++parts, std::this_thread::sleep_for(20ms);
        return 0;
    };
    std::vector<Mutation> batch;
    for (int i = 0; i < 200; ++i) batch.push_back(Put(Key(i), std::string(1 << 18, 'v')));
    ASSERT_TRUE(s_->Apply(batch, &err_)) << err_;
    while (parts == 0) {
        ASSERT_TRUE(s_->Apply(batch, &err_)) << err_;  // until there is enough to compact
        for (int i = 0; i < 100 && parts == 0 && s_->CompactionRunning(); ++i) std::this_thread::sleep_for(1ms);
    }
    const Model       before = All();
    const ino_t       file   = File();
    s_.reset();
    EXPECT_LT(parts, 20);
    EXPECT_EQ(File(), file);
    EXPECT_FALSE(IsThere(path_ + ".compact")) << "a file is left";
    g_step = nullptr;
    Open();
    EXPECT_TRUE(All() == before);
}

// --- a log that takes no more writes

TEST_P(LogCompaction, AReadOnlyLogStaysOne) {
    Open();
    Fill(kOneSync);
    const auto break_it = [&] {
        g_full        = ENOSPC;
        g_trunc_fails = true;
        EXPECT_FALSE(s_->Apply({Put("lost", "1")}, &err_));
        g_full        = 0;
        g_trunc_fails = false;
        EXPECT_FALSE(s_->Apply({Put("lost", "2")}, &err_));
    };
    // During a compaction: its copy must not take the place of a log in an unknown state.
    Gate        gate(Step::kSync, 1);
    const ino_t before     = File();
    auto        compaction = CompactInBackground();
    ASSERT_TRUE(gate.Reached());
    std::future<bool> broken;
    const bool        in_time = InTime([&] { return break_it(), true; }, &broken);
    gate.Release();
    EXPECT_TRUE(in_time);
    EXPECT_TRUE(broken.get());
    EXPECT_FALSE(compaction.get());
    EXPECT_NE(compact_err_.find("read-only"), std::string::npos) << compact_err_;
    EXPECT_EQ(File(), before);
    EXPECT_FALSE(IsThere(path_ + ".compact"));
    // And after it.
    EXPECT_FALSE(s_->CompactNow(&err_));
    EXPECT_NE(err_.find("read-only"), std::string::npos) << err_;
    EXPECT_FALSE(s_->Apply({Put("lost", "3")}, &err_));
    Open();
    EXPECT_FALSE(s_->Get("lost").has_value());
    EXPECT_TRUE(s_->Apply({Put("works", "1")}, &err_)) << err_;
}

// --- limits

// Changes wait in memory until the compaction has written them. If its disk hangs, writers
// have to wait, too, or the memory fills up.
TEST_P(LogCompaction, AHangingDiskDoesNotFillTheMemory) {
    Open();
    Fill();
    Gate gate(Step::kWrite, 2);
    auto compaction = CompactInBackground();
    ASSERT_TRUE(gate.Reached());
    std::atomic<int> written{0};
    std::thread      writer([&] {
        for (int i = 0; i < 150; ++i) {
            std::string e;
            EXPECT_TRUE(s_->Apply({Put("big", std::string(1 << 20, static_cast<char>('a' + i % 26)))}, &e)) << e;
            ++written;
        }
    });
    int before = -1;
    // Until it stands still: half a second at the limit, longer where only the disk is slow.
    for (int still = 0; still < (written < 60 ? 200 : 10); std::this_thread::sleep_for(50ms)) {
        still  = written == before ? still + 1 : 0;
        before = written;
        if (written == 150) break;
    }
    EXPECT_GE(written, 32);
    EXPECT_LE(written, 80);
    EXPECT_TRUE(s_->Get("big").has_value()) << "reading goes on";
    gate.Release();
    writer.join();
    EXPECT_TRUE(compaction.get()) << compact_err_;
    EXPECT_EQ(written, 150);
    ExpectSameAfterRestart();
    EXPECT_EQ((*s_->Get("big"))[0], static_cast<char>('a' + 149 % 26));
}

// At full speed it would take most of the disk from the writers.
TEST_P(LogCompaction, ItRestsInBetween) {
    Open();
    Fill();
    const auto took = [&] {
        const auto start = std::chrono::steady_clock::now();
        EXPECT_TRUE(s_->CompactNow(&err_)) << err_;
        return std::chrono::steady_clock::now() - start;
    };
    std::atomic<int> parts{0};
    g_step = [&](Step s) {
        if (s == Step::kWrite) ++parts, std::this_thread::sleep_for(2ms);
        return 0;
    };
    const auto all = took();
    EXPECT_GE(parts, 24);
    EXPECT_GE(all, 20 * 4 * 2ms);
    // But not for long because the disk was slow once.
    g_step = nullptr;
    Clean();
    Open();
    Fill(kOneSync);
    std::atomic<bool> slow{true};
    g_step = [&](Step s) {
        if (s == Step::kWrite && slow.exchange(false)) std::this_thread::sleep_for(1500ms);
        return 0;
    };
    EXPECT_LT(took(), 5s);  // else 6 s
}

// Writers that come back at once must not keep it from the lock. turn_lock_test.cpp tests the
// order itself.
TEST_P(LogCompaction, BusyWritersLetItFinish) {
    Open();
    Fill(kOneSync);
    std::atomic<bool>        stop{false};
    std::vector<std::thread> writers;
    for (int t = 0; t < 8; ++t) {
        writers.emplace_back([&, t] {
            std::string e;
            while (!stop) EXPECT_TRUE(s_->Apply({Put("w" + std::to_string(t), "x")}, &e)) << e;
        });
    }
    std::this_thread::sleep_for(50ms);
    const auto start = std::chrono::steady_clock::now();
    for (int i = 0; i < 5; ++i) EXPECT_TRUE(s_->CompactNow(&err_)) << err_;
    const auto took = std::chrono::steady_clock::now() - start;
    stop = true;
    for (auto& w : writers) w.join();
    EXPECT_LT(took, 30s);
}

// For small entries the file is much larger than what they hold. A fresh log must not be
// "too long" again.
TEST_P(LogCompaction, SmallEntriesAreNotCompactedForever) {
    Open(/*compact_min_bytes=*/1024);
    std::vector<Mutation> batch;
    for (int i = 0; i < 2000; ++i) batch.push_back(Put(Key(i), ""));
    ASSERT_TRUE(s_->Apply(batch, &err_)) << err_;
    ASSERT_TRUE(s_->CompactNow(&err_)) << err_;
    const ino_t before = File();
    for (int i = 0; i < 20; ++i) {
        ASSERT_TRUE(s_->Apply({Put("x", "")}, &err_)) << err_;
        while (s_->CompactionRunning()) std::this_thread::sleep_for(100us);
    }
    EXPECT_EQ(File(), before);
}

TEST_P(LogCompaction, WithoutAFileThereIsNothingToDo) {
    auto s = OrderedLogStore::Open("", GetParam(), &err_, 16);
    ASSERT_NE(s, nullptr);
    ASSERT_TRUE(s->Apply({Put("k", std::string(1000, 'x'))}, &err_));
    EXPECT_FALSE(s->CompactionRunning());
    EXPECT_TRUE(s->CompactNow(&err_));
    EXPECT_EQ(s->Get("k").value_or("?").size(), 1000u);
}

INSTANTIATE_TEST_SUITE_P(Formats, LogCompaction, ::testing::Values(LogFormat::kV1, LogFormat::kV2),
                         [](const auto& i) { return std::string(i.param == LogFormat::kV1 ? "V1" : "V2"); });

}  // namespace
