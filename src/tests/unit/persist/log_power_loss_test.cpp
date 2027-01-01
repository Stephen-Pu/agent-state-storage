// What a power loss can leave of a V2 session log. Every write is only a wish until a sync
// returns: before that each block of it may be on the disk or not, in any order.
//
// This binary replaces write(), pwrite(), ftruncate() and the sync calls, and keeps track of
// what is on the disk for sure. After each of these calls it builds the files that a power
// loss could leave, and opens them: all that was acknowledged must be there, a change that was
// not acknowledged is there as a whole or not at all, and the log always opens.
#include <dlfcn.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <gtest/gtest.h>
#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <functional>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <vector>

#include "log_damage.h"
#include "session/log_format.h"
#include "session/ordered_log_store.h"

namespace {

constexpr std::size_t kBlock = 512;

// The disk under the one file that is watched.
struct Disk {
    std::string                                  path;  // "" = nothing is watched
    std::string                                  safe;  // the file as the last sync left it
    std::set<std::size_t>                        sizes;   // since then
    std::map<std::size_t, std::set<std::string>> blocks;  // and what was written to each block
    std::function<void()>                        after;   // each call
    int                                          syncs = 0, fail_sync = -1;  // the number of the one that fails

    void Watch(const std::string& p) {
        path = p;
        Settle();
    }
    void Settle() {
        safe = kvcache::test::ReadLog(path);
        sizes.clear();
        blocks.clear();
    }
    void Changed(std::size_t from, std::size_t to) {
        const std::string now = kvcache::test::ReadLog(path);
        sizes.insert(now.size());
        for (std::size_t b = from / kBlock; b * kBlock < to; ++b) {
            if (b * kBlock >= now.size()) continue;
            std::string block = now.substr(b * kBlock, kBlock);
            // A mark may be there in part only. It must not matter.
            if (b * kBlock < kvcache::node::session::kFirstRecordV2) {
                blocks[b].insert(block.substr(0, 20) + safe.substr(b * kBlock + 20, kBlock - 20));
            }
            blocks[b].insert(std::move(block));
        }
    }
    // One of the files that a power loss can leave. `pick(n)` chooses one of n.
    std::string Crash(const std::function<std::size_t(std::size_t)>& pick) const {
        std::vector<std::size_t> all(sizes.begin(), sizes.end());
        all.push_back(safe.size());
        std::string f = safe;
        f.resize(all[pick(all.size())], '\0');
        for (const auto& [b, versions] : blocks) {
            const std::size_t n = pick(versions.size() + 1);
            if (n == versions.size() || b * kBlock >= f.size()) continue;
            const std::string& v = *std::next(versions.begin(), static_cast<std::ptrdiff_t>(n));
            f.replace(b * kBlock, std::min(v.size(), f.size() - b * kBlock), v, 0, f.size() - b * kBlock);
        }
        return f;
    }
    std::size_t Ways() const {
        std::size_t n = sizes.size() + 1;
        for (const auto& [b, versions] : blocks) n = std::min<std::size_t>(n * (versions.size() + 1), 1000000);
        return n;
    }
} g_disk;

template <typename Fn>
Fn Real(const char* name) {
    return reinterpret_cast<Fn>(::dlsym(RTLD_NEXT, name));
}
bool Watched(int fd) {
    struct stat a {}, b {};
    return fd > 2 && !g_disk.path.empty() && ::fstat(fd, &a) == 0 && ::stat(g_disk.path.c_str(), &b) == 0 &&
           a.st_ino == b.st_ino && a.st_dev == b.st_dev;
}
void After() {
    if (g_disk.after) g_disk.after();
}
int Sync(int fd, int (*real)(int)) {
    if (!Watched(fd)) return real(fd);
    if (++g_disk.syncs == g_disk.fail_sync) return errno = EIO, -1;  // nothing is sure
    const int r = real(fd);
    g_disk.Settle();
    After();
    return r;
}

}  // namespace

extern "C" {
ssize_t write(int fd, const void* buf, size_t n) {
    static const auto real = Real<ssize_t (*)(int, const void*, size_t)>("write");
    if (!Watched(fd)) return real(fd, buf, n);
    const auto    at = static_cast<std::size_t>(::lseek(fd, 0, SEEK_CUR));
    const ssize_t w  = real(fd, buf, n);
    g_disk.Changed(at, at + n);
    After();
    return w;
}
ssize_t pwrite(int fd, const void* buf, size_t n, off_t at) {
    static const auto real = Real<ssize_t (*)(int, const void*, size_t, off_t)>("pwrite");
    const ssize_t     w    = real(fd, buf, n, at);
    if (Watched(fd)) {
        g_disk.Changed(static_cast<std::size_t>(at), static_cast<std::size_t>(at) + n);
        After();
    }
    return w;
}
int ftruncate(int fd, off_t len) {
    static const auto real = Real<int (*)(int, off_t)>("ftruncate");
    const int         r    = real(fd, len);
    if (Watched(fd)) {
        // The rest of the last block is zeros from now on.
        g_disk.Changed(static_cast<std::size_t>(len), static_cast<std::size_t>(len) + 1);
        After();
    }
    return r;
}
int fsync(int fd) {
    static const auto real = Real<int (*)(int)>("fsync");
    return Sync(fd, real);
}
#if defined(__linux__)
int fdatasync(int fd) {
    static const auto real = Real<int (*)(int)>("fdatasync");
    return Sync(fd, real);
}
#endif
}

namespace {

using kvcache::node::session::LogFormat;
using kvcache::node::session::Mutation;
using kvcache::node::session::OrderedLogStore;
using kvcache::node::session::ScanOptions;
using Model = std::map<std::string, std::string>;
using Batch = std::vector<Mutation>;

class LogPowerLoss : public ::testing::Test {
   protected:
    void TearDown() override {
        g_disk = {};
        s_.reset();
        std::remove(path_.c_str());
        std::remove(copy_.c_str());
    }
    static Model With(Model m, const Batch& b) {
        for (const auto& x : b) {
            if (x.op == Mutation::kPut) m[x.key] = x.value;
            else m.erase(x.key);
        }
        return m;
    }
    static Model All(const OrderedLogStore& s) {
        Model m;
        bool  more = false;
        for (auto& kv : s.Scan(ScanOptions{}, &more)) m.emplace(std::move(kv.key), std::move(kv.value));
        return m;
    }
    Batch Next() {
        Batch b{{Mutation::kPut, "n", std::to_string(++n_)}};
        const std::size_t size = rng_() % 4 == 0 ? rng_() % 2500 : rng_() % 200;
        b.push_back({Mutation::kPut, "k" + std::to_string(rng_() % 5), std::string(size, static_cast<char>('a' + n_ % 26))});
        if (rng_() % 3 == 0) b.push_back({Mutation::kDel, "k" + std::to_string(rng_() % 5), {}});
        return b;
    }
    // Opens the files that a power loss can leave now: all of them, or this many.
    void CheckAll(std::size_t at_most) {
        if (HasFailure()) return;
        const std::size_t ways = g_disk.Ways();
        for (std::size_t i = 0; i < std::min(ways, at_most); ++i) {
            std::size_t rest = i;
            Check(g_disk.Crash([&](std::size_t n) {
                if (ways > at_most) return static_cast<std::size_t>(rng_() % n);
                const std::size_t choice = rest % n;
                rest /= n;
                return choice;
            }));
        }
    }
    void Check(const std::string& file) {
        ++checked_;
        kvcache::test::WriteLog(copy_, file);
        std::string err;
        auto        s = OrderedLogStore::Open(copy_, LogFormat::kV2, &err);
        ASSERT_NE(s, nullptr) << "after change " << n_ << ": " << err;
        const Model got = All(*s);
        bool        ok  = got == acked_;
        for (const auto& b : open_) ok = ok || got == With(acked_, b);
        ASSERT_TRUE(ok) << "after change " << n_ << " there is n=" << (got.count("n") ? got.at("n") : "none");
        // And the log goes on from there.
        ASSERT_TRUE(s->Apply({{Mutation::kPut, "more", "1"}}, &err)) << err;
        s.reset();
        s = OrderedLogStore::Open(copy_, LogFormat::kV2, &err);
        ASSERT_NE(s, nullptr) << err;
        Model want   = got;
        want["more"] = "1";
        ASSERT_TRUE(All(*s) == want);
    }
    void Commit() {
        open_.push_back(Next());
        const Batch b = open_.back();
        if (s_->Apply(b, &err_)) {
            acked_ = With(acked_, b);
            open_.clear();
        }
    }
    void Start() {
        s_ = OrderedLogStore::Open(path_, LogFormat::kV2, &err_, std::size_t{1} << 40);
        ASSERT_NE(s_, nullptr) << err_;
    }

    const std::string path_ = "log_power_loss_test_" + std::to_string(::getpid()) + ".log", copy_ = path_ + ".copy";
    std::mt19937                     rng_{7};
    std::unique_ptr<OrderedLogStore> s_;
    std::string                      err_;
    Model                            acked_;
    std::vector<Batch>               open_;  // not acknowledged. At most one of them can be there
    int                              n_ = 0, checked_ = 0;
};

TEST_F(LogPowerLoss, NothingAcknowledgedIsLost) {
    Start();
    g_disk.Watch(path_);
    g_disk.after = [this] { CheckAll(40); };
    for (int i = 0; i < 150 && !HasFailure(); ++i) Commit();
    EXPECT_TRUE(open_.empty());
    EXPECT_GT(checked_, 2000);
}

// Also if the disk reports errors in between, and through the start after each loss.
TEST_F(LogPowerLoss, NorAfterErrorsAndRestarts) {
    int refused = 0, restarts = 0;
    Start();
    for (int round = 0; round < 60 && !HasFailure(); ++round) {
        g_disk.Watch(path_);
        g_disk.syncs     = 0;
        g_disk.fail_sync = 1 + static_cast<int>(rng_() % 8);
        g_disk.after     = [this] { CheckAll(12); };
        for (int i = 0; i < 6; ++i) Commit();
        refused += !open_.empty();
        // The power fails here. What is left is the log from now on.
        const std::string left = g_disk.Crash([this](std::size_t n) { return static_cast<std::size_t>(rng_() % n); });
        g_disk                 = {};
        s_.reset();
        kvcache::test::WriteLog(path_, left);
        g_disk.Watch(path_);
        g_disk.after = [this] { CheckAll(12); };
        Start();
        if (HasFailure()) return;
        g_disk.after = nullptr;
        const Model now = All(*s_);
        restarts += now != acked_;
        acked_ = now;  // one that was not acknowledged may be there, but then it stays
        open_.clear();
    }
    EXPECT_GT(refused, 10);
    EXPECT_GT(restarts, 0);
}

// If only the node ends, a record can be in the file and not on the disk. The start reads it, so
// from then on it must stay.
TEST_F(LogPowerLoss, AStartMakesWhatItReadsDurable) {
    Start();
    for (int i = 0; i < 5; ++i) Commit();
    s_.reset();
    g_disk.Watch(path_);
    const Batch       b   = Next();
    const std::size_t end = kvcache::test::ReadLog(path_).size();
    const std::string rec = kvcache::node::session::EncodeBatch(LogFormat::kV2, 6, b, end);
    const int         fd  = ::open(path_.c_str(), O_RDWR);
    ASSERT_GE(fd, 0);
    ::lseek(fd, 0, SEEK_END);
    ASSERT_EQ(::write(fd, rec.data(), rec.size()), static_cast<ssize_t>(rec.size()));
    ::close(fd);
    open_        = {b};
    g_disk.after = [this] { CheckAll(100); };
    Start();
    acked_ = With(acked_, b);
    EXPECT_TRUE(All(*s_) == acked_);
    open_.clear();
    CheckAll(100);
}

// Who gives up the end of a log wants all to know that. So until this is in the log, too, the
// log stays refused, and the same can be done again.
TEST_F(LogPowerLoss, TheEndIsDroppedAsAWholeOrNotAtAll) {
    Start();
    for (int i = 0; i < 6; ++i) Commit();
    const Model before = acked_;
    Commit();
    s_.reset();
    const std::string log = kvcache::test::ReadLog(path_);
    const Batch       note{{Mutation::kPut, "note", "1"}};
    int               refused = 0, done = 0;
    for (const int damage : {0, 1, 2}) {
        std::string bad = log;
        if (damage == 0) bad[bad.size() - 1] ^= 1;
        if (damage == 1) bad.resize(bad.size() - 30);
        if (damage == 2) bad = bad.substr(0, 4096) + std::string(8192, '\0') + bad.substr(12288) + std::string(700, 'x');
        kvcache::test::WriteLog(path_, bad);
        const Model want = With(damage == 2 ? acked_ : before, note);
        g_disk.Watch(path_);
        g_disk.after = [&] {
            for (int i = 0; i < 60 && !HasFailure(); ++i) {
                kvcache::test::WriteLog(copy_, g_disk.Crash([&](std::size_t n) { return static_cast<std::size_t>(rng_() % n); }));
                std::string err;
                auto        s = OrderedLogStore::Open(copy_, LogFormat::kV2, &err);
                if (!s) {
                    ++refused;
                    ASSERT_TRUE(OrderedLogStore::DropDamagedEnd(copy_, note, &err)) << err;
                    s = OrderedLogStore::Open(copy_, LogFormat::kV2, &err);
                    ASSERT_NE(s, nullptr) << err;
                } else {
                    ++done;
                }
                ASSERT_TRUE(All(*s) == want) << "damage " << damage;
            }
        };
        ASSERT_TRUE(OrderedLogStore::DropDamagedEnd(path_, note, &err_)) << err_;
        g_disk = {};
        ASSERT_FALSE(HasFailure());
        Start();
        EXPECT_TRUE(All(*s_) == want);
        s_.reset();
    }
    EXPECT_GT(refused, 100);
    EXPECT_GT(done, 50);
}

}  // namespace
