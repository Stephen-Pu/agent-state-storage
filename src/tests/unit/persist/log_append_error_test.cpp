// A failed append must not cost the records acknowledged after it.
//
// Replay stops at the first damaged record and drops what follows. So when an
// append reaches the disk only in part (disk full, I/O error), the log must cut
// the remains off before it accepts another record. If it cannot, it must
// refuse further appends instead of acknowledging records that the next start
// will delete.
//
// This binary replaces write(), ftruncate() and the sync calls to fail on demand.
#include <dlfcn.h>
#include <sys/stat.h>
#include <unistd.h>

#include <gtest/gtest.h>
#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <functional>
#include <memory>
#include <ostream>
#include <string>
#include <vector>

#include "log_damage.h"
#include "persist/state_wal.h"
#include "prefix/art_wal.h"
#include "session/log_format.h"
#include "session/ordered_log_store.h"
#include "state_identity.h"
#include "tier/dram_tier.h"

namespace {
struct Faults {
    long space       = -1;  // bytes that still fit on the disk; -1 = no limit
    bool sync_fails  = false;
    int  syncs       = -1;  // that work, then none does; -1 = no limit
    bool mark_fails  = false;
    bool trunc_fails = false;
} g_faults;

template <typename Fn>
Fn Real(const char* name) {
    return reinterpret_cast<Fn>(::dlsym(RTLD_NEXT, name));
}
int Fail(int e) {
    errno = e;
    return -1;
}
int Sync(int fd, int (*real)(int)) {
    if (g_faults.sync_fails || g_faults.syncs == 0) return Fail(EIO);
    if (g_faults.syncs > 0) --g_faults.syncs;
    return real(fd);
}
}  // namespace

extern "C" {
ssize_t write(int fd, const void* buf, size_t n) {
    static const auto real = Real<ssize_t (*)(int, const void*, size_t)>("write");
    if (g_faults.space < 0) return real(fd, buf, n);
    if (g_faults.space == 0) return Fail(ENOSPC);
    const ssize_t w = real(fd, buf, std::min(n, static_cast<size_t>(g_faults.space)));
    if (w > 0) g_faults.space -= w;
    return w;
}
ssize_t pwrite(int fd, const void* buf, size_t n, off_t at) {
    static const auto real = Real<ssize_t (*)(int, const void*, size_t, off_t)>("pwrite");
    return g_faults.mark_fails ? Fail(EIO) : real(fd, buf, n, at);
}
int ftruncate(int fd, off_t len) {
    static const auto real = Real<int (*)(int, off_t)>("ftruncate");
    return g_faults.trunc_fails ? Fail(EIO) : real(fd, len);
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

using kvcache::common::StateIdentity;
using kvcache::node::persist::StateWal;
using kvcache::node::session::Check;
using kvcache::node::session::CommitResult;
using kvcache::node::session::LogFormat;
using kvcache::node::session::Mutation;
using kvcache::node::session::OrderedLogStore;
using kvcache::node::tier::DramKey;
namespace prefix = kvcache::node::prefix;

// The three logs behind one face. Every record of a log has the same size.
struct Log {
    virtual ~Log() = default;
    virtual bool Put(uint8_t i) = 0;
    virtual bool Has(uint8_t i) = 0;
};

struct StateLog : Log {
    std::unique_ptr<StateWal> w;
    std::string               err;
    static DramKey Key(uint8_t i) {
        DramKey k{};
        k.bytes[0] = i;
        return k;
    }
    bool Put(uint8_t i) override {
        const std::vector<uint8_t> blob(300, i);
        return w->Append(Key(i), StateIdentity{}, blob.data(), blob.size(), &err);
    }
    bool Has(uint8_t i) override {
        std::vector<uint8_t> out;
        return w->Get(Key(i), &out) && out == std::vector<uint8_t>(300, i);
    }
};

struct SessionLog : Log {
    std::unique_ptr<OrderedLogStore> s;
    std::string                      err;
    bool Put(uint8_t i) override {
        return s->Apply({{Mutation::kPut, std::string(1, static_cast<char>('a' + i)),
                          std::string(300, 'v')}}, &err);
    }
    bool Has(uint8_t i) override {
        return s->Get(std::string(1, static_cast<char>('a' + i))).has_value();
    }
};

struct IndexLog : Log {
    std::unique_ptr<prefix::ArtWal> w;
    std::string                     err;
    static std::vector<prefix::ChunkHash> Path(uint8_t i) {
        prefix::ChunkHash h{};
        h.fill(i);
        return {h};
    }
    bool Put(uint8_t i) override {
        return w->Insert(Path(i), std::make_unique<prefix::LeafData>(), &err) ==
               prefix::ArtIndex::InsertResult::kInserted;
    }
    bool Has(uint8_t i) override {
        auto guard = w->art().EnterRead();
        return w->art().LookupByPath(Path(i), guard) != nullptr;
    }
};

struct Kind {
    const char*                                            name;
    std::function<std::unique_ptr<Log>(const std::string&)> open;
    long                                                    header = 0;  // bytes before the first record
};

void PrintTo(const Kind& k, std::ostream* os) { *os << k.name; }

const Kind kKinds[] = {
    {"StateWal",
     [](const std::string& p) -> std::unique_ptr<Log> {
         auto l = std::make_unique<StateLog>();
         l->w   = StateWal::Open(p, &l->err);
         return l->w ? std::move(l) : nullptr;
     }},
    {"OrderedLogStore",
     [](const std::string& p) -> std::unique_ptr<Log> {
         auto l = std::make_unique<SessionLog>();
         l->s   = OrderedLogStore::Open(p, &l->err);
         return l->s ? std::move(l) : nullptr;
     }},
    {"OrderedLogStoreV2",
     [](const std::string& p) -> std::unique_ptr<Log> {
         auto l = std::make_unique<SessionLog>();
         l->s   = OrderedLogStore::Open(p, LogFormat::kV2, &l->err);
         return l->s ? std::move(l) : nullptr;
     },
     static_cast<long>(kvcache::node::session::kFirstRecordV2)},
    {"ArtWal",
     [](const std::string& p) -> std::unique_ptr<Log> {
         auto l = std::make_unique<IndexLog>();
         prefix::ArtWal::Options o{};
         o.wal_path = p;
         l->w       = prefix::ArtWal::Open(o, &l->err);
         return l->w ? std::move(l) : nullptr;
     }},
};

class LogAppendError : public ::testing::TestWithParam<Kind> {
   protected:
    void SetUp() override {
        // ctest runs every test as its own process, in parallel: one file each.
        std::string test = ::testing::UnitTest::GetInstance()->current_test_info()->name();
        std::replace(test.begin(), test.end(), '/', '_');
        path_ = "log_append_error_test_" + test + ".log";
        Restart();
    }
    void TearDown() override {
        g_faults = {};
        log_.reset();
        std::remove(path_.c_str());
    }
    // A fresh file holding record 1.
    void Restart() {
        log_.reset();
        std::remove(path_.c_str());
        ASSERT_TRUE(Reopen());
        ASSERT_TRUE(log_->Put(1));
        record_ = FileSize() - GetParam().header;
    }
    bool Reopen() {
        log_.reset();
        log_ = GetParam().open(path_);
        return log_ != nullptr;
    }
    // Put(2) under `f`, then a healthy disk again.
    bool PutUnder(const Faults& f) {
        g_faults      = f;
        const bool ok = log_->Put(2);
        g_faults      = {};
        return ok;
    }
    long FileSize() const {
        struct stat st {};
        return ::stat(path_.c_str(), &st) == 0 ? static_cast<long>(st.st_size) : -1;
    }

    std::string          path_;
    std::unique_ptr<Log> log_;
    long                 record_ = 0;
};

}  // namespace

TEST_P(LogAppendError, LaterRecordsSurviveAPartialAppend) {
    // Cut inside the length field, the body and the checksum; and nothing at all.
    for (const long cut : {2L, record_ / 2, record_ - 2, 0L}) {
        SCOPED_TRACE("bytes written: " + std::to_string(cut));
        Restart();
        Faults f;
        f.space = cut;
        EXPECT_FALSE(PutUnder(f));
        EXPECT_TRUE(log_->Put(3));
        ASSERT_TRUE(Reopen());
        EXPECT_TRUE(log_->Has(1));
        EXPECT_FALSE(log_->Has(2));
        EXPECT_TRUE(log_->Has(3));
        EXPECT_EQ(FileSize(), GetParam().header + 2 * record_);
    }
}

TEST_P(LogAppendError, ARecordThatWasNotSyncedDoesNotComeBack) {
    Faults f;
    f.sync_fails = true;
    EXPECT_FALSE(PutUnder(f));
    EXPECT_TRUE(log_->Put(3));
    ASSERT_TRUE(Reopen());
    EXPECT_TRUE(log_->Has(1));
    EXPECT_FALSE(log_->Has(2));
    EXPECT_TRUE(log_->Has(3));
}

TEST_P(LogAppendError, RefusesAppendsWhenTheRemainsCannotBeCutOff) {
    Faults f;
    f.space       = record_ / 2;
    f.trunc_fails = true;
    EXPECT_FALSE(PutUnder(f));
    EXPECT_FALSE(log_->Put(3)) << "acknowledged behind a damaged record";
    // A restart drops the remains and the log works again.
    ASSERT_TRUE(Reopen());
    EXPECT_TRUE(log_->Has(1));
    EXPECT_TRUE(log_->Put(3));
    ASSERT_TRUE(Reopen());
    EXPECT_TRUE(log_->Has(1));
    EXPECT_TRUE(log_->Has(3));
}

// The record is on the disk, but the mark that covers it may be missing. Then the record may
// neither be cut off nor followed by another one, until a restart finds out.
TEST(OrderedLogAppendError, AfterAFailedMarkOnlyARestartHelps) {
    using kvcache::node::session::kFirstRecordV2;
    using kvcache::node::session::MarkOffset;
    const std::string path = "log_append_error_test_mark.log";
    Faults write, sync;
    write.mark_fails = true;
    sync.syncs       = 1;
    const std::vector<Check>    absent{{Check::kAbsent, "b", ""}};
    const std::vector<Mutation> put{{Mutation::kPut, "b", std::string(300, 'b')}};
    for (const Faults& f : {write, sync}) {
        // What a crash can leave of the mark, and then of the record, too.
        for (const char* mark : {"new", "old", "bad"}) {
            for (const bool whole : {true, false}) {
                SCOPED_TRACE(std::string(f.mark_fails ? "write, " : "sync, ") + mark + (whole ? ", whole" : ", cut"));
                std::remove(path.c_str());
                std::string err;
                auto s = OrderedLogStore::Open(path, LogFormat::kV2, &err);
                ASSERT_NE(s, nullptr) << err;
                ASSERT_TRUE(s->Apply({{Mutation::kPut, "a", "1"}}, &err)) << err;
                const std::string before = kvcache::test::ReadLog(path);
                g_faults                 = f;
                EXPECT_EQ(s->Commit(absent, put, &err), CommitResult::kUnknown);
                g_faults = {};
                EXPECT_NE(err.find("mark"), std::string::npos) << err;
                EXPECT_FALSE(s->Get("b").has_value());
                std::string log = kvcache::test::ReadLog(path);
                EXPECT_GT(log.size(), before.size()) << "the record was cut off";
                EXPECT_EQ(s->Commit({}, {{Mutation::kPut, "c", "1"}}, &err), CommitResult::kUnknown);
                EXPECT_NE(err.find("until a restart"), std::string::npos) << err;
                EXPECT_EQ(kvcache::test::ReadLog(path), log);
                s.reset();

                int which = -1;  // the one that was written
                for (const int w : {0, 1}) {
                    if (log.compare(MarkOffset(w), 40, before, MarkOffset(w), 40) != 0) which = w;
                }
                if (f.mark_fails) {
                    EXPECT_EQ(log.substr(0, kFirstRecordV2), before.substr(0, kFirstRecordV2));
                    if (std::string(mark) != "old") continue;
                } else {
                    ASSERT_GE(which, 0);
                    if (std::string(mark) == "old") log.replace(0, kFirstRecordV2, before, 0, kFirstRecordV2);
                    if (std::string(mark) == "bad") log.replace(MarkOffset(which), 40, 40, '\0');
                }
                if (!whole) log.resize(log.size() - 5);
                kvcache::test::WriteLog(path, log);

                s = OrderedLogStore::Open(path, LogFormat::kV2, &err);
                if (!whole && std::string(mark) != "old") {
                    EXPECT_EQ(s, nullptr) << "perhaps it was acknowledged";
                    EXPECT_EQ(kvcache::test::ReadLog(path), log);
                    continue;
                }
                ASSERT_NE(s, nullptr) << err;
                EXPECT_TRUE(s->Get("a").has_value());
                // Sent again, the change is made once.
                EXPECT_EQ(s->Commit(absent, put, &err), whole ? CommitResult::kConflict : CommitResult::kDone) << err;
                EXPECT_EQ(s->Commit(absent, put, &err), CommitResult::kConflict);
            }
        }
    }
    std::remove(path.c_str());
}

// The caller cannot know whether the change is on the disk, so it must not hear
// "conflict", which means no. Sent again, the change is made once.
TEST(OrderedLogAppendError, AfterAFailedWriteTheResultIsUnknown) {
    const std::string path = "log_append_error_test_unknown.log";
    Faults full, no_sync;
    full.space         = 10;
    no_sync.sync_fails = true;
    for (const LogFormat format : {LogFormat::kV1, LogFormat::kV2}) {
        for (const Faults& f : {full, no_sync}) {
            std::remove(path.c_str());
            std::string err;
            auto s = OrderedLogStore::Open(path, format, &err);
            ASSERT_NE(s, nullptr) << err;
            const std::vector<Check>    absent{{Check::kAbsent, "a", ""}};
            const std::vector<Mutation> put{{Mutation::kPut, "a", "1"}};
            g_faults     = f;
            const auto r = s->Commit(absent, put, &err);
            g_faults     = {};
            EXPECT_EQ(r, CommitResult::kUnknown);
            EXPECT_FALSE(err.empty());
            EXPECT_FALSE(s->Get("a").has_value());
            EXPECT_EQ(s->Commit(absent, put, &err), CommitResult::kDone) << err;
            EXPECT_EQ(s->Commit(absent, put, &err), CommitResult::kConflict);
            s.reset();
            s = OrderedLogStore::Open(path, format, &err);
            ASSERT_NE(s, nullptr) << err;
            EXPECT_EQ(s->Get("a").value_or("?"), "1");
        }
    }
    std::remove(path.c_str());
}

// The header is written before the log gets its name. So what a failure leaves is no log
// that the next start would take for a damaged one.
TEST(OrderedLogAppendError, ANewLogThatCannotBeWrittenIsNoLog) {
    const std::string path = "log_append_error_test_new.log";
    Faults full, no_sync;
    full.space         = 10;
    no_sync.sync_fails = true;
    for (const Faults& f : {full, no_sync}) {
        std::remove(path.c_str());
        std::string err;
        g_faults     = f;
        const auto s = OrderedLogStore::Open(path, LogFormat::kV2, &err);
        g_faults     = {};
        EXPECT_EQ(s, nullptr);
        EXPECT_FALSE(err.empty());
        struct stat st {};
        EXPECT_NE(::stat(path.c_str(), &st), 0);
        EXPECT_NE(::stat((path + ".compact").c_str(), &st), 0) << "a file is left";
        EXPECT_NE(OrderedLogStore::Open(path, LogFormat::kV2, &err), nullptr) << err;
    }
    std::remove(path.c_str());
}

// A checkpoint empties the index log, damaged record included, so the log
// accepts records again without a restart.
TEST(ArtWalAppendError, CheckpointClearsADamagedLog) {
    const std::string wal  = "log_append_error_test_checkpoint.log";
    const std::string snap = "log_append_error_test_checkpoint.snap";
    std::remove(wal.c_str());
    std::remove(snap.c_str());
    prefix::ArtWal::Options o{};
    o.wal_path      = wal;
    o.snapshot_path = snap;
    std::string err;
    IndexLog    log;
    log.w = prefix::ArtWal::Open(o, &err);
    ASSERT_NE(log.w, nullptr) << err;
    ASSERT_TRUE(log.Put(1));
    g_faults.space       = 5;
    g_faults.trunc_fails = true;
    EXPECT_FALSE(log.Put(2));
    g_faults = {};
    EXPECT_FALSE(log.Put(3));

    ASSERT_TRUE(log.w->Checkpoint(snap, &err)) << err;
    EXPECT_TRUE(log.Put(3));
    log.w.reset();
    log.w = prefix::ArtWal::Open(o, &err);
    ASSERT_NE(log.w, nullptr) << err;
    EXPECT_TRUE(log.Has(1));
    EXPECT_FALSE(log.Has(2));
    EXPECT_TRUE(log.Has(3));
    log.w.reset();
    std::remove(wal.c_str());
    std::remove(snap.c_str());
}

INSTANTIATE_TEST_SUITE_P(Logs, LogAppendError, ::testing::ValuesIn(kKinds),
                         [](const auto& i) { return std::string(i.param.name); });
