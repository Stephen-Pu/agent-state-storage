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

#include "persist/state_wal.h"
#include "prefix/art_wal.h"
#include "session/ordered_log_store.h"
#include "state_identity.h"
#include "tier/dram_tier.h"

namespace {
struct Faults {
    long space       = -1;  // bytes that still fit on the disk; -1 = no limit
    bool sync_fails  = false;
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
int ftruncate(int fd, off_t len) {
    static const auto real = Real<int (*)(int, off_t)>("ftruncate");
    return g_faults.trunc_fails ? Fail(EIO) : real(fd, len);
}
int fsync(int fd) {
    static const auto real = Real<int (*)(int)>("fsync");
    return g_faults.sync_fails ? Fail(EIO) : real(fd);
}
#if defined(__linux__)
int fdatasync(int fd) {
    static const auto real = Real<int (*)(int)>("fdatasync");
    return g_faults.sync_fails ? Fail(EIO) : real(fd);
}
#endif
}

namespace {

using kvcache::common::StateIdentity;
using kvcache::node::persist::StateWal;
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
        record_ = FileSize();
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
        EXPECT_EQ(FileSize(), 2 * record_);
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
