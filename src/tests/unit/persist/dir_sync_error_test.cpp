// Creating, renaming and deleting a file change its directory. Until that is
// synced too, a crash can undo the change: a new log is gone, a deleted blob is
// back, or the log is the one from before its compaction, without the records
// acknowledged since. So a failed sync must reach the caller.
//
// This binary replaces fsync() to fail for directories on demand.
#include <dlfcn.h>
#include <sys/stat.h>
#include <unistd.h>

#include <gtest/gtest.h>
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <thread>

#include "persist/state_wal.h"
#include "session/blob_store.h"
#include "session/log_format.h"
#include "session/ordered_log_store.h"

namespace {
int g_dir_sync_error = 0;  // errno of fsync() on a directory; 0 = it works
}

extern "C" int fsync(int fd) {
    static const auto real = reinterpret_cast<int (*)(int)>(::dlsym(RTLD_NEXT, "fsync"));
    struct stat st {};
    if (g_dir_sync_error != 0 && ::fstat(fd, &st) == 0 && S_ISDIR(st.st_mode)) {
        errno = g_dir_sync_error;
        return -1;
    }
    return real(fd);
}

namespace {

namespace fs = std::filesystem;
using kvcache::node::persist::StateWal;
using kvcache::node::session::BlobStore;
using kvcache::node::session::LogFormat;
using kvcache::node::session::Mutation;
using kvcache::node::session::OrderedLogStore;

class DirSyncError : public ::testing::Test {
   protected:
    void SetUp() override {
        dir_ = (fs::temp_directory_path() /
                ("dir_sync_" + std::to_string(::getpid()) + "_" +
                 ::testing::UnitTest::GetInstance()->current_test_info()->name()))
                   .string();
        std::replace(dir_.begin() + static_cast<std::ptrdiff_t>(dir_.rfind("dir_sync_")), dir_.end(), '/', '_');
        fs::remove_all(dir_);
        fs::create_directories(dir_);
        log_ = dir_ + "/records.log";
    }
    void TearDown() override {
        g_dir_sync_error = 0;
        ::chmod(dir_.c_str(), 0700);
        fs::remove_all(dir_);
    }

    std::unique_ptr<OrderedLogStore> OpenLog() {
        err_.clear();
        return OrderedLogStore::Open(log_, format_, &err_, /*compact_min_bytes=*/1024);
    }
    bool Put(OrderedLogStore& s, int i) {
        err_.clear();
        const bool ok = s.Apply({{Mutation::kPut, "n", std::to_string(i)},
                                 {Mutation::kPut, "pad", std::string(100, 'p')}},
                                &err_);
        while (s.CompactionRunning()) std::this_thread::sleep_for(std::chrono::microseconds(50));
        return ok;
    }
    ino_t LogFile() {
        struct stat st {};
        EXPECT_EQ(::stat(log_.c_str(), &st), 0);
        return st.st_ino;
    }
    // Writes until the log is compacted. Returns the last number written.
    int FillUntilCompacted(OrderedLogStore& s) {
        const ino_t before = LogFile();
        for (int i = 0; i < 100; ++i) {
            EXPECT_TRUE(Put(s, i)) << err_;
            if (LogFile() != before) return i;
        }
        ADD_FAILURE() << "not compacted";
        return -1;
    }

    std::unique_ptr<BlobStore> OpenBlobs() {
        err_.clear();
        return BlobStore::Open(dir_, &err_);
    }
    bool PutBlob(BlobStore& b, const std::string& data) {
        err_.clear();
        auto w = b.Create("t", "n", &err_);
        return w && w->Write(data.data(), data.size(), &err_) && w->Commit(&err_);
    }
    std::string GetBlob(BlobStore& b) {
        std::string out, err;
        const bool ok = b.Read(
            "t", "n", [&](const char* p, std::size_t n) { out.append(p, n); return true; }, &err);
        return ok ? out : "none " + err;
    }

    std::string dir_, log_, err_;
    LogFormat   format_ = LogFormat::kV1;
};

class SessionLogDirSyncError : public DirSyncError, public ::testing::WithParamInterface<LogFormat> {
   protected:
    SessionLogDirSyncError() { format_ = GetParam(); }
};
INSTANTIATE_TEST_SUITE_P(Formats, SessionLogDirSyncError, ::testing::Values(LogFormat::kV1, LogFormat::kV2),
                         [](const auto& i) { return std::string(i.param == LogFormat::kV1 ? "V1" : "V2"); });

// Root may open every directory.
#define SKIP_AS_ROOT() \
    if (::geteuid() == 0) GTEST_SKIP() << "permissions do not stop root"

TEST_P(SessionLogDirSyncError, NewSessionLogIsNotOpened) {
    g_dir_sync_error = EIO;
    for (int attempt = 0; attempt < 2; ++attempt) {  // the second one finds the file
        EXPECT_EQ(OpenLog(), nullptr);
        EXPECT_NE(err_.find(dir_), std::string::npos) << err_;
    }
    g_dir_sync_error = 0;
    auto s = OpenLog();
    ASSERT_NE(s, nullptr) << err_;
    EXPECT_TRUE(Put(*s, 1));
}

TEST_F(DirSyncError, NewStateLogIsNotOpened) {
    g_dir_sync_error = EIO;
    for (int attempt = 0; attempt < 2; ++attempt) {
        err_.clear();
        EXPECT_EQ(StateWal::Open(log_, &err_), nullptr);
        EXPECT_NE(err_.find(dir_), std::string::npos) << err_;
    }
    g_dir_sync_error = 0;
    EXPECT_NE(StateWal::Open(log_, &err_), nullptr) << err_;
}

// The old log can come back, so nothing more may be acknowledged.
TEST_P(SessionLogDirSyncError, NoWriteAfterACompactionThatMayBeUndone) {
    auto s = OpenLog();
    ASSERT_NE(s, nullptr) << err_;
    g_dir_sync_error = EIO;
    const int last = FillUntilCompacted(*s);
    EXPECT_FALSE(Put(*s, 1000));
    EXPECT_FALSE(err_.empty());
    EXPECT_EQ(s->Get("n").value_or("?"), std::to_string(last));
    g_dir_sync_error = 0;
    EXPECT_FALSE(Put(*s, 1001)) << "a later sync does not report the lost change";

    s.reset();
    s = OpenLog();
    ASSERT_NE(s, nullptr) << err_;
    EXPECT_EQ(s->Get("n").value_or("?"), std::to_string(last));
    EXPECT_TRUE(Put(*s, 1002)) << err_;
}

TEST_P(SessionLogDirSyncError, NoCompactionWhenTheDirectoryCannotBeOpened) {
    SKIP_AS_ROOT();
    auto s = OpenLog();
    ASSERT_NE(s, nullptr) << err_;
    const ino_t before = LogFile();
    ASSERT_EQ(::chmod(dir_.c_str(), 0300), 0);
    for (int i = 0; i < 100; ++i) ASSERT_TRUE(Put(*s, i)) << err_;
    EXPECT_EQ(LogFile(), before);
    EXPECT_FALSE(s->CompactNow(&err_));
    EXPECT_NE(err_.find(dir_), std::string::npos) << err_;
    ASSERT_EQ(::chmod(dir_.c_str(), 0700), 0);
    EXPECT_FALSE(fs::exists(log_ + ".compact"));
    ASSERT_TRUE(Put(*s, 100)) << err_;
    ASSERT_TRUE(s->CompactNow(&err_)) << err_;
    EXPECT_NE(LogFile(), before);
    s.reset();
    s = OpenLog();
    ASSERT_NE(s, nullptr) << err_;
    EXPECT_EQ(s->Get("n").value_or("?"), "100");
}

TEST_F(DirSyncError, BlobIsNotReportedAsStored) {
    auto b = OpenBlobs();
    ASSERT_NE(b, nullptr) << err_;
    g_dir_sync_error = EIO;
    EXPECT_FALSE(PutBlob(*b, "x"));
    EXPECT_NE(err_.find(dir_), std::string::npos) << err_;
    g_dir_sync_error = 0;
    EXPECT_TRUE(PutBlob(*b, "x")) << err_;
}

TEST_F(DirSyncError, OldBlobStaysWhenTheDirectoryCannotBeOpened) {
    SKIP_AS_ROOT();
    auto b = OpenBlobs();
    ASSERT_NE(b, nullptr) << err_;
    ASSERT_TRUE(PutBlob(*b, "old")) << err_;
    ASSERT_EQ(::chmod(dir_.c_str(), 0300), 0);
    EXPECT_FALSE(PutBlob(*b, "new"));
    EXPECT_FALSE(err_.empty());
    EXPECT_EQ(GetBlob(*b), "old");
}

TEST_F(DirSyncError, BlobIsNotReportedAsDeleted) {
    auto b = OpenBlobs();
    ASSERT_NE(b, nullptr) << err_;
    ASSERT_TRUE(PutBlob(*b, "x")) << err_;
    g_dir_sync_error = EIO;
    for (int attempt = 0; attempt < 2; ++attempt) {  // the second one finds no file
        err_.clear();
        EXPECT_FALSE(b->Delete("t", "n", &err_));
        EXPECT_NE(err_.find(dir_), std::string::npos) << err_;
    }
    g_dir_sync_error = 0;
    err_.clear();
    EXPECT_FALSE(b->Delete("t", "n", &err_));
    EXPECT_EQ(err_, "");
}

TEST_F(DirSyncError, BlobThatCannotBeDeletedOrCheckedIsNotMissing) {
    SKIP_AS_ROOT();
    auto b = OpenBlobs();
    ASSERT_NE(b, nullptr) << err_;
    ASSERT_TRUE(PutBlob(*b, "x")) << err_;
    ASSERT_EQ(::chmod(dir_.c_str(), 0500), 0);
    EXPECT_FALSE(b->Delete("t", "n", &err_));
    EXPECT_NE(err_, "");
    EXPECT_EQ(GetBlob(*b), "x");
    ASSERT_EQ(::chmod(dir_.c_str(), 0600), 0);
    err_.clear();
    EXPECT_FALSE(b->Size("t", "n", &err_).has_value());
    EXPECT_NE(err_, "");
}

TEST_F(DirSyncError, NewBlobDirectoryIsNotOpened) {
    g_dir_sync_error = EIO;
    EXPECT_EQ(BlobStore::Open(dir_ + "/blobs", &err_), nullptr);
    EXPECT_NE(err_.find(dir_), std::string::npos) << err_;
}

// Some file systems cannot sync a directory and say so. The node says it once.
TEST_F(DirSyncError, FileSystemWithoutDirectorySyncWorksWithAWarning) {
    g_dir_sync_error = EINVAL;
    ::testing::internal::CaptureStderr();
    auto s = OpenLog();
    ASSERT_NE(s, nullptr) << err_;
    FillUntilCompacted(*s);
    EXPECT_TRUE(Put(*s, 1000)) << err_;
    auto b = BlobStore::Open(dir_ + "/blobs", &err_);
    ASSERT_NE(b, nullptr) << err_;
    EXPECT_TRUE(PutBlob(*b, "x")) << err_;
    EXPECT_TRUE(b->Delete("t", "n", &err_)) << err_;
    const std::string out = ::testing::internal::GetCapturedStderr();
    EXPECT_NE(out.find("cannot sync directory " + dir_), std::string::npos) << out;
    EXPECT_EQ(std::count(out.begin(), out.end(), '\n'), 1) << out;
}

}  // namespace
