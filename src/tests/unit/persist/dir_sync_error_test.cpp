// Creating, renaming and deleting a file change its directory. Until that is
// synced too, a crash can undo the change: a new log is gone, a deleted blob is
// back, or the log is the one from before its compaction, without the records
// acknowledged since. So a failed sync must reach the caller.
//
// This binary replaces fsync() to fail on demand, and open() to let something happen before it.
#include <dlfcn.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <gtest/gtest.h>
#include <algorithm>
#include <cerrno>
#include <cstdarg>
#include <chrono>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <thread>

#include "persist/state_wal.h"
#include "session/blob_store.h"
#include "session/log_format.h"
#include "session/ordered_log_store.h"

namespace {
int g_dir_sync_error  = 0;  // errno of fsync() on a directory; 0 = it works
int g_file_sync_error = 0;  // and on a file

std::function<void(const std::string&)> g_before_open;
}

extern "C" int open(const char* path, int flags, ...) {
    static const auto real = reinterpret_cast<int (*)(const char*, int, ...)>(::dlsym(RTLD_NEXT, "open"));
    int mode = 0;
    if ((flags & O_CREAT) != 0) {
        va_list args;
        va_start(args, flags);
        mode = va_arg(args, int);
        va_end(args);
    }
    if (g_before_open) g_before_open(path);
    return real(path, flags, mode);
}

extern "C" int fsync(int fd) {
    static const auto real = reinterpret_cast<int (*)(int)>(::dlsym(RTLD_NEXT, "fsync"));
    struct stat st {};
    if ((g_dir_sync_error != 0 || g_file_sync_error != 0) && ::fstat(fd, &st) == 0) {
        const int e = S_ISDIR(st.st_mode) ? g_dir_sync_error : g_file_sync_error;
        if (e != 0) return errno = e, -1;
    }
    return real(fd);
}

namespace {

namespace fs = std::filesystem;
using kvcache::node::persist::StateWal;
using kvcache::node::session::BlobInfo;
using kvcache::node::session::BlobResult;
using kvcache::node::session::BlobStore;
using kvcache::node::session::CommitResult;
using kvcache::node::session::Expect;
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
        g_dir_sync_error = g_file_sync_error = 0;
        g_before_open                        = nullptr;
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
        return BlobStore::Open(dir_, format_, &err_);
    }
    std::string BlobDir() const { return dir_ + (format_ == LogFormat::kV2 ? "/blobs2" : "/blobs"); }
    bool PutBlob(BlobStore& b, const std::string& data) {
        err_.clear();
        auto w = b.Create("t", "n", "", {}, &err_);
        return w && w->Write(data.data(), data.size(), &err_) && w->Commit(&err_) == CommitResult::kDone;
    }
    bool DeleteBlob(BlobStore& b) {
        err_.clear();
        return b.Delete("t", "n", {}, &existed_, &err_) == CommitResult::kDone;
    }
    std::string GetBlob(BlobStore& b) {
        std::string out, err;
        BlobInfo    info;
        const auto  r = b.Read("t", "n", &info, [&](const char* p, std::size_t n) { out.append(p, n); return true; }, &err);
        return r == BlobResult::kDone ? out : "none " + err;
    }

    bool existed_ = false;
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

class BlobDirSyncError : public SessionLogDirSyncError {};
INSTANTIATE_TEST_SUITE_P(Formats, BlobDirSyncError, ::testing::Values(LogFormat::kV1, LogFormat::kV2),
                         [](const auto& i) { return std::string(i.param == LogFormat::kV1 ? "V1" : "V2"); });

TEST_P(BlobDirSyncError, BlobIsNotReportedAsStored) {
    auto b = OpenBlobs();
    ASSERT_NE(b, nullptr) << err_;
    g_dir_sync_error = EIO;
    EXPECT_FALSE(PutBlob(*b, "x"));
    EXPECT_NE(err_.find(dir_), std::string::npos) << err_;
    g_dir_sync_error = 0;
    EXPECT_TRUE(PutBlob(*b, "x")) << err_;
}

// Else a power loss could leave the name on a file without the content.
TEST_P(BlobDirSyncError, BlobThatIsNotOnTheDiskGetsNoName) {
    auto b = OpenBlobs();
    ASSERT_NE(b, nullptr) << err_;
    ASSERT_TRUE(PutBlob(*b, "old")) << err_;
    g_file_sync_error = EIO;
    EXPECT_FALSE(PutBlob(*b, "new"));
    EXPECT_NE(err_, "");
    g_file_sync_error = 0;
    EXPECT_EQ(GetBlob(*b), "old");
    EXPECT_EQ(std::distance(fs::directory_iterator(BlobDir()), fs::directory_iterator()), 1) << "a temp file is left";
}

TEST_P(BlobDirSyncError, OldBlobStaysWhenTheDirectoryCannotBeOpened) {
    SKIP_AS_ROOT();
    auto b = OpenBlobs();
    ASSERT_NE(b, nullptr) << err_;
    ASSERT_TRUE(PutBlob(*b, "old")) << err_;
    ASSERT_EQ(::chmod(BlobDir().c_str(), 0300), 0);
    EXPECT_FALSE(PutBlob(*b, "new"));
    EXPECT_FALSE(err_.empty());
    EXPECT_EQ(GetBlob(*b), "old");
    EXPECT_FALSE(DeleteBlob(*b));
    EXPECT_EQ(GetBlob(*b), "old");
    ::chmod(BlobDir().c_str(), 0700);
}

TEST_P(BlobDirSyncError, BlobIsNotReportedAsDeleted) {
    auto b = OpenBlobs();
    ASSERT_NE(b, nullptr) << err_;
    ASSERT_TRUE(PutBlob(*b, "x")) << err_;
    g_dir_sync_error = EIO;
    for (int attempt = 0; attempt < 2; ++attempt) {  // the second one finds no file
        EXPECT_FALSE(DeleteBlob(*b));
        EXPECT_NE(err_.find(dir_), std::string::npos) << err_;
    }
    g_dir_sync_error = 0;
    EXPECT_TRUE(DeleteBlob(*b));
    EXPECT_FALSE(existed_);
    EXPECT_EQ(err_, "");
}

// If the delete of the old file can be undone, the new one must still be there to hide it.
TEST_F(DirSyncError, ABlobInBothFormatsIsDeletedOldFileFirst) {
    {
        auto v1 = OpenBlobs();
        ASSERT_NE(v1, nullptr) << err_;
        ASSERT_TRUE(PutBlob(*v1, "old")) << err_;
    }
    const fs::path old = fs::directory_iterator(dir_ + "/blobs")->path();
    format_            = LogFormat::kV2;
    auto b             = OpenBlobs();
    ASSERT_NE(b, nullptr) << err_;
    fs::copy_file(old, dir_ + "/kept");
    ASSERT_TRUE(PutBlob(*b, "new")) << err_;
    fs::copy_file(dir_ + "/kept", old);
    g_dir_sync_error = EIO;
    EXPECT_FALSE(DeleteBlob(*b));
    g_dir_sync_error = 0;
    EXPECT_EQ(GetBlob(*b), "new");
    EXPECT_TRUE(DeleteBlob(*b)) << err_;
    EXPECT_TRUE(existed_);
    EXPECT_EQ(GetBlob(*b), "none ");
}

// A reader looks for the new file, then for the old one. In between an overwrite makes the
// new one and deletes the old one.
TEST_F(DirSyncError, AReaderNeverMissesABlobThatIsBeingReplaced) {
    {
        auto v1 = OpenBlobs();
        ASSERT_TRUE(v1 && PutBlob(*v1, "old")) << err_;
    }
    const std::string old = fs::directory_iterator(dir_ + "/blobs")->path().string();
    format_               = LogFormat::kV2;
    auto b                = OpenBlobs();
    ASSERT_NE(b, nullptr) << err_;
    int looks     = 0;
    g_before_open = [&](const std::string& path) {
        if (path != old || ++looks != 1) return;
        EXPECT_TRUE(PutBlob(*b, "new")) << err_;
    };
    EXPECT_EQ(GetBlob(*b), "new");
    EXPECT_GE(looks, 1);
    EXPECT_FALSE(fs::exists(old));
}

TEST_P(BlobDirSyncError, BlobThatCannotBeDeletedOrCheckedIsNotMissing) {
    SKIP_AS_ROOT();
    auto b = OpenBlobs();
    ASSERT_NE(b, nullptr) << err_;
    ASSERT_TRUE(PutBlob(*b, "x")) << err_;
    ASSERT_EQ(::chmod(BlobDir().c_str(), 0500), 0);
    EXPECT_FALSE(DeleteBlob(*b));
    EXPECT_NE(err_, "");
    EXPECT_EQ(GetBlob(*b), "x");
    ASSERT_EQ(::chmod(BlobDir().c_str(), 0600), 0);
    err_.clear();
    BlobInfo info;
    EXPECT_EQ(b->Stat("t", "n", &info, &err_), BlobResult::kError);
    EXPECT_NE(err_, "");
    // Nobody can tell whether it is the expected one.
    EXPECT_EQ(b->Delete("t", "n", {Expect::kVersion, "v"}, &existed_, &err_), CommitResult::kUnknown);
    ::chmod(BlobDir().c_str(), 0700);
}

TEST_P(BlobDirSyncError, NewBlobDirectoryIsNotOpened) {
    g_dir_sync_error = EIO;
    EXPECT_EQ(OpenBlobs(), nullptr);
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
    auto b = OpenBlobs();
    ASSERT_NE(b, nullptr) << err_;
    EXPECT_TRUE(PutBlob(*b, "x")) << err_;
    EXPECT_TRUE(DeleteBlob(*b)) << err_;
    const std::string out = ::testing::internal::GetCapturedStderr();
    EXPECT_NE(out.find("cannot sync directory " + dir_), std::string::npos) << out;
    EXPECT_EQ(std::count(out.begin(), out.end(), '\n'), 1) << out;
}

}  // namespace
