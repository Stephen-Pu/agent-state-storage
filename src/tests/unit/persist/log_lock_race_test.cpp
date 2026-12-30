// A node that starts opens the session log and then locks it. In between, the
// node that owns the log can compact it, which puts a new file in its place.
// The lock is then on the old file, which no one will read again: whatever the
// second node acknowledges is lost.
//
// This binary replaces flock() to act at that moment.
#include <dlfcn.h>
#include <sys/file.h>
#include <sys/stat.h>

#include <gtest/gtest.h>
#include <cstdio>
#include <functional>
#include <memory>
#include <string>
#include <utility>

#include "session/ordered_log_store.h"

namespace {
std::function<void()> g_before_lock;  // called once
}

extern "C" int flock(int fd, int op) {
    static const auto real = reinterpret_cast<int (*)(int, int)>(::dlsym(RTLD_NEXT, "flock"));
    if (auto f = std::exchange(g_before_lock, nullptr)) f();
    return real(fd, op);
}

namespace {

using kvcache::node::session::Mutation;
using kvcache::node::session::OrderedLogStore;

class LogLockRace : public ::testing::Test {
   protected:
    void SetUp() override {
        std::remove(path_.c_str());
        first_ = Open(/*compact_min_bytes=*/1024);
        ASSERT_NE(first_, nullptr) << err_;
    }
    void TearDown() override {
        g_before_lock = nullptr;
        first_.reset();
        std::remove(path_.c_str());
    }
    std::unique_ptr<OrderedLogStore> Open(std::size_t compact_min_bytes = 1u << 20) {
        err_.clear();
        return OrderedLogStore::Open(path_, &err_, compact_min_bytes);
    }
    ino_t File() {
        struct stat st {};
        return ::stat(path_.c_str(), &st) == 0 ? st.st_ino : 0;
    }
    // Writes until the log is a new file; `last_` is what it holds then.
    void Compact() {
        const ino_t before = File();
        for (int i = 0; i < 100 && File() == before; ++i) {
            last_ = std::to_string(i);
            std::string err;
            ASSERT_TRUE(first_->Apply({{Mutation::kPut, "n", last_},
                                       {Mutation::kPut, "pad", std::string(100, 'p')}},
                                      &err))
                << err;
        }
        ASSERT_NE(File(), before) << "not compacted";
    }

    // Tests run at the same time, each in its own process.
    const std::string path_ =
        std::string("log_lock_race_test_") +
        ::testing::UnitTest::GetInstance()->current_test_info()->name() + ".log";
    std::unique_ptr<OrderedLogStore> first_;
    std::string                      err_, last_;
};

TEST_F(LogLockRace, CompactedLogStaysWithItsOwner) {
    g_before_lock = [&] { Compact(); };
    EXPECT_EQ(Open(), nullptr);
    EXPECT_NE(err_.find("in use by another process"), std::string::npos) << err_;
}

TEST_F(LogLockRace, NewFileIsReadAfterTheOwnerHasLeft) {
    g_before_lock = [&] {
        Compact();
        first_.reset();
    };
    auto second = Open();
    ASSERT_NE(second, nullptr) << err_;
    EXPECT_EQ(second->Get("n").value_or("?"), last_);
    ASSERT_TRUE(second->Apply({{Mutation::kPut, "n", "second"}}, &err_)) << err_;
    second.reset();
    auto third = Open();
    ASSERT_NE(third, nullptr) << err_;
    EXPECT_EQ(third->Get("n").value_or("?"), "second");
}

TEST_F(LogLockRace, DeletedLogIsNotUsed) {
    g_before_lock = [&] {
        first_.reset();
        std::remove(path_.c_str());
    };
    auto second = Open();
    ASSERT_NE(second, nullptr) << err_;
    ASSERT_TRUE(second->Apply({{Mutation::kPut, "n", "second"}}, &err_)) << err_;
    second.reset();
    auto third = Open();
    ASSERT_NE(third, nullptr) << err_;
    EXPECT_EQ(third->Get("n").value_or("?"), "second");
}

TEST_F(LogLockRace, LogThatIsReplacedEveryTimeIsNotOpened) {
    first_.reset();
    int tries = 0;
    std::function<void()> replace = [&] {
        const std::string other = path_ + ".new";
        std::fclose(std::fopen(other.c_str(), "w"));
        std::rename(other.c_str(), path_.c_str());
        if (++tries < 1000) g_before_lock = replace;
    };
    g_before_lock = replace;
    EXPECT_EQ(Open(), nullptr);
    EXPECT_NE(err_.find("replaced"), std::string::npos) << err_;
}

}  // namespace
