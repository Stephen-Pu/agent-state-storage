// BlobStore: named, tenant-scoped byte streams for agent state.
#include "session/blob_store.h"

#include <sys/stat.h>
#include <unistd.h>

#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <map>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

using kvcache::node::session::BlobInfo;
using kvcache::node::session::BlobResult;
using kvcache::node::session::BlobStore;
using kvcache::node::session::CommitResult;
using kvcache::node::session::Expect;
using kvcache::node::session::LogFormat;
namespace fs = std::filesystem;

namespace {

const Expect kAnyBlob{};
const Expect kNoBlob{Expect::kAbsent, {}};
Expect Version(const std::string& v) { return {Expect::kVersion, v}; }

struct Mode {
    bool      disk;
    LogFormat format;
};

class BlobStoreTest : public ::testing::TestWithParam<Mode> {
   protected:
    void SetUp() override {
        format_ = GetParam().format;
        if (GetParam().disk) {
            std::string test = ::testing::UnitTest::GetInstance()->current_test_info()->name();
            std::replace(test.begin(), test.end(), '/', '_');
            dir_ = (fs::temp_directory_path() / ("blob_store_test_" + std::to_string(::getpid()) + "_" + test)).string();
            fs::remove_all(dir_);
        }
        Reopen();
    }
    void TearDown() override {
        store_.reset();
        if (!dir_.empty()) fs::remove_all(dir_);
    }
    void Reopen() {
        store_.reset();
        store_ = BlobStore::Open(dir_, format_, &err_);
        ASSERT_NE(store_, nullptr) << err_;
    }
    CommitResult Put(const std::string& tenant, const std::string& name, const std::string& data,
                     const std::string& version = "", const Expect& expect = kAnyBlob) {
        err_.clear();
        auto w = store_->Create(tenant, name, version, expect, &err_);
        if (!w) return CommitResult::kUnknown;
        // In uneven pieces, to exercise chunk boundaries.
        for (std::size_t off = 0; off < data.size(); off += 70001) {
            const std::size_t n = std::min<std::size_t>(70001, data.size() - off);
            if (!w->Write(data.data() + off, n, &err_)) return CommitResult::kUnknown;
        }
        return w->Commit(&err_);
    }
    // The content, or why there is none.
    std::string Get(const std::string& tenant, const std::string& name, BlobInfo* info = nullptr) {
        BlobInfo    mine;
        std::string out;
        err_.clear();
        const auto r = store_->Read(
            tenant, name, info ? info : &mine,
            [&](const char* p, std::size_t n) {
                out.append(p, n);
                return true;
            },
            &err_);
        switch (r) {
            case BlobResult::kDone: return out;
            case BlobResult::kNotFound: return "(none)" + err_;
            case BlobResult::kDamaged: return "(damaged)";
            case BlobResult::kStopped: return "(stopped)";
            case BlobResult::kError: return "(error)";
        }
        return "?";
    }
    BlobResult Stat(const std::string& tenant, const std::string& name, BlobInfo* info = nullptr) {
        BlobInfo mine;
        err_.clear();
        return store_->Stat(tenant, name, info ? info : &mine, &err_);
    }
    CommitResult Delete(const std::string& tenant, const std::string& name, const Expect& expect = kAnyBlob) {
        err_.clear();
        return store_->Delete(tenant, name, expect, &existed_, &err_);
    }
    std::vector<fs::path> Files(const std::string& sub = "") const {
        std::vector<fs::path> out;
        if (dir_.empty() || !fs::exists(fs::path(dir_) / sub)) return out;
        for (const auto& e : fs::recursive_directory_iterator(fs::path(dir_) / sub)) {
            if (e.is_regular_file()) out.push_back(e.path());
        }
        return out;
    }

    LogFormat                  format_ = LogFormat::kV1;
    std::string                dir_, err_;
    bool                       existed_ = false;
    std::unique_ptr<BlobStore> store_;
};

std::string Pattern(std::size_t n) {
    std::string s(n, '\0');
    for (std::size_t i = 0; i < n; ++i) s[i] = static_cast<char>((i * 131) ^ (i >> 7));
    return s;
}
std::string ReadFile(const fs::path& p) {
    std::stringstream ss;
    ss << std::ifstream(p, std::ios::binary).rdbuf();
    return ss.str();
}
void WriteFile(const fs::path& p, const std::string& s) {
    std::ofstream(p, std::ios::binary | std::ios::trunc) << s;
}

TEST_P(BlobStoreTest, RoundTripLargeBlob) {
    const std::string data = Pattern(5u << 20);
    ASSERT_EQ(Put("t1", "ws/snap-1.tar", data), CommitResult::kDone) << err_;
    BlobInfo info;
    EXPECT_TRUE(Get("t1", "ws/snap-1.tar", &info) == data);
    EXPECT_EQ(info.size, data.size());
    BlobInfo again;
    ASSERT_EQ(Stat("t1", "ws/snap-1.tar", &again), BlobResult::kDone) << err_;
    EXPECT_EQ(again.size, data.size());
    EXPECT_EQ(again.version, info.version);
    EXPECT_EQ(again.checked, format_ == LogFormat::kV2);
}

TEST_P(BlobStoreTest, UncommittedWriterLeavesNoBlob) {
    {
        auto w = store_->Create("t1", "half", "", kAnyBlob, &err_);
        ASSERT_NE(w, nullptr) << err_;
        ASSERT_TRUE(w->Write("abc", 3, &err_));
    }  // destroyed without Commit
    EXPECT_EQ(Get("t1", "half"), "(none)");
    EXPECT_EQ(Stat("t1", "half"), BlobResult::kNotFound);
    EXPECT_TRUE(Files().empty());
}

TEST_P(BlobStoreTest, OverwriteReplacesAtomically) {
    ASSERT_EQ(Put("t1", "n", "old-content"), CommitResult::kDone);
    auto w = store_->Create("t1", "n", "", kAnyBlob, &err_);
    ASSERT_NE(w, nullptr) << err_;
    ASSERT_TRUE(w->Write("new", 3, &err_));
    // Before Commit, readers still see the old blob.
    EXPECT_EQ(Get("t1", "n"), "old-content");
    ASSERT_EQ(w->Commit(&err_), CommitResult::kDone) << err_;
    EXPECT_EQ(Get("t1", "n"), "new");
}

TEST_P(BlobStoreTest, TenantsDoNotShareNames) {
    ASSERT_EQ(Put("alice", "same", "A"), CommitResult::kDone);
    ASSERT_EQ(Put("bob", "same", "B"), CommitResult::kDone);
    EXPECT_EQ(Get("alice", "same"), "A");
    EXPECT_EQ(Get("bob", "same"), "B");
    // A tenant/name split must not collide with a different split.
    ASSERT_EQ(Put("a", std::string("lice\0same", 9), "X"), CommitResult::kDone);
    EXPECT_EQ(Get("alice", "same"), "A");
}

TEST_P(BlobStoreTest, SurvivesReopen) {
    if (!GetParam().disk) GTEST_SKIP() << "in-memory store is not durable";
    ASSERT_EQ(Put("t1", "keep", "durable"), CommitResult::kDone);
    BlobInfo before, after;
    ASSERT_EQ(Stat("t1", "keep", &before), BlobResult::kDone);
    Reopen();
    EXPECT_EQ(Get("t1", "keep", &after), "durable");
    EXPECT_EQ(after.version, before.version);
}

TEST_P(BlobStoreTest, DeleteThenMissing) {
    ASSERT_EQ(Put("t1", "gone", "x"), CommitResult::kDone);
    EXPECT_EQ(Delete("t1", "gone"), CommitResult::kDone);
    EXPECT_TRUE(existed_);
    EXPECT_EQ(Delete("t1", "gone"), CommitResult::kDone);
    EXPECT_FALSE(existed_);
    EXPECT_EQ(Get("t1", "gone"), "(none)");  // and no error
    EXPECT_TRUE(Files().empty());
}

TEST_P(BlobStoreTest, AnEmptyBlobIsNotDamage) {
    ASSERT_EQ(Put("t1", "empty", ""), CommitResult::kDone);
    BlobInfo info;
    info.size = 99;
    EXPECT_EQ(Get("t1", "empty"), "");
    EXPECT_EQ(Stat("t1", "empty", &info), BlobResult::kDone);
    EXPECT_EQ(info.size, 0u);
}

TEST_P(BlobStoreTest, ACancelledReadIsNotDamage) {
    ASSERT_EQ(Put("t1", "n", Pattern(3u << 20)), CommitResult::kDone);
    int        calls = 0;
    BlobInfo   info;
    const auto r = store_->Read("t1", "n", &info, [&](const char*, std::size_t) { return ++calls < 2; }, &err_);
    EXPECT_EQ(r, BlobResult::kStopped);
    EXPECT_EQ(calls, 2);
}

// The reader needs them before the content, for the first message of the answer.
TEST_P(BlobStoreTest, SizeAndVersionComeBeforeTheContent) {
    ASSERT_EQ(Put("t1", "n", "abc", format_ == LogFormat::kV2 ? "v-1" : ""), CommitResult::kDone);
    BlobInfo info;
    int      calls = 0;
    store_->Read("t1", "n", &info, [&](const char*, std::size_t) {
        EXPECT_EQ(info.size, 3u);
        EXPECT_EQ(info.version, format_ == LogFormat::kV2 ? "v-1" : "");
        return ++calls > 0;
    }, &err_);
    EXPECT_EQ(calls, 1);
}

TEST_P(BlobStoreTest, TooMuchIsRefused) {
    if (GetParam().disk) GTEST_SKIP() << "would write 4 GiB";
    auto              w = store_->Create("t", "n", "", kAnyBlob, &err_);
    const std::string chunk(1, 'x');
    ASSERT_NE(w, nullptr);
    // Only the length counts, so the bytes behind the first one are never read.
    EXPECT_FALSE(w->Write(chunk.data(), BlobStore::kMaxBlobBytes + 1, &err_));
    EXPECT_NE(err_.find("4 GiB"), std::string::npos) << err_;
    EXPECT_FALSE(w->Write(chunk.data(), 1, &err_)) << "the writer is done for";
    EXPECT_EQ(w->Commit(&err_), CommitResult::kUnknown);
    EXPECT_EQ(Get("t", "n"), "(none)");
}

TEST_P(BlobStoreTest, OnlyIfThereIsNone) {
    EXPECT_EQ(Put("t", "n", "A", "", kNoBlob), CommitResult::kDone);
    EXPECT_EQ(Put("t", "n", "B", "", kNoBlob), CommitResult::kConflict);
    EXPECT_EQ(Get("t", "n"), "A");
    EXPECT_EQ(Delete("t", "n"), CommitResult::kDone);
    EXPECT_EQ(Put("t", "n", "B", "", kNoBlob), CommitResult::kDone);
    EXPECT_EQ(Get("t", "n"), "B");
    EXPECT_LE(Files().size(), 1u);
}

INSTANTIATE_TEST_SUITE_P(Modes, BlobStoreTest,
                         ::testing::Values(Mode{false, LogFormat::kV1}, Mode{true, LogFormat::kV1},
                                           Mode{false, LogFormat::kV2}, Mode{true, LogFormat::kV2}),
                         [](const auto& i) {
                             return std::string(i.param.disk ? "Disk" : "Memory") +
                                    (i.param.format == LogFormat::kV2 ? "V2" : "V1");
                         });

// --- versions, in memory and on disk

class BlobVersions : public BlobStoreTest {};
INSTANTIATE_TEST_SUITE_P(Modes, BlobVersions,
                         ::testing::Values(Mode{false, LogFormat::kV2}, Mode{true, LogFormat::kV2}),
                         [](const auto& i) { return std::string(i.param.disk ? "Disk" : "Memory"); });

TEST_P(BlobVersions, EveryBlobHasOne) {
    BlobInfo a, b, c;
    ASSERT_EQ(Put("t", "n", "A"), CommitResult::kDone);
    ASSERT_EQ(Stat("t", "n", &a), BlobResult::kDone);
    EXPECT_EQ(a.version.size(), 32u) << a.version;
    ASSERT_EQ(Put("t", "n", "A"), CommitResult::kDone);
    ASSERT_EQ(Stat("t", "n", &b), BlobResult::kDone);
    EXPECT_NE(a.version, b.version) << "also with the same content";
    ASSERT_EQ(Put("t", "n", "A", "mine"), CommitResult::kDone);
    ASSERT_EQ(Stat("t", "n", &c), BlobResult::kDone);
    EXPECT_EQ(c.version, "mine");
}

// A read the version, B replaced the blob, A deletes what it read.
TEST_P(BlobVersions, OnlyTheExpectedVersionIsDeleted) {
    ASSERT_EQ(Put("t", "n", "A", "v1"), CommitResult::kDone);
    ASSERT_EQ(Put("t", "n", "B", "v2", Version("v1")), CommitResult::kDone);
    EXPECT_EQ(Delete("t", "n", Version("v1")), CommitResult::kConflict);
    EXPECT_EQ(Get("t", "n"), "B");
    EXPECT_EQ(Delete("t", "n", Version("")), CommitResult::kConflict);
    EXPECT_EQ(Get("t", "n"), "B");
    EXPECT_EQ(Delete("t", "n", Version("v2")), CommitResult::kDone);
    EXPECT_TRUE(existed_);
    // Its reply was lost: asked again, there is nothing left to do.
    EXPECT_EQ(Delete("t", "n", Version("v2")), CommitResult::kDone);
    EXPECT_FALSE(existed_);
}

TEST_P(BlobVersions, OnlyTheExpectedVersionIsReplaced) {
    EXPECT_EQ(Put("t", "n", "A", "v1", Version("v0")), CommitResult::kConflict) << "there is none";
    EXPECT_EQ(Get("t", "n"), "(none)");
    ASSERT_EQ(Put("t", "n", "A", "v1"), CommitResult::kDone);
    EXPECT_EQ(Put("t", "n", "B", "v2", Version("v0")), CommitResult::kConflict);
    EXPECT_EQ(Get("t", "n"), "A");
    EXPECT_EQ(Put("t", "n", "B", "v2", Version("v1")), CommitResult::kDone);
    EXPECT_EQ(Get("t", "n"), "B");
}

// The reply of an upload was lost, and the client sends it again.
TEST_P(BlobVersions, TheSameVersionTwiceIsOneWrite) {
    ASSERT_EQ(Put("t", "n", "A", "v1", kNoBlob), CommitResult::kDone);
    EXPECT_EQ(Put("t", "n", "A", "v1", kNoBlob), CommitResult::kDone);
    ASSERT_EQ(Put("t", "n", "B", "v2", Version("v1")), CommitResult::kDone);
    EXPECT_EQ(Put("t", "n", "B", "v2", Version("v1")), CommitResult::kDone);
    EXPECT_EQ(Get("t", "n"), "B");
    // But not once somebody else has replaced it.
    ASSERT_EQ(Put("t", "n", "C", "v3", Version("v2")), CommitResult::kDone);
    EXPECT_EQ(Put("t", "n", "B", "v2", Version("v1")), CommitResult::kConflict);
    EXPECT_EQ(Get("t", "n"), "C");
}

// A version names one content.
TEST_P(BlobVersions, TheSameVersionWithOtherContentIsRefused) {
    ASSERT_EQ(Put("t", "n", "A", "v1"), CommitResult::kDone);
    EXPECT_EQ(Put("t", "n", "X", "v1"), CommitResult::kConflict);
    EXPECT_EQ(Put("t", "n", "AA", "v1"), CommitResult::kConflict);
    EXPECT_NE(err_.find("v1"), std::string::npos) << err_;
    EXPECT_EQ(Get("t", "n"), "A");
}

// The check and the change are one step.
TEST_P(BlobVersions, OfManyAtOnceOneWins) {
    for (int round = 0; round < 20; ++round) {
        const std::string        before = "r" + std::to_string(round);
        const int                deletes = round > 0 ? 7 : -1;  // at first there is nothing to delete
        std::atomic<int>         won{0}, lost{0}, winner{-1};
        std::vector<std::thread> threads;
        for (int t = 0; t < 8; ++t) {
            threads.emplace_back([&, t] {
                std::string err;
                const auto  expect = round == 0 ? kNoBlob : Version(before);
                CommitResult r;
                if (t == deletes) {
                    bool existed = false;
                    r = store_->Delete("t", "n", expect, &existed, &err);
                    if (r == CommitResult::kDone && !existed) r = CommitResult::kConflict;
                } else {
                    auto w = store_->Create("t", "n", before + "-" + std::to_string(t), expect, &err);
                    ASSERT_TRUE(w && w->Write("x", 1, &err)) << err;
                    r = w->Commit(&err);
                }
                ASSERT_NE(r, CommitResult::kUnknown) << err;
                if (r == CommitResult::kDone) {
                    ++won;
                    winner = t;
                } else {
                    ++lost;
                }
            });
        }
        for (auto& t : threads) t.join();
        ASSERT_EQ(won, 1) << round;
        ASSERT_EQ(lost, 7);
        BlobInfo info;
        if (winner == deletes) {
            ASSERT_EQ(Stat("t", "n", &info), BlobResult::kNotFound);
        } else {
            ASSERT_EQ(Stat("t", "n", &info), BlobResult::kDone);
            ASSERT_EQ(info.version, before + "-" + std::to_string(winner));
        }
        ASSERT_EQ(Put("t", "n", "next", "r" + std::to_string(round + 1)), CommitResult::kDone);
    }
}

TEST_P(BlobVersions, ForEachListsOneTenantOnly) {
    ASSERT_EQ(Put("alice", "one", "1", "v1"), CommitResult::kDone);
    ASSERT_EQ(Put("alice", std::string("ws\0x", 4), "22", "v2"), CommitResult::kDone);
    ASSERT_EQ(Put("alic", "eone", "no"), CommitResult::kDone);
    ASSERT_EQ(Put("bob", "one", "no"), CommitResult::kDone);
    std::map<std::string, std::string> seen;
    EXPECT_TRUE(store_->ForEach("alice", [&](const std::string& name, const BlobInfo& i) {
        seen[name] = i.version + "/" + std::to_string(i.size);
        // A caller deletes what it finds.
        EXPECT_EQ(Delete("alice", name, Version(i.version)), CommitResult::kDone);
    }, &err_)) << err_;
    const std::map<std::string, std::string> want = {{"one", "v1/1"}, {std::string("ws\0x", 4), "v2/2"}};
    EXPECT_EQ(seen, want);
    EXPECT_EQ(Get("alice", "one"), "(none)");
    EXPECT_EQ(Get("bob", "one"), "no");
}

TEST_P(BlobVersions, ATooLongNameIsRefused) {
    const std::string name(BlobStore::kMaxNameBytes, 'n');
    EXPECT_EQ(Put("t", name, "x"), CommitResult::kUnknown);
    EXPECT_NE(err_.find("too long"), std::string::npos) << err_;
    EXPECT_EQ(Put("t", name.substr(1000), "x"), CommitResult::kDone) << err_;
    EXPECT_EQ(Get("t", name.substr(1000)), "x");
}

// --- damage on disk

class BlobFiles : public BlobStoreTest {
   protected:
    fs::path TheFile(const std::string& sub = "blobs2") const {
        const auto files = Files(sub);
        EXPECT_EQ(files.size(), 1u);
        return files.empty() ? fs::path() : files[0];
    }
    // As a node with the old format writes it.
    void PutOld(const std::string& tenant, const std::string& name, const std::string& data) {
        store_.reset();
        format_ = LogFormat::kV1;
        Reopen();
        ASSERT_EQ(Put(tenant, name, data), CommitResult::kDone) << err_;
        format_ = LogFormat::kV2;
        Reopen();
    }
};
INSTANTIATE_TEST_SUITE_P(Disk, BlobFiles, ::testing::Values(Mode{true, LogFormat::kV2}),
                         [](const auto&) { return std::string("V2"); });

TEST_P(BlobFiles, EveryDamageIsFound) {
    ASSERT_EQ(Put("t", "n", "the content", "v1"), CommitResult::kDone);
    const fs::path    file = TheFile();
    const std::string good = ReadFile(file);
    const auto        expect_damage = [&](const std::string& bytes, const std::string& what, bool in_body) {
        WriteFile(file, bytes);
        EXPECT_EQ(Get("t", "n"), "(damaged)") << what;
        EXPECT_NE(err_.find(file.string()), std::string::npos) << err_;
        // Only reading it shows a change within the body.
        EXPECT_EQ(Stat("t", "n"), in_body ? BlobResult::kDone : BlobResult::kDamaged) << what;
    };
    for (std::size_t i = 0; i < good.size(); ++i) {
        for (const int mask : {0x01, 0x80}) {
            std::string bad = good;
            bad[i]          = static_cast<char>(bad[i] ^ mask);
            expect_damage(bad, "byte " + std::to_string(i), i < 11);
        }
    }
    for (std::size_t n = 0; n < good.size(); ++n) expect_damage(good.substr(0, n), "cut to " + std::to_string(n), false);
    expect_damage(good.substr(1), "first byte missing", false);
    expect_damage(good + '\0', "one byte more", false);
    expect_damage("x" + good, "one byte more in front", false);
    expect_damage(std::string(good.size(), '\0'), "all zeros", false);
    WriteFile(file, good);
    EXPECT_EQ(Get("t", "n"), "the content");
}

TEST_P(BlobFiles, DamageInALargeBlobIsFound) {
    const std::string data = Pattern((3u << 20) + 5);
    ASSERT_EQ(Put("t", "n", data), CommitResult::kDone);
    const fs::path    file = TheFile();
    const std::string good = ReadFile(file);
    for (const std::size_t at : {std::size_t{0}, std::size_t{1} << 20, data.size() / 2, data.size() - 1}) {
        std::string bad = good;
        bad[at]         = static_cast<char>(bad[at] ^ 4);
        WriteFile(file, bad);
        EXPECT_EQ(Get("t", "n"), "(damaged)") << at;
    }
    // A block of zeros, as after a power loss.
    std::string bad = good;
    bad.replace(1u << 20, 4096, 4096, '\0');
    WriteFile(file, bad);
    EXPECT_EQ(Get("t", "n"), "(damaged)");
}

// The content is right, but it is not the one that was asked for.
TEST_P(BlobFiles, TheFileOfAnotherBlobIsDamage) {
    ASSERT_EQ(Put("alice", "n", "A"), CommitResult::kDone);
    const fs::path alice = TheFile();
    ASSERT_EQ(Delete("alice", "n"), CommitResult::kDone);
    ASSERT_EQ(Put("alice", "m", "M"), CommitResult::kDone);
    fs::copy_file(TheFile(), alice);
    EXPECT_EQ(Get("alice", "n"), "(damaged)");
    EXPECT_EQ(Get("alice", "m"), "M");
    EXPECT_FALSE(store_->ForEach("alice", [&](const std::string& name, const BlobInfo&) { EXPECT_EQ(name, "m"); }, &err_));
    EXPECT_NE(err_.find(alice.string()), std::string::npos) << err_;
}

TEST_P(BlobFiles, ADamagedBlobCanBeReplacedOrDeleted) {
    ASSERT_EQ(Put("t", "n", "A", "v1"), CommitResult::kDone);
    const fs::path file = TheFile();
    WriteFile(file, "garbage");
    // Nobody knows its version.
    EXPECT_EQ(Put("t", "n", "B", "v2", Version("v1")), CommitResult::kConflict);
    EXPECT_EQ(Put("t", "n", "B", "v2", kNoBlob), CommitResult::kConflict);
    EXPECT_EQ(Delete("t", "n", Version("v1")), CommitResult::kConflict);
    EXPECT_EQ(Get("t", "n"), "(damaged)");
    EXPECT_EQ(Put("t", "n", "B", "v2"), CommitResult::kDone) << err_;
    EXPECT_EQ(Get("t", "n"), "B");
    WriteFile(file, "garbage");
    EXPECT_EQ(Delete("t", "n"), CommitResult::kDone);
    EXPECT_TRUE(existed_);
    EXPECT_EQ(Get("t", "n"), "(none)");
    // The same upload again repairs the body.
    ASSERT_EQ(Put("t", "n", "A", "v1"), CommitResult::kDone);
    std::string bad = ReadFile(file);
    bad[0]          = 'X';
    WriteFile(file, bad);
    EXPECT_EQ(Put("t", "n", "A", "v1", kNoBlob), CommitResult::kDone);
    EXPECT_EQ(Get("t", "n"), "A");
}

// To erase the data of a tenant, one has to know of files that nobody can assign.
TEST_P(BlobFiles, ForEachNamesWhatItCannotRead) {
    ASSERT_EQ(Put("t", "a", "A"), CommitResult::kDone);
    const fs::path file = TheFile();
    ASSERT_EQ(Put("t", "b", "B"), CommitResult::kDone);
    WriteFile(file, "garbage");
    WriteFile(fs::path(dir_) / "blobs2" / ".DS_Store", "not ours");
    std::vector<std::string> seen;
    EXPECT_FALSE(store_->ForEach("t", [&](const std::string& n, const BlobInfo&) { seen.push_back(n); }, &err_));
    EXPECT_NE(err_.find(file.string()), std::string::npos) << err_;
    EXPECT_EQ(err_.rfind("1 cannot", 0), 0u) << err_;
    EXPECT_EQ(seen, std::vector<std::string>{"b"});
}

// --- blobs of the old format

TEST_P(BlobFiles, OldBlobsStayReadable) {
    PutOld("t", "n", "old");
    BlobInfo info;
    EXPECT_EQ(Get("t", "n", &info), "old");
    EXPECT_FALSE(info.checked);
    EXPECT_EQ(info.version, "");
    EXPECT_EQ(Stat("t", "n", &info), BlobResult::kDone);
    EXPECT_EQ(info.size, 3u);
    EXPECT_FALSE(info.checked);
    EXPECT_EQ(Put("t", "n", "new", "v1", kNoBlob), CommitResult::kConflict);
    EXPECT_EQ(Put("t", "n", "new", "v1", Version("v0")), CommitResult::kConflict);
    EXPECT_EQ(Delete("t", "n", Version("v0")), CommitResult::kConflict);
    EXPECT_EQ(Delete("t", "n", Version("")), CommitResult::kConflict) << "it has no version, and nobody can expect that";
    EXPECT_EQ(Get("t", "n"), "old");
}

TEST_P(BlobFiles, AnOverwriteRemovesTheOldFile) {
    PutOld("t", "n", "old");
    ASSERT_EQ(Put("t", "n", "new"), CommitResult::kDone);
    EXPECT_EQ(Get("t", "n"), "new");
    EXPECT_TRUE(Files("blobs").empty());
    EXPECT_EQ(Files("blobs2").size(), 1u);
}

TEST_P(BlobFiles, DeleteRemovesTheOldFileToo) {
    PutOld("t", "n", "old");
    ASSERT_EQ(Delete("t", "n"), CommitResult::kDone);
    EXPECT_TRUE(existed_);
    EXPECT_EQ(Get("t", "n"), "(none)");
    // After a crash between the two steps of an overwrite there are both.
    PutOld("t", "n", "old");
    const fs::path    old   = TheFile("blobs");
    const std::string bytes = ReadFile(old);
    ASSERT_EQ(Put("t", "n", "new"), CommitResult::kDone);
    WriteFile(old, bytes);
    EXPECT_EQ(Get("t", "n"), "new");
    ASSERT_EQ(Delete("t", "n"), CommitResult::kDone);
    EXPECT_TRUE(existed_);
    EXPECT_TRUE(Files().empty());
    EXPECT_EQ(Get("t", "n"), "(none)");
}

TEST_P(BlobFiles, ADamagedNewFileDoesNotFallBack) {
    PutOld("t", "n", "old");
    const fs::path    old   = TheFile("blobs");
    const std::string bytes = ReadFile(old);
    ASSERT_EQ(Put("t", "n", "new"), CommitResult::kDone);
    WriteFile(old, bytes);
    WriteFile(TheFile("blobs2"), "garbage");
    EXPECT_EQ(Get("t", "n"), "(damaged)");
    EXPECT_EQ(Stat("t", "n"), BlobResult::kDamaged);
}

// If the old file stayed behind, it would be all that is left: the deleted content.
TEST_P(BlobFiles, AFailedDeleteOfTheOldFileKeepsTheNewOne) {
    if (::geteuid() == 0) GTEST_SKIP() << "permissions do not stop root";
    PutOld("t", "n", "old");
    const fs::path    old   = TheFile("blobs");
    const std::string bytes = ReadFile(old);
    ASSERT_EQ(Put("t", "n", "new"), CommitResult::kDone);
    WriteFile(old, bytes);
    ASSERT_EQ(::chmod((dir_ + "/blobs").c_str(), 0500), 0);
    EXPECT_EQ(Delete("t", "n"), CommitResult::kUnknown);
    EXPECT_NE(err_, "");
    EXPECT_EQ(Get("t", "n"), "new");
    // The blob itself is stored, so an overwrite is not an error.
    EXPECT_EQ(Put("t", "n", "newer"), CommitResult::kDone) << err_;
    EXPECT_EQ(Get("t", "n"), "newer");
    ASSERT_EQ(::chmod((dir_ + "/blobs").c_str(), 0700), 0);
    EXPECT_EQ(Delete("t", "n"), CommitResult::kDone);
    EXPECT_TRUE(Files().empty());
}

// It may be written to, but not be opened to sync it.
TEST_P(BlobFiles, ADirectoryThatCannotBeSyncedKeepsItsBlobs) {
    if (::geteuid() == 0) GTEST_SKIP() << "permissions do not stop root";
    PutOld("t", "n", "old");
    for (const char* d : {"/blobs", "/blobs2"}) {
        ASSERT_EQ(::chmod((dir_ + d).c_str(), 0300), 0);
        EXPECT_EQ(Delete("t", "n"), CommitResult::kUnknown);
        EXPECT_NE(err_, "");
        ASSERT_EQ(::chmod((dir_ + d).c_str(), 0700), 0);
        EXPECT_EQ(Get("t", "n"), "old");
    }
}

TEST_P(BlobFiles, WhatACrashLeftIsRemoved) {
    PutOld("t", "n", "old");
    WriteFile(fs::path(dir_) / "blobs" / ".tmp-1-2", "x");
    WriteFile(fs::path(dir_) / "blobs2" / ".tmp-3-4", "x");
    Reopen();
    EXPECT_EQ(Files().size(), 1u);
    EXPECT_EQ(Get("t", "n"), "old");
}

TEST_P(BlobFiles, TheOldFormatCannotListItsBlobs) {
    store_.reset();
    format_ = LogFormat::kV1;
    Reopen();
    ASSERT_EQ(Put("t", "n", "x"), CommitResult::kDone);
    EXPECT_FALSE(store_->ForEach("t", [](const std::string&, const BlobInfo&) { ADD_FAILURE(); }, &err_));
    EXPECT_NE(err_, "");
}

}  // namespace
