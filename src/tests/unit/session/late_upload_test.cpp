// Uploads that arrive late, or twice, next to deletes: what was deleted does not come back.
#include <sys/stat.h>
#include <unistd.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "session/blob_store.h"
#include "session/deleted_names.h"
#include "session/ordered_log_store.h"
#include "session/session_keys.h"

namespace {

namespace fs = std::filesystem;
using namespace kvcache::node::session;
using std::chrono::hours;

constexpr auto kDone     = CommitResult::kDone;
constexpr auto kConflict = CommitResult::kConflict;
constexpr auto kUnknown  = CommitResult::kUnknown;

const std::string kT = "acme", kName = "K";

// Lets somebody else come in between, or fails.
class Meddling final : public StateStore {
   public:
    explicit Meddling(StateStore* under) : under_(under) {}

    std::function<void()>         before_commit;  // once
    mutable std::function<void()> after_get;      // once
    bool                          fail = false;
    std::vector<std::vector<Mutation>> commits;

    CommitResult Commit(const std::vector<Check>& checks, const std::vector<Mutation>& batch, std::string* err) override {
        if (auto f = std::exchange(before_commit, nullptr)) f();
        if (fail) return *err = "the disk is gone", kUnknown;
        commits.push_back(batch);
        return under_->Commit(checks, batch, err);
    }
    std::optional<std::string> Get(const std::string& key) const override {
        auto value = under_->Get(key);
        if (auto f = std::exchange(after_get, nullptr)) f();
        return value;
    }
    std::vector<KV> Scan(const ScanOptions& o, bool* more) const override { return under_->Scan(o, more); }
    std::size_t     DeletePrefix(const std::string& p, std::string* err) override { return under_->DeletePrefix(p, err); }

   private:
    StateStore* under_;
};

enum class Between { kNothing, kRestart, kForget };

class LateUpload : public ::testing::TestWithParam<Between> {
   protected:
    void SetUp() override {
        std::string name = ::testing::UnitTest::GetInstance()->current_test_info()->name();
        std::replace(name.begin(), name.end(), '/', '_');
        dir_ = fs::temp_directory_path() / ("late_upload_test_" + std::to_string(::getpid()) + "_" + name);
        fs::remove_all(dir_);
        fs::create_directories(dir_);
        Start();
    }
    void TearDown() override {
        Stop();
        fs::permissions(dir_ / "blobs2", fs::perms::owner_all);
        fs::remove_all(dir_);
    }
    void Stop() {
        blobs.reset();
        deleted.reset();
        meddling.reset();
        log_.reset();
    }
    void Start() {
        Stop();
        std::string err;
        log_ = OrderedLogStore::Open((dir_ / "state.log").string(), LogFormat::kV2, &err);
        ASSERT_TRUE(log_) << err;
        meddling = std::make_unique<Meddling>(log_.get());
        deleted  = std::make_unique<DeletedNames>(meddling.get(), [this] { return now; });
        blobs    = BlobStore::Open(dir_.string(), LogFormat::kV2, &err, deleted.get());
        ASSERT_TRUE(blobs) << err;
    }
    // What the parameter says happens between two requests.
    void Pause() {
        std::string err;
        if (GetParam() == Between::kRestart) {
            ASSERT_TRUE(log_->CompactNow(&err)) << err;
            Start();
        } else if (GetParam() == Between::kForget) {
            now += 25 * 3600 * 1000;
            deleted->Forget(hours(24), &err);
            ASSERT_EQ(err, "");
            bool more = false;
            ASSERT_TRUE(log_->Scan({.prefix = EncodeKey(kT, 'T', "")}, &more).empty());
        }
    }

    CommitResult Upload(const std::string& text, const Expect& e, const std::string& name = kName,
                        const std::string& tenant = kT, std::string* err = nullptr) {
        std::string mine;
        if (!err) err = &mine;
        auto w = blobs->Create(tenant, name, "version of " + text, e, err);
        if (!w || !w->Write(text.data(), text.size(), err)) return ADD_FAILURE() << *err, kUnknown;
        return w->Commit(err);
    }
    CommitResult Delete(const std::string& name = kName, const std::string& tenant = kT, std::string* err = nullptr,
                        const Expect& e = {}) {
        std::string mine;
        return blobs->Delete(tenant, name, e, &existed, err ? err : &mine);
    }
    uint64_t Count(const std::string& tenant = kT) {
        std::string err;
        const auto  n = deleted->Count(tenant, &err);
        EXPECT_TRUE(n) << err;
        return n.value_or(0);
    }
    Expect Since(uint64_t count) { return {Expect::kAbsentSince, "", count}; }
    Expect SinceNow() { return Since(Count()); }
    // "" = there is none.
    std::string Text(const std::string& name = kName, const std::string& tenant = kT) {
        std::string text, err;
        BlobInfo    info;
        const auto  r = blobs->Read(tenant, name, &info, [&](const char* p, std::size_t n) { return text.append(p, n), true; }, &err);
        EXPECT_TRUE(r == BlobResult::kDone || r == BlobResult::kNotFound) << err;
        return text;
    }

    fs::path                         dir_;
    std::unique_ptr<OrderedLogStore> log_;
    std::unique_ptr<Meddling>        meddling;
    std::unique_ptr<DeletedNames>    deleted;
    std::unique_ptr<BlobStore>       blobs;
    int64_t                          now     = 1'800'000'000'000;
    bool                             existed = false;
};

INSTANTIATE_TEST_SUITE_P(, LateUpload, ::testing::Values(Between::kNothing, Between::kRestart, Between::kForget),
                         [](const auto& p) {
                             return p.param == Between::kNothing ? "GoesOn" : p.param == Between::kRestart ? "Restarted" : "Forgotten";
                         });
using DeletedNamesTest = LateUpload;
INSTANTIATE_TEST_SUITE_P(, DeletedNamesTest, ::testing::Values(Between::kNothing), [](const auto&) { return "Once"; });

// The case that a colleague found: the name was taken when the first copy came.
TEST_P(LateUpload, ALateUploadDoesNotTakeTheName) {
    const Expect b = SinceNow();
    ASSERT_EQ(Upload("A", SinceNow()), kDone);
    Pause();
    EXPECT_EQ(Upload("B", b), kConflict);
    Pause();
    ASSERT_EQ(Delete(), kDone);
    Pause();
    EXPECT_EQ(Upload("B", b), kConflict);
    EXPECT_EQ(Text(), "");
    Pause();
    ASSERT_EQ(Upload("C", SinceNow()), kDone);
    Pause();
    EXPECT_EQ(Upload("B", b), kConflict);
    EXPECT_EQ(Text(), "C");
}

TEST_P(LateUpload, ADeletedBlobDoesNotComeBack) {
    const Expect b = SinceNow();
    ASSERT_EQ(Upload("B", b), kDone);
    Pause();
    ASSERT_EQ(Upload("B", b), kDone);  // the same upload, whose answer was lost
    Pause();
    ASSERT_EQ(Delete(), kDone);
    Pause();
    EXPECT_EQ(Upload("B", b), kConflict);
    EXPECT_EQ(Text(), "");
}

// Two copies of B, A and C, two deletes, and the question of C: all orders, step by step. Each
// order has a tenant of its own.
TEST_P(LateUpload, UploadsInEveryOrderMatchAModel) {
    enum Step { kB1, kB2, kA, kDelete1, kDelete2, kAskC, kC };
    struct Run {
        std::vector<int>      order;
        std::string           tenant, text;  // "" = there is no blob
        uint64_t              count = 1, c = 0;
        std::set<std::string> gone;
    };
    std::vector<Run> runs;
    std::vector<int> order = {kB1, kB2, kA, kDelete1, kDelete2, kAskC, kC};
    const auto at = [&](int step) { return std::find(order.begin(), order.end(), step) - order.begin(); };
    do {
        if (at(kB1) < at(kB2) && at(kDelete1) < at(kDelete2) && at(kAskC) < at(kC)) {
            runs.push_back({order, "tenant " + std::to_string(runs.size()), "", 1, 0, {}});
        }
    } while (std::next_permutation(order.begin(), order.end()));
    ASSERT_EQ(runs.size(), 630u);

    for (std::size_t i = 0; i < order.size(); ++i) {
        for (auto& r : runs) {
            const auto upload = [&](const std::string& text, uint64_t said) {
                const bool may = r.text == text || (r.text.empty() && said == r.count);
                ASSERT_EQ(Upload(text, Since(said), kName, r.tenant), may ? kDone : kConflict);
                if (may) {
                    r.text = text;
                } else {
                    r.gone.insert(text);  // who was refused goes another way
                }
            };
            switch (r.order[i]) {
                case kB1:
                case kB2: upload("B", 1); break;
                case kA: upload("A", 1); break;
                case kC: upload("C", r.c); break;
                case kAskC: r.c = Count(r.tenant); break;
                default:
                    ASSERT_EQ(Delete(kName, r.tenant), kDone);
                    ASSERT_EQ(existed, !r.text.empty());
                    if (existed) ++r.count, r.gone.insert(r.text);
                    r.text = "";
            }
            ASSERT_EQ(Text(kName, r.tenant), r.text);
            ASSERT_EQ(r.gone.count(r.text), 0u);
            ASSERT_EQ(Count(r.tenant), r.count);
        }
        Pause();
    }
}

TEST_P(DeletedNamesTest, AbsenceBelowTheFloorIsRefused) {
    const Expect before = SinceNow();
    ASSERT_EQ(Upload("A", before, "another name"), kDone);
    ASSERT_EQ(Delete("another name"), kDone);
    EXPECT_EQ(Upload("X", before), kDone);  // that was not this name
    ASSERT_EQ(Delete(), kDone);

    std::string err;
    now += 24 * 3600 * 1000;
    EXPECT_EQ(deleted->Forget(hours(24), &err), 0u);
    EXPECT_EQ(Upload("Y", before, "a third name"), kDone);
    now += 1;
    EXPECT_EQ(deleted->Forget(hours(24), &err), 2u);
    EXPECT_EQ(err, "");
    EXPECT_EQ(Count(), 3u);
    EXPECT_EQ(Upload("Z", before, "a fourth name"), kConflict);  // nobody knows any more
    EXPECT_EQ(Upload("Z", Since(2), "a fourth name"), kConflict);
    EXPECT_EQ(Upload("Z", SinceNow(), "a fourth name"), kDone);
    EXPECT_EQ(Upload("B", before, kName, "another tenant"), kDone);
}

TEST_P(DeletedNamesTest, ANumberThatNobodyWasToldIsRefused) {
    EXPECT_EQ(Upload("A", Since(2)), kConflict);
    EXPECT_EQ(Upload("A", Since(~uint64_t{0})), kConflict);
    EXPECT_EQ(Upload("A", Since(1)), kDone);
}

TEST_P(DeletedNamesTest, OnlyADeleteOfSomethingCounts) {
    ASSERT_EQ(Delete(), kDone);
    EXPECT_FALSE(existed);
    ASSERT_EQ(Upload("A", SinceNow()), kDone);
    ASSERT_EQ(Upload("B", {}), kDone);
    EXPECT_EQ(Delete(kName, kT, nullptr, {Expect::kVersion, "version of A"}), kConflict);
    EXPECT_EQ(Count(), 1u);
    ASSERT_EQ(Delete(kName, kT, nullptr, {Expect::kVersion, "version of B"}), kDone);
    EXPECT_TRUE(existed);
    EXPECT_EQ(Count(), 2u);
    EXPECT_EQ(Count("another tenant"), 1u);
}

TEST_P(DeletedNamesTest, ADamagedBlobCountsWhenItIsDeleted) {
    const Expect before = SinceNow();
    ASSERT_EQ(Upload("A", before), kDone);
    for (const auto& f : fs::directory_iterator(dir_ / "blobs2")) std::ofstream(f.path()) << "not a blob";
    EXPECT_EQ(Upload("B", before), kConflict);  // there is one, whatever it is
    ASSERT_EQ(Delete(), kDone);
    EXPECT_EQ(Count(), 2u);
    EXPECT_EQ(Upload("A", before), kConflict);
}

TEST_P(DeletedNamesTest, ACrashBetweenRecordAndUnlinkCanBeRepeated) {
    const Expect before = SinceNow();
    ASSERT_EQ(Upload("A", before), kDone);
    if (::geteuid() == 0) GTEST_SKIP() << "root may delete everything";
    fs::permissions(dir_ / "blobs2", fs::perms::owner_read | fs::perms::owner_exec);
    std::string err;
    EXPECT_EQ(Delete(kName, kT, &err), kUnknown);
    EXPECT_NE(err, "");
    fs::permissions(dir_ / "blobs2", fs::perms::owner_all);
    Start();
    EXPECT_EQ(Text(), "A");
    EXPECT_EQ(Upload("B", before), kConflict);
    ASSERT_EQ(Delete(), kDone);
    EXPECT_TRUE(existed);
    EXPECT_EQ(Text(), "");
    EXPECT_EQ(Upload("A", before), kConflict);
    EXPECT_EQ(Upload("C", SinceNow()), kDone);
}

TEST_P(DeletedNamesTest, WhatCannotBeRecordedIsNotDeleted) {
    ASSERT_EQ(Upload("A", SinceNow()), kDone);
    meddling->fail = true;
    std::string err;
    EXPECT_EQ(Delete(kName, kT, &err), kUnknown);
    EXPECT_NE(err.find("the disk is gone"), std::string::npos) << err;
    EXPECT_EQ(Text(), "A");

    auto in_memory = BlobStore::Open("", LogFormat::kV2, &err, deleted.get());
    ASSERT_EQ(in_memory->Create(kT, kName, "", {}, &err)->Commit(&err), kDone);
    EXPECT_EQ(in_memory->Delete(kT, kName, {}, &existed, &err), kUnknown);
    BlobInfo info;
    EXPECT_EQ(in_memory->Stat(kT, kName, &info, &err), BlobResult::kDone);
    meddling->fail = false;
    EXPECT_EQ(in_memory->Delete(kT, kName, {}, &existed, &err), kDone);
    EXPECT_EQ(Count(), 2u);
}

// It may say something about a person, and stays for a while after the blob was deleted.
TEST_P(DeletedNamesTest, TheNameIsNotRecorded) {
    const std::string name = "the name of a person";
    ASSERT_EQ(Upload("A", {}, name), kDone);
    ASSERT_EQ(Delete(name), kDone);
    bool more = false;
    for (const auto& kv : log_->Scan({}, &more)) EXPECT_EQ((kv.key + kv.value).find("person"), std::string::npos);
}

TEST_P(DeletedNamesTest, WhatCannotBeReadIsNotAnotherVersion) {
    if (::geteuid() == 0) GTEST_SKIP() << "root may read everything";
    ASSERT_EQ(Upload("A", {}), kDone);
    const auto file = fs::directory_iterator(dir_ / "blobs2")->path();
    fs::permissions(file, fs::perms::none);
    std::string err;
    EXPECT_EQ(Delete(kName, kT, &err, {Expect::kVersion, "version of A"}), kUnknown);
    EXPECT_NE(err, "");
    EXPECT_EQ(Count(), 1u);
    fs::permissions(file, fs::perms::owner_all);
    EXPECT_EQ(Delete(kName, kT, &err, {Expect::kVersion, "version of A"}), kDone);
    EXPECT_TRUE(existed);
}

TEST_P(DeletedNamesTest, WithoutARecordNoAbsenceIsSure) {
    std::string err;
    auto        alone = BlobStore::Open("", LogFormat::kV2, &err);
    EXPECT_EQ(alone->Create(kT, kName, "", Since(1), &err)->Commit(&err), kConflict);
    EXPECT_EQ(alone->Create(kT, kName, "", {Expect::kAbsent}, &err)->Commit(&err), kDone);
    EXPECT_EQ(alone->Delete(kT, kName, {}, &existed, &err), kDone);
}

TEST_P(DeletedNamesTest, AnUnreadableEntryIsNoAnswer) {
    ASSERT_EQ(Upload("A", SinceNow()), kDone);
    ASSERT_EQ(Delete(), kDone);
    bool        more = false;
    std::string err;
    for (const char kind : {'T', 'E'}) {
        const auto kv = log_->Scan({.prefix = EncodeKey(kT, kind, "")}, &more).at(0);
        ASSERT_TRUE(log_->Apply({{Mutation::kPut, kv.key, kv.value + "x"}}, &err));
        err.clear();
        EXPECT_EQ(Upload("B", Since(2), kName, kT, &err), kUnknown);
        EXPECT_NE(err.find("cannot be read"), std::string::npos) << err;
        now += 25 * 3600 * 1000;
        EXPECT_EQ(deleted->Forget(hours(24), &err), 0u);
        EXPECT_NE(err.find("cannot be read"), std::string::npos) << err;
        if (kind == 'E') {
            EXPECT_FALSE(deleted->Count(kT, &err));
            EXPECT_EQ(deleted->Add(kT, kName, &err), kUnknown);
        }
        ASSERT_TRUE(log_->Apply({{Mutation::kPut, kv.key, kv.value}}, &err));
    }
    EXPECT_EQ(Upload("B", Since(2)), kDone);
}

TEST_P(DeletedNamesTest, SomebodyElseComesInBetween) {
    DeletedNames other(log_.get(), [this] { return now; });
    std::string  err;
    meddling->before_commit = [&] { EXPECT_EQ(other.Add(kT, "x", &err), kDone); };
    EXPECT_EQ(deleted->Add(kT, kName, &err), kDone);
    EXPECT_EQ(Count(), 3u);
    EXPECT_EQ(other.FreeSince(kT, "x", 2, &err), kDone);
    EXPECT_EQ(other.FreeSince(kT, kName, 2, &err), kConflict);

    // Both entries are old, but one of them is new again when they are to go.
    now += 25 * 3600 * 1000;
    meddling->before_commit = [&] { EXPECT_EQ(other.Add(kT, kName, &err), kDone); };
    EXPECT_EQ(deleted->Forget(hours(24), &err), 1u);
    EXPECT_EQ(other.FreeSince(kT, kName, 3, &err), kConflict);
    EXPECT_EQ(other.FreeSince(kT, kName, 4, &err), kDone);

    // The entry goes while somebody asks for it.
    now += 25 * 3600 * 1000;
    meddling->after_get = [&] { EXPECT_EQ(other.Forget(hours(24), &err), 1u); };
    EXPECT_EQ(deleted->FreeSince(kT, kName, 3, &err), kConflict);
}

TEST_P(DeletedNamesTest, ManyOfManyTenantsAreForgotten) {
    std::string                    err;
    const std::vector<std::string> tenants = {"", "a", "acme", "z"};
    for (const auto& t : tenants) {
        for (int i = 0; i < (t == "a" ? 2500 : 2); ++i) ASSERT_EQ(deleted->Add(t, "old " + std::to_string(i), &err), kDone);
    }
    now += 25 * 3600 * 1000;
    for (int i = 0; i < 2500; ++i) ASSERT_EQ(deleted->Add("a", "new " + std::to_string(i), &err), kDone);
    for (const auto& t : tenants) ASSERT_EQ(deleted->Add(t, "new", &err), kDone);
    err = "of somebody else";
    EXPECT_EQ(deleted->Forget(hours(24), &err), 2506u);
    EXPECT_EQ(err, "");
    EXPECT_EQ(deleted->Forget(hours(24), &err), 0u);
    for (const auto& t : tenants) {
        const uint64_t n = Count(t);
        EXPECT_EQ(n, t == "a" ? 5002u : 4u);
        if (t == "a") {
            EXPECT_EQ(deleted->FreeSince(t, "x", 2501, &err), kDone);
            EXPECT_EQ(deleted->FreeSince(t, "x", 2500, &err), kConflict);
            continue;
        }
        EXPECT_EQ(deleted->FreeSince(t, "new", n - 1, &err), kConflict);  // is still there
        EXPECT_EQ(deleted->FreeSince(t, "x", n - 1, &err), kDone);        // the floor is the last that went
        EXPECT_EQ(deleted->FreeSince(t, "x", n - 2, &err), kConflict);
    }
    now += 25 * 3600 * 1000;
    meddling->fail = true;
    EXPECT_EQ(deleted->Forget(hours(24), &err), 0u);
    EXPECT_NE(err.find("the disk is gone"), std::string::npos) << err;
}

// Else a crash in between could leave neither the entry of the name nor the floor.
TEST_P(DeletedNamesTest, AnEntryGoesInTheCommitThatRaisesTheFloor) {
    std::string err;
    for (int i = 0; i < 2500; ++i) ASSERT_EQ(deleted->Add(kT, std::to_string(i), &err), kDone);
    now += 25 * 3600 * 1000;
    meddling->commits.clear();
    ASSERT_EQ(deleted->Forget(hours(24), &err), 2500u);
    ASSERT_EQ(meddling->commits.size(), 3u);
    for (const auto& batch : meddling->commits) {
        EXPECT_EQ(std::count_if(batch.begin(), batch.end(), [](const auto& m) {
            return m.op == Mutation::kPut && m.key == EncodeKey(kT, 'E', "");
        }), 1);
    }
}

TEST_P(DeletedNamesTest, DeletesAtTheSameTimeAllCount) {
    deleted = std::make_unique<DeletedNames>(log_.get(), [this] { return now; });  // the other store is for one thread
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&, t] {
            std::string err;
            for (int i = 0; i < 25; ++i) {
                const std::string name = std::to_string(t) + "/" + std::to_string(i);
                EXPECT_EQ(deleted->Add(kT, name, &err), kDone);
                EXPECT_EQ(deleted->FreeSince(kT, name, 1, &err), kConflict);
                if (i % 5 == 0) {
                    EXPECT_EQ(deleted->Forget(hours(24), &err), 0u);
                }
            }
        });
    }
    for (auto& t : threads) t.join();
    EXPECT_EQ(Count(), 201u);
}

}  // namespace
