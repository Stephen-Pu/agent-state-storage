// StateDir: which format a state directory has, and the upgrade from one to the other.
//
// This binary replaces the calls that change a directory, to end the process before one of
// them, to let it fail, or to note what has reached the disk by then.
#include "session/state_dir.h"

#include "session/session_keys.h"

#include <dlfcn.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <gtest/gtest.h>
#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdarg>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <vector>

#include "session/ordered_log_store.h"

namespace {
// Before each call, with its name and the path that it makes (of fsync: none). Not 0 = fail with it.
std::function<int(const std::string& call, const std::string& path, int fd)> g_step;

int Step(const char* call, const char* path, int fd = -1) { return g_step ? g_step(call, path, fd) : 0; }
template <class F>
F Real(const char* name, F) {
    return reinterpret_cast<F>(::dlsym(RTLD_NEXT, name));
}
}  // namespace

#define REPLACE(call, path, ...)                       \
    static const auto real = Real(#call, &::call);     \
    if (const int e = Step(#call, path)) return errno = e, -1; \
    return real(__VA_ARGS__)

extern "C" int link(const char* from, const char* to) { REPLACE(link, to, from, to); }
extern "C" int symlink(const char* target, const char* at) { REPLACE(symlink, at, target, at); }
extern "C" int rename(const char* from, const char* to) { REPLACE(rename, to, from, to); }
extern "C" int mkdir(const char* path, mode_t mode) { REPLACE(mkdir, path, path, mode); }
extern "C" int unlink(const char* path) { REPLACE(unlink, path, path); }
extern "C" int fsync(int fd) {
    static const auto real = Real("fsync", &::fsync);
    if (const int e = Step("fsync", "", fd)) return errno = e, -1;
    return real(fd);
}
extern "C" ssize_t pwrite(int fd, const void* data, size_t n, off_t at) {
    static const auto real = Real("pwrite", &::pwrite);
    if (const int e = Step("pwrite", "", fd)) return errno = e, -1;
    return real(fd, data, n, at);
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
    if (const int e = Step("open", path)) return errno = e, -1;
    return real(path, flags, mode);
}

namespace {

namespace fs = std::filesystem;
using namespace kvcache::node::session;

using Content = std::map<std::string, std::string>;

constexpr LogFormat kV1 = LogFormat::kV1;
constexpr LogFormat kV2 = LogFormat::kV2;

std::string ReadFile(const fs::path& p) {
    std::ostringstream s;
    s << std::ifstream(p, std::ios::binary).rdbuf();
    return s.str();
}
void WriteFile(const fs::path& p, const std::string& s) { std::ofstream(p, std::ios::binary) << s; }

// As the service makes them: the tenant comes first, with its length.
std::string Key(const std::string& tenant, const std::string& rest) {
    return std::string("\0\0\0", 3) + static_cast<char>(tenant.size()) + tenant + rest;
}

std::string U64(uint64_t v) {
    std::string out;
    for (int i = 7; i >= 0; --i) out.push_back(static_cast<char>(v >> (8 * i)));
    return out;
}
std::string OldItem(const std::string& tenant, const std::string& session, uint64_t number) {
    return Key(tenant, std::string("I\0\0\0", 4) + static_cast<char>(session.size()) + session + U64(number));
}
// What the upgrade should make of it: items belong to generation 1, and each session has a
// head that knows the next number.
Content Upgraded(const Content& old) {
    Content out;
    for (const auto& [key, value] : old) {
        const std::size_t kind = 4 + static_cast<std::size_t>(key[3]);
        if (key[kind] != 'I') {
            out[key] = value;
            continue;
        }
        const std::string session = key.substr(0, key.size() - 8), number = key.substr(key.size() - 8);
        out[session + U64(1) + number] = value;
        std::string head = session, next = number;
        head[kind] = 'H';
        for (std::size_t i = 7; ++next[i] == 0; --i) {}
        out[head] = U64(1) + next + U64(0);  // the last item of the session comes last
    }
    return out;
}

Content All(const StateStore& s) {
    Content out;
    for (auto& kv : s.Scan({}, nullptr)) out.emplace(kv.key, kv.value);
    return out;
}

// Without what belongs to no tenant.
Content OfTenants(const StateStore& s) {
    Content out = All(s);
    std::erase_if(out, [](const auto& kv) { return kv.first.rfind(std::string(4, '\0'), 0) == 0; });
    return out;
}

class StateDirTest : public ::testing::Test {
   protected:
    void SetUp() override {
        root_ = fs::temp_directory_path() / ("state_dir_test_" + std::to_string(::getpid()) + "_" +
                                             ::testing::UnitTest::GetInstance()->current_test_info()->name());
        fs::remove_all(root_);
        fs::create_directories(root_);
        dir_ = root_ / "state";
    }
    void TearDown() override {
        g_step = nullptr;
        fs::remove_all(root_);
    }

    std::optional<StateDir> Open(const StateDirOptions& o = {}) { return OpenAt(dir_, o); }
    std::optional<StateDir> OpenAt(const fs::path& dir, const StateDirOptions& o = {}) {
        err_.clear();
        auto s = StateDir::Open(dir.string(), o, &err_);
        EXPECT_EQ(s.has_value(), err_.empty()) << err_;
        return s;
    }
    // What a version does that knows only V1: it opens the log, or makes one.
    std::unique_ptr<OrderedLogStore> OpenAsOldVersion(const fs::path& dir) {
        err_.clear();
        return OrderedLogStore::Open((dir / "records.log").string(), kV1, &err_);
    }

    static bool PutBlob(StateDir& s, const std::string& tenant, const std::string& name, const std::string& data) {
        std::string err;
        auto        w = s.blobs->Create(tenant, name, "", {}, &err);
        return w && w->Write(data.data(), data.size(), &err) && w->Commit(&err) == CommitResult::kDone;
    }
    static std::string GetBlob(StateDir& s, const std::string& tenant, const std::string& name, bool* checked = nullptr) {
        std::string out, err;
        BlobInfo    info;
        const auto  r = s.blobs->Read(tenant, name, &info, [&](const char* p, std::size_t n) { return out.append(p, n), true; }, &err);
        if (checked) *checked = info.checked;
        return r == BlobResult::kDone ? out : r == BlobResult::kNotFound ? "(none)" : "(error) " + err;
    }

    // A V1 directory with more than one part of an upgrade: many small entries and a large one.
    Content MakeOld(const fs::path& dir) {
        auto s = OpenAt(dir);
        EXPECT_TRUE(s && s->format == kV1) << err_;
        std::vector<Mutation> batch;
        const auto items = [&](const std::string& tenant, const std::string& session, uint64_t n) {
            for (uint64_t i = 1; i <= n; ++i) batch.push_back({Mutation::kPut, OldItem(tenant, session, i), std::string(i % 7, 'v')});
        };
        items("acme", "long", 1500);
        for (int i = 0; i < 1000; ++i) items("acme", "s" + std::to_string(i), 1);
        items("acme", "RIH", 2);
        items("zzz", "at the end", 256);
        batch.push_back({Mutation::kPut, Key("acme", std::string("Rzero\0byte", 10)), std::string("a\0b", 3)});
        batch.push_back({Mutation::kPut, Key("other", "Rlarge"), std::string(3 << 20, 'x')});
        batch.push_back({Mutation::kPut, Key("other", "Rgone"), "deleted again"});
        EXPECT_TRUE(s->store->Apply(batch, &err_)) << err_;
        EXPECT_TRUE(s->store->Apply({{Mutation::kDel, Key("other", "Rgone"), {}}}, &err_)) << err_;
        EXPECT_TRUE(PutBlob(*s, "acme", "ws", "workspace"));
        return All(*s->store);
    }

    fs::path    root_, dir_;
    std::string err_;
};

const StateDirOptions kUpgrade{.create = kV1, .upgrade = true, .old_blob_names = {}};
const StateDirOptions kNew{.create = kV2, .upgrade = false, .old_blob_names = {}};

TEST_F(StateDirTest, AnEmptyDirectoryGetsTheChosenFormat) {
    {
        auto s = OpenAt(root_ / "v1");
        ASSERT_TRUE(s) << err_;
        EXPECT_EQ(s->format, kV1);
        EXPECT_EQ(s->store_id, "");
        EXPECT_TRUE(fs::is_regular_file(root_ / "v1/records.log"));
        EXPECT_FALSE(fs::exists(root_ / "v1/state.log"));
    }
    // To upgrade nothing must not give a V1 directory that the next start upgrades.
    for (const auto& o : {kNew, kUpgrade}) {
        const fs::path dir = root_ / (o.upgrade ? "upgrade" : "new");
        std::string    id;
        {
            auto s = OpenAt(dir, o);
            ASSERT_TRUE(s) << err_;
            EXPECT_EQ(s->format, kV2);
            id = s->store_id;
            EXPECT_EQ(id.size(), 32u);
            EXPECT_TRUE(s->store->Apply({{Mutation::kPut, Key("t", "Rk"), "v"}}, &err_));
            EXPECT_TRUE(PutBlob(*s, "t", "b", "data"));
        }
        auto s = OpenAt(dir);  // the format is that of the directory, whatever is asked for
        ASSERT_TRUE(s) << err_;
        EXPECT_EQ(s->format, kV2);
        EXPECT_EQ(s->store_id, id);
        EXPECT_EQ(OfTenants(*s->store), (Content{{Key("t", "Rk"), "v"}}));
        bool checked = false;
        EXPECT_EQ(GetBlob(*s, "t", "b", &checked), "data");
        EXPECT_TRUE(checked);
    }
}

TEST_F(StateDirTest, ItsLogHearsOfDeletedBlobs) {
    for (const std::string& where : {std::string(), dir_.string()}) {
        const auto s = StateDir::Open(where, {.create = LogFormat::kV2, .upgrade = false, .old_blob_names = {}}, &err_);
        ASSERT_TRUE(s) << err_;
        auto w = s->blobs->Create("acme", "b", "", {}, &err_);
        ASSERT_TRUE(w && w->Commit(&err_) == CommitResult::kDone) << err_;
        w.reset();
        bool existed = false;
        ASSERT_EQ(s->blobs->Delete("acme", "b", {}, &existed, &err_), CommitResult::kDone);
        EXPECT_EQ(s->deleted->Count("acme", &err_), 2u);
        bool more = false;
        EXPECT_EQ(s->store->Scan({.prefix = kvcache::node::session::EncodeKey("acme", 'T', "")}, &more).size(), 1u);
    }
}

TEST_F(StateDirTest, WithoutADirectoryItIsInMemory) {
    auto v1 = OpenAt("");
    ASSERT_TRUE(v1) << err_;
    EXPECT_EQ(v1->format, kV1);
    EXPECT_EQ(v1->store_id, "");
    auto a = OpenAt("", kNew), b = OpenAt("", kNew);
    ASSERT_TRUE(a && b) << err_;
    EXPECT_EQ(a->format, kV2);
    EXPECT_EQ(a->store_id.size(), 32u);
    EXPECT_NE(a->store_id, b->store_id);
}

// Else a power loss takes the directory with all that is acknowledged in it.
TEST_F(StateDirTest, TheNameOfANewDirectoryIsOnTheDisk) {
    std::set<ino_t> synced;
    g_step = [&](const std::string& call, const std::string&, int fd) {
        struct stat st {};
        if (call == "fsync" && ::fstat(fd, &st) == 0) synced.insert(st.st_ino);
        return 0;
    };
    ASSERT_TRUE(OpenAt(root_ / "a/b/c")) << err_;
    g_step = nullptr;
    for (const auto& p : {root_, root_ / "a", root_ / "a/b", root_ / "a/b/c"}) {
        struct stat st {};
        ASSERT_EQ(::stat(p.c_str(), &st), 0);
        EXPECT_TRUE(synced.count(st.st_ino)) << p;
    }
}

TEST_F(StateDirTest, AnOldDirectoryStaysOldWithoutTheFlag) {
    const Content all = MakeOld(dir_);
    const std::string log = ReadFile(dir_ / "records.log");
    for (const auto& o : {StateDirOptions{}, kNew}) {
        auto s = Open(o);
        ASSERT_TRUE(s) << err_;
        EXPECT_EQ(s->format, kV1);
        EXPECT_EQ(All(*s->store), all);
        EXPECT_EQ(GetBlob(*s, "acme", "ws"), "workspace");
        EXPECT_EQ(s->notes.empty(), o.create == kV1) << "it must say that it is not what was asked for";
    }
    EXPECT_EQ(ReadFile(dir_ / "records.log"), log);
    EXPECT_FALSE(fs::exists(dir_ / "state.log"));
    EXPECT_FALSE(fs::exists(dir_ / "blobs2"));
}

// An administrator may keep the log elsewhere. That worked before, so it must go on.
TEST_F(StateDirTest, AnOldLogThatIsALinkStillWorks) {
    const Content all = MakeOld(dir_);
    fs::rename(dir_ / "records.log", root_ / "elsewhere");
    fs::create_symlink(root_ / "elsewhere", dir_ / "records.log");
    {
        auto s = Open();
        ASSERT_TRUE(s) << err_;
        EXPECT_EQ(All(*s->store), all);
    }
    EXPECT_FALSE(Open(kUpgrade));
    EXPECT_NE(err_.find("link"), std::string::npos) << err_;
    auto s = Open();
    ASSERT_TRUE(s) << err_;
    EXPECT_EQ(s->format, kV1);
    EXPECT_EQ(All(*s->store), all);
}

TEST_F(StateDirTest, TheUpgradeKeepsEverything) {
    const Content     all = MakeOld(dir_);
    const std::string log = ReadFile(dir_ / "records.log");
    WriteFile(dir_ / "records.log.compact", "left by a crash");
    // Also of a try that had more to write.
    int parts = 0;
    ASSERT_TRUE(WriteLog((dir_ / "state.log.tmp").string(), kV2, [&](std::vector<Mutation>* batch) {
        *batch = {{Mutation::kPut, "left", std::string(1 << 20, 'x')}};
        return ++parts <= 12;
    }, &err_)) << err_;
    std::string id;
    for (const auto& o : {kUpgrade, StateDirOptions{}, kUpgrade}) {
        auto s = Open(o);
        ASSERT_TRUE(s) << err_;
        EXPECT_EQ(s->format, kV2);
        EXPECT_EQ(OfTenants(*s->store), s->format == kV2 ? Upgraded(all) : all);
        EXPECT_EQ(s->store_id.size(), 32u);
        EXPECT_TRUE(id.empty() || s->store_id == id);
        id = s->store_id;
        bool checked = true;
        EXPECT_EQ(GetBlob(*s, "acme", "ws", &checked), "workspace");
        EXPECT_FALSE(checked);
    }
    EXPECT_EQ(ReadFile(dir_ / "records.log.v1"), log);
    std::set<std::string> names;
    for (const auto& e : fs::directory_iterator(dir_)) names.insert(e.path().filename().string());
    EXPECT_EQ(names, (std::set<std::string>{"blobs", "blobs2", "records.log", "records.log.v1", "state.log"}));
}

// The two ways to look at sessions see the same.
TEST_F(StateDirTest, TheUpgradeKeepsTheSessions) {
    const SessionName s1{"acme", "s1"}, s2{"acme", "s2"}, none{"acme", "emptied"};
    uint64_t          next = 0;
    Popped            popped;
    {
        auto s = Open();
        ASSERT_TRUE(s && s->format == kV1) << err_;
        ASSERT_TRUE(s->sessions->Append(s1, {"a", "b", "c"}, {}, &next).ok());
        ASSERT_TRUE(s->sessions->Append(s2, {"x"}, {}, &next).ok());
        ASSERT_TRUE(s->sessions->Append(none, {"gone"}, {}, &next).ok());
        ASSERT_TRUE(s->sessions->Pop(none, 0, {}, &popped).ok());
        std::string writer;
        uint64_t    generation = 0;
        EXPECT_EQ(s->sessions->OpenWriter(s1, &writer, &generation).reason, Reason::kOldFormat);
    }
    auto s = Open(kUpgrade);
    ASSERT_TRUE(s && s->format == kV2) << err_;
    ItemPage page;
    ASSERT_TRUE(s->sessions->Items(s1, 0, 0, &page).ok());
    EXPECT_EQ(page.items, (std::vector<std::string>{"a", "b", "c"}));
    EXPECT_EQ(page.seqs, (std::vector<uint64_t>{1, 2, 3}));
    EXPECT_EQ(page.generation, 1u);
    std::string writer;
    uint64_t    generation = 0;
    ASSERT_TRUE(s->sessions->OpenWriter(s1, &writer, &generation).ok());
    ASSERT_TRUE(s->sessions->Append(s1, {"d"}, {writer, 1}, &next).ok());
    EXPECT_EQ(next, 5u);
    SessionInfo info;
    ASSERT_TRUE(s->sessions->Get(s2, &info).ok());
    EXPECT_EQ(info.last_seq, 1u);
    ASSERT_TRUE(s->sessions->Get(none, &info).ok());
    EXPECT_FALSE(info.exists);
}

// Damage to the last record can look like an append that did not finish. So none of the data
// may be in it, or opening the log would drop that without a word.
TEST_F(StateDirTest, DamageToTheEndOfAWrittenLogIsFound) {
    const std::string path = (root_ / "log").string();
    for (const LogFormat f : {kV1, kV2}) {
        int parts = 0;
        ASSERT_TRUE(WriteLog(path, f, [&](std::vector<Mutation>* batch) {
            *batch = {{Mutation::kPut, "k" + std::to_string(parts), std::string(5000, 'v')}};
            return ++parts <= 2;
        }, &err_)) << err_;
        {
            auto s = OrderedLogStore::Open(path, f, &err_);
            ASSERT_NE(s, nullptr) << err_;
            EXPECT_EQ(All(*s).size(), 2u);
        }
        std::string log = ReadFile(path);
        log.replace((f == kV2 ? kvcache::node::session::kFirstRecordV2 : 0) + 7168, 1024, 1024, '\0');
        WriteFile(path, log);
        EXPECT_EQ(OrderedLogStore::Open(path, f, &err_), nullptr);
        EXPECT_EQ(ReadFile(path), log);
    }
}

// The flag stays in the arguments of the node, so each start has it.
TEST_F(StateDirTest, UpgradingTwiceIsOneUpgrade) {
    MakeOld(dir_);
    {
        auto s = Open(kUpgrade);
        ASSERT_TRUE(s) << err_;
        ASSERT_TRUE(s->store->Apply({{Mutation::kPut, Key("acme", "Rnew"), "written after it"}}, &err_));
        ASSERT_TRUE(PutBlob(*s, "acme", "ws", "second"));
    }
    auto s = Open(kUpgrade);
    ASSERT_TRUE(s) << err_;
    EXPECT_EQ(s->store->Get(Key("acme", "Rnew")), "written after it");
    EXPECT_EQ(GetBlob(*s, "acme", "ws"), "second");
}

TEST_F(StateDirTest, AnOldVersionCannotOpenANewDirectory) {
    MakeOld(root_ / "upgraded");
    ASSERT_TRUE(OpenAt(root_ / "upgraded", kUpgrade)) << err_;
    ASSERT_TRUE(OpenAt(root_ / "new", kNew)) << err_;
    for (const char* name : {"upgraded", "new"}) {
        const std::string log = ReadFile(root_ / name / "state.log");
        EXPECT_EQ(OpenAsOldVersion(root_ / name), nullptr);
        EXPECT_NE(err_.find("records.log"), std::string::npos) << err_;
        EXPECT_EQ(ReadFile(root_ / name / "state.log"), log);
        auto s = OpenAt(root_ / name);
        ASSERT_TRUE(s) << err_;
        EXPECT_EQ(s->format, kV2);
    }
}

// Restored by a tool that drops links and empty directories.
TEST_F(StateDirTest, TheLockForOldVersionsComesBack) {
    ASSERT_TRUE(Open(kNew)) << err_;
    fs::remove_all(dir_ / "records.log");
    ASSERT_TRUE(Open()) << err_;
    EXPECT_EQ(OpenAsOldVersion(dir_), nullptr);
}

// Each of these could hide data that somebody wrote.
TEST_F(StateDirTest, WhatDoesNotFitTogetherIsRefused) {
    const auto refused = [&](const std::string& word) {
        const auto before = fs::exists(dir_ / "state.log") ? ReadFile(dir_ / "state.log") : "(none)";
        for (const auto& o : {StateDirOptions{}, kNew, kUpgrade}) {
            EXPECT_FALSE(Open(o));
            EXPECT_NE(err_.find(word), std::string::npos) << err_;
        }
        EXPECT_EQ(fs::exists(dir_ / "state.log") ? ReadFile(dir_ / "state.log") : "(none)", before);
    };
    ASSERT_TRUE(Open(kNew)) << err_;
    fs::rename(dir_ / "state.log", root_ / "aside");
    refused("state.log is missing");
    fs::rename(root_ / "aside", dir_ / "state.log");

    // An old version wrote here, after somebody removed what keeps it out.
    fs::remove_all(dir_ / "records.log");
    ASSERT_NE(OpenAsOldVersion(dir_), nullptr) << err_;
    refused("older version");
}

TEST_F(StateDirTest, TheUpgradeDoesNotReplaceAnotherKeptLog) {
    const Content all = MakeOld(dir_);
    WriteFile(dir_ / "records.log.v1", "somebody's backup");
    EXPECT_FALSE(Open(kUpgrade));
    EXPECT_NE(err_.find("records.log.v1"), std::string::npos) << err_;
    EXPECT_EQ(ReadFile(dir_ / "records.log.v1"), "somebody's backup");
    auto s = Open();
    ASSERT_TRUE(s) << err_;
    EXPECT_EQ(s->format, kV1);
    EXPECT_EQ(All(*s->store), all);
}

TEST_F(StateDirTest, ADamagedOldLogIsNotUpgraded) {
    MakeOld(dir_);
    std::string log = ReadFile(dir_ / "records.log");
    log[log.size() / 2] ^= 1;
    WriteFile(dir_ / "records.log", log);
    EXPECT_FALSE(Open(kUpgrade));
    EXPECT_NE(err_.find("records.log"), std::string::npos) << err_;
    EXPECT_EQ(ReadFile(dir_ / "records.log"), log);
    EXPECT_FALSE(fs::exists(dir_ / "state.log"));
    EXPECT_FALSE(fs::exists(dir_ / "state.log.tmp"));
}

TEST_F(StateDirTest, ADirectoryInUseIsNotUpgraded) {
    const Content all = MakeOld(dir_);
    auto running = Open();
    ASSERT_TRUE(running) << err_;
    EXPECT_FALSE(Open(kUpgrade));
    EXPECT_NE(err_.find("in use"), std::string::npos) << err_;
    EXPECT_TRUE(running->store->Apply({{Mutation::kPut, Key("acme", "Rlate"), "v"}}, &err_)) << err_;
    running.reset();
    auto s = Open(kUpgrade);
    ASSERT_TRUE(s) << err_;
    EXPECT_EQ(s->store->Get(Key("acme", "Rlate")), "v");
    EXPECT_EQ(OfTenants(*s->store).size(), Upgraded(all).size() + 1);
}

// Two nodes find an upgrade that was interrupted. While one still looks, the other one
// completes it and serves. Its log must not be replaced by the old data.
TEST_F(StateDirTest, AnUpgradeThatSomeoneElseCompletedIsNotRepeated) {
    MakeOld(dir_);
    ASSERT_TRUE(Open(kUpgrade)) << err_;
    fs::remove(dir_ / "state.log");
    bool first = true;
    g_step = [&](const std::string& call, const std::string& path, int) {
        if (!first || call != "open" || path != (dir_ / "records.log.v1").string()) return 0;
        first = false;
        auto other = StateDir::Open(dir_.string(), kUpgrade, &err_);
        EXPECT_TRUE(other && other->store->Apply({{Mutation::kPut, Key("acme", "Rnew"), "v"}}, &err_)) << err_;
        return 0;
    };
    std::string err;
    EXPECT_FALSE(StateDir::Open(dir_.string(), kUpgrade, &err));
    EXPECT_FALSE(first);
    EXPECT_NE(err, "");
    g_step = nullptr;
    auto s = Open();
    ASSERT_TRUE(s) << err_;
    EXPECT_EQ(s->store->Get(Key("acme", "Rnew")), "v");
}

// Ends the upgrade before each of its steps, and looks at what three versions find then.
TEST_F(StateDirTest, AnInterruptedUpgradeIsRepeated) {
    const fs::path    old = root_ / "old";
    const Content     all = MakeOld(old);
    const std::string log = ReadFile(old / "records.log");
    const auto copy = [&](const fs::path& from, const char* name) {
        const fs::path to = root_ / name;
        fs::remove_all(to);
        fs::copy(from, to, fs::copy_options::recursive | fs::copy_options::copy_symlinks);
        return to;
    };
    std::set<std::string> ended_as;
    int                   steps = 0;
    for (bool complete = false; !complete; ++steps) {
        ASSERT_LT(steps, 200);
        copy(old, "state");
        const pid_t child = ::fork();
        ASSERT_GE(child, 0);
        if (child == 0) {
            int n  = 0;
            g_step = [&](const std::string&, const std::string&, int) {
                if (n++ == steps) ::_exit(0);
                return 0;
            };
            std::string e;
            ::_exit(StateDir::Open(dir_.string(), kUpgrade, &e) ? 42 : 3);
        }
        int status = 0;
        ASSERT_EQ(::waitpid(child, &status, 0), child);
        ASSERT_TRUE(WIFEXITED(status));
        ASSERT_NE(WEXITSTATUS(status), 3);
        complete = WEXITSTATUS(status) == 42;
        SCOPED_TRACE("ended before step " + std::to_string(steps));

        // An old version finds all or refuses. It never starts with nothing.
        if (auto s = OpenAsOldVersion(copy(dir_, "for_old_version"))) {
            EXPECT_EQ(All(*s), all);
        }
        // Without the flag nothing is upgraded, and nothing is hidden.
        if (auto s = OpenAt(copy(dir_, "without_flag"))) {
            EXPECT_EQ(OfTenants(*s->store), s->format == kV2 ? Upgraded(all) : all);
            EXPECT_FALSE(fs::exists(root_ / "without_flag/state.log.tmp"));
            ended_as.insert(s->format == kV1 ? "old" : "new");
        } else {
            EXPECT_NE(err_.find("--upgrade-state"), std::string::npos) << err_;
            ended_as.insert("between");
        }
        auto s = Open(kUpgrade);
        ASSERT_TRUE(s) << err_;
        EXPECT_EQ(s->format, kV2);
        EXPECT_EQ(OfTenants(*s->store), s->format == kV2 ? Upgraded(all) : all);
        EXPECT_EQ(s->store_id.size(), 32u);
        EXPECT_EQ(GetBlob(*s, "acme", "ws"), "workspace");
        EXPECT_EQ(ReadFile(dir_ / "records.log.v1"), log);
        EXPECT_FALSE(fs::exists(dir_ / "state.log.tmp"));
    }
    EXPECT_EQ(ended_as, (std::set<std::string>{"old", "between", "new"}));
    EXPECT_GT(steps, 8);
}

TEST_F(StateDirTest, AFailedStepOfTheUpgradeIsReported) {
    const fs::path old = root_ / "old";
    const Content  all = MakeOld(old);
    const auto     log = ReadFile(old / "records.log");
    int            failures = 0;
    for (int step = 0;; ++step) {
        ASSERT_LT(step, 200);
        SCOPED_TRACE("step " + std::to_string(step) + " fails");
        fs::remove_all(dir_);
        fs::copy(old, dir_, fs::copy_options::recursive);
        int         n = 0;
        std::string failed;
        g_step = [&](const std::string& call, const std::string& path, int) {
            if (n++ != step) return 0;
            failed = call + " " + path;
            return EIO;
        };
        {
            auto s = Open(kUpgrade);
            g_step = nullptr;
            if (s) {
                EXPECT_EQ(OfTenants(*s->store), s->format == kV2 ? Upgraded(all) : all) << failed;
                if (failed.empty()) break;  // that was the last one
            } else {
                ++failures;
                EXPECT_NE(err_, "") << failed;
            }
        }
        // A disk that is full must not take the service away: it goes on as before.
        if (fs::is_regular_file(dir_ / "records.log")) {
            EXPECT_TRUE(!fs::exists(dir_ / "state.log.tmp") || failed.rfind("unlink", 0) == 0) << failed;
            auto s = Open();
            ASSERT_TRUE(s) << failed << ": " << err_;
            EXPECT_EQ(s->format, kV1);
            EXPECT_EQ(All(*s->store), all);
            EXPECT_FALSE(fs::exists(dir_ / "state.log.tmp")) << failed;
        }
        auto s = Open(kUpgrade);
        ASSERT_TRUE(s) << failed << ": " << err_;
        EXPECT_EQ(OfTenants(*s->store), s->format == kV2 ? Upgraded(all) : all) << failed;
        EXPECT_EQ(ReadFile(dir_ / "records.log.v1"), log) << failed;
    }
    EXPECT_GT(failures, 8);
}

// A power loss can undo what has not been synced. Then no step may be there without the one
// before it.
TEST_F(StateDirTest, EachStepIsOnTheDiskBeforeTheNext) {
    MakeOld(root_ / "old");
    for (const bool upgrade : {true, false}) {
        fs::remove_all(dir_);
        if (upgrade) fs::copy(root_ / "old", dir_, fs::copy_options::recursive);
        fs::create_directories(dir_);
        struct stat top {};
        ASSERT_EQ(::stat(dir_.c_str(), &top), 0);
        std::string               unsynced;
        std::map<ino_t, off_t>    size_at_sync;
        std::vector<std::string>  steps;
        g_step = [&](const std::string& call, const std::string& path, int fd) {
            struct stat st {};
            if (call == "pwrite") {  // leaves the size as it is
                if (::fstat(fd, &st) == 0) size_at_sync.erase(st.st_ino);
                return 0;
            }
            if (call == "fsync") {
                if (::fstat(fd, &st) != 0) return 0;
                if (st.st_ino == top.st_ino) unsynced.clear();
                size_at_sync[st.st_ino] = st.st_size;
                return 0;
            }
            const std::string name = fs::path(path).filename().string();
            if (call == "open" || call == "unlink" || fs::path(path).parent_path() != dir_ ||
                (name != "state.log" && name != "records.log" && name != "records.log.v1")) {
                return 0;
            }
            EXPECT_EQ(unsynced, "") << "before " << call << " " << name;
            unsynced = call + " " + name;
            steps.push_back(name);
            if (name == "state.log" && ::stat((dir_ / "state.log.tmp").c_str(), &st) == 0) {
                EXPECT_EQ(size_at_sync[st.st_ino], st.st_size) << "the new log is not on the disk yet";
            }
            return 0;
        };
        ASSERT_TRUE(Open(upgrade ? kUpgrade : kNew)) << err_;
        g_step = nullptr;
        EXPECT_EQ(unsynced, "");
        // A new directory gets its log first, so that one without is known to have lost it.
        EXPECT_EQ(steps, upgrade ? (std::vector<std::string>{"records.log.v1", "records.log", "state.log"})
                                 : (std::vector<std::string>{"state.log", "records.log"}));
    }
}

TEST_F(StateDirTest, TheStoreIdStaysAfterCompactionAndRestart) {
    std::string id;
    for (int round = 0; round < 3; ++round) {
        auto s = Open(kNew);
        ASSERT_TRUE(s) << err_;
        EXPECT_TRUE(id.empty() || s->store_id == id);
        id = s->store_id;
        ASSERT_TRUE(static_cast<OrderedLogStore&>(*s->store).CompactNow(&err_)) << err_;
    }
    auto other = OpenAt(root_ / "other", kNew);
    ASSERT_TRUE(other) << err_;
    EXPECT_NE(other->store_id, id) << "an empty volume in its place must be noticed";
}

TEST_F(StateDirTest, ARestoredBackupGetsANewStoreId) {
    std::string id;
    {
        auto s = Open(kNew);
        ASSERT_TRUE(s) << err_;
        id = s->store_id;
        ASSERT_TRUE(s->store->Apply({{Mutation::kPut, Key("t", "Rk"), "v"}}, &err_));
        EXPECT_FALSE(StateDir::NewStoreId(dir_.string(), &err_)) << "the node is running";
        EXPECT_NE(err_.find("in use"), std::string::npos) << err_;
    }
    const auto made = StateDir::NewStoreId(dir_.string(), &err_);
    ASSERT_TRUE(made) << err_;
    EXPECT_NE(*made, id);
    auto s = Open();
    ASSERT_TRUE(s) << err_;
    EXPECT_EQ(s->store_id, *made);
    EXPECT_EQ(s->store->Get(Key("t", "Rk")), "v");
}

TEST_F(StateDirTest, WhoGivesUpTheEndOfTheLogGetsANewStoreId) {
    std::string id;
    {
        auto s = Open(kNew);
        ASSERT_TRUE(s) << err_;
        id = s->store_id;
        ASSERT_TRUE(s->store->Apply({{Mutation::kPut, Key("t", "Rk"), "v"}}, &err_));
        EXPECT_FALSE(StateDir::DropDamagedEnd(dir_.string(), &err_)) << "the node is running";
    }
    EXPECT_FALSE(StateDir::DropDamagedEnd(dir_.string(), &err_)) << "nothing is damaged";
    {
        auto s = Open();
        ASSERT_TRUE(s) << err_;
        EXPECT_EQ(s->store_id, id);
        ASSERT_TRUE(s->store->Apply({{Mutation::kPut, Key("t", "Rl"), "w"}}, &err_));
    }
    std::string log = ReadFile(dir_ / "state.log");
    log.back() ^= 1;
    WriteFile(dir_ / "state.log", log);
    EXPECT_FALSE(Open());
    EXPECT_NE(err_.find("--drop-damaged-end"), std::string::npos) << err_;
    const auto made = StateDir::DropDamagedEnd(dir_.string(), &err_);
    ASSERT_TRUE(made) << err_;
    EXPECT_EQ(made->size(), 32u);
    EXPECT_NE(*made, id);
    auto s = Open();
    ASSERT_TRUE(s) << err_;
    EXPECT_EQ(s->store_id, *made);
    EXPECT_EQ(s->store->Get(Key("t", "Rk")), "v");
    EXPECT_FALSE(s->store->Get(Key("t", "Rl")));
}

TEST_F(StateDirTest, OnlyANewDirectoryHasAStoreId) {
    MakeOld(dir_);
    for (const auto change : {&StateDir::NewStoreId, &StateDir::DropDamagedEnd}) {
        err_.clear();
        EXPECT_FALSE(change(dir_.string(), &err_));
        EXPECT_NE(err_, "");
        EXPECT_FALSE(fs::exists(dir_ / "state.log"));
        err_.clear();
        EXPECT_FALSE(change((root_ / "typo").string(), &err_));
        EXPECT_NE(err_, "");
        EXPECT_FALSE(fs::exists(root_ / "typo"));
    }
}

// ---- Blobs that V1 left ----------------------------------------------------

class OldBlobs : public StateDirTest {
   protected:
    void SetUp() override {
        StateDirTest::SetUp();
        auto s = Open();
        ASSERT_TRUE(s) << err_;
        large_ = std::string((3u << 20) + 17, 'L');
        ASSERT_TRUE(PutBlob(*s, "acme", "ws", "workspace") && PutBlob(*s, "acme", "with\ttab", "tab") &&
                    PutBlob(*s, "other", "ws", large_) && PutBlob(*s, "other", "empty", ""));
    }
    std::optional<StateDir> OpenWithNames(const std::string& lines, bool upgrade = true) {
        WriteFile(root_ / "names", lines);
        return Open({.create = kV1, .upgrade = upgrade, .old_blob_names = (root_ / "names").string()});
    }
    std::string Notes(const StateDir& s) {
        std::string out;
        for (const auto& n : s.notes) out += n + "\n";
        return out;
    }
    std::size_t OldFiles() {
        return static_cast<std::size_t>(std::distance(fs::directory_iterator(dir_ / "blobs"), fs::directory_iterator()));
    }
    std::string large_;
};

TEST_F(OldBlobs, NamedOldBlobsGetAChecksum) {
    const std::string names = "acme\tws\n\nacme\twith\ttab\nother\tws\nother\tempty\n";
    for (const bool upgrade : {true, false}) {  // and the same list again does nothing
        auto s = OpenWithNames(names, upgrade);
        ASSERT_TRUE(s) << err_;
        for (const auto& [tenant, name, data] : std::vector<std::array<std::string, 3>>{
                 {"acme", "ws", "workspace"}, {"acme", "with\ttab", "tab"}, {"other", "ws", large_}, {"other", "empty", ""}}) {
            bool checked = false;
            EXPECT_EQ(GetBlob(*s, tenant, name, &checked), data);
            EXPECT_TRUE(checked) << name;
        }
        EXPECT_EQ(OldFiles(), 0u);
        EXPECT_NE(Notes(*s).find("4 of 4"), std::string::npos) << Notes(*s);
        EXPECT_EQ(Notes(*s).find("without"), std::string::npos) << Notes(*s);
        std::set<std::string> listed;
        EXPECT_TRUE(s->blobs->ForEach("acme", [&](const std::string& n, const BlobInfo&) { listed.insert(n); }, &err_));
        EXPECT_EQ(listed, (std::set<std::string>{"ws", "with\ttab"}));
    }
}

TEST_F(OldBlobs, UnnamedOldBlobsAreCounted) {
    WriteFile(dir_ / "blobs/README", "not a blob");
    {
        auto s = OpenWithNames("acme\tws\nacme\tno such blob\n");
        ASSERT_TRUE(s) << err_;
        EXPECT_NE(Notes(*s).find("1 of 2"), std::string::npos) << Notes(*s);
        EXPECT_NE(Notes(*s).find("1 are not there"), std::string::npos) << Notes(*s);
        EXPECT_EQ(Notes(*s).find("could not"), std::string::npos) << Notes(*s);
        EXPECT_NE(Notes(*s).find("3 blobs"), std::string::npos) << Notes(*s);
        EXPECT_EQ(OldFiles(), 4u) << "with the README";
        EXPECT_EQ(GetBlob(*s, "other", "ws"), large_);
        EXPECT_EQ(GetBlob(*s, "acme", "no such blob"), "(none)");
    }
    auto s = Open();  // also later, and without a list
    ASSERT_TRUE(s) << err_;
    EXPECT_NE(Notes(*s).find("3 blobs"), std::string::npos) << Notes(*s);
}

// A later write is newer than what V1 left, also when the old file could not be deleted then.
TEST_F(OldBlobs, ANameDoesNotBringOldContentBack) {
    const fs::path kept = root_ / "kept";
    fs::copy(dir_ / "blobs", kept);
    {
        auto s = Open(kUpgrade);
        ASSERT_TRUE(s && PutBlob(*s, "acme", "ws", "newer")) << err_;
    }
    fs::copy(kept, dir_ / "blobs", fs::copy_options::recursive | fs::copy_options::overwrite_existing);
    ASSERT_EQ(OldFiles(), 4u);
    auto s = OpenWithNames("acme\tws\n");
    ASSERT_TRUE(s) << err_;
    EXPECT_EQ(GetBlob(*s, "acme", "ws"), "newer");
    EXPECT_EQ(OldFiles(), 3u);
}

TEST_F(OldBlobs, ABlobThatCannotBeRewrittenIsReportedAndStays) {
    {
        std::string long_name(70 << 10, 'n');
        auto        s = Open();
        ASSERT_TRUE(s && PutBlob(*s, "acme", long_name, "long")) << err_;
        s.reset();
        s = OpenWithNames("acme\t" + long_name + "\nacme\tws\n");
        ASSERT_TRUE(s) << err_;
        EXPECT_NE(Notes(*s).find("too long"), std::string::npos) << Notes(*s);
        EXPECT_NE(Notes(*s).find("1 of 2"), std::string::npos) << Notes(*s);
        EXPECT_EQ(GetBlob(*s, "acme", long_name), "long");
    }
    g_step = [&](const std::string& call, const std::string& path, int) {
        return call == "rename" && fs::path(path).parent_path().filename() == "blobs2" ? ENOSPC : 0;
    };
    auto s = OpenWithNames("other\tws\n");
    g_step = nullptr;
    ASSERT_TRUE(s) << err_;
    EXPECT_NE(Notes(*s).find(std::strerror(ENOSPC)), std::string::npos) << Notes(*s);
    EXPECT_EQ(GetBlob(*s, "other", "ws"), large_);
}

TEST_F(OldBlobs, AListThatCannotBeReadChangesNothing) {
    const auto refused = [&](const std::optional<StateDir>& s, const std::string& word) {
        EXPECT_FALSE(s);
        EXPECT_NE(err_.find(word), std::string::npos) << err_;
        EXPECT_FALSE(fs::exists(dir_ / "state.log"));
        EXPECT_EQ(OldFiles(), 4u);
    };
    refused(OpenWithNames("acme\tws\nno tab here\n"), "line 2");
    refused(OpenWithNames("\tws\n"), "line 1");
    refused(OpenWithNames("acme\t\n"), "line 1");
    refused(Open({.create = kV1, .upgrade = true, .old_blob_names = (root_ / "typo").string()}), "typo");
    refused(OpenWithNames("acme\tws\n", /*upgrade=*/false), "--upgrade-state");
}

}  // namespace
