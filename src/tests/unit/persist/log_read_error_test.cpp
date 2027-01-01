// A log that cannot be read at startup must not be mistaken for a short one.
//
// Every log here truncates a torn tail when it opens. If a failed read looks
// like end-of-file, that truncation (or the next append) destroys records that
// were acknowledged and are still intact on disk. So Open must fail and leave
// the file exactly as it was.
//
// This binary replaces read() and pread() to make the disk fail on demand.
#include <dlfcn.h>
#include <sys/stat.h>
#include <unistd.h>

#include <gtest/gtest.h>
#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <vector>

#include "persist/state_wal.h"
#include "prefix/art_wal.h"
#include "session/log_format.h"
#include "session/ordered_log_store.h"
#include "state_identity.h"
#include "tier/dram_tier.h"

namespace {

// Reads at or past this offset fail with EIO; -1 = the disk is healthy.
off_t g_bad_from = -1;

// Clip `*n` to the healthy part. False (errno = EIO) when nothing is left.
bool Healthy(off_t off, size_t* n) {
    if (g_bad_from < 0) return true;
    if (off >= g_bad_from) {
        errno = EIO;
        return false;
    }
    *n = std::min(*n, static_cast<size_t>(g_bad_from - off));
    return true;
}

struct BadDiskFrom {
    explicit BadDiskFrom(off_t off) { g_bad_from = off; }
    ~BadDiskFrom() { g_bad_from = -1; }
};

}  // namespace

extern "C" {
ssize_t pread(int fd, void* buf, size_t n, off_t off) {
    using Fn = ssize_t (*)(int, void*, size_t, off_t);
    static const Fn real = reinterpret_cast<Fn>(::dlsym(RTLD_NEXT, "pread"));
    return Healthy(off, &n) ? real(fd, buf, n, off) : -1;
}
ssize_t read(int fd, void* buf, size_t n) {
    using Fn = ssize_t (*)(int, void*, size_t);
    static const Fn real = reinterpret_cast<Fn>(::dlsym(RTLD_NEXT, "read"));
    if (g_bad_from >= 0 && !Healthy(::lseek(fd, 0, SEEK_CUR), &n)) return -1;
    return real(fd, buf, n);
}
#if defined(__GLIBC__)
// What the calls above become under _FORTIFY_SOURCE.
ssize_t __pread_chk(int fd, void* buf, size_t n, off_t off, size_t) {
    return pread(fd, buf, n, off);
}
ssize_t __read_chk(int fd, void* buf, size_t n, size_t) { return read(fd, buf, n); }
#endif
}

namespace {

using kvcache::common::StateIdentity;
using kvcache::node::persist::StateWal;
using kvcache::node::session::LogFormat;
using kvcache::node::session::Mutation;
using kvcache::node::session::OrderedLogStore;
using kvcache::node::tier::DramKey;
namespace prefix = kvcache::node::prefix;

std::string FreshPath(const char* tag) {
    const std::string path = std::string("log_read_error_test_") + tag + ".log";
    std::remove(path.c_str());
    return path;
}

std::string Bytes(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

DramKey Key(uint8_t seed) {
    DramKey k{};
    k.bytes[0] = seed;
    return k;
}

prefix::ChunkHash Chunk(uint8_t seed) {
    prefix::ChunkHash h{};
    std::memset(&h, seed, sizeof(h));
    return h;
}

// Three acknowledged records.
void WriteOrderedLog(const std::string& path, LogFormat format) {
    std::string err;
    auto s = OrderedLogStore::Open(path, format, &err);
    ASSERT_NE(s, nullptr) << err;
    for (const char* k : {"a", "b", "c"}) {
        ASSERT_TRUE(s->Apply({{Mutation::kPut, k, std::string(100, k[0])}}, &err)) << err;
    }
}

void ExpectOrderedLogRefusesAndSurvives(const char* tag, off_t bad_from, LogFormat format = LogFormat::kV1) {
    const std::string path = FreshPath(tag);
    WriteOrderedLog(path, format);
    const std::string before = Bytes(path);
    ASSERT_GT(static_cast<off_t>(before.size()), bad_from);

    std::string err;
    {
        BadDiskFrom bad(bad_from);
        EXPECT_EQ(OrderedLogStore::Open(path, format, &err), nullptr);
    }
    EXPECT_NE(err.find(std::strerror(EIO)), std::string::npos) << err;
    EXPECT_NE(err.find(path), std::string::npos) << err;
    EXPECT_EQ(Bytes(path), before);

    // The disk recovers: nothing was lost.
    auto s = OrderedLogStore::Open(path, format, &err);
    ASSERT_NE(s, nullptr) << err;
    for (const char* k : {"a", "b", "c"}) {
        EXPECT_EQ(s->Get(k).value_or("<missing>"), std::string(100, k[0]));
    }
    std::remove(path.c_str());
}

}  // namespace

TEST(LogReadError, OrderedLogRefusesWhenTheFirstReadFails) {
    ExpectOrderedLogRefusesAndSurvives("ordered_first", 0);
}

TEST(LogReadError, OrderedLogRefusesWhenALaterReadFails) {
    ExpectOrderedLogRefusesAndSurvives("ordered_later", 200);
}

TEST(LogReadError, OrderedLogOfTheNewFormatRefusesToo) {
    ExpectOrderedLogRefusesAndSurvives("ordered_v2", 0, LogFormat::kV2);
    ExpectOrderedLogRefusesAndSurvives("ordered_v2", 200, LogFormat::kV2);
}

TEST(LogReadError, StateWalRefusesAndKeepsTheFile) {
    const std::string path = FreshPath("state_wal");
    const std::vector<uint8_t> blob(300, 0xB1);
    std::string err;
    {
        auto wal = StateWal::Open(path, &err);
        ASSERT_NE(wal, nullptr) << err;
        for (uint8_t i = 1; i <= 3; ++i) {
            ASSERT_TRUE(wal->Append(Key(i), StateIdentity{}, blob.data(), blob.size(), &err)) << err;
        }
    }
    const std::string before = Bytes(path);
    {
        BadDiskFrom bad(static_cast<off_t>(before.size() / 2));
        EXPECT_EQ(StateWal::Open(path, &err), nullptr);
    }
    EXPECT_NE(err.find(std::strerror(EIO)), std::string::npos) << err;
    EXPECT_EQ(Bytes(path), before);

    auto wal = StateWal::Open(path, &err);
    ASSERT_NE(wal, nullptr) << err;
    for (uint8_t i = 1; i <= 3; ++i) {
        std::vector<uint8_t> out;
        EXPECT_TRUE(wal->Get(Key(i), &out)) << "record " << int{i};
        EXPECT_EQ(out, blob);
    }
    std::remove(path.c_str());
}

namespace {
void WriteArtWal(const std::string& path) {
    prefix::ArtWal::Options o{};
    o.wal_path = path;
    std::string err;
    auto wal = prefix::ArtWal::Open(o, &err);
    ASSERT_NE(wal, nullptr) << err;
    for (uint8_t i = 1; i <= 3; ++i) {
        const std::vector<prefix::ChunkHash> p{Chunk(i)};
        wal->Insert(p, std::make_unique<prefix::LeafData>(), &err);
    }
}

void ExpectArtWalIntact(const std::string& path, const std::string& before) {
    EXPECT_EQ(Bytes(path), before);
    prefix::ArtWal::Options o{};
    o.wal_path = path;
    std::string err;
    auto wal = prefix::ArtWal::Open(o, &err);
    ASSERT_NE(wal, nullptr) << err;
    EXPECT_EQ(wal->records_replayed(), 3u);
}
}  // namespace

TEST(LogReadError, ArtWalRefusesAndKeepsTheFile) {
    const std::string path = FreshPath("art_wal");
    WriteArtWal(path);
    const std::string before = Bytes(path);
    prefix::ArtWal::Options o{};
    o.wal_path = path;
    std::string err;
    {
        BadDiskFrom bad(static_cast<off_t>(before.size() / 2));
        EXPECT_EQ(prefix::ArtWal::Open(o, &err), nullptr);
    }
    EXPECT_NE(err.find(std::strerror(EIO)), std::string::npos) << err;
    ExpectArtWalIntact(path, before);
    std::remove(path.c_str());
}

TEST(LogReadError, ArtWalRefusesAFileItMayNotRead) {
    if (::geteuid() == 0) GTEST_SKIP() << "root ignores file modes";
    const std::string path = FreshPath("art_wal_mode");
    WriteArtWal(path);
    const std::string before = Bytes(path);
    prefix::ArtWal::Options o{};
    o.wal_path = path;
    std::string err;
    ASSERT_EQ(::chmod(path.c_str(), 0200), 0);
    EXPECT_EQ(prefix::ArtWal::Open(o, &err), nullptr);
    ASSERT_EQ(::chmod(path.c_str(), 0600), 0);
    ExpectArtWalIntact(path, before);
    std::remove(path.c_str());
}
