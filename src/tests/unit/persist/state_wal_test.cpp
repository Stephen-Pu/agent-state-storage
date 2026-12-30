// Task 1 — StateWal: append-only B-state persistence (⑬ v0).
#include "persist/state_wal.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <gtest/gtest.h>
#include <cstdio>
#include <random>
#include <string>
#include <vector>

#include "log_damage.h"
#include "state_identity.h"
#include "tier/dram_tier.h"

using kvcache::common::SK_MEMORY;
using kvcache::common::StateIdentity;
using kvcache::node::persist::StateWal;
using kvcache::node::tier::DramKey;

namespace {
// Unique temp path per test; removed in the fixture teardown.
std::string TempWalPath(const char* tag) {
    return std::string("state_wal_test_") + tag + ".wal";
}
DramKey MakeKey(uint8_t seed) {
    DramKey k{};
    k.bytes[0] = seed;
    return k;
}
StateIdentity MakeId(uint8_t seed) {
    StateIdentity id{};
    id.version    = 2;
    id.state_kind = SK_MEMORY;
    id.content_hash[0] = seed;
    return id;
}
off_t FileSize(const std::string& path) {
    struct stat st {};
    return ::stat(path.c_str(), &st) == 0 ? st.st_size : -1;
}
// Write a log with `n` records and return where each one starts, and the end.
std::vector<off_t> WriteLog(const std::string& path, int n) {
    std::remove(path.c_str());
    std::string err;
    auto wal = StateWal::Open(path, &err);
    std::vector<off_t> at{0};
    for (int i = 1; wal && i <= n; ++i) {
        const std::vector<uint8_t> blob(100, static_cast<uint8_t>(i));
        EXPECT_TRUE(wal->Append(MakeKey(i), MakeId(i), blob.data(), blob.size(), &err)) << err;
        at.push_back(FileSize(path));
    }
    return at;
}
void Overwrite(const std::string& path, off_t at, uint8_t byte) {
    const int fd = ::open(path.c_str(), O_WRONLY);
    ASSERT_GE(fd, 0);
    EXPECT_EQ(::pwrite(fd, &byte, 1, at), 1);
    ::close(fd);
}
}  // namespace

TEST(StateWal, AppendThenGetRoundTrips) {
    const std::string path = TempWalPath("roundtrip");
    std::remove(path.c_str());

    std::string err;
    auto wal = StateWal::Open(path, &err);
    ASSERT_NE(wal, nullptr) << err;

    std::vector<uint8_t> blob(64, 0xB1);
    ASSERT_TRUE(wal->Append(MakeKey(1), MakeId(1), blob.data(), blob.size(), &err)) << err;

    std::vector<uint8_t> out;
    ASSERT_TRUE(wal->Get(MakeKey(1), &out));
    EXPECT_EQ(out, blob);
    EXPECT_FALSE(wal->Get(MakeKey(2), &out));  // absent key
    EXPECT_EQ(wal->Size(), 1u);

    std::remove(path.c_str());
}

TEST(StateWal, ReopenReplaysCommittedRecords) {
    const std::string path = TempWalPath("replay");
    std::remove(path.c_str());
    std::vector<uint8_t> a(16, 0xAA), b(32, 0xBB);
    {
        std::string err;
        auto wal = StateWal::Open(path, &err);
        ASSERT_NE(wal, nullptr) << err;
        ASSERT_TRUE(wal->Append(MakeKey(1), MakeId(1), a.data(), a.size(), &err)) << err;
        ASSERT_TRUE(wal->Append(MakeKey(2), MakeId(2), b.data(), b.size(), &err)) << err;
    }  // wal closed → simulates process exit
    std::string err;
    auto wal2 = StateWal::Open(path, &err);
    ASSERT_NE(wal2, nullptr) << err;
    EXPECT_EQ(wal2->Size(), 2u);
    std::vector<uint8_t> out;
    ASSERT_TRUE(wal2->Get(MakeKey(1), &out)); EXPECT_EQ(out, a);
    ASSERT_TRUE(wal2->Get(MakeKey(2), &out)); EXPECT_EQ(out, b);
    std::remove(path.c_str());
}

TEST(StateWal, TornTailRecordIsTruncatedOnReplay) {
    const std::string path = TempWalPath("torn");
    std::remove(path.c_str());
    std::vector<uint8_t> a(16, 0xAA);
    {
        std::string err;
        auto wal = StateWal::Open(path, &err);
        ASSERT_NE(wal, nullptr) << err;
        ASSERT_TRUE(wal->Append(MakeKey(1), MakeId(1), a.data(), a.size(), &err)) << err;
    }
    // Corrupt the file by appending a garbage partial record (a bogus length
    // prefix claiming more bytes than follow).
    int fd = ::open(path.c_str(), O_WRONLY | O_APPEND);
    ASSERT_GE(fd, 0);
    const uint8_t junk[8] = {0xFF, 0xFF, 0x00, 0x00, 0x01, 0x02, 0x03, 0x04};
    ASSERT_EQ(::write(fd, junk, sizeof(junk)), static_cast<ssize_t>(sizeof(junk)));
    ::close(fd);

    std::string err;
    auto wal2 = StateWal::Open(path, &err);
    ASSERT_NE(wal2, nullptr) << err;
    EXPECT_EQ(wal2->Size(), 1u);              // torn tail dropped, first record kept
    std::vector<uint8_t> out;
    ASSERT_TRUE(wal2->Get(MakeKey(1), &out)); EXPECT_EQ(out, a);
    // A fresh append after truncation must still round-trip.
    std::vector<uint8_t> c(8, 0xCC);
    ASSERT_TRUE(wal2->Append(MakeKey(3), MakeId(3), c.data(), c.size(), &err)) << err;
    ASSERT_TRUE(wal2->Get(MakeKey(3), &out)); EXPECT_EQ(out, c);
    std::remove(path.c_str());
}

// Everything after a damaged record was acknowledged and cannot be made again.
TEST(StateWal, DamageBeforeTheLastRecordRefusesToOpen) {
    const std::string path = TempWalPath("midcorrupt");
    const std::vector<off_t> at = WriteLog(path, 3);
    Overwrite(path, at[2] - 10, 0xEE);  // the blob of the second record
    std::string err;
    EXPECT_EQ(StateWal::Open(path, &err), nullptr);
    EXPECT_NE(err.find("corrupt at offset " + std::to_string(at[1])), std::string::npos) << err;
    EXPECT_EQ(FileSize(path), at[3]);  // nothing truncated
    std::remove(path.c_str());
}

// The content of a record with a damaged length is still whole.
TEST(StateWal, DamagedLengthLosesNothing) {
    const std::string path = TempWalPath("badlength");
    struct { const char* what; off_t offset; uint8_t byte; } const cases[] = {
        {"points past the end", 3, 0x40},
        {"points into the next record", 0, 0xFF},
        {"too short for a record", 1, 0x00},
    };
    for (const auto& c : cases) {
        for (const int damaged : {0, 1, 2}) {
            SCOPED_TRACE(std::string(c.what) + ", record " + std::to_string(damaged));
            const std::vector<off_t> at = WriteLog(path, 3);
            Overwrite(path, at[damaged] + c.offset, c.byte);
            std::string err;
            auto wal = StateWal::Open(path, &err);
            ASSERT_NE(wal, nullptr) << err;
            EXPECT_EQ(wal->Size(), 3u);
            EXPECT_EQ(FileSize(path), at[3]);
        }
    }
    std::remove(path.c_str());
}

// A crash during the last append. That record was not acknowledged.
TEST(StateWal, UnfinishedLastRecordIsDropped) {
    const std::string path = TempWalPath("unfinished");
    const std::vector<off_t> at = WriteLog(path, 5);
    const std::string whole = kvcache::test::ReadLog(path);
    int n = 0;
    for (const std::string& log : kvcache::test::Unfinished(whole, static_cast<std::size_t>(at[4]))) {
        SCOPED_TRACE("case " + std::to_string(n++));
        kvcache::test::WriteLog(path, log);
        std::string err;
        auto wal = StateWal::Open(path, &err);
        ASSERT_NE(wal, nullptr) << err;
        EXPECT_EQ(wal->Size(), 4u);
        EXPECT_EQ(FileSize(path), at[4]);
    }
    EXPECT_GT(n, 250);
    std::remove(path.c_str());
}

// Open gives every record back, or refuses and leaves the file as it is.
TEST(StateWal, OneDamagedByteOrBlockLosesNoRecord) {
    const std::string path = TempWalPath("damage");
    WriteLog(path, 5);
    const std::string whole = kvcache::test::ReadLog(path);
    auto check = [&](const std::string& log) {
        kvcache::test::WriteLog(path, log);
        std::string err;
        auto wal = StateWal::Open(path, &err);
        if (wal == nullptr) {
            EXPECT_NE(err.find(path), std::string::npos) << err;
        } else {
            EXPECT_EQ(wal->Size(), 5u);
        }
        EXPECT_TRUE(kvcache::test::ReadLog(path) == log) << "the file changed";
    };
    for (std::size_t i = 0; i < whole.size(); ++i) {
        for (const char mask : {'\x01', '\x80', '\xFF'}) {
            SCOPED_TRACE("byte " + std::to_string(i));
            std::string log = whole;
            log[i] ^= mask;
            check(log);
            if (HasFailure()) return;
        }
    }
    std::mt19937 rng(1);
    for (std::size_t b = 0; b < whole.size(); b += 512) {
        for (int round = 0; round < 1000; ++round) {
            SCOPED_TRACE("block at " + std::to_string(b) + ", round " + std::to_string(round));
            std::string log = whole;
            for (std::size_t i = b; i < std::min(b + 512, log.size()); ++i) log[i] = static_cast<char>(rng());
            check(log);
            if (HasFailure()) return;
        }
    }
    std::remove(path.c_str());
}
