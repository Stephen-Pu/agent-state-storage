// M2 — the two formats of the session log: what is written can be read back, and
// damage is told from an append that a crash cut off.
#include "session/log_format.h"

#include <gtest/gtest.h>
#include <cstdint>
#include <span>
#include <string>
#include <vector>

#include "../persist/log_damage.h"
#include "persist/crc32.h"

using kvcache::node::session::EncodeBatch;
using kvcache::node::session::EncodeFileHeader;
using kvcache::node::session::LogFormat;
using kvcache::node::session::LogHeader;
using kvcache::node::session::LogReader;
using kvcache::node::session::Mutation;
using Next  = LogReader::Next;
using Batch = std::vector<Mutation>;

namespace {

Mutation Put(std::string k, std::string v) { return {Mutation::kPut, std::move(k), std::move(v)}; }
Mutation Del(std::string k) { return {Mutation::kDel, std::move(k), {}}; }

std::string Show(const Batch& b) {
    std::string out;
    for (const auto& m : b) {
        out += (m.op == Mutation::kPut ? "+" : "-") + m.key + "=" + std::to_string(m.value.size()) + ":" + m.value + ";";
    }
    return out;
}

const std::vector<Batch> kBatches = {
    {Put("a", "1"), Put("b", std::string("\0bin\xff", 5))},
    {Del("a")},
    {Put("", "")},
    {Put("long", std::string(1217, 'x')), Del("b")},  // ends just before a block, so zeros follow
    {},
    {Put("c", std::string(300, 'y'))},
};

std::string Encode(LogFormat f, const std::vector<Batch>& batches, std::vector<std::size_t>* ends = nullptr) {
    std::string log = f == LogFormat::kV2 ? EncodeFileHeader(LogHeader{}) : "";
    uint64_t number = 1;
    for (const auto& b : batches) {
        log += EncodeBatch(f, number++, b, log.size());
        if (ends) ends->push_back(log.size());
    }
    return log;
}

std::span<const uint8_t> Bytes(const std::string& s) {
    return {reinterpret_cast<const uint8_t*>(s.data()), s.size()};
}

struct Result {
    std::string              open_error;
    std::vector<std::string> batches;
    Next                     end    = Next::kDamaged;
    std::size_t              offset = 0;
    std::string              why;
};
Result ReadAll(LogFormat f, const std::string& log) {
    Result r;
    auto   reader = LogReader::Open(f, "the.log", Bytes(log), &r.open_error);
    if (!reader) return r;
    Batch b;
    while ((r.end = reader->Read(&b)) == Next::kBatch) r.batches.push_back(Show(b));
    r.offset = reader->offset();
    r.why    = reader->why();
    return r;
}

class LogFormatTest : public ::testing::TestWithParam<LogFormat> {};
INSTANTIATE_TEST_SUITE_P(Formats, LogFormatTest, ::testing::Values(LogFormat::kV1, LogFormat::kV2),
                         [](const auto& i) { return std::string(i.param == LogFormat::kV1 ? "V1" : "V2"); });

}  // namespace

TEST_P(LogFormatTest, RoundTrip) {
    const std::string log = Encode(GetParam(), kBatches);
    const Result      r   = ReadAll(GetParam(), log);
    EXPECT_EQ(r.open_error, "");
    ASSERT_EQ(r.batches.size(), kBatches.size()) << r.why;
    for (std::size_t i = 0; i < kBatches.size(); ++i) EXPECT_TRUE(r.batches[i] == Show(kBatches[i])) << i;
    EXPECT_EQ(r.end, Next::kEnd);
    EXPECT_EQ(r.offset, log.size());
}

TEST(LogFormatV2, TheSampleHasZerosBetweenRecords) {
    std::vector<std::size_t> ends;
    const std::string log = Encode(LogFormat::kV2, kBatches, &ends);
    EXPECT_EQ(log[ends[3]], '\0');
}

// Written by the code of M1. Nodes that are not upgraded go on reading and
// writing these bytes.
TEST(LogFormatV1, IsTheOneOfM1) {
    const std::string hex = 
        "220000000200000001010000007801000000310101000000790100000032d3e8c2662300000002000000020100000078"
        "0000000001010000007a030000000062ffdb0d67d31500000001000000010000000000000000448b99c5";
    std::string log;
    for (std::size_t i = 0; i < hex.size(); i += 2) log.push_back(static_cast<char>(std::stoi(hex.substr(i, 2), nullptr, 16)));
    const std::vector<Batch> batches = {{Put("x", "1"), Put("y", "2")}, {Del("x"), Put("z", std::string("\0b\xff", 3))}, {Put("", "")}};
    EXPECT_TRUE(Encode(LogFormat::kV1, batches) == log);
    const Result r = ReadAll(LogFormat::kV1, log);
    ASSERT_EQ(r.batches.size(), 3u) << r.why;
    for (int i = 0; i < 3; ++i) EXPECT_EQ(r.batches[i], Show(batches[i]));
}

TEST_P(LogFormatTest, EveryCutOfTheLastRecordIsTorn) {
    for (std::size_t n = 1; n <= kBatches.size(); ++n) {
        std::vector<std::size_t> ends;
        const std::string log  = Encode(GetParam(), {kBatches.begin(), kBatches.begin() + n}, &ends);
        const std::size_t from = n == 1 ? (GetParam() == LogFormat::kV2 ? 64 : 0) : ends[n - 2];
        for (const auto& cut : kvcache::test::Unfinished(log, from)) {
            SCOPED_TRACE(std::to_string(n) + " records, " + std::to_string(cut.size()) + " of " + std::to_string(log.size()) + " bytes");
            const Result r = ReadAll(GetParam(), cut);
            ASSERT_EQ(r.end, Next::kTorn) << r.why;
            ASSERT_EQ(r.batches.size(), n - 1);
            ASSERT_EQ(r.offset, from);
        }
    }
}

// A record can start anywhere in a block, and a crash can leave out any block. Only if
// that is the one of the header can the record not be told from acknowledged ones that
// were wiped, so the log is not opened.
TEST(LogFormatV2, AnUnwrittenBlockIsTornWhereverTheRecordStarts) {
    int wiped = 0;
    for (std::size_t pad = 0; pad < 520; ++pad) {
        std::vector<std::size_t> ends;
        const std::string log = Encode(LogFormat::kV2, {{Put("p", std::string(pad, 'p'))}, {Put("k", std::string(900, 'v'))}}, &ends);
        const std::size_t header = log.find_first_not_of('\0', ends[0]);
        ASSERT_LE(header % 512, 512u - 32) << "the header is in two blocks";
        for (const auto& cut : kvcache::test::Unfinished(log, ends[0])) {
            const bool   only_header = cut.size() == log.size() && cut[header] == '\0' &&
                                     cut.find_first_not_of('\0', header) != std::string::npos;
            const Result r = ReadAll(LogFormat::kV2, cut);
            ASSERT_EQ(r.end, only_header ? Next::kDamaged : Next::kTorn) << "pad " << pad << ", " << cut.size() << " bytes: " << r.why;
            ASSERT_EQ(r.batches.size(), 1u);
            wiped += only_header;
        }
    }
    EXPECT_GT(wiped, 0);
}

// Whatever byte is damaged, no batch is missing without an error, and none is wrong.
TEST(LogFormatV2, EveryByteOfTheFileCounts) {
    const std::string log = Encode(LogFormat::kV2, kBatches);
    for (std::size_t i = 0; i < log.size(); ++i) {
        for (const int mask : {0x01, 0x80, 0xFF}) {
            std::string bad = log;
            bad[i]          = static_cast<char>(bad[i] ^ mask);
            const Result r  = ReadAll(LogFormat::kV2, bad);
            ASSERT_TRUE(!r.open_error.empty() || r.end == Next::kDamaged) << "byte " << i << " mask " << mask;
            for (std::size_t b = 0; b < r.batches.size(); ++b) ASSERT_TRUE(r.batches[b] == Show(kBatches[b])) << i;
            if (r.open_error.empty()) ASSERT_NE(r.why.find("the.log"), std::string::npos);
        }
    }
}

// The same wherever the last record starts, and if it holds nothing, like that of a
// compacted log.
TEST(LogFormatV2, EveryByteOfTheLastRecordCounts) {
    for (std::size_t pad = 0; pad < 512; ++pad) {
        for (const Batch& last : {Batch{}, Batch{Del("k")}}) {
            std::vector<std::size_t> ends;
            const std::string log = Encode(LogFormat::kV2, {{Put("p", std::string(pad, 'p'))}, last}, &ends);
            for (std::size_t i = ends[0]; i < log.size(); ++i) {
                std::string bad = log;
                bad[i]          = static_cast<char>(bad[i] ^ 0x04);
                ASSERT_EQ(ReadAll(LogFormat::kV2, bad).end, Next::kDamaged) << "pad " << pad << ", byte " << i - ends[0];
            }
        }
    }
}

// Only the last record can be one that was not written.
TEST(LogFormatV2, AWipedBlockBeforeOtherRecordsIsDamage) {
    const std::string log = Encode(LogFormat::kV2, {{Put("k", std::string(2000, 'v'))}, {Put("next", "1")}});
    for (std::size_t b = 0; b + 512 < log.size(); b += 512) {
        std::string bad = log;
        std::fill_n(bad.begin() + static_cast<std::ptrdiff_t>(b), 512, '\0');
        const Result r = ReadAll(LogFormat::kV2, bad);
        EXPECT_TRUE(!r.open_error.empty() || r.end == Next::kDamaged) << b;
        EXPECT_TRUE(r.batches.empty());
    }
}

// A kind of record that this version does not know must not be read as a batch.
TEST(LogFormatV2, AnUnknownTypeIsNotABatch) {
    std::string log = EncodeFileHeader(LogHeader{}), rec = EncodeBatch(LogFormat::kV2, 1, {Put("a", "1")}, log.size());
    rec[4] = 2;
    const uint32_t crc = kvcache::node::persist::Crc32(reinterpret_cast<const uint8_t*>(rec.data()), 28);
    for (int i = 0; i < 4; ++i) rec[28 + i] = static_cast<char>(crc >> (8 * i));
    const Result r = ReadAll(LogFormat::kV2, log + rec);
    EXPECT_EQ(r.end, Next::kDamaged);
    EXPECT_TRUE(r.batches.empty());
}

// A value can hold a piece of a log.
TEST(LogFormatV2, ACopyOfAnOlderRecordDoesNotFollow) {
    std::string log = EncodeFileHeader(LogHeader{});
    const std::string first = EncodeBatch(LogFormat::kV2, 1, {Put("a", "1")}, log.size());
    log += first;
    const std::size_t from = log.size();
    log += EncodeBatch(LogFormat::kV2, 2, {Put("copy", first)}, from);
    log.back() ^= 0x10;
    const Result r = ReadAll(LogFormat::kV2, log);
    ASSERT_EQ(r.end, Next::kDamaged);
    EXPECT_NE(r.why.find("cut the file to " + std::to_string(from) + " bytes"), std::string::npos) << r.why;
}

TEST(LogFormatV2, TheMessageSaysWhetherRecordsFollow) {
    std::vector<std::size_t> ends;
    const std::string log = Encode(LogFormat::kV2, kBatches, &ends);
    for (std::size_t n = 0; n < kBatches.size(); ++n) {
        const std::size_t end  = ends[n];
        const std::size_t from = n == 0 ? 64 : ends[n - 1];
        for (const std::size_t at : {end - 1, end - 38}) {  // in the content, in the header or what is before it
            if (at < from) continue;
            std::string bad = log;
            bad[at]         = static_cast<char>(bad[at] ^ 0x10);
            const Result r  = ReadAll(LogFormat::kV2, bad);
            ASSERT_EQ(r.end, Next::kDamaged);
            const bool last = n + 1 == kBatches.size();
            EXPECT_EQ(r.why.find("cut the file to " + std::to_string(from) + " bytes") != std::string::npos, last) << r.why;
            EXPECT_EQ(r.why.find("records may follow it") != std::string::npos, !last) << r.why;
        }
    }
}

TEST(LogFormatV2, AGapInTheNumbersIsDamage) {
    for (const uint64_t second : {uint64_t{1}, uint64_t{3}}) {
        std::string log = EncodeFileHeader(LogHeader{});
        log += EncodeBatch(LogFormat::kV2, 1, {Put("a", "1")}, log.size());
        log += EncodeBatch(LogFormat::kV2, second, {Put("b", "2")}, log.size());
        const Result r = ReadAll(LogFormat::kV2, log);
        EXPECT_EQ(r.end, Next::kDamaged) << second;
        EXPECT_EQ(r.batches.size(), 1u);
    }
}

TEST(LogFormatV2, TheHeaderIsReadBack) {
    LogHeader h;
    h.epoch = 7;
    std::string err;
    const std::string log = EncodeFileHeader(h);
    ASSERT_EQ(log.size(), 64u);
    auto r = LogReader::Open(LogFormat::kV2, "the.log", Bytes(log), &err);
    ASSERT_TRUE(r.has_value()) << err;
    EXPECT_EQ(r->header().epoch, 7u);
    EXPECT_EQ(r->next_number(), 1u);
}

// The header is on disk before the log gets its name. So a log without one has
// lost it, with all that came after.
TEST(LogFormatV2, AShortFileIsNotANewLog) {
    const std::string h = EncodeFileHeader(LogHeader{});
    for (std::size_t n = 0; n < h.size(); ++n) {
        for (const std::string& log : {h.substr(0, n), std::string(n, '\0')}) {
            EXPECT_NE(ReadAll(LogFormat::kV2, log).open_error, "") << n;
        }
    }
}

TEST(LogFormatV2, UnknownFeatureIsRefused) {
    LogHeader h;
    h.features = 0x4;
    EXPECT_NE(ReadAll(LogFormat::kV2, EncodeFileHeader(h)).open_error.find("newer version"), std::string::npos);
}

TEST(LogFormatV2, AReleaseRefusesALogOfADevelopmentVersion) {
    LogHeader dev, released;
    dev.dev      = true;
    released.dev = false;
    std::string err;
    for (const bool release_build : {false, true}) {
        EXPECT_EQ(LogReader::Open(LogFormat::kV2, "the.log", Bytes(EncodeFileHeader(dev)), &err, release_build).has_value(), !release_build);
        EXPECT_EQ(LogReader::Open(LogFormat::kV2, "the.log", Bytes(EncodeFileHeader(released)), &err, release_build).has_value(), release_build);
    }
}

TEST(LogFormat, EachRefusesTheOther) {
    const Result r2 = ReadAll(LogFormat::kV2, Encode(LogFormat::kV1, kBatches));
    EXPECT_NE(r2.open_error, "");
    // A node of M1 must not take the new log for an append that was cut off: it would
    // empty the file. Nor if the log has blocks of zeros.
    for (const bool dev : {false, true}) {
        LogHeader h;
        h.dev = dev;
        const std::string header = EncodeFileHeader(h);
        for (const std::string& rest : {std::string(), Encode(LogFormat::kV2, kBatches).substr(64),
                                        EncodeBatch(LogFormat::kV2, 1, {Put("zeros", std::string(5000, '\0'))}, 64),
                                        std::string(5000, '\0')}) {
            const Result r1 = ReadAll(LogFormat::kV1, header + rest);
            EXPECT_EQ(r1.end, Next::kDamaged) << rest.size();
            EXPECT_TRUE(r1.batches.empty());
        }
    }
}
