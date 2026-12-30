#include "ingest/mutable_buffer.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <string>
#include <thread>

#include "tier/tier_manager.h"

using namespace kvcache::node;

namespace {

std::unique_ptr<tier::TierManager> MakeTm(uint32_t slots = 4, uint64_t slot_bytes = 4096) {
    tier::TierManager::Options o;
    o.pinned.pool_bytes = slot_bytes * slots;
    o.pinned.slot_bytes = slot_bytes;
    o.pinned.use_mlock  = false;
    o.dram.capacity_bytes    = 1 << 20;
    o.dram.a1out_max_entries = 8;
    std::string err;
    auto t = tier::TierManager::Create(o, &err);
    if (!t) ADD_FAILURE() << err;
    return t;
}

}  // namespace

TEST(MutableBufferPoolTest, ReserveReleaseRoundTrip) {
    auto tm = MakeTm(4);
    ingest::MutableBufferPool::Options o;
    o.start_sweeper = false;
    ingest::MutableBufferPool pool(tm.get(), o);

    auto h1 = pool.Reserve();
    auto h2 = pool.Reserve();
    ASSERT_NE(h1, ingest::kInvalidIngestHandle);
    ASSERT_NE(h2, ingest::kInvalidIngestHandle);
    EXPECT_EQ(pool.ActiveCount(), 2u);
    EXPECT_TRUE(pool.GetSlot(h1).has_value());

    EXPECT_TRUE(pool.Release(h1));
    EXPECT_FALSE(pool.GetSlot(h1).has_value());
    EXPECT_TRUE(pool.Release(h2));
    EXPECT_EQ(pool.ActiveCount(), 0u);
}

TEST(MutableBufferPoolTest, ExhaustionReturnsInvalid) {
    auto tm = MakeTm(2);
    ingest::MutableBufferPool::Options o;
    o.start_sweeper = false;
    ingest::MutableBufferPool pool(tm.get(), o);
    auto h1 = pool.Reserve();
    auto h2 = pool.Reserve();
    auto h3 = pool.Reserve();
    EXPECT_NE(h1, ingest::kInvalidIngestHandle);
    EXPECT_NE(h2, ingest::kInvalidIngestHandle);
    EXPECT_EQ(h3, ingest::kInvalidIngestHandle);
    pool.Release(h1);
    pool.Release(h2);
}

TEST(MutableBufferPoolTest, RenewStartsTheTimeAgain) {
    auto tm = MakeTm(2);
    ingest::MutableBufferPool::Options o;
    o.start_sweeper = false;
    ingest::MutableBufferPool pool(tm.get(), o);
    const auto used = pool.Reserve(std::chrono::seconds(2));
    const auto idle = pool.Reserve(std::chrono::seconds(2));
    std::this_thread::sleep_for(std::chrono::milliseconds(1200));
    EXPECT_TRUE(pool.Renew(used));
    std::this_thread::sleep_for(std::chrono::milliseconds(1200));
    EXPECT_FALSE(pool.Renew(idle)) << "too late, although nothing has swept yet";
    EXPECT_FALSE(pool.Hold(idle).has_value());
    pool.SweepOnce();
    EXPECT_TRUE(pool.GetSlot(used).has_value());
    EXPECT_FALSE(pool.GetSlot(idle).has_value());
    EXPECT_EQ(pool.TakeExpired(), std::vector<ingest::IngestHandle>{idle});
    EXPECT_TRUE(pool.TakeExpired().empty());
}

// While a slot is being read for a seal, nobody else may get it.
TEST(MutableBufferPoolTest, HeldSlotDoesNotExpire) {
    auto tm = MakeTm(1);
    ingest::MutableBufferPool::Options o;
    o.start_sweeper = false;
    ingest::MutableBufferPool pool(tm.get(), o);
    const auto h = pool.Reserve(std::chrono::seconds(1));
    ASSERT_TRUE(pool.Hold(h).has_value());
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    pool.SweepOnce();
    EXPECT_EQ(pool.Reserve(), ingest::kInvalidIngestHandle);
    EXPECT_TRUE(pool.Release(h));
    EXPECT_NE(pool.Reserve(), ingest::kInvalidIngestHandle);
}

TEST(MutableBufferPoolTest, TtlSweeperReclaimsExpired) {
    auto tm = MakeTm(2);
    ingest::MutableBufferPool::Options o;
    o.start_sweeper = false;
    o.default_ttl   = std::chrono::seconds(0);  // immediate expiry
    ingest::MutableBufferPool pool(tm.get(), o);
    auto h = pool.Reserve();
    ASSERT_NE(h, ingest::kInvalidIngestHandle);
    EXPECT_EQ(pool.ActiveCount(), 1u);
    pool.SweepOnce();
    EXPECT_EQ(pool.ActiveCount(), 0u);
}

TEST(MutableBufferPoolTest, WriteStaysInItsSlot) {
    auto tm = MakeTm(2);
    ingest::MutableBufferPool::Options o;
    o.start_sweeper = false;
    ingest::MutableBufferPool pool(tm.get(), o);
    const auto h  = pool.Reserve();
    auto*      at = static_cast<char*>(pool.GetSlot(h)->addr);
    std::fill(at, at + 4096, '-');
    EXPECT_TRUE(pool.Write(h, 0, "ab", 2));
    EXPECT_TRUE(pool.Write(h, 4094, "yz", 2));
    EXPECT_FALSE(pool.Write(h, 4095, "yz", 2));
    EXPECT_FALSE(pool.Write(h, UINT64_MAX, "yz", 2));
    EXPECT_EQ(std::string(at, 4096), "ab" + std::string(4092, '-') + "yz");

    ASSERT_TRUE(pool.Hold(h));  // it is being sealed
    EXPECT_FALSE(pool.Write(h, 0, "cd", 2));
    EXPECT_TRUE(pool.Release(h));
    EXPECT_FALSE(pool.Write(h, 0, "cd", 2));
    EXPECT_EQ(std::string(at, 2), "ab");
}

TEST(MutableBufferPoolTest, WriteStartsTheTimeAgain) {
    auto tm = MakeTm(1);
    ingest::MutableBufferPool::Options o;
    o.start_sweeper = false;
    ingest::MutableBufferPool pool(tm.get(), o);
    const auto h = pool.Reserve(std::chrono::seconds(1));
    std::this_thread::sleep_for(std::chrono::milliseconds(600));
    EXPECT_TRUE(pool.Write(h, 0, "a", 1));
    std::this_thread::sleep_for(std::chrono::milliseconds(600));
    EXPECT_TRUE(pool.Write(h, 0, "a", 1));
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    EXPECT_FALSE(pool.Write(h, 0, "b", 1));
}

// One client gives its slot back while its bytes are still being copied. The
// next one must not get the slot before that has ended.
TEST(MutableBufferPoolTest, NobodyGetsASlotThatIsBeingWritten) {
    constexpr std::size_t kSlot = 8 << 20;
    auto                  tm    = MakeTm(1, kSlot);
    ingest::MutableBufferPool::Options o;
    o.start_sweeper = false;
    ingest::MutableBufferPool pool(tm.get(), o);
    const std::string         first(kSlot, 'a');
    int                       during = 0;
    for (int i = 0; i < 50; ++i) {
        const auto        h = pool.Reserve();
        std::atomic<bool> started{false};
        bool              written = false;
        std::thread       writer([&] {
            started = true;
            written = pool.Write(h, 0, first.data(), kSlot);
        });
        while (!started) {}
        std::this_thread::sleep_for(std::chrono::microseconds(50));
        EXPECT_TRUE(pool.Release(h));
        EXPECT_FALSE(pool.Release(h));
        auto next = pool.Reserve();
        if (next == ingest::kInvalidIngestHandle) ++during;
        while (next == ingest::kInvalidIngestHandle) next = pool.Reserve();
        auto* at = static_cast<char*>(pool.GetSlot(next)->addr);
        std::fill(at, at + kSlot, 'b');
        writer.join();
        EXPECT_EQ(std::count(at, at + kSlot, 'b'), static_cast<long>(kSlot)) << i;
        EXPECT_TRUE(pool.Release(next));
    }
    EXPECT_GT(during, 0) << "no write was under way when the slot was given back";
    EXPECT_EQ(pool.ActiveCount(), 0u);
}

// A slot that is being sealed does not change any more.
TEST(MutableBufferPoolTest, HoldAndWriteExcludeEachOther) {
    constexpr std::size_t kSlot = 8 << 20;
    auto                  tm    = MakeTm(1, kSlot);
    ingest::MutableBufferPool::Options o;
    o.start_sweeper = false;
    ingest::MutableBufferPool pool(tm.get(), o);
    const std::string         bytes(kSlot, 'a');
    int                       refused = 0;
    for (int i = 0; i < 50; ++i) {
        const auto h  = pool.Reserve();
        auto*      at = static_cast<char*>(pool.GetSlot(h)->addr);
        std::fill(at, at + kSlot, '-');
        std::atomic<bool> started{false};
        std::thread       writer([&] {
            started = true;
            pool.Write(h, 0, bytes.data(), kSlot);
        });
        while (!started) {}
        std::this_thread::sleep_for(std::chrono::microseconds(i));
        if (pool.Hold(h)) {
            const std::string held(at, kSlot);
            writer.join();
            EXPECT_EQ(std::string(at, kSlot) == held, true) << i;
        } else {
            ++refused;
            writer.join();
        }
        EXPECT_TRUE(pool.Release(h));
    }
    EXPECT_GT(refused, 0);
}
