// Concurrent stress test for ArtIndex epoch-based lock-free reads.
//
// Spawns one writer thread that continuously Insert/Remove leaves on a
// rotating set of paths, plus N reader threads that continuously Lookup
// random paths. The test passes if:
//   * Readers never crash (no UAF, no nullptr-deref on retired leaves)
//   * Writer never crashes (no concurrent-modification corruption)
//   * Eventual reclamation frees retired nodes (PendingRetires eventually
//     drops near zero after writers stop)
//
// This validates the epoch contract: a reader's leaf pointer stays valid
// for the lifetime of its EpochGuard, even if the writer concurrently
// removes / replaces that leaf.
#include "prefix/art_index.h"
#include "prefix/lpm.h"

#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <random>
#include <thread>
#include <vector>

using kvcache::node::prefix::ArtIndex;
using kvcache::node::prefix::ChunkHash;
using kvcache::node::prefix::LeafData;

namespace {
ChunkHash MakeHash(uint8_t a, uint8_t b = 0) {
    ChunkHash h{};
    h[0] = a; h[1] = b;
    return h;
}
std::unique_ptr<LeafData> MakeLeaf(uint64_t bytes) {
    auto l = std::make_unique<LeafData>();
    l->bytes_total = bytes;
    return l;
}
}  // namespace

TEST(ArtConcurrentTest, ReadersAndWriterDoNotCrash) {
    ArtIndex art;

    // Pre-populate so readers have something to find from t=0.
    for (uint8_t i = 0; i < 32; ++i) {
        std::vector<ChunkHash> p{MakeHash(i)};
        art.Insert({p.data(), p.size()}, MakeLeaf(static_cast<uint64_t>(i) + 1));
    }

    std::atomic<bool> stop{false};
    std::atomic<uint64_t> reader_ops{0};
    std::atomic<uint64_t> writer_ops{0};
    std::atomic<uint64_t> hits{0};

    // 4 reader threads, doing constant lookups.
    constexpr int kReaders = 4;
    std::vector<std::thread> readers;
    for (int t = 0; t < kReaders; ++t) {
        readers.emplace_back([&, t] {
            std::mt19937 rng(static_cast<uint32_t>(t) * 7919u + 1);
            while (!stop.load(std::memory_order_acquire)) {
                const uint8_t k = static_cast<uint8_t>(rng() & 0x1F);  // 0..31
                std::vector<ChunkHash> path{MakeHash(k)};
                auto g = art.EnterRead();
                auto r = art.Lookup({path.data(), path.size()}, g);
                if (r.leaf) {
                    // Read a field — if the leaf was freed, ASAN/MSAN would
                    // crash here. Without those, dereferencing a retired
                    // pointer is still UB, so we touch it to maximise the
                    // chance of catching breakage in stress.
                    (void)r.leaf->bytes_total;
                    hits.fetch_add(1, std::memory_order_relaxed);
                }
                reader_ops.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    // 1 writer thread doing Insert/Remove on the same key range.
    std::thread writer([&] {
        std::mt19937 rng(424242u);
        while (!stop.load(std::memory_order_acquire)) {
            const uint8_t k = static_cast<uint8_t>(rng() & 0x1F);
            std::vector<ChunkHash> path{MakeHash(k)};
            if (rng() & 1) {
                art.Insert({path.data(), path.size()}, MakeLeaf(rng()));
            } else {
                art.Remove({path.data(), path.size()});
            }
            writer_ops.fetch_add(1, std::memory_order_relaxed);
        }
    });

    // Let it run for 300 ms — that's plenty for any UAF / data race to
    // surface in a stress run.
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    stop.store(true, std::memory_order_release);

    for (auto& r : readers) r.join();
    writer.join();

    // Sanity: each role did real work.
    EXPECT_GT(reader_ops.load(), 1000u);
    EXPECT_GT(writer_ops.load(), 100u);
    EXPECT_GT(hits.load(), 0u);

    // After workers stop, retired items should eventually drain. Force a
    // few reclaim passes — at this point all readers have exited their
    // guards so MinActiveEpoch is kQuiescent, every retired tag is
    // strictly less, and reclamation should empty the list.
    art.RunReclaim();
    art.RunReclaim();
    EXPECT_EQ(art.epoch_manager().PendingRetires(), 0u);
}

TEST(ArtConcurrentTest, ReaderHoldingLeafIsSafeAcrossWriterRemove) {
    // Targeted test: reader Lookup-and-Hold, writer concurrently Remove
    // (same path), reader continues to dereference the leaf pointer
    // safely until its guard expires.
    ArtIndex art;
    std::vector<ChunkHash> path{MakeHash(7)};
    art.Insert({path.data(), path.size()}, MakeLeaf(123));

    // Reader: enter guard, lookup, capture pointer.
    auto g = art.EnterRead();
    auto r = art.Lookup({path.data(), path.size()}, g);
    ASSERT_NE(r.leaf, nullptr);
    LeafData* held = r.leaf;
    EXPECT_EQ(held->bytes_total, 123u);

    // Writer: removes the path. The leaf is retired.
    EXPECT_TRUE(art.Remove({path.data(), path.size()}));
    EXPECT_EQ(art.LeafCount(), 0u);

    // Reader can still dereference `held` because the EpochGuard is alive.
    EXPECT_EQ(held->bytes_total, 123u);
    EXPECT_EQ(art.epoch_manager().PendingRetires(), 1u);

    // Reclaim attempt while guard still alive must NOT free.
    EXPECT_EQ(art.RunReclaim(), 0u);
    EXPECT_EQ(held->bytes_total, 123u);  // still valid

    // After guard goes out of scope (end of test), reclaim will succeed.
    // We test that explicitly here by tearing down the guard.
    g = ArtIndex::ReaderGuard{};  // assign default-constructed — releases epoch
    EXPECT_EQ(art.RunReclaim(), 1u);
}

// A prefix that is in the index stays findable while others change around it.
class StaysFindable : public ::testing::Test {
   protected:
    using Path = std::vector<ChunkHash>;

    // Looks `path` up on several threads while `write` runs `rounds` times.
    template <class F>
    void Run(const Path& path, int rounds, F write) {
        std::atomic<bool>        stop{false};
        std::atomic<uint64_t>    lookups{0}, missed{0};
        std::vector<std::thread> readers;
        for (int t = 0; t < 4; ++t) {
            readers.emplace_back([&] {
                while (!stop) {
                    auto g = art_.EnterRead();
                    const auto r = art_.Lookup({path.data(), path.size()}, g);
                    if (!r.leaf || r.leaf->bytes_total != 7) ++missed;
                    ++lookups;
                }
            });
        }
        for (int i = 0; i < rounds; ++i) write(i);
        stop = true;
        for (auto& r : readers) r.join();
        EXPECT_EQ(missed, 0u) << "of " << lookups << " lookups";
    }
    void Insert(const Path& p, uint64_t bytes) { art_.Insert({p.data(), p.size()}, MakeLeaf(bytes)); }

    ArtIndex art_;
};

TEST_F(StaysFindable, WhileALongerPrefixIsAdded) {
    // Only the first longer prefix changes the entry, so take a new one each time.
    std::atomic<int>         round{0};
    std::atomic<bool>        stop{false};
    std::atomic<uint64_t>    missed{0};
    constexpr int            kRounds = 20000;
    auto path = [](int i) { return Path{MakeHash(static_cast<uint8_t>(i), static_cast<uint8_t>(i >> 8))}; };
    Insert(path(0), 7);
    std::vector<std::thread> readers;
    for (int t = 0; t < 4; ++t) {
        readers.emplace_back([&] {
            while (!stop) {
                const Path p = path(round);
                auto g = art_.EnterRead();
                const auto r = art_.Lookup({p.data(), p.size()}, g);
                if (!r.leaf || r.leaf->bytes_total != 7) ++missed;
            }
        });
    }
    for (int i = 0; i < kRounds; ++i) {
        Path longer = path(i);
        longer.push_back(MakeHash(1));
        Insert(longer, 8);
        if (i + 1 < kRounds) {
            Insert(path(i + 1), 7);
            round = i + 1;
        }
    }
    stop = true;
    for (auto& r : readers) r.join();
    EXPECT_EQ(missed, 0u);
}

// Prefixes whose hashes begin with the same byte are in one list.
TEST_F(StaysFindable, WhileANeighbourIsReplaced) {
    Insert({MakeHash(1, 1)}, 5);
    Insert({MakeHash(1, 2)}, 7);
    Run({MakeHash(1, 2)}, 100000, [&](int) { Insert({MakeHash(1, 1)}, 5); });
}

TEST_F(StaysFindable, WhileOthersComeAndGo) {
    Insert({MakeHash(2)}, 7);
    Run({MakeHash(2)}, 50000, [&](int i) {
        const Path p{MakeHash(1), MakeHash(static_cast<uint8_t>(i))};
        if (i % 3 == 2) art_.Remove({p.data(), p.size()});
        else Insert(p, 5);
    });
}

// What has been replaced is freed by the writes that follow, but not while a
// reader from before is still there.
TEST_F(StaysFindable, AndMemoryDoesNotGrow) {
    const Path  p{MakeHash(1)};
    const auto& pending = art_.epoch_manager();
    Insert(p, 7);
    {
        auto        g     = art_.EnterRead();
        const auto* first = art_.LookupByPath({p.data(), p.size()}, g);
        ASSERT_NE(first, nullptr);
        for (int i = 0; i < 4096; ++i) Insert(p, 8);
        EXPECT_EQ(pending.PendingRetires(), 4096u);
        EXPECT_EQ(first->bytes_total, 7u);
    }
    for (int i = 0; i < 64; ++i) Insert(p, 9);
    EXPECT_LT(pending.PendingRetires(), 64u);
    art_.RunReclaim();
    EXPECT_EQ(pending.PendingRetires(), 0u);
}

// Reclaiming at any moment must not free what a reader can see.
TEST_F(StaysFindable, WhileMemoryIsReclaimed) {
    std::atomic<bool> stop{false};
    std::thread       reclaim([&] {
        while (!stop) art_.RunReclaim();
    });
    Insert({MakeHash(1)}, 7);
    Run({MakeHash(1)}, 100000, [&](int) { Insert({MakeHash(1)}, 7); });
    stop = true;
    reclaim.join();
}
