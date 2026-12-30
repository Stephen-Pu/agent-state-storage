// What a node object keeps for a write, and which reads it answers with it.
#include "headless_node.h"

#include <gtest/gtest.h>

#include <sys/resource.h>
#include <unistd.h>

#include <chrono>
#include <csignal>
#include <cstring>
#include <filesystem>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "kvcache/kv_errors.h"

using kvcache::abi::HeadlessNode;

namespace {
constexpr std::size_t kBytes = 4096;

class KvEntries : public ::testing::Test {
   protected:
    // Memory for `values` values; a new one may use a quarter of it.
    void Start(std::size_t values, const std::string& index_log = "") {
        HeadlessNode::Options o;
        o.art_wal_path             = index_log;
        o.tier.pinned.pool_bytes   = 64 * kBytes;
        o.tier.pinned.slot_bytes   = kBytes;
        o.tier.pinned.use_mlock    = false;
        o.tier.dram.capacity_bytes = values * kBytes;
        std::string err;
        HeadlessNode::Shutdown();
        node_ = HeadlessNode::GetOrCreate(o, &err);
        ASSERT_NE(node_, nullptr) << err;
    }
    void TearDown() override { HeadlessNode::Shutdown(); }

    static std::vector<uint32_t> Tokens(uint32_t first) {
        std::vector<uint32_t> t(32);
        for (uint32_t i = 0; i < t.size(); ++i) t[i] = first + i;
        return t;
    }
    static kv_locator_t Locator(uint8_t tenant, uint32_t prefix) {
        kv_locator_t l{};
        l.version = 1;
        std::memset(l.tenant_id, tenant, sizeof(l.tenant_id));
        l.model_id_hash = 77;
        std::memcpy(l.prefix_hash, &prefix, sizeof(prefix));
        return l;
    }
    int Write(const kv_locator_t& l, uint32_t first_token, uint8_t value) {
        kv_handle_t      h = 0;
        kv_buffer_desc_t slot{};
        if (int rc = node_->Reserve(&l, kBytes, l.tenant_id[0], 77, &h, &slot); rc != KV_OK) {
            return rc;
        }
        std::memset(slot.addr, value, kBytes);
        if (int rc = node_->Publish(h, {}, kBytes); rc != KV_OK) return rc;
        const auto tokens = Tokens(first_token);
        return node_->Seal(h, tokens.data(), tokens.size());
    }
    // 0: no such entry.
    kv_handle_t Find(uint8_t tenant, uint32_t first_token) {
        kv_locator_t meta{};
        kv_handle_t  h       = 0;
        uint32_t     matched = 0;
        const auto   tokens  = Tokens(first_token);
        return node_->Lookup("", tenant, 77, tokens.data(), tokens.size(), &meta, &h, &matched) ==
                       KV_OK
                   ? h
                   : 0;
    }
    // The value, or -1 if there is none.
    int Read(kv_handle_t h) {
        std::vector<uint8_t> d(kBytes);
        kv_buffer_desc_t     dst{};
        dst.addr = d.data();
        dst.len  = d.size();
        kv_completion_t done{};
        if (node_->Fetch(h, 0, nullptr, 0, dst, &done) != KV_OK) return -1;
        for (uint8_t b : d) EXPECT_EQ(b, d[0]);
        return d[0];
    }
    HeadlessNode* node_ = nullptr;
};

// The prefix hash comes from the client, so nobody may be able to choose one
// that leads to the data of somebody else.
TEST_F(KvEntries, TenantCannotReachAnothersDataWithAMadeUpPrefix) {
    Start(64);
    const auto victim = Locator(0xA1, 5);
    ASSERT_EQ(Write(victim, 100, 1), KV_OK);
    auto made_up = Locator(0xB2, 5);
    for (std::size_t i = 0; i < sizeof(made_up.prefix_hash); ++i) {
        made_up.prefix_hash[i] =
            victim.prefix_hash[i] ^ victim.tenant_id[i] ^ made_up.tenant_id[i];
    }
    ASSERT_EQ(Write(made_up, 100, 2), KV_OK);
    EXPECT_EQ(Read(Find(0xA1, 100)), 1);
    EXPECT_EQ(Read(Find(0xB2, 100)), 2);
}

TEST_F(KvEntries, EveryPartOfTheIdentityCounts) {
    Start(64);
    std::vector<kv_locator_t> all(10, Locator(0xA1, 5));
    all[1].tenant_id[15] ^= 1;
    all[2].model_id_hash ^= 1;
    all[3].prefix_hash[15] ^= 1;
    all[4].range.layer_start = 1;
    all[5].range.layer_count = 1;
    all[6].range.head_start  = 1;
    all[7].range.head_count  = 1;
    all[8].range.token_start = 1;
    all[9].range.token_count = 1;
    for (uint8_t i = 0; i < all.size(); ++i) ASSERT_EQ(Write(all[i], 1000 * i, i), KV_OK);
    for (uint8_t i = 0; i < all.size(); ++i) {
        EXPECT_EQ(Read(Find(all[i].tenant_id[0], 1000 * i)), i);
        all[i].flags   = 9;  // not part of it
        all[i].version = 9;
        HeadlessNode::ReplicaChunk copy;
        ASSERT_EQ(node_->ReplicaFetch(all[i], &copy), KV_OK);
        EXPECT_EQ(copy.bytes, std::vector<uint8_t>(kBytes, i));
    }
}

// Layers 0 to 15 and layers 16 to 31 of a prefix are different data.
TEST_F(KvEntries, RangesOfAPrefixAreDifferentData) {
    Start(64);
    auto lower = Locator(0xA1, 5), upper = lower;
    lower.range.layer_count = upper.range.layer_count = 16;
    upper.range.layer_start                           = 16;
    ASSERT_EQ(Write(lower, 100, 1), KV_OK);
    const auto h = Find(0xA1, 100);
    ASSERT_NE(h, 0u);
    ASSERT_EQ(Write(upper, 100, 2), KV_OK);
    EXPECT_EQ(Read(h), 1);
    EXPECT_EQ(Read(Find(0xA1, 100)), 2);
    // The lower layers are older, so they go first. The others must stay.
    node_->Release(h);
    Start(8);
    ASSERT_EQ(Write(lower, 100, 1), KV_OK);
    ASSERT_EQ(Write(upper, 100, 2), KV_OK);
    ASSERT_EQ(Write(Locator(0xA1, 6), 200, 3), KV_OK);
    EXPECT_EQ(Read(Find(0xA1, 100)), 2);
}

// An entry is read as a whole. Whoever asks for another part must not get this
// one instead.
TEST_F(KvEntries, FetchDoesNotPassOnePartOffAsAnother) {
    Start(64);
    auto upper              = Locator(0xA1, 5);
    upper.range.layer_start = upper.range.layer_count = 16;
    ASSERT_EQ(Write(upper, 100, 2), KV_OK);
    const auto h     = Find(0xA1, 100);
    auto       fetch = [&](std::vector<kv_range_t> ranges) {
        std::vector<uint8_t> d(kBytes);
        kv_buffer_desc_t     dst{};
        dst.addr = d.data();
        dst.len  = d.size();
        kv_completion_t done{};
        const int       rc = node_->Fetch(h, 0, ranges.data(), ranges.size(), dst, &done);
        EXPECT_EQ(d[0], rc == KV_OK ? 2 : 0);
        return rc;
    };
    auto lower        = upper.range, fewer = upper.range;
    lower.layer_start = 0;
    fewer.token_count = 8;
    EXPECT_EQ(fetch({}), KV_OK);
    EXPECT_EQ(fetch({upper.range}), KV_OK);
    EXPECT_EQ(fetch({lower}), KV_E_INVAL);
    EXPECT_EQ(fetch({fewer}), KV_E_INVAL);
    EXPECT_EQ(fetch({upper.range, lower}), KV_E_INVAL);
}

// Memory for a few values, so many are evicted while they are being written.
TEST_F(KvEntries, NoneIsLeftWithoutData) {
    Start(4);
    constexpr uint32_t       kThreads = 8, kEach = 2000;
    std::vector<std::thread> writers;
    for (uint32_t t = 0; t < kThreads; ++t) {
        writers.emplace_back([&, t] {
            for (uint32_t id = t * kEach; id < (t + 1) * kEach; ++id) {
                EXPECT_EQ(Write(Locator(0xA1, id), 1000 * (id + 1), 1), KV_OK);
            }
        });
    }
    for (auto& w : writers) w.join();
    int found = 0, empty = 0;
    for (uint32_t id = 0; id < kThreads * kEach; ++id) {
        const auto h = Find(0xA1, 1000 * (id + 1));
        if (!h) continue;
        ++found;
        if (Read(h) < 0) ++empty;
        node_->Release(h);
    }
    EXPECT_GT(found, 0);
    EXPECT_EQ(empty, 0) << "of " << found << " entries";
}

// Routing goes by these events, so they must add up to what is there.
TEST_F(KvEntries, EventsTellWhatIsThere) {
    Start(4);
    struct Seen {
        std::mutex              mu;
        std::map<uint32_t, int> there;
        int                     before_add = 0;
    } seen;
    const auto sub = node_->SubscribeEvents(
        [](const kv_event_t* e, void* user) {
            auto&           s = *static_cast<Seen*>(user);
            std::lock_guard lk(s.mu);
            uint32_t        id;
            std::memcpy(&id, e->locator.prefix_hash, sizeof(id));
            if (e->type == KV_EVENT_ADD) ++s.there[id];
            if (e->type == KV_EVENT_EVICT && --s.there[id] < 0) ++s.before_add;
        },
        &seen);
    constexpr uint32_t       kThreads = 8, kEach = 100;
    std::vector<std::thread> writers;
    for (uint32_t t = 0; t < kThreads; ++t) {
        writers.emplace_back([&, t] {
            for (uint32_t id = t * kEach; id < (t + 1) * kEach; ++id) {
                Write(Locator(0xA1, id), 1000 * (id + 1), 1);
                std::this_thread::sleep_for(std::chrono::microseconds(100));
            }
        });
    }
    for (auto& w : writers) w.join();
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    node_->UnsubscribeEvents(sub);
    EXPECT_EQ(seen.before_add, 0);
    for (uint32_t id = 0; id < kThreads * kEach; ++id) {
        const auto h = Find(0xA1, 1000 * (id + 1));
        EXPECT_EQ(seen.there[id], h ? 1 : 0) << id;
        if (h) node_->Release(h);
    }
}

// A write that failed must not be readable, not even through an older entry.
TEST_F(KvEntries, FailedWriteCannotBeRead) {
    const auto log = std::filesystem::temp_directory_path() /
                     ("kv_entries_" + std::to_string(::getpid()) + ".wal");
    std::filesystem::remove(log);
    Start(64, log.string());
    ASSERT_EQ(Write(Locator(0xA1, 5), 100, 1), KV_OK);
    const auto h = Find(0xA1, 100);
    ASSERT_EQ(Read(h), 1);

    struct rlimit before {};
    ASSERT_EQ(::getrlimit(RLIMIT_FSIZE, &before), 0);
    const auto    old_handler = std::signal(SIGXFSZ, SIG_IGN);
    struct rlimit full        = before;
    full.rlim_cur             = std::filesystem::file_size(log);  // no byte more
    ASSERT_EQ(::setrlimit(RLIMIT_FSIZE, &full), 0);
    const int again = Write(Locator(0xA1, 5), 100, 2);
    const int other = Write(Locator(0xA1, 6), 5000, 3);
    ::setrlimit(RLIMIT_FSIZE, &before);
    std::signal(SIGXFSZ, old_handler);

    EXPECT_NE(again, KV_OK);
    EXPECT_NE(other, KV_OK);
    EXPECT_NE(Read(h), 2);
    EXPECT_EQ(Find(0xA1, 5000), 0u);
    if (const auto now = Find(0xA1, 100)) EXPECT_EQ(Read(now), 1);
    HeadlessNode::ReplicaChunk copy;
    EXPECT_NE(node_->ReplicaFetch(Locator(0xA1, 6), &copy), KV_OK);

    EXPECT_EQ(Write(Locator(0xA1, 5), 100, 4), KV_OK) << "works again afterwards";
    EXPECT_EQ(Read(Find(0xA1, 100)), 4);
    HeadlessNode::Shutdown();
    std::filesystem::remove(log);
}

// Nothing was written, so there is nothing to find.
TEST_F(KvEntries, EmptyWriteLeavesNoEntry) {
    Start(64);
    const auto       l = Locator(0xA1, 5);
    kv_handle_t      h = 0;
    kv_buffer_desc_t slot{};
    ASSERT_EQ(node_->Reserve(&l, kBytes, 0xA1, 77, &h, &slot), KV_OK);
    const auto tokens = Tokens(100);
    node_->Seal(h, tokens.data(), tokens.size());
    EXPECT_EQ(Find(0xA1, 100), 0u);
}
}  // namespace
