// A reserved slot goes to somebody else when it is not used for its ttl. Whoever
// had it before must be told, and must not reach the new owner's data.
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <thread>
#include <vector>

#include "kvcache/kv_abi.h"

class ReservationTtl : public ::testing::Test {
   protected:
    static constexpr std::size_t kBytes = 4096;

    void SetUp() override {
        kv_ctx_config_t cfg{};
        cfg.abi_version = KVCACHE_ABI_VERSION;
        cfg.tenant_id   = "t";
        cfg.model_id    = ::testing::UnitTest::GetInstance()->current_test_info()->name();
        ASSERT_EQ(kv_ctx_open(&cfg, &ctx_), KV_OK);
    }
    void TearDown() override {
        for (kv_handle_t h : open_) kv_release(ctx_, h);
        kv_ctx_close(ctx_);
    }

    int Reserve(uint32_t ttl_seconds, kv_handle_t* h, kv_buffer_desc_t* slot) {
        kv_locator_t loc{};
        loc.version        = 1;
        loc.prefix_hash[0] = static_cast<uint8_t>(++n_);
        const int rc = kv_reserve_ttl(ctx_, &loc, kBytes, ttl_seconds, h, slot);
        if (rc == KV_OK) open_.push_back(*h);
        return rc;
    }
    void Exhaust() {
        kv_handle_t      h = 0;
        kv_buffer_desc_t slot{};
        int              rc = KV_OK;
        for (int i = 0; i < 200 && rc == KV_OK; ++i) rc = Reserve(60, &h, &slot);
        ASSERT_EQ(rc, KV_E_NOMEM);
    }
    int Publish(kv_handle_t h) { return kv_publish(ctx_, h, kv_buffer_desc_t{}, kBytes); }
    int Seal(kv_handle_t h, const std::vector<uint32_t>& tokens) {
        return kv_seal(ctx_, h, tokens.data(), tokens.size());
    }
    // What a reader gets: empty if there is no entry.
    std::vector<char> Read(const std::vector<uint32_t>& tokens) {
        kv_locator_t meta{};
        kv_handle_t  h       = 0;
        uint32_t     matched = 0;
        if (kv_lookup(ctx_, tokens.data(), tokens.size(), &meta, &h, &matched) != KV_OK) return {};
        std::vector<char> out(kBytes, '?');
        kv_buffer_desc_t  dst{};
        dst.addr          = out.data();
        dst.len           = out.size();
        kv_completion_t c = 0;
        EXPECT_EQ(kv_fetch(ctx_, h, nullptr, 0, dst, &c), KV_OK);
        EXPECT_EQ(kv_wait(ctx_, c, 5000), KV_OK);
        kv_release(ctx_, h);
        return out;
    }
    static std::vector<uint32_t> Tokens(uint32_t first) {
        std::vector<uint32_t> t(32);
        for (uint32_t i = 0; i < t.size(); ++i) t[i] = first + i;
        return t;
    }

    kv_ctx_t*                ctx_ = nullptr;
    std::vector<kv_handle_t> open_;
    int                      n_ = 0;
};

TEST_F(ReservationTtl, WhoeverComesTooLateIsTold) {
    kv_handle_t      gone = 0, late = 0, next = 0;
    kv_buffer_desc_t old_slot{}, new_slot{};
    ASSERT_EQ(Reserve(1, &gone, &old_slot), KV_OK);
    ASSERT_EQ(Reserve(1, &late, &old_slot), KV_OK);
    std::memset(old_slot.addr, 'A', kBytes);
    ASSERT_EQ(Publish(late), KV_OK);
    Exhaust();
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    ASSERT_EQ(Reserve(60, &next, &new_slot), KV_OK) << "the expired slot makes room at once";
    EXPECT_EQ(kv_release(ctx_, gone), KV_E_INVAL) << "nothing is kept for it";
    for (int i = 0; i < 2 && new_slot.addr != old_slot.addr; ++i) {
        ASSERT_EQ(Reserve(60, &next, &new_slot), KV_OK);
    }
    ASSERT_EQ(new_slot.addr, old_slot.addr);
    std::memset(new_slot.addr, 'B', kBytes);
    EXPECT_EQ(Publish(late), KV_E_INVAL);
    EXPECT_EQ(Seal(late, Tokens(100)), KV_E_INVAL);
    EXPECT_TRUE(Read(Tokens(100)).empty()) << "a write that failed must not be found";

    ASSERT_EQ(Publish(next), KV_OK);
    ASSERT_EQ(Seal(next, Tokens(200)), KV_OK);
    EXPECT_EQ(Read(Tokens(200)), std::vector<char>(kBytes, 'B'));
}

TEST_F(ReservationTtl, WriteThatKeepsPublishingOutlivesTheTtl) {
    kv_handle_t      h = 0, other = 0;
    kv_buffer_desc_t slot{}, other_slot{};
    ASSERT_EQ(Reserve(2, &h, &slot), KV_OK);
    Exhaust();
    for (int i = 0; i < 3; ++i) {
        std::memset(slot.addr, 'A', kBytes);
        ASSERT_EQ(Publish(h), KV_OK);
        std::this_thread::sleep_for(std::chrono::milliseconds(1000));
        EXPECT_EQ(Reserve(60, &other, &other_slot), KV_E_NOMEM);
    }
    ASSERT_EQ(Seal(h, Tokens(300)), KV_OK);
    EXPECT_EQ(Read(Tokens(300)), std::vector<char>(kBytes, 'A'));
}

// Sealing copies the slot. A client that has given up waiting may release the
// handle, or seal it again, while that goes on. Only one of the two may end it,
// or the slot goes to somebody else while it is still being copied.
TEST_F(ReservationTtl, OnlyOneCallEndsAWrite) {
    for (int i = 0; i < 400; ++i) {
        kv_handle_t      h = 0;
        kv_buffer_desc_t slot{};
        ASSERT_EQ(Reserve(60, &h, &slot), KV_OK);
        ASSERT_EQ(kv_publish(ctx_, h, kv_buffer_desc_t{}, slot.len), KV_OK);
        std::atomic<int>  ended{0}, ready{0};
        const auto        tokens = Tokens(100000 + 100 * i);
        auto              end_it = [&](auto call) {
            ready.fetch_add(1);
            while (ready.load() < 3) {}
            if (call() == KV_OK) ended.fetch_add(1);
        };
        std::thread seal([&] { end_it([&] { return Seal(h, tokens); }); });
        std::thread again([&] { end_it([&] { return Seal(h, tokens); }); });
        std::thread release([&] {
            end_it([&] {
                std::this_thread::sleep_for(std::chrono::microseconds(i % 20 * 10));
                return kv_release(ctx_, h);
            });
        });
        seal.join();
        again.join();
        release.join();
        ASSERT_EQ(ended.load(), 1) << "round " << i;
    }
}

// Nobody has asked for the slot since it expired. It is too late all the same,
// so what happens does not depend on what others do.
TEST_F(ReservationTtl, TooLateIsTooLateEvenIfNobodyWaits) {
    kv_handle_t      a = 0, b = 0;
    kv_buffer_desc_t slot{};
    ASSERT_EQ(Reserve(1, &a, &slot), KV_OK);
    ASSERT_EQ(Reserve(1, &b, &slot), KV_OK);
    ASSERT_EQ(Publish(b), KV_OK);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    EXPECT_EQ(Publish(a), KV_E_INVAL);
    EXPECT_EQ(Seal(b, Tokens(400)), KV_E_INVAL);
    EXPECT_TRUE(Read(Tokens(400)).empty());
}
