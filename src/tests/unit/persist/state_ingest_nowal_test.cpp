// Task 3 — StatePut/StateGet refuse to operate without a durable WAL, and
// never create a DRAM-only B entry.
#include "headless_node.h"

#include <gtest/gtest.h>

#include <chrono>
#include <vector>

#include "kvcache/kv_errors.h"
#include "state_identity.h"

using kvcache::abi::HeadlessNode;
using kvcache::common::SK_MEMORY;
using kvcache::common::StateIdentity;

TEST(StateIngestNoWal, RefusesWithoutWalAndStagesNothing) {
    HeadlessNode::Options o{};
    o.tier.dram.capacity_bytes = 1u << 20;
    // state_wal_path deliberately left empty → B ingest disabled.
    std::string err;
    auto* node = HeadlessNode::GetOrCreate(o, &err);
    ASSERT_NE(node, nullptr) << err;

    StateIdentity id{};
    id.state_kind = SK_MEMORY;
    id.content_hash[0] = 7;
    std::vector<uint8_t> blob(64, 0xAB);

    EXPECT_EQ(node->StatePut(id, blob.data(), blob.size()), KV_E_TIER_DOWN);
    std::vector<uint8_t> out;
    EXPECT_EQ(node->StateGet(id, &out), KV_E_TIER_DOWN);  // nothing to read; no DRAM-only entry
}

// The background thread sleeps when it has nothing to do. It must still end.
TEST(StateIngestNoWal, NodeEndsPromptlyWhileIdle) {
    HeadlessNode::Shutdown();  // of the test above, if it ran in this process
    for (int i = 0; i < 20; ++i) {
        std::string err;
        ASSERT_NE(HeadlessNode::GetOrCreate(HeadlessNode::Options{}, &err), nullptr) << err;
        const auto start = std::chrono::steady_clock::now();
        HeadlessNode::Shutdown();
        ASSERT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(2));
    }
}
