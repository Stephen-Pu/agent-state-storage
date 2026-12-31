// Phase B8.3 — IdentityWatcher tests.
//
// Drives the watcher against an in-memory etcd and a real MtlsRegistry: what the
// operator writes is parsed, a change of the list arrives, and nothing else does.
#include "cluster/identity_watcher.h"

#include <gtest/gtest.h>

#include <chrono>
#include <fstream>
#include <nlohmann/json.hpp>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "cluster/etcd_client.h"
#include "flaky_etcd.h"
#include "security/identity_check.h"
#include "security/identity_gate.h"
#include "security/mtls.h"

using kvcache::node::cluster::FlakyEtcd;
using kvcache::node::cluster::IdentityListKey;
using kvcache::node::cluster::IdentityWatcher;
using kvcache::node::cluster::InMemoryEtcdClient;
using kvcache::node::cluster::kNoLease;
using kvcache::node::security::IdentityKind;
namespace security = kvcache::node::security;
using kvcache::node::security::MtlsRegistry;

namespace {
template <typename Pred>
bool WaitFor(Pred p, std::chrono::milliseconds t = std::chrono::seconds(2)) {
    const auto deadline = std::chrono::steady_clock::now() + t;
    while (std::chrono::steady_clock::now() < deadline) {
        if (p()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return p();
}

struct IdentityWatcherTest : ::testing::Test {
    // A list with one tenant for each pair of a CN and a tenant.
    static std::string List(int version, std::vector<std::pair<std::string, std::string>> tenants,
                            int schema = 2) {
        std::string out = "{\"schema_version\":" + std::to_string(schema) +
                          ",\"version\":" + std::to_string(version) + ",\"tenants\":[";
        for (std::size_t i = 0; i < tenants.size(); ++i) {
            const auto& [cn, tenant] = tenants[i];
            out += std::string(i ? "," : "") + R"({"tenant":")" + tenant + R"(","data":")" + tenant +
                   R"(-data","identities":[{"cn":")" + cn + R"(","kind":"tenant"}]})";
        }
        return out + "]}";
    }
    void Put(const std::string& body, const std::string& key = IdentityListKey("one")) {
        std::string err;
        ASSERT_TRUE(etcd.Put(key, body, kNoLease, nullptr, &err)) << err;
    }
    // "" if `cn` is not listed, "-" if it is listed without a tenant that is sure.
    std::string TenantOf(const std::string& cn) const {
        const auto id = list.Resolve(cn);
        return !id ? "" : id->tenant.empty() ? "-" : id->tenant;
    }
    std::uint64_t Version() const { return list.List().version; }

    FlakyEtcd                etcd;
    MtlsRegistry             list;
    std::atomic<int>         news{0};
    std::vector<std::string> log;
    IdentityWatcher          w{etcd, list,
                      {IdentityListKey("one"), std::chrono::milliseconds(20), [this] { ++news; },
                       [this](const std::string& line) { log.push_back(line); }}};
};
}  // namespace

// The test of the operator writes the same file.
TEST(IdentityListTest, ReadsWhatTheOperatorWrites) {
    std::stringstream body;
    body << std::ifstream(KVCACHE_TENANT_LIST_SAMPLE).rdbuf();
    const auto l = IdentityWatcher::ParseList(body.str());
    ASSERT_TRUE(l) << body.str();
    EXPECT_EQ(l->version, 2u);
    ASSERT_EQ(l->by_cn.size(), 2u);
    ASSERT_EQ(l->by_spiffe.size(), 1u);
    const auto& acme = l->by_spiffe.at("spiffe://example.org/tenant/acme");
    EXPECT_EQ(acme.tenant, "11111111111111111111111111111111");
    EXPECT_EQ(acme.data, "acme");
    EXPECT_EQ(acme.kind, IdentityKind::kAdmin);
    EXPECT_EQ(l->by_cn.at("x").kind, IdentityKind::kTenant);
    EXPECT_EQ(l->by_cn.at("y").data, "22222222222222222222222222222222");
}

TEST(IdentityListTest, HasARoundOrNone) {
    const auto with = [](const std::string& more) {
        return R"({"schema_version":2,"version":1,"tenants":[])" + more + "}";
    };
    EXPECT_EQ(IdentityWatcher::ParseList(with(""))->round, 0u);
    EXPECT_EQ(IdentityWatcher::ParseList(with(R"(,"round":4503599627370495)"))->round, 4503599627370495u);
    for (const char* bad : {R"(,"round":"1")", R"(,"round":-1)", R"(,"round":1.5)", R"(,"round":null)"}) {
        EXPECT_FALSE(IdentityWatcher::ParseList(with(bad))) << bad;
    }
}

// The operator works out the same calls from the same file. The two have to agree, or
// it would promise something else than what the nodes do.
TEST(IdentityListTest, CallsGetWhatTheOperatorSays) {
    const auto sample = nlohmann::json::parse(std::ifstream(KVCACHE_CALLS_SAMPLE));
    auto       list   = IdentityWatcher::ParseList(sample["list"].dump());
    ASSERT_TRUE(list);
    MtlsRegistry registry;
    registry.Replace(std::move(list->by_cn), std::move(list->by_spiffe), 1);
    std::vector<std::string> log;
    security::IdentityCheck  check(&registry, [&](const std::string& line) { log.push_back(line); });
    security::IdentityGate   gate(&registry);

    for (const auto& [id, tenant] : sample["tenant_in_spiffe_id"].items()) {
        EXPECT_EQ(MtlsRegistry::TenantFromSpiffePath(id).value_or(""), tenant.get<std::string>()) << id;
    }

    std::set<std::string> seen;
    for (const auto& c : sample["calls"]) {
        SCOPED_TRACE(c.dump());
        const bool         kv = c["api"] == "kv";
        security::CertInfo cert;
        cert.cn = c["cn"];
        for (const std::string& id : c.value("spiffe_ids", std::vector<std::string>{})) {
            if (!cert.spiffe_id) cert.spiffe_id = id;
            cert.uri_sans.push_back(id);
        }
        const std::string          tenant = c["tenant"], result = c["result"];
        std::optional<std::string> today;
        if (!c["today"].is_null()) today = c["today"].get<std::string>();
        if (!kv && today) EXPECT_EQ(MtlsRegistry::ResolveTenant(cert, nullptr), today);

        log.clear();
        const auto got = check.Record(kv ? security::IdentityCheck::Api::kKv : security::IdentityCheck::Api::kSession,
                                      cert, tenant, today);
        EXPECT_EQ(security::IdentityCheck::Name(got), result);
        // What was promised is what the node does when only the list counts.
        const auto d = gate.Decide(cert, tenant);
        EXPECT_EQ(d.answer == security::IdentityGate::Answer::kAllowed, !c["by_list"].is_null());
        EXPECT_EQ(d.data, c["by_list"].is_null() ? "" : c["by_list"].get<std::string>());
        seen.insert(result);
        EXPECT_EQ(log.size(), result == "same" || result == "still_refused" ? 0u : 1u);
        if (!c["by_list"].is_null() && !log.empty()) {
            EXPECT_NE(log[0].find("the data '" + c["by_list"].get<std::string>() + "' of"), std::string::npos) << log[0];
        }
    }
    EXPECT_EQ(seen, (std::set<std::string>{"same", "other_data", "refused", "cn_only", "new_access", "still_refused"}));
}

// A list that is only half understood would refuse, or admit, somebody by mistake.
TEST(IdentityListTest, TakesAListAsAWholeOrNotAtAll) {
    const auto with = [](const std::string& tenant) {
        return R"({"schema_version":2,"version":1,"tenants":[)" + tenant + "]}";
    };
    const std::string good = R"({"tenant":"t","data":"d","identities":[{"cn":"x"}]})";
    EXPECT_TRUE(IdentityWatcher::ParseList(with(good)));
    EXPECT_TRUE(IdentityWatcher::ParseList(with("")));
    for (const std::string& bad : {
             std::string(""), std::string("{"), std::string("[]"), std::string("{}"),
             std::string(R"({"schema_version":3,"version":1,"tenants":[]})"),
             std::string(R"({"schema_version":2,"version":0,"tenants":[]})"),
             std::string(R"({"schema_version":2,"version":-1,"tenants":[]})"),
             std::string(R"({"schema_version":2,"version":"1","tenants":[]})"),
             std::string(R"({"schema_version":2,"version":1})"),
             std::string(R"({"schema_version":2,"version":1,"tenants":{}})"),
             with("1"), with(good + ",{}"),
             with(R"({"tenant":"","data":"d","identities":[]})"),
             with(R"({"tenant":"t","data":"","identities":[]})"),
             with(R"({"tenant":"t","identities":[]})"),
             with(R"({"tenant":"t","data":"d"})"),
             with(R"({"tenant":"t","data":"d","identities":[{}]})"),
             with(R"({"tenant":"t","data":"d","identities":[{"cn":1}]})"),
             with(R"({"tenant":"t","data":"d","identities":["x"]})")}) {
        EXPECT_FALSE(IdentityWatcher::ParseList(bad)) << bad;
    }
}

// The operator lists nobody twice. If it happens, the node cannot tell who is meant.
TEST(IdentityListTest, AnIdentityOfTwoTenantsHasNone) {
    const auto l = IdentityWatcher::ParseList(R"({"schema_version":2,"version":1,"tenants":[
        {"tenant":"a","data":"a","identities":[{"cn":"x"},{"cn":"x"},{"cn":"y"},{"spiffe_id":"spiffe://d/x"}]},
        {"tenant":"b","data":"b","identities":[{"cn":"y"},{"spiffe_id":"spiffe://d/x"}]}]})");
    ASSERT_TRUE(l);
    EXPECT_EQ(l->by_cn.at("x").tenant, "a");
    EXPECT_EQ(l->by_cn.at("y").tenant, "");
    EXPECT_EQ(l->by_spiffe.at("spiffe://d/x").tenant, "");
}

TEST_F(IdentityWatcherTest, FollowsTheList) {
    Put(List(1, {{"x", "a"}}));
    EXPECT_TRUE(w.Start());
    EXPECT_EQ(TenantOf("x"), "a");
    EXPECT_EQ(list.Resolve("x")->data, "a-data");
    EXPECT_EQ(Version(), 1u);
    EXPECT_EQ(news, 1);

    Put(List(2, {{"y", "a"}}));
    EXPECT_TRUE(WaitFor([&] { return news == 2; }));
    EXPECT_EQ(TenantOf("x"), "");
    EXPECT_EQ(TenantOf("y"), "a");
    EXPECT_EQ(Version(), 2u);

    Put(List(3, {}));
    EXPECT_TRUE(WaitFor([&] { return Version() == 3; }));
    EXPECT_EQ(TenantOf("y"), "");
}

// "Nobody is listed" would refuse everybody. "There is no list" says nothing.
TEST_F(IdentityWatcherTest, NoListIsNotAnEmptyOne) {
    EXPECT_TRUE(w.Start());
    EXPECT_EQ(Version(), 0u);
    EXPECT_EQ(news, 0);
    Put(List(1, {}));
    EXPECT_TRUE(WaitFor([&] { return Version() == 1; }));

    // An etcd that is replaced is empty for a while.
    Put(List(2, {{"x", "a"}}));
    EXPECT_TRUE(WaitFor([&] { return Version() == 2; }));
    std::string err;
    ASSERT_TRUE(etcd.Delete(IdentityListKey("one"), &err)) << err;
    Put("x", IdentityListKey("one") + "-of-another");  // so that the deletion is through
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_EQ(TenantOf("x"), "a");
}

// The counts start again with each list, so the same one must not count as new.
TEST_F(IdentityWatcherTest, TheSameListAgainIsNoNews) {
    Put(List(1, {{"x", "a"}}));
    EXPECT_TRUE(w.Start());
    int reads       = 0;
    etcd.after_read = [&](const std::string&) { ++reads; };
    Put(List(1, {{"x", "a"}}));
    Put(List(1, {{"x", "a"}}));
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    w.Stop();
    EXPECT_GT(reads, 0);
    EXPECT_EQ(news, 1);
}

// Otherwise a node would say again that it has got a call, which came in the round before.
TEST_F(IdentityWatcherTest, TheSameListInAnotherRoundIsNews) {
    const std::string body = R"({"schema_version":2,"version":1,"tenants":[])";
    Put(body + R"(,"round":7})");
    EXPECT_TRUE(w.Start());
    const auto first = list.List();
    EXPECT_EQ(first.round, 7u);
    Put(body + R"(,"round":8})");
    EXPECT_TRUE(WaitFor([&] { return list.List().round == 8; }));
    EXPECT_EQ(Version(), 1u);
    EXPECT_GT(list.List().replaced, first.replaced);
    w.Stop();
    EXPECT_EQ(news, 2);
}

TEST_F(IdentityWatcherTest, KeepsTheLastListItUnderstood) {
    Put(List(1, {{"x", "a"}}));
    EXPECT_TRUE(w.Start());
    Put(List(2, {}, /*schema=*/3));
    Put(List(3, {{"y", "a"}}));
    EXPECT_TRUE(WaitFor([&] { return Version() == 3; }));
    Put("garbage");
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    w.Stop();
    EXPECT_EQ(TenantOf("y"), "a");
    ASSERT_FALSE(log.empty());
    EXPECT_NE(log.back().find("cannot read the list"), std::string::npos) << log.back();
}

// An identity that is taken off the list while the node starts must not stay.
TEST_F(IdentityWatcherTest, SeesAChangeRightAfterTheFirstRead) {
    Put(List(1, {{"x", "a"}}));
    bool first      = true;
    etcd.after_read = [&](const std::string&) {
        std::string err;
        if (std::exchange(first, false)) {
            etcd.real.Put(IdentityListKey("one"), List(2, {}), kNoLease, nullptr, &err);
        }
    };
    ASSERT_TRUE(w.Start());
    EXPECT_TRUE(WaitFor([&] { return TenantOf("x").empty(); }));
}

TEST_F(IdentityWatcherTest, ReadsLaterWhatEtcdDoesNotReturnNow) {
    Put(List(1, {{"x", "a"}}));
    etcd.refuse_reads = 2;
    EXPECT_FALSE(w.Start());
    EXPECT_TRUE(WaitFor([&] { return Version() == 1; }));
    EXPECT_EQ(TenantOf("x"), "a");
}

TEST_F(IdentityWatcherTest, KeepsTheListWhileEtcdIsAway) {
    Put(List(1, {{"x", "a"}}));
    ASSERT_TRUE(w.Start());
    etcd.refuse_reads = 3;
    Put(List(2, {{"x", "a"}, {"y", "b"}}));
    EXPECT_TRUE(WaitFor([&] {
        EXPECT_EQ(TenantOf("x"), "a");
        return TenantOf("y") == "b";
    }));
}

TEST_F(IdentityWatcherTest, ReadsOnlyItsOwnCluster) {
    Put(List(1, {{"y", "b"}}), IdentityListKey("one-more"));
    Put(List(1, {{"z", "c"}}), IdentityListKey("on"));
    EXPECT_TRUE(w.Start());
    EXPECT_EQ(Version(), 0u);
}
