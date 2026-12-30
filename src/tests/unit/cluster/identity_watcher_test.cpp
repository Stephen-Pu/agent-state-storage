// Phase B8.3 — IdentityWatcher tests.
//
// Drives the watcher against a real in-process InMemoryEtcdClient and a
// real MtlsRegistry: parse-contract checks + end-to-end (Put an identity
// entry → registry resolves the tenant; Delete → mapping gone). Closes
// the SPIFFE/table tenant-binding loop with B8.2's ResolveTenant.
#include "cluster/identity_watcher.h"

#include <gtest/gtest.h>

#include <chrono>
#include <thread>
#include <utility>

#include "cluster/etcd_client.h"
#include "flaky_etcd.h"
#include "security/mtls.h"

using kvcache::node::cluster::FlakyEtcd;
using kvcache::node::cluster::IdentityWatcher;
using kvcache::node::cluster::InMemoryEtcdClient;
using kvcache::node::cluster::kIdentitiesPrefix;
using kvcache::node::cluster::kNoLease;
using kvcache::node::security::CertInfo;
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
std::string Key(const std::string& id) { return std::string(kIdentitiesPrefix) + "default/" + id; }
std::string Cn(const std::string& cn, const std::string& tenant) {
    return R"({"cn":")" + cn + R"(","tenant":")" + tenant + R"("})";
}
IdentityWatcher::Options Quick() {
    IdentityWatcher::Options o;
    o.retry_period = std::chrono::milliseconds(20);
    return o;
}
// "" if `cn` is not listed, "-" if it is listed without a tenant that is sure.
std::string TenantOf(const MtlsRegistry& reg, const std::string& cn) {
    const auto id = reg.Resolve(cn);
    return !id ? "" : id->tenant.empty() ? "-" : id->tenant;
}
}  // namespace

TEST(IdentityParseTest, ParsesSpiffeCnTenantKind) {
    auto e = IdentityWatcher::ParseEntry(
        R"({"spiffe_id":"spiffe://td/tenant/acme","cn":"acme.client",
            "tenant":"acme","kind":"tenant"})");
    ASSERT_TRUE(e.has_value());
    EXPECT_EQ(e->spiffe_id, "spiffe://td/tenant/acme");
    EXPECT_EQ(e->cn, "acme.client");
    EXPECT_EQ(e->identity.tenant, "acme");
    EXPECT_EQ(e->identity.kind, kvcache::node::security::IdentityKind::kTenant);
}

TEST(IdentityParseTest, RejectsEntryWithNeitherSpiffeNorCn) {
    EXPECT_FALSE(IdentityWatcher::ParseEntry(R"({"tenant":"acme"})").has_value());
    EXPECT_FALSE(IdentityWatcher::ParseEntry("{garbage").has_value());
    EXPECT_FALSE(IdentityWatcher::ParseEntry("[1,2]").has_value());  // not object
}

TEST(IdentityWatcherTest, SeedsRegistryFromExistingEntries) {
    InMemoryEtcdClient etcd;
    std::string err;
    ASSERT_TRUE(etcd.Put(Key("acme"),
        R"({"spiffe_id":"spiffe://td/node/n1","tenant":"acme"})",
        kNoLease, nullptr, &err)) << err;

    MtlsRegistry reg;
    IdentityWatcher w(etcd, reg);
    ASSERT_TRUE(w.Start());

    // The table now resolves the spiffe id to tenant "acme".
    CertInfo cert;
    cert.spiffe_id = "spiffe://td/node/n1";  // no /tenant/ seg → must come from table
    auto t = MtlsRegistry::ResolveTenant(cert, &reg);
    ASSERT_TRUE(t.has_value());
    EXPECT_EQ(*t, "acme");
}

TEST(IdentityWatcherTest, LivePutAndDelete) {
    InMemoryEtcdClient etcd;
    MtlsRegistry reg;
    IdentityWatcher w(etcd, reg);
    ASSERT_TRUE(w.Start());
    EXPECT_EQ(reg.SpiffeSize(), 0u);

    // Put → mapping appears.
    std::string err;
    ASSERT_TRUE(etcd.Put(Key("acme"),
        R"({"spiffe_id":"spiffe://td/node/n1","tenant":"acme"})",
        kNoLease, nullptr, &err)) << err;
    EXPECT_TRUE(WaitFor([&] { return reg.SpiffeSize() == 1u; }));
    EXPECT_TRUE(reg.ResolveBySpiffe("spiffe://td/node/n1").has_value());

    // Delete → mapping removed.
    ASSERT_TRUE(etcd.Delete(Key("acme"), &err)) << err;
    EXPECT_TRUE(WaitFor([&] { return reg.SpiffeSize() == 0u; }));
}

TEST(IdentityWatcherTest, CnOnlyEntryPopulatesCnTable) {
    InMemoryEtcdClient etcd;
    std::string err;
    ASSERT_TRUE(etcd.Put(Key("legacy"),
        R"({"cn":"legacy.client","tenant":"legacy-tenant"})",
        kNoLease, nullptr, &err)) << err;
    MtlsRegistry reg;
    IdentityWatcher w(etcd, reg);
    ASSERT_TRUE(w.Start());

    // ResolveCert via CN table → Identity with tenant; ResolveTenant
    // returns it (table path).
    CertInfo cert;
    cert.cn = "legacy.client";
    auto t = MtlsRegistry::ResolveTenant(cert, &reg);
    ASSERT_TRUE(t.has_value());
    EXPECT_EQ(*t, "legacy-tenant");
}

TEST(IdentityWatcherTest, StartFailSafeKeepsExistingOnNoEntries) {
    // No entries → Start succeeds with an empty seed; registry stays empty
    // (not an error). A subsequent ResolveTenant with no cert identity is
    // nullopt.
    InMemoryEtcdClient etcd;
    MtlsRegistry reg;
    IdentityWatcher w(etcd, reg);
    ASSERT_TRUE(w.Start());
    EXPECT_EQ(reg.SpiffeSize(), 0u);
}

// An identity that is taken off the list while the node starts must not stay.
TEST(IdentityWatcherTest, SeesAChangeRightAfterTheFirstRead) {
    FlakyEtcd   etcd;
    std::string err;
    ASSERT_TRUE(etcd.Put(Key("a/x"), Cn("x", "a"), kNoLease, nullptr, &err)) << err;
    bool first      = true;
    etcd.after_read = [&](const std::string&) {
        if (std::exchange(first, false)) etcd.real.Delete(Key("a/x"), &err);
    };
    MtlsRegistry    reg;
    IdentityWatcher w(etcd, reg, Quick());
    ASSERT_TRUE(w.Start());
    EXPECT_TRUE(WaitFor([&] { return TenantOf(reg, "x").empty(); }));
}

TEST(IdentityWatcherTest, ReadsLaterWhatEtcdDoesNotReturnNow) {
    FlakyEtcd   etcd;
    std::string err;
    ASSERT_TRUE(etcd.Put(Key("a/x"), Cn("x", "a"), kNoLease, nullptr, &err)) << err;
    etcd.refuse_reads = 2;
    MtlsRegistry    reg;
    IdentityWatcher w(etcd, reg, Quick());
    EXPECT_FALSE(w.Start());
    EXPECT_TRUE(WaitFor([&] { return w.HasRead(); }));
    EXPECT_EQ(TenantOf(reg, "x"), "a");
}

TEST(IdentityWatcherTest, KeepsTheListWhileEtcdIsAway) {
    FlakyEtcd   etcd;
    std::string err;
    ASSERT_TRUE(etcd.Put(Key("a/x"), Cn("x", "a"), kNoLease, nullptr, &err)) << err;
    MtlsRegistry    reg;
    IdentityWatcher w(etcd, reg, Quick());
    ASSERT_TRUE(w.Start());
    etcd.refuse_reads = 3;
    ASSERT_TRUE(etcd.Put(Key("a/y"), Cn("y", "a"), kNoLease, nullptr, &err)) << err;
    EXPECT_TRUE(WaitFor([&] {
        EXPECT_EQ(TenantOf(reg, "x"), "a");
        return TenantOf(reg, "y") == "a";
    }));
}

// The old tenant's entry may go after the new one's has come.
TEST(IdentityWatcherTest, LateCleanUpLeavesTheNewTenantAlone) {
    InMemoryEtcdClient etcd;
    std::string        err;
    ASSERT_TRUE(etcd.Put(Key("a/x"), Cn("x", "a"), kNoLease, nullptr, &err)) << err;
    MtlsRegistry    reg;
    IdentityWatcher w(etcd, reg, Quick());
    ASSERT_TRUE(w.Start());
    EXPECT_EQ(TenantOf(reg, "x"), "a");

    ASSERT_TRUE(etcd.Put(Key("b/x"), Cn("x", "b"), kNoLease, nullptr, &err)) << err;
    // Listed for both: the node cannot tell which one is meant.
    EXPECT_TRUE(WaitFor([&] { return TenantOf(reg, "x") == "-"; }));

    ASSERT_TRUE(etcd.Delete(Key("a/x"), &err)) << err;
    EXPECT_TRUE(WaitFor([&] { return TenantOf(reg, "x") == "b"; }));
}

TEST(IdentityWatcherTest, ListedTwiceForOneTenantIsNoConflict) {
    InMemoryEtcdClient etcd;
    std::string        err;
    ASSERT_TRUE(etcd.Put(Key("a/1"), Cn("x", "a"), kNoLease, nullptr, &err)) << err;
    ASSERT_TRUE(etcd.Put(Key("a/2"), Cn("x", "a"), kNoLease, nullptr, &err)) << err;
    MtlsRegistry    reg;
    IdentityWatcher w(etcd, reg, Quick());
    ASSERT_TRUE(w.Start());
    EXPECT_EQ(TenantOf(reg, "x"), "a");
}

TEST(IdentityWatcherTest, AnEntryThatChangesDropsItsOldIdentity) {
    InMemoryEtcdClient etcd;
    std::string        err;
    ASSERT_TRUE(etcd.Put(Key("a/1"), Cn("old", "a"), kNoLease, nullptr, &err)) << err;
    MtlsRegistry    reg;
    IdentityWatcher w(etcd, reg, Quick());
    ASSERT_TRUE(w.Start());
    ASSERT_TRUE(etcd.Put(Key("a/1"), Cn("new", "a"), kNoLease, nullptr, &err)) << err;
    EXPECT_TRUE(WaitFor([&] { return TenantOf(reg, "new") == "a"; }));
    EXPECT_EQ(TenantOf(reg, "old"), "");
}

TEST(IdentityWatcherTest, ReadsOnlyItsOwnCluster) {
    InMemoryEtcdClient etcd;
    std::string        err;
    ASSERT_TRUE(etcd.Put(std::string(kIdentitiesPrefix) + "one/a/x", Cn("x", "a"), kNoLease,
                         nullptr, &err)) << err;
    ASSERT_TRUE(etcd.Put(std::string(kIdentitiesPrefix) + "one-more/b/y", Cn("y", "b"), kNoLease,
                         nullptr, &err)) << err;
    MtlsRegistry reg;
    auto         o = Quick();
    o.prefix       = std::string(kIdentitiesPrefix) + "one/";
    IdentityWatcher w(etcd, reg, o);
    ASSERT_TRUE(w.Start());
    EXPECT_EQ(TenantOf(reg, "x"), "a");
    EXPECT_EQ(TenantOf(reg, "y"), "");
}
