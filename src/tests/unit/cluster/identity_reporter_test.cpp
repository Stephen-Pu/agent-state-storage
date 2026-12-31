// What a node tells the operator about the calls that it has seen.
#include "cluster/identity_reporter.h"

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include <atomic>
#include <chrono>
#include <fstream>
#include <mutex>
#include <thread>

using namespace kvcache::node;
using cluster::IdentityReporter;
using cluster::InMemoryEtcdClient;
using security::IdentityCheck;
using security::MtlsRegistry;
using std::chrono::milliseconds;

namespace {

// Counts the writes, and refuses them while `away`.
class CountingEtcd : public cluster::IEtcdClient {
   public:
    std::string Backend() const override { return "test"; }
    bool Put(const std::string& k, const std::string& v, cluster::LeaseId lease, cluster::Revision* r,
             std::string* err) override {
        EXPECT_EQ(lease, cluster::kNoLease);
        if (away) {
            if (err) *err = "away";
            ++refused;
            return false;
        }
        ++puts;
        return in_.Put(k, v, lease, r, err);
    }
    std::optional<cluster::KeyValue> Get(const std::string& k, std::string* e) override { return in_.Get(k, e); }
    std::vector<cluster::KeyValue> GetPrefix(const std::string& p, std::string* e) override { return in_.GetPrefix(p, e); }
    bool Delete(const std::string& k, std::string* e) override { return in_.Delete(k, e); }
    bool PutIfRevision(const std::string& k, const std::string& v, cluster::Revision x, cluster::LeaseId l,
                       cluster::Revision* r, std::string* e) override { return in_.PutIfRevision(k, v, x, l, r, e); }
    cluster::LeaseId LeaseGrant(uint32_t t, std::string* e) override { return in_.LeaseGrant(t, e); }
    bool LeaseKeepAlive(cluster::LeaseId l, std::string* e) override { return in_.LeaseKeepAlive(l, e); }
    bool LeaseRevoke(cluster::LeaseId l, std::string* e) override { return in_.LeaseRevoke(l, e); }
    uint32_t LeaseTTLRemaining(cluster::LeaseId l) const override { return in_.LeaseTTLRemaining(l); }
    cluster::WatchHandle WatchPrefix(const std::string& p, cluster::WatchCallback cb) override { return in_.WatchPrefix(p, std::move(cb)); }
    void Unwatch(cluster::WatchHandle h) override { in_.Unwatch(h); }

    std::atomic<bool> away{false};
    std::atomic<int>  puts{0}, refused{0};

   private:
    InMemoryEtcdClient in_;
};

struct IdentityReporterTest : ::testing::Test {
    IdentityReporter::Options Options(milliseconds period) {
        IdentityReporter::Options o;
        o.cluster = "demo";
        o.node_id = "demo-nodes-0";
        o.period  = period;
        o.log     = [this](const std::string& line) {
            std::lock_guard lk(mu);
            log.push_back(line);
        };
        return o;
    }
    void Call(const std::string& cn, const std::string& tenant) {
        security::CertInfo cert;
        cert.cn = cn;
        check.Record(IdentityCheck::Api::kKv, cert, tenant, tenant);
    }
    nlohmann::json Report(const std::string& key) {
        std::string err;
        const auto  kv = etcd.Get(key, &err);
        return kv ? nlohmann::json::parse(kv->value) : nlohmann::json();
    }
    template <typename F>
    static bool Eventually(F&& f) {
        const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < end) {
            if (f()) return true;
            std::this_thread::sleep_for(milliseconds(2));
        }
        return f();
    }
    CountingEtcd             etcd;
    MtlsRegistry             list;
    IdentityCheck            check{&list, [](const std::string&) {}};
    std::mutex               mu;
    std::vector<std::string> log;
};

}  // namespace

TEST_F(IdentityReporterTest, SaysWhatTheProcessHasSeen) {
    auto o          = Options(milliseconds(2));
    o.rewrite_after = 1'000'000;
    IdentityReporter reporter(etcd, check, o);
    reporter.Start();
    // Known before there is anything to compare.
    auto r = Report(reporter.Key());
    EXPECT_EQ(r["list_version"], 0);
    EXPECT_EQ(r["last"], false);
    EXPECT_EQ(r["complete"], true);
    EXPECT_EQ(r["node"], "demo-nodes-0");
    EXPECT_EQ(reporter.Key(), "/kvcache/identity-checks/demo/demo-nodes-0/" + r["instance"].get<std::string>());
    EXPECT_EQ(r["instance"].get<std::string>().size(), 32u);

    list.Replace({}, {}, 3);
    check.ListChanged();
    security::CertInfo cert;
    cert.cn        = "a\xff";  // not UTF-8
    cert.spiffe_id = "spiffe://d/1";
    cert.uri_sans  = {"spiffe://d/1", "spiffe://d/2"};
    check.Record(IdentityCheck::Api::kSession, cert, "t", std::nullopt);
    ASSERT_TRUE(Eventually([&] { return Report(reporter.Key())["calls"].size() == 1; }));
    r = Report(reporter.Key());
    EXPECT_EQ(r["list_version"], 3);
    EXPECT_EQ(r["calls"][0], nlohmann::json::parse(R"({"api":"session","cn":"a\ufffd","spiffe_ids":
        ["spiffe://d/1","spiffe://d/2"],"tenant":"t","result":"still_refused","live":true})"));

    // The same calls again are nothing new.
    const int puts = etcd.puts;
    check.Record(IdentityCheck::Api::kSession, cert, "t", std::nullopt);
    std::this_thread::sleep_for(milliseconds(50));
    EXPECT_EQ(etcd.puts, puts);

    EXPECT_TRUE(reporter.Finish(milliseconds(0)));
    r = Report(reporter.Key());
    EXPECT_EQ(r["last"], true);
    EXPECT_EQ(r["calls"].size(), 1u);
}

// The operator asks which calls come in this round. The list is the same as before.
TEST_F(IdentityReporterTest, ANewRoundForgetsWhatWasLive) {
    auto o          = Options(milliseconds(2));
    o.rewrite_after = 1'000'000;  // so nothing is written unless something is new
    IdentityReporter reporter(etcd, check, o);
    list.Replace({}, {}, 3, 7);
    reporter.Start();
    const auto live = [&](std::uint64_t round, bool is) {
        const auto r = Report(reporter.Key());
        return r["round"] == round && r["list_version"] == 3 && r["calls"].size() == 1 && r["calls"][0]["live"] == is;
    };
    Call("x", "x");
    EXPECT_TRUE(Eventually([&] { return live(7, true); }));
    list.Replace({}, {}, 3, 8);
    check.ListChanged();
    reporter.Wake();
    EXPECT_TRUE(Eventually([&] { return live(8, false); }));
    Call("x", "x");  // exactly the same
    EXPECT_TRUE(Eventually([&] { return live(8, true); }));
}

TEST_F(IdentityReporterTest, EachProcessHasItsOwnKey) {
    IdentityReporter a(etcd, check, Options(milliseconds(5))), b(etcd, check, Options(milliseconds(5)));
    EXPECT_NE(a.Key(), b.Key());
}

TEST_F(IdentityReporterTest, ReportsSoonAfterANewList) {
    auto o = Options(std::chrono::hours(1));
    IdentityReporter reporter(etcd, check, o);
    reporter.Start();
    list.Replace({}, {}, 2);
    check.ListChanged();
    reporter.Wake();
    EXPECT_TRUE(Eventually([&] { return Report(reporter.Key())["list_version"] == 2; }));
}

TEST_F(IdentityReporterTest, WritesAgainWhatEtcdDidNotTakeOrLost) {
    etcd.away = true;
    auto o          = Options(milliseconds(2));
    o.rewrite_after = 3;
    IdentityReporter reporter(etcd, check, o);
    reporter.Start();
    ASSERT_TRUE(Eventually([&] { return etcd.refused > 3; }));
    {
        std::lock_guard lk(mu);
        ASSERT_EQ(log.size(), 1u);  // once, not each time
        EXPECT_NE(log[0].find("away"), std::string::npos);
    }
    etcd.away = false;
    ASSERT_TRUE(Eventually([&] { return !Report(reporter.Key()).is_null(); }));
    etcd.Delete(reporter.Key(), nullptr);
    ASSERT_TRUE(Eventually([&] { return !Report(reporter.Key()).is_null(); }));

    // The last report is tried again as well, but not for ever.
    etcd.away = true;
    EXPECT_FALSE(reporter.Finish(milliseconds(1)));
    EXPECT_EQ(Report(reporter.Key())["last"], false);
    std::thread back([&] {
        std::this_thread::sleep_for(milliseconds(50));
        etcd.away = false;
    });
    EXPECT_TRUE(reporter.Finish(std::chrono::seconds(10)));
    back.join();
    EXPECT_EQ(Report(reporter.Key())["last"], true);
}

// Every byte of these names takes six in JSON. A report that etcd refuses would leave
// the one before in force, which says that nothing is missing.
TEST_F(IdentityReporterTest, AReportThatIsTooLargeSaysSo) {
    IdentityReporter reporter(etcd, check, Options(std::chrono::hours(1)));
    for (int i = 0; i < 45; ++i) Call(std::to_string(i) + std::string(5000, '\x01'), "t");
    ASSERT_TRUE(check.Calls().complete);
    reporter.Start();
    const auto r = Report(reporter.Key());
    EXPECT_EQ(r["complete"], false);
    EXPECT_TRUE(r["calls"].empty());
}

TEST_F(IdentityReporterTest, TheOperatorHasTheSameRule) {
    EXPECT_EQ(nlohmann::json::parse(std::ifstream(KVCACHE_CALLS_SAMPLE))["rule"], IdentityCheck::kRule);
}
