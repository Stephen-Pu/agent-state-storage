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
using kvcache::node::cluster::IdentityWatcher;
using kvcache::node::cluster::InMemoryEtcdClient;
using kvcache::node::cluster::kNoLease;
using kvcache::node::security::IdentityKind;
namespace security = kvcache::node::security;
using kvcache::node::security::MtlsRegistry;

namespace {
std::string ListKey(const std::string& cluster) { return "/kvcache/identities/" + cluster + "/list"; }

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
    void Put(const std::string& body, const std::string& key = "/kvcache/identities/one/list") {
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
                      {"one", std::chrono::milliseconds(20), [this] { ++news; },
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
    ASSERT_TRUE(etcd.Delete(ListKey("one"), &err)) << err;
    Put("x", ListKey("one") + "-of-another");  // so that the deletion is through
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
            etcd.real.Put(ListKey("one"), List(2, {}), kNoLease, nullptr, &err);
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
    Put(List(1, {{"y", "b"}}), ListKey("one-more"));
    Put(List(1, {{"z", "c"}}), ListKey("on"));
    EXPECT_TRUE(w.Start());
    EXPECT_EQ(Version(), 0u);
}

// ---- how old the list is ----------------------------------------------------

namespace {

using security::BootClock;
using std::chrono::seconds;

// A node that goes by a list for 30 s after it was known to be the current one.
struct IdentityQuestionTest : IdentityWatcherTest {
    static constexpr const char* kQuestions = "/kvcache/identity-questions/one/";

    IdentityQuestionTest() {
        IdentityWatcher::Options o;
        o.cluster      = "one";
        o.node_id      = "n1";
        o.only_listed  = true;
        o.retry_period = std::chrono::milliseconds(5);
        o.max_age      = seconds(30);
        o.now          = [this] { return At(at.load()); };
        o.changed      = [this] {
            unconfirmed += Since() < 0;
            ++news;
        };
        asking.emplace(etcd, list, o);
    }
    ~IdentityQuestionTest() override { asking->Stop(); }  // it calls `now`

    static BootClock::time_point At(int s) { return BootClock::time_point(std::chrono::hours(1)) + seconds(s); }

    struct Question {
        std::string process, text;
        int         list  = 0;  // the version that the node goes by
        int         first = 0;  // the one that it started with
        bool        operator==(const Question& q) const { return process == q.process && text == q.text; }
    };
    // The one that etcd has, without waiting for it.
    std::optional<Question> Asked() {
        std::string err;
        const auto  all = etcd.real.GetPrefix(kQuestions, &err);
        if (all.size() != 1) return std::nullopt;
        const auto j = nlohmann::json::parse(all[0].value);
        EXPECT_EQ(j["node"], "n1");
        EXPECT_NE(all[0].lease, kNoLease);  // it goes away with the process
        EXPECT_EQ(j["only_listed"], true);
        EXPECT_EQ(j["max_age"], 30);
        return Question{all[0].key.substr(std::string(kQuestions).size()), j["question"], j["list"], j["first"]};
    }
    Question Ask() {
        EXPECT_TRUE(WaitFor([&] { return Asked().has_value(); }));
        return Asked().value_or(Question{});
    }
    Question AskAfter(const Question& before) {
        EXPECT_TRUE(WaitFor([&] { return Asked() && *Asked() != before; }));
        return Asked().value_or(Question{});
    }
    void Answer(int version, const Question& q) {
        Put(nlohmann::json{{"schema_version", 1}, {"version", version}, {"answers", {{q.process, q.text}}}}.dump(),
            "/kvcache/identities/one/answers");
    }
    // The second since which the list is known to be the current one, -1 if it is not.
    int Since() const {
        const auto c = list.List().confirmed;
        return c == BootClock::time_point::min() ? -1 : static_cast<int>((c - At(0)) / seconds(1));
    }
    // For what must not happen: some rounds of the watcher.
    void Settle() { std::this_thread::sleep_for(std::chrono::milliseconds(60)); }

    std::atomic<int>               at{0}, unconfirmed{0};
    std::optional<IdentityWatcher> asking;
};

}  // namespace

TEST_F(IdentityQuestionTest, AnAnswerCountsFromTheQuestion) {
    Put(List(1, {{"a", "acme"}}));
    asking->Start();
    const auto q = Ask();
    EXPECT_EQ(Since(), -1);
    EXPECT_EQ(q.list, 0);
    EXPECT_EQ(q.first, 1);  // it can have let somebody in by it, if only for a moment
    at = 7;
    Answer(1, q);
    EXPECT_TRUE(WaitFor([&] { return Since() == 0; })) << Since();
    EXPECT_EQ(news, 1);  // that is no other list
    // It asks again in time, and not before. It says at once that its list is good now.
    EXPECT_TRUE(WaitFor([&] { return Asked() && Asked()->list == 1; }));
    Settle();
    EXPECT_EQ(Asked(), q);
    EXPECT_EQ(etcd.grants, 2);
    at           = 10;
    const auto q2 = AskAfter(q);
    EXPECT_EQ(q2.process, q.process);
    EXPECT_NE(q2.text, q.text);
    at = 12;
    Answer(1, q2);
    EXPECT_TRUE(WaitFor([&] { return Since() == 10; })) << Since();
}

TEST_F(IdentityQuestionTest, ALateAnswerGainsNoTime) {
    Put(List(1, {{"a", "acme"}}));
    asking->Start();
    const security::IdentityGate gate(&list, seconds(30), [this] { return At(at.load()); });
    const auto                   says = [&] { return gate.Decide({.cn = "a"}, "").answer; };
    const auto                   q    = Ask();
    at           = 25;
    const auto q2 = AskAfter(q);
    at = 31;
    Answer(1, q);
    Settle();
    EXPECT_EQ(says(), security::IdentityGate::Answer::kNotNow);
    EXPECT_EQ(Ask().list, 0);
    Answer(1, q2);
    EXPECT_TRUE(WaitFor([&] { return Since() == 25; })) << Since();
    EXPECT_EQ(says(), security::IdentityGate::Answer::kAllowed);
    EXPECT_TRUE(WaitFor([&] { return Asked() && Asked()->list == 1; }));
    at = 56;  // too old again, and a new question by now
    EXPECT_TRUE(WaitFor([&] { return Asked() && Asked()->list == 0; }));
}

TEST_F(IdentityQuestionTest, AnAnswerIsAboutOneListAndOneProcess) {
    Put(List(1, {{"a", "acme"}}));
    asking->Start();
    const auto q = Ask();
    Answer(2, q);
    Settle();
    EXPECT_EQ(Since(), -1);
    Answer(1, {"another process", q.text});
    Settle();
    EXPECT_EQ(Since(), -1);
    Answer(1, {q.process, "another question"});
    Settle();
    EXPECT_EQ(Since(), -1);
    const std::string mine = R"("answers":{")" + q.process + R"(":")" + q.text + R"("}})";
    for (const std::string& bad :
         {std::string(), std::string("[]"), std::string("7"), R"({"schema_version":2,"version":1,)" + mine,
          R"({"version":1,)" + mine, R"({"schema_version":1,)" + mine, R"({"schema_version":1,"version":"1",)" + mine,
          std::string(R"({"schema_version":1,"version":1})"), R"({"schema_version":1,"version":1,"answers":[")" + q.text + R"("]})",
          R"({"schema_version":1,"version":1,"answers":")" + q.text + R"("})"}) {
        Put(bad, "/kvcache/identities/one/answers");
        Settle();
        EXPECT_EQ(Since(), -1) << bad;
    }
    Answer(1, q);
    EXPECT_TRUE(WaitFor([&] { return Since() == 0; }));
}

// The operator writes both at once. A list without an answer is one that it only
// brings up to date, or that is on the way to another one.
TEST_F(IdentityQuestionTest, ANewListNeedsAnAnswerOfItsOwn) {
    Put(List(1, {{"a", "acme"}}));
    asking->Start();
    const auto q = Ask();
    Answer(1, q);
    ASSERT_TRUE(WaitFor([&] { return Since() == 0; }));
    Put(List(2, {{"b", "acme"}}));
    ASSERT_TRUE(WaitFor([&] { return Version() == 2; }));
    EXPECT_EQ(Since(), -1);
    // The last answer may be to a question before the last one.
    at = 10;
    AskAfter(q);
    Answer(2, q);
    EXPECT_TRUE(WaitFor([&] { return Since() == 0; })) << Since();
    // A list that this node cannot read is not confirmed by its answer.
    Answer(3, Ask());
    Put(List(3, {{"b", "acme"}}, /*schema=*/3));
    Settle();
    EXPECT_EQ(Version(), 2u);
    EXPECT_EQ(Since(), 0);
}

TEST_F(IdentityQuestionTest, ANewListComesWithItsAnswer) {
    asking->Start();
    Answer(5, Ask());
    Put(List(5, {{"a", "acme"}}));
    EXPECT_TRUE(WaitFor([&] { return news == 1; }));
    EXPECT_EQ(unconfirmed, 0);  // a request finds the two together
    EXPECT_EQ(Since(), 0);
    // It says at once by which version it goes, and which one it started with.
    EXPECT_TRUE(WaitFor([&] { return Asked() && Asked()->list == 5; }));
    EXPECT_EQ(Asked()->first, 5);
    Answer(8, Ask());
    Put(List(8, {{"b", "acme"}}));
    EXPECT_TRUE(WaitFor([&] { return Asked() && Asked()->list == 8; }));
    EXPECT_EQ(Asked()->first, 5);
}

TEST_F(IdentityQuestionTest, AsksWhenEtcdIsBack) {
    Put(List(1, {{"a", "acme"}}));
    etcd.refuse_put = true;
    asking->Start();
    ASSERT_TRUE(WaitFor([&] { return etcd.refused_puts > 2; }));
    at              = 5;
    etcd.refuse_put = false;
    Answer(1, Ask());
    EXPECT_TRUE(WaitFor([&] { return Since() == 0; })) << Since();  // since it first tried
}

// The operator must not take it for one that refuses everybody else.
TEST_F(IdentityQuestionTest, AsksTheSameAgainWhileNoListCounts) {
    Put(List(1, {{"a", "acme"}}));
    IdentityWatcher::Options o;
    o.cluster      = "one";
    o.node_id      = "n1";
    o.only_listed  = true;
    o.retry_period = std::chrono::milliseconds(5);
    o.max_age      = seconds(900);
    o.now          = [this] { return At(at.load()); };
    IdentityWatcher watcher(etcd, list, o);
    watcher.Start();
    std::string err;
    const auto  kv    = [&] { return etcd.real.GetPrefix(kQuestions, &err); };
    const auto  text  = [&] { return nlohmann::json::parse(kv().at(0).value)["question"].get<std::string>(); };
    ASSERT_TRUE(WaitFor([&] { return kv().size() == 1; }));
    const auto q = text(), process = kv()[0].key.substr(std::string(kQuestions).size());
    const auto first = kv()[0].lease;
    ASSERT_TRUE(etcd.real.LeaseRevoke(first, &err));  // as the set-up of access control does
    at = 9;
    Settle();
    EXPECT_TRUE(kv().empty());
    at = 10;
    ASSERT_TRUE(WaitFor([&] { return kv().size() == 1; }));
    EXPECT_EQ(text(), q);  // an answer to it can be on its way
    const auto second = kv()[0].lease;
    at = 20;
    ASSERT_TRUE(WaitFor([&] { return kv()[0].lease != second; }));
    EXPECT_TRUE(WaitFor([&] { return etcd.real.LeaseTTLRemaining(second) == 0; }));  // they do not pile up
    EXPECT_EQ(kv().size(), 1u);
    Answer(1, {process, q});
    EXPECT_TRUE(WaitFor([&] { return Since() == 0; })) << Since();  // not since it was repeated
    ASSERT_TRUE(WaitFor([&] { return nlohmann::json::parse(kv().at(0).value)["list"] == 1; }));
    const int grants = etcd.grants;
    at = 200;
    Settle();
    EXPECT_EQ(etcd.grants, grants);  // no need to
    watcher.Stop();
}

TEST_F(IdentityWatcherTest, SaysIfItLetsEverybodyIn) {
    IdentityWatcher::Options o;
    o.cluster = "one";
    o.max_age = seconds(30);
    IdentityWatcher asking(etcd, list, o);
    asking.Start();
    std::string err;
    const auto  asked = [&] { return etcd.real.GetPrefix("/kvcache/identity-questions/one/", &err); };
    ASSERT_TRUE(WaitFor([&] { return !asked().empty(); }));
    EXPECT_EQ(nlohmann::json::parse(asked()[0].value)["only_listed"], false);
    asking.Stop();
}

TEST_F(IdentityWatcherTest, AsksNothingWithoutALimit) {
    Put(List(1, {{"a", "acme"}}));
    w.Start();
    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    std::string err;
    EXPECT_TRUE(etcd.real.GetPrefix("/kvcache/identity-questions/", &err).empty());
}
