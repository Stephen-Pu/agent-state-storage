#include "security/identity_gate.h"

#include <gtest/gtest.h>

#include <chrono>
#include <string>

namespace kvcache::node::security {
namespace {

using Answer = IdentityGate::Answer;

CertInfo Cert(const std::string& cn) {
    CertInfo c;
    c.cn = cn;
    return c;
}

Identity Of(const std::string& tenant, const std::string& data) {
    Identity id;
    id.tenant = tenant;
    id.data   = data;
    return id;
}

TEST(IdentityGateTest, NobodyGetsInBeforeTheListIsRead) {
    MtlsRegistry list;
    IdentityGate gate(&list);
    const auto   d = gate.Decide(Cert("acme"), "");
    EXPECT_EQ(d.answer, Answer::kNotNow);
    EXPECT_EQ(d.data, "");
    EXPECT_FALSE(gate.HasCurrentList());
    list.Replace({}, {}, 1);
    EXPECT_TRUE(gate.HasCurrentList());  // without a limit it counts for good
}

TEST(IdentityGateTest, AnEmptyListRefusesEverybody) {
    MtlsRegistry list;
    list.Replace({}, {}, 1);
    IdentityGate gate(&list);
    for (const char* cn : {"acme", ""}) {
        const auto d = gate.Decide(Cert(cn), "");
        EXPECT_EQ(d.answer, Answer::kRefused) << cn;
        EXPECT_EQ(d.data, "") << cn;
    }
    CertInfo in_path = Cert("");
    in_path.spiffe_id = "spiffe://td/tenant/acme";
    in_path.uri_sans  = {*in_path.spiffe_id};
    EXPECT_EQ(gate.Decide(in_path, "").answer, Answer::kRefused);  // counts today
}

TEST(IdentityGateTest, WhoIsTakenOffTheListIsRefused) {
    MtlsRegistry list;
    list.Replace({{"acme", Of("0af", "acme-data")}}, {}, 1);
    IdentityGate gate(&list);
    for (const char* named : {"", "0af", "acme-data"}) {
        const auto d = gate.Decide(Cert("acme"), named);
        EXPECT_EQ(d.answer, Answer::kAllowed) << named;
        EXPECT_EQ(d.data, "acme-data") << named;
    }
    list.Replace({}, {}, 2);
    EXPECT_EQ(gate.Decide(Cert("acme"), "").answer, Answer::kRefused);
}

// The one who asks learns nothing about others, nor under which name its data is.
// An old list may lack who was approved since, and have who was withdrawn. So it says
// nothing about either.
TEST(IdentityGateTest, AnOldListSaysNothing) {
    using std::chrono::seconds;
    BootClock::time_point now = BootClock::now();
    MtlsRegistry          list;
    IdentityGate          gate(&list, seconds(30), [&] { return now; });
    const auto            both = [&] {
        const auto listed = gate.Decide(Cert("acme"), "").answer, other = gate.Decide(Cert("other"), "").answer;
        EXPECT_EQ(other, listed == Answer::kAllowed ? Answer::kRefused : listed);
        EXPECT_EQ(gate.HasCurrentList(), listed != Answer::kNotNow);
        return listed;
    };
    list.Replace({{"acme", Of("0af", "acme-data")}}, {}, 1);
    EXPECT_EQ(both(), Answer::kNotNow);  // nobody has said that this is the current one
    list.Confirm(2, now);
    EXPECT_EQ(both(), Answer::kNotNow);  // nor this one
    list.Confirm(1, now);
    EXPECT_EQ(both(), Answer::kAllowed);
    now += seconds(30);
    EXPECT_EQ(both(), Answer::kAllowed);
    now += seconds(1);
    EXPECT_EQ(both(), Answer::kNotNow);
    list.Confirm(1, now - seconds(2));
    EXPECT_EQ(both(), Answer::kAllowed);
    list.Confirm(1, now - seconds(40));  // an answer that comes late takes nothing back
    EXPECT_EQ(both(), Answer::kAllowed);

    list.Replace({{"acme", Of("0af", "acme-data")}}, {}, 2);
    EXPECT_EQ(both(), Answer::kNotNow);
    list.Replace({{"acme", Of("0af", "acme-data")}}, {}, 3, 0, now);
    EXPECT_EQ(both(), Answer::kAllowed);
}

TEST(IdentityGateTest, TheReasonNamesNoOtherTenant) {
    MtlsRegistry list;
    list.Replace({{"acme", Of("0af", "secret-name")}, {"twice", Of("", "")}}, {}, 1);
    IdentityGate gate(&list);
    for (const auto& [cn, named] : {std::pair{"acme", "beta"}, {"twice", ""}, {"nobody", ""}}) {
        const auto d = gate.Decide(Cert(cn), named);
        EXPECT_EQ(d.answer, Answer::kRefused) << cn;
        EXPECT_EQ(d.data, "") << cn;
        EXPECT_FALSE(d.why.empty()) << cn;
        for (const char* secret : {"0af", "secret-name"}) {
            EXPECT_EQ(d.why.find(secret), std::string::npos) << d.why;
        }
    }
}

// A request for cached KV can have a hash in place of a name.
TEST(IdentityGateTest, NamesInAnotherForm) {
    MtlsRegistry list;
    list.Replace({{"acme", Of("0af", "acme-data")}}, {}, 1);
    IdentityGate gate(&list);
    const auto   form = [](const std::string& name) { return "#" + name; };
    EXPECT_EQ(gate.Decide(Cert("acme"), "#0af", form).data, "acme-data");
    EXPECT_EQ(gate.Decide(Cert("acme"), "#acme-data", form).data, "acme-data");
    EXPECT_EQ(gate.Decide(Cert("acme"), "acme-data", form).answer, Answer::kRefused);
}

}  // namespace
}  // namespace kvcache::node::security
