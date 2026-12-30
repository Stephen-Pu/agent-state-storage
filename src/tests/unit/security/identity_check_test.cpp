// What the list of identities would do with a request, next to what the node does.
#include "security/identity_check.h"

#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "metrics.h"

using kvcache::node::security::CertInfo;
using kvcache::node::security::Identity;
using kvcache::node::security::IdentityCheck;
using kvcache::node::security::MtlsRegistry;
using Result = IdentityCheck::Result;

namespace {

CertInfo Cert(const std::string& cn, const std::string& spiffe = "") {
    CertInfo c;
    c.cn = cn;
    if (!spiffe.empty()) c.spiffe_id = spiffe;
    return c;
}

struct IdentityCheckTest : ::testing::Test {
    void SetUp() override {
        Identity id;
        id.tenant = "acme";
        list.UpsertMapping("acme", id);
        list.UpsertSpiffeMapping("spiffe://td/tenant/acme", id);
        id.tenant = "0123";
        list.UpsertMapping("beta", id);
        id.tenant = "";
        list.UpsertMapping("both", id);
    }
    bool                     read = true;
    MtlsRegistry             list;
    std::vector<std::string> log;
    IdentityCheck            check{&list, [this] { return read; },
                        [this](const std::string& line) { log.push_back(line); }};
};

double Count(const std::string& api, const std::string& result) {
    std::string out;
    kvcache::metrics::Registry::Default().Scrape(out);
    const std::string name = "kvcache_identity_check_total{api=\"" + api + "\",result=\"" + result + "\"} ";
    const auto        at   = out.find(name);
    return at == std::string::npos ? 0 : std::stod(out.substr(at + name.size()));
}

}  // namespace

// Each row: the certificate, the tenant that the request names, the one that the
// node uses today, and what would happen if only the list counted.
TEST_F(IdentityCheckTest, ComparesWithTheList) {
    const struct {
        CertInfo    cert;
        std::string named, used;
        Result      want;
        std::string says;
    } rows[] = {
        {Cert("acme"), "", "acme", Result::kSame, ""},
        {Cert("acme"), "acme", "acme", Result::kSame, ""},
        {Cert("other", "spiffe://td/tenant/acme"), "", "acme", Result::kSame, ""},
        // The certificate alone is not enough any more.
        {Cert("nobody"), "", "nobody", Result::kRefused, "not on the list"},
        {Cert("", "spiffe://td/tenant/nobody"), "", "nobody", Result::kRefused, "not on the list"},
        {Cert(""), "acme", "acme", Result::kRefused, "not on the list"},
        {Cert("both"), "", "both", Result::kRefused, "more than one tenant"},
        // Listed for a tenant whose data has another name.
        {Cert("beta"), "", "beta", Result::kOtherData, "'0123'"},
        {Cert("beta"), "beta", "beta", Result::kRefused, "'0123'"},
        {Cert("acme"), "beta", "beta", Result::kRefused, "'acme'"},
    };
    for (const auto& r : rows) {
        SCOPED_TRACE(r.cert.cn + "/" + r.cert.spiffe_id.value_or("") + " names '" + r.named + "'");
        log.clear();
        EXPECT_EQ(check.Record("session", r.cert, r.named, r.used), r.want);
        if (r.says.empty()) {
            EXPECT_TRUE(log.empty());
        } else {
            ASSERT_EQ(log.size(), 1u);
            EXPECT_NE(log[0].find(r.says), std::string::npos) << log[0];
        }
    }
}

TEST_F(IdentityCheckTest, SaysNothingAboutAListThatWasNotRead) {
    read = false;
    EXPECT_EQ(check.Record("session", Cert("nobody"), "", "nobody"), Result::kNotRead);
    EXPECT_TRUE(log.empty());
    read = true;
    EXPECT_EQ(check.Record("session", Cert("nobody"), "", "nobody"), Result::kRefused);
    EXPECT_EQ(log.size(), 1u);
}

TEST_F(IdentityCheckTest, CountsEveryRequestAndLogsEachDifferenceOnce) {
    const double refused = Count("kv", "refused"), same = Count("kv", "same");
    for (int i = 0; i < 3; ++i) {
        check.Record("kv", Cert("nobody"), "x", "x");
        check.Record("kv", Cert("acme"), "acme", "acme");
    }
    check.Record("kv", Cert("nobody"), "y", "y");  // another difference
    EXPECT_EQ(Count("kv", "refused") - refused, 4);
    EXPECT_EQ(Count("kv", "same") - same, 3);
    EXPECT_EQ(log.size(), 2u);
}

// A client chooses the names, so it could fill the memory and the log.
TEST_F(IdentityCheckTest, StopsLoggingButCountsOn) {
    const double before = Count("kv", "refused");
    const int    calls  = static_cast<int>(IdentityCheck::kMaxLogged) + 50;
    for (int i = 0; i < calls; ++i) {
        const std::string name = "t" + std::to_string(i);
        check.Record("kv", Cert("nobody"), name, name);
    }
    EXPECT_EQ(log.size(), IdentityCheck::kMaxLogged + 1);
    EXPECT_NE(log.back().find("only counted"), std::string::npos) << log.back();
    EXPECT_EQ(Count("kv", "refused") - before, calls);
}

TEST_F(IdentityCheckTest, ANameCannotFakeALogLine) {
    check.Record("session", Cert("x\nkvstore-node: all is well\x1b[2J"), "", std::string(5000, 'a'));
    ASSERT_EQ(log.size(), 1u);
    EXPECT_EQ(log[0].find_first_of("\n\x1b"), std::string::npos) << log[0];
    EXPECT_LT(log[0].size(), 1000u);
}

// Reserve names its tenant by a hash. The list holds names.
TEST_F(IdentityCheckTest, ComparesInTheFormTheRequestUses) {
    const auto form = [](const std::string& t) { return "#" + t; };
    EXPECT_EQ(check.Record("kv", Cert("acme"), "#acme", "#acme", form), Result::kSame);
    EXPECT_EQ(check.Record("kv", Cert("acme"), "acme", "acme", form), Result::kRefused);
}
