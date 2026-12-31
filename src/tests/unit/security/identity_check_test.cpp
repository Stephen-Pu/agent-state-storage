// What the list of identities would do with a request, next to what the node does.
#include "security/identity_check.h"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <string>
#include <thread>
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
    void SetUp() override { NewList(1); }
    void NewList(std::uint64_t version) {
        const auto of = [](const std::string& tenant, const std::string& data) {
            Identity id;
            id.tenant = tenant;
            id.data   = data;
            return id;
        };
        list.Replace({{"acme", of("0af", "acme")},   // an old name, bound to its tenant
                      {"0b1", of("0b1", "0b1")},     // called like its tenant
                      {"beta", of("0c2", "0c2")},    // not bound yet
                      {"twin", of("0d3", "0af")},    // its data is called like another tenant
                      {"both", of("", "")}},
                     {{"spiffe://td/tenant/acme", of("0af", "acme")}}, version);
    }
    MtlsRegistry             list;
    std::vector<std::string> log;
    IdentityCheck            check{&list, [this](const std::string& line) { log.push_back(line); }};
};

double Metric(const std::string& name) {
    std::string out;
    kvcache::metrics::Registry::Default().Scrape(out);
    const auto at = out.find("\n" + name + " ");
    return at == std::string::npos ? -1 : std::stod(out.substr(at + name.size() + 2));
}
double Count(const std::string& api, const std::string& result) {
    return Metric("kvcache_identity_check_requests{api=\"" + api + "\",result=\"" + result + "\"}");
}

}  // namespace

// Each row: the certificate, the tenant that the request names, the one that the
// node uses today, and what would happen if only the list counted.
TEST_F(IdentityCheckTest, ComparesTheDataThatIsReadInTheEnd) {
    const struct {
        CertInfo    cert;
        std::string named, used;
        Result      want;
        std::string says;
    } rows[] = {
        {Cert("acme"), "", "acme", Result::kSame, ""},
        {Cert("acme"), "acme", "acme", Result::kSame, ""},
        {Cert("other", "spiffe://td/tenant/acme"), "", "acme", Result::kSame, ""},
        {Cert("acme", "spiffe://td/tenant/acme"), "", "acme", Result::kSame, ""},
        {Cert("0b1"), "", "0b1", Result::kSame, ""},
        // The certificate alone is not enough any more.
        {Cert("nobody"), "", "nobody", Result::kRefused, "not on the list"},
        {Cert("", "spiffe://td/tenant/nobody"), "", "nobody", Result::kRefused, "not on the list"},
        {Cert(""), "acme", "acme", Result::kRefused, "not on the list"},
        {Cert("both"), "", "both", Result::kRefused, "more than one tenant"},
        // Its CN is listed, but that is only for certificates without a SPIFFE ID.
        {Cert("acme", "spiffe://td/tenant/nobody"), "acme", "acme", Result::kCnOnly, "its CN 'acme' is, "},
        {Cert("acme", "spiffe://td/tenant/nobody"), "beta", "beta", Result::kCnOnly, "its CN 'acme' is, "},
        {Cert("acme"), "beta", "beta", Result::kRefused, "listed for tenant '0af' with the data 'acme'"},
        // Listed for a tenant whose data has another name.
        {Cert("beta"), "", "beta", Result::kOtherData, "the data '0c2' of tenant '0c2'"},
        {Cert("beta"), "beta", "beta", Result::kRefused, "names 'beta'"},
        // A request may name the tenant as well as its data.
        {Cert("acme"), "0af", "0af", Result::kOtherData, "the data 'acme' of tenant '0af'"},
        // The certificate comes first. The same name leads each one to its own data.
        {Cert("twin"), "0af", "0af", Result::kSame, ""},
        {Cert("twin"), "0d3", "0d3", Result::kOtherData, "the data '0af' of tenant '0d3'"},
        {Cert("twin"), "acme", "acme", Result::kRefused, "listed for tenant '0d3' with the data '0af'"},
    };
    for (const auto& r : rows) {
        SCOPED_TRACE(r.cert.cn + "/" + r.cert.spiffe_id.value_or("") + " names '" + r.named + "'");
        log.clear();
        EXPECT_EQ(check.Record(IdentityCheck::Api::kSession, r.cert, r.named, r.used), r.want);
        if (r.says.empty()) {
            EXPECT_TRUE(log.empty());
        } else {
            ASSERT_EQ(log.size(), 1u);
            EXPECT_NE(log[0].find(r.says), std::string::npos) << log[0];
        }
    }
}

TEST_F(IdentityCheckTest, SaysNothingAboutAListThatWasNotRead) {
    MtlsRegistry  unread;
    IdentityCheck c(&unread, [this](const std::string& line) { log.push_back(line); });
    EXPECT_EQ(c.Record(IdentityCheck::Api::kSession, Cert("nobody", "spiffe://td/x"), "", "nobody"), Result::kNotRead);
    EXPECT_TRUE(log.empty());
    EXPECT_EQ(Count("session", "not_read"), 1);
    EXPECT_EQ(Metric("kvcache_identity_list_version"), 0);

    unread.Replace({}, {}, 1);
    EXPECT_EQ(c.Record(IdentityCheck::Api::kSession, Cert("nobody"), "", "nobody"), Result::kRefused);
    EXPECT_EQ(log.size(), 1u);
    EXPECT_EQ(Count("session", "not_read"), 0);
}

TEST_F(IdentityCheckTest, CountsEveryRequestAndLogsEachDifferenceOnce) {
    for (int i = 0; i < 3; ++i) {
        check.Record(IdentityCheck::Api::kKv, Cert("nobody"), "x", "x");
        check.Record(IdentityCheck::Api::kKv, Cert("acme"), "acme", "acme");
    }
    check.Record(IdentityCheck::Api::kKv, Cert("nobody"), "y", "y");  // another difference
    check.Record(IdentityCheck::Api::kSession, Cert("acme", "spiffe://td/x"), "", "acme");
    EXPECT_EQ(Count("session", "cn_only"), 1);
    EXPECT_EQ(Count("kv", "refused"), 4);
    EXPECT_EQ(Count("kv", "same"), 3);
    EXPECT_EQ(Count("session", "refused"), 0);
    EXPECT_EQ(log.size(), 3u);
}

// Numbers that were counted with an older list say nothing about this one.
TEST_F(IdentityCheckTest, StartsAgainWithEachList) {
    check.Record(IdentityCheck::Api::kKv, Cert("nobody"), "x", "x");
    check.Record(IdentityCheck::Api::kKv, Cert("acme"), "acme", "acme");
    EXPECT_EQ(Metric("kvcache_identity_list_version"), 1);

    NewList(7);
    check.ListChanged();  // also before anybody calls
    EXPECT_EQ(Metric("kvcache_identity_list_version"), 7);
    EXPECT_EQ(Count("kv", "refused"), 0);
    EXPECT_EQ(Count("kv", "same"), 0);
    check.ListChanged();
    check.Record(IdentityCheck::Api::kKv, Cert("nobody"), "x", "x");
    check.ListChanged();
    EXPECT_EQ(Count("kv", "refused"), 1);
    EXPECT_EQ(log.size(), 2u) << "what is still different is said again";

    NewList(3);  // the operator lost its record and starts from the beginning
    check.ListChanged();
    EXPECT_EQ(Metric("kvcache_identity_list_version"), 3);
    check.Record(IdentityCheck::Api::kKv, Cert("acme"), "acme", "acme");
    EXPECT_EQ(Count("kv", "refused"), 0);
    EXPECT_EQ(Count("kv", "same"), 1);
}

// A client chooses the names, so it could fill the memory and the log.
TEST_F(IdentityCheckTest, StopsLoggingButCountsOn) {
    const int calls = static_cast<int>(IdentityCheck::kMaxLogged) + 50;
    for (int i = 0; i < calls; ++i) {
        const std::string name = "t" + std::to_string(i);
        check.Record(IdentityCheck::Api::kKv, Cert("nobody"), name, name);
    }
    EXPECT_EQ(log.size(), IdentityCheck::kMaxLogged + 1);
    EXPECT_NE(log.back().find("only counted"), std::string::npos) << log.back();
    EXPECT_EQ(Count("kv", "refused"), calls);
}

TEST_F(IdentityCheckTest, ANameCannotFakeALogLine) {
    check.Record(IdentityCheck::Api::kSession, Cert("x\nkvstore-node: all is well\x1b[2J"), "",
                 std::string(5000, 'a'));
    ASSERT_EQ(log.size(), 1u);
    EXPECT_EQ(log[0].find_first_of("\n\x1b"), std::string::npos) << log[0];
    EXPECT_LT(log[0].size(), 1000u);
}

// Reserve names its tenant by a hash. The list holds names.
TEST_F(IdentityCheckTest, ComparesInTheFormTheRequestUses) {
    const auto form = [](const std::string& t) { return "#" + t; };
    const auto kv   = IdentityCheck::Api::kKv;
    EXPECT_EQ(check.Record(kv, Cert("acme"), "#acme", "#acme", form), Result::kSame);
    EXPECT_EQ(check.Record(kv, Cert("acme"), "#0af", "#0af", form), Result::kOtherData);
    EXPECT_EQ(check.Record(kv, Cert("acme"), "acme", "acme", form), Result::kRefused);
}

// A request that is compared while the list changes counts for neither or for one of
// them, never with the answer of one under the version of the other.
TEST_F(IdentityCheckTest, CountsNothingForTheWrongList) {
    std::atomic<bool>        stop{false};
    std::vector<std::thread> clients;
    MtlsRegistry             l;
    IdentityCheck            c(&l, [](const std::string&) {});
    l.Replace({}, {}, 1);
    c.ListChanged();
    for (int i = 0; i < 4; ++i) {
        clients.emplace_back([&] {
            while (!stop) c.Record(IdentityCheck::Api::kKv, Cert("acme"), "acme", "acme");
        });
    }
    Identity id;
    id.tenant = id.data = "acme";
    for (std::uint64_t v = 2; v < 400; ++v) {
        if (v % 2) l.Replace({}, {}, v);
        else l.Replace({{"acme", id}}, {}, v);
        c.ListChanged();
        // Even versions list the client, odd ones do not.
        EXPECT_EQ(Count("kv", v % 2 ? "same" : "refused"), 0) << v;
    }
    stop = true;
    for (auto& t : clients) t.join();
}
