#include "security/mtls.h"

#include <gtest/gtest.h>

using namespace kvcache::node::security;

TEST(MtlsRegistryTest, UpsertResolveRemove) {
    MtlsRegistry r;
    Identity id;
    id.kind = IdentityKind::kTenant;
    id.cn = "tenant-A";
    id.display_name = "Tenant Alpha";
    EXPECT_TRUE(r.UpsertMapping("tenant-A", id));
    auto got = r.Resolve("tenant-A");
    ASSERT_TRUE(got.has_value());
    EXPECT_EQ(got->kind, IdentityKind::kTenant);
    EXPECT_EQ(got->display_name, "Tenant Alpha");
    EXPECT_TRUE(r.RemoveMapping("tenant-A"));
    EXPECT_FALSE(r.Resolve("tenant-A").has_value());
}

TEST(MtlsRegistryTest, ExtractCnFromFakeSubjectString) {
    // This fake "Subject:" line is NOT a valid PEM cert. The fallback
    // string-scan parser extracts the CN= token from it; the real
    // OpenSSL parser correctly rejects it (it's not a cert). Branch
    // the expectation on which parser is compiled in.
    auto cn = MtlsRegistry::ExtractCnFromPem(
        "Subject: O=Acme, CN=kvagent-node-1, OU=infra\n");
    if (MtlsRegistry::HasRealParser()) {
        EXPECT_FALSE(cn.has_value())
            << "real X.509 parser must reject a non-cert blob";
    } else {
        ASSERT_TRUE(cn.has_value());
        EXPECT_EQ(*cn, "kvagent-node-1");
    }
}

TEST(MtlsRegistryTest, ExtractCnReturnsNulloptOnMissing) {
    // No CN= marker AND not a valid cert — both parsers return nullopt.
    auto cn = MtlsRegistry::ExtractCnFromPem("Subject: O=Acme\n");
    EXPECT_FALSE(cn.has_value());
}

// Phase B8 — a real, self-signed leaf cert (RSA-2048) with:
//   Subject: O=Acme, CN=kvagent-node-1
//   subjectAltName: DNS:node-1.kvcache.svc,
//                   URI:spiffe://kvcache.example/node/node-1
// Generated once with `openssl req -x509` and pinned here so the test
// is hermetic (no openssl(1) at test time). Valid until 2036.
static const char* kTestLeafPem =
    "-----BEGIN CERTIFICATE-----\n"
    "MIIDRDCCAiygAwIBAgIUN582WEUR3GJ9qBwodgaX2qRUw0wwDQYJKoZIhvcNAQEL\n"
    "BQAwKDENMAsGA1UECgwEQWNtZTEXMBUGA1UEAwwOa3ZhZ2VudC1ub2RlLTEwHhcN\n"
    "MjYwNjAyMTgwMjAwWhcNMzYwNTMwMTgwMjAwWjAoMQ0wCwYDVQQKDARBY21lMRcw\n"
    "FQYDVQQDDA5rdmFnZW50LW5vZGUtMTCCASIwDQYJKoZIhvcNAQEBBQADggEPADCC\n"
    "AQoCggEBAK1qaOzITxkzOAaa3JYdaLz3b5ORNSNK8K0nJ3o80rTREuIh1ubwcJdl\n"
    "tlgGeKPxAXJ+D8ZlL/3hJKhZqh8YGOZT0hyZF7r+KzBf9aYj+PA2GOX6LaG/N7rn\n"
    "ufhF+gIe5wWvenoHtNWzB+KN6XCe1sfWrmuKqvzif5HrtuYIdrwDH1XOgTxR/5N4\n"
    "ZJ1V6GpNJFt0DrRHOYfRFkNHVzcpzEj76TuknK/1hVMpMthKJnqADMYpcCBwuPip\n"
    "g+GLWaxG4jN59BwD9cmu14ztRUWHMtpq+RG29/9L55jLSUAtMdJQPKDYFGUOxCOB\n"
    "+86fbiT/lR9M3GdmCR9fexa77SLrvAECAwEAAaNmMGQwQwYDVR0RBDwwOoISbm9k\n"
    "ZS0xLmt2Y2FjaGUuc3ZjhiRzcGlmZmU6Ly9rdmNhY2hlLmV4YW1wbGUvbm9kZS9u\n"
    "b2RlLTEwHQYDVR0OBBYEFO2WcdUn40+xC5XKGibxrhoWW38RMA0GCSqGSIb3DQEB\n"
    "CwUAA4IBAQBZJ3FOq29En2l7Z+iKeO2W2AbQm0RHPSqEN78u6BsD1uhR8Q9P97EX\n"
    "eqydYnoLzXJ3djYgpA57KtdJJR6DvHF3j3tg1NiUMMoLQu7Fu+S1CllsCI1kCiFP\n"
    "XdfM2ue2T463SqfZ+Z1nvbB5dxb17lCfIDc89DG9B6yv9EmjrDDGCeoR/56/6KXr\n"
    "0+Vf++5c/uIKwt/zE8zSPHyZBP4wjvE6IIEEAHlD3gJPKgur9ChS0Whh1F/0PrUX\n"
    "SHB1OyL7PHwhd+g6ynXxeTsefo5O/TCNti88RSDuAiHu4geV1Wnl4A0D8EmpLNDe\n"
    "4remVuPFy4rhUAJG4ouBj/RwcZjoPUbF\n"
    "-----END CERTIFICATE-----\n";

TEST(MtlsRegistryTest, ParsePemExtractsCnFromRealCert) {
    if (!MtlsRegistry::HasRealParser()) {
        GTEST_SKIP() << "built without OpenSSL — real X.509 parse unavailable";
    }
    auto info = MtlsRegistry::ParsePem(kTestLeafPem);
    ASSERT_TRUE(info.has_value());
    EXPECT_EQ(info->cn, "kvagent-node-1");
}

TEST(MtlsRegistryTest, ParsePemExtractsDnsAndUriSans) {
    if (!MtlsRegistry::HasRealParser()) {
        GTEST_SKIP() << "built without OpenSSL";
    }
    auto info = MtlsRegistry::ParsePem(kTestLeafPem);
    ASSERT_TRUE(info.has_value());
    ASSERT_EQ(info->dns_sans.size(), 1u);
    EXPECT_EQ(info->dns_sans[0], "node-1.kvcache.svc");
    ASSERT_EQ(info->uri_sans.size(), 1u);
    EXPECT_EQ(info->uri_sans[0], "spiffe://kvcache.example/node/node-1");
}

TEST(MtlsRegistryTest, ParsePemExtractsSpiffeId) {
    if (!MtlsRegistry::HasRealParser()) {
        GTEST_SKIP() << "built without OpenSSL";
    }
    auto info = MtlsRegistry::ParsePem(kTestLeafPem);
    ASSERT_TRUE(info.has_value());
    ASSERT_TRUE(info->spiffe_id.has_value());
    EXPECT_EQ(*info->spiffe_id, "spiffe://kvcache.example/node/node-1");
}

TEST(MtlsRegistryTest, ExtractCnFromRealCertViaWrapper) {
    if (!MtlsRegistry::HasRealParser()) {
        GTEST_SKIP() << "built without OpenSSL";
    }
    auto cn = MtlsRegistry::ExtractCnFromPem(kTestLeafPem);
    ASSERT_TRUE(cn.has_value());
    EXPECT_EQ(*cn, "kvagent-node-1");
}

TEST(MtlsRegistryTest, ParsePemRejectsGarbage) {
    if (!MtlsRegistry::HasRealParser()) {
        GTEST_SKIP() << "built without OpenSSL";
    }
    // A PEM-ish blob that isn't a valid cert — real parse must reject it.
    auto info = MtlsRegistry::ParsePem(
        "-----BEGIN CERTIFICATE-----\nnot base64 at all!!!\n"
        "-----END CERTIFICATE-----\n");
    EXPECT_FALSE(info.has_value());
}

// ===== Phase B8.1 — SPIFFE-first authz =====================================

TEST(SpiffeParseTest, ParsesWellFormedId) {
    auto id = MtlsRegistry::ParseSpiffeId("spiffe://kvcache.example/node/node-1");
    ASSERT_TRUE(id.has_value());
    EXPECT_EQ(id->trust_domain, "kvcache.example");
    EXPECT_EQ(id->path, "/node/node-1");
}

TEST(SpiffeParseTest, ParsesBareDomain) {
    auto id = MtlsRegistry::ParseSpiffeId("spiffe://kvcache.example");
    ASSERT_TRUE(id.has_value());
    EXPECT_EQ(id->trust_domain, "kvcache.example");
    EXPECT_TRUE(id->path.empty());
}

TEST(SpiffeParseTest, RejectsMalformed) {
    EXPECT_FALSE(MtlsRegistry::ParseSpiffeId("").has_value());
    EXPECT_FALSE(MtlsRegistry::ParseSpiffeId("https://kvcache.example/x").has_value());
    EXPECT_FALSE(MtlsRegistry::ParseSpiffeId("spiffe://").has_value());      // empty td
    EXPECT_FALSE(MtlsRegistry::ParseSpiffeId("spiffe:///path").has_value()); // empty td
    EXPECT_FALSE(MtlsRegistry::ParseSpiffeId("spiffe://td/").has_value());   // bare slash
}

TEST(SpiffeAuthzTest, UpsertResolveRemoveBySpiffe) {
    MtlsRegistry r;
    Identity id;
    id.kind = IdentityKind::kInternal;
    id.cn = "ignored";
    id.display_name = "Node One";
    const std::string sid = "spiffe://kvcache.example/node/node-1";
    EXPECT_TRUE(r.UpsertSpiffeMapping(sid, id));
    EXPECT_EQ(r.SpiffeSize(), 1u);
    auto got = r.ResolveBySpiffe(sid);
    ASSERT_TRUE(got.has_value());
    EXPECT_EQ(got->display_name, "Node One");
    EXPECT_TRUE(r.RemoveSpiffeMapping(sid));
    EXPECT_FALSE(r.ResolveBySpiffe(sid).has_value());
}

TEST(SpiffeAuthzTest, ResolveCertPrefersSpiffeOverCn) {
    MtlsRegistry r;
    Identity cnId;   cnId.display_name = "via-CN";
    Identity sidId;  sidId.display_name = "via-SPIFFE";
    r.UpsertMapping("kvagent-node-1", cnId);
    r.UpsertSpiffeMapping("spiffe://kvcache.example/node/node-1", sidId);

    CertInfo cert;
    cert.cn = "kvagent-node-1";
    cert.spiffe_id = "spiffe://kvcache.example/node/node-1";
    auto got = r.ResolveCert(cert);
    ASSERT_TRUE(got.has_value());
    EXPECT_EQ(got->display_name, "via-SPIFFE") << "SPIFFE must win over CN";
}

// Or a certificate would still be let in by its CN after its SPIFFE ID was withdrawn.
TEST(SpiffeAuthzTest, ACertificateWithASpiffeIdCountsOnlyByThat) {
    const std::string id = "spiffe://td/a", other = "spiffe://td/b";
    MtlsRegistry      r;
    r.UpsertMapping("listed", {});
    r.UpsertSpiffeMapping(id, {});
    const auto resolve = [&](const std::string& cn, const std::vector<std::string>& uris, bool* cn_listed) {
        CertInfo cert;
        cert.cn       = cn;
        cert.uri_sans = uris;
        if (!uris.empty()) cert.spiffe_id = uris[0];
        return r.ResolveCert(cert, nullptr, cn_listed).has_value();
    };
    const struct {
        std::string              cn;
        std::vector<std::string> uris;
        bool                     found, cn_listed;
    } rows[] = {
        {"listed", {}, true, false},
        {"listed", {id}, true, true},
        {"other", {id}, true, false},
        {"other", {other}, false, false},
        {"", {other}, false, false},
        {"listed", {other}, false, true},
        {"listed", {"spiffe://"}, false, true},  // not a SPIFFE ID, but meant to be one
        {"other", {id, other}, false, false},    // which one is it?
        {"other", {other, id}, false, false},
        {"listed", {id, other}, false, true},
    };
    for (const auto& row : rows) {
        SCOPED_TRACE(row.cn + " " + ::testing::PrintToString(row.uris));
        bool cn_listed = !row.cn_listed;
        EXPECT_EQ(resolve(row.cn, row.uris, &cn_listed), row.found);
        EXPECT_EQ(cn_listed, row.cn_listed);
        EXPECT_EQ(resolve(row.cn, row.uris, nullptr), row.found);
    }
}

TEST(SpiffeAuthzTest, ResolveCertCnOnlyWhenNoSpiffe) {
    MtlsRegistry r;
    Identity cnId; cnId.display_name = "via-CN";
    r.UpsertMapping("kvagent-node-1", cnId);
    CertInfo cert;
    cert.cn = "kvagent-node-1";  // no spiffe_id
    auto got = r.ResolveCert(cert);
    ASSERT_TRUE(got.has_value());
    EXPECT_EQ(got->display_name, "via-CN");
}

TEST(SpiffeAuthzTest, TrustDomainMismatchRefusesAndDoesNotFallBack) {
    MtlsRegistry r;
    r.SetRequiredTrustDomain("kvcache.example");
    Identity cnId; cnId.display_name = "via-CN";
    r.UpsertMapping("kvagent-node-1", cnId);  // CN would otherwise match

    CertInfo cert;
    cert.cn = "kvagent-node-1";
    cert.spiffe_id = "spiffe://rogue.evil/node/node-1";  // foreign trust domain
    r.UpsertSpiffeMapping(*cert.spiffe_id, {});          // not even if it is listed
    auto got = r.ResolveCert(cert);
    EXPECT_FALSE(got.has_value())
        << "foreign trust domain must refuse, not fall back to a CN match";
}

TEST(SpiffeAuthzTest, TrustDomainMatchResolves) {
    MtlsRegistry r;
    r.SetRequiredTrustDomain("kvcache.example");
    Identity sidId; sidId.display_name = "via-SPIFFE";
    r.UpsertSpiffeMapping("spiffe://kvcache.example/node/node-1", sidId);
    CertInfo cert;
    cert.spiffe_id = "spiffe://kvcache.example/node/node-1";
    auto got = r.ResolveCert(cert);
    ASSERT_TRUE(got.has_value());
    EXPECT_EQ(got->display_name, "via-SPIFFE");
}

// ===== Phase B8.2 — ResolveTenant (binding decision) =======================

TEST(TenantFromSpiffePathTest, ExtractsTenantSegment) {
    EXPECT_EQ(*MtlsRegistry::TenantFromSpiffePath(
                  "spiffe://kvcache.example/tenant/acme"), "acme");
    EXPECT_EQ(*MtlsRegistry::TenantFromSpiffePath(
                  "spiffe://kvcache.example/ns/x/tenant/acme/workload/w"), "acme");
}

TEST(TenantFromSpiffePathTest, NulloptWhenNoTenantSegment) {
    EXPECT_FALSE(MtlsRegistry::TenantFromSpiffePath(
                     "spiffe://kvcache.example/workload/w").has_value());
    EXPECT_FALSE(MtlsRegistry::TenantFromSpiffePath("not-a-spiffe").has_value());
    EXPECT_FALSE(MtlsRegistry::TenantFromSpiffePath(
                     "spiffe://kvcache.example/tenant/").has_value());  // empty id
}

TEST(ResolveTenantTest, CnFallbackWhenNoRegistryNoSpiffe) {
    CertInfo cert;
    cert.cn = "tenant-a";
    auto t = MtlsRegistry::ResolveTenant(cert, /*registry=*/nullptr);
    ASSERT_TRUE(t.has_value());
    EXPECT_EQ(*t, "tenant-a");  // historical Scheme-C: CN IS the tenant
}

TEST(ResolveTenantTest, SpiffePathBeatsCnWhenNoRegistry) {
    CertInfo cert;
    cert.cn = "cn-tenant";
    cert.spiffe_id = "spiffe://kvcache.example/tenant/spiffe-tenant";
    auto t = MtlsRegistry::ResolveTenant(cert, nullptr);
    ASSERT_TRUE(t.has_value());
    EXPECT_EQ(*t, "spiffe-tenant") << "SPIFFE path must win over CN";
}

TEST(ResolveTenantTest, RegistryTableBeatsSpiffePathAndCn) {
    MtlsRegistry r;
    Identity id;
    id.tenant = "table-tenant";
    r.UpsertSpiffeMapping("spiffe://kvcache.example/node/n1", id);

    CertInfo cert;
    cert.cn = "cn-tenant";
    cert.spiffe_id = "spiffe://kvcache.example/node/n1";  // mapped, no /tenant/ seg
    auto t = MtlsRegistry::ResolveTenant(cert, &r);
    ASSERT_TRUE(t.has_value());
    EXPECT_EQ(*t, "table-tenant") << "registry table is highest precedence";
}

TEST(ResolveTenantTest, FallsThroughTableMissToSpiffePath) {
    MtlsRegistry r;  // empty table
    CertInfo cert;
    cert.cn = "cn-tenant";
    cert.spiffe_id = "spiffe://kvcache.example/tenant/path-tenant";
    auto t = MtlsRegistry::ResolveTenant(cert, &r);
    ASSERT_TRUE(t.has_value());
    EXPECT_EQ(*t, "path-tenant") << "table miss → SPIFFE path";
}

TEST(ResolveTenantTest, NulloptWhenNothingResolves) {
    CertInfo cert;  // no cn, no spiffe
    EXPECT_FALSE(MtlsRegistry::ResolveTenant(cert, nullptr).has_value());
}

TEST(ResolveTenantTest, TableEntryWithoutTenantFallsThrough) {
    MtlsRegistry r;
    Identity id;  // .tenant left empty (e.g. an internal/admin identity)
    r.UpsertSpiffeMapping("spiffe://kvcache.example/node/n1", id);
    CertInfo cert;
    cert.cn = "cn-tenant";
    cert.spiffe_id = "spiffe://kvcache.example/node/n1";
    auto t = MtlsRegistry::ResolveTenant(cert, &r);
    ASSERT_TRUE(t.has_value());
    EXPECT_EQ(*t, "cn-tenant") << "empty .tenant → fall through (no /tenant/ seg → CN)";
}

// ----- Phase A11 — internal-workload SPIFFE identity ----------------------

TEST(WorkloadIdentityTest, ParsesNodeCpAgent) {
    auto n = MtlsRegistry::ParseWorkloadIdentity("spiffe://kvcache.example/node/n1");
    ASSERT_TRUE(n.has_value());
    EXPECT_EQ(n->kind, MtlsRegistry::WorkloadKind::kNode);
    EXPECT_EQ(n->id, "n1");
    EXPECT_EQ(n->trust_domain, "kvcache.example");

    auto cp = MtlsRegistry::ParseWorkloadIdentity("spiffe://kvcache.example/cp");
    ASSERT_TRUE(cp.has_value());
    EXPECT_EQ(cp->kind, MtlsRegistry::WorkloadKind::kControlPlane);
    EXPECT_EQ(cp->id, "") << "cp is a singleton — empty id allowed";

    auto cp2 = MtlsRegistry::ParseWorkloadIdentity("spiffe://kvcache.example/cp/leader-0");
    ASSERT_TRUE(cp2.has_value());
    EXPECT_EQ(cp2->kind, MtlsRegistry::WorkloadKind::kControlPlane);
    EXPECT_EQ(cp2->id, "leader-0");

    auto a = MtlsRegistry::ParseWorkloadIdentity("spiffe://kvcache.example/kvagent/a7");
    ASSERT_TRUE(a.has_value());
    EXPECT_EQ(a->kind, MtlsRegistry::WorkloadKind::kAgent);
    EXPECT_EQ(a->id, "a7");
}

TEST(WorkloadIdentityTest, RejectsTenantAndUnknownAndMalformed) {
    // A tenant SVID is NOT an internal workload.
    EXPECT_FALSE(MtlsRegistry::ParseWorkloadIdentity(
        "spiffe://kvcache.example/tenant/acme").has_value());
    // Unknown kind.
    EXPECT_FALSE(MtlsRegistry::ParseWorkloadIdentity(
        "spiffe://kvcache.example/frobnicator/x").has_value());
    // node with no id.
    EXPECT_FALSE(MtlsRegistry::ParseWorkloadIdentity(
        "spiffe://kvcache.example/node").has_value());
    // Bare trust domain (no kind).
    EXPECT_FALSE(MtlsRegistry::ParseWorkloadIdentity(
        "spiffe://kvcache.example").has_value());
    // Not a SPIFFE URI at all.
    EXPECT_FALSE(MtlsRegistry::ParseWorkloadIdentity("https://nope").has_value());
}

TEST(VerifyInternalPeerTest, AcceptsMatchingWorkloadRejectsForeignAndTenant) {
    // Valid node SVID in the required trust domain → accepted.
    CertInfo node_cert;
    node_cert.spiffe_id = "spiffe://kvcache.example/node/n1";
    auto ok = MtlsRegistry::VerifyInternalPeer(node_cert, "kvcache.example");
    ASSERT_TRUE(ok.has_value());
    EXPECT_EQ(ok->kind, MtlsRegistry::WorkloadKind::kNode);
    EXPECT_EQ(ok->id, "n1");

    // Same SVID but a foreign/rogue trust domain → rejected.
    EXPECT_FALSE(MtlsRegistry::VerifyInternalPeer(node_cert, "attacker.tld").has_value());

    // A tenant SVID must NOT authenticate as an internal peer.
    CertInfo tenant_cert;
    tenant_cert.spiffe_id = "spiffe://kvcache.example/tenant/acme";
    EXPECT_FALSE(MtlsRegistry::VerifyInternalPeer(tenant_cert, "kvcache.example").has_value());

    // A CN-only cert (no SPIFFE SVID) must NOT authenticate as an internal peer.
    CertInfo cn_only;
    cn_only.cn = "some-internal-cn";
    EXPECT_FALSE(MtlsRegistry::VerifyInternalPeer(cn_only, "kvcache.example").has_value());
}

TEST(VerifyInternalPeerTest, EmptyRequiredTrustDomainAcceptsAnyDomain) {
    CertInfo cert;
    cert.spiffe_id = "spiffe://some.other.td/node/n9";
    // No trust-domain requirement → accept the workload regardless of domain.
    auto ok = MtlsRegistry::VerifyInternalPeer(cert, "");
    ASSERT_TRUE(ok.has_value());
    EXPECT_EQ(ok->kind, MtlsRegistry::WorkloadKind::kNode);
}
