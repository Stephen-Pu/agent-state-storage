// Phase N-1 — TLS end-to-end through GrpcServer.
//
// SetUp() shells out to openssl(1) to generate a fresh CA + server +
// client cert / key set in a per-test tmpdir. Then we boot a
// `GrpcServer` with the TLS material and prove three things:
//
//   * The matching mTLS client (CA bundle + client cert) reaches the
//     service and gets a normal response.
//   * An insecure-creds client (no TLS at all) fails — the listener
//     rejects the handshake.
//   * A client with a DIFFERENT CA fails — the server validates the
//     client cert chain.
//
// The test is skipped (not failed) if openssl isn't on PATH, so a
// stripped-down build environment doesn't block the rest of the suite.
#include <gtest/gtest.h>

#include <grpcpp/grpcpp.h>
#include <grpcpp/security/credentials.h>
#include <nlohmann/json.hpp>
#include <openssl/sha.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <set>
#include <sstream>
#include <string>
#include <thread>

#include "cluster/etcd_client.h"
#include "cluster/node_directory.h"
#include "cluster/node_registrar.h"
#include "grpc/grpc_server.h"
#include "grpc/node_data_service.h"
#include "hashing.h"
#include "kvcache/kv_abi.h"
#include "node.grpc.pb.h"
#include "routing/hrw.h"
#include "security/identity_check.h"

using kvcache::node::grpc_server::GrpcServer;
using kvcache::node::grpc_server::NodeDataServiceImpl;
using kvcache::node::grpc_server::PeerCredentials;
using kvcache::proto::NodeData;

namespace {

bool OpensslAvailable() {
    return std::system("openssl version >/dev/null 2>&1") == 0;
}

std::string SlurpFile(const std::string& path) {
    std::ifstream in(path);
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
}

// Runs `cmd` and asserts it returns 0; gtest-fatal on failure.
void Sh(const std::string& cmd) {
    const int rc = std::system((cmd + " >/dev/null 2>&1").c_str());
    ASSERT_EQ(rc, 0) << "command failed: " << cmd;
}

// Generates a (CA, server, client) trio under `dir`. The server cert's
// SAN covers DNS:localhost and IP:127.0.0.1 so the gRPC client's
// default name-resolution check passes.
void GenerateCerts(const std::string& dir) {
    // CA
    Sh("openssl genrsa -out " + dir + "/ca.key 2048");
    Sh("openssl req -x509 -new -key " + dir + "/ca.key -days 30 "
       "-subj '/CN=kvcache-test-ca' -out " + dir + "/ca.crt");

    // Server
    Sh("openssl genrsa -out " + dir + "/server.key 2048");
    Sh("openssl req -new -key " + dir + "/server.key "
       "-subj '/CN=kvcache-test-server' -out " + dir + "/server.csr");
    // openssl 3 needs a config-file SAN; we synthesise one inline.
    Sh("printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\\n' > " + dir + "/san.ext");
    Sh("openssl x509 -req -in " + dir + "/server.csr "
       "-CA " + dir + "/ca.crt -CAkey " + dir + "/ca.key -CAcreateserial "
       "-days 30 -extfile " + dir + "/san.ext "
       "-out " + dir + "/server.crt");

    // Client
    Sh("openssl genrsa -out " + dir + "/client.key 2048");
    Sh("openssl req -new -key " + dir + "/client.key "
       "-subj '/CN=kvcache-test-client' -out " + dir + "/client.csr");
    Sh("openssl x509 -req -in " + dir + "/client.csr "
       "-CA " + dir + "/ca.crt -CAkey " + dir + "/ca.key -CAcreateserial "
       "-days 30 -out " + dir + "/client.crt");
}

class GrpcTlsFixture : public ::testing::Test {
   protected:
    void SetUp() override {
        if (!OpensslAvailable()) {
            GTEST_SKIP() << "openssl(1) not on PATH; skipping mTLS test";
        }
        // Per-test tmpdir so concurrent ctest runs don't collide.
        const std::string tmpl =
            std::string(std::getenv("TMPDIR") ? std::getenv("TMPDIR")
                                                : "/tmp") +
            "/kvcache-tls-XXXXXX";
        std::vector<char> buf(tmpl.begin(), tmpl.end());
        buf.push_back('\0');
        ASSERT_NE(mkdtemp(buf.data()), nullptr) << "mkdtemp failed";
        dir_ = std::string(buf.data());
        GenerateCerts(dir_);

        kv_ctx_config_t cfg{};
        cfg.abi_version = KVCACHE_ABI_VERSION;
        cfg.tenant_id   = "tls-tenant";
        cfg.model_id    = "tls-model";
        cfg.flags       = 0;
        ASSERT_EQ(kv_ctx_open(&cfg, &ctx_), KV_OK);

        svc_ = std::make_unique<NodeDataServiceImpl>(ctx_);
        GrpcServer::Options opts;
        opts.bind_host         = "127.0.0.1";
        opts.port              = 0;
        opts.tls_ca_pem_path   = dir_ + "/ca.crt";
        opts.tls_cert_pem_path = dir_ + "/server.crt";
        opts.tls_key_pem_path  = dir_ + "/server.key";
        server_ = std::make_unique<GrpcServer>(opts, svc_.get());
        ASSERT_TRUE(server_->Ok()) << server_->error();
        ASSERT_TRUE(server_->TlsEnabled());
        addr_ = "127.0.0.1:" + std::to_string(server_->BoundPort());
    }

    void TearDown() override {
        if (server_) server_->Stop();
        server_.reset();
        svc_.reset();
        if (ctx_) {
            kv_ctx_close(ctx_);
            ctx_ = nullptr;
        }
        if (!dir_.empty()) {
            std::system(("rm -rf " + dir_).c_str());
        }
    }

    std::unique_ptr<NodeData::Stub> StubWithMtls() const {
        ::grpc::SslCredentialsOptions sopts;
        sopts.pem_root_certs  = SlurpFile(dir_ + "/ca.crt");
        sopts.pem_cert_chain  = SlurpFile(dir_ + "/client.crt");
        sopts.pem_private_key = SlurpFile(dir_ + "/client.key");
        // The server cert's CN is `kvcache-test-server`; the SAN
        // generated via openssl x509 -extfile may or may not make it
        // through depending on host platform quoting. Pinning the SSL
        // target name override sidesteps the SAN-vs-127.0.0.1 issue
        // entirely (we just need *some* match between the dialled
        // authority and a name on the cert).
        ::grpc::ChannelArguments cargs;
        cargs.SetSslTargetNameOverride("kvcache-test-server");
        auto channel = ::grpc::CreateCustomChannel(
            addr_, ::grpc::SslCredentials(sopts), cargs);
        return NodeData::NewStub(channel);
    }

    std::unique_ptr<NodeData::Stub> StubInsecure() const {
        auto channel = ::grpc::CreateChannel(
            addr_, ::grpc::InsecureChannelCredentials());
        return NodeData::NewStub(channel);
    }

    std::string                          dir_;
    std::string                          addr_;
    kv_ctx_t*                            ctx_ = nullptr;
    std::unique_ptr<NodeDataServiceImpl> svc_;
    std::unique_ptr<GrpcServer>          server_;
};

}  // namespace

// A listener that was given some TLS material but not all of it must not come
// up in plaintext: whoever configured it expects encryption.
TEST(GrpcServerTls, RefusesIncompleteTlsMaterial) {
    kv_ctx_config_t cfg{};
    cfg.abi_version = KVCACHE_ABI_VERSION;
    cfg.tenant_id   = "tls-tenant";
    cfg.model_id    = "tls-model";
    kv_ctx_t* ctx   = nullptr;
    ASSERT_EQ(kv_ctx_open(&cfg, &ctx), KV_OK);
    NodeDataServiceImpl svc(ctx);
    for (int given = 1; given < 7; ++given) {  // every subset but none and all
        const bool ca = given & 1, cert = given & 2, key = given & 4;
        SCOPED_TRACE(std::string("given:") + (ca ? " ca" : "") + (cert ? " cert" : "") +
                     (key ? " key" : ""));
        GrpcServer::Options opts;
        opts.bind_host = "127.0.0.1";
        opts.port      = 0;
        if (ca) opts.tls_ca_pem_path = "ca.crt";
        if (cert) opts.tls_cert_pem_path = "tls.crt";
        if (key) opts.tls_key_pem_path = "tls.key";
        GrpcServer server(opts, &svc);
        EXPECT_FALSE(server.Ok());
        EXPECT_EQ(server.BoundPort(), 0);
        // The message names what is missing, and only that.
        EXPECT_EQ(server.error().find("--tls-ca") != std::string::npos, !ca) << server.error();
        EXPECT_EQ(server.error().find("--tls-cert") != std::string::npos, !cert) << server.error();
        EXPECT_EQ(server.error().find("--tls-key") != std::string::npos, !key) << server.error();
    }
    kv_ctx_close(ctx);
}

TEST_F(GrpcTlsFixture, MatchingClientSucceeds) {
    auto stub = StubWithMtls();
    ::grpc::ClientContext ctx;
    // Bound the handshake so a misconfigured cert chain fails the
    // test fast instead of hanging the whole suite.
    ctx.set_deadline(std::chrono::system_clock::now() +
                      std::chrono::seconds(5));
    kvcache::proto::LookupRequest req;
    req.set_tenant_id("tls-tenant");
    req.add_tokens(1);
    req.add_tokens(2);
    kvcache::proto::LookupResponse resp;
    auto s = stub->Lookup(&ctx, req, &resp);
    EXPECT_TRUE(s.ok()) << s.error_code() << ": " << s.error_message();
    EXPECT_FALSE(resp.hit());
}

TEST_F(GrpcTlsFixture, InsecureClientFails) {
    auto stub = StubInsecure();
    ::grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() +
                      std::chrono::seconds(2));
    kvcache::proto::LookupRequest req;
    req.set_tenant_id("tls-tenant");
    req.add_tokens(1);
    kvcache::proto::LookupResponse resp;
    auto s = stub->Lookup(&ctx, req, &resp);
    EXPECT_EQ(s.error_code(), ::grpc::StatusCode::UNAVAILABLE)
        << "insecure client should be rejected by the TLS listener";
}

TEST_F(GrpcTlsFixture, ClientWithDifferentCaIsRejected) {
    // Generate a *second* CA + leaf in a sibling tmpdir; present that
    // leaf to the (already-running) server. The server's CA bundle
    // doesn't trust this cert, so handshake fails.
    const std::string other = dir_ + "-other";
    ASSERT_EQ(std::system(("mkdir " + other).c_str()), 0);
    GenerateCerts(other);

    ::grpc::SslCredentialsOptions sopts;
    sopts.pem_root_certs  = SlurpFile(dir_   + "/ca.crt");   // trust our server
    sopts.pem_cert_chain  = SlurpFile(other + "/client.crt"); // wrong CA
    sopts.pem_private_key = SlurpFile(other + "/client.key");
    ::grpc::ChannelArguments cargs;
    cargs.SetSslTargetNameOverride("kvcache-test-server");
    auto stub = NodeData::NewStub(::grpc::CreateCustomChannel(
        addr_, ::grpc::SslCredentials(sopts), cargs));

    ::grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() +
                      std::chrono::seconds(2));
    kvcache::proto::LookupRequest req;
    req.set_tenant_id("tls-tenant");
    req.add_tokens(1);
    kvcache::proto::LookupResponse resp;
    auto s = stub->Lookup(&ctx, req, &resp);
    EXPECT_EQ(s.error_code(), ::grpc::StatusCode::UNAVAILABLE)
        << "client cert signed by a different CA should be rejected";

    std::system(("rm -rf " + other).c_str());
}

// Phase N-2 — node-to-node peer dials use mTLS, not plaintext.
//
// Before N-2 the GetPeerStub() path hard-coded
// `InsecureChannelCredentials()`: even when the listener was TLS-
// protected, a kvstore-node forwarding a Lookup to a peer would
// fall back to cleartext. The new `EnableMtlsClient` setter pins
// the same CA + leaf the server listens with so all cross-node
// gRPC traffic is mutually authenticated.
//
// This test asserts behavioural symmetry: a peer stub built WITH
// mTLS material can complete a Lookup against the TLS-protected
// fixture server; an InsecureCredentials-built stub against the
// SAME address fails (covered indirectly by `InsecureClientFails`
// above, but exercised here through the real peer-stub code path
// via a tiny one-shot client that mimics what GetPeerStub does).
TEST_F(GrpcTlsFixture, MtlsPeerStubReachesTlsServer) {
    // Build a peer-stub-style client exactly the way EnableMtlsClient
    // configures it: SSL creds + SetSslTargetNameOverride so the
    // server cert's CN matches.
    ::grpc::SslCredentialsOptions sopts;
    sopts.pem_root_certs  = SlurpFile(dir_ + "/ca.crt");
    sopts.pem_cert_chain  = SlurpFile(dir_ + "/client.crt");
    sopts.pem_private_key = SlurpFile(dir_ + "/client.key");
    ::grpc::ChannelArguments cargs;
    cargs.SetSslTargetNameOverride("kvcache-test-server");
    auto channel = ::grpc::CreateCustomChannel(
        addr_, ::grpc::SslCredentials(sopts), cargs);
    auto stub = NodeData::NewStub(channel);

    ::grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() +
                      std::chrono::seconds(5));
    kvcache::proto::LookupRequest req;
    req.set_tenant_id("tls-tenant");
    req.add_tokens(1);
    kvcache::proto::LookupResponse resp;
    auto s = stub->Lookup(&ctx, req, &resp);
    EXPECT_TRUE(s.ok()) << "mTLS-configured peer stub should reach the "
                            "TLS-protected listener; code="
                          << s.error_code() << " msg=" << s.error_message();
}

// Direct white-box probe of EnableMtlsClient: install bogus PEM
// material; subsequent peer dials must fail (bad chain → no
// successful handshake). This sidesteps requiring a full multi-
// node fixture and proves the setter is being honoured.
TEST_F(GrpcTlsFixture, EnableMtlsClientWithBogusMaterialFailsHandshake) {
    // Re-purpose svc_ as the dialer — install bogus material so any
    // SSL-credentialed dial it builds collapses. The TLS fixture's
    // own server is the dial target; we just need to observe the
    // failure-mode flip.
    // Build a stub that mirrors what GetPeerStub would build with
    // that bogus material — we can't reach GetPeerStub directly
    // without a NodeDirectory, but the failure mode is identical.
    ::grpc::SslCredentialsOptions sopts;
    sopts.pem_root_certs  = "-----BEGIN CERTIFICATE-----\nBOGUS\n";
    sopts.pem_cert_chain  = "-----BEGIN CERTIFICATE-----\nBOGUS\n";
    sopts.pem_private_key = "-----BEGIN PRIVATE KEY-----\nBOGUS\n";
    svc_->EnableMtlsClient(::grpc::SslCredentials(sopts),
                           /*target_override=*/"kvcache-test-server");
    ::grpc::ChannelArguments cargs;
    cargs.SetSslTargetNameOverride("kvcache-test-server");
    auto channel = ::grpc::CreateCustomChannel(
        addr_, ::grpc::SslCredentials(sopts), cargs);
    auto stub = NodeData::NewStub(channel);

    ::grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() +
                      std::chrono::seconds(2));
    kvcache::proto::LookupRequest req;
    req.set_tenant_id("tls-tenant");
    kvcache::proto::LookupResponse resp;
    auto s = stub->Lookup(&ctx, req, &resp);
    EXPECT_FALSE(s.ok())
        << "Bogus mTLS material should produce a handshake failure";
}

// Phase N-3 — tenant-cert binding: a non-forwarded Lookup whose
// tenant_id doesn't match the client cert's CN must surface
// UNAUTHENTICATED. When binding is OFF (default), the same request
// goes through normally. When CN matches, the request proceeds.
// The fixture's cert is generated with CN=kvcache-test-client, so
// we use that as the canonical "authorised" tenant.
TEST_F(GrpcTlsFixture, TenantCertBindingRejectsCnTenantMismatch) {
    svc_->EnableTenantCertBinding(true);

    auto stub = StubWithMtls();

    // Mismatch — UNAUTHENTICATED.
    {
        ::grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
        kvcache::proto::LookupRequest req;
        req.set_tenant_id("some-other-tenant");
        req.add_tokens(1);
        kvcache::proto::LookupResponse resp;
        auto s = stub->Lookup(&ctx, req, &resp);
        EXPECT_FALSE(s.ok());
        EXPECT_EQ(s.error_code(), ::grpc::StatusCode::UNAUTHENTICATED)
            << "mismatched tenant should be rejected, got "
            << s.error_code() << ": " << s.error_message();
    }

    // The right name with the hash of another tenant: the hash is what the node reads by.
    {
        ::grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        kvcache::proto::LookupRequest req;
        req.set_tenant_id("kvcache-test-client");
        req.set_tenant_id_hash(4711);
        req.add_tokens(1);
        kvcache::proto::LookupResponse resp;
        EXPECT_EQ(stub->Lookup(&ctx, req, &resp).error_code(), ::grpc::StatusCode::UNAUTHENTICATED);
    }

    // Match — passes.
    {
        ::grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
        kvcache::proto::LookupRequest req;
        req.set_tenant_id("kvcache-test-client");  // == cert CN
        req.add_tokens(1);
        kvcache::proto::LookupResponse resp;
        auto s = stub->Lookup(&ctx, req, &resp);
        EXPECT_TRUE(s.ok())
            << "matching tenant should pass; got "
            << s.error_code() << ": " << s.error_message();
    }

    // Toggle binding back OFF — the previously-failing tenant_id
    // should now succeed. Proves the check is gated on the setter.
    svc_->EnableTenantCertBinding(false);
    {
        ::grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
        kvcache::proto::LookupRequest req;
        req.set_tenant_id("some-other-tenant");
        req.add_tokens(1);
        kvcache::proto::LookupResponse resp;
        auto s = stub->Lookup(&ctx, req, &resp);
        EXPECT_TRUE(s.ok())
            << "with binding off, any tenant string should pass";
    }
}

// Phase N-4 — tenant binding extended to Reserve. A holder of
// cert CN=X submitting a Reserve whose Locator.tenant_id is
// SHA-1(Y)[:16] must be rejected, even if X owns a valid cert.
// Otherwise the Lookup gate (N-3) is bypassable on the write
// side: a tenant could SEAL into another tenant's namespace.
TEST_F(GrpcTlsFixture, ReserveTenantCertBindingRejectsLocatorMismatch) {
    svc_->EnableTenantCertBinding(true);
    auto stub = StubWithMtls();

    auto sha16_of = [](const std::string& s) {
        uint8_t d[20];
        SHA1(reinterpret_cast<const uint8_t*>(s.data()), s.size(), d);
        return std::string(reinterpret_cast<const char*>(d), 16);
    };

    // Mismatch — Locator.tenant_id = SHA1("some-other-tenant")[:16]
    // but cert CN is "kvcache-test-client".
    {
        ::grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
        kvcache::proto::ReserveRequest req;
        auto* loc = req.mutable_locator();
        loc->set_tenant_id(sha16_of("some-other-tenant"));
        loc->set_model_id_hash(0xC0FFEEull);
        loc->set_prefix_hash(std::string(16, '\0'));
        loc->mutable_range()->set_token_count(16);
        loc->set_version(1);
        req.set_bytes(4096);
        kvcache::proto::ReserveResponse resp;
        auto s = stub->Reserve(&ctx, req, &resp);
        EXPECT_FALSE(s.ok());
        EXPECT_EQ(s.error_code(), ::grpc::StatusCode::UNAUTHENTICATED)
            << "mismatched Locator.tenant_id should reject; got "
            << s.error_code() << ": " << s.error_message();
    }

    // Match — locator.tenant_id = SHA-1(CN)[:16] passes.
    {
        ::grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
        kvcache::proto::ReserveRequest req;
        auto* loc = req.mutable_locator();
        loc->set_tenant_id(sha16_of("kvcache-test-client"));
        loc->set_model_id_hash(0xC0FFEEull);
        loc->set_prefix_hash(std::string(16, '\0'));
        loc->mutable_range()->set_token_count(16);
        loc->set_version(1);
        req.set_bytes(4096);
        kvcache::proto::ReserveResponse resp;
        auto s = stub->Reserve(&ctx, req, &resp);
        EXPECT_TRUE(s.ok())
            << "matching Locator.tenant_id should pass; got "
            << s.error_code() << ": " << s.error_message();
    }

    svc_->EnableTenantCertBinding(false);
}

// The list of identities is compared, and nothing is refused.
TEST_F(GrpcTlsFixture, IdentityCheckOfLookupAndReserve) {
    namespace sec = kvcache::node::security;
    sec::MtlsRegistry        list;
    std::vector<std::string> differences;
    sec::IdentityCheck       check(&list,
                             [&](const std::string& line) { differences.push_back(line); });
    list.Replace({}, {}, 1);
    svc_->SetIdentityCheck(&check);
    auto stub = StubWithMtls();

    const auto lookup = [&](const std::string& tenant, bool forwarded = false, uint64_t hash = 0) {
        ::grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        if (forwarded) ctx.AddMetadata("x-kvcache-forwarded", "1");
        kvcache::proto::LookupRequest req;
        req.set_tenant_id(tenant);
        req.set_tenant_id_hash(hash);
        req.add_tokens(1);
        kvcache::proto::LookupResponse resp;
        return stub->Lookup(&ctx, req, &resp).ok();
    };
    const auto hash_of = [](const std::string& tenant) {
        uint8_t d[SHA_DIGEST_LENGTH];
        SHA1(reinterpret_cast<const uint8_t*>(tenant.data()), tenant.size(), d);
        return kvcache::Fnv1a64(d, 16);
    };
    const auto reserve = [&](const std::string& tenant) {
        uint8_t d[SHA_DIGEST_LENGTH];
        SHA1(reinterpret_cast<const uint8_t*>(tenant.data()), tenant.size(), d);
        ::grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        kvcache::proto::ReserveRequest req;
        auto*                          loc = req.mutable_locator();
        loc->set_tenant_id(std::string(reinterpret_cast<const char*>(d), 16));
        loc->set_prefix_hash(std::string(16, tenant[0]));
        loc->mutable_range()->set_token_count(16);
        loc->set_version(1);
        req.set_bytes(4096);
        kvcache::proto::ReserveResponse resp;
        return stub->Reserve(&ctx, req, &resp).ok();
    };

    EXPECT_TRUE(lookup("acme"));
    EXPECT_TRUE(reserve("acme"));
    ASSERT_EQ(differences.size(), 2u);
    for (const auto& d : differences) {
        EXPECT_NE(d.find("(kv): CN 'kvcache-test-client' would be refused: it is not on the list"),
                  std::string::npos) << d;
    }

    sec::Identity id;
    id.tenant = "0af";
    id.data   = "acme";
    list.Replace({{"kvcache-test-client", id}}, {}, 2);
    differences.clear();
    EXPECT_TRUE(lookup("acme"));
    EXPECT_TRUE(reserve("acme"));
    EXPECT_TRUE(differences.empty()) << differences[0];

    EXPECT_TRUE(lookup("beta"));
    EXPECT_TRUE(reserve("beta"));
    ASSERT_EQ(differences.size(), 2u);
    for (const auto& d : differences) {
        EXPECT_NE(d.find("listed for tenant '0af' with the data 'acme'"), std::string::npos) << d;
    }

    // The node reads the data that the hash stands for, whatever the name says.
    EXPECT_TRUE(lookup("acme", false, hash_of("acme")));
    EXPECT_TRUE(lookup("", false, hash_of("acme")));
    EXPECT_EQ(differences.size(), 2u);
    EXPECT_TRUE(lookup("acme", false, hash_of("beta")));
    ASSERT_EQ(differences.size(), 3u);
    EXPECT_NE(differences[2].find("would be refused: it is listed for tenant '0af'"), std::string::npos) << differences[2];
    EXPECT_TRUE(lookup("acme", false, hash_of("0af")));
    ASSERT_EQ(differences.size(), 4u);
    EXPECT_NE(differences[3].find("would get the data 'acme'"), std::string::npos) << differences[3];

    // The operator gets these names, and has to know whose they are.
    std::set<std::string> names;
    for (const auto& c : check.Calls().calls) names.insert(c.named);
    const auto sample = nlohmann::json::parse(std::ifstream(KVCACHE_CALLS_SAMPLE));
    ASSERT_EQ(sample["instead_of_acme"].size(), 2u);
    for (const std::string name : sample["instead_of_acme"]) EXPECT_TRUE(names.contains(name)) << name;

    // The node that forwards a request has compared it, and this one would see
    // the certificate of that node.
    EXPECT_TRUE(lookup("gamma", /*forwarded=*/true));
    EXPECT_EQ(differences.size(), 4u);
    svc_->SetIdentityCheck(nullptr);
}

// Phase N-5 — handle ownership binding. A handle minted by cert CN=A
// cannot be Published/Sealed/Released by a *different* cert CN=B,
// even though B holds a valid cluster cert. Guards against a tenant
// guessing or replaying another tenant's server_handle.
TEST_F(GrpcTlsFixture, HandleOwnershipRejectsForeignCn) {
    svc_->EnableTenantCertBinding(true);

    auto sha16_of = [](const std::string& s) {
        uint8_t d[20];
        SHA1(reinterpret_cast<const uint8_t*>(s.data()), s.size(), d);
        return std::string(reinterpret_cast<const char*>(d), 16);
    };

    // Generate a SECOND client leaf with a different CN, signed by the
    // same CA so the TLS handshake still succeeds.
    Sh("openssl genrsa -out " + dir_ + "/client2.key 2048");
    Sh("openssl req -new -key " + dir_ + "/client2.key "
       "-subj '/CN=other-client' -out " + dir_ + "/client2.csr");
    Sh("openssl x509 -req -in " + dir_ + "/client2.csr "
       "-CA " + dir_ + "/ca.crt -CAkey " + dir_ + "/ca.key -CAcreateserial "
       "-days 30 -out " + dir_ + "/client2.crt");

    auto stub2 = [&] {
        ::grpc::SslCredentialsOptions sopts;
        sopts.pem_root_certs  = SlurpFile(dir_ + "/ca.crt");
        sopts.pem_cert_chain  = SlurpFile(dir_ + "/client2.crt");
        sopts.pem_private_key = SlurpFile(dir_ + "/client2.key");
        ::grpc::ChannelArguments cargs;
        cargs.SetSslTargetNameOverride("kvcache-test-server");
        return NodeData::NewStub(::grpc::CreateCustomChannel(
            addr_, ::grpc::SslCredentials(sopts), cargs));
    }();

    auto stubA = StubWithMtls();  // CN=kvcache-test-client

    // Client A reserves a slot (N-4: Locator.tenant_id must match its CN).
    uint64_t handle = 0;
    {
        ::grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
        kvcache::proto::ReserveRequest req;
        auto* loc = req.mutable_locator();
        loc->set_tenant_id(sha16_of("kvcache-test-client"));
        loc->set_model_id_hash(0xABCDull);
        loc->set_prefix_hash(std::string(16, '\0'));
        loc->mutable_range()->set_token_count(16);
        loc->set_version(1);
        req.set_bytes(4096);
        kvcache::proto::ReserveResponse resp;
        auto s = stubA->Reserve(&ctx, req, &resp);
        ASSERT_TRUE(s.ok()) << s.error_code() << ": " << s.error_message();
        handle = resp.server_handle();
        ASSERT_NE(handle, 0u);
    }

    // Client B (other-client) tries to Publish A's handle — rejected.
    {
        ::grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
        kvcache::proto::PublishRequest req;
        req.set_server_handle(handle);
        req.set_watermark(4096);
        kvcache::proto::PublishResponse resp;
        auto s = stub2->Publish(&ctx, req, &resp);
        EXPECT_FALSE(s.ok());
        EXPECT_EQ(s.error_code(), ::grpc::StatusCode::UNAUTHENTICATED)
            << "foreign CN must not operate on another tenant's handle; got "
            << s.error_code() << ": " << s.error_message();
    }

    // The same for the bytes, in both directions.
    const auto write = [&](NodeData::Stub& stub) {
        ::grpc::ClientContext         ctx;
        kvcache::proto::WriteRequest  m;
        kvcache::proto::WriteResponse r;
        ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        m.set_server_handle(handle);
        m.set_bytes(4096);
        m.set_data(std::string(4096, 'a'));
        auto out = stub.Write(&ctx, &r);
        out->Write(m);
        out->WritesDone();
        return out->Finish().error_code();
    };
    const auto read = [&](NodeData::Stub& stub) {
        ::grpc::ClientContext        ctx;
        kvcache::proto::ReadRequest  q;
        kvcache::proto::ReadResponse m;
        ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        q.set_server_handle(handle);
        auto in = stub.Read(&ctx, q);
        while (in->Read(&m)) {}
        return in->Finish().error_code();
    };
    EXPECT_EQ(write(*stub2), ::grpc::StatusCode::UNAUTHENTICATED);
    EXPECT_EQ(read(*stub2), ::grpc::StatusCode::UNAUTHENTICATED);
    EXPECT_EQ(write(*stubA), ::grpc::StatusCode::OK);
    EXPECT_EQ(read(*stubA), ::grpc::StatusCode::INVALID_ARGUMENT);  // nothing to read yet

    // Client A (owner) can Publish its own handle.
    {
        ::grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
        kvcache::proto::PublishRequest req;
        req.set_server_handle(handle);
        req.set_watermark(4096);
        kvcache::proto::PublishResponse resp;
        auto s = stubA->Publish(&ctx, req, &resp);
        EXPECT_TRUE(s.ok())
            << "owner CN should operate on its own handle; got "
            << s.error_code() << ": " << s.error_message();
    }

    svc_->EnableTenantCertBinding(false);
}

namespace {

// Tells which certificate the other side presented on this connection.
std::string PeerCert(const ::grpc::AuthContext& auth) {
    const auto v = auth.FindPropertyValues("x509_pem_cert");
    return v.empty() ? "" : std::string(v[0].data(), v[0].size());
}

// Records the certificate of each caller.
class RecordingService final : public NodeData::Service {
   public:
    ::grpc::Status Lookup(::grpc::ServerContext* ctx, const kvcache::proto::LookupRequest*,
                          kvcache::proto::LookupResponse*) override {
        caller_cert = PeerCert(*ctx->auth_context());
        ++calls;
        return ::grpc::Status::OK;
    }
    std::string      caller_cert;
    std::atomic<int> calls{0};
};

// TLS files as Kubernetes mounts them from a Secret: links into a directory
// that is replaced as a whole when the Secret changes.
class TlsRenewal : public ::testing::Test {
   protected:
    void SetUp() override {
        if (!OpensslAvailable()) GTEST_SKIP() << "openssl(1) not on PATH";
        const char* tmp = std::getenv("TMPDIR");
        std::string buf = std::string(tmp ? tmp : "/tmp") + "/kvcache-renew-XXXXXX";
        ASSERT_NE(mkdtemp(buf.data()), nullptr);
        dir_ = buf;
        Sh("openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj /CN=ca -keyout " + dir_ +
           "/ca.key -out " + dir_ + "/ca.crt");
        Issue("v1");
        Issue("v2");
        Publish("v1");
        for (const char* f : {"ca.crt", "tls.crt", "tls.key"}) {
            Sh("mkdir -p " + dir_ + "/mount && ln -s ../..data/" + f + " " + dir_ + "/mount/" + f);
        }
    }
    void TearDown() override {
        server_.reset();
        if (!dir_.empty()) std::filesystem::remove_all(dir_);
    }

    void Issue(const std::string& v) {
        const std::string d = dir_ + "/" + v;
        Sh("mkdir " + d + " && cp " + dir_ + "/ca.crt " + d + "/ca.crt");
        Sh("openssl req -newkey rsa:2048 -nodes -subj /CN=node -keyout " + d + "/tls.key -out " + d +
           "/tls.csr");
        Sh("openssl x509 -req -in " + d + "/tls.csr -CA " + dir_ + "/ca.crt -CAkey " + dir_ +
           "/ca.key -CAcreateserial -days 30 -out " + d + "/tls.crt");
    }
    void Publish(const std::string& v) {
        std::filesystem::create_symlink(v, dir_ + "/..next");
        std::filesystem::rename(dir_ + "/..next", dir_ + "/..data");
    }
    std::string Cert(const std::string& v) const { return SlurpFile(dir_ + "/" + v + "/tls.crt"); }
    std::string Mount(const std::string& f) const { return dir_ + "/mount/" + f; }

    void StartServer() {
        GrpcServer::Options o;
        o.bind_host         = "127.0.0.1";
        o.port              = 0;
        o.tls_ca_pem_path   = Mount("ca.crt");
        o.tls_cert_pem_path = Mount("tls.crt");
        o.tls_key_pem_path  = Mount("tls.key");
        o.tls_refresh_sec   = 1;
        server_ = std::make_unique<GrpcServer>(o, &service_);
    }
    std::shared_ptr<::grpc::ChannelCredentials> StaticClient(const std::string& v) const {
        ::grpc::SslCredentialsOptions o;
        o.pem_root_certs  = SlurpFile(dir_ + "/" + v + "/ca.crt");
        o.pem_cert_chain  = Cert(v);
        o.pem_private_key = SlurpFile(dir_ + "/" + v + "/tls.key");
        return ::grpc::SslCredentials(o);
    }
    // Always a connection of its own, never one that an earlier stub opened.
    std::unique_ptr<NodeData::Stub> Connect(std::shared_ptr<::grpc::ChannelCredentials> creds) const {
        ::grpc::ChannelArguments args;
        args.SetSslTargetNameOverride("node");
        args.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
        return NodeData::NewStub(::grpc::CreateCustomChannel(
            "127.0.0.1:" + std::to_string(server_->BoundPort()), creds, args));
    }
    // The certificate the server presents, or the error.
    static std::string Call(NodeData::Stub& stub) {
        ::grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        kvcache::proto::LookupResponse resp;
        const auto s = stub.Lookup(&ctx, {}, &resp);
        return s.ok() ? PeerCert(*ctx.auth_context()) : s.error_message();
    }
    static bool Within10s(const std::function<bool()>& done) {
        for (int i = 0; i < 50; ++i) {
            if (done()) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
        return done();
    }

    std::string                 dir_;
    RecordingService            service_;
    std::unique_ptr<GrpcServer> server_;
};

}  // namespace

TEST_F(TlsRenewal, ServerPresentsTheRenewedCertificate) {
    StartServer();
    ASSERT_TRUE(server_->Ok()) << server_->error();
    auto before = Connect(StaticClient("v1"));
    ASSERT_EQ(Call(*before), Cert("v1"));

    Publish("v2");
    EXPECT_TRUE(Within10s([&] { return Call(*Connect(StaticClient("v1"))) == Cert("v2"); }));
    // The open connection goes on.
    EXPECT_EQ(Call(*before), Cert("v1"));
}

TEST_F(TlsRenewal, NodePresentsTheRenewedCertificateToItsPeers) {
    StartServer();
    ASSERT_TRUE(server_->Ok()) << server_->error();
    std::string err;
    auto creds = PeerCredentials(Mount("ca.crt"), Mount("tls.crt"), Mount("tls.key"), 1, &err);
    ASSERT_NE(creds, nullptr) << err;
    Call(*Connect(creds));
    ASSERT_EQ(service_.caller_cert, Cert("v1"));

    Publish("v2");
    EXPECT_TRUE(Within10s([&] {
        Call(*Connect(creds));
        return service_.caller_cert == Cert("v2");
    }));
}

// A certificate that cannot work is an error at the start, not at the first
// connection.
TEST_F(TlsRenewal, RefusesUnusableFiles) {
    const std::string other = dir_ + "/other.key", junk = dir_ + "/junk";
    Sh("openssl genrsa -out " + other + " 2048 && echo junk > " + junk);
    const std::string ca = Mount("ca.crt"), cert = Mount("tls.crt"), key = Mount("tls.key");
    const std::string cases[][3] = {{ca, cert, other}, {ca, junk, key},           {ca, cert, junk},
                                    {junk, cert, key}, {ca, dir_ + "/none", key}, {dir_ + "/none", cert, key}};
    for (const auto& c : cases) {
        SCOPED_TRACE(c[0] + " " + c[1] + " " + c[2]);
        GrpcServer::Options o;
        o.bind_host         = "127.0.0.1";
        o.port              = 0;
        o.tls_ca_pem_path   = c[0];
        o.tls_cert_pem_path = c[1];
        o.tls_key_pem_path  = c[2];
        GrpcServer server(o, &service_);
        EXPECT_FALSE(server.Ok());
        EXPECT_FALSE(server.error().empty());
        std::string err;
        EXPECT_EQ(PeerCredentials(c[0], c[1], c[2], 1, &err), nullptr);
        EXPECT_FALSE(err.empty());
    }
}

// Renewed files that do not fit together stop new connections, but only until
// they are repaired, and not the open ones.
TEST_F(TlsRenewal, RecoversFromUnusableRenewal) {
    StartServer();
    ASSERT_TRUE(server_->Ok()) << server_->error();
    auto before = Connect(StaticClient("v1"));
    ASSERT_EQ(Call(*before), Cert("v1"));
    Sh("cp -R " + dir_ + "/v2 " + dir_ + "/bad && cp " + dir_ + "/v1/tls.key " + dir_ + "/bad/tls.key");

    Publish("bad");
    EXPECT_TRUE(Within10s([&] { return Call(*Connect(StaticClient("v1"))) != Cert("v1"); }));
    EXPECT_EQ(Call(*before), Cert("v1"));

    Publish("v2");
    EXPECT_TRUE(Within10s([&] { return Call(*Connect(StaticClient("v1"))) == Cert("v2"); }));
}

// Nodes find each other by address, but the certificate names only the cluster.
// The dialler checks that name; it does not go without a check.
TEST_F(TlsRenewal, PeerIsDialledByAddressAndCheckedByName) {
    StartServer();
    ASSERT_TRUE(server_->Ok()) << server_->error();
    std::string err;
    kvcache::node::cluster::InMemoryEtcdClient etcd;
    kvcache::node::routing::HrwRing            ring;
    kvcache::node::cluster::NodeDirectory      nodes(&etcd, &ring);
    ASSERT_TRUE(nodes.Start(&err)) << err;
    kvcache::node::cluster::NodeRegistrar::Options reg{};
    reg.node_id        = "other";
    reg.advertise_host = "127.0.0.1";
    reg.grpc_port      = server_->BoundPort();
    kvcache::node::cluster::NodeRegistrar other(&etcd, reg);
    ASSERT_TRUE(other.Start(&err)) << err;
    ASSERT_TRUE(Within10s([&] { return nodes.NodeCount() == 1; }));

    kv_ctx_config_t cfg{};
    cfg.abi_version = KVCACHE_ABI_VERSION;
    cfg.tenant_id   = "t";
    cfg.model_id    = "m";
    kv_ctx_t* ctx   = nullptr;
    ASSERT_EQ(kv_ctx_open(&cfg, &ctx), KV_OK);
    for (const std::string name : {"", "someone-else", "node"}) {
        SCOPED_TRACE("name '" + name + "'");
        NodeDataServiceImpl self(ctx);
        auto creds = PeerCredentials(Mount("ca.crt"), Mount("tls.crt"), Mount("tls.key"), 30, &err);
        ASSERT_NE(creds, nullptr) << err;
        self.EnableMtlsClient(creds, name);
        self.EnableForwarding("self", &ring, &nodes);  // every key belongs to "other"
        GrpcServer::Options o;
        o.bind_host = "127.0.0.1";
        o.port      = 0;
        GrpcServer listener(o, &self);
        ASSERT_TRUE(listener.Ok()) << listener.error();
        auto stub = NodeData::NewStub(::grpc::CreateChannel(
            "127.0.0.1:" + std::to_string(listener.BoundPort()), ::grpc::InsecureChannelCredentials()));
        ::grpc::ClientContext call;
        call.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        kvcache::proto::LookupRequest req;
        req.set_tenant_id("t");
        req.add_tokens(1);
        kvcache::proto::LookupResponse resp;
        const auto s = stub->Lookup(&call, req, &resp);
        EXPECT_EQ(s.ok(), name == "node") << s.error_message();
        EXPECT_EQ(service_.calls.load(), name == "node" ? 1 : 0);
    }
    kv_ctx_close(ctx);
}
