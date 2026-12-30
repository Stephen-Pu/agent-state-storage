// Phase M-1 / N-1 — grpc::Server wrapper. See grpc_server.h.
#include "grpc/grpc_server.h"

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/security/tls_certificate_provider.h>
#include <grpcpp/security/tls_credentials_options.h>
#include <openssl/pem.h>
#include <openssl/x509.h>

#include <fstream>
#include <memory>
#include <sstream>
#include <string>

namespace kvcache::node::grpc_server {

namespace {

// Slurp a whole PEM file into memory. Returns empty string + sets err
// when the file is missing / unreadable, so the caller can distinguish
// "not configured" (empty path) from "configured but broken".
std::string ReadFile(const std::string& path, std::string* err) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        if (err) *err = "tls: cannot open " + path;
        return {};
    }
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
}

// gRPC reports files that it cannot use only when a connection fails, so check
// them first: whole PEM blocks, and a key that belongs to the certificate.
bool CheckFiles(const std::string& ca_path, const std::string& cert_path,
                const std::string& key_path, std::string* err) {
    auto cert = [&](const std::string& path) {
        const std::string pem = ReadFile(path, err);
        std::unique_ptr<BIO, decltype(&BIO_free)> bio(
            BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())), BIO_free);
        std::unique_ptr<X509, decltype(&X509_free)> x(
            PEM_read_bio_X509(bio.get(), nullptr, nullptr, nullptr), X509_free);
        if (!x && err->empty()) *err = "tls: no certificate in " + path;
        return x;
    };
    if (!cert(ca_path)) return false;
    const auto leaf = cert(cert_path);
    if (!leaf) return false;
    const std::string pem = ReadFile(key_path, err);
    if (!err->empty()) return false;
    std::unique_ptr<BIO, decltype(&BIO_free)> bio(
        BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())), BIO_free);
    std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key(
        PEM_read_bio_PrivateKey(bio.get(), nullptr, nullptr, nullptr), EVP_PKEY_free);
    if (!key || X509_check_private_key(leaf.get(), key.get()) != 1) {
        *err = "tls: " + key_path + " is not the key of " + cert_path;
        return false;
    }
    return true;
}

namespace gtls = ::grpc::experimental;

// Newer gRPC releases deprecate these calls. Their replacements do not exist in
// 1.51, which Debian 12 and Ubuntu 24.04 ship.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"

// Reads the files again every `refresh_sec`. New connections use what it read
// last, so a renewed certificate needs no restart.
std::shared_ptr<gtls::CertificateProviderInterface> WatchFiles(
    const std::string& ca_path, const std::string& cert_path, const std::string& key_path,
    unsigned refresh_sec, std::string* err) {
    if (!CheckFiles(ca_path, cert_path, key_path, err)) return nullptr;
    return std::make_shared<gtls::FileWatcherCertificateProvider>(key_path, cert_path, ca_path,
                                                                  refresh_sec);
}

// True iff all three TLS paths are set.
bool AllTlsPathsPresent(const GrpcServer::Options& o) {
    return !o.tls_ca_pem_path.empty()   &&
           !o.tls_cert_pem_path.empty() &&
           !o.tls_key_pem_path.empty();
}

std::shared_ptr<::grpc::ServerCredentials>
BuildCredentials(const GrpcServer::Options& opts, std::string* err) {
    if (!AllTlsPathsPresent(opts)) {
        std::string missing;
        if (opts.tls_ca_pem_path.empty()) missing += " --tls-ca";
        if (opts.tls_cert_pem_path.empty()) missing += " --tls-cert";
        if (opts.tls_key_pem_path.empty()) missing += " --tls-key";
        if (opts.tls_ca_pem_path.empty() && opts.tls_cert_pem_path.empty() &&
            opts.tls_key_pem_path.empty()) {
            return ::grpc::InsecureServerCredentials();
        }
        // Whoever set part of it expects encryption: do not start without.
        *err = "tls: incomplete configuration, missing" + missing;
        return nullptr;
    }
    auto files = WatchFiles(opts.tls_ca_pem_path, opts.tls_cert_pem_path, opts.tls_key_pem_path,
                            opts.tls_refresh_sec, err);
    if (!files) return nullptr;
    gtls::TlsServerCredentialsOptions o(files);
    o.watch_root_certs();
    o.watch_identity_key_cert_pairs();
    // Require AND verify the client cert. The operator emits one
    // CA + leaf set for the whole cluster, so node, agent, and CP
    // all trust the same root and present client certs signed by
    // it. Anything else lands as UNAUTHENTICATED on the wire.
    o.set_cert_request_type(GRPC_SSL_REQUEST_AND_REQUIRE_CLIENT_CERTIFICATE_AND_VERIFY);
    return gtls::TlsServerCredentials(o);
}

}  // namespace

std::shared_ptr<::grpc::ChannelCredentials> PeerCredentials(
    const std::string& ca_path, const std::string& cert_path, const std::string& key_path,
    unsigned refresh_sec, std::string* err) {
    auto files = WatchFiles(ca_path, cert_path, key_path, refresh_sec, err);
    if (!files) return nullptr;
    gtls::TlsChannelCredentialsOptions o;
    o.set_certificate_provider(files);
    o.watch_root_certs();
    o.watch_identity_key_cert_pairs();
    return gtls::TlsCredentials(o);
}

#pragma GCC diagnostic pop

GrpcServer::GrpcServer(const Options& opts, ::grpc::Service* service)
    : GrpcServer(opts, std::vector<::grpc::Service*>{service}) {}

GrpcServer::GrpcServer(const Options& opts, const std::vector<::grpc::Service*>& services)
    : stop_grace_(opts.stop_grace) {
    auto creds = BuildCredentials(opts, &error_);
    if (!creds) {
        return;  // error_ already set by BuildCredentials
    }
    tls_enabled_ = AllTlsPathsPresent(opts);

    ::grpc::ServerBuilder builder;
    const std::string addr = opts.bind_host + ":" + std::to_string(opts.port);
    int selected_port = 0;
    // AddListeningPort writes the actually-bound port through the
    // optional out-param. For port=0 this is how we learn the OS-picked
    // value.
    builder.AddListeningPort(addr, std::move(creds), &selected_port);
    // M1 — agentstate.v1 allows 4 MiB per value, so a request with several
    // values exceeds gRPC's 4 MiB default.
    builder.SetMaxReceiveMessageSize(64 << 20);
    const auto ms = [](std::chrono::milliseconds t) { return static_cast<int>(t.count()); };
    builder.AddChannelArgument(GRPC_ARG_KEEPALIVE_TIME_MS, ms(opts.keepalive_time));
    // Ask connections without a call too.
    builder.AddChannelArgument(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 1);
    // How long to wait for the answer. gRPC 1.80 goes by the second one, which
    // is a minute by default and has no name in the public headers.
    builder.AddChannelArgument(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, ms(opts.keepalive_timeout));
    builder.AddChannelArgument("grpc.http2.ping_timeout_ms", ms(opts.keepalive_timeout));
    // Older versions stop asking after two pings without data in between.
    builder.AddChannelArgument(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
    for (auto* service : services) builder.RegisterService(service);
    server_ = builder.BuildAndStart();
    if (!server_) {
        error_ = "grpc::ServerBuilder::BuildAndStart returned null";
        return;
    }
    if (selected_port <= 0) {
        error_ = "grpc::ServerBuilder failed to bind " + addr;
        server_.reset();
        return;
    }
    bound_port_ = static_cast<uint16_t>(selected_port);
}

GrpcServer::~GrpcServer() { Stop(); }

void GrpcServer::Stop() {
    if (server_) {
        server_->Shutdown(std::chrono::system_clock::now() + stop_grace_);
        server_.reset();
    }
}

}  // namespace kvcache::node::grpc_server
