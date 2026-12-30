// Phase M-1 / N-1 — thin RAII wrapper around grpc::Server for the
// kvstore-node binary. Hides the grpc++ headers from main.cpp /
// NodeRuntime so they don't have to pull the dep transitively.
//
// Phase N-1 added mTLS — when the caller hands in a (ca, cert, key)
// trio the server uses mutual TLS (it requires and verifies a client
// certificate, not just server-auth) and picks up renewed files while
// it runs. With paths empty the server falls back to
// `grpc::InsecureServerCredentials` — the dev / unit-test default.
#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include <grpcpp/grpcpp.h>

namespace kvcache::node::grpc_server {

// Credentials to dial another node with the same mTLS material. New connections
// use the files as they are then. Null and `err` if they cannot be used.
std::shared_ptr<::grpc::ChannelCredentials> PeerCredentials(
    const std::string& ca_path, const std::string& cert_path, const std::string& key_path,
    unsigned refresh_sec, std::string* err);

class GrpcServer {
   public:
    struct Options {
        std::string bind_host = "0.0.0.0";
        uint16_t    port      = 7000;

        // mTLS material on disk. Provide ALL THREE to enable mTLS, or
        // none for a plaintext listener; anything else is an error. The
        // operator-emitted StatefulSet mounts these from a Secret at
        // /etc/kvcache/tls/{ca.crt,tls.crt,tls.key}.
        std::string tls_ca_pem_path;
        std::string tls_cert_pem_path;
        std::string tls_key_pem_path;
        // How often to look for renewed files. New connections use them;
        // open ones go on. While the files cannot be used, for example
        // because the key does not belong to the certificate, gRPC logs
        // an error and refuses new connections.
        unsigned    tls_refresh_sec = 30;

        // How long Stop() lets calls finish before it cancels them. Some never
        // finish by themselves: a subscription, a client that no longer reads.
        // Kubernetes kills the process 30 s after SIGTERM.
        std::chrono::milliseconds stop_grace{10000};
        // A client that has vanished without closing its connection is noticed
        // after the sum of these. Its calls end then.
        std::chrono::milliseconds keepalive_time{60000};
        std::chrono::milliseconds keepalive_timeout{20000};
    };

    // Construct + bind + start serving. On success Ok() returns true
    // and BoundPort() reports the actually-bound port (resolves port=0).
    // On TLS misconfig (paths set but unreadable / malformed) Ok()
    // returns false and error() carries the diagnostic.
    // The service ptr is borrowed, not owned — the caller (main.cpp /
    // tests) keeps it alive for the server's lifetime.
    GrpcServer(const Options& opts, ::grpc::Service* service);
    // M1 — several services on one listener (NodeData + AgentState).
    GrpcServer(const Options& opts, const std::vector<::grpc::Service*>& services);
    ~GrpcServer();

    GrpcServer(const GrpcServer&)            = delete;
    GrpcServer& operator=(const GrpcServer&) = delete;

    bool                Ok()         const noexcept { return server_ != nullptr; }
    uint16_t            BoundPort()  const noexcept { return bound_port_; }
    bool                TlsEnabled() const noexcept { return tls_enabled_; }
    const std::string&  error()      const noexcept { return error_; }

    // Stops the server. Calls under way have stop_grace to finish. Idempotent.
    void Stop();

   private:
    std::unique_ptr<::grpc::Server> server_;
    uint16_t                        bound_port_ = 0;
    bool                            tls_enabled_ = false;
    std::string                     error_;
    std::chrono::milliseconds       stop_grace_;
};

}  // namespace kvcache::node::grpc_server
