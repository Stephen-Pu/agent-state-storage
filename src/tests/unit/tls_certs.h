// A CA and certificates of it, for tests that need a real handshake.
#pragma once

#include <grpcpp/grpcpp.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>

#include "grpc/grpc_server.h"

class TestCa {
   public:
    TestCa() {
        std::string dir = (std::filesystem::temp_directory_path() / "kvcache-ca-XXXXXX").string();
        if (!mkdtemp(dir.data())) return;
        dir_ = dir;
        ok_  = Run("req -x509 -new -nodes " + kNewKey + Path("ca.key") + " -days 30 -subj /CN=test-ca -out " + Path("ca.crt")) &&
              Make("server", "test-server");
    }
    ~TestCa() {
        std::error_code ignored;
        if (!dir_.empty()) std::filesystem::remove_all(dir_, ignored);
    }
    TestCa(const TestCa&)            = delete;
    TestCa& operator=(const TestCa&) = delete;

    bool Ok() const { return ok_; }  // false if there is no openssl

    // `san` is like "URI:spiffe://td/a,URI:spiffe://td/b". No CN if `cn` is empty.
    bool Make(const std::string& name, const std::string& cn, const std::string& san = "") {
        std::string ext;
        if (!san.empty()) {
            std::ofstream(Path(name + ".ext")) << "subjectAltName=" << san << "\n";
            ext = " -extfile " + Path(name + ".ext");
        }
        return Run("req -new -nodes " + kNewKey + Path(name + ".key") + " -subj '/" +
                   (cn.empty() ? "" : "CN=" + cn) + "' -out " + Path(name + ".csr")) &&
               Run("x509 -req -in " + Path(name + ".csr") + " -CA " + Path("ca.crt") + " -CAkey " +
                   Path("ca.key") + " -CAcreateserial -days 30" + ext + " -out " + Path(name + ".crt"));
    }

    kvcache::node::grpc_server::GrpcServer::Options Listener() const {
        kvcache::node::grpc_server::GrpcServer::Options o;
        o.bind_host         = "127.0.0.1";
        o.port              = 0;
        o.tls_ca_pem_path   = Path("ca.crt");
        o.tls_cert_pem_path = Path("server.crt");
        o.tls_key_pem_path  = Path("server.key");
        return o;
    }

    std::shared_ptr<::grpc::Channel> Connect(int port, const std::string& name) const {
        ::grpc::SslCredentialsOptions so;
        so.pem_root_certs  = Read("ca.crt");
        so.pem_cert_chain  = Read(name + ".crt");
        so.pem_private_key = Read(name + ".key");
        ::grpc::ChannelArguments args;
        args.SetSslTargetNameOverride("test-server");
        return ::grpc::CreateCustomChannel("127.0.0.1:" + std::to_string(port), ::grpc::SslCredentials(so), args);
    }

    std::string Path(const std::string& file) const { return dir_ + "/" + file; }

   private:
    std::string Read(const std::string& file) const {
        std::ostringstream ss;
        ss << std::ifstream(Path(file)).rdbuf();
        return ss.str();
    }
    static bool Run(const std::string& args) {
        return std::system(("openssl " + args + " >/dev/null 2>&1").c_str()) == 0;
    }

    inline static const std::string kNewKey = "-newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -keyout ";
    std::string                     dir_;
    bool                            ok_ = false;
};
