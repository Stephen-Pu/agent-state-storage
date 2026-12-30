// How the server ends calls that do not end by themselves.
#include "grpc/grpc_server.h"

#include <arpa/inet.h>
#include <grpcpp/create_channel.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>

#include "node.grpc.pb.h"

using kvcache::node::grpc_server::GrpcServer;
using kvcache::proto::NodeData;
using namespace std::chrono_literals;

namespace {

// Publish takes 300 ms. Subscribe ends only when the call is cancelled.
class Service final : public NodeData::Service {
   public:
    ::grpc::Status Publish(::grpc::ServerContext*, const kvcache::proto::PublishRequest*,
                           kvcache::proto::PublishResponse*) override {
        ++started;
        std::this_thread::sleep_for(300ms);
        return ::grpc::Status::OK;
    }
    ::grpc::Status Subscribe(::grpc::ServerContext* c, const kvcache::proto::SubscribeRequest*,
                             ::grpc::ServerWriter<kvcache::proto::Event>*) override {
        ++started;
        // The limit is there so that a failing test ends.
        for (int i = 0; i < 80 && !c->IsCancelled(); ++i) std::this_thread::sleep_for(100ms);
        cancelled = c->IsCancelled();
        ++ended;
        return ::grpc::Status::OK;
    }
    std::atomic<int>  started{0}, ended{0};
    std::atomic<bool> cancelled{false};
};

template <class F>
bool WaitFor(F f, std::chrono::milliseconds limit) {
    const auto end = std::chrono::steady_clock::now() + limit;
    while (!f() && std::chrono::steady_clock::now() < end) std::this_thread::sleep_for(10ms);
    return f();
}

int Socket(uint16_t port, sockaddr_in* addr) {
    *addr            = {};
    addr->sin_family = AF_INET;
    addr->sin_port   = htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &addr->sin_addr);
    return ::socket(AF_INET, SOCK_STREAM, 0);
}

// Passes one connection on until Cut(). After that neither side hears anything
// from the other, as when a machine loses its power: the connection stays open.
class Wire {
   public:
    explicit Wire(uint16_t to) {
        sockaddr_in addr;
        listener_ = Socket(0, &addr);
        ::bind(listener_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
        ::listen(listener_, 1);
        socklen_t n = sizeof(addr);
        ::getsockname(listener_, reinterpret_cast<sockaddr*>(&addr), &n);
        port   = ntohs(addr.sin_port);
        accept_ = std::thread([this, to] {
            sockaddr_in node;
            client_ = ::accept(listener_, nullptr, nullptr);
            server_ = Socket(to, &node);
            ::connect(server_, reinterpret_cast<sockaddr*>(&node), sizeof(node));
            std::thread back([this] {
                Copy(server_, client_);
                hung_up = true;
            });
            Copy(client_, server_);
            back.join();
        });
    }
    ~Wire() {
        ::shutdown(client_, SHUT_RDWR);
        ::shutdown(server_, SHUT_RDWR);
        accept_.join();
        for (int fd : {listener_, client_.load(), server_.load()}) ::close(fd);
    }
    void Cut() { cut_ = true; }
    uint16_t          port = 0;
    std::atomic<bool> hung_up{false};  // the server has closed the connection

   private:
    void Copy(int from, int to) {
        char buf[4096];
        for (ssize_t n; (n = ::recv(from, buf, sizeof(buf), 0)) > 0;) {
            if (!cut_) ::send(to, buf, static_cast<size_t>(n), 0);
        }
    }
    int               listener_;
    std::atomic<int>  client_{-1}, server_{-1};
    std::atomic<bool> cut_{false};
    std::thread       accept_;
};

std::unique_ptr<NodeData::Stub> Stub(uint16_t port) {
    return NodeData::NewStub(::grpc::CreateChannel("127.0.0.1:" + std::to_string(port),
                                                   ::grpc::InsecureChannelCredentials()));
}

GrpcServer::Options Local() {
    GrpcServer::Options o;
    o.bind_host = "127.0.0.1";
    o.port      = 0;
    return o;
}

}  // namespace

TEST(GrpcServerStop, CancelsWhatDoesNotEnd) {
    auto o       = Local();
    o.stop_grace = 500ms;
    Service    service;
    GrpcServer server(o, &service);
    ASSERT_TRUE(server.Ok());
    auto                  stub = Stub(server.BoundPort());
    ::grpc::ClientContext c;
    auto                  stream = stub->Subscribe(&c, kvcache::proto::SubscribeRequest{});
    ASSERT_TRUE(WaitFor([&] { return service.started == 1; }, 5s));

    const auto start = std::chrono::steady_clock::now();
    server.Stop();
    EXPECT_LT(std::chrono::steady_clock::now() - start, 3s);
    EXPECT_EQ(service.ended, 1) << "a call must not outlive the server";
    EXPECT_FALSE(stream->Finish().ok());
}

TEST(GrpcServerStop, LetsShortCallsFinish) {
    Service    service;
    GrpcServer server(Local(), &service);
    ASSERT_TRUE(server.Ok());
    auto           stub = Stub(server.BoundPort());
    ::grpc::Status result(::grpc::StatusCode::UNKNOWN, "");
    std::thread    call([&] {
        ::grpc::ClientContext           c;
        kvcache::proto::PublishResponse r;
        result = stub->Publish(&c, kvcache::proto::PublishRequest{}, &r);
    });
    EXPECT_TRUE(WaitFor([&] { return service.started == 1; }, 5s));
    server.Stop();
    call.join();
    EXPECT_TRUE(result.ok()) << result.error_message();
}

TEST(GrpcServerKeepalive, EndsTheCallsOfAClientThatHasVanished) {
    auto o              = Local();
    o.keepalive_time    = 1s;
    o.keepalive_timeout = 1s;
    Service    service;
    GrpcServer server(o, &service);
    ASSERT_TRUE(server.Ok());
    Wire                  wire(server.BoundPort());
    auto                  stub = Stub(wire.port);
    ::grpc::ClientContext c;
    auto                  stream = stub->Subscribe(&c, kvcache::proto::SubscribeRequest{});
    ASSERT_TRUE(WaitFor([&] { return service.started == 1; }, 5s));
    // A client that is there but silent stays connected, however long.
    std::this_thread::sleep_for(3500ms);
    EXPECT_EQ(service.ended, 0);

    wire.Cut();
    EXPECT_TRUE(WaitFor([&] { return service.ended == 1; }, 4s));
    EXPECT_TRUE(service.cancelled);
    c.TryCancel();
}

TEST(GrpcServerKeepalive, ClosesTheConnectionOfAnIdleClientThatHasVanished) {
    auto o              = Local();
    o.keepalive_time    = 1s;
    o.keepalive_timeout = 1s;
    Service    service;
    GrpcServer server(o, &service);
    ASSERT_TRUE(server.Ok());
    Wire                            wire(server.BoundPort());
    auto                            stub = Stub(wire.port);
    ::grpc::ClientContext           c;
    kvcache::proto::PublishResponse r;
    ASSERT_TRUE(stub->Publish(&c, kvcache::proto::PublishRequest{}, &r).ok());
    std::this_thread::sleep_for(3500ms);
    EXPECT_FALSE(wire.hung_up) << "an idle client that answers stays connected";

    wire.Cut();
    EXPECT_TRUE(WaitFor([&] { return wire.hung_up.load(); }, 4s));
}
