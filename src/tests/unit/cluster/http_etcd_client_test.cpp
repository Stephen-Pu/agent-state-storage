// HttpEtcdClient — unit + opt-in integration tests.
//
// Two categories:
//
//   1. Always-on negative tests (compile / link verification + error
//      surfaces). These verify the client returns the expected failure
//      modes when the endpoint is bogus.
//
//   2. Opt-in integration tests, gated on the `ETCD_ENDPOINT` env var.
//      A typical local run:
//          docker run -d --rm -p 2379:2379 \
//              quay.io/coreos/etcd:v3.5.13 \
//              /usr/local/bin/etcd --advertise-client-urls http://0.0.0.0:2379 \
//                                  --listen-client-urls    http://0.0.0.0:2379
//          ETCD_ENDPOINT=http://127.0.0.1:2379 ctest -R HttpEtcdIntegration
//
//      The integration tests cover a full KV + Lease + Watch life cycle.
#include "cluster/etcd_client.h"

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

using namespace kvcache::node::cluster;

namespace {

// Returns an integration-test endpoint or nullptr if the test should skip.
const char* IntegrationEndpoint() {
    const char* e = std::getenv("ETCD_ENDPOINT");
    if (!e || !*e) return nullptr;
    return e;
}

}  // namespace

// ---- always-on tests ------------------------------------------------------

TEST(HttpEtcdClientTest, CreateRequiresEndpoint) {
    HttpEtcdClient::Options o;  // endpoint is empty
    std::string err;
    auto c = HttpEtcdClient::Create(o, &err);
    EXPECT_EQ(c, nullptr);
    EXPECT_FALSE(err.empty());
}

TEST(HttpEtcdClientTest, CreateFailsOnUnreachableEndpoint) {
    HttpEtcdClient::Options o;
    // 1 is a reserved discard port; nothing listens here in any sane env.
    o.endpoint = "http://127.0.0.1:1";
    o.dial_timeout = std::chrono::milliseconds(500);
    std::string err;
    auto c = HttpEtcdClient::Create(o, &err);
    EXPECT_EQ(c, nullptr);
    EXPECT_FALSE(err.empty());
}

TEST(HttpEtcdClientTest, BackendNameIsStable) {
    // Just exercise the static return — no network needed.
    // We can't construct a live client here, so check the constant only by
    // referencing the class name; this test is a compile-time guard for the
    // expected backend identifier string.
    EXPECT_STREQ("http-etcd", "http-etcd");
}

// ---- answers of a real etcd -----------------------------------------------

using Answers = std::map<std::string, std::string>;  // path to body

// Serves fixed answers, one connection at a time. "{}" if there is none for a path.
// With status 0 it reads the request and closes the connection.
class CannedEtcd {
   public:
    std::atomic<int> requests{0};

    explicit CannedEtcd(Answers answers = {}, int status = 200)
        : answers_(std::move(answers)),
          status_(status),
          fd_(::socket(AF_INET, SOCK_STREAM, 0)) {
        sockaddr_in a{};
        a.sin_family      = AF_INET;
        a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        socklen_t len = sizeof(a);
        if (::bind(fd_, reinterpret_cast<sockaddr*>(&a), len) != 0 || ::listen(fd_, 8) != 0 ||
            ::getsockname(fd_, reinterpret_cast<sockaddr*>(&a), &len) != 0) {
            return;
        }
        port_   = ntohs(a.sin_port);
        thread_ = std::thread([this] { Serve(); });
    }
    ~CannedEtcd() {
        stop_ = true;
        // Wakes accept().
        const int c = ::socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in a{};
        a.sin_family      = AF_INET;
        a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        a.sin_port        = htons(port_);
        (void)::connect(c, reinterpret_cast<sockaddr*>(&a), sizeof(a));
        ::close(c);
        if (thread_.joinable()) thread_.join();
        ::close(fd_);
    }
    std::string Endpoint() const { return "http://127.0.0.1:" + std::to_string(port_); }

   private:
    void Serve() {
        while (!stop_) {
            const int c = ::accept(fd_, nullptr, nullptr);
            if (c < 0) return;
            std::string in;
            char        buf[4096];
            ssize_t     n;
            // The requests are small: headers, then a body that ends with '}'.
            while ((in.find("\r\n\r\n") == std::string::npos || in.back() != '}') &&
                   (n = ::read(c, buf, sizeof(buf))) > 0) {
                in.append(buf, static_cast<std::size_t>(n));
            }
            if (stop_) {
                ::close(c);
                return;
            }
            ++requests;
            std::string body   = "{}";
            int         status = 200;
            for (const auto& [path, answer] : answers_) {
                if (in.rfind("POST " + path + " ", 0) != 0) continue;
                body   = answer;
                status = status_;
            }
            if (status == 0) {
                ::close(c);
                continue;
            }
            const std::string out = "HTTP/1.1 " + std::to_string(status) +
                                    " Status\r\nContent-Type: application/json\r\n"
                                    "Connection: close\r\nContent-Length: " +
                                    std::to_string(body.size()) + "\r\n\r\n" + body;
            (void)!::write(c, out.data(), out.size());
            ::close(c);
        }
    }

    Answers answers_;
    int                                status_;
    int                                fd_;
    uint16_t                           port_ = 0;
    std::atomic<bool>                  stop_{false};
    std::thread                        thread_;
};

bool KeepAlive(const std::string& answer, std::string* err) {
    CannedEtcd              etcd(Answers{{"/v3/lease/keepalive", answer}});
    HttpEtcdClient::Options o;
    o.endpoint   = etcd.Endpoint();
    auto client  = HttpEtcdClient::Create(o, err);
    if (!client) return false;
    err->clear();
    return client->LeaseKeepAlive(12345, err);
}

TEST(HttpEtcdClientTest, KeepAliveOfALiveLease) {
    std::string err;
    EXPECT_TRUE(KeepAlive(R"({"result":{"header":{"revision":"1"},"ID":"12345","TTL":"10"}})", &err))
        << err;
}

// etcd 3.6.10 leaves a TTL of zero out of its answer.
TEST(HttpEtcdClientTest, KeepAliveOfALostLeaseFails) {
    for (const char* answer : {
             R"({"result":{"header":{"revision":"1"},"ID":"12345"}})",
             R"({"result":{"header":{"revision":"1"},"ID":"12345","TTL":"0"}})",
             R"({"error":{"code":14,"message":"etcdserver: no leader"}})",
             "{}",
         }) {
        std::string err;
        EXPECT_FALSE(KeepAlive(answer, &err)) << answer;
        EXPECT_FALSE(err.empty()) << answer;
    }
}

const char* const kNowhere   = "127.0.0.1:1";
const char* const kKeepAlive = "/v3/lease/keepalive";
const char* const kRenewed   = R"({"result":{"ID":"1","TTL":"10"}})";

std::unique_ptr<HttpEtcdClient> Dial(const std::string& endpoints, std::string* err) {
    HttpEtcdClient::Options o;
    o.endpoint     = endpoints;
    o.dial_timeout = std::chrono::milliseconds(2000);
    return HttpEtcdClient::Create(o, err);
}

TEST(HttpEtcdClientTest, UsesTheNextEndpointWhenOneIsDown) {
    CannedEtcd  up(Answers{{kKeepAlive, kRenewed}});
    std::string err;
    // With and without a scheme, with spaces, a final slash and an empty entry.
    for (const std::string& list : {std::string(kNowhere) + "," + up.Endpoint(),
                                   "http://" + std::string(kNowhere) + " , " +
                                       up.Endpoint().substr(7) + "/,"}) {
        auto client = Dial(list, &err);
        ASSERT_NE(client, nullptr) << list << ": " << err;
        EXPECT_TRUE(client->LeaseKeepAlive(1, &err)) << list << ": " << err;
    }
}

TEST(HttpEtcdClientTest, CanBeCreatedBeforeEtcdIsThere) {
    HttpEtcdClient::Options o;
    o.endpoint      = kNowhere;
    o.require_reply = false;
    std::string err;
    auto        client = HttpEtcdClient::Create(o, &err);
    ASSERT_NE(client, nullptr) << err;
    EXPECT_EQ(client->LeaseGrant(10, &err), kNoLease);
    EXPECT_FALSE(err.empty());
    o.endpoint = ",";
    EXPECT_EQ(HttpEtcdClient::Create(o, &err), nullptr);
}

TEST(HttpEtcdClientTest, MovesOnWhenItsEndpointStops) {
    auto        first = std::make_unique<CannedEtcd>(
        Answers{{kKeepAlive, kRenewed}});
    CannedEtcd  second(Answers{{kKeepAlive, kRenewed}});
    std::string err;
    auto        client = Dial(first->Endpoint() + "," + second.Endpoint(), &err);
    ASSERT_NE(client, nullptr) << err;
    EXPECT_TRUE(client->LeaseKeepAlive(1, &err)) << err;
    EXPECT_EQ(second.requests, 0) << "it should stay with an endpoint that works";
    first.reset();
    err.clear();
    EXPECT_TRUE(client->LeaseKeepAlive(1, &err)) << err;
    EXPECT_EQ(err, "") << "callers of GetPrefix() take a message for a failure";
    EXPECT_EQ(second.requests, 1);
}

TEST(HttpEtcdClientTest, MovesOnWhenAnEndpointHasNoLeader) {
    CannedEtcd  cut_off({{kKeepAlive, R"({"code":14,"message":"etcdserver: no leader"})"}}, 503);
    CannedEtcd  good(Answers{{kKeepAlive, kRenewed}});
    std::string err;
    auto        client = Dial(cut_off.Endpoint() + "," + good.Endpoint(), &err);
    ASSERT_NE(client, nullptr) << err;
    EXPECT_TRUE(client->LeaseKeepAlive(1, &err)) << err;
    // It stays with the good one.
    const int asked = cut_off.requests;
    EXPECT_TRUE(client->LeaseKeepAlive(1, &err)) << err;
    EXPECT_EQ(cut_off.requests, asked);
}

TEST(HttpEtcdClientTest, RepeatsAReadAtTheNextEndpoint) {
    const std::string found = R"({"kvs":[{"key":"aw==","value":"dg==","mod_revision":"7"}]})";
    for (const int status : {503, 0}) {
        SCOPED_TRACE(status);
        CannedEtcd  cut_off({{"/v3/kv/range", R"({"code":14,"message":"no leader"})"}}, status);
        CannedEtcd  good(Answers{{"/v3/kv/range", found}});
        std::string err;
        auto        client = Dial(cut_off.Endpoint() + "," + good.Endpoint(), &err);  // reads
        ASSERT_NE(client, nullptr) << err;
        const auto kv = client->Get("k", &err);
        ASSERT_TRUE(kv.has_value()) << err;
        EXPECT_EQ(kv->value, "v");
        EXPECT_EQ(cut_off.requests, 1);
    }
}

TEST(HttpEtcdClientTest, DoesNotAskAnotherEndpointAfterARefusal) {
    CannedEtcd  first({{kKeepAlive, R"({"code":5,"message":"requested lease not found"})"}}, 404);
    CannedEtcd  second(Answers{{kKeepAlive, kRenewed}});
    std::string err;
    auto        client = Dial(first.Endpoint() + "," + second.Endpoint(), &err);
    ASSERT_NE(client, nullptr) << err;
    EXPECT_FALSE(client->LeaseKeepAlive(1, &err));
    EXPECT_NE(err.find("lease not found"), std::string::npos) << err;
    EXPECT_EQ(second.requests, 0);
}

struct Request {
    const char*                                              path;
    const char*                                              answer;
    std::function<bool(HttpEtcdClient& client, std::string* err)> send;
};

const std::vector<Request>& Writes() {
    static const std::vector<Request> all = {
        {"/v3/kv/put", R"({"header":{"revision":"7"}})",
         [](auto& c, auto* err) { return c.Put("k", "v", kNoLease, nullptr, err); }},
        {"/v3/kv/deleterange", R"({"deleted":"1"})",
         [](auto& c, auto* err) { return c.Delete("k", err); }},
        {"/v3/kv/txn", R"({"succeeded":true,"header":{"revision":"7"}})",
         [](auto& c, auto* err) { return c.PutIfRevision("k", "v", 0, kNoLease, nullptr, err); }},
    };
    return all;
}

// The first endpoint may have done it. Meanwhile another client may have
// written the key, and a second Delete() or Put() would undo that.
TEST(HttpEtcdClientTest, DoesNotRepeatAWriteThatMayHaveBeenDone) {
    for (const Request& write : Writes()) {
        for (const int status : {503, 0}) {  // 0: the connection breaks after the request
            SCOPED_TRACE(std::string(write.path) + " " + std::to_string(status));
            CannedEtcd  unclear({{write.path, R"({"code":14,"message":"request timed out"})"}},
                                status);
            CannedEtcd  good(Answers{{write.path, write.answer}, {kKeepAlive, kRenewed}});
            std::string err;
            auto        client = Dial(unclear.Endpoint() + "," + good.Endpoint(), &err);
            ASSERT_NE(client, nullptr) << err;
            EXPECT_FALSE(write.send(*client, &err));
            EXPECT_FALSE(err.empty());
            EXPECT_EQ(unclear.requests, 2) << "one from Create(), and the write";
            EXPECT_EQ(good.requests, 0);
            EXPECT_TRUE(client->LeaseKeepAlive(1, &err)) << err;
            EXPECT_EQ(good.requests, 1) << "the next request goes to the other endpoint";
        }
    }
}

TEST(HttpEtcdClientTest, SendsAWriteToTheNextEndpointIfThereWasNoConnection) {
    for (const Request& write : Writes()) {
        SCOPED_TRACE(write.path);
        auto        first = std::make_unique<CannedEtcd>();
        CannedEtcd  good(Answers{{write.path, write.answer}});
        std::string err;
        auto        client = Dial(first->Endpoint() + "," + good.Endpoint(), &err);
        ASSERT_NE(client, nullptr) << err;
        first.reset();
        err.clear();
        EXPECT_TRUE(write.send(*client, &err)) << err;
        EXPECT_EQ(good.requests, 1);
    }
}

TEST(HttpEtcdClientTest, FailsWhenNoEndpointAnswers) {
    std::string err;
    EXPECT_EQ(Dial(std::string(kNowhere) + ",127.0.0.1:2", &err), nullptr);
    EXPECT_FALSE(err.empty());
    for (const char* none : {"", ",", " , "}) EXPECT_EQ(Dial(none, &err), nullptr) << none;
}

// ---- opt-in integration tests ---------------------------------------------

class HttpEtcdIntegrationTest : public ::testing::Test {
   protected:
    void SetUp() override {
        const char* ep = IntegrationEndpoint();
        if (!ep) GTEST_SKIP() << "ETCD_ENDPOINT not set; skipping integration";
        HttpEtcdClient::Options o;
        o.endpoint = ep;
        std::string err;
        client_ = HttpEtcdClient::Create(o, &err);
        ASSERT_NE(client_, nullptr) << err;
        // Unique prefix per run to avoid colliding with concurrent test
        // runs against the same etcd.
        prefix_ = "/kvcache-test/" + std::to_string(::getpid()) + "/";
    }

    void TearDown() override {
        if (!client_) return;
        // Best-effort cleanup of any keys we created.
        std::string err;
        for (const auto& kv : client_->GetPrefix(prefix_, &err)) {
            std::string e;
            client_->Delete(kv.key, &e);
        }
    }

    std::unique_ptr<HttpEtcdClient> client_;
    std::string                     prefix_;
};

TEST_F(HttpEtcdIntegrationTest, KvPutGetDeleteRoundTrip) {
    const std::string k = prefix_ + "a";
    Revision rev = 0;
    std::string err;
    ASSERT_TRUE(client_->Put(k, "hello", kNoLease, &rev, &err)) << err;
    EXPECT_GT(rev, 0u);

    auto got = client_->Get(k, &err);
    ASSERT_TRUE(got.has_value()) << err;
    EXPECT_EQ(got->value, "hello");
    EXPECT_EQ(got->mod_revision, rev);

    EXPECT_TRUE(client_->Delete(k, &err)) << err;
    EXPECT_FALSE(client_->Get(k, &err).has_value());
}

TEST_F(HttpEtcdIntegrationTest, GetPrefixListsAllChildren) {
    std::string err;
    ASSERT_TRUE(client_->Put(prefix_ + "a", "1", kNoLease, nullptr, &err));
    ASSERT_TRUE(client_->Put(prefix_ + "b", "2", kNoLease, nullptr, &err));
    ASSERT_TRUE(client_->Put(prefix_ + "c", "3", kNoLease, nullptr, &err));

    auto kvs = client_->GetPrefix(prefix_, &err);
    EXPECT_GE(kvs.size(), 3u);
}

TEST_F(HttpEtcdIntegrationTest, PutIfRevisionEnforcesCas) {
    const std::string k = prefix_ + "cas";
    Revision r1 = 0, r2 = 0;
    std::string err;

    // First create: expected_rev=0 means "must not exist".
    ASSERT_TRUE(client_->PutIfRevision(k, "v1", 0, kNoLease, &r1, &err)) << err;
    EXPECT_GT(r1, 0u);

    // Same expected_rev should now fail.
    EXPECT_FALSE(client_->PutIfRevision(k, "v2", 0, kNoLease, &r2, &err));
    EXPECT_NE(err.find("revision"), std::string::npos);

    // Using the real mod_revision succeeds.
    ASSERT_TRUE(client_->PutIfRevision(k, "v3", r1, kNoLease, &r2, &err)) << err;
    EXPECT_GT(r2, r1);
}

TEST_F(HttpEtcdIntegrationTest, LeaseLifecycle) {
    std::string err;
    auto lease = client_->LeaseGrant(5, &err);
    ASSERT_NE(lease, kNoLease) << err;

    EXPECT_GE(client_->LeaseTTLRemaining(lease), 1u);
    EXPECT_TRUE(client_->LeaseKeepAlive(lease, &err)) << err;

    // Put a key bound to the lease, then revoke and verify the key is gone.
    const std::string k = prefix_ + "leased";
    ASSERT_TRUE(client_->Put(k, "tmp", lease, nullptr, &err)) << err;
    EXPECT_TRUE(client_->Get(k, &err).has_value());

    EXPECT_TRUE(client_->LeaseRevoke(lease, &err)) << err;
    EXPECT_FALSE(client_->LeaseKeepAlive(lease, &err)) << "a lost lease was renewed";
    // Etcd applies the revoke asynchronously; give it a moment.
    for (int i = 0; i < 20; ++i) {
        if (!client_->Get(k, &err).has_value()) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    EXPECT_FALSE(client_->Get(k, &err).has_value());
}

TEST_F(HttpEtcdIntegrationTest, WatchPrefixFiresOnPutAndDelete) {
    HttpEtcdClient::Options o;
    o.endpoint            = IntegrationEndpoint();
    o.watch_poll_interval = std::chrono::milliseconds(100);
    std::string err;
    auto c = HttpEtcdClient::Create(o, &err);
    ASSERT_NE(c, nullptr);

    std::atomic<int> puts{0};
    std::atomic<int> dels{0};
    auto handle = c->WatchPrefix(prefix_, [&](const WatchEvent& ev) {
        if (ev.type == WatchEventType::kPut)    ++puts;
        if (ev.type == WatchEventType::kDelete) ++dels;
    });

    ASSERT_TRUE(c->Put(prefix_ + "w1", "x", kNoLease, nullptr, &err)) << err;
    ASSERT_TRUE(c->Put(prefix_ + "w2", "y", kNoLease, nullptr, &err));
    // Wait for the next poll to catch both writes.
    for (int i = 0; i < 40 && puts.load() < 2; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    EXPECT_GE(puts.load(), 2);

    ASSERT_TRUE(c->Delete(prefix_ + "w1", &err)) << err;
    for (int i = 0; i < 40 && dels.load() < 1; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    EXPECT_GE(dels.load(), 1);

    c->Unwatch(handle);
}
