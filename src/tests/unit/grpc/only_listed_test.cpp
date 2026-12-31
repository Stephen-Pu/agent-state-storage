// Cached KV of a node where only the list of tenants counts.
#include <gtest/gtest.h>

#include <grpcpp/generic/generic_stub.h>
#include <grpcpp/grpcpp.h>
#include <openssl/sha.h>

#include <algorithm>
#include <chrono>
#include <fstream>
#include <functional>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "../tls_certs.h"
#include "cluster/etcd_client.h"
#include "cluster/node_directory.h"
#include "cluster/node_registrar.h"
#include "grpc/grpc_server.h"
#include "grpc/node_data_service.h"
#include "hashing.h"
#include "kvcache/kv_abi.h"
#include "node.grpc.pb.h"
#include "routing/hrw.h"
#include "security/identity_gate.h"
#include "session/agent_state_service.h"

using ::grpc::StatusCode;
using kvcache::node::grpc_server::GrpcServer;
using kvcache::node::grpc_server::NodeDataServiceImpl;
using kvcache::proto::NodeData;
namespace security = kvcache::node::security;

namespace {

constexpr uint64_t kModel = 7;
constexpr int      kBytes = 4096;
constexpr int      kLarge = 32 << 20;

std::string Sha16(const std::string& s) {
    uint8_t d[SHA_DIGEST_LENGTH];
    SHA1(reinterpret_cast<const uint8_t*>(s.data()), s.size(), d);
    return std::string(reinterpret_cast<const char*>(d), 16);
}
uint64_t HashOf(const std::string& tenant) {
    const std::string d = Sha16(tenant);
    return kvcache::Fnv1a64(d.data(), d.size());
}

// Calls of one client.
class Client {
   public:
    explicit Client(std::shared_ptr<::grpc::Channel> c) : stub(NodeData::NewStub(std::move(c))) {}

    // `entry` stands for the tokens.
    ::grpc::Status Reserve(const std::string& tenant, uint32_t entry, uint64_t* handle, bool forwarded = false,
                           int bytes = kBytes) {
        kvcache::proto::ReserveRequest q;
        auto*                          l = q.mutable_locator();
        l->set_tenant_id(Sha16(tenant));
        l->set_model_id_hash(kModel);
        l->set_prefix_hash(std::string(15, 'p') + static_cast<char>(entry));
        l->mutable_range()->set_token_count(32);
        l->set_version(1);
        q.set_bytes(bytes);
        kvcache::proto::ReserveResponse r;
        const auto                      s = stub->Reserve(Context(forwarded).get(), q, &r);
        *handle                           = r.server_handle();
        return s;
    }
    ::grpc::Status Write(uint64_t handle, char what, int bytes = kBytes) {
        kvcache::proto::WriteRequest m;
        m.set_server_handle(handle);
        m.set_bytes(bytes);
        m.set_data(std::string(std::min(bytes, 1 << 20), what));
        kvcache::proto::WriteResponse r;
        const auto                    ctx = Context();
        auto                          out = stub->Write(ctx.get(), &r);
        for (int at = 0; at < bytes; at += 1 << 20) {
            out->Write(m);
            m.clear_bytes();
        }
        out->WritesDone();
        return out->Finish();
    }
    ::grpc::Status Seal(uint64_t handle, uint32_t entry) {
        kvcache::proto::SealRequest q;
        q.set_server_handle(handle);
        for (uint32_t i = 0; i < 32; ++i) q.add_tokens(entry * 1000 + i);
        kvcache::proto::SealResponse r;
        return stub->Seal(Context().get(), q, &r);
    }
    ::grpc::Status Lookup(const std::string& tenant, uint32_t entry, uint64_t* handle, uint64_t hash = 0,
                          bool forwarded = false) {
        kvcache::proto::LookupRequest q;
        q.set_tenant_id(tenant);
        q.set_tenant_id_hash(hash);
        q.set_model_id_hash(kModel);
        for (uint32_t i = 0; i < 32; ++i) q.add_tokens(entry * 1000 + i);
        kvcache::proto::LookupResponse r;
        const auto                     s = stub->Lookup(Context(forwarded).get(), q, &r);
        *handle                          = r.hit() ? r.server_handle() : 0;
        return s;
    }
    // The bytes behind `handle`, or why it gets none.
    std::string Read(uint64_t handle) {
        kvcache::proto::ReadRequest q;
        q.set_server_handle(handle);
        const auto                   ctx = Context();
        auto                         in  = stub->Read(ctx.get(), q);
        std::string                  got;
        kvcache::proto::ReadResponse m;
        while (in->Read(&m)) got += m.data();
        const auto s = in->Finish();
        return s.ok() ? got : Name(s.error_code());
    }
    ::grpc::Status Publish(uint64_t handle) {
        kvcache::proto::PublishRequest q;
        q.set_server_handle(handle);
        q.set_watermark(kBytes);
        kvcache::proto::PublishResponse r;
        return stub->Publish(Context().get(), q, &r);
    }
    ::grpc::Status Fetch(uint64_t handle) {
        kvcache::proto::FetchRequest q;
        q.set_server_handle(handle);
        kvcache::proto::FetchResponse r;
        return stub->Fetch(Context().get(), q, &r);
    }
    ::grpc::Status Release(uint64_t handle) {
        kvcache::proto::ReleaseRequest q;
        q.set_server_handle(handle);
        kvcache::proto::ReleaseResponse r;
        return stub->Release(Context().get(), q, &r);
    }
    StatusCode Subscribe() {
        kvcache::proto::SubscribeRequest q;
        const auto                       ctx = Context(false, std::chrono::milliseconds(300));
        auto                             in  = stub->Subscribe(ctx.get(), q);
        kvcache::proto::Event            e;
        while (in->Read(&e)) {}
        return in->Finish().error_code();
    }
    // Reserves, writes and seals.
    void Store(const std::string& tenant, uint32_t entry, char what) {
        uint64_t h = 0;
        auto     s = Reserve(tenant, entry, &h);
        ASSERT_TRUE(s.ok()) << s.error_message();
        s = Write(h, what);
        ASSERT_TRUE(s.ok()) << s.error_message();
        s = Seal(h, entry);
        ASSERT_TRUE(s.ok()) << s.error_message();
    }
    // What the client reads under this name of a tenant: "" if there is no entry.
    std::string Find(const std::string& tenant, uint32_t entry, uint64_t hash = 0) {
        uint64_t   h = 0;
        const auto s = Lookup(tenant, entry, &h, hash);
        if (!s.ok()) return Name(s.error_code());
        if (h == 0) return "";
        const std::string got = Read(h);
        EXPECT_TRUE(Release(h).ok());
        return got == std::string(got.size(), got[0]) ? got.substr(0, 1) : got;
    }

    static std::string Name(StatusCode c) {
        return c == StatusCode::PERMISSION_DENIED ? "denied"
               : c == StatusCode::UNAVAILABLE     ? "not now"
                                                  : "error " + std::to_string(c);
    }
    static std::unique_ptr<::grpc::ClientContext> Context(bool forwarded = false,
                                                          std::chrono::milliseconds t = std::chrono::seconds(10)) {
        auto c = std::make_unique<::grpc::ClientContext>();
        c->set_deadline(std::chrono::system_clock::now() + t);
        if (forwarded) c->AddMetadata("x-kvcache-forwarded", "listed:1");
        return c;
    }

    std::unique_ptr<NodeData::Stub> stub;
};

security::Identity Of(const std::string& tenant, const std::string& data) {
    security::Identity id;
    id.tenant = tenant;
    id.data   = data;
    return id;
}

struct OnlyListedKv : ::testing::Test {
    void SetUp() override {
        if (!ca.Ok()) GTEST_SKIP() << "openssl(1) not on PATH";
        ASSERT_TRUE(ca.Make("acme", "acme") && ca.Make("beta", "beta") &&
                    ca.Make("a", "agent", "URI:spiffe://td/a") && ca.Make("b", "agent", "URI:spiffe://td/b") &&
                    ca.Make("peer", "", "URI:spiffe://td/node/n2") &&
                    ca.Make("other-domain", "", "URI:spiffe://td2/node/n2") &&
                    ca.Make("agent", "", "URI:spiffe://td/kvagent/n2"));
        kv_ctx_config_t cfg{};
        cfg.abi_version = KVCACHE_ABI_VERSION;
        cfg.tenant_id   = "only-listed";
        cfg.model_id    = "only-listed";
        kv_ctx_tuning_t tuning{};
        tuning.pinned_pool_bytes   = 4 * kLarge;
        tuning.pinned_slot_bytes   = kLarge;
        tuning.dram_capacity_bytes = 4 * kLarge;
        cfg.tuning                 = &tuning;
        ASSERT_EQ(kv_ctx_open(&cfg, &ctx), KV_OK);
        svc = Service();
        server = std::make_unique<GrpcServer>(ca.Listener(), svc.get());
        ASSERT_TRUE(server->Ok()) << server->error();
    }
    void TearDown() override {
        if (server) server->Stop();
        svc.reset();
        if (ctx) kv_ctx_close(ctx);
    }
    std::unique_ptr<NodeDataServiceImpl> Service(const std::string& trust_domain = "td") {
        auto s = std::make_unique<NodeDataServiceImpl>(ctx);
        s->SetIdentityGate(&gate, trust_domain);
        return s;
    }
    void ListAll() {
        list.Replace({{"acme", Of("0af", "acme-data")}, {"beta", Of("0b1", "beta-data")}},
                     {{"spiffe://td/a", Of("0c1", "a-data")}, {"spiffe://td/b", Of("0c2", "b-data")}}, 1);
    }
    Client As(const std::string& who) { return Client(ca.Connect(server->BoundPort(), who)); }

    // The entry is larger than what is on its way at any time.
    static void ReadEndsWithTheIdentity(Client& acme, const std::function<void()>& take_off_the_list) {
        uint64_t w = 0, r = 0;
        ASSERT_TRUE(acme.Reserve("acme-data", 9, &w, false, kLarge).ok());
        ASSERT_TRUE(acme.Write(w, 'x', kLarge).ok());
        ASSERT_TRUE(acme.Seal(w, 9).ok());
        ASSERT_TRUE(acme.Lookup("", 9, &r).ok());
        ASSERT_NE(r, 0u);
        kvcache::proto::ReadRequest q;
        q.set_server_handle(r);
        const auto                   c  = Client::Context();
        auto                         in = acme.stub->Read(c.get(), q);
        kvcache::proto::ReadResponse m;
        ASSERT_TRUE(in->Read(&m));
        take_off_the_list();
        std::size_t got = m.data().size();
        while (in->Read(&m)) got += m.data().size();
        EXPECT_EQ(in->Finish().error_code(), StatusCode::PERMISSION_DENIED);
        EXPECT_LT(got, static_cast<std::size_t>(kLarge));
        EXPECT_TRUE(acme.Release(r).ok());
    }

    TestCa                               ca;
    security::MtlsRegistry               list;
    security::IdentityGate               gate{&list};
    kv_ctx_t*                            ctx = nullptr;
    std::unique_ptr<NodeDataServiceImpl> svc;
    std::unique_ptr<GrpcServer>          server;
};

}  // namespace

TEST_F(OnlyListedKv, TheListSaysWhoGetsWhichData) {
    auto     acme = As("acme"), beta = As("beta");
    uint64_t h = 0;
    EXPECT_EQ(acme.Reserve("acme-data", 1, &h).error_code(), StatusCode::UNAVAILABLE);
    EXPECT_EQ(acme.Find("", 1), "not now");
    list.Replace({}, {}, 1);
    EXPECT_EQ(acme.Reserve("acme-data", 1, &h).error_code(), StatusCode::PERMISSION_DENIED);
    EXPECT_EQ(acme.Find("", 1), "denied");

    ListAll();
    acme.Store("acme-data", 1, 'x');
    acme.Store("0af", 2, 'y');  // the ID of the tenant: the same data
    for (const char* tenant : {"", "0af", "acme-data"}) {
        EXPECT_EQ(acme.Find(tenant, 1), "x") << tenant;
        EXPECT_EQ(acme.Find(tenant, 2), "y") << tenant;
    }
    // A hash counts more than a name.
    EXPECT_EQ(acme.Find("", 1, HashOf("acme-data")), "x");
    EXPECT_EQ(acme.Find("", 1, HashOf("0af")), "x");
    EXPECT_EQ(acme.Find("acme-data", 1, HashOf("beta-data")), "denied");

    for (const char* tenant : {"acme", "beta-data", "0b1", "nobody"}) {
        EXPECT_EQ(acme.Find(tenant, 1), "denied") << tenant;
        EXPECT_EQ(acme.Reserve(tenant, 1, &h).error_code(), StatusCode::PERMISSION_DENIED) << tenant;
    }
    EXPECT_EQ(beta.Find("", 1), "");
    EXPECT_EQ(beta.Find("acme-data", 1), "denied");
    EXPECT_EQ(beta.Find("", 1, HashOf("acme-data")), "denied");
}

// Handles are numbers that can be guessed.
TEST_F(OnlyListedKv, AHandleBelongsToOneTenant) {
    ListAll();
    // Two certificates with the same CN.
    auto     a = As("a"), b = As("b");
    uint64_t w = 0, r = 0;
    ASSERT_TRUE(a.Reserve("a-data", 1, &w).ok());
    const auto denied = StatusCode::PERMISSION_DENIED;
    EXPECT_EQ(b.Write(w, 'x').error_code(), denied);
    EXPECT_EQ(b.Publish(w).error_code(), denied);
    EXPECT_EQ(b.Seal(w, 1).error_code(), denied);
    EXPECT_EQ(b.Release(w).error_code(), denied);
    EXPECT_TRUE(a.Write(w, 'x').ok());
    EXPECT_TRUE(a.Seal(w, 1).ok());
    ASSERT_TRUE(a.Lookup("", 1, &r).ok());
    ASSERT_NE(r, 0u);
    EXPECT_EQ(b.Read(r), "denied");
    EXPECT_EQ(b.Fetch(r).error_code(), denied);
    EXPECT_EQ(b.Release(r).error_code(), denied);
    EXPECT_EQ(a.Read(r), std::string(kBytes, 'x'));
    EXPECT_EQ(a.Read(r + 1000), "denied");
    EXPECT_TRUE(a.Release(r).ok());
    EXPECT_EQ(svc->TrackedHandles(), 0u);
}

TEST_F(OnlyListedKv, WhoIsTakenOffTheListCanOnlyLetGo) {
    ListAll();
    auto acme = As("acme"), beta = As("beta");
    acme.Store("acme-data", 1, 'x');
    uint64_t w = 0, r = 0;
    ASSERT_TRUE(acme.Lookup("", 1, &r).ok());
    ASSERT_TRUE(acme.Reserve("acme-data", 2, &w).ok());
    list.Replace({{"beta", Of("0b1", "beta-data")}}, {}, 2);
    EXPECT_EQ(acme.Read(r), "denied");
    EXPECT_EQ(acme.Write(w, 'y').error_code(), StatusCode::PERMISSION_DENIED);
    EXPECT_EQ(acme.Seal(w, 2).error_code(), StatusCode::PERMISSION_DENIED);
    // Otherwise its entries would stay in memory for good.
    EXPECT_EQ(beta.Release(r).error_code(), StatusCode::PERMISSION_DENIED);
    EXPECT_TRUE(acme.Release(r).ok());
    EXPECT_TRUE(acme.Release(w).ok());

    // The same certificate for another tenant: what it holds is not of that one.
    ListAll();
    ASSERT_TRUE(acme.Lookup("", 1, &r).ok());
    list.Replace({{"acme", Of("0b1", "beta-data")}, {"beta", Of("0af", "acme-data")}}, {}, 3);
    EXPECT_EQ(acme.Read(r), "denied");
    EXPECT_EQ(beta.Read(r), std::string(kBytes, 'x'));
    EXPECT_TRUE(beta.Release(r).ok());
}

// Anybody can say that a request was forwarded. Another node can prove that it is one.
TEST_F(OnlyListedKv, OnlyAnotherNodeCanForward) {
    ListAll();
    auto acme = As("acme"), beta = As("beta"), peer = As("peer");
    acme.Store("acme-data", 1, 'x');
    uint64_t h = 0;
    EXPECT_EQ(beta.Lookup("acme-data", 1, &h, 0, /*forwarded=*/true).error_code(), StatusCode::PERMISSION_DENIED);
    EXPECT_EQ(beta.Reserve("acme-data", 2, &h, /*forwarded=*/true).error_code(), StatusCode::PERMISSION_DENIED);
    for (const char* who : {"other-domain", "agent"}) {
        EXPECT_EQ(As(who).Lookup("acme-data", 1, &h, 0, /*forwarded=*/true).error_code(), StatusCode::PERMISSION_DENIED) << who;
    }
    EXPECT_EQ(peer.Lookup("acme-data", 1, &h).error_code(), StatusCode::PERMISSION_DENIED);  // as a client
    {
        // A node that lets everybody in passes on what it has not looked at. It will not
        // for long: all nodes are on the way to this rule.
        const auto lookup = [](Client& who) {
            const auto ctx = Client::Context();
            ctx->AddMetadata("x-kvcache-forwarded", "1");
            kvcache::proto::LookupRequest q;
            q.set_tenant_id("acme-data");
            kvcache::proto::LookupResponse r;
            return who.stub->Lookup(ctx.get(), q, &r).error_code();
        };
        EXPECT_EQ(lookup(peer), StatusCode::UNAVAILABLE);
        EXPECT_EQ(lookup(beta), StatusCode::PERMISSION_DENIED);
    }
    ASSERT_TRUE(peer.Lookup("acme-data", 1, &h, 0, /*forwarded=*/true).ok());
    ASSERT_NE(h, 0u);
    EXPECT_EQ(beta.Read(h), "denied");
    EXPECT_EQ(acme.Read(h), std::string(kBytes, 'x'));
    EXPECT_TRUE(acme.Release(h).ok());

    ASSERT_TRUE(peer.Reserve("acme-data", 3, &h, /*forwarded=*/true).ok());
    EXPECT_EQ(beta.Write(h, 'y').error_code(), StatusCode::PERMISSION_DENIED);
    EXPECT_TRUE(acme.Write(h, 'y').ok());
    EXPECT_TRUE(acme.Release(h).ok());

    const auto alone = Service("");  // passes nothing on, so nobody passes anything on to it
    GrpcServer at_alone(ca.Listener(), alone.get());
    ASSERT_TRUE(at_alone.Ok()) << at_alone.error();
    EXPECT_EQ(Client(ca.Connect(at_alone.BoundPort(), "peer")).Lookup("acme-data", 1, &h, 0, /*forwarded=*/true).error_code(),
              StatusCode::PERMISSION_DENIED);
    at_alone.Stop();
}

// A node lets a client in, and passes the call on later. Meanwhile the data can have got
// another owner, once every node was restarted since the list without the old one.
TEST_F(OnlyListedKv, TakesNoDecisionFromBeforeItsFirstList) {
    auto       peer   = As("peer");
    const auto passed = [&](const char* how) {
        kvcache::proto::LookupRequest q;
        q.set_tenant_id("acme-data");
        q.set_model_id_hash(kModel);
        q.add_tokens(1);
        kvcache::proto::LookupResponse r;
        const auto                     ctx = Client::Context();
        ctx->AddMetadata("x-kvcache-forwarded", how);
        return peer.stub->Lookup(ctx.get(), q, &r).error_code();
    };
    EXPECT_EQ(passed("listed:5"), StatusCode::UNAVAILABLE);  // it has no list yet
    const auto replace = [&](int version) { list.Replace({{"acme", Of("0af", "acme-data")}}, {}, version); };
    replace(5);
    EXPECT_EQ(passed("listed:4"), StatusCode::UNAVAILABLE);
    EXPECT_EQ(passed("listed:5"), StatusCode::OK);
    EXPECT_EQ(passed("listed:6"), StatusCode::OK);  // the other one has read the next one already
    replace(7);
    EXPECT_EQ(passed("listed:5"), StatusCode::OK);  // the other one will hear of it in time
    EXPECT_EQ(passed("listed:4"), StatusCode::UNAVAILABLE);
    for (const char* how : {"listed", "listed:", "listed:x", "listed:7x", "listed:-7", "listed: 7", "7", "listed:99999999999999999999"}) {
        EXPECT_EQ(passed(how), StatusCode::UNAVAILABLE) << how;
    }
}

TEST_F(OnlyListedKv, AReadEndsWithTheIdentity) {
    ListAll();
    auto acme = As("acme");
    ReadEndsWithTheIdentity(acme, [&] { list.Replace({}, {}, 2); });
}

// Every call there is, so that a new one is not forgotten.
TEST_F(OnlyListedKv, NoCallIsLeftOut) {
    ListAll();
    std::string err;
    auto        store = kvcache::node::session::OrderedLogStore::Open("", &err);
    auto        blobs = kvcache::node::session::BlobStore::Open("", &err);
    ASSERT_TRUE(store && blobs) << err;
    kvcache::node::session::AgentStateServiceImpl sessions(store.get(), blobs.get());
    sessions.EnableCertTenant(nullptr);
    sessions.SetIdentityGate(&gate);
    const auto kv = Service();
    GrpcServer both(ca.Listener(), std::vector<::grpc::Service*>{kv.get(), &sessions});
    ASSERT_TRUE(both.Ok()) << both.error();
    ASSERT_TRUE(ca.Make("nobody", "nobody"));
    ::grpc::GenericStub nobody(ca.Connect(both.BoundPort(), "nobody"));

    int calls = 0;
    for (const auto* service : {kvcache::proto::LookupRequest::descriptor()->file()->FindServiceByName("NodeData"),
                                agentstate::v1::GetItemsRequest::descriptor()->file()->FindServiceByName("AgentState")}) {
        ASSERT_NE(service, nullptr);
        for (int i = 0; i < service->method_count(); ++i, ++calls) {
            const std::string name = "/" + std::string(service->full_name()) + "/" + std::string(service->method(i)->name());
            ::grpc::CompletionQueue cq;
            const auto              step = [&] {
                void* tag = nullptr;
                bool  ok  = false;
                return cq.Next(&tag, &ok) && ok;
            };
            const auto ctx  = Client::Context();
            auto       call = nobody.PrepareCall(ctx.get(), name, &cq);
            call->StartCall(nullptr);
            ASSERT_TRUE(step()) << name;
            ::grpc::Slice nothing;  // a request without any field
            call->WriteLast(::grpc::ByteBuffer(&nothing, 1), ::grpc::WriteOptions(), nullptr);
            step();
            ::grpc::Status s;
            call->Finish(&s, nullptr);
            ASSERT_TRUE(step()) << name;
            EXPECT_EQ(s.error_code(), StatusCode::PERMISSION_DENIED) << name << ": " << s.error_message();
        }
    }
    EXPECT_GT(calls, 15);
    both.Stop();
}

// They name the entries of all tenants.
TEST_F(OnlyListedKv, EventsAreForNodesOnly) {
    ListAll();
    EXPECT_EQ(As("acme").Subscribe(), StatusCode::PERMISSION_DENIED);
    EXPECT_EQ(As("peer").Subscribe(), StatusCode::DEADLINE_EXCEEDED);  // it was served until then
}

// Two nodes. The client talks to one of them, and the entries are on the other one.
TEST_F(OnlyListedKv, ForwardsWhatItHasAllowed) {
    namespace cl = kvcache::node::cluster;
    ListAll();
    cl::InMemoryEtcdClient           etcd;
    kvcache::node::routing::HrwRing ring;
    cl::NodeDirectory               dir(&etcd, &ring);
    std::string                     err;
    ASSERT_TRUE(dir.Start(&err)) << err;
    cl::NodeRegistrar::Options o;
    o.node_id        = "owner";
    o.advertise_host = "127.0.0.1";
    o.grpc_port      = server->BoundPort();
    cl::NodeRegistrar owner(&etcd, o);
    ASSERT_TRUE(owner.Start(&err)) << err;
    for (int i = 0; dir.NodeCount() < 1 && i < 500; ++i) std::this_thread::sleep_for(std::chrono::milliseconds(10));

    // The other node has a list of its own.
    security::MtlsRegistry its_list;
    std::function<void()>  after_decision = [] {};
    security::IdentityGate its_gate(&its_list, std::chrono::hours(1), [&] {
        after_decision();
        return security::BootClock::time_point();
    });
    const auto its = [&](int version) {
        its_list.Replace({{"acme", Of("0af", "acme-data")}, {"beta", Of("0b1", "beta-data")}}, {}, version, 0,
                         security::BootClock::time_point());
    };
    its(1);
    auto front = Service();
    front->SetIdentityGate(&its_gate, "td");
    ::grpc::SslCredentialsOptions so;
    const auto                    read = [&](const char* f) {
        std::ostringstream ss;
        ss << std::ifstream(ca.Path(f)).rdbuf();
        return ss.str();
    };
    so.pem_root_certs  = read("ca.crt");
    so.pem_cert_chain  = read("peer.crt");
    so.pem_private_key = read("peer.key");
    front->EnableMtlsClient(::grpc::SslCredentials(so), "test-server");
    front->EnableForwarding("front", &ring, &dir);
    GrpcServer at_front(ca.Listener(), front.get());
    ASSERT_TRUE(at_front.Ok()) << at_front.error();
    Client acme(ca.Connect(at_front.BoundPort(), "acme")), beta(ca.Connect(at_front.BoundPort(), "beta"));

    acme.Store("0af", 1, 'x');  // the owner hears the name of the data
    EXPECT_EQ(As("acme").Find("acme-data", 1), "x");
    EXPECT_EQ(front->CachedCtxCount(), 0u);
    uint64_t h = 0;
    EXPECT_EQ(beta.Lookup("acme-data", 1, &h).error_code(), StatusCode::PERMISSION_DENIED);
    EXPECT_EQ(acme.Find("", 1, HashOf("0af")), "x");
    ASSERT_TRUE(acme.Lookup("", 1, &h).ok());
    ASSERT_NE(h, 0u);
    EXPECT_EQ(beta.Read(h), "denied");
    EXPECT_EQ(beta.Release(h).error_code(), StatusCode::PERMISSION_DENIED);
    EXPECT_EQ(acme.Read(h), std::string(kBytes, 'x'));
    EXPECT_TRUE(acme.Release(h).ok());
    EXPECT_EQ(front->TrackedHandles(), 0u);
    ReadEndsWithTheIdentity(acme, [&] { its_list.Replace({}, {}, 2, 0, security::BootClock::time_point()); });

    // The owner of the entries is restarted. Its first list is version 3.
    server->Stop();
    owner.Stop();
    security::MtlsRegistry new_list;
    security::IdentityGate new_gate(&new_list);
    new_list.Replace({}, {}, 3);
    const auto restarted = Service();
    restarted->SetIdentityGate(&new_gate, "td");
    GrpcServer at_restarted(ca.Listener(), restarted.get());
    ASSERT_TRUE(at_restarted.Ok()) << at_restarted.error();
    o.grpc_port = at_restarted.BoundPort();
    cl::NodeRegistrar again(&etcd, o);
    ASSERT_TRUE(again.Start(&err)) << err;
    its(2);
    const auto lookup = [&] { return acme.Lookup("", 7, &h).error_code(); };
    for (int i = 0; lookup() != StatusCode::UNAVAILABLE && i < 500; ++i) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_NE(acme.Lookup("", 1, &h).error_message().find("list of tenants"), std::string::npos);
    EXPECT_EQ(acme.Reserve("acme-data", 2, &h).error_code(), StatusCode::UNAVAILABLE);
    // What counts is the list that it was let in by, not the one that is there when the call goes on.
    after_decision = [&] { its(3); };
    EXPECT_EQ(lookup(), StatusCode::UNAVAILABLE);
    its(2);
    EXPECT_EQ(acme.Reserve("acme-data", 2, &h).error_code(), StatusCode::UNAVAILABLE);
    after_decision = [] {};
    EXPECT_EQ(lookup(), StatusCode::OK);
    ASSERT_TRUE(acme.Reserve("acme-data", 2, &h).ok());
    after_decision = [&] { its(3); };
    its(2);
    EXPECT_EQ(acme.Write(h, 'y').error_code(), StatusCode::UNAVAILABLE);
    its(2);
    EXPECT_EQ(acme.Publish(h).error_code(), StatusCode::UNAVAILABLE);
    its(2);
    EXPECT_EQ(acme.Seal(h, 2).error_code(), StatusCode::UNAVAILABLE);
    its(2);
    EXPECT_EQ(acme.Fetch(h).error_code(), StatusCode::UNAVAILABLE);
    its(2);
    EXPECT_EQ(acme.Read(h), "not now");
    after_decision = [] {};
    EXPECT_TRUE(acme.Release(h).ok());
    EXPECT_EQ(restarted->TrackedHandles(), 0u);
    at_front.Stop();
    at_restarted.Stop();
}
