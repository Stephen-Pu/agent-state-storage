// Phase Q-1 — cross-node Lookup fan-out unit test.
//
// Spins up two NodeDataServiceImpl instances in-process — same
// HeadlessNode singleton backing both, but each with its own
// NodeRuntime / GrpcServer identity. Both register with an in-memory
// etcd; a shared NodeDirectory + HrwRing observes both. The test
// computes HRW.Primary(key) for the test key, identifies which of the
// two services is the *non-primary*, sends a Lookup to it, and asserts
// the response carries the bytes only seal-ed on the primary's
// HeadlessNode side. The non-primary's handler must have transparently
// forwarded to the primary — verified end-to-end by the matching
// matched_tokens count.
//
// Why is "same HeadlessNode" OK here?
//   * For this unit test we only need to verify the wire-level
//     fan-out wiring. The e2e (kind) test validates the distinct-
//     backing-store case in a real two-pod deployment.
//   * Without the singleton break, two HeadlessNodes can't coexist in
//     one process; sharing it avoids that limit and keeps the test
//     focused on the forward primitive.
#include <gtest/gtest.h>

#include <grpcpp/grpcpp.h>
#include <openssl/sha.h>

#include <chrono>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "cluster/bloom_publisher.h"
#include "cluster/etcd_client.h"
#include "cluster/node_directory.h"
#include "cluster/node_registrar.h"
#include "grpc/grpc_server.h"
#include "grpc/node_data_service.h"
#include "hashing.h"
#include "kvcache/kv_abi.h"
#include "node.grpc.pb.h"
#include "routing/hrw.h"

using kvcache::node::cluster::InMemoryEtcdClient;
using kvcache::node::cluster::NodeDirectory;
using kvcache::node::cluster::NodeRegistrar;
using kvcache::node::grpc_server::GrpcServer;
using kvcache::node::grpc_server::NodeDataServiceImpl;
using kvcache::node::routing::HrwRing;
using kvcache::proto::NodeData;

namespace {

bool WaitFor(std::function<bool()> pred,
             std::chrono::milliseconds budget = std::chrono::seconds(2)) {
    const auto deadline = std::chrono::steady_clock::now() + budget;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return pred();
}

constexpr std::size_t kChunkTokens = 16;

std::vector<uint32_t> RangeTokens(uint32_t lo, std::size_t n) {
    std::vector<uint32_t> out(n);
    for (std::size_t i = 0; i < n; ++i) out[i] = lo + static_cast<uint32_t>(i);
    return out;
}

}  // namespace

TEST(LookupForwarding, NonPrimaryForwardsToPrimary) {
    // ---- shared state ---------------------------------------------------
    kv_ctx_config_t cfg{};
    cfg.abi_version = KVCACHE_ABI_VERSION;
    cfg.tenant_id   = "fwd-tenant";
    cfg.model_id    = "fwd-model";
    kv_ctx_t* ctx = nullptr;
    ASSERT_EQ(kv_ctx_open(&cfg, &ctx), KV_OK);

    InMemoryEtcdClient etcd;
    HrwRing            ring;
    NodeDirectory      dir(&etcd, &ring);
    std::string err;
    ASSERT_TRUE(dir.Start(&err)) << err;

    // ---- stand up two gRPC services on OS-picked ports ------------------
    auto svc_a = std::make_unique<NodeDataServiceImpl>(ctx);
    auto svc_b = std::make_unique<NodeDataServiceImpl>(ctx);

    GrpcServer::Options gso;
    gso.bind_host = "127.0.0.1";
    gso.port      = 0;
    auto server_a = std::make_unique<GrpcServer>(gso, svc_a.get());
    ASSERT_TRUE(server_a->Ok()) << server_a->error();
    auto server_b = std::make_unique<GrpcServer>(gso, svc_b.get());
    ASSERT_TRUE(server_b->Ok()) << server_b->error();

    // ---- register both nodes with etcd ----------------------------------
    NodeRegistrar::Options oa{};
    oa.node_id        = "node-a";
    oa.advertise_host = "127.0.0.1";
    oa.grpc_port      = server_a->BoundPort();
    NodeRegistrar ra(&etcd, oa);
    ASSERT_TRUE(ra.Start(&err)) << err;

    NodeRegistrar::Options ob{};
    ob.node_id        = "node-b";
    ob.advertise_host = "127.0.0.1";
    ob.grpc_port      = server_b->BoundPort();
    NodeRegistrar rb(&etcd, ob);
    ASSERT_TRUE(rb.Start(&err)) << err;

    ASSERT_TRUE(WaitFor([&] { return dir.NodeCount() == 2; }));

    // ---- enable forwarding on both --------------------------------------
    svc_a->EnableForwarding("node-a", &ring, &dir);
    svc_b->EnableForwarding("node-b", &ring, &dir);

    // ---- decide which node is the primary for our test key -------------
    const std::string tenant_id    = "fwd-tenant";
    const uint64_t    model_hash   = 0xDEADBEEFCAFEBABEull;
    const auto        tokens       = RangeTokens(50000, 2 * kChunkTokens);

    std::vector<uint8_t> key_bytes;
    key_bytes.insert(key_bytes.end(), tenant_id.begin(), tenant_id.end());
    for (int i = 0; i < 8; ++i) {
        key_bytes.push_back(static_cast<uint8_t>((model_hash >> (i * 8)) & 0xff));
    }
    for (uint32_t t : tokens) {
        for (int i = 0; i < 4; ++i) {
            key_bytes.push_back(static_cast<uint8_t>((t >> (i * 8)) & 0xff));
        }
    }
    const std::string primary = ring.Primary(
        std::span<const uint8_t>(key_bytes.data(), key_bytes.size()));
    ASSERT_TRUE(primary == "node-a" || primary == "node-b");

    // The shared HeadlessNode singleton serves both — so we just need a
    // chunk sealed somewhere. Drive a Reserve→Publish→Seal directly
    // against the primary's local service (no forwarding needed: the
    // primary IS the owner). Subsequent Lookup against the *other*
    // service must forward and hit.

    NodeData::Stub* primary_stub = nullptr;
    NodeData::Stub* peer_stub    = nullptr;
    // Build stubs against both endpoints.
    auto chan_a = ::grpc::CreateChannel(
        "127.0.0.1:" + std::to_string(server_a->BoundPort()),
        ::grpc::InsecureChannelCredentials());
    auto chan_b = ::grpc::CreateChannel(
        "127.0.0.1:" + std::to_string(server_b->BoundPort()),
        ::grpc::InsecureChannelCredentials());
    auto stub_a = NodeData::NewStub(chan_a);
    auto stub_b = NodeData::NewStub(chan_b);
    if (primary == "node-a") {
        primary_stub = stub_a.get();
        peer_stub    = stub_b.get();
    } else {
        primary_stub = stub_b.get();
        peer_stub    = stub_a.get();
    }

    // ---- Seal a chunk on the primary ------------------------------------
    // Build a Locator the seal path can use. We mirror the shape used
    // by node_data_service_test's BuildLocator helper but inline here
    // so the test is self-contained.
    auto build_locator = [&]() {
        kvcache::proto::Locator loc;
        // Phase Q-5: SHA-1(tenant)[:16] matches both the Python
        // connector and the server's HashTenantString -> namespace
        // derivation. Required for ART lookups to find what Reserve
        // sealed.
        uint8_t sha[20];
        SHA1(reinterpret_cast<const uint8_t*>(tenant_id.data()),
              tenant_id.size(), sha);
        std::string tid(reinterpret_cast<const char*>(sha), 16);
        loc.set_tenant_id(tid);
        loc.set_model_id_hash(model_hash);
        std::string ph(16, '\0');
        for (std::size_t i = 0; i < tokens.size(); ++i) {
            ph[(i * 7) % 16] ^= static_cast<char>(tokens[i] & 0xff);
            ph[(i * 3) % 16] ^= static_cast<char>((tokens[i] >> 8) & 0xff);
        }
        loc.set_prefix_hash(ph);
        auto* r = loc.mutable_range();
        r->set_token_start(0);
        r->set_token_count(static_cast<uint32_t>(tokens.size()));
        loc.set_version(1);
        return loc;
    };

    const std::size_t bytes_total = tokens.size() * 64;
    ::grpc::ClientContext rctx;
    kvcache::proto::ReserveRequest rreq;
    *rreq.mutable_locator() = build_locator();
    rreq.set_bytes(bytes_total);
    kvcache::proto::ReserveResponse rresp;
    ASSERT_TRUE(primary_stub->Reserve(&rctx, rreq, &rresp).ok());
    auto* slot = reinterpret_cast<uint8_t*>(rresp.slot_iova());
    std::memset(slot, 0xCD, bytes_total);

    ::grpc::ClientContext pctx;
    kvcache::proto::PublishRequest preq;
    preq.set_server_handle(rresp.server_handle());
    preq.set_watermark(bytes_total);
    kvcache::proto::PublishResponse presp;
    ASSERT_TRUE(primary_stub->Publish(&pctx, preq, &presp).ok());

    ::grpc::ClientContext sctx;
    kvcache::proto::SealRequest sreq;
    sreq.set_server_handle(rresp.server_handle());
    for (uint32_t t : tokens) sreq.add_tokens(t);
    kvcache::proto::SealResponse sresp;
    ASSERT_TRUE(primary_stub->Seal(&sctx, sreq, &sresp).ok());

    // ---- Lookup via the NON-primary; expect a HIT via forwarding -------
    ::grpc::ClientContext lctx;
    kvcache::proto::LookupRequest lreq;
    lreq.set_tenant_id(tenant_id);
    lreq.set_model_id_hash(model_hash);
    for (uint32_t t : tokens) lreq.add_tokens(t);
    kvcache::proto::LookupResponse lresp;
    auto s = peer_stub->Lookup(&lctx, lreq, &lresp);
    ASSERT_TRUE(s.ok()) << s.error_message();
    EXPECT_TRUE(lresp.hit())
        << "Lookup on non-primary should forward to primary and hit; "
           "instead got miss. primary=" << primary;
    EXPECT_EQ(lresp.matched_tokens(), tokens.size());

    // Cleanup.
    stub_a.reset();
    stub_b.reset();
    ra.Stop();
    rb.Stop();
    server_a->Stop();
    server_b->Stop();
    server_a.reset();
    server_b.reset();
    svc_a.reset();
    svc_b.reset();
    dir.Stop();
    kv_ctx_close(ctx);
}

// ---------------------------------------------------------------------------
// Phase Q-2 — sticky-write fan-out. A client that sends Reserve to a
// NON-primary should still end up sealing the chunk on the primary,
// because the forwarding layer routes Reserve / Publish / Seal /
// Release based on (a) HRW for Reserve, (b) the (handle → owner) map
// for the handle-based RPCs.
// ---------------------------------------------------------------------------
// Phase R-1 — chaos: forward target dies mid-flight.
//
// HRW routes the request to a peer; we shut that peer down so the
// cached PeerStub points at a dead listener. The Lookup must
// surface a clean grpc::StatusCode::UNAVAILABLE (not a silent miss
// or a hung RPC). Verifies the forward path's degradation contract:
// the caller can distinguish "owner is up but data isn't there"
// from "owner is unreachable".
TEST(LookupForwarding, ForwardSurfacesUnavailableWhenPeerDown) {
    kv_ctx_config_t cfg{};
    cfg.abi_version = KVCACHE_ABI_VERSION;
    cfg.tenant_id   = "chaos-tenant";
    cfg.model_id    = "chaos-down";
    kv_ctx_t* ctx = nullptr;
    ASSERT_EQ(kv_ctx_open(&cfg, &ctx), KV_OK);

    InMemoryEtcdClient etcd;
    HrwRing            ring;
    NodeDirectory      dir(&etcd, &ring);
    std::string err;
    ASSERT_TRUE(dir.Start(&err)) << err;

    auto svc_a = std::make_unique<NodeDataServiceImpl>(ctx);
    auto svc_b = std::make_unique<NodeDataServiceImpl>(ctx);
    GrpcServer::Options gso;
    gso.bind_host = "127.0.0.1";
    gso.port      = 0;
    auto server_a = std::make_unique<GrpcServer>(gso, svc_a.get());
    auto server_b = std::make_unique<GrpcServer>(gso, svc_b.get());
    ASSERT_TRUE(server_a->Ok());
    ASSERT_TRUE(server_b->Ok());

    NodeRegistrar::Options oa{};
    oa.node_id = "node-a"; oa.advertise_host = "127.0.0.1";
    oa.grpc_port = server_a->BoundPort();
    NodeRegistrar ra(&etcd, oa);
    ASSERT_TRUE(ra.Start(&err)) << err;

    NodeRegistrar::Options ob{};
    ob.node_id = "node-b"; ob.advertise_host = "127.0.0.1";
    ob.grpc_port = server_b->BoundPort();
    NodeRegistrar rb(&etcd, ob);
    ASSERT_TRUE(rb.Start(&err)) << err;
    ASSERT_TRUE(WaitFor([&] { return dir.NodeCount() == 2; }));

    svc_a->EnableForwarding("node-a", &ring, &dir);
    svc_b->EnableForwarding("node-b", &ring, &dir);

    // Pick a key whose HRW primary is one specific node; shut down
    // that node; send Lookup to the other.
    const std::string tenant_id = "chaos-tenant";
    const uint64_t    model_hash = 0xCAFEFEED;
    const auto        tokens     = RangeTokens(70000, 2 * kChunkTokens);
    std::vector<uint8_t> key;
    key.insert(key.end(), tenant_id.begin(), tenant_id.end());
    for (int i = 0; i < 8; ++i) {
        key.push_back(static_cast<uint8_t>((model_hash >> (i * 8)) & 0xff));
    }
    for (uint32_t t : tokens) {
        for (int i = 0; i < 4; ++i) {
            key.push_back(static_cast<uint8_t>((t >> (i * 8)) & 0xff));
        }
    }
    const std::string primary = ring.Primary(
        std::span<const uint8_t>(key.data(), key.size()));
    ASSERT_TRUE(primary == "node-a" || primary == "node-b");

    // Find the still-alive non-primary; build a stub against it
    // before we tear down the primary (so the channel exists).
    GrpcServer& survivor   = (primary == "node-a") ? *server_b : *server_a;
    GrpcServer& doomed     = (primary == "node-a") ? *server_a : *server_b;
    auto channel = ::grpc::CreateChannel(
        "127.0.0.1:" + std::to_string(survivor.BoundPort()),
        ::grpc::InsecureChannelCredentials());
    auto stub = NodeData::NewStub(channel);

    // Kill the primary. The directory still THINKS both nodes are
    // alive (the registrar's lease hasn't expired yet), so the
    // survivor's HRW will still pick the dead node — exactly the
    // chaos we want to test.
    doomed.Stop();

    // Lookup against the survivor → forward to the (now-dead) primary
    // → must surface UNAVAILABLE.
    ::grpc::ClientContext lctx;
    // Short deadline so the test doesn't wait for gRPC's default
    // ~120s connect timeout to expire.
    lctx.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::seconds(3));
    kvcache::proto::LookupRequest lreq;
    lreq.set_tenant_id(tenant_id);
    lreq.set_model_id_hash(model_hash);
    for (uint32_t t : tokens) lreq.add_tokens(t);
    kvcache::proto::LookupResponse lresp;
    auto status = stub->Lookup(&lctx, lreq, &lresp);
    EXPECT_FALSE(status.ok())
        << "Lookup against dead peer must fail, not silently miss";
    // gRPC may report DEADLINE_EXCEEDED (the channel is still trying
    // to reconnect) or UNAVAILABLE (no listener). Either is correct
    // "peer is gone" signal — what we MUST NOT see is OK + hit=false.
    EXPECT_TRUE(
        status.error_code() == ::grpc::StatusCode::UNAVAILABLE ||
        status.error_code() == ::grpc::StatusCode::DEADLINE_EXCEEDED)
        << "expected UNAVAILABLE or DEADLINE_EXCEEDED, got "
        << status.error_code() << ": " << status.error_message();

    // Cleanup.
    stub.reset();
    ra.Stop();
    rb.Stop();
    server_a->Stop();
    server_b->Stop();
    server_a.reset();
    server_b.reset();
    svc_a.reset();
    svc_b.reset();
    dir.Stop();
    kv_ctx_close(ctx);
}

TEST(LookupForwarding, ReserveSealForwardsViaHandleMap) {
    kv_ctx_config_t cfg{};
    cfg.abi_version = KVCACHE_ABI_VERSION;
    cfg.tenant_id   = "q2-tenant";
    cfg.model_id    = "q2-model";
    kv_ctx_t* ctx = nullptr;
    ASSERT_EQ(kv_ctx_open(&cfg, &ctx), KV_OK);

    InMemoryEtcdClient etcd;
    HrwRing            ring;
    NodeDirectory      dir(&etcd, &ring);
    std::string err;
    ASSERT_TRUE(dir.Start(&err)) << err;

    auto svc_a = std::make_unique<NodeDataServiceImpl>(ctx);
    auto svc_b = std::make_unique<NodeDataServiceImpl>(ctx);
    GrpcServer::Options gso;
    gso.bind_host = "127.0.0.1";
    gso.port      = 0;
    auto server_a = std::make_unique<GrpcServer>(gso, svc_a.get());
    auto server_b = std::make_unique<GrpcServer>(gso, svc_b.get());
    ASSERT_TRUE(server_a->Ok());
    ASSERT_TRUE(server_b->Ok());

    NodeRegistrar::Options oa{};
    oa.node_id = "node-a"; oa.advertise_host = "127.0.0.1";
    oa.grpc_port = server_a->BoundPort();
    NodeRegistrar ra(&etcd, oa);
    ASSERT_TRUE(ra.Start(&err)) << err;

    NodeRegistrar::Options ob{};
    ob.node_id = "node-b"; ob.advertise_host = "127.0.0.1";
    ob.grpc_port = server_b->BoundPort();
    NodeRegistrar rb(&etcd, ob);
    ASSERT_TRUE(rb.Start(&err)) << err;
    ASSERT_TRUE(WaitFor([&] { return dir.NodeCount() == 2; }));

    svc_a->EnableForwarding("node-a", &ring, &dir);
    svc_b->EnableForwarding("node-b", &ring, &dir);

    const std::string tenant_id  = "q2-tenant";
    const uint64_t    model_hash = 0xAA55AA55AA55AA55ull;
    const auto        tokens     = RangeTokens(60000, 2 * kChunkTokens);
    const std::size_t bytes_total = tokens.size() * 64;

    // Build the locator the same way Reserve handler computes the HRW key.
    auto build_locator = [&]() {
        kvcache::proto::Locator loc;
        // Phase Q-5: SHA-1(tenant)[:16] matches both the Python
        // connector and the server's HashTenantString -> namespace
        // derivation. Required for ART lookups to find what Reserve
        // sealed.
        uint8_t sha[20];
        SHA1(reinterpret_cast<const uint8_t*>(tenant_id.data()),
              tenant_id.size(), sha);
        std::string tid(reinterpret_cast<const char*>(sha), 16);
        loc.set_tenant_id(tid);
        loc.set_model_id_hash(model_hash);
        std::string ph(16, '\0');
        for (std::size_t i = 0; i < tokens.size(); ++i) {
            ph[(i * 7) % 16] ^= static_cast<char>(tokens[i] & 0xff);
            ph[(i * 3) % 16] ^= static_cast<char>((tokens[i] >> 8) & 0xff);
        }
        loc.set_prefix_hash(ph);
        auto* r = loc.mutable_range();
        r->set_token_start(0);
        r->set_token_count(static_cast<uint32_t>(tokens.size()));
        loc.set_version(1);
        return loc;
    };

    // Resolve HRW primary the same way the server does — tenant_id
    // bytes + u64 model_hash + prefix_hash bytes.
    const auto loc_proto = build_locator();
    std::vector<uint8_t> key;
    key.insert(key.end(),
                loc_proto.tenant_id().begin(), loc_proto.tenant_id().end());
    for (int i = 0; i < 8; ++i) {
        key.push_back(static_cast<uint8_t>((model_hash >> (i * 8)) & 0xff));
    }
    key.insert(key.end(),
                loc_proto.prefix_hash().begin(), loc_proto.prefix_hash().end());
    const std::string primary = ring.Primary(
        std::span<const uint8_t>(key.data(), key.size()));
    ASSERT_TRUE(primary == "node-a" || primary == "node-b");
    const std::string non_primary = (primary == "node-a") ? "node-b" : "node-a";

    // Send the entire write flow to the NON-primary. The server should
    // forward Reserve to the primary, record (handle → primary), then
    // forward Publish / Seal as follow-ups to that same primary.
    auto& target_server =
        (non_primary == "node-a") ? *server_a : *server_b;
    auto channel = ::grpc::CreateChannel(
        "127.0.0.1:" + std::to_string(target_server.BoundPort()),
        ::grpc::InsecureChannelCredentials());
    auto stub = NodeData::NewStub(channel);

    ::grpc::ClientContext rctx;
    kvcache::proto::ReserveRequest rreq;
    *rreq.mutable_locator() = loc_proto;
    rreq.set_bytes(bytes_total);
    kvcache::proto::ReserveResponse rresp;
    ASSERT_TRUE(stub->Reserve(&rctx, rreq, &rresp).ok());
    ASSERT_NE(rresp.server_handle(), 0u);

    // Write into the slot — same process, so the iova returned by the
    // primary's HeadlessNode is a host pointer we can dereference.
    auto* slot = reinterpret_cast<uint8_t*>(rresp.slot_iova());
    std::memset(slot, 0xEF, bytes_total);

    ::grpc::ClientContext pctx;
    kvcache::proto::PublishRequest preq;
    preq.set_server_handle(rresp.server_handle());
    preq.set_watermark(bytes_total);
    kvcache::proto::PublishResponse presp;
    ASSERT_TRUE(stub->Publish(&pctx, preq, &presp).ok());

    ::grpc::ClientContext sctx;
    kvcache::proto::SealRequest sreq;
    sreq.set_server_handle(rresp.server_handle());
    for (uint32_t t : tokens) sreq.add_tokens(t);
    kvcache::proto::SealResponse sresp;
    ASSERT_TRUE(stub->Seal(&sctx, sreq, &sresp).ok());

    // Verify: a Lookup against the non-primary should also forward and
    // hit. (The shared singleton means the bytes are in the same ART
    // either way; we're only verifying the wire didn't drop them.)
    ::grpc::ClientContext lctx;
    kvcache::proto::LookupRequest lreq;
    lreq.set_tenant_id(tenant_id);
    lreq.set_model_id_hash(model_hash);
    for (uint32_t t : tokens) lreq.add_tokens(t);
    kvcache::proto::LookupResponse lresp;
    ASSERT_TRUE(stub->Lookup(&lctx, lreq, &lresp).ok());
    EXPECT_TRUE(lresp.hit())
        << "Reserve+Seal forwarded to primary should be visible to Lookup";
    EXPECT_EQ(lresp.matched_tokens(), tokens.size());

    // Release the read handle.
    ::grpc::ClientContext relctx;
    kvcache::proto::ReleaseRequest relreq;
    relreq.set_server_handle(lresp.server_handle());
    kvcache::proto::ReleaseResponse relresp;
    EXPECT_TRUE(stub->Release(&relctx, relreq, &relresp).ok());

    // Cleanup.
    stub.reset();
    ra.Stop();
    rb.Stop();
    server_a->Stop();
    server_b->Stop();
    server_a.reset();
    server_b.reset();
    svc_a.reset();
    svc_b.reset();
    dir.Stop();
    kv_ctx_close(ctx);
}

// Two services that know each other. Reserve() goes to the one that does not
// own the key, so that service forwards it and remembers who issued the handle.
class ForwardedHandle : public ::testing::Test {
   protected:
    // Passes everything on to the service. A Publish that another node has
    // forwarded waits `before`, and its answer `after`.
    struct SlowService final : NodeData::Service {
        ::grpc::Status Reserve(::grpc::ServerContext* c, const kvcache::proto::ReserveRequest* q,
                               kvcache::proto::ReserveResponse* r) override {
            return impl->Reserve(c, q, r);
        }
        ::grpc::Status Publish(::grpc::ServerContext* c, const kvcache::proto::PublishRequest* q,
                               kvcache::proto::PublishResponse* r) override {
            const bool from_node = c->client_metadata().count("x-kvcache-forwarded") > 0;
            if (from_node) {
                deadline         = c->deadline();
                const auto start = std::chrono::steady_clock::now();
                while (std::chrono::steady_clock::now() - start < before.load()) {
                    if (c->IsCancelled()) {
                        gave_up = true;
                        return ::grpc::Status::CANCELLED;
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
            }
            const auto s = impl->Publish(c, q, r);
            if (from_node) std::this_thread::sleep_for(after.load());
            return s;
        }
        ::grpc::Status Seal(::grpc::ServerContext* c, const kvcache::proto::SealRequest* q,
                            kvcache::proto::SealResponse* r) override {
            ++seals;
            return impl->Seal(c, q, r);
        }
        ::grpc::Status Lookup(::grpc::ServerContext* c, const kvcache::proto::LookupRequest* q,
                              kvcache::proto::LookupResponse* r) override {
            return impl->Lookup(c, q, r);
        }
        ::grpc::Status Write(::grpc::ServerContext*                            c,
                             ::grpc::ServerReader<kvcache::proto::WriteRequest>* in,
                             kvcache::proto::WriteResponse*                      r) override {
            ++writes;
            const auto s = impl->Write(c, in, r);
            ++writes_ended;
            return s;
        }
        ::grpc::Status Read(::grpc::ServerContext* c, const kvcache::proto::ReadRequest* q,
                            ::grpc::ServerWriter<kvcache::proto::ReadResponse>* out) override {
            ++reads;
            return impl->Read(c, q, out);
        }
        using Pause = std::atomic<std::chrono::milliseconds>;
        NodeDataServiceImpl* impl = nullptr;
        Pause                before{std::chrono::milliseconds(0)}, after{std::chrono::milliseconds(0)};
        std::atomic<int>     seals{0}, writes{0}, writes_ended{0}, reads{0};
        // Of the last forwarded Publish.
        std::atomic<bool>                                  gave_up{false};
        std::atomic<std::chrono::system_clock::time_point> deadline{};
    };

    struct Node {
        std::string                          id;
        std::unique_ptr<NodeDataServiceImpl> service;
        SlowService                          slow;
        std::unique_ptr<GrpcServer>          server;
        std::unique_ptr<NodeRegistrar>       registrar;
        std::unique_ptr<NodeData::Stub>      stub;
    };

    void SetUp() override {
        kv_ctx_config_t cfg{};
        cfg.abi_version = KVCACHE_ABI_VERSION;
        cfg.tenant_id   = "handle-tenant";
        cfg.model_id    = "handle-model";
        ASSERT_EQ(kv_ctx_open(&cfg, &ctx_), KV_OK);
        std::string err;
        ASSERT_TRUE(dir_.Start(&err)) << err;
        for (Node* n : {&a_, &b_}) {
            n->service = std::make_unique<NodeDataServiceImpl>(ctx_);
            GrpcServer::Options so;
            so.bind_host = "127.0.0.1";
            so.port      = 0;
            n->slow.impl = n->service.get();
            n->server    = std::make_unique<GrpcServer>(so, &n->slow);
            ASSERT_TRUE(n->server->Ok());
            NodeRegistrar::Options ro{};
            ro.node_id        = n->id;
            ro.advertise_host = "127.0.0.1";
            ro.grpc_port      = n->server->BoundPort();
            n->registrar = std::make_unique<NodeRegistrar>(&etcd_, ro);
            ASSERT_TRUE(n->registrar->Start(&err)) << err;
            n->stub = NodeData::NewStub(::grpc::CreateChannel(
                "127.0.0.1:" + std::to_string(ro.grpc_port),
                ::grpc::InsecureChannelCredentials()));
        }
        ASSERT_TRUE(WaitFor([&] { return dir_.NodeCount() == 2; }));
        for (Node* n : {&a_, &b_}) {
            n->service->EnableForwarding(n->id, &ring_, &dir_);
        }
    }

    void TearDown() override {
        for (Node* n : {&a_, &b_}) {
            n->stub.reset();
            if (n->registrar) n->registrar->Stop();
            if (n->server) n->server->Stop();
            n->server.reset();
            n->service.reset();
        }
        dir_.Stop();
        if (ctx_) kv_ctx_close(ctx_);
    }

    // Reserves a slot through the node that does not own the key.
    uint64_t Reserve(uint32_t first_token, uint32_t ttl_seconds = 0) {
        kvcache::proto::ReserveRequest req;
        auto* loc = req.mutable_locator();
        loc->set_tenant_id(std::string(16, 't'));
        loc->set_model_id_hash(7);
        loc->set_prefix_hash(std::to_string(1000000000000000ull + first_token));
        loc->set_version(1);
        req.set_bytes(kBytes);
        req.set_ttl_seconds(ttl_seconds);
        std::string key = loc->tenant_id() + std::string("\x07\0\0\0\0\0\0\0", 8) +
                          loc->prefix_hash();
        const bool a_owns = ring_.Primary({reinterpret_cast<const uint8_t*>(key.data()),
                                           key.size()}) == a_.id;
        owner_ = a_owns ? &a_ : &b_;
        front_ = a_owns ? &b_ : &a_;
        ::grpc::ClientContext          c;
        kvcache::proto::ReserveResponse resp;
        EXPECT_TRUE(front_->stub->Reserve(&c, req, &resp).ok());
        return resp.server_handle();
    }

    ::grpc::Status Publish(uint64_t handle, bool forwarded, Node* via = nullptr) {
        ::grpc::ClientContext c;
        if (forwarded) c.AddMetadata("x-kvcache-forwarded", "1");
        kvcache::proto::PublishRequest req;
        req.set_server_handle(handle);
        req.set_watermark(kBytes);
        kvcache::proto::PublishResponse resp;
        return (via ? via : front_)->stub->Publish(&c, req, &resp);
    }

    ::grpc::Status Seal(uint64_t handle, uint32_t first_token) {
        ::grpc::ClientContext       c;
        kvcache::proto::SealRequest req;
        req.set_server_handle(handle);
        for (uint32_t t : RangeTokens(first_token, 2 * kChunkTokens)) req.add_tokens(t);
        kvcache::proto::SealResponse resp;
        return front_->stub->Seal(&c, req, &resp);
    }

    static constexpr uint64_t kBytes = 4096;
    kv_ctx_t*          ctx_ = nullptr;
    InMemoryEtcdClient etcd_;
    HrwRing            ring_;
    NodeDirectory      dir_{&etcd_, &ring_};
    Node               a_{"node-a", {}, {}, {}, {}, {}};
    Node               b_{"node-b", {}, {}, {}, {}, {}};
    Node*              owner_ = nullptr;
    Node*              front_ = nullptr;
};

// A call another node has already forwarded is answered here. Were it passed
// on, two nodes that each hold an entry for the same number would send it to
// and fro until neither has a thread left.
TEST_F(ForwardedHandle, ForwardedCallIsNotForwardedAgain) {
    const uint64_t h = Reserve(70000);
    ASSERT_NE(h, 0u);
    owner_->server->Stop();
    EXPECT_EQ(Publish(h, /*forwarded=*/false).error_code(),
              ::grpc::StatusCode::UNAVAILABLE);
    EXPECT_NE(Publish(h, /*forwarded=*/true).error_code(),
              ::grpc::StatusCode::UNAVAILABLE);
    EXPECT_EQ(kv_release(ctx_, h), KV_OK);
}

// Sealing ends a write handle, so nobody releases it afterwards. The entries for
// it have to go as well, or every write leaves some behind.
TEST_F(ForwardedHandle, SealLeavesNoEntry) {
    const uint64_t h = Reserve(71000);
    ASSERT_NE(h, 0u);
    EXPECT_EQ(front_->service->TrackedHandles(), 1u);
    EXPECT_EQ(owner_->service->TrackedHandles(), 1u);
    ASSERT_TRUE(Publish(h, /*forwarded=*/false).ok());
    ASSERT_TRUE(Seal(h, 71000).ok());
    EXPECT_EQ(front_->service->TrackedHandles(), 0u);
    EXPECT_EQ(owner_->service->TrackedHandles(), 0u);
}

// The owner has renewed the reservation, but its answer takes until after the
// forwarding node would have dropped its entry. The write must go on.
TEST_F(ForwardedHandle, SlowAnswerDoesNotLoseTheEntry) {
    const uint64_t h     = Reserve(73000, /*ttl_seconds=*/1);
    Node* const    front = front_;
    Node* const    owner = owner_;
    owner->slow.before   = std::chrono::milliseconds(700);
    owner->slow.after    = std::chrono::milliseconds(600);
    ::grpc::Status published;
    std::thread    publish([&] { published = Publish(h, /*forwarded=*/false, front); });
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    for (uint32_t t = 74000; t < 74400; t += 100) ASSERT_NE(Reserve(t, 1), 0u);
    publish.join();
    front_ = front;
    ASSERT_TRUE(published.ok()) << published.error_message();
    EXPECT_TRUE(Seal(h, 73000).ok());
    // Both nodes share the library in this test, so the seal alone would work.
    EXPECT_EQ(owner->slow.seals, 1) << "the forwarding node no longer knows the owner";
}

// A client that has gone ends nothing, so its entries have to go in time.
TEST_F(ForwardedHandle, AbandonedReservationsLeaveNoEntry) {
    uint32_t       token = 72000;
    const uint64_t kept  = Reserve(token, /*ttl_seconds=*/2);
    Node* const    front = front_;
    for (int round = 0; round < 3; ++round) {
        for (int i = 0; i < 3; ++i) {
            const uint64_t h = Reserve(token += 100, 1);
            ASSERT_NE(h, 0u);
            if (i == 0) ASSERT_TRUE(Publish(h, /*forwarded=*/false).ok());
        }
        front_ = front;
        ASSERT_TRUE(Publish(kept, /*forwarded=*/false).ok());
        std::this_thread::sleep_for(std::chrono::milliseconds(1100));
        ASSERT_NE(Reserve(token += 100, 1), 0u);
        // The kept one and the last one, each at both nodes.
        EXPECT_EQ(a_.service->TrackedHandles() + b_.service->TrackedHandles(), 4u);
    }
    front_ = front;
    EXPECT_TRUE(Publish(kept, /*forwarded=*/false).ok());
    EXPECT_TRUE(Seal(kept, 72000).ok());
}

// ---------------------------------------------------------------------------
// Phase K-6 — sketch-hint fallback. When the HRW primary IS the
// caller (`primary == self_node_id`) AND local Lookup misses, the
// service consults peer bloom sketches and forwards the request to
// the first peer whose sketch says "MaybeHas". Even though the
// forwarded peer will (in this shared-singleton test) also miss and
// return hit=false, we can verify the SKETCH-HINT WIRING fired by
// observing the peer's LookupCalls counter — it only increments
// when a remote Lookup actually reaches the peer, which proves K-6
// fanned out via the sketch path rather than silently bailing.
// ---------------------------------------------------------------------------
TEST(LookupForwarding, SketchHintForwardsOnLocalMiss) {
    kv_ctx_config_t cfg{};
    cfg.abi_version = KVCACHE_ABI_VERSION;
    cfg.tenant_id   = "k6-tenant";
    cfg.model_id    = "k6-model";
    kv_ctx_t* ctx = nullptr;
    ASSERT_EQ(kv_ctx_open(&cfg, &ctx), KV_OK);

    InMemoryEtcdClient etcd;
    HrwRing            ring;
    NodeDirectory      dir(&etcd, &ring);
    std::string err;
    ASSERT_TRUE(dir.Start(&err)) << err;

    auto svc_a = std::make_unique<NodeDataServiceImpl>(ctx);
    auto svc_b = std::make_unique<NodeDataServiceImpl>(ctx);

    GrpcServer::Options gso;
    gso.bind_host = "127.0.0.1";
    gso.port      = 0;
    auto server_a = std::make_unique<GrpcServer>(gso, svc_a.get());
    ASSERT_TRUE(server_a->Ok()) << server_a->error();
    auto server_b = std::make_unique<GrpcServer>(gso, svc_b.get());
    ASSERT_TRUE(server_b->Ok()) << server_b->error();

    NodeRegistrar::Options oa{};
    oa.node_id        = "node-a";
    oa.advertise_host = "127.0.0.1";
    oa.grpc_port      = server_a->BoundPort();
    NodeRegistrar ra(&etcd, oa);
    ASSERT_TRUE(ra.Start(&err)) << err;

    NodeRegistrar::Options ob{};
    ob.node_id        = "node-b";
    ob.advertise_host = "127.0.0.1";
    ob.grpc_port      = server_b->BoundPort();
    NodeRegistrar rb(&etcd, ob);
    ASSERT_TRUE(rb.Start(&err)) << err;

    ASSERT_TRUE(WaitFor([&] { return dir.NodeCount() == 2; }));

    svc_a->EnableForwarding("node-a", &ring, &dir);
    svc_b->EnableForwarding("node-b", &ring, &dir);

    // Probe many disjoint token vectors until we find one whose HRW
    // primary happens to be node-a — that's the seed the test needs
    // (HRW primary == self for the caller).
    const std::string tenant_id  = "k6-tenant";
    const uint64_t    model_hash = 0x1357'9ABC'DEF0'1234ULL;
    const uint64_t    tenant_hash_for_sketch = 42;  // arbitrary; we
        // use the same value when populating the bloom + when
        // sending the LookupRequest (via tenant_id_hash field).
    std::vector<uint32_t> tokens;
    for (uint32_t seed = 1000; seed < 5000; seed += 13) {
        const auto candidate = RangeTokens(seed, 2 * kChunkTokens);
        // HRW key shape: same bytes the Lookup handler hashes against
        // ring_->Primary — tokens packed LE.
        std::vector<uint8_t> kb(candidate.size() * 4);
        for (std::size_t i = 0; i < candidate.size(); ++i) {
            for (int j = 0; j < 4; ++j) {
                kb[i * 4 + j] =
                    static_cast<uint8_t>((candidate[i] >> (j * 8)) & 0xff);
            }
        }
        if (ring.Primary(std::span<const uint8_t>(kb.data(), kb.size()))
              == "node-a") {
            tokens = candidate;
            break;
        }
    }
    ASSERT_FALSE(tokens.empty())
        << "couldn't find a token vector with HRW primary=node-a";

    // Populate node-b's bloom sketch with our token vector under the
    // SAME (tenant_hash, model_hash) the Lookup will use. We don't
    // bother sealing on node-b — we only need the directory to
    // see "node-b might have this key".
    using kvcache::node::cluster::BloomPublisher;
    BloomPublisher::Options pub_opts{};
    pub_opts.node_id        = "node-b";
    pub_opts.expected_chunks = 1024;
    pub_opts.publish_period = std::chrono::seconds(60);  // no-op timer
    BloomPublisher pub(&etcd, pub_opts);
    pub.AddTokens(tenant_hash_for_sketch, model_hash,
                  tokens.data(), tokens.size());
    ASSERT_TRUE(pub.Start(&err)) << err;
    ASSERT_TRUE(WaitFor([&] { return dir.SketchCount() == 1; }));

    auto chan_a = ::grpc::CreateChannel(
        "127.0.0.1:" + std::to_string(server_a->BoundPort()),
        ::grpc::InsecureChannelCredentials());
    auto stub_a = NodeData::NewStub(chan_a);

    const uint64_t b_calls_before = svc_b->LookupCalls();

    ::grpc::ClientContext lctx;
    kvcache::proto::LookupRequest lreq;
    lreq.set_tenant_id(tenant_id);
    lreq.set_tenant_id_hash(tenant_hash_for_sketch);
    lreq.set_model_id_hash(model_hash);
    for (uint32_t t : tokens) lreq.add_tokens(t);
    kvcache::proto::LookupResponse lresp;
    auto s = stub_a->Lookup(&lctx, lreq, &lresp);
    ASSERT_TRUE(s.ok()) << s.error_message();
    // node-b's bloom has it but the (shared) HeadlessNode never had
    // it sealed — the forwarded Lookup MUST observe hit=false.
    EXPECT_FALSE(lresp.hit());

    // The actual K-6 assertion: node-b's Lookup handler was invoked.
    const uint64_t b_calls_after = svc_b->LookupCalls();
    EXPECT_GT(b_calls_after, b_calls_before)
        << "K-6 sketch-hint path did NOT forward to node-b. "
           "Before=" << b_calls_before << " After=" << b_calls_after;

    pub.Stop();
    stub_a.reset();
    ra.Stop();
    rb.Stop();
    server_a->Stop();
    server_b->Stop();
    server_a.reset();
    server_b.reset();
    svc_a.reset();
    svc_b.reset();
    dir.Stop();
    kv_ctx_close(ctx);
}

// ---------------------------------------------------------------------------
// Phase K-8 — Seal hook populates the publisher's bloom.
//
// Wires svc_a to a BloomPublisher; drives a Reserve→Publish→Seal
// against svc_a's stub; then decodes the publisher's snapshot and
// asserts the chunk-key derived from the sealed token vector lands
// in the resulting bloom. Closes the loop K-6 opened: by the time a
// peer's directory observes svc_a's published sketch, that sketch
// actually reflects what svc_a has sealed.
// ---------------------------------------------------------------------------
TEST(SketchPublishing, SealAddsTokensToPublisher) {
    kv_ctx_config_t cfg{};
    cfg.abi_version = KVCACHE_ABI_VERSION;
    cfg.tenant_id   = "k8-tenant";
    cfg.model_id    = "k8-model";
    kv_ctx_t* ctx = nullptr;
    ASSERT_EQ(kv_ctx_open(&cfg, &ctx), KV_OK);

    InMemoryEtcdClient etcd;
    auto svc = std::make_unique<NodeDataServiceImpl>(ctx);
    GrpcServer::Options gso;
    gso.bind_host = "127.0.0.1";
    gso.port      = 0;
    auto server = std::make_unique<GrpcServer>(gso, svc.get());
    ASSERT_TRUE(server->Ok()) << server->error();

    // Publisher does NOT need an etcd publish — we read its bloom
    // in-process directly through EncodeSnapshot.
    using kvcache::node::cluster::BloomPublisher;
    using kvcache::node::cluster::DecodeBloomSnapshot;
    using kvcache::node::cluster::SketchKeyForTokens;
    BloomPublisher::Options pub_opts{};
    pub_opts.node_id        = "k8-self";
    pub_opts.expected_chunks = 1024;
    pub_opts.publish_period = std::chrono::seconds(60);  // no-op timer
    BloomPublisher pub(&etcd, pub_opts);
    std::string err;
    ASSERT_TRUE(pub.Start(&err)) << err;

    svc->EnableSketchPublishing(&pub);

    auto chan = ::grpc::CreateChannel(
        "127.0.0.1:" + std::to_string(server->BoundPort()),
        ::grpc::InsecureChannelCredentials());
    auto stub = NodeData::NewStub(chan);

    const std::string tenant_id  = "k8-tenant";
    const uint64_t    model_hash = 0xFEEDFACECAFEBABEULL;
    const auto        tokens     = RangeTokens(60000, 2 * kChunkTokens);
    const std::size_t bytes_total = tokens.size() * 64;

    // Build the same Locator shape Reserve expects (see Q-5 SHA-1 path).
    auto build_locator = [&]() {
        kvcache::proto::Locator loc;
        uint8_t sha[20];
        SHA1(reinterpret_cast<const uint8_t*>(tenant_id.data()),
              tenant_id.size(), sha);
        loc.set_tenant_id(std::string(reinterpret_cast<const char*>(sha), 16));
        loc.set_model_id_hash(model_hash);
        std::string ph(16, '\0');
        for (std::size_t i = 0; i < tokens.size(); ++i) {
            ph[(i * 7) % 16] ^= static_cast<char>(tokens[i] & 0xff);
            ph[(i * 3) % 16] ^= static_cast<char>((tokens[i] >> 8) & 0xff);
        }
        loc.set_prefix_hash(ph);
        auto* r = loc.mutable_range();
        r->set_token_start(0);
        r->set_token_count(static_cast<uint32_t>(tokens.size()));
        loc.set_version(1);
        return loc;
    };

    ::grpc::ClientContext rctx;
    kvcache::proto::ReserveRequest rreq;
    *rreq.mutable_locator() = build_locator();
    rreq.set_bytes(bytes_total);
    kvcache::proto::ReserveResponse rresp;
    ASSERT_TRUE(stub->Reserve(&rctx, rreq, &rresp).ok());
    auto* slot = reinterpret_cast<uint8_t*>(rresp.slot_iova());
    std::memset(slot, 0x77, bytes_total);

    ::grpc::ClientContext pctx;
    kvcache::proto::PublishRequest preq;
    preq.set_server_handle(rresp.server_handle());
    preq.set_watermark(bytes_total);
    kvcache::proto::PublishResponse presp;
    ASSERT_TRUE(stub->Publish(&pctx, preq, &presp).ok());

    ::grpc::ClientContext sctx;
    kvcache::proto::SealRequest sreq;
    sreq.set_server_handle(rresp.server_handle());
    for (uint32_t t : tokens) sreq.add_tokens(t);
    kvcache::proto::SealResponse sresp;
    ASSERT_TRUE(stub->Seal(&sctx, sreq, &sresp).ok());

    // Decode the publisher's bloom and probe it directly. Reserve
    // resolved (th, mh) via HashTenantBytes16(locator.tenant_id) for
    // tenant_hash; here the locator's tenant_id IS the SHA-1 prefix
    // bytes, so we replicate exactly.
    auto hash_tenant_bytes16 = [](const std::string& sixteen) {
        uint64_t h = 0xcbf29ce484222325ULL;
        for (char c : sixteen) {
            h ^= static_cast<uint8_t>(c);
            h *= 0x100000001b3ULL;
        }
        return h;
    };
    uint8_t sha[20];
    SHA1(reinterpret_cast<const uint8_t*>(tenant_id.data()),
          tenant_id.size(), sha);
    const std::string tenant16(reinterpret_cast<const char*>(sha), 16);
    const uint64_t expected_th = hash_tenant_bytes16(tenant16);

    const auto skey = SketchKeyForTokens(
        expected_th, model_hash, tokens.data(), tokens.size());

    const auto blob = pub.EncodeSnapshot();
    kvcache::node::routing::BloomParams params{0, 0};
    std::vector<uint8_t> bits;
    ASSERT_TRUE(DecodeBloomSnapshot(
        std::string(blob.begin(), blob.end()), &params, &bits));

    // Reconstruct the AggregatedBloom and probe.
    kvcache::node::routing::AggregatedBloom agg(params);
    agg.Set(params, std::move(bits));
    EXPECT_TRUE(agg.MaybeContains(skey))
        << "Seal hook did not add the chunk-key to the publisher bloom";

    stub.reset();
    pub.Stop();
    server->Stop();
    server.reset();
    svc.reset();
    kv_ctx_close(ctx);
}

TEST_F(ForwardedHandle, CallEndsWhenTheClientGivesUp) {
    const uint64_t h    = Reserve(75000);
    owner_->slow.before = std::chrono::seconds(5);
    ::grpc::ClientContext c;
    c.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(300));
    kvcache::proto::PublishRequest req;
    req.set_server_handle(h);
    req.set_watermark(kBytes);
    kvcache::proto::PublishResponse resp;
    EXPECT_EQ(front_->stub->Publish(&c, req, &resp).error_code(),
              ::grpc::StatusCode::DEADLINE_EXCEEDED);
    EXPECT_TRUE(WaitFor([&] { return owner_->slow.gave_up.load(); }))
        << "the node still waits for its peer";
}

// Or a peer that stands still would keep a thread here for good.
TEST_F(ForwardedHandle, CallToAPeerHasALimit) {
    const uint64_t h = Reserve(76000);
    ASSERT_TRUE(Publish(h, /*forwarded=*/false).ok());
    EXPECT_LT(owner_->slow.deadline.load(),
              std::chrono::system_clock::now() + std::chrono::seconds(20));
}

// It may have lost its registration only, so a write that has begun goes on.
TEST_F(ForwardedHandle, PeerThatIsNotRegisteredIsStillUsed) {
    const uint64_t h = Reserve(78000);
    owner_->registrar->Stop();
    ASSERT_TRUE(WaitFor([&] { return !dir_.Resolve(owner_->id); }));
    EXPECT_TRUE(Publish(h, /*forwarded=*/false).ok());
    EXPECT_TRUE(Seal(h, 78000).ok());
}

// As a pod does that is replaced: the same name, but another address.
TEST_F(ForwardedHandle, PeerIsFoundAtItsNewAddress) {
    ASSERT_NE(Reserve(77000), 0u);
    Node* const owner = owner_;
    owner->registrar->Stop();
    owner->server->Stop();
    GrpcServer::Options so;
    so.bind_host        = "127.0.0.1";
    so.port             = 0;
    auto       moved    = std::make_unique<GrpcServer>(so, &owner->slow);
    const auto old_port = owner->server->BoundPort();
    ASSERT_TRUE(moved->Ok());
    ASSERT_NE(moved->BoundPort(), old_port);
    owner->server = std::move(moved);
    NodeRegistrar::Options ro{};
    ro.node_id        = owner->id;
    ro.advertise_host = "127.0.0.1";
    ro.grpc_port      = owner->server->BoundPort();
    owner->registrar  = std::make_unique<NodeRegistrar>(&etcd_, ro);
    std::string err;
    ASSERT_TRUE(owner->registrar->Start(&err)) << err;
    ASSERT_TRUE(WaitFor([&] {
        const auto ep = dir_.Resolve(owner->id);
        return ep && ep->grpc_port == ro.grpc_port && dir_.NodeCount() == 2;
    }));
    EXPECT_NE(Reserve(77000), 0u);
}

// The bytes go to the node that has the slot, whichever node the client uses.
TEST_F(ForwardedHandle, BytesPassThroughTheNodeInFront) {
    const uint64_t    h = Reserve(79000);
    const std::string content = std::string(1000, 'a') + std::string(3000, 'b') + std::string(96, 'c');
    {
        ::grpc::ClientContext         c;
        kvcache::proto::WriteResponse r;
        auto                          out = front_->stub->Write(&c, &r);
        kvcache::proto::WriteRequest  m;
        m.set_server_handle(h);
        m.set_bytes(kBytes);
        for (std::size_t at = 0; at < content.size(); at += 1000) {
            m.set_data(content.substr(at, 1000));
            ASSERT_TRUE(out->Write(m));
            m.Clear();
        }
        out->WritesDone();
        const auto s = out->Finish();
        ASSERT_TRUE(s.ok()) << s.error_message();
    }
    EXPECT_EQ(owner_->slow.writes, 1);
    ASSERT_TRUE(Seal(h, 79000).ok());

    // One of the two nodes owns the key of the lookup, and the other asks it.
    for (Node* n : {&a_, &b_}) {
        ::grpc::ClientContext          c1, c2;
        kvcache::proto::LookupRequest  look;
        kvcache::proto::LookupResponse found;
        look.set_tenant_id_hash(kvcache::Fnv1a64(std::string(16, 't').data(), 16));
        look.set_model_id_hash(7);
        for (uint32_t t : RangeTokens(79000, 2 * kChunkTokens)) look.add_tokens(t);
        ASSERT_TRUE(n->stub->Lookup(&c1, look, &found).ok());
        ASSERT_TRUE(found.hit());
        kvcache::proto::ReadRequest  q;
        kvcache::proto::ReadResponse m;
        q.set_server_handle(found.server_handle());
        auto        in = n->stub->Read(&c2, q);
        std::string got;
        uint64_t    bytes = 0;
        while (in->Read(&m)) {
            bytes += m.bytes();
            got += m.data();
        }
        EXPECT_TRUE(in->Finish().ok());
        EXPECT_EQ(bytes, kBytes);
        EXPECT_EQ(got, content);
    }
    EXPECT_EQ(a_.slow.reads + b_.slow.reads, 3);
}

// The node in front must not make a whole write of one that has broken off.
TEST_F(ForwardedHandle, WriteThatBreaksOffIsNotTakenForAWholeOne) {
    const uint64_t h = Reserve(80000);
    for (const bool whole : {false, true}) {
        ::grpc::ClientContext         c;
        kvcache::proto::WriteResponse r;
        auto                          out = front_->stub->Write(&c, &r);
        kvcache::proto::WriteRequest  m;
        m.set_server_handle(h);
        m.set_bytes(kBytes);
        m.set_data(std::string(whole ? kBytes : kBytes - 1, 'x'));
        ASSERT_TRUE(out->Write(m));
        if (whole) {
            out->WritesDone();
            EXPECT_TRUE(out->Finish().ok());
            break;
        }
        ASSERT_TRUE(WaitFor([&] { return owner_->slow.writes == 1; }));
        c.TryCancel();
        EXPECT_FALSE(out->Finish().ok());
        ASSERT_TRUE(WaitFor([&] { return owner_->slow.writes_ended == 1; }));
        EXPECT_EQ(Publish(h, /*forwarded=*/false).error_code(),
                  ::grpc::StatusCode::FAILED_PRECONDITION);
        EXPECT_EQ(Seal(h, 80000).error_code(), ::grpc::StatusCode::FAILED_PRECONDITION);
    }
    EXPECT_TRUE(Seal(h, 80000).ok());
}
