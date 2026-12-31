// Phase M-1 — gRPC handlers for the kvstore-node data plane.
// Phase M-3 — promoted to a per-(tenant_hash, model_hash) kv_ctx_t cache
//             so each agent connection lands on a ctx with the right
//             scheduler bucket + ART partition identity.
//
// Implements the proto-defined NodeData service (LLD §3 / §4) by
// forwarding each RPC to the public C ABI. The cache is keyed by
// (tenant_id_hash, model_id_hash): handlers compute the key from the
// request's identity fields and lazily open a ctx via
// kv_ctx_open_from_hashes the first time a (tenant, model) pair is
// seen. A reverse handle→ctx map lets handle-based RPCs
// (Publish / Fetch / Seal / Release) find the ctx that created the
// handle, since those request types don't carry tenant/model on the
// wire.
//
// What's wired up:
//
//   Lookup    → kv_lookup       (request carries tenant_id + model_id_hash)
//   Reserve   → kv_reserve      (request carries Locator with both hashes;
//                                response now also carries the NIXL
//                                RemoteMrDescriptor for the slot)
//   Write     → kv_write per message, then kv_publish
//   Read      → kv_read         (in pieces of 1 MiB)
//   Publish   → kv_publish      (ctx looked up via server_handle)
//   Fetch     → kv_fetch+kv_wait (ctx via handle; dst_remote_mr_descriptor
//                                  imported through the NIXL backend
//                                  when present)
//   Seal      → kv_seal
//   Release   → kv_release
//   Subscribe → EventStream stream  (uses the bootstrap default ctx since
//                                     SubscribeRequest carries only
//                                     tenant_id — no model)
//
// The service holds a bootstrap "default" ctx supplied at construction
// time. Test fixtures that want to exercise the cache directly call
// CachedCtxCount() to assert lazy-open behaviour.
#pragma once

#include <cstdint>
#include <array>
#include <atomic>
#include <functional>
#include <memory>
#include <chrono>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include <grpcpp/security/credentials.h>

#include "kvcache/kv_abi.h"
#include "node.grpc.pb.h"
#include "security/identity_gate.h"

namespace kvcache::node::cluster { class NodeDirectory; }
namespace kvcache::node::cluster { class BloomPublisher; }
namespace kvcache::node::cluster { class DrainGate; }
namespace kvcache::node::security { class IdentityCheck; class MtlsRegistry; }
namespace kvcache::node::routing { class HrwRing; }

namespace kvcache::node::grpc_server {

class NodeDataServiceImpl final : public kvcache::proto::NodeData::Service {
   public:
    // Bootstrap ctx — used by Subscribe (which only carries tenant_id on
    // the wire) and as the fallback when a handle doesn't appear in the
    // reverse map (typically tests that mint synthetic handles). The
    // service does not own this pointer.
    explicit NodeDataServiceImpl(kv_ctx_t* default_ctx)
        : default_ctx_(default_ctx) {}

    ~NodeDataServiceImpl() override;

    // Phase Q-1 — enable cross-node Lookup fan-out. The service holds
    // non-owning pointers to the HrwRing (decides primary for a key)
    // and NodeDirectory (resolves node_id -> dial target). The
    // self_node_id MUST match the registrar's node_id so handlers can
    // short-circuit the "I am the owner" case. When unset, fan-out is
    // disabled and every Lookup is served locally (single-node mode).
    void EnableForwarding(std::string             self_node_id,
                          routing::HrwRing*       ring,
                          cluster::NodeDirectory* directory);

    // Phase K-8 — install a BloomPublisher to receive AddTokens on
    // every successful Seal. Optional; when null the service skips
    // the publisher call and the node's sketch stays empty. The
    // pointer is non-owning and must outlive the service.
    void EnableSketchPublishing(cluster::BloomPublisher* publisher);

    // Phase N-2 — install mTLS material the service should use when
    // it dials peers for cross-node forwarding. When unset (default)
    // GetPeerStub falls back to InsecureChannelCredentials. See
    // PeerCredentials. SetSslTargetNameOverride is what the cert's SAN /
    // CN must match — operators emit one cluster-wide leaf so all
    // peers present the same identity.
    void EnableMtlsClient(std::shared_ptr<::grpc::ChannelCredentials> creds,
                           std::string ssl_target_name_override);

    // Phase N-3 — when enabled, the Lookup / Reserve / Seal handlers
    // require the inbound peer's client-cert CN to match the
    // request's tenant string (or, for Locator-bearing requests, the
    // tenant derived from the Locator's tenant_id bytes). Mismatch
    // surfaces as UNAUTHENTICATED. Forwarded requests
    // (x-kvcache-forwarded header set) are exempt because the
    // ORIGINAL hop has already enforced the binding and node→node
    // traffic uses the cluster's shared peer cert (Phase N-2), not
    // a per-tenant leaf. Opt-in so existing TLS tests (whose certs
    // use a generic CN) keep passing. Defaults to OFF.
    void EnableTenantCertBinding(bool enable);

    // Phase B8.2 — point the tenant-cert binding at an MtlsRegistry for
    // SPIFFE-first / table-driven tenant resolution. When set, the
    // binding resolves the peer cert's authoritative tenant via
    // MtlsRegistry::ResolveTenant (table → SPIFFE-path → CN); when
    // nullptr (default) it still resolves via SPIFFE-path → CN, so a
    // SPIFFE-SAN cert works even without a published table and a plain
    // CN cert keeps the historical behaviour. The registry must outlive
    // the service.
    void SetMtlsRegistry(const security::MtlsRegistry* reg) { mtls_registry_ = reg; }

    // Records for each Lookup and Reserve what the list of identities would do
    // with it. Only with mTLS. Set it before the server takes calls.
    void SetIdentityCheck(security::IdentityCheck* check) { identity_check_ = check; }

    // From now on a client gets in only if the list names it, and gets the data that
    // the list gives it. Its handles belong to that data. A call counts as forwarded
    // only if it comes with the certificate of a node, spiffe://<trust_domain>/node/<id>,
    // and that node has let the client in by a list that this one Takes; with an empty
    // domain none does. Without mTLS nobody gets in. In place of
    // EnableTenantCertBinding, not with it. Set it before the server takes calls.
    void SetIdentityGate(const security::IdentityGate* gate, std::string trust_domain) {
        gate_         = gate;
        trust_domain_ = std::move(trust_domain);
    }

    // Phase A2.3 — point Reserve at a DrainGate. When the gate reports
    // draining, Reserve rejects NEW writes with FAILED_PRECONDITION so
    // a draining node bleeds out (reads + in-flight Seals still flow).
    // The gate must outlive the service; nullptr (default) disables the
    // check. The DrainWatcher (Phase A2.2) drives the gate from etcd.
    void SetDrainGate(const cluster::DrainGate* gate) { drain_gate_ = gate; }

    // Phase A11 — injectable internal-peer verifier for the ReplicaFetch gate.
    // In production the default (nullptr) uses ClientCertInfo + VerifyInternalPeer
    // over the handshake auth context. Tests inject an always-allow or always-deny
    // predicate so the gate can be exercised without a real mTLS handshake.
    // The callable must be thread-safe; it is stored as std::function.
    //
    // CONTRACT: MUST be called before GrpcServer::Start() / before the server
    // accepts RPCs. The member is read without a lock on handler threads;
    // startup-only mutation is race-free because no handlers run until Start().
    using PeerVerifier = std::function<bool(::grpc::ServerContext*)>;
    void SetInternalPeerVerifier(PeerVerifier fn) {
        internal_peer_verifier_ = std::move(fn);
    }

    // Phase A11 — injectable ReplicaFetch backend. The service library is
    // built without a direct dependency on HeadlessNode C++ symbols (which
    // have hidden visibility in libkvcache.dylib). Callers install a backend
    // that delegates to HeadlessNode::Active()->ReplicaFetch. Tests may use a
    // synthetic backend. When null the handler returns INTERNAL.
    //
    // ChunkHash mirrors HeadlessNode::prefix::ChunkHash = std::array<uint8_t,8>.
    // ReplicaChunk mirrors HeadlessNode::ReplicaChunk without pulling in the header.
    //
    // CONTRACT: MUST be called before GrpcServer::Start() / before the server
    // accepts RPCs. The member is read without a lock on handler threads;
    // startup-only mutation is race-free because no handlers run until Start().
    using ChunkHash = std::array<uint8_t, 8>;
    struct ReplicaChunk {
        std::vector<ChunkHash>  chunk_path;
        std::vector<uint8_t>    bytes;
    };
    using ReplicaFetchFn = std::function<int(const kv_locator_t&, ReplicaChunk*)>;
    void SetReplicaFetchBackend(ReplicaFetchFn fn) {
        replica_fetch_fn_ = std::move(fn);
    }

    ::grpc::Status ReplicaFetch(::grpc::ServerContext*                      context,
                                  const kvcache::proto::ReplicaFetchRequest* request,
                                  kvcache::proto::ReplicaFetchResponse*      response) override;

    ::grpc::Status Lookup(::grpc::ServerContext*               context,
                            const kvcache::proto::LookupRequest* request,
                            kvcache::proto::LookupResponse*      response) override;

    ::grpc::Status Reserve(::grpc::ServerContext*                context,
                             const kvcache::proto::ReserveRequest* request,
                             kvcache::proto::ReserveResponse*      response) override;

    ::grpc::Status Write(::grpc::ServerContext*                                context,
                         ::grpc::ServerReader<kvcache::proto::WriteRequest>* in,
                         kvcache::proto::WriteResponse*                        response) override;

    ::grpc::Status Read(::grpc::ServerContext*                                context,
                        const kvcache::proto::ReadRequest*                    request,
                        ::grpc::ServerWriter<kvcache::proto::ReadResponse>* out) override;

    ::grpc::Status Publish(::grpc::ServerContext*                context,
                             const kvcache::proto::PublishRequest* request,
                             kvcache::proto::PublishResponse*      response) override;

    ::grpc::Status Fetch(::grpc::ServerContext*               context,
                            const kvcache::proto::FetchRequest* request,
                            kvcache::proto::FetchResponse*      response) override;

    ::grpc::Status Seal(::grpc::ServerContext*               context,
                          const kvcache::proto::SealRequest* request,
                          kvcache::proto::SealResponse*      response) override;

    ::grpc::Status Release(::grpc::ServerContext*                context,
                             const kvcache::proto::ReleaseRequest* request,
                             kvcache::proto::ReleaseResponse*      response) override;

    ::grpc::Status Subscribe(::grpc::ServerContext*                  context,
                               const kvcache::proto::SubscribeRequest* request,
                               ::grpc::ServerWriter<kvcache::proto::Event>* writer)
        override;

    // Number of distinct (tenant_hash, model_hash) ctxs the service has
    // lazily opened. Exposed for tests; cheap O(1) lookup under a lock.
    std::size_t CachedCtxCount() const;

    // Handles this service keeps an entry for, its own and those of peers.
    std::size_t TrackedHandles() const;

    // Phase K-6 — RPC arrival counters for tests. Each handler bumps
    // these BEFORE any forwarding decision, so the count reflects
    // "this service was actually called", whether or not it served
    // the request locally.
    uint64_t LookupCalls() const noexcept {
        return lookup_calls_.load(std::memory_order_relaxed);
    }

   private:
    // 128-bit cache key reduced to a single u64 by mixing the two hashes
    // — collisions are astronomically unlikely (two FNV-1a 64s xored).
    static uint64_t MakeKey(uint64_t tenant_hash, uint64_t model_hash) {
        // Knuth's multiplicative spreader on the model half so coincidental
        // tenant prefixes don't collide; xor the tenant hash on top.
        return tenant_hash ^ (model_hash * 0x9E3779B97F4A7C15ULL);
    }

    // Returns an open ctx for (tenant_hash, model_hash); opens lazily on
    // first miss. Returns nullptr on open failure.
    kv_ctx_t* GetOrOpenCtx(uint64_t tenant_hash, uint64_t model_hash);

    // Record that `server_handle` was minted on `ctx` so subsequent
    // handle-based RPCs can find it.
    void RememberHandle(uint64_t server_handle, kv_ctx_t* ctx);

    // Phase N-5 — record / verify handle ownership by cert CN. No-op
    // when binding is disabled. CheckHandleOwnership returns true if
    // the handle is unowned-under-binding-off OR the recorded CN
    // matches `cn`; false on mismatch.
    void RecordHandleCN(uint64_t server_handle, const std::string& cn);
    bool CheckHandleOwnership(uint64_t server_handle, const std::string& cn);
    // Drop a remembered (handle → ctx) mapping. Called from Release.
    void ForgetHandle(uint64_t server_handle);

    // How long a reservation lasts without a Publish. The owner of the slot
    // decides when it ends. The leases here only say when the records of a
    // handle can go, as nobody ends the handles of a client that has gone. They
    // never end before its own: they start again when a call has returned, and
    // do not end while one is under way.
    static constexpr std::chrono::seconds kDefaultTtl{300};
    static constexpr std::chrono::seconds kMaxTtl{3600};
    // The bytes of a slot, as far as they come over gRPC (Write).
    enum class Bytes {
        kElsewhere,  // no Write yet: the client has another way to the slot
        kInUse,      // a Write or a Seal is under way
        kPartial,    // the last Write broke off
        kWhole,
    };
    struct Lease {
        std::chrono::seconds                  ttl;
        std::chrono::steady_clock::time_point end;
        int                                   calls = 0;  // under way
        Bytes                                 bytes = Bytes::kElsewhere;
        uint64_t                              total = 0;  // that Write has announced
    };
    // Keeps the others away from the bytes of a slot of this node.
    class BytesInUse {
       public:
        explicit BytesInUse(NodeDataServiceImpl* service) : s_(service) {}
        ~BytesInUse();
        BytesInUse(const BytesInUse&)            = delete;
        BytesInUse& operator=(const BytesInUse&) = delete;

        ::grpc::Status ForWrite(uint64_t server_handle, uint64_t total);
        void           AllWritten() { after_ = Bytes::kWhole; }
        ::grpc::Status ForSeal(uint64_t server_handle);

       private:
        NodeDataServiceImpl* s_;
        uint64_t             h_     = 0;  // 0: nothing to do at the end
        Bytes                after_ = Bytes::kPartial;
    };
    class LeaseInUse {
       public:
        LeaseInUse(NodeDataServiceImpl* service, uint64_t server_handle);
        ~LeaseInUse();
        LeaseInUse(const LeaseInUse&)            = delete;
        LeaseInUse& operator=(const LeaseInUse&) = delete;

       private:
        NodeDataServiceImpl* s_;
        uint64_t             h_;
    };
    std::mutex                          lease_mu_;
    std::unordered_map<uint64_t, Lease> leases_;  // writes, own and forwarded

    void RememberLease(uint64_t server_handle, std::chrono::seconds ttl);
    // Not OK while bytes are missing or being written. Needs lease_mu_.
    static ::grpc::Status AllThere(const Lease& lease);
    // Whether a call that came directly may use the handle.
    bool MayUse(::grpc::ServerContext* context, uint64_t server_handle);

    // Whether another node has passed this call on. It has let the client in then.
    bool FromPeer(::grpc::ServerContext* context) const;
    bool IsNode(::grpc::ServerContext* context) const;
    struct Admitted {
        std::string data;      // the name of the data of the client
        uint64_t    list = 0;  // the version of the list that says so
    };
    // Needs gate_.
    ::grpc::Status Admit(::grpc::ServerContext* context, const std::string& named,
                         security::TenantForm form, Admitted* got) const;
    // Sets `list` like Admit, if that has let the client in.
    ::grpc::Status AdmitHandle(::grpc::ServerContext* context, uint64_t server_handle,
                               std::optional<uint64_t>* list, bool to_release = false) const;
    // Who a handle belongs to. `data` is as in a Locator.
    void RememberOwner(::grpc::ServerContext* context, uint64_t server_handle, std::string data);
    void ForgetExpiredWrites();
    // Resolve a handle back to its ctx; falls back to default_ctx_ on miss.
    kv_ctx_t* CtxForHandle(uint64_t server_handle);

    kv_ctx_t* default_ctx_;  // not owned

    mutable std::mutex                       mu_;
    std::unordered_map<uint64_t, kv_ctx_t*>  cache_;        // owned ctxs
    std::unordered_map<uint64_t, kv_ctx_t*>  handle_to_ctx_;
    // Phase K-8 — handle→(tenant_hash, model_hash) shadow so Seal
    // can publish to the bloom sketch under the same hashes Reserve
    // resolved (the kv_ctx_t* doesn't expose them externally).
    struct HandleHashes { uint64_t tenant_hash; uint64_t model_hash; };
    std::unordered_map<uint64_t, HandleHashes> handle_to_hashes_;

    // Phase N-5 — handle→owner-CN binding. When tenant cert binding
    // is on, Reserve / Lookup record the minting peer's cert CN here;
    // Publish / Fetch / Seal / Release reject a handle whose recorded
    // CN doesn't match the calling peer's CN (guards against a tenant
    // guessing or replaying another tenant's server_handle). Guarded
    // by mu_ alongside the other handle maps.
    std::unordered_map<uint64_t, std::string>  handle_to_cn_;
    // The same with gate_, also for handles of other nodes. Guarded by mu_.
    struct HandleOwner {
        std::string data;  // as in a Locator
        std::string cert;  // of who asked for it: a client, or a node for one
    };
    std::unordered_map<uint64_t, HandleOwner>  handle_owner_;

    // Forwarding state — populated by EnableForwarding. All three are
    // either all set (fan-out enabled) or all empty/null (local-only).
    std::string                              self_node_id_;
    routing::HrwRing*                        ring_      = nullptr;
    cluster::NodeDirectory*                  directory_ = nullptr;
    // Phase K-8 — set by EnableSketchPublishing.
    cluster::BloomPublisher*                 publisher_ = nullptr;

    // Phase N-2 — mTLS credentials for outbound peer dials. Null when
    // EnableMtlsClient was never called; in that case GetPeerStub
    // falls back to InsecureChannelCredentials.
    std::shared_ptr<::grpc::ChannelCredentials> peer_creds_;
    std::string                              peer_tls_ssl_target_override_;

    // Phase N-3 — atomic so handler reads don't need to acquire mu_.
    std::atomic<bool>                        tenant_cert_binding_enabled_{false};

    // Phase A2.3 — optional drain gate (owned elsewhere; see SetDrainGate).
    const cluster::DrainGate*                drain_gate_ = nullptr;

    // Phase B8.2 — optional mTLS registry for table-driven tenant
    // resolution (owned elsewhere; see SetMtlsRegistry).
    const security::MtlsRegistry*            mtls_registry_ = nullptr;
    security::IdentityCheck*                 identity_check_ = nullptr;
    const security::IdentityGate*            gate_ = nullptr;
    std::string                              trust_domain_;  // of the nodes, with gate_

    // Phase A11 — internal-peer verifier for ReplicaFetch. When null (default)
    // the handler uses ClientCertInfo + MtlsRegistry::VerifyInternalPeer.
    PeerVerifier                              internal_peer_verifier_;

    // Phase A11 — ReplicaFetch backend (see SetReplicaFetchBackend). When null
    // the handler returns INTERNAL; callers install a real backend on startup.
    ReplicaFetchFn                            replica_fetch_fn_;

    // Per-peer NodeData stub cache. The Channel keeps itself reusable
    // across RPCs; the stub is light-weight on top.
    struct PeerStub;
    mutable std::mutex                                            stub_mu_;
    std::unordered_map<std::string, std::shared_ptr<PeerStub>>    stubs_;

    // Phase Q-2 — sticky-writes. When Reserve/Lookup forwards to an
    // owner and the owner returns a handle, we record (handle →
    // owner_node_id) so subsequent Publish/Fetch/Seal/Release on the
    // same handle land on the same owner. Client assumption: a logical
    // session sticks to a single forwarder between Reserve and
    // Release; if a client switches nodes mid-session the second node
    // will try to serve handle-based RPCs locally and fail.
    mutable std::mutex                                  fwd_handle_mu_;
    std::unordered_map<uint64_t, std::string>           forwarded_handles_;

    // Phase K-6 — per-RPC arrival counter for tests.
    std::atomic<uint64_t>                               lookup_calls_{0};

    void RememberForwardedHandle(uint64_t handle, std::string owner);
    void ForgetForwardedHandle(uint64_t handle);
    // Empty: serve the call here.
    std::string ForwardOwnerForHandle(::grpc::ServerContext* context,
                                      uint64_t handle) const;

    // Resolve a key (tenant_id + model_id_hash + tokens) -> primary
    // node id under the current HRW snapshot. Empty if ring/directory
    // are absent.
    std::string PrimaryFor(const std::string& tenant_id,
                            uint64_t           model_id_hash,
                            const std::string& tokens_bytes) const;

    // Get-or-create the cached gRPC stub for `node_id`. Returns nullptr
    // on dial failure or unknown node.
    std::shared_ptr<PeerStub> GetPeerStub(const std::string& node_id);
};

}  // namespace kvcache::node::grpc_server
