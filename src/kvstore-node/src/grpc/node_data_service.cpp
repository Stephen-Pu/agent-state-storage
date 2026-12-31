// Phase M-1 — NodeData gRPC handlers, forwarding to the C ABI.
//
// Each handler is a thin proto<->C-struct translator plus a single
// kv_* call. Error mapping follows the convention:
//
//   KV_OK              → grpc::Status::OK
//   KV_E_NOT_FOUND     → grpc::Status::NOT_FOUND
//   KV_E_INVAL         → grpc::Status::INVALID_ARGUMENT
//   anything else      → grpc::Status::INTERNAL (with kv_status_str text)
//
// The intent matches what an agent would do if it hit the C ABI directly,
// so test failures look identical whether you go through the wire or not.
#include "grpc/node_data_service.h"

#include <algorithm>

#include <grpcpp/grpcpp.h>
#include <grpcpp/security/auth_context.h>


#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <openssl/sha.h>

#include "cluster/bloom_publisher.h"  // SketchKeyForTokens
#include "cluster/drain_gate.h"       // Phase A2.3 — Reserve gate
#include "cluster/node_directory.h"
#include "grpc/refusal.h"
#include "security/identity_check.h"
#include "security/identity_gate.h"
#include "security/mtls.h"            // Phase B8.2 — ResolveTenant
#include "hashing.h"                  // Phase W-2 — canonical kvcache::Fnv1a64
#include "kvcache/kv_errors.h"
#include "kvcache/kv_types.h"
#include "routing/hrw.h"

namespace kvcache::node::grpc_server {

namespace {

// FNV-1a 64-bit hash, identical to the C ABI's tenant-string hash so
// engine-side and server-side land on the same tenant bucket when the
// request's tenant_id string matches what the engine opened its ctx
// with. Bytes-form (used for the Locator's 16-byte tenant_id) yields
// a deterministic-but-distinct namespace; that's fine because the
// PriorityScheduler only cares about *some* stable per-tenant id.
// Phase Q-5 — derive the same 16-byte tenant fingerprint the Python
// connector puts in `Locator.tenant_id`: first 16 bytes of SHA-1
// over the tenant string. Then FNV-1a those 16 bytes. This matches
// `HashTenantBytes16(locator.tenant_id)` so a Lookup request carrying
// the tenant STRING and a Reserve request carrying the same tenant's
// locator BYTES resolve to the same per-(tenant, model) ctx + ART
// namespace.
uint64_t HashTenantString(const std::string& s) {
    if (s.empty()) return 0;
    uint8_t digest[SHA_DIGEST_LENGTH];  // 20 bytes
    SHA1(reinterpret_cast<const uint8_t*>(s.data()), s.size(), digest);
    // First 16 bytes mirror what the Python connector stores in the
    // Locator's 16-byte tenant_id field — see
    // src/adapters/core/kvcache_core/connector.py make_locator().
    return kvcache::Fnv1a64(digest, 16);
}

uint64_t HashTenantBytes16(const std::string& s) {
    // Locator.tenant_id is 16 bytes (may include trailing nulls).
    return s.empty() ? 0 : kvcache::Fnv1a64(s.data(), s.size());
}

std::string Hex(std::string_view bytes) {
    std::string out;
    for (const unsigned char c : bytes) {
        out += "0123456789abcdef"[c >> 4];
        out += "0123456789abcdef"[c & 15];
    }
    return out;
}

// What the comparison with the list of tenants and the operator (tenant_calls.go) call
// a tenant, if a request has a hash and no name.
std::string AsHash(uint64_t hash) {
    std::string bytes(8, '\0');
    for (int i = 0; i < 8; ++i) bytes[i] = static_cast<char>(hash >> (56 - 8 * i));
    return "hash " + Hex(bytes);
}
std::string NameAsHash(const std::string& tenant) { return AsHash(HashTenantString(tenant)); }

// Locator.tenant_id of the tenant.
std::string LocatorTenant(const std::string& tenant) {
    uint8_t hash[SHA_DIGEST_LENGTH];
    SHA1(reinterpret_cast<const uint8_t*>(tenant.data()), tenant.size(), hash);
    return std::string(reinterpret_cast<const char*>(hash), 16);
}
std::string AsLocator(std::string_view bytes) { return "locator " + Hex(bytes); }
std::string NameAsLocator(const std::string& tenant) { return AsLocator(LocatorTenant(tenant)); }

// One certificate, as far as the list looks at it.
std::string CertKey(const security::CertInfo& cert) {
    std::string key = cert.cn;
    for (const std::string& uri : cert.uri_sans) key += '\n' + uri;
    return key;
}

::grpc::Status ToGrpcStatus(int rc, const char* op) {
    switch (rc) {
        case KV_OK:           return ::grpc::Status::OK;
        case KV_E_NOT_FOUND:  return {::grpc::StatusCode::NOT_FOUND,
                                       std::string(op) + ": not found"};
        case KV_E_INVAL:      return {::grpc::StatusCode::INVALID_ARGUMENT,
                                       std::string(op) + ": invalid argument"};
        case KV_E_NOMEM:      return {::grpc::StatusCode::RESOURCE_EXHAUSTED,
                                       std::string(op) + ": out of memory"};
        case KV_E_TIMEOUT:    return {::grpc::StatusCode::DEADLINE_EXCEEDED,
                                       std::string(op) + ": timeout"};
        case KV_E_PERM:       return {::grpc::StatusCode::PERMISSION_DENIED,
                                       std::string(op) + ": permission denied"};
        case KV_E_QUOTA:      return {::grpc::StatusCode::RESOURCE_EXHAUSTED,
                                       std::string(op) + ": quota exceeded"};
        case KV_E_SEALED:     return {::grpc::StatusCode::FAILED_PRECONDITION,
                                       std::string(op) + ": handle already sealed"};
        case KV_E_NOT_SEALED: return {::grpc::StatusCode::FAILED_PRECONDITION,
                                       std::string(op) + ": handle not sealed"};
        default:
            return {::grpc::StatusCode::INTERNAL,
                      std::string(op) + ": " + kv_status_str(rc) +
                      " (status=" + std::to_string(rc) + ")"};
    }
}

// More than any call takes that only waits for memory or a transfer.
constexpr std::chrono::seconds kPeerTimeout{10};

std::chrono::system_clock::time_point PeerDeadline() {
    return std::chrono::system_clock::now() + kPeerTimeout;
}

// More than the bytes of an entry take, also with a slow client.
constexpr std::chrono::seconds kPeerBytesTimeout{120};

// Clients take messages of up to 4 MiB if they do not ask for more.
constexpr std::size_t kReadPiece = 1 << 20;

// What the header for calls of other nodes says if the list of tenants has let the
// client in. The version of the list follows.
constexpr std::string_view kListed = "listed:";

// For passing a call on to another node, which must not pass it on again. Ends
// with the call it is for, and at `deadline` in any case: a peer that stands
// still would otherwise hold the thread for good. `list`: the version of the list of
// tenants that has let the client in, if this node goes by it. Such a node takes no
// other calls.
std::unique_ptr<::grpc::ClientContext> PeerContext(
    const ::grpc::ServerContext*          context,
    std::optional<std::uint64_t>          list,
    std::chrono::system_clock::time_point deadline = PeerDeadline()) {
    auto c = context ? ::grpc::ClientContext::FromServerContext(*context)
                     : std::make_unique<::grpc::ClientContext>();
    c->AddMetadata("x-kvcache-forwarded", list ? std::string(kListed) + std::to_string(*list) : "1");
    c->set_deadline(deadline);
    return c;
}

void FromProtoLocator(const kvcache::proto::Locator& in, kv_locator_t* out) {
    std::memset(out, 0, sizeof(*out));
    const std::string& tid = in.tenant_id();
    std::memcpy(out->tenant_id, tid.data(),
                  std::min<std::size_t>(tid.size(), sizeof(out->tenant_id)));
    out->model_id_hash = in.model_id_hash();
    const std::string& ph = in.prefix_hash();
    std::memcpy(out->prefix_hash, ph.data(),
                  std::min<std::size_t>(ph.size(), sizeof(out->prefix_hash)));
    if (in.has_range()) {
        const auto& r = in.range();
        out->range.layer_start = static_cast<uint16_t>(r.layer_start());
        out->range.layer_count = static_cast<uint16_t>(r.layer_count());
        out->range.head_start  = static_cast<uint16_t>(r.head_start());
        out->range.head_count  = static_cast<uint16_t>(r.head_count());
        out->range.token_start = r.token_start();
        out->range.token_count = r.token_count();
    }
    out->version = in.version() == 0 ? 1 : in.version();
    out->flags   = in.flags();
}

void ToProtoLocator(const kv_locator_t& in, kvcache::proto::Locator* out) {
    out->set_tenant_id(std::string(reinterpret_cast<const char*>(in.tenant_id),
                                       sizeof(in.tenant_id)));
    out->set_model_id_hash(in.model_id_hash);
    out->set_prefix_hash(std::string(reinterpret_cast<const char*>(in.prefix_hash),
                                         sizeof(in.prefix_hash)));
    auto* r = out->mutable_range();
    r->set_layer_start(in.range.layer_start);
    r->set_layer_count(in.range.layer_count);
    r->set_head_start (in.range.head_start);
    r->set_head_count (in.range.head_count);
    r->set_token_start(in.range.token_start);
    r->set_token_count(in.range.token_count);
    out->set_version(in.version);
    out->set_flags  (in.flags);
}

}  // namespace

// Phase Q-1 — per-peer stub cache entry.
struct NodeDataServiceImpl::PeerStub {
    std::string                                  target;
    std::shared_ptr<::grpc::Channel>             channel;
    std::unique_ptr<kvcache::proto::NodeData::Stub> stub;
};

NodeDataServiceImpl::~NodeDataServiceImpl() {
    std::lock_guard<std::mutex> lk(mu_);
    for (auto& kv : cache_) {
        // Owned by the service — close on shutdown. default_ctx_ is
        // never inserted into cache_, so it's not double-closed here.
        if (kv.second) kv_ctx_close(kv.second);
    }
    cache_.clear();
    handle_to_ctx_.clear();
}

void NodeDataServiceImpl::EnableSketchPublishing(
    cluster::BloomPublisher* publisher) {
    publisher_ = publisher;
}

void NodeDataServiceImpl::EnableTenantCertBinding(bool enable) {
    tenant_cert_binding_enabled_.store(enable, std::memory_order_relaxed);
}

// Phase N-5 — true if this RPC arrived as a node→node forward (the
// `x-kvcache-forwarded` header is set). Forwarded calls ride the
// cluster peer cert, so per-tenant handle-ownership was already
// enforced at the original hop.
static bool IsForwardedCall(::grpc::ServerContext* ctx) {
    if (!ctx) return false;
    const auto& md = ctx->client_metadata();
    return md.find("x-kvcache-forwarded") != md.end();
}

// Phase N-3 — pull the client-cert CN out of the gRPC auth context.
// Returns empty when no peer cert was presented (insecure listener,
// or TLS without REQUIRE_CLIENT_CERT). When multiple CNs are
// reported (rare; cert with multi-valued subject) we take the first.
static std::string ClientCertCN(::grpc::ServerContext* ctx) {
    if (!ctx) return {};
    auto ac = ctx->auth_context();
    if (!ac) return {};
    auto props = ac->FindPropertyValues("x509_common_name");
    if (props.empty()) return {};
    const auto& p = props.front();
    return std::string(p.data(), p.size());
}

// Phase B8.2 — build a security::CertInfo from the gRPC peer auth
// context: the subject CN plus every URI SubjectAltName, with the first
// spiffe:// URI lifted into spiffe_id. This is the runtime (handshake)
// source of the same CertInfo that security::MtlsRegistry::ParsePem
// produces offline — so the tenant-resolution decision is identical
// whether the cert came off the wire or out of a PEM file.
static security::CertInfo ClientCertInfo(::grpc::ServerContext* ctx) {
    security::CertInfo info;
    if (!ctx) return info;
    auto ac = ctx->auth_context();
    if (!ac) return info;
    if (auto cn = ac->FindPropertyValues("x509_common_name"); !cn.empty()) {
        info.cn.assign(cn.front().data(), cn.front().size());
    }
    // gRPC exposes each SAN under "x509_subject_alternative_name". URI
    // SANs come through as the raw URI (e.g. "spiffe://td/..."); DNS SANs
    // as the hostname. We can't tell the type apart from the property, so
    // we treat any spiffe://-prefixed value as the SPIFFE URI and collect
    // the rest as uri_sans best-effort.
    for (const auto& san : ac->FindPropertyValues("x509_subject_alternative_name")) {
        std::string v(san.data(), san.size());
        if (v.rfind("spiffe://", 0) == 0) {
            if (!info.spiffe_id) info.spiffe_id = v;
            info.uri_sans.push_back(std::move(v));
        }
    }
    return info;
}

void NodeDataServiceImpl::EnableMtlsClient(std::shared_ptr<::grpc::ChannelCredentials> creds,
                                            std::string ssl_target_name_override) {
    // Drop any existing cached stubs — they were built against the
    // old credentials. Subsequent GetPeerStub calls will rebuild them
    // with the SSL channel.
    std::lock_guard<std::mutex> lk(stub_mu_);
    peer_creds_                    = std::move(creds);
    peer_tls_ssl_target_override_  = std::move(ssl_target_name_override);
    stubs_.clear();
}

void NodeDataServiceImpl::EnableForwarding(std::string self_node_id,
                                            routing::HrwRing* ring,
                                            cluster::NodeDirectory* directory) {
    self_node_id_ = std::move(self_node_id);
    ring_         = ring;
    directory_    = directory;
}

std::string NodeDataServiceImpl::PrimaryFor(const std::string& tenant_id,
                                             uint64_t           model_id_hash,
                                             const std::string& tokens_bytes) const {
    if (!ring_) return {};
    // Compose the key bytes HRW hashes against: tenant_id || u64 model_hash
    // || tokens — same shape on every node, so primary is deterministic.
    std::vector<uint8_t> key;
    key.reserve(tenant_id.size() + 8 + tokens_bytes.size());
    key.insert(key.end(), tenant_id.begin(), tenant_id.end());
    for (int i = 0; i < 8; ++i) {
        key.push_back(static_cast<uint8_t>((model_id_hash >> (i * 8)) & 0xff));
    }
    key.insert(key.end(), tokens_bytes.begin(), tokens_bytes.end());
    return ring_->Primary(std::span<const uint8_t>(key.data(), key.size()));
}

void NodeDataServiceImpl::RememberForwardedHandle(uint64_t handle,
                                                    std::string owner) {
    if (!handle) return;
    std::lock_guard<std::mutex> lk(fwd_handle_mu_);
    forwarded_handles_[handle] = std::move(owner);
}

void NodeDataServiceImpl::ForgetForwardedHandle(uint64_t handle) {
    std::scoped_lock lk(mu_, fwd_handle_mu_, lease_mu_);
    leases_.erase(handle);
    forwarded_handles_.erase(handle);
    handle_owner_.erase(handle);
}

std::string NodeDataServiceImpl::ForwardOwnerForHandle(
    ::grpc::ServerContext* context, uint64_t handle) const {
    // The node that forwarded this call to us has already found the owner.
    if (FromPeer(context)) return {};
    std::lock_guard<std::mutex> lk(fwd_handle_mu_);
    auto it = forwarded_handles_.find(handle);
    if (it == forwarded_handles_.end()) return {};
    return it->second;
}

std::shared_ptr<NodeDataServiceImpl::PeerStub>
NodeDataServiceImpl::GetPeerStub(const std::string& node_id) {
    const auto ep = directory_ ? directory_->Resolve(node_id) : std::nullopt;
    // A node that is replaced keeps its name but may get another address. One
    // that is not in the directory right now may still be where it was.
    const auto usable = [&](const PeerStub& p) { return !ep || p.target == ep->dial_target; };
    {
        std::lock_guard<std::mutex> lk(stub_mu_);
        auto it = stubs_.find(node_id);
        if (it != stubs_.end() && usable(*it->second)) return it->second;
    }
    if (!ep) return nullptr;

    // Phase N-2 — pick channel credentials. mTLS is the production
    // path (EnableMtlsClient called); the insecure fallback is for
    // tests + dev rigs that never wire any cert material.
    std::shared_ptr<::grpc::Channel> channel;
    if (peer_creds_) {
        ::grpc::ChannelArguments cargs;
        if (!peer_tls_ssl_target_override_.empty()) {
            cargs.SetSslTargetNameOverride(peer_tls_ssl_target_override_);
        }
        channel = ::grpc::CreateCustomChannel(ep->dial_target, peer_creds_, cargs);
    } else {
        channel = ::grpc::CreateChannel(ep->dial_target,
                                          ::grpc::InsecureChannelCredentials());
    }
    auto stub  = kvcache::proto::NodeData::NewStub(channel);
    auto entry = std::make_shared<PeerStub>();
    entry->target  = ep->dial_target;
    entry->channel = std::move(channel);
    entry->stub    = std::move(stub);

    std::lock_guard<std::mutex> lk(stub_mu_);
    // Resolve the race: keep the first inserted entry.
    auto& cached = stubs_[node_id];
    if (!cached || !usable(*cached)) cached = entry;
    return cached;
}

std::size_t NodeDataServiceImpl::CachedCtxCount() const {
    std::lock_guard<std::mutex> lk(mu_);
    return cache_.size();
}

std::size_t NodeDataServiceImpl::TrackedHandles() const {
    std::scoped_lock lk(mu_, fwd_handle_mu_);
    return std::max(handle_to_ctx_.size() + forwarded_handles_.size(), handle_owner_.size());
}

kv_ctx_t* NodeDataServiceImpl::GetOrOpenCtx(uint64_t tenant_hash,
                                             uint64_t model_hash) {
    const uint64_t key = MakeKey(tenant_hash, model_hash);
    {
        std::lock_guard<std::mutex> lk(mu_);
        auto it = cache_.find(key);
        if (it != cache_.end()) return it->second;
    }
    // Open outside the lock — kv_ctx_open_from_hashes may take its own
    // singletons internally; we don't want to nest.
    kv_ctx_t* fresh = nullptr;
    int rc = kv_ctx_open_from_hashes(KVCACHE_ABI_VERSION, tenant_hash,
                                      model_hash, /*flags=*/0, &fresh);
    if (rc != KV_OK || !fresh) return nullptr;
    {
        std::lock_guard<std::mutex> lk(mu_);
        // Resolve the race: if another thread inserted concurrently, drop ours.
        auto it = cache_.find(key);
        if (it != cache_.end()) {
            kv_ctx_close(fresh);
            return it->second;
        }
        cache_.emplace(key, fresh);
    }
    return fresh;
}

void NodeDataServiceImpl::RememberHandle(uint64_t h, kv_ctx_t* ctx) {
    if (!ctx) return;
    std::lock_guard<std::mutex> lk(mu_);
    handle_to_ctx_[h] = ctx;
}

void NodeDataServiceImpl::ForgetHandle(uint64_t h) {
    std::scoped_lock lk(mu_, lease_mu_);
    leases_.erase(h);
    handle_to_ctx_.erase(h);
    handle_to_hashes_.erase(h);
    handle_to_cn_.erase(h);
    handle_owner_.erase(h);
}

void NodeDataServiceImpl::RememberLease(uint64_t h, std::chrono::seconds ttl) {
    std::lock_guard<std::mutex> lk(lease_mu_);
    leases_[h] = Lease{ttl, std::chrono::steady_clock::now() + ttl};
}

NodeDataServiceImpl::LeaseInUse::LeaseInUse(NodeDataServiceImpl* s, uint64_t h) : s_(s), h_(h) {
    std::lock_guard<std::mutex> lk(s_->lease_mu_);
    auto it = s_->leases_.find(h_);
    if (it != s_->leases_.end()) ++it->second.calls;
}

NodeDataServiceImpl::LeaseInUse::~LeaseInUse() {
    std::lock_guard<std::mutex> lk(s_->lease_mu_);
    auto it = s_->leases_.find(h_);
    if (it == s_->leases_.end()) return;
    --it->second.calls;
    // Also after an error: the owner may have renewed it all the same.
    it->second.end = std::chrono::steady_clock::now() + it->second.ttl;
}

::grpc::Status NodeDataServiceImpl::BytesInUse::ForWrite(uint64_t h, uint64_t total) {
    std::lock_guard<std::mutex> lk(s_->lease_mu_);
    auto it = s_->leases_.find(h);
    if (it == s_->leases_.end()) {
        return {::grpc::StatusCode::INVALID_ARGUMENT,
                "Write: the handle is not of a Reserve, or has expired"};
    }
    Lease& l = it->second;
    if (l.bytes == Bytes::kInUse) {
        return {::grpc::StatusCode::ABORTED, "Write: another call uses the slot"};
    }
    // With fewer bytes than before, the entry would end with old ones.
    if (total == 0 || (l.total != 0 && l.total != total)) {
        return {::grpc::StatusCode::INVALID_ARGUMENT,
                "Write: `bytes` is missing, or not what the Write before had"};
    }
    l.total = total;
    l.bytes = Bytes::kInUse;
    h_      = h;
    return ::grpc::Status::OK;
}

::grpc::Status NodeDataServiceImpl::AllThere(const Lease& l) {
    if (l.bytes != Bytes::kInUse && l.bytes != Bytes::kPartial) return ::grpc::Status::OK;
    return {::grpc::StatusCode::FAILED_PRECONDITION,
            "not all bytes have arrived: Write them again"};
}

::grpc::Status NodeDataServiceImpl::BytesInUse::ForSeal(uint64_t h) {
    std::lock_guard<std::mutex> lk(s_->lease_mu_);
    auto it = s_->leases_.find(h);
    if (it == s_->leases_.end()) return ::grpc::Status::OK;  // the engine knows
    Lease& l = it->second;
    if (auto s = AllThere(l); !s.ok()) return s;
    after_  = l.bytes;
    l.bytes = Bytes::kInUse;
    h_      = h;
    return ::grpc::Status::OK;
}

NodeDataServiceImpl::BytesInUse::~BytesInUse() {
    if (h_ == 0) return;
    std::lock_guard<std::mutex> lk(s_->lease_mu_);
    if (auto it = s_->leases_.find(h_); it != s_->leases_.end()) it->second.bytes = after_;
}

bool NodeDataServiceImpl::MayUse(::grpc::ServerContext* context, uint64_t h) {
    return !tenant_cert_binding_enabled_.load(std::memory_order_relaxed) ||
           FromPeer(context) || CheckHandleOwnership(h, ClientCertCN(context));
}

bool NodeDataServiceImpl::IsNode(::grpc::ServerContext* context) const {
    if (trust_domain_.empty()) return false;
    const auto peer = security::MtlsRegistry::VerifyInternalPeer(ClientCertInfo(context), trust_domain_);
    return peer && peer->kind == security::MtlsRegistry::WorkloadKind::kNode;
}

bool NodeDataServiceImpl::FromPeer(::grpc::ServerContext* context) const {
    if (!gate_ || !IsForwardedCall(context)) return IsForwardedCall(context);
    const auto       value = context->client_metadata().find("x-kvcache-forwarded")->second;
    std::string_view how(value.data(), value.size());
    if (!how.starts_with(kListed)) return false;
    how.remove_prefix(kListed.size());
    std::uint64_t version  = 0;
    const auto [end, err] = std::from_chars(how.data(), how.data() + how.size(), version);
    return err == std::errc() && end == how.data() + how.size() && gate_->Takes(version) && IsNode(context);
}

::grpc::Status NodeDataServiceImpl::Admit(::grpc::ServerContext* context, const std::string& named,
                                          security::TenantForm form, Admitted* got) const {
    if (IsForwardedCall(context) && IsNode(context)) {
        return {::grpc::StatusCode::UNAVAILABLE, "the node that passed this call on does not go by the list of tenants "
                                                 "yet, or by one that is older than the first list of this node"};
    }
    auto d = gate_->Decide(ClientCertInfo(context), named, form);
    if (auto s = Refusal(d); !s.ok()) return s;
    *got = {std::move(d.data), d.version};
    return ::grpc::Status::OK;
}

::grpc::Status NodeDataServiceImpl::AdmitHandle(::grpc::ServerContext* context, uint64_t h,
                                                std::optional<uint64_t>* list, bool to_release) const {
    if (!gate_ || FromPeer(context)) return ::grpc::Status::OK;
    HandleOwner owner;
    {
        std::lock_guard<std::mutex> lk(mu_);
        if (const auto it = handle_owner_.find(h); it != handle_owner_.end()) owner = it->second;
    }
    // Who is not on the list any more can still let go of what it has. Nobody else
    // would, and the entry would stay in memory. That goes for another node as well.
    if (to_release && !owner.cert.empty() && owner.cert == CertKey(ClientCertInfo(context))) {
        return ::grpc::Status::OK;
    }
    Admitted who;
    if (auto s = Admit(context, "", nullptr, &who); !s.ok()) return s;
    if (owner.data != LocatorTenant(who.data)) {
        return {::grpc::StatusCode::PERMISSION_DENIED, "the handle is not one of this tenant"};
    }
    *list = who.list;
    return ::grpc::Status::OK;
}

void NodeDataServiceImpl::RememberOwner(::grpc::ServerContext* context, uint64_t h, std::string data) {
    if (!gate_) return;
    HandleOwner owner{std::move(data), CertKey(ClientCertInfo(context))};
    std::lock_guard<std::mutex> lk(mu_);
    handle_owner_[h] = std::move(owner);
}

void NodeDataServiceImpl::ForgetExpiredWrites() {
    std::vector<uint64_t> expired;
    {
        const auto now = std::chrono::steady_clock::now();
        std::lock_guard<std::mutex> lk(lease_mu_);
        std::erase_if(leases_, [&](const auto& e) {
            if (e.second.calls > 0 || e.second.end > now) return false;
            expired.push_back(e.first);
            return true;
        });
    }
    for (uint64_t h : expired) {
        ForgetHandle(h);
        ForgetForwardedHandle(h);
    }
}

void NodeDataServiceImpl::RecordHandleCN(uint64_t h, const std::string& cn) {
    if (cn.empty()) return;
    std::lock_guard<std::mutex> lk(mu_);
    handle_to_cn_[h] = cn;
}

bool NodeDataServiceImpl::CheckHandleOwnership(uint64_t h,
                                                const std::string& cn) {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = handle_to_cn_.find(h);
    if (it == handle_to_cn_.end()) {
        // No recorded owner: either the handle was minted while
        // binding was off, or it's forged. With binding ON the
        // minting paths (Reserve / Lookup) always record, so a
        // missing entry under binding is treated as unauthorised.
        return false;
    }
    return it->second == cn;
}

kv_ctx_t* NodeDataServiceImpl::CtxForHandle(uint64_t h) {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = handle_to_ctx_.find(h);
    if (it != handle_to_ctx_.end()) return it->second;
    return default_ctx_;
}

::grpc::Status NodeDataServiceImpl::Lookup(
    ::grpc::ServerContext* context,
    const kvcache::proto::LookupRequest* request,
    kvcache::proto::LookupResponse*      response) {
    lookup_calls_.fetch_add(1, std::memory_order_relaxed);
    // Phase Q-1 — cross-node Lookup fan-out.
    //
    // If fan-out is enabled and we are NOT the HRW primary for this
    // key, forward the request to the owner over a cached gRPC stub.
    // To avoid a forwarding loop we tag the outbound request with the
    // `x-kvcache-forwarded` metadata header; receivers that see the
    // header serve the request locally regardless of HRW (the sender
    // already made the routing decision).
    const bool already_forwarded = FromPeer(context);
    // Phase N-3 — direct (non-forwarded) requests must show a client
    // cert whose CN matches the request's tenant. Forwarded requests
    // ride the cluster's peer cert (N-2) so the binding was already
    // enforced at the original hop; we skip the check here to avoid
    // a chicken-and-egg loop.
    // Phase Q-6 — the hash on the wire decides which data is read. Zero means that the
    // client does not send one; then it is derived from the name the way Reserve does.
    uint64_t th = request->tenant_id_hash() != 0 ? request->tenant_id_hash()
                                                 : HashTenantString(request->tenant_id());
    const bool by_name = th == HashTenantString(request->tenant_id());
    if (tenant_cert_binding_enabled_.load(std::memory_order_relaxed) &&
        !already_forwarded) {
        // Phase B8.2 — resolve the cert's authoritative tenant via the
        // table → SPIFFE-path → CN precedence, then require it matches
        // the request. Replaces the raw CN==tenant_id check.
        const security::CertInfo cert = ClientCertInfo(context);
        auto tenant = security::MtlsRegistry::ResolveTenant(cert, mtls_registry_);
        if (!tenant.has_value()) {
            return {::grpc::StatusCode::UNAUTHENTICATED,
                     "Lookup: client cert carries no resolvable tenant identity"};
        }
        if (*tenant != request->tenant_id()) {
            return {::grpc::StatusCode::UNAUTHENTICATED,
                     "Lookup: cert tenant '" + *tenant +
                         "' does not match request tenant_id '" +
                         request->tenant_id() + "'"};
        }
        if (th != HashTenantString(*tenant)) {
            return {::grpc::StatusCode::UNAUTHENTICATED,
                     "Lookup: tenant_id_hash does not match the cert tenant '" + *tenant + "'"};
        }
    }
    if (identity_check_ && !already_forwarded) {
        const auto cert = ClientCertInfo(context);
        if (by_name) {
            identity_check_->Record(security::IdentityCheck::Api::kKv, cert, request->tenant_id(),
                                    request->tenant_id());
        } else {
            identity_check_->Record(security::IdentityCheck::Api::kKv, cert, AsHash(th), AsHash(th),
                                    NameAsHash);
        }
    }
    kvcache::proto::LookupRequest admitted;  // names the data that the client gets
    std::optional<uint64_t>       list;      // the version that says so
    if (gate_ && !already_forwarded) {
        Admitted who;
        if (auto s = by_name ? Admit(context, request->tenant_id(), nullptr, &who)
                             : Admit(context, AsHash(th), NameAsHash, &who); !s.ok()) {
            return s;
        }
        list     = who.list;
        th       = HashTenantString(who.data);
        admitted = *request;
        admitted.set_tenant_id(who.data);
        admitted.set_tenant_id_hash(th);
        request = &admitted;
    }
    if (ring_ && !already_forwarded && !self_node_id_.empty()) {
        // Token vector is read repeatedly; pack as bytes once.
        std::string tokens_bytes;
        tokens_bytes.resize(request->tokens_size() * 4);
        for (int i = 0; i < request->tokens_size(); ++i) {
            const uint32_t t = request->tokens(i);
            std::memcpy(tokens_bytes.data() + i * 4, &t, 4);
        }
        const std::string owner = PrimaryFor(
            request->tenant_id(), request->model_id_hash(), tokens_bytes);
        if (!owner.empty() && owner != self_node_id_) {
            auto peer = GetPeerStub(owner);
            if (!peer) {
                return {::grpc::StatusCode::UNAVAILABLE,
                         "Lookup forward: peer '" + owner + "' unreachable"};
            }
            const auto fctx = PeerContext(context, list);
            auto status = peer->stub->Lookup(fctx.get(), *request, response);
            // Phase Q-2 — remember (handle → owner) so subsequent
            // Fetch/Release on this read handle also forwards here.
            if (status.ok() && response->hit() &&
                response->server_handle() != 0) {
                RememberForwardedHandle(response->server_handle(), owner);
                RememberOwner(context, response->server_handle(), LocatorTenant(request->tenant_id()));
            }
            return status;
        }
        // Fall through — we are the owner.
    }

    // Local path. Route into the (tenant_hash, model_hash) ctx for this
    // request so per-tenant scheduler buckets are honoured even when
    // many tenants multiplex over one connection.
    const uint64_t mh = request->model_id_hash();
    kv_ctx_t* ctx = GetOrOpenCtx(th, mh);
    if (!ctx) return {::grpc::StatusCode::INTERNAL, "kv_ctx_open_from_hashes failed"};

    std::vector<uint32_t> tokens(request->tokens().begin(),
                                   request->tokens().end());
    kv_locator_t meta{};
    kv_handle_t  handle  = 0;
    uint32_t     matched = 0;
    int rc = kv_lookup(ctx, tokens.data(), tokens.size(),
                         &meta, &handle, &matched);
    if (rc == KV_E_NOT_FOUND) {
        // Phase K-6 — sketch-hint fallback. We are HRW primary AND
        // we have nothing locally. A peer with a positive bloom may
        // still have the chunk (chunk migrated, or HRW changed and
        // the old owner still has the bytes). Probe every directory-
        // visible peer in HRW-rank order; forward to the first
        // bloom-positive that we haven't already forwarded from.
        if (!already_forwarded && ring_ && directory_ &&
            !self_node_id_.empty()) {
            const auto skey = cluster::SketchKeyForTokens(
                th, mh, tokens.data(), tokens.size());
            // Stable iteration order: HRW.TopK against the same key
            // bytes the primary computation used. This keeps the
            // probe order deterministic AND biased toward whatever
            // node was the previous owner before a membership shift.
            std::string tokens_bytes;
            tokens_bytes.resize(tokens.size() * 4);
            for (std::size_t i = 0; i < tokens.size(); ++i) {
                const uint32_t t = tokens[i];
                std::memcpy(tokens_bytes.data() + i * 4, &t, 4);
            }
            const auto ranked = ring_->TopK(
                std::span<const uint8_t>(
                    reinterpret_cast<const uint8_t*>(tokens_bytes.data()),
                    tokens_bytes.size()),
                /*k=*/ ring_->NodeCount());
            const auto probe_until = PeerDeadline();  // for all of them
            for (const auto& peer_id : ranked) {
                if (peer_id == self_node_id_) continue;
                if (!directory_->PeerMaybeHas(peer_id, skey)) continue;
                auto peer = GetPeerStub(peer_id);
                if (!peer) continue;  // try next peer
                const auto fctx = PeerContext(context, list, probe_until);
                auto status =
                    peer->stub->Lookup(fctx.get(), *request, response);
                // A successful forward (hit OR clean miss) ends the
                // probe — even a peer that bloom-says-maybe and
                // actually-says-miss is authoritative for itself.
                // Errors fall through to the next ranked peer.
                if (status.ok()) {
                    if (response->hit() &&
                        response->server_handle() != 0) {
                        RememberForwardedHandle(
                            response->server_handle(), peer_id);
                        RememberOwner(context, response->server_handle(),
                                      LocatorTenant(request->tenant_id()));
                    }
                    return status;
                }
            }
        }
        response->set_hit(false);
        return ::grpc::Status::OK;
    }
    if (rc != KV_OK) return ToGrpcStatus(rc, "kv_lookup");

    RememberHandle(handle, ctx);
    // Phase N-5 — bind read handle to the caller's cert CN.
    if (tenant_cert_binding_enabled_.load(std::memory_order_relaxed)) {
        RecordHandleCN(handle, ClientCertCN(context));
    }
    RememberOwner(context, handle, LocatorTenant(request->tenant_id()));
    response->set_hit(true);
    ToProtoLocator(meta, response->mutable_locator());
    response->set_server_handle(handle);
    response->set_matched_tokens(matched);
    return ::grpc::Status::OK;
}

::grpc::Status NodeDataServiceImpl::Reserve(
    ::grpc::ServerContext* context,
    const kvcache::proto::ReserveRequest* request,
    kvcache::proto::ReserveResponse*      response) {
    // Phase A2.3 — drain gate. A draining node refuses NEW writes so it
    // can bleed out (reads + in-flight Seals still flow). The client
    // should re-Reserve elsewhere — FAILED_PRECONDITION signals "not
    // me, try the current primary" rather than a hard error. Checked
    // before forwarding so we don't bounce a write toward a node that's
    // on its way out.
    if (drain_gate_ != nullptr && drain_gate_->ShouldRejectNewWork()) {
        return {::grpc::StatusCode::FAILED_PRECONDITION,
                "node draining: not accepting new reservations"};
    }
    if (request->ttl_seconds() > kMaxTtl.count()) {
        return {::grpc::StatusCode::INVALID_ARGUMENT, "Reserve: ttl_seconds is more than 3600"};
    }
    const std::chrono::seconds ttl =
        request->ttl_seconds() ? std::chrono::seconds(request->ttl_seconds()) : kDefaultTtl;
    ForgetExpiredWrites();
    // Phase Q-2 — sticky-write fan-out. Reserve carries the locator
    // (tenant_id bytes + model_id_hash + prefix_hash); compute HRW
    // primary off those and forward when we're not the owner. The
    // x-kvcache-forwarded metadata header guards against forward
    // loops the same way Lookup's path does.
    const bool already_forwarded = FromPeer(context);
    // Phase N-4 — extend tenant-cert binding to Reserve. The wire's
    // 16-byte locator.tenant_id MUST equal SHA-1(cert_CN)[:16] when
    // binding is enabled and the request is direct (not forwarded).
    // Otherwise a holder of cert "tenant-a" could write into tenant
    // "tenant-b"'s namespace by handing in the right Locator bytes.
    if (tenant_cert_binding_enabled_.load(std::memory_order_relaxed) &&
        !already_forwarded) {
        // Phase B8.2 — resolve the cert's authoritative tenant (table →
        // SPIFFE-path → CN), then require SHA-1(tenant)[:16] equals the
        // wire's 16-byte Locator.tenant_id. Same byte-binding the engine
        // computes from its tenant string; only the source of the tenant
        // string changed (was: raw CN).
        const security::CertInfo cert = ClientCertInfo(context);
        auto tenant = security::MtlsRegistry::ResolveTenant(cert, mtls_registry_);
        if (!tenant.has_value()) {
            return {::grpc::StatusCode::UNAUTHENTICATED,
                     "Reserve: client cert carries no resolvable tenant identity"};
        }
        uint8_t expected[SHA_DIGEST_LENGTH];
        SHA1(reinterpret_cast<const uint8_t*>(tenant->data()), tenant->size(),
              expected);
        const std::string& got = request->locator().tenant_id();
        if (got.size() < 16 ||
            std::memcmp(got.data(), expected, 16) != 0) {
            return {::grpc::StatusCode::UNAUTHENTICATED,
                     "Reserve: Locator.tenant_id does not match "
                     "SHA-1(cert tenant '" + *tenant + "')[:16]"};
        }
    }
    if (identity_check_ && !already_forwarded) {
        // A longer one than 16 bytes is wrong, whatever follows.
        const std::string named = AsLocator(request->locator().tenant_id().substr(0, 17));
        identity_check_->Record(security::IdentityCheck::Api::kKv, ClientCertInfo(context), named,
                                named, NameAsLocator);
    }
    kvcache::proto::ReserveRequest admitted;  // names the data that the client gets
    std::optional<uint64_t>        list;      // the version that says so
    if (gate_ && !already_forwarded) {
        Admitted who;
        if (auto s = Admit(context, AsLocator(request->locator().tenant_id().substr(0, 17)),
                           NameAsLocator, &who); !s.ok()) {
            return s;
        }
        list     = who.list;
        admitted = *request;
        admitted.mutable_locator()->set_tenant_id(LocatorTenant(who.data));
        request = &admitted;
    }
    if (ring_ && !already_forwarded && !self_node_id_.empty()) {
        // The "key bytes" mirror Lookup's encoding but use the
        // Locator's 16-byte tenant_id (already bytes) directly + the
        // prefix_hash (also bytes) so two writers of the same chunk
        // land on the same owner.
        const auto& loc = request->locator();
        std::vector<uint8_t> key;
        key.reserve(16 + 8 + loc.prefix_hash().size());
        key.insert(key.end(), loc.tenant_id().begin(), loc.tenant_id().end());
        const uint64_t mh_for_hrw = loc.model_id_hash();
        for (int i = 0; i < 8; ++i) {
            key.push_back(static_cast<uint8_t>((mh_for_hrw >> (i * 8)) & 0xff));
        }
        key.insert(key.end(),
                    loc.prefix_hash().begin(), loc.prefix_hash().end());
        const std::string owner = ring_->Primary(
            std::span<const uint8_t>(key.data(), key.size()));
        if (!owner.empty() && owner != self_node_id_) {
            auto peer = GetPeerStub(owner);
            if (!peer) {
                return {::grpc::StatusCode::UNAVAILABLE,
                         "Reserve forward: peer '" + owner + "' unreachable"};
            }
            const auto fctx = PeerContext(context, list);
            auto status = peer->stub->Reserve(fctx.get(), *request, response);
            if (status.ok() && response->server_handle() != 0) {
                RememberForwardedHandle(response->server_handle(), owner);
                RememberOwner(context, response->server_handle(), request->locator().tenant_id());
                RememberLease(response->server_handle(), ttl);
            }
            return status;
        }
    }

    // Local Reserve. Identity is inside the embedded Locator.
    const uint64_t th = HashTenantBytes16(request->locator().tenant_id());
    const uint64_t mh = request->locator().model_id_hash();
    kv_ctx_t* ctx = GetOrOpenCtx(th, mh);
    if (!ctx) return {::grpc::StatusCode::INTERNAL, "kv_ctx_open_from_hashes failed"};

    kv_locator_t loc{};
    FromProtoLocator(request->locator(), &loc);

    kv_handle_t      h    = 0;
    kv_buffer_desc_t slot{};
    int rc = kv_reserve_ttl(ctx, &loc, request->bytes(), static_cast<uint32_t>(ttl.count()), &h,
                            &slot);
    if (rc != KV_OK) {
        // Phase G-4 — pinned-pool NOMEM is a transient backpressure
        // signal, not a permanent failure. Attach a `retry-after-ms`
        // trailing-metadata hint so clients can back off intelligently
        // instead of either spinning hot or treating it as fatal.
        // 50 ms picks a number well above typical fetch completion
        // latency (bench_fetch p50 ≈ 7.9 ms) so a backed-off retry
        // arrives after at least one slot has typically been freed.
        if (rc == KV_E_NOMEM && context) {
            context->AddTrailingMetadata("retry-after-ms", "50");
        }
        if (rc == KV_E_INVAL) {
            return {::grpc::StatusCode::INVALID_ARGUMENT,
                    "kv_reserve: " + std::to_string(request->bytes()) +
                        " bytes: an entry has at least 1, and at most KVCACHE_MAX_ENTRY_BYTES "
                        "of the node"};
        }
        return ToGrpcStatus(rc, "kv_reserve");
    }

    RememberHandle(h, ctx);
    RememberLease(h, ttl);
    // Phase K-8 — remember (th, mh) alongside the ctx so Seal can
    // publish to the bloom sketch under the same hashes Lookup will
    // probe for. ForgetHandle clears both maps in tandem.
    {
        std::lock_guard<std::mutex> lk(mu_);
        handle_to_hashes_[h] = HandleHashes{th, mh};
    }
    // Phase N-5 — bind the handle to the minting peer's cert CN so
    // Publish / Seal / Release / Fetch on it can verify the caller
    // is the original owner.
    if (tenant_cert_binding_enabled_.load(std::memory_order_relaxed)) {
        RecordHandleCN(h, ClientCertCN(context));
    }
    RememberOwner(context, h, request->locator().tenant_id());
    response->set_server_handle(h);
    response->set_slot_iova(reinterpret_cast<uint64_t>(slot.addr));
    response->set_slot_bytes(slot.len);
    response->set_mr_key(slot.mr_key);

    // Phase M-3 B — best-effort export of the slot MR. The loopback
    // backend only knows about MRs that were registered through its
    // RegisterRegion, so this typically fails for slot.mr_key == 0
    // (pinned tier opened without a register_region callback). When
    // ExportMr fails we leave the descriptor empty; in-process callers
    // ignore it and fall back to slot_iova / mr_key as today.
    if (slot.mr_key != 0) {
        std::size_t need = 0;
        if (kv_export_mr(ctx, slot.mr_key, nullptr, 0, &need) == KV_E_NOMEM
            && need > 0) {
            std::string buf(need, '\0');
            if (kv_export_mr(ctx, slot.mr_key,
                              reinterpret_cast<uint8_t*>(buf.data()),
                              buf.size(), &need) == KV_OK) {
                response->set_remote_mr_descriptor(std::move(buf));
            }
        }
        if (uint64_t at = 0;
            kv_mr_offset(ctx, slot.mr_key, slot.addr, slot.len, &at) == KV_OK) {
            response->set_remote_mr_offset(at);
        }
    }
    return ::grpc::Status::OK;
}

::grpc::Status NodeDataServiceImpl::Write(
    ::grpc::ServerContext*                                context,
    ::grpc::ServerReader<kvcache::proto::WriteRequest>* in,
    kvcache::proto::WriteResponse*                        response) {
    kvcache::proto::WriteRequest m;
    if (!in->Read(&m)) return {::grpc::StatusCode::INVALID_ARGUMENT, "Write: no message"};
    const uint64_t handle = m.server_handle();
    std::optional<uint64_t> list;  // the version that lets the client in
    if (auto s = AdmitHandle(context, handle, &list); !s.ok()) return s;
    const LeaseInUse in_use(this, handle);
    if (const std::string owner = ForwardOwnerForHandle(context, handle);
        !owner.empty() && owner != self_node_id_) {
        auto peer = GetPeerStub(owner);
        if (!peer) return {::grpc::StatusCode::UNAVAILABLE,
                            "Write forward: peer '" + owner + "' down"};
        const auto fctx =
            PeerContext(context, list, std::chrono::system_clock::now() + kPeerBytesTimeout);
        auto out = peer->stub->Write(fctx.get(), response);
        // If the client breaks off, the owner sees that bytes are missing.
        while (out->Write(m) && in->Read(&m)) {}
        out->WritesDone();
        return out->Finish();
    }
    if (!MayUse(context, handle)) {
        return {::grpc::StatusCode::UNAUTHENTICATED, "Write: handle not owned by caller"};
    }
    kv_ctx_t* ctx = CtxForHandle(handle);
    if (!ctx) return {::grpc::StatusCode::FAILED_PRECONDITION, "no ctx"};
    const uint64_t total = m.bytes();
    BytesInUse     bytes(this);
    if (auto s = bytes.ForWrite(handle, total); !s.ok()) return s;
    uint64_t at = 0;
    do {
        if (m.data().size() > total - at) {
            return {::grpc::StatusCode::INVALID_ARGUMENT, "Write: more data than `bytes`"};
        }
        if (int rc = kv_write(ctx, handle, at, m.data().data(), m.data().size()); rc != KV_OK) {
            return ToGrpcStatus(rc, "kv_write");
        }
        at += m.data().size();
    } while (in->Read(&m));
    // The end of the stream alone does not tell: it looks the same when the
    // client has gone.
    if (at < total) {
        return {::grpc::StatusCode::INVALID_ARGUMENT,
                "Write: only " + std::to_string(at) + " of " + std::to_string(total) +
                    " bytes have arrived"};
    }
    if (int rc = kv_publish(ctx, handle, {}, total); rc != KV_OK) {
        return ToGrpcStatus(rc, "kv_publish");
    }
    bytes.AllWritten();
    return ::grpc::Status::OK;
}

::grpc::Status NodeDataServiceImpl::Read(
    ::grpc::ServerContext*                                context,
    const kvcache::proto::ReadRequest*                    request,
    ::grpc::ServerWriter<kvcache::proto::ReadResponse>* out) {
    const uint64_t handle = request->server_handle();
    std::optional<uint64_t> list;
    ::grpc::Status may    = AdmitHandle(context, handle, &list);  // looked at again for each piece
    if (!may.ok()) return may;
    if (const std::string owner = ForwardOwnerForHandle(context, handle);
        !owner.empty() && owner != self_node_id_) {
        auto peer = GetPeerStub(owner);
        if (!peer) return {::grpc::StatusCode::UNAVAILABLE,
                            "Read forward: peer '" + owner + "' down"};
        const auto fctx =
            PeerContext(context, list, std::chrono::system_clock::now() + kPeerBytesTimeout);
        auto                         in = peer->stub->Read(fctx.get(), *request);
        kvcache::proto::ReadResponse m;
        while (in->Read(&m)) {
            may = AdmitHandle(context, handle, &list);
            if (may.ok() && out->Write(m)) continue;
            fctx->TryCancel();  // the client has gone, or gets no more
            break;
        }
        const auto status = in->Finish();
        return may.ok() ? status : may;
    }
    if (!MayUse(context, handle)) {
        return {::grpc::StatusCode::UNAUTHENTICATED, "Read: handle not owned by caller"};
    }
    kv_ctx_t* ctx = CtxForHandle(handle);
    if (!ctx) return {::grpc::StatusCode::FAILED_PRECONDITION, "no ctx"};
    const auto piece = [&](const kvcache::proto::ReadResponse& m) {
        may = AdmitHandle(context, handle, &list);
        return may.ok() && out->Write(m);
    };
    const auto send = [](void* user, const void* data, std::size_t n) -> int {
        auto& to = *static_cast<decltype(piece)*>(user);
        kvcache::proto::ReadResponse m;
        m.set_bytes(n);
        for (std::size_t at = 0; at < n; at += m.data().size()) {
            m.set_data(static_cast<const char*>(data) + at, std::min(kReadPiece, n - at));
            if (!to(m)) return KV_E_TRANSPORT;  // the client has gone, or gets no more
            m.clear_bytes();
        }
        return KV_OK;
    };
    const auto status = ToGrpcStatus(kv_read(ctx, handle, send, const_cast<void*>(static_cast<const void*>(&piece))), "kv_read");
    return may.ok() ? status : may;
}

::grpc::Status NodeDataServiceImpl::Publish(
    ::grpc::ServerContext* context,
    const kvcache::proto::PublishRequest* request,
    kvcache::proto::PublishResponse*      response) {
    std::optional<uint64_t> list;
    if (auto s = AdmitHandle(context, request->server_handle(), &list); !s.ok()) return s;
    const LeaseInUse in_use(this, request->server_handle());
    // Phase Q-2 — if this handle was minted on a peer via a forwarded
    // Reserve, route Publish to the same peer.
    if (const std::string owner =
            ForwardOwnerForHandle(context, request->server_handle());
        !owner.empty() && owner != self_node_id_) {
        auto peer = GetPeerStub(owner);
        if (!peer) return {::grpc::StatusCode::UNAVAILABLE,
                            "Publish forward: peer '" + owner + "' down"};
        const auto fctx = PeerContext(context, list);
        return peer->stub->Publish(fctx.get(), *request, response);
    }
    // Phase N-5 — verify handle ownership for direct calls.
    if (tenant_cert_binding_enabled_.load(std::memory_order_relaxed) &&
        !FromPeer(context) &&
        !CheckHandleOwnership(request->server_handle(),
                               ClientCertCN(context))) {
        return {::grpc::StatusCode::UNAUTHENTICATED,
                 "Publish: handle not owned by caller"};
    }
    kv_ctx_t* ctx = CtxForHandle(request->server_handle());
    if (!ctx) return {::grpc::StatusCode::FAILED_PRECONDITION, "no ctx"};
    {
        std::lock_guard<std::mutex> lk(lease_mu_);
        auto it = leases_.find(request->server_handle());
        if (it != leases_.end()) {
            if (auto s = AllThere(it->second); !s.ok()) return s;
        }
    }
    // Send an empty buffer descriptor since the caller has already
    // written into the previously-reserved slot.
    kv_buffer_desc_t empty{};
    int rc = kv_publish(ctx, request->server_handle(), empty,
                          request->watermark());
    if (rc != KV_OK) return ToGrpcStatus(rc, "kv_publish");
    response->set_queue_position(0);  // backpressure metric — Phase M-2
    return ::grpc::Status::OK;
}

::grpc::Status NodeDataServiceImpl::Fetch(
    ::grpc::ServerContext* context,
    const kvcache::proto::FetchRequest* request,
    kvcache::proto::FetchResponse*      response) {
    std::optional<uint64_t> list;
    if (auto s = AdmitHandle(context, request->server_handle(), &list); !s.ok()) return s;
    if (const std::string owner =
            ForwardOwnerForHandle(context, request->server_handle());
        !owner.empty() && owner != self_node_id_) {
        auto peer = GetPeerStub(owner);
        if (!peer) return {::grpc::StatusCode::UNAVAILABLE,
                            "Fetch forward: peer '" + owner + "' down"};
        const auto fctx = PeerContext(context, list);
        return peer->stub->Fetch(fctx.get(), *request, response);
    }
    // Phase N-5 — verify handle ownership for direct calls.
    if (tenant_cert_binding_enabled_.load(std::memory_order_relaxed) &&
        !FromPeer(context) &&
        !CheckHandleOwnership(request->server_handle(),
                               ClientCertCN(context))) {
        return {::grpc::StatusCode::UNAUTHENTICATED,
                 "Fetch: handle not owned by caller"};
    }
    kv_ctx_t* ctx = CtxForHandle(request->server_handle());
    if (!ctx) return {::grpc::StatusCode::FAILED_PRECONDITION, "no ctx"};
    kv_buffer_desc_t dst{};
    dst.len      = request->dst_bytes();
    dst.mem_type = 0;  // KV_MEM_HOST

    // The client says where it wants the bytes. That must be in its own
    // process: in this one, they would replace something of another client.
    struct Imported {
        kv_ctx_t* ctx;
        uint32_t  key = 0;
        ~Imported() { if (key != 0) kv_forget_remote_mr(ctx, key); }
    } imported{ctx};
    const std::string& rmd = request->dst_remote_mr_descriptor();
    if (rmd.empty()) {
        return {::grpc::StatusCode::INVALID_ARGUMENT,
                "Fetch: dst_remote_mr_descriptor is missing"};
    }
    int rc = kv_import_remote_mr(ctx, reinterpret_cast<const uint8_t*>(rmd.data()),
                                 rmd.size(), &imported.key);
    if (rc != KV_OK) return ToGrpcStatus(rc, "kv_import_remote_mr");
    if (!kv_is_remote_mr(ctx, imported.key)) {
        return {::grpc::StatusCode::INVALID_ARGUMENT,
                "Fetch: dst_remote_mr_descriptor describes memory of this node"};
    }
    dst.mr_key = imported.key;

    // The proto carries `repeated Range ranges`; the C ABI takes a flat
    // C array. We translate them 1:1 — empty list means "whole prefix".
    std::vector<kv_range_t> ranges;
    ranges.reserve(request->ranges_size());
    for (const auto& r : request->ranges()) {
        kv_range_t out{};
        out.layer_start = static_cast<uint16_t>(r.layer_start());
        out.layer_count = static_cast<uint16_t>(r.layer_count());
        out.head_start  = static_cast<uint16_t>(r.head_start());
        out.head_count  = static_cast<uint16_t>(r.head_count());
        out.token_start = r.token_start();
        out.token_count = r.token_count();
        ranges.push_back(out);
    }
    kv_completion_t cid = 0;
    rc = kv_fetch(ctx, request->server_handle(),
                        ranges.empty() ? nullptr : ranges.data(),
                        ranges.size(), dst, &cid);
    if (rc != KV_OK) return ToGrpcStatus(rc, "kv_fetch");
    rc = kv_wait(ctx, cid, 5000);
    if (rc != KV_OK) return ToGrpcStatus(rc, "kv_wait");
    response->set_completion_id(cid);
    return ::grpc::Status::OK;
}

::grpc::Status NodeDataServiceImpl::Seal(
    ::grpc::ServerContext* context,
    const kvcache::proto::SealRequest* request,
    kvcache::proto::SealResponse*      response) {
    std::optional<uint64_t> list;
    if (auto s = AdmitHandle(context, request->server_handle(), &list); !s.ok()) return s;
    const LeaseInUse in_use(this, request->server_handle());
    if (const std::string owner =
            ForwardOwnerForHandle(context, request->server_handle());
        !owner.empty() && owner != self_node_id_) {
        auto peer = GetPeerStub(owner);
        if (!peer) return {::grpc::StatusCode::UNAVAILABLE,
                            "Seal forward: peer '" + owner + "' down"};
        const auto fctx = PeerContext(context, list);
        auto status = peer->stub->Seal(fctx.get(), *request, response);
        if (status.ok()) ForgetForwardedHandle(request->server_handle());
        return status;
    }
    // Phase N-5 — verify handle ownership for direct calls.
    if (tenant_cert_binding_enabled_.load(std::memory_order_relaxed) &&
        !FromPeer(context) &&
        !CheckHandleOwnership(request->server_handle(),
                               ClientCertCN(context))) {
        return {::grpc::StatusCode::UNAUTHENTICATED,
                 "Seal: handle not owned by caller"};
    }
    kv_ctx_t* ctx = CtxForHandle(request->server_handle());
    if (!ctx) return {::grpc::StatusCode::FAILED_PRECONDITION, "no ctx"};
    BytesInUse bytes(this);
    if (auto s = bytes.ForSeal(request->server_handle()); !s.ok()) return s;
    // Phase M-2: the proto now carries the token list. We forward it
    // straight to kv_seal as the ART path source — same shape every
    // Python adapter uses via its connector layer.
    std::vector<uint32_t> tokens(request->tokens().begin(),
                                   request->tokens().end());
    int rc = kv_seal(ctx, request->server_handle(),
                       tokens.empty() ? nullptr : tokens.data(),
                       tokens.size());
    if (rc != KV_OK) return ToGrpcStatus(rc, "kv_seal");

    // Phase K-8 — publish the just-sealed chunk into our bloom sketch
    // under the same (tenant_hash, model_hash) Reserve resolved, so
    // peers consulting K-6 see a positive Maybehas for this prefix.
    // Best-effort: the publisher is optional; the sketch entry never
    // gates correctness.
    if (publisher_ && !tokens.empty()) {
        HandleHashes hh{0, 0};
        bool found = false;
        {
            std::lock_guard<std::mutex> lk(mu_);
            auto it = handle_to_hashes_.find(request->server_handle());
            if (it != handle_to_hashes_.end()) {
                hh = it->second;
                found = true;
            }
        }
        if (found) {
            publisher_->AddTokens(hh.tenant_hash, hh.model_hash,
                                    tokens.data(), tokens.size());
        }
    }
    ForgetHandle(request->server_handle());  // sealing ended it
    response->mutable_locator();  // empty Locator; Phase H-3 fills in if needed
    return ::grpc::Status::OK;
}

::grpc::Status NodeDataServiceImpl::Release(
    ::grpc::ServerContext* context,
    const kvcache::proto::ReleaseRequest* request,
    kvcache::proto::ReleaseResponse*      response) {
    std::optional<uint64_t> list;
    if (auto s = AdmitHandle(context, request->server_handle(), &list, /*to_release=*/true); !s.ok()) return s;
    if (const std::string owner =
            ForwardOwnerForHandle(context, request->server_handle());
        !owner.empty() && owner != self_node_id_) {
        auto peer = GetPeerStub(owner);
        if (!peer) return {::grpc::StatusCode::UNAVAILABLE,
                            "Release forward: peer '" + owner + "' down"};
        const auto fctx = PeerContext(context, list);
        auto status = peer->stub->Release(fctx.get(), *request, response);
        if (status.ok()) ForgetForwardedHandle(request->server_handle());
        return status;
    }
    // Phase N-5 — verify handle ownership for direct calls.
    if (tenant_cert_binding_enabled_.load(std::memory_order_relaxed) &&
        !FromPeer(context) &&
        !CheckHandleOwnership(request->server_handle(),
                               ClientCertCN(context))) {
        return {::grpc::StatusCode::UNAUTHENTICATED,
                 "Release: handle not owned by caller"};
    }
    kv_ctx_t* ctx = CtxForHandle(request->server_handle());
    if (!ctx) return {::grpc::StatusCode::FAILED_PRECONDITION, "no ctx"};
    int rc = kv_release(ctx, request->server_handle());
    if (rc != KV_OK) return ToGrpcStatus(rc, "kv_release");
    ForgetHandle(request->server_handle());
    return ::grpc::Status::OK;
}

// ---- ReplicaFetch (Phase A11 / A9 DR warm-standby) --------------------
//
// Internal-only RPC: a standby node pulls the sealed chunk (chunk_path +
// bytes) for a given locator from this primary. The A11 gate requires the
// calling peer to be a verified internal cluster workload. Transport
// errors are surfaced as gRPC status; an application-level miss is
// KV_E_NOT_FOUND in the response body with transport status OK.

::grpc::Status NodeDataServiceImpl::ReplicaFetch(
    ::grpc::ServerContext* context,
    const kvcache::proto::ReplicaFetchRequest* request,
    kvcache::proto::ReplicaFetchResponse*      response) {

    // Phase A11 — internal-peer gate.
    // If a test-injectable verifier is installed, use it; otherwise fall
    // back to the real mTLS SPIFFE check via ClientCertInfo +
    // MtlsRegistry::VerifyInternalPeer with an empty trust-domain
    // constraint (any well-formed workload SVID is accepted).
    bool is_internal = false;
    if (internal_peer_verifier_) {
        is_internal = internal_peer_verifier_(context);
    } else {
        const security::CertInfo cert = ClientCertInfo(context);
        is_internal = security::MtlsRegistry::VerifyInternalPeer(
            cert, /*required_trust_domain=*/{}).has_value();
    }
    if (!is_internal) {
        return {::grpc::StatusCode::PERMISSION_DENIED,
                "ReplicaFetch requires a verified internal workload peer"};
    }

    // Convert the proto Locator to the C struct.
    kv_locator_t loc{};
    FromProtoLocator(request->locator(), &loc);

    // Delegate to the injectable ReplicaFetch backend.
    // In production the caller installs a backend over HeadlessNode::Active().
    // HeadlessNode C++ symbols have hidden visibility in libkvcache, so the
    // service library does not reference them directly — the backend is the seam.
    if (!replica_fetch_fn_) {
        return {::grpc::StatusCode::INTERNAL,
                "ReplicaFetch: no backend installed — call SetReplicaFetchBackend()"};
    }

    ReplicaChunk rc;
    int rv = replica_fetch_fn_(loc, &rc);
    response->set_status(rv);
    if (rv == KV_OK) {
        // chunk_path: each ChunkHash is exactly 8 bytes.
        for (const auto& h : rc.chunk_path) {
            response->add_chunk_path(
                std::string(reinterpret_cast<const char*>(h.data()), h.size()));
        }
        response->set_data(
            std::string(rc.bytes.begin(), rc.bytes.end()));
    }
    return ::grpc::Status::OK;
}

// ---- Subscribe streaming (Phase M-2) -----------------------------------
//
// The C ABI's kv_subscribe_events drives a per-ctx poller thread that
// fires our callback for each Add / Evict / Promote / Demote event the
// HeadlessNode publishes. We bridge that into the gRPC stream by
// shoving every event onto a thread-safe queue and letting the RPC
// thread drain it via ServerWriter::Write. The RPC stays in this
// function until the client cancels or the writer fails; on exit we
// always unsubscribe (idempotent).

namespace {

// Bridge state for the duration of one Subscribe RPC. The callback
// fires on the poller thread inside the kv_ctx_t; the gRPC thread
// reads from this queue and writes to the wire.
struct SubBridge {
    std::mutex                              mu;
    std::condition_variable                 cv;
    std::deque<kvcache::proto::Event>       queue;
    bool                                    closed = false;

    void Push(const kv_event_t* in) {
        kvcache::proto::Event ev;
        // Map the C ABI's int32_t enum to proto's EventType.
        switch (in->type) {
            case KV_EVENT_ADD:     ev.set_type(kvcache::proto::EVENT_ADD); break;
            case KV_EVENT_EVICT:   ev.set_type(kvcache::proto::EVENT_EVICT); break;
            case KV_EVENT_PROMOTE: ev.set_type(kvcache::proto::EVENT_PROMOTE); break;
            case KV_EVENT_DEMOTE:  ev.set_type(kvcache::proto::EVENT_DEMOTE); break;
            default:               ev.set_type(kvcache::proto::EVENT_UNSPECIFIED);
        }
        ev.set_epoch(in->epoch);
        // Skip Locator / Tier for the MVP — proto Event carries them
        // but the gRPC test only needs type + epoch to verify the
        // path works. Full mapping is mechanical and lands when a
        // consumer actually reads those fields.
        std::lock_guard<std::mutex> lk(mu);
        queue.push_back(std::move(ev));
        cv.notify_one();
    }

    // Block until an event arrives or the bridge is closed.
    // Returns false on close (no event was produced).
    bool Pop(kvcache::proto::Event* out,
             std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lk(mu);
        if (!cv.wait_for(lk, timeout,
                          [&] { return closed || !queue.empty(); })) {
            return false;  // timeout
        }
        if (queue.empty()) return false;  // closed
        *out = std::move(queue.front());
        queue.pop_front();
        return true;
    }

    void Close() {
        std::lock_guard<std::mutex> lk(mu);
        closed = true;
        cv.notify_all();
    }
};

void SubBridgeCallback(const kv_event_t* event, void* user) {
    static_cast<SubBridge*>(user)->Push(event);
}

}  // namespace

::grpc::Status NodeDataServiceImpl::Subscribe(
    ::grpc::ServerContext* context,
    const kvcache::proto::SubscribeRequest* /*request*/,
    ::grpc::ServerWriter<kvcache::proto::Event>* writer) {
    if (gate_ && !IsNode(context)) {
        return {::grpc::StatusCode::PERMISSION_DENIED,
                "Subscribe: these events are about the entries of all tenants"};
    }
    // Subscribe carries only tenant_id (no model); we use the bootstrap
    // default ctx since HeadlessNode events are process-wide anyway.
    kv_ctx_t* ctx = default_ctx_;
    if (!ctx) return {::grpc::StatusCode::FAILED_PRECONDITION, "no ctx"};

    SubBridge bridge;
    const int rc = kv_subscribe_events(ctx, &SubBridgeCallback, &bridge);
    if (rc != KV_OK) return ToGrpcStatus(rc, "kv_subscribe_events");

    // Loop until the client cancels (or Write fails). We poll with a
    // small timeout so we can spot context cancellation responsively.
    while (!context->IsCancelled()) {
        kvcache::proto::Event ev;
        if (!bridge.Pop(&ev, std::chrono::milliseconds(100))) {
            continue;  // timeout — check cancellation, then loop
        }
        if (!writer->Write(ev)) break;  // client disconnected
    }
    bridge.Close();
    kv_unsubscribe_events(ctx);
    return ::grpc::Status::OK;
}

}  // namespace kvcache::node::grpc_server
