// AgentStateServiceImpl — see agent_state_service.h.
#include "session/agent_state_service.h"

#include <utility>
#include <vector>

#include "grpc/refusal.h"
#include "security/identity_check.h"
#include "security/mtls.h"
#include "session/random_id.h"
#include "session/session_keys.h"

namespace kvcache::node::session {

namespace {

using ::grpc::Status;
using ::grpc::StatusCode;

// The client certificate as the mTLS layer sees it; same extraction as the
// NodeData service so both resolve the same tenant for the same cert.
security::CertInfo ClientCertInfo(::grpc::ServerContext* ctx) {
    security::CertInfo info;
    auto ac = ctx->auth_context();
    if (!ac) return info;
    if (auto cn = ac->FindPropertyValues("x509_common_name"); !cn.empty()) {
        info.cn.assign(cn.front().data(), cn.front().size());
    }
    for (const auto& san : ac->FindPropertyValues("x509_subject_alternative_name")) {
        std::string v(san.data(), san.size());
        if (v.rfind("spiffe://", 0) == 0) {
            if (!info.spiffe_id) info.spiffe_id = v;
            info.uri_sans.push_back(std::move(v));
        }
    }
    return info;
}

Status Invalid(const std::string& msg) { return {StatusCode::INVALID_ARGUMENT, msg}; }

Status Internal(const std::string& what, const std::string& err) {
    return {StatusCode::INTERNAL, what + ": " + err};
}

// For programs, which should not have to read the message.
constexpr char kReason[] = "agentstate-reason";
constexpr char kStore[]  = "agentstate-store";

Status ToStatus(::grpc::ServerContext* ctx, const std::string& what, const Answer& a) {
    const auto refuse = [&](StatusCode code, const char* reason) {
        ctx->AddTrailingMetadata(kReason, reason);
        return Status(code, what + ": " + a.why);
    };
    switch (a.reason) {
        case Reason::kNone:           return Status::OK;
        case Reason::kConflict:       return refuse(StatusCode::ABORTED, "conflict");
        case Reason::kStaleWriter:    return refuse(StatusCode::FAILED_PRECONDITION, "stale-writer");
        case Reason::kNumberGap:      return refuse(StatusCode::FAILED_PRECONDITION, "number-gap");
        case Reason::kContentDiffers: return refuse(StatusCode::FAILED_PRECONDITION, "content-differs");
        case Reason::kOtherStore:     return refuse(StatusCode::FAILED_PRECONDITION, "other-store");
        case Reason::kOldFormat:      return refuse(StatusCode::FAILED_PRECONDITION, "old-format");
        case Reason::kUnknownOutcome: return refuse(StatusCode::INTERNAL, "unknown-outcome");
        case Reason::kNotEmpty:       return {StatusCode::FAILED_PRECONDITION, a.why};
        case Reason::kDamaged:        return {StatusCode::DATA_LOSS, what + ": " + a.why};
    }
    return Internal(what, "a receipt has a reason that this version does not know");
}

}  // namespace

AgentStateServiceImpl::AgentStateServiceImpl(const StateDir& state)
    : store_(state.store.get()), sessions_(state.sessions.get()), blobs_(state.blobs.get()),
      deleted_(state.deleted.get()), store_id_(state.store_id) {}

void AgentStateServiceImpl::EnableCertTenant(const security::MtlsRegistry* registry) {
    registry_ = registry;
    cert_tenant_.store(true, std::memory_order_release);
}

Status AgentStateServiceImpl::Enter(Ctx* ctx, const std::string& requested, std::string* tenant) const {
    if (auto st = ResolveTenant(ctx, requested, tenant); !st.ok()) return st;
    const auto [from, to] = ctx->client_metadata().equal_range(kStore);
    for (auto it = from; it != to; ++it) {
        if (std::string_view(it->second.data(), it->second.size()) != store_id_) {
            return ToStatus(ctx, "agentstate-store", {Reason::kOtherStore, "this is another store than the one that the client knows"});
        }
    }
    return Status::OK;
}

template <class Request>
Status AgentStateServiceImpl::EnterSession(Ctx* ctx, const Request& req, SessionName* s, WriteId* id) const {
    if (auto st = Enter(ctx, req.tenant(), &s->tenant); !st.ok()) return st;
    if (req.session().empty()) return Invalid("session is required");
    s->session = req.session();
    if constexpr (requires { req.writer(); }) {
        if (req.writer().empty() != (req.number() == 0)) return Invalid("writer and number go together");
        if (!req.writer().empty() && ctx->client_metadata().count(kStore) == 0) {
            return Invalid("a request of a writer needs the metadata agentstate-store");
        }
        *id = {req.writer(), req.number()};
    }
    return Status::OK;
}

Status AgentStateServiceImpl::ResolveTenant(Ctx* ctx, const std::string& requested,
                                            std::string* tenant) const {
    if (cert_tenant_.load(std::memory_order_acquire)) {
        const auto cert      = ClientCertInfo(ctx);
        auto       from_cert = security::MtlsRegistry::ResolveTenant(cert, registry_);
        const bool refused   = !from_cert || from_cert->empty() || (!requested.empty() && requested != *from_cert);
        if (identity_check_) {
            identity_check_->Record(security::IdentityCheck::Api::kSession, cert, requested,
                                    refused ? std::nullopt : from_cert);
        }
        if (gate_) return ByList(ctx, requested, tenant);
        if (!from_cert || from_cert->empty()) {
            return {StatusCode::UNAUTHENTICATED, "client certificate carries no tenant identity"};
        }
        if (refused) {
            return {StatusCode::PERMISSION_DENIED,
                    "request tenant '" + requested + "' does not match the client certificate"};
        }
        *tenant = *from_cert;
        return Status::OK;
    }
    if (gate_) return ByList(ctx, requested, tenant);
    if (requested.empty()) return Invalid("tenant is required");
    *tenant = requested;
    return Status::OK;
}

Status AgentStateServiceImpl::ByList(Ctx* ctx, const std::string& requested, std::string* tenant) const {
    auto d = gate_->Decide(ClientCertInfo(ctx), requested);
    if (auto st = grpc_server::Refusal(d); !st.ok()) return st;
    *tenant = std::move(d.data);
    return Status::OK;
}

Status AgentStateServiceImpl::MayGoOn(Ctx* ctx, const std::string& requested,
                                      const std::string& tenant) const {
    if (!gate_) return Status::OK;
    std::string now;
    if (auto st = ByList(ctx, requested, &now); !st.ok()) return st;
    if (now != tenant) return {StatusCode::ABORTED, "the tenant got other data during this call"};
    return Status::OK;
}

// ---- Items ----------------------------------------------------------------

Status AgentStateServiceImpl::OpenWriter(Ctx* ctx, const asv1::OpenWriterRequest* req,
                                         asv1::OpenWriterResponse* resp) {
    SessionName s;
    if (auto st = EnterSession(ctx, *req, &s); !st.ok()) return st;
    uint64_t   generation = 0;
    const auto a          = sessions_->OpenWriter(s, resp->mutable_writer(), &generation);
    if (!a.ok()) return ToStatus(ctx, "open writer", a);
    resp->set_store(store_id_);
    resp->set_generation(generation);
    return Status::OK;
}

Status AgentStateServiceImpl::GetSession(Ctx* ctx, const asv1::GetSessionRequest* req,
                                         asv1::GetSessionResponse* resp) {
    SessionName s;
    if (auto st = EnterSession(ctx, *req, &s); !st.ok()) return st;
    SessionInfo info;
    if (const auto a = sessions_->Get(s, &info); !a.ok()) return ToStatus(ctx, "get session", a);
    resp->set_exists(info.exists);
    resp->set_store(store_id_);
    resp->set_generation(info.generation);
    resp->set_last_seq(info.last_seq);
    return Status::OK;
}

Status AgentStateServiceImpl::AppendItems(Ctx* ctx, const asv1::AppendItemsRequest* req,
                                          asv1::AppendItemsResponse* resp) {
    SessionName s;
    WriteId     id;
    if (auto st = EnterSession(ctx, *req, &s, &id); !st.ok()) return st;
    for (const auto& item : req->items()) {
        if (item.size() > kMaxValueBytes) return Invalid("item exceeds 4 MiB");
    }
    uint64_t next_seq = 0;
    const auto a = sessions_->Append(s, {req->items().begin(), req->items().end()}, id, &next_seq);
    resp->set_next_seq(next_seq);
    return ToStatus(ctx, "append", a);
}

Status AgentStateServiceImpl::GetItems(Ctx* ctx, const asv1::GetItemsRequest* req,
                                       asv1::GetItemsResponse* resp) {
    SessionName s;
    if (auto st = EnterSession(ctx, *req, &s); !st.ok()) return st;
    ItemPage page;
    if (const auto a = sessions_->Items(s, req->limit(), req->before_seq(), &page); !a.ok()) {
        return ToStatus(ctx, "get items", a);
    }
    if (!page.seqs.empty()) resp->set_first_seq(page.seqs[0]);
    resp->set_has_more(page.has_more);
    for (auto& item : page.items) resp->add_items(std::move(item));
    if (page.generation != 0) {
        resp->set_generation(page.generation);
        resp->mutable_seqs()->Add(page.seqs.begin(), page.seqs.end());
    }
    return Status::OK;
}

Status AgentStateServiceImpl::PopItem(Ctx* ctx, const asv1::PopItemRequest* req,
                                      asv1::PopItemResponse* resp) {
    SessionName s;
    WriteId     id;
    if (auto st = EnterSession(ctx, *req, &s, &id); !st.ok()) return st;
    // Its receipt would have to keep the item, for the case that this answer is lost.
    if (id.given() && req->expect_seq() == 0) return Invalid("a pop with a writer needs expect_seq");
    Popped popped;
    if (const auto a = sessions_->Pop(s, req->expect_seq(), id, &popped); !a.ok()) return ToStatus(ctx, "pop", a);
    resp->set_found(popped.found);
    resp->set_seq(popped.seq);
    resp->set_item(std::move(popped.item));
    return Status::OK;
}

Status AgentStateServiceImpl::ClearSession(Ctx* ctx, const asv1::ClearSessionRequest* req,
                                           asv1::ClearSessionResponse* resp) {
    SessionName s;
    WriteId     id;
    if (auto st = EnterSession(ctx, *req, &s, &id); !st.ok()) return st;
    Cleared cleared;
    if (const auto a = sessions_->Clear(s, req->expect_generation(), id, &cleared); !a.ok()) {
        return ToStatus(ctx, "clear", a);
    }
    resp->set_removed(cleared.removed);
    resp->set_generation(cleared.generation);
    return Status::OK;
}

Status AgentStateServiceImpl::ForkSession(Ctx* ctx, const asv1::ForkSessionRequest* req,
                                          asv1::ForkSessionResponse* resp) {
    std::string tenant;
    if (auto st = Enter(ctx, req->tenant(), &tenant); !st.ok()) return st;
    if (req->source().empty() || req->target().empty()) {
        return Invalid("source and target are required");
    }
    if (req->source() == req->target()) return Invalid("source and target must differ");
    uint64_t copied = 0;
    if (const auto a = sessions_->Fork({tenant, req->source()}, {tenant, req->target()}, &copied); !a.ok()) {
        return ToStatus(ctx, "fork", a);
    }
    resp->set_copied(copied);
    return Status::OK;
}

// ---- Records --------------------------------------------------------------

Status AgentStateServiceImpl::WriteRecords(Ctx* ctx, const asv1::WriteRecordsRequest* req,
                                           asv1::WriteRecordsResponse*) {
    std::string tenant;
    if (auto st = Enter(ctx, req->tenant(), &tenant); !st.ok()) return st;
    std::vector<Mutation> batch;
    batch.reserve(req->puts_size() + req->deletes_size());
    for (const auto& r : req->puts()) {
        if (r.key().empty()) return Invalid("record key is required");
        if (r.value().size() > kMaxValueBytes) return Invalid("record value exceeds 4 MiB");
        batch.push_back({Mutation::kPut, EncodeKey(tenant, 'R', r.key()), r.value()});
    }
    for (const auto& k : req->deletes()) {
        batch.push_back({Mutation::kDel, EncodeKey(tenant, 'R', k), {}});
    }
    std::string err;
    if (!store_->Apply(batch, &err)) return Internal("write", err);
    return Status::OK;
}

Status AgentStateServiceImpl::GetRecords(Ctx* ctx, const asv1::GetRecordsRequest* req,
                                         asv1::GetRecordsResponse* resp) {
    std::string tenant;
    if (auto st = Enter(ctx, req->tenant(), &tenant); !st.ok()) return st;
    for (const auto& k : req->keys()) {
        if (auto v = store_->Get(EncodeKey(tenant, 'R', k))) {
            auto* r = resp->add_found();
            r->set_key(k);
            r->set_value(std::move(*v));
        }
    }
    return Status::OK;
}

Status AgentStateServiceImpl::ScanRecords(Ctx* ctx, const asv1::ScanRecordsRequest* req,
                                          asv1::ScanRecordsResponse* resp) {
    std::string tenant;
    if (auto st = Enter(ctx, req->tenant(), &tenant); !st.ok()) return st;
    const std::string base = EncodeKey(tenant, 'R', "");
    ScanOptions o;
    o.prefix = base + req->prefix();
    if (!req->start_after().empty()) o.start_after = base + req->start_after();
    if (!req->end_before().empty()) o.end_before = base + req->end_before();
    o.limit     = req->limit() == 0 || req->limit() > kMaxScanPage ? kMaxScanPage : req->limit();
    o.max_bytes = kMaxPageBytes;
    o.reverse   = req->reverse();
    bool more = false;
    for (auto& kv : store_->Scan(o, &more)) {
        auto* r = resp->add_records();
        r->set_key(kv.key.substr(base.size()));
        r->set_value(std::move(kv.value));
    }
    resp->set_has_more(more);
    return Status::OK;
}

Status AgentStateServiceImpl::DeleteRecordPrefix(Ctx* ctx,
                                                 const asv1::DeleteRecordPrefixRequest* req,
                                                 asv1::DeleteRecordPrefixResponse* resp) {
    std::string tenant;
    if (auto st = Enter(ctx, req->tenant(), &tenant); !st.ok()) return st;
    std::string err;
    const std::size_t n = store_->DeletePrefix(EncodeKey(tenant, 'R', req->prefix()), &err);
    if (!err.empty()) return Internal("delete", err);
    resp->set_removed(n);
    return Status::OK;
}

// ---- Blobs ----------------------------------------------------------------

namespace {

static_assert(AgentStateServiceImpl::kMaxBlobNameBytes + AgentStateServiceImpl::kMaxBlobVersionBytes <= BlobStore::kMaxNameBytes);

Status BlobStatus(::grpc::ServerContext* ctx, const std::string& what, BlobResult r, const std::string& err) {
    return r == BlobResult::kDamaged ? ToStatus(ctx, what, {Reason::kDamaged, err}) : Internal(what, err);
}

}  // namespace

Status AgentStateServiceImpl::EnterBlob(Ctx* ctx, const std::string& requested, const std::string& name,
                                        bool conditions, std::string* tenant) const {
    if (auto st = Enter(ctx, requested, tenant); !st.ok()) return st;
    if (!deleted_) return conditions ? ToStatus(ctx, "blob", OldFormat()) : Status::OK;
    if (!name.empty() && name[0] == '\0') return Invalid("the names of blobs that begin with a zero byte are for the node itself");
    if (tenant->size() + name.size() > kMaxBlobNameBytes) return Invalid("the name of the blob is too long");
    return Status::OK;
}

Status AgentStateServiceImpl::NotChanged(Ctx* ctx, const std::string& what, CommitResult result,
                                         const std::string& tenant, const std::string& name, const Expect& expect,
                                         const std::string& err) const {
    if (result == CommitResult::kUnknown) return ToStatus(ctx, what, {Reason::kUnknownOutcome, err});
    BlobInfo info;
    if (expect.kind == Expect::kVersion && blobs_->Stat(tenant, name, &info, nullptr) == BlobResult::kDone && info.version.empty()) {
        return ToStatus(ctx, what, {Reason::kOldFormat, "the blob was written by format 1 and has no version. Store it again first"});
    }
    return ToStatus(ctx, what, {Reason::kConflict, err.empty() ? "the blob is not as the request expects it" : err});
}

Status AgentStateServiceImpl::PutBlob(Ctx* ctx, ::grpc::ServerReader<asv1::PutBlobChunk>* reader,
                                      asv1::PutBlobResponse* resp) {
    asv1::PutBlobChunk chunk;
    if (!reader->Read(&chunk)) return Invalid("empty blob stream");
    std::string tenant;
    const std::string requested = chunk.tenant(), name = chunk.name();
    const bool        absent = chunk.absent_since() != 0, replaces = !chunk.expect_version().empty();
    if (auto st = EnterBlob(ctx, requested, name, absent || replaces || !chunk.version().empty(), &tenant); !st.ok()) return st;
    if (name.empty()) return Invalid("blob name is required");
    if (chunk.version().size() > kMaxBlobVersionBytes) return Invalid("the version is longer than 256 bytes");
    if (absent && replaces) return Invalid("expect_version and absent_since exclude each other");
    if (absent && ctx->client_metadata().count(kStore) == 0) return Invalid("absent_since needs the metadata agentstate-store");
    Expect expect;
    if (absent) expect = {Expect::kAbsentSince, "", chunk.absent_since()};
    if (replaces) expect = {Expect::kVersion, chunk.expect_version()};
    std::string       err;
    const std::string version = !deleted_ ? "" : chunk.version().empty() ? RandomId() : chunk.version();
    auto w = blobs_->Create(tenant, name, version, expect, &err);
    if (!w) return Internal("create blob", err);
    uint64_t size = 0;
    do {
        if (!w->Write(chunk.data().data(), chunk.data().size(), &err)) {
            const bool too_big = size + chunk.data().size() > BlobStore::kMaxBlobBytes;
            return {too_big ? StatusCode::INVALID_ARGUMENT : StatusCode::INTERNAL, err};
        }
        size += chunk.data().size();
    } while (reader->Read(&chunk));
    if (ctx->IsCancelled()) return {StatusCode::CANCELLED, "client cancelled the upload"};
    if (auto st = MayGoOn(ctx, requested, tenant); !st.ok()) return st;
    if (const auto done = w->Commit(&err); done != CommitResult::kDone) {
        return NotChanged(ctx, "commit blob", done, tenant, name, expect, err);
    }
    resp->set_size(size);
    resp->set_version(version);
    return Status::OK;
}

Status AgentStateServiceImpl::GetBlob(Ctx* ctx, const asv1::GetBlobRequest* req,
                                      ::grpc::ServerWriter<asv1::BlobChunk>* writer) {
    std::string tenant;
    if (auto st = EnterBlob(ctx, req->tenant(), req->name(), false, &tenant); !st.ok()) return st;
    if (req->name().empty()) return Invalid("blob name is required");
    std::string err;
    asv1::BlobChunk chunk;
    BlobInfo        info;
    Status          may   = Status::OK;
    bool            first = true;
    const auto result = blobs_->Read(
        tenant, req->name(), &info,
        [&](const char* p, std::size_t n) {
            may = MayGoOn(ctx, req->tenant(), tenant);
            if (!may.ok()) return false;
            chunk.set_data(p, n);
            chunk.set_version(std::exchange(first, false) ? info.version : "");
            return writer->Write(chunk);
        },
        &err);
    if (!may.ok()) return may;
    if (result == BlobResult::kNotFound) return {StatusCode::NOT_FOUND, "no such blob"};
    if (result != BlobResult::kDone) return BlobStatus(ctx, "read blob", result, err);
    if (first && !info.version.empty()) {
        chunk.set_version(info.version);
        writer->Write(chunk);
    }
    return Status::OK;
}

Status AgentStateServiceImpl::StatBlob(Ctx* ctx, const asv1::StatBlobRequest* req,
                                       asv1::StatBlobResponse* resp) {
    std::string tenant;
    if (auto st = EnterBlob(ctx, req->tenant(), req->name(), false, &tenant); !st.ok()) return st;
    std::string err;
    BlobInfo    info;
    const auto  result = blobs_->Stat(tenant, req->name(), &info, &err);
    if (result == BlobResult::kNotFound) {
        // After the look at the blob: a delete counts before its blob goes.
        if (const auto count = deleted_ ? deleted_->Count(tenant, &err) : std::optional<uint64_t>(0)) {
            resp->set_absent_since(*count);
        } else {
            return ToStatus(ctx, "stat blob", {Reason::kDamaged, err});
        }
        return Status::OK;
    }
    if (result != BlobResult::kDone) return BlobStatus(ctx, "stat blob", result, err);
    resp->set_exists(true);
    resp->set_size(info.size);
    resp->set_version(info.version);
    resp->set_unchecked(!info.checked);
    return Status::OK;
}

Status AgentStateServiceImpl::DeleteBlob(Ctx* ctx, const asv1::DeleteBlobRequest* req,
                                         asv1::DeleteBlobResponse* resp) {
    std::string tenant;
    const bool  conditional = !req->expect_version().empty();
    if (auto st = EnterBlob(ctx, req->tenant(), req->name(), conditional, &tenant); !st.ok()) return st;
    std::string  err;
    bool         existed = false;
    const Expect expect  = conditional ? Expect{Expect::kVersion, req->expect_version()} : Expect{};
    if (const auto done = blobs_->Delete(tenant, req->name(), expect, &existed, &err); done != CommitResult::kDone) {
        return NotChanged(ctx, "delete blob", done, tenant, req->name(), expect, err);
    }
    resp->set_existed(existed);
    return Status::OK;
}

}  // namespace kvcache::node::session
