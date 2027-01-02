// M1 — agentstate.v1.AgentState gRPC service: items, records and blobs.
//
// All state lives in one StateStore key space plus a BlobStore, see
// session_keys.h. What items can do is in Sessions.
//
// Tenant: by default the request's `tenant` field (required). After
// EnableCertTenant() the tenant is resolved from the client certificate
// (MtlsRegistry::ResolveTenant); a request naming a different tenant gets
// PERMISSION_DENIED, and an empty request tenant means "the cert's tenant".
#pragma once

#include <atomic>
#include <cstdint>
#include <string>
#include <string_view>

#include <grpcpp/grpcpp.h>

#include "agentstate.grpc.pb.h"
#include "session/state_dir.h"

namespace kvcache::node::security {
class IdentityCheck;
class IdentityGate;
class MtlsRegistry;
}

namespace kvcache::node::session {

namespace asv1 = ::agentstate::v1;

class AgentStateServiceImpl final : public asv1::AgentState::Service {
   public:
    static constexpr std::size_t kMaxValueBytes = 4u << 20;
    static constexpr uint32_t    kMaxScanPage   = 1000;
    static constexpr std::size_t kMaxBlobVersionBytes = 256;
    static constexpr std::size_t kMaxBlobNameBytes    = 60u << 10;  // V2: tenant and name together
    // Payload per GetItems / ScanRecords page (at least one entry is sent).
    static constexpr std::size_t kMaxPageBytes = Sessions::kMaxPageBytes;

    // `state` is borrowed and must outlive the service.
    explicit AgentStateServiceImpl(const StateDir& state);

    // Resolve the tenant from the client certificate from now on. Call only
    // when the server requires client certificates. `registry` may be null.
    void EnableCertTenant(const security::MtlsRegistry* registry);

    // Records for each request what the list of identities would do with it.
    // Needs EnableCertTenant. Set it before the server takes calls.
    void SetIdentityCheck(security::IdentityCheck* check) { identity_check_ = check; }

    // From now on a client gets in only if the list names it, and gets the data that
    // the list gives it. Without mTLS nobody gets in. Set it before the server takes calls.
    void SetIdentityGate(const security::IdentityGate* gate) { gate_ = gate; }

    using Ctx    = ::grpc::ServerContext;
    using Status = ::grpc::Status;

    Status OpenWriter(Ctx*, const asv1::OpenWriterRequest*, asv1::OpenWriterResponse*) override;
    Status GetSession(Ctx*, const asv1::GetSessionRequest*, asv1::GetSessionResponse*) override;
    Status AppendItems(Ctx*, const asv1::AppendItemsRequest*, asv1::AppendItemsResponse*) override;
    Status GetItems(Ctx*, const asv1::GetItemsRequest*, asv1::GetItemsResponse*) override;
    Status PopItem(Ctx*, const asv1::PopItemRequest*, asv1::PopItemResponse*) override;
    Status ClearSession(Ctx*, const asv1::ClearSessionRequest*, asv1::ClearSessionResponse*) override;
    Status ForkSession(Ctx*, const asv1::ForkSessionRequest*, asv1::ForkSessionResponse*) override;

    Status WriteRecords(Ctx*, const asv1::WriteRecordsRequest*, asv1::WriteRecordsResponse*) override;
    Status GetRecords(Ctx*, const asv1::GetRecordsRequest*, asv1::GetRecordsResponse*) override;
    Status ScanRecords(Ctx*, const asv1::ScanRecordsRequest*, asv1::ScanRecordsResponse*) override;
    Status DeleteRecordPrefix(Ctx*, const asv1::DeleteRecordPrefixRequest*,
                              asv1::DeleteRecordPrefixResponse*) override;

    Status PutBlob(Ctx*, ::grpc::ServerReader<asv1::PutBlobChunk>*, asv1::PutBlobResponse*) override;
    Status GetBlob(Ctx*, const asv1::GetBlobRequest*, ::grpc::ServerWriter<asv1::BlobChunk>*) override;
    Status StatBlob(Ctx*, const asv1::StatBlobRequest*, asv1::StatBlobResponse*) override;
    Status DeleteBlob(Ctx*, const asv1::DeleteBlobRequest*, asv1::DeleteBlobResponse*) override;

   private:
    // What every call does first: the tenant, and whether the client means this store.
    Status Enter(Ctx* ctx, const std::string& requested, std::string* tenant) const;
    // The same for a call about a session that may have a number.
    template <class Request>
    Status EnterSession(Ctx* ctx, const Request& req, SessionName* s, WriteId* id = nullptr) const;
    // The same for a call about a blob. `conditions`: it uses what only format 2 has.
    Status EnterBlob(Ctx* ctx, const std::string& requested, const std::string& name, bool conditions,
                     std::string* tenant) const;
    // What the client hears if a blob could not be changed.
    Status NotChanged(Ctx* ctx, const std::string& what, CommitResult result, const std::string& tenant,
                      const std::string& name, const Expect& expect, const std::string& err) const;
    Status ResolveTenant(Ctx* ctx, const std::string& requested, std::string* tenant) const;
    Status ByList(Ctx* ctx, const std::string& requested, std::string* tenant) const;
    // For a call that takes long: whether the client would still get `tenant`.
    Status MayGoOn(Ctx* ctx, const std::string& requested, const std::string& tenant) const;

    StateStore* const                   store_;
    Sessions* const                     sessions_;
    BlobStore* const                    blobs_;
    const DeletedNames* const           deleted_;  // nullptr = format 1
    const std::string                   store_id_;
    std::atomic<bool>                   cert_tenant_{false};
    const security::MtlsRegistry*       registry_ = nullptr;
    security::IdentityCheck*            identity_check_ = nullptr;
    const security::IdentityGate*       gate_ = nullptr;
};

}  // namespace kvcache::node::session
