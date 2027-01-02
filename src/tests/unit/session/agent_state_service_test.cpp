// M1 — agentstate.v1 service over a real in-process gRPC server.
#include "session/agent_state_service.h"

#include <sys/stat.h>
#include <unistd.h>

#include <gtest/gtest.h>
#include <grpcpp/grpcpp.h>
#include <grpcpp/generic/generic_stub.h>
#include <grpcpp/security/credentials.h>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "grpc/grpc_server.h"
#include "grpc/node_data_service.h"
#include "kvcache/kv_abi.h"
#include "node.grpc.pb.h"
#include "security/identity_check.h"
#include "security/identity_gate.h"
#include "session/session_keys.h"
#include "../tls_certs.h"

namespace asv1 = ::agentstate::v1;
using kvcache::node::grpc_server::GrpcServer;
using kvcache::node::session::AgentStateServiceImpl;
using kvcache::node::session::CommitResult;
using kvcache::node::session::LogFormat;
using kvcache::node::session::StateDir;

namespace {

// A client of M1 finds no difference between the two formats.
class AgentStateServiceTest : public ::testing::TestWithParam<LogFormat> {
   protected:
    virtual std::string Dir() { return ""; }  // in memory
    virtual void        ChangeState() {}
    void SetUp() override {
        std::string err;
        state_ = StateDir::Open(Dir(), {.create = GetParam(), .upgrade = false, .old_blob_names = {}}, &err);
        ASSERT_TRUE(state_) << err;
        ChangeState();
        svc_ = std::make_unique<AgentStateServiceImpl>(*state_);
        ::grpc::ServerBuilder b;
        b.SetMaxReceiveMessageSize(-1);
        int port = 0;
        b.AddListeningPort("127.0.0.1:0", ::grpc::InsecureServerCredentials(), &port);
        b.RegisterService(svc_.get());
        server_ = b.BuildAndStart();
        ASSERT_TRUE(server_);
        channel_ = ::grpc::CreateChannel("127.0.0.1:" + std::to_string(port), ::grpc::InsecureChannelCredentials());
        stub_    = asv1::AgentState::NewStub(channel_);
    }
    void TearDown() override {
        if (server_) server_->Shutdown();
    }

    ::grpc::Status Append(const std::string& tenant, const std::string& session,
                          std::vector<std::string> items, uint64_t* next = nullptr) {
        ::grpc::ClientContext ctx;
        asv1::AppendItemsRequest req;
        req.set_tenant(tenant);
        req.set_session(session);
        for (auto& i : items) req.add_items(i);
        asv1::AppendItemsResponse resp;
        auto st = stub_->AppendItems(&ctx, req, &resp);
        if (next) *next = resp.next_seq();
        return st;
    }
    std::vector<std::string> Items(const std::string& tenant, const std::string& session,
                                   uint32_t limit = 0) {
        ::grpc::ClientContext ctx;
        asv1::GetItemsRequest req;
        req.set_tenant(tenant);
        req.set_session(session);
        req.set_limit(limit);
        asv1::GetItemsResponse resp;
        EXPECT_TRUE(stub_->GetItems(&ctx, req, &resp).ok());
        return {resp.items().begin(), resp.items().end()};
    }
    ::grpc::Status Write(const std::string& tenant,
                         std::vector<std::pair<std::string, std::string>> puts,
                         std::vector<std::string> deletes = {}) {
        ::grpc::ClientContext ctx;
        asv1::WriteRecordsRequest req;
        req.set_tenant(tenant);
        for (auto& [k, v] : puts) {
            auto* r = req.add_puts();
            r->set_key(k);
            r->set_value(v);
        }
        for (auto& d : deletes) req.add_deletes(d);
        asv1::WriteRecordsResponse resp;
        return stub_->WriteRecords(&ctx, req, &resp);
    }
    asv1::ScanRecordsResponse Scan(const std::string& tenant, const std::string& prefix,
                                 uint32_t limit = 0, bool reverse = false,
                                 const std::string& start_after = "") {
        ::grpc::ClientContext ctx;
        asv1::ScanRecordsRequest req;
        req.set_tenant(tenant);
        req.set_prefix(prefix);
        req.set_limit(limit);
        req.set_reverse(reverse);
        req.set_start_after(start_after);
        asv1::ScanRecordsResponse resp;
        EXPECT_TRUE(stub_->ScanRecords(&ctx, req, &resp).ok());
        return resp;
    }
    static std::vector<std::string> Keys(const asv1::ScanRecordsResponse& r) {
        std::vector<std::string> out;
        for (const auto& rec : r.records()) out.push_back(rec.key());
        return out;
    }

    std::optional<StateDir>                      state_;
    std::unique_ptr<AgentStateServiceImpl>       svc_;
    std::shared_ptr<::grpc::Channel>             channel_;
    std::unique_ptr<::grpc::Server>              server_;
    std::unique_ptr<asv1::AgentState::Stub>        stub_;
};

}  // namespace

// What M2 added, over the wire.
class NumberedCalls : public AgentStateServiceTest {
   protected:
    struct Outcome {
        ::grpc::StatusCode code = ::grpc::StatusCode::OK;
        std::string        reason, message;
        bool operator==(const Outcome& o) const { return code == o.code && reason == o.reason; }
    };
    friend std::ostream& operator<<(std::ostream& out, const Outcome& o) {
        return out << o.code << " " << o.reason << " (" << o.message << ")";
    }
    template <class Req, class Resp>
    Outcome Call(::grpc::Status (asv1::AgentState::Stub::*method)(::grpc::ClientContext*, const Req&, Resp*), Req req,
                 Resp* resp, const std::optional<std::string>& store) {
        ::grpc::ClientContext ctx;
        req.set_tenant("t");
        if (store) ctx.AddMetadata("agentstate-store", *store);
        return Seen((stub_.get()->*method)(&ctx, req, resp), ctx);
    }
    static Outcome Seen(const ::grpc::Status& st, const ::grpc::ClientContext& ctx) {
        Outcome o{st.error_code(), "", st.error_message()};
        for (const auto& [k, v] : ctx.GetServerTrailingMetadata()) {
            if (std::string(k.data(), k.size()) == "agentstate-reason") o.reason.append(v.data(), v.size());
        }
        return o;
    }
    using S = asv1::AgentState::Stub;
};
constexpr auto kOk      = ::grpc::StatusCode::OK;
constexpr auto kRefused = ::grpc::StatusCode::FAILED_PRECONDITION;
constexpr auto kAborted = ::grpc::StatusCode::ABORTED;
constexpr auto kInvalid = ::grpc::StatusCode::INVALID_ARGUMENT;

INSTANTIATE_TEST_SUITE_P(, AgentStateServiceTest, ::testing::Values(LogFormat::kV1, LogFormat::kV2),
                         [](const auto& p) { return p.param == LogFormat::kV1 ? "V1" : "V2"; });

TEST_P(AgentStateServiceTest, AppendGetPopClear) {
    uint64_t next = 0;
    ASSERT_TRUE(Append("t", "s1", {"a", "b"}, &next).ok());
    EXPECT_EQ(next, 3u);
    ASSERT_TRUE(Append("t", "s1", {"c"}, &next).ok());
    EXPECT_EQ(next, 4u);
    EXPECT_EQ(Items("t", "s1"), (std::vector<std::string>{"a", "b", "c"}));

    {
        ::grpc::ClientContext ctx;
        asv1::PopItemRequest req;
        req.set_tenant("t");
        req.set_session("s1");
        asv1::PopItemResponse resp;
        ASSERT_TRUE(stub_->PopItem(&ctx, req, &resp).ok());
        EXPECT_TRUE(resp.found());
        EXPECT_EQ(resp.item(), "c");
    }
    EXPECT_EQ(Items("t", "s1"), (std::vector<std::string>{"a", "b"}));
    {
        ::grpc::ClientContext ctx;
        asv1::ClearSessionRequest req;
        req.set_tenant("t");
        req.set_session("s1");
        asv1::ClearSessionResponse resp;
        ASSERT_TRUE(stub_->ClearSession(&ctx, req, &resp).ok());
        EXPECT_EQ(resp.removed(), 2u);
    }
    EXPECT_TRUE(Items("t", "s1").empty());
    {
        ::grpc::ClientContext ctx;
        asv1::PopItemRequest req;
        req.set_tenant("t");
        req.set_session("s1");
        asv1::PopItemResponse resp;
        ASSERT_TRUE(stub_->PopItem(&ctx, req, &resp).ok());
        EXPECT_FALSE(resp.found());
    }
}

INSTANTIATE_TEST_SUITE_P(, NumberedCalls, ::testing::Values(LogFormat::kV2), [](const auto&) { return "V2"; });

TEST_P(NumberedCalls, AnswersAndRefusals) {
    asv1::OpenWriterRequest open;
    open.set_session("s");
    asv1::OpenWriterResponse w;
    ASSERT_EQ(Call(&S::OpenWriter, open, &w, {}), (Outcome{}));
    EXPECT_EQ(w.store(), state_->store_id);
    EXPECT_EQ(w.generation(), 1u);

    asv1::AppendItemsRequest append;
    append.set_session("s");
    append.add_items("a");
    append.add_items("b");
    append.set_writer(w.writer());
    append.set_number(1);
    for (int copy = 0; copy < 2; ++copy) {
        asv1::AppendItemsResponse resp;
        ASSERT_EQ(Call(&S::AppendItems, append, &resp, w.store()), (Outcome{}));
        EXPECT_EQ(resp.next_seq(), 3u);
    }
    asv1::AppendItemsResponse none;
    append.add_items("c");
    EXPECT_EQ(Call(&S::AppendItems, append, &none, w.store()), (Outcome{kRefused, "content-differs", ""}));
    append.set_number(3);
    EXPECT_EQ(Call(&S::AppendItems, append, &none, w.store()), (Outcome{kRefused, "number-gap", ""}));
    append.set_writer("nobody");
    EXPECT_EQ(Call(&S::AppendItems, append, &none, w.store()), (Outcome{kRefused, "stale-writer", ""}));

    asv1::GetItemsRequest get;
    get.set_session("s");
    asv1::GetItemsResponse items;
    ASSERT_EQ(Call(&S::GetItems, get, &items, w.store()), (Outcome{}));
    EXPECT_EQ(items.generation(), 1u);
    EXPECT_EQ(std::vector<uint64_t>(items.seqs().begin(), items.seqs().end()), (std::vector<uint64_t>{1, 2}));
    EXPECT_EQ(items.first_seq(), 1u);

    asv1::PopItemRequest pop;
    pop.set_session("s");
    pop.set_writer(w.writer());
    pop.set_number(2);
    pop.set_expect_seq(1);
    asv1::PopItemResponse popped;
    EXPECT_EQ(Call(&S::PopItem, pop, &popped, w.store()), (Outcome{kAborted, "conflict", ""}));
    pop.set_number(3);
    pop.set_expect_seq(2);
    for (int copy = 0; copy < 2; ++copy) {
        asv1::PopItemResponse resp;
        ASSERT_EQ(Call(&S::PopItem, pop, &resp, w.store()), (Outcome{}));
        EXPECT_TRUE(resp.found());
        EXPECT_EQ(resp.seq(), 2u);
        EXPECT_EQ(resp.item(), "");
    }
    asv1::PopItemRequest any;  // without a number it may have the item
    any.set_session("s");
    ASSERT_EQ(Call(&S::PopItem, any, &popped, {}), (Outcome{}));
    EXPECT_EQ(popped.item(), "a");
    EXPECT_EQ(popped.seq(), 1u);

    asv1::ClearSessionRequest clear;
    clear.set_session("s");
    clear.set_writer(w.writer());
    clear.set_number(4);
    clear.set_expect_generation(1);
    for (int copy = 0; copy < 2; ++copy) {
        asv1::ClearSessionResponse resp;
        ASSERT_EQ(Call(&S::ClearSession, clear, &resp, w.store()), (Outcome{}));
        EXPECT_EQ(resp.removed(), 0u);
        EXPECT_EQ(resp.generation(), 2u);
    }
    clear.set_number(5);
    asv1::ClearSessionResponse cleared;
    EXPECT_EQ(Call(&S::ClearSession, clear, &cleared, w.store()), (Outcome{kAborted, "conflict", ""}));

    asv1::GetSessionRequest  session;
    asv1::GetSessionResponse info;
    session.set_session("s");
    ASSERT_EQ(Call(&S::GetSession, session, &info, {}), (Outcome{}));
    EXPECT_TRUE(info.exists());
    EXPECT_EQ(info.generation(), 2u);
    EXPECT_EQ(info.last_seq(), 0u);
    EXPECT_EQ(info.store(), state_->store_id);
    append.clear_writer();
    append.clear_number();
    ASSERT_EQ(Call(&S::AppendItems, append, &none, {}), (Outcome{}));
    ASSERT_EQ(Call(&S::GetSession, session, &info, {}), (Outcome{}));
    EXPECT_EQ(info.last_seq(), 5u);
}

TEST_P(NumberedCalls, AnIncompleteNumberIsInvalid) {
    asv1::OpenWriterRequest  open;
    asv1::OpenWriterResponse w;
    EXPECT_EQ(Call(&S::OpenWriter, open, &w, {}).code, kInvalid);
    open.set_session("s");
    ASSERT_EQ(Call(&S::OpenWriter, open, &w, {}).code, kOk);

    const auto all = [&](const std::string& writer, uint64_t number, std::optional<std::string> store) {
        asv1::AppendItemsRequest   a;
        asv1::PopItemRequest       p;
        asv1::ClearSessionRequest  c;
        asv1::AppendItemsResponse  ar;
        asv1::PopItemResponse      pr;
        asv1::ClearSessionResponse cr;
        for (auto* m : std::initializer_list<google::protobuf::Message*>{&a, &p, &c}) {
            const auto* d = m->GetDescriptor();
            const auto* r = m->GetReflection();
            r->SetString(m, d->FindFieldByName("session"), "s");
            r->SetString(m, d->FindFieldByName("writer"), writer);
            r->SetUInt64(m, d->FindFieldByName("number"), number);
        }
        p.set_expect_seq(1);
        EXPECT_EQ(Call(&S::AppendItems, a, &ar, store).code, kInvalid);
        EXPECT_EQ(Call(&S::PopItem, p, &pr, store).code, kInvalid);
        EXPECT_EQ(Call(&S::ClearSession, c, &cr, store).code, kInvalid);
    };
    all(w.writer(), 0, w.store());
    all("", 1, w.store());
    all(w.writer(), 1, {});  // for all we know it is the writer of another store

    asv1::PopItemRequest p;
    p.set_session("s");
    p.set_writer(w.writer());
    p.set_number(1);
    asv1::PopItemResponse pr;
    EXPECT_EQ(Call(&S::PopItem, p, &pr, w.store()).code, kInvalid);
}

// Every call there is, so that a new one is not forgotten.
TEST_P(AgentStateServiceTest, NoCallWorksOnAnotherStore) {
    ::grpc::GenericStub stub(channel_);
    const auto*         service = asv1::GetItemsRequest::descriptor()->file()->FindServiceByName("AgentState");
    ASSERT_NE(service, nullptr);
    const std::string other(32, '0');
    for (int i = 0; i < service->method_count(); ++i) {
        for (const bool right : {false, true}) {
            const std::string name = "/agentstate.v1.AgentState/" + std::string(service->method(i)->name());
            SCOPED_TRACE(name);
            ASSERT_EQ(service->method(i)->input_type()->FindFieldByName("tenant")->number(), 1);
            ::grpc::CompletionQueue cq;
            const auto              step = [&] {
                void* tag = nullptr;
                bool  ok  = false;
                return cq.Next(&tag, &ok) && ok;
            };
            ::grpc::ClientContext ctx;
            ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
            ctx.AddMetadata("agentstate-store", right ? state_->store_id : other);
            auto call = stub.PrepareCall(&ctx, name, &cq);
            call->StartCall(nullptr);
            ASSERT_TRUE(step());
            ::grpc::Slice only_the_tenant("\x0a\x01t", 3);
            call->WriteLast(::grpc::ByteBuffer(&only_the_tenant, 1), ::grpc::WriteOptions(), nullptr);
            step();
            ::grpc::ByteBuffer answer;  // must be read first if there is one
            do call->Read(&answer, nullptr);
            while (step());
            ::grpc::Status st;
            call->Finish(&st, nullptr);
            ASSERT_TRUE(step());
            std::string reason;
            const auto& trailing = ctx.GetServerTrailingMetadata();
            if (const auto it = trailing.find("agentstate-reason"); it != trailing.end()) {
                reason.assign(it->second.data(), it->second.size());
            }
            EXPECT_NE(st.error_code(), ::grpc::StatusCode::DEADLINE_EXCEEDED);
            EXPECT_EQ(reason == "other-store", !right) << st.error_message();
            if (!right) {
                EXPECT_EQ(st.error_code(), ::grpc::StatusCode::FAILED_PRECONDITION);
            }
        }
    }
    EXPECT_GE(service->method_count(), 15);
}

TEST_P(NumberedCalls, ASessionThatIsNotThere) {
    asv1::GetSessionRequest  req;
    asv1::GetSessionResponse info;
    EXPECT_EQ(Call(&S::GetSession, req, &info, {}).code, kInvalid);
    req.set_session("s");
    ASSERT_EQ(Call(&S::GetSession, req, &info, {}), (Outcome{}));
    EXPECT_FALSE(info.exists());
}

namespace {
// Refuses each call for the reason that the test wants.
struct Refuses final : kvcache::node::session::Sessions {
    using Name   = kvcache::node::session::SessionName;
    using Id     = kvcache::node::session::WriteId;
    using Answer = kvcache::node::session::Answer;

    explicit Refuses(const kvcache::node::session::Reason* r) : reason(r) {}
    Answer No() const { return {*reason, "why it is"}; }
    Answer OpenWriter(const Name&, std::string*, uint64_t*) override { return No(); }
    Answer Get(const Name&, kvcache::node::session::SessionInfo*) const override { return No(); }
    Answer Append(const Name&, const std::vector<std::string_view>&, const Id&, uint64_t*) override { return No(); }
    Answer Items(const Name&, std::size_t, uint64_t, kvcache::node::session::ItemPage*) const override { return No(); }
    Answer Pop(const Name&, uint64_t, const Id&, kvcache::node::session::Popped*) override { return No(); }
    Answer Clear(const Name&, uint64_t, const Id&, kvcache::node::session::Cleared*) override { return No(); }
    Answer Fork(const Name&, const Name&, uint64_t*) override { return No(); }
    std::size_t DropIdleWriters(std::chrono::milliseconds, std::string*) override { return 0; }

    const kvcache::node::session::Reason* reason;
};
}  // namespace

class BlobCalls : public NumberedCalls {
   protected:
    // `first` says what the first chunk says, and may have data.
    Outcome Put(asv1::PutBlobChunk first, const std::optional<std::string>& store = {}, std::string* version = nullptr,
                const std::vector<std::string>& more = {}) {
        ::grpc::ClientContext ctx;
        if (store) ctx.AddMetadata("agentstate-store", *store);
        asv1::PutBlobResponse resp;
        auto                  w = stub_->PutBlob(&ctx, &resp);
        first.set_tenant("t");
        bool        ok   = w->Write(first);
        std::size_t size = first.data().size();
        for (const auto& m : more) {
            asv1::PutBlobChunk c;
            c.set_data(m);
            size += m.size();
            ok = ok && w->Write(c);
        }
        w->WritesDone();
        const auto st = w->Finish();
        if (st.ok()) EXPECT_EQ(resp.size(), size);
        if (version) *version = resp.version();
        return Seen(st, ctx);
    }
    static asv1::PutBlobChunk Chunk(const std::string& data, const std::string& version = "") {
        asv1::PutBlobChunk c;
        c.set_name("n");
        c.set_data(data);
        c.set_version(version);
        return c;
    }
    asv1::PutBlobChunk Absent(const std::string& data, uint64_t since, const std::string& version = "") {
        auto c = Chunk(data, version);
        c.set_absent_since(since);
        return c;
    }
    asv1::PutBlobChunk Instead(const std::string& data, const std::string& of) {
        auto c = Chunk(data);
        c.set_expect_version(of);
        return c;
    }
    Outcome Stat(asv1::StatBlobResponse* resp, const std::string& name = "n") {
        asv1::StatBlobRequest req;
        req.set_name(name);
        resp->Clear();
        return Call(&S::StatBlob, req, resp, {});
    }
    uint64_t Since() {
        asv1::StatBlobResponse resp;
        EXPECT_EQ(Stat(&resp), (Outcome{}));
        EXPECT_FALSE(resp.exists());
        return resp.absent_since();
    }
    Outcome Get(std::string* data, std::string* version = nullptr, const std::string& name = "n") {
        ::grpc::ClientContext ctx;
        asv1::GetBlobRequest  req;
        req.set_tenant("t");
        req.set_name(name);
        auto r = stub_->GetBlob(&ctx, req);
        data->clear();
        asv1::BlobChunk c;
        for (int n = 0; r->Read(&c); ++n) {
            *data += c.data();
            EXPECT_TRUE(n == 0 || c.version().empty());
            if (n == 0 && version) *version = c.version();
        }
        const auto st = r->Finish();
        return Seen(st, ctx);
    }
    std::string Text() {
        std::string data;
        const auto  o = Get(&data);
        return o.code == ::grpc::StatusCode::NOT_FOUND ? "(none)" : o.code == kOk ? data : "(error) " + o.message;
    }
    Outcome Delete(bool* existed, const std::string& expect = "", const std::string& name = "n") {
        asv1::DeleteBlobRequest  req;
        asv1::DeleteBlobResponse resp;
        req.set_name(name);
        req.set_expect_version(expect);
        const auto o = Call(&S::DeleteBlob, req, &resp, {});
        *existed     = resp.existed();
        return o;
    }
    const Outcome kLost{kAborted, "conflict", ""};
};
INSTANTIATE_TEST_SUITE_P(, BlobCalls, ::testing::Values(LogFormat::kV2), [](const auto&) { return "V2"; });

TEST_P(BlobCalls, EveryBlobHasAVersion) {
    std::string made_up, version, data;
    ASSERT_EQ(Put(Chunk("a"), {}, &made_up), (Outcome{}));
    EXPECT_EQ(made_up.size(), 32u);
    asv1::StatBlobResponse stat;
    ASSERT_EQ(Stat(&stat), (Outcome{}));
    EXPECT_TRUE(stat.exists());
    EXPECT_EQ(stat.size(), 1u);
    EXPECT_EQ(stat.version(), made_up);
    EXPECT_EQ(stat.absent_since(), 0u);
    EXPECT_FALSE(stat.unchecked());
    ASSERT_EQ(Get(&data, &version), (Outcome{}));
    EXPECT_EQ(version, made_up);

    const std::string big(3u << 20, 'x');  // more than one chunk to read
    ASSERT_EQ(Put(Chunk("1", "mine"), {}, &version, {big, "2"}), (Outcome{}));
    EXPECT_EQ(version, "mine");
    ASSERT_EQ(Get(&data, &version), (Outcome{}));
    EXPECT_EQ(version, "mine");
    EXPECT_EQ(data, "1" + big + "2");

    ASSERT_EQ(Put(Chunk("", "nothing in it")), (Outcome{}));
    ASSERT_EQ(Get(&data, &version), (Outcome{}));
    EXPECT_EQ(version, "nothing in it");
    EXPECT_EQ(data, "");
}

TEST_P(BlobCalls, ARetriedUploadDoesNotReplaceAnotherOne) {
    const auto& store = state_->store_id;
    const auto  first = Absent("A", Since(), "a");
    ASSERT_EQ(Put(first, store), (Outcome{}));
    ASSERT_EQ(Put(first, store), (Outcome{}));  // the answer was lost
    EXPECT_EQ(Put(Chunk("other", "a")), kLost);
    EXPECT_EQ(Put(Absent("B", 1), store), kLost);
    auto second = Instead("B", "a");
    second.set_version("b");
    ASSERT_EQ(Put(second), (Outcome{}));
    EXPECT_EQ(Put(first, store), kLost);
    ASSERT_EQ(Put(second), (Outcome{}));
    std::string c;
    ASSERT_EQ(Put(Instead("C", "b"), {}, &c), (Outcome{}));
    EXPECT_EQ(Put(second), kLost);
    EXPECT_EQ(Text(), "C");
}

TEST_P(BlobCalls, ALateUploadDoesNotBringADeletedBlobBack) {
    const auto& store = state_->store_id;
    const auto  late  = Absent("B", Since(), "b");
    ASSERT_EQ(Put(late, store), (Outcome{}));
    bool existed = false;
    ASSERT_EQ(Delete(&existed), (Outcome{}));
    EXPECT_TRUE(existed);
    EXPECT_EQ(Put(late, store), kLost);
    EXPECT_EQ(Text(), "(none)");
    ASSERT_EQ(Put(Absent("C", Since()), store), (Outcome{}));
    EXPECT_EQ(Put(late, store), kLost);
    EXPECT_EQ(Text(), "C");
}

TEST_P(BlobCalls, ARetriedDeleteLeavesTheNewBlob) {
    ASSERT_EQ(Put(Chunk("A", "a")), (Outcome{}));
    bool existed = false;
    EXPECT_EQ(Delete(&existed, "b"), kLost);
    ASSERT_EQ(Delete(&existed, "a"), (Outcome{}));
    EXPECT_TRUE(existed);
    ASSERT_EQ(Delete(&existed, "a"), (Outcome{}));
    EXPECT_FALSE(existed);
    ASSERT_EQ(Put(Chunk("B", "b")), (Outcome{}));
    EXPECT_EQ(Delete(&existed, "a"), kLost);
    EXPECT_EQ(Text(), "B");
}

TEST_P(BlobCalls, WrongConditionsAreInvalid) {
    const auto& store = state_->store_id;
    EXPECT_EQ(Put(Absent("A", 1), {}).code, kInvalid);  // for all we know it was another store
    EXPECT_EQ(Put(Absent("A", 1), std::string(32, '0')), (Outcome{kRefused, "other-store", ""}));
    auto both = Absent("A", 1);
    both.set_expect_version("a");
    EXPECT_EQ(Put(both, store).code, kInvalid);
    EXPECT_EQ(Put(Chunk("A", std::string(257, 'v'))).code, kInvalid);
    auto unnamed = Chunk("A");
    unnamed.clear_name();
    EXPECT_EQ(Put(unnamed).code, kInvalid);
    EXPECT_EQ(Text(), "(none)");
    EXPECT_EQ(Put(Chunk("A", std::string(256, 'v'))), (Outcome{}));
}

// Those of the node itself are for workspaces.
TEST_P(BlobCalls, NamesStartingWithZeroAreRefused) {
    const std::string zero("\0ws/1", 5), longest(AgentStateServiceImpl::kMaxBlobNameBytes - 1, 'n');
    std::string       data;
    bool              existed = false;
    asv1::StatBlobResponse stat;
    for (const auto& name : {zero, longest + "n"}) {
        auto c = Chunk("A");
        c.set_name(name);
        EXPECT_EQ(Put(c).code, kInvalid);
        EXPECT_EQ(Get(&data, nullptr, name).code, kInvalid);
        EXPECT_EQ(Stat(&stat, name).code, kInvalid);
        EXPECT_EQ(Delete(&existed, "", name).code, kInvalid);
    }
    auto c = Chunk("A", std::string(256, 'v'));
    c.set_name(longest);
    EXPECT_EQ(Put(c), (Outcome{}));
    EXPECT_EQ(Stat(&stat, longest), (Outcome{}));
    EXPECT_TRUE(stat.exists());
}

class BlobCallsOnDisk : public BlobCalls {
   protected:
    std::string Dir() override {
        dir_ = std::filesystem::temp_directory_path() / ("agent_state_blobs_" + std::to_string(::getpid()));
        std::filesystem::remove_all(dir_);
        if (GetParam() == LogFormat::kV2) {  // with a blob that format 1 has left
            std::string err;
            auto        old = StateDir::Open(dir_.string(), {}, &err);
            auto        w   = old->blobs->Create("t", "old", "", {}, &err);
            EXPECT_TRUE(w->Write("O", 1, &err) && w->Commit(&err) == CommitResult::kDone) << err;
            old.reset();
            EXPECT_TRUE(StateDir::Open(dir_.string(), {.create = LogFormat::kV2, .upgrade = true, .old_blob_names = {}}, &err)) << err;
        }
        return dir_.string();
    }
    void TearDown() override {
        BlobCalls::TearDown();
        for (const auto* d : {"blobs", "blobs2"}) ::chmod((dir_ / d).c_str(), 0700);
        std::filesystem::remove_all(dir_);
    }
    std::filesystem::path dir_;
};
INSTANTIATE_TEST_SUITE_P(, BlobCallsOnDisk, ::testing::Values(LogFormat::kV1, LogFormat::kV2),
                         [](const auto& p) { return p.param == LogFormat::kV1 ? "V1" : "V2"; });

TEST_P(BlobCallsOnDisk, DamageIsDataLoss) {
    if (GetParam() == LogFormat::kV1) GTEST_SKIP() << "does not notice it";
    ASSERT_EQ(Put(Chunk("A", "a")), (Outcome{}));
    const auto  file = std::filesystem::directory_iterator(dir_ / "blobs2")->path();
    std::string data;
    std::fstream(file, std::ios::in | std::ios::out) << "B";  // in the content
    const Outcome lost{::grpc::StatusCode::DATA_LOSS, "", ""};
    asv1::StatBlobResponse stat;
    EXPECT_EQ(Get(&data), lost);
    EXPECT_EQ(Stat(&stat), (Outcome{}));
    std::filesystem::resize_file(file, std::filesystem::file_size(file) - 1);
    EXPECT_EQ(Get(&data), lost);
    EXPECT_EQ(Stat(&stat), lost);
    EXPECT_EQ(Put(Instead("B", "a")), kLost);
    EXPECT_EQ(Put(Absent("B", 1), state_->store_id), kLost);
    EXPECT_EQ(Put(Chunk("B")), (Outcome{}));
    EXPECT_EQ(Text(), "B");
}

TEST_P(BlobCallsOnDisk, AnUnknownOutcomeSaysSo) {
    if (::geteuid() == 0) GTEST_SKIP() << "permissions do not stop root";
    ASSERT_EQ(Put(Chunk("A")), (Outcome{}));
    const auto blobs = dir_ / (GetParam() == LogFormat::kV1 ? "blobs" : "blobs2");
    ::chmod(blobs.c_str(), 0500);
    bool existed = false;
    const Outcome unknown{::grpc::StatusCode::INTERNAL, "unknown-outcome", ""};
    EXPECT_EQ(Delete(&existed), unknown);
    ::chmod(blobs.c_str(), 0700);
    EXPECT_EQ(Text(), "A");

    // The directory goes while an upload is on its way.
    ::grpc::ClientContext ctx;
    asv1::PutBlobResponse resp;
    auto                  w = stub_->PutBlob(&ctx, &resp);
    auto                  c = Chunk("B");
    c.set_tenant("t");
    ASSERT_TRUE(w->Write(c));
    const auto uploads = [&] {
        int n = 0;
        for (const auto& f : std::filesystem::directory_iterator(blobs)) n += f.path().filename().string().rfind(".tmp-", 0) == 0;
        return n;
    };
    for (int i = 0; i < 1000 && uploads() == 0; ++i) std::this_thread::sleep_for(std::chrono::milliseconds(5));
    ASSERT_EQ(uploads(), 1);
    ::chmod(blobs.c_str(), 0500);
    w->WritesDone();
    const auto st = w->Finish();
    EXPECT_EQ(Seen(st, ctx), unknown);
}

TEST_P(BlobCallsOnDisk, AnOldBlobHasNoVersionToExpect) {
    if (GetParam() == LogFormat::kV1) GTEST_SKIP() << "has only such blobs";
    const Outcome          old{kRefused, "old-format", ""};
    asv1::StatBlobResponse stat;
    ASSERT_EQ(Stat(&stat, "old"), (Outcome{}));
    EXPECT_TRUE(stat.exists());
    EXPECT_EQ(stat.version(), "");
    EXPECT_TRUE(stat.unchecked());
    bool existed = false;
    EXPECT_EQ(Delete(&existed, "a", "old"), old);
    auto c = Instead("N", "a");
    c.set_name("old");
    EXPECT_EQ(Put(c), old);
    auto absent = Absent("N", 1);
    absent.set_name("old");
    EXPECT_EQ(Put(absent, state_->store_id), kLost);
    std::string data, version = "?";
    ASSERT_EQ(Get(&data, &version, "old"), (Outcome{}));
    EXPECT_EQ(data, "O");
    EXPECT_EQ(version, "");
    c.clear_expect_version();
    ASSERT_EQ(Put(c), (Outcome{}));
    EXPECT_EQ(Delete(&existed, "a", "old"), kLost);
}

TEST_P(BlobCallsOnDisk, AnOldDirectoryKnowsNoConditions) {
    if (GetParam() == LogFormat::kV2) GTEST_SKIP() << "is not one";
    const Outcome old{kRefused, "old-format", ""};
    EXPECT_EQ(Put(Chunk("A", "a")), old);
    EXPECT_EQ(Put(Absent("A", 1), ""), old);
    EXPECT_EQ(Put(Instead("A", "a")), old);
    bool existed = false;
    EXPECT_EQ(Delete(&existed, "a"), old);
    asv1::StatBlobResponse stat;
    ASSERT_EQ(Stat(&stat), (Outcome{}));
    EXPECT_FALSE(stat.exists());
    EXPECT_EQ(stat.absent_since(), 0u);
    std::string version = "?", data;
    ASSERT_EQ(Put(Chunk("A"), {}, &version), (Outcome{}));
    EXPECT_EQ(version, "");
    ASSERT_EQ(Get(&data, &version), (Outcome{}));
    EXPECT_EQ(version, "");
    ASSERT_EQ(Stat(&stat), (Outcome{}));
    EXPECT_EQ(stat.version(), "");
    EXPECT_TRUE(stat.unchecked());
    auto zero = Chunk("Z");
    zero.set_name(std::string("\0z", 2));
    EXPECT_EQ(Put(zero), (Outcome{}));  // as ever
}

TEST_P(BlobCallsOnDisk, AnUnreadableCountIsDataLoss) {
    if (GetParam() == LogFormat::kV1) GTEST_SKIP() << "has none";
    std::string err;
    ASSERT_TRUE(state_->store->Apply({{kvcache::node::session::Mutation::kPut, kvcache::node::session::EncodeKey("t", 'E', ""), "x"}}, &err));
    asv1::StatBlobResponse stat;
    EXPECT_EQ(Stat(&stat), (Outcome{::grpc::StatusCode::DATA_LOSS, "", ""}));
}

class RefusedCalls : public NumberedCalls {
   protected:
    void ChangeState() override { state_->sessions = std::make_unique<Refuses>(&reason_); }
    kvcache::node::session::Reason reason_ = kvcache::node::session::Reason::kNone;
};
INSTANTIATE_TEST_SUITE_P(, RefusedCalls, ::testing::Values(LogFormat::kV2), [](const auto&) { return "V2"; });

TEST_P(RefusedCalls, EachReasonHasItsCodeAndName) {
    using R = kvcache::node::session::Reason;
    const std::vector<std::pair<R, Outcome>> all = {
        {R::kConflict, {kAborted, "conflict", ""}},
        {R::kStaleWriter, {kRefused, "stale-writer", ""}},
        {R::kNumberGap, {kRefused, "number-gap", ""}},
        {R::kContentDiffers, {kRefused, "content-differs", ""}},
        {R::kOtherStore, {kRefused, "other-store", ""}},
        {R::kOldFormat, {kRefused, "old-format", ""}},
        {R::kUnknownOutcome, {::grpc::StatusCode::INTERNAL, "unknown-outcome", ""}},
        {R::kNotEmpty, {kRefused, "", ""}},
        {R::kDamaged, {::grpc::StatusCode::DATA_LOSS, "", ""}},
        {static_cast<R>(99), {::grpc::StatusCode::INTERNAL, "", ""}},  // of a later version, in a receipt
    };
    for (const auto& [reason, want] : all) {
        reason_ = reason;
        const auto call = [&](auto method, auto req, auto resp) {
            if constexpr (requires { req.set_session("s"); }) {
                req.set_session("s");
            } else {
                req.set_source("s");
                req.set_target("t");
            }
            const Outcome got = Call(method, req, &resp, {});
            EXPECT_EQ(got, want) << req.GetTypeName();
            if (reason != static_cast<R>(99)) {
                EXPECT_NE(got.message.find("why it is"), std::string::npos) << got;
            }
        };
        call(&S::OpenWriter, asv1::OpenWriterRequest(), asv1::OpenWriterResponse());
        call(&S::GetSession, asv1::GetSessionRequest(), asv1::GetSessionResponse());
        call(&S::AppendItems, asv1::AppendItemsRequest(), asv1::AppendItemsResponse());
        call(&S::GetItems, asv1::GetItemsRequest(), asv1::GetItemsResponse());
        call(&S::PopItem, asv1::PopItemRequest(), asv1::PopItemResponse());
        call(&S::ClearSession, asv1::ClearSessionRequest(), asv1::ClearSessionResponse());
        call(&S::ForkSession, asv1::ForkSessionRequest(), asv1::ForkSessionResponse());
    }
}

TEST_P(AgentStateServiceTest, WrongArgumentsAreInvalid) {
    const std::string limit(AgentStateServiceImpl::kMaxValueBytes, 'x');
    EXPECT_EQ(Append("t", "s", {"a", limit + "x"}).error_code(), kInvalid);
    EXPECT_TRUE(Append("t", "s", {limit}).ok());
    for (const auto& [source, target] : {std::pair{"s", "s"}, {"s", ""}, {"", "s"}}) {
        ::grpc::ClientContext    ctx;
        asv1::ForkSessionRequest req;
        req.set_tenant("t");
        req.set_source(source);
        req.set_target(target);
        asv1::ForkSessionResponse resp;
        EXPECT_EQ(stub_->ForkSession(&ctx, req, &resp).error_code(), kInvalid);
    }
}

class OnAnOldDirectory : public NumberedCalls {};
INSTANTIATE_TEST_SUITE_P(, OnAnOldDirectory, ::testing::Values(LogFormat::kV1), [](const auto&) { return "V1"; });

TEST_P(OnAnOldDirectory, NewCallsSayOldFormat) {
    ASSERT_TRUE(Append("t", "s", {"a"}).ok());
    const Outcome            old{kRefused, "old-format", ""};
    asv1::OpenWriterRequest  open;
    asv1::OpenWriterResponse w;
    open.set_session("s");
    EXPECT_EQ(Call(&S::OpenWriter, open, &w, {}), old);
    asv1::GetSessionRequest  session;
    asv1::GetSessionResponse info;
    session.set_session("s");
    EXPECT_EQ(Call(&S::GetSession, session, &info, {}), old);
    asv1::PopItemRequest  pop;
    asv1::PopItemResponse popped;
    pop.set_session("s");
    pop.set_expect_seq(1);
    EXPECT_EQ(Call(&S::PopItem, pop, &popped, {}), old);
    asv1::ClearSessionRequest  clear;
    asv1::ClearSessionResponse cleared;
    clear.set_session("s");
    clear.set_expect_generation(1);
    EXPECT_EQ(Call(&S::ClearSession, clear, &cleared, {}), old);
    asv1::AppendItemsRequest  append;
    asv1::AppendItemsResponse appended;
    append.set_session("s");
    append.add_items("b");
    append.set_writer("w");
    append.set_number(1);
    EXPECT_EQ(Call(&S::AppendItems, append, &appended, ""), old);
    pop.clear_expect_seq();
    EXPECT_EQ(Items("t", "s"), (std::vector<std::string>{"a"}));

    asv1::GetItemsRequest  get;
    asv1::GetItemsResponse items;
    get.set_session("s");
    ASSERT_EQ(Call(&S::GetItems, get, &items, {}), (Outcome{}));
    EXPECT_EQ(items.first_seq(), 1u);
    EXPECT_EQ(items.generation(), 0u);
    EXPECT_EQ(items.seqs_size(), 0);
}

TEST_P(AgentStateServiceTest, GetItemsLimitReturnsLatestInOrder) {
    ASSERT_TRUE(Append("t", "s", {"1", "2", "3", "4", "5"}).ok());
    EXPECT_EQ(Items("t", "s", 2), (std::vector<std::string>{"4", "5"}));
    EXPECT_EQ(Items("t", "s", 9), (std::vector<std::string>{"1", "2", "3", "4", "5"}));
}

TEST_P(AgentStateServiceTest, SessionNamesThatArePrefixesDoNotMix) {
    ASSERT_TRUE(Append("t", "s", {"short"}).ok());
    ASSERT_TRUE(Append("t", "s1", {"long"}).ok());
    EXPECT_EQ(Items("t", "s"), (std::vector<std::string>{"short"}));
    EXPECT_EQ(Items("t", "s1"), (std::vector<std::string>{"long"}));
}

TEST_P(AgentStateServiceTest, ForkCopiesAndRefusesNonEmptyTarget) {
    ASSERT_TRUE(Append("t", "src", {"a", "b"}).ok());
    {
        ::grpc::ClientContext ctx;
        asv1::ForkSessionRequest req;
        req.set_tenant("t");
        req.set_source("src");
        req.set_target("dst");
        asv1::ForkSessionResponse resp;
        ASSERT_TRUE(stub_->ForkSession(&ctx, req, &resp).ok());
        EXPECT_EQ(resp.copied(), 2u);
    }
    ASSERT_TRUE(Append("t", "dst", {"c"}).ok());
    EXPECT_EQ(Items("t", "src"), (std::vector<std::string>{"a", "b"}));
    EXPECT_EQ(Items("t", "dst"), (std::vector<std::string>{"a", "b", "c"}));
    {
        ::grpc::ClientContext ctx;
        asv1::ForkSessionRequest req;
        req.set_tenant("t");
        req.set_source("src");
        req.set_target("dst");
        asv1::ForkSessionResponse resp;
        EXPECT_EQ(stub_->ForkSession(&ctx, req, &resp).error_code(),
                  ::grpc::StatusCode::FAILED_PRECONDITION);
    }
}

TEST_P(AgentStateServiceTest, RecordsBatchScanAndDeletePrefix) {
    ASSERT_TRUE(Write("t", {{"cp/1", "a"}, {"cp/2", "b"}, {"cp/3", "c"}, {"w/1", "d"}}).ok());
    ASSERT_TRUE(Write("t", {{"cp/4", "e"}}, {"cp/1"}).ok());

    auto all = Scan("t", "cp/");
    EXPECT_EQ(Keys(all), (std::vector<std::string>{"cp/2", "cp/3", "cp/4"}));
    EXPECT_FALSE(all.has_more());

    auto page = Scan("t", "cp/", 2, /*reverse=*/true);
    EXPECT_EQ(Keys(page), (std::vector<std::string>{"cp/4", "cp/3"}));
    EXPECT_TRUE(page.has_more());

    EXPECT_EQ(Keys(Scan("t", "cp/", 0, false, "cp/2")), (std::vector<std::string>{"cp/3", "cp/4"}));

    {
        ::grpc::ClientContext ctx;
        asv1::GetRecordsRequest req;
        req.set_tenant("t");
        req.add_keys("cp/3");
        req.add_keys("cp/1");
        asv1::GetRecordsResponse resp;
        ASSERT_TRUE(stub_->GetRecords(&ctx, req, &resp).ok());
        ASSERT_EQ(resp.found_size(), 1);
        EXPECT_EQ(resp.found(0).key(), "cp/3");
        EXPECT_EQ(resp.found(0).value(), "c");
    }
    {
        ::grpc::ClientContext ctx;
        asv1::DeleteRecordPrefixRequest req;
        req.set_tenant("t");
        req.set_prefix("cp/");
        asv1::DeleteRecordPrefixResponse resp;
        ASSERT_TRUE(stub_->DeleteRecordPrefix(&ctx, req, &resp).ok());
        EXPECT_EQ(resp.removed(), 3u);
    }
    EXPECT_EQ(Keys(Scan("t", "")), (std::vector<std::string>{"w/1"}));
}

TEST_P(AgentStateServiceTest, ScanIsCappedPerPage) {
    std::vector<std::pair<std::string, std::string>> puts;
    for (int i = 0; i < 1200; ++i) {
        char k[16];
        std::snprintf(k, sizeof(k), "k%05d", i);
        puts.emplace_back(k, "");
    }
    ASSERT_TRUE(Write("t", puts).ok());
    auto first = Scan("t", "k");
    EXPECT_EQ(first.records_size(), 1000);
    EXPECT_TRUE(first.has_more());
    auto rest = Scan("t", "k", 0, false, first.records(999).key());
    EXPECT_EQ(rest.records_size(), 200);
    EXPECT_FALSE(rest.has_more());
}

TEST_P(AgentStateServiceTest, BlobStreamRoundTrip) {
    std::string data(3u << 20, '\0');
    for (std::size_t i = 0; i < data.size(); ++i) data[i] = static_cast<char>(i * 7);
    {
        ::grpc::ClientContext ctx;
        asv1::PutBlobResponse resp;
        auto w = stub_->PutBlob(&ctx, &resp);
        for (std::size_t off = 0; off < data.size(); off += (1u << 20)) {
            asv1::PutBlobChunk c;
            if (off == 0) {
                c.set_tenant("t");
                c.set_name("snap/1.tar");
            }
            c.set_data(data.substr(off, 1u << 20));
            ASSERT_TRUE(w->Write(c));
        }
        w->WritesDone();
        ASSERT_TRUE(w->Finish().ok());
        EXPECT_EQ(resp.size(), data.size());
    }
    {
        ::grpc::ClientContext ctx;
        asv1::GetBlobRequest req;
        req.set_tenant("t");
        req.set_name("snap/1.tar");
        auto r = stub_->GetBlob(&ctx, req);
        std::string got;
        asv1::BlobChunk c;
        while (r->Read(&c)) got += c.data();
        ASSERT_TRUE(r->Finish().ok());
        EXPECT_EQ(got, data);
    }
    {
        ::grpc::ClientContext ctx;
        asv1::StatBlobRequest req;
        req.set_tenant("t");
        req.set_name("snap/1.tar");
        asv1::StatBlobResponse resp;
        ASSERT_TRUE(stub_->StatBlob(&ctx, req, &resp).ok());
        EXPECT_TRUE(resp.exists());
        EXPECT_EQ(resp.size(), data.size());
    }
    {
        ::grpc::ClientContext ctx;
        asv1::DeleteBlobRequest req;
        req.set_tenant("t");
        req.set_name("snap/1.tar");
        asv1::DeleteBlobResponse resp;
        ASSERT_TRUE(stub_->DeleteBlob(&ctx, req, &resp).ok());
        EXPECT_TRUE(resp.existed());
    }
    {
        ::grpc::ClientContext ctx;
        asv1::GetBlobRequest req;
        req.set_tenant("t");
        req.set_name("snap/1.tar");
        auto r = stub_->GetBlob(&ctx, req);
        asv1::BlobChunk c;
        while (r->Read(&c)) {
        }
        EXPECT_EQ(r->Finish().error_code(), ::grpc::StatusCode::NOT_FOUND);
    }
}

TEST_P(AgentStateServiceTest, MissingTenantIsInvalidArgument) {
    EXPECT_EQ(Append("", "s", {"x"}).error_code(), ::grpc::StatusCode::INVALID_ARGUMENT);
    EXPECT_EQ(Write("", {{"k", "v"}}).error_code(), ::grpc::StatusCode::INVALID_ARGUMENT);
    EXPECT_EQ(Append("t", "", {"x"}).error_code(), ::grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_P(AgentStateServiceTest, TenantsAreIsolated) {
    ASSERT_TRUE(Append("alice", "s", {"a-secret"}).ok());
    ASSERT_TRUE(Append("bob", "s", {"b"}).ok());
    ASSERT_TRUE(Write("alice", {{"key", "alice-value"}}).ok());
    EXPECT_EQ(Items("bob", "s"), (std::vector<std::string>{"b"}));
    EXPECT_TRUE(Keys(Scan("bob", "")).empty());
    // A tenant whose name extends another's must not see its records either.
    EXPECT_TRUE(Keys(Scan("alic", "")).empty());
    EXPECT_TRUE(Keys(Scan("alicee", "")).empty());
    ::grpc::ClientContext ctx;
    asv1::GetRecordsRequest req;
    req.set_tenant("bob");
    req.add_keys("key");
    asv1::GetRecordsResponse resp;
    ASSERT_TRUE(stub_->GetRecords(&ctx, req, &resp).ok());
    EXPECT_EQ(resp.found_size(), 0);
}

TEST_P(AgentStateServiceTest, ConcurrentAppendsKeepEveryItem) {
    constexpr int kThreads = 8, kPer = 200;
    std::vector<std::thread> ts;
    for (int t = 0; t < kThreads; ++t) {
        ts.emplace_back([&, t] {
            for (int i = 0; i < kPer; ++i) {
                ASSERT_TRUE(
                    Append("t", "shared", {std::to_string(t) + ":" + std::to_string(i)}).ok());
            }
        });
    }
    for (auto& th : ts) th.join();
    const auto items = Items("t", "shared");
    ASSERT_EQ(items.size(), static_cast<std::size_t>(kThreads * kPer));
    std::set<std::string> uniq(items.begin(), items.end());
    EXPECT_EQ(uniq.size(), items.size());
    // Each thread's items appear in the order it appended them.
    std::vector<int> last(kThreads, -1);
    for (const auto& it : items) {
        const int t = std::stoi(it.substr(0, it.find(':')));
        const int i = std::stoi(it.substr(it.find(':') + 1));
        EXPECT_GT(i, last[t]);
        last[t] = i;
    }
}

TEST_P(AgentStateServiceTest, OversizeValueIsRejected) {
    // Just over the per-value limit but under gRPC's default receive limit
    // would be ideal; the limit and gRPC's default are both 4 MiB, so accept
    // either rejection path.
    const std::string big(AgentStateServiceImpl::kMaxValueBytes + 1, 'x');
    const auto code = Write("t", {{"k", big}}).error_code();
    EXPECT_TRUE(code == ::grpc::StatusCode::INVALID_ARGUMENT ||
                code == ::grpc::StatusCode::RESOURCE_EXHAUSTED)
        << code;
    EXPECT_TRUE(Keys(Scan("t", "")).empty());
}

TEST_P(AgentStateServiceTest, GetItemsPagesByBytes) {
    std::vector<std::string> all;
    for (int i = 0; i < 6; ++i) {
        all.push_back(std::string(1500 * 1024, static_cast<char>('a' + i)));
        ASSERT_TRUE(Append("t", "big", {all.back()}).ok());
    }
    std::vector<std::string> got;
    uint64_t before = 0;
    int pages = 0;
    for (;;) {
        ::grpc::ClientContext ctx;
        asv1::GetItemsRequest req;
        req.set_tenant("t");
        req.set_session("big");
        req.set_before_seq(before);
        asv1::GetItemsResponse resp;
        ASSERT_TRUE(stub_->GetItems(&ctx, req, &resp).ok());
        ++pages;
        std::size_t bytes = 0;
        for (const auto& it : resp.items()) bytes += it.size();
        EXPECT_LE(bytes, AgentStateServiceImpl::kMaxPageBytes + 1500 * 1024);
        got.insert(got.begin(), resp.items().begin(), resp.items().end());
        if (!resp.has_more()) break;
        before = resp.first_seq();
    }
    EXPECT_GT(pages, 1);
    EXPECT_EQ(got, all);
}

TEST_P(AgentStateServiceTest, ScanPageIsCappedByBytes) {
    for (int i = 0; i < 6; ++i) {
        ASSERT_TRUE(Write("t", {{"big/" + std::to_string(i), std::string(1500 * 1024, 'x')}}).ok());
    }
    auto first = Scan("t", "big/");
    EXPECT_TRUE(first.has_more());
    EXPECT_GE(first.records_size(), 1);
    EXPECT_LT(first.records_size(), 6);
    std::size_t bytes = 0;
    for (const auto& r : first.records()) bytes += r.value().size();
    EXPECT_LE(bytes, AgentStateServiceImpl::kMaxPageBytes + 1500 * 1024);
}

// ---- TLS: tenant comes from the client certificate ------------------------

namespace {

bool OpensslAvailable() { return std::system("openssl version >/dev/null 2>&1") == 0; }

std::string Slurp(const std::string& path) {
    std::ifstream in(path);
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
}

bool Sh(const std::string& cmd) { return std::system((cmd + " >/dev/null 2>&1").c_str()) == 0; }

}  // namespace

// "No such blob" must mean that there is none, not that the disk failed.
TEST(AgentStateServiceDisk, FailedBlobDeleteOrStatIsAnError) {
    if (::geteuid() == 0) GTEST_SKIP() << "permissions do not stop root";
    const std::string dir = (std::filesystem::temp_directory_path() /
                             ("agent_state_disk_" + std::to_string(::getpid()))).string();
    std::string err;
    const auto state = StateDir::Open(dir, {}, &err);
    ASSERT_TRUE(state) << err;
    AgentStateServiceImpl svc(*state);
    ::grpc::ServerBuilder b;
    int port = 0;
    b.AddListeningPort("127.0.0.1:0", ::grpc::InsecureServerCredentials(), &port);
    b.RegisterService(&svc);
    auto server = b.BuildAndStart();
    ASSERT_TRUE(server);
    auto stub = asv1::AgentState::NewStub(::grpc::CreateChannel(
        "127.0.0.1:" + std::to_string(port), ::grpc::InsecureChannelCredentials()));

    auto remove = [&](bool* existed) {
        ::grpc::ClientContext ctx;
        asv1::DeleteBlobRequest req;
        req.set_tenant("t");
        req.set_name("n");
        asv1::DeleteBlobResponse resp;
        auto st  = stub->DeleteBlob(&ctx, req, &resp);
        *existed = resp.existed();
        return st;
    };
    auto stat = [&](bool* exists) {
        ::grpc::ClientContext ctx;
        asv1::StatBlobRequest req;
        req.set_tenant("t");
        req.set_name("n");
        asv1::StatBlobResponse resp;
        auto st = stub->StatBlob(&ctx, req, &resp);
        *exists = resp.exists();
        return st;
    };

    auto w = state->blobs->Create("t", "n", "", {}, &err);
    ASSERT_TRUE(w && w->Write("x", 1, &err) && w->Commit(&err) == CommitResult::kDone) << err;
    bool there = false;
    ::chmod((dir + "/blobs").c_str(), 0500);
    EXPECT_EQ(remove(&there).error_code(), ::grpc::StatusCode::INTERNAL);
    ::chmod((dir + "/blobs").c_str(), 0600);
    EXPECT_EQ(stat(&there).error_code(), ::grpc::StatusCode::INTERNAL);
    ::chmod((dir + "/blobs").c_str(), 0700);
    EXPECT_TRUE(stat(&there).ok());
    EXPECT_TRUE(there);
    EXPECT_TRUE(remove(&there).ok());
    EXPECT_TRUE(there);
    EXPECT_TRUE(remove(&there).ok());
    EXPECT_FALSE(there);
    server->Shutdown();
    std::filesystem::remove_all(dir);
}

TEST(AgentStateServiceTls, TlsTenantComesFromCertificate) {
    if (!OpensslAvailable()) GTEST_SKIP() << "openssl(1) not on PATH";
    const std::string tmpl =
        std::string(std::getenv("TMPDIR") ? std::getenv("TMPDIR") : "/tmp") + "/agentstate-tls-XXXXXX";
    std::vector<char> buf(tmpl.begin(), tmpl.end());
    buf.push_back('\0');
    ASSERT_NE(mkdtemp(buf.data()), nullptr);
    const std::string d(buf.data());
    ASSERT_TRUE(Sh("openssl genrsa -out " + d + "/ca.key 2048"));
    ASSERT_TRUE(Sh("openssl req -x509 -new -key " + d + "/ca.key -days 30 -subj '/CN=as-ca' -out " +
                   d + "/ca.crt"));
    ASSERT_TRUE(Sh("openssl genrsa -out " + d + "/server.key 2048"));
    ASSERT_TRUE(Sh("openssl req -new -key " + d + "/server.key -subj '/CN=as-server' -out " + d +
                   "/server.csr"));
    ASSERT_TRUE(Sh("printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\\n' > " + d + "/san.ext"));
    ASSERT_TRUE(Sh("openssl x509 -req -in " + d + "/server.csr -CA " + d + "/ca.crt -CAkey " + d +
                   "/ca.key -CAcreateserial -days 30 -extfile " + d + "/san.ext -out " + d +
                   "/server.crt"));
    ASSERT_TRUE(Sh("openssl genrsa -out " + d + "/client.key 2048"));
    ASSERT_TRUE(Sh("openssl req -new -key " + d + "/client.key -subj '/CN=acme' -out " + d +
                   "/client.csr"));
    ASSERT_TRUE(Sh("openssl x509 -req -in " + d + "/client.csr -CA " + d + "/ca.crt -CAkey " + d +
                   "/ca.key -CAcreateserial -days 30 -out " + d + "/client.crt"));

    std::string err;
    const auto state = StateDir::Open("", {}, &err);
    ASSERT_TRUE(state) << err;
    AgentStateServiceImpl svc(*state);
    svc.EnableCertTenant(nullptr);
    kvcache::node::security::MtlsRegistry  list;
    std::vector<std::string>               differences;
    kvcache::node::security::IdentityCheck check(
        &list, [&](const std::string& line) { differences.push_back(line); });
    list.Replace({}, {}, 1);
    svc.SetIdentityCheck(&check);
    GrpcServer::Options o;
    o.bind_host         = "127.0.0.1";
    o.port              = 0;
    o.tls_ca_pem_path   = d + "/ca.crt";
    o.tls_cert_pem_path = d + "/server.crt";
    o.tls_key_pem_path  = d + "/server.key";
    GrpcServer server(o, &svc);
    ASSERT_TRUE(server.Ok()) << server.error();

    ::grpc::SslCredentialsOptions so;
    so.pem_root_certs  = Slurp(d + "/ca.crt");
    so.pem_cert_chain  = Slurp(d + "/client.crt");
    so.pem_private_key = Slurp(d + "/client.key");
    ::grpc::ChannelArguments args;
    // Match the server CN; the SAN from -extfile does not survive every host's quoting.
    args.SetSslTargetNameOverride("as-server");
    auto stub = asv1::AgentState::NewStub(::grpc::CreateCustomChannel(
        "127.0.0.1:" + std::to_string(server.BoundPort()), ::grpc::SslCredentials(so), args));

    auto append = [&](const std::string& tenant) {
        ::grpc::ClientContext ctx;
        asv1::AppendItemsRequest req;
        req.set_tenant(tenant);
        req.set_session("s");
        req.add_items("x");
        asv1::AppendItemsResponse resp;
        return stub->AppendItems(&ctx, req, &resp);
    };
    EXPECT_TRUE(append("acme").ok());
    EXPECT_TRUE(append("").ok());  // empty = the certificate's tenant
    EXPECT_EQ(append("other").error_code(), ::grpc::StatusCode::PERMISSION_DENIED);

    // Nobody is listed, but both requests were served. The one that is refused today
    // as well is no difference.
    ASSERT_EQ(differences.size(), 2u);
    for (const auto& d : differences) EXPECT_NE(d.find("(session): CN 'acme' would be refused"), std::string::npos) << d;
    kvcache::node::security::Identity id;
    id.tenant = id.data = "0123";
    list.Replace({{"acme", id}}, {}, 2);
    EXPECT_TRUE(append("").ok());
    ASSERT_EQ(differences.size(), 3u);
    EXPECT_NE(differences[2].find("would get the data '0123' of tenant '0123'"), std::string::npos)
        << differences[2];
    EXPECT_EQ(append("0123").error_code(), ::grpc::StatusCode::PERMISSION_DENIED);
    ASSERT_EQ(differences.size(), 4u);  // the list would let it in
    EXPECT_NE(differences[3].find("is refused today, and would get the data '0123'"), std::string::npos)
        << differences[3];

    // All three successful appends landed under the cert's tenant.
    ::grpc::ClientContext ctx;
    asv1::GetItemsRequest req;
    req.set_session("s");
    asv1::GetItemsResponse resp;
    ASSERT_TRUE(stub->GetItems(&ctx, req, &resp).ok());
    EXPECT_EQ(resp.items_size(), 3);
    server.Stop();
    Sh("rm -rf " + d);
}

// ---- Only the list of tenants counts ---------------------------------------

namespace {

using ::grpc::StatusCode;
namespace security = kvcache::node::security;

struct OnlyListedTls : ::testing::Test {
    void SetUp() override {
        if (!ca.Ok()) GTEST_SKIP() << "openssl(1) not on PATH";
        ASSERT_TRUE(ca.Make("acme", "acme"));
        std::string err;
        state = StateDir::Open(ca.Path("state"), {}, &err);
        ASSERT_TRUE(state) << err;
        svc = std::make_unique<AgentStateServiceImpl>(*state);
        svc->EnableCertTenant(nullptr);
        svc->SetIdentityGate(&gate);
        server = std::make_unique<GrpcServer>(ca.Listener(), svc.get());
        ASSERT_TRUE(server->Ok()) << server->error();
        stub = asv1::AgentState::NewStub(ca.Connect(server->BoundPort(), "acme"));
    }
    void TearDown() override {
        if (server) server->Stop();
    }

    // acme acts for the tenant 0af, whose data has this name.
    void List(const std::string& data) {
        security::Identity id;
        id.tenant = "0af";
        id.data   = data;
        list.Replace({{"acme", id}}, {}, list.List().version + 1);
    }
    void ListNobody() { list.Replace({}, {}, list.List().version + 1); }

    ::grpc::Status Append(const std::string& tenant) {
        ::grpc::ClientContext    ctx;
        asv1::AppendItemsRequest req;
        req.set_tenant(tenant);
        req.set_session("s");
        req.add_items("x");
        asv1::AppendItemsResponse resp;
        return stub->AppendItems(&ctx, req, &resp);
    }
    int Items() {
        ::grpc::ClientContext ctx;
        asv1::GetItemsRequest req;
        req.set_session("s");
        asv1::GetItemsResponse resp;
        const auto             s = stub->GetItems(&ctx, req, &resp);
        EXPECT_TRUE(s.ok()) << s.error_message();
        return resp.items_size();
    }
    // Uploads "ab" in two pieces, and calls `between` when the node has the first one.
    ::grpc::Status Upload(const std::function<void()>& between) {
        const auto files = [&] {
            std::error_code ec;
            int             n = 0;
            for (std::filesystem::recursive_directory_iterator it(ca.Path("state"), ec), end; !ec && it != end; it.increment(ec)) {
                n += it->is_regular_file(ec);
            }
            return n;
        };
        const int             before = files();
        ::grpc::ClientContext ctx;
        asv1::PutBlobResponse resp;
        auto                  out = stub->PutBlob(&ctx, &resp);
        asv1::PutBlobChunk    chunk;
        chunk.set_name("b");
        chunk.set_data("a");
        EXPECT_TRUE(out->Write(chunk));
        const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (files() == before && std::chrono::steady_clock::now() < end) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_GT(files(), before);
        between();
        chunk.set_data("b");
        out->Write(chunk);
        out->WritesDone();
        return out->Finish();
    }
    bool HasBlob() {
        ::grpc::ClientContext ctx;
        asv1::StatBlobRequest req;
        req.set_name("b");
        asv1::StatBlobResponse resp;
        EXPECT_TRUE(stub->StatBlob(&ctx, req, &resp).ok());
        return resp.exists();
    }

    TestCa                                 ca;
    security::MtlsRegistry                 list;
    security::IdentityGate                 gate{&list};
    std::optional<StateDir>                state;
    std::unique_ptr<AgentStateServiceImpl> svc;
    std::unique_ptr<GrpcServer>            server;
    std::unique_ptr<asv1::AgentState::Stub> stub;
};

}  // namespace

TEST_P(AgentStateServiceTest, WithoutACertificateNobodyIsListed) {
    security::MtlsRegistry list;
    security::IdentityGate gate(&list);
    svc_->SetIdentityGate(&gate);
    security::Identity id;
    id.tenant = id.data = "t";
    list.Replace({{"t", id}}, {}, 1);
    ::grpc::ClientContext ctx;
    asv1::GetItemsRequest req;
    req.set_tenant("t");
    req.set_session("s");
    asv1::GetItemsResponse resp;
    EXPECT_EQ(stub_->GetItems(&ctx, req, &resp).error_code(), StatusCode::PERMISSION_DENIED);
}

TEST_F(OnlyListedTls, TheListSaysWhoGetsWhichData) {
    EXPECT_EQ(Append("").error_code(), StatusCode::UNAVAILABLE);  // the list has not been read
    ListNobody();
    EXPECT_EQ(Append("").error_code(), StatusCode::PERMISSION_DENIED);
    EXPECT_EQ(Append("acme").error_code(), StatusCode::PERMISSION_DENIED);

    List("acme-data");
    for (const char* tenant : {"", "0af", "acme-data"}) EXPECT_TRUE(Append(tenant).ok()) << tenant;
    const auto s = Append("acme");  // what the certificate says is no name of a tenant any more
    EXPECT_EQ(s.error_code(), StatusCode::PERMISSION_DENIED);
    EXPECT_EQ(s.error_message().find("acme-data"), std::string::npos) << s.error_message();
    EXPECT_EQ(Items(), 3);
    List("other-data");
    EXPECT_EQ(Items(), 0);
    List("acme-data");
    EXPECT_EQ(Items(), 3);

    ListNobody();
    EXPECT_EQ(Append("").error_code(), StatusCode::PERMISSION_DENIED);
}

TEST_F(OnlyListedTls, AnUploadIsLookedAtAgainBeforeItCounts) {
    List("acme-data");
    EXPECT_EQ(Upload([&] { ListNobody(); }).error_code(), StatusCode::PERMISSION_DENIED);
    List("acme-data");
    EXPECT_FALSE(HasBlob());
    // The data that it was meant for belongs to somebody else by now.
    EXPECT_EQ(Upload([&] { List("other-data"); }).error_code(), StatusCode::ABORTED);
    EXPECT_FALSE(HasBlob());
    List("acme-data");
    EXPECT_FALSE(HasBlob());
    EXPECT_TRUE(Upload([&] { List("acme-data"); }).ok());  // another list, the same data
    EXPECT_TRUE(HasBlob());
}

TEST_F(OnlyListedTls, ADownloadEndsWithTheIdentity) {
    List("acme-data");
    std::string err;
    auto        w = state->blobs->Create("acme-data", "b", "", {}, &err);
    ASSERT_TRUE(w) << err;
    const std::string mib(1 << 20, 'x');
    for (int i = 0; i < 64; ++i) ASSERT_TRUE(w->Write(mib.data(), mib.size(), &err)) << err;
    ASSERT_EQ(w->Commit(&err), CommitResult::kDone) << err;

    ::grpc::ClientContext ctx;
    asv1::GetBlobRequest  req;
    req.set_name("b");
    auto            in = stub->GetBlob(&ctx, req);
    asv1::BlobChunk chunk;
    ASSERT_TRUE(in->Read(&chunk));
    ListNobody();
    std::size_t got = chunk.data().size();
    while (in->Read(&chunk)) got += chunk.data().size();
    EXPECT_EQ(in->Finish().error_code(), StatusCode::PERMISSION_DENIED);
    EXPECT_LT(got, 64u << 20);
}

// ---- Wiring: NodeData and AgentState on one GrpcServer --------------------

TEST(AgentStateServiceWiring, TwoServicesShareOnePort) {
    kv_ctx_config_t cfg{};
    cfg.abi_version = KVCACHE_ABI_VERSION;
    cfg.tenant_id   = "wiring-tenant";
    cfg.model_id    = "wiring-model";
    kv_ctx_t* kctx  = nullptr;
    ASSERT_EQ(kv_ctx_open(&cfg, &kctx), KV_OK);
    kvcache::node::grpc_server::NodeDataServiceImpl node_data(kctx);

    std::string err;
    const auto state = StateDir::Open("", {}, &err);
    ASSERT_TRUE(state) << err;
    AgentStateServiceImpl agent_state(*state);

    GrpcServer::Options o;
    o.bind_host = "127.0.0.1";
    o.port      = 0;
    GrpcServer server(o, std::vector<::grpc::Service*>{&node_data, &agent_state});
    ASSERT_TRUE(server.Ok()) << server.error();
    auto ch = ::grpc::CreateChannel("127.0.0.1:" + std::to_string(server.BoundPort()),
                                    ::grpc::InsecureChannelCredentials());
    {
        auto stub = asv1::AgentState::NewStub(ch);
        ::grpc::ClientContext ctx;
        asv1::AppendItemsRequest req;
        req.set_tenant("t");
        req.set_session("s");
        req.add_items("x");
        asv1::AppendItemsResponse resp;
        EXPECT_TRUE(stub->AppendItems(&ctx, req, &resp).ok());
    }
    {
        // Two values just under the per-value limit in one request: more
        // than gRPC's default 4 MiB message size.
        auto stub = asv1::AgentState::NewStub(ch);
        ::grpc::ClientContext ctx;
        asv1::AppendItemsRequest req;
        req.set_tenant("t");
        req.set_session("two-big");
        req.add_items(std::string(2500 * 1024, 'a'));
        req.add_items(std::string(2500 * 1024, 'b'));
        asv1::AppendItemsResponse resp;
        auto st = stub->AppendItems(&ctx, req, &resp);
        EXPECT_TRUE(st.ok()) << st.error_message();
    }
    {
        auto stub = kvcache::proto::NodeData::NewStub(ch);
        ::grpc::ClientContext ctx;
        kvcache::proto::LookupRequest req;
        kvcache::proto::LookupResponse resp;
        EXPECT_NE(stub->Lookup(&ctx, req, &resp).error_code(), ::grpc::StatusCode::UNIMPLEMENTED);
    }
    server.Stop();
    kv_ctx_close(kctx);
}
