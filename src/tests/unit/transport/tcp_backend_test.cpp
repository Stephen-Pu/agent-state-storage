// TcpBackend: cross-instance Pull over a real TCP socket.
//
// We spin up two TcpBackend instances in the same process, bound to
// distinct OS-picked ports. Backend "server" registers a buffer with
// known content; backend "client" imports the server's descriptor,
// allocates a destination buffer, and issues a Pull. Verify the bytes
// transit through the real socket and land in client's destination.
//
// This exercises the full INixlBackend distributed surface: ExportMr +
// ImportRemoteMr + Pull-over-network. When a UCX or RDMA backend lands
// in Phase C-2 it must pass the same kinds of contract tests.
#include "transport/tcp_backend.h"
#include "transport/nixl_wrapper.h"

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <memory>
#include <numeric>
#include <thread>
#include <vector>

using namespace kvcache::node::transport;

namespace {
BackendOptions OnLocalhost(uint32_t port = 0) {
    BackendOptions o;
    o.name = "tcp";
    o.bind_host = "127.0.0.1";
    o.bind_port = port;
    return o;
}

// A client that speaks the wire format itself, so it can break the rules.
class RawClient {
   public:
    explicit RawClient(const TcpBackend& b) : fd_(::socket(AF_INET, SOCK_STREAM, 0)) {
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port   = htons(b.ListenerPort());
        ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
        EXPECT_EQ(::connect(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
        const timeval wait{5, 0};
        ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &wait, sizeof(wait));
    }
    ~RawClient() { Close(); }
    void Close() {
        if (fd_ >= 0) ::close(fd_);
        fd_ = -1;
    }
    void Reset() {
        const linger reset{1, 0};
        ::setsockopt(fd_, SOL_SOCKET, SO_LINGER, &reset, sizeof(reset));
        Close();
    }
    void Send(const std::vector<uint8_t>& b) const { ::send(fd_, b.data(), b.size(), 0); }
    // op 1 = GET, 2 = PUT
    void Request(uint8_t op, uint32_t key, uint64_t offset, uint64_t length) const {
        std::vector<uint8_t> r(21);
        r[0] = op;
        std::memcpy(&r[1], &key, 4);
        std::memcpy(&r[5], &offset, 8);
        std::memcpy(&r[13], &length, 8);
        Send(r);
    }
    int Status() const {
        uint8_t s = 0;
        return ::recv(fd_, &s, 1, 0) == 1 ? s : -1;
    }

   private:
    int fd_;
};

// A transfer between two backends that behave.
bool Works(TcpBackend& server) {
    TcpBackend           client(OnLocalhost());
    std::vector<uint8_t> src(64, 7), dst(64);
    std::string          err;
    const MrKey          key = server.RegisterRegion(src.data(), src.size(), &err);
    RemoteMrDescriptor   desc;
    server.ExportMr(key, &desc, &err);
    const MrKey       to   = client.RegisterRegion(dst.data(), dst.size(), &err);
    const MrKey       from = client.ImportRemoteMr(desc, &err);
    const PullRequest r{to, 0, from, 0, dst.size()};
    const bool        ok = client.Pull(r, &err) != kInvalidCompletionId && dst == src;
    server.UnregisterRegion(key);
    return ok;
}
}  // namespace

// The end of the range is computed from two numbers of the client.
TEST(TcpBackendTest, NothingOutsideTheRegionCanBeReachedThroughOverflow) {
    TcpBackend           b(OnLocalhost());
    std::vector<uint8_t> memory(4096, 0x55);
    std::string          err;
    const MrKey key = b.RegisterRegion(memory.data() + 1024, 1024, &err);
    const auto  before = static_cast<uint64_t>(-512);
    RawClient   get(b), put(b);
    get.Request(1, key, before, 1024);
    EXPECT_EQ(get.Status(), 3);
    put.Request(2, key, before, 1024);
    put.Send(std::vector<uint8_t>(1024, 0xEE));
    EXPECT_NE(put.Status(), 0);  // 3, or lost as the server closes at once
    EXPECT_EQ(memory, std::vector<uint8_t>(4096, 0x55));

    std::vector<uint8_t> other(1024, 1);
    const MrKey          local = b.RegisterRegion(other.data(), other.size(), &err);
    EXPECT_EQ(b.Pull({local, 0, key, before, 1024}, &err), kInvalidCompletionId);
    EXPECT_EQ(b.Pull({key, before, local, 0, 1024}, &err), kInvalidCompletionId);
    EXPECT_EQ(b.Push({local, 0, key, before, 1024}, &err), kInvalidCompletionId);
    EXPECT_EQ(b.Push({key, before, local, 0, 1024}, &err), kInvalidCompletionId);
    EXPECT_EQ(memory, std::vector<uint8_t>(4096, 0x55));
}

TEST(TcpBackendTest, PeerThatHangsUpDoesNotEndTheProcess) {
    TcpBackend           b(OnLocalhost());
    std::vector<uint8_t> src(8 << 20);
    std::string          err;
    const MrKey          key = b.RegisterRegion(src.data(), src.size(), &err);
    for (int i = 0; i < 100; ++i) {
        RawClient c(b);
        c.Request(1, key, 0, src.size());
        std::this_thread::sleep_for(std::chrono::microseconds(i % 5 * 100));
        c.Reset();
    }
    EXPECT_TRUE(Works(b));
}

TEST(TcpBackendTest, SilentPeerDoesNotBlockTheOthersForLong) {
    auto o       = OnLocalhost();
    o.io_timeout = std::chrono::milliseconds(300);
    TcpBackend b(o);
    RawClient  silent(b);
    std::atomic<bool> done{false};
    std::thread give_up([&] {  // or the test would never end if this fails
        for (int i = 0; i < 80 && !done; ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        silent.Close();
    });
    const auto start = std::chrono::steady_clock::now();
    EXPECT_TRUE(Works(b));
    EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(2));
    done = true;
    give_up.join();
}

TEST(TcpBackendTest, EndsWhileAPeerIsConnected) {
    auto      b = std::make_unique<TcpBackend>(OnLocalhost());
    RawClient silent(*b);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    std::atomic<bool> done{false};
    std::thread give_up([&] {  // or the test would never end if this fails
        for (int i = 0; i < 80 && !done; ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        silent.Close();
    });
    const auto start = std::chrono::steady_clock::now();
    b.reset();
    EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(2));
    done = true;
    give_up.join();
}

// Whoever unregisters a region may free the memory or give it to others.
TEST(TcpBackendTest, NothingArrivesAfterTheRegionIsUnregistered) {
    TcpBackend           b(OnLocalhost());
    std::vector<uint8_t> memory(1 << 16, 0x55);
    std::string          err;
    const MrKey          key = b.RegisterRegion(memory.data(), memory.size(), &err);
    RawClient            slow(b);
    slow.Request(2, key, 0, memory.size());
    slow.Send(std::vector<uint8_t>(1000, 0xEE));
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    const auto start = std::chrono::steady_clock::now();
    b.UnregisterRegion(key);
    EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(2));
    std::fill(memory.begin(), memory.end(), 0x55);
    slow.Send(std::vector<uint8_t>(1000, 0xEE));
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_EQ(memory, std::vector<uint8_t>(1 << 16, 0x55));
    EXPECT_TRUE(Works(b));
}

TEST(TcpBackendTest, ListenerBindsAndExposesPort) {
    TcpBackend b(OnLocalhost());
    ASSERT_TRUE(b.Ok());
    EXPECT_GT(b.ListenerPort(), 0u);
}

TEST(TcpBackendTest, RegisterAndResolveLocalMr) {
    TcpBackend b(OnLocalhost());
    ASSERT_TRUE(b.Ok());
    std::vector<uint8_t> buf(1024, 0xAB);
    std::string err;
    auto k = b.RegisterRegion(buf.data(), buf.size(), &err);
    ASSERT_NE(k, kInvalidMrKey) << err;

    void* addr = nullptr; std::size_t n = 0;
    EXPECT_TRUE(b.ResolveRegion(k, &addr, &n));
    EXPECT_EQ(addr, buf.data());
    EXPECT_EQ(n,    buf.size());

    b.UnregisterRegion(k);
    EXPECT_FALSE(b.ResolveRegion(k, &addr, &n));
}

TEST(TcpBackendTest, IntraInstancePullIsMemcpy) {
    TcpBackend b(OnLocalhost());
    ASSERT_TRUE(b.Ok());
    std::vector<uint8_t> src(256), dst(256, 0);
    std::iota(src.begin(), src.end(), 0);

    std::string err;
    auto sk = b.RegisterRegion(src.data(), src.size(), &err);
    auto dk = b.RegisterRegion(dst.data(), dst.size(), &err);
    PullRequest r{dk, 0, sk, 0, 256};
    auto cid = b.Pull(r, &err);
    ASSERT_NE(cid, kInvalidCompletionId) << err;
    EXPECT_TRUE(b.Wait(cid, 100, &err));
    EXPECT_EQ(std::memcmp(src.data(), dst.data(), 256), 0);
}

TEST(TcpBackendTest, ExportImportRoundTripDescriptor) {
    TcpBackend b(OnLocalhost());
    ASSERT_TRUE(b.Ok());
    std::vector<uint8_t> buf(1024, 0xCD);
    std::string err;
    auto k = b.RegisterRegion(buf.data(), buf.size(), &err);
    ASSERT_NE(k, kInvalidMrKey);

    RemoteMrDescriptor desc;
    ASSERT_TRUE(b.ExportMr(k, &desc, &err)) << err;
    ASSERT_FALSE(desc.opaque.empty());

    // Reimporting in the SAME backend is allowed — the imported handle
    // refers to the same address but goes through the network path on
    // Pull. We use a separate test below for actual two-instance flow.
    auto imported = b.ImportRemoteMr(desc, &err);
    ASSERT_NE(imported, kInvalidMrKey) << err;

    void* addr = nullptr; std::size_t n = 0;
    EXPECT_TRUE(b.ResolveRegion(imported, &addr, &n));
    EXPECT_EQ(addr, nullptr);          // remote MR has no local address
    EXPECT_EQ(n,    buf.size());        // but its size IS reported
}

TEST(TcpBackendTest, CrossInstancePullOverSocket) {
    // Two backends, two ports, one process. The "server" backend holds
    // the source bytes; the "client" backend imports the descriptor and
    // pulls into its own dst buffer.
    TcpBackend server(OnLocalhost());
    TcpBackend client(OnLocalhost());
    ASSERT_TRUE(server.Ok());
    ASSERT_TRUE(client.Ok());
    ASSERT_NE(server.ListenerPort(), client.ListenerPort());

    // Server registers a buffer with a known pattern.
    constexpr std::size_t kBytes = 4096;
    std::vector<uint8_t> src(kBytes);
    for (std::size_t i = 0; i < kBytes; ++i) {
        src[i] = static_cast<uint8_t>(i & 0xff);
    }
    std::string err;
    auto server_key = server.RegisterRegion(src.data(), src.size(), &err);
    ASSERT_NE(server_key, kInvalidMrKey) << err;

    // Server exports the descriptor; in real life this would be shipped
    // over gRPC. Here we hand it directly to client.
    RemoteMrDescriptor desc;
    ASSERT_TRUE(server.ExportMr(server_key, &desc, &err)) << err;
    auto client_remote = client.ImportRemoteMr(desc, &err);
    ASSERT_NE(client_remote, kInvalidMrKey) << err;

    // Client allocates a destination and registers it locally.
    std::vector<uint8_t> dst(kBytes, 0);
    auto client_local = client.RegisterRegion(dst.data(), dst.size(), &err);
    ASSERT_NE(client_local, kInvalidMrKey);

    // Pull.
    PullRequest r{client_local, 0, client_remote, 0, kBytes};
    auto cid = client.Pull(r, &err);
    ASSERT_NE(cid, kInvalidCompletionId) << err;
    EXPECT_TRUE(client.Wait(cid, 1000, &err));

    // Verify bytes match.
    EXPECT_EQ(std::memcmp(src.data(), dst.data(), kBytes), 0);
}

TEST(TcpBackendTest, CrossInstancePullPartialOffset) {
    TcpBackend server(OnLocalhost());
    TcpBackend client(OnLocalhost());

    // Source = 1024 bytes 0xEE, destination = 1024 bytes 0x00. Pull only
    // bytes [256, 256+512). Verify dst[0..256) == 0x00, dst[256..768) ==
    // 0xEE, dst[768..1024) == 0x00.
    std::vector<uint8_t> src(1024, 0xEE);
    std::vector<uint8_t> dst(1024, 0x00);
    std::string err;

    auto sk = server.RegisterRegion(src.data(), src.size(), &err);
    RemoteMrDescriptor desc;
    server.ExportMr(sk, &desc, &err);
    auto remote = client.ImportRemoteMr(desc, &err);
    auto dk = client.RegisterRegion(dst.data(), dst.size(), &err);

    PullRequest r{dk, 256, remote, 256, 512};
    auto cid = client.Pull(r, &err);
    ASSERT_NE(cid, kInvalidCompletionId) << err;
    EXPECT_TRUE(client.Wait(cid, 1000, &err));

    for (std::size_t i = 0; i < 256; ++i)        EXPECT_EQ(dst[i], 0x00);
    for (std::size_t i = 256; i < 768; ++i)      EXPECT_EQ(dst[i], 0xEE);
    for (std::size_t i = 768; i < 1024; ++i)     EXPECT_EQ(dst[i], 0x00);
}

TEST(TcpBackendTest, PullRejectsOutOfBoundsOffset) {
    TcpBackend server(OnLocalhost());
    TcpBackend client(OnLocalhost());

    std::vector<uint8_t> src(100), dst(100);
    std::string err;
    auto sk = server.RegisterRegion(src.data(), src.size(), &err);
    RemoteMrDescriptor desc;
    server.ExportMr(sk, &desc, &err);
    auto remote = client.ImportRemoteMr(desc, &err);
    auto dk = client.RegisterRegion(dst.data(), dst.size(), &err);

    // src_off + bytes = 50 + 100 = 150 > 100; should fail at the client's
    // pre-flight bounds check, before any socket I/O.
    PullRequest r{dk, 0, remote, 50, 100};
    EXPECT_EQ(client.Pull(r, &err), kInvalidCompletionId);
    EXPECT_FALSE(err.empty());
}

// Phase M-6 — Push: server has the bytes (src local), peer's dst is
// imported-remote. Server connects to peer's listener via the PUT op
// and deposits the bytes into peer's local MR.
TEST(TcpBackendTest, PushDepositsBytesIntoPeerMr) {
    TcpBackend server(OnLocalhost());
    TcpBackend peer(OnLocalhost());
    ASSERT_TRUE(server.Ok());
    ASSERT_TRUE(peer.Ok());

    constexpr std::size_t kBytes = 4096;
    std::vector<uint8_t> src(kBytes);
    for (std::size_t i = 0; i < kBytes; ++i) {
        src[i] = static_cast<uint8_t>((i * 37 + 5) & 0xff);
    }
    std::vector<uint8_t> dst(kBytes, 0);

    std::string err;
    // Peer registers its dst buffer and exports a descriptor pointing
    // at *its* listener.
    auto peer_local_dst = peer.RegisterRegion(dst.data(), dst.size(), &err);
    ASSERT_NE(peer_local_dst, kInvalidMrKey);
    RemoteMrDescriptor peer_dst_desc;
    ASSERT_TRUE(peer.ExportMr(peer_local_dst, &peer_dst_desc, &err)) << err;

    // Server imports the peer's descriptor → server-side remote-MR
    // key referring to peer's listener.
    auto server_remote_dst = server.ImportRemoteMr(peer_dst_desc, &err);
    ASSERT_NE(server_remote_dst, kInvalidMrKey) << err;
    EXPECT_TRUE(server.IsRemote(server_remote_dst));

    // Server registers its src bytes locally.
    auto server_local_src = server.RegisterRegion(src.data(), src.size(), &err);
    ASSERT_NE(server_local_src, kInvalidMrKey);
    EXPECT_FALSE(server.IsRemote(server_local_src));

    PushRequest r{server_local_src, 0, server_remote_dst, 0, kBytes};
    auto cid = server.Push(r, &err);
    ASSERT_NE(cid, kInvalidCompletionId) << err;
    EXPECT_TRUE(server.Wait(cid, 1000, &err));

    // Bytes landed in peer's dst buffer.
    EXPECT_EQ(std::memcmp(src.data(), dst.data(), kBytes), 0);
}

// Whoever names the target of a transfer may name this backend itself. Then
// the bytes would land in a region that somebody else uses.
TEST(TcpBackendTest, DoesNotConnectToItself) {
    for (const char* bound : {"127.0.0.1", "0.0.0.0"}) {
        BackendOptions o;
        o.bind_host = bound;
        TcpBackend  self(o), peer(o);
        std::string src(64, 's'), dst(64, 'd'), err;
        const auto  from = self.RegisterRegion(src.data(), src.size(), &err);
        for (TcpBackend* to : {&self, &peer}) {
            RemoteMrDescriptor d;
            ASSERT_TRUE(to->ExportMr(to->RegisterRegion(dst.data(), dst.size(), &err), &d, &err));
            const auto at = self.ImportRemoteMr(d, &err);
            EXPECT_EQ(self.Push({from, 0, at, 0, src.size()}, &err) != 0, to == &peer) << bound;
            EXPECT_EQ(dst, to == &peer ? src : std::string(64, 'd')) << bound;
        }
    }
}

TEST(TcpBackendTest, PushRejectsRemoteSrc) {
    TcpBackend a(OnLocalhost());
    TcpBackend b(OnLocalhost());
    std::vector<uint8_t> buf(64);
    std::string err;
    auto a_key = a.RegisterRegion(buf.data(), buf.size(), &err);
    RemoteMrDescriptor desc;
    a.ExportMr(a_key, &desc, &err);
    auto b_remote_of_a = b.ImportRemoteMr(desc, &err);

    // Push requires src_mr to be local — feeding it a remote key
    // must fail with a clear error, not crash.
    PushRequest r{b_remote_of_a, 0, b_remote_of_a, 0, 64};
    EXPECT_EQ(b.Push(r, &err), kInvalidCompletionId);
    EXPECT_NE(err.find("src_mr is not local"), std::string::npos);
}

TEST(TcpBackendTest, FactoryCreatesTcpBackend) {
    BackendOptions o = OnLocalhost();
    std::string err;
    auto b = CreateBackend(o, &err);
    ASSERT_NE(b, nullptr) << err;
    EXPECT_EQ(b->Name(), "tcp");
}
