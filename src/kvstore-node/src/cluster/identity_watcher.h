// LLD §5.2 — node-side mTLS identity table sync.
//
// Phase B8.3 — the consumer half of SPIFFE/table tenant binding. B8.2's
// MtlsRegistry::ResolveTenant resolves a peer cert to its authoritative
// tenant via a table the CP publishes; B8.3 is the watcher that keeps
// that table fresh from etcd.
//
// The operator writes one JSON entry per identity under
// /kvcache/identities/<cluster>/<tenant>/<id>:
//
//   { "spiffe_id": "spiffe://td/tenant/acme",   // optional
//     "cn":        "acme.client",               // optional
//     "tenant":    "acme",                       // authoritative tenant
//     "kind":      "tenant" }                    // optional
//
// IdentityWatcher subscribes first and then reads, and reads the whole list
// again after each change. A change in between is seen by one of the two, and
// removing an identity from one tenant does not remove it from another.
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <string>
#include <thread>

#include "cluster/etcd_client.h"
#include "security/mtls.h"

namespace kvcache::node::cluster {

// Default etcd prefix the CP publishes identity entries under.
inline constexpr const char* kIdentitiesPrefix = "/kvcache/identities/";

class IdentityWatcher {
   public:
    struct Options {
        // Ends with a slash. The default covers every cluster of this etcd.
        std::string prefix = kIdentitiesPrefix;
        // How long to wait before reading again what etcd did not return.
        std::chrono::milliseconds retry_period{1000};
    };

    IdentityWatcher(IEtcdClient& etcd, security::MtlsRegistry& registry);
    IdentityWatcher(IEtcdClient& etcd, security::MtlsRegistry& registry, Options opts);
    ~IdentityWatcher();

    IdentityWatcher(const IdentityWatcher&)            = delete;
    IdentityWatcher& operator=(const IdentityWatcher&) = delete;

    // Reads the list and follows its changes. Returns false if etcd does not
    // return it now; it is read later then. While etcd is away, the registry
    // keeps the last list. An identity that is listed for more than one tenant
    // gets no tenant.
    bool Start();
    void Stop();

    // Whether the list has been read at least once.
    bool HasRead() const { return has_read_.load(std::memory_order_acquire); }

    // Parsed identity-entry fields. Either spiffe_id or cn (or both) is
    // present; tenant is the authoritative tenant string. Static +
    // pure so the JSON contract is unit-testable without etcd.
    struct Entry {
        std::string       spiffe_id;  // may be empty
        std::string       cn;         // may be empty
        security::Identity identity;  // .tenant + .cn + .kind populated
    };
    static std::optional<Entry> ParseEntry(const std::string& json);

   private:
    bool Read();
    void WorkerLoop(bool complete);

    IEtcdClient&             etcd_;
    security::MtlsRegistry&  registry_;
    Options                  opts_;
    WatchHandle              handle_ = 0;
    std::atomic<bool>        has_read_{false};
    std::thread              worker_;

    std::mutex               mu_;
    std::condition_variable  cv_;
    bool                     changed_ = false;  // guarded by mu_
    bool                     stop_    = false;  // guarded by mu_
};

}  // namespace kvcache::node::cluster
