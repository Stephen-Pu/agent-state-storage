// LLD §5.2 — node-side sync of the list of tenants.
//
// The operator writes one list for the whole cluster, as JSON, to one key
// (src/operator/internal/controller/tenant_list.go). This keeps a MtlsRegistry
// up to date with it. It has all tenants or it is not used at all: from a part of
// it, a node would take an identity for unknown that is listed.
//
// The watcher subscribes first and then reads, and reads again after each change.
// A change in between is seen by one of the two.
#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>

#include "cluster/etcd_client.h"
#include "security/mtls.h"

namespace kvcache::node::cluster {

// Where the operator writes the list of a KVCacheCluster.
inline std::string IdentityListKey(const std::string& cluster) {
    return "/kvcache/identities/" + cluster + "/list";
}

class IdentityWatcher {
   public:
    struct Options {
        std::string key;
        // How long to wait before reading again what etcd did not return.
        std::chrono::milliseconds retry_period{1000};
        // Called after the registry got another list.
        std::function<void()> changed;
        // Gets one line about a list that cannot be used, without a line end.
        std::function<void(const std::string&)> log;
    };

    IdentityWatcher(IEtcdClient& etcd, security::MtlsRegistry& registry, Options opts);
    ~IdentityWatcher();

    IdentityWatcher(const IdentityWatcher&)            = delete;
    IdentityWatcher& operator=(const IdentityWatcher&) = delete;

    // Reads the list and follows its changes. Returns false if etcd does not answer
    // now; it is read later then. The registry keeps the last list while etcd is
    // away, while the key is missing, and when the new one cannot be understood.
    // `changed` and `log` are called by this thread or by that of the watcher.
    bool Start();
    void Stop();

    struct List {
        std::uint64_t                                       version = 0;
        std::uint64_t                                       round   = 0;
        std::unordered_map<std::string, security::Identity> by_cn, by_spiffe;
    };
    // Returns nullopt unless every part of the list is understood. An identity that
    // is listed for more than one tenant gets no tenant.
    static std::optional<List> ParseList(const std::string& json);

   private:
    bool Read();
    void WorkerLoop(bool complete);

    IEtcdClient&             etcd_;
    security::MtlsRegistry&  registry_;
    Options                  opts_;
    WatchHandle              handle_ = 0;
    std::string              body_;  // what was read last; one thread at a time
    std::thread              worker_;

    std::mutex               mu_;
    std::condition_variable  cv_;
    bool                     changed_ = false;  // guarded by mu_
    bool                     stop_    = false;  // guarded by mu_
};

}  // namespace kvcache::node::cluster
