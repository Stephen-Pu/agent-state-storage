// LLD §5.2 — node-side sync of the list of tenants.
//
// The operator writes one list for the whole cluster, as JSON, to one key
// (src/operator/internal/controller/tenant_list.go). This keeps a MtlsRegistry
// up to date with it. It has all tenants or it is not used at all: from a part of
// it, a node would take an identity for unknown that is listed.
//
// The watcher subscribes first and then reads, and reads again after each change.
// A change in between is seen by one of the two.
//
// How old is the list? That etcd answers does not say: the operator may have lost the
// API server, or be gone. So the node asks. It writes a random question to a key of its
// own, and remembers when it first tried. The operator reads the questions, then what
// the API server has, and then writes the list and its answers in one step. An answer
// says that this list was the current one after the question. No two clocks have to agree.
#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>

#include "cluster/etcd_client.h"
#include "security/boot_clock.h"
#include "security/mtls.h"

namespace kvcache::node::cluster {

class IdentityWatcher {
   public:
    struct Options {
        std::string cluster;  // the name of the KVCacheCluster
        // How long to wait before reading again what etcd did not return.
        std::chrono::milliseconds retry_period{1000};
        // Called after the registry got another list.
        std::function<void()> changed;
        // Gets one line about a list that cannot be used, without a line end.
        std::function<void(const std::string&)> log;
        // How long the list counts (IdentityGate). The node asks three times as often.
        // 0: it does not ask.
        security::BootClock::duration                    max_age{};
        // For who reads the questions.
        std::string                                      node_id{};
        bool                                             only_listed = false;  // others are refused
        std::function<security::BootClock::time_point()> now = security::BootClock::now;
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

    std::string ListKey() const { return prefix_ + "list"; }

   private:
    struct Question {
        std::string                     text;
        security::BootClock::time_point asked;  // before it was first sent
    };

    bool Read();
    void Ask();
    // Since when the list of this version is known to be the current one.
    security::BootClock::time_point Confirmed(std::uint64_t version, const std::string& answers) const;
    void WorkerLoop(bool complete);

    IEtcdClient&             etcd_;
    security::MtlsRegistry&  registry_;
    Options                  opts_;
    const std::string        prefix_;  // of the keys that the operator writes
    WatchHandle              handle_ = 0;
    // The rest up to worker_ is for one thread at a time.
    std::string              body_;     // what was read last
    std::uint64_t            version_ = 0;  // of the list in it; 0 if that is not one
    const std::string        process_;  // names this process in the questions
    std::deque<Question>     questions_;  // not older than max_age, the last one at the end
    bool                     sent_ = false;  // etcd has the last question
    std::uint64_t            sent_list_ = 0;  // what it says there: the version that counts, or 0
    security::BootClock::time_point sent_at_{};
    LeaseId                  lease_ = kNoLease;  // of the question in etcd
    std::thread              worker_;

    std::mutex               mu_;
    std::condition_variable  cv_;
    bool                     changed_ = false;  // guarded by mu_
    bool                     stop_    = false;  // guarded by mu_
};

}  // namespace kvcache::node::cluster
