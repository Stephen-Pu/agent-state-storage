// LLD §5.2 — tells the operator which calls this process has seen, and what would
// happen to them if only the list of tenants counted.
//
// Each process has a key of its own in etcd, without a lease: the operator has to know
// of a process that ended without its last report, because calls may be missing then.
// It removes the keys (src/operator/internal/controller/node_reports.go).
#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <thread>

#include "cluster/etcd_client.h"
#include "security/identity_check.h"

namespace kvcache::node::cluster {

class IdentityReporter {
   public:
    struct Options {
        std::string cluster, node_id;
        // How long a new kind of call can stay unreported.
        std::chrono::milliseconds period{10'000};
        // The report is written after this many periods also if nothing is new. The
        // operator sees by that that the process still reports.
        int rewrite_after = 6;
        // Gets one line when etcd takes no report, without a line end.
        std::function<void(const std::string&)> log;
    };

    IdentityReporter(IEtcdClient& etcd, const security::IdentityCheck& check, Options opts);
    ~IdentityReporter();  // without a last report

    IdentityReporter(const IdentityReporter&)            = delete;
    IdentityReporter& operator=(const IdentityReporter&) = delete;

    // Reports once, so that the operator knows of this process before there is
    // anything to compare, and then whenever something is new.
    void Start();
    // Reports soon. For when the list has changed.
    void Wake();
    // To be called after the last call has ended. Writes the last report, and tries
    // for up to `limit` if etcd does not take it.
    bool Finish(std::chrono::milliseconds limit);

    const std::string& Key() const { return key_; }

   private:
    bool Write(bool last);
    void WorkerLoop();
    void StopWorker();

    IEtcdClient&                   etcd_;
    const security::IdentityCheck& check_;
    Options                        opts_;
    std::string                    instance_, key_;
    std::string                    written_;         // one thread at a time
    int                            unchanged_ = 0;   // as well
    bool                           failed_    = false;  // as well
    std::thread                    worker_;

    std::mutex              mu_;
    std::condition_variable cv_;
    bool                    wake_ = false;  // guarded by mu_
    bool                    stop_ = false;  // guarded by mu_
};

}  // namespace kvcache::node::cluster
