// An in-memory etcd with faults, for the tests of what the node does with etcd.
#pragma once

#include <atomic>
#include <functional>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "cluster/etcd_client.h"

namespace kvcache::node::cluster {

// An etcd that can be made to refuse single calls, or to do something in between.
class FlakyEtcd final : public IEtcdClient {
   public:
    std::atomic<bool> refuse_lease{false}, refuse_put{false};
    std::atomic<int>  grants{0}, refuse_reads{0}, refused_puts{0}, watches{0};
    // Called after a read or a subscription, with its key or prefix.
    std::function<void(const std::string&)> after_read, after_watch;
    InMemoryEtcdClient real;

    std::string Backend() const override { return "flaky"; }
    bool Put(const std::string& k, const std::string& v, LeaseId l, Revision* r,
             std::string* e) override {
        if (!refuse_put) return real.Put(k, v, l, r, e);
        ++refused_puts;
        return Refuse(e);
    }
    std::optional<KeyValue> Get(const std::string& k, std::string* e) override {
        if (refuse_reads > 0 && refuse_reads-- > 0) return Refuse(e), std::nullopt;
        auto kv = real.Get(k, e);
        if (after_read) after_read(k);
        return kv;
    }
    std::vector<KeyValue> GetPrefix(const std::string& p, std::string* e) override {
        if (refuse_reads > 0 && refuse_reads-- > 0) return Refuse(e), std::vector<KeyValue>{};
        auto kvs = real.GetPrefix(p, e);
        if (after_read) after_read(p);
        return kvs;
    }
    bool Delete(const std::string& k, std::string* e) override { return real.Delete(k, e); }
    bool PutIfRevision(const std::string& k, const std::string& v, Revision x, LeaseId l,
                       Revision* r, std::string* e) override {
        return real.PutIfRevision(k, v, x, l, r, e);
    }
    LeaseId LeaseGrant(uint32_t ttl, std::string* e) override {
        ++grants;
        return refuse_lease ? (Refuse(e), kNoLease) : real.LeaseGrant(ttl, e);
    }
    bool LeaseKeepAlive(LeaseId l, std::string* e) override {
        return refuse_lease ? Refuse(e) : real.LeaseKeepAlive(l, e);
    }
    bool LeaseRevoke(LeaseId l, std::string* e) override { return real.LeaseRevoke(l, e); }
    uint32_t LeaseTTLRemaining(LeaseId l) const override { return real.LeaseTTLRemaining(l); }
    WatchHandle WatchPrefix(const std::string& p, WatchCallback cb) override {
        ++watches;
        const WatchHandle h = real.WatchPrefix(p, std::move(cb));
        if (after_watch) after_watch(p);
        return h;
    }
    void Unwatch(WatchHandle h) override {
        --watches;
        real.Unwatch(h);
    }

   private:
    static bool Refuse(std::string* e) {
        if (e) *e = "etcd is away";
        return false;
    }
};

}  // namespace kvcache::node::cluster
