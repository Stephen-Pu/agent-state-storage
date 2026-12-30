// LLD §5.2 — IdentityWatcher implementation.
#include "cluster/identity_watcher.h"

#include <nlohmann/json.hpp>

#include <unordered_map>
#include <utility>

namespace kvcache::node::cluster {

IdentityWatcher::IdentityWatcher(IEtcdClient& etcd, security::MtlsRegistry& registry)
    : IdentityWatcher(etcd, registry, Options{}) {}

IdentityWatcher::IdentityWatcher(IEtcdClient& etcd, security::MtlsRegistry& registry,
                                 Options opts)
    : etcd_(etcd), registry_(registry), opts_(std::move(opts)) {}

IdentityWatcher::~IdentityWatcher() { Stop(); }

std::optional<IdentityWatcher::Entry> IdentityWatcher::ParseEntry(
    const std::string& json) {
    nlohmann::json j = nlohmann::json::parse(json, /*cb=*/nullptr,
                                             /*allow_exceptions=*/false);
    if (j.is_discarded() || !j.is_object()) return std::nullopt;

    Entry e;
    if (auto it = j.find("spiffe_id"); it != j.end() && it->is_string()) {
        e.spiffe_id = it->get<std::string>();
    }
    if (auto it = j.find("cn"); it != j.end() && it->is_string()) {
        e.cn = it->get<std::string>();
    }
    // An entry with neither a spiffe_id nor a CN can't be keyed → reject.
    if (e.spiffe_id.empty() && e.cn.empty()) return std::nullopt;

    e.identity.cn = e.cn;
    if (auto it = j.find("tenant"); it != j.end() && it->is_string()) {
        e.identity.tenant = it->get<std::string>();
    }
    if (auto it = j.find("kind"); it != j.end() && it->is_string()) {
        const std::string k = it->get<std::string>();
        if (k == "tenant")        e.identity.kind = security::IdentityKind::kTenant;
        else if (k == "internal") e.identity.kind = security::IdentityKind::kInternal;
        else if (k == "admin")    e.identity.kind = security::IdentityKind::kAdmin;
    }
    return e;
}

bool IdentityWatcher::Read() {
    std::string err;
    const auto  kvs = etcd_.GetPrefix(opts_.prefix, &err);
    if (!err.empty()) return false;
    std::unordered_map<std::string, security::Identity> by_cn, by_spiffe;
    const auto add = [](auto* table, const std::string& name, const security::Identity& id) {
        if (name.empty()) return;
        const auto [it, inserted] = table->emplace(name, id);
        if (!inserted && it->second.tenant != id.tenant) it->second.tenant.clear();
    };
    for (const auto& kv : kvs) {
        const auto e = ParseEntry(kv.value);
        if (!e) continue;
        add(&by_cn, e->cn, e->identity);
        add(&by_spiffe, e->spiffe_id, e->identity);
    }
    registry_.Replace(std::move(by_cn), std::move(by_spiffe));
    has_read_.store(true, std::memory_order_release);
    return true;
}

bool IdentityWatcher::Start() {
    if (worker_.joinable()) return HasRead();
    handle_ = etcd_.WatchPrefix(opts_.prefix, [this](const WatchEvent&) {
        // etcd clients may hold their own lock here, and take it in every call.
        {
            std::lock_guard lk(mu_);
            changed_ = true;
        }
        cv_.notify_all();
    });
    const bool complete = Read();
    worker_ = std::thread([this, complete] { WorkerLoop(complete); });
    return complete;
}

void IdentityWatcher::WorkerLoop(bool complete) {
    for (;;) {
        {
            std::unique_lock lk(mu_);
            const auto       ready = [&] { return stop_ || changed_; };
            if (complete) {
                cv_.wait(lk, ready);
            } else {
                cv_.wait_for(lk, opts_.retry_period, [&] { return stop_; });
            }
            if (stop_) return;
            changed_ = false;
        }
        complete = Read();
    }
}

void IdentityWatcher::Stop() {
    if (!worker_.joinable()) return;
    {
        std::lock_guard lk(mu_);
        stop_ = true;
    }
    cv_.notify_all();
    worker_.join();
    etcd_.Unwatch(handle_);
}

}  // namespace kvcache::node::cluster
