// LLD §5.2 — reads the list of tenants.
#include "cluster/identity_watcher.h"

#include <nlohmann/json.hpp>

#include <utility>

namespace kvcache::node::cluster {

namespace {

constexpr int kSchemaVersion = 2;

std::optional<std::string> String(const nlohmann::json& object, const char* key) {
    const auto it = object.find(key);
    if (it == object.end() || !it->is_string()) return std::nullopt;
    return it->get<std::string>();
}

// Adds one tenant to the list, or returns false.
bool AddTenant(const nlohmann::json& tenant, IdentityWatcher::List* list) {
    if (!tenant.is_object()) return false;
    const auto id = String(tenant, "tenant"), data = String(tenant, "data");
    const auto identities = tenant.find("identities");
    if (!id || id->empty() || !data || data->empty() || identities == tenant.end() ||
        !identities->is_array()) {
        return false;
    }
    for (const auto& i : *identities) {
        if (!i.is_object()) return false;
        for (const char* key : {"cn", "spiffe_id", "kind"}) {
            if (i.contains(key) && !String(i, key)) return false;
        }
        security::Identity who;
        who.cn                   = String(i, "cn").value_or("");
        who.tenant               = *id;
        who.data                 = *data;
        const std::string kind   = String(i, "kind").value_or("");
        const std::string spiffe = String(i, "spiffe_id").value_or("");
        if (kind == "tenant")        who.kind = security::IdentityKind::kTenant;
        else if (kind == "internal") who.kind = security::IdentityKind::kInternal;
        else if (kind == "admin")    who.kind = security::IdentityKind::kAdmin;
        if (who.cn.empty() && spiffe.empty()) return false;
        const auto add = [&](auto* table, const std::string& name) {
            if (name.empty()) return;
            const auto [it, inserted] = table->emplace(name, who);
            if (!inserted && it->second.tenant != who.tenant) {
                it->second.tenant.clear();
                it->second.data.clear();
            }
        };
        add(&list->by_cn, who.cn);
        add(&list->by_spiffe, spiffe);
    }
    return true;
}

}  // namespace

IdentityWatcher::IdentityWatcher(IEtcdClient& etcd, security::MtlsRegistry& registry,
                                 Options opts)
    : etcd_(etcd), registry_(registry), opts_(std::move(opts)) {}

IdentityWatcher::~IdentityWatcher() { Stop(); }

std::optional<IdentityWatcher::List> IdentityWatcher::ParseList(const std::string& json) {
    const auto j = nlohmann::json::parse(json, /*cb=*/nullptr, /*allow_exceptions=*/false);
    if (!j.is_object()) return std::nullopt;
    const auto schema = j.find("schema_version"), version = j.find("version"),
               tenants = j.find("tenants");
    if (schema == j.end() || *schema != kSchemaVersion || version == j.end() ||
        !version->is_number_unsigned() || tenants == j.end() || !tenants->is_array()) {
        return std::nullopt;
    }
    List list;
    list.version = version->get<std::uint64_t>();
    if (list.version == 0) return std::nullopt;
    if (const auto round = j.find("round"); round != j.end()) {
        if (!round->is_number_unsigned()) return std::nullopt;
        list.round = round->get<std::uint64_t>();
    }
    for (const auto& t : *tenants) {
        if (!AddTenant(t, &list)) return std::nullopt;
    }
    return list;
}

bool IdentityWatcher::Read() {
    std::string err;
    const auto  kv = etcd_.Get(opts_.key, &err);
    if (!err.empty()) return false;
    if (!kv || kv->value == body_) return true;
    body_     = kv->value;
    auto list = ParseList(body_);
    if (!list) {
        if (opts_.log) opts_.log("cannot read the list of tenants in " + opts_.key + "; the last one stays in force");
        return true;
    }
    registry_.Replace(std::move(list->by_cn), std::move(list->by_spiffe), list->version,
                      list->round);
    if (opts_.changed) opts_.changed();
    return true;
}

bool IdentityWatcher::Start() {
    if (worker_.joinable()) return true;
    handle_ = etcd_.WatchPrefix(opts_.key, [this](const WatchEvent&) {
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
