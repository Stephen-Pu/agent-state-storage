// LLD §5.2 — reads the list of tenants.
#include "cluster/identity_watcher.h"

#include <nlohmann/json.hpp>

#include <utility>

#include "cluster/random_id.h"

namespace kvcache::node::cluster {

namespace {

constexpr int kSchemaVersion        = 2;
constexpr int kAnswersSchemaVersion = 1;

// Etcd can lose a question: the operator empties it when it sets up its access control, and
// a new cluster asks before that. While no list counts, nobody gets in, so ask again soon.
constexpr std::chrono::seconds kRepeatAfter{10};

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
    : etcd_(etcd),
      registry_(registry),
      opts_(std::move(opts)),
      prefix_("/kvcache/identities/" + opts_.cluster + "/"),
      process_(RandomId()) {}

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

security::BootClock::time_point IdentityWatcher::Confirmed(std::uint64_t      version,
                                                           const std::string& answers) const {
    constexpr auto kNever = security::BootClock::time_point::min();
    const auto     j      = nlohmann::json::parse(answers, /*cb=*/nullptr, /*allow_exceptions=*/false);
    const auto schema = j.find("schema_version"), about = j.find("version"), all = j.find("answers");
    if (schema == j.end() || *schema != kAnswersSchemaVersion || about == j.end() || *about != version ||
        all == j.end()) {
        return kNever;
    }
    const auto text = String(*all, process_.c_str());
    for (const Question& q : questions_) {
        if (text == q.text) return q.asked;
    }
    return kNever;
}

bool IdentityWatcher::Read() {
    std::string err, body, answers;
    bool        found = false;
    // Both in one request. Otherwise they could be from before and after a change.
    for (auto& kv : etcd_.GetPrefix(prefix_, &err)) {
        if (kv.key == ListKey()) {
            body  = std::move(kv.value);
            found = true;
        } else if (kv.key == prefix_ + "answers") {
            answers = std::move(kv.value);
        }
    }
    if (!err.empty()) return false;
    if (!found) return true;
    if (body == body_) {
        if (version_ > 0) registry_.Confirm(version_, Confirmed(version_, answers));
        return true;
    }
    body_     = std::move(body);
    auto list = ParseList(body_);
    version_  = list ? list->version : 0;
    if (!list) {
        if (opts_.log) opts_.log("cannot read the list of tenants in " + ListKey() + "; the last one stays in force");
        return true;
    }
    registry_.Replace(std::move(list->by_cn), std::move(list->by_spiffe), list->version,
                      list->round, Confirmed(list->version, answers));
    if (opts_.changed) opts_.changed();
    return true;
}

void IdentityWatcher::Ask() {
    const auto now = opts_.now();
    while (!questions_.empty() && questions_.front().asked + opts_.max_age < now) questions_.pop_front();
    if (questions_.empty() || questions_.back().asked + opts_.max_age / 3 <= now) {
        questions_.push_back({RandomId(), now});
        sent_ = false;
    }
    const auto now_by  = registry_.List();
    const auto version = now_by.confirmed + opts_.max_age >= now ? now_by.version : 0;
    const bool repeat = version == 0 && sent_at_ + kRepeatAfter <= now;
    if (sent_ && version == sent_list_ && !repeat) return;
    sent_list_ = version;
    const auto    ttl   = std::chrono::ceil<std::chrono::seconds>(2 * opts_.max_age).count();
    const auto    limit = std::chrono::duration_cast<std::chrono::seconds>(opts_.max_age).count();
    const auto    value = nlohmann::json{{"node", opts_.node_id}, {"question", questions_.back().text},
                                         {"only_listed", opts_.only_listed}, {"list", version},
                                         {"first", now_by.first}, {"max_age", limit}}.dump();
    std::string   err;
    const LeaseId lease = etcd_.LeaseGrant(static_cast<std::uint32_t>(ttl), &err);
    if (lease == kNoLease) return;
    sent_ = etcd_.Put("/kvcache/identity-questions/" + opts_.cluster + "/" + process_, value, lease, nullptr, &err);
    if (!sent_) {
        etcd_.LeaseRevoke(lease, &err);
        return;
    }
    sent_at_ = now;
    if (lease_ != kNoLease) etcd_.LeaseRevoke(lease_, &err);  // nothing depends on it any more
    lease_ = lease;
}

bool IdentityWatcher::Start() {
    if (worker_.joinable()) return true;
    handle_ = etcd_.WatchPrefix(prefix_, [this](const WatchEvent&) {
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
    const bool asks = opts_.max_age > security::BootClock::duration::zero();
    bool       read = false;
    if (asks) Ask();
    for (;;) {
        {
            std::unique_lock lk(mu_);
            const auto       ready = [&] { return stop_ || changed_; };
            if (complete && asks) {
                cv_.wait_for(lk, opts_.retry_period, ready);
            } else if (complete) {
                cv_.wait(lk, ready);
            } else {
                cv_.wait_for(lk, opts_.retry_period, [&] { return stop_; });
            }
            if (stop_) return;
            read     = changed_ || !complete;
            changed_ = false;
        }
        if (read) complete = Read();
        if (asks) Ask();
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
