#include "security/identity_check.h"

#include <array>
#include <string_view>

#include "metrics.h"

namespace kvcache::node::security {

namespace {

// Clients choose these names, so they must not end a line or fill the log.
std::string Quoted(const std::string& name) {
    static constexpr std::size_t kMax = 128;
    std::string                  out  = "'";
    for (const char c : name.substr(0, kMax)) out += c >= ' ' && c <= '~' && c != '\'' ? c : '?';
    return out + (name.size() > kMax ? "...'" : "'");
}

constexpr std::array<const char*, 2> kApiNames{"session", "kv"};
constexpr std::array<const char*, 7> kResultNames{"same",    "refused",    "other_data",   "not_read",
                                                  "cn_only", "new_access", "still_refused"};

constexpr std::array<std::string_view, 2> kLabels{"api", "result"};

// No two different lists of parts have the same key.
std::string Key(const std::vector<std::string>& parts) {
    std::string key;
    for (const std::string& part : parts) key += std::to_string(part.size()) + ":" + part;
    return key;
}

}  // namespace

IdentityCheck::IdentityCheck(const MtlsRegistry* list, std::function<void(const std::string&)> log, bool in_force)
    : list_(list),
      log_(std::move(log)),
      in_force_(in_force),
      requests_(metrics::Registry::Default().GetOrCreateGauge(
          "kvcache_identity_check_requests",
          "Requests since the list of tenants last changed, by what would happen if only that list "
          "counted, compared with what happens if it does not.",
          kLabels)),
      version_(metrics::Registry::Default().GetOrCreateGauge(
          "kvcache_identity_list_version",
          "Version of the list of tenants that kvcache_identity_check_requests is about. 0 if it "
          "has not been read.",
          {})) {
    std::lock_guard lk(mu_);
    StartAgain(list_->List());
}

void IdentityCheck::StartAgain(MtlsRegistry::ListVersion list) {
    for (std::size_t i = 0; i < calls_.size();) {
        const Call&  c      = calls_[i];
        const Judged judged = Judge(c.cert, c.named, c.used, c.form);
        if (judged.list.replaced > list.replaced) {  // replaced once more meanwhile
            list = judged.list;
            i    = 0;
            continue;
        }
        calls_[i].live     = false;
        calls_[i++].result = judged.result;
    }
    counted_ = list;
    counts_  = {};
    logged_.clear();
    version_.Set(static_cast<double>(list.version), {});
    for (std::size_t a = 0; a < kApis; ++a) {
        for (std::size_t r = 0; r < kResults; ++r) Publish(a, r);
    }
}

void IdentityCheck::Publish(std::size_t api, std::size_t result) {
    const std::array<metrics::Label, 2> labels{
        {{"api", kApiNames[api]}, {"result", kResultNames[result]}}};
    requests_.Set(static_cast<double>(counts_[api][result]), labels);
}

void IdentityCheck::ListChanged() {
    const auto      list = list_->List();
    std::lock_guard lk(mu_);
    if (list.replaced > counted_.replaced) StartAgain(list);
}

const char* IdentityCheck::Name(Result result) { return kResultNames[static_cast<std::size_t>(result)]; }
const char* IdentityCheck::Name(Api api) { return kApiNames[static_cast<std::size_t>(api)]; }

IdentityCheck::Judged IdentityCheck::Judge(const CertInfo& cert, const std::string& named,
                                           const std::optional<std::string>& used, Form form) const {
    using Answer = ByList::Answer;
    Judged       j;
    const ByList d = DecideByList(*list_, cert, named, form);
    j.list         = d.list;
    const std::string refused = in_force_ ? "is refused: " : "would be refused: ";
    switch (d.answer) {
        case Answer::kNotRead:
            j.result = Result::kNotRead;
            break;
        case Answer::kCnOnly:
            j.result = Result::kCnOnly;
            j.what   = refused + "it is not on the list; its CN " + Quoted(cert.cn) +
                     " is, but counts only without a SPIFFE ID";
            break;
        case Answer::kNotListed:
            j.result = Result::kRefused;
            j.what   = refused + "it is not on the list";
            break;
        case Answer::kSeveralTenants:
            j.result = Result::kRefused;
            j.what   = refused + "it is listed for more than one tenant";
            break;
        case Answer::kOtherTenant:
            j.result = Result::kRefused;
            j.what   = refused + "it is listed for tenant " + Quoted(d.tenant) +
                     " with the data " + Quoted(d.data) + ", and the request names " + Quoted(named);
            break;
        case Answer::kAllowed:
            if (used == (form ? form(d.data) : d.data)) break;
            j.result = used ? Result::kOtherData : Result::kNewAccess;
            if (in_force_) break;
            j.what   = std::string(used ? "" : "is refused today, and ") + "would get the data " +
                     Quoted(d.data) + " of tenant " + Quoted(d.tenant);
            break;
    }
    if (!used && (j.result == Result::kRefused || j.result == Result::kCnOnly)) {
        j.result = Result::kStillRefused;
        if (!in_force_) j.what.clear();
    }
    return j;
}

IdentityCheck::Result IdentityCheck::Record(Api api, const CertInfo& cert, const std::string& named,
                                            const std::optional<std::string>& used, Form form) {
    const Judged judged = Judge(cert, named, used, form);
    {
        std::lock_guard lk(mu_);
        if (judged.list.replaced > counted_.replaced) StartAgain(judged.list);
        Remember({api, cert, named, used, form}, judged);
        // A slow request can still have been compared with the list before.
        if (judged.list.replaced < counted_.replaced) return judged.result;
        const auto a = static_cast<std::size_t>(api), r = static_cast<std::size_t>(judged.result);
        ++counts_[a][r];
        Publish(a, r);
    }
    if (!judged.what.empty()) LogOnce(api, cert, named, used, judged.what);
    return judged.result;
}

void IdentityCheck::Remember(Call call, const Judged& judged) {
    call.cert.dns_sans.clear();
    std::erase_if(call.cert.uri_sans, [](const std::string& uri) { return !uri.starts_with("spiffe://"); });
    std::vector<std::string> parts = call.cert.uri_sans;
    parts.insert(parts.end(), {call.cert.spiffe_id.value_or(""), call.cert.cn, call.named, Name(call.api)});
    std::string key = Key(parts);
    const bool  live = judged.list.replaced == counted_.replaced;
    if (const auto it = known_.find(key); it != known_.end()) {
        calls_[it->second].live |= live;
        return;
    }
    call_bytes_ += key.size() + sizeof(Call);
    if (call_bytes_ > kMaxCallBytes) {
        call_bytes_ = kMaxCallBytes;  // a short one does not fit any more either
        complete_   = false;
        return;
    }
    known_.emplace(std::move(key), calls_.size());
    call.result = judged.result;
    call.live   = live;
    calls_.push_back(std::move(call));
    if (!live) {
        Call&        c     = calls_.back();
        const Judged again = Judge(c.cert, c.named, c.used, c.form);
        c.result           = again.result;
        if (again.list.replaced > counted_.replaced) StartAgain(again.list);
    }
}

IdentityCheck::Seen IdentityCheck::Calls() const {
    std::lock_guard lk(mu_);
    return {counted_.version, counted_.round, complete_, calls_};
}

void IdentityCheck::LogOnce(Api api, const CertInfo& cert, const std::string& named,
                            const std::optional<std::string>& used, const std::string& what) {
    std::string key = Key({Name(api), cert.cn, cert.spiffe_id.value_or(""), named, used.value_or(""), what});
    {
        std::lock_guard lk(mu_);
        if (logged_.size() > kMaxLogged) return;
        if (!logged_.insert(std::hash<std::string>{}(key)).second) return;
        if (logged_.size() > kMaxLogged) key.clear();
    }
    if (key.empty()) {
        log_("identity check: too many differences; from now on they are only counted");
        return;
    }
    log_("identity check (" + std::string(Name(api)) + "): " +
         (cert.spiffe_id ? Quoted(*cert.spiffe_id) : "CN " + Quoted(cert.cn)) + " " + what +
         (used && !in_force_ ? ". Today it gets the data " + Quoted(*used) : ""));
}

}  // namespace kvcache::node::security
