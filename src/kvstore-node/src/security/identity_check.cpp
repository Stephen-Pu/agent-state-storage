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

const char* ApiName(IdentityCheck::Api api) { return kApiNames[static_cast<std::size_t>(api)]; }

}  // namespace

IdentityCheck::IdentityCheck(const MtlsRegistry* list, std::function<void(const std::string&)> log)
    : list_(list),
      log_(std::move(log)),
      requests_(metrics::Registry::Default().GetOrCreateGauge(
          "kvcache_identity_check_requests",
          "Requests since the list of tenants last changed, by what would happen if only that list "
          "counted. Nothing is refused.",
          kLabels)),
      version_(metrics::Registry::Default().GetOrCreateGauge(
          "kvcache_identity_list_version",
          "Version of the list of tenants that kvcache_identity_check_requests is about. 0 if it "
          "has not been read.",
          {})) {
    std::lock_guard lk(mu_);
    StartAgain(list_->List());
}

void IdentityCheck::StartAgain(const MtlsRegistry::ListVersion& list) {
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

IdentityCheck::Result IdentityCheck::Record(
    Api api, const CertInfo& cert, const std::string& named, const std::optional<std::string>& used,
    const std::function<std::string(const std::string&)>& form) {
    Result                    result = Result::kSame;
    std::string               what;
    MtlsRegistry::ListVersion list;
    bool                      cn_listed = false;
    const auto                id        = list_->ResolveCert(cert, &list, &cn_listed);
    if (list.replaced == 0) {
        result = Result::kNotRead;
    } else if (!id && cn_listed) {
        result = Result::kCnOnly;
        what   = "would be refused: it is not on the list; its CN " + Quoted(cert.cn) +
               " is, but counts only without a SPIFFE ID";
    } else if (!id) {
        result = Result::kRefused;
        what   = "would be refused: it is not on the list";
    } else if (id->tenant.empty()) {
        result = Result::kRefused;
        what   = "would be refused: it is listed for more than one tenant";
    } else {
        const auto formed = [&](const std::string& name) { return form ? form(name) : name; };
        const std::string data = formed(id->data);
        if (!named.empty() && named != data && named != formed(id->tenant)) {
            result = Result::kRefused;
            what   = "would be refused: it is listed for tenant " + Quoted(id->tenant) +
                   " with the data " + Quoted(id->data) + ", and the request names " + Quoted(named);
        } else if (used != data) {
            result = used ? Result::kOtherData : Result::kNewAccess;
            what   = std::string(used ? "" : "is refused today, and ") + "would get the data " +
                   Quoted(id->data) + " of tenant " + Quoted(id->tenant);
        }
    }
    if (!used && (result == Result::kRefused || result == Result::kCnOnly)) {
        result = Result::kStillRefused;
        what.clear();
    }
    {
        std::lock_guard lk(mu_);
        if (list.replaced > counted_.replaced) StartAgain(list);
        // A slow request can still have been compared with the list before.
        if (list.replaced < counted_.replaced) return result;
        const auto a = static_cast<std::size_t>(api), r = static_cast<std::size_t>(result);
        ++counts_[a][r];
        Publish(a, r);
    }
    if (!what.empty()) LogOnce(api, cert, named, used, what);
    return result;
}

void IdentityCheck::LogOnce(Api api, const CertInfo& cert, const std::string& named,
                            const std::optional<std::string>& used, const std::string& what) {
    std::string key;
    for (const std::string& part : {std::string(ApiName(api)), cert.cn, cert.spiffe_id.value_or(""),
                                    named, used.value_or(""), what}) {
        key += std::to_string(part.size()) + ":" + part;
    }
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
    log_("identity check (" + std::string(ApiName(api)) + "): " +
         (cert.spiffe_id ? Quoted(*cert.spiffe_id) : "CN " + Quoted(cert.cn)) + " " + what +
         (used ? ". Today it gets the data " + Quoted(*used) : ""));
}

}  // namespace kvcache::node::security
