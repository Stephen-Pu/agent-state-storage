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

const char* Name(IdentityCheck::Result r) {
    switch (r) {
        case IdentityCheck::Result::kSame:      return "same";
        case IdentityCheck::Result::kRefused:   return "refused";
        case IdentityCheck::Result::kOtherData: return "other_data";
        case IdentityCheck::Result::kNotRead:   return "not_read";
    }
    return "";
}

constexpr std::array<std::string_view, 2> kLabels{"api", "result"};

}  // namespace

IdentityCheck::IdentityCheck(const MtlsRegistry* list, std::function<bool()> list_read,
                             std::function<void(const std::string&)> log)
    : list_(list),
      list_read_(std::move(list_read)),
      log_(std::move(log)),
      count_(metrics::Registry::Default().GetOrCreateCounter(
          "kvcache_identity_check_total",
          "Requests by what would happen if only allowedIdentities counted. Nothing is refused.",
          kLabels)) {}

IdentityCheck::Result IdentityCheck::Record(
    const char* api, const CertInfo& cert, const std::string& named, const std::string& used,
    const std::function<std::string(const std::string&)>& form) {
    Result      result = Result::kSame;
    std::string what;
    if (!list_read_()) {
        result = Result::kNotRead;
    } else if (const auto id = list_->ResolveCert(cert); !id) {
        result = Result::kRefused;
        what   = "would be refused: it is not on the list";
    } else if (id->tenant.empty()) {
        result = Result::kRefused;
        what   = "would be refused: it is listed for more than one tenant";
    } else {
        const std::string tenant = form ? form(id->tenant) : id->tenant;
        if (!named.empty() && named != tenant) {
            result = Result::kRefused;
            what   = "would be refused: it is listed for tenant " + Quoted(id->tenant) +
                   ", and the request names " + Quoted(named);
        } else if (used != tenant) {
            result = Result::kOtherData;
            what   = "would get the data of tenant " + Quoted(id->tenant);
        }
    }
    const std::array<metrics::Label, 2> labels{{{"api", api}, {"result", Name(result)}}};
    count_.Inc(1, labels);
    if (!what.empty()) LogOnce(api, cert, named, used, what);
    return result;
}

void IdentityCheck::LogOnce(const char* api, const CertInfo& cert, const std::string& named,
                            const std::string& used, const std::string& what) {
    std::string key;
    for (const std::string& part : {std::string(api), cert.cn, cert.spiffe_id.value_or(""), named,
                                    used, what}) {
        key += std::to_string(part.size()) + ":" + part;
    }
    {
        std::lock_guard lk(mu_);
        if (logged_.size() > kMaxLogged) return;
        if (!logged_.insert(std::hash<std::string>{}(key)).second) return;
        if (logged_.size() > kMaxLogged) {
            key.clear();
        }
    }
    if (key.empty()) {
        log_("identity check: too many differences; from now on they are only counted");
        return;
    }
    log_("identity check (" + std::string(api) + "): " +
         (cert.spiffe_id ? Quoted(*cert.spiffe_id) : "CN " + Quoted(cert.cn)) + " " + what +
         ". Today it gets that of " + Quoted(used));
}

}  // namespace kvcache::node::security
