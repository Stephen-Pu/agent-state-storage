#include "security/identity_gate.h"

namespace kvcache::node::security {

ByList DecideByList(const MtlsRegistry& list, const CertInfo& cert, const std::string& named,
                    TenantForm form) {
    ByList     d;
    bool       cn_listed = false;
    const auto id        = list.ResolveCert(cert, &d.list, &cn_listed);
    if (d.list.replaced == 0) {
        d.answer = ByList::Answer::kNotRead;
    } else if (!id) {
        d.answer = cn_listed ? ByList::Answer::kCnOnly : ByList::Answer::kNotListed;
    } else if (id->tenant.empty()) {
        d.answer = ByList::Answer::kSeveralTenants;
    } else {
        d.tenant            = id->tenant;
        d.data              = id->data;
        const auto formed   = [&](const std::string& name) { return form ? form(name) : name; };
        const bool may_name = named.empty() || named == formed(id->data) || named == formed(id->tenant);
        d.answer            = may_name ? ByList::Answer::kAllowed : ByList::Answer::kOtherTenant;
    }
    return d;
}

bool IdentityGate::Takes(std::uint64_t version) const {
    const auto own = list_->List();
    return own.replaced > 0 && version >= own.version;
}

bool IdentityGate::Counts(const MtlsRegistry::ListVersion& list) const {
    return list.replaced > 0 &&
           (max_age_ <= BootClock::duration::zero() || now_() <= list.confirmed + max_age_);
}

IdentityGate::Decision IdentityGate::Decide(const CertInfo& cert, const std::string& named,
                                            TenantForm form) const {
    ByList     d   = DecideByList(*list_, cert, named, form);
    const auto say = [&](Answer answer, const char* why) { return Decision{answer, {}, why, d.list.version}; };
    if (d.list.replaced > 0 && !Counts(d.list)) {
        return say(Answer::kNotNow, "this node has not heard for too long that its list of tenants is the current one");
    }
    switch (d.answer) {
        case ByList::Answer::kAllowed:
            return {Answer::kAllowed, std::move(d.data), {}, d.list.version};
        case ByList::Answer::kNotRead:
            return say(Answer::kNotNow, "this node has not read the list of tenants yet");
        case ByList::Answer::kNotListed:
            return say(Answer::kRefused, "the client certificate is not on the list of tenants");
        case ByList::Answer::kCnOnly:
            return say(Answer::kRefused,
                       "the SPIFFE ID of the client certificate is not on the list of tenants, and its "
                       "CN does not count");
        case ByList::Answer::kSeveralTenants:
            return say(Answer::kRefused, "the client certificate is listed for more than one tenant");
        case ByList::Answer::kOtherTenant:
            break;
    }
    return say(Answer::kRefused, "the request names a tenant that the client certificate is not listed for");
}

}  // namespace kvcache::node::security
