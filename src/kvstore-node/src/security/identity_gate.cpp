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

IdentityGate::Decision IdentityGate::Decide(const CertInfo& cert, const std::string& named,
                                            TenantForm form) const {
    ByList d = DecideByList(*list_, cert, named, form);
    if (d.list.replaced > 0 && max_age_ > BootClock::duration::zero() &&
        now_() > d.list.confirmed + max_age_) {
        return {Answer::kNotNow, {}, "this node has not heard for too long that its list of tenants is the current one"};
    }
    switch (d.answer) {
        case ByList::Answer::kAllowed:
            return {Answer::kAllowed, std::move(d.data), {}};
        case ByList::Answer::kNotRead:
            return {Answer::kNotNow, {}, "this node has not read the list of tenants yet"};
        case ByList::Answer::kNotListed:
            return {Answer::kRefused, {}, "the client certificate is not on the list of tenants"};
        case ByList::Answer::kCnOnly:
            return {Answer::kRefused, {},
                    "the SPIFFE ID of the client certificate is not on the list of tenants, and its "
                    "CN does not count"};
        case ByList::Answer::kSeveralTenants:
            return {Answer::kRefused, {}, "the client certificate is listed for more than one tenant"};
        case ByList::Answer::kOtherTenant:
            break;
    }
    return {Answer::kRefused, {}, "the request names a tenant that the client certificate is not listed for"};
}

}  // namespace kvcache::node::security
