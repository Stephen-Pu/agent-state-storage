// What the list of tenants says about a request.
//
// DecideByList is the only place with these rules. IdentityCheck uses it to say what
// would happen, and IdentityGate to let requests in or not. So a node that starts to
// refuse requests refuses those that it has reported before.
#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <utility>

#include "security/mtls.h"

namespace kvcache::node::security {

// Turns a name of the list into what a request has in its place.
using TenantForm = std::string (*)(const std::string&);

struct ByList {
    enum class Answer {
        kAllowed,
        kNotRead,         // there is no list yet
        kNotListed,
        kCnOnly,          // the CN is listed, but the certificate has a SPIFFE ID that is not
        kSeveralTenants,  // listed for more than one, so it is not known for whom it calls
        kOtherTenant,     // the request names another one
    };
    Answer                    answer = Answer::kNotRead;
    std::string               tenant, data;  // of the certificate; also with kOtherTenant
    MtlsRegistry::ListVersion list;          // the one that says so
};

// `named` is the tenant in the request, empty if it leaves that to the certificate. It
// may be the ID of the tenant or the name of its data, both in the same `form`.
ByList DecideByList(const MtlsRegistry& list, const CertInfo& cert, const std::string& named,
                    TenantForm form = nullptr);

// Lets in only whom the list names.
class IdentityGate {
   public:
    // The list counts for `max_age` after it was last known to be the current one, or for
    // good if that is 0. After that it says nothing: it may lack who was approved since,
    // and have who was withdrawn.
    explicit IdentityGate(const MtlsRegistry* list, BootClock::duration max_age = {},
                          std::function<BootClock::time_point()> now = BootClock::now)
        : list_(list), max_age_(max_age), now_(std::move(now)) {}

    enum class Answer {
        kAllowed,
        kRefused,
        kNotNow,  // the node cannot tell; it may know later
    };
    struct Decision {
        Answer      answer = Answer::kNotNow;
        std::string data;  // the name of the data that the request gets, if it is let in
        std::string why;   // otherwise, for the client; does not say what others have
        std::uint64_t version = 0;  // of the list that says so
    };
    Decision Decide(const CertInfo& cert, const std::string& named, TenantForm form = nullptr) const;

    // False while every answer is kNotNow.
    bool HasCurrentList() const { return Counts(list_->List()); }

    // Whether this node does what another one has decided by the list of this version. Not
    // if its own list is newer. That call was held up: meanwhile the client may have been
    // taken off the list, or the data may have got another owner. Nodes have a new list
    // within moments of each other, and then the client can try again.
    bool Takes(std::uint64_t version) const;

   private:
    bool Counts(const MtlsRegistry::ListVersion& list) const;

    const MtlsRegistry*                    list_;
    BootClock::duration                    max_age_;
    std::function<BootClock::time_point()> now_;
};

}  // namespace kvcache::node::security
