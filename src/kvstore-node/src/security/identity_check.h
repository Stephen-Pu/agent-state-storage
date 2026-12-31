// Compares the list of identities with what the node does today.
//
// A node takes the tenant from the client certificate (session API) or from the
// request (cached KV) and does not look at the list of tenants. This says, for
// each request, what would happen if only the list counted. It counts and logs;
// it refuses nothing.
//
// The numbers belong to one list. They start again when another one arrives, and
// kvcache_identity_list_version says which one it is.
//
// Each kind of call is also kept for as long as the process runs, and compared again
// with every new list. IdentityReporter passes them on to the operator.
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "security/identity_gate.h"
#include "security/mtls.h"

namespace kvcache::metrics {
class Gauge;
}

namespace kvcache::node::security {

class IdentityCheck {
   public:
    enum class Api { kSession, kKv };
    enum class Result {
        kSame,          // the same data
        kRefused,       // not listed, or listed for another tenant than the request names
        kOtherData,     // served, but with the data that has another name
        kNotRead,       // the list has not been read yet
        kCnOnly,        // refused: the CN is listed, but the certificate has a SPIFFE ID that is not
        kNewAccess,     // refused today, and would be served
        kStillRefused,  // refused today as well
    };
    static constexpr std::size_t kMaxLogged    = 1000;
    static constexpr std::size_t kMaxCallBytes = 256 * 1024;

    // Which rules these are. To be raised when the same call and list can get another
    // result than before. The operator compares it with its own (tenant_calls.go).
    static constexpr int kRule = 1;

    using Form = TenantForm;

    // Two calls that agree in all this get the same data.
    struct Call {
        Api                        api;
        CertInfo                   cert;  // no DNS names, and no URIs but SPIFFE IDs
        std::string                named;
        std::optional<std::string> used;
        Form                       form   = nullptr;
        Result                     result = Result::kNotRead;
        // Somebody has made this call since the list arrived, or since it came again with
        // another round. Otherwise the result was worked out from an earlier one.
        bool                       live   = false;
    };
    struct Seen {
        std::uint64_t     version  = 0;     // the list that the results are about; 0: none yet
        std::uint64_t     round    = 0;     // that came with this list
        bool              complete = true;  // false: there were more calls than fit
        std::vector<Call> calls;
    };

    // `log` gets one line for each difference with a list, without a line end. It
    // is called by several threads.
    // `in_force`: the list already decides, so the log says who is refused, not who would be.
    IdentityCheck(const MtlsRegistry* list, std::function<void(const std::string&)> log, bool in_force = false);

    // `named` is the tenant in the request, empty if it leaves that to the
    // certificate. It may be the ID of the tenant or the name of its data. `used`
    // is the name of the data that the node uses, or nothing if it refuses the
    // request. `form` is for requests that have something else than a name.
    Result Record(Api api, const CertInfo& cert, const std::string& named,
                  const std::optional<std::string>& used, Form form = nullptr);

    // To be called when `list` was replaced. Otherwise the numbers and results of the
    // old one stay until the next request.
    void ListChanged();

    // Every kind of call since the process started.
    Seen Calls() const;

    static const char* Name(Result result);
    static const char* Name(Api api);

   private:
    struct Judged {
        Result                    result = Result::kSame;
        std::string               what;  // for the log; empty if there is nothing to say
        MtlsRegistry::ListVersion list;
    };
    Judged Judge(const CertInfo& cert, const std::string& named,
                 const std::optional<std::string>& used, Form form) const;
    void Remember(Call call, const Judged& judged);  // with mu_ held

    static constexpr std::size_t kApis = 2, kResults = 7;

    void StartAgain(MtlsRegistry::ListVersion list);         // with mu_ held
    void Publish(std::size_t api, std::size_t result);       // with mu_ held
    void LogOnce(Api api, const CertInfo& cert, const std::string& named,
                 const std::optional<std::string>& used, const std::string& what);

    const MtlsRegistry*                     list_;
    std::function<void(const std::string&)> log_;
    const bool                              in_force_;
    metrics::Gauge&                         requests_;
    metrics::Gauge&                         version_;

    // Guarded by mu_, and all about the list `counted_`.
    mutable std::mutex                                     mu_;
    MtlsRegistry::ListVersion                              counted_;
    std::array<std::array<std::uint64_t, kResults>, kApis> counts_{};
    std::unordered_set<std::size_t>                        logged_;  // hashes: the names can be long
    std::vector<Call>                                      calls_;
    std::unordered_map<std::string, std::size_t>           known_;  // where each one is in calls_
    std::size_t                                            call_bytes_ = 0;
    bool                                                   complete_   = true;
};

}  // namespace kvcache::node::security
