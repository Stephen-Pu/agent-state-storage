// Compares the list of identities with what the node does today.
//
// A node takes the tenant from the client certificate (session API) or from the
// request (cached KV) and does not look at the list of tenants. This says, for
// each request, what would happen if only the list counted. It counts and logs;
// it refuses nothing.
//
// The numbers belong to one list. They start again when another one arrives, and
// kvcache_identity_list_version says which one it is.
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_set>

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
    static constexpr std::size_t kMaxLogged = 1000;

    // `log` gets one line for each difference with a list, without a line end. It
    // is called by several threads.
    IdentityCheck(const MtlsRegistry* list, std::function<void(const std::string&)> log);

    // `named` is the tenant in the request, empty if it leaves that to the
    // certificate. It may be the ID of the tenant or the name of its data. `used`
    // is the name of the data that the node uses, or nothing if it refuses the
    // request. `form` turns a name of the list into the form of these two.
    Result Record(Api api, const CertInfo& cert, const std::string& named,
                  const std::optional<std::string>& used,
                  const std::function<std::string(const std::string&)>& form = {});

    // To be called when `list` was replaced. Otherwise the numbers of the old one
    // stay until the next request.
    void ListChanged();

    static const char* Name(Result result);

   private:
    static constexpr std::size_t kApis = 2, kResults = 7;

    void StartAgain(const MtlsRegistry::ListVersion& list);  // with mu_ held
    void Publish(std::size_t api, std::size_t result);       // with mu_ held
    void LogOnce(Api api, const CertInfo& cert, const std::string& named,
                 const std::optional<std::string>& used, const std::string& what);

    const MtlsRegistry*                     list_;
    std::function<void(const std::string&)> log_;
    metrics::Gauge&                         requests_;
    metrics::Gauge&                         version_;

    // Guarded by mu_, and all about the list `counted_`.
    std::mutex                                             mu_;
    MtlsRegistry::ListVersion                              counted_;
    std::array<std::array<std::uint64_t, kResults>, kApis> counts_{};
    std::unordered_set<std::size_t>                        logged_;  // hashes: the names can be long
};

}  // namespace kvcache::node::security
