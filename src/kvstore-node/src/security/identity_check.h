// Compares the list of identities with what the node does today.
//
// A node takes the tenant from the client certificate (session API) or from the
// request (cached KV) and does not look at `allowedIdentities`. This says, for
// each request, what would happen if only the list counted. It counts and logs;
// it refuses nothing.
#pragma once

#include <cstddef>
#include <functional>
#include <mutex>
#include <string>
#include <unordered_set>

#include "security/mtls.h"

namespace kvcache::metrics {
class Counter;
}

namespace kvcache::node::security {

class IdentityCheck {
   public:
    enum class Result {
        kSame,       // the same tenant's data
        kRefused,    // not listed, or listed for another tenant than the request names
        kOtherData,  // served, but with the data of another tenant
        kNotRead,    // the list has not been read yet
    };
    static constexpr std::size_t kMaxLogged = 1000;

    // `list_read` says whether `list` has been filled. `log` gets one line for
    // each difference, without a line end. Both are called by several threads.
    IdentityCheck(const MtlsRegistry* list, std::function<bool()> list_read,
                  std::function<void(const std::string&)> log);

    // `named` is the tenant in the request, empty if it leaves that to the
    // certificate. `used` is the one that the node uses. `form` turns a tenant
    // of the list into the form of these two.
    Result Record(const char* api, const CertInfo& cert, const std::string& named,
                  const std::string& used,
                  const std::function<std::string(const std::string&)>& form = {});

   private:
    void LogOnce(const char* api, const CertInfo& cert, const std::string& named,
                 const std::string& used, const std::string& what);

    const MtlsRegistry*                     list_;
    std::function<bool()>                   list_read_;
    std::function<void(const std::string&)> log_;
    metrics::Counter&                       count_;
    std::mutex                              mu_;
    std::unordered_set<std::size_t>         logged_;  // hashes: the names can be long
};

}  // namespace kvcache::node::security
