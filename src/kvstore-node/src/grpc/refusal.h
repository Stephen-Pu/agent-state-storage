// What a client gets when IdentityGate does not let it in.
#pragma once

#include <grpcpp/support/status.h>

#include "security/identity_gate.h"

namespace kvcache::node::grpc_server {

inline ::grpc::Status Refusal(const security::IdentityGate::Decision& d) {
    using Answer = security::IdentityGate::Answer;
    switch (d.answer) {
        case Answer::kAllowed:
            return ::grpc::Status::OK;
        case Answer::kNotNow:
            return {::grpc::StatusCode::UNAVAILABLE, d.why};
        case Answer::kRefused:
            break;
    }
    return {::grpc::StatusCode::PERMISSION_DENIED, d.why};
}

}  // namespace kvcache::node::grpc_server
