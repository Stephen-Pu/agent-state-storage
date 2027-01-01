// The changes and reads that the session service needs from its storage.
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

namespace kvcache::node::session {

struct Mutation {
    enum Op : uint8_t { kPut = 1, kDel = 2 };
    Op          op = kPut;
    std::string key;
    std::string value;
};

}  // namespace kvcache::node::session
