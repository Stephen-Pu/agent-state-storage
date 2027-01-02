// How the sessions are laid out in a StateStore.
//
// Every key starts with the tenant, so tenants never share one. With S = u32be length | session:
//
//   'R'  key of the user                         a record
//   'I'  S | u64be number                        V1: an item
//   'I'  S | u64be generation | u64be number     V2: an item
//   'H'  S                                       V2: SessionHead
//   'W'  S | writer                              V2: WriterReceipt
//   'E'                                          V2: how many blobs were deleted, see DeletedNames
//   'T'  BLAKE3 of the name of a blob            V2: when it was deleted last
#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "session/sessions.h"
#include "session/state_store.h"

namespace kvcache::node::session {

inline void PutU32BE(std::string* out, uint32_t v) {
    for (int i = 3; i >= 0; --i) out->push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
}
inline void PutU64BE(std::string* out, uint64_t v) {
    for (int i = 7; i >= 0; --i) out->push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
}
inline uint64_t GetU64BE(std::string_view s) {
    uint64_t v = 0;
    for (const char c : s.substr(0, 8)) v = (v << 8) | static_cast<uint8_t>(c);
    return v;
}
// Of the last 8 bytes of the key of an item.
inline uint64_t NumberOf(std::string_view item_key) { return GetU64BE(item_key.substr(item_key.size() - 8)); }

inline std::string EncodeKey(const std::string& tenant, char kind, std::string_view rest) {
    std::string k;
    k.reserve(4 + tenant.size() + 1 + rest.size());
    PutU32BE(&k, static_cast<uint32_t>(tenant.size()));
    k.append(tenant);
    k.push_back(kind);
    k.append(rest);
    return k;
}

// The next tenant after `*tenant`, in the order of the keys. Nothing if there is none.
inline std::optional<std::string> NextTenant(const StateStore& store, const std::optional<std::string>& tenant) {
    ScanOptions o;
    o.limit     = 1;
    o.keys_only = true;
    if (tenant) o.start_after = EncodeKey(*tenant, '\xff', "");  // no kind comes after this
    bool       more = false;
    const auto next = store.Scan(o, &more);
    if (next.empty()) return std::nullopt;
    const std::string_view key(next[0].key);
    const std::size_t      n = static_cast<std::size_t>(GetU64BE(std::string(4, '\0') + std::string(key.substr(0, 4))));
    return std::string(key.substr(4, n));
}

// The key of a session's only entry of that kind, or what the keys of all of them start with.
inline std::string SessionKey(const SessionName& s, char kind) {
    std::string rest;
    PutU32BE(&rest, static_cast<uint32_t>(s.session.size()));
    rest.append(s.session);
    return EncodeKey(s.tenant, kind, rest);
}

inline std::string ItemPrefix(const SessionName& s, uint64_t generation) {
    std::string k = SessionKey(s, 'I');
    PutU64BE(&k, generation);
    return k;
}

// Of the items whose keys are `prefix` and their number. See Sessions::Items.
inline ItemPage ReadPage(const StateStore& store, const std::string& prefix, std::size_t limit, uint64_t before_seq) {
    ScanOptions o;
    o.prefix    = prefix;
    o.limit     = limit;
    o.max_bytes = Sessions::kMaxPageBytes;
    o.reverse   = true;  // newest first, then turned round
    if (before_seq != 0) {
        o.end_before = prefix;
        PutU64BE(&o.end_before, before_seq);
    }
    ItemPage page;
    auto     kvs = store.Scan(o, &page.has_more);
    for (auto kv = kvs.rbegin(); kv != kvs.rend(); ++kv) {
        page.seqs.push_back(NumberOf(kv->key));
        page.items.push_back(std::move(kv->value));
    }
    return page;
}

// Each change of a session changes its head. So a commit that checks the head comes after all
// that was read before.
struct SessionHead {
    uint64_t generation = 1;  // ClearSession starts the next one
    uint64_t next_seq   = 1;  // the number of the next item. It never goes back
    uint64_t changes    = 0;
};
std::string                EncodeHead(const SessionHead& h);
std::optional<SessionHead> DecodeHead(std::string_view s);

// What a writer did last, and the answer to it. A writer without one may not write.
struct WriterReceipt {
    uint64_t                number  = 0;  // 0: nothing yet
    int64_t                 used_ms = 0;  // since 1970
    Reason                  refused = Reason::kNone;
    std::array<uint8_t, 32> request{};    // its digest
    std::vector<uint64_t>   result{};
};
std::string                  EncodeReceipt(const WriterReceipt& r);
std::optional<WriterReceipt> DecodeReceipt(std::string_view s);

}  // namespace kvcache::node::session
