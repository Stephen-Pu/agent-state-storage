// The file of a blob in the V2 format. Integers are little-endian.
//
//   body
//   tail   tenant | name | version, each as: len u32 | bytes
//          BLAKE3-256 of the body [32] | size of the body u64
//   foot   length of the tail u32 | crc32 u32 of the tail and its length | magic[8]
//
// The name of the file is a hash, so only the tail tells whose blob it is. It comes last,
// since the checksum is known only once the body is written. In the V1 format the file is
// the body and nothing else.
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

#include "b3_facade.h"

namespace kvcache::node::session {

enum class BlobResult {
    kDone,
    kNotFound,
    kDamaged,  // the file is there, but not as it was written
    kStopped,  // by the one who reads
    kError,    // the disk failed; the blob may be fine
};

struct BlobTail {
    std::string     tenant, name, version;
    hash::Digest256 digest{};
    uint64_t        size = 0;  // of the body
};

// A longer one is taken for damage, so nobody reserves memory for a wrong length.
inline constexpr std::size_t kMaxBlobTail = 1u << 20;

std::string EncodeBlobTail(const BlobTail& t);  // with the foot

// kDone, kDamaged or kError; the last two with *err set. Does not check the body.
BlobResult ReadBlobTail(int fd, BlobTail* t, std::string* err);

}  // namespace kvcache::node::session
