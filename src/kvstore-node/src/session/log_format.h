// The two on-disk formats of the session log. Integers are little-endian.
//
// V1 (M1): records only.
//   record_len u32   all of the record
//   body             n u32 | n x { op u8 (1 = PUT, 2 = DEL) | klen u32 | key | vlen u32 | value }
//   crc32      u32   of the body
// The length has no checksum, so a record that was cut off and a damaged one can
// look the same.
//
// V2 (M2): a file header, then records.
//   file header, 64 bytes:
//     magic[12] | version u32 | required_features u32 | 0 u32 | epoch u64 | 0[28] | crc32 u32
//   record header, 32 bytes, never across a 512-byte block: zeros before it fill the block up
//     magic u32 | type u8 (1 = batch) | 0[3] | number u64 | body_len u64 | 0 u32 | crc32 u32
//   body as in V1 | crc32 u32 of the body
// The numbers go up by one from 1. Each compaction writes a new file with the next
// epoch. A reader refuses features that it does not know.
#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "session/state_store.h"

namespace kvcache::node::session {

enum class LogFormat : uint8_t { kV1 = 1, kV2 = 2 };

// V2 can still change. Until it is final its logs are marked, and the version with the
// final one does not open them.
inline constexpr bool kV2IsFinal = false;

struct LogHeader {
    uint64_t epoch    = 1;
    uint32_t features = 0;
    bool     dev      = !kV2IsFinal;
};

std::string EncodeFileHeader(const LogHeader& h);  // V2 only

// The bytes to append to a log of `at` bytes. A V1 batch must be under 4 GiB.
std::string EncodeBatch(LogFormat f, uint64_t number, const std::vector<Mutation>& batch, std::size_t at);

// Reads a log front to back.
class LogReader {
   public:
    enum class Next {
        kBatch,
        kEnd,
        kTorn,     // the rest is an append that did not finish; it may be cut off at offset()
        kDamaged,  // something acknowledged may be lost; why() tells where
    };

    // `path` is for messages; `file` must outlive the reader. Nothing with *err set if
    // this is not a log that this version can read.
    static std::optional<LogReader> Open(LogFormat f, std::string path, std::span<const uint8_t> file,
                                         std::string* err, bool v2_is_final = kV2IsFinal);

    Next Read(std::vector<Mutation>* batch);

    std::size_t        offset() const { return off_; }  // the end of the last batch read
    uint64_t           next_number() const { return number_; }
    const LogHeader&   header() const { return header_; }
    const std::string& why() const { return why_; }

   private:
    LogReader(LogFormat f, std::string path, std::span<const uint8_t> file)
        : format_(f), path_(std::move(path)), file_(file) {}
    Next ReadV1(std::vector<Mutation>* batch);
    Next ReadV2(std::vector<Mutation>* batch);
    Next DamagedV2(std::size_t at);

    LogFormat                format_;
    std::string              path_;
    std::span<const uint8_t> file_;
    LogHeader                header_;
    std::size_t              off_    = 0;
    uint64_t                 number_ = 1;
    std::string              why_;
};

}  // namespace kvcache::node::session
