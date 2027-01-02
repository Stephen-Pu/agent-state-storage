// The two on-disk formats of the session log. Integers are little-endian.
//
// V1 (M1): records only.
//   record_len u32   all of the record
//   body             n u32 | n x { op u8 (1 = PUT, 2 = DEL) | klen u32 | key | vlen u32 | value }
//   crc32      u32   of the body
// The length has no checksum, so a record that was cut off and a damaged one can
// look the same.
//
// V2 (M2): a file header, two marks, then records from byte 12288 on.
//   file header, 64 bytes:
//     magic[12] | version u32 | required_features u32 | 0 u32 | epoch u64 | 0[28] | crc32 u32
//   mark, 40 bytes, at byte 4096 and at 8192:
//     magic u32 | 0 u32 | epoch u64 | number u64 | end u64 | 0 u32 | crc32 u32
//   record header, 32 bytes, never across a 512-byte block: zeros before it fill the block up
//     magic u32 | type u8 (1 = batch) | 0[3] | number u64 | body_len u64 | 0 u32 | crc32 u32
//   body as in V1 | crc32 u32 of the body
// The numbers go up by one from 1. Each compaction writes a new file with the next
// epoch. A reader refuses features that it does not know.
//
// The newer mark says which record is the last acknowledged one, and where it ends. A writer
// syncs one record, then writes the older mark over and syncs that, and only then is the
// record acknowledged. So after a crash at most one record is not covered, and both marks are
// good if that record is not whole. Everything else that cannot be read is damage.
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
// final one does not open them. Nor does a development version open those of another one:
// each change of the format gets the next number.
inline constexpr bool     kV2IsFinal     = false;
inline constexpr uint32_t kV2DevRevision = 3;  // 0 had no marks, 1 had the items of V1, 2 forgot deleted blobs

struct LogHeader {
    uint64_t epoch    = 1;
    uint32_t features = 0;
    bool     dev      = !kV2IsFinal;
};

// Up to where a V2 log is acknowledged.
inline constexpr std::size_t kFirstRecordV2 = 12288;
struct AckMark {
    uint64_t number = 0;  // of the last record
    uint64_t end    = kFirstRecordV2;
};
std::string           EncodeMark(uint64_t epoch, const AckMark& m);
constexpr std::size_t MarkOffset(int which) { return 4096 * (1 + static_cast<std::size_t>(which)); }  // 0 or 1

// V2 only. What comes before the first record, with marks that acknowledge nothing.
std::string EncodeFileHeader(const LogHeader& h);

// The bytes to append to a log of `at` bytes. A V1 batch must be under 4 GiB.
std::string EncodeBatch(LogFormat f, uint64_t number, const std::vector<Mutation>& batch, std::size_t at);
// The same, with these batches as one.
std::string EncodeBatches(LogFormat f, uint64_t number, const std::vector<const std::vector<Mutation>*>& batches,
                          std::size_t at);

// Reads a log front to back.
class LogReader {
   public:
    enum class Next {
        kBatch,
        kEnd,
        kTorn,     // the rest was never acknowledged; it may be cut off at offset()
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

    // V2 only.
    const AckMark& mark() const { return mark_; }
    int            which_mark() const { return which_; }  // where it is; -1 = neither can be read
    bool           marks_good() const { return marks_good_; }
    bool           records_follow() const { return follow_; }  // after kDamaged: behind what is damaged

   private:
    LogReader(LogFormat f, std::string path, std::span<const uint8_t> file)
        : format_(f), path_(std::move(path)), file_(file) {}
    Next ReadV1(std::vector<Mutation>* batch);
    Next ReadV2(std::vector<Mutation>* batch);
    Next UnreadableV2(std::size_t rest, bool can_be_torn = true);

    LogFormat                format_;
    std::string              path_;
    std::span<const uint8_t> file_;
    LogHeader                header_;
    std::size_t              off_    = 0;
    uint64_t                 number_ = 1;
    std::string              why_;
    AckMark                  mark_;
    int                      which_      = -1;
    bool                     marks_good_ = true;
    bool                     follow_     = false;
};

}  // namespace kvcache::node::session
