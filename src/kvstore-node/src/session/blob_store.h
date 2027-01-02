// BlobStore — named, tenant-scoped byte streams behind agentstate.v1.
//
// Holds payloads too large for a record, such as a sandbox workspace tarball.
// On disk each blob is one file, named with the hex BLAKE3-256 of tenant and name, so
// neither appears in a path. A Writer streams into a temp file in the same directory;
// Commit() fsyncs it and renames it over the old blob, so readers see either the whole old
// blob or the whole new one. A Writer destroyed without Commit() deletes its temp file.
//
// V1 (M1): <state-dir>/blobs, the body only. Damage goes unnoticed.
// V2 (M2): <state-dir>/blobs2, see blob_format.h. Each blob has a version, which a change
// can ask for, and a checksum, which a read checks. Blobs that V1 left in blobs/ can still
// be read, without either. Where there are both files only the new one counts, also when it
// is damaged. So an overwrite makes the new file before it deletes the old one, and a delete
// takes the old one first.
//
// An empty state dir keeps blobs in memory only.
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "session/blob_format.h"
#include "session/deleted_names.h"
#include "session/log_format.h"
#include "session/state_store.h"

namespace kvcache::node::session {

struct BlobInfo {
    uint64_t    size = 0;
    std::string version;          // "" = a blob of V1
    bool        checked = false;  // reading it finds damage
};

// What must be there for a change to be made.
struct Expect {
    enum Kind {
        kAny,
        kAbsent,
        kAbsentSince,  // and was not deleted after DeletedNames had this count
        kVersion,  // the blob with this version; never one without
    };
    Kind        kind = kAny;
    std::string version{};
    uint64_t    count = 0;
};

// What became of the blobs that V1 left.
struct OldBlobs {
    std::size_t checked = 0;  // of the list: has an owner and a checksum now, or had them before
    std::size_t missing = 0;  // of the list: no such blob
    std::size_t failed  = 0;  // of the list: stays as it was
    std::string why;          // of the first one that failed
    std::size_t left    = 0;  // files of V1 that are still there
};

class BlobStore {
   public:
    static constexpr uint64_t    kMaxBlobBytes = 4ull << 30;
    static constexpr std::size_t kMaxNameBytes = 64u << 10;  // V2: tenant, name and version together

    class Writer {
       public:
        virtual ~Writer() = default;
        // False with *err set on an I/O error or once the blob would exceed
        // kMaxBlobBytes; the writer is then unusable.
        virtual bool Write(const char* data, std::size_t n, std::string* err) = 0;
        // kConflict: what was expected is not there, or this version is, with other content.
        // If this version is there already, from an earlier try, that is kDone.
        // kUnknown with *err set: readers may see the old blob or the new one, and after a
        // crash the other one.
        virtual CommitResult Commit(std::string* err) = 0;
    };

    // `deleted` is borrowed, and hears of each delete. Without it kAbsentSince never holds.
    static std::unique_ptr<BlobStore> Open(const std::string& state_dir, LogFormat format, std::string* err,
                                           DeletedNames* deleted = nullptr);

    // `version` names this content for good; "" = make one up. V1 keeps none. Nothing with
    // *err set if it cannot be written.
    std::unique_ptr<Writer> Create(const std::string& tenant, const std::string& name, const std::string& version,
                                   const Expect& expect, std::string* err);

    // Sets *info, then streams the blob to `sink` in chunks until it returns false (kStopped).
    // With kDamaged part of the content may have gone to `sink`, or all of it. *err says more
    // unless the result is kDone or kNotFound.
    BlobResult Read(const std::string& tenant, const std::string& name, BlobInfo* info,
                    const std::function<bool(const char*, std::size_t)>& sink, std::string* err) const;

    // As Read(), but does not look at the body.
    BlobResult Stat(const std::string& tenant, const std::string& name, BlobInfo* info, std::string* err) const;

    // kDone with *existed false: there was none, whatever was expected. kUnknown with *err
    // set: the blob may be gone or not.
    CommitResult Delete(const std::string& tenant, const std::string& name, const Expect& expect, bool* existed,
                        std::string* err);

    // Calls `fn` for each blob of the tenant; it may change the store. False with *err set if
    // there are files that cannot be read, which may be blobs of this tenant, too. Files of V1
    // do not tell whose they are: they are not listed, and a V1 store lists nothing.
    bool ForEach(const std::string& tenant, const std::function<void(const std::string& name, const BlobInfo&)>& fn,
                 std::string* err) const;

    // Rewrites the blobs in this list of tenants and names that are still files of V1, and counts
    // the others. For a V2 store that nobody uses yet.
    OldBlobs NameOldBlobs(const std::vector<std::pair<std::string, std::string>>& names);

   private:
    friend class BlobWriter;
    friend class DiskWriter;
    friend class MemWriter;
    struct MemBlob {
        std::shared_ptr<const std::string> data;  // a reader keeps it while a writer replaces it
        BlobTail                           tail;
    };
    BlobStore() = default;

    std::mutex& StripeFor(const std::string& key) const;
    CommitResult Holds(const Expect& e, const BlobTail& now, BlobResult found, const std::string& tenant,
                       const std::string& name, std::string* err) const;
    // With the lock of its stripe. kDone = the change can be made; else the answer.
    CommitResult MayReplace(const BlobTail& by, const Expect& expect, std::string* err) const;
    void         RemoveOldFile(const std::string& key) const;
    BlobResult   Current(const std::string& tenant, const std::string& name, BlobTail* tail, std::string* err) const;

    LogFormat     format_  = LogFormat::kV1;
    DeletedNames* deleted_ = nullptr;
    std::string dir_;      // empty = in memory
    std::string old_dir_;  // where V1 left blobs; empty = nowhere
    mutable std::array<std::mutex, 64> stripes_;  // one change of a blob at a time
    mutable std::mutex                 mem_mu_;
    std::map<std::string, MemBlob>     mem_;
};

}  // namespace kvcache::node::session
