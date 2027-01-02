// StateDir — the directory that keeps the agent state of a node, in one of two formats.
//
//   V1 (M1)  records.log      the log
//            blobs/
//   V2 (M2)  state.log        the log; a directory with it is V2
//            records.log      no file: a version that knows only V1 cannot open it, and ends
//                             before it has changed anything
//            records.log.v1   after an upgrade: the old log. Nobody reads it; an administrator
//                             deletes it
//            blobs2/, and blobs/ with what V1 left
//
// A V2 directory has a random id, which tells it from an empty one in its place.
//
// An upgrade writes the new log beside the old one. Then a link that leads nowhere takes the
// place of the old log, which has a second name by then. Last, the new log gets its name. So
// a version that knows only V1 finds all of its data or cannot start, and an upgrade that was
// interrupted starts again from the old log. Nothing is served in between.
#pragma once

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "session/blob_store.h"
#include "session/deleted_names.h"
#include "session/log_format.h"
#include "session/sessions.h"
#include "session/state_store.h"

namespace kvcache::node::session {

struct StateDirOptions {
    LogFormat create  = LogFormat::kV1;  // what an empty directory becomes
    bool      upgrade = false;           // V1 becomes V2, and so does an empty directory
    // A file with a line "<tenant><TAB><name>" for each blob that V1 left. V2 then knows whose
    // they are and can check them. "" = no list.
    std::string old_blob_names;
};

struct StateDir {
    LogFormat                   format = LogFormat::kV1;
    std::unique_ptr<StateStore> store;
    std::unique_ptr<Sessions>   sessions;  // in `store`
    std::unique_ptr<DeletedNames> deleted;  // blobs, in `store`; none in V1
    std::unique_ptr<BlobStore>  blobs;
    std::string                 store_id;  // 32 hex digits; "" in V1
    std::vector<std::string>    notes;     // for the administrator

    // Nothing with *err set if the directory cannot be used. An empty `dir` keeps everything
    // in memory only.
    static std::optional<StateDir> Open(const std::string& dir, const StateDirOptions& o, std::string* err);

    // For a V2 directory that was restored from a backup. Clients that have seen later changes
    // must notice that these are gone. Returns the new id, or nothing with *err set.
    static std::optional<std::string> NewStoreId(const std::string& dir, std::string* err);
    // The same, for a directory that cannot be opened as the end of its log is damaged. That
    // end is given up, with changes that were acknowledged.
    static std::optional<std::string> DropDamagedEnd(const std::string& dir, std::string* err);
};

}  // namespace kvcache::node::session
