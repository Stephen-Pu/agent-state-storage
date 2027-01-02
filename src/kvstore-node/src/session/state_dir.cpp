// StateDir — see state_dir.h.
#include "session/state_dir.h"

#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <utility>

#include "persist/directory.h"
#include "session/ordered_log_store.h"
#include "session/random_id.h"
#include "session/session_keys.h"
#include "session/session_tree.h"
#include "session/sessions_v1.h"

namespace kvcache::node::session {

namespace {

namespace fs = std::filesystem;

// An empty tenant, which no client can have, and the kind of the record.
const std::string kStoreIdKey("\0\0\0\0S", 5);

// What an upgrade copies at a time.
constexpr std::size_t kPartBytes   = 1u << 20;
constexpr std::size_t kPartEntries = 1024;

bool Fail(std::string* err, std::string why) {
    if (err) *err = std::move(why);
    return false;
}
bool FailErrno(std::string* err, const std::string& what) { return Fail(err, what + ": " + std::strerror(errno)); }

struct Paths {
    explicit Paths(const std::string& d)
        : dir(d), log(At("state.log")), new_log(At("state.log.tmp")), old_log(At("records.log")),
          kept(At("records.log.v1")), new_link(At("records.log.tmp")), old_compact(At("records.log.compact")) {}
    std::string At(const char* name) const { return (fs::path(dir) / name).string(); }

    std::string dir, log, new_log, old_log, kept, new_link, old_compact;
};

enum class There { kNothing, kFile, kOther };

// A link to a file is a file, and one that leads nowhere is kOther.
bool Look(const std::string& path, There* there, std::string* err) {
    struct stat st {};
    if (::stat(path.c_str(), &st) == 0) return *there = S_ISREG(st.st_mode) ? There::kFile : There::kOther, true;
    if (errno != ENOENT) return FailErrno(err, path);
    if (::lstat(path.c_str(), &st) == 0) return *there = There::kOther, true;
    if (errno != ENOENT) return FailErrno(err, path);
    return *there = There::kNothing, true;
}

// Also makes the names of new directories durable.
bool MakeDirectory(const std::string& dir, std::string* err) {
    std::error_code       ec;
    std::vector<fs::path> parents;
    for (fs::path p = fs::absolute(dir, ec); !ec && p.has_relative_path() && !fs::exists(p, ec); p = p.parent_path()) {
        parents.push_back(p.parent_path());
    }
    if (!ec) fs::create_directories(dir, ec);
    if (ec) return Fail(err, dir + ": " + ec.message());
    for (const auto& p : parents) {
        if (!persist::Directory(p.string()).Sync(err)) return false;
    }
    return true;
}

using Names = std::vector<std::pair<std::string, std::string>>;

bool ReadNames(const std::string& path, Names* names, std::string* err) {
    std::ifstream in(path, std::ios::binary);
    if (!in) return FailErrno(err, path);
    std::string line;
    for (int n = 1; std::getline(in, line); ++n) {
        if (line.empty()) continue;
        const auto tab = line.find('\t');
        if (tab == std::string::npos || tab == 0 || tab + 1 == line.size()) {
            return Fail(err, path + ": line " + std::to_string(n) + " is not a tenant, a tab and the name of a blob");
        }
        names->emplace_back(line.substr(0, tab), line.substr(tab + 1));
    }
    return in.eof() || FailErrno(err, path);
}

// Gives the entries of V1 the keys of V2. Takes them in the order of their keys, so the items
// of a session come one after the other.
class Converter {
   public:
    void Take(KV kv, std::vector<Mutation>* out) {
        // u32be length | tenant | kind | rest
        const std::size_t kind = 4 + static_cast<std::size_t>(GetU64BE(std::string(4, '\0') + kv.key.substr(0, 4)));
        if (kv.key.at(kind) == 'I') {
            std::string session = kv.key.substr(0, kv.key.size() - 8);
            const auto  number  = NumberOf(kv.key);
            if (session != session_) Finish(out);
            kv.key = session;
            PutU64BE(&kv.key, SessionHead{}.generation);
            PutU64BE(&kv.key, number);
            session_ = std::move(session);
            kind_    = kind;
            last_    = number;
        }
        out->push_back({Mutation::kPut, std::move(kv.key), std::move(kv.value)});
    }
    void Finish(std::vector<Mutation>* out) {
        if (session_.empty()) return;
        SessionHead head;
        head.next_seq   = last_ + 1;
        session_[kind_] = 'H';
        out->push_back({Mutation::kPut, std::move(session_), EncodeHead(head)});
        session_.clear();
    }

   private:
    std::string session_;  // what the keys of its items start with
    std::size_t kind_ = 0;
    uint64_t    last_ = 0;
};

bool WriteUpgraded(const OrderedLogStore& old, const std::string& path, std::size_t* entries, std::string* err) {
    std::string last;
    bool        more = true;
    Converter   converter;
    return WriteLog(path, LogFormat::kV2, [&](std::vector<Mutation>* batch) {
        batch->clear();
        if (!more) return false;
        ScanOptions o;
        o.start_after = last;
        o.limit       = kPartEntries;
        o.max_bytes   = kPartBytes;
        for (auto& kv : old.Scan(o, &more)) {
            last = kv.key;
            ++*entries;
            converter.Take(std::move(kv), batch);
        }
        if (!more) converter.Finish(batch);
        return !batch->empty();
    }, err);
}

// Gives the old log its second name, and puts a link that leads nowhere in its place.
bool CloseToOldVersions(const Paths& p, const persist::Directory& dir, std::string* err) {
    if (::link(p.old_log.c_str(), p.kept.c_str()) != 0 && errno != EEXIST) return FailErrno(err, "link " + p.kept);
    if (!dir.Sync(err)) return false;
    // open() with O_CREAT follows a link, and fails as there is no such directory.
    (void)::unlink(p.new_link.c_str());
    if (::symlink("the-log-is-in/state.log", p.new_link.c_str()) != 0) return FailErrno(err, "symlink " + p.new_link);
    if (::rename(p.new_link.c_str(), p.old_log.c_str()) != 0) return FailErrno(err, "rename " + p.new_link);
    return dir.Sync(err);
}

// `in_place` is what has the name of the old log now: that log, or the link of an upgrade that was interrupted.
bool Upgrade(const Paths& p, There in_place, There kept, std::size_t* entries, std::string* err) {
    const bool from_the_start = in_place == There::kFile;
    if (from_the_start) {
        struct stat link {}, now {}, before {};
        if (::lstat(p.old_log.c_str(), &link) != 0) return FailErrno(err, p.old_log);
        if (S_ISLNK(link.st_mode)) {
            return Fail(err, p.old_log + " is a link, so it is not upgraded. Put the log itself in its place first");
        }
        const bool same = ::stat(p.old_log.c_str(), &now) == 0 && ::stat(p.kept.c_str(), &before) == 0 &&
                          now.st_dev == before.st_dev && now.st_ino == before.st_ino;
        if (kept != There::kNothing && !same) {
            return Fail(err, p.kept + " is there already, and the upgrade needs this name. Move it away");
        }
    }
    // Its lock keeps everybody else out.
    const auto old = OrderedLogStore::Open(from_the_start ? p.old_log : p.kept, LogFormat::kV1, err);
    if (!old) return false;
    There log;
    if (!Look(p.log, &log, err)) return false;
    if (log != There::kNothing) return Fail(err, p.log + " was made by another process just now");

    const persist::Directory dir(p.dir);
    if (!dir.IsOpen(err)) return false;
    if (!WriteUpgraded(*old, p.new_log, entries, err) || (from_the_start && !CloseToOldVersions(p, dir, err))) {
        ::unlink(p.new_log.c_str());  // maybe the disk is full
        return false;
    }
    if (::rename(p.new_log.c_str(), p.log.c_str()) != 0) return FailErrno(err, "rename " + p.new_log);
    ::unlink(p.old_compact.c_str());
    return dir.Sync(err);
}

bool NewId(StateDir* s, std::string* err) {
    std::string id = RandomId();
    if (!s->store->Apply({{Mutation::kPut, kStoreIdKey, id}}, err)) return false;
    s->store_id = std::move(id);
    return true;
}

// A new directory gets its log first and then this. So one without the log has lost it.
bool KeepOldVersionsOut(const Paths& p, There in_place, std::string* err) {
    if (in_place != There::kNothing) return true;
    if (::mkdir(p.old_log.c_str(), 0700) != 0) return FailErrno(err, "mkdir " + p.old_log);
    return persist::Directory(p.dir).Sync(err);
}

std::unique_ptr<Sessions> SessionsIn(StateStore* store, LogFormat format) {
    if (format == LogFormat::kV1) return std::make_unique<SessionsV1>(store);
    return std::make_unique<SessionTree>(store);
}

void NoteBlobs(const OldBlobs& b, const std::string& list, std::size_t listed, const std::string& dir, StateDir* s) {
    if (!list.empty()) {
        std::string note = list + ": " + std::to_string(b.checked) + " of " + std::to_string(listed) +
                           " blobs have an owner and a checksum";
        if (b.missing > 0) note += ", " + std::to_string(b.missing) + " are not there";
        if (b.failed > 0) note += ", " + std::to_string(b.failed) + " could not be rewritten, the first one: " + b.why;
        s->notes.push_back(std::move(note));
    }
    if (b.left > 0) {
        s->notes.push_back(dir + ": " + std::to_string(b.left) +
                           " blobs of the old format are without owner and checksum. --old-blob-names gives them both");
    }
}

}  // namespace

std::optional<StateDir> StateDir::Open(const std::string& dir, const StateDirOptions& o, std::string* err) {
    std::string mine;
    if (!err) err = &mine;
    StateDir        s;
    const LogFormat create = o.upgrade ? LogFormat::kV2 : o.create;
    if (dir.empty()) {
        s.format = create;
        s.store  = OrderedLogStore::Open("", s.format, err);
        if (!s.store || (s.format == LogFormat::kV2 && !NewId(&s, err))) return std::nullopt;
        if (s.format == LogFormat::kV2) s.deleted = std::make_unique<DeletedNames>(s.store.get());
        s.blobs = BlobStore::Open("", s.format, err, s.deleted.get());
        if (!s.blobs) return std::nullopt;
        s.sessions = SessionsIn(s.store.get(), s.format);
        return s;
    }

    Names names;
    if (!o.old_blob_names.empty() && !ReadNames(o.old_blob_names, &names, err)) return std::nullopt;
    const Paths p(dir);
    There       log, old_log, kept;
    if (!MakeDirectory(dir, err) || !Look(p.log, &log, err) || !Look(p.old_log, &old_log, err) ||
        !Look(p.kept, &kept, err)) {
        return std::nullopt;
    }
    const auto refuse = [&](std::string why) { return Fail(err, std::move(why)), std::nullopt; };
    if (log != There::kNothing && old_log == There::kFile) {
        return refuse(p.old_log + " was made by an older version beside " + p.log +
                      ". It may have data that the other one lacks. Look at it, then move it away");
    }
    const bool started = log == There::kNothing && old_log != There::kFile && kept != There::kNothing;
    if (started && !o.upgrade) {
        return refuse(dir + ": an upgrade was interrupted. Start with --upgrade-state to complete it, or put " +
                      p.kept + " in the place of " + p.old_log + " to go back");
    }
    if (log == There::kNothing && old_log == There::kOther && !started) {
        return refuse(p.log + ": state.log is missing. Restore it from a backup, or empty the directory to start anew");
    }
    const bool is_old = log == There::kNothing && (old_log == There::kFile || started);
    s.format          = (is_old && !o.upgrade) || (log == There::kNothing && !is_old && create == LogFormat::kV1)
                            ? LogFormat::kV1
                            : LogFormat::kV2;
    if (s.format == LogFormat::kV1) {
        if (!o.old_blob_names.empty()) return refuse("only the new format keeps the names of blobs, see --upgrade-state");
        if (o.create == LogFormat::kV2) s.notes.push_back(dir + " keeps the old format. --upgrade-state changes it");
        s.store = OrderedLogStore::Open(p.old_log, s.format, err);
        if (!s.store) return std::nullopt;
        ::unlink(p.new_log.c_str());  // of an upgrade that did not get far
    } else {
        std::size_t entries = 0;
        if (is_old) {
            if (!Upgrade(p, old_log, kept, &entries, err)) return std::nullopt;
            old_log = There::kOther;
            s.notes.push_back(dir + " has the new format now, with " + std::to_string(entries) + " entries. " + p.kept +
                              " is the old log. It is not needed any more, but it still has data of your users");
        }
        s.store = OrderedLogStore::Open(p.log, s.format, err);
        if (!s.store || !KeepOldVersionsOut(p, old_log, err)) return std::nullopt;
        // A log without one is new, and has served nobody.
        if (auto id = s.store->Get(kStoreIdKey)) {
            s.store_id = std::move(*id);
        } else if (!NewId(&s, err)) {
            return std::nullopt;
        }
    }
    s.sessions = SessionsIn(s.store.get(), s.format);
    if (s.format == LogFormat::kV2) s.deleted = std::make_unique<DeletedNames>(s.store.get());
    s.blobs = BlobStore::Open(dir, s.format, err, s.deleted.get());
    if (!s.blobs) return std::nullopt;
    if (s.format == LogFormat::kV2) NoteBlobs(s.blobs->NameOldBlobs(names), o.old_blob_names, names.size(), dir, &s);
    return s;
}

std::optional<std::string> StateDir::NewStoreId(const std::string& dir, std::string* err) {
    const Paths p(dir);
    There       log;
    if (!Look(p.log, &log, err)) return std::nullopt;
    if (log == There::kNothing) return Fail(err, p.log + " is not there. Only a directory in the new format has an id"), std::nullopt;
    StateDir s;
    s.store = OrderedLogStore::Open(p.log, LogFormat::kV2, err);
    if (!s.store || !NewId(&s, err)) return std::nullopt;
    return s.store_id;
}

std::optional<std::string> StateDir::DropDamagedEnd(const std::string& dir, std::string* err) {
    std::string id = RandomId();
    if (!OrderedLogStore::DropDamagedEnd(Paths(dir).log, {{Mutation::kPut, kStoreIdKey, id}}, err)) return std::nullopt;
    return id;
}

}  // namespace kvcache::node::session
