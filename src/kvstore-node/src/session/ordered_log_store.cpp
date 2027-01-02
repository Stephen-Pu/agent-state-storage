// OrderedLogStore — see ordered_log_store.h.
#include "session/ordered_log_store.h"

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <utility>

#include "persist/append_record.h"
#include "persist/directory.h"
#include "persist/read_file.h"
#include "persist/torn_tail.h"
#include "session/log_format.h"

namespace kvcache::node::session {

namespace {

constexpr char kNewSuffix[] = ".compact";

// What a compaction copies at a time, with the lock.
constexpr std::size_t kPartBytes   = 256u << 10;
constexpr std::size_t kPartEntries = 1024;
// Commits that wait in memory for the compaction to write them. Then writers wait, too.
constexpr std::size_t kMaxPendingBytes = 64u << 20;
// After each part a compaction rests three times as long as the part took, so writers have
// most of the disk. Without it their P99 was 5 to 10 times as high (Linux in a VM).
constexpr int  kRestFactor = 3;
constexpr auto kMaxRest    = std::chrono::milliseconds(100);
// An entry of a record besides its key and value, see log_format.h.
constexpr std::size_t kEntryBytes = 9;
constexpr auto        kRetryAfter = std::chrono::seconds(30);
// Commits that share a sync. The last one may go beyond it.
constexpr std::size_t kMaxGroupBytes = 1u << 20;

std::size_t BytesOf(const std::vector<Mutation>& batch) {
    std::size_t n = 0;
    for (const auto& m : batch) n += m.key.size() + m.value.size() + kEntryBytes;
    return n;
}

bool WriteAll(int fd, const char* p, std::size_t n, std::string* err) {
    while (n > 0) {
        const ssize_t w = ::write(fd, p, n);
        if (w < 0) {
            if (errno == EINTR) continue;
            if (err) *err = std::string("write: ") + std::strerror(errno);
            return false;
        }
        p += w;
        n -= static_cast<std::size_t>(w);
    }
    return true;
}

// Over what is there. The length stays, so the file system has nothing else to write.
bool WriteMark(int fd, int which, uint64_t epoch, const AckMark& m, std::string* err) {
    const std::string bytes = EncodeMark(epoch, m);
    ssize_t           w;
    do {
        w = ::pwrite(fd, bytes.data(), bytes.size(), static_cast<off_t>(MarkOffset(which)));
    } while (w < 0 && errno == EINTR);
    if (w == static_cast<ssize_t>(bytes.size())) return true;
    if (err) *err = std::string("write of the mark: ") + (w < 0 ? std::strerror(errno) : "incomplete");
    return false;
}

bool SyncMark(int fd, std::string* err) {
#if defined(__linux__)
    const int r = ::fdatasync(fd);
#else
    const int r = ::fsync(fd);
#endif
    if (r != 0 && err) *err = std::string("sync of the mark: ") + std::strerror(errno);
    return r == 0;
}

bool IsFileAt(int fd, const std::string& path) {
    struct stat a {}, b {};
    return ::fstat(fd, &a) == 0 && ::stat(path.c_str(), &b) == 0 && a.st_dev == b.st_dev &&
           a.st_ino == b.st_ino;
}

// Opens the file that is to take the place of the log at `path`, empty and locked, so that no
// other process can claim it in between. -1 with *err set if that fails.
int OpenNewFile(const std::string& path, std::string* err) {
    const std::string tmp = path + kNewSuffix;
    const int fd = ::open(tmp.c_str(), O_RDWR | O_CREAT, 0600);
    if (fd < 0) {
        if (err) *err = "open " + tmp + ": " + std::strerror(errno);
        return -1;
    }
    if (::flock(fd, LOCK_EX | LOCK_NB) != 0) {
        if (err) {
            *err = errno == EWOULDBLOCK ? path + " is in use by another process"
                                        : "flock " + tmp + ": " + std::strerror(errno);
        }
        ::close(fd);
        return -1;
    }
    if (IsFileAt(fd, tmp) && ::ftruncate(fd, 0) != 0) {
        if (err) *err = "ftruncate " + tmp + ": " + std::strerror(errno);
        ::close(fd);
        return -1;
    }
    return fd;
}

// Makes the file of OpenNewFile durable and gives it the name of the log.
bool PutInPlace(int fd, const std::string& path, std::string* err) {
    if (::fsync(fd) != 0) {
        if (err) *err = std::string("fsync: ") + std::strerror(errno);
        return false;
    }
    if (::rename((path + kNewSuffix).c_str(), path.c_str()) != 0) {
        if (err) *err = std::string("rename: ") + std::strerror(errno);
        return false;
    }
    return true;
}

// Creates a log with a header and nothing else, unless another process is faster. It gets
// its name when the header is on the disk, so a log without one is always damage.
bool CreateV2(const std::string& path, std::string* err) {
    const int fd = OpenNewFile(path, err);
    if (fd < 0) return false;
    // If the other one had this same file, it is the log by now. If it had an earlier one, that
    // is the log, and ours must not replace it. We have the lock of the file with the
    // temporary name, so no one else can make a log from here on.
    struct stat st {};
    const bool ours = IsFileAt(fd, path + kNewSuffix);
    bool ok = true;
    if (ours && ::stat(path.c_str(), &st) != 0) {
        const std::string header = EncodeFileHeader(LogHeader{});
        ok = WriteAll(fd, header.data(), header.size(), err) && PutInPlace(fd, path, err);
        if (ok) {
            ::close(fd);
            return true;
        }
    }
    if (ours) ::unlink((path + kNewSuffix).c_str());
    ::close(fd);
    return ok;
}

bool PrefixMatches(const std::string& key, const std::string& prefix) {
    return key.size() >= prefix.size() && key.compare(0, prefix.size(), prefix) == 0;
}

}  // namespace

std::unique_ptr<OrderedLogStore> OrderedLogStore::Open(const std::string& path, LogFormat format,
                                                       std::string* err,
                                                       std::size_t compact_min_bytes) {
    std::unique_ptr<OrderedLogStore> s(new OrderedLogStore());
    s->format_            = format;
    s->compact_min_bytes_ = compact_min_bytes;
    if (path.empty()) return s;

    s->path_ = path;
    // One writer per log: a second process appending at its own offset would
    // overwrite acknowledged records. The lock is released when fd_ closes.
    // The owner may compact the log after we open it and before we have the lock.
    // Ours is then on the old file, which no one reads again, so open it anew.
    for (int tries = 0; s->fd_ < 0 || !IsFileAt(s->fd_, path); ++tries) {
        if (s->fd_ >= 0) ::close(s->fd_);
        if (tries == 10) {
            s->fd_ = -1;
            if (err) *err = path + " was replaced each time it was opened";
            return nullptr;
        }
        s->fd_ = ::open(path.c_str(), O_RDWR | (format == LogFormat::kV1 ? O_CREAT : 0), 0600);
        if (s->fd_ < 0 && format != LogFormat::kV1 && errno == ENOENT) {
            if (!CreateV2(path, err)) return nullptr;
            continue;
        }
        if (s->fd_ < 0) {
            if (err) *err = "open " + path + ": " + std::strerror(errno);
            return nullptr;
        }
        if (::flock(s->fd_, LOCK_EX | LOCK_NB) != 0) {
            if (err) {
                *err = errno == EWOULDBLOCK ? path + " is in use by another process"
                                            : "flock " + path + ": " + std::strerror(errno);
            }
            return nullptr;
        }
    }
    // Without this a crash can remove a new log with all that is acknowledged.
    if (!persist::Directory::Of(path).Sync(err)) return nullptr;

    // Replay every complete record. An append that a crash cut off is truncated.
    // Any other bad record is damage, and Open refuses rather than delete it and
    // what follows.
    std::vector<uint8_t> buf;
    if (!persist::ReadWholeFile(s->fd_, path, &buf, err)) return nullptr;

    auto log = LogReader::Open(format, path, buf, err);
    if (!log) return nullptr;
    std::vector<Mutation> batch;
    LogReader::Next next;
    while ((next = log->Read(&batch)) == LogReader::Next::kBatch) s->ApplyToMapLocked(batch);
    if (next == LogReader::Next::kDamaged) {
        if (err) *err = log->why();
        return nullptr;
    }
    const std::size_t off = log->offset();
    s->log_bytes_   = off;
    s->header_      = log->header();
    s->next_number_ = log->next_number();
    if (off < buf.size()) {
        persist::WarnTornTail(path, off, buf.size());
        if (::ftruncate(s->fd_, static_cast<off_t>(off)) != 0) {
            if (err) *err = std::string("ftruncate: ") + std::strerror(errno);
            return nullptr;
        }
        ::fsync(s->fd_);
    }
    if (format != LogFormat::kV1) {
        // Who reads the last record now must find it again, but its mark may be missing. And
        // both marks must be good, to tell the next crash from damage.
        s->mark_ = log->which_mark();
        if (::fsync(s->fd_) != 0) {
            if (err) *err = std::string("fsync: ") + std::strerror(errno);
            return nullptr;
        }
        if (!s->MarkLocked(err)) return nullptr;
    }
    if (::lseek(s->fd_, static_cast<off_t>(off), SEEK_SET) < 0) {
        if (err) *err = std::string("lseek: ") + std::strerror(errno);
        return nullptr;
    }
    s->compactor_ = std::thread([store = s.get()] { store->CompactorLoop(); });
    return s;
}

OrderedLogStore::~OrderedLogStore() {
    if (compactor_.joinable()) {
        {
            std::lock_guard<TurnLock> lk(mu_);
            stop_ = true;
        }
        wake_.notify_all();
        compactor_.join();
    }
    if (fd_ >= 0) ::close(fd_);
}

// The changes in `undo`, made in reverse order, bring back what was there.
void OrderedLogStore::ApplyToMapLocked(const std::vector<Mutation>& batch, std::vector<Mutation>* undo) {
    for (const auto& m : batch) {
        auto it = map_.find(m.key);
        if (undo && it == map_.end()) undo->push_back({Mutation::kDel, m.key, {}});
        if (it != map_.end()) {
            live_bytes_ -= it->first.size() + it->second.size();
            if (undo) undo->push_back({Mutation::kPut, m.key, std::move(it->second)});
            if (m.op == Mutation::kDel) {
                map_.erase(it);
                continue;
            }
            it->second = m.value;
            live_bytes_ += it->first.size() + it->second.size();
        } else if (m.op == Mutation::kPut) {
            map_.emplace(m.key, m.value);
            live_bytes_ += m.key.size() + m.value.size();
        }
    }
}

bool OrderedLogStore::AppendLocked(const std::vector<const std::vector<Mutation>*>& batches, std::string* err) {
    if (fd_ < 0) return true;
    const std::string rec = EncodeBatches(format_, next_number_, batches, log_bytes_);
    if (!persist::AppendRecord(fd_, rec.data(), rec.size(), ::fsync, &broken_, err)) return false;
    log_bytes_ += rec.size();
    ++next_number_;
    return format_ == LogFormat::kV1 || MarkLocked(err);
}

// All records are on the disk. If this fails nobody knows whether the mark is, too. So the last
// record may not be cut off, and none may follow it.
bool OrderedLogStore::MarkLocked(std::string* err) {
    const int older = 1 - mark_;
    if (!WriteMark(fd_, older, header_.epoch, {next_number_ - 1, log_bytes_}, err) || !SyncMark(fd_, err)) {
        broken_ = true;
        std::fprintf(stderr, "%s: no more writes until a restart\n", path_.c_str());
        return false;
    }
    mark_ = older;
    return true;
}

// The file that is to take the place of the log.
class NewLog {
   public:
    NewLog(LogFormat format, int fd) : format_(format), fd_(fd) {}

    bool Begin(const LogHeader& h, std::string* err) {
        epoch_ = h.epoch;
        return format_ == LogFormat::kV1 || Write(EncodeFileHeader(h), err);
    }
    // No log yet, so one sync for everything will do. In V1 a bad last record can be an append
    // that did not finish; with an empty one at the end that is none of those above.
    bool Finish(std::string* err) {
        return format_ == LogFormat::kV1 ? Add(std::vector<Mutation>{}, err)
                                         : WriteMark(fd_, 0, epoch_, {number_ - 1, size_}, err);
    }
    bool Write(const std::string& bytes, std::string* err) {
        if (!WriteAll(fd_, bytes.data(), bytes.size(), err)) return false;
        size_ += bytes.size();
        // Little at a time: the sync of a writer may have to wait for all that is not written yet.
        if ((unsynced_ += bytes.size()) < kSyncEvery) return true;
        return Sync(err);
    }
    bool Add(const std::vector<Mutation>& batch, std::string* err) {
        return Write(EncodeBatch(format_, number_++, batch, size_), err);
    }
    bool Add(const std::vector<std::vector<Mutation>>& batches, std::string* err) {
        for (const auto& b : batches) {
            if (!Add(b, err)) return false;
        }
        return true;
    }
    bool Sync(std::string* err) {
        unsynced_ = 0;
        if (::fsync(fd_) == 0) return true;
        if (err) *err = std::string("fsync: ") + std::strerror(errno);
        return false;
    }
    std::size_t size() const { return size_; }
    uint64_t    next_number() const { return number_; }

   private:
    static constexpr std::size_t kSyncEvery = 1u << 20;

    LogFormat   format_;
    int         fd_;
    std::size_t size_     = 0;
    std::size_t unsynced_ = 0;
    uint64_t    number_   = 1;
    uint64_t    epoch_    = 1;
};

bool WriteLog(const std::string& path, LogFormat format, const std::function<bool(std::vector<Mutation>*)>& next,
              std::string* err) {
    const int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
    if (fd < 0) {
        if (err) *err = "open " + path + ": " + std::strerror(errno);
        return false;
    }
    NewLog out(format, fd);
    bool   ok = out.Begin(LogHeader{}, err);
    for (std::vector<Mutation> batch; ok && next(&batch);) ok = out.Add(batch, err);
    ok = ok && out.Finish(err) && out.Sync(err);
    ::close(fd);
    return ok;
}

bool OrderedLogStore::DropDamagedEnd(const std::string& path, const std::vector<Mutation>& instead, std::string* err) {
    const auto fail = [&](const std::string& why) {
        if (err) *err = path + ": " + why;
        return false;
    };
    const int fd = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
    if (fd < 0) return fail(std::strerror(errno));
    struct Closer {
        int fd;
        ~Closer() { ::close(fd); }
    } closer{fd};
    if (::flock(fd, LOCK_EX | LOCK_NB) != 0) {
        return fail(errno == EWOULDBLOCK ? "in use by another process" : std::strerror(errno));
    }
    std::vector<uint8_t> buf;
    if (!persist::ReadWholeFile(fd, path, &buf, err)) return false;
    auto log = LogReader::Open(LogFormat::kV2, path, buf, err);
    if (!log) return false;
    LogReader::Next next;
    for (std::vector<Mutation> batch; (next = log->Read(&batch)) == LogReader::Next::kBatch;) {}
    if (next != LogReader::Next::kDamaged) return fail("the end of the log is not damaged. Start the node as always");
    if (log->records_follow()) {
        if (err) *err = log->why();
        return false;
    }
    // What a crash leaves of this is refused as well, or complete: a mark that covers the new
    // record, old or new, needs all of it.
    const std::size_t at  = log->offset();
    const std::string rec = EncodeBatch(LogFormat::kV2, log->next_number(), instead, at);
    if (::ftruncate(fd, static_cast<off_t>(at)) != 0 || ::lseek(fd, 0, SEEK_END) < 0) return fail(std::strerror(errno));
    if (!WriteAll(fd, rec.data(), rec.size(), err)) return false;
    for (const int which : {0, 1}) {
        if (!WriteMark(fd, which, log->header().epoch, {log->next_number(), at + rec.size()}, err)) return false;
    }
    if (::fsync(fd) != 0) return fail(std::string("fsync: ") + std::strerror(errno));
    std::fprintf(stderr, "%s: dropped %zu bytes at offset %zu, and all that was missing there\n", path.c_str(), buf.size() - at, at);
    return true;
}

// A commit waits, before it looks at anything, for a compaction that is too far behind.
void OrderedLogStore::WaitForRoom(std::unique_lock<TurnLock>& lk) {
    room_.wait(lk, [this] { return pending_bytes_ < kMaxPendingBytes; });
}

std::vector<std::vector<Mutation>> OrderedLogStore::TakePendingLocked() {
    std::vector<std::vector<Mutation>> out;
    out.swap(pending_);
    pending_bytes_ = 0;
    room_.notify_all();
    return out;
}

bool OrderedLogStore::CompactNow(std::string* err) {
    std::unique_lock<TurnLock> lk(mu_);
    if (fd_ < 0) return true;
    const uint64_t mine = ++requested_;
    wake_.notify_one();
    finished_.wait(lk, [&] { return served_ >= mine; });
    if (err) *err = last_error_;
    return last_error_.empty();
}

bool OrderedLogStore::CompactionRunning() const {
    std::lock_guard<TurnLock> lk(mu_);
    return requested_ > served_;
}

void OrderedLogStore::CompactorLoop() {
    std::unique_lock<TurnLock> lk(mu_);
    for (;;) {
        wake_.wait(lk, [this] { return stop_ || requested_ > served_; });
        if (stop_) return;
        const uint64_t serves = requested_;
        std::string    err;
        const bool     ok = Compact(&err);
        if (stop_) return;
        if (!ok) {
            std::fprintf(stderr, "%s: compaction: %s\n", path_.c_str(), err.c_str());
            not_before_ = std::chrono::steady_clock::now() + kRetryAfter;
        }
        last_error_ = ok ? "" : err;
        served_     = serves;
        finished_.notify_all();
    }
}

// Called and left with the lock.
bool OrderedLogStore::Compact(std::string* err) {
    LogHeader header = header_;
    ++header.epoch;
    recording_ = true;
    mu_.unlock();
    const auto dir = persist::Directory::Of(path_);
    const int  fd  = dir.IsOpen(err) ? OpenNewFile(path_, err) : -1;
    NewLog     out(format_, fd);
    bool ok = fd >= 0 && out.Begin(header, err) && CopyLive(out, err);
    // The sync takes time, and more is committed meanwhile. What is left must be little, as
    // the last one is with the lock.
    for (int round = 0;; ++round) {
        ok = ok && out.Sync(err);
        mu_.lock_next();
        const bool little = pending_bytes_ <= kPartBytes || round == 10;
        const auto since  = TakePendingLocked();
        if (!ok || stop_ || broken_ || little) {
            ok = ok && !stop_ && !broken_ && out.Add(since, err) && out.Finish(err) && PutInPlace(fd, path_, err);
            break;
        }
        mu_.unlock();
        ok = out.Add(since, err);
    }
    recording_ = false;
    int done_with = fd;
    if (ok) {
        // Keep appending through the new file's own descriptor: no reopen that
        // could fail and leave us writing to the unlinked old log.
        done_with    = std::exchange(fd_, fd);
        log_bytes_   = out.size();
        header_      = header;
        mark_        = 0;
        next_number_ = out.next_number();
        // A crash may now bring the old log back. It has everything acknowledged so
        // far, but would not have what we append from here on.
        if (!dir.Sync(err)) {
            broken_ = true;
            ok      = false;
            std::fprintf(stderr, "%s: no more writes until a restart\n", path_.c_str());
        }
    } else {
        if (broken_ && err) *err = "the log is read-only after an earlier write error, until a restart";
        if (fd >= 0) ::unlink((path_ + kNewSuffix).c_str());
    }
    if (done_with >= 0) {
        mu_.unlock();
        ::close(done_with);  // the system frees a large file here
        mu_.lock_next();
    }
    return ok;
}

// Called and left without the lock. A commit during it is in the part that is copied after it,
// or in the batches that follow that part, or both.
bool OrderedLogStore::CopyLive(NewLog& to, std::string* err) {
    std::string last;
    for (bool first = true, more = true; more; first = false) {
        std::vector<Mutation> part;
        mu_.lock_next();
        if (stop_ || broken_) {
            mu_.unlock();
            return false;
        }
        auto        it    = first ? map_.begin() : map_.upper_bound(last);
        std::size_t bytes = 0;
        for (; it != map_.end() && bytes < kPartBytes && part.size() < kPartEntries; ++it) {
            part.push_back({Mutation::kPut, it->first, it->second});
            bytes += it->first.size() + it->second.size();
        }
        more              = it != map_.end();
        const bool behind = pending_bytes_ > kMaxPendingBytes / 2;
        const auto since  = TakePendingLocked();
        mu_.unlock();
        const auto start = std::chrono::steady_clock::now();
        if (!part.empty()) {
            last = part.back().key;
            if (!to.Add(part, err)) return false;
        }
        if (!to.Add(since, err)) return false;
        if (behind) continue;
        const auto took = std::chrono::steady_clock::now() - start;
        std::this_thread::sleep_for(std::min<std::chrono::nanoseconds>(took * kRestFactor, kMaxRest));
    }
    return true;
}

// Where the keys with this prefix end. A walk over them would take longer for each one.
OrderedLogStore::Map::const_iterator OrderedLogStore::EndOfPrefix(const std::string& prefix) const {
    std::string after = prefix;
    while (!after.empty() && after.back() == '\xff') after.pop_back();
    if (after.empty()) return map_.end();
    after.back() = static_cast<char>(static_cast<unsigned char>(after.back()) + 1);
    return map_.lower_bound(after);
}

bool OrderedLogStore::HoldsLocked(const Check& c) const {
    const auto it = map_.lower_bound(c.key);
    switch (c.kind) {
        case Check::kAbsent: return it == map_.end() || it->first != c.key;
        case Check::kEquals: return it != map_.end() && it->first == c.key && it->second == c.value;
        case Check::kNoneUnder: return it == map_.end() || !PrefixMatches(it->first, c.key);
    }
    return false;
}

// A commit that waits, and its answer.
struct OrderedLogStore::Request {
    const std::vector<Check>*    checks;
    const std::vector<Mutation>* batch;
    CommitResult                 result = CommitResult::kUnknown;
    std::string                  err{};
    bool                         depends = false;  // on a change of this group
    enum { kWaits, kLeads, kDone } state = kWaits;
    std::condition_variable      turn{};
};

// One after the other, each on top of those before it. They are in the map before they are on
// the disk, but the lock is held until then, so nobody sees them there.
void OrderedLogStore::CommitLocked(const std::vector<Request*>& group) {
    std::vector<const std::vector<Mutation>*> batches;
    std::vector<Mutation>                     undo;
    for (Request* r : group) {
        const bool holds = std::all_of(r->checks->begin(), r->checks->end(), [this](const Check& c) { return HoldsLocked(c); });
        r->result        = holds ? CommitResult::kDone : CommitResult::kConflict;
        if (holds && !r->batch->empty()) {
            ApplyToMapLocked(*r->batch, &undo);
            batches.push_back(r->batch);
        }
        r->depends = !batches.empty();
    }
    if (batches.empty()) return;
    std::string err;
    if (!AppendLocked(batches, &err)) {
        for (auto m = undo.rbegin(); m != undo.rend(); ++m) ApplyToMapLocked({*m});
        for (Request* r : group) {
            if (!r->depends) continue;
            r->result = CommitResult::kUnknown;
            r->err    = err;
        }
        return;
    }
    if (recording_) {
        for (const auto* b : batches) {
            pending_.push_back(*b);
            pending_bytes_ += BytesOf(*b);
        }
    }
    const std::size_t live = live_bytes_ + map_.size() * kEntryBytes;
    const std::size_t used = log_bytes_ - (format_ == LogFormat::kV1 ? 0 : kFirstRecordV2);
    if (fd_ >= 0 && requested_ == served_ && used > std::max(compact_min_bytes_, 2 * live) &&
        std::chrono::steady_clock::now() >= not_before_) {
        ++requested_;
        wake_.notify_one();
    }
}

CommitResult OrderedLogStore::Commit(const std::vector<Check>& checks, const std::vector<Mutation>& batch,
                                     std::string* err) {
    Request mine{.checks = &checks, .batch = &batch};
    {
        std::unique_lock<std::mutex> q(queue_mu_);
        queue_.push_back(&mine);
        if (leading_) {
            mine.turn.wait(q, [&] { return mine.state != Request::kWaits; });
        } else {
            leading_ = true;
        }
    }
    if (mine.state != Request::kDone) LeadCommits();  // it is the first in the queue
    if (err && mine.result == CommitResult::kUnknown) *err = mine.err;
    return mine.result;
}

// Without memory for this the process has to end: the others would wait for ever, and what is
// in the map may not be in the log.
void OrderedLogStore::LeadCommits() noexcept {
    std::vector<Request*>      group;
    std::unique_lock<TurnLock> lk(mu_);
    WaitForRoom(lk);
    {
        std::lock_guard<std::mutex> q(queue_mu_);
        for (std::size_t bytes = 0; !queue_.empty() && bytes < kMaxGroupBytes; queue_.pop_front()) {
            group.push_back(queue_.front());
            bytes += BytesOf(*queue_.front()->batch);
        }
    }
    CommitLocked(group);
    lk.unlock();
    std::lock_guard<std::mutex> q(queue_mu_);
    // Each of them is gone as soon as its thread goes on, so with the lock.
    for (Request* r : group) {
        r->state = Request::kDone;
        r->turn.notify_one();
    }
    leading_ = !queue_.empty();
    if (leading_) {
        queue_.front()->state = Request::kLeads;
        queue_.front()->turn.notify_one();
    }
}

std::optional<std::string> OrderedLogStore::Get(const std::string& key) const {
    std::lock_guard<TurnLock> lk(mu_);
    auto it = map_.find(key);
    if (it == map_.end()) return std::nullopt;
    return it->second;
}

std::vector<KV> OrderedLogStore::Scan(const ScanOptions& o, bool* has_more) const {
    std::lock_guard<TurnLock> lk(mu_);
    std::vector<KV> out;
    bool more         = false;
    std::size_t bytes = 0;
    auto take = [&](const Map::const_iterator& it) {
        const std::size_t n = it->first.size() + it->second.size();
        if ((o.limit != 0 && out.size() >= o.limit) ||
            (o.max_bytes != 0 && !out.empty() && bytes + n > o.max_bytes)) {
            more = true;
            return false;
        }
        out.push_back({it->first, o.keys_only ? std::string() : it->second});
        bytes += n;
        return true;
    };
    if (!o.reverse) {
        auto it = o.start_after.empty() || o.start_after < o.prefix
                      ? map_.lower_bound(o.prefix)
                      : map_.upper_bound(o.start_after);
        for (; it != map_.end() && PrefixMatches(it->first, o.prefix); ++it) {
            if (!o.end_before.empty() && it->first >= o.end_before) break;
            if (!take(it)) break;
        }
    } else {
        // Position just past the last candidate, then walk down.
        auto it = EndOfPrefix(o.prefix);
        if (!o.end_before.empty()) {
            // Use whichever bound is lower in key order (end() is highest).
            auto eb = map_.lower_bound(o.end_before);
            if (it == map_.end() || (eb != map_.end() && eb->first < it->first)) it = eb;
        }
        while (it != map_.begin()) {
            --it;
            if (!PrefixMatches(it->first, o.prefix)) break;
            if (!o.start_after.empty() && it->first <= o.start_after) break;
            if (!take(it)) break;
        }
    }
    if (has_more) *has_more = more;
    return out;
}

std::size_t OrderedLogStore::DeletePrefix(const std::string& prefix, std::string* err) {
    static const std::vector<Check> kNoChecks;
    std::unique_lock<TurnLock> lk(mu_);
    WaitForRoom(lk);
    std::vector<Mutation> batch;
    for (auto it = map_.lower_bound(prefix); it != map_.end() && PrefixMatches(it->first, prefix);
         ++it) {
        batch.push_back({Mutation::kDel, it->first, {}});
    }
    Request mine{.checks = &kNoChecks, .batch = &batch};
    CommitLocked({&mine});
    if (mine.result == CommitResult::kDone) return batch.size();
    if (err) *err = mine.err;
    return 0;
}

std::size_t OrderedLogStore::LiveBytes() const {
    std::lock_guard<TurnLock> lk(mu_);
    return live_bytes_;
}

std::size_t OrderedLogStore::LogBytes() const {
    std::lock_guard<TurnLock> lk(mu_);
    return log_bytes_;
}

}  // namespace kvcache::node::session
