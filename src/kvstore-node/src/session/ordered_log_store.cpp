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

#include "persist/append_record.h"
#include "persist/directory.h"
#include "persist/read_file.h"
#include "persist/torn_tail.h"
#include "session/log_format.h"

namespace kvcache::node::session {

namespace {

constexpr char kNewSuffix[] = ".compact";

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
    if (off < buf.size()) {
        persist::WarnTornTail(path, off, buf.size());
        if (::ftruncate(s->fd_, static_cast<off_t>(off)) != 0) {
            if (err) *err = std::string("ftruncate: ") + std::strerror(errno);
            return nullptr;
        }
        ::fsync(s->fd_);
    }
    s->log_bytes_   = off;
    s->header_      = log->header();
    s->next_number_ = log->next_number();
    if (::lseek(s->fd_, static_cast<off_t>(off), SEEK_SET) < 0) {
        if (err) *err = std::string("lseek: ") + std::strerror(errno);
        return nullptr;
    }
    return s;
}

OrderedLogStore::~OrderedLogStore() {
    if (fd_ >= 0) ::close(fd_);
}

void OrderedLogStore::ApplyToMapLocked(const std::vector<Mutation>& batch) {
    for (const auto& m : batch) {
        auto it = map_.find(m.key);
        if (it != map_.end()) {
            live_bytes_ -= it->first.size() + it->second.size();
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

bool OrderedLogStore::AppendLocked(const std::vector<Mutation>& batch, std::string* err) {
    if (fd_ < 0) return true;
    const std::string rec = EncodeBatch(format_, next_number_, batch, log_bytes_);
    if (!persist::AppendRecord(fd_, rec.data(), rec.size(), ::fsync, &broken_, err)) return false;
    log_bytes_ += rec.size();
    ++next_number_;
    return true;
}

bool OrderedLogStore::MaybeCompactLocked(std::string* err) {
    if (fd_ < 0) return true;
    if (log_bytes_ <= std::max(compact_min_bytes_, 2 * live_bytes_)) return true;

    const auto dir = persist::Directory::Of(path_);
    if (!dir.IsOpen(err)) return false;
    const int tfd = OpenNewFile(path_, err);
    if (tfd < 0) return false;
    std::size_t written = 0;
    bool ok = true;
    const auto write = [&](const std::string& bytes) {
        ok = ok && WriteAll(tfd, bytes.data(), bytes.size(), err);
        written += bytes.size();
    };
    LogHeader header = header_;
    ++header.epoch;
    uint64_t number = 1;
    if (format_ == LogFormat::kV2) write(EncodeFileHeader(header));
    std::vector<Mutation> chunk;
    std::size_t chunk_bytes = 0;
    auto flush = [&]() {
        write(EncodeBatch(format_, number++, chunk, written));
        chunk.clear();
        chunk_bytes = 0;
    };
    for (const auto& [k, v] : map_) {
        chunk.push_back({Mutation::kPut, k, v});
        chunk_bytes += k.size() + v.size();
        if (chunk_bytes >= (1u << 20)) flush();
    }
    if (!chunk.empty()) flush();
    // An empty record at the end. A bad last record can be an append that did
    // not finish; this way none of the records above is ever the last.
    flush();
    if (!ok || !PutInPlace(tfd, path_, err)) {
        ::unlink((path_ + kNewSuffix).c_str());
        ::close(tfd);
        return false;
    }
    // Keep appending through the compacted file's own descriptor: no reopen
    // that could fail and leave us writing to the unlinked old log.
    ::close(fd_);
    fd_          = tfd;
    log_bytes_   = written;
    header_      = header;
    next_number_ = number;
    ::lseek(fd_, static_cast<off_t>(log_bytes_), SEEK_SET);
    // A crash may now bring the old log back. It has everything acknowledged so
    // far, but would not have what we append from here on.
    std::string serr;
    if (!dir.Sync(&serr)) {
        broken_ = true;
        std::fprintf(stderr, "%s: no more writes until a restart: %s\n", path_.c_str(), serr.c_str());
        if (err) *err = serr;
        return false;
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

bool OrderedLogStore::CommitLocked(const std::vector<Mutation>& batch, std::string* err) {
    if (batch.empty()) return true;
    if (!AppendLocked(batch, err)) return false;
    ApplyToMapLocked(batch);
    // A failed compaction leaves the longer but valid log in place.
    std::string cerr;
    MaybeCompactLocked(&cerr);
    return true;
}

CommitResult OrderedLogStore::Commit(const std::vector<Check>& checks, const std::vector<Mutation>& batch,
                                     std::string* err) {
    std::lock_guard<std::mutex> lk(mu_);
    for (const auto& c : checks) {
        if (!HoldsLocked(c)) return CommitResult::kConflict;
    }
    return CommitLocked(batch, err) ? CommitResult::kDone : CommitResult::kUnknown;
}

std::optional<std::string> OrderedLogStore::Get(const std::string& key) const {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = map_.find(key);
    if (it == map_.end()) return std::nullopt;
    return it->second;
}

std::vector<KV> OrderedLogStore::Scan(const ScanOptions& o, bool* has_more) const {
    std::lock_guard<std::mutex> lk(mu_);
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
        out.push_back({it->first, it->second});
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
    std::lock_guard<std::mutex> lk(mu_);
    std::vector<Mutation> batch;
    for (auto it = map_.lower_bound(prefix); it != map_.end() && PrefixMatches(it->first, prefix);
         ++it) {
        batch.push_back({Mutation::kDel, it->first, {}});
    }
    return CommitLocked(batch, err) ? batch.size() : 0;
}

std::size_t OrderedLogStore::LiveBytes() const {
    std::lock_guard<std::mutex> lk(mu_);
    return live_bytes_;
}

std::size_t OrderedLogStore::LogBytes() const {
    std::lock_guard<std::mutex> lk(mu_);
    return log_bytes_;
}

}  // namespace kvcache::node::session
