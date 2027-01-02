// BlobStore — see blob_store.h.
#include "session/blob_store.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <functional>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "b3_facade.h"
#include "persist/directory.h"
#include "session/random_id.h"

namespace kvcache::node::session {

namespace {

namespace fs = std::filesystem;

constexpr char        kTmpPrefix[] = ".tmp-";
constexpr std::size_t kChunk       = 1u << 20;

std::string Errno(const std::string& what) { return what + ": " + std::strerror(errno); }

std::span<const uint8_t> Bytes(const char* p, std::size_t n) { return {reinterpret_cast<const uint8_t*>(p), n}; }

std::string Key(const std::string& tenant, const std::string& name) {
    std::string    k;
    const uint32_t n = static_cast<uint32_t>(tenant.size());
    k.append(reinterpret_cast<const char*>(&n), sizeof(n));
    k.append(tenant);
    k.append(name);
    return k;
}

std::string FileName(const std::string& key) {
    static constexpr char kHex[] = "0123456789abcdef";
    std::string           hex;
    for (const uint8_t b : hash::Blake3_256(Bytes(key.data(), key.size()))) {
        hex.push_back(kHex[b >> 4]);
        hex.push_back(kHex[b & 15]);
    }
    return hex;
}
bool IsFileName(const std::string& s) {
    return s.size() == 64 && s.find_first_not_of("0123456789abcdef") == std::string::npos;
}
std::string Path(const std::string& dir, const std::string& key) { return (fs::path(dir) / FileName(key)).string(); }

class Fd {
   public:
    Fd() = default;
    explicit Fd(int fd) : fd_(fd) {}
    ~Fd() { Close(); }
    Fd(Fd&& o) noexcept : fd_(std::exchange(o.fd_, -1)) {}
    Fd& operator=(Fd&& o) noexcept {
        if (this != &o) {
            Close();
            fd_ = std::exchange(o.fd_, -1);
        }
        return *this;
    }
    int  get() const { return fd_; }
    bool ok() const { return fd_ >= 0; }
    void Close() {
        if (fd_ >= 0) ::close(fd_);
        fd_ = -1;
    }

   private:
    int fd_ = -1;
};

// The file of a blob, and what it says about itself.
struct OpenBlob {
    Fd          fd;
    std::string path;
    BlobTail    tail;  // of a V1 blob only the size
    bool        v1 = false;

    BlobInfo Info() const { return {tail.size, tail.version, !v1}; }
};

BlobResult OpenFile(const std::string& path, bool v1, OpenBlob* b, std::string* err) {
    b->path = path;
    b->v1   = v1;
    b->tail = {};
    b->fd   = Fd(::open(path.c_str(), O_RDONLY | O_CLOEXEC));
    if (!b->fd.ok()) {
        if (errno == ENOENT) return BlobResult::kNotFound;
        return *err = Errno("open " + path), BlobResult::kError;
    }
    if (v1) {
        struct stat st {};
        if (::fstat(b->fd.get(), &st) != 0) return *err = Errno("stat " + path), BlobResult::kError;
        b->tail.size = static_cast<uint64_t>(st.st_size);
        return BlobResult::kDone;
    }
    const auto r = ReadBlobTail(b->fd.get(), &b->tail, err);
    if (r != BlobResult::kDone) *err = path + ": " + *err;
    return r;
}

// kNotFound, kDamaged and kError leave *b without use.
BlobResult OpenCurrent(const std::string& dir, const std::string& old_dir, bool v1, const std::string& tenant,
                       const std::string& name, OpenBlob* b, std::string* err) {
    const std::string key = Key(tenant, name);
    auto              r   = OpenFile(Path(dir, key), v1, b, err);
    if (r == BlobResult::kNotFound && !old_dir.empty()) {
        r = OpenFile(Path(old_dir, key), /*v1=*/true, b, err);
        // An overwrite can have made the new file and deleted the old one in between.
        if (r == BlobResult::kNotFound) r = OpenFile(Path(dir, key), v1, b, err);
    }
    if (r == BlobResult::kDone && !b->v1 && (b->tail.tenant != tenant || b->tail.name != name)) {
        return *err = b->path + ": this is the file of another blob", BlobResult::kDamaged;
    }
    return r;
}

void RemoveTempFiles(const std::string& dir) {
    std::error_code ec;
    for (const auto& e : fs::directory_iterator(dir, ec)) {
        if (e.path().filename().string().rfind(kTmpPrefix, 0) == 0) fs::remove(e.path(), ec);
    }
}

}  // namespace

// ---- Writers ---------------------------------------------------------------

// What both have in common: limits, checksum, and the answer if the blob is not the expected one.
class BlobWriter : public BlobStore::Writer {
   public:
    bool Write(const char* data, std::size_t n, std::string* err) final {
        if (closed_) return Fail("writer is closed", err);
        if (tail_.size + n > BlobStore::kMaxBlobBytes) return Fail("blob exceeds the 4 GiB limit", err);
        if (v2_) hasher_.Update(Bytes(data, n));
        tail_.size += n;
        return Put(data, n, err) || (closed_ = true, false);
    }
    CommitResult Commit(std::string* err) final {
        if (closed_) return Fail("writer is closed", err), CommitResult::kUnknown;
        closed_ = true;
        if (v2_) tail_.digest = hasher_.Finalize256();
        if (!Finish(err)) return CommitResult::kUnknown;
        const std::lock_guard<std::mutex> lk(store_->StripeFor(key_));
        const auto                        may = store_->MayReplace(tail_, expect_, err);
        return may == CommitResult::kDone ? Publish(err) : may;
    }

   protected:
    BlobWriter(BlobStore* store, bool v2, BlobTail tail, Expect expect)
        : store_(store), v2_(v2), key_(Key(tail.tenant, tail.name)), tail_(std::move(tail)), expect_(std::move(expect)) {}

    virtual bool         Put(const char* data, std::size_t n, std::string* err) = 0;
    virtual bool         Finish(std::string* err)  = 0;  // nothing is left but to give it the name
    virtual CommitResult Publish(std::string* err) = 0;

    BlobStore* const  store_;
    const bool        v2_;
    const std::string key_;
    BlobTail          tail_;

   private:
    bool Fail(const char* why, std::string* err) {
        closed_ = true;
        if (err) *err = why;
        return false;
    }

    const Expect expect_;
    hash::Hasher hasher_;
    bool         closed_ = false;
};

class DiskWriter final : public BlobWriter {
   public:
    DiskWriter(BlobStore* store, bool v2, BlobTail tail, Expect expect, Fd fd, std::string tmp)
        : BlobWriter(store, v2, std::move(tail), std::move(expect)), fd_(std::move(fd)), tmp_(std::move(tmp)) {}
    ~DiskWriter() override {
        fd_.Close();
        if (!renamed_) ::unlink(tmp_.c_str());
    }

   private:
    bool Put(const char* data, std::size_t n, std::string* err) override {
        while (n > 0) {
            const ssize_t w = ::write(fd_.get(), data, n);
            if (w < 0) {
                if (errno == EINTR) continue;
                if (err) *err = Errno("write");
                return false;
            }
            data += w;
            n -= static_cast<std::size_t>(w);
        }
        return true;
    }
    bool Finish(std::string* err) override {
        if (v2_) {
            const std::string tail = EncodeBlobTail(tail_);
            if (!Put(tail.data(), tail.size(), err)) return false;
        }
        if (::fsync(fd_.get()) != 0) {
            if (err) *err = Errno("fsync");
            return false;
        }
        fd_.Close();
        return true;
    }
    CommitResult Publish(std::string* err) override {
        const persist::Directory dir(store_->dir_);
        if (!dir.IsOpen(err)) return CommitResult::kUnknown;
        if (::rename(tmp_.c_str(), Path(store_->dir_, key_).c_str()) != 0) {
            if (err) *err = Errno("rename");
            return CommitResult::kUnknown;
        }
        renamed_ = true;
        if (!dir.Sync(err)) return CommitResult::kUnknown;
        store_->RemoveOldFile(key_);
        return CommitResult::kDone;
    }
    Fd                fd_;
    const std::string tmp_;
    bool              renamed_ = false;
};

class MemWriter final : public BlobWriter {
   public:
    MemWriter(BlobStore* store, bool v2, BlobTail tail, Expect expect)
        : BlobWriter(store, v2, std::move(tail), std::move(expect)) {}

   private:
    bool Put(const char* data, std::size_t n, std::string*) override { return buf_.append(data, n), true; }
    bool Finish(std::string*) override { return true; }
    CommitResult Publish(std::string*) override {
        auto                              data = std::make_shared<const std::string>(std::move(buf_));
        const std::lock_guard<std::mutex> lk(store_->mem_mu_);
        store_->mem_[key_] = {std::move(data), tail_};
        return CommitResult::kDone;
    }

    std::string buf_;
};

// ---- The store -------------------------------------------------------------

std::unique_ptr<BlobStore> BlobStore::Open(const std::string& state_dir, LogFormat format, std::string* err,
                                           DeletedNames* deleted) {
    std::unique_ptr<BlobStore> s(new BlobStore());
    s->format_  = format;
    s->deleted_ = deleted;
    if (state_dir.empty()) return s;
    const bool        v2  = format == LogFormat::kV2;
    const std::string dir = (fs::path(state_dir) / (v2 ? "blobs2" : "blobs")).string();
    const std::string old = (fs::path(state_dir) / "blobs").string();
    std::error_code   ec;
    fs::create_directories(dir, ec);
    if (ec) {
        if (err) *err = "create " + dir + ": " + ec.message();
        return nullptr;
    }
    if (!persist::Directory::Of(dir).Sync(err)) return nullptr;
    s->dir_ = dir;
    if (v2 && fs::exists(old, ec)) s->old_dir_ = old;
    if (ec) {
        if (err) *err = old + ": " + ec.message();
        return nullptr;
    }
    // What a crash left behind.
    RemoveTempFiles(s->dir_);
    if (!s->old_dir_.empty()) RemoveTempFiles(s->old_dir_);
    return s;
}

std::mutex& BlobStore::StripeFor(const std::string& key) const {
    return stripes_[std::hash<std::string>{}(key) % stripes_.size()];
}

std::unique_ptr<BlobStore::Writer> BlobStore::Create(const std::string& tenant, const std::string& name,
                                                     const std::string& version, const Expect& expect,
                                                     std::string* err) {
    const bool v2 = format_ == LogFormat::kV2;
    BlobTail   tail;
    tail.tenant = tenant;
    tail.name   = name;
    if (v2) {
        tail.version = version.empty() ? RandomId() : version;
        if (tenant.size() + name.size() + tail.version.size() > kMaxNameBytes) {
            if (err) *err = "the name of the blob is too long";
            return nullptr;
        }
    }
    if (dir_.empty()) return std::make_unique<MemWriter>(this, v2, std::move(tail), expect);
    static std::atomic<uint64_t> seq{0};
    const std::string tmp = (fs::path(dir_) / (kTmpPrefix + std::to_string(seq.fetch_add(1)) + "-" + RandomId())).string();
    Fd fd(::open(tmp.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600));
    if (!fd.ok()) {
        if (err) *err = Errno("open " + tmp);
        return nullptr;
    }
    return std::make_unique<DiskWriter>(this, v2, std::move(tail), expect, std::move(fd), tmp);
}

// Only the new one counts from here on, and a delete takes the old one first. So it
// does no harm if the old one stays.
void BlobStore::RemoveOldFile(const std::string& key) const {
    if (old_dir_.empty()) return;
    const std::string old = Path(old_dir_, key);
    std::string       why;
    if (::unlink(old.c_str()) == 0) {
        if (persist::Directory(old_dir_).Sync(&why)) return;
    } else {
        if (errno == ENOENT) return;
        why = Errno("unlink");
    }
    std::fprintf(stderr, "%s: a new blob has replaced it, but it may stay: %s\n", old.c_str(), why.c_str());
}

BlobResult BlobStore::Current(const std::string& tenant, const std::string& name, BlobTail* tail,
                              std::string* err) const {
    if (dir_.empty()) {
        const std::lock_guard<std::mutex> lk(mem_mu_);
        const auto                        it = mem_.find(Key(tenant, name));
        if (it == mem_.end()) return BlobResult::kNotFound;
        *tail = it->second.tail;
        return BlobResult::kDone;
    }
    OpenBlob   b;
    const auto r = OpenCurrent(dir_, old_dir_, format_ == LogFormat::kV1, tenant, name, &b, err);
    *tail        = std::move(b.tail);
    return r;
}

// For what was found. "There is a damaged blob" is not "there is none", and its version is unknown.
CommitResult BlobStore::Holds(const Expect& e, const BlobTail& now, BlobResult found, const std::string& tenant,
                              const std::string& name, std::string* err) const {
    bool holds = false;
    switch (e.kind) {
        case Expect::kAny: holds = true; break;
        case Expect::kAbsent: holds = found == BlobResult::kNotFound; break;
        case Expect::kAbsentSince:
            if (found == BlobResult::kNotFound && deleted_) return deleted_->FreeSince(tenant, name, e.count, err);
            break;
        case Expect::kVersion: holds = found == BlobResult::kDone && !now.version.empty() && now.version == e.version; break;
    }
    return holds ? CommitResult::kDone : CommitResult::kConflict;
}

CommitResult BlobStore::MayReplace(const BlobTail& by, const Expect& expect, std::string* err) const {
    BlobTail    now;
    std::string why;
    const auto  found = Current(by.tenant, by.name, &now, &why);
    // An earlier try of this upload got through. Its name is written again: that try may have
    // failed before it was safe, and the file may be damaged since.
    if (found == BlobResult::kDone && !by.version.empty() && now.version == by.version) {
        if (now.size == by.size && now.digest == by.digest) return CommitResult::kDone;
        if (err) *err = "there is version " + by.version + " of this blob with other content";
        return CommitResult::kConflict;
    }
    if (found == BlobResult::kError && expect.kind != Expect::kAny) {
        if (err) *err = why;
        return CommitResult::kUnknown;
    }
    const auto may = Holds(expect, now, found, by.tenant, by.name, &why);
    if (may == CommitResult::kUnknown && err) *err = why;
    return may;
}

BlobResult BlobStore::Stat(const std::string& tenant, const std::string& name, BlobInfo* info, std::string* err) const {
    std::string mine;
    if (!err) err = &mine;
    BlobTail tail;
    if (dir_.empty()) {
        const auto r = Current(tenant, name, &tail, err);
        *info        = {tail.size, tail.version, format_ == LogFormat::kV2};
        return r;
    }
    OpenBlob   b;
    const auto r = OpenCurrent(dir_, old_dir_, format_ == LogFormat::kV1, tenant, name, &b, err);
    *info        = b.Info();
    return r;
}

BlobResult BlobStore::Read(const std::string& tenant, const std::string& name, BlobInfo* info,
                           const std::function<bool(const char*, std::size_t)>& sink, std::string* err) const {
    std::string mine;
    if (!err) err = &mine;
    const auto stopped = [&] { return *err = "read cancelled", BlobResult::kStopped; };
    if (dir_.empty()) {
        MemBlob b;
        {
            const std::lock_guard<std::mutex> lk(mem_mu_);
            const auto                        it = mem_.find(Key(tenant, name));
            if (it == mem_.end()) return BlobResult::kNotFound;
            b = it->second;
        }
        *info = {b.tail.size, b.tail.version, format_ == LogFormat::kV2};
        for (std::size_t off = 0; off < b.data->size(); off += kChunk) {
            if (!sink(b.data->data() + off, std::min(kChunk, b.data->size() - off))) return stopped();
        }
        return BlobResult::kDone;
    }
    OpenBlob b;
    if (const auto r = OpenCurrent(dir_, old_dir_, format_ == LogFormat::kV1, tenant, name, &b, err);
        r != BlobResult::kDone) {
        return r;
    }
    *info = b.Info();
    hash::Hasher hasher;
    std::string  buf(static_cast<std::size_t>(std::min<uint64_t>(kChunk, std::max<uint64_t>(b.tail.size, 1))), '\0');
    for (uint64_t left = b.tail.size; left > 0;) {
        const ssize_t n = ::read(b.fd.get(), buf.data(), static_cast<std::size_t>(std::min<uint64_t>(buf.size(), left)));
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) return *err = Errno("read " + b.path), BlobResult::kError;
        if (n == 0) return *err = b.path + ": the file ends too early", BlobResult::kDamaged;
        if (!b.v1) hasher.Update(Bytes(buf.data(), static_cast<std::size_t>(n)));
        if (!sink(buf.data(), static_cast<std::size_t>(n))) return stopped();
        left -= static_cast<uint64_t>(n);
    }
    if (!b.v1 && hasher.Finalize256() != b.tail.digest) {
        return *err = b.path + ": the content is not what was written", BlobResult::kDamaged;
    }
    return BlobResult::kDone;
}

CommitResult BlobStore::Delete(const std::string& tenant, const std::string& name, const Expect& expect, bool* existed,
                               std::string* err) {
    std::string mine;
    if (!err) err = &mine;
    *existed              = false;
    const std::string key = Key(tenant, name);
    const std::lock_guard<std::mutex> lk(StripeFor(key));
    BlobTail    now;
    std::string why;
    const auto  found = Current(tenant, name, &now, &why);
    if (expect.kind != Expect::kAny && found != BlobResult::kNotFound) {
        if (found == BlobResult::kError) return *err = why, CommitResult::kUnknown;
        if (const auto may = Holds(expect, now, found, tenant, name, err); may != CommitResult::kDone) return may;
    }
    // Before the blob goes. If it stays after all, a late upload is refused without need.
    const auto note = [&] {
        return !deleted_ || found == BlobResult::kNotFound || deleted_->Add(tenant, name, err) == CommitResult::kDone;
    };
    if (dir_.empty()) {
        if (!note()) return CommitResult::kUnknown;
        const std::lock_guard<std::mutex> mem(mem_mu_);
        *existed = mem_.erase(key) > 0;
        return CommitResult::kDone;
    }
    // Both directories first: one that cannot be opened stops the delete before it begins.
    const persist::Directory          dir(dir_);
    std::optional<persist::Directory> old;
    if (!old_dir_.empty()) old.emplace(old_dir_);
    if (!dir.IsOpen(err) || (old && !old->IsOpen(err)) || !note()) return CommitResult::kUnknown;
    const auto remove = [&](const std::string& from, const persist::Directory& d) {
        if (::unlink(Path(from, key).c_str()) == 0) {
            *existed = true;
        } else if (errno != ENOENT) {
            return *err = Errno("unlink"), false;
        }
        // Also when there was no file: an earlier delete may have failed here.
        return d.Sync(err);
    };
    if (old && !remove(old_dir_, *old)) return CommitResult::kUnknown;
    return remove(dir_, dir) ? CommitResult::kDone : CommitResult::kUnknown;
}

OldBlobs BlobStore::NameOldBlobs(const std::vector<std::pair<std::string, std::string>>& names) {
    OldBlobs out;
    for (const auto& [tenant, name] : names) {
        std::string why;
        BlobInfo    info;
        auto        r = Stat(tenant, name, &info, &why);
        if (r == BlobResult::kNotFound) {
            ++out.missing;
            continue;
        }
        if (r == BlobResult::kDone && !info.checked) {
            std::string not_written;
            const auto  w = Create(tenant, name, "", Expect{}, &not_written);
            r             = Read(tenant, name, &info,
                                 [&](const char* p, std::size_t n) { return w && w->Write(p, n, &not_written); }, &why);
            if (!not_written.empty()) why = not_written;
            if (r == BlobResult::kDone && (!w || w->Commit(&why) != CommitResult::kDone)) r = BlobResult::kError;
        } else if (r == BlobResult::kDone) {
            RemoveOldFile(Key(tenant, name));
        }
        if (r == BlobResult::kDone) {
            ++out.checked;
        } else if (out.failed++ == 0) {
            out.why = why;
        }
    }
    std::error_code ec;
    if (!old_dir_.empty()) {
        for (const auto& e : fs::directory_iterator(old_dir_, ec)) out.left += IsFileName(e.path().filename().string());
    }
    return out;
}

bool BlobStore::ForEach(const std::string& tenant, const std::function<void(const std::string&, const BlobInfo&)>& fn,
                        std::string* err) const {
    if (format_ == LogFormat::kV1) {
        if (err) *err = "blobs of the old format do not tell whose they are";
        return false;
    }
    std::vector<std::pair<std::string, BlobInfo>> found;
    std::size_t                                   unread = 0;
    std::string                                   first;
    const auto cannot_read = [&](const std::string& why) {
        if (unread++ == 0) first = why;
    };
    if (dir_.empty()) {
        const std::lock_guard<std::mutex> lk(mem_mu_);
        for (const auto& [key, b] : mem_) {
            if (b.tail.tenant == tenant) found.emplace_back(b.tail.name, BlobInfo{b.tail.size, b.tail.version, true});
        }
    } else {
        std::error_code ec;
        fs::directory_iterator it(dir_, ec);
        for (; !ec && it != fs::directory_iterator(); it.increment(ec)) {
            const std::string file = it->path().filename().string();
            if (!IsFileName(file)) continue;
            OpenBlob    b;
            std::string why;
            const auto  r = OpenFile(it->path().string(), /*v1=*/false, &b, &why);
            if (r == BlobResult::kNotFound) continue;  // deleted since
            if (r != BlobResult::kDone) {
                cannot_read(why);
            } else if (FileName(Key(b.tail.tenant, b.tail.name)) != file) {
                cannot_read(b.path + ": this is the file of another blob");
            } else if (b.tail.tenant == tenant) {
                found.emplace_back(b.tail.name, b.Info());
            }
        }
        if (ec) cannot_read(dir_ + ": " + ec.message());
    }
    for (const auto& [name, info] : found) fn(name, info);
    if (unread == 0) return true;
    if (err) *err = std::to_string(unread) + " cannot be read, the first one: " + first;
    return false;
}

}  // namespace kvcache::node::session
