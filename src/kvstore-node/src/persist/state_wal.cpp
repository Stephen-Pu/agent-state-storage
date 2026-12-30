#include "persist/state_wal.h"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstring>

#include "persist/append_record.h"
#include "persist/directory.h"
#include "persist/read_file.h"
#include "persist/torn_tail.h"

namespace kvcache::node::persist {
namespace {

// CRC32 (IEEE 802.3), software fallback — local copy of the helper in
// prefix/art_wal.cpp. Kept local to keep this unit self-contained; a shared
// checksum header is a future consolidation, out of scope for this slice.
uint32_t Crc32(const uint8_t* p, std::size_t n) {
    static uint32_t table[256];
    static bool inited = false;
    if (!inited) {
        for (uint32_t i = 0; i < 256; ++i) {
            uint32_t c = i;
            for (int k = 0; k < 8; ++k) c = (c >> 1) ^ (0xEDB88320u & -(c & 1));
            table[i] = c;
        }
        inited = true;
    }
    uint32_t c = 0xFFFFFFFFu;
    for (std::size_t i = 0; i < n; ++i)
        c = table[(c ^ p[i]) & 0xFF] ^ (c >> 8);
    return c ^ 0xFFFFFFFFu;
}

constexpr uint8_t  kOpPut     = 1;
constexpr std::size_t kKeyLen = 16;
constexpr std::size_t kIdLen  = sizeof(common::StateIdentity);  // 128
constexpr std::size_t kMinRecord = 4 + 1 + kKeyLen + kIdLen + 4 + 4;  // empty blob

// Little-endian append helpers.
void PutU32(std::vector<uint8_t>& b, uint32_t v) {
    b.push_back(static_cast<uint8_t>(v & 0xff));
    b.push_back(static_cast<uint8_t>((v >> 8) & 0xff));
    b.push_back(static_cast<uint8_t>((v >> 16) & 0xff));
    b.push_back(static_cast<uint8_t>((v >> 24) & 0xff));
}
uint32_t GetU32(const uint8_t* p) {
    return static_cast<uint32_t>(p[0]) | (static_cast<uint32_t>(p[1]) << 8) |
           (static_cast<uint32_t>(p[2]) << 16) | (static_cast<uint32_t>(p[3]) << 24);
}

}  // namespace

std::unique_ptr<StateWal> StateWal::Open(const std::string& path, std::string* err) {
    auto self = std::unique_ptr<StateWal>(new StateWal());

    // Replay existing records first (read-only pass over the whole file).
    int rfd = ::open(path.c_str(), O_RDONLY);
    if (rfd >= 0) {
        std::vector<uint8_t> buf;
        // Read the whole file into memory (v0 — bounded-memory replay deferred).
        const bool read_ok = ReadWholeFile(rfd, path, &buf, err);
        ::close(rfd);
        if (!read_ok) return nullptr;

        std::size_t off = 0;  // past the last fully-valid record
        while (buf.size() - off >= kMinRecord) {
            const std::size_t remaining = buf.size() - off;
            const uint32_t rec_len = GetU32(buf.data() + off);
            const uint8_t* body    = buf.data() + off + 4;           // [op .. blob]
            const uint8_t* kp      = body + 1;
            const uint8_t* blob    = kp + kKeyLen + kIdLen + 4;
            // The checksum does not cover rec_len, but a PUT has the length of
            // its blob, so a damaged rec_len does not make it unreadable.
            const std::size_t want_len =
                body[0] == kOpPut ? kMinRecord + GetU32(blob - 4) : std::size_t{rec_len};
            if (want_len < kMinRecord || want_len > remaining ||
                Crc32(body, want_len - 8) != GetU32(body + want_len - 8)) {
                const bool cut_short =
                    body[0] == kOpPut && want_len == rec_len && want_len > remaining;
                if (!IsTornTail(buf, off, rec_len, kMinRecord, cut_short)) {
                    if (err) *err = DamagedLog(path, off, rec_len, buf.size());
                    return nullptr;
                }
                break;
            }
            if (rec_len != want_len) {
                std::fprintf(stderr, "%s: the record at offset %zu has a damaged length; its content is intact\n",
                             path.c_str(), off);
            }
            if (body[0] == kOpPut) {
                tier::DramKey key{};
                std::memcpy(key.bytes.data(), kp, kKeyLen);
                self->map_[key].assign(blob, blob + (want_len - kMinRecord));
            }
            off += want_len;
        }
        // Truncate any torn tail so future appends start from a clean boundary.
        if (off < buf.size()) {
            WarnTornTail(path, off, buf.size());
            if (::truncate(path.c_str(), static_cast<off_t>(off)) != 0) {
                if (err) *err = std::string("state_wal truncate torn tail: ") + std::strerror(errno);
                return nullptr;
            }
        }
    } else if (errno != ENOENT) {
        if (err) *err = std::string("state_wal open(read) ") + path + ": " + std::strerror(errno);
        return nullptr;
    }

    // Open the append fd for subsequent writes.
    self->fd_ = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (self->fd_ < 0) {
        if (err) *err = std::string("state_wal open(append) ") + path + ": " + std::strerror(errno);
        return nullptr;
    }
    // Without this a crash can remove a new log with all that is acknowledged.
    if (!Directory::Of(path).Sync(err)) return nullptr;
    return self;
}

StateWal::~StateWal() {
    if (fd_ >= 0) ::close(fd_);
}

// On a failed write/fsync below, Append returns false without touching the
// in-memory map — the caller must treat the entry as not persisted.
// AppendRecord cuts the failed record off the file, so later appends stay
// readable. A crash right after an fsync failure can still leave that record
// on disk (the cut itself is not synced), so Open() may replay it.
bool StateWal::Append(const tier::DramKey& key, const common::StateIdentity& id,
                      const uint8_t* data, std::size_t n, std::string* err) {
    std::lock_guard<std::mutex> lk(mu_);

    const std::size_t rec_len_wide = 4 + 1 + kKeyLen + kIdLen + 4 + n + 4;
    if (rec_len_wide > UINT32_MAX) {
        if (err) *err = "state_wal append: record too large (blob length overflows rec_len)";
        return false;
    }
    const uint32_t rec_len = static_cast<uint32_t>(rec_len_wide);
    std::vector<uint8_t> rec;
    rec.reserve(rec_len);
    PutU32(rec, rec_len);
    rec.push_back(kOpPut);
    rec.insert(rec.end(), key.bytes.begin(), key.bytes.end());
    const uint8_t* idp = reinterpret_cast<const uint8_t*>(&id);
    rec.insert(rec.end(), idp, idp + kIdLen);
    PutU32(rec, static_cast<uint32_t>(n));
    rec.insert(rec.end(), data, data + n);
    const uint32_t crc = Crc32(rec.data() + 4, rec.size() - 4);  // [op .. blob]
    PutU32(rec, crc);

    if (!AppendRecord(fd_, rec.data(), rec.size(), ::fsync, &broken_, err)) {
        if (err) *err = "state_wal " + *err;
        return false;
    }
    map_[key].assign(data, data + n);  // durable now → safe to index
    return true;
}

bool StateWal::Get(const tier::DramKey& key, std::vector<uint8_t>* out) const {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = map_.find(key);
    if (it == map_.end()) return false;
    *out = it->second;
    return true;
}

std::size_t StateWal::Size() const {
    std::lock_guard<std::mutex> lk(mu_);
    return map_.size();
}

}  // namespace kvcache::node::persist
