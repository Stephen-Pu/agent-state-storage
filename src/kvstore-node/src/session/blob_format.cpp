// See blob_format.h.
#include "session/blob_format.h"

#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>

#include "persist/crc32.h"
#include "persist/little_endian.h"

namespace kvcache::node::session {

namespace {

using persist::GetU32;
using persist::GetU64;
using persist::PutU32;
using persist::PutU64;

constexpr std::size_t kFoot     = 16;
constexpr char        kMagic[9] = "ASTBLOB2";

uint32_t Crc(const std::string& s, std::size_t n) {
    return persist::Crc32(reinterpret_cast<const uint8_t*>(s.data()), n);
}

// kDamaged if the file ends before.
BlobResult ReadAt(int fd, uint64_t at, std::size_t n, std::string* out, std::string* err) {
    out->resize(n);
    for (std::size_t got = 0; got < n;) {
        const ssize_t r = ::pread(fd, out->data() + got, n - got, static_cast<off_t>(at + got));
        if (r < 0 && errno == EINTR) continue;
        if (r < 0) return *err = std::string("read: ") + std::strerror(errno), BlobResult::kError;
        if (r == 0) return *err = "the file ends too early", BlobResult::kDamaged;
        got += static_cast<std::size_t>(r);
    }
    return BlobResult::kDone;
}

bool TakeString(const uint8_t** p, const uint8_t* end, std::string* out) {
    if (end - *p < 4) return false;
    const uint32_t n = GetU32(*p);
    *p += 4;
    if (static_cast<std::size_t>(end - *p) < n) return false;
    out->assign(reinterpret_cast<const char*>(*p), n);
    *p += n;
    return true;
}

}  // namespace

std::string EncodeBlobTail(const BlobTail& t) {
    std::string out;
    for (const auto* s : {&t.tenant, &t.name, &t.version}) {
        PutU32(&out, static_cast<uint32_t>(s->size()));
        out += *s;
    }
    out.append(reinterpret_cast<const char*>(t.digest.data()), t.digest.size());
    PutU64(&out, t.size);
    PutU32(&out, static_cast<uint32_t>(out.size()));
    PutU32(&out, Crc(out, out.size()));
    out.append(kMagic, 8);
    return out;
}

BlobResult ReadBlobTail(int fd, BlobTail* t, std::string* err) {
    std::string mine;
    if (!err) err = &mine;
    const auto damaged = [&](const char* why) { return *err = why, BlobResult::kDamaged; };
    struct stat st {};
    if (::fstat(fd, &st) != 0) return *err = std::string("stat: ") + std::strerror(errno), BlobResult::kError;
    const auto size = static_cast<uint64_t>(st.st_size);
    if (size < kFoot) return damaged("the file is too short");
    std::string foot, tail;
    if (const auto r = ReadAt(fd, size - kFoot, kFoot, &foot, err); r != BlobResult::kDone) return r;
    const auto* f = reinterpret_cast<const uint8_t*>(foot.data());
    if (foot.compare(8, 8, kMagic, 8) != 0) return damaged("the end of the file is missing or damaged");
    const uint64_t len = GetU32(f);
    if (len > kMaxBlobTail || len + kFoot > size) return damaged("the end of the file is damaged");
    if (const auto r = ReadAt(fd, size - kFoot - len, static_cast<std::size_t>(len), &tail, err); r != BlobResult::kDone) {
        return r;
    }
    if (Crc(tail + foot.substr(0, 4), tail.size() + 4) != GetU32(f + 4)) return damaged("the end of the file is damaged");
    const auto* p   = reinterpret_cast<const uint8_t*>(tail.data());
    const auto* end = p + tail.size();
    if (!TakeString(&p, end, &t->tenant) || !TakeString(&p, end, &t->name) || !TakeString(&p, end, &t->version) ||
        static_cast<std::size_t>(end - p) != t->digest.size() + 8) {
        return damaged("the end of the file makes no sense");
    }
    std::copy(p, p + t->digest.size(), t->digest.begin());
    t->size = GetU64(p + t->digest.size());
    if (t->size != size - kFoot - len) return damaged("the file has not the length that it should have");
    return BlobResult::kDone;
}

}  // namespace kvcache::node::session
