// See log_format.h.
#include "session/log_format.h"

#include <algorithm>
#include <cstdio>
#include <cstring>

#include "persist/crc32.h"
#include "persist/little_endian.h"
#include "persist/torn_tail.h"

namespace kvcache::node::session {

namespace {

using persist::Crc32;
using persist::GetU32;
using persist::GetU64;
using persist::PutU32;
using persist::PutU64;

constexpr std::size_t kV1MinRecord = 12;  // length, count, checksum
constexpr std::size_t kFileHeader  = 64;
constexpr std::size_t kRecHeader   = 32;
constexpr std::size_t kBlock       = 512;

// To a V1 reader the first four bytes are the length of a record: 16, with more of the
// file behind it. So it refuses the log. A length beyond the end of the file could be an
// append that did not finish, which it would cut off, and with it the whole log.
constexpr char     kFileMagic[] = "\x10\0\0\0ASTATE\r\n";
constexpr uint32_t kDev         = 0x80000000u;
constexpr uint32_t kRecMagic    = 0x43E5B2A7u;
constexpr uint32_t kMarkMagic   = 0x91C6D84Bu;
constexpr std::size_t kMark     = 40;
constexpr uint8_t  kTypeBatch   = 1;
constexpr uint32_t kKnown       = 0;  // features

void PutCrc(std::string* out, std::size_t from) {
    PutU32(out, Crc32(reinterpret_cast<const uint8_t*>(out->data()) + from, out->size() - from));
}

void PutBody(std::string* out, const std::vector<const std::vector<Mutation>*>& batches) {
    std::size_t count = 0;
    for (const auto* b : batches) count += b->size();
    PutU32(out, static_cast<uint32_t>(count));
    for (const auto* b : batches) {
        for (const auto& m : *b) {
            out->push_back(static_cast<char>(m.op));
            PutU32(out, static_cast<uint32_t>(m.key.size()));
            out->append(m.key);
            const std::size_t vlen = m.op == Mutation::kPut ? m.value.size() : 0;
            PutU32(out, static_cast<uint32_t>(vlen));
            out->append(m.value.data(), vlen);
        }
    }
}

// Decode the record body [n .. last value byte] at `p`, which ends within `n`
// bytes. Returns its length, or 0 if it is malformed.
std::size_t DecodeBody(const uint8_t* p, std::size_t n, std::vector<Mutation>* out) {
    if (n < 4) return 0;
    const uint32_t count = GetU32(p);
    std::size_t off = 4;
    out->clear();
    for (uint32_t i = 0; i < count; ++i) {
        if (off + 1 + 4 > n) return 0;
        Mutation m;
        const uint8_t op = p[off++];
        if (op != Mutation::kPut && op != Mutation::kDel) return 0;
        m.op = static_cast<Mutation::Op>(op);
        const uint32_t klen = GetU32(p + off);
        off += 4;
        if (klen > n - off || n - off - klen < 4) return 0;
        m.key.assign(reinterpret_cast<const char*>(p + off), klen);
        off += klen;
        const uint32_t vlen = GetU32(p + off);
        off += 4;
        if (vlen > n - off) return 0;
        m.value.assign(reinterpret_cast<const char*>(p + off), vlen);
        off += vlen;
        out->push_back(std::move(m));
    }
    return off;
}

// The file ends `n` bytes into a record that claims a body of `claim` bytes. Is
// what is there the beginning of such a body? A damaged block can start like one
// by chance; hardly any does with a key of a sensible length.
bool IsCutShort(const uint8_t* p, std::size_t n, std::size_t claim) {
    constexpr std::size_t kLongestKey = 1u << 20;
    if (claim + 4 <= n) return false;  // nothing is missing
    if (n < 4) return true;
    const uint32_t count = GetU32(p);
    std::size_t off = 4;
    for (uint32_t i = 0; i < count; ++i) {
        if (off >= claim) return false;
        if (off >= n) return true;
        const uint8_t op = p[off++];
        if (op != Mutation::kPut && op != Mutation::kDel) return false;
        for (int field = 0; field < 2; ++field) {  // key, value
            if (claim - off < 4) return false;
            if (n - off < 4) return true;
            const uint32_t len = GetU32(p + off);
            off += 4;
            if (len > claim - off || (field == 0 && len > kLongestKey)) return false;
            if (len > n - off) return true;
            off += len;
        }
    }
    return off == claim;
}

// Zeros from the end of a record to where the next header may start.
std::size_t Padding(std::size_t at) {
    const std::size_t left = kBlock - at % kBlock;
    return left < kRecHeader ? left : 0;
}

bool IsZero(std::span<const uint8_t> s) {
    return std::all_of(s.begin(), s.end(), [](uint8_t b) { return b == 0; });
}

bool IsMark(const uint8_t* p, uint64_t epoch) {
    return GetU32(p) == kMarkMagic && GetU64(p + 8) == epoch && Crc32(p, kMark - 4) == GetU32(p + kMark - 4);
}

bool IsRecHeader(const uint8_t* p) {
    return GetU32(p) == kRecMagic && Crc32(p, kRecHeader - 4) == GetU32(p + kRecHeader - 4);
}

uint32_t Version(bool dev) { return dev ? kDev | kV2DevRevision << 8 | 2 : 2; }

}  // namespace

std::string EncodeFileHeader(const LogHeader& h) {
    std::string out(kFileMagic, sizeof(kFileMagic) - 1);
    PutU32(&out, Version(h.dev));
    PutU32(&out, h.features);
    PutU32(&out, 0);
    PutU64(&out, h.epoch);
    out.resize(kFileHeader - 4, '\0');
    PutCrc(&out, 0);
    out.resize(kFirstRecordV2, '\0');
    const std::string mark = EncodeMark(h.epoch, AckMark{});
    for (const int which : {0, 1}) out.replace(MarkOffset(which), mark.size(), mark);
    return out;
}

std::string EncodeMark(uint64_t epoch, const AckMark& m) {
    std::string out;
    PutU32(&out, kMarkMagic);
    PutU32(&out, 0);
    PutU64(&out, epoch);
    PutU64(&out, m.number);
    PutU64(&out, m.end);
    PutU32(&out, 0);
    PutCrc(&out, 0);
    return out;
}

std::string EncodeBatch(LogFormat f, uint64_t number, const std::vector<Mutation>& batch, std::size_t at) {
    return EncodeBatches(f, number, {&batch}, at);
}

std::string EncodeBatches(LogFormat f, uint64_t number, const std::vector<const std::vector<Mutation>*>& batches,
                          std::size_t at) {
    std::string body;
    PutBody(&body, batches);
    std::string out;
    if (f == LogFormat::kV1) {
        out.reserve(body.size() + 8);
        PutU32(&out, static_cast<uint32_t>(body.size() + 8));
    } else {
        const std::size_t pad = Padding(at);
        out.reserve(pad + kRecHeader + body.size() + 4);
        out.assign(pad, '\0');
        PutU32(&out, kRecMagic);
        PutU32(&out, kTypeBatch);
        PutU64(&out, number);
        PutU64(&out, body.size());
        PutU32(&out, 0);
        PutCrc(&out, pad);
    }
    const std::size_t from = out.size();
    out += body;
    PutCrc(&out, from);
    return out;
}

std::optional<LogReader> LogReader::Open(LogFormat f, std::string path, std::span<const uint8_t> file,
                                         std::string* err, bool v2_is_final) {
    LogReader r(f, std::move(path), file);
    if (f == LogFormat::kV1) return r;
    auto fail = [&](const std::string& why) {
        if (err) *err = r.path_ + ": " + why;
        return std::nullopt;
    };
    const uint8_t* p = file.data();
    // The header is on disk before the log gets its name, so this is no crash.
    const auto damaged = [&] {
        return fail("the beginning of the log is damaged, or this is no session log. Nothing is deleted. Restore the log from a backup.");
    };
    if (file.size() < kFileHeader || Crc32(p, kFileHeader - 4) != GetU32(p + kFileHeader - 4) ||
        std::memcmp(p, kFileMagic, sizeof(kFileMagic) - 1) != 0) {
        return damaged();
    }
    const uint32_t version = GetU32(p + 12);
    r.header_.features     = GetU32(p + 16);
    r.header_.epoch        = GetU64(p + 24);
    r.header_.dev          = (version & kDev) != 0;
    if (r.header_.dev && (version & 0xFF) == 2 && version != Version(true)) {
        return fail("written by another development version, whose format was not final");
    }
    if (version != Version(r.header_.dev) || (r.header_.features & ~kKnown) != 0) {
        return fail("written by a newer version of kvstore-node, which this one cannot read");
    }
    if (r.header_.dev == v2_is_final) {
        return fail(r.header_.dev ? "written by a development version, whose format was not final"
                                  : "written by a released version; this is a development version");
    }
    if (file.size() < kFirstRecordV2) return damaged();
    for (const int which : {0, 1}) {
        const uint8_t* mark = p + MarkOffset(which);
        if (!IsMark(mark, r.header_.epoch)) {
            r.marks_good_ = false;
        } else if (r.which_ < 0 || GetU64(mark + 16) > r.mark_.number) {
            r.which_ = which;
            r.mark_  = {GetU64(mark + 16), GetU64(mark + 24)};
        }
    }
    r.off_ = kFirstRecordV2;
    return r;
}

LogReader::Next LogReader::Read(std::vector<Mutation>* batch) {
    return format_ == LogFormat::kV1 ? ReadV1(batch) : ReadV2(batch);
}

LogReader::Next LogReader::ReadV1(std::vector<Mutation>* batch) {
    const std::size_t left = file_.size() - off_;
    if (left == 0) return Next::kEnd;
    if (left < kV1MinRecord) return Next::kTorn;
    const uint32_t rec_len = GetU32(file_.data() + off_);
    const uint8_t* body    = file_.data() + off_ + 4;
    // The checksum does not cover the length, but the body has one of its
    // own, so a damaged length does not make the record unreadable.
    const std::size_t blen = DecodeBody(body, left - 8, batch);
    if (blen == 0 || Crc32(body, blen) != GetU32(body + blen)) {
        const bool cut_short = rec_len >= kV1MinRecord && IsCutShort(body, left - 4, rec_len - 8);
        if (persist::IsTornTail(file_, off_, rec_len, kV1MinRecord, cut_short)) return Next::kTorn;
        why_ = persist::DamagedLog(path_, off_, rec_len, file_.size());
        return Next::kDamaged;
    }
    if (rec_len != blen + 8) {
        std::fprintf(stderr, "%s: the record at offset %zu has a damaged length; its content is intact\n",
                     path_.c_str(), off_);
    }
    off_ += blen + 8;
    ++number_;
    return Next::kBatch;
}

LogReader::Next LogReader::ReadV2(std::vector<Mutation>* batch) {
    if (off_ == file_.size()) return which_ >= 0 && number_ > mark_.number ? Next::kEnd : UnreadableV2(off_);
    const std::size_t at = off_ + Padding(off_);
    if (file_.size() < at + kRecHeader) return UnreadableV2(file_.size());
    const uint8_t* h = file_.data() + at;
    if (!IsZero(file_.subspan(off_, at - off_)) || !IsRecHeader(h)) return UnreadableV2(at + 1);
    const uint64_t    blen = GetU64(h + 16);
    const std::size_t left = file_.size() - at - kRecHeader;
    if (blen > left || left - blen < 4) return UnreadableV2(file_.size());  // the header is good, so the length is
    const uint8_t*    body = h + kRecHeader;
    const std::size_t end  = at + kRecHeader + blen + 4;
    const bool        whole = Crc32(body, blen) == GetU32(body + blen);
    if (!whole) return UnreadableV2(end);
    // No crash makes a whole record that does not belong here.
    const bool belongs = GetU32(h + 4) == kTypeBatch && GetU64(h + 8) == number_ && DecodeBody(body, blen, batch) == blen &&
                         (which_ < 0 || number_ != mark_.number || end == mark_.end);
    if (!belongs) return UnreadableV2(end, /*can_be_torn=*/false);
    off_ = end;
    ++number_;
    return Next::kBatch;
}

// The next record cannot be read. Another one cannot start before `rest`.
LogReader::Next LogReader::UnreadableV2(std::size_t rest, bool can_be_torn) {
    for (std::size_t i = rest; !follow_ && i + kRecHeader <= file_.size(); ++i) {
        follow_ = IsRecHeader(file_.data() + i) && GetU64(file_.data() + i + 8) > number_;
    }
    if (can_be_torn && marks_good_ && number_ > mark_.number && !follow_) return Next::kTorn;
    const std::string at = std::to_string(off_);
    if (follow_) {
        why_ = path_ + " is corrupt at offset " + at + "; records may follow it, so nothing is deleted. Restore the log from a backup.";
    } else {
        why_ = path_ + ": the log cannot be read after " + at + " bytes, and " +
               (which_ < 0 ? "both marks that tell up to where it was acknowledged are damaged"
                           : "something acknowledged may be there") +
               ". Nothing is deleted. Restore the log from a backup, or, to give up what comes after, start the node once with --drop-damaged-end.";
    }
    return Next::kDamaged;
}

}  // namespace kvcache::node::session
