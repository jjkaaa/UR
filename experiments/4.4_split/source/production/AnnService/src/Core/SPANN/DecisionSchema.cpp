#include "inc/Core/SPANN/DecisionSchema.h"
#include <filesystem>
#include <fstream>
#include <fcntl.h>
#include <unistd.h>
#include <cstdlib>
#include <atomic>

namespace gate44 {
namespace {
void put32(std::string& s, std::uint32_t v) { for (int i = 3; i >= 0; --i) s.push_back(char(v >> (i * 8))); }
std::uint32_t get32(const std::string& s, size_t p) { std::uint32_t v = 0; for (int i = 0; i < 4; ++i) v = (v << 8) | std::uint8_t(s[p + i]); return v; }
void put64(std::string& s, std::uint64_t v) { for (int i = 7; i >= 0; --i) s.push_back(char(v >> (i * 8))); }
std::uint64_t get64(const std::string& s, size_t p) { std::uint64_t v = 0; for (int i = 0; i < 8; ++i) v = (v << 8) | std::uint8_t(s[p + i]); return v; }
void putstr(std::string& s, const std::string& v) { put32(s, static_cast<std::uint32_t>(v.size())); s += v; }
bool getstr(const std::string& s, size_t& p, std::string& v) { if (p + 4 > s.size()) return false; const auto n = get32(s, p); p += 4; if (n > s.size() - p) return false; v.assign(s, p, n); p += n; return true; }
std::uint32_t crc(const std::string& s) { std::uint32_t c = 0xffffffffu; for (unsigned char b : s) { c ^= b; for (int i = 0; i < 8; ++i) c = (c >> 1) ^ ((c & 1) ? 0xedb88320u : 0); } return c ^ 0xffffffffu; }
std::string encode(const Record& r) { std::string b(1, char(r.kind)); if (r.kind == Kind::Intent) { putstr(b, r.intent.id); putstr(b, r.intent.compactionTx); putstr(b, r.intent.artifact); put64(b, r.intent.route); put64(b, r.intent.first); put64(b, r.intent.last); put64(b, r.intent.count); } else { putstr(b, r.binding.id); putstr(b, r.binding.compactionTx); putstr(b, r.binding.storageTx); putstr(b, r.binding.storageHash); putstr(b, r.binding.candidateArtifact); put64(b, r.binding.root); } return b; }
bool decode(const std::string& b, Record& r) { if (b.empty()) return false; size_t p = 1; r.kind = Kind(std::uint8_t(b[0])); if (r.kind == Kind::Intent) { if (!getstr(b, p, r.intent.id) || !getstr(b, p, r.intent.compactionTx) || !getstr(b, p, r.intent.artifact) || p + 32 > b.size()) return false; r.intent.route = get64(b, p); r.intent.first = get64(b, p + 8); r.intent.last = get64(b, p + 16); r.intent.count = get64(b, p + 24); p += 32; } else if (r.kind == Kind::Binding) { if (!getstr(b, p, r.binding.id) || !getstr(b, p, r.binding.compactionTx) || !getstr(b, p, r.binding.storageTx) || !getstr(b, p, r.binding.storageHash) || !getstr(b, p, r.binding.candidateArtifact) || p + 8 > b.size()) return false; r.binding.root = get64(b, p); p += 8; } else return false; return p == b.size(); }
bool same(const Intent& a, const Intent& b) { return a.id == b.id && a.compactionTx == b.compactionTx && a.artifact == b.artifact && a.route == b.route && a.first == b.first && a.last == b.last && a.count == b.count; }
bool same(const Binding& a, const Binding& b) { return a.id == b.id && a.compactionTx == b.compactionTx && a.storageTx == b.storageTx && a.storageHash == b.storageHash && a.candidateArtifact == b.candidateArtifact && a.root == b.root; }
bool syncParent(const std::string& path) { static std::atomic<unsigned> calls{0}; const auto parent = std::filesystem::path(path).parent_path(); const int fd = open(parent.c_str(), O_RDONLY | O_DIRECTORY); if (fd < 0) return false; const bool injected = std::getenv("GATE44_DECISION_FAIL_PARENTSYNC") != nullptr && calls.fetch_add(1) > 0; const bool ok = !injected && fsync(fd) == 0; const bool closed = close(fd) == 0; return ok && closed; }
bool syncExisting(const std::string& path, Error* e) {
    const int fd=open(path.c_str(),O_RDONLY);if(fd<0){*e=Error::Io;return false;}
    const bool synced=std::getenv("GATE44_DECISION_FAIL_FSYNC")==nullptr && fsync(fd)==0;
    const bool closed=close(fd)==0;
    if(!synced||!closed||!syncParent(path)){*e=Error::Io;return false;}*e=Error::None;return true;
}
bool appendFrame(const std::string& path, const Record& r, Error* e, DecisionByteBudget* budget) {
    std::error_code ec;
    std::filesystem::create_directories(std::filesystem::path(path).parent_path(), ec);
    if (ec || !syncParent(path)) { *e = Error::Io; return false; }
    const auto body = encode(r); std::string frame("SPDI\1"); put32(frame, static_cast<std::uint32_t>(body.size())); frame += body; put32(frame, crc(body));
    if (budget != nullptr && !budget->reserve(frame.size())) { *e = Error::Io; return false; }
    const int fd = open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0640);
    if (fd < 0) { if (budget != nullptr) budget->release(frame.size()); *e = Error::Io; return false; }
    auto written = write(fd, frame.data(), frame.size());
    if (std::getenv("GATE44_DECISION_FAIL_WRITE") != nullptr && written > 0) written = -1;
    const bool writeOk = written == static_cast<ssize_t>(frame.size());
    const bool syncOk = writeOk && std::getenv("GATE44_DECISION_FAIL_FSYNC") == nullptr && fsync(fd) == 0;
    const bool closed = close(fd) == 0;
    if (!writeOk) {
        // A short write may have extended the durable file.  Do not refund
        // the reservation unless the caller proves the append was undone.
        *e = Error::Io; return false;
    }
    if (!syncOk || !closed || !syncParent(path)) { *e = Error::Io; return false; }
    *e = Error::None; return true;
}
}

DecisionLog::DecisionLog(std::string d, DecisionByteBudget* budget) : path_(std::filesystem::path(std::move(d)) / "query_root.manifest" / "decisions" / "decision.spdi"), budget_(budget) {}
std::string DecisionLog::path() const { return path_; }

bool DecisionLog::find(const std::string& decisionID, const std::string& compactionTx, Record* prepared, Record* committed, Error* e) const {
    if (prepared != nullptr) *prepared = Record{};
    if (committed != nullptr) *committed = Record{};
    *e = Error::None;
    std::ifstream f(path_, std::ios::binary);
    if (!f) { *e = Error::Absent; return false; }
    const std::string x((std::istreambuf_iterator<char>(f)), {});
    size_t p = 0; bool found = false;
    while (p < x.size()) {
        if (x.size() - p < 13 || x.compare(p, 4, "SPDI") != 0 || std::uint8_t(x[p + 4]) != 1) { *e = Error::Corrupt; return false; }
        const auto n = get32(x, p + 5); p += 9;
        if (n > x.size() - p - 4) { *e = Error::Corrupt; return false; }
        const auto body = x.substr(p, n); p += n; const auto got = get32(x, p); p += 4;
        Record r{};
        if (crc(body) != got || !decode(body, r)) { *e = Error::Corrupt; return false; }
        const bool matches = r.kind == Kind::Intent
            ? r.intent.id == decisionID && r.intent.compactionTx == compactionTx
            : r.binding.id == decisionID && r.binding.compactionTx == compactionTx;
        if (!matches) continue;
        found = true;
        Record* slot = r.kind == Kind::Intent ? prepared : committed;
        if (slot == nullptr) continue;
        if (slot->kind == Kind{}) { *slot = r; continue; }
        const bool equal = r.kind == Kind::Intent ? same(slot->intent, r.intent) : same(slot->binding, r.binding);
        if (!equal) { *e = Error::Conflict; return false; }
    }
    if (!found) { *e = Error::Absent; return false; }
    return true;
}

bool DecisionLog::appendIntent(const Intent& i, Error* e) {
    Record prepared{}, committed{}; Error prior = Error::None;
    if (find(i.id, i.compactionTx, &prepared, &committed, &prior)) {
        if (prepared.kind != Kind::Intent || !same(prepared.intent, i)) { *e = Error::Conflict; return false; }
        return syncExisting(path_, e);
    }
    if (prior != Error::Absent) { *e = prior; return false; }
    return appendFrame(path_, Record{Kind::Intent, i, {}}, e, budget_);
}

bool DecisionLog::appendBinding(const Binding& b, Error* e) {
    Record prepared{}, committed{}; Error prior = Error::None;
    if (find(b.id, b.compactionTx, &prepared, &committed, &prior)) {
        if (prepared.kind != Kind::Intent || (committed.kind == Kind::Binding && !same(committed.binding, b))) { *e = Error::Conflict; return false; }
        if (committed.kind == Kind::Binding) return syncExisting(path_,e);
    } else {
        if (prior == Error::Absent) { *e = Error::Absent; return false; }
        *e = prior; return false;
    }
    return appendFrame(path_, Record{Kind::Binding, {}, b}, e, budget_);
}

bool DecisionLog::read(Record* out, Error* e) const {
    *e = Error::None; std::ifstream f(path_, std::ios::binary); if (!f) { *e = Error::Absent; return false; }
    const std::string x((std::istreambuf_iterator<char>(f)), {}); size_t p = 0; bool any = false;
    while (p < x.size()) { if (x.size() - p < 13 || x.compare(p, 4, "SPDI") != 0 || std::uint8_t(x[p + 4]) != 1) { *e = Error::Corrupt; return false; } const auto n = get32(x, p + 5); p += 9; if (n > x.size() - p - 4) { *e = Error::Corrupt; return false; } const auto b = x.substr(p, n); p += n; const auto got = get32(x, p); p += 4; if (crc(b) != got || !decode(b, *out)) { *e = Error::Corrupt; return false; } any = true; }
    if (!any) *e = Error::Absent;
    return any;
}
}
