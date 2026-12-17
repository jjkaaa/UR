#pragma once
#include <cstdint>
#include <string>
#include <mutex>
#include <memory>

namespace gate44 {
enum class Kind : std::uint8_t { Intent = 1, Binding = 2 };
struct Intent { std::string id, compactionTx, artifact; std::uint64_t route=0, first=0, last=0, count=0; };
struct Binding { std::string id, compactionTx, storageTx, storageHash, candidateArtifact; std::uint64_t root=0; };
struct Record { Kind kind{}; Intent intent{}; Binding binding{}; };
enum class Error { None, Absent, Corrupt, Unsupported, Conflict, Io };
// Acceptance-only, default-off byte reservation.  It is process-local and
// deliberately does not claim to be a filesystem quota.
class DecisionByteBudget {
public:
    explicit DecisionByteBudget(std::uint64_t limit) : limit_(limit) {}
    DecisionByteBudget(std::uint64_t categoryLimit, std::shared_ptr<DecisionByteBudget> total) : limit_(categoryLimit), total_(std::move(total)) {}
    bool reserve(std::uint64_t n) { std::lock_guard<std::mutex> g(mu_); if (n > limit_ - used_) return false; if (total_ && !total_->reserve(n)) return false; used_ += n; return true; }
    void release(std::uint64_t n) { std::lock_guard<std::mutex> g(mu_); used_ = n >= used_ ? 0 : used_ - n; if (total_) total_->release(n); }
    std::uint64_t used() const { std::lock_guard<std::mutex> g(mu_); return used_; }
private: std::uint64_t limit_; mutable std::mutex mu_; std::uint64_t used_{0}; std::shared_ptr<DecisionByteBudget> total_;
};
class DecisionLog {
public:
    explicit DecisionLog(std::string indexDirectory, DecisionByteBudget* budget = nullptr);
    bool appendIntent(const Intent&, Error*);
    bool appendBinding(const Binding&, Error*);
    bool read(Record*, Error*) const;
    // Returns the exact records for one durable decision identity.  Missing
    // records are Absent; malformed or conflicting records are Corrupt/Conflict.
    bool find(const std::string& decisionID, const std::string& compactionTx,
              Record* prepared, Record* committed, Error*) const;
    std::string path() const;
private:
    std::string path_;
    DecisionByteBudget* budget_{nullptr};
};
}
