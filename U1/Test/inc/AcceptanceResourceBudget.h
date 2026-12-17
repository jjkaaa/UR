#pragma once
#include <atomic>
#include <cstddef>
#include <mutex>

// Small, default-off reservation primitive for acceptance-only independent
// files. It is intentionally not a filesystem quota and does not account for
// the fixed postings pool.
class AcceptanceResourceBudget {
public:
    explicit AcceptanceResourceBudget(std::size_t limit) : limit_(limit) {}
    bool reserve(std::size_t bytes) {
        std::lock_guard<std::mutex> lock(mu_);
        if (bytes > limit_ - used_) return false;
        used_ += bytes; return true;
    }
    void release(std::size_t bytes) {
        std::lock_guard<std::mutex> lock(mu_);
        used_ = bytes >= used_ ? 0 : used_ - bytes;
    }
    std::size_t used() const { std::lock_guard<std::mutex> lock(mu_); return used_; }
    std::size_t limit() const { return limit_; }
private:
    const std::size_t limit_;
    mutable std::mutex mu_;
    std::size_t used_ = 0;
};
