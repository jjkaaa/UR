#pragma once

#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fcntl.h>
#include <fstream>
#include <limits>
#include <map>
#include <sstream>
#include <string>
#include <unistd.h>
#include <utility>
#include <vector>

namespace SPTAG::P4a
{
enum class State : std::uint8_t { Unknown = 0, Pending = 1, Durable = 2, Aborted = 3 };
enum class ClientOutcome : std::uint8_t { Unknown = 0, PendingRetryable = 1, DurableSuccess = 2, AbortedRetryable = 3 };

struct Decision
{
    std::string requestID, batchID, transactionID, state, ack;
    std::uint64_t updateCount = 0, firstVID = 0, lastVID = 0;
    std::uint64_t mainHighWater = 0, postingHighWater = 0, highWater = 0;
    std::uint64_t parentRoot = 0, candidateRoot = 0;
    std::uint64_t sampleCount = 0, mappingVersion = 0, visibilityVersion = 0;
    std::string artifactHash;
};

struct CrashObservation
{
    State recoveredState = State::Unknown;
    std::uint64_t crashMemoryRoot = 0;
    std::uint64_t reopenRoot = 0;
};

class TransactionModel
{
    std::filesystem::path m_path;
    std::map<std::string, Decision> m_registry;
    std::vector<std::string> m_order;
    std::uint64_t m_memoryRoot = 0;

    static bool Fail(const char* point)
    {
        const char* configured = std::getenv("SPTAG_P4A_FAILPOINT");
        return configured != nullptr && std::string(configured) == point;
    }

    bool Append(const Decision& d)
    {
        std::ofstream out(m_path, std::ios::app);
        if (!out) return false;
        out << d.requestID << '|' << d.batchID << '|' << d.transactionID << '|' << d.state << '|' << d.ack << '|'
            << d.updateCount << '|' << d.firstVID << '|' << d.lastVID << '|' << d.mainHighWater << '|'
            << d.postingHighWater << '|' << d.highWater << '|' << d.parentRoot << '|' << d.candidateRoot << '|'
            << d.sampleCount << '|' << d.mappingVersion << '|' << d.visibilityVersion << '|' << d.artifactHash << '\n';
        out.flush();
        if (!out) return false;
        const int fd = ::open(m_path.c_str(), O_RDONLY);
        if (fd < 0) return false;
        const bool ok = ::fsync(fd) == 0;
        ::close(fd);
        return ok;
    }

    static bool Parse(const std::string& line, Decision& d)
    {
        std::stringstream stream(line);
        std::string field;
        std::vector<std::string> fields;
        while (std::getline(stream, field, '|')) fields.push_back(field);
        if (fields.size() != 17) return false;
        d = Decision{};
        d.requestID = fields[0]; d.batchID = fields[1]; d.transactionID = fields[2];
        d.state = fields[3]; d.ack = fields[4]; d.updateCount = std::stoull(fields[5]);
        d.firstVID = std::stoull(fields[6]); d.lastVID = std::stoull(fields[7]);
        d.mainHighWater = std::stoull(fields[8]); d.postingHighWater = std::stoull(fields[9]);
        d.highWater = std::stoull(fields[10]); d.parentRoot = std::stoull(fields[11]);
        d.candidateRoot = std::stoull(fields[12]); d.sampleCount = std::stoull(fields[13]);
        d.mappingVersion = std::stoull(fields[14]); d.visibilityVersion = std::stoull(fields[15]);
        d.artifactHash = fields[16];
        return true;
    }

    static State DecodeState(const Decision& d)
    {
        if (d.state == "pending") return State::Pending;
        if (d.state == "durable") return State::Durable;
        return State::Aborted;
    }

    bool HasEarlierPending(const std::string& id) const
    {
        for (const auto& current : m_order)
        {
            if (current == id) return false;
            const auto found = m_registry.find(current);
            if (found != m_registry.end() && found->second.state == "pending") return true;
        }
        return false;
    }

public:
    explicit TransactionModel(std::filesystem::path path, std::uint64_t initialRoot = 0)
        : m_path(std::move(path)), m_memoryRoot(initialRoot) {}

    // Replay is transactional with respect to the visible in-memory registry:
    // a crash during replay discards the temporary reconstruction. Only a full
    // scan swaps it into place.
    bool Reopen(std::size_t crashAfterRecords = std::numeric_limits<std::size_t>::max())
    {
        std::map<std::string, Decision> rebuilt;
        std::vector<std::string> rebuiltOrder;
        std::uint64_t recoveredRoot = m_memoryRoot;
        std::ifstream in(m_path);
        if (!in)
        {
            if (crashAfterRecords == 0) return false;
            m_registry.clear(); m_order.clear();
            return true;
        }
        std::string line;
        std::size_t records = 0;
        while (std::getline(in, line))
        {
            Decision d;
            if (!Parse(line, d)) return false;
            if (rebuilt.find(d.requestID) == rebuilt.end()) rebuiltOrder.push_back(d.requestID);
            rebuilt[d.requestID] = d;
            if (d.state == "durable") recoveredRoot = std::max(recoveredRoot, d.candidateRoot);
            else recoveredRoot = std::max(recoveredRoot, d.parentRoot);
            ++records;
            if (records == crashAfterRecords) return false;
        }
        m_registry.swap(rebuilt);
        m_order.swap(rebuiltOrder);
        m_memoryRoot = recoveredRoot;
        return true;
    }

    State Lookup(const std::string& id, Decision* out = nullptr) const
    {
        const auto found = m_registry.find(id);
        if (found == m_registry.end()) return State::Unknown;
        if (out != nullptr) *out = found->second;
        return DecodeState(found->second);
    }

    ClientOutcome Outcome(const std::string& id) const
    {
        switch (Lookup(id))
        {
        case State::Durable: return ClientOutcome::DurableSuccess;
        case State::Pending: return ClientOutcome::PendingRetryable;
        case State::Aborted: return ClientOutcome::AbortedRetryable;
        default: return ClientOutcome::Unknown;
        }
    }

    std::size_t RegistrySize() const { return m_registry.size(); }
    std::uint64_t MemoryRoot() const { return m_memoryRoot; }

    bool Accept(Decision d)
    {
        if (Lookup(d.requestID) != State::Unknown) return true;
        d.state = "pending"; d.ack = "accepted";
        if (m_memoryRoot == 0) m_memoryRoot = d.parentRoot;
        if (Fail("before_accept")) return false;
        if (!Append(d)) return false;
        m_registry[d.requestID] = d;
        m_order.push_back(d.requestID);
        return !Fail("after_accept");
    }

    bool Commit(const std::string& id)
    {
        auto found = m_registry.find(id);
        if (found == m_registry.end() || found->second.state != "pending" || HasEarlierPending(id)) return false;
        if (Fail("before_durable")) return false;
        Decision durable = found->second;
        durable.state = "durable"; durable.ack = "success";
        if (!Append(durable)) return false;
        found->second = durable;
        return !Fail("after_durable");
    }

    bool Publish(const std::string& id)
    {
        Decision d;
        if (Lookup(id, &d) != State::Durable) return false;
        m_memoryRoot = d.candidateRoot;
        return true;
    }

    bool Abort(const std::string& id, const std::string& ack = "retryable")
    {
        auto found = m_registry.find(id);
        if (found == m_registry.end() || found->second.state == "durable") return false;
        Decision aborted = found->second;
        aborted.state = "aborted"; aborted.ack = ack;
        if (!Append(aborted)) return false;
        found->second = aborted;
        return true;
    }

    ClientOutcome MarkPendingRetryable(const std::string& id, const std::string& reason)
    {
        auto found = m_registry.find(id);
        if (found == m_registry.end()) return ClientOutcome::Unknown;
        if (found->second.state == "durable") return ClientOutcome::DurableSuccess;
        if (found->second.state == "aborted") return ClientOutcome::AbortedRetryable;
        Decision pending = found->second;
        pending.ack = reason + "_retryable";
        if (!Append(pending)) return ClientOutcome::Unknown;
        found->second = pending;
        return ClientOutcome::PendingRetryable;
    }

    ClientOutcome ShutdownDrain(const std::string& id, bool completesBeforeDeadline)
    {
        if (Outcome(id) == ClientOutcome::DurableSuccess) return ClientOutcome::DurableSuccess;
        if (completesBeforeDeadline)
        {
            if (!Commit(id)) return Outcome(id);
            return ClientOutcome::DurableSuccess;
        }
        return Abort(id, "drain_timeout_retryable") ? ClientOutcome::AbortedRetryable : Outcome(id);
    }

    ClientOutcome BoundedConflictWait(const std::string& id)
    {
        if (!HasEarlierPending(id)) return Outcome(id);
        return MarkPendingRetryable(id, "conflict_timeout");
    }

    CrashObservation ExecuteAndObserve(Decision d, const std::string& stage)
    {
        m_memoryRoot = d.parentRoot;
        if (stage == "before_data_stage" || stage == "before_candidate_prepare" || stage == "before_durable_commit")
            return {State::Unknown, m_memoryRoot, d.parentRoot};
        if (!Accept(d)) return {Lookup(d.requestID), m_memoryRoot, d.parentRoot};
        if (stage == "after_data_stage" || stage == "after_candidate_prepare")
            return {State::Pending, m_memoryRoot, d.parentRoot};
        if (!Commit(d.requestID)) return {Lookup(d.requestID), m_memoryRoot, d.parentRoot};
        const bool published = stage == "after_publish" || stage == "before_ack" || stage == "after_ack";
        if (published) Publish(d.requestID);
        return {State::Durable, m_memoryRoot, d.candidateRoot};
    }

    bool Execute(Decision d, const std::string& stage)
    {
        (void)ExecuteAndObserve(std::move(d), stage);
        return true;
    }
};
}
