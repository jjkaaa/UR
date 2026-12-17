// Copyright (c) Microsoft Corporation. All rights reserved.

#ifndef _SPTAG_SPANN_BKTWRITERSTATE_H_
#define _SPTAG_SPANN_BKTWRITERSTATE_H_

#include <memory>
#include <string>

#include "BKTQueryState.h"

namespace SPTAG::SPANN
{
    // The writer may share persisted bytes with the immutable query evaluator;
    // recovery always creates a distinct mutable VectorIndex instance.
    class BKTWriterState
    {
    public:
        bool Create(const std::shared_ptr<VectorIndex>& source, std::string directory)
        {
            if (!m_artifact.Create(source, std::move(directory))) return false;
            return LoadWriter();
        }

        bool Recover(std::string directory)
        {
            if (!m_artifact.Recover(std::move(directory))) return false;
            return LoadWriter();
        }

        bool Valid() const { return m_writer != nullptr; }
        std::shared_ptr<VectorIndex> Writer() const { return m_writer; }
        std::uint64_t ArtifactHash() const { return m_artifact.ArtifactHash(); }
        const std::string& Directory() const { return m_artifact.Directory(); }
        bool ArtifactIdentityUnchanged() const { return m_artifact.ArtifactIdentityUnchanged(); }

    private:
        bool LoadWriter()
        {
            std::shared_ptr<VectorIndex> writer;
            if (!m_artifact.Valid() || VectorIndex::LoadIndex(m_artifact.Directory(), writer) != ErrorCode::Success ||
                writer == nullptr || writer->GetIndexAlgoType() != IndexAlgoType::BKT ||
                writer->GetNumSamples() != m_artifact.Evaluator()->GetNumSamples() ||
                writer->GetNumDeleted() != m_artifact.Evaluator()->GetNumDeleted())
                return false;
            m_writer = std::move(writer);
            return true;
        }

        BKTQueryState m_artifact;
        std::shared_ptr<VectorIndex> m_writer;
    };
}

#endif
