#!/usr/bin/env python3
"""Prepare deterministic SIFT slices and admission artifacts for the U1 scale pilot."""

from __future__ import annotations

import argparse
import hashlib
import heapq
import json
import os
import random
import struct
import csv
import shutil
from pathlib import Path


HEADER = struct.Struct("<II")
I32 = struct.Struct("<i")


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def inspect_vectors(path: Path) -> tuple[int, int]:
    with path.open("rb") as stream:
        header = stream.read(HEADER.size)
    if len(header) != HEADER.size:
        raise ValueError(f"short vector header: {path}")
    count, dimension = HEADER.unpack(header)
    expected = HEADER.size + count * dimension
    actual = path.stat().st_size
    if actual != expected:
        raise ValueError(f"vector size mismatch for {path}: expected {expected}, got {actual}")
    return count, dimension


def write_prefix(source: Path, destination: Path, count: int, dimension: int) -> None:
    write_slice(source, destination, 0, count, dimension)


def write_slice(source: Path, destination: Path, start: int, count: int, dimension: int) -> None:
    expected_size = HEADER.size + count * dimension
    if destination.exists():
        with source.open("rb") as src, destination.open("rb") as dst:
            header = dst.read(HEADER.size)
            if (destination.stat().st_size != expected_size or
                    len(header) != HEADER.size or HEADER.unpack(header) != (count, dimension)):
                raise ValueError(f"existing prepared slice has a different shape: {destination}")
            src.seek(HEADER.size + start * dimension)
            remaining = count * dimension
            while remaining:
                size = min(8 * 1024 * 1024, remaining)
                left, right = src.read(size), dst.read(size)
                if len(left) != size or left != right:
                    raise ValueError(f"existing prepared slice differs from frozen source: {destination}")
                remaining -= size
        return
    temporary = destination.with_suffix(destination.suffix + ".tmp")
    with source.open("rb") as src, temporary.open("wb") as dst:
        src.seek(HEADER.size + start * dimension)
        dst.write(HEADER.pack(count, dimension))
        remaining = count * dimension
        while remaining:
            chunk = src.read(min(8 * 1024 * 1024, remaining))
            if not chunk:
                raise ValueError(f"unexpected EOF while slicing {source}")
            dst.write(chunk)
            remaining -= len(chunk)
        dst.flush()
        os.fsync(dst.fileno())
    temporary.replace(destination)


def write_gather(source: Path, destination: Path, source_ids: list[int], dimension: int) -> None:
    """Write a frozen source-ID sequence as an ordered U8 fbin for auditability."""
    expected_size = HEADER.size + len(source_ids) * dimension
    if destination.exists():
        with source.open("rb") as src, destination.open("rb") as dst:
            header = dst.read(HEADER.size)
            if (destination.stat().st_size != expected_size or len(header) != HEADER.size or
                    HEADER.unpack(header) != (len(source_ids), dimension)):
                raise ValueError(f"existing gathered update slice has a different shape: {destination}")
            for source_id in source_ids:
                src.seek(HEADER.size + source_id * dimension)
                expected, actual = src.read(dimension), dst.read(dimension)
                if len(expected) != dimension or expected != actual:
                    raise ValueError(f"existing gathered update slice differs at source {source_id}: {destination}")
        return
    temporary = destination.with_suffix(destination.suffix + ".tmp")
    with source.open("rb") as src, temporary.open("wb") as dst:
        dst.write(HEADER.pack(len(source_ids), dimension))
        for source_id in source_ids:
            src.seek(HEADER.size + source_id * dimension)
            row = src.read(dimension)
            if len(row) != dimension:
                raise ValueError(f"unexpected EOF gathering source row {source_id} from {source}")
            dst.write(row)
        dst.flush()
        os.fsync(dst.fileno())
    temporary.replace(destination)


def write_trace(path: Path, ids: list[int]) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("wb") as stream:
        stream.write(I32.pack(len(ids)))
        for vector_id in ids:
            stream.write(I32.pack(vector_id))
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)


def validate_truth_file(path: Path, query_count: int, k: int = 10) -> None:
    with path.open("rb") as stream:
        header = stream.read(HEADER.size)
    if len(header) != HEADER.size or HEADER.unpack(header) != (query_count, k):
        raise ValueError(f"truth shape mismatch for {path}: expected {(query_count, k)}")
    expected = HEADER.size + query_count * k * I32.size
    if path.stat().st_size != expected:
        raise ValueError(f"truth payload length mismatch for {path}: expected {expected}")


def load_frozen_update_map(path: Path, initial_count: int, update_count: int,
                           source_count: int) -> tuple[list[int], list[tuple[int, int]]]:
    rows: list[tuple[int, int]] = []
    with path.open(newline="", encoding="ascii") as stream:
        reader = csv.DictReader(stream, delimiter="\t")
        if reader.fieldnames != ["source_id", "vector_id"]:
            raise ValueError(f"invalid update map header: {path}")
        for row in reader:
            rows.append((int(row["source_id"]), int(row["vector_id"])))
    sources = [row[0] for row in rows]
    vids = [row[1] for row in rows]
    if len(rows) != update_count:
        raise ValueError(f"frozen map rows={len(rows)} expected={update_count}")
    if len(set(sources)) != update_count or any(s < initial_count or s >= source_count for s in sources):
        raise ValueError("frozen map sources must be unique and outside the initial VID range")
    if vids != list(range(initial_count, initial_count + update_count)):
        raise ValueError("frozen map VIDs must be the ordered contiguous terminal range")
    return sources, rows


def copy_if_same_or_new(source: Path, destination: Path) -> None:
    if destination.exists():
        if sha256(source) != sha256(destination) or source.stat().st_size != destination.stat().st_size:
            raise ValueError(f"refusing to replace different prepared file: {destination}")
        return
    with source.open("rb") as src, destination.open("xb") as dst:
        shutil.copyfileobj(src, dst, 1 << 20)


def write_truth(path: Path, rows: list[list[int]], k: int) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("wb") as stream:
        stream.write(HEADER.pack(len(rows), k))
        for row in rows:
            if len(row) != k:
                raise ValueError("truth row width mismatch")
            for vector_id in row:
                stream.write(I32.pack(vector_id))
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)


def derive_truth(source: Path, output: Path, query_count: int, initial_count: int,
                 final_count: int, k: int = 10) -> tuple[Path, Path] | None:
    if not source.is_file():
        return None
    with source.open("rb") as stream:
        header = stream.read(HEADER.size)
        if len(header) != HEADER.size:
            raise ValueError(f"short truth header: {source}")
        rows, source_k = HEADER.unpack(header)
        expected = HEADER.size + rows * source_k * I32.size
        if source.stat().st_size != expected or rows < query_count or source_k < k:
            raise ValueError(f"unsupported exact truth layout: {source}")
        initial_rows: list[list[int]] = []
        final_rows: list[list[int]] = []
        for _ in range(query_count):
            row = list(struct.unpack(f"<{source_k}i", stream.read(source_k * I32.size)))
            final = [value for value in row if 0 <= value < final_count][:k]
            initial = [value for value in row if 0 <= value < initial_count][:k]
            if len(final) != k or len(initial) != k:
                return None
            final_rows.append(final)
            initial_rows.append(initial)
    initial_path = output / f"truth_initial_exact_k{k}"
    final_path = output / f"truth_final_exact_k{k}_0"
    write_truth(initial_path, initial_rows, k)
    write_truth(final_path, final_rows, k)
    return initial_path, final_path


def derive_small_exact_truth(base_source: Path, query_source: Path, output: Path,
                             query_count: int, initial_count: int, final_count: int,
                             dimension: int, k: int = 10) -> tuple[Path, Path] | None:
    scalar_work = query_count * final_count * dimension
    if scalar_work > 25_000_000:
        return None
    with base_source.open("rb") as stream:
        stream.seek(HEADER.size)
        base = stream.read(final_count * dimension)
    with query_source.open("rb") as stream:
        stream.seek(HEADER.size)
        queries = stream.read(query_count * dimension)
    if len(base) != final_count * dimension or len(queries) != query_count * dimension:
        raise ValueError("short vector payload during small exact-truth fallback")

    initial_rows: list[list[int]] = []
    final_rows: list[list[int]] = []
    for query_id in range(query_count):
        query = queries[query_id * dimension:(query_id + 1) * dimension]
        square = [[(value - component) ** 2 for value in range(256)] for component in query]
        initial_heap: list[tuple[int, int]] = []
        final_heap: list[tuple[int, int]] = []
        for vector_id in range(final_count):
            offset = vector_id * dimension
            distance = sum(square[component][base[offset + component]] for component in range(dimension))
            item = (-distance, -vector_id)
            target = initial_heap if vector_id < initial_count else None
            if target is not None:
                if len(target) < k:
                    heapq.heappush(target, item)
                elif item > target[0]:
                    heapq.heapreplace(target, item)
            if len(final_heap) < k:
                heapq.heappush(final_heap, item)
            elif item > final_heap[0]:
                heapq.heapreplace(final_heap, item)
        initial_rows.append([vector_id for _, vector_id in
                             sorted((-distance, -vector_id) for distance, vector_id in initial_heap)])
        final_rows.append([vector_id for _, vector_id in
                           sorted((-distance, -vector_id) for distance, vector_id in final_heap)])

    initial_path = output / f"truth_initial_exact_k{k}"
    final_path = output / f"truth_final_exact_k{k}_0"
    write_truth(initial_path, initial_rows, k)
    write_truth(final_path, final_rows, k)
    return initial_path, final_path


def build_config(path: Path, initial: Path, query: Path, index_dir: Path, count: int, dimension: int,
                 query_count: int, threads: int) -> None:
    content = f"""[Base]
ValueType=UInt8
DistCalcMethod=L2
IndexAlgoType=BKT
Dim={dimension}
VectorPath={initial}
VectorType=DEFAULT
VectorSize={count}
QueryPath={query}
QueryType=DEFAULT
QuerySize={query_count}
TruthPath=
TruthType=DEFAULT
GenerateTruth=false
IndexDirectory={index_dir}
HeadIndexFolder=HeadIndex

[SelectHead]
isExecute=true
TreeNumber=1
BKTKmeansK=32
BKTLeafSize=8
SamplesNumber=1000
NumberOfThreads={threads}
SaveBKT=false
AnalyzeOnly=false
CalcStd=true
SelectDynamically=true
NoOutput=false
SelectThreshold=12
SplitFactor=9
SplitThreshold=18
Ratio=0.15
RecursiveCheckSmallCluster=true
PrintSizeCount=true

[BuildHead]
isExecute=true
TreeFilePath=tree.bin
GraphFilePath=graph.bin
VectorFilePath=vectors.bin
DeleteVectorFilePath=deletes.bin
BKTNumber=1
BKTKmeansK=32
BKTLeafSize=8
Samples=1000
BKTLambdaFactor=100
TPTNumber=32
TPTLeafSize=2000
NumTopDimensionTpTreeSplit=5
NeighborhoodSize=32
GraphNeighborhoodScale=2
GraphCEFScale=2
RefineIterations=2
CEF=1000
AddCEF=500
MaxCheckForRefineGraph=8192
RNGFactor=1
NumberOfThreads={threads}
DistCalcMethod=L2
DeletePercentageForRefine=0.4
AddCountForRebuild=1000
MaxCheck=4096
ThresholdOfNumberOfContinuousNoBetterPropagation=3
NumberOfInitialDynamicPivots=50
NumberOfOtherDynamicPivots=4
HashTableExponent=4
DataBlockSize=1048576
DataCapacity=2147483647
MetaRecordSize=10

[BuildSSDIndex]
isExecute=true
BuildSsdIndex=true
NumberOfThreads={threads}
InternalResultNum=64
ReplicaCount=8
PostingPageLimit=64
OutputEmptyReplicaID=false
TmpDir={index_dir / 'tmpdir'}
RNGFactor=1
ExcludeHead=false
Storage=FILEIO
UseDirectIO=false
PreReassign=false
BufferLength=64
EnableWAL=false
DisableCheckpoint=false
PostingVectorLimit=118
StartFileSizeGB=1
GrowthFileSizeGB=1
MaxFileSizeGB=16
"""
    path.write_text(content, encoding="ascii")


def loader_config(path: Path, source: Path, query: Path, index_dir: Path, trace_prefix: Path,
                  initial_truth: Path | None, final_truth_prefix: Path | None,
                  initial_count: int, final_count: int, dimension: int, query_count: int,
                  threads: int, insert_threads: int, search_during_update: bool) -> None:
    calculate_truth = initial_truth is not None and final_truth_prefix is not None
    content = f"""[Index]
IndexAlgoType=SPANN
ValueType=UInt8

[Base]
ValueType=UInt8
DistCalcMethod=L2
IndexAlgoType=BKT
Dim={dimension}
VectorPath=
VectorType=DEFAULT
VectorSize={initial_count}
QueryPath={query}
QueryType=DEFAULT
QuerySize={query_count}
TruthPath={initial_truth or ''}
TruthType=DEFAULT
GenerateTruth=false
IndexDirectory={index_dir}
HeadVectorIDs=SPTAGHeadVectorIDs.bin
DeletedIDs=DeletedIDs.bin
HeadVectors=SPTAGHeadVectors.bin
HeadIndexFolder=HeadIndex
SSDIndex=SPTAGFullList.bin
SSDIndexFileNum=1
DataBlockSize=1048576
DataCapacity=2147483647

[SelectHead]
isExecute=false
TreeNumber=1
BKTKmeansK=32
BKTLeafSize=8
SamplesNumber=1000
NumberOfThreads={threads}
SelectThreshold=12
SplitFactor=9
SplitThreshold=18
Ratio=0.15

[BuildHead]
isExecute=false
DistCalcMethod=L2
BKTNumber=1
BKTKmeansK=32
BKTLeafSize=8
Samples=1000
NeighborhoodSize=32
CEF=1000
AddCEF=500
MaxCheck=4096
NumberOfThreads={threads}

[BuildSSDIndex]
isExecute=true
BuildSsdIndex=false
NumberOfThreads={threads}
InternalResultNum=64
PostingPageLimit=64
ReplicaCount=8
PostingVectorLimit=118
Storage=FILEIO
SsdMappingFile=ssdmapping
SsdInfoFile=ssdinfo
ChecksumFile=checksum
UseDirectIO=false
PreReassign=false
BufferLength=64
EnableWAL=false
DisableCheckpoint=false
EnableBlockDelta=true
ResultNum=10
TruthResultNum=10
QueryCountLimit={query_count}
MaxCheck=4096
MaxDistRatio=10000
IOThreadsPerHandler=4
SearchInternalResultNum=64
SearchPostingPageLimit=64
IOTimeout=30
TruthFilePrefix={final_truth_prefix or ''}
CalTruth=false
OnlySearchFinalBatch=true
SearchTimes=1
SearchThreadNum=2
Update=true
InPlace=true
OutOfPlace=false
LatencyLimit=50
InsertThreadNum={insert_threads}
EndVectorNum={final_count}
PersistentBufferPath={index_dir}
AppendThreadNum=2
ReassignThreadNum=0
Batch=1000
FullVectorPath={source}
UpdateFilePrefix={trace_prefix}
Days=1
DeleteQPS=-1
Sampling=4
ShowUpdateProgress=true
MergeThreshold=10
LoadAllVectors=false
SteadyState=true
StressTest=true
DisableReassign=false
SearchDuringUpdate={'true' if search_during_update else 'false'}
ReassignK=64
Recovery=false
MaxFileSizeGB=16
StartFileSizeGB=1
GrowthFileSizeGB=1
GrowthThreshold=0.05
DeletePercentageForRefine=0.4
OneClusterCutMax=true
AsyncMergeInSearch=false
ConsistencyCheck=true
ChecksumCheck=true
ChecksumInRead=false
CacheSizeGB=0
CacheShards=1
AsyncAppendQueueSize=0
AllowZeroReplica=false
"""
    path.write_text(content, encoding="ascii")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--query", type=Path, required=True)
    parser.add_argument("--truth-source", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--initial-count", type=int, default=900_000)
    parser.add_argument("--final-count", type=int, default=1_000_000)
    parser.add_argument("--query-count", type=int, default=100)
    parser.add_argument("--seed", type=int, default=20260831)
    parser.add_argument("--threads", type=int, default=min(6, os.cpu_count() or 1))
    parser.add_argument("--insert-threads", type=int, default=2)
    parser.add_argument("--search-during-update", choices=("true", "false"), default="true")
    parser.add_argument("--update-map", type=Path,
                        help="optional frozen source_id/vector_id map; its source order becomes random0")
    parser.add_argument("--initial-truth", type=Path,
                        help="optional externally generated exact initial truth (query_count x 10)")
    parser.add_argument("--final-truth-prefix", type=Path,
                        help="optional prefix whose suffix 0 is the exact terminal truth file")
    args = parser.parse_args()

    source_count, dimension = inspect_vectors(args.source)
    query_count, query_dimension = inspect_vectors(args.query)
    if query_dimension != dimension:
        raise ValueError("base/query dimension mismatch")
    if not 0 < args.initial_count < args.final_count <= source_count:
        raise ValueError("require 0 < initial-count < final-count <= source count")
    if not 0 < args.query_count <= query_count:
        raise ValueError("invalid query-count")
    if args.insert_threads <= 0:
        raise ValueError("insert-threads must be positive")

    args.output.mkdir(parents=True, exist_ok=True)
    data_dir = args.output / "data"
    trace_dir = args.output / "traces"
    index_dir = args.output / "baseline_index"
    data_dir.mkdir(exist_ok=True)
    trace_dir.mkdir(exist_ok=True)
    index_dir.mkdir(exist_ok=True)

    initial_path = data_dir / f"sift_initial_{args.initial_count}.u8bin"
    reserve_path = data_dir / f"sift_reserve_{args.final_count - args.initial_count}.u8bin"
    query_path = data_dir / f"sift_query_{args.query_count}.u8bin"
    write_prefix(args.source, initial_path, args.initial_count, dimension)
    write_prefix(args.query, query_path, args.query_count, dimension)

    frozen_map_rows = None
    if args.update_map:
        reserve, frozen_map_rows = load_frozen_update_map(
            args.update_map, args.initial_count, args.final_count - args.initial_count, source_count)
        write_gather(args.source, reserve_path, reserve, dimension)
    else:
        reserve = list(range(args.initial_count, args.final_count))
        random.Random(args.seed).shuffle(reserve)
        write_slice(args.source, reserve_path, args.initial_count,
                    args.final_count - args.initial_count, dimension)
    write_trace(trace_dir / "random0", reserve)

    # These two deterministic candidates must pass a post-build route-distribution
    # audit before they may be labelled hot-route or capacity-imbalance workloads.
    write_trace(trace_dir / "hot_route_candidate0", sorted(reserve))
    width = max(1, len(reserve) // 16)
    imbalance = [value for offset in range(width) for value in reserve[offset::width]]
    write_trace(trace_dir / "capacity_imbalance_candidate0", imbalance)

    if bool(args.initial_truth) != bool(args.final_truth_prefix):
        raise ValueError("--initial-truth and --final-truth-prefix must be supplied together")
    truth_paths = None
    if args.initial_truth:
        final_truth_file = Path(str(args.final_truth_prefix) + "0")
        validate_truth_file(args.initial_truth, args.query_count)
        validate_truth_file(final_truth_file, args.query_count)
        initial_truth_copy = data_dir / "truth_initial_exact_k10"
        final_truth_copy = data_dir / "truth_final_exact_k10_0"
        copy_if_same_or_new(args.initial_truth, initial_truth_copy)
        copy_if_same_or_new(final_truth_file, final_truth_copy)
        initial_truth = initial_truth_copy.resolve()
        final_truth_prefix = (data_dir / "truth_final_exact_k10_").resolve()
        truth_origin = "external_exact_truth_validated"
    else:
        truth_paths = derive_truth(args.truth_source, data_dir, args.query_count, args.initial_count,
                                   args.final_count) if args.truth_source else None
        truth_origin = "prepared_from_filtered_exact_top100" if truth_paths else "missing"
    if not args.initial_truth and truth_paths is None:
        truth_paths = derive_small_exact_truth(args.source, args.query, data_dir, args.query_count,
                                               args.initial_count, args.final_count, dimension)
        if truth_paths is not None:
            truth_origin = "prepared_by_bounded_exact_l2_fallback"
    if not args.initial_truth:
        initial_truth = truth_paths[0].resolve() if truth_paths else None
        final_truth_prefix = ((data_dir / "truth_final_exact_k10_").resolve()
                              if truth_paths else None)

    build_ini = args.output / "build_initial.ini"
    build_config(build_ini, initial_path, query_path, index_dir, args.initial_count, dimension,
                 args.query_count, args.threads)
    loader_ini = args.output / "indexloader.random.ini"
    loader_config(loader_ini, args.source.resolve(), query_path.resolve(), index_dir.resolve(),
                  (trace_dir / "random").resolve(), initial_truth, final_truth_prefix,
                  args.initial_count, args.final_count,
                  dimension, args.query_count, args.threads, args.insert_threads,
                  args.search_during_update == "true")

    files = [initial_path, reserve_path, query_path, build_ini, loader_ini, *sorted(trace_dir.iterdir())]
    if args.initial_truth:
        files.extend([initial_truth_copy, final_truth_copy])
    frozen_map_copy = None
    if frozen_map_rows is not None:
        frozen_map_copy = args.output / "update_id_map.frozen.tsv"
        expected_map = "source_id\tvector_id\n" + "".join(
            f"{source_id}\t{vector_id}\n" for source_id, vector_id in frozen_map_rows)
        if frozen_map_copy.exists():
            if frozen_map_copy.read_text(encoding="ascii") != expected_map:
                raise ValueError(f"refusing to replace different frozen update map: {frozen_map_copy}")
        else:
            with frozen_map_copy.open("x", encoding="ascii", newline="") as destination:
                destination.write(expected_map)
        files.append(frozen_map_copy)
    if truth_paths:
        files.extend(truth_paths)
    manifest = {
        "schema": "u1-scale-pilot-preparation-v1",
        "classification": "hdd_functional_preparation_only",
        "seed": args.seed,
        "dimension": dimension,
        "initial_count": args.initial_count,
        "final_count": args.final_count,
        "reserve_count": args.final_count - args.initial_count,
        "query_count": args.query_count,
        "source": {"path": str(args.source.resolve()), "sha256": sha256(args.source)},
        "query_source": {"path": str(args.query.resolve()), "sha256": sha256(args.query)},
        "frozen_update_map": ({"path": str(args.update_map.resolve()),
                               "sha256": sha256(args.update_map),
                               "rows": len(frozen_map_rows),
                               "source_order_used_for_random0": True,
                               "prepared_copy": str(frozen_map_copy.resolve())}
                              if frozen_map_rows is not None else None),
        "external_exact_truth": ({"initial": {"path": str(args.initial_truth.resolve()),
                                                "sha256": sha256(args.initial_truth)},
                                  "terminal_prefix": str(args.final_truth_prefix.resolve()),
                                  "terminal_file": {"path": str(Path(str(args.final_truth_prefix) + "0").resolve()),
                                                    "sha256": sha256(Path(str(args.final_truth_prefix) + "0"))},
                                  "shape": [args.query_count, 10]}
                                 if args.initial_truth else None),
        "truth_source": ({"path": str(args.truth_source.resolve()), "sha256": sha256(args.truth_source)}
                         if args.truth_source and args.truth_source.is_file() else None),
        "artifacts": [{"path": str(item.relative_to(args.output)), "bytes": item.stat().st_size,
                       "sha256": sha256(item)} for item in files],
        "admission": {
            "random": "prepared",
            "hot_route": "candidate_requires_post_build_route_audit",
            "capacity_imbalance": "candidate_requires_post_build_route_audit",
            "initial_exact_truth": truth_origin,
            "final_exact_truth": truth_origin if truth_paths else "not_bound",
            "checkpoint_reopen": "not_run",
            "crash_samples": "not_run",
        },
    }
    (args.output / "preparation_manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="ascii"
    )
    print(json.dumps(manifest["admission"], sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
