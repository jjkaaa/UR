#!/usr/bin/env python3
"""Translate source-space exact truth IDs to committed dynamic vector IDs."""

from __future__ import annotations

import argparse
import os
import struct
from pathlib import Path


HEADER = struct.Struct("<II")
I32 = struct.Struct("<i")


def load_mapping(path: Path) -> dict[int, int]:
    mapping: dict[int, int] = {}
    with path.open("r", encoding="ascii") as stream:
        if stream.readline().rstrip("\n") != "source_id\tvector_id":
            raise ValueError("invalid scale ID map header")
        for line in stream:
            source_text, vector_text = line.rstrip("\n").split("\t")
            source_id = int(source_text)
            vector_id = int(vector_text)
            if source_id in mapping or source_id < 0 or vector_id < 0:
                raise ValueError("invalid or duplicate scale ID mapping")
            mapping[source_id] = vector_id
    if not mapping:
        raise ValueError("empty scale ID mapping")
    return mapping


def remap_truth(source: Path, destination: Path, mapping: dict[int, int]) -> None:
    with source.open("rb") as stream:
        header = stream.read(HEADER.size)
        if len(header) != HEADER.size:
            raise ValueError("short truth header")
        rows, k = HEADER.unpack(header)
        payload = stream.read()
    if len(payload) != rows * k * I32.size:
        raise ValueError("truth payload size mismatch")

    temporary = destination.with_suffix(destination.suffix + ".tmp")
    with temporary.open("wb") as stream:
        stream.write(header)
        for offset in range(0, len(payload), I32.size):
            source_id = I32.unpack_from(payload, offset)[0]
            stream.write(I32.pack(mapping.get(source_id, source_id)))
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(destination)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--truth", type=Path, required=True)
    parser.add_argument("--mapping", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    remap_truth(args.truth, args.output, load_mapping(args.mapping))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
