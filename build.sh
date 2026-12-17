#!/bin/bash
set -euo pipefail
ROOT=$(cd -- "$(dirname -- "$0")" && pwd)
cmake -S "$ROOT/U1" -B "$ROOT/build" -DCMAKE_BUILD_TYPE=Release -DTBB=ON -DROCKSDB=OFF -DSPDK=OFF -DURING=OFF
cmake --build "$ROOT/build" --target SPTAGLibStatic u1_ann indexbuilder -j "${BUILD_JOBS:-2}"
