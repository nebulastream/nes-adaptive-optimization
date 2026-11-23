#!/usr/bin/env bash

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


# The ISQP scaling grid of scaling-grid.sh, run on the original implementation (nes-isqd, planning only, no deployment).
#
# Uses nes-isqd's isqp-benchmark-scaling (nes-benchmark/src/MicroBenchmarks/ISQPBenchmark/ISQPBenchmarkScaling.cpp), which runs a
# coordinator without workers and skips the deployment phase (NES_BENCHMARK_SKIP_DEPLOYMENT).
# Topology: 5 cloud (incl. the coordinator's worker), 10 fog, N/2 leaf (edge) nodes, N selection queries.
# Capacities: every node unlimited, as in the original; compare with scaling-grid.sh run with CAPACITY=unlimited.
# Configuration: incremental placement (ISQP), optimistic concurrency control, one run per point.
#
# usage: evaluation/isqp-scaling/scaling-grid-isqd.sh   (NES_ISQD: nes-isqd checkout, default ~/git/nes-isqd)
# Results: evaluation/isqp-scaling/results/scaling-grid-isqd-<timestamp>.csv (one row per point, columns of the port) and .log
set -euo pipefail

# ---- Experiment parameters (edit here) ----
QUERY_COUNTS="128 256 512 1024 2048 4096 8192"   # N
EVENT_COUNTS="128 256 512 1024 2048 4096 8192"   # change events per request
THREADS=8                                   # placement amendment threads
# -------------------------------------------

repo=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
isqd=${NES_ISQD:-$HOME/git/nes-isqd}
build_dir=cmake-build-release
binary=/tmp/nes-isqd/$build_dir/nes-benchmark/isqp-benchmark-scaling
results=evaluation/isqp-scaling/results
name=scaling-grid-isqd-$(date +%Y%m%d-%H%M%S)
mkdir -p "$repo/$results"

# Runs a command in nes-isqd's development container (its build directory was configured at /tmp/nes-isqd).
in_container() {
  docker run --rm \
    -e NES_BENCHMARK_SKIP_DEPLOYMENT=1 \
    -v "$isqd":/tmp/nes-isqd \
    -v "$repo/$results":/results \
    --workdir /results \
    nes-isqd-dev:local \
    bash -c "$1"
}

# Build once (Release).
in_container "cd /tmp/nes-isqd && cmake --build $build_dir -j8 --target isqp-benchmark-scaling | tail -1"

# One process per N; inside it, every batch size runs on a fresh coordinator.
for n in $QUERY_COUNTS; do
  echo "=== N=$n queries, $((n / 2)) leaves, events per request: $EVENT_COUNTS ===" | tee -a "$repo/$results/$name.log"
  in_container "$binary \
      --queries=$n --leaves=$((n / 2)) --cloud=5 --fog=10 \
      --events=$(echo $EVENT_COUNTS | tr ' ' ,) \
      --incremental=true --mode=OPTIMISTIC --threads=$THREADS --runs=1 \
      --output=$name.csv 2>&1 | grep -E '^batch '" | tee -a "$repo/$results/$name.log"
done

echo "Results: $repo/$results/$name.csv"
