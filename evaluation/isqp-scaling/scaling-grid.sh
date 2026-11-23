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


# Exploratory ISQP scaling grid (planning only, no deployment).
#
# Topology: 5 cloud, 10 fog, N/2 leaf (edge) nodes, N selection queries.
# Configuration: incremental placement (ISQP, partial redeployment), optimistic concurrency control, one run per point.
# Grid: N x change events per request (batch), both doubling from 128.
#
# usage: evaluation/isqp-scaling/scaling-grid.sh
# Results: evaluation/isqp-scaling/results/scaling-grid-<timestamp>.csv (one row per point) and .log
set -euo pipefail

# ---- Experiment parameters (edit here) ----
QUERY_COUNTS="128 256 512 1024 2048 4096 8192"   # N
EVENT_COUNTS="128 256 512 1024 2048 4096 8192"   # change events per request
THREADS=8                                   # placement amendment threads
CAPACITY=default                            # default: fog 2*ceil(N/10), leaves 0; unlimited: every node, as in the original
                                            # (use unlimited to compare with scaling-grid-isqd.sh)
# -------------------------------------------

repo=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
build_dir=cmake-build-release
binary=/tmp/nes-adaptive-optimization/$build_dir/nes-frontend/apps/isqp-scaling-benchmark
results=evaluation/isqp-scaling/results
name=scaling-grid-$([ "$CAPACITY" = unlimited ] && echo unlimited-)$(date +%Y%m%d-%H%M%S)
capacity_flag=$([ "$CAPACITY" = unlimited ] && echo --unlimited-capacity || true)
mkdir -p "$repo/$results"

# The benchmark counts leaf moves; one move = two events (RemoveLink + AddLink).
moves=$(for e in $EVENT_COUNTS; do echo $((e / 2)); done | paste -sd,)

# Runs a command in the development container (the repository must be mounted at /tmp/nes-adaptive-optimization).
in_container() {
  docker run --rm \
    -v "$repo":/tmp/nes-adaptive-optimization \
    -v nes-ccache:/root/.cache/ccache \
    --workdir /tmp/nes-adaptive-optimization/$results \
    nebulastream/nes-development:local \
    bash -c "$1"
}

# Build once (Release, as Debug timings are meaningless).
in_container "cd /tmp/nes-adaptive-optimization \
  && { [ -f $build_dir/build.ninja ] || cmake -GNinja -B $build_dir -DCMAKE_BUILD_TYPE=Release; } \
  && cmake --build $build_dir -j --target isqp-scaling-benchmark | tail -1"

# One process per N; inside it, every batch size runs on a fresh cluster.
for n in $QUERY_COUNTS; do
  echo "=== N=$n queries, $((n / 2)) leaves, events per request: $EVENT_COUNTS ===" | tee -a "$repo/$results/$name.log"
  in_container "$binary \
      --mode plan --query selection --experiments batch \
      --cloud 5 --fog 10 --leaves $((n / 2)) --queries $n \
      --batch-moves $moves \
      --placement incremental --amendment-modes Optimistic --threads $THREADS --runs 1 $capacity_flag \
      --append -o $name.csv 2>&1 | grep -E '^batch '" | tee -a "$repo/$results/$name.log"
done

echo "Results: $repo/$results/$name.csv"
