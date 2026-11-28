#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Write throughput, 1/2/4 writer threads (THREADS), Java memtables vs Rust, JDK 17 + G1, REPEATS times, each in a
# fresh JVM (5 s warm-up, then SECONDS_PER_RUN measured). Prints one result line per run and the medians.
# Rust variants are rust-KIND[-mimalloc], KIND arena or boxed (spike 1's); VARIANTS overrides the list, e.g.
#   VARIANTS="rust-arena rust-boxed" THREADS="1 4" throughput-suite.sh
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
OUT=${OUT:-build/rust-throughput}; REPEATS=${REPEATS:-3}; SECONDS_PER_RUN=${SECONDS_PER_RUN:-10}; THREADS=${THREADS:-1 2 4}
VARIANTS=${VARIANTS:-java-skiplist-heap_buffers java-trie-offheap_objects rust-arena rust-arena-mimalloc rust-boxed rust-boxed-mimalloc}
JDK=${JDK:-$HOME/.local/opt/jdk-17}; FLUSH_EVERY=${FLUSH_EVERY:-300000}
cd "$here/../../.."
mkdir -p "$OUT"
for r in $(seq 1 "$REPEATS"); do
  for v in $VARIANTS; do
    for t in $THREADS; do
      name="$v-t$t-r$r"
      lib=$PWD/native/memtable-rs/target/release/libmemtable_jni.so
      kind=arena
      if [[ $v == rust-* ]]; then
        impl=rust; memtable=skiplist; alloc=heap_buffers   # unused by the Rust side
        kind=$(cut -d- -f2 <<< "$v")
        [[ $v == *-mimalloc ]] && lib=$PWD/native/memtable-rs/target/mimalloc/release/libmemtable_jni.so
      else
        IFS=- read -r impl memtable alloc <<< "$v"
      fi
      RUST_LIB=$lib "$here/run-java-bench.sh" "$JDK" g1 2g -Dbench.memtable="$memtable" -Dbench.allocation="$alloc" -Dbench.flush_every="$FLUSH_EVERY" \
        -Dbench.rust_kind="$kind" throughput "$impl" "$t" "$SECONDS_PER_RUN" > "$OUT/$name.out" 2>&1 || echo "FAILED: $name"
      echo "$name $(grep -h 'result: ' "$OUT/$name.out" | sed 's/.*result: //') $(grep -h 'rust flush split' "$OUT/$name.out" | sed 's/.*rust flush split: /split: /')"
    done
  done
done | tee "$OUT/summary.txt"
python3 - "$OUT/summary.txt" <<'PY'
import re, sys, statistics, collections
runs = collections.defaultdict(list)
for line in open(sys.argv[1]):
    m = re.match(r'(\S+)-r\d+ .*ops_per_sec=(\d+).*flush_ms_avg=(\d+) flush_backlog_ms=(\d+) memtable_bytes_at_flush=(\d+).*vm_hwm_kb=(\d+)', line)
    if m:
        split = re.search(r'walk (\d+) ms, close \(free\) (\d+) ms', line)
        runs[m.group(1)].append((int(m.group(2)), int(m.group(5)), int(m.group(6)), int(m.group(3)), int(m.group(4)),
                                 int(split.group(1)) if split else -1, int(split.group(2)) if split else -1))
def med(v, i):
    xs = [x[i] for x in v]
    return f'{statistics.median(xs):.0f} [{min(xs)}-{max(xs)}]'
print('\nmedian [min-max]: ops/s | memtable MiB at flush | RSS high-water MiB | flush ms | backlog ms | Rust walk ms | Rust free ms')
for k, v in sorted(runs.items()):
    print(f'{k:40s} {med(v, 0):>22s} | {statistics.median(x[1] for x in v) / 2**20:5.0f} | '
          f'{statistics.median(x[2] for x in v) / 1024:6.0f} [{min(x[2] for x in v) / 1024:.0f}-{max(x[2] for x in v) / 1024:.0f}] | '
          f'{med(v, 3)} | {med(v, 4)} | {med(v, 5)} | {med(v, 6)}  n={len(v)}')
PY
