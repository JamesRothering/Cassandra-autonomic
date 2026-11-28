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

# Smoke test of RustBackedMemtable on a real single node: starts bin/cassandra from this checkout (JDK 17, small
# heap) with its data under build/rust-smoke, on 127.0.0.10 with non-default ports (storage 7100, native 9100, JMX
# 7499) so it cannot clash with nodes on 127.0.0.1-3; runs cassandra-stress against a table on memtable = 'rust'
# (bench/smoke/rust-stress.yaml), flushes, reads back, and stops the node it started (and only that one).
# Usage: smoke-node.sh [write duration, default 3m] [read duration, default 1m]
set -euo pipefail
cd "$(dirname "$0")/../../.."
here=$PWD
WRITE=${1:-3m}; READ=${2:-1m}
export JAVA_HOME=${JAVA_HOME:-$HOME/.local/opt/jdk-17}
LIB=${RUST_LIB:-$here/native/memtable-rs/target/release/libmemtable_jni.so}
DIR=$here/build/rust-smoke
ADDR=127.0.0.10

if pgrep -f CassandraDaemon > /dev/null || pgrep -f gauntlet.py > /dev/null; then
  echo "another Cassandra or the gauntlet is running; not starting" >&2
  exit 1
fi
rm -rf "$DIR"; mkdir -p "$DIR/conf" "$DIR/logs"
cp conf/* "$DIR/conf/" 2>/dev/null || true
cp -r conf/triggers "$DIR/conf/"
python3 - "$DIR" "$ADDR" "$LIB" <<'PY'
import re, sys
d, addr, lib = sys.argv[1:4]
p = d + '/conf/cassandra.yaml'
s = open(p).read()
def sub(pattern, repl):
    global s
    s, n = re.subn(pattern, repl, s, count=1, flags=re.M)
    assert n == 1, pattern
sub(r"^cluster_name: .*$", "cluster_name: 'rust-smoke'")
sub(r"^# data_file_directories:\n#     - /var/lib/cassandra/data", f"data_file_directories:\n    - {d}/data")
sub(r"^# commitlog_directory: .*$", f"commitlog_directory: {d}/commitlog")
sub(r"^# saved_caches_directory: .*$", f"saved_caches_directory: {d}/saved_caches")
sub(r"^# hints_directory: .*$", f"hints_directory: {d}/hints")
sub(r"^# cdc_raw_directory: .*$", f"cdc_raw_directory: {d}/cdc_raw")
sub(r'^      - seeds: "127.0.0.1:7000"', f'      - seeds: "{addr}:7100"')
sub(r"^storage_port: 7000", "storage_port: 7100")
sub(r"^ssl_storage_port: 7001", "ssl_storage_port: 7101")
sub(r"^listen_address: localhost", f"listen_address: {addr}")
sub(r"^rpc_address: localhost", f"rpc_address: {addr}")
sub(r"^native_transport_port: 9042", "native_transport_port: 9100")
sub(r"^memtable:\n  configurations:\n", "memtable:\n  configurations:\n    rust:\n      class_name: org.apache.cassandra.db.memtable.rust.RustBackedMemtable\n"
    f"      parameters:\n        library: {lib}\n        shards: 64\n")
open(p, 'w').write(s)
e = d + '/conf/cassandra-env.sh'
s = open(e).read().replace("configure_jmx 7199", "configure_jmx 7499")
open(e, 'w').write(s)
PY
export CASSANDRA_CONF=$DIR/conf CASSANDRA_LOG_DIR=$DIR/logs MAX_HEAP_SIZE=${MAX_HEAP_SIZE:-512M} HEAP_NEWSIZE=${HEAP_NEWSIZE:-128M}
bin/cassandra -p "$DIR/cassandra.pid" > "$DIR/logs/stdout.log" 2>&1
pid=$(cat "$DIR/cassandra.pid")
echo "started CassandraDaemon pid $pid"
stop() { kill "$pid" 2>/dev/null && { for _ in $(seq 60); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done; }; echo "stopped pid $pid"; }
trap stop EXIT
for _ in $(seq 120); do
  grep -q "Starting listening for CQL clients" "$DIR/logs/system.log" 2>/dev/null && break
  kill -0 "$pid" || { echo "node died"; tail -50 "$DIR/logs/system.log"; exit 1; }
  sleep 1
done
grep -q "Starting listening for CQL clients" "$DIR/logs/system.log" || { echo "node did not start"; exit 1; }
nodetool() { bin/nodetool -h 127.0.0.1 -p 7499 "$@"; }
profile=profile=native/memtable-rs/bench/smoke/rust-stress.yaml
opts=(-node $ADDR -port native=9100 jmx=7499 -mode native cql3 -rate threads=8)
tools/bin/cassandra-stress user $profile "ops(insert=1)" duration="$WRITE" "${opts[@]}" -log file="$DIR/stress-write.log" > "$DIR/stress-write.out" 2>&1 || { echo "stress write failed"; tail -30 "$DIR/stress-write.out"; exit 1; }
grep -E "^(Op rate|Partition rate|Row rate|Latency mean|Latency 99th|Total errors|Total operation time)" "$DIR/stress-write.out" | sed 's/^/write: /'
tools/bin/cassandra-stress user $profile "ops(insert=1,point=2,partition=1)" duration="$READ" "${opts[@]}" -log file="$DIR/stress-mixed.log" > "$DIR/stress-mixed.out" 2>&1 || { echo "stress mixed failed"; tail -30 "$DIR/stress-mixed.out"; exit 1; }
grep -E "^(Op rate|Latency mean|Latency 99th|Total errors|Total operation time)" "$DIR/stress-mixed.out" | sed 's/^/mixed: /'
nodetool flush rust_smoke kv
echo "memtable class: $(grep -c 'RustBackedMemtable' "$DIR/logs/system.log") log lines mention RustBackedMemtable"
nodetool tablestats rust_smoke.kv | grep -E "SSTable count|Space used \(live\)|Memtable cell count|Memtable data size|Local write count|Local read count|Number of partitions"
echo "errors in system.log: $(grep -c ' ERROR ' "$DIR/logs/system.log" || true)"
grep ' ERROR ' "$DIR/logs/system.log" | head -5 || true
du -sh "$DIR/data"
