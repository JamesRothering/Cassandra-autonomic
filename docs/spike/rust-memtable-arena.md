<!--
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
#
-->

# Spike 2: arenas for the Rust memtable, and a real `Memtable.Factory`

Status: spike result, 2026-11-28, branch `spike/rust-memtable-arena` (from `spike/rust-memtable` at `c9c53af872`).
Evidence, not a commitment; nothing is merged. Read `docs/spike/rust-memtable.md` (spike 1) first: this document
only describes what changed and what was measured again.

<!-- SUMMARY -->

## Part A: per-memtable memory regions

### A.1 The problem

Spike 1's memtable gave every key, row, cell array and value its own heap allocation, about seven per one-row
partition. Discarding a 300,000-partition memtable freed about two million blocks: 0.9 s with glibc on the flush
thread while writers ran (0.3 s with mimalloc), more than the writers needed to fill the next memtable, so flushes
queued and RSS reached 3.3 GB (spike 1, section 7.3).

### A.2 Options considered

| Option | Verdict | Why |
|--------|---------|-----|
| **Region indices** (chosen): all of a shard's bytes and fixed-size records in a few append-only chunked arrays, referenced by `u32` indices and `(chunk, start, len)` spans; the ordered indexes are B-trees whose nodes are themselves pool items | **Chosen** | No `unsafe` (an index is checked by slice indexing; a bad one panics, which poisons the shard, instead of reading the wrong data); no lifetimes tie the tree to its storage, so shards stay plain structs behind their `RwLock`; dropping a shard is O(chunks). Cost: a B-tree had to be written (about 150 lines plus tests) because std's `BTreeMap` cannot compare keys that live outside it. |
| `bumpalo` arena per memtable or shard, collections allocated in it | Rejected | `bumpalo`'s collections borrow the `Bump` (`Vec<'bump, T>`), so a shard that owns its `Bump` and the structures in it is self-referential. That needs `ouroboros`/`self_cell` (which contain `unsafe`) or a leaked `&'static Bump` freed by hand (unsafe). `Bump` is `!Sync`, which fits per-shard locking but not a per-memtable arena shared by shards. std's `BTreeMap` cannot allocate in it without the allocator API. |
| Custom allocator through the allocator API (`allocator_api`) | Rejected | Nightly-only; std collections with a custom allocator would still free per node, only into our arena. No argument for it beat the stable option. |
| Only switch the global allocator to mimalloc | Not sufficient alone | Spike 1: 3x faster frees, still about two million frees per flush on the flush thread. Kept as a measured option (section A.5). |

### A.3 What was built

`native/memtable-rs/core/src/region.rs`, `btree.rs`, `arena.rs` (the module comment of `arena.rs` is the design).

| Store (per shard) | Holds | Addressed by | Item size |
|-------------------|-------|--------------|----------:|
| `bytes: Region<u8>` | keys, clusterings, cell values | `Span` (chunk, start, len: 12 B) | 1 B |
| `cells: Region<Cell<Span>>` | each row's cells as one run | `Span` | 40 B |
| `partitions: Pool<PartitionRec>` | key span, partition deletion | `u32` (chunk << 16 \| slot) | 32 B |
| `rows: Pool<RowRec>` | partition id, clustering span, liveness, row deletion, cell run | `u32` | 80 B |
| `nodes: Pool<Node>` | nodes of two B-trees (minimum degree 8: 15 items, 16 children) | `u32` | 128 B |

(Sizes are asserted by `arena::tests::record_sizes`.) The partition tree orders partition ids by key bytes; the row
tree orders row ids by (partition id, clustering bytes), so a partition's rows are adjacent and comparing rows of
different partitions never reads a key. Chunks start at 1 KiB and grow by a quarter up to 1 MiB; a slice larger than
256 KiB gets its own chunk. A chunk's `Vec` is created at its final capacity and never grows, so nothing is copied.

**Semantics are shared, not copied.** `model::Cell<V>` and `Row<V>` are now generic over how a value is held. The
arena builds the existing row and the update as `Row<Val>` (a value is either a stored span or the i-th value of the
update), runs the same `Row::merge_by` the boxed memtable uses (the value comparator is the only value-aware step),
and writes the result back; reads and flushes filter with the same `Row::visible_under`. Spike 1's memtable is kept
as `core::boxed`, selectable when Java creates a memtable (a `kind` field in the create request), for the
with/without measurements and as an oracle.

**Waste.** Nothing is freed before the memtable. Two overwrites are done in place: a merge that ends with at most as
many cells as the row had rewrites the row's cell run, and a winning value that fits in the value it displaced (same
column) reuses its bytes (each stored value belongs to exactly one live cell, and writers hold the shard's write
lock). Anything else (a longer value, a row that gains cells, cells removed by a deletion) leaves bytes behind until
discard, as Cassandra's own slab allocator does. Measured (`core/tests/accounting.rs`, counting allocator, 16
shards, 100,000 updates):

<!-- ACCOUNTING -->

**Accounting.** `owned_bytes` is now the exact sum of chunk capacities: the counting allocator agrees within 8 bytes
in every workload (the boxed memtable's estimate was within 7%). It includes slack in the last chunk of each store;
`Memtable::space()` reports allocated, used and live bytes separately.

### A.4 Correctness evidence

Every row below was run on this branch on 2026-11-28 and passed unless it says otherwise.

| What | Result |
|------|--------|
| `cargo test` (debug) and `cargo test --release` | core: 19 unit tests, 13 properties (512 cases each), the accounting test; jni: 4 handle-table tests. All passed in both profiles. |
| New property `arena_and_boxed_agree` | Arena and boxed memtables return identical bytes for every whole read, slice read and flush (random batch sizes) of the same up to 60 updates, including partitions of up to 40 rows (past the boxed memtable's Vec-to-BTreeMap switch and over several B-tree nodes). |
| Mutation check of that property | 4 seeded arena mutants, all killed: slice start made exclusive; partition deletion last-writer-wins; in-place value reuse from the wrong column; in-place cell run keeping its stale length. |
| New property `scans_return_the_partitions_within_bounds` | Bounded scans of a live memtable and range flushes of the frozen one return exactly the partitions of a full flush within random inclusive/exclusive bounds; `count_remaining` agrees. |
| B-tree and region unit tests | B-tree against `BTreeSet` (20,000 scrambled inserts with repeats, lower-bound walks, early stop); regions round-trip 5,000 slices; pool indices stable and never `NIL` over 200,000 items. |
| `RustMemtableDifferentialTest` (against Cassandra's `SkipListMemtable` and `TrieMemtable`), arena kind, `-Xcheck:jni` | Default run (40 x 400): ~9,500 puts, ~6,150 reads, ~370 flushes, identical, with the release **and** the debug library. Long run (600 x 1,000, release): 360,019 puts, 228,096 reads (196,434 hits), 12,485 flushes, identical for both Java memtables. The one `-Xcheck:jni` warning is JNA's own library load during Cassandra start-up (stack in `com.sun.jna.Native.<clinit>`), as in spike 1. |
| Boundary fuzz (`bench/fuzz-boundary.sh`, 1,000,000 calls per kind, debug library, `-Xcheck:jni`), now including `openScan`/`scanCount` and the `kind` field | arena: 190,748 accepted, 809,252 rejected; boxed: 174,151 accepted, 825,849 rejected; no crash, no other exception, no JNI warning, no leaked native object, memtables still flushed ~13 MB afterwards. |
| `cargo clippy --all-targets -- -D warnings -W clippy::pedantic` (also with `--features memtable-jni/mimalloc`), `cargo fmt --check` | Clean, with no lint allowed in library code. |
| Miri (`cargo +nightly miri test -p memtable-core`; `-p memtable-jni handles`) | core: 19 unit tests (B-tree at 300 inserts, regions at 300 slices and 2,000 pool items under Miri) and 13 properties at 4 cases each, including `arena_and_boxed_agree`, the scan property and the 4-thread concurrent test; the accounting test is ignored under Miri as before. jni: 4 handle-table tests over both kinds. No undefined behaviour reported. (Run on the commit before the `HALF_LEN` constant replaced two casts in `btree.rs`; that change was then checked by the native unit tests and clippy.) |
| AddressSanitizer (`bench/asan.sh`, now also running `RustBackedMemtableTest`) | Fuzz 200,000 calls per kind, the differential test (6 cases) and the CQL test (7 cases) passed with no ASan report. The runtime was active (`verbosity=1` prints its root-region messages; the library imports 12 `__asan_report_*` symbols). Limits as in spike 1: the JVM itself is not instrumented, leak detection is off, GCC's runtime rather than LLVM's. |


### A.5 Measurements

<!-- A_MEASUREMENTS -->

## Part B: `RustBackedMemtable`, a pluggable memtable

`src/java/org/apache/cassandra/db/memtable/rust/RustBackedMemtable.java` (with `PartitionRecords.read`, the record
decoder) implements spike 1's Factory plan (`docs/spike/rust-memtable.md` section 10).

### B.1 How to use it (opt-in only)

```yaml
memtable:
  configurations:
    rust:
      class_name: org.apache.cassandra.db.memtable.rust.RustBackedMemtable
      parameters:
        library: /absolute/path/to/libmemtable_jni.so   # or -Dcassandra.rust_memtable.library=...
        shards: 256                                      # optional, default 256
```

then `CREATE TABLE ... WITH memtable = 'rust'` or `ALTER TABLE ... WITH memtable = 'rust'`. Nothing changes for a
table that does not name the configuration. If the library cannot be loaded the factory throws a
`ConfigurationException`: `CREATE`/`ALTER` fails, and a table already in the schema falls back to the default
memtable with an error in the log (Cassandra's standard behaviour, `MemtableParams.getWithFallback`).

### B.2 Supported subset (exact)

| | Supported | Refused, and where |
|-|-----------|--------------------|
| Table shape | partition key and clustering columns of any type; regular columns of any non-counter type, including frozen collections and UDTs; any partitioner (non-hashing ones get one Rust shard) | static columns, non-frozen collections or UDTs, counters, secondary indexes (legacy or SAI): at `CREATE TABLE`, `ALTER TABLE ... WITH memtable`, `ALTER TABLE ADD`, `CREATE INDEX` (all through `Memtable.Factory.validateTable`) |
| Writes | INSERT/UPDATE of regular cells (live, TTL, `USING TIMESTAMP`), cell deletions, row deletions, partition deletions, batches, row liveness incl. TTL | range tombstones (`DELETE ... WHERE ck > x`), static rows, complex cells: refused **before the commit log** (`Memtable.Factory.validateUpdate`, called at the top of `Keyspace.applyInternal`), and again in `put` as a backstop |
| Reads | point reads with any slices, column filter, reversed order, `LIMIT`, paging; range reads (`token()` ranges, full scans, `DISTINCT`, `count(*)`); merging with sstables | - |
| Flush | real sstables through Cassandra's `Flushing`, including range-split flushes (several data directories or UCS shards); commit log bounds; replay | streaming from the memtable (`streamFromMemtable` is false, as for the default memtables) |
| Accounting | native bytes recorded in the memtable allocator (off-heap sub-pool if the allocation type has one, else on-heap), so cleanup-threshold flushes and the write-blocking limit apply | - |

Not provided: `colUpdateTimeDelta` (put returns `Long.MAX_VALUE`, which the metric skips), `lastToken()` (the default
throws; only the default memtable overrides it), and an exact `getLiveDataSize` (it sums update sizes, so it
overstates after overwrites).

### B.3 Design points, with the facts they rest on

- **Two default no-op hooks on `Memtable.Factory`** are the only changes to core files (`Memtable.java`,
  `TableMetadata.validate()`, `AlterTableStatement.AlterOptions.apply`, `Keyspace.applyInternal`). The write hook sits
  before the materialized-view locks and before `getWriteHandler().beginWrite`, which appends to the commit log
  (`Keyspace.java:571` before the change): a refused write leaves nothing to replay. Placing it after the view locks
  (my first version) would have leaked them on refusal; caught by reading the code before running it.
  `ALTER TABLE ... WITH` did not call `TableMetadata.validate()` at all; the test found that switching a table with a
  static column to the Rust memtable was accepted, and the hook is now called there too.
- **A column dictionary per memtable.** Spike 1 numbered a column by its position in the table's current regular
  columns. A memtable is not switched when a column is added (`AbstractAllocatorMemtable.shouldSwitch` switches on
  `SCHEMA_CHANGE` only if the comparator or the factory changed) and `metadata.get()` always returns the latest schema,
  so after `ALTER TABLE ADD` stored cells would have been decoded as the wrong columns. Ids are now assigned on first
  sight and map back to the `ColumnMetadata` that was written, as Java memtables keep the reference in each cell; the
  encoder sorts cells by id and the decoder back by column (`addingAColumnKeepsStoredCellsInTheirColumns`).
- **Reads reuse Cassandra.** A record is decoded into a `PartitionUpdate` (keys and clusterings through
  `BufferDecoratedKey.fromByteComparable` and `ClusteringComparator.clusteringFromByteComparable`, as `TrieMemtable`
  does) and its `unfilteredIterator(columnFilter, slices, reversed)` does the rest; a single slice is also pushed down
  to Rust. Range reads use a Rust scan of the live memtable (each batch under the shard read lock, position re-found by
  key; the same weak consistency as a concurrent skip list scan).
- **Lifecycle.** `getFlushSet` refuses a memtable that was not switched out, then freezes Rust; Cassandra calls it
  only after the flush's write barrier (`ColumnFamilyStore.java:1289-1290`), so no write is in flight.
  `discard()` closes any scan left open and releases the handle; Cassandra calls it after a read barrier
  (`ColumnFamilyStore.java:1447-1454`), so in-flight reads never see a released handle (a late call would throw
  `IllegalStateException` from Rust, not touch freed memory).
- **Accounting sub-pool.** With `heap_buffers` (the default) the off-heap sub-pool has limit 0, meaning unused
  (`MemtableAllocator.java:197-206`); native bytes recorded there would never trigger a flush. They are recorded in
  the enforced sub-pool instead.

### B.4 Tests

`RustBackedMemtableTest` (CQLTester, Murmur3, `memtable = 'test_rust'` from `test/conf/cassandra.yaml`, 4 shards).
Every data test writes the same statements to a twin table on the default memtable and compares the hex of every
selected value, including `writetime()`. 7 cases, all passing with the release library under `-Xcheck:jni`, with the
debug library, and under AddressSanitizer:

| Case | What it covers |
|------|----------------|
| `crudFlushAndReadBack` | INSERT/UPDATE (row liveness vs none), TTL, cell/row/partition deletions, losing and winning overwrites; full scan, point reads, reversed order, slices, `IN`, `LIMIT`, token ranges, `DISTINCT`, `count(*)`; flush to an sstable (1 sstable, memtable clean afterwards), reads merging the new memtable with it, a second flush and a major compaction; TTL 1 expiring in the memtable; `TRUNCATE`. |
| `randomOperationsMatchTheDefaultMemtable` | 3,000 random statements over 4 partitions x 16 rows with 8 timestamps (so the tie rules decide): inserts, updates with and without TTL, cell/row/partition deletions, unlogged batches, flushes of either table on its own; every 500 operations a full comparison including paging (page sizes 2 and 3 through the native protocol). Seeds 236964736116089, 237415964732724, 237707784069358, 242626215407614 (debug lib), 243773905705237 (ASan): identical. |
| `commitLogReplayRestoresTheMemtable` | 200 writes and deletions, `clearUnsafe` (drop the memtable unflushed), commit log replay into a new Rust memtable: identical to before and to the twin. |
| `unsupportedTablesAreRefused` | `CREATE TABLE` with a static column, `list`, `map`, `counter` refused with a message naming the Rust memtable; frozen collections accepted and readable; `ALTER TABLE ... WITH memtable = 'test_rust'` of a table with a static column refused (this found the missing validation in `ALTER ... WITH`); `ALTER TABLE ADD` of a static or `set` column refused, memtable unchanged. |
| `unsupportedWritesAreRefusedBeforeTheCommitLog` | Two range deletions refused, data unchanged; then the memtable is dropped and the commit log replayed: the replay succeeds and returns exactly the accepted writes, which it could not if a refused write had been logged (`CommitLogReplayer.blockForWrites` rethrows). `CREATE INDEX` on the table is refused. (A first version compared commit-log positions and failed by 8 bytes: the periodic sync's marker, not the write.) |
| `addingAColumnKeepsStoredCellsInTheirColumns` | Write, `ALTER TABLE ADD a` (sorts before the existing columns), write the new column, read old and new rows; `ALTER TABLE DROP v1`; flush; identical to the twin throughout. |
| `memoryIsAccountedAndReleasedByFlush` | 2,000 rows of 1,000-byte values: the allocator owns between 2 and 4 MB, 100 partitions, live data size at least 2 MB; after the flush the old memtable's allocator returns to 0. |

`RustBackedMemtableOffheapTest` reruns all seven with `memtable_allocation_type: offheap_objects` (enforced off-heap
sub-pool) plus `nativeBytesAreRecordedOffHeap` (1 MB of values written: the allocator owns them off heap and nothing on
heap): 8 cases, passed.

**Cassandra's own `MemtableQuickTest`** now also runs `test_rust` when `-Dcassandra.rust_memtable.library` is given
(unchanged otherwise): 180,000 row writes (45,000 partitions x 4 rows), 5,000 partition and 5,000 row deletions, reads of every partition, full
scans before and after a flush with UCS `base_shard_count: 4` (so the flush is split into key ranges through
`getFlushSet(from, to)`), and the sstables' key counts against the estimator. `testMemtable[test_rust]` passed in
34 s (trie 32 s, skiplist 85 s in the same run; one run, not a benchmark).

The spike-1 tests still pass against the arena (section A.4).


### B.5 Smoke run on a real node

<!-- SMOKE -->

### B.6 What is missing for production use

1. The data model gaps: range tombstones (the largest), static rows, complex columns, counters, index notifications.
2. Cassandra's own memtable suites beyond `MemtableQuickTest`: `MemtableSizeTest*` (they assume Java object sizes),
   the flush-set tests, dtests, upgrade tests; a multi-node run.
3. Decode cost and garbage on reads and flush are not measured (section A.5 measures the memtable in isolation).
4. `colUpdateTimeDelta`, exact live data size, `lastToken`.
5. The commit-log replay of a table whose configuration is *remapped* to the Rust memtable while its commit log holds
   range tombstones fails loudly (the backstop in `put` refuses them, and `CommitLogReplayer` rethrows): node start-up
   would fail until the configuration is reverted. Only reachable through a yaml remap, not through CQL.


## Unsafe inventory

**Unchanged in kind, two entries more.** The core crate is still `#![forbid(unsafe_code)]`: the arena, the B-tree
and the regions are safe Rust (an index is checked by slice indexing). The JNI crate is still `#![deny(unsafe_code)]`
with `exports.rs` the only module allowed `unsafe`, and only for `#[unsafe(no_mangle)]`: 16 attributes now (spike 1:
14), the two new ones being `openScan` and `scanCount`, each under the same signature contract and `// SAFETY:`
comment. No function body contains `unsafe`; no `unsafe impl Send/Sync` anywhere. The feature-gated `ffm-probe` and
the counting allocator of `core/tests/accounting.rs` are unchanged. No new dependency.


## Risks and open items

<!-- RISKS -->

## For the owner

<!-- OWNER -->
