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

## Short answer

- **Part A, arenas: done, and the flush-falls-behind problem is gone in the benchmark.** Each shard keeps its data in a
  few append-only chunked arrays addressed by indices, in safe Rust (the core is still `#![forbid(unsafe_code)]`).
  Discarding a 300,000-partition memtable costs 17 ms with nothing else running (boxed: 158 ms) and 240 ms with glibc
  under four writers in the JVM (boxed: 1.2-1.9 s); with 4 writers the flush backlog is under 0.2 s (boxed: 3.3-7.2 s)
  and RSS stays at 1.8 GB (boxed up to 2.7 GB; 3.5 GB in the 2-writer GC run, which reproduces spike 1's 3.3 GB).
  The GC effect of spike 1 is unchanged.
- **One regression found and fixed:** the first arena build was 2.2x slower per put than spike 1's (every B-tree
  comparison chased two pointers). Storing an 8-byte key prefix per item fixed most of it: Rust-only 22% slower per
  put than boxed; in the JVM the arena is now the fastest variant (207k updates/s with one writer, 574-682k with four,
  against 111-178k and 259-550k for boxed, whose numbers vary between sessions). Cost: 7% more memory.
- **Reconciliation unchanged:** the same rule code runs for both stores (generic over the value type). Byte-for-byte
  agreement with Cassandra's `SkipListMemtable` and `TrieMemtable` in the differential test (360,019 puts in the long
  run), a new arena-versus-boxed property killed 4 of 4 seeded mutants, Miri and AddressSanitizer clean.
- **Part B, `RustBackedMemtable`: a working pluggable memtable for a stated subset** (no statics, collections,
  counters, indexes or range tombstones), opt-in through `memtable: configurations:` and `memtable = '...'`. Unsupported
  tables are refused at `CREATE`/`ALTER`/`CREATE INDEX`, and unsupported writes before the commit log. It writes real
  sstables through Cassandra's flush, replays from the commit log and accounts its memory in the memtable pool. Proof:
  CQL tests comparing every result with a twin table on the default memtable (3,000 random operations, paging,
  replay, schema changes, TTL, truncate), Cassandra's own `MemtableQuickTest`, and a smoke run on a real node with
  cassandra-stress (section B.5).
- **Not measured:** the read and flush decode cost in a node, and the GC suite after the prefix fix (section A.5).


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

| Workload (100,000 updates) | Boxed estimate / real | Arena owned = real | Live | Overwrite waste | Chunk slack | Chunks |
|----------------------------|------:|------:|------:|------:|------:|------:|
| 100k one-row partitions, 3 x 32 B | 42.0 / 41.7 MB | 44.8 MB | 40.7 MB | 0% | 9% | 1,793 |
| 1k partitions x 100 rows | 35.3 / 38.1 MB | 36.4 MB | 33.3 MB | 0% | 8% | 1,488 |
| 10k partitions x 10 rows, 512 B | 65.5 / 65.5 MB | 70.0 MB | 67.2 MB | 0% | 4% | 1,616 |
| 1k rows rewritten 100x, same cells | 0.42 / 0.42 MB | 0.46 MB | 0.41 MB | 0% | 11% | 320 |
| 1k rows overwritten 100x, newer wins, same size | 0.42 / 0.42 MB | 0.46 MB | 0.41 MB | **0%** (in place) | 11% | 320 |
| 10k rows overwritten 10x, newer wins | 4.20 / 4.18 MB | 4.68 MB | 4.11 MB | 0% | 12% | 992 |
| 1k rows overwritten 100x, values growing 32->48->64 B | 0.42 / 0.42 MB | **13.6 MB** | 0.41 MB | **96%** of used | 16% | 621 |

Before in-place value reuse, the "newer wins" case wasted 96% too (11.3 MB for 0.38 MB live). Growing values are the
remaining worst case: memory grows with the number of writes until the memtable flushes (at its allocated size).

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

**Setup.** Same VM and method as spike 1 (4 vCPU, 5.9 GB RAM, nothing else heavy running: the other session's test
harness had stopped and its builds were finished before each session, checked with `pgrep`); same workload (one row
of three 32-byte cells, random 8-byte keys out of 2^20, 1,024 Rust shards, a memtable switch every 300,000 updates and
the old memtable walked and discarded on a flush thread; **no sstable is written** in these benchmarks). Medians of 3
fresh JVMs `[min-max]` unless stated. "arena" is this spike, "boxed" spike 1's implementation in the same build, each
with glibc malloc or with mimalloc as the library's global allocator. Raw output:
`docs/spike/rust-memtable-data/rust-memtable-arena-*.txt`.

#### Discard and flush walk, Rust only

`cargo run --release --example discard_bench 300000 5` (glibc; median of 5 `[min-max]`): a writer thread fills a
memtable with 300,000 one-row partitions, then another thread walks it in 64 KiB batches and drops it, alone or while
two threads write into a new memtable.

| Implementation | Writer's decode + apply per update | Walk | Drop, nothing else running | Drop, 2 writers running | Owned |
|----------------|---:|---:|---:|---:|---:|
| arena, before the prefix fix (A.6) | 5,663 ns [4,779-5,825] | 186 ms | 18 ms [15-22] | 105 ms [99-118] | 129 MiB |
| **arena, final** | 2,662 ns [2,557-2,720] | 154 ms | **17 ms** [16-21] | **118 ms** [106-124] | 138 MiB |
| boxed (spike 1) | 2,184 ns [2,164-2,222] | 144 ms | 158 ms [145-164] | 407 ms [262-786] | 121 MiB |

Discarding is about 9x cheaper with nothing else running and 3.5x cheaper while writers run (glibc). That an arena
drop still slows from 17 to about 110 ms under load is **not explained**: it frees a few thousand chunks, not
millions; my guess (unverified, no profiler access: `perf_event_paranoid` is 4) is `munmap` of the large chunks
and the TLB shootdowns it sends to the busy cores.

#### Inside the JVM: throughput, flush, discard and memory

`bench/throughput-suite.sh` (`THREADS="1 4"`, JDK 17 + G1, 2 GB heap, 5 s warm-up, 10 s measured). "Free" is the
Rust `close` (discard) per flush and "walk" the iteration through JNI, both on the flush thread; "backlog" is how long
the queued flushes still needed after the writers stopped (0 means flushing kept up). RSS is the process high-water
mark (`VmHWM`). **The arena rows of this table are the first build, before the fix of section A.6**; the final
numbers are in A.6.

| Memtable | Writers | Updates/s | Flush walk | Discard | Flush backlog | RSS high-water | Size at flush |
|----------|--------:|----------:|-----------:|--------:|--------------:|---------------:|--------------:|
| SkipList, `heap_buffers` | 1 | 127k [119k-129k] | | | 0 | 1,738 MiB | 240 MiB |
| SkipList, `heap_buffers` | 4 | 223k [210k-227k] | | | 0 | 2,080 MiB | 241 MiB |
| Trie, `offheap_objects` | 1 | 314k [306k-318k] | | | 150 ms [121-539] | 2,418 MiB | 144 MiB |
| Trie, `offheap_objects` | 4 | 209k [206k-214k] | | | 0 [0-569] | 2,383 MiB | 144 MiB |
| Rust boxed, glibc | 1 | 178k [174k-198k] | 385 ms | 1,051 ms [1,036-1,212] | 0 [0-255] | 1,936 MiB | 117 MiB |
| Rust boxed, glibc | 4 | 441k [438k-467k] | 469 ms | 1,169 ms [1,062-1,174] | **7,165 ms** [7,080-7,245] | **2,698 MiB** | 117 MiB |
| Rust boxed, mimalloc | 1 | 172k [168k-173k] | 330 ms | 455 ms | 0 | 1,775 MiB | 117 MiB |
| Rust boxed, mimalloc | 4 | 550k [548k-578k] | 375 ms | 511 ms | **2,212 ms** [2,153-2,224] | 2,218 MiB | 117 MiB |
| Rust arena (first build), glibc | 1 | 130k [128k-134k] | 293 ms | **120 ms** [118-134] | 0 | 1,724 MiB | 124 MiB |
| Rust arena (first build), glibc | 4 | 422k [419k-437k] | 466 ms | **225 ms** [224-245] | **39 ms** [0-202] | **1,796 MiB** | 125 MiB |
| Rust arena (first build), mimalloc | 1 | 149k [147k-152k] | 291 ms | **51 ms** [45-54] | 0 [0-134] | 1,769 MiB | 124 MiB |
| Rust arena (first build), mimalloc | 4 | 518k [499k-523k] | 326 ms | **51 ms** [49-52] | 37 ms [0-111] | 1,855 MiB | 125 MiB |

What it says, at face value:

- **The flush-falls-behind problem is gone in this benchmark.** With 4 writers the boxed memtable's flushes ended
  7.2 s (glibc) or 2.2 s (mimalloc) behind and RSS peaked at 2.7 GB; with arenas the backlog is under 0.2 s in every
  run and RSS is 1.8 GB with either allocator. Discarding a 300,000-partition memtable now costs 120-225 ms with glibc
  (5-9x less) and 51 ms with mimalloc (9-10x less).
- **Single-writer puts are slower** with arenas: 130k against 178k updates/s with glibc (-27%), 149k against 172k
  with mimalloc (-14%). With 4 writers the gap is small (-4% glibc, -6% mimalloc), and every Rust variant stays
  ahead of both Java memtables at 4 writers (Trie is still the fastest single-writer memtable). Section A.6 finds
  the cause and fixes it.
- The size the memtable reports for the same 300,000 updates is 124 MiB for the arena (allocated chunk capacity,
  slack included) against 117 MiB for the boxed estimate (which leaves out malloc's per-block overhead), so flushes are
  triggered at a similar amount of data.

#### Garbage collection

`bench/gc-suite.sh`, Rust variants only (2 writers, 60 s, 2 GB heap); the Java rows of spike 1 (section 7.3 there)
were not rerun. **Measured on the build before the prefix fix** (section A.6); not repeated afterwards, to save time
and budget. The prefix fix changes the Rust side only, so the GC behaviour (what lives on the Java heap) should not
change, but the throughput column is the old build's.

| Variant | JDK 17 G1: updates/s | G1 total pause | G1 max pause | Promoted | Mixed GCs | RSS high-water | JDK 21 gen-ZGC: updates/s | Allocation stalls | RSS high-water |
|---------|--------:|-------:|------:|------:|--:|--------:|--------:|--:|--------:|
| boxed, glibc | 283k [264k-286k] | 1.25 s | 69 ms | 56 MiB | 0 | **3,510 MiB** [3,072-3,688] | 226k [70k-256k] | 0 | 3,224 MiB [2,344-3,536] |
| boxed, mimalloc | 363k [359k-369k] | 1.51 s | 67 ms | 56 MiB | 0 | 1,825 MiB | 354k | 0 | 2,441 MiB |
| arena, glibc | 264k [245k-265k] | 1.07 s | 62 ms | 56 MiB | 0 | **1,757 MiB** [1,740-1,765] | 254k [226k-266k] | 0 | 2,418 MiB |
| arena, mimalloc | 304k [294k-304k] | 1.09 s | 56 ms | 57 MiB | 0 | 1,792 MiB | 292k | 0 | 2,406 MiB |

Spike 1's glibc RSS problem reproduces with the boxed memtable (3.5 GB; spike 1 measured 3.3 GB) and is gone with
arenas (1.76 GB, as low as mimalloc). GC: unchanged from spike 1 for every Rust variant (about 1.1-1.5 s of G1 pauses
per minute against 7-14 s for the Java memtables there, no mixed collections, no ZGC allocation stalls). The ZGC RSS
figures are higher for every variant, as in spike 1. One boxed/ZGC run was slow (70k updates/s), cause not
investigated.

### A.6 The single-writer slowdown, and its fix

The first arena build wrote 27% fewer updates per second than the boxed memtable with one writer (130k against 178k,
table above). Rust-only, its decode + apply was 2.2x slower (4.25 against 1.96 µs, `apply_bench`, 1,024 shards, the
same at 16 shards) and a whole-partition read 2.8x slower (5.55 against 2.00 µs). The cost did not depend on the
shard count, so it was per operation, not per tree size. Hypothesis: the B-tree held only `u32` ids, so every
comparison of a descent dereferenced an id and then its key in another store, two dependent cache misses where
`BTreeMap` has one. The fix: each node keeps a `u64` prefix per item (the first 8 key bytes, zero-padded and
big-endian; for the row tree the partition id and 4 clustering bytes), which orders as the keys do wherever it
differs, so the full comparison only runs on a tie (`btree.rs`; a unit test checks the prefix order). Result:
2.22 µs apply and 2.69 µs read (boxed 1.88 and 1.90 in the same run). The hypothesis was not confirmed with a
profiler, only by the fix working. Cost: nodes grow from 128 to 248 bytes, and owned bytes from 129 to 138 MiB per
300,000 partitions (+7%).

In the JVM, after the fix (`throughput-suite.sh`, same method):

| Variant | 1 writer | 4 writers | Discard (4 writers) | Flush backlog (4 writers) | RSS (4 writers) | Size at flush |
|---------|---------:|----------:|--------:|--------:|--------:|--------:|
| **arena, glibc** | 207k (n=6: 55k, 200k, 205k, 208k, 230k, 240k) | 574k [541k-592k] | 241 ms | 17 ms [0-166] | 1,823 MiB | 132 MiB |
| **arena, mimalloc** | 222k [217k-255k] | 682k [467k-701k] | 59 ms | 0 [0-83] | 1,847 MiB | 133 MiB |
| boxed, glibc, same session | 111k [105k-160k] | 259k [127k-260k] | 1,942 ms | 3,300 ms [1,428-6,944] | 2,167 MiB | 117 MiB |
| boxed, mimalloc, same session | 186k [173k-193k] | 316k [295k-398k] | 643 ms | 1,218 ms [787-3,612] | 1,970 MiB | 117 MiB |
| boxed, glibc, first session | 178k [174k-198k] | 441k [438k-467k] | 1,169 ms | 7,165 ms | 2,698 MiB | 117 MiB |

Read with care:

- The arena is now the fastest variant in the JVM at both writer counts (2.6x the best Java figure at 4 writers:
  574-682k against 223k for SkipList). Rust-only it is still 22% slower per apply than boxed. The likely reason the
  JVM numbers reverse that (**not verified**): in the JVM the boxed memtable's flush thread frees about two million
  blocks while the writers allocate, and the writers pay for that contention. With arenas that interference is gone.
- The boxed memtable varied a lot between the two sessions (single writer 178k then 111k; discard 1.2 s then 1.9 s).
  Its cost is dominated by freeing, which depends on allocator state I did not control. The arena's numbers were
  stable across sessions except one single-writer run at 55k with a 625 ms flush walk, cause unknown.
- Nothing here writes sstables or decodes records into Java rows: these are memtable-only numbers.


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

`bench/smoke-node.sh 2m 1m` (2026-11-28, final build): `bin/cassandra` from this checkout, JDK 17, 512 MiB heap,
data under `build/rust-smoke`, 127.0.0.10 with storage port 7100, native port 9100, JMX 7499 (no other Cassandra or
gauntlet running, checked by the script), a `rust` configuration with `shards: 64`, and the cassandra-stress user
profile `bench/smoke/rust-stress.yaml` (table `rust_smoke.kv`, `memtable = 'rust'`, 2M partition keys, 1-4 rows each,
8 client threads on the same machine).

| Phase | Result |
|-------|--------|
| 2 min inserts | 2,183 op/s, 5,469 rows/s, mean 3.6 ms, p99 8.8 ms, **0 errors** |
| 1 min mixed (1 insert : 2 point reads : 1 partition read) | 2,104 op/s, mean 3.7 ms, p99 8.4 ms, **0 errors** |
| After `nodetool flush` | 2 sstables (one flush during the run, one forced), 87 MB live, ~302,677 partitions (estimate), memtable empty; 394,991 local writes and 196,670 local reads |
| `system.log` | the factory line (`Rust memtable factory: 64 shards, library ...`), **0 ERROR lines**; node stopped cleanly by the script |

A smoke test, not a benchmark: client and server share 4 cores, and there was no comparison run on the default
memtable. (Two first attempts did not reach the workload: the script's guard matched my own shell's command line,
then my cassandra-stress argument order was wrong; both fixed in the script.)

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

1. **Decode cost on the read and flush paths is unmeasured.** Every read and flush now decodes Rust records into Java
   `PartitionUpdate`s (young garbage, key and clustering decoding through byte-comparable). The benchmarks here
   measure the memtable alone; a node-level comparison under a read-heavy workload is the next measurement.
2. **Arena waste on overwrites with growing values.** A winning value that does not fit in the one it replaces is
   appended and the old bytes stay until flush (measured in A.3); the memtable then reports, and flushes at, the
   allocated size. Bounded, like Cassandra's slab allocator, but an overwrite-heavy table with growing values flushes
   more often than with the Java memtable.
3. **The subset and the hooks.** Range tombstones, statics, collections, counters and indexes are refused, not
   supported. The refusal depends on two new default hooks in core code (`Memtable.Factory.validateTable` and
   `validateUpdate`); a write path that bypasses `Keyspace.applyInternal` would reach `put`, which refuses again
   after the commit log, and commit-log replay of such a write (possible only through a yaml remap) fails start-up
   loudly.

Smaller: the arena drop under load (110-240 ms) is not explained; shard count (256 by default in the factory) still
has spike 1's cliff and was not re-measured; the column dictionary relies on a native lock for cross-thread
visibility (formally outside the Java memory model; an unknown id throws, it cannot map to the wrong column); the
smoke run is one node, a few minutes, one workload.


## For the owner

1. **Arenas as the memtable's design:** keep (recommended). They remove the flush backlog and halve RSS with glibc,
   without a C allocator and without `unsafe`. mimalloc still helps (discard 59 ms against 241 ms, about +10-20%
   throughput) and is optional.
2. **The two core hooks** (`Memtable.Factory.validateTable` and `validateUpdate`, default no-op) are the only changes
   to Cassandra's own files besides tests and the test yaml. Acceptable as they are, or should refusal move elsewhere?
3. **Next step:** (a) measure a node with the Rust memtable against the default one under reads and writes, including
   flush to sstables (risk 1); (b) range tombstones, the largest gap in the subset; (c) the remaining validation of
   spike 1's plan (size tests, dtests, multi-node). Recommendation: (a) first, because it can still change the
   verdict.

