// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The Rust-only cost of flushing and discarding a memtable, arena versus
//! boxed, with the process's global allocator (glibc's unless built
//! otherwise).
//!
//! `cargo run --release --example discard_bench [partitions] [repeats]`
//!
//! For each implementation and repeat: one writer thread fills a memtable
//! with one-row partitions (three 32-byte cells, as `RustMemtableBench`);
//! then another thread walks it in 64 KiB batches and drops it, first with
//! nothing else running ("idle"), then again with two threads writing into a
//! new memtable at the same time ("busy"; glibc frees a block allocated by
//! another thread under that thread's arena lock, which the writers hold
//! while they allocate).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use memtable_core::model::{NO_DELETION_TIME, NO_TTL};
use memtable_core::{
    Cell, DeletionTime, LivenessInfo, PartitionUpdate, Row, RowDeletion, arena, boxed,
    decode_partition, encode_update,
};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn bytes(&mut self, n: usize) -> Box<[u8]> {
        (0..n).map(|_| self.next().to_le_bytes()[0]).collect()
    }
}

fn records(n: usize, seed: u64) -> Vec<Vec<u8>> {
    let mut rng = Rng(seed);
    (0..n)
        .map(|i| {
            let mut key = rng.bytes(20);
            key[0] = 0x40;
            let update = PartitionUpdate {
                key,
                deletion: DeletionTime::LIVE,
                rows: vec![(
                    rng.bytes(6),
                    Row {
                        liveness: LivenessInfo::EMPTY,
                        deletion: RowDeletion::LIVE,
                        cells: (0..3)
                            .map(|column| Cell {
                                column,
                                timestamp: i64::try_from(i).unwrap_or(i64::MAX),
                                ttl: NO_TTL,
                                local_deletion_time: NO_DELETION_TIME,
                                value: rng.bytes(32),
                            })
                            .collect(),
                    },
                )],
            };
            let mut buf = Vec::new();
            encode_update(&mut buf, &update).expect("small record");
            buf
        })
        .collect()
}

fn boundaries() -> Vec<Box<[u8]>> {
    (1..1024u32)
        .map(|i| {
            let v = u16::try_from(i * 64).unwrap_or(u16::MAX);
            let [hi, lo] = v.to_be_bytes();
            vec![0x40, hi, lo].into()
        })
        .collect()
}

/// The operations both implementations share, so one driver times both.
trait Store: Send + Sync + Sized + 'static {
    type Iter: Send;
    const NAME: &'static str;
    fn create() -> Self;
    fn apply(&self, u: PartitionUpdate);
    fn freeze(&self);
    fn iter(self: &Arc<Self>) -> Self::Iter;
    fn next(it: &mut Self::Iter, out: &mut Vec<u8>) -> usize;
    fn owned(&self) -> i64;
}

impl Store for arena::Memtable {
    type Iter = arena::FlushIter;
    const NAME: &'static str = "arena";
    fn create() -> Self {
        Self::new(boundaries()).expect("sorted")
    }
    fn apply(&self, u: PartitionUpdate) {
        arena::Memtable::apply(self, u).expect("not frozen");
    }
    fn freeze(&self) {
        arena::Memtable::freeze(self).expect("not poisoned");
    }
    fn iter(self: &Arc<Self>) -> Self::Iter {
        self.flush_iter().expect("frozen")
    }
    fn next(it: &mut Self::Iter, out: &mut Vec<u8>) -> usize {
        it.next_batch(out, 1 << 16).expect("readable")
    }
    fn owned(&self) -> i64 {
        self.owned_bytes()
    }
}

impl Store for boxed::Memtable {
    type Iter = boxed::FlushIter;
    const NAME: &'static str = "boxed";
    fn create() -> Self {
        Self::new(boundaries()).expect("sorted")
    }
    fn apply(&self, u: PartitionUpdate) {
        boxed::Memtable::apply(self, u).expect("not frozen");
    }
    fn freeze(&self) {
        boxed::Memtable::freeze(self).expect("not poisoned");
    }
    fn iter(self: &Arc<Self>) -> Self::Iter {
        self.flush_iter().expect("frozen")
    }
    fn next(it: &mut Self::Iter, out: &mut Vec<u8>) -> usize {
        it.next_batch(out, 1 << 16).expect("readable")
    }
    fn owned(&self) -> i64 {
        self.owned_bytes()
    }
}

/// The filled, frozen memtable and the writer's decode + apply time per update in ns.
#[allow(clippy::cast_precision_loss)]
fn fill<S: Store>(recs: &[Vec<u8>]) -> (Arc<S>, f64) {
    let m = Arc::new(S::create());
    let ns = std::thread::scope(|s| {
        s.spawn(|| {
            let t0 = Instant::now();
            for r in recs {
                m.apply(decode_partition(r).expect("valid record"));
            }
            t0.elapsed().as_nanos() as f64 / recs.len() as f64
        })
        .join()
        .expect("writer")
    });
    m.freeze();
    (m, ns)
}

/// (walk ms, drop ms) on a separate thread, with `writers` threads writing
/// into a fresh memtable meanwhile.
#[allow(clippy::cast_precision_loss)]
fn flush_and_drop<S: Store>(m: Arc<S>, writers: usize, load: &[Vec<Vec<u8>>]) -> (f64, f64) {
    let stop = AtomicBool::new(false);
    let target = S::create();
    std::thread::scope(|s| {
        for set in load.iter().take(writers) {
            let (stop, target) = (&stop, &target);
            s.spawn(move || {
                for r in set.iter().cycle() {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    target.apply(decode_partition(r).expect("valid record"));
                }
            });
        }
        let result = s
            .spawn(move || {
                // Let the writers get going.
                std::thread::sleep(std::time::Duration::from_millis(if writers > 0 {
                    200
                } else {
                    0
                }));
                let t0 = Instant::now();
                let mut it = m.iter();
                let mut out = Vec::with_capacity(1 << 16);
                while {
                    out.clear();
                    S::next(&mut it, &mut out) > 0
                } {}
                drop(it);
                let walk = t0.elapsed().as_secs_f64() * 1e3;
                let t0 = Instant::now();
                drop(m);
                (walk, t0.elapsed().as_secs_f64() * 1e3)
            })
            .join()
            .expect("flush thread");
        stop.store(true, Ordering::Relaxed);
        result
    })
}

fn median(mut v: Vec<f64>) -> (f64, f64, f64) {
    v.sort_by(f64::total_cmp);
    (v[v.len() / 2], v[0], v[v.len() - 1])
}

fn run<S: Store>(recs: &[Vec<u8>], load: &[Vec<Vec<u8>>], repeats: usize) {
    for writers in [0usize, 2] {
        let (mut walks, mut drops, mut applies) = (Vec::new(), Vec::new(), Vec::new());
        let mut owned = 0;
        for _ in 0..repeats {
            let (m, apply_ns) = fill::<S>(recs);
            applies.push(apply_ns);
            owned = m.owned();
            let (w, d) = flush_and_drop(m, writers, load);
            walks.push(w);
            drops.push(d);
        }
        let (w, wmin, wmax) = median(walks);
        let (d, dmin, dmax) = median(drops);
        let (a, amin, amax) = median(applies);
        println!(
            "discard_bench: {} {} partitions, {} writers: apply {a:.0} ns [{amin:.0}-{amax:.0}], walk {w:.0} ms [{wmin:.0}-{wmax:.0}], drop {d:.0} ms [{dmin:.0}-{dmax:.0}], owned {} MiB, n={repeats}",
            S::NAME,
            recs.len(),
            writers,
            owned >> 20
        );
    }
}

fn main() {
    let mut args = std::env::args().skip(1);
    let n: usize = args.next().and_then(|a| a.parse().ok()).unwrap_or(300_000);
    let repeats: usize = args.next().and_then(|a| a.parse().ok()).unwrap_or(5);
    let recs = records(n, 42);
    let load: Vec<Vec<Vec<u8>>> = (0..2).map(|t| records(200_000, 100 + t)).collect();
    run::<arena::Memtable>(&recs, &load, repeats);
    run::<boxed::Memtable>(&recs, &load, repeats);
}
