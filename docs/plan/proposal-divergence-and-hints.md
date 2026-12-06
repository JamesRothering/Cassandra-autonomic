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

# Proposal: copies that disagree, hints, and a better snitch

- **Status:** proposal for the owner, 2026-11-28 21:30 PT. Nothing here is built. It reworks the four points of my earlier "my proposal" (repair debt per node, sampled checks in quiet hours, suspect ranges first in the repair schedule, a catalogue row and story) with the owner's points of 21:30: improve the snitch, check rarely read data in quiet hours, track and manage hints.
- **Words used:** a *copy* is one replica of a piece of data (3 copies with replication factor 3). A *coordinator* is the node that receives a client's request and asks the copies. *Read repair* is the coordinator writing the newest version back to a copy whose answer was out of date. *Repair* (anti-entropy repair) is nodes comparing whole ranges of their data and sending each other what differs. A *hint* is a write a coordinator stores for a copy that was down, to replay when it comes back. The *hint window* is how long a coordinator keeps storing hints for a down node (`max_hint_window`, 3 hours by default).

## 1. Answers first

**"Feed the snitch."** The snitch keeps recent reply times per peer and steers reads to the fastest copies. Feeding it means adding the layer's probe-read times to those samples, so a peer the snitch avoids still gets fresh numbers and cannot stay "worst" on one stale reply. The owner's view is right: there is no reason to leave a known flaw in place in our own fork. **Proposed: improve the snitch** (P1 below). The cost is small; the one risk is that it changes how stock Cassandra routes reads, so it gets a switch and a gauntlet comparison before it becomes the default.

**Does a read ask all copies?** No, not in this version. The coordinator asks exactly as many copies as the consistency level needs: 2 of 3 for QUORUM (`ReplicaPlans.java:833-834`), plus one more only if the table's speculative retry setting is `ALWAYS`, or later if the first replies are slow (speculative retry, by default after the 99th percentile of read time). The behaviour remembered, where some reads went to every copy and the extra answers were repaired in the background, was `read_repair_chance`; it was **removed in Cassandra 4.0** (`NEWS.txt:964-966`, CASSANDRA-13910). So the third copy is compared only when a read happens to reach it. P5 below brings a better version of that feature back, under the layer's control.

## 2. Where disagreement comes from, and what the layer can already see

Copies disagree because one copy missed writes. Each cause is an event on a known node at a known time:

| Cause | What the layer can observe | Certain or possible divergence |
|---|---|---|
| Node down, hints stored for it | Hints written per target node, hints on disk | Possible, cleared when its hints replay |
| Node down longer than the hint window: coordinators stop storing hints (`StorageProxy.java:3025-3040`) | Down time from gossip against `max_hint_window` | **Certain**: those writes exist nowhere for that copy |
| Hints fail or time out on replay (FM-CLU-17) | `HintsServiceMetrics` failed, timed out | Certain for the failed ones |
| Hints expire before replay: a hint lives only as long as the smallest `gc_grace_seconds` of its tables (`Hint.java:132-135`; 10 days by default, `TableParams.java:446`) | Hint age against that limit (**unverified**: no expiry counter found yet) | Certain |
| A replica drops writes under load | Dropped `MUTATION` messages on that node | Certain |

So disagreement concentrates on the node that missed writes, in the token ranges it holds, from the time it started missing them, as the owner expected.

## 3. The reworked proposal

**P1. A better snitch** (owner, 21:30). Fix what the investigation found (`docs/spike/snitch-node2.md`): probe replies feed it, so no peer stays scored on one stale sample; a node's own local reads are timed from the start of the local read, not of the client request (`StorageProxy.java:2803`); times in microseconds instead of whole milliseconds (`DynamicEndpointSnitch.java:263`); a score carries how many samples it rests on and how old they are. With a setting to keep the stock snitch, and a gauntlet comparison.

**P2. Probe reads** (owner, 21:09, with decision 11). Each node sends a tiny read of the layer's own table to each peer every few seconds, directly to that peer over internal messaging. Feeds the layer's own peer record and the snitch (P1). Before a node takes client traffic, a few probe rounds warm the read path; round 2 of the investigation found the cold first reads take a median of 110 ms against 3 to 12 ms later, a third of it opening connections.

**P3. A divergence ledger.** The layer records every event of the table in section 2 as an entry: which node, which token ranges, from when to when, certain or possible, and what closes it (hints fully replayed, a check found nothing, a repair finished). This replaces the earlier "repair debt per node" with something that knows *why* and *where*. Per token range it also keeps "last verified at". It is the input of P4 to P6 and part of the garbage debt of story 3.

**P4. Hints: track the whole life, and manage the window.**

- Track per target node: hints written, bytes on disk, replayed, failed, timed out, expired, and writes not hinted because the window was exceeded.
- Manage the window: while a node is down, the layer may extend `max_hint_window` (settable at run time, `nodetool setmaxhintwindow`), following the owner's rule: **keep storing hints unless it is shown to cost more than the alternative.** The alternatives are repair of that node's ranges (every copy reads all its data in those ranges, then sends what differs) or replacing the node (all its data streamed again). Keeping hints costs disk on every coordinator in proportion to the missed writes, and replay work when the node returns. The layer computes both from measured numbers and writes the calculation into the decision record.
- **One hard limit:** a hint older than the smallest `gc_grace_seconds` of its tables is thrown away, because replaying it could bring deleted data back (`Hint.java:132-135`). The window can grow up to that limit minus the replay time, not beyond. Going beyond means raising `gc_grace_seconds`, which delays tombstone purging: a trade-off the layer can also compute, but one the owner should rule on.
- The window is one setting for all down nodes on a coordinator, not per target, and it has to be the same on every coordinator: changing it is a cluster action, through the ledger and its approval rule.

**P5. Checking copies during reads, adjustable** (the owner's "100%"). A share of client reads also asks the copies the read would not otherwise ask, with digests (a small checksum instead of the data), and repairs any mismatch. The share is set by the layer: low in general, up to 100% for the ranges the ledger marks as suspect. 100% everywhere would add one read request per QUORUM read at replication factor 3 (50% more reads on the copies, digests only over the network): measured first, not assumed.

**P6. A verifier in quiet hours** (the owner's daemon). The layer walks token ranges when demand is low, in this order: suspect ranges from the ledger; then rarely read data (each sstable already keeps a read rate, `SSTableReader.java:290`, used by compaction to find cold sstables); then everything else, so that every range is verified within `gc_grace_seconds`. For each partition it compares digests from all copies, and read repair fixes a mismatch at once. It records what it covered and what it found, which gives a measured divergence rate per node.

- **Against repair**, honestly: both read all the data of a range on every copy. The verifier is incremental, can stop and resume at any partition, follows the ledger's priorities, fixes single partitions instead of streaming whole blocks (repair compares trees of hashes and sends every block whose hash differs, often far more than what differs), and needs no large validation compaction. It costs many small requests instead of one tree exchange, and it does not mark data "repaired" the way incremental repair does. **Whether it is cheaper is unmeasured.** Proposed measurement: the same data with a known amount of divergence, checked by the verifier, by preview repair and by full repair; disk read, network, time and client latency for each.
- Ranges where the verifier finds a lot go to the front of the repair schedule (this version has an automatic repair scheduler, `repair/autorepair/`).

**P7. Catalogue and stories.** New rows: copies disagreeing with nobody having read them (FM-DAT-07); writes not hinted or hints expired (FM-CLU-18). Rows to update: FM-RD-06 (read repair storm), FM-CLU-17 (hints not draining), FM-DAT-04 (repaired data inconsistent). One new user story covering P3 to P6, tied to story 3 (garbage debt), and P1 and P2 into the slow-peer work.

## 4. What to measure before building

1. The verifier against preview repair and full repair (P6).
2. The cost of checking 100% of reads (P5).
3. The improved snitch against the stock one in the gauntlet (P1).
4. Hint disk and replay cost against repair time, for a node down 1, 3, 12 and 48 hours (P4), to calibrate the rule.

## 5. For the owner, when fresh

- Whether P1 to P7 is the right shape, or what to change.
- P4: the `gc_grace_seconds` limit; whether raising it to keep hints longer may ever be the layer's choice.
- P5: a low general share with 100% for suspect ranges, rather than 100% everywhere, until measured.
- The order of work: measurements first (section 4), then the ledger (P3), since P4 to P6 depend on it.
