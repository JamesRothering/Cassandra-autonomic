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

# Why a healthy peer scores 1.0 at the dynamic snitch (the "node 2" puzzle)

Status: spike result, 2026-11-29, branch `spike/cluster-size-feasibility`. Serves FM-CLU-02 (slow peer), whose only
input today is the dynamic snitch score (`PeerSensor.java:78-95`, `DegradedPeerDetector.java:33-42`).

## Short answer

**One slow reply during start-up, then no reads at all.** When the 9-node test cluster finishes starting, node 1
receives one read reply from each peer, and these take 90 to 300 ms because every node is still cold. For a moment
that single reply is the only sample the snitch has for each peer. Reads then start and refresh most peers' samples
to about 6 ms, but the peer whose start-up reply was slowest *among those node 1 can avoid* keeps a score of 1.0 (the
worst), and from then on node 1 never sends it a read: the snitch ranks it last, a QUORUM read needs only 2 of the
3 copies, and the other two are always chosen. Without reads it gets no new samples, so the score never changes until
the snitch clears all samples, every 10 minutes by default. Our test runs for about 4 minutes.

It is not a role: it was a different node in different runs (2, 2, 4, 3, 8, 3). It is not a timeout, not severity
and not Accord. My earlier guess that the snitch counts every kind of message was wrong (the code counts only read
replies, `ReadCallback.java:274`, `RequestCallback.java:64`), and the measurements confirm it.

**What it means for the layer:** the snitch score is a routing heuristic, not a measurement. Used as the slow-peer
detector's only input, it raises a false "degraded peer" on a healthy node and hides how slow a really slow node is.
The layer needs its own record of peer reply times (see the last section).

## How it was measured

`SnitchInvestigation` (with `SnitchTraceTest`, `SnitchResetTest`, `SnitchNoSeverityTest`): the workload of
`ClusterSizeFeasibilityTest` (9 nodes in one JVM, RF 3, 3,000 QUORUM writes, 3,000 QUORUM reads, then 9,000 with
node 7's read replies delayed 30 ms; node 1 coordinates everything), plus instrumentation on node 1:

- **Every sample the snitch receives:** `DynamicEndpointSnitch.receiveTiming` rebased with ByteBuddy (as in 81
  existing dtests); for each call the peer, the latency, the value the snitch stores (whole milliseconds), and the
  caller (a stack walk), which shows whether it came from a reply, a local read or `RequestCallbacks.onExpired` (a
  timeout).
- **Every second:** each peer's score, sample count and sample median (by reflection on the snitch's private
  `samples`), and its gossiped severity.
- **Reads per peer per second:** an outbound message filter counting the READ_REQ messages node 1 sends to each peer.
- Output: `build/snitch-investigation/<run>/` (`samples-instance.csv`, `timeline.csv`, `reads.csv`, `nodes.csv`,
  `phases.csv`, `ring.txt`; not committed: run data).

JDK 17, this 4-core VM. Runs were serialized with the PIT worker's runs through a lock, so no two heavy runs
overlapped; `ps` before each run showed no other heavy process.

## Results per hypothesis

| Run | Peer stuck at 1.0 | Its samples | READ_REQ node 1 sent it (whole run) | Note |
|---|---|---|---|---|
| feasibility 1 (no instrumentation) | n2 | not recorded | not recorded | |
| feasibility 2 (no instrumentation) | n2 | not recorded | not recorded | n6 at 0.41 recovered once reads reached it |
| E1, default | n4 (and n9 at 0.86) | 1 sample, 170 ms (n9: 147 ms), at start-up | **0** (n9: 0) | ~12,000 reads to the other peers |
| E4 run 2, default | n3 | 1 sample, 129 ms | **0** | |
| E4 run 3, default | n8 | 1 sample, 136 ms | **0** | n4's start-up sample was larger (167 ms) but reads reached it and it recovered |
| E5, severity off | n3 | 1 sample, 203 ms | **0** | |
| E3, reset every 30 s | none for long | | | see below |

- **H1, a timeout recorded as a sample: refuted.** 0 timeout samples in 5 instrumented runs (about 27,000 samples
  each). The stuck sample is an ordinary reply that arrived 0.1 to 0.3 s after the cluster finished starting.
- **H2, avoidance keeps it stuck: confirmed.** In every instrumented run the stuck peer received 0 reads from node 1
  for the whole run while every other peer received thousands, and its sample count stayed at 1. With the reset at
  30 s (E3) nothing stays stuck: the start-up samples are gone by the first reset and every peer gets reads again
  (n2 to n9: 255 to 863 reads in the baseline phase, 1,546 to 2,942 in the delayed phase, except the delayed node 7).
- **H3, a role (CMS member, start order): refuted.** Node 1 is the only CMS member in every run, nodes start in order
  1 to 9 (gossip generations 2 to 3 s apart), and the stuck peer was n2, n2, n4, n3, n8, n3. Which peer gets stuck
  depends on how slow its start-up reply happened to be and on whether node 1 can avoid it (its replica sets on the
  ring), so it varies from run to run.
- **H4, severity or Accord: refuted.** Gossiped severity was 0.0 for every peer at every second of every run, and
  switching severity off (E5) gave the same picture. No sample came from `AccordResponseVerbHandler`: the callers were
  `ResponseVerbHandler.doVerb` (replies, about 20,000 per run) and `StorageProxy$LocalReadRunnable` (node 1's own
  local reads, about 6,800). Writes add no samples (none were recorded during the write phase).

## Three more properties of the snitch that matter for the detector

1. **A score is relative to the worst peer, not a latency.** `score = median / max median` (`DynamicEndpointSnitch.java:290-300`, the division at :300).
   A stuck peer at 170 ms makes everyone else's score tiny: the delayed node 7 (median 36 ms, six times its
   neighbours) scored only 0.21 in E1. In E3, without a stuck peer, it was the worst (1.0) from about 40 s into the
   delay until the end.
2. **A peer with one or two samples can still be "worst".** Even with the 30 s reset, a peer that got one sample
   after a reset and was then avoided held 1.0 until the next reset (n3, 1 sample of 23 ms, for about 30 s). The
   delayed node itself was avoided almost completely once it looked slow (14 reads out of about 9,000) and was scored
   on 2 or 3 samples. The score does not say how many samples it rests on.
3. **Whole milliseconds.** The snitch stores `unit.toMillis(latency)` (`DynamicEndpointSnitch.java:263`), so a
   sub-millisecond reply is stored as 0: 2,630 of node 1's 2,964 local read samples in E1 were 0.

## Implications for FM-CLU-02 and the slow-peer rule

- **False positives today.** With the current rule (score at least 2 times the median of peers, at least 3 peers),
  the stuck peer is "degraded" (1.0 against a median of about 0.04) on a cluster with no fault, for up to 10 minutes
  after start-up, and again whenever an avoided peer keeps a stale sample. This is the same class of failure as G-4: the
  layer would act on a healthy cluster.
- **The rule accepted for 3 nodes (each peer against its own history, against the other peer, and confirmed by the
  other node) needs an input that knows how old and how many its samples are.** A peer with no fresh samples is
  *unknown*, not slow.
- **Proposal: the layer keeps its own peer-latency record.** It can subscribe to the same feed as the snitch
  (`MessagingService.instance().latencySubscribers.subscribe(...)`, as `DynamicEndpointSnitch.java:275` does)
  and keep, per peer: microseconds (not whole milliseconds), sample count and the age of the newest sample, a
  per-peer history for "against its own history", and timeouts counted apart. It costs one call per read reply. The
  snitch score stays as evidence of how reads are being routed, not of how slow a peer is. **Owner decision.**
- **Test fix.** `ClusterSizeFeasibilityTest` now sets `dynamic_snitch_reset_interval: 30s`, with the reason in its
  comment, so the start-up sample cannot pin a peer for the whole test; its assertion (the delayed node has the worst
  score) is unchanged. With it the test passed (one run, 254 s); without it, it failed in both earlier runs.

## Not checked

- **What the start-up read is.** One read reply per peer arrives at node 1 within 0.3 s of the cluster finishing
  start-up; the hook records the caller (`ResponseVerbHandler`) but not the request. A system-table read at start-up
  (for example the role manager's check) is a guess, **unverified**.
- Only node 1 was instrumented; the other eight coordinators have their own snitches and were not looked at.
- Real separate machines, JDK 21, a 3-node cluster (the gauntlet's): the mechanism does not depend on the cluster size
  (a QUORUM read on RF 3 can always skip one replica), so a stuck peer is expected there too, **unverified**.
- How often a stuck peer arises on a long-running cluster (after start-up the 10-minute reset clears it; a stale
  sample can recur whenever a peer is avoided).

## Round 2 (2026-11-29): the start-up read, all nine snitches, and three nodes

Ordered by the owner after round 1: find out what the start-up read is, look at every node's snitch instead of only
node 1's, and check the same thing on a 3-node cluster.

**Words used below.** The *snitch* is the part of each node that ranks the other nodes for reads (the dynamic snitch,
`DynamicEndpointSnitch`). Its *score* for a node is that node's median reply time divided by the slowest median it
knows, so the slowest always scores 1.0. A *sample* is one recorded reply time. *Replication factor 3* means every row
is stored on 3 nodes; a *QUORUM* read needs answers from 2 of those 3, a read at *ONE* from 1. A *stuck* peer is one a
node holds at most 2 samples for and sends no read to for the whole run, so its score cannot change. The *cluster
metadata service* is the small group of nodes that keeps the cluster's metadata log (here only node 1).

### How it was measured

New test code: `SnitchAllNodesInvestigation` (with `SnitchAllNodes9Test`, `SnitchAllNodes9ResetTest`,
`SnitchAllNodes3Test`). Same workload as round 1 (3,000 writes, 3,000 reads, then 9,000 reads with one node's read
replies delayed 30 ms; replication factor 3, QUORUM), with two changes: **every node is instrumented**, and **every
node coordinates reads in turn** (read k goes through node k mod n), so every snitch is in use. On every node the test
records every snitch sample (peer, microseconds, caller), every read request the node sends with its table, kind, read
level, callback and the calling code (24 frames), every reply to a read with its table, and once a second the score,
sample count and median for each peer, including the node itself. The test side counts read requests per sender and
receiver per second. The nodes' logs give the time each internode connection was opened.

| Run | Nodes | Delayed node | Snitch reset | Started (this VM, JDK 17) |
|---|---|---|---|---|
| R2-a | 9 | 7 | 10 min (default) | 05:06, 6.5 min |
| R2-b | 9 | 7 | 30 s | 05:15, 5.5 min |
| R3-1, R3-2, R3-3 | 3 | 3 | 10 min (default) | 04:54, three fresh clusters in 11 min |

All runs passed. Before each, `ps` showed no other heavy process (the PIT run was paused and waiting).

### R1: what the start-up read is

**It is the role manager checking whether a login role exists, on every node, at start-up.** The calling code
recorded on every node ends in `AbstractDefaultRoleInitializer.hasExistingRoles` <
`AbstractDefaultRoleInitializer.initializeDefaultRoleIfNeeded`, reached from `CassandraRoleManager.setup`
(`CassandraRoleManager.java:226-248`), which `StorageService.doAuthSetup` calls (`StorageService.java:1135-1139`)
when a node starts (`CassandraDaemon.java:432`). The check (`AbstractDefaultRoleInitializer.java:55-63`) runs up to
three queries on `system_auth.roles`:

1. the default role `cassandra` at ONE;
2. the same at QUORUM, if the first found nothing;
3. `SELECT * FROM system_auth.roles LIMIT 1` at QUORUM, if both found nothing: a scan over the whole ring.

On a new cluster no role exists yet, so all three run, and the third asks every node. That is why each node gets
exactly one reply from each peer right at start-up: in R2-a, node 1 got one `system_auth.roles` reply from each of
its 8 peers and nothing else from them before the workload. 8 of 9 nodes sent queries 1 and 2 to node 5; node 5 sent
none, because the default role's row lives on node 5 and `system_auth` keeps one copy by default (`cassandra.system_auth.default_rf` 1, `CassandraRelevantProperties.java:627`, `AuthKeyspace.java:164`), so node 5 answered
from its own disk. (In the 3-node runs the same role lives on node 2, which likewise sent none.) The send hook did not
record the third, ring-wide query, though its replies were recorded (with their table) by the reply hook; why the
send was missed was not found.

**Why the first replies are slow.** The first reply from a peer arrives 9 to 812 ms after the request (R2-a, 72 node
pairs, median 110 ms); later replies take 3 to 12 ms.

| First sample of a pair (R2-a) | Pairs | Median reply time | Of which: opening the connection |
|---|---:|---:|---:|
| The request opened the pair's connection for small messages | 47 | 143 ms | median 52 ms (from the send to "successfully connected" in the sender's log) |
| The connection was already open | 25 | 25 ms | - |

In the 3-node runs the query at ONE took 64 to 86 ms (opening the connection: 18 to 37 ms of it), and the QUORUM query
to the same peer just after it took 5 to 14 ms. So **opening the connection is about a third of the delay; the rest is
the nodes still being cold** (nine nodes starting together on 4 cores, code not yet compiled by the JIT, the just-in-time
compiler). The two were not separated further: **unverified** which of the remaining causes dominates.

**On a real node** (started with `bin/cassandra`) the same check runs at every start, through the same code
(`CassandraDaemon.java:432`), but asynchronously about 10 s after start-up (`cassandra.superuser_setup_delay_ms`,
default 10,000, `CassandraRelevantProperties.java:625`, used at `CassandraRoleManager.java:534-553`). The ring-wide
scan runs only when neither query finds the default role: on a new cluster, and on a cluster where the `cassandra`
role was removed (a common hardening step); with other roles present the scan may stop at the first range that has
one. A real node also opens its internode connections at start-up with ping messages
(`StartupClusterConnectivityChecker.java:209-210`), which should remove the connection part of the delay. Not run on a
real node: **unverified** how slow these replies are there. Any first reply that is slow and is then avoided produces
the same stuck peer, whatever sent it.

### R2: all nine snitches

**R2-a (default reset, 10 min): 8 stuck peers at 6 of the 9 nodes, and 6 nodes rank themselves the worst.**

| Node | Stuck peers (score, its one median) | Its own score (samples, median) | Worst by score at the end | Delayed node 7: median, against the other fresh peers' median |
|---|---|---|---|---|
| 1 (metadata service) | n2 (1.0, 172 ms) | 0.0 (100, 0 ms) | n2 | 64 ms against 10 ms |
| 2 | n6 (0.82, 143 ms), n9 (1.0, 175 ms) | 0.0 (100, 0 ms) | n9 | 36 ms against 7 ms |
| 3 | none | **1.0** (1, 179 ms) | **n7** | 81 ms against 9 ms |
| 4 | none | **1.0** (1, 283 ms) | n9 | 41 ms against 7 ms |
| 5 | n2 (0.42, 64 ms) | **1.0** (3, 151 ms) | n2 | 37 ms against 10 ms |
| 6 | n4 (0.70, 155 ms), n9 (1.0, 222 ms) | 0.0 (100, 1 ms) | n9 | 40 ms against 4 ms |
| 7 (delayed) | n4 (0.39, 98 ms) | **1.0** (1, 249 ms) | n4 | - |
| 8 | none | **1.0** (1, 174 ms) | n2 | 38 ms against 8 ms |
| 9 | n3 (0.77, 166 ms) | **1.0** (1, 216 ms) | n3 | 40 ms against 7 ms |

- **Stuck peers are common and do not coincide much:** 8 pairs; n2, n4 and n9 are each stuck at two nodes, the rest
  at one. Which pairs get stuck depends on each node's own start-up replies and on which copies it can skip.
- **New: a node can avoid itself.** A node's reads of its own copy are measured from the start of the client request
  (`StorageProxy.java:2803`), and the snitch does not treat the node itself differently from the others
  (`DynamicEndpointSnitch.java:162-180`). Six nodes recorded one to three slow local reads at start-up (151 to 283 ms),
  scored themselves 1.0, and never read their own copy again: every read they coordinated went to two other nodes. The
  three that escaped (1, 2, 6) kept reading locally; node 1 reads the metadata log from its own disk thousands of
  times. In the 3-node runs node 2 sent every one of its reads to both of its peers (3,982 to each in R3-1) instead of
  reading its own copy and one peer's.
- **The delayed node is clear in the medians, not in the scores.** At every observing node node 7's median was 36 to
  81 ms against 4 to 10 ms for the other peers it was reading from (4 to 10 times). By score it was the worst at only
  1 of the 8 observers at the end (node 3); at the other 7 a stuck peer or the node's own stale sample outranked it.

**R2-b (reset every 30 s): nothing stuck, everyone agrees, but on almost no samples.** 0 stuck pairs, every node's own
score normal (0.0 to 0.06, 28 to 55 local samples), and all 8 observers ranked node 7 worst at the end; the ranking
settled 59 to 121 s after the delay began (resets every 30 s made it flip before that). But once node 7 looked slow,
the observers almost stopped reading from it: 5 to 8 reads each during the delay (node 5: 44), against 54 to 99 each
before it, so at the end every observer's score for node 7 rested on 1 or 2 samples.

### R3: three nodes

The same picture in all three runs:

| | R3-1 | R3-2 | R3-3 |
|---|---|---|---|
| Node 1 (metadata service): stuck peer | n3: 1 sample, 24 ms, 0 reads all run | n3: 1 sample, 46 ms, 0 reads | n3: 1 sample, 43 ms, 0 reads |
| Node 1: reads to n2 | 3,982 | 3,992 | 3,987 |
| Nodes 2 and 3: own score | 1.0 (3 and 1 samples, 75 and 80 ms) | 1.0 (48 and 68 ms) | 1.0 (41 and 76 ms) |
| Node 2's view of the delayed node 3 | 3 ms before, 34 ms during (100 samples) | 3 ms, 34 ms | 3 ms, 34 ms |
| Node 3's view of nodes 1 and 2 | 3 ms, unchanged | 3 ms, unchanged | 3 ms, unchanged |

- **Each QUORUM read uses the local copy plus one peer only on node 1.** Nodes 2 and 3 had scored themselves out and
  sent every read to both peers (see R2). Node 1, holding a stale sample for n3, read only from n2.
- **So node 1 never measured the slow node.** Node 3 became slow while node 1 had sent it no read since start-up; node
  1's only information about node 3 was the one start-up sample. Only node 2 saw node 3 slow down.
- **The current detector never fires on 3 nodes** (it needs 3 scored peers; each node has 2): every node, every run.
- **The rule accepted for 3 nodes** (a peer against its own history and against the other peer, confirmed by the
  other node): node 2 would flag node 3 in all three runs (11.3 times its own history, 11.3 times the other peer, 100
  samples). The confirmation could not come: the other observer, node 1, had no fresh information about node 3 (1
  sample from start-up, 0 reads). Its honest answer is "unknown", not "agree" or "disagree".

### Answers

| Question | Answer |
|---|---|
| What is the start-up read? | The role manager's check for an existing login role (`AbstractDefaultRoleInitializer.java:55-63`), run by every node at start; on a new cluster its last query scans the whole ring, so every node reads once from every other node. **Confirmed** (calling code recorded on every node). |
| Why is it slow? | First use of each connection and cold nodes: about a third is opening the connection (median 52 of 143 ms), the rest is not separated. **Partly confirmed.** |
| Does it happen on a real node? | The same code runs at every start, about 10 s after start-up; the ring-wide part only when the default role is missing. **From code, not run.** |
| Do other snitches get stuck too? | Yes: 6 of 9 nodes, 8 pairs, and 6 nodes stuck on themselves. **Confirmed.** |
| Does every snitch see the slow node? | In the medians, yes (4 to 10 times the other peers at all 8 observers). By score, 1 of 8 with the default reset; 8 of 8 with a 30 s reset, but then on 1 or 2 samples. **Confirmed.** |
| Same on 3 nodes? | Yes, in all 3 runs: a stuck peer at node 1, nodes 2 and 3 stuck on themselves, and only one node measures the slow node. **Confirmed.** |

### Implications for FM-CLU-02 and for the layer's own peer record (decision 11)

1. **The snitch cannot be the detector's input, at any cluster size.** Stuck peers and stuck selves appeared in every
   run with the default settings.
2. **The layer's own record (accepted, decision 11) needs, per peer:** times in microseconds; the sample count and the
   age of the newest sample; each peer's own history; timeouts apart; and **the node's own local reads kept apart**,
   because they are measured from the start of the client request and are not comparable with peer replies.
3. **A node only learns about the peers it reads from, and the snitch steers it away from exactly the peer that looks
   slow.** In 3 of 3 three-node runs the second observer had nothing to confirm with. The 3-node rule must treat "no
   fresh information" as unknown, and the layer needs a way to keep every peer measured: for example a small periodic
   probe to each peer, which Cassandra's internode ping message (`Verb.PING_REQ`, `Verb.java:243`) might provide
   (**unverified** whether its reply time reflects a slow read path; a slow disk would not delay a ping). **Owner
   decision** (it adds a little internode traffic).
4. **A side finding about stock Cassandra:** a node that scores itself worst sends every read to two other nodes
   instead of one for up to 10 minutes after start-up (until the snitch's reset), which doubles the read traffic it
   sends. Seen in this in-JVM setup only; **unverified** on real machines.

### Not checked (round 2)

- A real cluster on separate machines, JDK 21, a longer run (only the start-up period and about 5 minutes after it).
- Why the send hook missed the ring-wide role query (the replies were recorded).
- Which part of the cold-node delay beyond the connection is the JIT, CPU contention or something else.
- Whether a stuck self happens on a real node; there the start-up order and the 10 s delay of the role check differ.
