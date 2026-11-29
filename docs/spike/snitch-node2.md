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
