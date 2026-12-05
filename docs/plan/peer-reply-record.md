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

# Peer reply record (decision 11) and the 3-node slow-peer rule (G-3)

Branch `deliverable/S2-peer-record`, from `deliverable/S1-cleanup` at `68b71f6a99`. Serves **FM-CLU-02** (slow peer), and as
inputs **FM-CLU-03** (degraded self) and **FM-NET-04** (a path, not the peer). Design: the phase 1 note
(`peer-record-design.md`, orchestrator's scratchpad), approved with the orchestrator's decisions of 2026-12-05.
Paths: `C/` = `src/java/org/apache/cassandra/`, `A/` = `C/autonomic/`.

## What was built

1. **Core hook** (`C/net/LatencySubscribers.java`): every latency sample now carries a `Source` (READ_REPLY,
   RANGE_REPLY, TIMEOUT, LOCAL, ACCORD), set by its four callers (`ResponseVerbHandler`, `RequestCallbacks.onExpired`,
   `StorageProxy` local reads, `AccordResponseVerbHandler`). `Subscriber.receive(..., source)` is a default method that
   calls `receiveTiming`, so the dynamic snitch receives exactly what it received before; merged subscribers forward
   the source (the old lambda would have dropped it). **This touches `C/net`; owner to know.**
2. **Hot-path recorder** (`A/monitor/sensors/PeerReplyRecorder.java`): one per JVM, subscribed once (the hub has no
   unsubscribe; an `enabled` flag gates it). Per peer: a cumulative 66-bucket log-linear histogram of read reply times
   in microseconds (4 buckets per octave, middle within 12% of any value), range replies and read timeouts counted
   apart, time of the newest reply. Per sample: one map lookup, one atomic increment, one lazy set; no lock, no
   allocation once the peer is known. LOCAL and ACCORD samples are dropped.
3. **Sensor** (`A/monitor/sensors/PeerLatencySensor.java`, every 10 s): 10 s intervals from the cumulative counters;
   per peer the window median and count, newest-reply age, timeouts in the window, and the peer's own history (an
   exponential average of 10 s medians with at least 3 replies, frozen while the peer is slow, established after 6
   intervals). A peer gossip marks down loses its window. Emits 7 new signals (`peer.reply_p50_micros`,
   `peer.reply_samples`, `peer.reply_newest_age_ms`, `peer.reply_baseline_micros`, `peer.read_timeouts`,
   `peer.opinions_slow`, `peer.opinions_healthy`). Publishes this node's opinion of each known peer (S slow, H healthy,
   unknown omitted) in gossip `ApplicationState.X2` (bounded to 4 KB, republished on change or every 60 s), and counts
   the other live nodes' fresh opinions.
4. **Rule** (`A/monitor/sensors/PeerLatencyRule.java`, pure, shared by sensor and detectors): unknown without
   `min_samples` replies in the window, a newest reply younger than the window, and an established history; unknown is
   never slow and never a comparison peer. Slow when the median is at least `own_ratio` x its history, `peer_ratio` x
   the median of the other known peers (at least one needed: 3 nodes work), and `min_excess` above its history; or when
   timeouts are at least `min_timeouts` and `timeout_fraction` of attempts.
5. **`degraded_peer`** (`A/analyze/detectors/DegradedPeerDetector.java`), rewritten: measure is the rule's slowness
   (1.0 at the thresholds). Confirmed (another node says slow, no more say healthy) WARN or CRITICAL at 2x; unconfirmed
   (no other opinion) INFO; contradicted (only "healthy" opinions) not raised, logged at debug. An open diagnosis of a
   peer that turns unknown is held for `dynamic_snitch_reset_interval` + window (the snitch sends it no read before its
   reset), with a `held` evidence entry. The snitch score is evidence only, marked "routing only".
6. **`degraded_self`** (`DegradedSelfDetector.java`): withholds while a peer is slow by the same rule; needs one known
   peer instead of three snitch-scored ones.
7. **Config** `autonomic.peer_latency` (`AutonomicConfig.PeerLatencyConfig`, documented in `conf/cassandra.yaml`):
   `window 120s, baseline_half_life 10m, min_samples 8, interval_min_samples 3, baseline_min_intervals 6,
   own_ratio 3.0, peer_ratio 3.0, min_excess 5ms, timeout_fraction 0.2, min_timeouts 3, publish_opinions true`. The
   retired keys `score_ratio` and `min_peers` of both detectors are ignored with one WARN naming the new keys; an old
   yaml still starts.
8. `failure-modes.md` rows FM-CLU-02 and FM-CLU-03 updated; `PeerDetector`, `Signals` javadocs updated.

## Physical facts verified against the real classes

| Fact | Test |
|---|---|
| Only read callbacks feed the hub (`ReadCallback.trackLatencyForSnitch()` true); write handlers do not, so the record sees reads only | `PeerReplyRecordTest.factOnlyReadCallbacksFeedTheHub` |
| Reply times use `approxTime`, whose error is `cassandra.approximate_time_precision_ms` (default 2 ms): about 2 ms resolution | `PeerReplyRecordTest.factReplyTimesHaveTheApproximateClockResolution` |
| The snitch receives every sample of every source, exactly as before; merged subscribers pass the source; the record keeps READ_REPLY in the histogram, counts RANGE_REPLY and TIMEOUT apart; write callbacks are filtered | `PeerReplyRecordTest.factSnitchReceivesExactlyWhatItDidAndSourcesReachTheRecord`; `DynamicEndpointSnitchTest` passes unchanged |
| Local reads and Accord replies never reach the record | `PeerReplyRecordTest.localAndAccordSamplesAreIgnored` |
| Nanoseconds from the feed are recorded as microseconds | `PeerReplyRecordTest.nanosecondsAreRecordedAsMicroseconds`; in-JVM: a 30 ms delay shows as a ~34 ms median (results below) |
| Histogram bounds, 12% bucket error, no lost counts under 8 threads | `bucketsCoverEveryValueWithinTwelvePercent`, `concurrentRepliesAreAllCounted` |
| A start-up single slow reply does not seed the history; the history freezes while slow; the window forgets | `windowMedianCountAndHistory`, `sensorInputMarksStalePeersByAge`, `timeoutsAreCountedApartInTheWindow` |
| Opinions codec bounded to 4 KB at 100 peers, slow first; X2 is not BasePurge's X1 | `opinionsRoundTripSlowFirstAndBounded`, `opinionStateIsX2AndNotBasePurges` |
| Timeouts reach the record as TIMEOUT through `RequestCallbacks.onExpired` on a real node | in-JVM `PeerReplyRecordTimeoutTest` (results below) |

Not proven by a unit test: that `ResponseVerbHandler` passes RANGE_RSP as RANGE_REPLY (read from code,
`C/net/ResponseVerbHandler.java:85`); the in-JVM runs use single-partition reads only.

Rule logic: `PeerDetectorsTest` (16 tests: 3-node unconfirmed INFO, confirmed WARN/CRITICAL, contradicted not raised,
unknown by count, age and missing history, the 9-node stuck-snitch case, observer slow, small excess, timeouts, hold
and clear, retired keys, degraded_self). `InputCoverageTest`, `NodeSensorsTest`, `DetectorsTest`,
`RuleCorrelatorTest`, `AutonomicConfigTest`, `ProductionSensorsTickTest`, `NodeDetectorsTest`, `ThresholdDetectorTest`
pass (JDK 17). `ant checkstyle checkstyle-test` clean.

## Change after the first in-JVM runs (round 1)

Round 1 (17 runs, 2026-12-05 05:59 to 07:32 PT, code at `6cf8a7f73b`) found two things:

1. **The window median reacts too late.** Once node 3 turned slow, both observers stopped reading it after 10 to
   12 slow replies (the dynamic snitch steers away), so the 120 s window held about 1,750 fast replies and 10 slow
   ones; its median stayed fast until the fast replies aged out, about 120 s later, and then the peer was unknown.
   Node 3 was flagged in 1 of 3 JDK 17 runs. Fix (`55a197d187`): the median is taken over the newest 10 s intervals
   holding at least `min_samples` replies (`PeerReplyRecordTest.recentMedianFollowsTheNewestRepliesNotTheWholeWindow`).
   The approved rule and thresholds are unchanged; only which replies the median covers.
2. **The delayed node judged a healthy peer slow from its own view.** The in-JVM delay filter sleeps on node 3's
   outbound connection, so node 3's own requests to node 2 queued behind its delayed replies: node 3 judged node 2
   slow (own 7.9x, peers 11.7x, median 45 ms). Node 1's gossiped opinion said healthy, so the verdict was
   **contradicted and no diagnosis was raised** (flags of node 2: none). It is a real slow path from node 3, not a
   slow peer. The scenario now reports these verdicts (`slow verdicts by the faulty observer`) instead of failing on
   them; every node's diagnoses are still checked, and every other observer's verdicts.

## In-JVM results (real pressure)

Setup: `PeerReplyRecordScenario` (RF 3, QUORUM, every node coordinating in turn, dynamic snitch at its default
10-minute reset, 3,000 writes, 90 s of baseline reads, 150 s with the fault). Machine: 4 cores, 5 GB, shared with two
other workers' builds (load average 2 to 12); every cluster test held the shared lock. Data per run:
`build/peer-reply-record/<run>/` (`samples.csv`, `summary.txt`), not committed.

**Round 2 (code `55a197d187`, the code on the branch), JDK 17 G1:**

| Run | Result | Slow node flagged by | Healthy node flagged | Largest healthy own / peer ratio (slowness) | Stuck snitch pairs |
|---|---|---|---|---|---|
| 3-node delay | PASS | n2 INFO unconfirmed (n1: 0 replies from n3, unknown) | none | 1.00 / 1.00 (0.00) | 0 |
| 3-node healthy | PASS | - | none | 0.85 / 1.00 (0.00) | 3 |
| 9-node delay | ERROR at teardown (unterminated threads after close); data met every check | n2, n3, n6, n8, n9 WARN confirmed | none | 2.80 / 2.00 (0.67) | 1 |
| 9-node healthy | PASS | - | none | 1.67 / 2.00 (0.56) | 2 |
| 3-node healthy | ERROR before start: accord test jar with Java 21 class files (see below); rerun above | | | | |
| 3-node delay | PASS | n2 INFO unconfirmed (n1: 1,653 replies from n3 but no history yet, unknown) | none | 1.00 / 1.20 (0.00) | 0 |
| 3-node healthy | PASS | - | none | 0.82 / 1.20 (0.00) | 3 |

In the first round-2 3-node run, node 2's verdict on node 3 turned SLOW within one 10 s sensor interval of the delay
(median 36.6 ms against a 3.8 ms history), and node 2 kept reading node 3 (newest reply 20 to 40 s old).

**Round 1 (code `6cf8a7f73b`, window median), for the record:** JDK 17: 3-node delay 1 PASS (n2 INFO) and 2 FAIL
(one: node 3 not flagged, the late-median finding; one: the delayed node's own view, contradicted, no diagnosis),
3-node healthy 3 PASS, 9-node delay 2 PASS (n7 confirmed WARN by 4 and 7 nodes, no healthy flag) and 1 ERROR, 9-node
healthy 2 PASS and 1 ERROR, timeout 1 ERROR at teardown (data: only node 3 had timeouts). JDK 21 ZGC: 3-node delay
PASS (n2 INFO), 3-node healthy PASS, 9-node delay and 9-node healthy ERROR (write timeouts while starting, seeds not
up). Largest healthy ratios in round 1: 3-node 1.01 / 1.00; 9-node 2.90 / 1.50 (slowness 0.48).

**Healthy margins against the thresholds (own 3.0, peer 3.0, excess 5 ms).** No healthy node was flagged in any run
(diagnoses of every node, both rounds). The largest healthy slowness was **0.67** (9-node, round 2: a healthy peer at
13.3 ms against a 6.0 ms history and 6.6 ms for the others), so the margin is **1.5x**, exactly the margin the brief
asked for and no more; with the newest-replies median the 9-node healthy peer ratio rose from 1.5 to 2.0. Thresholds
were not changed. The 9-node runs share 4 cores between 9 nodes and other workers' builds; whether real nodes are
quieter is **unverified**.

**Repeatability not reached:** round 2 (the branch code) has, on JDK 17, 2 x 3-node delay PASS, 2 x 3-node healthy
PASS (plus 1 environment error), 1 x 9-node delay (teardown error, data met every check), 1 x 9-node healthy PASS; no
timeout run and **no JDK 21 run of the branch code** (round 1's JDK 21 runs used the window median). The shared lock was
held by other workers for most of 08:03 to 09:30 PT; the queue was stopped at 09:30 to report.

**Environment finding:** at 16:22 UTC a Java 21 build of accord was published into the shared `~/.m2` and ant copied
it into this worktree (`build/lib/jars`, `build/test/lib/jars`, `lib/`); `check-test-names` then failed on class
version 65. The jars were replaced with the Java 17 build from `~/cassandra-gates`. Shared `~/.m2` is a hazard for
parallel worktrees.

## Gaps for the owner (not built, by decision)

1. **Peers that routing avoids stay unmeasured.** In every 3-node run node 1 could not judge node 3: in most runs it
   had 0 replies from node 3 (the snitch's stuck start-up sample, as in spike round 2); in one it read node 3 only
   from shortly before the delay, too briefly to build a history, and then routing avoided it. Its answer is
   "unknown", so node 2's diagnosis stays **unconfirmed (INFO)** on 3 nodes; on 9 nodes it was confirmed (WARN). Only a periodic probe would keep every peer measured; `Verb.PING_REQ`
   skips the read path (a slow disk would not delay it). Owner decision: a light read probe, ping, or accept.
2. **A peer slow since start-up** has no faster history; the approved rule (own history AND other peers) cannot flag
   it.
3. **Write-only slowness** (for example a slow commit log disk) is invisible: writes never feed the hub
   (`RequestCallback.trackLatencyForSnitch` false). A WRITE source on `AbstractWriteResponseHandler` would cover it.
4. **Failure replies** (`ResponseVerbHandler.java:78-81`) are counted nowhere per peer.
5. **Stock Cassandra side finding:** a node that scores itself worst at the snitch sends every read to two other
   nodes until the reset (spike round 2, point 4).

## Other findings and limits

- **Detection takes about a minute and can then be held up to 12 minutes.** A slow verdict appears within one 10 s
  sensor interval of the fault (round 2), the diagnosis after `for_evaluations` (4) more verdicts; once routing avoids
  the peer, the diagnosis is held for the snitch reset (10 min) plus the window (2 min), then clears.
- **Sensor budget overruns under load.** In the 9-node runs on 4 shared cores, every sensor overran the 200 ms
  budget at times (`hot_partition` 826 times, `compaction` 426, `table` 400, `peer_latency` 72 in one log): CPU
  starvation, not this sensor's cost (it handles at most 12 intervals of 66 counters per peer). Not measured in
  isolation: a microbenchmark of the hot path and the sensor is still to do.
- **9-node runs fail to start or write under contention.** Round 1: 4 of 6 9-node runs after the first two errored
  before any assertion (write timeouts in the write phase, a CMS log initialisation failure, seeds not up), at load
  averages of 5 to 12 from other workers' builds that do not take the lock. Not a finding about the layer; listed
  because it limited the repeatability count.
- **Timeouts in-JVM (round 3, 50% of node 3's read replies dropped):** observers counted node 3's timeouts apart
  (at least `min_timeouts` in 24 samples, at most 6 in the window) while its reply median stayed at its history, and no
  healthy peer had timeouts; but its timeout fraction stayed near 1% (6 timeouts against about 1,200 replies), so it
  was never slow on timeouts and no diagnosis was raised. Why a 50% drop yields so few expired callbacks was not
  found (**unverified**: routing away after the first timeouts, which the snitch receives as 5 s samples). Slowness
  on timeouts is shown end to end from the hub in a unit test only.
- **Round 1:** the timeout run passed its checks but errored at teardown ("Unterminated threads" on node 3 after the cluster
  closed; round 1). Its data: only node 3 had timeouts (up to 2 in the window, both observers), its median stayed at
  3.8 ms. Not rerun.
- **RANGE_RSP** is tagged from code reading only; no in-JVM run used range reads.
- Not run: any JDK 21 run of the branch code; JDK 21 9-node runs (both errored in round 1); the timeout case on the
  branch code; real separate machines; a microbenchmark of the hot path.

## Independent review fixes (`3604956306`)

| # | Finding | Fix | Test (outcome before the fix, from the old code path) |
|---|---|---|---|
| 1 | Timeouts alone made a peer slow with no comparison; an overloaded coordinator (callbacks expiring for every peer) made every peer slow, withheld `degraded_self`, and made `degraded_peer` the root cause of `latency_slo_breach`. Range replies were not attempts. | Slow on timeouts only with at least `min_timeouts`, and a timeout fraction (over read replies, range replies and timeouts, new signal `peer.read_attempts`) at least `timeout_fraction` above, and `peer_ratio` times, the other peers' median fraction. `degraded_self` is not withheld by a contradicted slow verdict, nor when every known peer is slow. | `PeerDetectorsTest.timeoutsOnEveryPeerMakeNoPeerSlowAndBlameThisNode` (before: both peers slow, `degraded_self` withheld), `rangeRepliesCountAsAttempts` (before: 3 timeouts slow), `contradictedSlowPeerDoesNotWithholdDegradedSelf` (before: withheld), `timeoutsWellAboveTheOtherPeerMakeItSlow`; end to end from the hub: `PeerReplyRecordTest.timeoutPathFromTheFeedToTheVerdict` (100 timeouts in 400 attempts: slow when only that peer times out, healthy when both do; before: slow in both) |
| 2 | Observations were timed by `peer.reply_samples`, refreshed every 10 s without new replies: `for_evaluations` could be met on the same ~8 replies (a GC pause, then routing avoids the peer). | The sensor emits `peer.read_attempts` only for a 10 s interval with new attempts, and the detector times observations by it: `for_evaluations` (4) needs four intervals with fresh replies or timeouts. **Choice:** no larger reply count in the median. Round 1 showed observers the snitch steers away after 10 to 12 slow replies; a 30-reply median would mix in their pre-fault fast replies, make them publish "healthy" and contradict the observers that do see the fault. The 4-interval rule covers the GC case instead. | `persistenceCountsOnlyIntervalsWithNewReplies` (before: opened on the second evaluation) |
| 3 | The healthy margin rested on one criterion. | **Not changed.** An excess of `max(5 ms, baseline)` means a median of 2x the history, which `own_ratio` 3.0 already implies (excess at least 2x history), so it adds nothing. The three margins are reported below. | - |
| 4 | The first qualifying interval seeded the history and kept about 94% weight after 6 intervals. | Plain mean until established, then the decaying average. | `PeerReplyRecordTest.historyIsAPlainMeanUntilEstablished` (slow first interval of 180 ms then 3 ms: mean 32 ms; before: about 170 ms) |
| 5a | Severity dropped WARN to INFO during the hold. | A confirmed diagnosis keeps CONFIRMED while held. | `confirmedDiagnosisKeepsItsSeverityWhileHeld` (before: INFO) |
| 5b | History keyed by address survived node replacement. | The track records the host id; a different host id at the address starts a new track. | not unit-tested (needs cluster metadata); read from code |
| 5c | Opinions aged by the publisher's wall clock. | Not fixed: skew beyond the 120 s window would drop or keep opinions wrongly. **Owner question** (age by the receiver's gossip version arrival instead). | - |
| 5d | A frozen history never relearns (a peer slow for good stays "slow" until restart). | Not fixed. **Owner question:** a relearn period like `cache_miss_pressure`'s `relearn_after_ms`. | - |
| 5e | Hot-path contention not measured. | Not done (no microbenchmark). | - |

"Before" outcomes are derived from the old code path, not executed: the new tests use the new `Input` constructor and
signal, so they do not compile against the old code.

## In-JVM results on the final code (`6a480b03e2`)

Round 3a, on `3604956306` (the review fixes without the opinion fix), JDK 17: 3-node slow, 3-node healthy, 9-node slow,
9-node healthy and timeout PASS, then a second 3-node slow FAIL: node 3 not flagged, because node 1 said "healthy" on
a stale, mixed interval and contradicted node 2. Fixed in `6a480b03e2` (healthy opinion only on a reply at most 30 s
old, `PeerReplyRecordTest.healthyOpinionNeedsAFreshReply`), and the matrix was restarted on the final code.

| Run (final code) | JDK 17 #1 | JDK 17 #2 | JDK 21 ZGC |
|---|---|---|---|
| 3-node slow (node 3 +30 ms) | PASS: n2 INFO unconfirmed (n1: 0 replies from n3) | PASS: same | ERROR at start (seeds not up), retry PASS: n2 INFO unconfirmed |
| 3-node healthy | PASS | PASS | **FAIL** (see below): no diagnosis anywhere, but node 1 judged healthy node 3 slow for about 110 s |
| 9-node slow (node 7 +30 ms) | PASS: n7 WARN confirmed by 8 nodes | ERROR at teardown (unterminated thread after close); data: n7 WARN confirmed by 6, no healthy flag | not run |
| 9-node healthy | PASS | ERROR: write timeout while loading data (load average 9.9); a rerun errored the same way (836 s, 0/2 responses) | not run |
| timeout (50% of node 3's replies dropped) | PASS: node 3 reached `min_timeouts` (24 samples), never slow on timeouts, no flag | PASS: same | not run |

No healthy node got a diagnosis in any run. **But one healthy observer's verdict was wrong once (JDK 21, 3-node
healthy):** at 232 s node 1's newest replies from node 3 had a 26.5 ms median against a 3.8 ms history and 3.8 ms for
node 2 (own and peer ratio 6.9, slowness 2.3); node 1 then stopped reading node 3 (newest reply 7 s, then up to 17 s old,
no new attempts), so its "slow" verdict and gossiped S opinion stood for the rest of the window (22 samples, about
110 s). Node 2 read node 3 throughout at 3.8 ms and said healthy, so the verdict was contradicted, and no diagnosis was
raised (one observation interval with new replies, not four). What slowed node 3's replies to node 1 for one interval
is not known (**unverified**: a ZGC or CPU stall, or the path). It is the transient the reviewer described in finding 2:
the observation-interval fix and the confirmation stopped the diagnosis, but a stale slow opinion still lingers for
the window. **Owner decision:** age out a slow opinion too (for example after 30 s without a new reply). The cost is
that nodes the snitch steers away from a really slow peer stop confirming it after 30 s. Not changed in this round.

**Healthy margins on the final code** (largest value of each criterion for a healthy peer, any healthy observer, all
final-code runs; all three were largest in the 9-node runs):

| Criterion | Threshold | Largest healthy | Margin | Where |
|---|---|---|---|---|
| own ratio (median / own history) | 3.0 | 2.03 | 1.48x | 9-node healthy: n2 saw n5 at 15.3 ms against 7.6 ms |
| peer ratio (median / other peers' median) | 3.0 | 2.31 | 1.30x | 9-node slow #2 |
| excess over history | 5 ms | 7.77 ms | **already past** | 9-node healthy, same pair |
| slowness (the smallest of the three; 1.0 raises) | 1.0 | 0.63 | 1.59x | 9-node slow #1: n1 saw n9 at 13.3 ms against 7.0 ms |

The table excludes the faulty node as an observer. On 3 nodes the largest healthy values were 1.06 / 1.16 / 0.2 ms,
except two cases reported plainly: the JDK 21 transient above (6.9 / 6.9 / 22.7 ms, slowness 2.3, no diagnosis), and
the second timeout run, where node 3 itself, as observer, saw **both** of its peers slow (node 2 at 73 ms against a
4.6 ms history, own ratio 15.8): the peer comparison kept them healthy (peer ratio 1.2, slowness 0.40), which is the
"this node is the common factor" case of review finding 1 on a real node. On 9 nodes the margin rests on own and peer ratio
together; excess does not protect at this load. Thresholds were not changed. The 9 nodes share 4 cores with other
workers' builds; real nodes are **unverified**.
