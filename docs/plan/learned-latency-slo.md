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

# Learned latency SLO (finding G-4)

Branch `deliverable/S2-slo-baseline`. Owner approval of G-4: `docs/plan/report-2026-11-28.md:203` ("Accept: learn the
latency SLO from each node's baseline"). Premise: PRE-10, derived settings (`docs/architecture/premises.md:237-245`):
a setting computed from hardware and load, where the configured value "becomes an optional ceiling".

## Design

**Problem.** `latency_slo_breach` compared each p99 with a fixed SLO, 50 ms read and 20 ms write by default
(`AutonomicConfig.java`, `SloConfig` before this change). With no fault, on this VM the p99 was about 1.8 times the
default, the diagnosis opened at baseline and the layer started throttling compaction (`report-2026-11-28.md:66-69`):
it managed a healthy cluster. A fixed default is a guess about hardware and workload the layer can measure.

**Failure-mode rows served.** FM-CLI-01 (traffic spike; detector `LatencySloBreachDetector`,
`docs/architecture/failure-modes.md:244`), FM-CLU-03 (degraded self; `DegradedSelfDetector` judges the node's
coordinator p99 against the same SLO, `:259`), and the rows whose cause is attached to a latency breach by the
correlator (`RuleCorrelator.java:91-111`: compaction backlog, GC, cache misses, pool saturation, hot partition,
tombstones, degraded peer; FM-WRT-01 at `:195`). **Gap:** no row describes "the layer acts on a healthy node because a
threshold does not fit it" (what G-4 observed). Proposed: a new FM-AUT row; not added here (the catalogue is the
owner's).

**What was there to reuse.** `BaselineDriftDetector` does not learn latency: it reports knobs whose live value differs
from `cassandra.yaml` (`BaselineDriftDetector.java:43-47`), so it is not the right baseline. The nearest model is the
cache reference of ADR-046 (`CacheMissPressureDetector.java:36-49`): the detector keeps its own history (the
observation store keeps only 30 minutes), breaching points are not learned, and a breach longer than
`relearn_after_ms` is learned. That reference is **not** persisted: "a restart starts over" (ADR-046, Consequences,
`docs/DECISIONS.md:767-781`). The learned SLO follows the same pattern, with persistence added (below).

**Built** (`src/java/org/apache/cassandra/autonomic/analyze/detectors/LatencySlo.java`, shared by
`latency_slo_breach` and `degraded_self`, created in `Detectors.build`):

1. **Per request class, per subject.** Read and write, for the node (coordinator latency,
   `client.{read,write}_latency_p99_micros`) and for each table (local latency, `table.{read,write}_latency_p99_micros`).
2. **Baseline** = the median of the subject's own p99 samples over `slo.learning_window` (default 1 h). At most one
   sample per window/120 (30 s by default) is learned: the p99 describes about the last 90 s of operations
   (decay half-life 60 s, `DecayingEstimatedHistogramReservoir.java:161-162`), so closer samples add little
   (`docs/spikes/guard-traffic-floor.md:179-180`). The median, not the mean, so a few slow minutes do not move it.
3. **Traffic floor.** A sample is learned, and a learned SLO judged, only when the class had at least
   `safety.guard_min_ops_per_sec` (default 10) operations a second in that sensor interval: ADR-045's floor
   (`docs/DECISIONS.md:753-765`). Below it the p99 rests on a few decayed operations and even moves with no
   operation at all, by rounding of decayed counts (fact test `anIdleClassP99MovesWithoutAnyOperation`: 51012 us to
   1109 us after three idle minutes); the spike measured a max/median spread of 4.3 at 2 ops/s against 1.20 to 1.44 at 10
   and 50 ops/s (`guard-traffic-floor.md:215-219`).
4. **Learned SLO** = `max(slo.learned_floor, baseline x slo.learned_multiplier)`, defaults 5 ms and 3.0. The
   multiplier leaves about 2x margin over the healthy spread above (1.44); the floor keeps a fast node (a 0.4 ms
   p99) from breaching on a single GC pause or a bucket step (buckets are about 20% apart, ADR-045 context). Both
   numbers are **assumptions** to be confirmed by the owner (questions below); the real-node test reports the spread
   it saw.
5. **Freeze.** Nothing is learned for a subject while a `latency_slo_breach` (or, for the node, `degraded_self`) on it
   is active, nor from a sample at or above the raise threshold of the SLO in effect until the p99 is back below the
   clear threshold (this covers the `for_evaluations` before the diagnosis opens). After `slo.relearn_after` (24 h,
   as ADR-046) of continuous breach the new level is learned, so a deliberate workload change is reported for a day.
6. **Cold start.** No learned SLO until at least 10 samples spread over `slo.min_learning` (30 min). Until then the
   class has no SLO: the detectors measure nothing for it, so they never breach (`autonomic_status` says
   `learning (n samples ...)`).
7. **Restart.** Each established baseline is written to `system_autonomic.local_state` (key
   `latency_slo/<read|write>/<subject>`, value `v1:<baseline>@<time of the newest learned sample>@<table id>`) at most
   every 5 minutes and only after a new sample was learned, on the control thread with the diagnosis writes. After a
   restart the stored baselines are read once, before the detectors run (a failed read is retried and nothing is
   written meanwhile), and used at once until the node has learned a fresh baseline. An entry whose newest sample is
   older than `history_ttl` (30 days), of another format version, or of a table id other than the current table's (a
   table dropped and recreated under the same name) is ignored; a restored class not seen again within
   `relearn_after` is forgotten. So a node that restarts keeps its SLO and does not learn a degradation it restarts
   into. Rows of dropped tables are not deleted from `local_state` (they stop being used after `history_ttl`).
8. **Precedence.** `slo.read_latency_p99` / `write_latency_p99` are now unset by default. Set by the operator, that
   value is used for the class, from the first evaluation, judged whatever the traffic (as before); the learned
   value is still computed and shown as evidence. Unset, the learned value is used. *This precedence was chosen by the
   orchestrator; it is owner question 1.*
9. **Exposure.** Evidence of each latency diagnosis: the p99 of each class as `<p99> us (<op> slo <slo> us)`, or
   `<p99> us (<op> slo unjudged)` for a class not judged (no SLO yet, or a learned SLO without traffic), which the
   policies that pick the worse class from this text (`YieldBackgroundPolicy`, `DegradedSelfPolicy`) read as ratio 0; `<op>_slo_source` (`operator`, `learned`, `none`),
   `<op>_slo_learned_micros`, `<op>_slo_baseline_micros`. `system_views.autonomic_status` (the SLO was shown in no
   virtual table before) gains `latency_slo.read`, `latency_slo.write` (the node) and `latency_slo.table_classes`.
   The learned values are not emitted as signals: detectors do not write to the observation store.

**Unchanged.** Severity (CRITICAL at 2x the SLO, `LatencySloBreachDetector.java`), the raise and clear thresholds
(`slo_multiple` 1.0, clear 0.8) and every policy. So CRITICAL, which `RequestThrottlePolicy` needs
(`RequestThrottlePolicy.java:160`), is 6x the baseline with the defaults (or 2x the floor).

**Known limits.** A degradation that grows slower than the window moves the median and is learned (as ADR-046). The
learned value with an operator SLO set uses the operator's SLO for its freeze, so it may learn a level between the two.

## Owner questions

1. Precedence: operator SLO wins, learned one shown as evidence (orchestrator's choice). Alternative: the operator
   value as a ceiling (PRE-10's wording: "the setting becomes an optional ceiling"), i.e. `min(operator, learned)`.
2. Defaults `learned_multiplier` 3.0 and `learned_floor` 5 ms (assumptions; numbers from the test runs below).
3. Cold start of 30 minutes without latency diagnoses on a new node (a restarted node keeps its baseline).
4. A new failure-mode row for "the layer acts on a healthy node" (G-4).
5. Upgrade: a `cassandra.yaml` that set only `read_latency_p99` used to get a 20 ms write SLO and now gets a learned
   write SLO; should an operator value for one class imply the old default for the other?
6. Upgrade: a class set to `0ms` used to be switched off (never judged) and now means "learned". Keep, or keep `0ms`
   as "off" and use an unset value for "learned"?
7. Learned SLO settings are validated only when `latency_slo_breach` or `degraded_self` is enabled; an invalid value
   then stops the layer's detectors from being built (as other invalid detector settings fall back to defaults with a
   warning, should these too?).

## Verification

Unit: `LatencySloTest` 9/9 (cold start, learning, floor, freeze while open and while pending, relearn after
`relearn_after`, operator override, a class without traffic, per table, restore), `LatencySloInputFactsTest` 4/4,
`DetectorsTest` 26/26, `PeerDetectorsTest` 9/9, `AutonomicConfigTest` 2/2, `InputCoverageTest` 5/5.

Real node, `LearnedLatencySloRealNodeTest` (one node, 100 reads and 100 writes a second, learning window shortened to
60 s, every other learned-SLO setting shipped, `compaction_throughput`, `read_pool` and `request_throttle` enabled):

| Run | JDK | Learned after | Read baseline / SLO | Write baseline / SLO | Healthy max p99 / baseline (read, write) | Breach / action at baseline | Breach after the 20 ms delay | Result |
|---|---|---|---|---|---|---|---|---|
| 1 | 17 G1 | 49.3 s | 1916 / 5748 us | 1916 / 5748 us | 1.20, 1.44 | none / none | 20.6 s, 79.1x (CRITICAL) | pass |
| 2 | 17 G1 | 47.8 s | 2759 / 8277 us | 3311 / 9933 us | 2.07, 2.07 | none / none | 20.6 s, 59.9x | fail, test bug (below) |
| 3 | 17 G1 | 50.3 s | 1916 / 5748 us | 1916 / 5748 us | 1.20, 1.44 | none / none | 20.5 s, 79.1x | pass |

Run 2: the node was still warming up (read p99 fell from 5722 to 2299 us over the healthy phase), so the healthy
spread reached 2.07x the baseline, against 3x for a breach. The test then asserted that the learned SLO was identical
before the delay and 15 s into the breach; it moved from 8277 to 7587 us because the first p99 sample after the delay
(2299 us, still describing the healthy reads of the last ~90 s) was learned, as designed. No degraded sample was
learned. The assertion was corrected to: the SLO does not rise by more than one histogram bucket (25%) when the
degradation starts, and does not move while the breach is open. Runs with the corrected test:

| Run | JDK | Learned after | Read baseline / SLO | Write baseline / SLO | Healthy max p99 / baseline (read, write) | Breach / action at baseline | Breach after the 20 ms delay | SLO before / at breach / +15 s | Result |
|---|---|---|---|---|---|---|---|---|---|
| 4 | 17 G1 | 49.3 s | 1916 / 5748 us | 2299 / 6897 us | 1.20, 1.20 | none / none | 21.5 s, 79.1x | 5748 / 5748 / 5748 | pass |
| 5 | 17 G1 | 49.3 s | 1916 / 5748 us | 1916 / 5748 us | 1.20, 1.44 | none / none | 20.6 s, 79.1x | 5748 / 5748 / 5748 | pass |
| 6 | 17 G1 | 49.3 s | 1597 / 5000 us (floor) | 1916 / 5748 us | 1.20, 1.44 | none / none | 20.7 s, 91.0x | 5000 / 5000 / 5000 | pass |
| 1 | 21 ZGC (generational) | 49.3 s | 1916 / 5748 us | 2299 / 6897 us | 1.20, 1.20 | none / none | 20.8 s, 79.1x | 5748 / 5748 / 5748 | pass |

In every run the degraded read p99 was 379 to 455 ms (the in-JVM node's read stage queues behind the 20 ms reads), so
the breach is far above any SLO; the test does not measure how small a slowdown the learned SLO detects. Healthy
spread: 1.20 to 1.44x the baseline in 6 of 7 runs, 2.07x in the warming-up run 2, against the 3x multiplier.

Scenario tests changed to set an operator SLO (50 ms read, 20 ms write, the old defaults), run once each on JDK 17
after the change: `LoadSpikeScenarioTest` 2/2 pass, `RequestThrottleTest` 1/1 pass, `RealLoadSpikeScenarioTest`
failed the first run and passed the rerun. The first run's log was overwritten by the next test before it was kept,
so its cause is **unknown**; the test was 5/10 in the T7.11 recorded run (`docs/deliverables/D7-verification.md:85`).
With an operator SLO equal to the old default the detector judges the same values as before (assumption from the
code: the learned SLO is not used when an operator SLO is set, `LatencySlo.sloMicros`).

After the review fixes (commit 873b84d3a0), JDK 17: `RealLoadSpikeScenarioTest` 3/3 pass (logs kept);
`LearnedLatencySloRealNodeTest` 1/1 pass: learned after 50.3 s, read and write baseline 1331 us, SLO 5000 us (floor),
healthy max p99/baseline 1.73 (read) and 1.44 (write), no diagnosis or action at baseline, breach 20.5 s after the
delay at 91.0x, learned SLO 5000 us before, at and 15 s into the breach. Restoring before the detectors run (review
finding 5) has no automated test: it lives in `AutonomicService.controlTick` and was checked by reading the code.

## TODO on EC2 (owner, 2026-12-06)

- Re-check `learned_multiplier` 3.0 and `learned_floor` 5 ms on EC2 hardware when the EC2 gauntlet runs. The owner
  accepted both defaults on evidence from one node on the shared development VM (healthy p99 1.20 to 1.44 times the
  baseline, 2.07 times once while warming up; a 20 ms delay caught at 60 to 91 times the SLO). Repeat the healthy and
  delayed runs of `LearnedLatencySloRealNodeTest` on EC2 and confirm the headroom over the worst healthy case.
