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

# Sprint 1 changes, with size and human-effort estimates

*Everything built in sprint 1 (12 to 22 November 2026, fork point `2249e37` to the D7 tag `f12f9cc`), one row per task, with its lines of code and an estimate of what a conventional team would have needed to build it without LLMs. The per-task estimates add up exactly to the overall estimate in [ASSESS.md](ASSESS.md) section 3: **150–225 person-months, about 22,500–33,750 hours**.*

## Summary by deliverable

| Deliverable | Prod LOC | Test LOC | Person-months | Person-years |
|---|--:|--:|--:|--:|
| D0 Foundation | 0 | 0 | 0.6–1.3 | 0.0–0.1 |
| D1 Architecture | 0 | 0 | 2.1–4.2 | 0.2–0.4 |
| D2 Framework | 8,917 | 7,728 | 41.5–61.0 | 3.5–5.1 |
| D3 Self-diagnosis | 1,290 | 1,136 | 6.0–8.9 | 0.5–0.7 |
| D4 Self-healing | 1,524 | 1,770 | 7.6–11.3 | 0.6–0.9 |
| D5 Elasticity | 1,984 | 3,363 | 11.1–16.2 | 0.9–1.3 |
| D6 Adaptive schema | 8,101 | 13,286 | 46.2–68.2 | 3.9–5.7 |
| D6.1 Reverse migration | 4,182 | 6,183 | 26.3–40.8 | 2.2–3.4 |
| D7 Verification | 772 | 3,463 | 8.6–13.1 | 0.7–1.1 |
| **Total** | **26,770** | **36,929** | **150.0–225.0** | **12.5–18.8** |

COCOMO II puts the schedule for that effort at about 18–21 months for a team of 8–11 senior engineers (ASSESS.md section 3). The sprint took 10 days, with about 6 hours of the owner's own time.

## Every task

| Task | What | Prod LOC | Test LOC | Person-months | Human hours |
|---|---|--:|--:|--:|--:|
| — | Project scaffold, decisions log, baseline build docs *(471 docs)* | 0 | 0 | 0.6–1.3 | 90–195 |
| **D0** | **Foundation, subtotal** | **0** | **0** | **0.6–1.3** | **90–195** |
| — | Architecture overview, adaptive-schema design, ADR-004 to ADR-025 *(1,560 docs)* | 0 | 0 | 2.1–4.2 | 315–630 |
| **D1** | **Architecture, subtotal** | **0** | **0** | **2.1–4.2** | **315–630** |
| T2.1 | Config section and service lifecycle skeleton | 294 | 280 | 1.4–2.1 | 210–315 |
| T2.2 | Core types, observation store, knowledge view, control-loop scheduler | 1,225 | 554 | 5.1–7.5 | 765–1,125 |
| T2.3 | Local knowledge store (`system_autonomic` keyspace and DAO) | 500 | 292 | 2.2–3.2 | 330–480 |
| T2.4 | Virtual tables | 378 | 88 | 1.5–2.2 | 225–330 |
| T2.5 | Sensors over existing metrics (tables, requests, pools, compaction, disk, GC, peers, hot partitions) | 929 | 601 | 4.1–6.0 | 615–900 |
| T2.6 | Safety governor, action executor state machine, metric verifier, dead-man deadline, restart recovery, pause/kill | 2,286 | 2,624 | 11.3–16.5 | 1,695–2,475 |
| T2.7 | `nodetool autonomic` command group | 315 | 600 | 1.8–2.7 | 270–405 |
| T2.8 | Cluster ledger: transformations and serializers in cluster metadata | 2,619 | 2,355 | 12.2–17.9 | 1,830–2,685 |
| T2.9 | Metrics and diagnostic events | 362 | 261 | 1.6–2.4 | 240–360 |
| T2.10 | D2 integration test and hook-budget check | 0 | 72 | 0.2–0.3 | 30–45 |
| — | Status records, checkstyle fixes | 9 | 1 | 0.1–0.2 | 15–30 |
| **D2** | **Framework, subtotal** | **8,917** | **7,728** | **41.5–61.0** | **6,225–9,150** |
| T3.1 | `ThresholdDetector` base with hysteresis and persistence | 287 | 327 | 1.4–2.1 | 210–315 |
| T3.2 | Detectors: hot partition, latency SLO breach, tombstone overload | 300 | 203 | 1.3–1.9 | 195–285 |
| T3.3 | Detectors: compaction backlog, disk pressure, GC pressure, pool saturation | 181 | 125 | 0.8–1.2 | 120–180 |
| T3.4 | Detectors: node imbalance, degraded peer, degraded self | 362 | 201 | 1.6–2.3 | 240–345 |
| T3.5 | Rule-based root-cause correlator | 160 | 192 | 0.8–1.2 | 120–180 |
| T3.6 | Hot-partition diagnosis acceptance dtest | 0 | 88 | 0.1–0.1 | 15–15 |
| — | Status records | 0 | 0 | 0.0–0.1 | 0–15 |
| **D3** | **Self-diagnosis, subtotal** | **1,290** | **1,136** | **6.0–8.9** | **900–1,335** |
| T4.1 | `KnobActuator` base: envelope, step limit, undo, override detection; baseline drift | 430 | 393 | 2.0–3.0 | 300–450 |
| T4.2 | Knobs (caches, stream/hint throttles, severity) and targeted GC compaction | 270 | 368 | 1.4–2.1 | 210–315 |
| T4.3 | Policies wiring diagnoses to actions with verification specs | 336 | 381 | 1.7–2.4 | 255–360 |
| T4.4 | Auto-repair integration and `repair_overdue` detector | 488 | 593 | 2.5–3.6 | 375–540 |
| T4.5 | Actuator contract-test guard | 0 | 35 | 0.0–0.1 | 0–15 |
| — | Status records, ADR-026 | 0 | 0 | 0.0–0.1 | 0–15 |
| **D4** | **Self-healing, subtotal** | **1,524** | **1,770** | **7.6–11.3** | **1,140–1,695** |
| T5.1 | Request-pool elasticity | 200 | 312 | 1.1–1.6 | 165–240 |
| T5.2 | Adaptive throttling (AIMD over the native transport rate limiter) | 240 | 459 | 1.4–2.0 | 210–300 |
| T5.3 | Background-yield policy ordering | 244 | 294 | 1.2–1.8 | 180–270 |
| T5.4 | Scale-out SPI, actuator phases with recovery, `capacity_exhausted` detector | 1,295 | 1,726 | 6.7–9.8 | 1,005–1,470 |
| T5.5 | Simulated provider and scale-out dtest | 5 | 572 | 0.7–0.9 | 105–135 |
| — | Status records | 0 | 0 | 0.0–0.1 | 0–15 |
| **D5** | **Elasticity, subtotal** | **1,984** | **3,363** | **11.1–16.2** | **1,665–2,430** |
| T6.1 | Layout registry, key states, phases, six transformations and serializers | 1,681 | 1,062 | 7.3–10.8 | 1,095–1,620 |
| T6.2 | Physical-table derivation, eligibility, bucket function, row mapper | 410 | 767 | 2.4–3.4 | 360–510 |
| T6.3 | Write routing (incl. CAS, truncate, overflow guard) | 252 | 931 | 2.0–2.9 | 300–435 |
| T6.4 | Single-partition read routing: fan-out, k-way merge, limits | 589 | 758 | 3.0–4.4 | 450–660 |
| T6.5 | Range read routing | 291 | 669 | 1.8–2.6 | 270–390 |
| T6.6 | Layout data-plane service and epoch watermarks | 211 | 189 | 1.0–1.4 | 150–210 |
| T6.7 | Replica backfill task | 674 | 1,627 | 4.3–6.3 | 645–945 |
| T6.8 | Layout verifier (paged compare, recheck) | 457 | 434 | 2.2–3.2 | 330–480 |
| T6.9 | `PartitionSplitActuator`: all phases, abort, recover, deadlines | 1,718 | 1,923 | 8.5–12.4 | 1,275–1,860 |
| T6.10 | DDL coupling and orphan removal | 77 | 389 | 0.7–1.0 | 105–150 |
| T6.11 | Split triggering: profiler, sensor, policy, stage A/B evaluation | 1,677 | 1,484 | 7.8–11.4 | 1,170–1,710 |
| T6.12 | Compatibility suite across migration phases | 0 | 958 | 1.1–1.5 | 165–225 |
| T6.13 | Failure suite for partition split | 24 | 1,819 | 2.1–3.1 | 315–465 |
| T6.14 | Mirror column ADD/DROP onto the overflow table | 40 | 269 | 0.4–0.6 | 60–90 |
| T6.15 | TLA+ model of the split protocol *(340 TLA+)* | 0 | 0 | 1.0–1.9 | 150–285 |
| T6.16 | Operator documentation for adaptive schema *(323 docs)* | 0 | 0 | 0.4–0.9 | 60–135 |
| — | ADR-027 to ADR-034, design sync, status records *(157 docs)* | 0 | 7 | 0.2–0.4 | 30–60 |
| **D6** | **Adaptive schema, subtotal** | **8,101** | **13,286** | **46.2–68.2** | **6,930–10,230** |
| T6.17 | Reverse-migration design note, ADR-036, small fixes *(274 docs)* | 2 | 12 | 0.4–0.8 | 60–120 |
| T6.17a | Registry support for reverse migration (format 2, reverse phases) | 531 | 784 | 2.8–4.1 | 420–615 |
| T6.17b | Forward-cleanup change: base residue and reclaim | 199 | 338 | 1.1–1.6 | 165–240 |
| T6.17c | Reverse backfill | 193 | 974 | 1.8–2.6 | 270–390 |
| T6.17d | Slow-mode base purge and residue probe | 527 | 521 | 2.5–3.7 | 375–555 |
| T6.17e | Verifier with roles and tolerance sets | 136 | 178 | 0.7–1.0 | 105–150 |
| T6.17f | `PartitionUnsplitActuator` | 1,558 | 1,002 | 6.8–10.0 | 1,020–1,500 |
| T6.17g | Unsplit triggers: command, MBean, policy, detectors | 472 | 328 | 2.1–3.1 | 315–465 |
| T6.17h | DDL and routing coupling in reverse phases | 0 | 296 | 0.3–0.5 | 45–75 |
| T6.17i | TLA+ model of reverse migration and deferred base tombstone *(1,253 TLA+, 105 docs)* | 0 | 0 | 3.3–6.6 | 495–990 |
| T6.17j | Compatibility catalogue over the reverse | 0 | 261 | 0.3–0.4 | 45–60 |
| T6.17k | End-to-end and failure suite of the reverse | 20 | 1,039 | 1.2–1.8 | 180–270 |
| T6.17l | Operator documentation for unsplit *(133 docs)* | 0 | 0 | 0.2–0.4 | 30–60 |
| — | ADR-035 (wait for pre-split hints), ADR-029 straggler check, ADR-037 *(218 docs)* | 544 | 450 | 2.8–4.2 | 420–630 |
| **D6.1** | **Reverse migration, subtotal** | **4,182** | **6,183** | **26.3–40.8** | **3,945–6,120** |
| T7.1 | Scenario dtests: hot spot, load spike, degraded node | 13 | 398 | 0.5–0.7 | 75–105 |
| T7.2 | Fault injection of the autonomic layer | 0 | 929 | 1.0–1.5 | 150–225 |
| T7.3 | cassandra-stress profiles for the scenarios | 0 | 0 | 0.2–0.2 | 30–30 |
| T7.4 | Operator guide *(387 docs)* | 0 | 0 | 0.5–1.0 | 75–150 |
| T7.5 | Fixes for four review findings | 103 | 84 | 0.5–0.7 | 75–105 |
| T7.6 | `baseline_drift` reports the drifted value | 8 | 1 | 0.0–0.1 | 0–15 |
| T7.7 | Expired-claim takeover on owner restart (ADR-038) | 33 | 193 | 0.4–0.5 | 60–75 |
| T7.8 | Latency verification of a split (ADR-040) | 210 | 206 | 1.0–1.5 | 150–225 |
| T7.8b | Stage B busiest-share fix (ADR-041) | 85 | 121 | 0.5–0.7 | 75–105 |
| T7.9 | Real-load spike scenario (ADR-042) | 0 | 176 | 0.2–0.3 | 30–45 |
| T7.10 | Split demo: config, stress profile, script | 0 | 0 | 0.3–0.4 | 45–60 |
| T7.11 | Repeatability harness and recorded run | 0 | 0 | 0.2–0.3 | 30–45 |
| T7.12 | Index-based partition size as split-probe trigger (ADR-043) | 151 | 244 | 0.8–1.2 | 120–180 |
| T7.13 | Verification baseline from the problem period (ADR-044) | 91 | 204 | 0.6–0.8 | 90–120 |
| T7.14 | Latency guards judged only where there was traffic (ADR-045) | 78 | 112 | 0.4–0.6 | 60–90 |
| — | Spikes (partition size from index, guard traffic floor), ADR-039 to ADR-045 records *(483 docs)* | 0 | 795 | 1.5–2.6 | 225–390 |
| **D7** | **Verification, subtotal** | **772** | **3,463** | **8.6–13.1** | **1,290–1,965** |
| | **Sprint 1 total** | **26,770** | **36,929** | **150.0–225.0** | **22,500–33,750** |

## How the numbers were made

**Lines of code.** `git blame` on every file the sprint added or changed, at the D7 tag. Each surviving line goes to the commit that last wrote it, and each commit goes to the task ID at the start of its subject line. Commits without a task ID (ADRs, status records, spikes, a few fixes) go to their deliverable's untagged row (shown as —). Only code lines count: blank and comment lines are left out. *Prod* means `src/java`; *Test* means `test/`. Lines written and then deleted before the tag are not counted. The totals check out against ASSESS.md section 2: 26,770 production lines against ~26,700, and 36,929 test lines against ~36,200 (the difference is edits to existing upstream test files, which ASSESS.md leaves out). The sprint also wrote 1,593 lines of TLA+ specs and model configs, 4,464 surviving lines of Markdown, and 836 lines of scripts and YAML.

**Effort.** The overall range is split three ways, following ASSESS.md section 3:

| Share | Person-months | Spread over tasks by |
|---|--:|---|
| Building the code (COCOMO II with adjusted cost drivers, cross-checked at 8–12 net lines per engineer-day; includes design, review and tests) | 140–205 | production lines + 0.3 × (test, script and YAML lines) |
| TLA+ modelling by a formal-methods specialist | 4–8 | TLA+ lines |
| ADRs, design documents and design reviews | 6–12 | Markdown lines |
| **Total** | **150–225** | |

Tests carry a weight of 0.3 because the overall estimate is sized from production code and already includes the tests. Without the weight, test-only tasks such as the compatibility and failure suites (T6.12, T6.13, T7.2) would show zero effort. The 0.3 is a judgment call, not a measured figure. A different weight moves effort between tasks but does not change the total. Hours use 150 hours per person-month, the ratio ASSESS.md uses (17–18 productive days a month). Values are rounded to 0.1 person-month by the largest-remainder method, so each column adds up exactly to the total.

**Caveats.** These come from ASSESS.md section 3, and they matter more per task than in total:
- Splitting effort by line count treats every line as equally hard. In practice the cluster-metadata transformations (T2.8, T6.1, T6.17a) and the migration actuators (T6.9, T6.17f) are harder per line than the sensors or nodetool commands, so the real effort leans further toward them.
- LLM-written code tends to be wordier. If it is 1.5× wordier, effort falls by about 36% across the board.
- No line count captures review, rework, or failures in real clusters.
