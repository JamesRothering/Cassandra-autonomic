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

# Owner time, sprint 2

Started 2026-11-28 at the owner's request, so that sprint 2's assessment counts the owner's time from a log instead of reconstructing it afterwards (sprint 1's figure was reconstructed episode by episode; `ASSESS.md` section 5.3).

## Protocol

- The owner says **"I'm leaving now"** and **"I'm back"**. The orchestrator replies with the time (Pacific, from the machine clock) and adds a line below.
- A **session** runs from "I'm back" to "I'm leaving now". Its length is the owner's time.
- Each session gets a kind:
  - **design:** discussion, questions, rulings;
  - **review:** reading and checking delivered work;
  - **tending:** a minute or two to say "go ahead" or answer a yes/no; counted, but shown apart, so it is not mistaken for real investment of time;
  - **housekeeping:** work outside the project (GitHub settings and the like); logged, not counted.
- When the owner forgets to say either phrase, the orchestrator estimates from message times, marks the line **estimated**, and asks the owner to confirm at the next return.
- Times are wall clock, Pacific; UTC in brackets for the first line of each day.

## Log

| Date (PT) | From | To | Minutes | Kind | What | Source |
|---|---|---|---|---|---|---|
| Thu 11-26 | 11:43 | 11:48 | 5 | housekeeping | GitHub graph, About box, rename | estimated from message times; not counted |
| Thu 11-26 | 21:05 | 21:15 | 10 | housekeeping | detaching the fork | estimated; not counted (the Montecristo questions at 21:20 belong to another project and are not booked here, owner 2026-11-28) |
| Fri 11-27 | 00:37 | 00:45 | 8 | review | graph check, status, approval of D7-verification, asked for the decisions | estimated; confirmed by the owner 2026-11-28 |
| Fri 11-27 | 20:00 | 21:52 | 112 | design | read the overview and decision #46; correlator; first-principles premises; driver; Rust and Lean; garbage debt; R-1, R-14, R-20; user stories; this protocol; repair; asked for the evaluation harness; Uncle Bob's metrics and the code-quality harness | start estimated (20:00, reading before the first message at 20:14), confirmed by the owner; end: owner left at 21:52 ("OK, I'll be back later") [05:52 UTC 11-28] |
| Sat 11-28 | 00:04 | 00:27 | 23 | design | token use; why the layer never acts (actuators off), degraded_peer blind at 3 nodes; Rust spike: memtable vs sstable reader, JNI boundary risk; approved the overnight memtable spike | logged on arrival and departure ("I'm off to bed now") [08:04-08:27 UTC 11-28] |
| Sat 11-28 | 03:40 | 03:43 | 3 | review | spike result summary; chose next work: spike 2 (memtable memory regions) then the pluggable memtable, and the sieve cleanup | logged on arrival and departure ("I'm back to bed") [11:40-11:43 UTC 11-28] |
| Sat 11-28 | 07:52 | 07:57 | 5 | review | report read; asked why the gauntlet verdicts are not trustworthy; peer detection needs more nodes (EC2) | logged on arrival and departure ("going back for bed") [15:52-15:57 UTC 11-28] |
| Sat 11-28 | ? | ? | ? | review | owner came by during the usage-limit stop (asked to price EC2, why the spikes stopped, the decisions); left "until the reset at 11:00"; times not seen by me | owner to give the minutes |
| Sat 11-28 | 12:38 | 12:45 | 7 | review | questions on spike 2 (Clippy, figures against Cassandra's memtables, overwrite waste, opt-in, the write-path hook, decode cost, GC rerun); /BTW vs /btw | minutes given by the owner ("about 7 minutes"); end at the message, start derived [20:38-20:45 UTC] |
| Sat 11-28 | 12:56 | 13:03 | 7 | design | spike 2 figures; overwrite waste; feasibility of the missing data model; ruled: Rust toolchain accepted, no upstream intent; Rust beyond JNI; GC rerun later | minutes given by the owner ("about 7 minutes"); end at the message, start derived |
| Sat 11-28 | 13:06 | 13:08 | 2 | design | direction: the fork ultimately moves to full Rust with Lean proofs of crucial parts; measurement held until the decisions are worked through | estimated (short message, no minutes given) |
| Sat 11-28 | 13:15 | 13:22 | 7 | design | decisions list round 1: stories for the missing features, yaml switch for Rust, answers to 1-10 | minutes given by the owner; end at the message, start derived |
| Sat 11-28 | 13:36 | 13:51 | 15 | design | decisions list round 2: snitch as input, 1 accepted (3 nodes), 4 decided, PIT, simulated nodes for 6-9, package cycles, reset dropped | minutes given by the owner; end at the message, start derived |
| Sat 11-28 | ? | 14:08 | ? | design | decisions round 3: gauntlet origin, new verdict labels accepted, 9-node test asked, 8 accepted; then "I'm stepping away" | end at the message; minutes to be given by the owner |
| Sat 11-28 | 16:30 | 18:00 | 60 | review | read the 9-node summary, the snitch investigation plan and the open decisions; approved the harness changes, the node 2 investigation (E1-E5) and PIT now | logged on arrival and departure ("I'm off now") [00:30-02:00 UTC 11-29]; booked as 60 min by the owner because of interruptions |
| Sat 11-28 | 18:28 | 18:31 | 3 | tending | popped in to check the running work | minutes given by the owner |
| Sat 11-28 | 20:37 | 20:42 | 5 | review | node 2 result; asked what PIT stands for; accepted decision 11 (own peer reply-time record); ordered the round-2 investigation | arrival logged; end at the owner's last message (04:42 UTC), the owner said later they had left without saying so |
| Sat 11-28 | 21:00 | 21:09 | 9 | design | proposed own probe reads (warm-up, fresh peer numbers) and proactive checks for replica divergence and read repair | end at the owner's message (05:09 UTC); then another project |
| Sat 11-28 | 21:16 | 21:30 | 14 | design | snitch improvement wanted; read path (2 of 3 copies); verifier for rarely read data; track and manage hints; asked for a reworked proposal; left for family time | end at the owner's message [05:30 UTC] |
| Sat 11-28 | 23:15 | 23:20 | 5 | design | PIT estimate; ordered PIT paused | end estimated from the next exchange |
| Sat 11-28 | | 23:33 | 5 | design | PIT rulings: shorter timeouts only without harmful side effects; no fewer kinds of planted bugs (more and more varied wanted); nothing that degrades what PIT catches; parallel runs fine unless there is a downside. Answer in the morning, then discuss the divergence proposal | minutes given by the owner ("5 minutes"); "Gute Nacht" |

**Sprint 2 so far (counted):** about 4 h 47 min (88 min review, 199 min design), plus 3 min tending, plus the unseen visit.
