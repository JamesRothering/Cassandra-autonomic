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

# Quality gates (sieve S2)

Owner decisions this implements (`docs/plan/report-2026-11-28.md`, section 3 and answers): **Q-1** CRAP above 12 fails for Java ("to be replaced" by Rust); all Rust code is held to CRAP 6 from the start. **Q-3** exact duplicated code fails; structural duplication is only listed for review.

Tools: `tools/sieve/gate.py` (Java CRAP and exact duplicates), `tools/sieve/rust_gate.py` (Rust CRAP), Ant targets in `.build/build-sieve.xml`, baselines in `tools/sieve/baseline/`, tests in `tools/sieve/test_*.py`.

## 1. Gate design

### Ratchet (orchestrator choice, for the owner to confirm)

Taken literally, "fail when a method has CRAP over 12" fails at once on the existing offenders (96 methods in the S1 baseline, 4.2%), so nobody could merge anything. **Orchestrator choice, not an owner decision:** a ratchet.

- A checked-in baseline file lists the offenders that exist today: key (method signature, or duplicate-block identity) and value (CRAP score, or token count).
- The gate **fails** on: **NEW** (an offender not in the file), **WORSE** (a listed offender whose value grew), **RESOLVED** (a listed offender that is now at or below the limit, or gone: its line must be removed from the file), **IMPROVED** (still over the limit but lower than listed: the stored value must be tightened, so a later slide back up is WORSE). The debt list only shrinks and cannot hide a regression later.
- `gate.py ... --update` removes the RESOLVED lines, lowers the IMPROVED values, and refuses to run while NEW or WORSE entries exist; the file cannot grow except by `--init`, which is a visible diff in review.
- Scores are compared at the one-decimal precision JaCoCo and `crap.py` give; a rise below 0.05 is rounding noise.
- Alternative the owner may prefer: no baseline, fix all 96 methods first (the report notes most are state-machine methods of complexity 20 to 54, not missing tests). The gate scripts support it: an empty baseline file is that gate.

Rust has **no baseline**: the layer's Rust does not exist on this branch, and the owner's rule is CRAP 6 from the start, so every function over 6 fails.

### CRAP gate (Java)

- Input: JaCoCo XML of the autonomic unit tests. `ant sieve-coverage` builds it: it runs the unit tests under `test/unit/org/apache/cassandra/autonomic/**/*Test.java` (82 `*Test.java` files, 80 concrete) with the JaCoCo agent through the existing `testclasslist` target, then reports only `org/apache/cassandra/autonomic/**` classes to `build/sieve/autonomic-jacoco.xml`. It reuses the `jacoco-*` targets of `build.xml` (JaCoCo 0.8.8, `build.xml:157`).
- Formula and inputs as in `tools/sieve/crap.py`: `CRAP = comp^2 * (1 - cov)^3 + comp`, comp = JaCoCo method complexity, cov = line coverage of the method. Lambdas (`lambda$...`) are not gated: none of the 160 is over 12 today, and their JVM names carry a counter that changes whenever a lambda is added above them, so they have no stable key; keying by enclosing method plus ordinal is possible if lambdas ever become offenders.
- Key: `package/Class#method+descriptor` (JVM descriptor, so overloads are distinct); anonymous and local classes are keyed by their JVM name (`Foo$1`), so adding or removing one in a class renumbers the others and shows as NEW plus RESOLVED: fix by `--update` after review (accepted cost, there are few); the message names `File.java:line`, complexity and line coverage.
- Limit: 12 (`-Dsieve.crap.limit=12`).
- Distributed (in-JVM cluster) tests are not part of it, as in the S1 baseline: code reached only on a real node (nodetool entry points, `NodeEnv` classes) shows no coverage and scores high. That is a known bias of the gate, not a measurement of risk.

### Duplicate gate (Java, exact)

- `gate.py dupes` runs `tools/sieve/dupes.py` in exact mode on `src/java/org/apache/cassandra/autonomic`, no coverage needed, about 4 seconds; it is also run by `ant check` next to checkstyle.
- **Threshold: a block of at least 60 consecutive identical tokens** (comments, imports and the package line dropped, identifiers and literals kept). Reasons: it is the value the S1 baseline used (2.8%, 39 blocks), so the numbers are comparable; measured on this tree, 100 tokens finds only 2 blocks (0.3%), which lets paste-sized copies through, and 40 tokens finds 139 blocks (6.6%), mostly accessor and `equals` boilerplate. 60 tokens is roughly 6 to 10 lines of code. Tune with `-Dsieve.dupes.min-tokens`; a changed value changes block keys, so re-run `--init` and review the diff.
- Key: a fingerprint (md5) of the block's first 60 tokens, the same in every copy and independent of lines and file names; the value is the tokens in all distinct copies of the block. Removing one of three copies lowers the value (IMPROVED), a new copy raises it (WORSE); no NEW. A block that grows at its start gets a new fingerprint and shows up as NEW. Files and directories are walked in sorted order.
- **Structural** duplicates (renamed variables and values) are listed, never failed: `sieve-dupes-gate` prints the 15 largest after the verdict (`-Dsieve.dupes.review-top`).

### Rust gate (CRAP 6)

- `rust_gate.py ROOT` finds every Cargo workspace under ROOT (a `Cargo.toml` not inside another one, skipping `target/` and `build/`), so it applies to any crate that appears in the tree. No Rust: it passes and says so.
- Coverage: `cargo llvm-cov --workspace --lcov` (needs `rustup component add llvm-tools-preview`). Complexity: `rust-code-analysis-cli -m -O json` (cyclomatic sum of a function, nested closures included). Coverage of a function = share of its executable lines (lcov `DA` records between its first and last line) that ran.
- Not gated: `tests/`, `benches/`, `examples/` directories, `#[cfg(test)]` modules (also with other attributes in between, and file modules `mod x;`), `#[test]` functions, `build.rs`. (rust-code-analysis does not report a module as a space, so the script finds test modules in the source by counting braces, skipping comments, strings, raw strings and char literals.)
- A function with no executable line in its range (no coverage data) counts as untested (coverage 0), never as covered.
- A missing tool or a failed run is exit 2 with the install command, never a silent pass.
- Installed here, user-local: `cargo-llvm-cov 0.9.3`, `rust-code-analysis-cli 0.0.25` (`~/.cargo/bin`), rustup component `llvm-tools-preview`.

### Exit codes and messages

| Code | Meaning |
|---|---|
| 0 | gate passed |
| 1 | gate failed: lines `NEW`, `WORSE`, `RESOLVED` (Java) or `OVER` (Rust) name file:line, the score, and the method or block |
| 2 | input or tool problem (no report, no baseline, tool missing): never a pass |

Ant turns a non-zero code into `BUILD FAILED` with the target's message after the script's own lines.

### Targets

| Target | What | Cost |
|---|---|---|
| `sieve-coverage` | JaCoCo run of the 82 autonomic unit test classes, XML report | minutes (see section 3) |
| `sieve-crap-gate` | Java CRAP ratchet on that XML | seconds |
| `sieve-dupes-gate` | exact-duplicate ratchet, structural list | about 15 s with Ant start |
| `sieve-rust-gate` | Rust CRAP 6 on every workspace | build and test time of the crates |
| `sieve-gate` | the three gates (coverage must exist for the CRAP one) | |

`ant check` now also runs `sieve-dupes-gate`, so `ant check` needs `python3` (3.7 or newer) on the PATH (`-Dsieve.python=...` to choose another).

## 2. Numbers measured on this branch (`deliverable/S2-quality-gates`, from S1)

### Java CRAP

JaCoCo over 80 unit test classes of the layer (82 `*Test.java` files; `AbstractActuatorContractTest` and `AbstractKnobContractTest` are abstract and error when run directly, so the target now excludes `Abstract*`; the other 80 passed). The run took 49.5 minutes on a machine shared with other builds (load average 14 to 21); `sieve-coverage-report` from the existing `jacoco.exec` takes 5 seconds.

| Measure | Value |
|---|---|
| Methods (lambdas listed apart) | 2,291 (160; none of the lambdas is over 12) |
| Line / branch / instruction coverage | 87.9% / 76.8% / 88.6% |
| Complexity above 6 | 227 methods |
| CRAP above 6 | 268 methods (11.7%) |
| **CRAP above 12 (baseline file)** | **97 methods (4.2%)**, `tools/sieve/baseline/java-crap.txt` (the S1 report says 96; one method sits on the boundary after the cleanup) |

Worst: `AutonomicService.unsplitPartition` 240 (no unit coverage), `ActionOutcome.equals` 110, `PartitionUnsplitActuator.modeNote` 90, `RepairOverdueDetector$Production.lastFinishMillis` 79.9, `LayoutVerifier.newerInTarget` 76.6.

Gate run (`ant sieve-crap-gate`): passes on the unchanged tree. With the baseline tampered with (one line deleted, one score lowered) it fails with `NEW ... AutonomicService.java:1829, complexity 15, line coverage 0.0` and `WORSE CRAP 50 -> 110 ... ActionOutcome.java:51`, exit 1, `BUILD FAILED`.

### Java exact duplicates

174 files, 186,369 tokens, 5,180 duplicated (2.8%), 39 blocks, which form 36 groups (by content) in `tools/sieve/baseline/java-dupes-exact.txt` (36 groups after regrouping by block content; the S1 cleanup left the parallel split/unsplit actuator and policy code). Structural: 15.2%, 429 blocks (listed only). Gate run: passes on the tree (13 to 15 s with Ant start, the script itself 4 s); with a copy of `DegradedSelfDetector.java` added it fails with `NEW dupes 555 tokens [...DegradedSelfDetector.java:64-137 == ...ZzCopy.java:64-137]`. A run with `min-tokens=40` fails by design (the baseline is for 60).

### Rust (proof on `spike/rust-memtable-arena`, `native/memtable-rs`, read-only `git archive` copy under the scratchpad)

`python3 tools/sieve/rust_gate.py <dir>` (the real tool path, not offline files): 158 s with a warm build, exit 1: 215 non-test functions, **45 over CRAP 6**: 22 in `core`, 23 in `jni`. All 23 `jni` offenders have 0% line coverage: those functions are called only from Java, and `cargo test` of the crate does not reach them (for example `bridge.rs:204 open_scan`, CRAP 156, complexity 12). The `core` offenders are mostly complex but covered: `Shard::upsert_row` (complexity 25, coverage 100%, CRAP 25), `FlushIter::walk` (20), `Reader::row` (14.2), `Cell::resolve` (14), `Region::push` (14); two `fmt` implementations (`MemtableError::fmt` 56, `DecodeError::fmt` 42) are untested. The first full coverage run executed the crate's slow tests (about 8 minutes under load). After the review fix (source lines no longer overwritten, uncovered functions counted as 0), the same lcov and complexity data give the same 215 functions and 45 offenders (checked offline on the saved lcov and rust-code-analysis output).

Consequence for the owner: at CRAP 6 a function of complexity 7 or more needs 100% line coverage to pass at all (7 + 0 = 7 would still fail: `comp^2 * 0 + comp = comp`), and complexity 7 or more can never pass. So the limit is in practice a complexity cap of 6 for every function; JNI glue needs either integration coverage from Java or a decision.

Tools installed (user-local): `cargo-llvm-cov 0.9.3`, `rust-code-analysis-cli 0.0.25`, rustup `llvm-tools-preview`. On this branch (no Rust) `sieve-rust-gate` passes and says so.

## 3. Tests

`python3 -m unittest discover -s tools/sieve -p 'test_*.py'`: 25 tests, all pass (ratchet new, worse, resolved, rounding noise, `--update` shrinks only, baseline parse errors, missing inputs exit 2, lambdas excluded, exact versus renamed copies; Rust: lcov parse, CRAP formula, per-function line coverage, test modules and `#[test]` skipped, nested functions counted once, workspace discovery, pass, fail and missing tool). Not covered by unit tests: the actual `cargo` and `rust-code-analysis-cli` runs (proven by hand above) and the Ant wiring (run by hand above).

## 4. For the owner

1. **Confirm the ratchet** (section 1). It is an orchestrator choice; the alternative is to fix the 97 methods and 36 duplicate groups first.
2. A CRAP limit of 6 for Rust equals a complexity cap of 6 per function (see section 2); confirm that is intended.
3. How should Rust JNI/FFI glue be covered (Java-side integration coverage, or excluded from the gate with a reason)?
4. CI: `sieve-crap-gate` needs a 50-minute JaCoCo run (on this loaded machine); decide where it runs (nightly, or per gate review). The dupes gate is cheap and already runs in `ant check`.
5. The CRAP gate counts unit-test coverage only, so entry points exercised only by distributed tests (for example `unsplitPartition`) stay on the list until unit tests reach them.
