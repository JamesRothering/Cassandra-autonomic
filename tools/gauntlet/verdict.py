#!/usr/bin/env python3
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

"""Verdict rules of the gauntlet (docs/plan/eval-harness.md, "Verdicts").

The service level comes from the run's own baseline phase: per 10 s interval of the probe, p99 latency at most
max(3 x baseline p99, 20 ms), the baseline p99 being the median of the baseline phase's per-interval p99s, and errors below 0.5% of the interval's operations.
A breach is CONSECUTIVE_INTERVALS (2) or more such intervals in a row; a single bad interval is a blip and is only recorded.
"""

INTERVAL_S = 10
ERROR_LIMIT = 0.005
P99_FACTOR = 3.0
P99_FLOOR_MS = 20.0
# A breach of the service level needs this many consecutive intervals outside it. A shorter run of bad intervals is a
# "blip": recorded in the result, but it does not change the verdict (report 2026-11-28, finding G-2: one 10 s spike
# turned a no-fault run into "recovered").
CONSECUTIVE_INTERVALS = 2

# Verdict names (JSON) and their text (reports). Older result.json files used the names in LEGACY_VERDICTS.
NO_HARM = "no_harm"
SELF_RECOVERED = "self_recovered"
NEEDED_HUMAN = "needed_human"
VERDICT_TEXT = {NO_HARM: "no harm", SELF_RECOVERED: "self-recovered", NEEDED_HUMAN: "needed a human",
                "harness_error": "harness error"}
LEGACY_VERDICTS = {"sailed": NO_HARM, "recovered": SELF_RECOVERED, "needs_operator": NEEDED_HUMAN}


def normalize_verdict(v):
    """Map a verdict name from an older result.json to the current one; current names pass through."""
    return LEGACY_VERDICTS.get(v, v)


def verdict_text(v):
    v = normalize_verdict(v)
    return VERDICT_TEXT.get(v, str(v))


def split_runs(flags, n):
    """Maximal runs of True in flags as (first, last) index pairs, split into (breaches, blips) by run length >= n."""
    runs, i = [], 0
    while i < len(flags):
        if flags[i]:
            j = i
            while j + 1 < len(flags) and flags[j + 1]:
                j += 1
            runs.append((i, j))
            i = j + 1
        else:
            i += 1
    return [r for r in runs if r[1] - r[0] + 1 >= n], [r for r in runs if r[1] - r[0] + 1 < n]


def percentile(values, q):
    if not values:
        return 0.0
    v = sorted(values)
    i = min(len(v) - 1, max(0, int(round(q * len(v) + 0.5)) - 1))
    return v[i]


def evaluate(rows, tl, ledger, end_state, misconfig, recovery_deadline_s, tail_s, consecutive=CONSECUTIVE_INTERVALS):
    """rows: [(t_rel, op, key, latency_ms, outcome)]; tl: warmup, baseline, fault, recovery, total (seconds).

    ledger: result of Probe.verify; end_state: {"nodes_up": n, "nodes_expected": 3, "down": [...]}.
    consecutive: how many consecutive intervals outside the service level make a breach (default 2). Intervals
    outside in shorter runs are blips: listed in the result, never a reason for a verdict. Lost writes, zombies,
    unreadable ledger keys and nodes down at the end force needed_human whatever the blips.
    """
    if consecutive < 1:
        raise ValueError("consecutive must be at least 1")
    w, b = tl["warmup"], tl["baseline"]
    fault_start = w + b
    total = tl["total"]
    fault_end = total if misconfig else fault_start + tl["fault"]

    # Baseline p99: the median of the baseline phase's per-interval p99s, so that one start-up spike in one interval
    # does not loosen the service level for the whole run (smoke run S0: 115 ms over all baseline operations, 26 ms
    # steady). The p99 over all baseline operations is kept for the report.
    base = [r for r in rows if w <= r[0] < fault_start]
    base_p99_all = percentile([r[3] for r in base], 0.99)
    base_iv = []
    t = w
    while t + INTERVAL_S <= fault_start + 1e-9:
        rs = [r[3] for r in base if t <= r[0] < t + INTERVAL_S]
        if rs:
            base_iv.append(percentile(rs, 0.99))
        t += INTERVAL_S
    base_p99 = percentile(base_iv, 0.5) if base_iv else base_p99_all
    threshold = max(P99_FACTOR * base_p99, P99_FLOOR_MS)

    intervals = []
    t = w
    while t + INTERVAL_S <= total + 1e-9:
        rs = [r for r in rows if t <= r[0] < t + INTERVAL_S]
        errs = [r for r in rs if r[4] != "ok"]
        p99 = percentile([r[3] for r in rs], 0.99)
        rate = (len(errs) / float(len(rs))) if rs else 1.0
        kinds = {}
        for r in errs:
            kinds[r[4]] = kinds.get(r[4], 0) + 1
        intervals.append({"start": t, "end": t + INTERVAL_S, "ops": len(rs), "p99_ms": round(p99, 1),
                          "errors": len(errs), "error_rate": round(rate, 4), "error_kinds": kinds,
                          "outside": bool(p99 > threshold or rate >= ERROR_LIMIT or not rs),
                          "phase": "baseline" if t + INTERVAL_S <= fault_start else ("fault" if t + INTERVAL_S <= fault_end else "recovery")})
        t += INTERVAL_S

    after = [iv for iv in intervals if iv["end"] > fault_start]   # an interval straddling the fault start counts as fault
    raw_outside = [iv for iv in after if iv["outside"]]
    breaches, blip_runs = split_runs([iv["outside"] for iv in after], consecutive)
    viol = [iv for a, b in breaches for iv in after[a:b + 1]]
    blips = [{"start": after[a]["start"], "end": after[b]["end"], "intervals": b - a + 1,
              "last_interval_of_run": b == len(after) - 1} for a, b in blip_runs]
    breach_ids = set(id(iv) for iv in viol)
    for iv in after:
        iv["breach"] = id(iv) in breach_ids
    reasons = []
    if ledger.get("lost_writes"):
        reasons.append("%d lost write(s)" % ledger["lost_writes"])
    if ledger.get("zombies"):
        reasons.append("%d zombie(s)" % ledger["zombies"])
    if ledger.get("unverified_keys"):
        reasons.append("%d ledger key(s) could not be read at the end" % ledger["unverified_keys"])
    if end_state["nodes_up"] < end_state["nodes_expected"] or end_state.get("down"):
        reasons.append("node(s) not UN at the end: %s" % (end_state.get("down") or "view shows %d UN" % end_state["nodes_up"]))

    last_violation_end = max([iv["end"] for iv in viol], default=None)
    if misconfig:
        tail_start = total - tail_s
        tail_viol = [iv for iv in viol if iv["end"] > tail_start]
        if tail_viol:
            reasons.append("outside the service level in the last %d s (%d intervals)" % (tail_s, len(tail_viol)))
        base_verdict = NEEDED_HUMAN if tail_viol else (SELF_RECOVERED if viol else NO_HARM)
    else:
        deadline_t = fault_end + recovery_deadline_s
        base_verdict = NO_HARM if not viol else SELF_RECOVERED
        if viol and last_violation_end > deadline_t:
            reasons.append("still outside the service level %d s after the fault ended (deadline %d s)"
                           % (last_violation_end - fault_end, recovery_deadline_s))
            base_verdict = NEEDED_HUMAN
    verdict = NEEDED_HUMAN if reasons else base_verdict

    kinds_total, ops_total = {}, 0
    for r in rows:
        if r[0] >= w:
            ops_total += 1
            if r[4] != "ok":
                kinds_total[r[4]] = kinds_total.get(r[4], 0) + 1
    return {
        "verdict": verdict,
        "reasons": reasons,
        "baseline_p99_ms": round(base_p99, 1),
        "baseline_p99_all_ops_ms": round(base_p99_all, 1),
        "p99_threshold_ms": round(threshold, 1),
        "worst_p99_ms": max([iv["p99_ms"] for iv in after], default=0.0),
        "worst_p99_baseline_phase_ms": max([iv["p99_ms"] for iv in intervals if iv["phase"] == "baseline"], default=0.0),
        "intervals_total": len(after),
        "consecutive_intervals_required": consecutive,
        "intervals_outside": len(viol),
        "seconds_outside": len(viol) * INTERVAL_S,
        "intervals_outside_raw": len(raw_outside),
        "blips": {"count": len(blips), "intervals": len(raw_outside) - len(viol),
                  "times": [[b["start"], b["end"]] for b in blips], "detail": blips},
        "seconds_to_recover_after_fault_end": (None if last_violation_end is None else max(0, last_violation_end - fault_end)),
        "baseline_intervals_outside": len([iv for iv in intervals if iv["phase"] == "baseline" and iv["outside"]]),
        "probe_ops_measured": ops_total,
        "errors_by_kind": kinds_total,
        "intervals": intervals,
    }


CONTROL_SCENARIO = "S0"


def s0_gate(results, control=CONTROL_SCENARIO):
    """The calibration gate over a set of run results (dicts as in result.json; old verdict names accepted).

    "valid": every subject in the set has a control run with verdict no_harm that is not tainted.
    "invalid": some subject's control run is not clean (any other verdict, a harness error, or tainted).
    "not_calibrated": no control run at all, or some subject has none (and no control run failed).
    Returns {"status", "why", "s0": [one entry per control run with its numbers and "problems"], "failing": [subjects]}.
    """
    subjects = []
    for r in results:
        if r["subject"] not in subjects:
            subjects.append(r["subject"])
    entries, failing, missing = [], [], []
    for sj in subjects:
        r = next((x for x in results if x["subject"] == sj and x["scenario"] == control), None)
        if r is None:
            missing.append(sj)
            continue
        v = normalize_verdict(r.get("verdict"))
        s = r.get("service") or {}
        problems = []
        if v != NO_HARM:
            problems.append("verdict is %s, must be %s" % (verdict_text(v), verdict_text(NO_HARM)))
            problems += list(s.get("reasons") or [])
            if v == "harness_error":
                problems.append(r.get("error") or "harness error")
        if r.get("tainted"):
            problems.append("tainted by other activity on the machine")
        entries.append({"subject": sj, "verdict": v, "tainted": bool(r.get("tainted")),
                        "seconds_outside": s.get("seconds_outside"), "worst_p99_ms": s.get("worst_p99_ms"),
                        "baseline_p99_ms": s.get("baseline_p99_ms"), "blips": (s.get("blips") or {}).get("count", 0),
                        "problems": problems})
        if problems:
            failing.append(sj)
    if failing:
        return {"status": "invalid", "why": "S0 not clean for: %s" % ", ".join(failing), "s0": entries, "failing": failing}
    if not entries:
        return {"status": "not_calibrated", "why": "S0 (no fault) is not part of this matrix", "s0": [], "failing": []}
    if missing:
        return {"status": "not_calibrated", "why": "S0 was not run for: %s" % ", ".join(missing), "s0": entries, "failing": []}
    return {"status": "valid", "why": "", "s0": entries, "failing": []}
