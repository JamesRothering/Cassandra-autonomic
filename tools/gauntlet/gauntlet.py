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

"""The gauntlet: run one scenario against one subject on a real 3-node cluster, or a matrix of them.

  gauntlet.py run    --subject stock|autonomic --scenario scenarios/S0.yaml --out build/gauntlet/<run-id> [--quick]
  gauntlet.py matrix --subjects stock,autonomic --scenarios S0,S1,... --out build/gauntlet/<run-id> [--quick]
  gauntlet.py report --out build/gauntlet/<run-id>        (rewrite report.md from the result.json files; old verdict names accepted)

A matrix is INVALID unless S0 (no fault) gets "no harm" on every subject; S0 runs first and the matrix stops if it fails
(--no-s0-first to turn that off). A run refuses to start on a busy machine (--allow-shared) and is marked tainted if
other heavy activity shows up during it (machine.py).

See README.md and docs/plan/eval-harness.md. Standard library plus the driver bundled with cqlsh.
"""

import argparse
import atexit
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import cluster as cl          # noqa: E402
import miniyaml               # noqa: E402
import machine as mc          # noqa: E402
import probe as pr            # noqa: E402
import verdict as vd          # noqa: E402

HOME = os.path.abspath(os.path.join(HERE, "..", ".."))
STRESS = os.path.join(HOME, "tools", "bin", "cassandra-stress")

# Baseline load: a constant, not a calibration. 500 ops/s of 50/50 read/write on RF 3 is about 1500 replica operations
# per second across three 512 MiB nodes on a 4-core box: busy enough to show latency under faults, far from saturation
# (checked in the smoke runs, see README.md). The spike scenario adds 2x this rate for the fault window.
DEFAULT_RATE = 500

TIMELINES = {
    "full": {"warmup": 60, "baseline": 90, "fault": 90, "recovery": 240, "deadline": 120},
    "quick": {"warmup": 30, "baseline": 45, "fault": 45, "recovery": 90, "deadline": 45},
}

SUBJECT_AUTONOMIC = {
    "stock": {"enabled": False},
    "autonomic": {"enabled": True, "dry_run": False, "startup_grace": "30s", "safety": {"cluster_approval": "manual"}},
    # The layer with its in-node actuators on (all are off by default, AutonomicConfig.defaultActuators); option values
    # repeat the defaults because a YAML map replaces the whole default map. Scale-out stays off: cluster actions
    # wait for manual approval, which nobody gives during a run.
    "autonomic-armed": {"enabled": True, "dry_run": False, "startup_grace": "30s", "safety": {"cluster_approval": "manual"},
                        "actuators": {"compaction_throughput": {"enabled": True, "min_factor": 0.25, "max_factor": 4.0},
                                      "request_pools": {"enabled": True, "min_factor": 0.5, "max_factor": 2.0},
                                      "request_throttle": {"enabled": True, "min_requests_per_second": 1000},
                                      "scale_out": {"enabled": False},
                                      "partition_split": {"enabled": True},
                                      "partition_unsplit": {"enabled": True}}},
}

_live = {"clusters": [], "stress": []}


def log(msg):
    print("[%s] %s" % (time.strftime("%H:%M:%S"), msg), flush=True)


def cleanup_all():
    for p in list(_live["stress"]):
        kill_stress(p)
    for c in list(_live["clusters"]):
        try:
            c.teardown()
        except Exception:
            pass


atexit.register(cleanup_all)


def _sig(signum, frame):
    raise KeyboardInterrupt("signal %d" % signum)


def kill_stress(p):
    try:
        os.killpg(p.pid, signal.SIGKILL)
    except OSError:
        pass
    try:
        p.wait(timeout=5)
    except Exception:
        pass
    if p in _live["stress"]:
        _live["stress"].remove(p)


# ---- load

def start_stress(spec, duration, out_path):
    prof = os.path.join(HERE, "profiles", spec["profile"] + ".yaml")
    rate = int(spec.get("rate", DEFAULT_RATE))
    threads = max(16, rate // 10)
    cmd = [STRESS, "user", "profile=" + prof, spec["ops"], "cl=QUORUM", "no-warmup", "duration=%ds" % duration,
           "-rate", "threads=%d" % threads, "fixed=%d/s" % rate, "-errors", "ignore", "-log", "interval=5",
           "-node", "127.0.0.1,127.0.0.2,127.0.0.3"]
    env = dict(os.environ, CASSANDRA_HOME=HOME, JVM_OPTS="-Xmx256M -Xms64M")
    env.pop("CASSANDRA_CONF", None)
    f = open(out_path, "w")
    p = subprocess.Popen(cmd, env=env, stdout=f, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, start_new_session=True)
    _live["stress"].append(p)
    return p


def parse_stress(path, target_rate):
    """Summarise cassandra-stress interval lines: 'total, op/s, pk/s, row/s, mean, med, .95, .99, .999, max, time, stderr, errors, ...'."""
    rows = []
    try:
        with open(path, errors="replace") as f:
            for line in f:
                m = re.match(r"^total,\s*(\d+),\s*(\d+),\s*\d+,\s*\d+,\s*([\d.]+),\s*([\d.]+),\s*([\d.]+),\s*([\d.]+),\s*([\d.]+),\s*([\d.]+),\s*([\d.]+),\s*([\d.]+),\s*(\d+)", line)
                if m:
                    rows.append({"time_s": float(m.group(9)), "ops_s": int(m.group(2)), "p99_ms": float(m.group(6)),
                                 "max_ms": float(m.group(8)), "errors": int(m.group(11))})
    except OSError:
        pass
    out = {"intervals": len(rows)}
    if rows:
        out.update({"mean_ops_s": round(sum(r["ops_s"] for r in rows) / float(len(rows))),
                    "min_ops_s": min(r["ops_s"] for r in rows), "worst_p99_ms": max(r["p99_ms"] for r in rows),
                    "errors_total": sum(r["errors"] for r in rows),
                    "intervals_below_half_target": len([r for r in rows if r["ops_s"] < target_rate / 2.0])})
    return out


# ---- faults

def apply_fault(c, f, events, t0):
    a, nd = f["action"], c.node(int(f.get("node", 1)))
    rc, out = 0, ""
    if a == "freeze":
        nd.freeze()
    elif a == "thaw":
        nd.thaw()
    elif a == "kill":
        nd.kill9()
    elif a == "start":
        nd.start(wait=False)
    elif a == "cpu_quota":
        rc, out = nd.set_cpu_quota(int(f["percent"]))
    elif a == "memory_max":
        rc, out = nd.set_memory_max(int(f["mb"]))
    elif a == "nodetool":
        rc, out = nd.nodetool(*str(f["args"]).split())
    else:
        raise ValueError("unknown fault action %r" % a)
    events.append({"t": round(time.time() - t0, 1), "action": a, "node": nd.i, "detail": {k: v for k, v in f.items() if k not in ("at", "quick_at", "action", "node")}, "rc": rc, "out": out.strip()[-200:]})
    log("fault %s node %d (rc %s)" % (a, nd.i, rc))


def disk_free_mb(path):
    st = os.statvfs(path)
    return st.f_bavail * st.f_frsize // (1024 * 1024)


def mem_used_mb():
    d = {}
    with open("/proc/meminfo") as f:
        for line in f:
            k, v = line.split(":")
            d[k] = int(v.split()[0])
    return (d["MemTotal"] - d["MemAvailable"]) // 1024


class Sampler(threading.Thread):
    def __init__(self, c):
        super().__init__(daemon=True)
        self.c, self.stop_flag = c, threading.Event()
        self.peak_used, self.peak_node_rss = 0, 0

    def run(self):
        while not self.stop_flag.wait(5):
            try:
                self.peak_used = max(self.peak_used, mem_used_mb())
                self.peak_node_rss = max(self.peak_node_rss, self.c.rss_total_mb())
            except Exception:
                pass


# ---- one run

def per_node_config(sc, subject):
    cfg = {0: {"yaml": dict((sc.get("node_config") or {}).get("all") or {})}}
    for k, v in (sc.get("node_config") or {}).items():
        m = re.fullmatch(r"n(\d)", k)
        if m:
            cfg[int(m.group(1))] = {"yaml": dict(v or {})}
    cfg[0]["autonomic"] = SUBJECT_AUTONOMIC[subject]
    return cfg


def own_pids(c):
    """Pids that belong to the running harness: itself, the nodes, the stress processes (descendants are added by machine.py)."""
    pids = [os.getpid()]
    for n in c.nodes:
        try:
            pids.append(n.pid())
            if n.proc:
                pids.append(n.proc.pid)
        except Exception:
            pass
    pids += [sp.pid for sp in list(_live["stress"])]
    return [x for x in pids if x]


def run_one(subject, scenario_path, out, quick=False, probe_rate=40, heap="512M", new_size="128M", keep_data=False,
            consecutive=vd.CONSECUTIVE_INTERVALS, machine_cfg=None, allow_shared=False, idle_wait_s=0):
    sc = miniyaml.load_file(scenario_path)
    name = sc["name"]
    base = TIMELINES["quick" if quick else "full"]
    misconfig = bool(sc.get("misconfig"))
    tl = {"warmup": base["warmup"], "baseline": base["baseline"],
          "fault": base["fault"] if quick else int(sc.get("fault_len", base["fault"])), "recovery": base["recovery"]}
    if misconfig:
        # the misconfiguration is in place from the start; the "fault" phase is the rest of the run
        tl["fault"] = tl["recovery"] = 0
        tl["rest"] = base["fault"] + base["recovery"] if quick else 330
    tl["total"] = tl["warmup"] + tl["baseline"] + tl["fault"] + tl["recovery"] + tl.get("rest", 0)
    deadline = int(sc.get("recovery_deadline", base["deadline"]))
    tail_s = int(0.4 * tl["total"]) if quick else 120

    pre = []
    if not allow_shared:
        pre = mc.preflight(machine_cfg, wait_s=idle_wait_s)
        if pre:
            raise mc.Busy(pre)
    else:
        pre = mc.preflight(machine_cfg)            # recorded, not enforced
    out = os.path.abspath(out)
    os.makedirs(out, exist_ok=True)
    result = {"subject": subject, "scenario": name, "title": sc.get("title"), "category": sc.get("category"),
              "quick": quick, "timeline": tl, "recovery_deadline_s": deadline, "probe_rate": probe_rate,
              "heap": heap, "load": sc.get("load"), "consecutive_intervals": consecutive,
              "allow_shared": allow_shared, "preflight_evidence": pre, "started": time.strftime("%Y-%m-%dT%H:%M:%S"), "events": []}
    free0 = disk_free_mb(out)
    c = cl.Cluster(HOME, os.path.join(out, "cluster"), heap=heap, new_size=new_size)
    _live["clusters"].append(c)
    sampler = Sampler(c)
    watch = mc.Watch(lambda: own_pids(c), machine_cfg)
    p = None
    stress_procs = []
    t_run = time.time()
    try:
        log("%s/%s: creating cluster (heap %s)" % (subject, name, heap))
        c.create(per_node_config(sc, subject))
        for n in c.nodes:
            t = time.time()
            n.start()
            log("node %d UN after %d s" % (n.i, time.time() - t))
        result["cluster_ready_s"] = round(time.time() - t_run)
        sampler.start()
        p = pr.Probe(HOME, rate=probe_rate)
        p.connect()

        stress_log = []
        spec = sc["load"]
        base_p = start_stress(spec, tl["total"] + 5, os.path.join(out, "stress-base.log"))
        stress_procs.append(("base", base_p, os.path.join(out, "stress-base.log"), spec))
        p.start()
        t0 = p.t0
        watch.t0 = t0
        watch.start()
        log("probe and load started; timeline %s" % json.dumps(tl))

        fault_start = tl["warmup"] + tl["baseline"]
        events = []
        todo = []
        for f in sc.get("faults") or []:
            at = f.get("quick_at", f["at"]) if quick else f["at"]
            todo.append((fault_start + at, "f", f))
        if sc.get("extra_load"):
            todo.append((fault_start, "x", sc["extra_load"]))
            todo.append((fault_start + tl["fault"], "xs", None))
        todo.sort(key=lambda x: x[0])
        for at, kind, f in todo:
            d = t0 + at - time.time()
            if d > 0:
                time.sleep(d)
            if kind == "f":
                apply_fault(c, f, events, t0)
            elif kind == "x":
                path = os.path.join(out, "stress-extra.log")
                xp = start_stress(f, tl["fault"], path)
                stress_procs.append(("extra", xp, path, f))
                events.append({"t": round(time.time() - t0, 1), "action": "extra_load_start", "rate": f["rate"]})
                log("extra load %s ops/s started" % f["rate"])
            else:
                events.append({"t": round(time.time() - t0, 1), "action": "extra_load_end"})
        d = t0 + tl["total"] - time.time()
        if d > 0:
            time.sleep(d)
        result["events"] = events
        for n in c.nodes:
            n.thaw()                                  # never leave a node frozen for the final checks
        p.stop()
        watch.stop_flag.set()
        result["machine"] = watch.result()
        result["tainted"] = result["machine"]["tainted"]
        if result["tainted"]:
            log("TAINTED: other activity on the machine: %s" % mc.describe_taint(result["machine"]))
        log("probe stopped: %d ops logged; checking cluster" % len(p.log))
        for _, sp, _, _ in stress_procs:
            kill_stress(sp)

        # end state: a node that is running but still starting gets up to 90 s to be UN
        end = {"nodes_expected": cl.NODE_COUNT, "down": []}
        deadline_t = time.time() + 90
        while True:
            down = [n.i for n in c.nodes if not (n.alive() and n.up_normal_in_view())]
            if not down or time.time() > deadline_t or all(not c.node(i).alive() for i in down):
                break
            time.sleep(5)
        end["down"] = down
        end["nodes_up"] = cl.NODE_COUNT - len(down)
        result["end_state"] = end

        if down and len(down) < cl.NODE_COUNT:
            log("nodes down at the end: %s" % down)
        ledger = p.verify() if len(down) < 2 else {"lost_writes": 0, "zombies": 0, "unverified_keys": len(p.ledger),
                                                    "ledger_keys": len(p.ledger), "note": "QUORUM not possible at the end"}
        result["ledger"] = ledger
        p.write_log(os.path.join(out, "probe.csv"))
        v = vd.evaluate(p.log, tl, ledger, end, misconfig, deadline, tail_s, consecutive)
        result.update({"verdict": v.pop("verdict"), "service": v})

        result["stress"] = {nm: parse_stress(path, int(sp_spec.get("rate", DEFAULT_RATE))) for nm, _, path, sp_spec in stress_procs}

        if subject.startswith("autonomic"):
            result["layer"] = collect_layer(c, out)
        result["resources"] = {"peak_machine_used_mb": sampler.peak_used, "peak_node_rss_total_mb": sampler.peak_node_rss}
        log("%s/%s verdict: %s%s %s" % (subject, name, vd.verdict_text(result["verdict"]), " (TAINTED)" if result.get("tainted") else "",
                                        "; ".join(v["reasons"])))
        if v["blips"]["count"]:
            log("%d blip(s) (single intervals outside the service level, not counted): %s" % (v["blips"]["count"], v["blips"]["times"]))
    except BaseException as e:
        result["error"] = "%s: %s" % (type(e).__name__, e)
        result["verdict"] = "harness_error"
        log("ERROR %s" % result["error"])
        if isinstance(e, KeyboardInterrupt):
            raise
    finally:
        sampler.stop_flag.set()
        watch.stop_flag.set()
        for _, sp, _, _ in stress_procs:
            kill_stress(sp)
        if p:
            p.close()
        c.teardown()
        if not keep_data:
            c.remove_data()
        if c in _live["clusters"]:
            _live["clusters"].remove(c)
        if "machine" not in result and watch.samples:
            result["machine"] = watch.result()
            result["tainted"] = result["machine"]["tainted"]
        result["run_seconds"] = round(time.time() - t_run)
        result["disk_free_mb_before"] = free0
        result["disk_free_mb_after"] = disk_free_mb(out)
        with open(os.path.join(out, "result.json"), "w") as f:
            json.dump(result, f, indent=1, default=str)
    return result


def collect_layer(c, out):
    summary = {"nodes": {}}
    for n in c.nodes:
        if not n.alive():
            summary["nodes"][n.i] = {"note": "node not running at the end"}
            continue
        rc, hist = n.nodetool("autonomic", "history", timeout=60)
        rc2, diag = n.nodetool("autonomic", "history", "--diagnoses", timeout=60)
        with open(os.path.join(out, "autonomic-history-node%d.txt" % n.i), "w") as f:
            f.write("# nodetool autonomic history (rc %d)\n%s\n# nodetool autonomic history --diagnoses (rc %d)\n%s\n" % (rc, hist, rc2, diag))
        actions = [l for l in hist.splitlines() if "actuator=" in l]
        diags = [l for l in diag.splitlines() if l.strip() and not l.startswith(("#", "Diagnoses"))]
        kinds = {}
        for l in actions:
            m = re.search(r"actuator=(\S+)", l)
            kinds[m.group(1)] = kinds.get(m.group(1), 0) + 1
        dk = {}
        for l in diag.splitlines():
            m = re.search(r"\b(type|diagnosis)=(\S+)", l)
            if m:
                dk[m.group(2)] = dk.get(m.group(2), 0) + 1
        summary["nodes"][n.i] = {"history_rc": rc, "actions": len(actions), "actions_by_actuator": kinds,
                                 "diagnosis_lines": len(diags), "diagnoses_by_type": dk}
    summary["actions_total"] = sum(v.get("actions", 0) for v in summary["nodes"].values())
    return summary


# ---- report

def load_result(path):
    """Read a result.json; verdict names of older runs (sailed, recovered, needs_operator) are mapped to the current ones."""
    with open(path) as f:
        r = json.load(f)
    r["verdict"] = vd.normalize_verdict(r.get("verdict"))
    return r


def load_results(out):
    res = []
    for d in sorted(os.listdir(out)):
        p = os.path.join(out, d, "result.json")
        if os.path.isfile(p):
            res.append(load_result(p))
    return res


def fmt_cell(r):
    if r.get("verdict") == "harness_error":
        return "HARNESS ERROR"
    s = r["service"]
    lg = r["ledger"]
    bad = ""
    if lg.get("lost_writes") or lg.get("zombies"):
        bad = " LOST %d ZOMBIE %d" % (lg.get("lost_writes", 0), lg.get("zombies", 0))
    bl = (s.get("blips") or {}).get("count")
    blips = ", %d blip%s" % (bl, "" if bl == 1 else "s") if bl else ""
    taint = " **TAINTED**" if r.get("tainted") else ""
    return "%s%s (p99 %s/%s ms, %ds out%s%s)" % (vd.verdict_text(r["verdict"]), taint, s["worst_p99_ms"], s["baseline_p99_ms"], s["seconds_outside"], blips, bad)


def write_report(results, out, stopped_early=False):
    scs = []
    subs = []
    for r in results:
        if r["scenario"] not in scs:
            scs.append(r["scenario"])
        if r["subject"] not in subs:
            subs.append(r["subject"])
    by = {(r["subject"], r["scenario"]): r for r in results}
    gate = vd.s0_gate(results)
    L = ["# Gauntlet report", ""]
    if gate["status"] == "invalid":
        L += ["## INVALID: the no-fault control (S0) did not get \"no harm\" on every subject", "",
              "A matrix whose S0 is not clean measures the machine, not the subjects (report 2026-11-28, G-2). The numbers below are "
              "not a result and no comparison between subjects is made.", ""]
        L += s0_table(gate)
        if stopped_early:
            L += ["", "The matrix was stopped after S0 (`--s0-first`); the other scenarios were not run."]
        L.append("")
    elif gate["status"] == "not_calibrated":
        L += ["## NOT CALIBRATED: %s" % gate["why"], "",
              "Without a clean S0 (no fault, \"no harm\" on every subject) there is no evidence that the machine and the "
              "service level are quiet enough for a difference to mean anything. Treat every verdict below as uncalibrated.", ""]
    else:
        L += ["Calibration: S0 (no fault) got \"no harm\" on every subject, none tainted.", ""]
        L += s0_table(gate)
        L.append("")
    tainted = [r for r in results if r.get("tainted")]
    if tainted:
        L += ["## Tainted runs", "", "Other heavy activity was seen on the machine during these runs. Their verdicts are reported but "
              "flagged, and they are excluded from the comparison.", ""]
        for r in tainted:
            L.append("- %s/%s: %s" % (r["subject"], r["scenario"], mc.describe_taint(r.get("machine") or {})))
        L.append("")
    shared = [r for r in results if r.get("allow_shared")]
    if shared:
        L += ["Started with `--allow-shared` (the pre-start machine check was not enforced): %s." % ", ".join("%s/%s" % (r["subject"], r["scenario"]) for r in shared), ""]
    L += ["Run directory: `%s`. Quick timeline: %s. Cell: verdict (worst p99 / baseline p99, seconds outside the service level, blips, ledger problems). "
          "A breach needs %s consecutive 10 s intervals outside the service level; fewer is a blip and does not change the verdict." % (
              out, any(r.get("quick") for r in results), next((r.get("consecutive_intervals") for r in results if r.get("consecutive_intervals")), "?")), "",
          "| scenario | " + " | ".join(subs) + " |", "|---|" + "---|" * len(subs)]
    for s in scs:
        t = next(r for r in results if r["scenario"] == s).get("title") or ""
        L.append("| %s %s | " % (s, t) + " | ".join(fmt_cell(by[(u, s)]) if (u, s) in by else "-" for u in subs) + " |")
    L += ["", "## Numbers", "", "| scenario | subject | verdict | baseline p99 ms | worst p99 ms | intervals outside | blips (count, times s) | errors by kind | lost | zombie | unknown (present/absent) | stale reads | layer actions | run s |", "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for r in results:
        if r.get("verdict") == "harness_error":
            L.append("| %s | %s | HARNESS ERROR: %s ||||||||||||" % (r["scenario"], r["subject"], r.get("error")))
            continue
        s, lg = r["service"], r["ledger"]
        bl = s.get("blips") or {"count": 0, "times": []}
        L.append("| %s | %s | %s%s | %s | %s | %d/%d | %s | %s | %s | %s | %s/%s | %s | %s | %s |" % (
            r["scenario"], r["subject"], vd.verdict_text(r["verdict"]), " (TAINTED)" if r.get("tainted") else "", s["baseline_p99_ms"], s["worst_p99_ms"],
            s["intervals_outside"], s["intervals_total"], "%d %s" % (bl["count"], bl["times"]) if bl["count"] else "0",
            json.dumps(s["errors_by_kind"]) if s["errors_by_kind"] else "none", lg.get("lost_writes"), lg.get("zombies"),
            lg.get("unknown_ops_present"), lg.get("unknown_ops_absent"), lg.get("stale_reads_midrun"),
            (r.get("layer") or {}).get("actions_total", "-"), r.get("run_seconds")))
    L += ["", "## What differed", ""]
    if gate["status"] == "invalid":
        L.append("Not presented: the calibration (S0) is invalid.")
    else:
        diffs = 0
        for s in scs:
            rs = [by[(u, s)] for u in subs if (u, s) in by and by[(u, s)].get("verdict") != "harness_error" and not by[(u, s)].get("tainted")]
            if len(rs) < 2:
                continue
            a, b = rs[0], rs[1]
            notes = []
            if a["verdict"] != b["verdict"]:
                notes.append("verdict %s=%s, %s=%s" % (a["subject"], vd.verdict_text(a["verdict"]), b["subject"], vd.verdict_text(b["verdict"])))
            for k, label in (("seconds_outside", "seconds outside the service level"), ("worst_p99_ms", "worst p99 ms")):
                x, y = a["service"][k], b["service"][k]
                if x != y and (abs(x - y) > 0.25 * max(x, y, 1)):
                    notes.append("%s: %s=%s, %s=%s" % (label, a["subject"], x, b["subject"], y))
            for r in (a, b):
                if r["ledger"].get("lost_writes") or r["ledger"].get("zombies"):
                    notes.append("%s has lost writes/zombies" % r["subject"])
                if (r.get("layer") or {}).get("actions_total"):
                    notes.append("%s layer actions: %s" % (r["subject"], json.dumps({k: v["actions_by_actuator"] for k, v in r["layer"]["nodes"].items() if v.get("actions")})))
            if notes:
                diffs += 1
                L.append("- **%s**: " % s + "; ".join(notes))
        if not diffs:
            L.append("Nothing differed beyond noise (one run each; a single run is evidence, not proof).")
        if tainted:
            L.append("Tainted runs were left out of this comparison.")
    L += ["", "A single run is evidence, not proof: repeat each pair at least 3 times before reporting a difference as a finding."]
    with open(os.path.join(out, "report.md"), "w") as f:
        f.write("\n".join(L) + "\n")


def s0_table(gate):
    L = ["| subject | S0 verdict | tainted | seconds outside | worst p99 ms | baseline p99 ms | blips | why not clean |", "|---|---|---|---|---|---|---|---|"]
    for e in gate["s0"]:
        L.append("| %s | %s | %s | %s | %s | %s | %s | %s |" % (e["subject"], vd.verdict_text(e["verdict"]), "yes" if e["tainted"] else "no",
                 e["seconds_outside"], e["worst_p99_ms"], e["baseline_p99_ms"], e["blips"], "; ".join(e["problems"]) or "-"))
    return L


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for nm in ("run", "matrix"):
        s = sub.add_parser(nm)
        s.add_argument("--out", required=True)
        s.add_argument("--quick", action="store_true", help="short timeline: warmup 30 s, baseline 45 s, fault 45 s, recovery 90 s")
        s.add_argument("--probe-rate", type=int, default=40)
        s.add_argument("--heap", default="512M")
        s.add_argument("--new-size", default="128M")
        s.add_argument("--keep-data", action="store_true")
        s.add_argument("--consecutive-intervals", type=int, default=vd.CONSECUTIVE_INTERVALS,
                       help="consecutive 10 s intervals outside the service level that make a breach (default %(default)s); fewer is a blip")
        s.add_argument("--allow-shared", action="store_true", help="start even if the machine is busy (the run is still tainted if it is disturbed)")
        s.add_argument("--start-load-per-cpu", type=float, default=mc.DEFAULTS["start_load_per_cpu"], help="refuse to start above this 1-minute load per CPU (default %(default)s)")
        s.add_argument("--run-load-per-cpu", type=float, default=mc.DEFAULTS["run_load_per_cpu"], help="taint the run above this load per CPU during it (default %(default)s)")
        s.add_argument("--proc-cpu-pct", type=float, default=mc.DEFAULTS["proc_cpu_pct"], help="a foreign heavy process counts at this %% of one core (default %(default)s)")
        s.add_argument("--idle-wait", type=int, default=0, help="seconds to wait for a busy machine to calm down before refusing (a matrix waits at least 180 s between runs)")
        if nm == "run":
            s.add_argument("--subject", required=True, choices=sorted(SUBJECT_AUTONOMIC))
            s.add_argument("--scenario", required=True)
        else:
            s.add_argument("--subjects", default="stock,autonomic")
            s.add_argument("--scenarios", default="S0,S1,S2,S3,S4,S5,S6,S7")
            s.add_argument("--s0-first", action=argparse.BooleanOptionalAction, default=True,
                           help="run S0 for every subject first and stop if any is not 'no harm' (default on)")
    s = sub.add_parser("report", help="rewrite report.md from the result.json files under --out")
    s.add_argument("--out", required=True)
    a = ap.parse_args()
    signal.signal(signal.SIGTERM, _sig)
    if a.cmd == "report":
        out = os.path.abspath(a.out)
        write_report(load_results(out), out)
        print("wrote " + os.path.join(out, "report.md"))
        return 0
    if a.consecutive_intervals < 1:
        ap.error("--consecutive-intervals must be at least 1")
    mcfg = {"start_load_per_cpu": a.start_load_per_cpu, "run_load_per_cpu": a.run_load_per_cpu, "proc_cpu_pct": a.proc_cpu_pct}
    kw = dict(quick=a.quick, probe_rate=a.probe_rate, heap=a.heap, new_size=a.new_size, keep_data=a.keep_data,
              consecutive=a.consecutive_intervals, machine_cfg=mcfg, allow_shared=a.allow_shared, idle_wait_s=a.idle_wait)
    try:
        if a.cmd == "run":
            r = run_one(a.subject, a.scenario, a.out, **kw)
            write_report([r], os.path.abspath(a.out))
            print(json.dumps({k: r.get(k) for k in ("subject", "scenario", "verdict", "tainted", "error")}))
            return 0 if r.get("verdict") != "harness_error" else 1
        results = []
        out = os.path.abspath(a.out)
        os.makedirs(out, exist_ok=True)
        names = a.scenarios.split(",")
        subjects = a.subjects.split(",")
        control = [n for n in names if os.path.splitext(os.path.basename(n))[0] == vd.CONTROL_SCENARIO]
        order = (control + [n for n in names if n not in control]) if a.s0_first else names
        stopped = False
        for sc in order:
            for sj in subjects:
                path = sc if os.path.exists(sc) else os.path.join(HERE, "scenarios", sc + ".yaml")
                if results:                                   # the load average of the previous run needs time to decay
                    kw["idle_wait_s"] = max(a.idle_wait, 180)
                results.append(run_one(sj, path, os.path.join(out, "%s-%s" % (sj, os.path.splitext(os.path.basename(path))[0])), **kw))
                write_report(results, out)
            if a.s0_first and sc in control and vd.s0_gate(results)["status"] == "invalid":
                log("S0 is not clean on every subject: the matrix is INVALID, stopping (see report.md)")
                stopped = True
                break
        write_report(results, out, stopped_early=stopped)
        return 0
    except mc.Busy as e:
        log("REFUSING TO START: the machine is not idle: %s. Use --allow-shared to run anyway (the result will be unreliable)." % e)
        if a.cmd == "matrix" and results:
            write_report(results, out)
        return 2


if __name__ == "__main__":
    rc = 1
    try:
        rc = main()
    finally:
        cleanup_all()
    sys.exit(rc)
