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

"""Is the machine ours? Detects other heavy activity before and during a run (docs/plan/eval-harness.md, "Machine").

Report 2026-11-28, finding G-2: on a shared machine the verdict measures the neighbours. Two checks, both from /proc
(standard library only):

- load: the 1-minute load average divided by the CPU count;
- foreign heavy processes: a process whose name is on HEAVY_NAMES, that does not belong to this run (not the harness,
  not a node, not a stress process, nor any descendant of those), and that used at least `proc_cpu_pct` percent of one
  core between two snapshots.

Before the start a busy machine refuses the run (`--allow-shared` overrides); during the run the same assessment is
sampled every `sample_s` seconds and any evidence marks the run tainted.
"""

import os
import threading
import time

HEAVY_NAMES = ("java", "ant", "cargo", "rustc", "cc1", "cc1plus", "gcc", "g++", "cc", "c++", "miri", "cargo-miri")

# Thresholds (all settings, see DEFAULTS and the command line). Not calibrated on a real run: the during-run load limit
# in particular has to sit above the load the run itself makes (3 nodes, stress, probe on 4 cores).
DEFAULTS = {
    "start_load_per_cpu": 0.5,    # refuse to start above this 1-minute load per CPU
    "run_load_per_cpu": 2.0,      # during a run: evidence above this (the run itself loads the box)
    "proc_cpu_pct": 25.0,         # a foreign heavy process counts when it uses this much of one core
    "sample_s": 10.0,             # sampling interval during a run
    "start_window_s": 3.0,        # pre-start: the two snapshots are this far apart
}


def clk_tck():
    try:
        return os.sysconf("SC_CLK_TCK")
    except (ValueError, OSError, AttributeError):
        return 100


def read_snapshot(proc_root="/proc", now=time.time):
    """{"time", "load1", "ncpu", "procs": {pid: {"ppid", "comm", "cmd", "ticks"}}} from /proc."""
    procs = {}
    try:
        names = os.listdir(proc_root)
    except OSError:
        names = []
    for name in names:
        if not name.isdigit():
            continue
        try:
            with open(os.path.join(proc_root, name, "stat")) as f:
                stat = f.read()
            # pid (comm) state ppid ...; comm may contain spaces and parentheses, so split at the last ')'
            head, tail = stat.split("(", 1)[1].rsplit(")", 1)
            fields = tail.split()
            ppid, utime, stime = int(fields[1]), int(fields[11]), int(fields[12])
            try:
                with open(os.path.join(proc_root, name, "cmdline"), "rb") as f:
                    cmd = f.read().replace(b"\0", b" ").decode("utf-8", "replace").strip()
            except OSError:
                cmd = ""
            procs[int(name)] = {"ppid": ppid, "comm": head, "cmd": cmd[:200], "ticks": utime + stime}
        except (OSError, ValueError, IndexError):
            continue          # the process exited while being read
    try:
        with open(os.path.join(proc_root, "loadavg")) as f:
            load1 = float(f.read().split()[0])
    except (OSError, ValueError, IndexError):
        load1 = 0.0
    return {"time": now(), "load1": load1, "ncpu": os.cpu_count() or 1, "procs": procs}


def own_set(roots, procs):
    """The roots and every descendant of them in the process table."""
    own = set(r for r in roots if r)
    changed = True
    while changed:
        changed = False
        for pid, p in procs.items():
            if pid not in own and p["ppid"] in own:
                own.add(pid)
                changed = True
    return own


def is_heavy_name(p):
    names = set([p["comm"]])
    first = p["cmd"].split(" ", 1)[0] if p["cmd"] else ""
    if first:
        names.add(os.path.basename(first))
    return any(n in HEAVY_NAMES for n in names)


def assess(prev, cur, own_roots, cfg, start=False, tck=100):
    """Evidence of other activity between two snapshots: a list of dicts (kind "load" or "process"). Pure."""
    ev = []
    limit = cfg["start_load_per_cpu"] if start else cfg["run_load_per_cpu"]
    per_cpu = cur["load1"] / float(max(1, cur["ncpu"]))
    if per_cpu > limit:
        ev.append({"kind": "load", "load1": round(cur["load1"], 2), "ncpu": cur["ncpu"],
                   "load_per_cpu": round(per_cpu, 2), "limit": limit})
    dt = cur["time"] - prev["time"]
    if dt > 0:
        own = own_set(own_roots, cur["procs"])
        for pid, p in cur["procs"].items():
            if pid in own or not is_heavy_name(p):
                continue
            q = prev["procs"].get(pid)
            if q is None or q["comm"] != p["comm"]:
                continue                       # new since the last snapshot: no rate yet
            pct = 100.0 * (p["ticks"] - q["ticks"]) / float(tck) / dt
            if pct >= cfg["proc_cpu_pct"]:
                ev.append({"kind": "process", "pid": pid, "comm": p["comm"], "cmd": p["cmd"][:120], "cpu_pct": round(pct, 1)})
    return ev


class Busy(Exception):
    def __init__(self, evidence):
        super().__init__(describe(evidence))
        self.evidence = evidence


def describe(evidence):
    parts = []
    for e in evidence:
        if e["kind"] == "load":
            parts.append("load average %.2f on %d CPUs (%.2f per CPU, limit %.2f)" % (e["load1"], e["ncpu"], e["load_per_cpu"], e["limit"]))
        else:
            parts.append("process %s pid %d using %.0f%% of a core (%s)" % (e["comm"], e["pid"], e["cpu_pct"], e["cmd"][:60]))
    return "; ".join(parts)


def preflight(cfg=None, own_roots=None, take=read_snapshot, sleep=time.sleep, wait_s=0.0, poll_s=10.0, tck=None):
    """Return the evidence list before a start ([] = the machine is ours). With wait_s, retries until it is clear or
    wait_s has passed (load average decays after a previous run). `take` and `sleep` are injectable for tests."""
    cfg = dict(DEFAULTS, **(cfg or {}))
    roots = own_roots if own_roots is not None else [os.getpid()]
    tck = tck or clk_tck()
    waited = 0.0
    while True:
        a = take()
        sleep(cfg["start_window_s"])
        b = take()
        ev = assess(a, b, roots, cfg, start=True, tck=tck)
        if not ev or waited >= wait_s:
            return ev
        sleep(poll_s)
        waited += poll_s + cfg["start_window_s"]


class Watch(threading.Thread):
    """Samples during a run. own_roots_fn() returns the run's pids (harness, nodes, stress) at each sample."""

    def __init__(self, own_roots_fn, cfg=None, take=read_snapshot, t0=None, tck=None):
        super().__init__(daemon=True)
        self.cfg = dict(DEFAULTS, **(cfg or {}))
        self.own_roots_fn, self.take, self.tck = own_roots_fn, take, tck or clk_tck()
        self.t0 = t0 if t0 is not None else time.time()
        self.stop_flag = threading.Event()
        self.samples, self.max_load_per_cpu = 0, 0.0
        self.processes, self.load = {}, None          # aggregated evidence

    def run(self):
        prev = self.take()
        while not self.stop_flag.wait(self.cfg["sample_s"]):
            try:
                cur = self.take()
                self.observe(prev, cur)
                prev = cur
            except Exception:
                pass

    def observe(self, prev, cur):
        """One sample: assess and aggregate. Separate from run() so tests can drive it."""
        self.samples += 1
        t = round(cur["time"] - self.t0, 1)
        self.max_load_per_cpu = max(self.max_load_per_cpu, round(cur["load1"] / float(max(1, cur["ncpu"])), 2))
        for e in assess(prev, cur, self.own_roots_fn(), self.cfg, start=False, tck=self.tck):
            if e["kind"] == "load":
                d = self.load or {"kind": "load", "first_t": t, "peak_load1": 0.0, "ncpu": e["ncpu"], "limit": e["limit"], "samples": 0}
                d.update({"last_t": t, "peak_load1": max(d["peak_load1"], e["load1"]), "samples": d["samples"] + 1})
                self.load = d
            else:
                d = self.processes.get(e["pid"]) or {"kind": "process", "pid": e["pid"], "comm": e["comm"], "cmd": e["cmd"],
                                                    "first_t": t, "peak_cpu_pct": 0.0, "samples": 0}
                d.update({"last_t": t, "peak_cpu_pct": max(d["peak_cpu_pct"], e["cpu_pct"]), "samples": d["samples"] + 1})
                self.processes[e["pid"]] = d

    def result(self):
        ev = ([self.load] if self.load else []) + sorted(self.processes.values(), key=lambda d: d["first_t"])
        return {"tainted": bool(ev), "evidence": ev[:20], "samples": self.samples,
                "max_load_per_cpu": self.max_load_per_cpu, "thresholds": self.cfg}


def describe_taint(m):
    """One line for reports from a Watch.result() dict."""
    parts = []
    for e in m.get("evidence", []):
        if e["kind"] == "load":
            parts.append("load %.2f on %d CPUs at %s-%s s" % (e["peak_load1"], e["ncpu"], e["first_t"], e["last_t"]))
        else:
            parts.append("%s pid %d up to %.0f%% of a core at %s-%s s" % (e["comm"], e["pid"], e["peak_cpu_pct"], e["first_t"], e["last_t"]))
    return "; ".join(parts)
