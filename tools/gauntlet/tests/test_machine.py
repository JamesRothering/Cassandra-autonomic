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

"""The machine check with fake process lists and load values (never the real machine). Run: python3 -m unittest discover -s tools/gauntlet/tests"""

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import machine as mc  # noqa: E402

CFG = dict(mc.DEFAULTS)
TCK = 100


def proc(ppid, comm, ticks, cmd=None):
    return {"ppid": ppid, "comm": comm, "cmd": cmd or comm, "ticks": ticks}


def snap(t, procs, load1=0.1, ncpu=4):
    return {"time": t, "load1": load1, "ncpu": ncpu, "procs": procs}


def pair(procs0, procs1, load1=0.1, dt=10.0):
    return snap(0.0, procs0, load1), snap(dt, procs1, load1)


class AssessTest(unittest.TestCase):
    def test_idle_machine(self):
        a, b = pair({1: proc(0, "systemd", 0), 100: proc(1, "java", 0)}, {1: proc(0, "systemd", 5), 100: proc(1, "java", 5)})
        self.assertEqual(mc.assess(a, b, [os.getpid()], CFG, start=True, tck=TCK), [])      # java at 0.5% of a core

    def test_foreign_busy_java_is_evidence(self):
        a, b = pair({100: proc(1, "java", 0)}, {100: proc(1, "java", 500)})                  # 500 ticks / 100 / 10 s = 50%
        ev = mc.assess(a, b, [999], CFG, tck=TCK)
        self.assertEqual(len(ev), 1)
        self.assertEqual((ev[0]["kind"], ev[0]["pid"], ev[0]["cpu_pct"]), ("process", 100, 50.0))

    def test_own_node_and_descendants_are_excluded(self):
        procs0 = {10: proc(1, "python3", 0), 20: proc(10, "bash", 0), 30: proc(20, "java", 0), 40: proc(1, "java", 0)}
        procs1 = {10: proc(1, "python3", 0), 20: proc(10, "bash", 0), 30: proc(20, "java", 900), 40: proc(1, "java", 900)}
        a, b = pair(procs0, procs1)
        ev = mc.assess(a, b, [10], CFG, tck=TCK)
        self.assertEqual([e["pid"] for e in ev], [40])                                        # 30 is a descendant of the harness
        ev = mc.assess(a, b, [10, 40], CFG, tck=TCK)                                          # a node given by pid
        self.assertEqual(ev, [])

    def test_every_heavy_name_counts_and_others_do_not(self):
        names = ["java", "ant", "cargo", "rustc", "cc1", "gcc", "miri"]
        for nm in names:
            a, b = pair({50: proc(1, nm, 0)}, {50: proc(1, nm, 1000)})
            self.assertEqual(len(mc.assess(a, b, [1000], CFG, tck=TCK)), 1, nm)
        a, b = pair({50: proc(1, "firefox", 0)}, {50: proc(1, "firefox", 1000)})
        self.assertEqual(mc.assess(a, b, [1000], CFG, tck=TCK), [])

    def test_name_taken_from_cmdline_when_comm_differs(self):
        a, b = pair({50: proc(1, "MainThread", 0, "/usr/lib/jvm/bin/java -jar x")}, {50: proc(1, "MainThread", 1000, "/usr/lib/jvm/bin/java -jar x")})
        self.assertEqual(len(mc.assess(a, b, [1000], CFG, tck=TCK)), 1)

    def test_below_cpu_threshold_is_not_evidence(self):
        a, b = pair({50: proc(1, "java", 0)}, {50: proc(1, "java", 200)})                    # 20% < 25%
        self.assertEqual(mc.assess(a, b, [1000], CFG, tck=TCK), [])
        cfg = dict(CFG, proc_cpu_pct=10.0)
        self.assertEqual(len(mc.assess(a, b, [1000], cfg, tck=TCK)), 1)

    def test_new_process_without_previous_snapshot_is_skipped(self):
        a, b = pair({}, {50: proc(1, "java", 5000)})
        self.assertEqual(mc.assess(a, b, [1000], CFG, tck=TCK), [])

    def test_pid_reuse_with_other_name_is_skipped(self):
        a, b = pair({50: proc(1, "bash", 0)}, {50: proc(1, "java", 5000)})
        self.assertEqual(mc.assess(a, b, [1000], CFG, tck=TCK), [])

    def test_load_limits_differ_at_start_and_during_run(self):
        a, b = pair({}, {}, load1=3.0)                                                         # 0.75 per CPU on 4 CPUs
        self.assertEqual(mc.assess(a, b, [1], CFG, start=True, tck=TCK)[0]["kind"], "load")
        self.assertEqual(mc.assess(a, b, [1], CFG, start=False, tck=TCK), [])
        a, b = pair({}, {}, load1=9.0)                                                         # 2.25 per CPU
        self.assertEqual(mc.assess(a, b, [1], CFG, start=False, tck=TCK)[0]["load_per_cpu"], 2.25)

    def test_describe_names_process_and_load(self):
        a, b = pair({50: proc(1, "rustc", 0)}, {50: proc(1, "rustc", 1000)}, load1=9.0)
        text = mc.describe(mc.assess(a, b, [1000], CFG, tck=TCK))
        self.assertIn("rustc pid 50", text)
        self.assertIn("load average 9.00 on 4 CPUs", text)


class PreflightTest(unittest.TestCase):
    def fake(self, snaps):
        it = iter(snaps)
        return lambda: next(it)

    def test_idle_machine_starts(self):
        s = [snap(0, {50: proc(1, "java", 0)}), snap(3, {50: proc(1, "java", 3)})]
        self.assertEqual(mc.preflight(CFG, [1000], take=self.fake(s), sleep=lambda x: None, tck=TCK), [])

    def test_busy_machine_refuses(self):
        s = [snap(0, {50: proc(1, "cargo", 0)}), snap(3, {50: proc(1, "cargo", 300)})]
        ev = mc.preflight(CFG, [1000], take=self.fake(s), sleep=lambda x: None, tck=TCK)
        self.assertEqual(ev[0]["comm"], "cargo")

    def test_wait_until_calm(self):
        busy = [snap(0, {}, load1=3.0), snap(3, {}, load1=3.0)]
        calm = [snap(13, {}, load1=0.3), snap(16, {}, load1=0.3)]
        slept = []
        ev = mc.preflight(CFG, [1000], take=self.fake(busy + calm), sleep=slept.append, wait_s=60, tck=TCK)
        self.assertEqual(ev, [])
        self.assertIn(10.0, slept)

    def test_wait_gives_up(self):
        busy = [snap(i, {}, load1=3.0) for i in range(40)]
        ev = mc.preflight(CFG, [1000], take=self.fake(busy), sleep=lambda x: None, wait_s=20, tck=TCK)
        self.assertEqual(ev[0]["kind"], "load")


class WatchTest(unittest.TestCase):
    def test_clean_run_not_tainted(self):
        w = mc.Watch(lambda: [10], CFG, take=lambda: None, t0=0.0, tck=TCK)
        w.observe(snap(0, {10: proc(1, "python3", 0)}), snap(10, {10: proc(1, "python3", 100)}))
        r = w.result()
        self.assertFalse(r["tainted"])
        self.assertEqual(r["samples"], 1)

    def test_foreign_process_taints_with_times(self):
        w = mc.Watch(lambda: [10], CFG, take=lambda: None, t0=1000.0, tck=TCK)
        p0 = {10: proc(1, "python3", 0), 77: proc(1, "rustc", 0)}
        w.observe(snap(1000, p0), snap(1010, {10: proc(1, "python3", 0), 77: proc(1, "rustc", 400)}))
        w.observe(snap(1010, p0), snap(1020, {10: proc(1, "python3", 0), 77: proc(1, "rustc", 900)}))
        r = w.result()
        self.assertTrue(r["tainted"])
        e = r["evidence"][0]
        self.assertEqual((e["comm"], e["first_t"], e["last_t"], e["samples"]), ("rustc", 10.0, 20.0, 2))
        self.assertEqual(e["peak_cpu_pct"], 90.0)
        self.assertIn("rustc pid 77", mc.describe_taint(r))

    def test_high_load_taints(self):
        w = mc.Watch(lambda: [10], CFG, take=lambda: None, t0=0.0, tck=TCK)
        w.observe(snap(0, {}, load1=1.0), snap(10, {}, load1=10.0))
        r = w.result()
        self.assertTrue(r["tainted"])
        self.assertEqual(r["evidence"][0]["kind"], "load")
        self.assertEqual(r["max_load_per_cpu"], 2.5)

    def test_own_pids_follow_the_callback(self):
        own = [10]
        w = mc.Watch(lambda: own, CFG, take=lambda: None, t0=0.0, tck=TCK)
        p0 = {10: proc(1, "python3", 0), 20: proc(1, "java", 0)}
        p1 = {10: proc(1, "python3", 0), 20: proc(1, "java", 900)}
        w.observe(snap(0, p0), snap(10, p1))
        self.assertTrue(w.result()["tainted"])
        w2 = mc.Watch(lambda: [10, 20], CFG, take=lambda: None, t0=0.0, tck=TCK)      # a node started later is registered
        w2.observe(snap(0, p0), snap(10, p1))
        self.assertFalse(w2.result()["tainted"])


class ReadSnapshotTest(unittest.TestCase):
    def test_reads_a_fake_proc_tree(self):
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(os.path.join(d, "42"))
            with open(os.path.join(d, "42", "stat"), "w") as f:
                f.write("42 (my (odd) java) S 7 0 0 0 0 0 0 0 0 0 120 30 0 0 20 0 1 0 1 0 0\n")
            with open(os.path.join(d, "42", "cmdline"), "wb") as f:
                f.write(b"/bin/java\0-jar\0x.jar\0")
            with open(os.path.join(d, "loadavg"), "w") as f:
                f.write("1.50 1.00 0.50 1/100 999\n")
            s = mc.read_snapshot(d)
        self.assertEqual(s["load1"], 1.5)
        self.assertEqual(s["procs"][42], {"ppid": 7, "comm": "my (odd) java", "cmd": "/bin/java -jar x.jar", "ticks": 150})


if __name__ == "__main__":
    unittest.main()
