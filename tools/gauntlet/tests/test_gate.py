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

"""The S0 calibration gate and its report. Run: python3 -m unittest discover -s tools/gauntlet/tests"""

import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import gauntlet as g  # noqa: E402
import verdict as vd  # noqa: E402


def res(subject, scenario, verdict="no_harm", tainted=False, blips=0, out=0):
    return {"subject": subject, "scenario": scenario, "title": "t", "verdict": verdict, "tainted": tainted, "quick": True,
            "consecutive_intervals": 2,
            "service": {"seconds_outside": out, "worst_p99_ms": 30.0, "baseline_p99_ms": 12.0, "intervals_outside": out // 10,
                        "intervals_total": 30, "errors_by_kind": {}, "reasons": ["x"] if verdict == "needed_human" else [],
                        "blips": {"count": blips, "times": [[100, 110]] * blips}},
            "ledger": {"lost_writes": 0, "zombies": 0}, "run_seconds": 1}


class GateTest(unittest.TestCase):
    def test_valid(self):
        gate = vd.s0_gate([res("stock", "S0"), res("autonomic", "S0"), res("stock", "S1", "self_recovered", out=20), res("autonomic", "S1")])
        self.assertEqual(gate["status"], "valid")
        self.assertEqual(len(gate["s0"]), 2)

    def test_invalid_when_one_subject_s0_not_no_harm(self):
        gate = vd.s0_gate([res("stock", "S0"), res("autonomic", "S0", "self_recovered", out=20)])
        self.assertEqual(gate["status"], "invalid")
        self.assertEqual(gate["failing"], ["autonomic"])

    def test_invalid_old_verdict_name_in_result(self):
        self.assertEqual(vd.s0_gate([res("stock", "S0", "recovered", out=20)])["status"], "invalid")
        self.assertEqual(vd.s0_gate([res("stock", "S0", "sailed")])["status"], "valid")

    def test_invalid_when_s0_tainted_even_if_no_harm(self):
        self.assertEqual(vd.s0_gate([res("stock", "S0", tainted=True)])["status"], "invalid")

    def test_invalid_when_s0_harness_error(self):
        r = {"subject": "stock", "scenario": "S0", "verdict": "harness_error", "error": "boom"}
        self.assertEqual(vd.s0_gate([r])["status"], "invalid")

    def test_not_calibrated_without_s0(self):
        gate = vd.s0_gate([res("stock", "S1"), res("autonomic", "S1")])
        self.assertEqual(gate["status"], "not_calibrated")

    def test_not_calibrated_when_a_subject_lacks_s0(self):
        gate = vd.s0_gate([res("stock", "S0"), res("stock", "S1"), res("autonomic", "S1")])
        self.assertEqual(gate["status"], "not_calibrated")

    def test_invalid_beats_missing(self):
        gate = vd.s0_gate([res("stock", "S0", "needed_human"), res("autonomic", "S1")])
        self.assertEqual(gate["status"], "invalid")


class ReportTest(unittest.TestCase):
    def report(self, results, **kw):
        with tempfile.TemporaryDirectory() as d:
            g.write_report(results, d, **kw)
            with open(os.path.join(d, "report.md")) as f:
                return f.read()

    def test_invalid_report_says_so_at_top_with_s0_numbers_and_no_comparison(self):
        text = self.report([res("stock", "S0"), res("autonomic", "S0", "self_recovered", out=20),
                            res("stock", "S1", "no_harm"), res("autonomic", "S1", "needed_human")], stopped_early=True)
        self.assertIn("INVALID", text.split("\n")[2])
        self.assertIn("| autonomic | self-recovered |", text)
        self.assertIn("Not presented", text)
        self.assertIn("stopped after S0", text)
        self.assertNotIn("verdict stock=", text)

    def test_not_calibrated_report(self):
        text = self.report([res("stock", "S1"), res("autonomic", "S1", "self_recovered", out=20)])
        self.assertIn("NOT CALIBRATED", text.split("\n")[2])
        self.assertIn("verdict stock=no harm, autonomic=self-recovered", text)

    def test_valid_report_compares_and_excludes_tainted(self):
        results = [res("stock", "S0"), res("autonomic", "S0"), res("stock", "S1"), res("autonomic", "S1", "needed_human", tainted=True)]
        results[3]["machine"] = {"evidence": [{"kind": "process", "pid": 7, "comm": "rustc", "peak_cpu_pct": 99.0, "first_t": 5, "last_t": 15}]}
        text = self.report(results)
        self.assertNotIn("INVALID", text)
        self.assertIn("## Tainted runs", text)
        self.assertIn("rustc pid 7", text)
        self.assertIn("Tainted runs were left out", text)
        self.assertNotIn("verdict stock=", text)

    def test_blips_shown_in_cell(self):
        self.assertIn("1 blip", g.fmt_cell(res("stock", "S1", blips=1)))

    def test_old_result_json_is_read_with_new_names(self):
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(os.path.join(d, "a"))
            with open(os.path.join(d, "a", "result.json"), "w") as f:
                json.dump(dict(res("stock", "S1"), verdict="needs_operator"), f)
            self.assertEqual(g.load_results(d)[0]["verdict"], "needed_human")


if __name__ == "__main__":
    unittest.main()
