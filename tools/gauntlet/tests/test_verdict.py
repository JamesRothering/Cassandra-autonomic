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

"""Verdict rules with synthetic per-interval series (no cluster). Run: python3 -m unittest discover -s tools/gauntlet/tests"""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import verdict as vd  # noqa: E402

TL = {"warmup": 60, "baseline": 90, "fault": 90, "recovery": 240, "total": 480}   # fault 150-240, deadline 120 -> 360
MIS = {"warmup": 60, "baseline": 90, "fault": 0, "recovery": 0, "rest": 330, "total": 480}   # tail 120 -> from 360
CLEAN = {"lost_writes": 0, "zombies": 0, "unverified_keys": 0}
UP = {"nodes_up": 3, "nodes_expected": 3, "down": []}


def series(bad, tl=TL, bad_ms=1000.0, errors=False):
    """Probe rows: 20 operations in every 10 s interval from the end of warm-up; the intervals starting at the times in `bad` are slow."""
    rows = []
    t = tl["warmup"]
    while t < tl["total"]:
        for k in range(20):
            if t in bad:
                rows.append((t + k * 0.4, "read", "k", bad_ms if not errors else 5.0, "ok" if not errors else "client_timeout"))
            else:
                rows.append((t + k * 0.4, "read", "k", 5.0, "ok"))
        t += 10
    return rows


def run(bad, tl=TL, misconfig=False, ledger=None, end=None, **kw):
    return vd.evaluate(series(bad, tl), tl, ledger or CLEAN, end or UP, misconfig, 120, 120, **kw)


class VerdictTest(unittest.TestCase):
    def test_no_bad_interval_is_no_harm(self):
        v = run([])
        self.assertEqual(v["verdict"], "no_harm")
        self.assertEqual(v["blips"]["count"], 0)

    def test_single_blip_is_no_harm_and_recorded(self):
        v = run([180])
        self.assertEqual(v["verdict"], "no_harm")
        self.assertEqual(v["blips"]["count"], 1)
        self.assertEqual(v["blips"]["times"], [[180, 190]])
        self.assertEqual(v["seconds_outside"], 0)
        self.assertEqual(v["intervals_outside_raw"], 1)
        self.assertEqual(v["reasons"], [])

    def test_two_separated_single_intervals_are_two_blips(self):
        v = run([180, 200])
        self.assertEqual(v["verdict"], "no_harm")
        self.assertEqual(v["blips"]["count"], 2)

    def test_two_consecutive_back_in_time_is_self_recovered(self):
        v = run([180, 190])
        self.assertEqual(v["verdict"], "self_recovered")
        self.assertEqual(v["seconds_outside"], 20)
        self.assertEqual(v["blips"]["count"], 0)
        self.assertEqual(v["seconds_to_recover_after_fault_end"], 0)

    def test_three_consecutive_counts_all_three(self):
        v = run([180, 190, 200])
        self.assertEqual(v["verdict"], "self_recovered")
        self.assertEqual(v["seconds_outside"], 30)

    def test_two_consecutive_ending_exactly_at_deadline_is_self_recovered(self):
        v = run([340, 350])                       # ends at 360 = fault end 240 + 120
        self.assertEqual(v["verdict"], "self_recovered")

    def test_two_consecutive_straddling_deadline_needs_human(self):
        v = run([350, 360])                       # ends at 370
        self.assertEqual(v["verdict"], "needed_human")
        self.assertTrue(any("still outside" in r for r in v["reasons"]))

    def test_two_consecutive_after_deadline_needs_human(self):
        self.assertEqual(run([380, 390])["verdict"], "needed_human")

    def test_blip_after_deadline_changes_nothing(self):
        self.assertEqual(run([400])["verdict"], "no_harm")
        v = run([180, 190, 400])
        self.assertEqual(v["verdict"], "self_recovered")
        self.assertEqual(v["blips"]["count"], 1)

    def test_blip_at_the_last_interval_is_flagged_as_last(self):
        v = run([470])
        self.assertEqual(v["verdict"], "no_harm")
        self.assertTrue(v["blips"]["detail"][0]["last_interval_of_run"])

    def test_error_intervals_count_like_slow_ones(self):
        rows = series([180, 190], errors=True)
        v = vd.evaluate(rows, TL, CLEAN, UP, False, 120, 120)
        self.assertEqual(v["verdict"], "self_recovered")

    def test_setting_consecutive_one_restores_old_behaviour(self):
        self.assertEqual(run([180], consecutive=1)["verdict"], "self_recovered")

    def test_setting_consecutive_three(self):
        v = run([180, 190], consecutive=3)
        self.assertEqual(v["verdict"], "no_harm")
        self.assertEqual(v["blips"]["count"], 1)
        self.assertEqual(v["blips"]["intervals"], 2)

    def test_consecutive_zero_rejected(self):
        with self.assertRaises(ValueError):
            run([], consecutive=0)

    # data integrity and end state force needed_human whatever the blips

    def test_lost_write_forces_needed_human_even_without_breach(self):
        v = run([180], ledger=dict(CLEAN, lost_writes=2))
        self.assertEqual(v["verdict"], "needed_human")
        self.assertIn("2 lost write(s)", v["reasons"])

    def test_zombie_forces_needed_human(self):
        self.assertEqual(run([], ledger=dict(CLEAN, zombies=1))["verdict"], "needed_human")

    def test_unverified_keys_force_needed_human(self):
        self.assertEqual(run([], ledger=dict(CLEAN, unverified_keys=5))["verdict"], "needed_human")

    def test_node_down_forces_needed_human(self):
        end = {"nodes_up": 2, "nodes_expected": 3, "down": [2]}
        self.assertEqual(run([180], end=end)["verdict"], "needed_human")

    # misconfiguration: judged on the tail

    def test_misconfig_blip_in_tail_is_no_harm(self):
        v = run([470], tl=MIS, misconfig=True)
        self.assertEqual(v["verdict"], "no_harm")
        self.assertEqual(v["blips"]["count"], 1)

    def test_misconfig_two_consecutive_in_tail_needs_human(self):
        self.assertEqual(run([400, 410], tl=MIS, misconfig=True)["verdict"], "needed_human")

    def test_misconfig_two_consecutive_before_tail_is_self_recovered(self):
        self.assertEqual(run([200, 210], tl=MIS, misconfig=True)["verdict"], "self_recovered")

    def test_misconfig_run_reaching_into_tail_needs_human(self):
        self.assertEqual(run([350, 360], tl=MIS, misconfig=True)["verdict"], "needed_human")     # second interval ends at 370 > 360

    def test_misconfig_run_ending_at_tail_start_is_self_recovered(self):
        self.assertEqual(run([340, 350], tl=MIS, misconfig=True)["verdict"], "self_recovered")   # ends at 360

    def test_misconfig_integrity_failure_with_blip_only(self):
        self.assertEqual(run([470], tl=MIS, misconfig=True, ledger=dict(CLEAN, lost_writes=1))["verdict"], "needed_human")


class LabelTest(unittest.TestCase):
    def test_old_names_are_mapped(self):
        self.assertEqual(vd.normalize_verdict("sailed"), "no_harm")
        self.assertEqual(vd.normalize_verdict("recovered"), "self_recovered")
        self.assertEqual(vd.normalize_verdict("needs_operator"), "needed_human")
        self.assertEqual(vd.normalize_verdict("no_harm"), "no_harm")
        self.assertEqual(vd.normalize_verdict("harness_error"), "harness_error")

    def test_text(self):
        self.assertEqual(vd.verdict_text("sailed"), "no harm")
        self.assertEqual(vd.verdict_text("self_recovered"), "self-recovered")
        self.assertEqual(vd.verdict_text("needs_operator"), "needed a human")


if __name__ == "__main__":
    unittest.main()
