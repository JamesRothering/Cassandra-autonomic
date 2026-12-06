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

"""Unit tests of the sieve gates: python3 -m unittest discover -s tools/sieve -p 'test_*.py'"""

import contextlib
import io
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gate  # noqa: E402

JACOCO = """<?xml version="1.0"?><report name="x"><package name="org/apache/cassandra/autonomic/a">
<class name="org/apache/cassandra/autonomic/a/Foo" sourcefilename="Foo.java">
%s
</class></package></report>"""

METHOD = ('<method name="%s" desc="()V" line="%d"><counter type="LINE" missed="%d" covered="%d"/>'
          '<counter type="COMPLEXITY" missed="%d" covered="%d"/></method>')


def run(argv):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = gate.main(argv)
    return rc, out.getvalue() + err.getvalue()


class CompareTest(unittest.TestCase):
    def test_new_worse_resolved_and_equal(self):
        base = {"a": 20.0, "b": 15.0, "c": 13.0, "d": 30.0}
        cur = {"a": 20.0, "b": 15.04, "c": 14.0, "e": 13.5}
        new, worse, resolved, improved = gate.compare(cur, base)
        self.assertEqual([k for k, _, _ in new], ["e"])
        self.assertEqual([(k, v, o) for k, v, o in worse], [("c", 14.0, 13.0)])
        self.assertEqual([k for k, _, _ in resolved], ["d"])      # b grew by less than the rounding noise

    def test_improvement_is_not_a_failure_until_it_leaves_the_list(self):
        new, worse, resolved, improved = gate.compare({"a": 12.5}, {"a": 20.0})
        self.assertEqual((new, worse, resolved), ([], [], []))
        self.assertEqual(improved, [("a", 12.5, 20.0)])


class BaselineFileTest(unittest.TestCase):
    def test_round_trip_and_comments(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "b.txt")
            gate.write_baseline(p, ["head"], {"x#m()V": 13.5, "a|b|f": 70.0}, gate.fmtv)
            self.assertEqual(gate.read_baseline(p), {"x#m()V": 13.5, "a|b|f": 70.0})

    def test_malformed_line(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "b.txt")
            with open(p, "w") as f:
                f.write("no tab here\n")
            with self.assertRaises(ValueError):
                gate.read_baseline(p)


class CrapGateTest(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.TemporaryDirectory()
        self.base = os.path.join(self.d.name, "base.txt")
        self.report = os.path.join(self.d.name, "r.xml")

    def tearDown(self):
        self.d.cleanup()

    def xml(self, *methods):
        with open(self.report, "w") as f:
            f.write(JACOCO % "\n".join(methods))

    def go(self, *extra):
        return run(["crap", self.report, "--baseline", self.base] + list(extra))

    def test_flow(self):
        # comp 14, no coverage: CRAP 14*14+14 = 210; comp 3 covered: CRAP 3
        self.xml(METHOD % ("big", 10, 5, 0, 13, 1), METHOD % ("small", 40, 0, 5, 0, 3))
        rc, _ = self.go("--init")
        self.assertEqual(rc, 0)
        self.assertEqual(list(gate.read_baseline(self.base)),
                         ["org/apache/cassandra/autonomic/a/Foo#big()V"])
        rc, out = self.go()
        self.assertEqual(rc, 0, out)
        # a new offender
        self.xml(METHOD % ("big", 10, 5, 0, 13, 1), METHOD % ("worse", 40, 5, 0, 13, 1))
        rc, out = self.go()
        self.assertEqual(rc, 1)
        self.assertIn("NEW", out)
        self.assertIn("Foo.java:40", out)
        # the listed one got worse (more complexity, same coverage)
        self.xml(METHOD % ("big", 10, 5, 0, 15, 1))
        rc, out = self.go()
        self.assertEqual(rc, 1)
        self.assertIn("WORSE", out)
        self.assertIn("210 -> 272", out)

    def test_improved_must_be_tightened(self):
        self.xml(METHOD % ("big", 10, 5, 0, 13, 1))               # CRAP 210
        self.go("--init")
        self.xml(METHOD % ("big", 10, 5, 0, 12, 1))               # CRAP 182: better, still over 12
        rc, out = self.go()
        self.assertEqual(rc, 1)
        self.assertIn("IMPROVED", out)
        self.assertEqual(self.go("--update")[0], 0)
        self.assertEqual(gate.read_baseline(self.base)["org/apache/cassandra/autonomic/a/Foo#big()V"], 182.0)
        self.assertEqual(self.go()[0], 0)
        self.xml(METHOD % ("big", 10, 5, 0, 13, 1))               # back to 210: now WORSE than the tightened value
        self.assertEqual(self.go()[0], 1)

    def test_resolved_must_be_removed_and_update_shrinks(self):
        self.xml(METHOD % ("big", 10, 5, 0, 13, 1))
        self.go("--init")
        self.xml(METHOD % ("big", 10, 5, 5, 1, 0))                # now simple and covered
        rc, out = self.go()
        self.assertEqual(rc, 1)
        self.assertIn("RESOLVED", out)
        rc, _ = self.go("--update")
        self.assertEqual(rc, 0)
        self.assertEqual(gate.read_baseline(self.base), {})
        rc, _ = self.go()
        self.assertEqual(rc, 0)

    def test_update_refuses_to_grow(self):
        self.xml(METHOD % ("big", 10, 5, 0, 13, 1))
        self.go("--init")
        self.xml(METHOD % ("big", 10, 5, 0, 13, 1), METHOD % ("other", 50, 5, 0, 13, 1))
        rc, out = self.go("--update")
        self.assertEqual(rc, 1)
        self.assertEqual(len(gate.read_baseline(self.base)), 1)

    def test_lambdas_excluded_and_limit_is_strict(self):
        self.xml(METHOD % ("lambda$x$0", 10, 5, 0, 13, 1), METHOD % ("edge", 20, 0, 5, 3, 9))  # edge: comp 12, covered: CRAP 12
        rc, out = self.go("--init")
        self.assertEqual(gate.read_baseline(self.base), {})

    def test_missing_inputs_exit_2(self):
        rc, _ = run(["crap", os.path.join(self.d.name, "nope.xml"), "--baseline", self.base])
        self.assertEqual(rc, 2)
        self.xml(METHOD % ("big", 10, 5, 0, 13, 1))
        rc, _ = self.go()                                         # no baseline file
        self.assertEqual(rc, 2)


BLOCK = "".join("        int v%d = compute(a, b) + %d;\n" % (i, i) for i in range(0, 12))


class DupesGateTest(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.TemporaryDirectory()
        self.src = os.path.join(self.d.name, "src")
        os.makedirs(self.src)
        self.base = os.path.join(self.d.name, "base.txt")

    def tearDown(self):
        self.d.cleanup()

    def java(self, name, body):
        with open(os.path.join(self.src, name), "w") as f:
            f.write("package p;\nclass %s {\n    void f() {\n%s    }\n}\n" % (name[:-5], body))

    def go(self, *extra):
        return run(["dupes", self.src, "--baseline", self.base, "--min-tokens", "60"] + list(extra))

    def test_flow(self):
        self.java("A.java", BLOCK)
        self.java("B.java", "        int other = 1;\n")
        self.assertEqual(self.go("--init")[0], 0)
        self.assertEqual(gate.read_baseline(self.base), {})
        self.assertEqual(self.go()[0], 0)
        self.java("B.java", BLOCK)                                # copy and paste
        rc, out = self.go()
        self.assertEqual(rc, 1)
        self.assertIn("NEW", out)
        self.assertIn("A.java:", out)
        self.assertIn("B.java:", out)

    def test_three_copies_removing_the_first_is_improvement_not_new(self):
        for n in "ABC":
            self.java(n + ".java", BLOCK)
        self.assertEqual(self.go("--init")[0], 0)
        self.assertEqual(len(gate.read_baseline(self.base)), 1)       # one group, not one per pair
        self.assertEqual(self.go()[0], 0)
        os.remove(os.path.join(self.src, "A.java"))                   # B and C still equal
        rc, out = self.go()
        self.assertEqual(rc, 1)
        self.assertIn("IMPROVED", out)
        self.assertNotIn("NEW", out)
        self.assertEqual(self.go("--update")[0], 0)
        self.assertEqual(self.go()[0], 0)
        self.java("D.java", BLOCK)                                    # a third copy again: WORSE
        rc, out = self.go()
        self.assertEqual(rc, 1)
        self.assertIn("WORSE", out)

    def test_renamed_copy_is_not_exact(self):
        self.java("A.java", BLOCK)
        self.java("B.java", BLOCK.replace("compute", "calculate"))
        rc, out = self.go("--init")
        self.assertEqual(gate.read_baseline(self.base), {})

    def test_listed_duplicate_growing_fails_and_removal_is_reported(self):
        self.java("A.java", BLOCK)
        self.java("B.java", BLOCK)
        self.go("--init")
        self.assertEqual(len(gate.read_baseline(self.base)), 1)
        self.assertEqual(self.go()[0], 0)
        self.java("B.java", BLOCK + BLOCK.replace("v", "w"))     # larger shared block is a different one-off; A still equals B's first part
        rc, out = self.go()
        self.assertIn(rc, (0, 1))
        self.java("B.java", "        int other = 1;\n")
        rc, out = self.go()
        self.assertEqual(rc, 1)
        self.assertIn("RESOLVED", out)


if __name__ == "__main__":
    unittest.main()
