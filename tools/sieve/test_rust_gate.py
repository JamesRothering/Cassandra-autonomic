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

"""Unit tests of the Rust CRAP gate logic (no cargo needed): python3 -m unittest discover -s tools/sieve -p 'test_*.py'"""

import contextlib
import io
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rust_gate  # noqa: E402

LCOV = """TN:
SF:/w/core/src/a.rs
DA:1,1
DA:2,0
DA:3,5
DA:10,0
DA:11,0
end_of_record
SF:/w/core/src/b.rs
DA:1,2
end_of_record
"""


def fn(name, start, end, comp):
    return {"name": name, "kind": "function", "start_line": start, "end_line": end,
            "metrics": {"cyclomatic": {"sum": comp}}, "spaces": []}


def doc(path, *spaces):
    return {"name": path, "kind": "unit", "start_line": 1, "end_line": 100, "spaces": list(spaces)}


class RustGateTest(unittest.TestCase):
    def test_parse_lcov(self):
        l = rust_gate.parse_lcov(LCOV)
        self.assertEqual(l["/w/core/src/a.rs"], {1: 1, 2: 0, 3: 5, 10: 0, 11: 0})
        self.assertEqual(l["/w/core/src/b.rs"], {1: 2})

    def test_crap_formula(self):
        self.assertEqual(rust_gate.crap(3, 1.0), 3)
        self.assertEqual(rust_gate.crap(10, 0.0), 110)
        self.assertAlmostEqual(rust_gate.crap(6, 0.5), 36 * 0.125 + 6)

    def test_rows_coverage_per_function_lines(self):
        d = doc("/w/core/src/a.rs", fn("covered", 1, 3, 2), fn("untested", 10, 11, 4), fn("nolines", 20, 22, 1))
        rs = {r["name"]: r for r in rust_gate.rows([d], rust_gate.parse_lcov(LCOV), "/w")}
        self.assertEqual(rs["covered"]["cov"], 0.667)          # lines 1,2,3: two of three ran
        self.assertEqual(rs["untested"]["crap"], 20.0)         # 4*4 + 4
        self.assertEqual(rs["nolines"]["cov"], 0.0)            # no executable line recorded: untested, not covered
        self.assertEqual(rs["untested"]["file"], os.path.join("core", "src", "a.rs"))

    def test_file_absent_from_lcov_is_zero_coverage(self):
        rs = rust_gate.rows([doc("/w/core/src/c.rs", fn("f", 1, 5, 3))], rust_gate.parse_lcov(LCOV), "/w")
        self.assertEqual(rs[0]["cov"], 0.0)
        self.assertEqual(rs[0]["crap"], 12.0)

    def test_test_modules_attributes_and_dirs_are_skipped(self):
        with tempfile.TemporaryDirectory() as d:
            src = os.path.join(d, "core", "src")
            os.makedirs(src)
            os.makedirs(os.path.join(d, "core", "tests"))
            a = os.path.join(src, "a.rs")
            with open(a, "w") as f:
                f.write("fn m() {\n    let s = \"}\"; // }\n}\n"                      # 1-3: braces in a string and a comment
                        "#[cfg(test)]\nmod tests {\n    fn t() {\n        if x { y }\n    }\n}\n"   # 4-9
                        "#[test]\nfn lone_test() {}\n"                                 # 10-11
                        "fn after() {}\n")                                             # 12
            rs = rust_gate.rows([doc(a, fn("m", 1, 3, 1), fn("t", 6, 8, 9), fn("lone_test", 11, 11, 9), fn("after", 12, 12, 1)),
                                 doc(os.path.join(d, "core", "tests", "props.rs"), fn("p", 1, 5, 9))], {}, d)
            self.assertEqual([r["name"] for r in rs], ["m", "after"])

    def test_covered_file_later_function_keeps_source_lines(self):
        # regression: `lines` was overwritten by the coverage list of the first function
        with tempfile.TemporaryDirectory() as d:
            src = os.path.join(d, "core", "src")
            os.makedirs(src)
            a = os.path.join(src, "a.rs")
            with open(a, "w") as f:
                f.write("fn one() {\n    x();\n}\n\n#[test]\nfn lone_test() {\n    y();\n}\n\nfn three() {\n    z();\n}\n")
            lcov = {a: {2: 1, 7: 1, 11: 0}}
            rs = rust_gate.rows([doc(a, fn("one", 1, 3, 1), fn("lone_test", 6, 8, 9), fn("three", 10, 12, 1))], lcov, d)
            self.assertEqual([r["name"] for r in rs], ["one", "three"])
            self.assertEqual(rs[1]["cov"], 0.0)

    def test_module_forms_and_literals(self):
        with tempfile.TemporaryDirectory() as d:
            src = os.path.join(d, "core", "src")
            os.makedirs(src)
            a = os.path.join(src, "lib.rs")
            with open(a, "w") as f:
                f.write("fn m() {\n    let c = '\"'; let b = '}'; let r = r#\"} \"# ;\n}\n"          # 1-3
                        "#[cfg(test)]\n#[allow(dead_code)]\nmod tests {\n    fn t() {\n        if x { y }\n    }\n}\n"  # 4-10
                        "fn after() {}\n"                                                       # 11
                        "#[cfg(test)]\nmod more;\n"
                        "fn lt<'a>(x: &'a str) {}\n")
            with open(os.path.join(src, "more.rs"), "w") as f:
                f.write("fn in_file_module() {}\n")
            rs = rust_gate.rows([doc(a, fn("m", 1, 3, 1), fn("t", 7, 9, 9), fn("after", 11, 11, 1), fn("lt", 14, 14, 1)),
                                 doc(os.path.join(src, "more.rs"), fn("in_file_module", 1, 1, 9))], {}, d)
            self.assertEqual([r["name"] for r in rs], ["m", "after", "lt"])

    def test_nested_function_counted_once(self):
        outer = fn("outer", 1, 30, 5)
        outer["spaces"] = [fn("inner", 5, 9, 2)]
        rs = rust_gate.rows([doc("/w/core/src/a.rs", outer)], {}, "/w")
        self.assertEqual([r["name"] for r in rs], ["outer"])

    def test_find_workspaces_top_level_only(self):
        with tempfile.TemporaryDirectory() as d:
            for p in ("memtable/Cargo.toml", "memtable/core/Cargo.toml", "other/Cargo.toml", "memtable/target/x/Cargo.toml"):
                os.makedirs(os.path.dirname(os.path.join(d, p)), exist_ok=True)
                with open(os.path.join(d, p), "w") as f:
                    f.write("[package]\n")
            found = [os.path.relpath(w, d) for w in rust_gate.find_workspaces(d)]
            self.assertEqual(found, ["memtable", "other"])

    def run_main(self, argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = rust_gate.main(argv)
        return rc, out.getvalue() + err.getvalue()

    def test_main_pass_fail_and_no_rust(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(self.run_main([d])[0], 0)                       # no Cargo.toml: nothing to gate
            ws = os.path.join(d, "w")
            os.makedirs(ws)
            with open(os.path.join(ws, "Cargo.toml"), "w") as f:
                f.write("[workspace]\n")
            lcov, rca = os.path.join(d, "l"), os.path.join(d, "r")
            with open(lcov, "w") as f:
                f.write("SF:%s\nDA:1,1\nDA:2,0\nend_of_record\n" % os.path.join(ws, "src", "a.rs"))
            with open(rca, "w") as f:
                f.write(json.dumps(doc(os.path.join(ws, "src", "a.rs"), fn("ok", 1, 1, 2))) + "\n")
            rc, out = self.run_main([d, "--lcov", lcov, "--rca", rca])
            self.assertEqual(rc, 0, out)
            with open(rca, "w") as f:
                f.write(json.dumps(doc(os.path.join(ws, "src", "a.rs"), fn("bad", 1, 2, 8))) + "\n")
            rc, out = self.run_main([d, "--lcov", lcov, "--rca", rca])
            self.assertEqual(rc, 1)
            self.assertIn("src/a.rs:1", out)
            self.assertIn("bad", out)

    def test_missing_tools_exit_2(self):
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "Cargo.toml"), "w") as f:
                f.write("[package]\n")
            old = os.environ["PATH"]
            os.environ["PATH"] = d
            try:
                rc, out = self.run_main([d])
            finally:
                os.environ["PATH"] = old
            self.assertEqual(rc, 2)
            self.assertIn("not installed", out)


if __name__ == "__main__":
    unittest.main()
