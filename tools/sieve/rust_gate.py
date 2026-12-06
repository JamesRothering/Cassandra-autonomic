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

"""CRAP gate for Rust: every function of every Cargo workspace under ROOT must have CRAP <= 6 (owner decision Q-1).

  rust_gate.py ROOT [--limit 6] [--workspace DIR ...] [--lcov FILE --rca FILE (offline: skip the tools)] [--top 20]

  CRAP(f) = comp(f)^2 * (1 - cov(f))^3 + comp(f)
  comp  cyclomatic complexity of the function, closures inside it included (rust-code-analysis-cli, "cyclomatic.sum")
  cov   share of the function's executable lines that ran (cargo llvm-cov --lcov: DA records)

No baseline: Rust code is held to the limit from the start. Test code (tests/, benches/, examples/ directories,
#[cfg(test)] modules, #[test] functions, build.rs) is not gated. Exit codes: 0 pass (also when ROOT has no Cargo workspace),
1 a function is over the limit, 2 a tool is missing or failed (never a silent pass).

Tools: rustup component add llvm-tools-preview; cargo install cargo-llvm-cov rust-code-analysis-cli
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys

SKIP_DIRS = {"target", "build", ".git", "node_modules"}
TEST_DIRS = {"tests", "benches", "examples"}
INSTALL_HINT = ("rustup component add llvm-tools-preview && cargo install cargo-llvm-cov rust-code-analysis-cli "
                "(user-local, installs to ~/.cargo/bin)")


class ToolError(Exception):
    pass


def find_workspaces(root):
    """Directories with a Cargo.toml that is a workspace root or not inside another workspace/package of ROOT."""
    manifests = []
    for d, dirs, files in os.walk(root):
        dirs[:] = [x for x in dirs if x not in SKIP_DIRS]
        if "Cargo.toml" in files:
            manifests.append(os.path.abspath(d))
    top = []
    for d in sorted(manifests):
        if not any(d.startswith(t + os.sep) for t in top):
            top.append(d)
    return top


def parse_lcov(text):
    """{source file: {line: hits}} from an lcov tracefile."""
    out, cur = {}, None
    for line in text.splitlines():
        if line.startswith("SF:"):
            cur = out.setdefault(os.path.normpath(line[3:]), {})
        elif line.startswith("DA:") and cur is not None:
            n, _, hits = line[3:].partition(",")
            cur[int(n)] = cur.get(int(n), 0) + int(hits.split(",")[0])
        elif line == "end_of_record":
            cur = None
    return out


def functions(space, path, inside_tests=False, prefix=""):
    """Yield (name, start, end, cyclomatic) for the function spaces of one rust-code-analysis space tree.
    A function's value is its cyclomatic sum (closures and nested items included); nested functions are not
    reported twice: the walk stops at a function."""
    kind = space.get("kind")
    name = space.get("name") or "?"
    if kind in ("namespace", "trait", "impl", "unit") or kind is None:
        skip = inside_tests
        qual = prefix if kind == "unit" or name == "<anonymous>" else "%s%s::" % (prefix, name)
        for sub in space.get("spaces", []):
            for f in functions(sub, path, skip, qual):
                yield f
    elif kind == "function" and not inside_tests:
        comp = (space.get("metrics") or {}).get("cyclomatic", {}).get("sum")
        if comp is not None:
            yield (prefix + name, space["start_line"], space["end_line"], float(comp))


CFG_TEST = re.compile(r"#\[cfg\(test\)\]")
ATTR = re.compile(r"\s*#!?\[[^\]]*\]")
MOD = re.compile(r"\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*([{;])")
TEST_ATTR = re.compile(r"#\[(?:\w+::)*test(?:\(.*\))?\]|#\[cfg\(test\)\]")


def skip_token(src, i):
    """If a comment, string, raw string or char literal starts at i, the index after it; else i."""
    n = len(src)
    if src.startswith("//", i):
        j = src.find("\n", i)
        return n if j < 0 else j
    if src.startswith("/*", i):
        depth, j = 1, i + 2
        while j < n and depth:
            if src.startswith("/*", j):
                depth, j = depth + 1, j + 2
            elif src.startswith("*/", j):
                depth, j = depth - 1, j + 2
            else:
                j += 1
        return j
    m = re.compile(r'b?r(#*)"').match(src, i)
    if m:
        end = src.find('"' + m.group(1), m.end())
        return n if end < 0 else end + 1 + len(m.group(1))
    if src[i] == '"':
        j = i + 1
        while j < n and src[j] != '"':
            j += 2 if src[j] == "\\" else 1
        return j + 1
    m = re.compile(r"b?'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|.)|[^\\'])'").match(src, i)
    if m:                                            # a char literal; a lifetime ('a) does not match
        return m.end()
    return i


def test_code(path):
    """(line ranges of #[cfg(test)] modules, source lines, files of `#[cfg(test)] mod x;` modules) of a source file;
    ([], [], set()) if unreadable. rust-code-analysis reports no space for a module, so test modules are found here:
    braces counted, comments, strings, raw strings and char literals skipped, other attributes between
    #[cfg(test)] and `mod` allowed."""
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            src = f.read()
    except OSError:
        return [], [], set()
    ranges, files = [], set()
    d = os.path.dirname(path)
    stem = os.path.splitext(os.path.basename(path))[0]
    base = d if stem in ("lib", "main", "mod") else os.path.join(d, stem)
    for m in CFG_TEST.finditer(src):
        j = m.end()
        while True:
            a = ATTR.match(src, j)
            if not a:
                break
            j = a.end()
        mm = MOD.match(src, j)
        if not mm:
            continue
        if mm.group(2) == ";":
            files.add(os.path.join(base, mm.group(1) + ".rs"))
            files.add(os.path.join(base, mm.group(1), "mod.rs"))
            continue
        depth, i, n = 1, mm.end(), len(src)
        while i < n and depth:
            k = skip_token(src, i)
            if k != i:
                i = k
                continue
            if src[i] == "{":
                depth += 1
            elif src[i] == "}":
                depth -= 1
            i += 1
        ranges.append((src.count("\n", 0, m.start()) + 1, src.count("\n", 0, i) + 1))
    return ranges, src.splitlines(), files


def is_test_function(start, ranges, lines):
    """Inside a #[cfg(test)] module, or carrying a #[test]-style attribute (the attributes just above its line)."""
    if any(a <= start <= b for a, b in ranges):
        return True
    i = start - 2                                    # index of the line above `start` (1-based lines)
    while 0 <= i < len(lines) and (lines[i].strip().startswith(("#[", "///")) or not lines[i].strip()):
        if TEST_ATTR.search(lines[i]):
            return True
        i -= 1
    return False


def crap(comp, cov):
    return comp * comp * (1.0 - cov) ** 3 + comp


def rows(rca_docs, lcov, root):
    """One row per function: dict(file, line, name, comp, cov, crap). rca_docs: list of rust-code-analysis file objects."""
    out = []
    parsed = {}
    test_files = set()
    for doc in rca_docs:
        path = os.path.normpath(doc["name"])
        parsed[path] = test_code(path)
        test_files |= {os.path.normpath(f) for f in parsed[path][2]}
    for doc in rca_docs:
        path = os.path.normpath(doc["name"])
        if not path.endswith(".rs") or os.path.basename(path) == "build.rs" or path in test_files:
            continue
        rel = os.path.relpath(path, root).split(os.sep)[:-1]
        if TEST_DIRS & set(rel) and "src" not in rel:
            continue
        hits = lcov.get(path) or {}
        ranges, src_lines, _ = parsed[path]
        for name, start, end, comp in functions(doc, path):
            if is_test_function(start, ranges, src_lines):
                continue
            ran = [h for n, h in hits.items() if start <= n <= end]
            # no executable line recorded in the range (no coverage data for it): counted as untested, never as covered
            cov = (sum(1 for h in ran if h > 0) / float(len(ran))) if ran else 0.0
            out.append({"file": os.path.relpath(path, root), "line": start, "name": name, "comp": comp,
                        "cov": round(cov, 3), "crap": round(crap(comp, cov), 1)})
    return out


def run(cmd, cwd, what):
    try:
        p = subprocess.run(cmd, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
    except OSError as e:
        raise ToolError("%s: cannot run %s: %s" % (what, cmd[0], e))
    if p.returncode != 0:
        raise ToolError("%s failed (exit %d): %s\n%s" % (what, p.returncode, " ".join(cmd), p.stderr[-2000:]))
    return p.stdout


def have(cmd):
    return shutil.which(cmd[0]) is not None and subprocess.run(
        cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0


def measure(ws):
    """Run coverage and complexity tools on one workspace; return (rca_docs, lcov)."""
    if not have(["cargo", "llvm-cov", "--version"]):
        raise ToolError("cargo-llvm-cov is not installed; " + INSTALL_HINT)
    if not have(["rust-code-analysis-cli", "--version"]):
        raise ToolError("rust-code-analysis-cli is not installed; " + INSTALL_HINT)
    out = os.path.join(ws, "target", "sieve")
    os.makedirs(out, exist_ok=True)
    lcov_path = os.path.join(out, "lcov.info")
    run(["cargo", "llvm-cov", "--workspace", "--lcov", "--output-path", lcov_path], ws, "coverage of " + ws)
    raw = run(["rust-code-analysis-cli", "-m", "-O", "json", "-p", ws, "-I", "*.rs", "-X", "**/target/**"], ws,
              "complexity of " + ws)
    docs = []
    for line in raw.splitlines():
        line = line.strip()
        if line.startswith("{"):
            docs.append(json.loads(line))
    if not docs:
        raise ToolError("rust-code-analysis-cli printed no functions for " + ws)
    with open(lcov_path, encoding="utf-8") as f:
        return docs, parse_lcov(f.read())


def judge(rs, limit):
    return [r for r in rs if r["crap"] > limit]


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("root")
    ap.add_argument("--limit", type=float, default=6)
    ap.add_argument("--workspace", action="append", help="gate this workspace directory instead of searching ROOT")
    ap.add_argument("--lcov", help="precomputed lcov file (with --rca)")
    ap.add_argument("--rca", help="precomputed rust-code-analysis JSON, one object per line (with --lcov)")
    ap.add_argument("--top", type=int, default=20)
    a = ap.parse_args(argv)
    root = os.path.abspath(a.root)
    wss = [os.path.abspath(w) for w in a.workspace] if a.workspace else find_workspaces(root)
    if not wss:
        print("Rust gate: no Cargo workspace under %s, nothing to gate" % root)
        return 0
    bad_total = 0
    try:
        for ws in wss:
            if a.lcov and a.rca:
                with open(a.rca, encoding="utf-8") as f:
                    docs = [json.loads(x) for x in f if x.strip().startswith("{")]
                with open(a.lcov, encoding="utf-8") as f:
                    lcov = parse_lcov(f.read())
            else:
                docs, lcov = measure(ws)
            rs = rows(docs, lcov, ws)
            over = sorted(judge(rs, a.limit), key=lambda r: (-r["crap"], r["file"], r["line"]))
            print("Rust gate: %s: %d functions, %d over CRAP %g" % (ws, len(rs), len(over), a.limit))
            for r in over[:a.top] if a.top else over:
                print("OVER     CRAP %6.1f  comp %3g  line cov %-5s  %s:%d  %s"
                      % (r["crap"], r["comp"], r["cov"], r["file"], r["line"], r["name"]))
            if len(over) > a.top > 0:
                print("... and %d more" % (len(over) - a.top))
            bad_total += len(over)
    except ToolError as e:
        print("Rust gate: ERROR: %s" % e, file=sys.stderr)
        return 2
    print("Rust gate: %s" % ("FAILED (%d functions over CRAP %g)" % (bad_total, a.limit) if bad_total else "passed"))
    return 1 if bad_total else 0


if __name__ == "__main__":
    sys.exit(main())
