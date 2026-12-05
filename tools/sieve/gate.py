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

"""Quality gates of the sieve (docs/plan/quality-gates.md): ratchet comparison, Java CRAP gate, duplicate gate.

  gate.py crap  REPORT.xml [--limit 12] [--baseline baseline/java-crap.txt] [--package ...] [--update]
  gate.py dupes PATH...    [--min-tokens 60] [--baseline baseline/java-dupes-exact.txt] [--update]

Ratchet: the baseline file lists the offenders that existed when the gate was introduced, "key<TAB>value" per line
(value: CRAP score, or token count of a duplicated block). The gate fails (exit 1) on
  NEW       an offender that is not in the baseline;
  WORSE     a listed offender whose value grew;
  RESOLVED  a listed offender that is fixed or gone: remove its line (--update does it).
--update rewrites the baseline but only ever shrinks it (it refuses while NEW or WORSE entries exist);
--init writes a first baseline from the current offenders. Exit codes: 0 pass, 1 gate failed, 2 usage or input error.
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

HERE = os.path.dirname(os.path.abspath(__file__))
EPS = 0.05          # scores are rounded to one decimal; ignore differences below rounding noise


LICENSE = '#\n# Licensed to the Apache Software Foundation (ASF) under one\n# or more contributor license agreements.  See the NOTICE file\n# distributed with this work for additional information\n# regarding copyright ownership.  The ASF licenses this file\n# to you under the Apache License, Version 2.0 (the\n# "License"); you may not use this file except in compliance\n# with the License.  You may obtain a copy of the License at\n#\n#     http://www.apache.org/licenses/LICENSE-2.0\n#\n# Unless required by applicable law or agreed to in writing, software\n# distributed under the License is distributed on an "AS IS" BASIS,\n# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.\n# See the License for the specific language governing permissions and\n# limitations under the License.\n#\n'


def read_baseline(path):
    """{key: float} from a baseline file; '#' lines and blank lines ignored."""
    out = {}
    if not os.path.exists(path):
        return out
    with open(path, encoding="utf-8") as f:
        for n, line in enumerate(f, 1):
            line = line.rstrip("\n")
            if not line.strip() or line.startswith("#"):
                continue
            key, sep, val = line.rpartition("\t")
            if not sep:
                raise ValueError("%s:%d: expected 'key<TAB>value'" % (path, n))
            out[key] = float(val)
    return out


def write_baseline(path, header, entries, fmt):
    with open(path, "w", encoding="utf-8") as f:
        f.write(LICENSE)
        for h in header:
            f.write("# %s\n" % h)
        for key in sorted(entries):
            f.write("%s\t%s\n" % (key, fmt(entries[key])))


def compare(current, baseline):
    """current, baseline: {key: value}. Returns (new, worse, resolved) as lists of (key, value, old)."""
    new, worse, resolved = [], [], []
    for k, v in sorted(current.items()):
        if k not in baseline:
            new.append((k, v, None))
        elif v > baseline[k] + EPS:
            worse.append((k, v, baseline[k]))
    for k, old in sorted(baseline.items()):
        if k not in current:
            resolved.append((k, None, old))
    return new, worse, resolved


def report(kind, unit, new, worse, resolved, where, out=None):
    """Print the verdict; return the exit code."""
    out = out or sys.stdout
    for k, v, _ in new:
        print("NEW      %s %s %s  [%s]" % (kind, fmtv(v), unit, where.get(k, "")) + "  " + k, file=out)
    for k, v, old in worse:
        print("WORSE    %s %s -> %s %s  [%s]  %s" % (kind, fmtv(old), fmtv(v), unit, where.get(k, ""), k), file=out)
    for k, _, old in resolved:
        print("RESOLVED %s was %s %s: fixed or gone, remove its line from the baseline (gate.py --update)  %s"
              % (kind, fmtv(old), unit, k), file=out)
    bad = len(new) + len(worse) + len(resolved)
    print("%s gate: %s (%d new, %d worse, %d to remove from the baseline)"
          % (kind, "FAILED" if bad else "passed", len(new), len(worse), len(resolved)), file=out)
    return 1 if bad else 0


def fmtv(v):
    return "%g" % v


def finish(args, kind, unit, current, where, header, fmt):
    base_path = args.baseline
    if args.init:
        write_baseline(base_path, header, current, fmt)
        print("%s baseline written: %d entries -> %s" % (kind, len(current), base_path))
        return 0
    try:
        baseline = read_baseline(base_path)
    except ValueError as e:
        print("error: %s" % e, file=sys.stderr)
        return 2
    new, worse, resolved = compare(current, baseline)
    if args.update:
        if new or worse:
            report(kind, unit, new, worse, [], where)
            print("%s: --update only shrinks the baseline; fix the NEW/WORSE entries first." % kind)
            return 1
        write_baseline(base_path, header, {k: v for k, v in baseline.items() if k in current}, fmt)
        print("%s baseline updated: %d entries removed, %d remain" % (kind, len(resolved), len(baseline) - len(resolved)))
        return 0
    if not os.path.exists(base_path):
        print("error: no baseline %s (create it with --init)" % base_path, file=sys.stderr)
        return 2
    print("%s: %d offenders now, %d in the baseline" % (kind, len(current), len(baseline)))
    return report(kind, unit, new, worse, resolved, where)


def cmd_crap(a):
    import crap
    if not os.path.exists(a.report):
        print("error: JaCoCo report %s not found; run `ant sieve-coverage` first" % a.report, file=sys.stderr)
        return 2
    ms = [m for m in crap.methods(a.report, a.package) if not m["method"].startswith("lambda$")]
    if not ms:
        print("error: no methods under %s in %s" % (a.package, a.report), file=sys.stderr)
        return 2
    current, where = {}, {}
    for m in ms:
        if m["crap"] > a.limit:
            key = "%s#%s%s" % (m["fqcn"], m["method"], m["desc"])
            current[key] = m["crap"]
            where[key] = "%s:%d, complexity %d, line coverage %s" % (m["file"], m["line"], m["complexity"], m["line_cov"])
    header = ["Java methods in the autonomic layer with CRAP > %g when the gate was introduced (ratchet)." % a.limit,
              "key = class#method+descriptor, value = CRAP. Only ever remove lines; never raise a value.",
              "See docs/plan/quality-gates.md."]
    print("CRAP: %d methods (lambdas excluded) under %s, limit %g" % (len(ms), a.package, a.limit))
    return finish(a, "CRAP", "CRAP", current, where, header, fmtv)


def cmd_dupes(a):
    import dupes
    repo = os.path.dirname(os.path.dirname(HERE))
    toks = {os.path.relpath(os.path.abspath(f), repo): dupes.tokens(f) for f in dupes.java_files(a.paths)}
    if not toks:
        print("error: no Java files under %s" % a.paths, file=sys.stderr)
        return 2
    r = dupes.find(toks, a.min_tokens, "exact")
    current, where = {}, {}
    for b in r["top_blocks"]:
        key = "%s|%s|%s" % (b["fa"], b["fb"], b["fp"]) if b["fa"] <= b["fb"] else "%s|%s|%s" % (b["fb"], b["fa"], b["fp"])
        current[key] = current.get(key, 0) + b["tokens"]       # copies of one block in several places add up
        where[key] = where.get(key, "") + ("; " if key in where else "") + "%s == %s" % (b["a"], b["b"])
    header = ["Exact duplicated blocks (>= %d tokens) when the gate was introduced (ratchet)." % a.min_tokens,
              "key = fileA|fileB|fingerprint of the block's first %d tokens, value = tokens in the block (summed over its copies)." % a.min_tokens,
              "Only ever remove lines; never raise a value. See docs/plan/quality-gates.md."]
    print("dupes: %d files, %d tokens, %.1f%% duplicated, %d distinct blocks of >= %d tokens (exact)"
          % (len(toks), r["total_tokens"], 100 * r["duplicated_share"], len(current), a.min_tokens))
    return finish(a, "dupes", "tokens", current, where, header, fmtv)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("crap", "dupes"):
        p = sub.add_parser(name)
        p.add_argument("--baseline", default=os.path.join(HERE, "baseline", "java-crap.txt" if name == "crap" else "java-dupes-exact.txt"))
        p.add_argument("--update", action="store_true")
        p.add_argument("--init", action="store_true")
        if name == "crap":
            p.add_argument("report")
            p.add_argument("--limit", type=float, default=12)
            p.add_argument("--package", default="org/apache/cassandra/autonomic")
        else:
            p.add_argument("paths", nargs="+")
            p.add_argument("--min-tokens", type=int, default=60)
    a = ap.parse_args(argv)
    return cmd_crap(a) if a.cmd == "crap" else cmd_dupes(a)


if __name__ == "__main__":
    sys.exit(main())
