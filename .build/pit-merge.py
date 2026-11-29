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

"""Merge the per-test-class PIT runs of `ant mutation-test-isolated`.

usage: pit-merge.py <runs-dir> <out-dir>

Every run mutates the same classes with the same mutators, so a mutant has the same identity in every run. The
merged status of a mutant is its best status over all runs: a kill by any run is a kill. Writes
<out-dir>/mutants.csv and <out-dir>/summary.txt, and prints the summary.
"""
import collections
import csv
import os
import sys
import xml.etree.ElementTree as ET

# higher wins
RANK = {'KILLED': 6, 'TIMED_OUT': 5, 'SURVIVED': 4, 'MEMORY_ERROR': 3, 'RUN_ERROR': 3, 'NO_COVERAGE': 2,
        'NON_VIABLE': 1, 'NOT_STARTED': 0, 'STARTED': 0}


def key(m):
    return (m.findtext('mutatedClass'), m.findtext('mutatedMethod'), m.findtext('methodDescription'),
            m.findtext('mutator'), m.findtext('indexes'), m.findtext('blocks'), m.findtext('lineNumber'))


def main():
    runs_dir, out_dir = sys.argv[1], sys.argv[2]
    os.makedirs(out_dir, exist_ok=True)
    best = {}
    runs_ok, runs_missing = [], []
    for root, _, files in sorted(os.walk(runs_dir)):
        name = os.path.relpath(root, runs_dir)
        if 'mutations.xml' not in files:
            if os.path.basename(root).endswith('Test'):
                runs_missing.append((name, 'no mutations.xml (baseline red or crash)'))
            continue
        try:
            tree = ET.parse(os.path.join(root, 'mutations.xml')).getroot()
        except ET.ParseError as e:
            runs_missing.append((name, 'unreadable: %s' % e))
            continue
        runs_ok.append(name)
        for m in tree:
            k = key(m)
            status = m.get('status')
            cur = best.get(k)
            if cur is None or RANK.get(status, 0) > RANK.get(cur['status'], 0):
                best[k] = {'status': status, 'class': k[0], 'method': k[1], 'line': k[6],
                           'mutator': k[3].split('.')[-1], 'file': m.findtext('sourceFile'),
                           'description': m.findtext('description') or '',
                           'killer': m.findtext('killingTest') or '', 'run': name}
    with open(os.path.join(out_dir, 'mutants.csv'), 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['status', 'class', 'method', 'line', 'mutator', 'file', 'description', 'killing_test', 'run'])
        for k in sorted(best, key=lambda k: (k[0], int(k[6] or 0), k[3])):
            v = best[k]
            w.writerow([v['status'], v['class'], v['method'], v['line'], v['mutator'], v['file'],
                        v['description'], v['killer'], v['run']])
    counts = collections.Counter(v['status'] for v in best.values())
    lines = ['runs merged: %d, runs failed: %d' % (len(runs_ok), len(runs_missing)),
             'mutants: %d  %s' % (len(best), dict(sorted(counts.items())))]
    for n, why in runs_missing:
        lines.append('  failed run %s: %s' % (n, why))
    with open(os.path.join(out_dir, 'summary.txt'), 'w') as f:
        f.write('\n'.join(lines) + '\n')
    print('\n'.join(lines))


if __name__ == '__main__':
    main()
