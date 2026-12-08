#!/usr/bin/env python3
"""Find Decimal-vs-float defects the float-built test fakes cannot see.

ib_async 3 delivers quantities, prices and money values on order statuses,
executions, positions, portfolio items and bars as ``Decimal``. The suite's
fakes mostly build those records from floats, so ``float + Decimal`` in a
production path passes the suite and raises against the broker.

This runs the suite with ``MMR_TEST_IB_DECIMALS=1`` (tests/conftest.py coerces
those records to Decimal as the wire decoder does) and reports ONLY failures
whose traceback ends in a file under ``trader/`` or ``web/`` with a TypeError
or a JSON / msgpack encoding error. A test's own assertion comparing a field
with a float literal fails in this mode too; that is noise and is not reported.

    uv run python scripts/ib_decimal_sweep.py                 # whole suite
    uv run python scripts/ib_decimal_sweep.py tests/test_sdk.py

Exit status 1 when a production defect is found.
"""
from __future__ import annotations

import os
import pathlib
import re
import subprocess
import sys
import tempfile

REPO = pathlib.Path(__file__).resolve().parent.parent
PRODUCTION = re.compile(r'^(trader|web|pycron)/[\w/]+\.py:\d+: ')
DEFECT = re.compile(r"^E\s+(TypeError: .*(decimal|Decimal).*|TypeError: Object of type Decimal.*|"
                    r".*can ?not serialize.*Decimal.*)", re.IGNORECASE)


def main(argv: list[str]) -> int:
    targets = argv or ['tests/']
    with tempfile.NamedTemporaryFile('w+', suffix='.log', delete=False) as log:
        env = dict(os.environ, MMR_TEST_IB_DECIMALS='1')
        subprocess.run(
            [sys.executable, '-m', 'pytest', *targets, '--timeout=60', '-q', '-p', 'no:cacheprovider',
             '--ignore=tests/test_ibrx_async.py', '--tb=short'],
            cwd=REPO, env=env, stdout=log, stderr=subprocess.STDOUT)
        log.seek(0)
        lines = log.read().splitlines()

    findings, test, frames = [], None, []
    for line in lines:
        if re.match(r'^_{3,} .* _{3,}$', line):
            test, frames = line.strip('_ ').strip(), []
        elif PRODUCTION.match(line):
            frames.append(line.split(': ', 1)[0])
        elif DEFECT.match(line) and frames:
            findings.append((frames[-1], line[1:].strip(), test))
    summary = next((line for line in reversed(lines) if ' passed' in line or ' failed' in line), '')
    if not summary:
        # No summary line means pytest did not finish a run: a collection
        # error, a crash, a typo in the target. "Nothing found" would be a lie.
        print('sweep did NOT complete: pytest printed no result line. Last output:')
        print('\n'.join(lines[-15:]))
        return 2
    print(f'sweep run: {summary.strip()}')
    noise = sum(1 for line in lines if line.startswith('FAILED '))
    if not findings:
        print(f'no Decimal defect raised from production code '
              f'({noise} test(s) failed on their own float arithmetic or float literals: expected in this mode)')
        return 0
    seen = {}
    for where, error, test in findings:
        seen.setdefault((where, error), []).append(test)
    print(f'{len(seen)} production site(s) fail on ib_async 3 Decimal values:')
    for (where, error), tests in sorted(seen.items()):
        print(f'  {where}  {error[:150]}')
        print(f'      e.g. {tests[0]}  ({len(tests)} test(s))')
    return 1


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
