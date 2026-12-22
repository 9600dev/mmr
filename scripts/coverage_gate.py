#!/usr/bin/env python3
"""Coverage of the order path as a gate: measured per file, allowed only to improve.

The suite's coverage was first measured on 2026-12-10 (9,740 tests, line and
branch): 74% of the lines and 67% of the branches of ``trader/``. The total
hid the thing worth knowing. The contracted kernel was at 98-100%; the code
that turns a kernel answer into a broker order was not (``trading_runtime.py``
76%, ``sdk.py`` 68%, ``ibreactive.py`` 63%, ``mmr_cli.py`` 44%), and inside it
whole decisions ran under no test at all - 28 of the 198 statements of
``_place_expressive_order``, 21 of ``reserve_broker_order``'s 55, 7 of
``split_for_order``'s 18.

A covered line proves little: a test EXECUTED it, not that an assertion would
notice it being wrong - that is what the mutation gate measures. This gate is
for the other direction, which is exact: **a statement no test executes is
verified by no test.** So what is recorded per file is the number of
statements and of branches that are NOT executed, and the rule is that the
number may only go down. Counts, not percentages: deleting covered code
lowers a percentage without anything getting worse, and adding untested code
to a large file barely moves one.

    uv run python scripts/coverage_gate.py run         # the whole suite under coverage (line + branch), [--shards N]
    uv run python scripts/coverage_gate.py report      # by package, the order path file by file, the least covered
    uv run python scripts/coverage_gate.py functions   # order-path functions with statements no test executes
    uv run python scripts/coverage_gate.py check       # against scripts/coverage_baseline.json; non-zero on a regression
    uv run python scripts/coverage_gate.py baseline    # re-record the floors (a human-reviewed act)

FAILS CLOSED, like the ty and the mutation gates. No measurement, a
measurement of another tree (the sources are fingerprinted when it is taken),
a measurement of a suite that did not pass, a partial run, an order-path file
with no recorded floor and a recorded file that was not measured are all
FAILURES, never a pass - and ``baseline`` refuses to record from any of them.

Not measured: code that runs in a spawned child process (the strategy callback
worker, the CLI subprocess tests). ``callback_worker.py`` reads lower than it is.

``coverage`` is a dev-only tool (it comes with the test extras); never in the
container.
"""
from __future__ import annotations

import argparse
import ast
import collections
import hashlib
import importlib.util
import json
import os
import pathlib
import subprocess
import sys
from typing import Any, Dict, Iterable, List, Optional, Tuple

REPO = pathlib.Path(__file__).resolve().parent.parent
BASELINE = REPO / 'scripts' / 'coverage_baseline.json'

# Where a measurement lives. Git-ignored; MMR_COVERAGE_DIR moves it.
DEFAULT_DIR = REPO / '.coverage_gate'

# The order path, by RULE rather than by list, so that a new module under one
# of these directories is in scope the day it is written (and fails the gate
# until it has a floor). The named files are the parts of the path that live
# beside unrelated code.
ORDER_PATH_DIRS: Tuple[str, ...] = (
    'trader/trading/',
    'trader/strategy/',
    'trader/messaging/',
    'trader/rebalance/',
)
ORDER_PATH_FILES: Tuple[str, ...] = (
    'trader/sdk.py',
    'trader/mmr_cli.py',
    'trader/trader_service.py',
    'trader/strategy_service.py',
    'trader/container.py',
    'trader/config.py',
    'trader/common/ib_compat.py',
    'trader/listeners/ibreactive.py',
    'trader/listeners/ib_informational.py',
    'trader/data/proposal_store.py',
    'trader/data/proposal_transitions.py',
    'trader/data/proposal_expiry.py',
    'trader/data/event_store.py',
    'trader/data/server_order_journal.py',
    'trader/data/market_session.py',
    'trader/data/fill_pairing.py',
)

# Statements / branches a file may be over its floor before the gate fails.
# Not generosity: a handful of lines in threaded code (a retry that only runs
# when a worker is slow) are executed in some runs of an unchanged tree and
# not in others, and a gate that fails by itself is a gate that gets ignored.
LINE_SLACK = 2
BRANCH_SLACK = 3


def in_order_path(path: str) -> bool:
    return path.startswith(ORDER_PATH_DIRS) or path in ORDER_PATH_FILES


def measurement_dir() -> pathlib.Path:
    override = os.environ.get('MMR_COVERAGE_DIR')
    return pathlib.Path(override) if override else DEFAULT_DIR


def fingerprint(root: pathlib.Path = REPO) -> str:
    """One hash over every source and test file: what a measurement is OF."""
    digest = hashlib.sha256()
    for top in ('trader', 'tests'):
        for path in sorted((root / top).rglob('*.py')):
            if '__pycache__' in path.parts:
                continue
            digest.update(str(path.relative_to(root)).encode())
            digest.update(b'\0')
            digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


# ---------------------------------------------------------------------------
# reading a measurement

def _load(path: pathlib.Path) -> Optional[Dict[str, Any]]:
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def file_counts(data: Dict[str, Any]) -> Dict[str, Dict[str, int]]:
    """{path: statements / missing_lines / branches / missing_branches} from coverage's JSON."""
    out: Dict[str, Dict[str, int]] = {}
    for path, info in data.get('files', {}).items():
        summary = info['summary']
        out[path] = {
            'statements': int(summary['num_statements']),
            'missing_lines': int(summary['missing_lines']),
            'branches': int(summary.get('num_branches', 0)),
            'missing_branches': int(summary.get('missing_branches', 0)),
        }
    return out


def _pct(covered: int, total: int) -> Optional[float]:
    return (100.0 * covered / total) if total else None


def _fmt(value: Optional[float]) -> str:
    return '    -' if value is None else f'{value:5.1f}'


def _sum(rows: Iterable[Dict[str, int]]) -> Dict[str, int]:
    total: Dict[str, int] = collections.Counter()
    for row in rows:
        for key, value in row.items():
            total[key] += value
    return dict(total)


def _row(label: str, c: Dict[str, int]) -> str:
    statements, branches = c.get('statements', 0), c.get('branches', 0)
    return (f'{label:46s} stmts {statements:6d}  line {_fmt(_pct(statements - c.get("missing_lines", 0), statements))}%'
            f'  branch {_fmt(_pct(branches - c.get("missing_branches", 0), branches))}%'
            f'  (not executed: {c.get("missing_lines", 0)} statements, {c.get("missing_branches", 0)} branches)')


# ---------------------------------------------------------------------------
# the decision: pure, so the tests can state it

def unusable(meta: Optional[Dict[str, Any]], data: Optional[Dict[str, Any]], now: str) -> Optional[str]:
    """Why this measurement cannot be judged or recorded - or None when it can."""
    if meta is None or data is None:
        return 'no measurement - run `scripts/coverage_gate.py run` first'
    if not meta.get('full_suite'):
        return 'the measurement is of a PARTIAL run; a subset of the suite cannot satisfy or record the gate'
    if meta.get('suite_exit') != 0:
        return (f'the suite did not pass under coverage (pytest exit {meta.get("suite_exit")}); '
                'the coverage of a failing suite is not a measurement')
    if meta.get('report_exit') != 0:
        return f'coverage could not write its report (exit {meta.get("report_exit")})'
    if meta.get('fingerprint') != meta.get('fingerprint_after'):
        return 'the sources changed WHILE the suite ran; measure again'
    if meta.get('fingerprint') != now:
        return 'the sources or the tests changed since the measurement was taken; measure again'
    if not data.get('meta', {}).get('branch_coverage'):
        return 'the measurement has no branch data; it was not taken by `coverage_gate.py run`'
    return None


def judge(counts: Dict[str, Dict[str, int]], floors: Dict[str, Dict[str, int]]) -> Tuple[List[str], List[str]]:
    """(failures, improvements) of a usable measurement against the recorded floors."""
    failures: List[str] = []
    improvements: List[str] = []
    measured = {path: c for path, c in counts.items() if in_order_path(path)}
    for path in sorted(measured):
        if path not in floors:
            c = measured[path]
            failures.append(
                f'[{path}] is on the order path and has NO recorded floor '
                f'({c["missing_lines"]} of {c["statements"]} statements not executed). '
                'Cover it, then record it: scripts/coverage_gate.py baseline')
    for path in sorted(floors):
        floor = floors[path]
        current = measured.get(path)
        if current is None:
            failures.append(f'[{path}] has a recorded floor and was NOT measured in this run '
                            '(deleted or renamed? then re-record the baseline)')
            continue
        for what, key, slack in (('statement', 'missing_lines', LINE_SLACK),
                                 ('branch', 'missing_branches', BRANCH_SLACK)):
            now, was = current[key], int(floor[key])
            if now > was + slack:
                failures.append(
                    f'[{path}] {now} {what}(es) not executed by any test; the floor is {was}. '
                    f'New or newly unreached code on the order path: add the test that runs it '
                    f'(`scripts/coverage_gate.py functions {path}` names where).')
            elif now < was - slack:
                improvements.append(f'{path}: {what}s not executed {was} -> {now}')
    return failures, improvements


def check(meta: Optional[Dict[str, Any]], data: Optional[Dict[str, Any]],
          baseline: Optional[Dict[str, Any]], now: str) -> Tuple[int, List[str]]:
    """The gate. Returns (exit code, lines to print)."""
    if baseline is None:
        return 1, [f'coverage gate FAILED - no baseline at {BASELINE}. Record one with: '
                   'scripts/coverage_gate.py run && scripts/coverage_gate.py baseline']
    reason = unusable(meta, data, now)
    if reason is not None:
        return 1, [f'coverage gate FAILED - {reason}.']
    assert data is not None
    failures, improvements = judge(file_counts(data), baseline.get('files', {}))
    if failures:
        return 1, [f'coverage gate FAILED - {line}' for line in failures]
    message = f'coverage gate OK - {len(baseline.get("files", {}))} order-path file(s) at or under their floor'
    if improvements:
        message += f' ({len(improvements)} improved - consider `baseline`)'
    return 0, [message] + [f'  improved  {line}' for line in improvements]


def record(meta: Optional[Dict[str, Any]], data: Optional[Dict[str, Any]], now: str,
           previous: Optional[Dict[str, Any]] = None) -> Tuple[int, List[str], Optional[Dict[str, Any]]]:
    """The baseline this measurement supports: (exit code, lines to print, document or None).

    Recording is how a floor is LOOSENED as well as tightened, so every file
    whose floor gets worse is named: that list is what the human is accepting.
    """
    reason = unusable(meta, data, now)
    if reason is not None:
        return 1, [f'coverage baseline REFUSED - {reason}.'], None
    assert data is not None
    files = {path: c for path, c in sorted(file_counts(data).items()) if in_order_path(path)}
    if not files:
        return 1, ['coverage baseline REFUSED - the measurement contains no order-path file.'], None
    loosened: List[str] = []
    for path, floor in sorted((previous or {}).get('files', {}).items()):
        current = files.get(path)
        if current is None:
            loosened.append(f'  DROPPED   {path}: had a floor, is no longer measured')
            continue
        for what, key in (('statements', 'missing_lines'), ('branches', 'missing_branches')):
            if current[key] > int(floor[key]):
                loosened.append(f'  LOOSENED  {path}: {what} not executed {int(floor[key])} -> {current[key]}')
    total = _sum(files.values())
    document = {
        'note': ('Per-file floor for the order path: statements and branches NOT executed by the suite. '
                 'They may only go down. Regenerate with scripts/coverage_gate.py run && '
                 'scripts/coverage_gate.py baseline after a human-reviewed change.'),
        'slack': {'statements': LINE_SLACK, 'branches': BRANCH_SLACK},
        'total': total,
        'files': files,
    }
    return 0, [f'coverage baseline recorded: {len(files)} order-path file(s), '
               f'{total["missing_lines"]} of {total["statements"]} statements and '
               f'{total["missing_branches"]} of {total["branches"]} branches not executed -> {BASELINE}'] + loosened, document


# ---------------------------------------------------------------------------
# reports

def report_lines(data: Dict[str, Any]) -> List[str]:
    counts = file_counts(data)
    lines: List[str] = []
    everything = _sum(counts.values())
    lines.append(_row('TOTAL trader/', everything))
    packages: Dict[str, List[str]] = collections.defaultdict(list)
    for path in counts:
        parts = path.split('/')
        packages['/'.join(parts[:2]) if len(parts) > 2 else path].append(path)
    lines.append('')
    lines.append('== by package')
    for name in sorted(packages, key=lambda n: -_sum(counts[p] for p in packages[n])['statements']):
        lines.append(_row(name, _sum(counts[p] for p in packages[name])))
    order = sorted(p for p in counts if in_order_path(p))
    lines.append('')
    lines.append('== the order path, file by file')
    for path in order:
        lines.append(_row(path, counts[path]))
    lines.append(_row('ORDER PATH TOTAL', _sum(counts[p] for p in order)))
    lines.append('')
    lines.append('== least covered files with 60 statements or more')
    big = [p for p in counts if counts[p]['statements'] >= 60]
    big.sort(key=lambda p: (_pct(counts[p]['statements'] - counts[p]['missing_lines'], counts[p]['statements']) or 0.0, p))
    for path in big[:30]:
        lines.append(_row(path, counts[path]))
    return lines


def _functions(source: str) -> List[Tuple[int, int, int, str]]:
    """(def line, first body line, last line, dotted name) of every function, nested ones included.

    The body is counted from its first statement: the ``def`` line itself runs
    when the module is imported, so counting it would make a function nobody
    ever called look entered.
    """
    found: List[Tuple[int, int, int, str]] = []

    def walk(node: ast.AST, prefix: str) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                body = child.body[0].lineno if child.body else child.lineno
                found.append((child.lineno, body, child.end_lineno or child.lineno, prefix + child.name))
                walk(child, prefix + child.name + '.')
            elif isinstance(child, ast.ClassDef):
                walk(child, prefix + child.name + '.')
            else:
                walk(child, prefix)

    walk(ast.parse(source), '')
    return found


def _spans(lines: List[int]) -> str:
    spans: List[List[int]] = []
    for line in lines:
        if spans and line == spans[-1][1] + 1:
            spans[-1][1] = line
        else:
            spans.append([line, line])
    text = ','.join(str(a) if a == b else f'{a}-{b}' for a, b in spans[:10])
    return text + (',...' if len(spans) > 10 else '')


def function_lines(data: Dict[str, Any], paths: List[str], top: int, root: pathlib.Path = REPO) -> List[str]:
    """Per file: the functions that still contain statements no test executes, worst first."""
    files = data.get('files', {})
    chosen = paths or sorted(p for p in files if in_order_path(p))
    out: List[str] = []
    for path in chosen:
        info = files.get(path)
        if info is None:
            out.append(f'== {path}: not in the measurement')
            continue
        missing, executed = set(info['missing_lines']), set(info['executed_lines'])
        if not missing:
            continue
        try:
            functions = _functions((root / path).read_text())
        except (OSError, SyntaxError) as exc:
            out.append(f'== {path}: {len(missing)} statements not executed (source unreadable: {exc})')
            continue
        rows = []
        for start, body, end, name in functions:
            miss = sorted(line for line in missing if body <= line <= end)
            if miss:
                hit = sum(1 for line in executed if body <= line <= end)
                rows.append((len(miss), len(miss) + hit, name, start, miss))
        rows.sort(key=lambda r: (-r[0], r[3]))
        never = sum(1 for r in rows if r[0] == r[1])
        out.append(f'== {path}: {len(missing)} statements not executed; {never} function(s) never entered')
        for miss_count, total, name, start, miss in rows[:top]:
            out.append(f'   {miss_count:4d}/{total:4d} not executed  {name}:{start}  [{_spans(miss)}]')
    return out


# ---------------------------------------------------------------------------
# commands

def _suite_gate():
    """scripts/suite_gate.py, which runs the suite whole in several processes."""
    spec = importlib.util.spec_from_file_location('suite_gate', REPO / 'scripts' / 'suite_gate.py')
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def cmd_run(pytest_args: List[str], shards: int = 6) -> int:
    """The whole suite as `scripts/suite_gate.py run` runs it - so a pass is recorded for the
    deploy gate as well - or, with ``pytest_args``, those tests in one process."""
    out = measurement_dir()
    out.mkdir(parents=True, exist_ok=True)
    for stale in [out / 'coverage.json', out / 'run.json', *out.glob('.coverage*')]:
        stale.unlink(missing_ok=True)
    env = dict(os.environ, COVERAGE_FILE=str(out / '.coverage'))
    before = fingerprint()
    coverage = [sys.executable, '-m', 'coverage']
    combine_exit = 0
    if pytest_args:
        command = [*coverage, 'run', '--branch', '--source=trader', '-m', 'pytest', *pytest_args]
        print('coverage gate: ' + ' '.join(command), flush=True)
        suite_exit = subprocess.call(command, cwd=REPO, env=env)
    else:
        command = ['scripts/suite_gate.py', 'run', '--shards', str(shards)]
        suite_exit = _suite_gate().run(REPO, (out / 'suite').resolve(), shards, measure=out.resolve())
        combine_exit = subprocess.call([*coverage, 'combine', '-q', str(out)], cwd=REPO, env=env)
    report_exit = combine_exit or subprocess.call(
        [*coverage, 'json', '-q', '-o', str(out / 'coverage.json')], cwd=REPO, env=env)
    meta = {
        'command': command,
        'full_suite': not pytest_args,
        'suite_exit': suite_exit,
        'report_exit': report_exit,
        'fingerprint': before,
        'fingerprint_after': fingerprint(),
    }
    (out / 'run.json').write_text(json.dumps(meta, indent=2) + '\n')
    if suite_exit != 0:
        print(f'coverage gate: the suite exited {suite_exit}; this measurement cannot be checked or recorded.',
              file=sys.stderr)
    return suite_exit or report_exit


def _measurement() -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    out = measurement_dir()
    return _load(out / 'run.json'), _load(out / 'coverage.json')


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or '').split('\n')[0])
    sub = parser.add_subparsers(dest='command', required=True)
    run = sub.add_parser('run', help='run the suite under coverage (line + branch), in --shards N processes')
    run.add_argument('pytest_args', nargs='*',
                     help='run THESE pytest arguments instead of the whole suite (a partial run: '
                          'readable with report / functions, refused by check / baseline)')
    sub.add_parser('report', help='by package, the order path file by file, the least covered files')
    functions = sub.add_parser('functions', help='order-path functions with statements no test executes')
    functions.add_argument('paths', nargs='*', help='files (default: the whole order path)')
    functions.add_argument('--top', type=int, default=15, help='functions listed per file')
    sub.add_parser('check', help='compare with the recorded floors; non-zero on a regression')
    sub.add_parser('baseline', help='record the floors from the last full, passing measurement')
    arguments = list(sys.argv[1:] if argv is None else argv)
    if arguments[:1] == ['run'] and not {'-h', '--help'} & set(arguments[1:2]):
        # pytest's own options (-k, -q, -p ...) are not this parser's to judge.
        rest = arguments[1:]
        if len(rest) == 2 and rest[0] == '--shards':
            return cmd_run([], shards=max(1, int(rest[1])))
        return cmd_run(rest[1:] if rest[:1] == ['--'] else rest)
    args = parser.parse_args(arguments)

    meta, data = _measurement()
    if args.command in ('report', 'functions'):
        if data is None:
            print('no measurement - run `scripts/coverage_gate.py run` first', file=sys.stderr)
            return 1
        if meta is None or not meta.get('full_suite') or meta.get('suite_exit') != 0:
            print('NOTE: this measurement is partial or of a suite that did not pass; '
                  'the figures below understate what the whole suite executes.\n')
        lines = report_lines(data) if args.command == 'report' else function_lines(data, args.paths, args.top)
        print('\n'.join(lines))
        return 0

    now = fingerprint()
    if args.command == 'check':
        code, lines = check(meta, data, _load(BASELINE), now)
        print('\n'.join(lines), file=sys.stderr if code else sys.stdout)
        return code

    code, lines, document = record(meta, data, now, _load(BASELINE))
    print('\n'.join(lines), file=sys.stderr if code else sys.stdout)
    if document is not None:
        BASELINE.write_text(json.dumps(document, indent=2) + '\n')
    return code


if __name__ == '__main__':
    raise SystemExit(main())
