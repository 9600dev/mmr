#!/usr/bin/env python3
"""Has the code in this checkout passed a whole run of the test suite?

    scripts/suite_gate.py run [--shards N] [--out DIR]   run it whole, and record a pass
    scripts/suite_gate.py check                          0: it has passed. 1: it has not.
                                                         3: no run was ever recorded in this clone
    scripts/suite_gate.py digest                         print what identifies the code

`./docker.sh` asks `check` before it builds an image or copies code into the
container, and refuses when the answer is no (MMR_DEPLOY_UNTESTED=1 overrides
it, loudly). The push hook asks too and only says so. In a clone where no run
was ever recorded nothing is refused: a newcomer's first build is not a deploy
over a working stack. The first recorded pass switches the refusal on.

WHAT IS COMPARED. Not the commit: a deploy copies the WORKING TREE, edits that
were never committed included. A pass is recorded for the digest of every file
that can reach the running stack or change what it does (`shipped`): documents,
tests and the other gates' records are left out, so a commit of documents needs no new run and an
uncommitted edit of the trader does. A run counts only when the digest is the
same at its end as at its start.

STRATEGIES ARE LEFT OUT TOO (the owner's decision, 2026-12-23): a new or edited
file under strategies/ is judged by the strategy gauntlet, not by this suite, and
goes to the stack without a new run. The gauntlet stops `strategies deploy` and
`strategies enable`. It does not stop a strategy that is ALREADY armed: the
service loads the new source within 30 s of the copy and only warns when it has
no gauntlet PASS (unless MMR_GAUNTLET_ENFORCE is set). So `check` names every
strategy file that is not as it was in the last run that passed.

WHAT A PASS IS. Every test file was handed to pytest, every process ended with
status 0 and with a summary line, and nothing failed. A file that fails beside
the others and passes alone is counted as passed and is NAMED in the record:
that is how this suite has always been read. Records are kept in the git
directory, shared by every worktree, and never leave the machine.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

STRATEGIES = 'strategies/'
NOT_SHIPPED = ('docs/', 'tests/', 'scratch/', '.github/', '.claude/', STRATEGIES,
               # What the other gates have on record. Nothing in the running stack reads these, and a floor is
               # recorded from the very run that passed. data_quality_baseline.json is not one: the stack reads it.
               'scripts/coverage_baseline.json', 'scripts/mutation_baseline.json', 'scripts/ty_baseline.json',
               'scripts/ty_baseline_advisory.json', 'scripts/execution_reach_baseline.json')
# It mixes long-lived asyncio tasks with a mocked loop and runs alone only (CLAUDE.md, "Testing").
LEFT_OUT = {'tests/test_ibrx_async.py'}
# What the shell may carry that changes what a test sees.
DROPPED = ('VIRTUAL_ENV', 'UV_PROJECT_ENVIRONMENT', 'UV_RUN_RECURSION_DEPTH', 'CONDA_PREFIX', 'TRADING_MODE',
           'PAPER_TRADING', 'IB_ACCOUNT', 'IB_SERVER_PORT', 'TRADER_CONFIG', 'TWELVEDATA_API_KEY', 'MASSIVE_API_KEY',
           'SEC_API_KEY', 'SEC_USER_AGENT')
SUMMARY = re.compile(r'^(?:=+ )?((?:\d+ [a-z]+(?:, )?)+) in [\d.]+s', re.MULTILINE)
FAILED = re.compile(r'^(?:FAILED|ERROR) (\S+?\.py)', re.MULTILINE)
KEPT_RECORDS = 50
NEVER_RECORDED = 3


def git(root: Path, *args: str) -> str:
    return subprocess.run(['git', *args], cwd=root, check=True, capture_output=True, text=True).stdout


def shipped(path: str) -> bool:
    return not path.startswith(NOT_SHIPPED) and not path.endswith('.md')


def digest(root: Path) -> str:
    """One name for the content of every shipped file, tracked or new, as it is on disk."""
    listed = git(root, 'ls-files', '-z', '--cached', '--others', '--exclude-standard').split('\0')
    whole = hashlib.sha256()
    for path in sorted({name for name in listed if name and shipped(name)}):
        file = root / path
        if file.is_symlink():
            content = os.readlink(file).encode()
        elif file.is_file():
            content = file.read_bytes()
        else:
            continue                    # deleted on disk, not yet in the index: it is not deployed
        whole.update(path.encode() + b'\0' + hashlib.sha256(content).digest())
    return whole.hexdigest()


def records_file(root: Path) -> Path:
    return Path(git(root, 'rev-parse', '--path-format=absolute', '--git-common-dir').strip()) / 'mmr-suite-passes.json'


def read_records(file: Path) -> dict:
    """An unreadable record is no record: the answer to `check` is then no."""
    try:
        found = json.loads(file.read_text())
    except (OSError, ValueError):
        return {}
    return found if isinstance(found, dict) else {}


def record(root: Path, name: str, result: dict) -> None:
    file = records_file(root)
    known = read_records(file)
    known[name] = result
    newest = sorted(known, key=lambda key: known[key].get('at', ''))[-KEPT_RECORDS:]
    written = file.with_suffix('.json.new')
    written.write_text(json.dumps({key: known[key] for key in newest}, indent=1) + '\n')
    written.replace(file)


def test_files(root: Path) -> list[str]:
    listed = git(root, 'ls-files', '--cached', '--others', '--exclude-standard', 'tests').splitlines()
    return sorted(path for path in set(listed)
                  if re.search(r'(^|/)test_[^/]*\.py$', path) and path not in LEFT_OUT and (root / path).is_file())


def python_of(root: Path) -> str:
    """The checkout's own interpreter; a worktree has none and borrows the main checkout's."""
    main = Path(git(root, 'rev-parse', '--path-format=absolute', '--git-common-dir').strip()).parent
    for home in (root, main):
        if (home / '.venv/bin/python').exists():
            return str(home / '.venv/bin/python')
    return sys.executable


def deal(files: list[str], seconds: dict, shards: int) -> list[list[str]]:
    """Longest first, each to the lightest shard. A file never timed gets the middle time."""
    known = sorted(seconds.values())
    middle = known[len(known) // 2] if known else 1.0
    hands: list[list[str]] = [[] for _ in range(shards)]
    load = [0.0] * shards
    for file in sorted(files, key=lambda name: (-seconds.get(name, middle), name)):
        lightest = load.index(min(load))
        hands[lightest].append(file)
        load[lightest] += seconds.get(file, middle)
    return [sorted(hand) for hand in hands if hand]


def verdict_of(status: int, text: str) -> tuple[bool, str, list[str]]:
    """(this process passed, its summary, the files it names). Exit status 0 with no summary
    line is a process that ran nothing, and is no pass."""
    summaries = SUMMARY.findall(text)
    summary = summaries[-1] if summaries else 'no summary line'
    return status == 0 and bool(summaries), summary, sorted(set(FAILED.findall(text)))


def run(root: Path, out: Path, shards: int, measure: Path | None = None) -> int:
    """0 when the whole suite passed. With ``measure`` the processes run under coverage and
    leave their data there (`scripts/coverage_gate.py run`); a file that is run again alone
    is not traced: what it executes was recorded the first time, and tracing is what makes a
    test with a bound on real time fail."""
    before = digest(root)
    files = test_files(root)
    out.mkdir(parents=True, exist_ok=True)
    env = {key: value for key, value in os.environ.items() if key not in DROPPED}
    env.update(MMR_PYTEST='1', MMR_NO_CONTAINER_PROXY='1', MMR_LOG_DIR=str(out / 'logs'))
    times = read_records(records_file(root).with_name('mmr-suite-times.json'))
    hands = deal(files, times, shards)
    pytest = ['-m', 'pytest', '--timeout=900', '-q', '-p', 'no:cacheprovider', '-rfE']
    traced = [] if measure is None else ['-m', 'coverage', 'run', '--parallel-mode', '--branch', '--source=trader']
    if measure is not None:
        env['COVERAGE_FILE'] = str(measure / '.coverage')
    started = time.time()
    print(f'{len(files)} test files in {len(hands)} processes; output in {out}', flush=True)

    def begin(name: str, hand: list[str], under: list[str]):
        (out / f'{name}.files').write_text('\n'.join(hand) + '\n')
        log = open(out / f'{name}.txt', 'w')
        return subprocess.Popen([python_of(root), *under, *pytest, f'--junitxml={out / name}.xml', f'@{out / name}.files'],
                                cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT)

    running = [(f'shard_{index}', hand, begin(f'shard_{index}', hand, traced)) for index, hand in enumerate(hands)]
    again: set[str] = set()
    for name, hand, process in running:
        good, summary, named = verdict_of(process.wait(), (out / f'{name}.txt').read_text(errors='replace'))
        print(f'  {name}: {summary}' + ('' if good else f' - status {process.returncode}'), flush=True)
        if not good:
            again.update(named or hand)         # a process that names nothing says nothing about any of its files
    passed = True
    if again:
        print(f'running {len(again)} file(s) again, alone', flush=True)
        process = begin('again', sorted(again), [])
        text_status = process.wait()
        text = (out / 'again.txt').read_text(errors='replace')
        passed, summary, named = verdict_of(text_status, text)
        print(f'  again: {summary}' + ('' if passed else f' - status {text_status}: {" ".join(named)}'), flush=True)
    keep_times(root, out, times)
    minutes = round((time.time() - started) / 60, 1)
    if digest(root) != before:
        print(f'NOT RECORDED after {minutes} min: the code changed while the suite was running.')
        return 1
    if not passed:
        print(f'RED after {minutes} min. Nothing is recorded; this code is not deployable.')
        return 1
    record(root, before, {'at': time.strftime('%Y-%m-%dT%H:%M:%S%z'), 'commit': git(root, 'rev-parse', 'HEAD').strip(),
                          'files': len(files), 'minutes': minutes, 'passed_only_alone': sorted(again)})
    print(f'GREEN after {minutes} min, recorded for {before[:12]}'
          + (f'; passed only alone: {" ".join(sorted(again))}' if again else ''))
    return 0


def keep_times(root: Path, out: Path, times: dict) -> None:
    """How long each file took, for the next deal. Never decides anything else."""
    import xml.etree.ElementTree as ET
    taken: dict[str, float] = {}
    for report in out.glob('shard_*.xml'):
        try:
            cases = ET.parse(report).getroot().iter('testcase')
            for case in cases:
                parts = (case.get('classname') or '').split('.')
                module = next((n for n, part in enumerate(parts) if part.startswith('test_')), None)
                if module is not None:
                    file = '/'.join(parts[:module + 1]) + '.py'
                    taken[file] = taken.get(file, 0.0) + float(case.get('time') or 0.0)
        except (OSError, ValueError, ET.ParseError):
            continue
    if taken:
        records_file(root).with_name('mmr-suite-times.json').write_text(json.dumps({**times, **taken}) + '\n')


def changed_since_the_last_pass(root: Path, records: dict, counts=shipped) -> list[str]:
    """The files that count (the shipped ones) and differ from the commit of the newest recorded pass, new ones included.
    Only to name them: a pass can have been recorded for edits nobody committed, so an empty
    answer does not say that nothing changed, and the digest alone decides."""
    newest = max(records.values(), key=lambda entry: entry.get('at', ''), default={})
    try:
        named = git(root, 'diff', '--name-only', '-z', str(newest.get('commit')), '--')
        named += git(root, 'ls-files', '-z', '--others', '--exclude-standard')
    except (OSError, subprocess.CalledProcessError):
        return []                       # the commit is not in this clone (any more)
    return sorted({name for name in named.split('\0') if name and counts(name)})


def check(root: Path) -> int:
    if not records_file(root).exists():
        print('No run of the test suite was ever recorded in this clone: nothing to compare this code with.',
              file=sys.stderr)
        return NEVER_RECORDED
    records = read_records(records_file(root))
    found = records.get(digest(root))
    if found:
        print(f'This code passed the whole suite on {found.get("at")} (commit {str(found.get("commit"))[:12]}).')
        edited = changed_since_the_last_pass(root, records, lambda name: name.startswith(STRATEGIES) and name.endswith('.py'))
        if edited:
            print(f'Not judged by the suite: {", ".join(edited)}. A strategy is judged by the gauntlet '
                  '(`mmr strategies gauntlet FILE --class NAME`), which deploy and enable ask for. One that is ALREADY '
                  'trading runs the new code within 30 seconds of the copy: disable it first.')
        return 0
    print('This code has NOT passed a whole run of the test suite (its files are not those of any recorded run).',
          file=sys.stderr)
    changed = changed_since_the_last_pass(root, records)
    if changed:
        more = f' and {len(changed) - 8} more' if len(changed) > 8 else ''
        print(f'Not as they were in the last run that passed: {", ".join(changed[:8])}{more}', file=sys.stderr)
    print('Run it with:  scripts/suite_gate.py run', file=sys.stderr)
    return 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('what', choices=('run', 'check', 'digest'))
    parser.add_argument('--shards', type=int, default=6)
    parser.add_argument('--out', type=Path)
    asked = parser.parse_args(argv)
    try:
        root = Path(git(Path(__file__).resolve().parent, 'rev-parse', '--show-toplevel').strip())
        if asked.what == 'digest':
            print(digest(root))
            return 0
        if asked.what == 'check':
            return check(root)
        out = asked.out or root / 'scratch' / 'suite' / time.strftime('%Y-%m-%d_%H-%M-%S')
        return run(root, out.resolve(), max(1, asked.shards))
    except (OSError, subprocess.CalledProcessError) as ex:
        print(f'The suite gate could not answer: {ex}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
