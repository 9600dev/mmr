#!/usr/bin/env python3
"""Verify the verifier for the trader's half of the gateway recovery.

The decisions of the recovery (trader/trading/gateway_recovery.py) are in the
mutation scope, and the bash watchdog has scripts/watchdog_shell_mutants.py.
What is left is the part in between: the Trader's glue in
trader/trading/trading_runtime.py, the statement writer in
trader/trading/gateway_marker.py and the two places the CLI shows it. It is
wiring - one line that hands the writer to the Trader, one `await` that waits
for the last word - and wiring is what a test passes without: the review of
2026-12-11 removed six such lines, one at a time, and every test still passed
(each test had wired the thing in its own helper, or waited for it itself).

Each entry here is ONE textual change that breaks one rule, and the test(s)
that must FAIL when it is applied. A mutant that survives is a rule nothing
holds the code to.

    uv run python scripts/gateway_glue_mutants.py              # every mutant
    uv run python scripts/gateway_glue_mutants.py p9 p61       # by name prefix

Exit 0 when every mutant is killed, 1 when one survives or its anchor is gone
(the code changed: update the entry, do not delete it). The working tree is
only READ: the tracked files are copied to a temporary directory and the
changes are made, and the tests run, there. About three minutes (one mutant
waits a minute on a FIFO before its test gives up on it). Dev-only, like
scripts/run_mutation.sh; not part of the suite.
"""
from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUNTIME = 'trader/trading/trading_runtime.py'
MARKER = 'trader/trading/gateway_marker.py'
CLI = 'trader/mmr_cli.py'
TRADER_TESTS = 'tests/test_gateway_recovery_trader.py'
MARKER_TESTS = 'tests/test_gateway_marker.py'
CLI_TESTS = 'tests/test_gateway_recovery_cli.py'

# (name, file, the text to find - exactly once, what replaces it, the test file, the pytest -k expression that must fail)
MUTANTS = [
    # -- wiring that every test had done for itself (review of 2026-12-11) --
    ('p05 connect() does not hand the writer to the Trader', RUNTIME,
     '                self._gateway_marker.on_seen = self._gateway_files_seen\n', '',
     TRADER_TESTS, 'connect_states_down'),
    ('p9a shutdown() does not wait for its last word', RUNTIME,
     '            await asyncio.to_thread(_writer.drain, 2.0)\n', '',
     TRADER_TESTS, 'shutdown_returns_only'),
    ('p9b the statement is written in place', MARKER,
     '''            handle, temporary = tempfile.mkstemp(prefix=f'.{STATEMENT_FILE}.', dir=directory)
            try:
                os.write(handle, text.encode('ascii'))
                os.fsync(handle)
                os.fchmod(handle, 0o644)         # the gateway's user must be able to read it
            finally:
                os.close(handle)
            os.replace(temporary, os.path.join(directory, STATEMENT_FILE))
            temporary = None
''',
     '''            with open(os.path.join(directory, STATEMENT_FILE), 'wb') as out:
                out.write(text.encode('ascii'))
''',
     MARKER_TESTS, 'replaced_never_rewritten'),
    ('p9b2 the statement is not synced before it is named', MARKER,
     '                os.fsync(handle)\n', '',
     MARKER_TESTS, 'replaced_never_rewritten'),
    ('p9b3 the statement is named before it is synced', MARKER,
     '''                os.fsync(handle)
                os.fchmod(handle, 0o644)         # the gateway's user must be able to read it
            finally:
                os.close(handle)
            os.replace(temporary, os.path.join(directory, STATEMENT_FILE))
''',
     '''                os.fchmod(handle, 0o644)         # the gateway's user must be able to read it
                os.replace(temporary, os.path.join(directory, STATEMENT_FILE))
                os.fsync(handle)
            finally:
                os.close(handle)
''',
     MARKER_TESTS, 'replaced_never_rewritten'),
    ('p9c a FIFO named restart_log is opened', MARKER,
     '''            path = os.path.join(directory, RESTART_LOG)
            if os.path.isfile(path):
''',
     '''            path = os.path.join(directory, RESTART_LOG)
            if os.path.lexists(path):
''',
     MARKER_TESTS, 'fifo_named_restart_log'),
    ('p9d what a write found is finished on the writer thread', MARKER,
     '                loop.call_soon_threadsafe(self._finish, result)      # Trader state is touched on the loop\n',
     '                self._finish(result)\n',
     MARKER_TESTS, 'handed_to_the_loop'),
    ('p9e mmr status does not print the recovery lines', CLI,
     '''            if not _json_mode and result.get('connected'):
                for line in gateway_recovery_status_lines(result.get('gateway_recovery')):
                    console.print(line)
''', '',
     CLI_TESTS, 'mmr_status_prints'),
    ('p9e2 mmr status prints them for a service that did not answer', CLI,
     "            if not _json_mode and result.get('connected'):\n                for line in gateway_recovery_status_lines",
     "            if not _json_mode:\n                for line in gateway_recovery_status_lines",
     CLI_TESTS, 'mmr_status_says_nothing'),
    ('p9e3 mmr status --json is given the human lines', CLI,
     "            if not _json_mode and result.get('connected'):\n                for line in gateway_recovery_status_lines",
     "            if result.get('connected'):\n                for line in gateway_recovery_status_lines",
     CLI_TESTS, 'mmr_status_json'),
    # -- what the trader says the watchdog will do --
    ('p60 a restart the watchdog withholds is still promised', RUNTIME,
     '            if withheld:\n                return withheld\n', '',
     TRADER_TESTS, 'prospect_is_what_the_watchdog_concluded or trader_says_while'),
    ('p61 a change in what the watchdog will do is not said', RUNTIME,
     '        self._gateway_seen = result\n        self._say_gateway_prospect_change()\n',
     '        self._gateway_seen = result\n',
     TRADER_TESTS, 'trader_learns_of_it or trader_says_while'),
    ('p62 every flap of the network is a line', RUNTIME,
     '        if prospect in said:\n            return\n        said.add(prospect)\n', '',
     TRADER_TESTS, 'trader_learns_of_it'),
    ('p63 the standing line is not forgotten when the loss is over', RUNTIME,
     "        elif alert == 'over':\n            self._gateway_prospects_said = None\n", "        elif alert == 'over':\n",
     TRADER_TESTS, 'once_the_loss_is_over'),
    ('p64 the standing line is not forgotten when the loss stops being stated', RUNTIME,
     "        elif alert == 'unasserted':\n            self._gateway_prospects_said = None\n",
     "        elif alert == 'unasserted':\n",
     TRADER_TESTS, 'not_being_stated'),
    ('p65 a repeat of the line does not start the answers again', RUNTIME,
     '            self._gateway_prospects_said = {prospect}\n',
     "            self._gateway_prospects_said = (getattr(self, '_gateway_prospects_said', None) or set()) | {prospect}\n",
     TRADER_TESTS, 'trader_learns_of_it'),
    ('p66 a partial is told that the watchdog will restart', RUNTIME,
     "                         if statement.state == gateway_recovery.PARTIAL else self._gateway_prospect()),\n",
     "                         if False else self._gateway_prospect()),\n",
     TRADER_TESTS, 'partial_is_never_told'),
    ('p72 a report-only gateway does not say that IBKR is out of reach', RUNTIME,
     "                       '. ' + gateway_marker.WATCHDOG_UNREACHABLE_NOTE if state.verdict == 'unreachable' else ''))\n",
     "                       ''))\n",
     TRADER_TESTS, 'prospect_is_what_the_watchdog_concluded'),
    ('p73 a statement the watchdog cannot use is promised a restart under a hold or a report', RUNTIME,
     '        if state.verdict in gateway_marker.WATCHDOG_UNUSABLE:\n            return withheld\n', '',
     TRADER_TESTS, 'prospect_is_what_the_watchdog_concluded'),
    ('p74 the hold is not said before a withheld restart', RUNTIME,
     '''            if seen.get('hold'):
                return 'an operator hold file is present: nothing will be restarted until it is removed'
            if withheld:
                return withheld
''',
     '''            if withheld:
                return withheld
            if seen.get('hold'):
                return 'an operator hold file is present: nothing will be restarted until it is removed'
''',
     TRADER_TESTS, 'prospect_is_what_the_watchdog_concluded'),
    ('p75 mmr verify does not say that the watchdog could not act', CLI,
     '''    if verdict in _WATCHDOG_COULD_NOT_ACT:
        return ('WARN', f'the gateway watchdog could not act at its last check ({verdict}): '
                        f'{_WATCHDOG_COULD_NOT_ACT[verdict]}')
''', '',
     CLI_TESTS, 'test_the_row or order_of_the_rows'),
    # -- smaller rules of the same review --
    ('p67 a status block that raises takes status() down', RUNTIME,
     '''            self._gateway_status_problem = None
        except Exception as ex:
''',
     '''            self._gateway_status_problem = None
        except ZeroDivisionError as ex:
''',
     TRADER_TESTS, 'status_block_that_cannot_be_built'),
    ('p68 the trouble with the status block is said at every poll', RUNTIME,
     "            if _problem != getattr(self, '_gateway_status_problem', None):\n",
     '            if True:\n',
     TRADER_TESTS, 'status_block_that_cannot_be_built'),
    ('p77 the same trouble, come back, is not said again', RUNTIME,
     '''            _recovery = self._gateway_status()
            self._gateway_status_problem = None
''',
     '''            _recovery = self._gateway_status()
''',
     TRADER_TESTS, 'status_block_that_cannot_be_built'),
    ('p69 a restored session waits for the pulse when an account call raises', RUNTIME,
     '''            finally:
                # Withdrawn at once, not at the next pulse - also when one of
                # the account calls above raised: a "lost" left on disk for the
                # rest of a pulse is a statement the watchdog may still act on.
                self._publish_gateway_state()
''',
     '''            finally:
                pass
            self._publish_gateway_state()
''',
     TRADER_TESTS, 'restored_session_is_withdrawn_even'),
    ('p70 a service with the recovery switched off does not say so', RUNTIME,
     '        if not _need:\n', '        if False:\n',
     TRADER_TESTS, 'setting_is_read_once'),
    ('p71 a restart for a closed API port is said to have disconnected the socket', RUNTIME,
     "        if record.cause == 'upstream':\n            logging.warning(\n                'gateway recovery: the gateway container",
     "        if True:\n            logging.warning(\n                'gateway recovery: the gateway container",
     TRADER_TESTS, 'said_once_after_reconnecting'),
]


def _copy_of_the_tracked_tree(target: Path) -> None:
    """The files git tracks (and the ones it does not ignore), as they are in
    the working tree. Not the virtualenv, not caches."""
    listed = subprocess.run(['git', 'ls-files', '-z', '--cached', '--others', '--exclude-standard'], cwd=ROOT,
                            capture_output=True, check=True).stdout.split(b'\0')
    for raw in listed:
        relative = raw.decode()
        source = ROOT / relative
        if not relative or not source.is_file():
            continue
        destination = target / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('names', nargs='*', help='only mutants whose name starts with one of these')
    args = parser.parse_args()
    chosen = [m for m in MUTANTS if not args.names or any(m[0].startswith(name) for name in args.names)]
    if not chosen:
        print('no mutant matches', file=sys.stderr)
        return 1
    killed, problems = 0, []
    with tempfile.TemporaryDirectory(prefix='mmr-glue-mutants-') as directory:
        copy = Path(directory).resolve() / 'checkout'
        logs = Path(directory).resolve() / 'logs'
        copy.mkdir()
        logs.mkdir()
        _copy_of_the_tracked_tree(copy)
        # A scratch log directory, also for the one import made outside pytest
        # below: nothing here may write into the operational one.
        env = {**os.environ, 'PYTHONDONTWRITEBYTECODE': '1', 'MMR_LOG_DIR': str(logs)}
        env.pop('PYTHONPATH', None)
        # The tests must import the COPY's trader package, not this checkout's
        # (`python -m` puts the working directory first on the path).
        where = subprocess.run([sys.executable, '-c', 'import trader; print(trader.__file__)'], cwd=copy, env=env,
                               capture_output=True, text=True)
        if where.returncode != 0 or not Path(where.stdout.strip()).resolve().is_relative_to(copy):
            print('the copy is not what the tests would import: ' + (where.stdout + where.stderr).strip(),
                  file=sys.stderr)
            return 1
        for name, file, old, new, tests, selector in chosen:
            path = copy / file
            original = path.read_text()
            if original.count(old) != 1:
                problems.append(name)
                print(f'ANCHOR x{original.count(old)}  {name}', flush=True)
                continue
            path.write_text(original.replace(old, new))
            try:
                proc = subprocess.run([sys.executable, '-m', 'pytest', '-p', 'no:cacheprovider', '-q', '-x',
                                       '--timeout=900', tests, '-k', selector],
                                      cwd=copy, env=env, capture_output=True, text=True)
            finally:
                path.write_text(original)
            dead = proc.returncode == 1
            tail = [line for line in proc.stdout.splitlines() if ' passed' in line or ' failed' in line][-1:]
            if dead:
                killed += 1
            else:
                problems.append(name)
            print(f'{"KILLED  " if dead else "SURVIVED"} {name}  [-k {selector}] {" ".join(tail)}', flush=True)
    print(f'{killed} of {len(chosen)} mutants killed by their named tests')
    if problems:
        print('NOT KILLED: ' + '; '.join(problems), file=sys.stderr)
    return 1 if problems else 0


if __name__ == '__main__':
    raise SystemExit(main())
