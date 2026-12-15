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
    uv run python scripts/gateway_glue_mutants.py p9 w0        # by name prefix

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
    # shutdown() runs every closing step through a helper that reports a step that raises since unit
    # C52 (a stop of trader_service runs every closing step): the wait for the last word is the same
    # `drain(2.0)` off the loop, spelt through `close_off_loop`. The wrong version is still the line gone.
    ('p9a shutdown() does not wait for its last word', RUNTIME,
     "            await close_off_loop('the gateway statement', lambda: _writer.drain(2.0))\n", '',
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
    ('p72 a report-only gateway does not say what would be in an armed one\'s way', RUNTIME,
     "                       '. ' + would_withhold if would_withhold else ''))\n",
     "                       ''))\n",
     TRADER_TESTS, 'prospect_is_what_the_watchdog_concluded or report_only_gateway_says'),
    ('p73 a statement the watchdog cannot use is promised a restart under a hold or a report', RUNTIME,
     '        if state.verdict in gateway_marker.WATCHDOG_UNUSABLE:\n'
     '            return gateway_marker.watchdog_withholds(state.verdict)\n', '',
     TRADER_TESTS, 'prospect_is_what_the_watchdog_concluded'),
    ('p74 the hold is not said before a withheld restart', RUNTIME,
     '''            if seen.get('hold'):
                return 'an operator hold file is present: nothing will be restarted until it is removed'
            withheld = gateway_marker.watchdog_withholds(state.verdict)
            if withheld:
                return withheld
''',
     '''            withheld = gateway_marker.watchdog_withholds(state.verdict)
            if withheld:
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
    # -- what the ERROR tells a person to do (second review of 2026-12-11) --
    ('p78 a restart by hand is recommended into a login server that is out of reach', MARKER,
     "    by_hand = NOT_BY_HAND if WATCHDOG_OBSTACLES['unreachable'][0] in prospect else BY_HAND\n",
     '    by_hand = BY_HAND\n',
     TRADER_TESTS, 'does_not_recommend_a_restart_by_hand or trader_says_while'),
    ('p79 the logged-out line does not warn against restarting trader_service', MARKER,
     "    return '%s. %s.' % (by_hand, NOT_THE_TRADER)\n", "    return '%s.' % by_hand\n",
     TRADER_TESTS, 'error_names_what_an_armed_watchdog_will_do or incident_pulse_by_pulse'),
    ('p80 a statement that is not old enough yet is said not to be stated at all', RUNTIME,
     '            if assessment.state == gateway_recovery.LOST:\n                # Its state is `lost`',
     '            if False:\n                # Its state is `lost`',
     TRADER_TESTS, 'reason_it_is_not_stated_is_named or not_being_stated'),
    # -- what the trader says the watchdog will do, where it said it WITHOUT the watchdog's word (final review of
    #    2026-12-11: the code did what it was written to do, and all of these passed every test) --
    ('p81 the not-old-enough ERROR promises what an armed watchdog does, whatever the watchdog last said', RUNTIME,
     '                then = self._gateway_prospect()\n',
     "                then = ('the watchdog restarts the gateway container once it has read this at %d consecutive "
     "checks (one every 300s; at most one restart per 30 minutes)' % gateway_recovery.WATCH_CHECKS)\n",
     TRADER_TESTS, 'not_old_enough_error_ends'),
    ('p82 a monitor that says it has no clock (at=0) is told to the operator as no monitor at all', RUNTIME,
     '        if state is not None and state.at == 0:\n', '        if False:\n',
     TRADER_TESTS, 'clock_cannot_be_read'),
    ('p83 mmr verify reads a monitor that has no clock as one to load by restarting the gateway', CLI,
     '(age > 3 * interval + 60 and not no_clock)', 'age > 3 * interval + 60',
     CLI_TESTS, 'test_the_row or order_of_the_rows or number_zero'),
    ('p84 mmr verify does not say that the monitor has no clock (it PASSes on what stands beside at=0)', CLI,
     '    if no_clock:\n', '    if False:\n',
     CLI_TESTS, 'test_the_row or order_of_the_rows'),
    ('p85 the not-old-enough ERROR recommends a restart by hand into a login server that is out of reach', MARKER,
     "    if WATCHDOG_OBSTACLES['unreachable'][0] in prospect:\n        return 'Check the gateway (VNC). %s.' % NOT_BY_HAND\n",
     '',
     TRADER_TESTS, 'not_old_enough_error_ends'),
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
    # -- every place the statement is published, and the evidence it is made from. These were held by a test
    #    when the list was written (2026-12-11); they are here so that they stay held --
    ('w01 connect() does not state `down` before it connects', RUNTIME,
     """                # Replaces a previous process's last word ('down': no socket
                # yet). No loop is running here, so it is written where it stands.
                self._publish_gateway_state()
""", '', TRADER_TESTS, 'connect_states_down'),
    # Since unit C52 the statement is made through shutdown()'s `close_now` helper (see p9a).
    ('w02 shutdown() does not state `down`', RUNTIME,
     "            close_now('the gateway statement', self._publish_gateway_state)     # 'down': the socket is closed\n", '',
     TRADER_TESTS, 'shutdown_leaves_down or shutdown_returns_only'),
    ('w03 a farm reported OK waits for the pulse', RUNTIME,
     '                self._publish_gateway_state()     # the count starts again: say so now, not at the next pulse\n',
     '                pass\n', TRADER_TESTS, 'farm_reported_ok_restarts'),
    ('w04 a restored session waits for the pulse', RUNTIME,
     """                # rest of a pulse is a statement the watchdog may still act on.
                self._publish_gateway_state()
""", """                # rest of a pulse is a statement the watchdog may still act on.
                pass
""", TRADER_TESTS, '1102_withdraws or 1101_withdraws'),
    ('w05 a new connection waits for the pulse', RUNTIME,
     '        self._publish_gateway_state()       # a 1100 belongs to the IB object that delivered it\n', '',
     TRADER_TESTS, 'closed_socket_says_down_at_once or reconnected_trader_can_state'),
    ('w06 a closed socket waits for the pulse', RUNTIME,
     "        self._publish_gateway_state()       # 'down', at once\n", '',
     TRADER_TESTS, 'closed_socket_says_down_at_once or statement_the_trader_writes'),
    ('w07 the pulse does not publish', RUNTIME,
     """        # disposes a periodic action that raises).
        self._publish_gateway_state()
""", """        # disposes a periodic action that raises).
""", TRADER_TESTS, 'pulse_carries_the_state'),
    ('w08 a 1100 does not start the clock', RUNTIME,
     "                watch.lost(getattr(getattr(self, 'client', None), 'ib', None), time.monotonic(), time.time())\n",
     '                pass\n', TRADER_TESTS, 'incident_pulse_by_pulse'),
    ('w09 a restored session is not withdrawn', RUNTIME,
     '                watch.restored()            # first: nothing below may leave it asserting\n',
     '                pass\n', TRADER_TESTS, '1102_withdraws'),
    ('w10 a farm reported OK is not a sign of life', RUNTIME,
     "            watch.farm_ok(getattr(getattr(self, 'client', None), 'ib', None), time.monotonic())\n",
     '', TRADER_TESTS, 'farm_reported_ok_restarts'),
    ('w11 an inactive message is a sign of life', RUNTIME,
     '        if watch is not None and int(code) in (2104, 2106, 2158):     # OK - "inactive" is not a sign of life\n',
     '        if watch is not None:\n', TRADER_TESTS, 'inactive_message_is_not_a_sign_of_life'),
    ('w12 the farm list of an older connection is kept at the first message of a new one', RUNTIME,
     """        # First: what an older connection was told is not this one's.
        farms = self._farm_epoch()
""", """        # First: what an older connection was told is not this one's.
        farms = self._farms()
""", TRADER_TESTS, 'handshake_report_is_kept'),
    ("w13 farms reported by an older connection are this one's evidence", RUNTIME,
     "                       if getattr(self, '_ib_farms_ib', None) is ib else None)\n",
     '                       if True else None)\n', TRADER_TESTS, 'farms_reported_by_an_older_connection'),
    ('w14 a tick is not a sign of life', RUNTIME,
     '            tick_s = max(0.0, time.time() - last_tick) if last_tick > 0 else None\n',
     '            tick_s = None\n', TRADER_TESTS, 'tick_restarts_the_count'),
    ('w15 a silent link is stated as lost', RUNTIME,
     "                watch.evidence(ib, ib.isConnected() is True, self.link_state()['answering'], farms_s, tick_s, now),\n",
     '                watch.evidence(ib, ib.isConnected() is True, True, farms_s, tick_s, now),\n',
     TRADER_TESTS, 'silent_link_is_never_stated'),
    ('w16 a closed socket is stated as connected', RUNTIME,
     "                watch.evidence(ib, ib.isConnected() is True, self.link_state()['answering'], farms_s, tick_s, now),\n",
     "                watch.evidence(ib, True, self.link_state()['answering'], farms_s, tick_s, now),\n",
     TRADER_TESTS, 'closed_socket_says_down_at_once'),
    ('w17 status() does not carry how long the 1100 has stood', RUNTIME,
     "            if _recovery.get('unanswered_s') is not None:\n"
     "                status['ib_upstream_down_s'] = _recovery['unanswered_s']\n",
     '', TRADER_TESTS, 'incident_pulse_by_pulse'),
    ('w18 an old restart read by a new process is announced', RUNTIME,
     '        if first_read and time.time() - record.at > 900:\n'
     '            return                          # an old restart, read by a new process\n',
     '', TRADER_TESTS, 'old_restart_read_by_a_new_process'),
    ('w19 a restart is announced at every pulse', RUNTIME,
     '        if record is None or record == previous:\n            return\n',
     '        if record is None:\n            return\n', TRADER_TESTS, 'said_once_after_reconnecting'),
    ('w20 a would-restart line is announced as a restart', MARKER,
     '        if match is not None and match.group(3) == action:\n',
     '        if match is not None:\n', TRADER_TESTS, 'would_restart_line_is_not_a_restart'),
    # The pulse's argument goes on after the gateway suffix since unit D07 (BUG-69: ` setup=pending`
    # while a connection's subscription setup has not completed), so the suffix no longer ends the line.
    ('w21 the pulse has no gateway suffix', RUNTIME,
     "(f' farms_down=[{\",\".join(farms_down)}]' if farms_down else '') + self._gateway_pulse_text()\n",
     "(f' farms_down=[{\",\".join(farms_down)}]' if farms_down else '')\n", TRADER_TESTS, 'pulse_carries_the_state'),
]


def failed_tests(output: str) -> list:
    """The tests pytest says failed (``FAILED file::test[case] - why``; an
    ERROR counts too), as ``file::test[case]``. Printed with every result: a
    selector can name several tests, and KILLED only says that one of them
    failed - by the rule, or by itself (scripts/watchdog_shell_mutants.py has
    the case that showed the difference)."""
    names, summary = [], False
    for line in output.splitlines():
        # Only pytest's own summary: a captured log line starts with `ERROR `
        # too, and these tests fail with the trader's ERROR lines in the output.
        summary = summary or 'short test summary info' in line
        if summary and line.startswith(('FAILED ', 'ERROR ')):
            name = line.split(' ', 1)[1].split(' - ', 1)[0].strip()
            path, separator, test = name.partition('::')
            names.append(path.rsplit('/', 1)[-1] + separator + test)
    return names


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
            by_what = failed_tests(proc.stdout)
            print(f'{"KILLED  " if dead else "SURVIVED"} {name}  [-k {selector}] {" ".join(tail)}'
                  + (f'  <- {", ".join(by_what)}' if by_what else ''), flush=True)
    print(f'{killed} of {len(chosen)} mutants killed by their named tests')
    if problems:
        print('NOT KILLED: ' + '; '.join(problems), file=sys.stderr)
    return 1 if problems else 0


if __name__ == '__main__':
    raise SystemExit(main())
