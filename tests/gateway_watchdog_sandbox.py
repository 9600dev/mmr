"""A sandbox that EXECUTES scripts/ib_gateway_watchdog.sh for its second trigger.

Same style as ``tests/test_ib_gateway_watchdog.py`` (which is left as it is, so
that the existing contract is shown intact by an untouched file): ``sleep``,
``date``, the probe and - new - ``timeout`` are stub binaries on ``PATH``; the
state directory has a space in its path; ``docker`` / ``launchctl`` /
``crontab`` stubs fail the test if anything calls them. No Docker, no network,
no wall-clock wait.

``id`` is among the commands nothing may call, for the baits: a statement, a
clock, a ``Peer`` or a drill interval that carries ``$(id)`` is text the
monitor was handed, and a monitor that RAN it fails whichever test handed it
over. (``$((10#$x))`` runs a command substitution inside an array subscript:
with ``x='0+a[$(id)]'`` bash calls ``id`` and reads 0.)

The probe stub also plays the world between two checks: before it answers it
installs the statement trader_service would have written by then (or a FIFO or
a directory in its place) and creates or removes the operator's hold file.
Anything else that has to change between two checks of ONE run - ``jts.ini``,
the cooldown stamp - is done by a probe that wraps the stub
(``Guard.probe_that_first``).

The ``date`` stub is the gateway's clock. It can fail (exit 1: no clock), and
it can ANSWER with something that is not a time - the other half of "a
missing clock never authorises a restart", and the half a stub that only ever
fails does not exercise.

Two environment variables, both for whoever is testing the tests:

``MMR_WATCHDOG_SCRIPT``  run THIS file instead of the repository's script
                         (``scripts/watchdog_shell_mutants.py`` points it at a
                         mutated copy and expects the named test to fail);
``MMR_WATCHDOG_BASH``    the shell to run it with (default ``/bin/bash``, as
                         the existing test: 3.2 on macOS, 5.x in the gateway
                         image - run the files under both when the script
                         changes).
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys

from gateway_statements import NOW

ROOT = Path(__file__).resolve().parents[1]
REPOSITORY_WATCHDOG = ROOT / 'scripts/ib_gateway_watchdog.sh'
WATCHDOG = Path(os.environ.get('MMR_WATCHDOG_SCRIPT') or REPOSITORY_WATCHDOG)
BASH = os.environ.get('MMR_WATCHDOG_BASH') or '/bin/bash'
# A jts.ini as the gateway writes it: the login server is the Peer of
# [Communication]; another section's Peer must never be used.
JTS = '[Logon]\nUseSSL=true\nPeer=wrong.section.test:1\n[Communication]\nPeer=login.example.test:4001\nRegion=usr\n'
# One run is a few dozen short-lived stub processes. The limit is only there
# so that a watchdog that BLOCKS (a FIFO it should not have opened) fails the
# test instead of hanging the suite; on a loaded machine a healthy run must
# not come near it.
RUN_TIMEOUT_S = 120


class Guard:
    def __init__(self, root):
        self.root = root
        self.bin = root / 'bin'
        self.bin.mkdir()
        self.settings = root / 'persistent settings'
        self.state = self.settings / '.mmr-recovery'
        self.stamp = self.state / 'last_restart'
        self.marker = self.state / 'upstream_state'
        self.hold = self.state / 'hold'
        self.echo = self.state / 'watchdog_state'
        self.restart_log = self.state / 'restart_log'
        self.jts = self.settings / 'jts.ini'
        self.calls = root / 'calls.jsonl'
        self.control = root / 'control.json'
        self.probe = root / 'native probe.sh'
        self.state.mkdir(parents=True)
        self.jts.write_text(JTS)
        common = f'''from pathlib import Path
import json, os, signal, sys
root = Path({str(root)!r})
control = json.loads((root / 'control.json').read_text())
calls = root / 'calls.jsonl'
history = [json.loads(line) for line in calls.read_text().splitlines()] if calls.exists() else []
def record(kind, value=None):
    with calls.open('a') as out:
        out.write(json.dumps([kind, value]) + '\\n')
'''
        self.common = common            # for a test that needs a stub of its own
        self._executable(self.bin / 'sleep', common + '''
assert sys.argv[1:] == [str(control['interval'])], sys.argv
checks = sum(row[0] == 'sleep' for row in history)
record('sleep', control['interval'])
if checks >= control['checks']:
    record('signal', 'TERM')
    os.kill(os.getppid(), signal.SIGTERM)
''')
        self._executable(self.bin / 'date', common + '''
assert sys.argv[1:] == ['+%s'], sys.argv
probes = sum(row[0] in ('probe', 'port') for row in history)
# Which reading of the clock is this, within the current check? (Kept beside
# calls.jsonl, not in it: tests assert the exact sequence of events there.)
counter = root / 'date_calls.json'
seen = json.loads(counter.read_text()) if counter.exists() else {'probes': -1, 'n': 0}
nth = seen['n'] + 1 if seen['probes'] == probes else 1
counter.write_text(json.dumps({'probes': probes, 'n': nth}))
if [probes, nth] in control.get('date_fail', []):
    raise SystemExit(1)
now = control['now']
if isinstance(now, list):                 # one clock reading per check
    index = max(0, probes - 1)
    now = now[min(index, len(now) - 1)]
for check, reading, text in control.get('date_says', []):
    if [check, reading] == [probes, nth]:
        now = text
if now is None:
    raise SystemExit(1)
# A number is the time. Anything else is a clock that answers with something
# that is not one - written as bytes, so that this stub's own locale has no
# say in what the monitor is shown.
sys.stdout.buffer.write(str(now).encode('utf-8') + b'\\n')
''')
        self._executable(self.bin / 'timeout', common + '''
assert sys.argv[1:5] == ['-k', '1', '5', 'bash'], sys.argv
assert sys.argv[-3] == '--', sys.argv
index = sum(row[0] == 'reach' for row in history)
record('reach', sys.argv[-2] + ':' + sys.argv[-1])
codes = control['reach']
raise SystemExit(codes[min(index, len(codes) - 1)])
''')
        probe_driver = root / 'probe_driver.py'
        probe_driver.write_text(common + f'''
import shutil
marker = Path({str(self.marker)!r})
hold = Path({str(self.hold)!r})
echo = Path({str(self.echo)!r})
# What the monitor had published when this check began: its conclusion of the
# check before (or of its start). Kept beside calls.jsonl, not in it.
with (root / 'published.jsonl').open('a') as out:
    out.write(json.dumps(echo.read_text() if echo.is_file() else None) + '\\n')
index = sum(row[0] == 'probe' for row in history)
codes = control['codes']
code = codes[min(index, len(codes) - 1)]
statements = control['statements']
if index < len(statements):
    text = statements[index]
    if text != 'KEEP':
        if marker.is_dir() and not marker.is_symlink():
            shutil.rmtree(marker)
        elif marker.exists() or marker.is_symlink():
            marker.unlink()
        if text == 'FIFO':
            os.mkfifo(marker)
        elif text == 'DIR':
            marker.mkdir()
        elif text is not None:
            marker.write_bytes(text.encode('latin-1'))
holds = control['holds']
if index < len(holds):
    if holds[index]:
        hold.write_text('')
    else:
        hold.unlink(missing_ok=True)
record('probe', code)
raise SystemExit(code)
''')
        # The guard invokes a shell probe; a path with a space keeps shell
        # argument boundaries exercised rather than assumed.
        self.probe.write_text('#!/bin/bash\nexec ' + shlex.quote(sys.executable)
                              + ' ' + shlex.quote(str(probe_driver)) + '\n')
        self.probe.chmod(0o755)
        for name in ('docker', 'launchctl', 'crontab', 'id'):
            self._executable(self.bin / name, common + f'''
record('forbidden', {name!r})
raise SystemExit(99)
''')

    @staticmethod
    def _executable(path, body):
        path.write_text(f'#!{sys.executable}\n' + body)
        path.chmod(0o755)

    def run(self, statements, *, codes=None, now=NOW, mode='paper', policy=None, live_arm=None, reach=(0,),
            holds=(), extra_env=None, checks=None, interval=300, dual='no', date_fail=(), date_says=(),
            probe=None):
        """Run the watchdog over ``len(codes)`` checks and stop it with SIGTERM.

        ``statements[i]``: what ``upstream_state`` holds at check ``i`` - a
        text, None (no file), 'KEEP' (leave it), 'FIFO' or 'DIR'.
        ``codes[i]``: the API-port probe's exit code (default 0: port open).
        ``now``: the clock, or one reading per check. A number is the time;
        None is a clock that cannot be read (``date`` exits 1); a text is what
        the clock ANSWERS instead of a time (``date`` exits 0).
        ``reach``: the exit code of each reachability probe that is MADE, in
        order (the last repeats).
        ``holds[i]``: create (True) or remove (False) the hold file at check
        ``i``; beyond the list it is left as it is. ``date_fail``: pairs
        ``(check, n)`` - the clock cannot be read at its ``n``-th reading
        during check number ``check`` (1-based; 0 = before the first check).
        ``date_says``: triples ``(check, n, text)`` - at that reading the
        clock answers ``text``.
        ``probe``: another probe script than the stub (the stub is what
        installs the statements and the hold).
        """
        codes = [0] * len(statements) if codes is None else codes
        self.control.write_text(json.dumps({
            'codes': list(codes), 'checks': len(codes) if checks is None else checks, 'now': now,
            'statements': list(statements), 'holds': list(holds), 'reach': list(reach), 'interval': interval,
            'date_fail': [list(pair) for pair in date_fail],
            'date_says': [list(triple) for triple in date_says],
        }))
        self.calls.unlink(missing_ok=True)
        (self.root / 'date_calls.json').unlink(missing_ok=True)
        (self.root / 'published.jsonl').unlink(missing_ok=True)
        env = {**os.environ, 'PATH': str(self.bin) + os.pathsep + os.environ['PATH'],
               'TRADING_MODE': mode, 'DUAL_MODE': dual}
        for name in ('MMR_GATEWAY_UPSTREAM_RECOVERY', 'MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE',
                     'MMR_GATEWAY_RECOVERY_DRILL_INTERVAL'):
            env.pop(name, None)
        if policy is not None:
            env['MMR_GATEWAY_UPSTREAM_RECOVERY'] = policy
        if live_arm is not None:
            env['MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE'] = live_arm
        env.update(extra_env or {})
        command = [BASH, str(WATCHDOG), str(probe or self.probe), str(self.state)]
        process = subprocess.Popen(command, env=env, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, text=True, start_new_session=True)
        try:
            stdout, stderr = process.communicate(timeout=RUN_TIMEOUT_S)
        except BaseException:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
            process.communicate()
            raise
        events = [json.loads(line) for line in self.calls.read_text().splitlines()] if self.calls.exists() else []
        assert not any(row[0] == 'forbidden' for row in events), events
        return subprocess.CompletedProcess(command, process.returncode, stdout, stderr), events

    def echo_fields(self, text=None):
        """``watchdog_state`` as a dict; asserts it is exactly one line of the format."""
        text = self.echo.read_text() if text is None else text
        assert text.startswith('mmr-watchdog-v1 ') and text.endswith('\n') and text.count('\n') == 1, text
        return dict(part.split('=', 1) for part in text.split()[1:])

    def published(self):
        """``watchdog_state`` after each check of the last run: ``[0]`` is what
        the monitor published at its start, ``[k]`` what it published at check
        ``k``. (Read by the stub probe as each check begins, so a run with
        another probe has only the last one.)"""
        path = self.root / 'published.jsonl'
        seen = [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
        return seen + [self.echo.read_text() if self.echo.is_file() else None]

    def break_stamp_mktemp(self):
        """From now on ``mktemp`` fails for the cooldown stamp and for nothing
        else (the monitor's own ``watchdog_state`` is still published): a state
        directory that is another uid's - what trader_service creating it first
        would cause - or a full disk."""
        self._executable(self.bin / 'mktemp', f'''import os, sys
if any('.last_restart.' in argument for argument in sys.argv[1:]):
    sys.stderr.write('mktemp: failed to create file via template: Permission denied\\n')
    raise SystemExit(1)
os.environ['PATH'] = os.pathsep.join(part for part in os.environ['PATH'].split(os.pathsep)
                                     if part != {str(self.bin)!r})
os.execvp('mktemp', ['mktemp'] + sys.argv[1:])
''')

    def break_stamp_rename(self):
        """From now on ``mv`` fails when it is to put the cooldown stamp in
        place and works for everything else (the monitor's own
        ``watchdog_state`` is still published): the stamp was written and
        cannot be made the stamp."""
        self._executable(self.bin / 'mv', f'''import os, sys
if sys.argv[-1].endswith('/last_restart'):
    sys.stderr.write('mv: cannot move to last_restart: Permission denied\\n')
    raise SystemExit(1)
os.environ['PATH'] = os.pathsep.join(part for part in os.environ['PATH'].split(os.pathsep)
                                     if part != {str(self.bin)!r})
os.execvp('mv', ['mv'] + sys.argv[1:])
''')

    def probe_that_first(self, check, action):
        """A probe for ``run(probe=...)`` that changes the world ITSELF before
        it answers at check number ``check`` (1-based), and at every check
        answers as the stub does (it runs the stub, so the statements, the
        holds and ``published()`` work as usual).

        ``action`` is one line of Python with the stubs' names in scope
        (``os``, ``Path``, ``json``). For what the tables of ``run`` cannot
        do between two checks of one run - they install statements and holds
        - such as removing ``jts.ini`` or the cooldown stamp: what one check
        FOUND there must not be what the next check believes.
        """
        world = self.root / 'world.py'
        world.write_text(self.common + f'''
if sum(row[0] == 'probe' for row in history) == {check - 1}:
    {action}
''')
        wrapper = self.root / 'world probe.sh'
        wrapper.write_text('#!/bin/bash\n' + shlex.quote(sys.executable) + ' ' + shlex.quote(str(world))
                           + ' || exit 125\nexec bash ' + shlex.quote(str(self.probe)) + '\n')
        return wrapper

    def log_lines(self):
        return self.restart_log.read_text().splitlines() if self.restart_log.exists() else []


def said(result):
    return result.stdout + result.stderr
