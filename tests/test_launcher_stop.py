"""start_services.sh's stop sequence, executed (verification plan, wave 2: G114, X01-D43).

``cleanup()`` is what runs when the launcher gets SIGINT or SIGTERM (``docker stop``, Ctrl-C, the
restart circuit-breaker). It was covered by ``bash -n`` only: the supervise tests replace it with
a stand-in. 'SIGKILL instead of SIGINT' and 'zero seconds of grace' both passed the suite - either
one ends ``trader_service`` before it has flushed its order tracker.

The real ``supervise()``, ``_svc_pid()``, ``cleanup()`` and the ``trap`` line are lifted verbatim
out of the script and run in a sandbox HOME. The six services are small Python processes that
record every signal they get; nothing of the real stack is started and docker is never run. The
launcher's one-second poll is a counted 'tick', so the grace period is measured, not timed.

What the stop must do:
    * tell the supervisors first, so that nothing it stops is restarted;
    * ask the three trading services to stop with SIGINT (they flush on it) and wait for them;
    * force-kill only what is still alive after the grace period - ten one-second polls;
    * in CLI mode touch nothing: the pidfiles there belong to another session's live stack.
"""
import os
import shutil
import signal
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
START_SERVICES = ROOT / 'scripts' / 'start_services.sh'
TRADING = ('strategy_service', 'trader_service', 'data_service')
SIDE = ('web_dashboard', 'pycron', 'report_worker')
GRACE_POLLS = 10                 # start_services.sh: `while [ $WAIT -lt 10 ]` around `sleep 1`

pytestmark = pytest.mark.skipif(sys.platform == 'win32' or shutil.which('bash') is None, reason='bash scripts')

# A service: records 'started', every SIGINT / SIGTERM, and 'clean exit' when it leaves by itself.
#   prompt   - leaves as soon as it is signalled
#   slow:N   - leaves N launcher ticks after the signal (it is flushing)
#   stuck    - never leaves
SERVICE = r'''
import pathlib, signal, sys, time
name, behaviour, home = sys.argv[1], sys.argv[2], pathlib.Path(sys.argv[3])
record, asked = home / (name + '.record'), []

def note(line):
    with record.open('a') as handle:
        handle.write(line + '\n')

def on_signal(number, _frame):
    note(signal.Signals(number).name)
    asked.append(number)

def ticks():
    try:
        return len((home / 'ticks').read_text().splitlines())
    except FileNotFoundError:
        return 0

signal.signal(signal.SIGINT, on_signal)
signal.signal(signal.SIGTERM, on_signal)
note('started')
while not asked:
    time.sleep(0.01)
if behaviour.startswith('slow:'):
    until = ticks() + int(behaviour[5:])
    while ticks() < until:
        time.sleep(0.01)
while behaviour == 'stuck':
    time.sleep(0.01)
note('clean exit')
'''

HARNESS = r'''
SRC="$1"; export HOME="$2"; PY="$3"; SERVICE="$4"; MODE="$5"; SEND="$6"; EXIT_CODE="$7"; shift 7
step() { printf 'STEP: %s\n' "$*"; }
warn() { printf 'WARN: %s\n' "$*"; }
ok()   { printf 'OK: %s\n' "$*"; }
# The launcher's one-second poll (and the supervisors' restart backoff) become counted ticks.
sleep() { echo tick >> "$HOME/ticks"; command sleep 0.2; }

extract() { sed -n "/^$1() {\$/,/^}\$/p" "$SRC"; }
need() { [ -n "$1" ] || { echo "HARNESS: $2 not found in start_services.sh"; exit 3; }; }
state="$(sed -n '/^RUN_DIR=/,/^CLEANUP_EXIT_CODE=/p' "$SRC")";  need "$state" "the supervision state"
eval "$state"
for name in supervise _svc_pid cleanup; do
    body="$(extract "$name")"; need "$body" "$name()"
    eval "$body"
done
trap_line="$(grep -E '^trap cleanup ' "$SRC")"; need "$trap_line" "the trap"
eval "$trap_line"
mkdir -p "$RUN_DIR"
CLEANUP_EXIT_CODE="$EXIT_CODE"

if [ "$MODE" = supervised ]; then
    SUPERVISED_MODE=true                      # what the script sets before it launches anything
    supervise data_service     "$PY" "$SERVICE" data_service     "$1" "$HOME" &  DATA_SUP_PID=$!
    supervise trader_service   "$PY" "$SERVICE" trader_service   "$2" "$HOME" &  TRADER_SUP_PID=$!
    supervise strategy_service "$PY" "$SERVICE" strategy_service "$3" "$HOME" &  STRATEGY_SUP_PID=$!
    supervise web_dashboard    "$PY" "$SERVICE" web_dashboard    prompt "$HOME" & WEB_SUP_PID=$!
    supervise pycron           "$PY" "$SERVICE" pycron           prompt "$HOME" & PYCRON_SUP_PID=$!
    supervise report_worker    "$PY" "$SERVICE" report_worker    prompt "$HOME" & REPORT_SUP_PID=$!
fi

# Once every service has said 'started', the launcher is told to stop.
(
    tries=0
    while [ "$tries" -lt 3000 ]; do
        up=0
        for name in data_service trader_service strategy_service web_dashboard pycron report_worker; do
            if [ -f "$HOME/$name.record" ] && [ -f "$RUN_DIR/$name.pid" ]; then up=$((up + 1)); fi
        done
        if [ "$up" = 6 ]; then break; fi
        command sleep 0.02
        tries=$((tries + 1))
    done
    kill "-$SEND" $$
) &
while true; do command sleep 0.05; done
'''


# The harness is started through a trampoline that puts SIGINT back to its default first.
#
# A signal that is ignored when a non-interactive bash starts cannot be trapped by it ("signals ignored
# upon entry to the shell cannot be trapped or reset"), and pytest is started with SIGINT ignored more
# often than it seems: as a background job of a script, by `nohup ... &`, by some CI runners - a shell
# without job control gives every asynchronous command SIG_IGN for SIGINT, and a child inherits it. There
# the launcher's `trap cleanup SIGINT` did nothing, the harness's `kill -INT` was ignored, and the two
# SIGINT cases below waited out their 120 seconds: on 2026-12-12 both failed in a full run of the suite
# that had been started in the background, and passed alone. What these tests state is what the launcher
# does when it is asked to stop; how the test process itself was started is not part of it.
# (The same holds for the launcher: started with SIGINT ignored it cannot trap SIGINT either - `docker
# stop` sends SIGTERM, which it does trap.)
TRAMPOLINE = ("import os, signal, sys; signal.signal(signal.SIGINT, signal.SIG_DFL); "
              "os.execvp('bash', ['bash'] + sys.argv[1:])")


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


class Stop:
    """One run of the launcher's stop sequence, and what it left behind."""

    def __init__(self, tmp_path, mode='supervised', send='TERM', exit_code=0, data='prompt', trader='prompt',
                 strategy='prompt', other_session=()):
        self.home = tmp_path / 'home'
        self.home.mkdir()
        harness, service = tmp_path / 'stop_harness.sh', tmp_path / 'service.py'
        harness.write_text(HARNESS)
        service.write_text(SERVICE)
        self.run_dir = self.home / '.local/share/mmr/run'
        others = []
        try:
            if other_session:                 # services started by ANOTHER launcher, with its pidfiles
                self.run_dir.mkdir(parents=True)
                for name in other_session:
                    process = subprocess.Popen([sys.executable, str(service), name, 'prompt', str(self.home)],
                                               start_new_session=True)
                    others.append(process)
                    (self.run_dir / f'{name}.pid').write_text(f'{process.pid}\n')
            process = subprocess.Popen(
                [sys.executable, '-c', TRAMPOLINE,
                 str(harness), str(START_SERVICES), str(self.home), sys.executable, str(service), mode, send,
                 str(exit_code), data, trader, strategy],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True)
            try:
                self.output, _ = process.communicate(timeout=120)
            finally:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass
            self.code = process.returncode
            self.others_alive = [other.poll() is None for other in others]
        finally:
            for other in others:
                other.kill()
                other.wait()
        self.ticks = len((self.home / 'ticks').read_text().splitlines()) if (self.home / 'ticks').exists() else 0
        self.flag = (self.run_dir / 'start_mmr.shutdown').exists()

    def record(self, name: str) -> list[str]:
        path = self.home / f'{name}.record'
        return path.read_text().split('\n')[:-1] if path.exists() else []

    @property
    def force_killed(self) -> int:
        return self.output.count('WARN: force killing PID')


class TestAnOrderlyStop:
    @pytest.mark.parametrize('send', ['TERM', 'INT'])
    def test_the_trading_services_are_asked_with_sigint_and_leave_by_themselves(self, tmp_path, send):
        stop = Stop(tmp_path, send=send)
        assert stop.code == 0, stop.output
        for name in TRADING:
            assert stop.record(name) == ['started', 'SIGINT', 'clean exit'], (name, stop.output)
        assert stop.force_killed == 0
        assert 'STEP: Shutting down services...' in stop.output and 'OK: all services stopped' in stop.output

    def test_the_supervisors_are_told_first_so_nothing_that_is_stopped_is_restarted(self, tmp_path):
        stop = Stop(tmp_path)
        assert stop.flag is True
        for name in TRADING + SIDE:
            assert stop.record(name).count('started') == 1, (name, stop.record(name))

    def test_the_side_services_are_stopped_too(self, tmp_path):
        stop = Stop(tmp_path)
        for name in SIDE:
            assert stop.record(name) == ['started', 'SIGTERM', 'clean exit'], (name, stop.output)

    def test_the_status_the_circuit_breaker_asked_for_is_the_one_the_launcher_exits_with(self, tmp_path):
        stop = Stop(tmp_path, exit_code=42)
        assert stop.code == 42, stop.output
        assert stop.record('trader_service') == ['started', 'SIGINT', 'clean exit']


class TestTheGracePeriod:
    def test_a_service_that_is_still_flushing_is_waited_for_not_killed(self, tmp_path):
        stop = Stop(tmp_path, trader='slow:3')
        assert stop.record('trader_service') == ['started', 'SIGINT', 'clean exit'], stop.output
        assert stop.force_killed == 0 and stop.code == 0
        assert 3 <= stop.ticks <= GRACE_POLLS

    def test_a_service_that_never_leaves_is_killed_after_ten_one_second_polls(self, tmp_path):
        stop = Stop(tmp_path, strategy='stuck')
        assert stop.record('strategy_service') == ['started', 'SIGINT'], stop.output      # asked first, then killed
        assert stop.force_killed == 1
        assert stop.ticks == GRACE_POLLS
        for name in ('trader_service', 'data_service'):                                   # the others left cleanly
            assert stop.record(name) == ['started', 'SIGINT', 'clean exit']
        assert stop.code == 0 and 'OK: all services stopped' in stop.output

    def test_the_grace_period_is_not_waited_out_once_everything_has_left(self, tmp_path):
        stop = Stop(tmp_path)
        assert stop.ticks < GRACE_POLLS, stop.ticks


class TestCliMode:
    def test_a_cli_session_that_is_interrupted_touches_no_service_of_the_running_stack(self, tmp_path):
        """`./scripts/start_services.sh --cli` is run in a second terminal beside a live stack; the pidfiles
        it finds are that stack's."""
        stop = Stop(tmp_path, mode='cli', send='INT', other_session=TRADING + SIDE)
        assert stop.code == 0, stop.output
        assert stop.others_alive == [True] * len(TRADING + SIDE)
        for name in TRADING + SIDE:
            assert stop.record(name) == ['started'], (name, stop.record(name))
        assert stop.flag is False and stop.force_killed == 0 and stop.ticks == 0


class TestHowPytestWasStartedDoesNotMatter:
    def test_the_sigint_cases_pass_in_a_pytest_that_was_started_with_sigint_ignored(self):
        """The SIGINT cases, in a pytest process that ignores SIGINT from its first instruction - what a
        background job of a script gets. Before the trampoline both waited out their 120 seconds there."""
        cases = [f'{__file__}::TestAnOrderlyStop::test_the_trading_services_are_asked_with_sigint_and_leave_by_themselves',
                 f'{__file__}::TestCliMode::test_a_cli_session_that_is_interrupted_touches_no_service_of_the_running_stack']
        child = subprocess.run(
            ['bash', '-c', 'trap "" INT; exec "$0" -m pytest "$@" -q -p no:cacheprovider', sys.executable, *cases],
            capture_output=True, text=True, timeout=400)
        assert child.returncode == 0, child.stdout[-3000:] + child.stderr[-2000:]
        assert '3 passed' in child.stdout, child.stdout[-3000:]
