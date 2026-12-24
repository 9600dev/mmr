"""A sandbox in which the REAL launcher scripts run, whole, and reach nothing real.

Shared by tests/test_launcher_mode.py, tests/test_entrypoint_mode.py and
tests/test_compose_mode.py (wave-2 register, gap G111): the shell lines that decide paper or
live in production - start_services.sh's default, export and trading_mode rewrite, the container
entrypoint's mode -> port mapping - were covered by ``bash -n`` and nothing else.

How a script is run here

    * The script text is the repository's, byte for byte (the entrypoint has its one
      hard-coded directory, /home/trader, re-rooted into the sandbox - see ``entrypoint``).
      It is copied into the sandbox so that ``$MMR_DIR`` and ``./docker.sh`` are the sandbox's.
    * HOME is a directory under pytest's tmp_path, so every file the script reads, edits or
      creates (trader.yaml, .mmr_env, the run directory, the logs) is there.
    * PATH is ONE directory, built here: a CLOSED WORLD. It holds links to the handful of
      harmless system tools the scripts use (sed, grep, mkdir ...), a ``sleep`` cut to 20 ms,
      and RECORDERS in place of everything that could reach a running system: ``uv`` and
      ``python3`` (how the services and the CLI are launched), ``nc`` (the port probes),
      ``docker``, ``podman``, ``getent``, ``pgrep``, ``chown``. Anything not listed is
      "command not found" - a test fails loudly instead of running the operator's docker.
    * A recorder appends one JSON line per invocation: its argv, its whole environment and
      its working directory. That is what a launched service would have been given.
    * A recorder standing in for a long-lived service stays up, as a service does, until the
      sandbox is torn down (the whole process group is killed), so the launcher's supervision
      loop sits where it sits in production and nothing depends on timing.

Two shapes of trader.yaml: ``write_yaml`` (the mode on the first line, four other keys) and
``write_template`` (the shipped config_defaults/trader.yaml - the file a deployment has - with
a chosen mode line). ``install_config_defaults`` puts the repository's defaults beside the
launcher, where the scripts copy them from on a first run. ``MODE_LINE_ELSEWHERE`` is that
template once a hand has been at it - its header comment taken out, lines of the operator's own
above the shipped ones, the key moved to the end of the file: the mode line anywhere but line 19.

docker, uv, the ``mmr`` command and the network are never touched.
"""
from __future__ import annotations

import contextlib
import json
import os
import shlex
import shutil
import signal
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Optional

import pytest

REPO = Path(__file__).resolve().parents[1]
START_SERVICES = REPO / 'scripts' / 'start_services.sh'
ENTRYPOINT = REPO / 'scripts' / 'docker-entrypoint.sh'
COMPOSE = REPO / 'docker-compose.yml'

# The interpreter the scripts' own shebang names, when the machine has it.
BASH = '/bin/bash' if os.access('/bin/bash', os.X_OK) else shutil.which('bash')
AVAILABLE = sys.platform != 'win32' and BASH is not None

# Harmless tools the scripts call, passed through to the real binary.
PASS_THROUGH = ('sed', 'grep', 'awk', 'cat', 'mkdir', 'rm', 'cp', 'mv', 'date', 'touch', 'head',
                'tail', 'tr', 'dirname', 'basename', 'env', 'chmod')
# Everything that could reach a real system is replaced by a recorder.
RECORDED = ('uv', 'python3', 'nc', 'docker', 'podman', 'getent', 'pgrep', 'chown')
SERVICES = ('trader.data_service', 'trader.trader_service', 'trader.strategy_service')
LONG_LIVED = SERVICES + ('web.app', 'pycron.pycron')
# The two variables that make the sandbox one: no invocation may bring its own.
OWNED_BY_THE_SANDBOX = ('PATH', 'HOME')
# Characters an unquoted word may not contain without meaning something to the shell.
SHELL_SPECIAL = '$`"\'\\*?[]{}()<>|&;!#~'
# What every sandbox trader.yaml holds below its first line (the `trading_mode:` line a test
# chooses). Its own first line is how an operator leaves the other mode in a hand-edited file -
# commented out - so the file mentions `trading_mode:` TWICE: a rewrite that is not anchored
# at the start of a line, or that touches every mention, changes this text, and the tests that
# compare the whole file notice. With a single mention "nothing else moved" could not fail.
REST_OF_THE_YAML = ('# trading_mode: live     <- the other mode, commented out (start_services.sh rewrites the line above)\n'
                    'ib_paper_account: DU111\nib_live_account: U999\n'
                    'ib_paper_port: 7497\nib_live_port: 7496\n')

# ── the file a deployment has ────────────────────────────────────────────────────────────────
# The file above is small on purpose and has its `trading_mode:` on the FIRST line. No
# deployment has that file: theirs is config_defaults/trader.yaml, which start_services.sh and the
# entrypoint copy into ~/.config/mmr on a first run - the key on line 19, below a comment block
# and six other keys, 200 lines in all - with whatever its mode line has come to hold. A rewrite
# that only works on line 1, or only on a line it wrote itself, is "no rewrite" for every real
# file and passes every test that uses the small one.
TEMPLATE = REPO / 'config_defaults' / 'trader.yaml'
SHIPPED_MODE_LINE = 'trading_mode: paper'


def shipped_template(mode_line: str = SHIPPED_MODE_LINE) -> str:
    """config_defaults/trader.yaml with its one `trading_mode:` line saying ``mode_line``
    instead. Every other byte is the repository's."""
    lines = TEMPLATE.read_text().split('\n')
    at = [number for number, line in enumerate(lines) if line.startswith('trading_mode:')]
    assert [lines[number] for number in at] == [SHIPPED_MODE_LINE] and at[0] >= 10, (
        'config_defaults/trader.yaml no longer has exactly one `trading_mode: paper` line, well below its first')
    lines[at[0]] = mode_line
    return '\n'.join(lines)


def mode_lines(path) -> list:
    """Every line of the file that states the key, in order (a YAML reader takes the LAST)."""
    return [line for line in Path(path).read_text().split('\n') if line.startswith('trading_mode:')]


# ── ... once a hand has been at it ───────────────────────────────────────────────────────────
# `shipped_template` has its mode on line 19 whatever the line says. A deployment's file stops
# being that file the day an operator writes a note above the shipped lines, takes the template's
# own header comment out, or sets the mode by moving the key to the end: the line is then
# somewhere else. A reader or a rewrite of "line 19" - or of the first nineteen lines, or the
# first twenty-five, or of line 19 and below - is right on the shipped file and on no other, and
# passed every test that left the line where the template has it.
ONE_LINE_ABOVE = '# edited by the operator on the 3rd\n'
THREE_LINES_ABOVE = ('# this deployment: edited by the operator on the 3rd\n'
                     '# trading_mode: live      <- what it said until then\n'       # a comment that names the key
                     '#\n')
A_LONG_PREAMBLE = ''.join(f'# {number:3d}  what was changed on this host, and why\n' for number in range(1, 121))
MOVED = '# trading_mode: moved to the end of this file'       # what a hand leaves on line 19: a comment


def template_with_the_mode_line_last(mode_line: str = SHIPPED_MODE_LINE) -> str:
    """The shipped template with its own mode line commented out and ``mode_line`` as the LAST
    line of the file, below a note - where a hand that appends rather than edits puts it."""
    return shipped_template(MOVED) + f'\n# set by hand on the 3rd\n{mode_line}\n'


def template_without_its_header(mode_line: str = SHIPPED_MODE_LINE) -> str:
    """The shipped template from its first key on: the comment block it opens with ("TEMPLATE -
    copied to ~/.config/mmr/ on first run ...") taken out, as an operator who has read it does.
    The mode line is then ABOVE where the template has it."""
    lines = shipped_template(mode_line).split('\n')
    first_key = next(number for number, line in enumerate(lines) if line and not line.startswith('#'))
    assert first_key >= 5, 'config_defaults/trader.yaml no longer opens with a comment block'
    return '\n'.join(lines[first_key:])


#: label -> (the text of a trader.yaml with ``mode_line`` as its one mode line, somewhere other
#: than line 19): above it, the nearest place below it - one line further down - and on to the
#: last line of the file.
MODE_LINE_ELSEWHERE = {
    'the header comment of the template taken out': template_without_its_header,
    "one line of the operator's above the shipped ones": lambda mode_line: ONE_LINE_ABOVE + shipped_template(mode_line),
    'three lines above, one of them a comment that names the key': lambda mode_line: THREE_LINES_ABOVE + shipped_template(mode_line),
    'a preamble of a hundred and twenty lines': lambda mode_line: A_LONG_PREAMBLE + shipped_template(mode_line),
    'the key moved to the end of the file': template_with_the_mode_line_last,
}


def where_the_mode_is_stated(text: str) -> list:
    """The 1-based numbers of the lines of ``text`` that state the key."""
    return [number for number, line in enumerate(text.split('\n'), start=1) if line.startswith('trading_mode:')]


def lines_that_do_not_state_the_mode(text: str) -> list:
    """(line number, line) of everything else: what a rewrite of the mode must leave alone."""
    return [(number, line) for number, line in enumerate(text.split('\n')) if not line.startswith('trading_mode:')]


def identity_resolved_without_a_variable(yaml_path, home) -> tuple:
    """(mode, account, port, paper flag) a service started by hand, with no variable of its
    own, resolves from the file.

    Asked of the reader such a service uses - ``Container``, which reads the file through
    ``MMRConfig.from_yaml`` - with every variable that reader consults out of the way, and
    with HOME the sandbox's: the shipped template names its paths under ``~``."""
    from trader.config import MMRConfig
    from trader.container import Container
    with pytest.MonkeyPatch.context() as patch:
        for name in ('TRADER_CONFIG', *(key.upper() for key in MMRConfig()._FLAT_KEY_MAP)):
            patch.delenv(name, raising=False)
        patch.setenv('HOME', str(home))
        config = Container(str(yaml_path)).config()
        return (config['trading_mode'], config['ib_account'], config['ib_server_port'], config['paper_trading'])


def mode_resolved_without_a_variable(yaml_path, home) -> str:
    """The mode alone (see ``identity_resolved_without_a_variable``)."""
    return identity_resolved_without_a_variable(yaml_path, home)[0]

_RECORDER = r'''
import json, os, sys, time
name, args = sys.argv[1], sys.argv[2:]
root = os.path.dirname(os.path.abspath(__file__))
line = json.dumps({'cmd': name, 'argv': args, 'env': dict(os.environ), 'cwd': os.getcwd()}) + '\n'
fd = os.open(os.path.join(root, 'calls.jsonl'), os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
os.write(fd, line.encode())
os.close(fd)
if name in ('uv', 'python3'):
    rest = args[2:] if name == 'uv' and args[:2] == ['run', 'python'] else args
    if rest[:1] == ['-c']:
        print('CONNECTED')              # start_services.sh's IB handshake probe
        sys.exit(0)
    module = rest[1] if rest[:1] == ['-m'] and len(rest) > 1 else ''
    if module in %(long_lived)r:
        time.sleep(300)                 # a service: up until the sandbox is torn down
        # Nobody tore it down (the test runner died): raise the launcher's own shutdown flag
        # so its supervision loops end instead of restarting this recorder for ever.
        run_dir = os.path.join(os.environ.get('HOME', root), '.local', 'share', 'mmr', 'run')
        if os.path.isdir(run_dir):
            open(os.path.join(run_dir, 'start_mmr.shutdown'), 'w').close()
    sys.exit(0)
if name == 'nc':                        # nc -z -w 1 <host> <port>
    closed_file = os.path.join(root, 'closed_ports')
    closed = open(closed_file).read().split() if os.path.exists(closed_file) else []
    sys.exit(1 if args[-1] in closed else 0)
if name == 'getent':                    # getent hosts <name>
    print('10.11.12.13 ' + args[-1])
    sys.exit(0)
sys.exit(1 if name in ('docker', 'podman', 'pgrep') else 0)     # no runtime, nothing running
'''


@dataclass
class Run:
    returncode: Optional[int]           # None: still up when the sandbox was torn down
    output: str
    calls: list = field(default_factory=list)

    def launches(self) -> dict:
        """module -> the record of its FIRST launch (python -m <module>), in launch order."""
        found: dict = {}
        for call in self.calls:
            if call['cmd'] not in ('uv', 'python3'):
                continue
            argv = call['argv']
            rest = argv[2:] if call['cmd'] == 'uv' and argv[:2] == ['run', 'python'] else argv
            if rest[:1] == ['-m'] and len(rest) > 1:
                found.setdefault(rest[1], {**call, 'arguments': rest[2:]})
        return found

    def services(self) -> dict:
        launches = self.launches()
        return {module: launches[module] for module in SERVICES if module in launches}

    def probes(self) -> list:
        """(host, port) of every TCP probe, in order."""
        return [(call['argv'][-2], call['argv'][-1]) for call in self.calls if call['cmd'] == 'nc']

    def commands(self, name: str) -> list:
        return [call for call in self.calls if call['cmd'] == name]

    def banner(self, label: str) -> Optional[str]:
        """The value start_services.sh printed beside ``label`` in its 'Starting Services' block."""
        for line in self.output.splitlines():
            if line.strip().startswith(label):
                return line.strip()[len(label):].strip()
        return None


class Sandbox:
    def __init__(self, root: Path):
        self.root = root
        self.home = root / 'home'
        self.app = self.home / 'mmr'                      # /home/trader/mmr in the container
        self.bin = root / 'bin'
        self.config_dir = self.home / '.config' / 'mmr'
        self.trader_yaml = self.config_dir / 'trader.yaml'
        self.calls_file = root / 'calls.jsonl'
        # Where a launcher that is starting services says so: "<pid> <host|container>".
        self.launcher_lock = self.home / '.local' / 'share' / 'mmr' / 'run' / 'start_mmr.lock'
        for directory in (self.app, self.bin, self.config_dir):
            directory.mkdir(parents=True)
        (root / 'recorder.py').write_text(_RECORDER % {'long_lived': LONG_LIVED})
        for tool in PASS_THROUGH:
            real = shutil.which(tool)
            assert real, f'this machine has no `{tool}`'
            (self.bin / tool).symlink_to(real)
        # `sleep` is cut to 20 ms whatever it is asked for: the launcher's waits (8 s, 5 s,
        # 3 s, its 2 s supervision poll) are not what is under test, and nothing here depends
        # on how long they take. Not zero, so the supervision loop never spins.
        self._executable(self.bin / 'sleep', f'#!/bin/sh\nexec {shlex.quote(shutil.which("sleep"))} 0.02\n')
        for name in RECORDED:
            self._executable(self.bin / name, self._recorder(name))
        # start_services.sh calls ./docker.sh for the gateway container; the sandbox's records and stops.
        self._executable(self.app / 'docker.sh', self._recorder('docker.sh'))
        # The launcher sits where the repository has it - scripts/ under the application
        # directory - because it finds that directory, and ./docker.sh in it, from its own path.
        self.launcher = self.app / 'scripts' / 'start_services.sh'
        self.launcher.parent.mkdir()
        shutil.copyfile(START_SERVICES, self.launcher)    # the real script, byte for byte
        self.launcher.chmod(0o755)

    @staticmethod
    def _executable(path: Path, text: str) -> None:
        path.write_text(text)
        path.chmod(0o755)

    def _recorder(self, name: str) -> str:
        """The wrapper script that stands in for ``name``. Both paths in it are quoted: the
        interpreter's (the repository's .venv) and the sandbox's (pytest's temporary
        directory) are whatever the machine makes them, a space included."""
        return (f'#!/bin/sh\nexec {shlex.quote(sys.executable)} -IS '
                f'{shlex.quote(str(self.root / "recorder.py"))} {shlex.quote(name)} "$@"\n')

    # ── files ────────────────────────────────────────────────────────────────────────────────
    def write_yaml(self, first_line: str, path: Optional[Path] = None) -> Path:
        path = path or self.trader_yaml
        path.write_text(f'{first_line}\n' + REST_OF_THE_YAML)
        return path

    def write_template(self, mode_line: str = SHIPPED_MODE_LINE, path: Optional[Path] = None, below: str = '') -> Path:
        """A trader.yaml shaped like the one a deployment has: the shipped template with its
        mode line (line 19) saying ``mode_line``, and ``below`` after its last line - what a
        hand appends."""
        path = path or self.trader_yaml
        path.write_text(shipped_template(mode_line) + below)
        return path

    def install_config_defaults(self) -> None:
        """The repository's config_defaults/ beside the launcher, as in a checkout and in the
        image: what start_services.sh and the entrypoint copy into ~/.config/mmr when a file is
        not there yet. (Without it both copies find nothing and say nothing.)"""
        shutil.copytree(REPO / 'config_defaults', self.app / 'config_defaults')

    def close_ports(self, *ports) -> None:
        (self.root / 'closed_ports').write_text(' '.join(str(port) for port in ports))

    def entrypoint(self, start_services_stub: bool) -> Path:
        """The real entrypoint with the container's home directory re-rooted here.

        /home/trader is hard-coded in scripts/docker-entrypoint.sh (the file it writes, the
        script it execs). That one string is replaced by the sandbox HOME; nothing else is
        touched. With ``start_services_stub`` the script it execs is a recorder, so the entrypoint
        runs to its end; without, it execs the real start_services.sh copied above."""
        text = ENTRYPOINT.read_text()
        assert text.count('/home/trader') >= 5, 'the entrypoint no longer names /home/trader'
        # The script names that directory UNQUOTED (`cat > /home/trader/.mmr_env`, `exec ...`),
        # so the one it is re-rooted to has to be a single plain word to the shell. Say so,
        # rather than run a script that the replacement has turned into a different one.
        assert not any(character.isspace() or character in SHELL_SPECIAL for character in str(self.home)), (
            f'the sandbox directory {str(self.home)!r} would need quoting inside the entrypoint, which names '
            'its directory unquoted: run pytest with a --basetemp free of spaces and shell metacharacters')
        script = self.root / 'docker-entrypoint.sh'
        script.write_text(text.replace('/home/trader', str(self.home)))
        if start_services_stub:
            self._executable(self.launcher, self._recorder('start_services.sh'))
        return script

    # ── running ──────────────────────────────────────────────────────────────────────────────
    def run(self, script: Path, *args: str, env: Optional[dict] = None, stdin: str = '',
            until: Optional[Callable[[Run], bool]] = None, timeout: float = 120.0) -> Run:
        """Run ``script`` under the sandbox environment plus ``env`` (what the invoking shell
        had exported). Without ``until`` the script is expected to end by itself; with it, the
        script is left running until ``until(run so far)`` holds and then torn down.

        ``env`` may not name PATH or HOME. They are what closes this world - with a caller's
        PATH the scripts would find the machine's docker and uv, with a caller's HOME they
        would edit its trader.yaml - and an ``env`` built from a file (compose's
        ``environment:`` block) can grow such an entry without anyone looking here."""
        brought = sorted(set(env or {}) & set(OWNED_BY_THE_SANDBOX))
        assert not brought, f'the sandbox decides {brought}; an invocation may not bring its own'
        environment = {'LC_ALL': 'C', **(env or {}), 'PATH': str(self.bin), 'HOME': str(self.home)}
        output_file = self.root / 'output.txt'
        with open(output_file, 'w') as output:
            process = subprocess.Popen(
                [BASH, str(script), *args], cwd=str(self.root), env=environment,
                stdin=subprocess.PIPE, stdout=output, stderr=subprocess.STDOUT,
                text=True, start_new_session=True)
            try:
                process.stdin.write(stdin)
                process.stdin.close()
                deadline = time.monotonic() + timeout
                while process.poll() is None:
                    if until is not None and until(self._so_far(None, output_file)):
                        break
                    if time.monotonic() > deadline:
                        raise AssertionError(
                            f'{script.name} {" ".join(args)} neither ended nor reached the awaited '
                            f'state in {timeout:.0f}s:\n{output_file.read_text()}\n{self._so_far(None, output_file).calls}')
                    time.sleep(0.02)
            finally:
                # Whether the script was still up is decided HERE, before anything is killed, and
                # not read from how it died. The teardown signals a whole process group, and a
                # group does not die in one instant: when the script's foreground child - the
                # `sleep` of start_services.sh's supervision loop - goes a moment before the shell
                # does, the shell (`set -e`) sees a command fail and EXITS BY ITSELF, status 137,
                # before its own signal reaches it. Read from the status, a stack that was up and
                # supervised was then reported as a launcher that "ended by itself" - once in a
                # few dozen runs on a busy machine (tests/test_launcher_mode.py drives that order
                # by hand).
                torn_down = process.poll() is None
                try:
                    os.killpg(process.pid, signal.SIGKILL)      # leave nothing behind
                except (ProcessLookupError, PermissionError):
                    pass
                process.wait()
        ended_by_itself = not torn_down and process.returncode is not None and process.returncode >= 0
        return self._so_far(process.returncode if ended_by_itself else None, output_file)

    def _so_far(self, returncode: Optional[int], output_file: Path) -> Run:
        calls = []
        if self.calls_file.exists():
            for line in self.calls_file.read_text().splitlines():
                try:
                    calls.append(json.loads(line))
                except ValueError:          # a record still being written
                    break
        return Run(returncode, output_file.read_text(errors='replace'), calls)


LAUNCHER_STAND_IN = '''#!/bin/bash
trap 'echo stopped-by-its-own-signal > "$1"; exit 0' TERM
echo ready > "$2"
while true; do {sleep} 0.05; done
'''
# The same, wedged: it is asked to stop, says that it was, and goes on running.
LAUNCHER_THAT_WILL_NOT_STOP = LAUNCHER_STAND_IN.replace('stopped-by-its-own-signal', 'asked-to-stop').replace('; exit 0', '')


def processes_can_be_told_apart(box: 'Sandbox') -> None:
    """How a PID is told from another: /proc where there is one, ``ps`` otherwise - which this
    closed world does not have, so it is linked in here (it only reads). Skips the test on a
    machine that has neither."""
    if os.path.isdir('/proc/self'):
        return
    ps = shutil.which('ps')
    if ps is None:
        pytest.skip('neither /proc nor ps: one process cannot be told from another here')
    if not (box.bin / 'ps').exists():
        (box.bin / 'ps').symlink_to(ps)


@contextlib.contextmanager
def a_running_launcher(box: 'Sandbox', scratch: Path, place: str = 'host', stops: bool = True,
                       mode: str | None = 'paper', config: str | None = None):
    """A process that is, to anyone who looks, a services' launcher running in ``place``: its
    command line names start_services.sh, and the lock in the sandbox's run directory names
    its PID and the place, the mode it runs in and its trader.yaml (the default file unless
    ``config`` names one; ``mode`` None: the lock of a launcher from before 2026-12-22, which
    says neither). It ends on SIGTERM - the launcher's own stop signal - and leaves a
    note that it did; with ``stops`` False it leaves the note and goes on running. Yields
    (process, note)."""
    processes_can_be_told_apart(box)
    script = scratch / 'a-launcher-elsewhere' / 'start_services.sh'
    script.parent.mkdir()
    text = LAUNCHER_STAND_IN if stops else LAUNCHER_THAT_WILL_NOT_STOP
    script.write_text(text.format(sleep=shlex.quote(shutil.which('sleep'))))
    note, ready = script.parent / 'note', script.parent / 'ready'
    process = subprocess.Popen([BASH, str(script), str(note), str(ready)], start_new_session=True)
    try:
        deadline = time.monotonic() + 10
        while not ready.exists():
            assert time.monotonic() < deadline, 'the stand-in launcher did not start'
            time.sleep(0.01)
        box.launcher_lock.parent.mkdir(parents=True, exist_ok=True)
        said = '' if mode is None else f'mode={mode}\nconfig={config or box.trader_yaml}\n'
        box.launcher_lock.write_text(f'{process.pid} {place}\n{said}')
        yield process, note
    finally:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        process.wait()


def services_are_up(run: Run) -> bool:
    """Every trading service, the dashboard and the triggers have been launched (host mode). The last one belongs to it: a run that is ended a moment
    before it had one launch less than another of the same, on a loaded machine (2026-12-24)."""
    return set(SERVICES + ('web.app', 'trader.trigger_service')) <= set(run.launches())


def container_services_are_up(run: Run) -> bool:
    return set(LONG_LIVED) <= set(run.launches())
