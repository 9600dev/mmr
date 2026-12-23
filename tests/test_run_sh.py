"""run.sh, the front door: each command and option reaches what it should, and nothing else.

    ./run.sh                      the help, and nothing is started
    ./run.sh start                everything in Docker        -> ./docker.sh --start
    ./run.sh [start] --no-docker  nothing in a container      -> uv sync, then the engine with --no-docker
    ./run.sh [start] --hybrid     services here, gateway in a container -> the engine, as it always started
    stop | restart | status | cli | setup | doctor | logs | shell | backup [name] | sync | help

run.sh decides WHERE MMR runs. It decides nothing about paper or live: in the host modes
--paper, --live and --config are handed to the engine (scripts/start_services.sh) exactly as
typed, and in Docker mode - where the mode is TRADING_MODE in .env, read when the containers
are created - they are refused with the reason, never ignored.

How it is run here: the repository's run.sh and engine, byte for byte, in the closed world of
tests/launch_mode_sandbox.py (a scratch HOME; ``uv``, ``nc``, ``docker``, ``podman`` and
``./docker.sh`` are recorders). Where a test only asks what the engine was HANDED, the engine
is a recorder too. docker, podman, uv and the network are never touched.
"""
from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import subprocess

import pytest

from launch_mode_sandbox import AVAILABLE, BASH, REPO, SERVICES, Sandbox, a_running_launcher, services_are_up

pytestmark = pytest.mark.skipif(not AVAILABLE, reason='bash scripts')

RUN_SH = REPO / 'run.sh'
SERVICE_PORTS = ('42001', '42003', '42005')
ENGINE = 'start_services.sh'


@pytest.fixture
def box(tmp_path):
    sandbox = Sandbox(tmp_path)
    shutil.copyfile(RUN_SH, sandbox.app / 'run.sh')
    (sandbox.app / 'run.sh').chmod(0o755)
    shutil.copyfile(REPO / '.python-version', sandbox.app / '.python-version')
    sandbox.write_yaml('trading_mode: paper')
    # Nothing of MMR is running in this world unless a test says so. (The sandbox's `nc`
    # answers "open" for every port it is not told is closed.)
    sandbox.close_ports(*SERVICE_PORTS, '7424')
    return sandbox


def run_sh(box, *args, **kwargs):
    return box.run(box.app / 'run.sh', *args, **kwargs)


def engine_recorder(box):
    """What the engine is HANDED: its argv and environment, recorded, and nothing started."""
    box._executable(box.launcher, box._recorder(ENGINE))


def handed(run, name):
    return [call['argv'] for call in run.commands(name)]


def container_calls(run):
    """Every call that reached docker, podman or ./docker.sh."""
    return [(call['cmd'], call['argv']) for call in run.calls if call['cmd'] in ('docker', 'podman', 'docker.sh')]


# ── each command and option reaches what it should ───────────────────────────────────────────
#: argv of run.sh -> (what ./docker.sh is handed, what the engine is handed); None = not called.
REACHES = [
    ((), (None, None)),                                  # the help: see the test below
    (('start',), (['--start'], None)),
    (('--news',), (['-n', '--start'], None)),
    (('restart',), (['-g'], None)),
    (('restart', '--news'), (['-n', '-g'], None)),
    (('logs',), (['-l'], None)),
    (('shell',), (['-e'], None)),
    (('sync',), (['-s'], None)),
    (('backup',), (['-B'], None)),
    (('backup', 'before_run'), (['-B', 'before_run'], None)),
    (('logs', '--hybrid'), (['-l'], None)),
    (('--hybrid',), (None, [])),
    (('start', '--hybrid'), (None, [])),
    (('--hybrid', 'start'), (None, [])),
    (('--hybrid', '--news'), (None, ['--news'])),
    (('--no-docker',), (None, ['--no-docker'])),
    (('start', '--no-docker'), (None, ['--no-docker'])),
    (('restart', '--hybrid'), (None, ['-g'])),
    (('restart', '--no-docker'), (None, ['--no-docker', '-g'])),
    (('cli',), (None, ['--cli'])),
    (('cli', '--hybrid'), (None, ['--cli'])),
    (('cli', '--no-docker'), (None, ['--no-docker', '--cli'])),
    (('cli', '--news'), (None, ['--cli', '--news'])),
    (('setup',), (None, ['--setup'])),
    (('setup', '--no-docker'), (None, ['--setup'])),
]


@pytest.mark.parametrize('argv, reaches', REACHES, ids=[' '.join(argv) or '(nothing)' for argv, _ in REACHES])
def test_each_command_reaches_what_it_should(box, argv, reaches):
    to_docker_sh, to_engine = reaches
    engine_recorder(box)
    run = run_sh(box, *argv)
    assert run.returncode == 0, run.output
    assert handed(run, 'docker.sh') == ([to_docker_sh] if to_docker_sh is not None else []), run.output
    assert handed(run, ENGINE) == ([to_engine] if to_engine is not None else []), run.output
    if '--no-docker' in argv:
        assert container_calls(run) == [], 'with --no-docker nothing may reach docker or podman'


@pytest.mark.parametrize('inside_the_container', [False, True])
def test_with_nothing_typed_it_prints_the_help_and_starts_nothing(box, inside_the_container):
    engine_recorder(box)
    if inside_the_container:
        (box.home / '.mmr_env').write_text('export TRADING_MODE="paper"\n')
    run, asked = run_sh(box), run_sh(box, '--help')
    assert run.returncode == 0 and run.output == asked.output
    assert 'usage: ./run.sh' in run.output and '  start  ' in run.output and '  --hybrid  ' in run.output
    assert run.commands(ENGINE) == [] and container_calls(run) == [] and run.launches() == {}


def test_no_message_tells_anyone_to_start_mmr_with_the_bare_command():
    """It would answer with the help: a dead end for somebody who was told to type it."""
    for script in ('run.sh', 'docker.sh', 'scripts/start_services.sh'):
        bare = re.findall(r'^.*\./run\.sh(?:"|\s*$|  ).*$', (REPO / script).read_text(), re.M)
        assert bare == [], (script, bare)


#: the mode and file options, as typed -> what the engine is handed after the mode's own word.
MODE_OPTIONS = [
    (('--paper',), ['--paper']),
    (('--live',), ['--live']),
    (('--config', 'other.yaml'), ['--config', 'other.yaml']),
    (('--live', '--config', '/srv/My Disk/trader.yaml'), ['--live', '--config', '/srv/My Disk/trader.yaml']),
    (('--config', 'a b.yaml', '--paper'), ['--config', 'a b.yaml', '--paper']),
    (('--paper', '--live'), ['--paper', '--live']),      # the engine's own rule (the last one wins) is the engine's
]


@pytest.mark.parametrize('where, first', [('--hybrid', []), ('--no-docker', ['--no-docker'])])
@pytest.mark.parametrize('typed, passed_on', MODE_OPTIONS, ids=[' '.join(typed) for typed, _ in MODE_OPTIONS])
def test_paper_live_and_config_reach_the_engine_unchanged_in_the_host_modes(box, where, first, typed, passed_on):
    engine_recorder(box)
    run = run_sh(box, where, *typed)
    assert run.returncode == 0, run.output
    [call] = run.commands(ENGINE)
    assert call['argv'] == first + passed_on
    # run.sh names no mode and no file of its own: what the engine resolves is the engine's.
    assert 'TRADING_MODE' not in call['env'] and 'TRADER_CONFIG' not in call['env']
    assert call['cwd'] == str(box.root), 'the engine resolves a relative --config against the directory the command was typed in'


@pytest.mark.parametrize('command', [(), ('start',), ('restart',)])
@pytest.mark.parametrize('typed', [('--live',), ('--paper',), ('--config', 'other.yaml'), ('--live', '--config', 'x.yaml')],
                         ids=lambda typed: ' '.join(typed))
def test_paper_live_and_config_are_refused_in_docker_mode_with_the_reason(box, command, typed):
    """In Docker the account is chosen by .env when the containers are created. Ignoring the
    flag would start - or leave running - another mode than the one that was typed."""
    engine_recorder(box)
    (box.app / '.env').write_text('TWS_USERID=someone\nTRADING_MODE=paper\n')
    run = run_sh(box, *command, *typed)
    assert run.returncode == 2, run.output
    assert run.calls == [], 'nothing may be started, asked or built'
    assert 'does not apply to the Docker stack' in run.output and 'nothing was started' in run.output
    if '--live' in typed or '--paper' in typed:
        assert 'TRADING_MODE' in run.output and '.env' in run.output
        assert 'That file says now: TRADING_MODE=paper' in run.output
        assert './run.sh restart' in run.output
    if '--config' in typed:
        assert '--config names the trader.yaml of services started on this machine' in run.output
    assert './run.sh --hybrid ' + ' '.join(typed) in run.output


# ── --no-docker: nothing of MMR in a container ───────────────────────────────────────────────
def test_no_docker_starts_the_services_beside_a_listening_gateway_and_never_calls_docker(box):
    run = run_sh(box, '--no-docker', until=services_are_up)
    assert run.returncode is None, run.output                 # up and supervised
    assert container_calls(run) == []
    # First run.sh's own look (do the services already answer here?), then the dependencies,
    # and only then the engine.
    own = run.calls[:len(SERVICE_PORTS) + 1]
    assert [(call['cmd'], call['argv'][-1]) for call in own[:-1]] == [('nc', port) for port in SERVICE_PORTS]
    # --inexact: what is missing is installed, nothing is removed (a checkout's test tools stay).
    assert (own[-1]['cmd'], own[-1]['argv']) == ('uv', ['sync', '--inexact', '--project', str(box.app)])
    assert {launch['env']['TRADING_MODE'] for launch in run.services().values()} == {'paper'}
    assert set(run.services()) == set(SERVICES)
    assert ('127.0.0.1', '7497') in run.probes()


@pytest.mark.parametrize('flag, port, other', [((), '7497', '7496'), (('--paper',), '7497', '7496'), (('--live',), '7496', '7497')])
def test_no_docker_with_no_gateway_listening_starts_nothing_and_says_what_to_do(box, flag, port, other):
    box.close_ports(*SERVICE_PORTS, '7424', port)
    run = run_sh(box, '--no-docker', *flag)
    assert run.returncode == 1, run.output
    assert container_calls(run) == []
    assert run.launches() == {}, 'no service, no dashboard, no probe of IB may be started'
    for said in (f'127.0.0.1:{port}', 'TWS', 'IB Gateway', 'API', '7497', '7496', '--hybrid', 'Nothing was started'):
        assert said in run.output, (said, run.output)


def test_no_docker_looks_for_the_gateway_where_the_configuration_says_it_is(box):
    """The gateway is the user's own: a standalone IB Gateway listens on 4002, not on the
    7497 that the gateway container is mapped to."""
    box.trader_yaml.write_text('trading_mode: paper\nib_server_address: 127.0.0.1\nib_paper_account: DU111\n'
                               'ib_live_account: U999\nib_paper_port: 4002\nib_live_port: 4001\n')
    box.close_ports(*SERVICE_PORTS, '7424', '7497', '7496')
    run = run_sh(box, '--no-docker', until=services_are_up)
    assert run.returncode is None, run.output
    assert ('127.0.0.1', '4002') in run.probes() and ('127.0.0.1', '7497') not in run.probes()
    assert container_calls(run) == []


#: command -> (do MMR's services answer on this machine?, what must have been launched)
WITH_THE_REAL_ENGINE = [
    (('status',), False, set()),
    (('doctor',), False, set()),
    (('stop',), False, set()),
    (('setup',), False, set()),
    (('cli',), False, set()),                            # the engine says the services are not up
    (('cli',), True, {'trader.mmr_cli'}),
    (('cli', '--live'), True, {'trader.mmr_cli'}),
    (('restart',), False, set(SERVICES) | {'web.app', 'trader.trigger_service'}),
    (('restart', '--live'), False, set(SERVICES) | {'web.app', 'trader.trigger_service'}),
]


@pytest.mark.parametrize('command, services_answer, launched', WITH_THE_REAL_ENGINE,
                         ids=[' '.join(command) + (', services up' if up else '') for command, up, _ in WITH_THE_REAL_ENGINE])
def test_no_command_calls_docker_or_podman_with_no_docker(box, command, services_answer, launched):
    """Through the REAL engine: a promise about run.sh that only held while the engine was a
    recorder said nothing (`cli --no-docker` once handed the engine a bare --cli, and the
    engine asked both runtimes where the gateway was)."""
    if services_answer:
        box.close_ports()
    until = services_are_up if 'restart' in command else None
    run = run_sh(box, *command, '--no-docker', stdin='\n' * 9, until=until)
    assert container_calls(run) == [], run.output
    # (the engine's own probe of the data farms, before a start, is not a service)
    assert set(run.launches()) - {'trader.tools.ib_health'} == launched, run.output
    if until is None:
        assert run.returncode is not None, 'it ended by itself'


def test_the_cli_with_no_docker_looks_for_the_gateway_where_the_configuration_says(box):
    box.trader_yaml.write_text('trading_mode: paper\nib_server_address: 127.0.0.1\nib_paper_account: DU111\n'
                               'ib_live_account: U999\nib_paper_port: 4002\nib_live_port: 4001\n')
    box.close_ports('7497', '7496')
    run = run_sh(box, 'cli', '--no-docker')
    assert run.returncode == 0 and set(run.launches()) == {'trader.mmr_cli'}, run.output
    assert 'IB Gateway: running (127.0.0.1:4002)' in run.output and container_calls(run) == []


@pytest.mark.parametrize('where', ['--hybrid', '--no-docker'])
def test_the_cli_needs_uv_on_this_machine_and_installs_nothing_unasked(box, where):
    engine_recorder(box)
    (box.bin / 'uv').unlink()
    run = run_sh(box, 'cli', where)
    assert run.returncode == 1 and run.calls == [], run.output
    assert 'uv is not installed' in run.output and 'Nothing was installed' in run.output


@pytest.mark.parametrize('command', ['logs', 'shell', 'backup', 'sync'])
def test_the_docker_conveniences_are_refused_with_no_docker(box, command):
    run = run_sh(box, command, '--no-docker')
    assert run.returncode == 2 and run.calls == [], run.output
    assert '--no-docker never calls docker or podman' in run.output


# ── --hybrid: the engine as it always started, call for call ─────────────────────────────────
VOLATILE = ('_', 'SHLVL', 'PWD', 'OLDPWD')


def _normalised(run, box):
    """(command, arguments, directory, environment) of every call, with this sandbox's own
    directory and the handshake's random client id taken out. Sorted: the services are
    launched side by side."""
    records = []
    for call in run.calls:
        argv = [re.sub(r'clientId=\d+', 'clientId=N', word.replace(str(box.root), '<box>')) for word in call['argv']]
        env = {name: value.replace(str(box.root), '<box>') for name, value in call['env'].items() if name not in VOLATILE}
        records.append(json.dumps([call['cmd'], argv, call['cwd'].replace(str(box.root), '<box>'), env], sort_keys=True))
    return sorted(records)


@pytest.mark.parametrize('flags', [(), ('--live',), ('--paper', '--config', 'elsewhere.yaml')], ids=lambda flags: ' '.join(flags) or '(none)')
def test_hybrid_is_the_engine_as_it_starts_by_itself_call_for_call(tmp_path, flags):
    def a_box(name):
        sandbox = Sandbox(tmp_path / name)
        shutil.copyfile(RUN_SH, sandbox.app / 'run.sh')
        sandbox.write_yaml('trading_mode: paper')
        sandbox.write_yaml('trading_mode: paper', sandbox.root / 'elsewhere.yaml')
        sandbox.close_ports(*SERVICE_PORTS, '7424')
        return sandbox

    alone, behind = a_box('alone'), a_box('behind')
    by_itself = alone.run(alone.launcher, *flags, until=services_are_up)
    through = run_sh(behind, '--hybrid', *flags, until=services_are_up)
    assert by_itself.returncode is None and through.returncode is None, (by_itself.output, through.output)
    # run.sh's own look before it hands over: do the services already answer on this machine?
    own = [call for call in through.calls[:len(SERVICE_PORTS)]]
    assert [(call['cmd'], call['argv'][-1]) for call in own] == [('nc', port) for port in SERVICE_PORTS]
    through.calls = through.calls[len(SERVICE_PORTS):]
    assert _normalised(through, behind) == _normalised(by_itself, alone)
    assert alone.trader_yaml.read_text() == behind.trader_yaml.read_text()


def test_a_host_start_beside_services_that_already_answer_is_refused(box):
    """The Docker stack's services answer on the same ports of this machine: a second set
    started here would fight them (and share their run directory)."""
    engine_recorder(box)
    box.close_ports('42003', '42005', '7424')            # 42001 answers
    for where in ('--hybrid', '--no-docker'):
        run = run_sh(box, where)
        assert run.returncode == 1, run.output
        assert run.commands(ENGINE) == [] and container_calls(run) == []
        assert run.commands('uv') == [], 'refused before anything is installed'
        assert 'already answer on this machine' in run.output and 'trader_service (port 42001)' in run.output
        assert './run.sh stop' in run.output and './run.sh cli' in run.output


def test_a_restart_with_no_docker_beside_services_that_are_no_launchers_of_this_machine_is_refused(box):
    """--no-docker takes nothing of a container down: the Docker stack's services, which
    answer on the same ports of this machine, would still be running beside the new set (and
    share its run directory). `./run.sh --no-docker` refuses that; so does the restart."""
    box.close_ports('7424')                              # 42001, 42003, 42005 answer; no launcher runs here
    run = run_sh(box, 'restart', '--no-docker')          # the REAL engine: nothing may be launched
    assert run.returncode == 1, run.output
    assert run.launches() == {} and container_calls(run) == [] and run.commands('uv') == [] and run.commands('pgrep') == []
    assert 'already answer on this machine' in run.output and 'a second set was not started' in run.output
    for said in ('trader_service (port 42001)', 'data_service (port 42003)', 'strategy_service (port 42005)', './run.sh stop'):
        assert said in run.output, (said, run.output)
    # The same world, a start: the refusal the restart now shares.
    assert run_sh(box, '--no-docker').returncode == 1


def test_that_restart_is_refused_before_anything_is_installed(box):
    """No launcher runs here, so there is nothing to stop first: the question is asked
    before the dependencies are looked at (under --yes that is an installer run)."""
    engine_recorder(box)
    box.close_ports('7424')
    (box.bin / 'uv').unlink()
    box._executable(box.bin / 'curl', box._recorder('curl'))
    run = run_sh(box, 'restart', '--no-docker', '--yes')
    assert run.returncode == 1 and 'already answer on this machine' in run.output, run.output
    assert [call['cmd'] for call in run.calls] == ['nc'] * len(SERVICE_PORTS), 'no installer, no engine'


def test_that_restart_asks_again_once_the_launcher_running_here_has_been_stopped(box, running_launcher):
    """A launcher runs here AND services that are not its own answer (in this world the
    ports go on answering after the launcher has ended): its services are stopped with it,
    and what still answers afterwards is refused like the rest."""
    engine_recorder(box)
    process, note = running_launcher
    box.close_ports('42003', '42005', '7424')            # 42001 goes on answering
    run = run_sh(box, 'restart', '--no-docker')
    assert process.wait(timeout=10) == 0 and note.read_text().strip() == 'stopped-by-its-own-signal'
    assert run.returncode == 1 and run.commands(ENGINE) == [] and container_calls(run) == [], run.output
    assert 'stopped.' in run.output and 'trader_service (port 42001)' in run.output
    assert 'a second set was not started' in run.output


@pytest.mark.parametrize('where', ['--hybrid', '--no-docker'])
def test_a_host_start_beside_a_launcher_whose_services_do_not_answer_yet_installs_nothing(box, running_launcher, where):
    """A launcher still waiting for its gateway: no service port answers. The engine would
    refuse the second start by the lock - after run.sh had synced the packages, or under
    --yes run an installer. Asked first."""
    process, _ = running_launcher
    (box.bin / 'uv').unlink()
    box._executable(box.bin / 'curl', box._recorder('curl'))
    run = run_sh(box, where, '--yes')
    assert run.returncode == 1 and run.calls == [], run.output
    assert f'their launcher is PID {process.pid}' in run.output and 'a second set was not started' in run.output
    assert './run.sh stop' in run.output and './run.sh restart --hybrid' in run.output
    assert process.poll() is None


@pytest.mark.parametrize('command', [('start',), ('restart',)])
def test_the_docker_stack_is_not_started_beside_services_running_on_this_machine(box, running_launcher, command):
    process, _ = running_launcher
    run = run_sh(box, *command)
    assert run.returncode == 1 and container_calls(run) == [], run.output
    assert f'their launcher is PID {process.pid}' in run.output and './run.sh stop' in run.output
    assert process.poll() is None


@pytest.mark.parametrize('command', [('start',), ('restart',)])
def test_without_docker_or_podman_the_docker_way_says_what_the_choices_are(box, command):
    (box.bin / 'docker').unlink()
    (box.bin / 'podman').unlink()
    run = run_sh(box, *command)
    assert run.returncode == 1 and run.commands('docker.sh') == [], run.output
    for said in ('neither docker nor podman is installed', 'https://docker.com/products/docker-desktop',
                 './run.sh --no-docker', './run.sh doctor'):
        assert said in run.output, (said, run.output)


# ── inside the MMR container ─────────────────────────────────────────────────────────────────
@pytest.mark.parametrize('argv', [('start',), ('start', '--hybrid'), ('--no-docker',), ('restart',), ('stop',),
                                  ('logs',), ('shell',)], ids=lambda argv: ' '.join(argv) or '(nothing)')
def test_inside_the_container_nothing_is_started_or_stopped_and_mmr_is_named(box, argv):
    engine_recorder(box)
    (box.home / '.mmr_env').write_text('export TRADING_MODE="paper"\n')
    box.close_ports()                                    # the container's services answer
    run = run_sh(box, *argv)
    assert run.returncode == 1, run.output
    assert run.commands(ENGINE) == [] and container_calls(run) == [] and run.launches() == {}
    assert 'this is the MMR container' in run.output and 'the CLI:  mmr ' in run.output
    assert 'nothing was started' in run.output


# ── doctor ───────────────────────────────────────────────────────────────────────────────────
def _verdicts(output):
    """'./run.sh --hybrid' -> 'yes' | 'NO' | 'skipped', from doctor's last block."""
    block = output.split('Can it start?')[1]
    found = {}
    for line in block.splitlines():
        match = re.match(r'\s+(yes|NO|skipped)\s+(\./run\.sh(?: start| --[a-z-]+))\s', line)
        if match:
            found[match.group(2)] = match.group(1)
    return found


def test_doctor_with_everything_there_says_every_way_can_start_and_changes_nothing(box):
    before = sorted(str(path) for path in box.home.rglob('*'))
    run = run_sh(box, 'doctor')
    assert run.returncode == 0, run.output
    assert _verdicts(run.output) == {'./run.sh start': 'yes', './run.sh --hybrid': 'yes', './run.sh --no-docker': 'yes'}
    assert sorted(str(path) for path in box.home.rglob('*')) == before
    # It asks; it starts, builds and installs nothing.
    assert {tuple(call['argv'][:2]) for call in run.calls if call['cmd'] in ('docker', 'podman')} <= {
        ('info',), ('compose', 'version')}
    assert {tuple(call['argv'][:2]) for call in run.calls if call['cmd'] == 'uv'} <= {('--version',), ('python', 'find')}
    assert run.commands('docker.sh') == [] and run.launches() == {}


MISSING = [
    # what is taken away, the way asked for -> status, what must be said, the verdicts
    ('uv', (), 0, 'uv is not installed', {'./run.sh start': 'yes', './run.sh --hybrid': 'NO', './run.sh --no-docker': 'NO'}),
    ('uv', ('--hybrid',), 1, 'curl -LsSf https://astral.sh/uv/install.sh | sh', None),
    ('uv', ('--no-docker',), 1, 'uv is not installed', None),
    ('runtime', (), 1, 'neither docker nor podman', {'./run.sh start': 'NO', './run.sh --hybrid': 'yes', './run.sh --no-docker': 'yes'}),
    ('runtime', ('--hybrid',), 0, 'https://docker.com/products/docker-desktop', None),
    ('runtime', ('--no-docker',), 0, 'not looked at: --no-docker never calls docker or podman', None),
    ('gateway', (), 0, 'nothing listening on 127.0.0.1:7497', {'./run.sh start': 'yes', './run.sh --hybrid': 'yes', './run.sh --no-docker': 'NO'}),
    ('gateway', ('--no-docker',), 1, 'start TWS or IB Gateway with its API enabled', None),
    ('gateway and runtime', ('--hybrid',), 1, 'neither docker nor podman is installed to run one', None),
    ('configuration', ('--hybrid',), 0, 'the first start creates it', None),
]


@pytest.mark.parametrize('missing, where, status, said, verdicts', MISSING,
                         ids=[f'{missing} missing, doctor {" ".join(where)}'.strip() for missing, where, *_ in MISSING])
def test_doctor_names_what_is_missing_and_fails_only_when_the_way_asked_for_cannot_start(box, missing, where, status, said, verdicts):
    if 'uv' in missing:
        (box.bin / 'uv').unlink()
    if 'runtime' in missing:
        (box.bin / 'docker').unlink()
        (box.bin / 'podman').unlink()
    if 'gateway' in missing:
        box.close_ports(*SERVICE_PORTS, '7424', '7497')
    if 'configuration' in missing:
        shutil.rmtree(box.config_dir)
    run = run_sh(box, 'doctor', *where)
    assert said in run.output, run.output
    assert run.returncode == status, run.output
    if verdicts is not None:
        assert _verdicts(run.output) == verdicts, run.output
    if 'configuration' in missing:
        assert not box.config_dir.exists(), 'doctor changes nothing'


def _docker_without_compose(box):
    """A docker that answers and has no compose command."""
    box._executable(box.bin / 'docker', '#!/bin/sh\ncase "$1" in info) exit 0 ;; esac\nexit 1\n')
    (box.bin / 'podman').unlink()


MORE_MISSING = [
    # staged by, the way asked for -> status, what must be said, the verdicts
    ('compose', (), 1, 'docker has no compose command', {'./run.sh start': 'NO', './run.sh --hybrid': 'yes', './run.sh --no-docker': 'yes'}),
    ('compose', ('--hybrid',), 0, 'install the compose plugin', None),
    ('compose and gateway', ('--hybrid',), 1, 'docker has no compose command to start one', None),
    ('trader.yaml', (), 0, 'trader.yaml is not there', {'./run.sh start': 'yes', './run.sh --hybrid': 'NO', './run.sh --no-docker': 'NO'}),
    ('trader.yaml', ('--hybrid',), 1, './run.sh setup', None),
    ('trader.yaml', ('--no-docker',), 1, 'does not exist', None),
    ('launcher', (), 1, "MMR's services are already running on this machine (launcher PID",
     {'./run.sh start': 'NO', './run.sh --hybrid': 'NO', './run.sh --no-docker': 'NO'}),
]


@pytest.mark.parametrize('missing, where, status, said, verdicts', MORE_MISSING,
                         ids=[f'{missing}, doctor {" ".join(where)}'.strip() for missing, where, *_ in MORE_MISSING])
def test_doctor_names_a_missing_compose_a_missing_file_and_a_launcher_that_is_running(box, tmp_path, missing, where, status, said, verdicts):
    with contextlib.ExitStack() as stack:
        if 'compose' in missing:
            _docker_without_compose(box)
        if 'gateway' in missing:
            box.close_ports(*SERVICE_PORTS, '7424', '7497')
        if 'trader.yaml' in missing:
            box.trader_yaml.unlink()
        if 'launcher' in missing:
            stack.enter_context(a_running_launcher(box, tmp_path))
        run = run_sh(box, 'doctor', *where)
    assert said in run.output, run.output
    assert run.returncode == status, run.output
    if verdicts is not None:
        assert _verdicts(run.output) == verdicts, run.output


# The marker ./docker.sh leaves beside the host-side databases once the Docker stack has run
# here (trader/data/duckdb_store.py: SHADOWED_DB_MARKER). Beside it every service started on
# this machine refuses its database - and crash-loops into the launcher's circuit breaker.
MARKER = '.db_in_container_volume'
SHADOWED = [
    # the way asked for, MMR_ALLOW_HOST_DB -> status, the verdicts
    ((), None, 0, {'./run.sh start': 'yes', './run.sh --hybrid': 'NO', './run.sh --no-docker': 'NO'}),
    (('--hybrid',), None, 1, None),
    (('--no-docker',), None, 1, None),
    (('--hybrid',), '0', 1, None),
    ((), '1', 0, {'./run.sh start': 'yes', './run.sh --hybrid': 'yes', './run.sh --no-docker': 'yes'}),
    (('--hybrid',), '1', 0, None),
    (('--no-docker',), '1', 0, None),
]


@pytest.mark.parametrize('where_the_databases_are', ['the default directory', 'the directory trader.yaml names'])
@pytest.mark.parametrize('where, allow, status, verdicts', SHADOWED,
                         ids=[f'doctor {" ".join(where)}, MMR_ALLOW_HOST_DB {allow}' for where, allow, *_ in SHADOWED])
def test_doctor_names_the_docker_volume_marker_that_stops_every_service_started_here(box, where, allow, status, verdicts, where_the_databases_are):
    assert MARKER == __import__('trader.data.duckdb_store', fromlist=['x']).SHADOWED_DB_MARKER
    if where_the_databases_are == 'the default directory':
        data = box.home / '.local' / 'share' / 'mmr' / 'data'
    else:
        data = box.home / 'elsewhere' / 'db'
        with open(box.trader_yaml, 'a') as file:
            file.write('duckdb_path: ~/elsewhere/db/mmr.duckdb\nhistory_duckdb_path: ~/elsewhere/db/mmr_history.duckdb\n')
    data.mkdir(parents=True)
    (data / MARKER).write_text('the live databases are in the container volume\n')
    run = run_sh(box, 'doctor', *where, env={} if allow is None else {'MMR_ALLOW_HOST_DB': allow})
    assert run.returncode == status, run.output
    assert str(data / MARKER) in run.output and 'MMR_ALLOW_HOST_DB=1' in run.output, run.output
    if allow != '1':
        assert 'refuses its database' in run.output and 'delete the marker' in run.output, run.output
    if verdicts is not None:
        assert _verdicts(run.output) == verdicts, run.output
    assert (data / MARKER).exists(), 'doctor changes nothing'


STARTS_ON_THE_HOST = [('--hybrid',), ('--no-docker',), ('start', '--hybrid'), ('restart', '--hybrid'), ('restart', '--no-docker')]


@pytest.mark.parametrize('argv', STARTS_ON_THE_HOST, ids=[' '.join(argv) for argv in STARTS_ON_THE_HOST])
def test_a_host_start_beside_the_docker_volume_marker_is_refused_before_anything_is_touched(box, argv):
    """The owner's choice of 2026-12-21 ("up to you"): beside the marker the services would only
    refuse their database, so the start is refused first - nothing installed, stopped or taken down."""
    engine_recorder(box)
    data = box.home / '.local' / 'share' / 'mmr' / 'data'
    data.mkdir(parents=True)
    (data / MARKER).write_text('the live databases are in the container volume\n')
    run = run_sh(box, *argv)
    assert run.returncode == 1, run.output
    assert str(data / MARKER) in run.output and 'MMR_ALLOW_HOST_DB=1' in run.output and 'delete the marker' in run.output, run.output
    assert handed(run, ENGINE) == [] and container_calls(run) == [] and run.commands('uv') == [], run.calls
    assert (data / MARKER).exists()


@pytest.mark.parametrize('argv', STARTS_ON_THE_HOST, ids=[' '.join(argv) for argv in STARTS_ON_THE_HOST])
def test_with_the_override_or_with_no_marker_the_host_start_goes_on(box, argv):
    engine_recorder(box)
    data = box.home / '.local' / 'share' / 'mmr' / 'data'
    data.mkdir(parents=True)
    # (The sandbox's record of calls runs on from one run to the next: the counts are running totals.)
    assert len(handed(run_sh(box, *argv), ENGINE)) == 1                                # no marker: started
    (data / MARKER).write_text('the live databases are in the container volume\n')
    assert len(handed(run_sh(box, *argv, env={'MMR_ALLOW_HOST_DB': '1'}), ENGINE)) == 2  # the operator's override: started
    refused = run_sh(box, *argv, env={'MMR_ALLOW_HOST_DB': '0'})
    assert refused.returncode == 1 and len(handed(refused, ENGINE)) == 2               # anything but 1: refused


def test_doctor_with_no_marker_says_so(box):
    run = run_sh(box, 'doctor', '--hybrid')
    assert run.returncode == 0 and 'no Docker-volume marker' in run.output, run.output


def test_doctor_inside_the_container_says_no_way_can_start(box):
    (box.home / '.mmr_env').write_text('export TRADING_MODE="paper"\n')
    run = run_sh(box, 'doctor')
    assert run.returncode == 1 and 'this is the MMR container' in run.output, run.output


# ── the dependency: uv ───────────────────────────────────────────────────────────────────────
@pytest.mark.parametrize('where', ['--hybrid', '--no-docker'])
def test_without_uv_nothing_is_installed_unasked_and_nothing_is_started(box, where):
    engine_recorder(box)
    (box.bin / 'uv').unlink()
    box._executable(box.bin / 'curl', box._recorder('curl'))
    box._executable(box.bin / 'sh', box._recorder('sh'))
    run = run_sh(box, where)                             # stdin is a pipe: not a terminal
    assert run.returncode == 1, run.output
    # Its own look at the service ports (a refusal comes before any dependency), and then:
    assert [call['cmd'] for call in run.calls] == ['nc'] * len(SERVICE_PORTS), 'no installer, no engine'
    for said in ('uv is not installed', 'curl -LsSf https://astral.sh/uv/install.sh | sh', 'brew install uv',
                 'Nothing was installed', '--yes'):
        assert said in run.output, (said, run.output)


def test_yes_runs_the_official_installer_and_says_so(box):
    engine_recorder(box)
    (box.bin / 'uv').unlink()
    box._executable(box.bin / 'curl', box._recorder('curl'))
    box._executable(box.bin / 'sh', box._recorder('sh'))
    run = run_sh(box, '--no-docker', '--yes')
    assert handed(run, 'curl') == [['-LsSf', 'https://astral.sh/uv/install.sh']] and handed(run, 'sh') == [[]]
    assert '--yes: running the official installer' in run.output
    # The stand-in installed nothing, so uv is still missing: say so, start nothing.
    assert run.returncode == 1 and run.commands(ENGINE) == [], run.output
    assert 'uv is still not to be found' in run.output


# ── stop and status ──────────────────────────────────────────────────────────────────────────
@pytest.fixture
def running_launcher(box, tmp_path):
    """The services' launcher, running on this machine (see ``a_running_launcher``)."""
    with a_running_launcher(box, tmp_path) as (process, note):
        yield process, note


@pytest.mark.parametrize('where', ['--hybrid', '--no-docker'])
def test_stop_ends_the_services_by_the_launchers_own_signal(box, running_launcher, where):
    process, note = running_launcher
    run = run_sh(box, 'stop', where)
    assert run.returncode == 0, run.output
    assert process.wait(timeout=10) == 0 and note.read_text().strip() == 'stopped-by-its-own-signal'
    assert f'PID {process.pid}' in run.output and 'stopped.' in run.output
    assert container_calls(run) == []
    assert ('IB Gateway container is left as it is' in run.output) == (where == '--hybrid')


ENGINE_THAT_SAYS_WHAT_IT_FOUND = '''#!/bin/sh
# What had become of the running launcher when the engine was handed over to.
cat {note} > {found} 2>/dev/null || echo still-running > {found}
exec {recorder}
'''


@pytest.mark.parametrize('where, handed_over', [('--hybrid', ['-g']), ('--no-docker', ['--no-docker', '-g'])])
def test_restart_ends_the_running_launcher_by_its_own_signal_before_the_engine_is_handed_g(box, tmp_path, running_launcher, where, handed_over):
    """The engine's -g stops leftover SERVICES; a launcher that is still running would
    restart each of them (its supervisors) and then stand beside the new one."""
    process, note = running_launcher
    found = tmp_path / 'what-the-engine-found'
    recorder = box._recorder(ENGINE).split('exec ', 1)[1].strip()
    box._executable(box.launcher, ENGINE_THAT_SAYS_WHAT_IT_FOUND.format(note=note, found=found, recorder=recorder))
    run = run_sh(box, 'restart', where)
    assert run.returncode == 0, run.output
    assert process.wait(timeout=10) == 0 and note.read_text().strip() == 'stopped-by-its-own-signal'
    assert handed(run, ENGINE) == [handed_over]
    assert found.read_text().strip() == 'stopped-by-its-own-signal', 'the engine was handed over to before the launcher had ended'
    assert f'PID {process.pid}' in run.output and 'stopped.' in run.output


# ── a restart starts what its own command line says; it never changes what runs unasked ─────
WHERES = [('--hybrid', ['-g']), ('--no-docker', ['--no-docker', '-g'])]


def _nothing_was_touched(run, process):
    assert run.returncode == 1, run.output
    assert run.commands(ENGINE) == [] and container_calls(run) == [] and run.commands('uv') == [], run.output
    assert process.poll() is None, 'the running launcher was ended'
    assert 'nothing was stopped and nothing was started' in run.output


@pytest.mark.parametrize('where', ['--hybrid', '--no-docker'])
def test_a_restart_with_no_flag_beside_live_services_is_refused_and_names_both_modes(box, tmp_path, where):
    """It ended the live launcher and started paper: the engine's default with no flag."""
    engine_recorder(box)
    with a_running_launcher(box, tmp_path, mode='live') as (process, note):
        run = run_sh(box, 'restart', where)
        _nothing_was_touched(run, process)
        assert 'Running now:   live' in run.output and 'This restart:  paper' in run.output
        for typed in ('--live', '--paper'):
            assert f'./run.sh restart {where} {typed}\n' in run.output


@pytest.mark.parametrize('typed', ['--live', '--paper'])
@pytest.mark.parametrize('where, handed_over', WHERES)
def test_a_restart_that_names_the_mode_goes_ahead(box, tmp_path, where, handed_over, typed):
    engine_recorder(box)
    with a_running_launcher(box, tmp_path, mode='live') as (process, note):
        run = run_sh(box, 'restart', where, typed)
        assert run.returncode == 0 and handed(run, ENGINE) == [handed_over + [typed]], run.output
        assert note.read_text().strip() == 'stopped-by-its-own-signal'


def test_a_launcher_that_does_not_say_its_mode_is_not_taken_for_paper(box, tmp_path):
    """One started before the lock said it: it may be live."""
    engine_recorder(box)
    with a_running_launcher(box, tmp_path, mode=None) as (process, note):
        run = run_sh(box, 'restart', '--hybrid')
        _nothing_was_touched(run, process)
        assert 'do not say whether they are paper or live' in run.output
        run = run_sh(box, 'restart', '--hybrid', '--live')
        assert run.returncode == 0 and handed(run, ENGINE) == [['-g', '--live']], run.output
        assert 'does not say which trader.yaml it was started with; this restart uses' in run.output


@pytest.mark.parametrize('typed', [(), ('--paper',)])
def test_a_restart_does_not_drop_the_configuration_file_of_the_running_services(box, tmp_path, typed):
    other = '/srv/My Disk/trader.yaml'
    engine_recorder(box)
    with a_running_launcher(box, tmp_path, config=other) as (process, note):
        run = run_sh(box, 'restart', '--hybrid', *typed)
        _nothing_was_touched(run, process)
        assert other in run.output and str(box.trader_yaml) in run.output
        again = ' '.join(['./run.sh restart --hybrid', *typed, '--config /srv/My\\ Disk/trader.yaml'])
        assert again + '\n' in run.output
        run = run_sh(box, 'restart', '--hybrid', *typed, '--config', other)
        assert run.returncode == 0 and handed(run, ENGINE) == [['-g', *typed, '--config', other]], run.output


def test_a_live_restart_on_another_file_is_told_both_at_once(box, tmp_path):
    with a_running_launcher(box, tmp_path, mode='live', config='/srv/live.yaml') as (process, note):
        engine_recorder(box)
        run = run_sh(box, 'restart', '--no-docker')
        _nothing_was_touched(run, process)
        assert './run.sh restart --no-docker --live --config /srv/live.yaml\n' in run.output


def test_a_lock_left_behind_chooses_nothing(box):
    """No launcher runs and no service answers: the restart is a start, and a start is paper.
    What the lock of a launcher that is gone says is not what this one runs."""
    engine_recorder(box)
    box.launcher_lock.parent.mkdir(parents=True, exist_ok=True)
    box.launcher_lock.write_text('999999999 host\nmode=live\nconfig=/srv/live.yaml\n')
    run = run_sh(box, 'restart', '--hybrid')
    assert run.returncode == 0 and handed(run, ENGINE) == [['-g']], run.output


def test_services_whose_launcher_is_gone_are_not_restarted_as_paper_unasked(box):
    """A launcher that was killed leaves its services running, live perhaps; the engine's -g
    would end them and start paper."""
    engine_recorder(box)
    box.close_ports('42003', '42005', '7424')            # 42001 answers, no launcher runs here
    run = run_sh(box, 'restart', '--hybrid')
    assert run.returncode == 1 and run.commands(ENGINE) == [] and container_calls(run) == [], run.output
    assert 'do not say whether they are paper or live' in run.output
    run = run_sh(box, 'restart', '--hybrid', '--paper')
    assert run.returncode == 0 and handed(run, ENGINE) == [['-g', '--paper']], run.output


def test_the_advice_beside_a_live_launcher_is_a_live_restart(box, tmp_path):
    with a_running_launcher(box, tmp_path, mode='live', config='/srv/live.yaml'):
        for command in (box.app / 'run.sh', box.launcher):
            run = box.run(command, *(['--hybrid'] if command.name == 'run.sh' else []))
            assert run.returncode == 1, run.output
            assert './run.sh restart --hybrid --live --config /srv/live.yaml ' in run.output, run.output


@pytest.mark.parametrize('command', [('restart', '--hybrid'), ('restart', '--no-docker'), ('stop',), ('stop', '--hybrid')],
                         ids=lambda command: ' '.join(command))
def test_a_launcher_that_does_not_end_is_said_and_nothing_is_started_beside_it(box, tmp_path, command):
    engine_recorder(box)
    with a_running_launcher(box, tmp_path, stops=False) as (process, note):
        run = run_sh(box, *command)
        assert run.returncode == 1, run.output
        assert note.read_text().strip() == 'asked-to-stop' and process.poll() is None
        assert run.commands(ENGINE) == [] and container_calls(run) == []
        assert f'the launcher (PID {process.pid}) has not ended after' in run.output and './run.sh status' in run.output


def test_status_names_the_running_launcher_and_what_answers(box, running_launcher):
    process, _ = running_launcher
    box.close_ports('42003', '7424')
    run = run_sh(box, 'status', '--no-docker')
    assert run.returncode == 0, run.output
    for said in (f'running here, PID {process.pid}', '42001  trader_service: answering', '42003  data_service: closed',
                 '42005  strategy_service: answering', 'answering on 127.0.0.1:7497 (paper port)',
                 'not looked at (--no-docker never calls docker or podman)'):
        assert said in run.output, (said, run.output)
    assert process.poll() is None, 'status stops nothing'


#: what is typed, the .env beside run.sh, trader.yaml's ports -> the port looked at, and how it is labelled
GATEWAY_ROW = [
    (('status',), None, '7497', '(paper port)'),
    (('status',), 'TWS_USERID=someone\nTRADING_MODE=paper\n', '7497', '(paper port; .env says TRADING_MODE=paper)'),
    (('status',), 'TRADING_MODE=live\n', '7496', '(live port; .env says TRADING_MODE=live)'),
    (('status',), 'TRADING_MODE=paper\nTRADING_MODE= Live\n', '7496', '(live port; .env says TRADING_MODE=live)'),
    (('status',), 'TRADING_MODE=both\n', '7497', '(paper port)'),
    (('doctor',), 'TRADING_MODE=live\n', '7496', '(live port; .env says TRADING_MODE=live)'),
    (('status', '--paper'), 'TRADING_MODE=live\n', '7497', '(paper port)'),             # a typed flag is what was asked
    (('status', '--hybrid'), 'TRADING_MODE=live\n', '7497', '(paper port)'),            # a host start's default is paper
    (('status', '--hybrid', '--live'), None, '7496', '(live port)'),
    (('status', '--no-docker'), 'TRADING_MODE=live\n', '4002', '(paper port)'),         # the user's own gateway: trader.yaml
    (('status', '--no-docker', '--live'), None, '4001', '(live port)'),
    (('doctor', '--no-docker', '--live'), None, '4001', '(live port)'),
]


@pytest.mark.parametrize('answers', [True, False], ids=['answering', 'nothing listening'])
@pytest.mark.parametrize('argv, env_file, port, label', GATEWAY_ROW,
                         ids=[f'{" ".join(argv)}, .env {(env or "absent").strip().splitlines()[-1]}' for argv, env, _, _ in GATEWAY_ROW])
def test_the_gateway_row_looks_at_the_port_of_the_mode_that_would_run(box, argv, env_file, port, label, answers):
    """For the Docker stack that mode is .env's: on a LIVE stack the row once said 'nothing
    listening on 127.0.0.1:7497 (paper port)' beside two healthy containers."""
    box.trader_yaml.write_text('trading_mode: paper\nib_server_address: 127.0.0.1\nib_paper_account: DU111\n'
                               'ib_live_account: U999\nib_paper_port: 4002\nib_live_port: 4001\n')
    if env_file is not None:
        (box.app / '.env').write_text(env_file)
    every_gateway_port = {'7497', '7496', '4002', '4001'}
    box.close_ports(*SERVICE_PORTS, '7424', *(every_gateway_port - {port} if answers else {port}))
    run = run_sh(box, *argv)
    finding = 'answering on' if answers else 'nothing listening on'
    assert f'{finding} 127.0.0.1:{port} {label}' in run.output, run.output


def test_doctor_on_a_live_docker_stack_judges_the_host_modes_on_the_port_they_would_look_at(box):
    """.env says live: the Docker stack's gateway is on 7496, and the row says so. A start on
    this machine with no --live is a PAPER start and looks at 7497 - that is the port the
    verdicts of the two host modes are about, and it has a row of its own."""
    (box.app / '.env').write_text('TRADING_MODE=live\n')
    (box.bin / 'docker').unlink()
    (box.bin / 'podman').unlink()
    box.close_ports(*SERVICE_PORTS, '7424', '7497')      # the live stack's 7496 answers; nothing on the paper port
    run = run_sh(box, 'doctor')
    assert 'answering on 127.0.0.1:7496 (live port; .env says TRADING_MODE=live)' in run.output, run.output
    assert 'nothing listening on 127.0.0.1:7497 (paper port: where --hybrid / --no-docker look without --live)' in run.output
    assert _verdicts(run.output) == {'./run.sh start': 'NO', './run.sh --hybrid': 'NO', './run.sh --no-docker': 'NO'}, run.output
    assert 'nothing is listening on 127.0.0.1:7497' in run.output.split('Can it start?')[1]
    # ... and the other way round: only the paper port answers.
    box.close_ports(*SERVICE_PORTS, '7424', '7496')
    run = run_sh(box, 'doctor')
    assert 'nothing listening on 127.0.0.1:7496 (live port; .env says TRADING_MODE=live)' in run.output, run.output
    assert 'answering on 127.0.0.1:7497 (paper port: where --hybrid / --no-docker look without --live)' in run.output
    assert _verdicts(run.output) == {'./run.sh start': 'NO', './run.sh --hybrid': 'yes', './run.sh --no-docker': 'yes'}, run.output


def test_a_lock_that_is_not_a_running_launcher_here_is_not_believed(box, running_launcher):
    """The run directory is shared with the MMR container, whose launcher is PID 1 in there:
    a lock written in another place, by a process that has ended, or naming a process that is
    not the launcher is nobody to stop."""
    process, _ = running_launcher
    lock = box.launcher_lock
    for text in (f'{process.pid} container\n', f'{os.getpid()} host\n', '1 container\n', '999999999 host\n', 'soon host\n', ''):
        lock.write_text(text)
        run = run_sh(box, 'stop', '--no-docker')
        assert run.returncode == 0 and 'nothing to stop' in run.output, (text, run.output)
        assert process.poll() is None, text


@pytest.mark.parametrize('where', ['--hybrid', '--no-docker'])
def test_stop_with_no_launcher_here_says_when_services_answer_all_the_same(box, where):
    """The Docker stack's services, or ones started before the launcher kept a lock: not
    this command's to stop, and the reader is told whose they are."""
    box.close_ports('42003', '7424')
    run = run_sh(box, 'stop', where)
    assert run.returncode == 0 and container_calls(run) == [], run.output
    assert 'nothing to stop' in run.output
    assert "MMR's services answer on this machine all the same (trader_service (port 42001), strategy_service (port 42005))" in run.output
    assert './run.sh stop, with no option' in run.output and 'Ctrl-C' in run.output


def test_stop_with_nothing_running_says_so_and_stops_nothing(box):
    run = run_sh(box, 'stop')                            # the recorder `docker` answers nothing: no runtime
    assert run.returncode == 0 and 'Nothing to stop' in run.output, run.output
    assert run.commands('docker.sh') == []


def test_stop_takes_the_docker_stack_down_when_there_is_one(box):
    box._executable(box.bin / 'docker', '#!/bin/sh\ncase "$1" in ps) echo 0123abcd ;; esac\nexit 0\n')
    run = run_sh(box, 'stop')
    assert run.returncode == 0 and handed(run, 'docker.sh') == [['-d']], run.output


# ── the help is the parser's, and the parser's is the help ───────────────────────────────────
def _parser_words():
    """Every word a case arm of run.sh's parser accepts (its two catch-alls left out)."""
    text = RUN_SH.read_text()
    block = text.split('# ── parser ──')[1].split('# ── end parser ──')[0]
    words = set()
    for arm in re.findall(r'^ {8}([^\s()]+)\)$', block, re.M):
        if arm not in ('-*', '*'):
            words.update(arm.split('|'))
    return words


def _help_words(output):
    """Every command and option the help lists: the first word(s) of each line indented by
    exactly two spaces under Commands: and Options:, and the options under 'Where MMR runs'."""
    words, section = set(), ''
    for line in output.splitlines():
        if line and not line.startswith(' '):
            section = line
            continue
        match = re.match(r'  (\S.*?)(?:  |$)', line)
        if not match or line.startswith('   '):
            continue
        entry = match.group(1)
        if section.startswith('Commands:'):
            words.add(entry.split()[0])
        elif section.startswith(('Options:', 'Where MMR runs')):
            words.update(word for word in re.split(r'[ ,]+', entry) if word.startswith('-'))
    return words


def test_help_names_every_command_and_option_the_parser_accepts_and_nothing_else():
    accepted = _parser_words()
    assert {'start', 'stop', 'restart', 'status', 'cli', 'setup', 'doctor', 'logs', 'shell', 'backup', 'sync', 'help',
            '--no-docker', '--hybrid', '--paper', '--live', '--config', '--news', '--yes', '-h', '--help'} == accepted
    for argv in (['--help'], ['-h'], ['help'], ['--hybrid', '--help']):
        result = subprocess.run([BASH, str(RUN_SH), *argv], capture_output=True, text=True, env={'PATH': '/usr/bin:/bin', 'HOME': '/nonexistent'})
        assert result.returncode == 0 and result.stderr == '', result.stderr
        assert _help_words(result.stdout) == accepted, sorted(_help_words(result.stdout) ^ accepted)
    examples = result.stdout.split('Examples:')[1].split('\n\n')[0].strip('\n').splitlines()
    assert 3 <= len(examples) <= 4 and all(line.startswith('  ./run.sh') for line in examples), examples
    # One line for each command and option: no continuation lines under them.
    listed = result.stdout.split('Where MMR runs')[1].split('Examples:')[0]
    assert not [line for line in listed.splitlines() if line.startswith('   ')], 'an explanation ran over its line'
    # The short usage (what an unknown word prints) names the same commands and options.
    short = subprocess.run([BASH, str(RUN_SH), '--nonsense'], capture_output=True, text=True, env={'PATH': '/usr/bin:/bin', 'HOME': '/nonexistent'})
    named = set(re.findall(r'(?<![\w-])(--?[a-z][a-z-]*|[a-z]+)(?![\w-])', short.stderr.split('usage: ./run.sh', 1)[1].split('./run.sh --help')[0]))
    assert accepted - {'-h', '--help'} <= named, sorted(accepted - named)


def test_every_run_sh_command_the_scripts_name_is_one_run_sh_accepts():
    """The engine and docker.sh tell the operator what to type next; run.sh's own messages
    do. A command or an option that run.sh would answer with its short usage is a dead end."""
    accepted = _parser_words()
    for script in ('scripts/start_services.sh', 'docker.sh', 'run.sh'):
        text = (REPO / script).read_text()
        named = re.findall(r'\./run\.sh((?: +(?:--?[a-z][a-z-]*|[a-z]+)\b(?![./]))*)', text)
        assert named, script
        for words in named:
            for word in words.split():
                if word.startswith('-') or word in accepted:
                    assert word in accepted, (script, word, words)
                else:
                    break                       # prose after the command
    engine = (REPO / 'scripts' / 'start_services.sh').read_text()
    for command in ('./run.sh setup', './run.sh cli', './run.sh restart --hybrid', './run.sh --hybrid', './run.sh --no-docker',
                    './run.sh stop', './run.sh status'):
        assert command in engine, command


UNKNOWN = [
    (('--nonsense',), 'unknown option: --nonsense'),
    (('-x',), 'unknown option: -x'),
    (('begin',), 'unknown command: begin'),
    (('--docker',), 'unknown option: --docker'),
    (('start', 'now'), 'start takes no argument: now'),
    (('backup', 'one', 'two'), 'backup takes one name at most'),
    (('--config',), '--config needs the path of a trader.yaml'),
    (('--hybrid', '--no-docker'), 'pick one'),
    (('--no-docker', '--hybrid'), 'pick one'),
    (('--no-docker', '--news'), '--news starts the news scraper\'s containers'),
]


@pytest.mark.parametrize('argv, said', UNKNOWN, ids=[' '.join(argv) for argv, _ in UNKNOWN])
def test_a_command_line_it_does_not_understand_prints_a_short_usage_and_exits_2(box, argv, said):
    engine_recorder(box)
    run = run_sh(box, *argv)
    assert run.returncode == 2, run.output
    assert said in run.output and 'usage: ./run.sh' in run.output and './run.sh --help' in run.output
    assert len(run.output.splitlines()) <= 6, 'a short usage, not the whole help'
    assert run.commands(ENGINE) == [] and container_calls(run) == [] and run.launches() == {}


def test_run_sh_parses_under_the_shells_it_has_to_run_under():
    shells = {BASH, *(path for path in ('/opt/homebrew/bin/bash', '/usr/local/bin/bash') if os.access(path, os.X_OK))}
    for shell in shells:
        result = subprocess.run([shell, '-n', str(RUN_SH)], capture_output=True, text=True)
        assert result.returncode == 0, (shell, result.stderr)
    assert os.access(RUN_SH, os.X_OK), 'run.sh is run as ./run.sh'
    assert 'eval' not in re.sub(r'#.*', '', RUN_SH.read_text())
