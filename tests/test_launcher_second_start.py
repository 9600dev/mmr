"""start_services.sh refuses a second start beside services that are already running in its place.

WHY

    A second launcher started by hand beside a running one - in a second terminal on the
    host, or from a shell inside the MMR container, where the entrypoint's launcher is always
    running - started a second set of services. They fought the first for the RPC ports and
    the IB client ids, the launcher rewrote trader.yaml's mode line to ITS mode (with no
    flag: paper, into the file of a live stack), and both launchers shared one run directory
    (pidfiles, the shutdown flag).

WHAT IS STATED

    1. A launcher that goes on to start services says so in the run directory: the lock
       `start_mmr.lock` holds "<its pid> <host|container>", and under it the mode and the
       trader.yaml it runs with, written before the wait for the gateway.
    2. A start that finds the lock of a launcher running in its own place is refused: status
       1, nothing called, nothing asked, no file changed (the mode line least of all), and
       the output names the PID and what to type instead. In the container that is `mmr`.
    3. --cli and --setup start no service and are not refused. On the host -g is the operator
       asking for the teardown and is not refused; in the container -g tears nothing down,
       so it is. One -g on the host is refused too: one that names no mode beside a launcher
       not known to run paper (it would start paper in its place), or names no --config
       beside one that runs another file.
    4. A lock is believed only when it was written in this place, names a process that is
       alive and is not this one, and that process's command line names the launcher. Anything
       else - the container's lock seen from the host (they share the run directory), a
       launcher that was killed, a PID since given to another program, a damaged file - stops
       no start: a start refused in error is a stack that stays down.

HOW

    The repository's start_services.sh, whole, in the sandbox of tests/launch_mode_sandbox.py.
    "A launcher that is running" is a real process whose command line names start_services.sh
    (``a_running_launcher``); no service, docker or network is touched.
"""
import os
import re
import shlex

import pytest

from launch_mode_sandbox import (AVAILABLE, BASH, SERVICES, Sandbox, a_running_launcher, processes_can_be_told_apart,
                                 services_are_up)

pytestmark = pytest.mark.skipif(not AVAILABLE, reason='bash scripts')

LIVE_STACK = 'trading_mode: live'


@pytest.fixture
def box(tmp_path):
    sandbox = Sandbox(tmp_path)
    sandbox.write_yaml(LIVE_STACK)          # the running stack is LIVE; a bare second start would write paper
    sandbox.write_yaml(LIVE_STACK, sandbox.root / 'other.yaml')
    return sandbox


def everything_under(directory):
    return {str(path): (path.read_bytes() if path.is_file() else None) for path in sorted(directory.rglob('*'))}


class TestASecondStartIsRefused:
    @pytest.mark.parametrize('flags', [(), ('--paper',), ('--live',), ('--no-docker',), ('--config', 'other.yaml'),
                                       ('--news',)], ids=lambda flags: ' '.join(flags) or 'no flag')
    def test_on_the_host_nothing_is_called_asked_or_written(self, box, tmp_path, flags):
        with a_running_launcher(box, tmp_path) as (process, _):
            before = everything_under(box.home), (box.root / 'other.yaml').read_text()
            run = box.run(box.launcher, *flags)
            assert run.returncode == 1, run.output
            assert run.calls == [], 'no probe, no runtime, no service'
            assert (everything_under(box.home), (box.root / 'other.yaml').read_text()) == before
            assert f'already being run here by another launcher (PID {process.pid})' in run.output
            assert 'A second set was NOT started' in run.output
            for command in ('./run.sh cli', './run.sh status', './run.sh stop', './run.sh restart --hybrid'):
                assert command in run.output, (command, run.output)
            assert process.poll() is None, 'the running launcher is left alone'

    def test_on_a_first_run_the_wizard_is_not_reached(self, tmp_path):
        """No configuration directory yet (another HOME's stack cannot be this one's, but the
        lock is what is asked): refused before the directory is created or a question asked."""
        box = Sandbox(tmp_path)
        box.install_config_defaults()
        box.trader_yaml.parent.rmdir()
        with a_running_launcher(box, tmp_path):
            run = box.run(box.launcher, '--live', stdin='live\n' + '\n' * 8 + 'y\n')
            assert run.returncode == 1 and 'Setup Wizard' not in run.output, run.output
            assert not box.config_dir.exists() and run.calls == []

    @pytest.mark.parametrize('flags', [(), ('-g',), ('--live',), ('-g', '--no-docker')], ids=lambda flags: ' '.join(flags) or 'no flag')
    def test_inside_the_container_every_start_by_hand_is_refused_and_mmr_is_named(self, box, tmp_path, flags):
        (box.home / '.mmr_env').write_text('export TRADING_MODE="live"\nexport IB_SERVER_PORT="4003"\n')
        with a_running_launcher(box, tmp_path, place='container') as (process, _):
            before = everything_under(box.home)
            run = box.run(box.launcher, *flags)
            assert run.returncode == 1 and run.calls == [], run.output
            assert everything_under(box.home) == before
            assert f'(PID {process.pid})' in run.output and 'This is the MMR container' in run.output
            assert 'mmr   (for example: mmr status)' in run.output
            assert process.poll() is None


class TestWhatIsNotRefused:
    def test_the_cli_beside_a_running_launcher(self, box, tmp_path):
        with a_running_launcher(box, tmp_path):
            run = box.run(box.launcher, '--cli')
            assert run.returncode == 0 and set(run.launches()) == {'trader.mmr_cli'}, run.output

    def test_the_setup_wizard_beside_a_running_launcher(self, box, tmp_path):
        with a_running_launcher(box, tmp_path):
            run = box.run(box.launcher, '--setup', stdin='\n' * 9)
            assert run.returncode == 0 and 'Setup complete' in run.output, run.output

    def test_a_clean_restart_on_the_host_is_the_operator_asking_for_the_teardown(self, box, tmp_path):
        with a_running_launcher(box, tmp_path):
            run = box.run(box.launcher, '-g', '--live', until=services_are_up)
            assert run.returncode is None and set(run.services()) == set(SERVICES), run.output
            assert [call['argv'] for call in run.commands('docker.sh')][:1] == [['-d']]


class TestACleanRestartDoesNotChangeWhatRunsUnasked:
    """-g with no mode flag is paper, and it writes paper into trader.yaml."""

    @pytest.mark.parametrize('stated, flags', [(dict(mode='live'), ()), (dict(mode=None), ()), (dict(config='/srv/other.yaml'), ('--paper',)),
                                               (dict(mode='live'), ('--no-docker',))], ids=str)
    def test_it_is_refused_with_both_named_and_nothing_touched(self, box, tmp_path, stated, flags):
        with a_running_launcher(box, tmp_path, **stated) as (process, _):
            before = everything_under(box.home)
            run = box.run(box.launcher, '-g', *flags)
            assert run.returncode == 1 and run.calls == [], run.output
            assert everything_under(box.home) == before and process.poll() is None
            assert 'nothing was stopped and nothing was started' in run.output
            assert f'mode {stated.get("mode", "paper") or "not stated"}, configuration' in run.output
            assert f'mode paper, configuration {box.trader_yaml}' in run.output
            assert '--live or --paper' in run.output

    @pytest.mark.parametrize('stated, flags', [(dict(mode='live'), ('--paper',)), (dict(mode='paper'), ()),
                                               (dict(config='/srv/other.yaml'), ('--config', 'other.yaml'))], ids=str)
    def test_named_or_unchanged_it_goes_ahead(self, box, tmp_path, stated, flags):
        with a_running_launcher(box, tmp_path, **stated):
            run = box.run(box.launcher, '-g', *flags, until=services_are_up)
            assert run.returncode is None and set(run.services()) == set(SERVICES), run.output


NOT_BELIEVED = {
    'written in the container, seen from the host': lambda pid: f'{pid} container\n',
    "the container's launcher (PID 1 in there)": lambda pid: '1 container\n',
    'a process that is alive and is not a launcher': lambda pid: f'{os.getpid()} host\n',
    'PID 1 of this machine': lambda pid: '1 host\n',
    'a launcher that is gone': lambda pid: '999999999 host\n',
    'not a number': lambda pid: 'soon host\n',
    'no place': lambda pid: f'{pid}\n',
    'an empty file': lambda pid: '',
}


class TestALockThatIsNotARunningLauncherHereStopsNoStart:
    @pytest.mark.parametrize('label', list(NOT_BELIEVED))
    def test_the_start_goes_ahead(self, box, tmp_path, label):
        with a_running_launcher(box, tmp_path) as (process, _):
            box.launcher_lock.write_text(NOT_BELIEVED[label](process.pid))
            run = box.run(box.launcher, '--live', until=services_are_up)
            assert run.returncode is None and set(run.services()) == set(SERVICES), run.output

    def test_a_launcher_whose_command_line_cannot_be_read_is_not_believed(self, box, tmp_path):
        """No /proc and no `ps` (this closed world on macOS): the PID is alive and nothing says
        what it is. The start goes ahead - refusing in error would keep a stack down."""
        with a_running_launcher(box, tmp_path):
            if os.path.isdir('/proc/self'):
                pytest.skip('this machine has /proc: a command line can always be read')
            (box.bin / 'ps').unlink()
            run = box.run(box.launcher, '--live', until=services_are_up)
            assert run.returncode is None and set(run.services()) == set(SERVICES), run.output

    @pytest.mark.parametrize('place', ['container', 'host'])
    def test_a_launcher_that_finds_its_own_pid_in_the_lock_starts(self, box, tmp_path, place):
        """The MMR container's launcher is PID 1 again after every restart of the container,
        and the lock its predecessor wrote is still in the run directory (a mounted host
        directory): same place, same PID, alive, and a command line that names the launcher -
        its own. A launcher that believed that lock would refuse itself at every restart of
        the container, and the stack would stay down.

        Staged as it happens: a process writes its own PID into the lock and then BECOMES the
        launcher (exec keeps the PID)."""
        processes_can_be_told_apart(box)
        if place == 'container':
            (box.home / '.mmr_env').write_text('export TRADING_MODE="live"\nexport IB_SERVER_PORT="4003"\n')
        lock = box.launcher_lock
        become = tmp_path / 'the-container-restarts.sh'
        become.write_text(f'#!/bin/bash\nmkdir -p {shlex.quote(str(lock.parent))}\n'
                          f'echo "$$ {place}" > {shlex.quote(str(lock))}\n'
                          f'exec {shlex.quote(BASH)} {shlex.quote(str(box.launcher))} "$@"\n')
        run = box.run(become, '--live', until=services_are_up)
        assert run.returncode is None and set(run.services()) == set(SERVICES), run.output
        assert 'already being run here' not in run.output
        assert re.fullmatch(rf'[1-9][0-9]* {place}\nmode=live\nconfig=.*/trader\.yaml\n', lock.read_text())

    def test_inside_the_container_the_hosts_lock_stops_nothing(self, box, tmp_path):
        """compose mounts ~/.local/share/mmr into the container: a launcher running on the host
        has its lock in the same directory. It is not the container's."""
        (box.home / '.mmr_env').write_text('export TRADING_MODE="live"\nexport IB_SERVER_PORT="4003"\n')
        with a_running_launcher(box, tmp_path, place='host'):
            run = box.run(box.launcher, until=services_are_up)
            assert run.returncode is None and set(run.services()) == set(SERVICES), run.output


class TestALauncherThatStartsServicesSaysSo:
    @pytest.mark.parametrize('in_container, place', [(False, 'host'), (True, 'container')])
    def test_the_lock_holds_its_pid_and_its_place(self, box, in_container, place):
        if in_container:
            (box.home / '.mmr_env').write_text('export TRADING_MODE="live"\nexport IB_SERVER_PORT="4003"\n')
        run = box.run(box.launcher, '--live', until=services_are_up)
        assert run.returncode is None, run.output
        assert re.fullmatch(rf'[1-9][0-9]* {place}\nmode=live\nconfig=.*/trader\.yaml\n', box.launcher_lock.read_text())
        # The services' own pidfiles are where and what they were.
        names = {path.name for path in box.launcher_lock.parent.iterdir()}
        services = {'data_service.pid', 'trader_service.pid', 'strategy_service.pid', 'web_dashboard.pid'}
        # The side services may or may not have written theirs by now.
        assert services | {'start_mmr.lock'} <= names <= services | {'start_mmr.lock', 'pycron.pid', 'report_worker.pid', 'trigger_service.pid'}

    def test_it_is_written_before_the_wait_for_the_gateway(self, box):
        box.close_ports('7496')
        run = box.run(box.launcher, '--live', until=lambda so_far: bool(so_far.commands('docker.sh')))
        assert run.launches() == {}, run.output
        assert re.fullmatch(r'[1-9][0-9]* host\nmode=live\nconfig=.*/trader\.yaml\n', box.launcher_lock.read_text())

    @pytest.mark.parametrize('flags', [('--cli',), ('--setup',)])
    def test_an_invocation_that_starts_no_service_writes_none(self, box, flags):
        run = box.run(box.launcher, *flags, stdin='\n' * 9)
        assert run.returncode == 0, run.output
        assert not box.launcher_lock.exists()
