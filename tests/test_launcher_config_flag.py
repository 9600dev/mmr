"""start_services.sh --config X: the file the script checks, edits and names is the file every
process it launches reads.

WHY THIS FILE EXISTS (BUG-89, the launcher's half)

    ``--config X`` was assigned to a shell variable that was not exported, and the services
    are launched without a ``--config`` of their own. So ``./scripts/start_services.sh --config X --live``
    checked that X exists, wrote ``trading_mode: live`` into X, printed "Config: X" - and
    started three services, the dashboard and the health probe on ~/.config/mmr/trader.yaml:
    another account, other ports, other risk limits, under a banner that named X. (When the
    invoking shell had already exported TRADER_CONFIG the flag did work: assigning an exported
    variable keeps it exported.)

    The statement is pinned in tests/test_launcher_mode.py
    (``TestTheConfigurationFile::test_the_file_named_with_config_is_the_file_every_service_reads``:
    one absolute path, ``--live``, nothing exported). This is the table around it.

WHAT IS STATED

    For {no mode flag, --paper, --live} x {no --config, an absolute X, a relative X, an X with
    spaces in its path} x {TRADER_CONFIG exported by the invoking shell, or not}:

    * every process the launcher starts - the three services, the dashboard, the farm probe -
      resolves ONE file, and it is the file whose mode line the launcher wrote and whose path
      its banner printed; no other file was touched;
    * that file is named by an absolute path: the launcher changes directory before it
      launches anything, and a relative name would be another file there (or none);
    * without ``--config`` the children are handed exactly the invoking shell's TRADER_CONFIG,
      set or unset, and no ``--config`` argument - as before.

    And for the invocations that launch no service: ``--cli --config X`` hands the CLI that
    file and writes nothing; a ``--config`` that names no file, or has no value, starts
    nothing; ``--help`` says whom the flag reaches. Inside the container the entrypoint's
    environment file still decides, whatever the flag says.

    Not stated here, because it does not hold: a RELATIVE TRADER_CONFIG that the invoking
    shell exported, with no ``--config``, is handed to the children as typed (the third
    point above), and they are started in the launcher's own directory - they read another
    file there, or none. It was handed back with the fix, not pinned.

HOW

    The repository's start_services.sh, whole, in the sandbox of tests/launch_mode_sandbox.py. A
    process "resolves" a file the way the services do: ``--config`` on its command line, else
    TRADER_CONFIG in its environment, else the default location - taken, if it is relative,
    from the directory the process was started in.
"""
import os

import pytest

from launch_mode_sandbox import AVAILABLE, LONG_LIVED, SERVICES, Sandbox, container_services_are_up, services_are_up

pytestmark = pytest.mark.skipif(not AVAILABLE, reason='bash scripts')

LAUNCHED_ON_THE_HOST = SERVICES + ('web.app', 'trader.tools.ib_health')
OTHER = {'paper': 'live', 'live': 'paper'}
NOT_EXPORTED = '<not exported>'


def start(box, *args, env=None):
    """A normal start, left running under its own supervision loop."""
    run = box.run(box.launcher, *args, env=env, until=services_are_up)
    assert run.returncode is None, f'the launcher ended by itself:\n{run.output}'
    assert set(run.services()) == set(SERVICES), run.output
    return run


def ended(box, *args, env=None):
    return box.run(box.launcher, *args, env=env, until=services_are_up)


def resolved_file(call, default) -> str:
    """The file a process launched like ``call`` reads its configuration from, as a path that
    names it from anywhere: ``--config X`` on its command line, else TRADER_CONFIG in its
    environment, else the default location; a relative name is taken from the directory the
    process was started in."""
    arguments = call['arguments']
    if '--config' in arguments:
        named = arguments[arguments.index('--config') + 1]
    else:
        named = call['env'].get('TRADER_CONFIG') or str(default)
    return os.path.realpath(os.path.join(call['cwd'], named))


def real(path) -> str:
    """``path`` with every symbolic link on the way resolved: the shell names its own
    directory physically, a temporary directory may be reached through a link."""
    return os.path.realpath(str(path))


def names_absolutely(named, expected) -> bool:
    """``named`` is an absolute path, and it is ``expected``."""
    return bool(named) and os.path.isabs(named) and real(named) == real(expected)


def first_line(path) -> str:
    return path.read_text().splitlines()[0]


class Files:
    """Every trader.yaml a start could reach, each saying the mode the launcher is NOT started
    in, so the one it writes is the one that changes: the default file; the file ``--config``
    names (``chosen``); the file the invoking shell exported (``exported``); and ``decoy``,
    which sits where ``chosen``'s RELATIVE name leads from the directory the services are
    started in."""

    def __init__(self, box: Sandbox, mode: str, directory: str):
        line = f'trading_mode: {OTHER[mode]}'
        self.box, self.directory = box, directory
        self.default = box.write_yaml(line)
        (box.root / directory).mkdir()
        self.chosen = box.write_yaml(line, box.root / directory / 'chosen.yaml')
        self.exported = box.write_yaml(line, box.root / 'exported.yaml')
        (box.app / directory).mkdir()
        self.decoy = box.write_yaml(line, box.app / directory / 'chosen.yaml')
        self.all = {'default': self.default, 'chosen': self.chosen, 'exported': self.exported, 'decoy': self.decoy}
        self.before = {name: path.read_bytes() for name, path in self.all.items()}

    def changed(self) -> list:
        return sorted(name for name, path in self.all.items() if path.read_bytes() != self.before[name])


# How --config is given: (id, the directory X is in below the invoking one, how X is spelt on
# the command line - None: no --config at all).
HOW = [
    pytest.param('configs', None, id='no --config'),
    pytest.param('configs', 'absolute', id='an absolute X'),
    pytest.param('configs', 'relative', id='a relative X'),
    pytest.param('my configs', 'absolute', id='an absolute X with a space in its path'),
    pytest.param('my configs', 'relative', id='a relative X with a space in its path'),
]
MODES = [pytest.param((), 'paper', id='no mode flag'), pytest.param(('--paper',), 'paper', id='--paper'),
         pytest.param(('--live',), 'live', id='--live')]
EXPORTED = [pytest.param(False, id='nothing exported'), pytest.param(True, id='TRADER_CONFIG exported by the caller')]


def command_line(files: Files, spelt) -> tuple:
    if spelt is None:
        return ()
    return ('--config', str(files.chosen) if spelt == 'absolute' else f'{files.directory}/chosen.yaml')


@pytest.fixture
def box(tmp_path):
    return Sandbox(tmp_path)


class TestEveryLaunchedProcessReadsTheFileTheLauncherWroteAndNamed:
    @pytest.mark.parametrize('exported', EXPORTED)
    @pytest.mark.parametrize('directory, spelt', HOW)
    @pytest.mark.parametrize('flags, mode', MODES)
    def test_one_file_is_checked_written_named_and_read(self, box, flags, mode, directory, spelt, exported):
        files = Files(box, mode, directory)
        inherited = {'TRADER_CONFIG': str(files.exported)} if exported else {}
        expected = files.chosen if spelt is not None else files.exported if exported else files.default

        run = start(box, *flags, *command_line(files, spelt), env=inherited)

        # the file the launcher wrote: that one says its mode now, and it is the only one that moved
        assert files.changed() == [name for name, path in files.all.items() if path == expected]
        assert first_line(expected) == f'trading_mode: {mode}'
        # ... is the file it named
        assert names_absolutely(run.banner('Config:'), expected) and run.banner('Trading mode:') == mode
        # ... and the file every process it launched reads, by a name that does not depend on
        # where that process was started
        launches = run.launches()
        assert set(LAUNCHED_ON_THE_HOST) <= set(launches), run.output
        for module in LAUNCHED_ON_THE_HOST:
            call = launches[module]
            assert resolved_file(call, files.default) == real(expected), module
            assert call['env'].get('TRADING_MODE') == mode, module
            if spelt is not None:
                assert names_absolutely(call['env'].get('TRADER_CONFIG'), expected), module
                assert call['env']['TRADER_CONFIG'] == run.banner('Config:'), module         # the name the banner printed
        # the handshake probes too: nothing the launcher starts is handed another file
        told = {call['env'].get('TRADER_CONFIG', NOT_EXPORTED) for call in run.commands('uv')}
        assert len(told) == 1, told

    @pytest.mark.parametrize('exported', EXPORTED)
    @pytest.mark.parametrize('flags, mode', MODES)
    def test_without_config_the_children_are_handed_the_callers_trader_config_set_or_unset(self, box, flags, mode, exported):
        """What a start without the flag hands on is what it always handed on: no --config
        argument, and the invoking shell's TRADER_CONFIG - or none."""
        files = Files(box, mode, 'configs')
        inherited = {'TRADER_CONFIG': str(files.exported)} if exported else {}
        run = start(box, *flags, env=inherited)
        for module in LAUNCHED_ON_THE_HOST:
            call = run.launches()[module]
            assert call['env'].get('TRADER_CONFIG', NOT_EXPORTED) == inherited.get('TRADER_CONFIG', NOT_EXPORTED), module
        for module in SERVICES:
            assert run.launches()[module]['arguments'] == [], module

    def test_the_last_config_on_the_command_line_is_the_one(self, box):
        files = Files(box, 'live', 'configs')
        run = start(box, '--config', str(files.exported), '--live', '--config', 'configs/chosen.yaml')
        assert files.changed() == ['chosen'] and names_absolutely(run.banner('Config:'), files.chosen)
        assert {resolved_file(call, files.default) for call in run.services().values()} == {real(files.chosen)}


class TestInvocationsThatLaunchNoService:
    @pytest.mark.parametrize('directory, spelt', HOW[1:])
    def test_cli_with_config_hands_the_cli_that_file_and_writes_nothing(self, box, directory, spelt):
        files = Files(box, 'paper', directory)
        run = ended(box, '--cli', *command_line(files, spelt))
        assert run.returncode == 0 and list(run.launches()) == ['trader.mmr_cli'], run.output
        cli = run.launches()['trader.mmr_cli']
        assert names_absolutely(cli['env'].get('TRADER_CONFIG'), files.chosen)
        assert resolved_file(cli, files.default) == real(files.chosen)
        assert files.changed() == []

    @pytest.mark.parametrize('spelt', ['missing.yaml', 'configs', ''], ids=['no such file', 'a directory', 'an empty name'])
    def test_a_config_that_names_no_file_starts_nothing_and_writes_nothing(self, box, spelt):
        files = Files(box, 'paper', 'configs')
        run = ended(box, '--config', spelt, '--live')
        assert run.returncode == 1 and 'config file not found' in run.output
        assert run.calls == [] and files.changed() == []

    def test_a_config_flag_with_no_value_starts_nothing_and_writes_nothing(self, box):
        files = Files(box, 'paper', 'configs')
        run = ended(box, '--live', '--config')
        assert run.returncode not in (0, None)
        assert run.calls == [] and files.changed() == []

    def test_the_help_says_whom_the_flag_reaches(self, box):
        """The flag used to name the file of this script alone. ``--help`` is where an
        operator reads that it now names the file of every process the script launches -
        whoever passed it by habit has been running the default file until now."""
        files = Files(box, 'paper', 'configs')
        run = ended(box, '--help')
        assert run.returncode == 0 and run.calls == [] and files.changed() == []
        said = ' '.join(run.output.split())                             # the help wraps its lines
        assert ('--config <path> Override trader.yaml location, for this script and for every process it launches '
                '(default: $HOME/.config/mmr/trader.yaml)') in said


class TestInsideTheContainerTheEntrypointsFileDecides:
    def test_a_config_flag_does_not_move_the_container_off_its_own_file(self, box):
        """In the container ~/.mmr_env is read after the command line and exports the
        container's TRADER_CONFIG: that is the file that is written, named and read, flag or
        no flag. Unchanged, and pinned so it stays said."""
        files = Files(box, 'live', 'configs')
        (box.home / '.mmr_env').write_text(
            'export IB_SERVER_ADDRESS="ib-gateway"\nexport IB_SERVER_PORT="4003"\nexport TRADING_MODE="live"\n'
            f'export IB_ACCOUNT="U777"\nexport TRADER_CONFIG="{files.default}"\n')
        run = box.run(box.launcher, '--config', str(files.chosen), until=container_services_are_up)
        assert run.returncode is None, run.output
        assert files.changed() == ['default'] and first_line(files.default) == 'trading_mode: live'
        assert run.banner('Config:') == str(files.default)
        for module in LONG_LIVED:
            assert run.launches()[module]['env']['TRADER_CONFIG'] == str(files.default), module
