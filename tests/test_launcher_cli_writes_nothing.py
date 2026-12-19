"""start_services.sh --cli: an invocation that launches no service leaves the configuration alone.

WHY THIS FILE EXISTS (BUG-88)

    `./run.sh cli` - the launcher with `--cli` - is what the launcher's own banner tells the operator to run in a
    second terminal beside a stack that is up. It launches no service - and it rewrote
    ``trading_mode:`` in trader.yaml to the launcher's mode on its way to the CLI. With no
    mode flag that mode is the default, paper: the file of a LIVE stack said paper afterwards,
    and that line is what a service started later without TRADING_MODE believes.

    The statement itself is pinned in tests/test_launcher_mode.py
    (``TestCliMode::test_cli_leaves_the_configuration_file_of_a_running_stack_alone``, one
    file, one flag). This is the table around it.

WHAT IS STATED

    * ``--cli`` - alone, with either mode flag, in either order - and ``--help``: every file
      under ~/.config/mmr is byte for byte what it was, whatever the mode line said (a word
      that is no mode included), on the small file and on the shipped template.
    * The same when a service does not answer and the invocation ends with status 1; and the
      CLI is launched over a configuration that cannot be written at all (the rewrite used to
      end the script there).
    * The control: an invocation that DOES launch the services still writes the mode it hands
      them, whatever the line said before.
    * What the CLI is handed did not change, and is pinned by name: the invoking environment
      and the launcher's mode - its flag, else paper; not the file's.

    One statement of the same family does NOT hold, and is not stated here: a start that
    gives up waiting for the gateway has launched nothing either (the last test) and has
    already rewritten the line. Writing at the launch point instead would close it; thirty-six
    tests of tests/test_launcher_mode.py read the rewritten file at the launcher's first look
    for the gateway, which is before that point, so the write stays where it is and is only
    withheld under ``--cli``. It was handed back with the fix, not pinned.

HOW

    The repository's start_services.sh, whole, in the sandbox of tests/launch_mode_sandbox.py:
    HOME is a temporary directory and PATH holds recorders in place of ``uv``, ``python3``,
    ``nc``, ``docker`` and ``podman``. Nothing real is reached.
"""
import os
import shutil
import subprocess

import pytest

from launch_mode_sandbox import (
    AVAILABLE, REPO, REST_OF_THE_YAML, SERVICES, Sandbox, services_are_up, shipped_template,
)

pytestmark = pytest.mark.skipif(not AVAILABLE, reason='bash scripts')

# What the shell and the operating system put into a child's environment by themselves.
BOOKKEEPING = {'_', 'SHLVL', 'PWD', 'OLDPWD', '__CF_USER_TEXT_ENCODING'}

CLI_INVOCATIONS = [('--cli',), ('--cli', '--paper'), ('--cli', '--live'), ('--paper', '--cli'), ('--live', '--cli')]
MODE_LINES = ['trading_mode: paper', 'trading_mode: live', 'trading_mode: papr']       # the last: no mode at all


@pytest.fixture
def box(tmp_path):
    return Sandbox(tmp_path)


def ended(box, *args, env=None):
    """An invocation that is expected to end by itself. Were it to start the services
    instead, the sandbox is torn down as soon as they are up and the test fails on what was
    launched, not on a wait."""
    return box.run(box.launcher, *args, env=env, until=services_are_up)


def start(box, *args, env=None):
    """A normal start, left running under its own supervision loop."""
    run = box.run(box.launcher, *args, env=env, until=services_are_up)
    assert run.returncode is None, f'the launcher ended by itself:\n{run.output}'
    assert set(run.services()) == set(SERVICES), run.output
    return run


def a_whole_configuration(box, mode_line, template=False) -> dict:
    """~/.config/mmr as a deployment has it: every shipped file, and a trader.yaml whose mode
    line says ``mode_line`` (the small file, or the shipped template with the line where it
    ships). Returns what is there: name -> bytes."""
    for shipped in sorted((REPO / 'config_defaults').glob('*.yaml')):
        shutil.copyfile(shipped, box.config_dir / shipped.name)
    if template:
        box.write_template(mode_line)
    else:
        box.write_yaml(mode_line)
    return configuration(box)


def configuration(box) -> dict:
    """Every file under ~/.config/mmr: its path below that directory -> its bytes. A backup
    the rewrite leaves behind, or a file it creates, is a difference too."""
    return {str(path.relative_to(box.config_dir)): path.read_bytes()
            for path in sorted(box.config_dir.rglob('*')) if path.is_file()}


class TestAnInvocationThatLaunchesNoServiceWritesNothing:
    @pytest.mark.parametrize('flags', CLI_INVOCATIONS, ids=' '.join)
    @pytest.mark.parametrize('mode_line', MODE_LINES)
    def test_cli_leaves_every_configuration_file_as_it_was(self, box, flags, mode_line):
        before = a_whole_configuration(box, mode_line)
        assert len(before) > 3 and b'trading_mode' in before['trader.yaml']
        run = ended(box, *flags)
        assert run.returncode == 0 and list(run.launches()) == ['trader.mmr_cli'], run.output
        assert configuration(box) == before

    @pytest.mark.parametrize('mode_line', MODE_LINES)
    def test_help_leaves_every_configuration_file_as_it_was(self, box, mode_line):
        before = a_whole_configuration(box, mode_line)
        run = ended(box, '--help')
        assert run.returncode == 0 and 'usage: start_services.sh' in run.output
        assert run.calls == []                                  # nothing was run at all
        assert configuration(box) == before

    @pytest.mark.parametrize('mode_line', ['trading_mode: live', 'trading_mode: Live', 'trading_mode: ~',
                                           'trading_mode: live   # was paper until the 3rd'])
    def test_cli_leaves_the_file_a_deployment_has_as_it_was(self, box, mode_line):
        """The shipped template: the key on line 19 of two hundred, holding what a wizard or
        a hand left there."""
        before = a_whole_configuration(box, mode_line, template=True)
        assert before['trader.yaml'].decode() == shipped_template(mode_line)
        run = ended(box, '--cli')
        assert run.returncode == 0 and list(run.launches()) == ['trader.mmr_cli'], run.output
        assert configuration(box) == before

    @pytest.mark.parametrize('port, service', [('42001', 'trader_service'), ('42003', 'data_service'),
                                               ('42005', 'strategy_service')])
    def test_cli_that_finds_a_service_down_ends_with_status_1_and_has_written_nothing(self, box, port, service):
        before = a_whole_configuration(box, 'trading_mode: live')
        box.close_ports(port)
        run = ended(box, '--cli')
        assert run.returncode == 1 and f'{service} (port {port}): NOT reachable' in run.output
        assert run.launches() == {}
        assert configuration(box) == before

    def test_cli_that_finds_no_gateway_still_starts_the_cli_and_has_written_nothing(self, box):
        before = a_whole_configuration(box, 'trading_mode: live')
        box.close_ports(7497)                                   # the launcher's mode is paper: its port
        run = ended(box, '--cli')
        assert run.returncode == 0 and 'IB Gateway: not detected' in run.output
        assert list(run.launches()) == ['trader.mmr_cli']
        assert configuration(box) == before

    @pytest.mark.skipif(hasattr(os, 'geteuid') and os.geteuid() == 0, reason='root writes anywhere')
    def test_cli_is_launched_over_a_configuration_that_cannot_be_written(self, box):
        """A second terminal needs to read the configuration, not to own it. The rewrite ran
        under ``set -e``: where it could not write, the script ended there and no CLI came."""
        before = a_whole_configuration(box, 'trading_mode: live')
        box.trader_yaml.chmod(0o444)
        box.config_dir.chmod(0o555)
        try:
            # the premise: the launcher's own rewrite cannot be made here
            rewrite = subprocess.run(
                [str(box.bin / 'sed'), '-i.bak', 's/^trading_mode:.*/trading_mode: paper/', str(box.trader_yaml)],
                capture_output=True, text=True)
            assert rewrite.returncode != 0, 'this directory can be written after all: the test shows nothing'
            run = ended(box, '--cli')
        finally:
            box.config_dir.chmod(0o755)
            box.trader_yaml.chmod(0o644)
        assert run.returncode == 0 and list(run.launches()) == ['trader.mmr_cli'], run.output
        assert configuration(box) == before


class TestAnInvocationThatLaunchesTheServicesStillWritesItsMode:
    @pytest.mark.parametrize('flags, mode', [((), 'paper'), (('--paper',), 'paper'), (('--live',), 'live')],
                             ids=['no flag', '--paper', '--live'])
    @pytest.mark.parametrize('mode_line', MODE_LINES)
    def test_the_file_states_the_mode_every_service_was_given(self, box, flags, mode, mode_line):
        """The control. A launcher that had stopped writing altogether would pass everything
        above."""
        box.write_yaml(mode_line)
        run = start(box, *flags)
        told = {module: run.launches()[module]['env'].get('TRADING_MODE', '<not exported>')
                for module in SERVICES + ('web.app',)}
        assert told == {module: mode for module in SERVICES + ('web.app',)}
        assert box.trader_yaml.read_text() == f'trading_mode: {mode}\n' + REST_OF_THE_YAML
        assert sorted(path.name for path in box.config_dir.iterdir()) == ['trader.yaml']       # no backup left


# ═════════════════════════════════════════════════════════════════════════════════════════════
# What the CLI is handed
# ═════════════════════════════════════════════════════════════════════════════════════════════

THE_DEFAULT_FILE, ANOTHER_FILE = '<the default file>', '<another file>'


class TestWhatTheCliIsHanded:
    @pytest.mark.parametrize('flags, inherited, mode', [
        pytest.param(('--cli',), {}, 'paper', id='--cli'),
        pytest.param(('--cli', '--paper'), {}, 'paper', id='--cli --paper'),
        pytest.param(('--cli', '--live'), {}, 'live', id='--cli --live'),
        pytest.param(('--cli',), {'TRADING_MODE': 'live'}, 'paper', id='--cli, TRADING_MODE=live inherited'),
        pytest.param(('--cli', '--live'), {'TRADING_MODE': 'paper', 'IB_ACCOUNT': 'U777'}, 'live',
                     id='--cli --live, TRADING_MODE=paper and an account inherited'),
        pytest.param(('--cli',), {'TRADER_CONFIG': THE_DEFAULT_FILE}, 'paper', id='--cli, the default file exported'),
        pytest.param(('--cli', '--live'), {'TRADER_CONFIG': ANOTHER_FILE, 'IB_SERVER_PORT': '4003'}, 'live',
                     id='--cli --live, another file and a port exported'),
    ])
    def test_today_the_cli_is_handed_the_invoking_environment_and_the_launchers_mode(self, box, flags, inherited, mode):
        """Pinned by name, as it is: the launcher's mode - its flag, else its default, paper -
        and not the file's, beside a file that says LIVE. (The CLI sends orders by RPC to
        services that keep their own mode; what it reads its own from is not changed by
        leaving the file alone.) Nothing else is added to what the invoking shell exported,
        and nothing is taken away."""
        box.write_yaml('trading_mode: live')
        another = box.write_yaml('trading_mode: live', box.root / 'another.yaml')
        inherited = {name: {THE_DEFAULT_FILE: str(box.trader_yaml), ANOTHER_FILE: str(another)}.get(value, value)
                     for name, value in inherited.items()}
        run = ended(box, *flags, env=inherited)
        assert run.returncode == 0 and list(run.launches()) == ['trader.mmr_cli'], run.output
        cli = run.launches()['trader.mmr_cli']
        handed = {name: value for name, value in cli['env'].items() if name not in BOOKKEEPING}
        assert handed == {'LC_ALL': 'C', 'PATH': str(box.bin), 'HOME': str(box.home), **inherited, 'TRADING_MODE': mode}
        assert (cli['cmd'], cli['argv'], cli['cwd']) == ('uv', ['run', 'python', '-m', 'trader.mmr_cli'], str(box.app))


# ═════════════════════════════════════════════════════════════════════════════════════════════
# A start that gives up
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestAStartThatGivesUp:
    def test_a_start_whose_gateway_never_answers_ends_with_status_1_and_has_launched_nothing(self, box):
        """The other invocation that launches no service. (What it has done to the mode line
        by then is not stated here: see the module docstring.)"""
        box.write_yaml('trading_mode: live')
        box.close_ports(7497)
        run = box.run(box.launcher, until=services_are_up, timeout=300.0)
        assert run.returncode == 1 and 'IB Gateway did not open port 127.0.0.1:7497 within 120s' in run.output
        assert run.launches() == {}                             # no service, no handshake, no probe of the farms
        assert [call['argv'] for call in run.commands('docker.sh')] == [['-i']]
