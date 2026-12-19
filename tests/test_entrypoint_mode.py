"""scripts/docker-entrypoint.sh: TRADING_MODE -> the gateway port, and what it hands on.

WHY THIS FILE EXISTS (wave-2 register: gap G111, component X01-D45)

    In the container this script turns the TRADING_MODE compose gave it into the IB port
    (4004 paper, 4003 live), writes both - with the account and the config path - into
    ~/.mmr_env, and execs start_services.sh, which reads that file back AFTER its own flag
    parsing has reset the mode. No test file mentioned the script. Paper on port 4003, an
    unknown mode treated as live instead of exit 64, a default of live, the mode not
    normalised and .mmr_env not exporting the mode each passed all 470 tests that read a
    shell script.

HOW

    The real entrypoint is run whole in the sandbox of tests/launch_mode_sandbox.py, with the one
    directory it hard-codes (/home/trader) re-rooted into the sandbox. The script it execs is
    a recorder here, so "what start_services.sh is handed" is that recorder's environment; the
    file it writes is read back the way start_services.sh reads it (sourced by a shell).
    tests/test_compose_mode.py runs the same entrypoint into the REAL start_services.sh.
"""
import shlex
import subprocess

import pytest

from launch_mode_sandbox import AVAILABLE, BASH, REPO, Sandbox, mode_lines, shipped_template

pytestmark = pytest.mark.skipif(not AVAILABLE, reason='bash scripts')

UNSET = None


@pytest.fixture
def box(tmp_path):
    return Sandbox(tmp_path)


def run_entrypoint(box, **container_env):
    script = box.entrypoint(start_services_stub=True)
    return box.run(script, env={name: value for name, value in container_env.items() if value is not UNSET})


def exported_by(mmr_env) -> dict:
    """What a shell that sources the file ends up EXPORTING - which is what
    start_services.sh (`source "$HOME/.mmr_env"`) and every service after it sees."""
    names = ('IB_SERVER_ADDRESS', 'IB_SERVER_PORT', 'TRADING_MODE', 'IB_ACCOUNT', 'TRADER_CONFIG')
    program = (f'. {shlex.quote(str(mmr_env))}; '
               + '; '.join(f'echo "{name}=$(printenv {name} || echo "<not exported>")"' for name in names))
    result = subprocess.run([BASH, '-c', program], env={'PATH': '/usr/bin:/bin'}, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    return dict(line.split('=', 1) for line in result.stdout.splitlines())


# (TRADING_MODE as compose / the operator hands it, a preset IB_SERVER_PORT) -> (mode, port)
ACCEPTED = [
    pytest.param(UNSET, UNSET, 'paper', '4004', id='unset: paper'),
    pytest.param('', UNSET, 'paper', '4004', id='empty: paper'),
    pytest.param('paper', UNSET, 'paper', '4004', id='paper'),
    pytest.param('live', UNSET, 'live', '4003', id='live'),
    pytest.param('Paper', UNSET, 'paper', '4004', id='Paper'),
    pytest.param('PAPER', UNSET, 'paper', '4004', id='PAPER'),
    pytest.param('paper ', UNSET, 'paper', '4004', id='paper with a trailing space'),
    pytest.param(' LIVE', UNSET, 'live', '4003', id='LIVE with a leading space'),
    pytest.param('Live\t', UNSET, 'live', '4003', id='Live with a tab'),
    pytest.param('live', '4004', 'live', '4004', id='a preset IB_SERVER_PORT beats the mode (live, 4004)'),
    pytest.param('paper', '14004', 'paper', '14004', id='a preset IB_SERVER_PORT beats the mode (paper, 14004)'),
]
REFUSED = ['both', 'papr', 'livee', 'paper,live', 'sandbox', '0', 'true']


class TestModeToPort:
    @pytest.mark.parametrize('given, preset_port, mode, port', ACCEPTED)
    def test_the_mode_is_normalised_and_decides_the_port_start_services_is_handed(self, box, given, preset_port, mode, port):
        run = run_entrypoint(box, TRADING_MODE=given, IB_SERVER_PORT=preset_port, IB_ACCOUNT='U777')
        assert run.returncode == 0, run.output
        handed = [call for call in run.calls if call['cmd'] == 'start_services.sh']
        assert len(handed) == 1 and handed[0]['argv'] == []          # exec'd once, with no flag
        env = handed[0]['env']
        assert (env['TRADING_MODE'], env['IB_SERVER_PORT']) == (mode, port)
        assert env['IB_SERVER_ADDRESS'] == 'ib-gateway' and env['IB_ACCOUNT'] == 'U777'
        assert env['TRADER_CONFIG'] == str(box.trader_yaml)
        assert f'IB_SERVER_ADDRESS=ib-gateway IB_SERVER_PORT={port} TRADING_MODE={mode}' in run.output

    @pytest.mark.parametrize('given, preset_port, mode, port', ACCEPTED)
    def test_the_environment_file_exports_the_same_mode_port_and_account(self, box, given, preset_port, mode, port):
        """start_services.sh resets TRADING_MODE while parsing its flags and takes the container's
        mode back from this file: a file that does not export it leaves the stack on the
        launcher's default, paper, whatever compose said."""
        run_entrypoint(box, TRADING_MODE=given, IB_SERVER_PORT=preset_port, IB_ACCOUNT='U777')
        assert exported_by(box.home / '.mmr_env') == {
            'IB_SERVER_ADDRESS': 'ib-gateway', 'IB_SERVER_PORT': port, 'TRADING_MODE': mode,
            'IB_ACCOUNT': 'U777', 'TRADER_CONFIG': str(box.trader_yaml)}

    @pytest.mark.parametrize('given', REFUSED)
    def test_anything_that_is_not_paper_or_live_refuses_before_anything_is_written_or_started(self, box, given):
        run = run_entrypoint(box, TRADING_MODE=given)
        assert run.returncode == 64
        assert f"FATAL: TRADING_MODE must be 'paper' or 'live', got '{given}'" in run.output
        assert not (box.home / '.mmr_env').exists()
        assert run.calls == []

    def test_whitespace_is_removed_everywhere_not_only_at_the_ends(self, box):
        """Wider than trader/config.py, which strips the ends only; harmless because the
        normalised word is what is exported. Pinned so a change is seen."""
        run = run_entrypoint(box, TRADING_MODE='l i v e')
        assert run.returncode == 0
        assert exported_by(box.home / '.mmr_env')['TRADING_MODE'] == 'live'


class TestWhatIsHandedOn:
    def test_an_account_that_was_not_given_is_exported_empty_not_left_out(self, box):
        """compose forwards IB_ACCOUNT as an empty variable when .env names none; the
        Container treats an empty variable as unset (tests/test_identity_precedence.py)."""
        run = run_entrypoint(box, TRADING_MODE='paper')
        assert run.returncode == 0
        assert exported_by(box.home / '.mmr_env')['IB_ACCOUNT'] == ''
        assert [call['env']['IB_ACCOUNT'] for call in run.calls if call['cmd'] == 'start_services.sh'] == ['']

    def test_an_address_and_a_config_path_that_were_given_are_kept(self, box):
        elsewhere = box.root / 'elsewhere.yaml'
        run = run_entrypoint(box, TRADING_MODE='live', IB_SERVER_ADDRESS='10.9.8.7', TRADER_CONFIG=str(elsewhere))
        assert run.returncode == 0
        exported = exported_by(box.home / '.mmr_env')
        assert (exported['IB_SERVER_ADDRESS'], exported['TRADER_CONFIG']) == ('10.9.8.7', str(elsewhere))
        handed = [call['env'] for call in run.calls if call['cmd'] == 'start_services.sh'][0]
        assert (handed['IB_SERVER_ADDRESS'], handed['TRADER_CONFIG']) == ('10.9.8.7', str(elsewhere))

    def test_the_configuration_directory_the_services_read_exists(self, box):
        run = run_entrypoint(box, TRADING_MODE='paper')
        assert run.returncode == 0
        assert (box.home / '.local' / 'share' / 'mmr' / 'data').is_dir()
        assert (box.home / '.local' / 'share' / 'mmr' / 'logs').is_dir()
        assert run.commands('docker') == [] and run.commands('uv') == [] and run.commands('python3') == []


class TestTheConfigurationFileItLeavesForTheLauncher:
    """The entrypoint does not write the mode into trader.yaml - start_services.sh, which it execs,
    does (tests/test_launcher_mode.py, tests/test_compose_mode.py). What it decides is WHICH
    file that will be: the shipped template on a first start, the operator's own ever after.
    Until these the sandbox had no config_defaults/ beside the launcher, so the copy found
    nothing in every test and said nothing."""

    def test_a_first_start_installs_the_shipped_defaults_as_they_ship(self, box):
        box.install_config_defaults()
        assert not box.trader_yaml.exists()
        run = run_entrypoint(box, TRADING_MODE='live')
        assert run.returncode == 0
        # byte for byte, the mode line included: `trading_mode: paper` on line 19, in a
        # container that was told live. The launcher is what makes the two agree.
        assert box.trader_yaml.read_text() == shipped_template()
        assert mode_lines(box.trader_yaml) == ['trading_mode: paper']
        shipped = sorted(path.name for path in (REPO / 'config_defaults').glob('*.yaml'))
        assert len(shipped) > 3 and sorted(path.name for path in box.config_dir.glob('*.yaml')) == shipped

    @pytest.mark.parametrize('mode', ['paper', 'live'])
    def test_a_configuration_that_is_there_is_never_replaced_by_the_shipped_defaults(self, box, mode):
        """The mounted file is the operator's: its accounts, its mode, whatever was added by
        hand. A copy that overwrote it on every container start would put the template's
        empty accounts and its `trading_mode: paper` back."""
        box.install_config_defaults()
        box.write_template('trading_mode: live', below="\n# this deployment's own\nib_note: kept\n")
        was = box.trader_yaml.read_bytes()
        run = run_entrypoint(box, TRADING_MODE=mode)
        assert run.returncode == 0
        assert box.trader_yaml.read_bytes() == was
