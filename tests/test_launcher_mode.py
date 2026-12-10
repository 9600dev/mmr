"""start_mmr.sh: the mode, port and configuration file the operator's command line names are
the ones every launched service is given.

WHY THIS FILE EXISTS (wave-2 register: gap G111, defects BUG-88 / BUG-89)

    In a host ("hybrid") deployment this script decides paper or live: it defaults the mode,
    exports TRADING_MODE to every service and rewrites ``trading_mode:`` in trader.yaml. The
    only test that covered those lines was ``bash -n``. Eight wrong launchers passed all 470
    tests of the 19 files that read a shell script: the default mode live, ``--paper``
    selecting live, no rewrite, TRADING_MODE not exported, an inherited TRADING_MODE kept,
    ``--config`` discarded, a service launched against another file, the readiness ports
    swapped.

HOW

    The repository's start_mmr.sh is run WHOLE - not excerpts of it - in the sandbox of
    tests/launch_mode_sandbox.py: HOME is a temporary directory and PATH holds recorders in place
    of ``uv``, ``python3``, ``nc``, ``docker`` and ``podman``. What a service "is given" is
    read from the recorder that stood in for it: its argv and its environment. docker, uv, the
    ``mmr`` command and the running stack are never touched. Each distinct invocation is run
    once and read by every test about it.

    Two statements fail today and are stated as xfail(strict): an invocation that starts no
    service must not edit the configuration file (BUG-88: ``--cli`` rewrites a live stack's
    trader.yaml to paper) and the file named with ``--config`` must be the file the services
    read (BUG-89: they are launched without it). The setup wizard, the other way a mode gets
    into the file, follows, with the route by which it writes a mode that resolves live
    (BUG-87). Last: what keeps the sandbox itself closed.
"""
import pytest

from launch_mode_sandbox import (
    AVAILABLE, LONG_LIVED, REST_OF_THE_YAML, SERVICES, Sandbox, container_services_are_up, services_are_up,
)
from trader.config import MMRConfig
from trader.container import Container

pytestmark = pytest.mark.skipif(not AVAILABLE, reason='bash scripts')

HOST_PORT = {'paper': '7497', 'live': '7496'}       # TWS / the gateway's host-side mapping


def first_line(path) -> str:
    return path.read_text().splitlines()[0]


def start(box, *args, env=None):
    """A normal start, left running under its own supervision loop."""
    run = box.run(box.launcher, *args, env=env, until=services_are_up)
    assert run.returncode is None, f'the launcher ended by itself:\n{run.output}'
    assert set(run.services()) == set(SERVICES), run.output
    return run


def ended(box, *args, env=None, stdin=''):
    """An invocation that is expected to end by itself. Were it to start the services
    instead, the sandbox is torn down as soon as they are up - the test then fails on what
    was launched, at once, rather than on a wait."""
    return box.run(box.launcher, *args, env=env, stdin=stdin, until=services_are_up)


@pytest.fixture
def box(tmp_path):
    return Sandbox(tmp_path)


@pytest.fixture(scope='module')
def started(tmp_path_factory):
    """(flags, inherited environment, the yaml's first line) -> (sandbox, run), one start each."""
    starts = {}

    def get(flags=(), inherited=None, before='trading_mode: paper'):
        key = (tuple(flags), tuple(sorted((inherited or {}).items())), before)
        if key not in starts:
            sandbox = Sandbox(tmp_path_factory.mktemp('launcher'))
            sandbox.write_yaml(before)
            starts[key] = (sandbox, start(sandbox, *flags, env=inherited))
        return starts[key]
    return get


@pytest.fixture(scope='module')
def started_with_config(tmp_path_factory):
    """`--config <chosen> --live` beside a default file that says paper; nothing exported."""
    sandbox = Sandbox(tmp_path_factory.mktemp('launcher_config'))
    sandbox.write_yaml('trading_mode: paper')
    chosen = sandbox.write_yaml('trading_mode: paper', sandbox.root / 'chosen.yaml')
    return sandbox, chosen, start(sandbox, '--config', str(chosen), '--live')


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The mode
# ═════════════════════════════════════════════════════════════════════════════════════════════

MODE_CASES = [
    # (flags, what the invoking shell had exported, the yaml's line before) -> the mode
    pytest.param((), {}, 'trading_mode: live', 'paper', id='no flag: paper, whatever the file said'),
    pytest.param(('--paper',), {}, 'trading_mode: live', 'paper', id='--paper'),
    pytest.param(('--live',), {}, 'trading_mode: paper', 'live', id='--live'),
    pytest.param((), {'TRADING_MODE': 'live'}, 'trading_mode: live', 'paper',
                 id='an inherited TRADING_MODE=live is discarded: no flag is paper'),
    pytest.param(('--live',), {'TRADING_MODE': 'paper'}, 'trading_mode: paper', 'live',
                 id='an inherited TRADING_MODE=paper does not beat --live'),
    pytest.param(('--paper', '--live'), {}, 'trading_mode: paper', 'live', id='the last mode flag wins (live)'),
    pytest.param(('--live', '--paper'), {}, 'trading_mode: live', 'paper', id='the last mode flag wins (paper)'),
]


class TestTheModeEveryServiceIsGiven:
    @pytest.mark.parametrize('flags, inherited, before, mode', MODE_CASES)
    def test_every_service_is_launched_with_the_mode_the_command_line_names(self, started, flags, inherited, before, mode):
        _, run = started(flags, inherited, before)
        launches = run.launches()
        told = {module: launches[module]['env'].get('TRADING_MODE', '<not exported>')
                for module in SERVICES + ('web.app',)}
        assert told == {module: mode for module in SERVICES + ('web.app',)}

    @pytest.mark.parametrize('flags, inherited, before, mode', MODE_CASES)
    def test_the_configuration_file_is_rewritten_to_that_mode(self, started, flags, inherited, before, mode):
        """A service started later by hand, without TRADING_MODE, resolves its mode from this
        line: it has to be the mode the running stack was started in."""
        box, _ = started(flags, inherited, before)
        assert first_line(box.trader_yaml) == f'trading_mode: {mode}'
        # ... and that line ONLY: the file mentions `trading_mode:` a second time, in a comment
        # (the other mode, commented out), and every line below the first is as it was.
        assert REST_OF_THE_YAML.count('trading_mode:') == 1
        assert box.trader_yaml.read_text() == f'trading_mode: {mode}\n' + REST_OF_THE_YAML
        assert not box.trader_yaml.with_name('trader.yaml.bak').exists()

    @pytest.mark.parametrize('flags, inherited, before, mode', MODE_CASES)
    def test_the_banner_names_the_mode_and_the_file_the_services_were_given(self, started, flags, inherited, before, mode):
        box, run = started(flags, inherited, before)
        assert run.banner('Trading mode:') == mode
        assert run.banner('Config:') == str(box.trader_yaml)

    @pytest.mark.parametrize('flags, inherited, before, mode', MODE_CASES)
    def test_the_gateway_is_awaited_on_the_port_of_that_mode(self, started, flags, inherited, before, mode):
        _, run = started(flags, inherited, before)
        port = HOST_PORT[mode]
        assert run.banner('IB port:') == port
        probes = run.probes()
        assert probes and set(probes) == {('127.0.0.1', port)}
        handshake = [call['argv'][-1] for call in run.commands('uv') if call['argv'][2:3] == ['-c']]
        assert handshake and all(f"ib.connect('127.0.0.1', {port}, clientId=" in program for program in handshake)
        health = run.launches()['trader.tools.ib_health']['arguments']
        assert health[:4] == ['--host', '127.0.0.1', '--port', port]

    def test_the_services_are_python_modules_started_through_uv_on_the_host(self, started):
        box, run = started(('--live',))
        for module in SERVICES:
            call = run.launches()[module]
            assert (call['cmd'], call['argv']) == ('uv', ['run', 'python', '-m', module])
            assert call['cwd'] == str(box.app)
        assert 'pycron.pycron' not in run.launches()          # the scheduler runs in the container only

    def test_nothing_reaches_for_a_container_when_the_gateway_already_answers(self, started):
        _, run = started(('--live',))
        assert run.commands('docker.sh') == []
        assert [call['argv'] for call in run.commands('docker')] == [['info']]      # runtime detection only


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The readiness port
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestTheReadinessPort:
    def test_an_exported_ib_server_port_and_address_are_what_the_gateway_is_awaited_on(self, box):
        box.write_yaml('trading_mode: paper')
        run = start(box, env={'IB_SERVER_PORT': '4003', 'IB_SERVER_ADDRESS': '10.9.8.7'})
        assert set(run.probes()) == {('10.9.8.7', '4003')}
        assert (run.banner('IB host:'), run.banner('IB port:')) == ('10.9.8.7', '4003')
        # ... and the services inherit them, where IB_SERVER_PORT beats the mode's port
        assert {call['env']['IB_SERVER_PORT'] for call in run.services().values()} == {'4003'}

    def test_a_gateway_that_does_not_answer_is_started_through_docker_sh_and_never_through_docker(self, box):
        box.write_yaml('trading_mode: paper')
        box.close_ports(7497)
        run = box.run(box.launcher, until=lambda so_far: bool(so_far.commands('docker.sh')) or services_are_up(so_far))
        assert [call['argv'] for call in run.commands('docker.sh')] == [['-i']]
        assert [call['argv'] for call in run.commands('docker')] == [['info']]
        assert run.services() == {}                       # no service before the gateway answers


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The configuration file (--config)
# ═════════════════════════════════════════════════════════════════════════════════════════════

def told_configuration_file(call, default) -> str:
    """The file a service launched like ``call`` is told to read: ``--config X`` on its
    command line, else TRADER_CONFIG in its environment, else the default location."""
    arguments = call['arguments']
    if '--config' in arguments:
        return arguments[arguments.index('--config') + 1]
    return call['env'].get('TRADER_CONFIG', default)


class TestTheConfigurationFile:
    def test_config_names_the_file_that_is_rewritten_and_shown(self, started_with_config):
        box, chosen, run = started_with_config
        assert first_line(chosen) == 'trading_mode: live'
        assert first_line(box.trader_yaml) == 'trading_mode: paper'       # the default file is left alone
        assert run.banner('Config:') == str(chosen)
        assert run.banner('Trading mode:') == 'live'

    def test_a_config_that_names_no_file_starts_nothing(self, box):
        box.write_yaml('trading_mode: paper')
        run = ended(box, '--config', str(box.root / 'missing.yaml'), '--live')
        assert run.returncode == 1 and 'config file not found' in run.output
        assert run.launches() == {} and first_line(box.trader_yaml) == 'trading_mode: paper'

    @pytest.mark.parametrize('flags, inherited, before, mode', MODE_CASES)
    def test_without_config_every_service_reads_the_file_the_launcher_rewrote(self, started, flags, inherited, before, mode):
        box, run = started(flags, inherited, before)
        for module, call in run.services().items():
            assert told_configuration_file(call, str(box.trader_yaml)) == str(box.trader_yaml), module
            assert call['arguments'] == [], module          # and nothing else on its command line

    def test_a_config_file_the_caller_had_already_exported_does_reach_the_services(self, box):
        """The nuance of BUG-89: assigning an EXPORTED variable keeps it exported, so the
        flag works exactly when TRADER_CONFIG was already in the invoking shell's environment."""
        box.write_yaml('trading_mode: paper')
        chosen = box.write_yaml('trading_mode: paper', box.root / 'chosen.yaml')
        run = start(box, '--config', str(chosen), '--live', env={'TRADER_CONFIG': str(box.trader_yaml)})
        assert first_line(chosen) == 'trading_mode: live'
        assert {told_configuration_file(call, str(box.trader_yaml)) for call in run.services().values()} == {str(chosen)}

    @pytest.mark.xfail(strict=True, reason='BUG-89: start_mmr.sh assigns --config to an unexported shell variable and '
                                           'launches the services without it, so it edits and reports one file while '
                                           'the services read ~/.config/mmr/trader.yaml')
    def test_the_file_named_with_config_is_the_file_every_service_reads(self, started_with_config):
        box, chosen, run = started_with_config
        assert run.banner('Config:') == str(chosen)
        told = {module: told_configuration_file(call, str(box.trader_yaml)) for module, call in run.services().items()}
        assert told == {module: str(chosen) for module in SERVICES}


# ═════════════════════════════════════════════════════════════════════════════════════════════
# --cli: an invocation that starts no service
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestCliMode:
    def test_cli_starts_the_cli_and_no_service(self, box):
        box.write_yaml('trading_mode: live')
        run = ended(box, '--cli', '--live')
        assert run.returncode == 0, run.output
        assert list(run.launches()) == ['trader.mmr_cli']
        cli = run.launches()['trader.mmr_cli']
        assert (cli['cmd'], cli['argv'], cli['cwd']) == ('uv', ['run', 'python', '-m', 'trader.mmr_cli'], str(box.app))
        assert cli['env']['TRADING_MODE'] == 'live'
        assert first_line(box.trader_yaml) == 'trading_mode: live'
        assert sorted(port for _, port in run.probes()) == ['42001', '42003', '42005', '7496']

    def test_cli_refuses_when_a_service_does_not_answer(self, box):
        box.write_yaml('trading_mode: live')
        box.close_ports(42005)
        run = ended(box, '--cli', '--live')
        assert run.returncode == 1 and 'strategy_service (port 42005): NOT reachable' in run.output
        assert run.launches() == {}

    def test_cli_alone_beside_a_paper_stack_names_paper_and_leaves_its_file_as_it_was(self, box):
        """Plain `--cli` - the command the banner recommends - where it does no harm: the
        file said paper and is byte for byte what it was, and the CLI is not handed an EMPTY
        mode (which the configuration refuses) but paper, or nothing so that the file decides.

        True today, and after BUG-88 is fixed whichever way. A launcher that merely stopped
        defaulting the mode under --cli would rewrite the line to `trading_mode:` - no value,
        which resolves LIVE (BUG-87) - and export an empty TRADING_MODE to the CLI."""
        box.write_yaml('trading_mode: paper')
        before = box.trader_yaml.read_bytes()
        run = ended(box, '--cli')
        assert run.returncode == 0 and list(run.launches()) == ['trader.mmr_cli'], run.output
        assert run.launches()['trader.mmr_cli']['env'].get('TRADING_MODE') in ('paper', None)
        assert box.trader_yaml.read_bytes() == before
        assert first_line(box.trader_yaml) == 'trading_mode: paper'
        assert resolved_without_a_variable(box) == 'paper'

    @pytest.mark.xfail(strict=True, reason='BUG-88: start_mmr.sh defaults the mode to paper and rewrites trading_mode '
                                           'before it reaches the --cli branch, so opening a second terminal with '
                                           '--cli turns a live stack\'s trader.yaml into paper')
    def test_cli_leaves_the_configuration_file_of_a_running_stack_alone(self, box):
        """The launcher's own banner tells the operator to run `./start_mmr.sh --cli` in
        another terminal. An invocation that starts no service changes no configuration."""
        box.write_yaml('trading_mode: live')
        before = box.trader_yaml.read_bytes()
        run = ended(box, '--cli')
        assert run.returncode == 0 and list(run.launches()) == ['trader.mmr_cli'], run.output
        assert box.trader_yaml.read_bytes() == before


# ═════════════════════════════════════════════════════════════════════════════════════════════
# Inside the container: .mmr_env decides, the flags do not
# ═════════════════════════════════════════════════════════════════════════════════════════════

def write_mmr_env(box, mode, port, account='U777'):
    """What scripts/docker-entrypoint.sh leaves in $HOME (tests/test_entrypoint_mode.py runs
    the real one); its presence is how start_mmr.sh knows it is in the container."""
    (box.home / '.mmr_env').write_text(
        'export IB_SERVER_ADDRESS="ib-gateway"\n'
        f'export IB_SERVER_PORT="{port}"\n'
        f'export TRADING_MODE="{mode}"\n'
        f'export IB_ACCOUNT="{account}"\n'
        f'export TRADER_CONFIG="{box.trader_yaml}"\n')


class TestInsideTheContainer:
    @pytest.mark.parametrize('flags', [(), ('--paper',)], ids=['no flag', 'a contradicting --paper'])
    def test_the_entrypoints_environment_file_is_the_mode_port_and_account_of_every_service(self, box, flags):
        box.write_yaml('trading_mode: paper')
        write_mmr_env(box, 'live', 4003)
        run = box.run(box.launcher, *flags, until=container_services_are_up)
        assert run.returncode is None, run.output
        for module in LONG_LIVED:
            call = run.launches()[module]
            assert call['cmd'] == 'python3', module                      # no uv in the image
            env = call['env']
            assert (env['TRADING_MODE'], env['IB_SERVER_PORT'], env['IB_SERVER_ADDRESS'], env['IB_ACCOUNT'],
                    env['TRADER_CONFIG']) == ('live', '4003', 'ib-gateway', 'U777', str(box.trader_yaml)), module
        assert first_line(box.trader_yaml) == 'trading_mode: live'
        assert set(run.probes()) == {('ib-gateway', '4003')}
        assert run.banner('Trading mode:') == 'live' and run.banner('Environment:') == 'Docker container'
        assert run.commands('docker') == [] and run.commands('docker.sh') == []
        # the scheduler is started with its named jobs, against the container's own pycron.yaml
        arguments = run.launches()['pycron.pycron']['arguments']
        assert arguments[:2] == ['--config', str(box.config_dir / 'pycron.yaml')]
        assert '--no-health-check' in arguments and arguments.count('-s') == 7


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The setup wizard: the other way a mode gets into the file
# ═════════════════════════════════════════════════════════════════════════════════════════════

def wizard(box, typed_mode, current='trading_mode: paper') -> str:
    """`./start_mmr.sh --setup` with the operator typing ``typed_mode`` at the first prompt
    and Enter at every other one. Returns the file's trading_mode line afterwards."""
    box.write_yaml(current)
    run = ended(box, '--setup', stdin=typed_mode + '\n' + '\n' * 12)
    assert run.returncode == 0 and 'Setup complete' in run.output, run.output
    assert run.launches() == {} and run.probes() == []          # the wizard starts nothing
    # Enter at every other prompt keeps what the file had: below the mode line - the other
    # mode, commented out, included - nothing moved.
    assert box.trader_yaml.read_text().split('\n', 1)[1] == REST_OF_THE_YAML
    return first_line(box.trader_yaml)


def resolved_without_a_variable(box) -> str:
    """The mode a service started by hand, with no TRADING_MODE, resolves from the file.

    Asked of the reader such a service uses - ``Container``, which reads the file through
    ``MMRConfig.from_yaml`` - with every variable that reader consults out of the way. Not of
    the pure rule underneath it: a fix of BUG-87 may land in any of the three layers, and
    the markers below have to expire wherever it does."""
    with pytest.MonkeyPatch.context() as patch:
        for name in ('TRADER_CONFIG', *(key.upper() for key in MMRConfig()._FLAT_KEY_MAP)):
            patch.delenv(name, raising=False)
        return Container(str(box.trader_yaml)).config()['trading_mode']


class TestTheSetupWizard:
    @pytest.mark.parametrize('typed, current, written', [
        ('live', 'trading_mode: paper', 'trading_mode: live'),
        ('paper', 'trading_mode: live', 'trading_mode: paper'),
        ('', 'trading_mode: live', 'trading_mode: live'),            # Enter keeps the current mode
        (' ', 'trading_mode: live', 'trading_mode: live'),           # so does a space: `read` strips it
    ])
    def test_it_writes_the_mode_typed_and_keeps_the_current_one_for_an_empty_answer(self, box, typed, current, written):
        assert wizard(box, typed, current) == written

    def test_a_capitalised_mode_is_written_as_typed_and_read_as_that_mode(self, box):
        assert wizard(box, 'Live') == 'trading_mode: Live'
        assert resolved_without_a_variable(box) == 'live'

    @pytest.mark.parametrize('typed', ['papr', 'both', 'sandbox'])
    def test_a_word_that_is_no_mode_is_written_too_and_refused_when_a_service_reads_it(self, box, typed):
        """The wizard validates nothing; the configuration does (it refuses to guess)."""
        assert wizard(box, typed) == f'trading_mode: {typed}'
        with pytest.raises(ValueError, match="trading_mode must be 'paper' or 'live'"):
            resolved_without_a_variable(box)

    @pytest.mark.parametrize('typed', ['~', 'null'])
    @pytest.mark.xfail(strict=True, reason='BUG-87: the wizard writes `~` or `null` as typed - a YAML null - into a file '
                                           'that said paper, and a null trading_mode resolves LIVE')
    def test_no_answer_to_the_mode_prompt_turns_a_paper_file_into_one_that_resolves_live(self, box, typed):
        wizard(box, typed, current='trading_mode: paper')
        try:
            mode = resolved_without_a_variable(box)
        except ValueError:
            return                      # refusing to start on it is fine
        assert mode == 'paper'


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The sandbox itself: what keeps "reaches nothing real" true
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestTheSandboxStaysClosed:
    @pytest.mark.parametrize('name', ['PATH', 'HOME'])
    def test_an_invocation_cannot_bring_its_own_path_or_home(self, box, name):
        """With a caller's PATH the launcher would find the machine's docker and uv; with a
        caller's HOME it would rewrite the machine's trader.yaml."""
        box.write_yaml('trading_mode: live')
        with pytest.raises(AssertionError, match='the sandbox decides'):
            box.run(box.launcher, '--cli', env={name: '/usr/bin'})
        assert not box.calls_file.exists()                              # nothing ran
        assert first_line(box.trader_yaml) == 'trading_mode: live'

    def test_the_launcher_and_the_recorders_work_from_a_directory_with_a_space_in_its_name(self, tmp_path):
        """pytest's temporary directory and the repository's interpreter are wherever the
        machine puts them; a recorder that could not be started would look like a service
        that was never launched."""
        box = Sandbox(tmp_path / 'a directory with spaces')
        box.write_yaml('trading_mode: live')
        run = ended(box, '--cli', '--live')
        assert run.returncode == 0 and list(run.launches()) == ['trader.mmr_cli'], run.output
        assert sorted(port for _, port in run.probes()) == ['42001', '42003', '42005', '7496']

    def test_the_entrypoint_is_not_re_rooted_into_a_directory_the_shell_would_split(self, tmp_path):
        """The entrypoint names its directory unquoted, so re-rooting it by text into such a
        path would run a different script. Refused with the remedy, not attempted."""
        box = Sandbox(tmp_path / 'a directory with spaces')
        with pytest.raises(AssertionError, match='--basetemp'):
            box.entrypoint(start_mmr_stub=True)
