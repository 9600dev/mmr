"""start_services.sh: the mode, port and configuration file the operator's command line names are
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

    The repository's start_services.sh is run WHOLE - not excerpts of it - in the sandbox of
    tests/launch_mode_sandbox.py: HOME is a temporary directory and PATH holds recorders in place
    of ``uv``, ``python3``, ``nc``, ``docker`` and ``podman``. What a service "is given" is
    read from the recorder that stood in for it: its argv and its environment. docker, uv, the
    ``mmr`` command and the running stack are never touched. Each distinct invocation is run
    once and read by every test about it.

    Two shapes of trader.yaml are used. The small one has the mode on its FIRST line and four
    other keys: enough for everything about which mode, port and file a service is given.
    The lines that READ and REWRITE the mode - the launcher's sed, the wizard's grep and sed -
    are run on the shipped config_defaults/trader.yaml as well, the file a deployment has:
    the key on line 19 of two hundred, holding what a wizard or a hand can leave there
    (``Live``, ``~``, no value, quotes, a trailing comment). On the small file a rewrite of
    line 1 only, or of a line the launcher wrote itself only, cannot be told from the real one.

    Two statements failed when this file was written and were stated as xfail(strict). Both
    are fixed and are ordinary tests now: ``--cli``, which starts no service, must not edit
    the configuration file (BUG-88: it rewrote a live stack's trader.yaml to paper), and
    the file named with ``--config`` must be the file the services read (BUG-89: they were
    launched without it). The setup wizard, the other way a mode gets
    into the file, follows, with the route by which it wrote a mode that resolves live
    (BUG-87: `~` or `null` typed at its prompt; that part is fixed too, and its test is an
    ordinary one), and a third failing statement found while putting it on the real file:
    on a first run the stack was started in the launcher's own mode, not the one the wizard
    had just written and reported (NEW-WP-20-1 / BUG-122). Decision 68 refuses that
    disagreement - nothing is started - and the statement is an ordinary test now.

    The shipped template is still ONE place for the mode line: line 19. So the wizard - its
    read and its rewrite - and the launcher inside the container are run once more on that
    file after a hand has been at it: the template's header comment taken out (the mode on
    line 10), a line of the operator's own above the shipped ones (line 20), three, a hundred
    and twenty, the key moved to the end of the file, the key stated twice, and generated
    lines above and below.

    A fourth failing statement was found there: Enter at the mode prompt of a file that
    states the mode twice ends the wizard (NEW-WP-20-2 / BUG-148; still a strict xfail: the
    owner has been asked which of two repairs decision 68 meant for it).

    Last: what keeps the sandbox itself closed, and what it reports of a script it tore down.
"""
import os
import shlex
import shutil
import time

import pytest
import yaml
from hypothesis import example, given, settings
from hypothesis import strategies as st

from launch_mode_sandbox import (
    AVAILABLE, LONG_LIVED, MODE_LINE_ELSEWHERE, REST_OF_THE_YAML, SERVICES, Sandbox, container_services_are_up,
    identity_resolved_without_a_variable, lines_that_do_not_state_the_mode, mode_lines, mode_resolved_without_a_variable,
    services_are_up, shipped_template, template_with_the_mode_line_last, template_without_its_header,
    where_the_mode_is_stated,
)

pytestmark = pytest.mark.skipif(not AVAILABLE, reason='bash scripts')

HOST_PORT = {'paper': '7497', 'live': '7496'}       # TWS / the gateway's host-side mapping


def first_line(path) -> str:
    return path.read_text().splitlines()[0]


def as_far_as_the_gateway(box, *args, env=None):
    """The launcher, run until its first look for the gateway and torn down there. By then
    it has chosen the mode, exported it, rewritten the file and printed its banner; what a
    whole start spends its two seconds on - the handshake, the services - is not waited for.
    (Everything read from such a run was settled before that first look: the file, the
    banner, the environment of the first probe.)"""
    run = box.run(box.launcher, *args, env=env, until=lambda so_far: bool(so_far.probes()))
    assert run.probes(), run.output
    return run


def exported_mode(run) -> str:
    """The TRADING_MODE the launcher's children are given at the moment it looks for the
    gateway - what every service launched after that inherits."""
    return run.commands('nc')[0]['env'].get('TRADING_MODE', '<not exported>')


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
# The rewrite, on a file a deployment has
# ═════════════════════════════════════════════════════════════════════════════════════════════
# Every trader.yaml above has `trading_mode:` as its FIRST line, and the line says `paper` or
# `live`. No deployment has that file. Theirs is the shipped config_defaults/trader.yaml, which
# start_services.sh and the entrypoint copy into place: the key on line 19, below a comment block and
# six other keys. And the line holds whatever the setup wizard was given - it writes a word as
# typed: `Live`, `papr`, pinned further down, and until BUG-87 was fixed `~` and `null` too, which
# a file can still hold - or what a hand left: no value, quotes, a trailing comment, a second
# line at the end of the file.
#
# Four wrong launchers passed every test of the three shell files: a rewrite of line 1 only; a
# rewrite of a line `trading_mode: <lower-case word>` only; a wizard that reads the current mode
# from line 1; a wizard that rewrites line 1 only. Against the real file the first leaves
# `trading_mode: live` beside services launched with TRADING_MODE=paper, and the second leaves
# `Live` and `~` (a null: live, BUG-87) where the stack is paper. "No rewrite", for every file
# there is.
#
# WHAT IS STATED, for the shipped template with any of those on its mode line: after the
# launcher has chosen its mode, EVERY line that states the key states that mode; a service
# started later by hand - no TRADING_MODE - resolves that mode from the file; and no other line
# of the file has changed.

FLAGS_FOR = {'paper': (), 'live': ('--live',)}
GATEWAY_PORT = {'paper': 4004, 'live': 4003}        # inside the container
# (what the mode line says when the launcher finds it, the mode the launcher is then started in)
LEFT_BY_THE_WIZARD = [      # it writes its answer as typed (a tilde and null too, until BUG-87 was fixed)
    pytest.param('trading_mode: Live', 'paper', id='Live, started paper'),
    pytest.param('trading_mode: Live', 'live', id='Live, started live'),        # the same word, not as the launcher spells it
    pytest.param('trading_mode: papr', 'live', id='papr, started live'),
    pytest.param('trading_mode: ~', 'live', id='a tilde, started live'),
    pytest.param('trading_mode: null', 'paper', id='null, started paper'),
    pytest.param('trading_mode: paper live', 'live', id='two words, started live'),
]
LEFT_BY_A_HAND = [
    pytest.param('trading_mode:', 'live', id='no value, started live'),
    pytest.param('trading_mode: "live"', 'paper', id='live in double quotes, started paper'),
    pytest.param("trading_mode: 'paper'", 'live', id='paper in single quotes, started live'),
    pytest.param('trading_mode:    live', 'paper', id='live after four spaces, started paper'),
    pytest.param('trading_mode: live   # was paper until the 3rd', 'paper', id='live and a trailing comment, started paper'),
    pytest.param('trading_mode: paper\t', 'live', id='paper and a trailing tab, started live'),
]
AS_SHIPPED_OR_PLAIN = [
    pytest.param('trading_mode: paper', 'live', id='paper as shipped, started live'),
    pytest.param('trading_mode: live', 'paper', id='live, started paper'),
]


def assert_only_the_mode_changed(box, was: str, mode: str, mode_lines_expected: int = 1) -> None:
    """The file now, against the text it had: every line that states the key states ``mode``
    (as a YAML reader takes it - the launcher writes the line whole, a trailing comment is not
    part of the statement), a service started by hand resolves ``mode`` from it, and every
    other line is where it was, byte for byte."""
    now = box.trader_yaml.read_text()
    assert [yaml.safe_load(line) for line in mode_lines(box.trader_yaml)] == [{'trading_mode': mode}] * mode_lines_expected
    assert resolved_without_a_variable(box) == mode
    assert lines_that_do_not_state_the_mode(now) == lines_that_do_not_state_the_mode(was)
    assert len(now.split('\n')) == len(was.split('\n'))
    assert not box.trader_yaml.with_name('trader.yaml.bak').exists()


@pytest.fixture(scope='module')
def started_on_the_template(tmp_path_factory):
    """(flags, the shipped template's mode line) -> (sandbox, the file as it was, run): one
    WHOLE start each, read by every test about it."""
    starts = {}

    def get(flags, before):
        key = (tuple(flags), before)
        if key not in starts:
            sandbox = Sandbox(tmp_path_factory.mktemp('launcher_template'))
            sandbox.write_template(before)
            was = sandbox.trader_yaml.read_text()
            starts[key] = (sandbox, was, start(sandbox, *flags))
        return starts[key]
    return get


class TestTheRewriteOnAFileADeploymentHas:
    def test_the_shipped_template_is_not_the_file_the_tests_above_use(self):
        """What makes this section worth having, held to the repository's own file: the
        key is far from the first line, and other lines mention it."""
        lines = shipped_template().split('\n')
        assert lines.index('trading_mode: paper') >= 10                 # line 19 today
        assert lines[0].startswith('#') and len(lines) > 150
        assert sum('trading_mode' in line for line in lines) > 1        # a comment names the key too
        assert yaml.safe_load(shipped_template())['trading_mode'] == 'paper'

    # On the host: everything the wizard - a host tool - can leave, and a line with no value.
    # The whole list, a hand's quotes and comments included, is run in the container (the same
    # sed, a third of the time: no container runtime is looked for there). `live` and `~`
    # turned to paper and the line as shipped turned to live are the three WHOLE starts below.
    @pytest.mark.parametrize('before, mode', LEFT_BY_THE_WIZARD + LEFT_BY_A_HAND[:1])
    def test_whatever_the_mode_line_says_it_states_the_launchers_mode_afterwards_and_nothing_else_moves(
            self, box, before, mode):
        box.write_template(before)
        was = box.trader_yaml.read_text()
        run = as_far_as_the_gateway(box, *FLAGS_FOR[mode])
        # the launcher's mode: what it exports to every child, shows, and waits for the gateway on
        assert exported_mode(run) == mode and run.banner('Trading mode:') == mode
        assert run.probes()[0] == ('127.0.0.1', HOST_PORT[mode])
        assert_only_the_mode_changed(box, was, mode)

    @pytest.mark.parametrize('mode', ['paper', 'live'])
    def test_every_line_that_states_the_mode_is_rewritten_and_a_key_that_only_begins_like_it_is_not(self, box, mode):
        """A hand set the mode by appending the key at the end of the file instead of editing
        line 19. YAML reads the LAST one - so that is the line a service started by hand
        believes - and the key above it only begins with the same letters."""
        other = 'live' if mode == 'paper' else 'paper'
        box.write_template(f'trading_mode: {mode}',             # line 19 already agrees with the launcher; the last line does not
                           below=f'\n# set by hand on the 3rd\ntrading_mode_was: {mode}\ntrading_mode: {other}\n')
        was = box.trader_yaml.read_text()
        assert resolved_without_a_variable(box) == other
        run = as_far_as_the_gateway(box, *FLAGS_FOR[mode])
        assert exported_mode(run) == mode
        assert_only_the_mode_changed(box, was, mode, mode_lines_expected=2)
        assert f'trading_mode_was: {mode}' in box.trader_yaml.read_text().split('\n')

    @pytest.mark.parametrize('flags, before, mode', [
        pytest.param((), 'trading_mode: live', 'paper', id='no flag, a template that said live'),
        pytest.param(('--live',), 'trading_mode: paper', 'live', id='--live, the template as shipped'),
        pytest.param((), 'trading_mode: ~', 'paper', id='no flag, a template the wizard left a tilde in'),
    ])
    def test_every_service_is_launched_in_the_mode_the_file_states_when_they_are_up(
            self, started_on_the_template, flags, before, mode):
        """The whole start: what each service was launched with, beside what the file a later
        process reads now says. A rewrite that does nothing to the real file leaves the two
        apart - the file `live`, the stack paper."""
        box, was, run = started_on_the_template(flags, before)
        told = {module: run.launches()[module]['env'].get('TRADING_MODE', '<not exported>')
                for module in SERVICES + ('web.app',)}
        assert told == {module: mode for module in SERVICES + ('web.app',)}
        assert run.banner('Trading mode:') == mode and run.banner('Config:') == str(box.trader_yaml)
        assert mode_lines(box.trader_yaml) == [f'trading_mode: {mode}']
        assert_only_the_mode_changed(box, was, mode)

    def test_a_launcher_that_finds_no_file_installs_the_shipped_template_and_rewrites_its_mode_line(self, box):
        """A checkout whose ~/.config/mmr has no trader.yaml yet: the template is copied into
        place and it is THAT file - line 19 - the mode goes into."""
        box.install_config_defaults()
        assert not box.trader_yaml.exists()
        run = as_far_as_the_gateway(box, '--live')
        assert exported_mode(run) == 'live'
        assert box.trader_yaml.read_text() == shipped_template('trading_mode: live')
        assert resolved_without_a_variable(box) == 'live'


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
        """The nuance of BUG-89 as it was: assigning an EXPORTED variable keeps it exported, so
        the flag worked - before the fix too - when TRADER_CONFIG was already in the invoking
        shell's environment. (It works without that now: the next test.)"""
        box.write_yaml('trading_mode: paper')
        chosen = box.write_yaml('trading_mode: paper', box.root / 'chosen.yaml')
        run = start(box, '--config', str(chosen), '--live', env={'TRADER_CONFIG': str(box.trader_yaml)})
        assert first_line(chosen) == 'trading_mode: live'
        assert {told_configuration_file(call, str(box.trader_yaml)) for call in run.services().values()} == {str(chosen)}

    def test_the_file_named_with_config_is_the_file_every_service_reads(self, started_with_config):
        """(BUG-89, a strict xfail until it was fixed: start_services.sh assigned --config to an
        unexported shell variable and launched the services without it, so it edited and
        reported one file while the services read ~/.config/mmr/trader.yaml. The table around
        this case is tests/test_launcher_config_flag.py.)"""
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

    def test_cli_leaves_the_configuration_file_of_a_running_stack_alone(self, box):
        """The launcher's own banner tells the operator to run `./scripts/start_services.sh --cli` in
        another terminal. An invocation that starts no service changes no configuration.

        (BUG-88, a strict xfail until it was fixed: the launcher defaulted the mode to paper
        and rewrote trading_mode before it reached the --cli branch, so opening a second
        terminal turned a live stack's trader.yaml into paper. The table around this case is
        tests/test_launcher_cli_writes_nothing.py.)"""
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
    the real one); its presence is how start_services.sh knows it is in the container."""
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

    @pytest.mark.parametrize('before, mode', AS_SHIPPED_OR_PLAIN + LEFT_BY_THE_WIZARD + LEFT_BY_A_HAND)
    def test_the_mode_line_of_a_file_shaped_like_the_mounted_one_states_the_containers_mode(self, box, before, mode):
        """The file a container has is the shipped template (the entrypoint installs it into
        the mounted ~/.config/mmr): the key on line 19, holding what the wizard or a hand left
        there. Whatever that is, once the launcher has read the entrypoint's environment file
        the line states the container's mode and nothing else in the file has moved."""
        box.write_template(before)
        was = box.trader_yaml.read_text()
        gateway_port = GATEWAY_PORT[mode]
        write_mmr_env(box, mode, gateway_port)
        run = as_far_as_the_gateway(box)
        assert exported_mode(run) == mode and run.probes()[0] == ('ib-gateway', str(gateway_port))
        assert run.banner('Trading mode:') == mode and run.banner('Environment:') == 'Docker container'
        assert_only_the_mode_changed(box, was, mode)

    # Every mounted file above has its mode line where the template has it, on line 19; only the
    # HOST launcher was given a file whose line is somewhere else. A launcher that, in the
    # container, rewrites the first nineteen lines and no more passed every test of the three
    # shell files - and leaves the mounted file of every operator who has written a note above the
    # shipped lines saying one mode while the container runs in the other.

    @pytest.mark.parametrize('before, mode', AS_SHIPPED_OR_PLAIN)
    @pytest.mark.parametrize('where', list(MODE_LINE_ELSEWHERE))
    def test_the_mode_line_of_a_mounted_file_states_the_containers_mode_wherever_it_is(self, box, where, before, mode):
        was = MODE_LINE_ELSEWHERE[where](before)
        [line] = where_the_mode_is_stated(was)
        assert line != 19                                   # one mode line, and not where the template has it
        box.trader_yaml.write_text(was)
        assert resolved_without_a_variable(box) != mode
        write_mmr_env(box, mode, GATEWAY_PORT[mode])
        run = as_far_as_the_gateway(box)
        assert exported_mode(run) == mode and run.banner('Environment:') == 'Docker container'
        assert_only_the_mode_changed(box, was, mode)

    @pytest.mark.parametrize('mode', ['paper', 'live'])
    def test_every_line_of_a_mounted_file_that_states_the_mode_is_rewritten(self, box, mode):
        """The host test of the same name, in the container: the key appended at the end by a
        hand, below line 19 which already agrees - YAML reads the LAST."""
        other = 'live' if mode == 'paper' else 'paper'
        box.write_template(f'trading_mode: {mode}',
                           below=f'\n# set by hand on the 3rd\ntrading_mode_was: {mode}\ntrading_mode: {other}\n')
        was = box.trader_yaml.read_text()
        assert resolved_without_a_variable(box) == other
        write_mmr_env(box, mode, GATEWAY_PORT[mode])
        run = as_far_as_the_gateway(box)
        assert exported_mode(run) == mode
        assert_only_the_mode_changed(box, was, mode, mode_lines_expected=2)
        assert f'trading_mode_was: {mode}' in box.trader_yaml.read_text().split('\n')


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The setup wizard: the other way a mode gets into the file
# ═════════════════════════════════════════════════════════════════════════════════════════════

def wizard(box, typed_mode, current='trading_mode: paper') -> str:
    """`./scripts/start_services.sh --setup` with the operator typing ``typed_mode`` at the first prompt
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
    return mode_resolved_without_a_variable(box.trader_yaml, box.home)


class TestTheSetupWizard:
    @pytest.mark.parametrize('typed, current, written', [
        ('live', 'trading_mode: paper', 'trading_mode: live'),
        ('paper', 'trading_mode: live', 'trading_mode: paper'),
        ('', 'trading_mode: live', 'trading_mode: live'),            # Enter keeps the current mode
        (' ', 'trading_mode: live', 'trading_mode: live'),           # so does a space: `read` strips it
    ])
    def test_it_writes_the_mode_typed_and_keeps_the_current_one_for_an_empty_answer(self, box, typed, current, written):
        assert wizard(box, typed, current) == written

    def test_a_capitalised_mode_is_written_lower_case_and_read_as_that_mode(self, box):
        """(Decision 14c. Until then it was written as typed: `trading_mode: Live`.)"""
        assert wizard(box, 'Live') == 'trading_mode: live'
        assert resolved_without_a_variable(box) == 'live'

    @pytest.mark.parametrize('typed', ['papr', 'both', 'sandbox'])
    def test_a_word_that_is_no_mode_is_asked_again_and_never_written(self, box, typed):
        """The wizard accepts paper or live and nothing else (decision 14c; until then it
        validated nothing, wrote the word, and the configuration refused it when a service
        read the file). The Enter that follows the refused word keeps the mode the file has.
        The table around this case is tests/test_launcher_wizard_paper_or_live.py."""
        assert wizard(box, typed, current='trading_mode: live') == 'trading_mode: live'
        assert resolved_without_a_variable(box) == 'live'

    @pytest.mark.parametrize('typed', ['~', 'null'])
    def test_no_answer_to_the_mode_prompt_turns_a_paper_file_into_one_that_resolves_live(self, box, typed):
        """(BUG-87, a strict xfail until its wizard part was fixed: the wizard wrote `~` or
        `null` as typed - a YAML null - into a file that said paper, and a null trading_mode
        resolves LIVE. It asks again now, and the Enter that follows keeps `paper`. The table
        around this case is tests/test_launcher_wizard_null_mode.py.)"""
        wizard(box, typed, current='trading_mode: paper')
        try:
            mode = resolved_without_a_variable(box)
        except ValueError:
            return                      # refusing to start on it is fine
        assert mode == 'paper'


def wizard_on_the_shipped_template(box, typed_mode, current) -> str:
    """``wizard`` on the file a deployment has: the shipped template with ``current`` on its
    mode line (line 19). Returns that line afterwards; every other line of the file is held
    to what it was, byte for byte (Enter at every other prompt keeps what the file had)."""
    box.write_template(current)
    was = box.trader_yaml.read_text()
    run = ended(box, '--setup', stdin=typed_mode + '\n' + '\n' * 12)
    assert run.returncode == 0 and 'Setup complete' in run.output, run.output
    assert run.launches() == {} and run.probes() == []          # the wizard starts nothing
    now = box.trader_yaml.read_text()
    assert lines_that_do_not_state_the_mode(now) == lines_that_do_not_state_the_mode(was)
    assert not box.trader_yaml.with_name('trader.yaml.bak').exists()
    [line] = mode_lines(box.trader_yaml)
    return line


FIRST_RUNS = [      # the wizard's answer is not the mode the launcher would start (its flag, or paper)
    pytest.param(('--live',), 'paper', id='--live, and `paper` typed at the wizard'),
    pytest.param((), 'live', id='no flag, and `live` typed at the wizard'),
]
FIRST_RUNS_THAT_AGREE = [
    pytest.param(('--live',), 'live', id='--live, and `live` typed at the wizard'),
    pytest.param((), 'paper', id='no flag, and `paper` typed at the wizard'),
]


@pytest.fixture(scope='module')
def first_run(tmp_path_factory):
    """(flags, the mode typed at the wizard) -> (sandbox, run, the modes the output reports in
    order, the modes the services were given): a FIRST run - no ~/.config/mmr at all, the
    shipped defaults beside the launcher - answered `y` at "Start services now?". One each."""
    runs = {}

    def get(flags, typed):
        key = (tuple(flags), typed)
        if key not in runs:
            sandbox = Sandbox(tmp_path_factory.mktemp('first_run'))
            shutil.rmtree(sandbox.config_dir)
            sandbox.install_config_defaults()
            run = sandbox.run(sandbox.launcher, *flags, stdin=typed + '\n' + '\n' * 7 + 'y\n', until=services_are_up)
            reported = [line.split(':', 1)[1].strip() for line in run.output.splitlines()
                        if line.strip().startswith('Trading mode:')]
            started = {call['env'].get('TRADING_MODE', '<not exported>') for call in run.services().values()}
            runs[key] = (sandbox, run, reported, started)
        return runs[key]
    return get


class TestTheSetupWizardOnTheFileADeploymentHas:
    """The wizard tests above run on a file whose mode is its first line. On the shipped
    template the same answers have to find line 19 - to READ the current mode (what Enter
    keeps, and what the prompt offers) and to WRITE the new one."""

    @pytest.mark.parametrize('typed, current, written', [
        ('live', 'trading_mode: paper', 'trading_mode: live'),
        ('paper', 'trading_mode: live', 'trading_mode: paper'),
        # over what an earlier run of the wizard, or a hand, left on the line
        ('paper', 'trading_mode: Live', 'trading_mode: paper'),
        ('paper', 'trading_mode: ~', 'trading_mode: paper'),
        ('live', 'trading_mode: papr', 'trading_mode: live'),
        ('live', 'trading_mode:', 'trading_mode: live'),
        ('paper', 'trading_mode: "live"', 'trading_mode: paper'),
    ])
    def test_the_mode_typed_is_written_on_the_templates_mode_line_whatever_it_said(self, box, typed, current, written):
        assert wizard_on_the_shipped_template(box, typed, current) == written
        assert resolved_without_a_variable(box) == typed

    @pytest.mark.parametrize('current, mode', [
        ('trading_mode: live', 'live'),
        ('trading_mode: paper', 'paper'),
        ('trading_mode: Live', 'live'),                 # a capital L (an older wizard wrote it as typed): still
                                                        # offered, still kept - written back lower-case (decision 14c)
    ])
    def test_enter_keeps_the_mode_the_templates_mode_line_has(self, box, current, mode):
        """The current mode is read from wherever the line is. A wizard that looked for it
        on the first line would find none, offer `paper`, and an operator pressing Enter
        through the prompts of a live installation would be handed a paper file."""
        assert wizard_on_the_shipped_template(box, '', current) == f'trading_mode: {mode}'
        assert resolved_without_a_variable(box) == mode

    def test_enter_on_a_line_with_no_value_writes_paper(self, box):
        """Nothing to keep: the wizard's own default, the safe one."""
        assert wizard_on_the_shipped_template(box, '', 'trading_mode:') == 'trading_mode: paper'

    def test_every_answer_lands_on_the_templates_own_line_and_a_service_then_resolves_them(self, box):
        """All eight prompts answered, on the shipped template: each answer is on the line of
        its own key - the mode's, the accounts' and the ports' among them, none of them near
        the top of the file - and no other line has moved. What a service then resolves from
        the file is what was typed."""
        box.write_template()
        was = box.trader_yaml.read_text().split('\n')
        answers = {
            'trading_mode: paper': ('live', 'trading_mode: live'),
            'ib_server_address: 127.0.0.1': ('10.9.8.7', 'ib_server_address: 10.9.8.7'),
            "ib_paper_account: ''": ('DU555', 'ib_paper_account: DU555'),
            "ib_live_account: ''": ('U555', 'ib_live_account: U555'),
            'ib_paper_port: 7497': ('14004', 'ib_paper_port: 14004'),
            'ib_live_port: 7496': ('14003', 'ib_live_port: 14003'),
            "massive_api_key: ''": ('pk_scratch_1234', "massive_api_key: 'pk_scratch_1234'"),
            'duckdb_path: ~/.local/share/mmr/data/mmr.duckdb': ('/srv/mmr/mmr.duckdb', 'duckdb_path: /srv/mmr/mmr.duckdb'),
        }
        assert all(was.count(line) == 1 for line in answers), 'the shipped template no longer has these eight lines'
        run = ended(box, '--setup', stdin=''.join(typed + '\n' for typed, _ in answers.values()))
        assert run.returncode == 0 and 'Setup complete' in run.output, run.output
        assert box.trader_yaml.read_text().split('\n') == [answers[line][1] if line in answers else line for line in was]
        assert identity_resolved_without_a_variable(box.trader_yaml, box.home) == ('live', 'U555', 14003, False)

    def test_on_a_first_run_the_wizard_edits_the_template_the_launcher_has_just_installed(self, box):
        """No ~/.config/mmr at all: the launcher copies the shipped defaults there and runs
        the wizard on them: the file is the template with the typed mode on its mode line.

        (Restated for decision 68. This run has no flag and `live` typed: the wizard's mode is
        not the one the launcher would start. Until then the launcher went on to ask whether
        to start and, with `n`, ended with status 0. The disagreement is refused now, before
        that question: status 1, both modes stated, nothing started, and the file keeps what
        the wizard wrote.)"""
        shutil.rmtree(box.config_dir)
        box.install_config_defaults()
        run = ended(box, stdin='live\n' + '\n' * 7 + 'n\n')
        assert 'First run detected' in run.output and 'Setup complete' in run.output, run.output
        assert run.returncode == 1, run.output
        refusal = run.output.split('Setup complete', 1)[1]
        assert 'wrote trading_mode: live' in refusal and 'in paper mode' in refusal, run.output
        assert './scripts/start_services.sh --live' in refusal and './scripts/start_services.sh --paper' in refusal, run.output
        assert run.launches() == {} and run.probes() == []
        assert box.trader_yaml.read_text() == shipped_template('trading_mode: live')

    @pytest.mark.parametrize('flags, typed', FIRST_RUNS_THAT_AGREE)
    def test_on_a_first_run_answered_y_the_file_states_the_one_mode_the_services_were_given(self, first_run, flags, typed):
        """The same first run with `y`, the wizard's answer being the mode the launcher would
        start: the wizard writes the answer, reports it under "Setup complete", and the stack
        is started. Every service is given that ONE mode, and the file a later process reads
        states it.

        (Restated for decision 68: until then this was stated for the two FIRST_RUNS, whose
        answer is NOT the launcher's mode, and required the stack to start for them - in
        whichever mode. They are the next test now.)"""
        box, run, reported, started = first_run(flags, typed)
        assert 'First run detected' in run.output and 'Setup complete' in run.output, run.output
        assert reported[:1] == [typed]                                  # the wizard's summary names the answer
        assert set(run.services()) == set(SERVICES) and len(started) == 1, run.output
        [mode] = started
        assert mode == typed
        assert mode_lines(box.trader_yaml) == [f'trading_mode: {mode}']
        assert resolved_without_a_variable(box) == mode

    @pytest.mark.parametrize('flags, typed', FIRST_RUNS)
    def test_on_a_first_run_answered_y_nothing_is_started_when_the_answer_is_not_the_launchers_mode(
            self, first_run, flags, typed):
        """The two disagreeing first runs with `y`: the wizard writes the answer and reports
        it under "Setup complete" - and nothing starts. The launcher ends with status 1, and
        the file a later process reads still states what the wizard wrote."""
        box, run, reported, started = first_run(flags, typed)
        assert 'First run detected' in run.output and 'Setup complete' in run.output, run.output
        assert reported == [typed]                  # the wizard's summary names the answer; no launcher banner follows
        assert run.returncode == 1 and run.services() == {} and run.launches() == {} and run.probes() == [], run.output
        assert mode_lines(box.trader_yaml) == [f'trading_mode: {typed}']
        assert resolved_without_a_variable(box) == typed

    @pytest.mark.parametrize('flags, typed', FIRST_RUNS)
    def test_on_a_first_run_the_stack_is_started_in_the_mode_the_wizard_has_just_reported(self, first_run, flags, typed):
        """They are started in the mode that was reported - `Trading mode: paper`, a moment
        earlier, under "Setup complete" - or not at all.

        (NEW-WP-20-1 / BUG-122, a strict xfail until decision 68 was built: the launcher's own
        mode - its flag, or paper - was written over the answer and was what the services
        got, so the operator who typed `paper` and read `Trading mode: paper` had a live
        stack. The contradiction is refused now: nothing is started. What this rests on -
        the summary names the answer, the launcher ends by itself - is the passing test
        above; tests/test_launcher_first_run_mode.py has the table around these two cases.)"""
        box, run, reported, started = first_run(flags, typed)
        assert started <= {typed}, (
            f'the wizard reported "Trading mode: {reported[0]}"; the services were started {sorted(started)} '
            f'and the file now says {mode_lines(box.trader_yaml)}')


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The setup wizard, wherever the mode line is
# ═════════════════════════════════════════════════════════════════════════════════════════════
# Every wizard test on the shipped template above leaves its mode line where the template has
# it: on line 19, as it was line 1 on the small file. One position each. A wizard that rewrites
# the first nineteen lines and no more, and one that looks for the current mode in the first
# nineteen lines and no further, passed every test of the three shell files. On the template with
# three lines of the operator's own above the shipped ones - the mode on line 22 - the first is
# told `live`, reports "Trading mode: live" and leaves `trading_mode: paper` in the file; the
# second is handed Enter on a file that says live and writes `trading_mode: paper`.
#
# WHAT IS STATED, for a file whose mode line is anywhere: the mode the wizard REPORTS under
# "Setup complete" is the mode every line of the file that states the key then states, and the
# mode a service started by hand resolves from it - the one typed, or for Enter the one the file
# had - and no other line of the file has moved.

def wizard_on(box, text: str, typed_mode: str) -> tuple:
    """`./scripts/start_services.sh --setup` on a trader.yaml that holds ``text``: the operator types
    ``typed_mode`` at the first prompt and Enter at every other one. Returns (the lines of the
    file that state the mode afterwards, what the wizard reported as the mode under "Setup
    complete"). Every other line of the file is held to what it was, where it was."""
    box.trader_yaml.write_text(text)
    run = ended(box, '--setup', stdin=typed_mode + '\n' + '\n' * 12)
    assert run.returncode == 0 and 'Setup complete' in run.output, run.output
    assert run.launches() == {} and run.probes() == []          # the wizard starts nothing
    now = box.trader_yaml.read_text()
    assert lines_that_do_not_state_the_mode(now) == lines_that_do_not_state_the_mode(text)
    assert len(now.split('\n')) == len(text.split('\n'))
    assert not box.trader_yaml.with_name('trader.yaml.bak').exists()
    summary = run.output.split('Setup complete', 1)[1]
    reported = [line.split(':', 1)[1].strip() for line in summary.splitlines() if line.strip().startswith('Trading mode:')]
    return mode_lines(box.trader_yaml), reported


def stated_twice(line_19: str, last_line: str, between: str = '') -> str:
    """The shipped template with ``line_19`` on its mode line and the key AGAIN as the last
    line of the file, where a hand that appends rather than edits puts it. YAML reads the last."""
    return shipped_template(line_19) + f'\n# set by hand on the 3rd\n{between}{last_line}\n'


# What an operator writes into the file besides the shipped lines. Three of them look like the
# mode line to a pattern that is not anchored, or not at the start of a line: a comment that
# names the key (with and without a space), a key that only begins like it, the key NESTED under
# another - none of them is the service's mode, and none may be read or rewritten as it.
OF_THE_OPERATORS_OWN = [
    "# a note of the operator's\n", '\n', '# trading_mode: live      <- what it said until the 3rd\n',
    '#trading_mode: paper\n', 'deployment_note: kept\n', 'trading_mode_was: live\n', 'notes:\n  trading_mode: papr\n',
]


def lines_of_the_operators_own(at_most: int):
    return st.lists(st.sampled_from(OF_THE_OPERATORS_OWN), max_size=at_most).map(''.join)


# The wizard's eight prompts, in order: (the line the shipped template has for the key, what is
# typed at its prompt, the line afterwards). No answer is the wizard's own default for its key, and
# the accounts are of the length IBKR issues.
EVERY_ANSWER = [
    ('trading_mode: paper', 'live', 'trading_mode: live'),
    ('ib_server_address: 127.0.0.1', '10.9.8.7', 'ib_server_address: 10.9.8.7'),
    ("ib_paper_account: ''", 'DU1234567', 'ib_paper_account: DU1234567'),
    ("ib_live_account: ''", 'U12345678', 'ib_live_account: U12345678'),
    ('ib_paper_port: 7497', '14004', 'ib_paper_port: 14004'),
    ('ib_live_port: 7496', '14003', 'ib_live_port: 14003'),
    ("massive_api_key: ''", 'pk_scratch_1234', "massive_api_key: 'pk_scratch_1234'"),
    ('duckdb_path: ~/.local/share/mmr/data/mmr.duckdb', '/srv/mmr/mmr.duckdb', 'duckdb_path: /srv/mmr/mmr.duckdb'),
]


class TestTheSetupWizardWhereverTheModeLineIs:
    def test_none_of_these_files_has_its_mode_line_where_the_template_has_it(self):
        """What the section rests on, held to the repository's own file: one has the line
        ABOVE where the template has it; the nearest below has it ONE line further down; the
        furthest on the last line of the file - beyond anything a bound on "the first N
        lines" reaches."""
        [shipped] = where_the_mode_is_stated(shipped_template())
        texts = [build('trading_mode: live') for build in MODE_LINE_ELSEWHERE.values()]
        at = [where_the_mode_is_stated(text) for text in texts]
        assert shipped == 19 and at[0] == [10]
        assert at[1:] == [[shipped + 1], [shipped + 3], [shipped + 120], [len(texts[-1].rstrip('\n').split('\n'))]]
        assert len(texts[-1].split('\n')) > 200
        for text in texts:                              # ... and each is a file a service reads as live
            assert yaml.safe_load(text)['trading_mode'] == 'live'
        assert sum('trading_mode' in line for line in texts[2].split('\n')[:3]) == 1    # a comment above names the key

    @pytest.mark.parametrize('typed, current', [
        ('live', 'trading_mode: paper'),
        ('paper', 'trading_mode: live'),
        ('paper', 'trading_mode: Live'),                # over what an earlier run of the wizard left
    ])
    @pytest.mark.parametrize('where', list(MODE_LINE_ELSEWHERE))
    def test_the_mode_typed_is_written_and_reported_wherever_the_mode_line_is(self, box, where, typed, current):
        lines, reported = wizard_on(box, MODE_LINE_ELSEWHERE[where](current), typed)
        assert reported == [typed]
        assert lines == [f'trading_mode: {typed}'], f'the wizard reported "Trading mode: {typed}"; the file says {lines}'
        assert resolved_without_a_variable(box) == typed

    @pytest.mark.parametrize('current, mode', [
        ('trading_mode: live', 'live'),
        ('trading_mode: paper', 'paper'),
        ('trading_mode: Live', 'live'),                 # as an older wizard wrote it for a capital L
    ])
    @pytest.mark.parametrize('where', list(MODE_LINE_ELSEWHERE))
    def test_enter_keeps_the_mode_wherever_the_mode_line_is(self, box, where, current, mode):
        """An operator pressing Enter through the prompts of a live installation is handed
        the file they had: the same mode, on the same line, and nothing else touched. (The
        same mode LINE, byte for byte, but for a capitalised mode: decision 14c has it
        written back lower-case.)"""
        text = MODE_LINE_ELSEWHERE[where](current)
        kept = f'trading_mode: {mode}'
        lines, reported = wizard_on(box, text, '')
        assert lines == [kept] and reported == [mode]
        assert box.trader_yaml.read_text() == '\n'.join(kept if line == current else line for line in text.split('\n'))
        assert resolved_without_a_variable(box) == mode

    @pytest.mark.parametrize('typed', ['paper', 'live'])
    @pytest.mark.parametrize('already_says_it', ['line 19', 'the last line'])
    def test_the_mode_typed_is_written_on_every_line_that_states_the_mode(self, box, typed, already_says_it):
        """The file the launcher's own rewrite is held to: the key on line 19 and AGAIN at the
        end, appended by a hand. One of the two already says what is typed; the other is the
        one a wizard that stops at its first match, or writes its last only, leaves behind."""
        other = 'live' if typed == 'paper' else 'paper'
        line_19, last_line = (typed, other) if already_says_it == 'line 19' else (other, typed)
        text = stated_twice(f'trading_mode: {line_19}', f'trading_mode: {last_line}', between=f'trading_mode_was: {other}\n')
        lines, reported = wizard_on(box, text, typed)
        assert lines == [f'trading_mode: {typed}'] * 2 and reported == [typed]
        assert resolved_without_a_variable(box) == typed
        assert f'trading_mode_was: {other}' in box.trader_yaml.read_text().split('\n')

    @pytest.mark.parametrize('where', list(MODE_LINE_ELSEWHERE))
    def test_every_answer_lands_on_the_line_of_its_own_key_wherever_the_lines_are_and_enter_then_keeps_it(self, box, where):
        """The mode is one of eight keys the wizard reads and rewrites the same way, and the
        account and the port decide what a service trades on as the mode does. All eight
        prompts answered, on each of the five files: every answer is on the line of its own
        key - wherever that now is - no other line has moved, and a service resolves what was
        typed. Then the wizard again, Enter at every prompt: it finds each answer where it
        is, and the file is byte for byte what it was."""
        text = MODE_LINE_ELSEWHERE[where]('trading_mode: paper')
        was = text.split('\n')
        assert all(was.count(line) == 1 for line, _, _ in EVERY_ANSWER), 'the shipped template no longer has these eight lines'
        box.trader_yaml.write_text(text)
        run = ended(box, '--setup', stdin=''.join(typed + '\n' for _, typed, _ in EVERY_ANSWER))
        assert run.returncode == 0 and 'Setup complete' in run.output, run.output
        answered = {line: afterwards for line, _, afterwards in EVERY_ANSWER}
        with_every_answer = box.trader_yaml.read_text()
        assert with_every_answer.split('\n') == [answered.get(line, line) for line in was]
        assert identity_resolved_without_a_variable(box.trader_yaml, box.home) == ('live', 'U12345678', 14003, False)

        run = ended(box, '--setup', stdin='\n' * 13)
        assert run.returncode == 0 and 'Setup complete' in run.output, run.output
        assert box.trader_yaml.read_text() == with_every_answer

    @given(above=lines_of_the_operators_own(60), below=lines_of_the_operators_own(6),
           template=st.sampled_from([shipped_template, template_without_its_header, template_with_the_mode_line_last]),
           current=st.sampled_from(['paper', 'live']), typed=st.sampled_from(['paper', 'live', '']))
    # the nearest file to the shipped one: a single line above it, the mode typed and Enter
    @example(above="# a note of the operator's\n", below='', template=shipped_template, current='paper', typed='live')
    @example(above="# a note of the operator's\n", below='', template=shipped_template, current='live', typed='')
    # ... and far from it: the key at the end or near the top, more of the operator's own on either side
    @example(above='notes:\n  trading_mode: papr\n' * 40, below='trading_mode_was: live\n',
             template=template_with_the_mode_line_last, current='live', typed='')
    @example(above='#trading_mode: paper\n' * 150, below='', template=shipped_template, current='live', typed='paper')
    @example(above='', below='deployment_note: kept\n', template=template_without_its_header, current='live', typed='')
    @settings(max_examples=12, deadline=None)
    def test_for_any_lines_of_the_operators_own_around_it_the_wizard_reads_and_writes_the_mode_line(
            self, tmp_path_factory, above, below, template, current, typed):
        """For ANY number of lines of the operator's own above the shipped ones and below
        them - notes, keys of their own, lines that only look like the mode line - with the
        mode line where the template has it, moved to the end, or nearer the top because the
        template's own header was taken out: the wizard writes the mode typed, or on Enter
        keeps the one the file had, on that line; it reports that mode; a service started by
        hand resolves it; and no other line has moved."""
        text = above + template(f'trading_mode: {current}') + below
        assert len(where_the_mode_is_stated(text)) == 1
        box = Sandbox(tmp_path_factory.mktemp('wizard'))
        lines, reported = wizard_on(box, text, typed)
        expected = typed or current
        assert reported == [expected]
        assert lines == [f'trading_mode: {expected}'], (
            f'the mode line was line {where_the_mode_is_stated(text)}; the wizard reported "Trading mode: {expected}" '
            f'and the file says {lines}')
        assert resolved_without_a_variable(box) == expected

    # ── a file that states the mode twice, and Enter ────────────────────────────────────────────

    @pytest.mark.parametrize('line_19, last_line', [('paper', 'live'), ('live', 'paper')])
    def test_enter_on_a_file_that_states_the_mode_twice_never_changes_the_mode_a_service_resolves(
            self, box, line_19, last_line):
        """YAML reads the LAST line, so that is the installation's mode. Whatever else the
        wizard does with such a file when it is handed Enter - today it stops (NEW-WP-20-2,
        below) - the mode a service resolves afterwards is the one it resolved before. A
        wizard that kept the FIRST line's mode would turn a live installation into a paper
        one, or a paper one live, on Enter."""
        box.trader_yaml.write_text(stated_twice(f'trading_mode: {line_19}', f'trading_mode: {last_line}'))
        assert resolved_without_a_variable(box) == last_line
        run = ended(box, '--setup', stdin='\n' * 13)
        assert run.launches() == {} and run.probes() == []
        assert resolved_without_a_variable(box) == last_line
        assert not box.trader_yaml.with_name('trader.yaml.bak').exists()

    @pytest.mark.parametrize('line_19, last_line', [('paper', 'live'), ('live', 'paper')])
    @pytest.mark.xfail(strict=True, reason='decision needed: 68 (BUG-148 half). '
                                           'NEW-WP-20-2: on a trader.yaml that states trading_mode twice, Enter at the '
                                           'setup wizard\'s mode prompt makes its "current mode" two words with a newline '
                                           'between them; sed refuses the replacement and, under set -e, the wizard ends '
                                           'with status 1 at its first prompt - no other prompt is reached')
    def test_enter_on_a_file_that_states_the_mode_twice_keeps_that_mode_and_the_wizard_goes_on(self, box, line_19, last_line):
        """The right behaviour: Enter keeps the mode the installation has, and the wizard
        carries on to its other prompts and its summary - as it does on a file that states
        the mode once. (That the mode is not CHANGED is the passing test above, so this
        cannot fail for that reason unseen.)"""
        box.trader_yaml.write_text(stated_twice(f'trading_mode: {line_19}', f'trading_mode: {last_line}'))
        run = ended(box, '--setup', stdin='\n' * 13)
        assert run.returncode == 0 and 'Setup complete' in run.output, run.output
        assert resolved_without_a_variable(box) == last_line


# ═════════════════════════════════════════════════════════════════════════════════════════════
# "Start services now? [Y/n]": the services are started on a yes, and on nothing else
# ═════════════════════════════════════════════════════════════════════════════════════════════
# BUG-200. The first run of the launcher ends its wizard with that question, and the answer was
# compared with `n`, `N` and `no` only: every other word fell through to the launch. `No`, `NO`,
# `nope`, `q` and any slip of the hand started the three services - on the live account under
# `--live`. Measured in this sandbox before the repair: each of those four words, with no flag and
# with --live, launched data_service, trader_service and strategy_service.
#
# WHAT IS STATED
#   1. Enter, `y` and `yes` (any case) start the services, as they did.
#   2. `n` and `no` (any case) decline: status 0, "Start services later with: ./scripts/start_services.sh",
#      nothing started.
#   3. Any other answer is not taken for a yes: the launcher says which answers it understands
#      and asks again - as often as it takes.
#   4. When the input ends with the question open, nothing is started and the status is 1.
# In every case the file is what the wizard left.

NOT_AN_ANSWER = 'is neither a yes nor a no'       # what the launcher says before it asks again
DECLINED = 'Start services later with: ./scripts/start_services.sh'
NO_FLAG_OR_LIVE = [pytest.param((), 'paper', id='no flag'), pytest.param(('--live',), 'live', id='--live')]


def first_run_asked(box, flags, *answers):
    """A FIRST run (no ~/.config/mmr, the shipped defaults beside the launcher) with Enter at
    each of the wizard's eight prompts - its mode prompt offers the launcher's own mode, so the
    two agree and the question is reached - and then ``answers``, one a line, at "Start services
    now?". The input ends after the last of them."""
    shutil.rmtree(box.config_dir)
    box.install_config_defaults()
    run = ended(box, *flags, stdin='\n' * 8 + ''.join(answer + '\n' for answer in answers))
    assert 'First run detected' in run.output and 'Setup complete' in run.output, run.output
    return run


def assert_nothing_was_started(box, run, mode):
    """Not a service, not a probe for the gateway, not a look for a container runtime; and
    trader.yaml is what the wizard left: the shipped template with the wizard's mode."""
    assert run.calls == [], run.calls
    assert box.trader_yaml.read_text() == shipped_template(f'trading_mode: {mode}')
    assert not box.trader_yaml.with_name('trader.yaml.bak').exists()


class TestStartServicesNow:
    @pytest.mark.parametrize('flags, mode', NO_FLAG_OR_LIVE)
    @pytest.mark.parametrize('word', ['nope', 'q', 'yikes', 'noo', 'yes.'])
    def test_a_word_that_is_neither_a_yes_nor_a_no_starts_nothing_and_is_asked_again(self, box, flags, mode, word):
        """... and the `n` that follows declines. (Today's launcher starts the stack at the
        word; one that takes every word beginning with y for a yes starts it at `yikes`.)"""
        run = first_run_asked(box, flags, word, 'n')
        assert run.returncode == 0, run.output
        assert run.output.count(NOT_AN_ANSWER) == 1 and DECLINED in run.output, run.output
        assert_nothing_was_started(box, run, mode)

    @pytest.mark.parametrize('flags, mode', NO_FLAG_OR_LIVE)
    @pytest.mark.parametrize('word', ['No', 'NO', 'nO', 'N', ' no '])
    def test_a_no_in_any_case_declines_at_once(self, box, flags, mode, word):
        """`No` and `NO` started the stack. The `y` queued behind the answer is never read."""
        run = first_run_asked(box, flags, word, 'y')
        assert run.returncode == 0, run.output
        assert NOT_AN_ANSWER not in run.output and DECLINED in run.output, run.output
        assert_nothing_was_started(box, run, mode)

    @pytest.mark.parametrize('flags, mode', NO_FLAG_OR_LIVE)
    @pytest.mark.parametrize('yes', ['Y', 'yes', 'YES', '', ' y '])
    def test_enter_and_a_yes_in_any_case_start_the_three_services(self, box, flags, mode, yes):
        """(A control: these started the stack before, and still do - in the mode the wizard
        reported.)"""
        run = first_run_asked(box, flags, yes)
        assert run.returncode is None, f'the launcher ended by itself:\n{run.output}'
        assert NOT_AN_ANSWER not in run.output and DECLINED not in run.output
        assert set(run.services()) == set(SERVICES)
        assert {call['env'].get('TRADING_MODE') for call in run.services().values()} == {mode}

    @pytest.mark.parametrize('flags, mode', NO_FLAG_OR_LIVE)
    def test_after_a_word_it_does_not_know_a_yes_still_starts_the_services(self, box, flags, mode):
        run = first_run_asked(box, flags, 'q', 'yes')
        assert run.returncode is None, f'the launcher ended by itself:\n{run.output}'
        assert run.output.count(NOT_AN_ANSWER) == 1
        assert set(run.services()) == set(SERVICES)
        assert {call['env'].get('TRADING_MODE') for call in run.services().values()} == {mode}

    @pytest.mark.parametrize('flags, mode', NO_FLAG_OR_LIVE)
    def test_it_asks_again_as_often_as_it_takes(self, box, flags, mode):
        """A launcher that asks again once and then starts would start here at the second
        `q`."""
        run = first_run_asked(box, flags, 'q', 'q', 'nope', 'No')
        assert run.returncode == 0, run.output
        assert run.output.count(NOT_AN_ANSWER) == 3 and DECLINED in run.output, run.output
        assert_nothing_was_started(box, run, mode)

    @pytest.mark.parametrize('flags, mode', NO_FLAG_OR_LIVE)
    @pytest.mark.parametrize('before_the_end', [(), ('q',), ('nope', 'q')], ids=['no answer', 'q', 'nope, q'])
    def test_when_the_input_ends_with_the_question_open_nothing_is_started_and_the_status_is_1(
            self, box, flags, mode, before_the_end):
        """With no answer at all this is what happened before (the control); after a word
        that is no answer it has to hold as well - the question is open again."""
        run = first_run_asked(box, flags, *before_the_end)
        assert run.returncode == 1, run.output
        assert run.output.count(NOT_AN_ANSWER) == len(before_the_end) and DECLINED not in run.output, run.output
        assert_nothing_was_started(box, run, mode)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The setup wizard keeps a value whole
# ═════════════════════════════════════════════════════════════════════════════════════════════
# BUG-203. The wizard read each current value as the SECOND WORD of its line and wrote each answer
# by putting it, as typed, into a sed replacement. Measured in this sandbox before the repair, on
# the shipped template: `&` typed at the paper-port prompt -> status 0, "Setup complete", and the
# line `ib_paper_port: ib_paper_port: 7497` (a file nothing can read); `a/b` at the host prompt ->
# a sed error, status 1, the mode already written and a trader.yaml.bak left; Enter at every
# prompt of a file whose line is `duckdb_path: /srv/My Disk/mmr.duckdb` -> `duckdb_path: /srv/My`,
# reported as saved - the next start opens another database file.
#
# WHAT IS STATED, for each of the seven prompts after the mode's (the mode prompt keeps its own
# rule: paper or live and nothing else):
#   1. After the prompt the line of that key holds exactly what was typed, or - on Enter at a key
#      that has a value - is byte for byte what it was. Otherwise the question is asked again.
#      Never a sed error, never a line that is not what was typed, never a value cut short.
#   2. An answer that cannot be held on one line of the file as that key's value is asked for
#      again with the reason, and so is a port that is not a whole number from 1 to 65535.
#   3. An answer the wizard stored faithfully before is stored exactly as before (the two tests
#      named ..._every_answer_lands_... above are the controls).

OTHER_KEYS = ['ib_server_address', 'ib_paper_account', 'ib_live_account', 'ib_paper_port', 'ib_live_port',
              'massive_api_key', 'duckdb_path']         # the wizard's prompts after the mode's, in order
PORTS = ('ib_paper_port', 'ib_live_port')
CANNOT_BE_WRITTEN = 'cannot be written as the value of'       # what the wizard says before it asks again


def answered_at(box, key, *typed, text=None):
    """`./scripts/start_services.sh --setup` on a trader.yaml that holds ``text`` (the shipped template
    unless given): Enter at the mode prompt and at every prompt before ``key``'s, ``typed`` in
    order at ``key``'s, and Enter at whatever is asked after that. Returns (the run, the file
    as it was)."""
    text = shipped_template() if text is None else text
    box.trader_yaml.write_text(text)
    stdin = '\n' * (1 + OTHER_KEYS.index(key)) + ''.join(answer + '\n' for answer in typed) + '\n' * 13
    return ended(box, '--setup', stdin=stdin), text


def scalar_of(text: str, key: str) -> str:
    """The text of the value a YAML reader finds for the top-level ``key`` - before it is read
    as a number, a null or a string, so `7497` and `~` are themselves."""
    [node] = [value for name, value in yaml.compose(text).value if name.value == key]
    return node.value


def as_written(key: str, typed: str) -> str:
    """The line the wizard writes for an answer it takes (the API key goes between quotes)."""
    return f"{key}: '{typed}'" if key == 'massive_api_key' else f'{key}: {typed}'


def assert_the_wizard_completed(box, run, was: str, key: str = '', line: str = '') -> str:
    """Status 0 and "Setup complete", no sed error, nothing started, no .bak left - and the file
    is what it was, line for line, but for the line of ``key`` which is ``line`` (with no key:
    byte for byte what it was). It still parses. Returns the file's text."""
    assert run.returncode == 0 and 'Setup complete' in run.output, run.output
    assert 'sed:' not in run.output, run.output
    assert run.launches() == {} and run.probes() == []
    now = box.trader_yaml.read_text()
    if key:
        assert now.split('\n') == [line if before.startswith(key + ':') else before for before in was.split('\n')]
    else:
        assert now == was
    yaml.safe_load(now)
    assert not box.trader_yaml.with_name('trader.yaml.bak').exists()
    return now


def taken(key: str, typed: str) -> bool:
    """Whether the wizard takes ``typed`` at ``key``'s prompt, for the answers of the table
    below: a port is a number; a value written as typed may not BEGIN with `&` or `|` (YAML
    reads them as punctuation there); between the API key's quotes both are text."""
    if key in PORTS:
        return False
    return key == 'massive_api_key' or typed[0] not in '&|'


class TestTheSetupWizardKeepsAValueWhole:
    @pytest.mark.parametrize('typed', ['&', 'a/b', 'a\\b'])
    @pytest.mark.parametrize('key', OTHER_KEYS)
    def test_a_slash_an_ampersand_and_a_backslash_are_stored_as_typed_or_asked_for_again(self, box, key, typed):
        """At each of the seven prompts: the answer is on the key's line exactly as typed
        and a YAML reader finds it there - or nothing was written, the wizard said why and
        asked again, and the Enter that follows keeps what the file had."""
        run, was = answered_at(box, key, typed)
        if taken(key, typed):
            now = assert_the_wizard_completed(box, run, was, key, as_written(key, typed))
            assert scalar_of(now, key) == typed
            assert CANNOT_BE_WRITTEN not in run.output
        else:
            assert_the_wizard_completed(box, run, was)
            assert run.output.count(CANNOT_BE_WRITTEN) == 1 and key in run.output, run.output

    @pytest.mark.parametrize('key, typed', [
        ('ib_server_address', 'a&b'),           # a script that escapes `/` and not `&` writes `aib_server_address: ...b`
        ('massive_api_key', 'a&b'),
        ('duckdb_path', '/srv/x|y/mmr.duckdb'),         # the path used to be written with `|` as sed's delimiter
        ('duckdb_path', '|'),
    ])
    def test_an_ampersand_and_a_bar_inside_a_value_are_text(self, box, key, typed):
        run, was = answered_at(box, key, typed)
        if taken(key, typed):
            now = assert_the_wizard_completed(box, run, was, key, as_written(key, typed))
            assert scalar_of(now, key) == typed
        else:
            assert_the_wizard_completed(box, run, was)
            assert run.output.count(CANNOT_BE_WRITTEN) == 1, run.output

    def test_answers_that_look_like_trouble_and_are_not_are_stored_as_typed(self, box):
        """All seven prompts answered with text a careless rule would turn away - a path with
        spaces in it, a `#` and a colon that no blank follows, a leading `-`, the two ends of
        the port range: each is on its own line as typed, a YAML reader finds exactly it, and
        the wizard asked nothing twice."""
        answers = {
            'ib_server_address': '-gateway.local', 'ib_paper_account': 'DU#1234567', 'ib_live_account': 'U:12345678',
            'ib_paper_port': '1', 'ib_live_port': '65535', 'massive_api_key': 'pk #1: a/b&c\\d',
            'duckdb_path': '~/My Disk/mmr data/x y.duckdb',
        }
        box.write_template()
        was = box.trader_yaml.read_text()
        run = ended(box, '--setup', stdin='\n' + ''.join(answers[key] + '\n' for key in OTHER_KEYS))
        assert run.returncode == 0 and 'Setup complete' in run.output and CANNOT_BE_WRITTEN not in run.output, run.output
        now = box.trader_yaml.read_text()
        lines = {key: as_written(key, typed) for key, typed in answers.items()}
        assert now.split('\n') == [lines.get(before.split(':', 1)[0], before) for before in was.split('\n')]
        assert {key: scalar_of(now, key) for key in OTHER_KEYS} == answers
        assert yaml.safe_load(now)['duckdb_path'] == '~/My Disk/mmr data/x y.duckdb'

    @pytest.mark.parametrize('key, refused', [
        ('ib_server_address', ['# x', 'a #b', 'a: b', 'abc:', "'x'", '"x"', '- x', '-', '? x', ': x', '[x', '{x', '*x',
                               '!x', '%x', '@x', '`x', '>x', ',x', 'a\tb']),
        ('massive_api_key', ["it's", 'say "x"', 'a\tb']),
        ('ib_paper_port', ['abc', '0', '65536', '74 97', '-1', '07497', '7497.0', '1e3', '99999999999999999999']),
        ('ib_live_port', ['seven']),
    ])
    def test_an_answer_the_line_cannot_hold_is_asked_for_again_and_never_written(self, box, key, refused):
        """Each of these, written after `<key>: ` (between quotes for the API key), is a line
        that is not that value any more - a comment, a key, an alias, a file that does not
        parse - or a port no service accepts. One after the other at one prompt: each is
        turned away with the reason, and after the Enter that follows the file is byte for
        byte what it was. (A script that checks an answer AFTER writing it leaves the last of
        them in the file.)"""
        run, was = answered_at(box, key, *refused)
        assert_the_wizard_completed(box, run, was)
        assert run.output.count(CANNOT_BE_WRITTEN) == len(refused), run.output

    @pytest.mark.parametrize('line, label, shown', [
        ('duckdb_path: /srv/My Disk/mmr.duckdb', 'DuckDB:', '/srv/My Disk/mmr.duckdb'),
        ('ib_paper_port: 7497      # the host side of 4004', 'IB Gateway:', '127.0.0.1 (paper:7497 / live:7496)'),
        ("ib_server_address:   'gate way'   # quoted by hand", 'IB Gateway:', "'gate way' (paper:7497 / live:7496)"),
    ])
    def test_enter_at_every_prompt_leaves_a_value_with_a_space_or_a_comment_byte_for_byte(self, box, line, label, shown):
        """The current value is read whole - the summary shows all of it and none of the
        comment - and Enter writes nothing over it. (Read as the first word after the key, the
        path was reported, and written back, as `/srv/My`.)"""
        key = line.split(':', 1)[0]
        text = '\n'.join(line if before.startswith(key + ':') else before for before in shipped_template().split('\n'))
        assert text.count(line) == 1
        box.trader_yaml.write_text(text)
        run = ended(box, '--setup', stdin='\n' * 13)
        assert_the_wizard_completed(box, run, text)
        assert run.banner(label) == shown, run.output

    def test_enter_at_a_key_whose_line_holds_no_value_writes_the_wizards_default(self, box):
        """(A control: nothing to keep there. As before, and as the mode prompt does.)"""
        text = shipped_template().replace('ib_paper_port: 7497', 'ib_paper_port:')
        box.trader_yaml.write_text(text)
        run = ended(box, '--setup', stdin='\n' * 13)
        assert_the_wizard_completed(box, run, text, 'ib_paper_port', 'ib_paper_port: 7497')

    @pytest.mark.parametrize('key, typed', [
        ('ib_server_address', '10.9.8.7'),              # written as typed
        ('massive_api_key', 'pk_a/b&c'),                # written between quotes
    ])
    def test_a_value_typed_on_a_file_that_does_not_end_in_a_newline_keeps_the_files_last_line(self, box, key, typed):
        """A trader.yaml edited by hand, whose last line - the last entry of `risk_limits:` -
        has no newline after it. A value typed at a key further up is written on that key's
        line; every other line is what it was, the last one is still there, and the file still
        does not end in a newline. (A script that copies the file line by line with `read`
        and forgets the line `read` hands back at the end of the input drops that entry -
        the built-in limit then applies, under "Setup complete".)"""
        last = '  max_open_orders: 7'
        text = shipped_template().rstrip('\n') + '\nrisk_limits:\n' + last
        assert not text.split('\n')[-1].startswith(key + ':')
        run, was = answered_at(box, key, typed, text=text)
        now = assert_the_wizard_completed(box, run, was, key, as_written(key, typed))
        assert scalar_of(now, key) == typed
        assert now.split('\n')[-1] == last and not now.endswith('\n')
        assert yaml.safe_load(now)['risk_limits'] == {'max_open_orders': 7}

    @pytest.mark.parametrize('key, typed', [
        ('massive_api_key', 'pk_live_0123456789'),
        ('duckdb_path', '/srv/My Disk/mmr.duckdb'),
        ('ib_live_port', '14001'),
    ])
    def test_a_value_typed_at_the_key_on_a_last_line_with_no_newline_is_written_on_that_line(self, box, key, typed):
        """The same file with the line of the key being answered moved to its end: the answer
        is on that last line, as typed, a YAML reader finds it, nothing else moved and the
        file still does not end in a newline. (The script that forgets the last line drops
        the answer with it and still reports it; one that copies the last line without
        looking at its key keeps the old value.)"""
        lines = shipped_template().rstrip('\n').split('\n')
        [at] = [number for number, line in enumerate(lines) if line.startswith(key + ':')]
        lines.append(lines.pop(at))
        text = '\n'.join(lines)
        assert text.split('\n')[-1].startswith(key + ':') and not text.endswith('\n')
        run, was = answered_at(box, key, typed, text=text)
        now = assert_the_wizard_completed(box, run, was, key, as_written(key, typed))
        assert now.split('\n')[-1] == as_written(key, typed) and not now.endswith('\n')
        assert scalar_of(now, key) == typed

    def test_when_the_input_ends_at_a_question_that_was_asked_again_the_wizard_ends_with_status_1(self, box):
        """As at every prompt whose input ends: status 1, no "Setup complete" - and here
        nothing of the refused answer in the file."""
        box.write_template()
        was = box.trader_yaml.read_text()
        run = ended(box, '--setup', stdin='\n' * 4 + '&\n')
        assert run.returncode == 1 and 'Setup complete' not in run.output, run.output
        assert run.output.count(CANNOT_BE_WRITTEN) == 1 and 'sed:' not in run.output
        assert box.trader_yaml.read_text() == was

    @pytest.mark.parametrize('typed', ['', '10.9.8.7'])
    def test_a_key_stated_on_two_lines_is_left_as_it_was_handled(self, box, typed):
        """(Controls. What Enter should mean at a key the file states twice is the owner's
        question - BUG-201 - and is not answered by this repair: the wizard ends there with
        status 1 as it did, the mode already written. A value TYPED there is written on every
        line of the key, as it was.)"""
        text = shipped_template() + '\n# set by hand on the 3rd\nib_server_address: 10.0.0.1\n'
        box.trader_yaml.write_text(text)
        run = ended(box, '--setup', stdin='live\n' + typed + '\n' + '\n' * 13)
        now = box.trader_yaml.read_text()
        assert mode_lines(box.trader_yaml) == ['trading_mode: live']
        hosts = [line for line in now.split('\n') if line.startswith('ib_server_address:')]
        if typed:
            assert run.returncode == 0 and 'Setup complete' in run.output, run.output
            assert hosts == ['ib_server_address: 10.9.8.7'] * 2
        else:
            assert run.returncode == 1 and 'Setup complete' not in run.output, run.output
            assert hosts == ['ib_server_address: 127.0.0.1', 'ib_server_address: 10.0.0.1']

    @given(key=st.sampled_from(OTHER_KEYS),
           typed=st.one_of(st.text(alphabet=st.characters(min_codepoint=0x20, max_codepoint=0x7e), max_size=12),
                           st.sampled_from(['&', '\\1', '\\n', 's/x/y/', '$HOME', '`id`', '$(id)', '%s', '*', "''", '~',
                                            'null', '7497', '0x1F', ' 7497 ', 'a  b', '#', 'x: y', '- ', '---'])))
    @example(key='ib_paper_port', typed='&')
    @example(key='duckdb_path', typed='/srv/My Disk/a&b|c.duckdb')
    @example(key='massive_api_key', typed='\\&/|#: ')
    @settings(max_examples=14, deadline=None)
    def test_for_any_printable_answer_the_file_parses_and_the_line_holds_it_or_what_it_held(
            self, tmp_path_factory, key, typed):
        """For ANY printable text at any one of the seven prompts: the wizard completes, the
        file still parses, no line was added or removed, no other line moved, and the value a
        YAML reader finds for the key is the text typed (the blanks around it apart) or the
        value the key had. A port that is written is a whole number from 1 to 65535."""
        box = Sandbox(tmp_path_factory.mktemp('wizard_value'))
        run, was = answered_at(box, key, typed)
        assert run.returncode == 0 and 'Setup complete' in run.output and 'sed:' not in run.output, run.output
        now = box.trader_yaml.read_text()
        yaml.safe_load(now)
        before, after = was.split('\n'), now.split('\n')
        assert len(after) == len(before)
        assert [(a, b) for a, b in zip(before, after) if a != b and not a.startswith(key + ':')] == []
        answer = typed.strip()
        if scalar_of(now, key) == scalar_of(was, key):
            assert now == was
            assert answer in ('', scalar_of(was, key)) or CANNOT_BE_WRITTEN in run.output
        else:
            assert scalar_of(now, key) == answer and CANNOT_BE_WRITTEN not in run.output
            assert as_written(key, answer) in after
            if key in PORTS:
                assert answer.isascii() and answer.isdigit() and 1 <= int(answer) <= 65535 and str(int(answer)) == answer


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The setup wizard on a file that has no line for one of its keys
# ═════════════════════════════════════════════════════════════════════════════════════════════
# BUG-202. The wizard changes a setting by rewriting the line of its key. With no such line it
# rewrote nothing - and still ended with "Setup complete" and the typed value. Measured in this
# sandbox before the repair: the shipped template without its trading_mode line, `paper` typed ->
# status 0, "Setup complete", "Trading mode: paper", the file unchanged and still without a mode
# line (which a service started by hand reads as LIVE until decision 14b is built); the template
# without its paper-port line, 14004 typed -> the summary reads "paper:14004".
#
# WHAT IS STATED
#   1. Before its first prompt the wizard looks, for each of its eight keys, for the line it
#      would rewrite: a line that BEGINS with `<key>:`.
#   2. With no `trading_mode:` line it stops there, status 1: nothing asked, nothing written, the
#      key named and the line to add shown. No "Setup complete".
#   3. Another key with no line is named before the first prompt; at its prompt a typed value is
#      not taken (asked again; Enter goes on); the summary says the file does not state it.
#   4. It never adds a line. On a file that states every key - the shipped template - nothing of
#      this is said.

NOT_TAKEN = 'that answer was not taken'             # at the prompt of a key the file has no line for
NOT_STATED = 'is not stated in the file'            # in the summary, after the key's name


def without_the_line_of(text: str, key: str, instead: str = '') -> str:
    """``text`` with its one `<key>:` line taken out - or replaced by ``instead``: what a hand
    leaves in its place."""
    lines = text.split('\n')
    [at] = [number for number, line in enumerate(lines) if line.startswith(key + ':')]
    lines[at:at + 1] = instead.split('\n') if instead else []
    return '\n'.join(lines)


# Three ways a file comes to have no mode line. In the last two the key's NAME is still in the
# file - in a comment, nested under another key, at the start of a longer key: a wizard that
# looks for the key anywhere in a line is satisfied, asks, and reports a mode it cannot write.
NO_MODE_LINE = {
    'the line taken out': '',
    'the line commented out': '# trading_mode: paper     <- commented out on the 3rd',
    'the key nested, and one that only begins like it': 'notes:\n  trading_mode: paper\ntrading_mode_was: paper',
}


class TestTheSetupWizardOnAFileThatDoesNotStateAKey:
    @pytest.mark.parametrize('where, typed', [
        ('the line taken out', 'paper'), ('the line taken out', ''), ('the line commented out', 'paper'),
        ('the key nested, and one that only begins like it', 'live'),
    ])
    def test_with_no_trading_mode_line_it_stops_before_it_asks_anything(self, box, where, typed):
        text = without_the_line_of(shipped_template(), 'trading_mode', NO_MODE_LINE[where])
        assert where_the_mode_is_stated(text) == []
        box.trader_yaml.write_text(text)
        run = ended(box, '--setup', stdin=typed + '\n' + '\n' * 12)
        assert run.returncode == 1 and 'Setup complete' not in run.output, run.output
        assert 'has no trading_mode line' in run.output, run.output
        assert 'trading_mode: paper' in [line.strip() for line in run.output.splitlines()], run.output   # the line to add
        # nothing was asked: neither the mode prompt's introduction nor the next section's was reached
        assert 'Trading mode determines' not in run.output and 'IB Gateway connection settings' not in run.output
        assert run.calls == []
        assert box.trader_yaml.read_text() == text
        assert not box.trader_yaml.with_name('trader.yaml.bak').exists()

    def test_a_value_typed_for_a_key_the_file_has_no_line_for_is_not_taken_and_not_reported(self, box):
        """The shipped template with its paper-port line commented out, and all eight prompts
        answered: the port typed is turned away (the wizard says the file has no line for the
        key) and the Enter that follows goes on. Every other answer is on its own line, the
        file still has no paper-port line - none was added - and the summary says the paper
        port is not stated instead of printing 14004 as if it had been saved."""
        text = without_the_line_of(shipped_template(), 'ib_paper_port', '# ib_paper_port: 7497    <- taken out on the 3rd')
        box.trader_yaml.write_text(text)
        stdin = ''.join(typed + '\n' + ('\n' if line.startswith('ib_paper_port:') else '') for line, typed, _ in EVERY_ANSWER)
        run = ended(box, '--setup', stdin=stdin)
        assert run.returncode == 0 and 'Setup complete' in run.output, run.output
        before_the_first_prompt = run.output.split('Trading mode determines', 1)[0]
        summary = run.output.split('Setup complete', 1)[1]
        assert 'has no ib_paper_port line' in before_the_first_prompt, run.output
        assert run.output.count(NOT_TAKEN) == 1, run.output
        assert '14004' not in summary and f'ib_paper_port {NOT_STATED}' in summary, run.output
        assert summary.count(NOT_STATED) == 1
        answered = {line: afterwards for line, _, afterwards in EVERY_ANSWER if not line.startswith('ib_paper_port:')}
        assert box.trader_yaml.read_text().split('\n') == [answered.get(line, line) for line in text.split('\n')]
        assert not box.trader_yaml.with_name('trader.yaml.bak').exists()

    def test_an_api_key_typed_on_a_file_with_no_line_for_it_is_not_reported_as_configured(self, box):
        """The small file has no host, API-key or database-path line. Enter at such a key
        goes on, as it did (every test of TestTheSetupWizard); a key typed there is not
        taken, the summary names the three keys, and the file is byte for byte what it was."""
        box.write_yaml('trading_mode: paper')
        was = box.trader_yaml.read_text()
        run = ended(box, '--setup', stdin='\n' * 6 + 'pk_scratch_1234\n' + '\n' * 12)
        assert run.returncode == 0 and 'Setup complete' in run.output, run.output
        summary = run.output.split('Setup complete', 1)[1]
        assert 'configured' not in summary and 'pk_scratch_1234' not in summary, run.output
        assert run.output.count(NOT_TAKEN) == 1
        for key in ('ib_server_address', 'massive_api_key', 'duckdb_path'):
            assert f'{key} {NOT_STATED}' in summary, run.output
        assert summary.count(NOT_STATED) == 3
        assert box.trader_yaml.read_text() == was

    def test_on_the_shipped_template_every_key_is_stated_and_nothing_of_this_is_said(self, box):
        """(A control: nothing is refused or reported on a file that states every key.)"""
        box.write_template()
        was = box.trader_yaml.read_text()
        run = ended(box, '--setup', stdin='\n' * 13)
        assert run.returncode == 0 and 'Setup complete' in run.output, run.output
        assert 'has no' not in run.output and NOT_TAKEN not in run.output and NOT_STATED not in run.output, run.output
        assert box.trader_yaml.read_text() == was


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
            box.entrypoint(start_services_stub=True)


class TestWhatTheSandboxReportsOfAScriptItToreDown:
    """``Run.returncode`` is None for a script that was still up when the sandbox tore it
    down, and every test of a started stack rests on it (``start``: "the launcher ended by
    itself" otherwise).

    The teardown kills the script's whole process group, and a group does not die in one
    instant. start_services.sh runs under ``set -e`` and spends its life in ``sleep 2``: when that
    child is killed a moment before the shell, the shell sees a failed command and exits BY
    ITSELF with status 137, before its own signal arrives. The sandbox used to read "still up"
    from how the script died, so that order - seen once in some dozens of runs of this file on
    a busy machine - turned a stack that was up and supervised into a failed test. Here that
    order is made to happen every time."""

    # What start_services.sh is at the moment it is torn down, in five lines: `set -e`, and a loop
    # around a foreground child. The trap says whether the shell left through its own exit.
    WAITS = ('#!/bin/bash\n'
             'set -e\n'
             'trap \'touch "$HOME/the_shell_ended_by_itself"\' EXIT\n'
             'while true; do\n'
             '    sleep 2\n'
             'done\n')

    @pytest.fixture
    def waiting(self, box):
        """(the script, where its foreground child writes its pid, the shell's own-exit marker).
        The sandbox's `sleep` is replaced by one that says who it is and then really waits."""
        script = box.root / 'waits.sh'
        script.write_text(self.WAITS)
        child, marker = box.home / 'sleep.pid', box.home / 'the_shell_ended_by_itself'
        (box.bin / 'sleep').write_text(
            f'#!/bin/sh\necho $$ > {shlex.quote(str(child))}\nexec {shlex.quote(shutil.which("sleep"))} 30\n')
        return script, child, marker

    def test_a_script_whose_child_is_killed_a_moment_before_it_is_reported_as_still_up(self, box, waiting, monkeypatch):
        script, child, marker = waiting
        kill_the_group = os.killpg

        def the_child_first(group, sig):
            os.kill(int(child.read_text()), sig)                # the foreground child goes first ...
            patience = time.monotonic() + 20
            while not marker.exists() and time.monotonic() < patience:
                time.sleep(0.01)                                # ... and the shell has had time to notice
            kill_the_group(group, sig)

        monkeypatch.setattr(os, 'killpg', the_child_first)
        run = box.run(script, until=lambda so_far: child.exists() and child.read_text().strip() != '')
        assert marker.exists(), 'the order was not the unlucky one: the shell did not leave through its own exit'
        assert run.returncode is None

    def test_the_same_script_killed_as_one_group_is_reported_as_still_up(self, box, waiting):
        """The control: the ordinary teardown, in which the shell's own exit is not reached."""
        script, child, marker = waiting
        run = box.run(script, until=lambda so_far: child.exists() and child.read_text().strip() != '')
        assert run.returncode is None

    @pytest.mark.parametrize('status', [0, 3, 137])
    def test_a_script_that_ended_by_itself_is_reported_with_its_own_status(self, box, status):
        """Only a script that was UP is None: one that has ended is its status - 137 too,
        which is a status like another when the script itself chose it."""
        script = box.root / 'ends.sh'
        script.write_text(f'#!/bin/bash\necho bye\nexit {status}\n')
        run = box.run(script)
        assert run.returncode == status and run.output == 'bye\n'
