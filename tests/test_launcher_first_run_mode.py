"""start_services.sh on a FIRST RUN: the stack is started in the mode the setup wizard has just
written and reported, or not at all.

WHY THIS FILE EXISTS (decision 68, defect BUG-122; fix unit D22)

    On a machine with no ~/.config/mmr the launcher installs the shipped trader.yaml, runs
    the setup wizard on it and asks "Start services now?". The wizard wrote the operator's
    answer and reported it - "Setup complete ... Trading mode: paper" - and the launcher then
    wrote ITS OWN mode over that line (its flag, or paper when it had none) and started the
    stack in it. `./scripts/start_services.sh --live` with `paper` typed at the wizard - or just Enter:
    the prompt offered the template's [paper] whatever the flag said - started every service
    LIVE; no flag with `live` typed started them paper. The owner's answer: "Refuse the
    disagreement (recommended): start nothing, exit non-zero, state both".

WHAT IS STATED

    1. On a first run started with `--paper` or `--live` the wizard's mode prompt offers THAT
       mode as its default: Enter writes and reports the flag's mode. With no flag it offers
       the file's, as before.
    2. After the wizard, when the mode it wrote differs from the mode this launcher would
       start (its flag, or paper when it has none): nothing is started, the status is 1, and
       the output states both modes and the command for each (`./run.sh --hybrid --live`,
       `./run.sh --hybrid --paper`: the front door, in the way this launcher was started). The file keeps what the wizard wrote. When they agree the
       stack starts as it did.
    3. `--setup` is not a first run: a mode flag beside it does not change the default it
       offers, and it compares nothing (it starts nothing).

    Not stated here: a trader.yaml that states one of the wizard's keys on more than one
    line (BUG-148, the other defect of decision 68's row). The owner has been asked which of
    two repairs was meant; until then the pinned statement in tests/test_launcher_mode.py
    stays a strict xfail.

HOW

    The repository's start_services.sh, whole, in the sandbox of tests/launch_mode_sandbox.py: no
    ~/.config/mmr at all, the shipped config_defaults/ beside the launcher, the wizard's
    answers on standard input and `y` at "Start services now?". What a service "is given" is
    read from the recorder that stood in for it. (`read -p` shows no prompt when its input is
    not a terminal, so what a prompt OFFERS is read from what Enter then writes.)
"""
import shutil

import pytest

from launch_mode_sandbox import (
    AVAILABLE, SERVICES, Sandbox, mode_lines, mode_resolved_without_a_variable, services_are_up, shipped_template,
)

pytestmark = pytest.mark.skipif(not AVAILABLE, reason='bash scripts')

ENTER = ''
HOST_PORT = {'paper': '7497', 'live': '7496'}
COMMAND_FOR = {'paper': './run.sh --hybrid --paper', 'live': './run.sh --hybrid --live'}


def other(mode: str) -> str:
    return 'live' if mode == 'paper' else 'paper'


def launcher_mode(flags) -> str:
    """The mode this launcher would start: its (last) flag, or paper when it has none."""
    modes = [flag[2:] for flag in flags if flag in ('--paper', '--live')]
    return modes[-1] if modes else 'paper'


def on_a_first_run(root, flags=(), typed=ENTER, start_now='y', template_says='paper', env=None):
    """A FIRST run: no ~/.config/mmr, the shipped defaults beside the launcher (their mode
    line saying ``template_says``), ``typed`` at the wizard's mode prompt, Enter at its
    other seven and ``start_now`` at "Start services now?". Returns (sandbox, run)."""
    box = Sandbox(root)
    shutil.rmtree(box.config_dir)
    box.install_config_defaults()
    (box.app / 'config_defaults' / 'trader.yaml').write_text(shipped_template(f'trading_mode: {template_says}'))
    run = box.run(box.launcher, *flags, env=env, stdin=typed + '\n' + '\n' * 7 + start_now + '\n', until=services_are_up)
    assert 'First run detected' in run.output, run.output
    return box, run


def reported_by_the_wizard(run) -> list:
    """What "Setup complete" names as the trading mode (the launcher's own banner, printed
    later by a run that starts, is the second such line and is not this)."""
    summary = run.output.split('Setup complete', 1)[1]
    return [line.split(':', 1)[1].strip() for line in summary.splitlines() if line.strip().startswith('Trading mode:')][:1]


def modes_started(run) -> set:
    return {call['env'].get('TRADING_MODE', '<not exported>') for call in run.services().values()}


def assert_started_in(box, run, mode: str) -> None:
    """The stack is up, every service was given ``mode``, the gateway was awaited on that
    mode's port, and the file a later process reads states it."""
    assert run.returncode is None, f'the launcher ended by itself:\n{run.output}'
    assert set(run.services()) == set(SERVICES), run.output
    assert modes_started(run) == {mode}
    assert run.probes() and set(run.probes()) == {('127.0.0.1', HOST_PORT[mode])}
    assert box.trader_yaml.read_text() == shipped_template(f'trading_mode: {mode}')
    assert mode_resolved_without_a_variable(box.trader_yaml, box.home) == mode


def assert_refused(box, run, wrote: str, would_start: str) -> None:
    """Nothing was started - not a service, not a probe for the gateway, not a look for a
    container runtime - the status is 1, both modes and the command for each are stated, and
    the file is the template with the wizard's answer on its mode line."""
    assert run.returncode == 1, run.output
    assert run.calls == [], run.calls
    said = run.output.split('Setup complete', 1)[1]
    assert f'wrote trading_mode: {wrote}' in said and f'in {would_start} mode' in said, run.output
    assert COMMAND_FOR['live'] in said and COMMAND_FOR['paper'] in said, run.output
    assert 'Nothing was started' in said, run.output
    assert box.trader_yaml.read_text() == shipped_template(f'trading_mode: {wrote}')
    assert mode_lines(box.trader_yaml) == [f'trading_mode: {wrote}']
    assert not box.trader_yaml.with_name('trader.yaml.bak').exists()


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The table: {no flag, --paper, --live} x {paper, live, Enter}
# ═════════════════════════════════════════════════════════════════════════════════════════════
# (flags, what is typed at the mode prompt) -> (what "Setup complete" reports, the mode the
# stack is started in or None when nothing may start). The shipped template says paper.

TABLE = [
    pytest.param((), 'paper', 'paper', 'paper', id='no flag, paper typed: paper'),
    pytest.param((), 'live', 'live', None, id='no flag, live typed: refused'),
    pytest.param((), ENTER, 'paper', 'paper', id="no flag, Enter keeps the file's paper: paper"),
    pytest.param(('--paper',), 'paper', 'paper', 'paper', id='--paper, paper typed: paper'),
    pytest.param(('--paper',), 'live', 'live', None, id='--paper, live typed: refused'),
    pytest.param(('--paper',), ENTER, 'paper', 'paper', id='--paper, Enter: paper'),
    pytest.param(('--live',), 'paper', 'paper', None, id='--live, paper typed: refused'),
    pytest.param(('--live',), 'live', 'live', 'live', id='--live, live typed: live'),
    pytest.param(('--live',), ENTER, 'live', 'live', id="--live, Enter takes the flag's live: live"),
]


@pytest.fixture(scope='module')
def first_run(tmp_path_factory):
    """(flags, typed) -> (sandbox, run): each row of the table run once, read by every test."""
    runs = {}

    def get(flags, typed):
        key = (tuple(flags), typed)
        if key not in runs:
            runs[key] = on_a_first_run(tmp_path_factory.mktemp('first_run'), flags, typed)
        return runs[key]
    return get


class TestTheNineFirstRuns:
    def test_the_table_is_every_flag_with_every_answer(self):
        rows = [(case.values[0], case.values[1]) for case in TABLE]
        assert sorted(rows) == sorted((flags, typed) for flags in [(), ('--paper',), ('--live',)]
                                      for typed in ['paper', 'live', ENTER])

    @pytest.mark.parametrize('flags, typed, reported, starts', TABLE)
    def test_the_wizard_reports_the_answer_and_enter_is_the_flags_mode_or_the_files(
            self, first_run, flags, typed, reported, starts):
        _, run = first_run(flags, typed)
        assert 'Setup complete' in run.output, run.output
        assert reported_by_the_wizard(run) == [reported]

    @pytest.mark.parametrize('flags, typed, reported, starts', TABLE)
    def test_the_stack_is_started_in_the_mode_reported_or_nothing_is_started(
            self, first_run, flags, typed, reported, starts):
        box, run = first_run(flags, typed)
        assert modes_started(run) <= {reported}, (
            f'the wizard reported "Trading mode: {reported}"; the services were started {sorted(modes_started(run))}')
        if starts is None:
            assert_refused(box, run, wrote=reported, would_start=launcher_mode(flags))
        else:
            assert_started_in(box, run, starts)

    @pytest.mark.parametrize('flags, typed, reported, starts', TABLE)
    def test_it_starts_exactly_when_the_wizards_mode_is_the_launchers(self, first_run, flags, typed, reported, starts):
        """The rule the table is an instance of: the launcher's mode is its flag, or paper;
        the stack starts when the wizard wrote that mode and only then."""
        _, run = first_run(flags, typed)
        agree = reported == launcher_mode(flags)
        assert (starts is not None) == agree
        assert bool(run.services()) == agree and (run.returncode == 1) == (not agree), run.output


# ═════════════════════════════════════════════════════════════════════════════════════════════
# What the prompt offers
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestWhatTheModePromptOffersOnAFirstRun:
    def test_with_no_flag_enter_keeps_the_files_mode_and_a_file_that_says_live_is_refused(self, tmp_path):
        """No flag: the prompt offers what the installed file says - here `live` - not the
        launcher's default. Enter writes live, the launcher would start paper: refused."""
        box, run = on_a_first_run(tmp_path, (), ENTER, template_says='live')
        assert reported_by_the_wizard(run) == ['live']
        assert_refused(box, run, wrote='live', would_start='paper')

    def test_with_paper_flagged_enter_writes_paper_over_a_file_that_says_live(self, tmp_path):
        """`--paper`: the prompt offers the flag's mode, not the file's `live`."""
        box, run = on_a_first_run(tmp_path, ('--paper',), ENTER, template_says='live')
        assert reported_by_the_wizard(run) == ['paper']
        assert_started_in(box, run, 'paper')

    def test_the_last_mode_flag_is_the_one_offered(self, tmp_path):
        box, run = on_a_first_run(tmp_path, ('--paper', '--live'), ENTER)
        assert reported_by_the_wizard(run) == ['live']
        assert_started_in(box, run, 'live')

    def test_a_variable_of_the_invoking_shell_is_not_a_flag(self, tmp_path):
        """Whether a mode flag was given is the command line's to say. With the launcher's own
        variable exported by the invoking shell and no flag, the prompt still offers the
        file's mode."""
        box, run = on_a_first_run(tmp_path, (), ENTER, template_says='live',
                                  env={'MODE_FLAG_GIVEN': 'true'})
        assert reported_by_the_wizard(run) == ['live']
        assert_refused(box, run, wrote='live', would_start='paper')


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The refusal
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestTheRefusal:
    @pytest.mark.parametrize('start_now', ['y', 'n', ENTER])
    def test_it_is_made_before_the_question_whether_to_start(self, tmp_path, start_now):
        """Whatever is queued for "Start services now?" - `n` included - the disagreement is
        a refusal with status 1: an operator who answers `n` has still been told a mode this
        launcher would not have started."""
        box, run = on_a_first_run(tmp_path, ('--live',), 'paper', start_now=start_now)
        assert_refused(box, run, wrote='paper', would_start='live')
        assert 'Exiting. Start services later' not in run.output

    def test_it_says_which_mode_is_the_wizards_and_which_the_launchers(self, tmp_path):
        """Both directions, read whole: the two modes are each named with whose they are."""
        _, live_flag = on_a_first_run(tmp_path / 'a', ('--live',), 'paper')
        _, no_flag = on_a_first_run(tmp_path / 'b', (), 'live')
        assert 'wrote trading_mode: paper' in live_flag.output and 'in live mode (its --live flag)' in live_flag.output
        assert 'wrote trading_mode: live' in no_flag.output and 'in paper mode (no --paper or --live flag' in no_flag.output

    def test_the_commands_it_names_are_for_the_file_the_wizard_wrote(self, tmp_path):
        """A first run with `--config`: the wizard wrote THAT file, so the command for each
        mode names it - without it the command would start the stack on another file."""
        box = Sandbox(tmp_path)
        shutil.rmtree(box.config_dir)
        box.install_config_defaults()
        chosen = box.write_template(path=box.root / 'chosen.yaml')
        run = box.run(box.launcher, '--config', str(chosen), stdin='live\n' + '\n' * 7 + 'y\n', until=services_are_up)
        assert run.returncode == 1 and run.calls == [], run.output
        assert chosen.read_text() == shipped_template('trading_mode: live')
        for mode in ('paper', 'live'):
            assert f'{COMMAND_FOR[mode]} --config {chosen}' in run.output, run.output

    def test_it_is_made_on_a_first_run_with_cli_as_well(self, tmp_path):
        """`./scripts/start_services.sh --cli` on a first run runs the wizard too, and would hand the CLI
        this launcher's mode: the same comparison, and no CLI is launched."""
        box, run = on_a_first_run(tmp_path, ('--cli',), 'live')
        assert_refused(box, run, wrote='live', would_start='paper')

    def test_after_it_the_command_it_names_starts_the_stack_in_the_wizards_mode(self, tmp_path):
        """What the refusal leaves is not a dead end: the second invocation is no longer a
        first run, asks nothing, and the command named for the wizard's mode starts it."""
        box, run = on_a_first_run(tmp_path, (), 'live')
        assert_refused(box, run, wrote='live', would_start='paper')
        again = box.run(box.launcher, '--live', until=services_are_up)
        assert 'First run detected' not in again.output and 'Setup Wizard' not in again.output
        assert_started_in(box, again, 'live')


# ═════════════════════════════════════════════════════════════════════════════════════════════
# --setup is not a first run
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestSetupAlone:
    @pytest.mark.parametrize('flag, says', [('--live', 'paper'), ('--paper', 'live')])
    def test_a_mode_flag_beside_setup_does_not_change_the_default_offered(self, tmp_path, flag, says):
        """`./scripts/start_services.sh --setup --live` and Enter: the file's mode is kept, as before."""
        box = Sandbox(tmp_path)
        box.write_template(f'trading_mode: {says}')
        before = box.trader_yaml.read_bytes()
        run = box.run(box.launcher, '--setup', flag, stdin='\n' * 12, until=services_are_up)
        assert run.returncode == 0 and 'Setup complete' in run.output and run.calls == [], run.output
        assert reported_by_the_wizard(run) == [says]
        assert box.trader_yaml.read_bytes() == before

    @pytest.mark.parametrize('flags, typed', [((), 'live'), (('--live',), 'paper'), (('--paper',), 'live')])
    def test_setup_compares_nothing_and_ends_with_status_zero(self, tmp_path, flags, typed):
        """It starts nothing, so there is no start to disagree with: the answer is written
        and the wizard ends as it did."""
        box = Sandbox(tmp_path)
        box.write_template(f'trading_mode: {other(typed)}')
        run = box.run(box.launcher, '--setup', *flags, stdin=typed + '\n' + '\n' * 12, until=services_are_up)
        assert run.returncode == 0 and 'Setup complete' in run.output and run.calls == [], run.output
        assert 'Nothing was started' not in run.output
        assert box.trader_yaml.read_text() == shipped_template(f'trading_mode: {typed}')

    def test_setup_on_a_machine_with_no_configuration_directory_is_still_setup(self, tmp_path):
        """`--setup` where no ~/.config/mmr exists yet: the wizard runs once, on the installed
        template, offers the file's mode whatever the flag, and exits 0."""
        box = Sandbox(tmp_path)
        shutil.rmtree(box.config_dir)
        box.install_config_defaults()
        run = box.run(box.launcher, '--setup', '--live', stdin='\n' * 12, until=services_are_up)
        assert run.returncode == 0 and run.output.count('Setup complete') == 1 and run.calls == [], run.output
        assert 'First run detected' not in run.output
        assert box.trader_yaml.read_text() == shipped_template('trading_mode: paper')
