"""start_services.sh's setup wizard never writes a trading mode that YAML reads as "no value".

WHY THIS FILE EXISTS (BUG-87, the wizard's part)

    The wizard wrote the answer to "Trading mode (paper/live)" into trader.yaml as typed.
    ``~`` and ``null`` are how YAML spells "no value", and a ``trading_mode`` with no value is
    read as LIVE by a process started without TRADING_MODE: one keystroke at a prompt that
    offers ``paper`` turned a paper file into one that selects the live account and port.
    Enter did the same on a file whose line already held such a value: it "kept" it.

    The statement is pinned in tests/test_launcher_mode.py (``TestTheSetupWizard::
    test_no_answer_to_the_mode_prompt_turns_a_paper_file_into_one_that_resolves_live``, for
    ``~`` and ``null`` typed over a paper file). This is the table around it.

WHAT IS STATED

    * ``~`` and ``null`` in every casing - typed, or taken from the file with Enter - are not
      written: the wizard says so and asks again. The next answer that is a mode is written;
      Enter then keeps the file's mode if the file has one.
    * When the input ends while the question is still open the wizard ends with status 1 and
      the file is byte for byte what it was - no backup beside it either.
    * Whatever is answered, in whatever order: the mode line the wizard leaves behind is never
      one that YAML reads as no value.
    * (Until decision 14c everything else was written as typed: a word that is no mode, words
      that only look like ``null``. The wizard now accepts ``paper`` or ``live`` and nothing
      else - tests/test_launcher_wizard_paper_or_live.py - so ``~`` and ``null`` are two of
      all the refused answers, and a word that only LOOKS like no value is refused as any
      other word is.)

    What an ABSENT or null mode means when a file already has it is not decided here: it is
    still live (tests/invariants/test_service_identity.py, a strict xfail awaiting the owner).

    One family that fix left open: YAML also reads as no value an answer that is only a
    comment (`#live`), `~` or `null` followed by one, and an explicit null tag (`!!null x`).
    The wizard wrote those as typed, as it wrote any text. Accepting exactly paper / live (the
    rider of decision 15, decision 14c) closes it: none of them is a mode, so none is written.

HOW

    The repository's start_services.sh, whole, in the sandbox of tests/launch_mode_sandbox.py:
    ``--setup`` with the answers on standard input. The wizard starts nothing.
"""
import itertools

import pytest
import yaml
from hypothesis import example, given, settings
from hypothesis import strategies as st

from launch_mode_sandbox import (
    AVAILABLE, REST_OF_THE_YAML, Sandbox, mode_lines, mode_resolved_without_a_variable, services_are_up,
    shipped_template,
)

pytestmark = pytest.mark.skipif(not AVAILABLE, reason='bash scripts')

# `null` in every casing: sixteen spellings. YAML itself reads three of them as no value
# (null, Null, NULL); the wizard writes none of the sixteen.
EVERY_CASING_OF_NULL = sorted(''.join(letters) for letters in itertools.product(*((c.lower(), c.upper()) for c in 'null')))
NO_VALUE = ['~'] + EVERY_CASING_OF_NULL
ENTER = ''
SAID = 'is not a trading mode'            # what the wizard says of an answer it will not write
ENOUGH_ENTERS = '\n' * 14                 # Enter at every prompt that follows


def wizard(box, answers, enters=ENOUGH_ENTERS):
    """`./scripts/start_services.sh --setup` with ``answers`` typed, one a line, at the wizard's first
    prompt(s), and Enter at every prompt after them."""
    run = box.run(box.launcher, '--setup', stdin=''.join(answer + '\n' for answer in answers) + enters,
                  until=services_are_up)
    assert run.launches() == {} and run.probes() == []          # the wizard starts nothing
    return run


def completed(run) -> bool:
    return run.returncode == 0 and 'Setup complete' in run.output


def reported_mode(run) -> list:
    summary = run.output.split('Setup complete', 1)[1]
    return [line.split(':', 1)[1].strip() for line in summary.splitlines() if line.strip().startswith('Trading mode:')]


def no_backup(box) -> bool:
    return sorted(path.name for path in box.config_dir.iterdir()) == ['trader.yaml']


@pytest.fixture
def box(tmp_path):
    return Sandbox(tmp_path)


class TestAnAnswerThatIsNoValueIsAskedAgain:
    @pytest.mark.parametrize('typed', NO_VALUE)
    @pytest.mark.parametrize('current, then, written', [
        ('trading_mode: paper', 'live', 'trading_mode: live'),
        ('trading_mode: live', ENTER, 'trading_mode: live'),         # Enter keeps the mode the file has
    ])
    def test_it_is_not_written_and_the_next_answer_is(self, box, typed, current, then, written):
        box.write_yaml(current)
        run = wizard(box, [typed, then])
        assert completed(run), run.output
        assert run.output.count(SAID) == 1 and f"'{typed}' {SAID}" in run.output
        assert box.trader_yaml.read_text() == written + '\n' + REST_OF_THE_YAML
        assert reported_mode(run) == [written.split(': ')[1]]
        assert mode_resolved_without_a_variable(box.trader_yaml, box.home) == written.split(': ')[1]
        assert no_backup(box)

    @pytest.mark.parametrize('typed', ['~', 'null', 'NULL'])
    def test_a_paper_file_is_still_a_paper_file_after_it_and_enter(self, box, typed):
        """The pinned case, to its end: the answer that is no value, then Enter at every
        prompt. The file is byte for byte what it was."""
        box.write_yaml('trading_mode: paper')
        before = box.trader_yaml.read_bytes()
        run = wizard(box, [typed])
        assert completed(run) and run.output.count(SAID) == 1, run.output
        assert box.trader_yaml.read_bytes() == before
        assert mode_resolved_without_a_variable(box.trader_yaml, box.home) == 'paper'

    @pytest.mark.parametrize('typed', ['~', 'null', 'Null'])
    def test_it_is_not_written_on_the_file_a_deployment_has(self, box, typed):
        """The shipped template: the key on line 19 of two hundred."""
        box.write_template('trading_mode: paper')
        run = wizard(box, [typed, 'live'])
        assert completed(run) and run.output.count(SAID) == 1, run.output
        assert box.trader_yaml.read_text() == shipped_template('trading_mode: live')
        assert mode_resolved_without_a_variable(box.trader_yaml, box.home) == 'live'


class TestAFileThatAlreadyHoldsNoValue:
    """Such a file resolves LIVE today (what that should mean is the owner's to decide). The
    wizard, asked to keep what is there, must not confirm it."""

    @pytest.mark.parametrize('current', ['trading_mode: ~', 'trading_mode: null', 'trading_mode: NULL',
                                         'trading_mode: ~      # set by hand'])
    def test_enter_does_not_keep_it_and_the_wizard_ends_when_the_input_does(self, box, current):
        box.write_yaml(current)
        before = box.trader_yaml.read_bytes()
        run = wizard(box, [], enters='\n' * 5)
        assert run.returncode == 1 and 'Setup complete' not in run.output, run.output
        assert run.output.count(SAID) == 5                      # every Enter was asked again
        assert box.trader_yaml.read_bytes() == before and no_backup(box)

    @pytest.mark.parametrize('current', ['trading_mode: ~', 'trading_mode: null'])
    @pytest.mark.parametrize('typed', ['paper', 'live'])
    def test_a_mode_typed_over_it_is_written(self, box, current, typed):
        box.write_yaml(current)
        run = wizard(box, [ENTER, typed])                        # Enter first: asked again; then the mode
        assert completed(run) and run.output.count(SAID) == 1, run.output
        assert box.trader_yaml.read_text() == f'trading_mode: {typed}\n' + REST_OF_THE_YAML
        assert mode_resolved_without_a_variable(box.trader_yaml, box.home) == typed

    def test_enter_on_the_templates_line_holding_no_value_ends_with_the_file_as_it_was(self, box):
        box.write_template('trading_mode: ~')
        before = box.trader_yaml.read_bytes()
        run = wizard(box, [], enters='\n' * 3)
        assert run.returncode == 1 and run.output.count(SAID) == 3, run.output
        assert box.trader_yaml.read_bytes() == before and no_backup(box)


class TestInputThatEndsEarly:
    @pytest.mark.parametrize('typed_before_the_end', ['', '~\n', 'null\n', '~\nNULL\n', '~', 'null'],
                             ids=['at once', 'after a tilde', 'after null', 'after two of them',
                                  'inside a tilde with no newline', 'inside null with no newline'])
    @pytest.mark.parametrize('current', ['trading_mode: paper', 'trading_mode: live'])
    def test_the_wizard_ends_with_status_1_and_the_file_is_what_it_was(self, box, current, typed_before_the_end):
        box.write_yaml(current)
        before = box.trader_yaml.read_bytes()
        run = box.run(box.launcher, '--setup', stdin=typed_before_the_end, until=services_are_up)
        assert run.returncode == 1 and 'Setup complete' not in run.output, run.output
        assert run.launches() == {} and run.probes() == []
        assert box.trader_yaml.read_bytes() == before and no_backup(box)


class TestWhateverIsAnsweredTheLineIsNeverNoValue:
    @given(refused=st.lists(st.sampled_from(NO_VALUE), max_size=4),
           last=st.sampled_from(['paper', 'live', 'Live', 'papr', ENTER, 'nil', 'none', '~x']),
           current=st.sampled_from(['paper', 'live', '~', 'null']))
    @example(refused=['~'], last=ENTER, current='~')            # nothing but no-value, to the end of the input
    @example(refused=[], last=ENTER, current='null')
    @example(refused=['NULL', '~', 'nUlL', 'null'], last='live', current='paper')
    @settings(max_examples=25, deadline=None)
    def test_for_any_answers_in_any_order(self, tmp_path_factory, refused, last, current):
        """Any number of answers that are no value, then one that may be anything - a mode, a
        word that is none, Enter - over a file that holds a mode or holds no value: when the
        wizard completes, the line it left is the last answer when that is a mode, lower-case
        (or, for Enter - and for the Enter after a word that is no mode, which is refused as
        the answers before it were - the file's own mode) and never a YAML null; when it does
        not, the file is what it was."""
        box = Sandbox(tmp_path_factory.mktemp('wizard_null'))
        box.write_yaml(f'trading_mode: {current}')
        before = box.trader_yaml.read_bytes()
        typed_a_mode = last.lower() in ('paper', 'live')
        kept = last.lower() if typed_a_mode else current         # what Enter stands for
        run = wizard(box, [*refused, last], enters='\n' * 9)      # nine: the seven prompts after the mode, and two over
        if kept in NO_VALUE:                                     # Enter on a file that holds no value: never accepted
            assert run.returncode == 1 and box.trader_yaml.read_bytes() == before
            assert run.output.count(SAID) == len(refused) + 1 + 9
        else:
            assert completed(run), run.output
            assert run.output.count(SAID) == len(refused) + (0 if typed_a_mode or last == ENTER else 1)
            assert mode_lines(box.trader_yaml) == [f'trading_mode: {kept}']
        [line] = mode_lines(box.trader_yaml)
        if run.returncode == 0:
            assert yaml.safe_load(line)['trading_mode'] is not None
        assert no_backup(box)


class TestAWordThatOnlyLooksLikeNoValue:
    @pytest.mark.parametrize('typed', ['nulls', 'nil', 'none', 'None', '~~', '~x', 'null x', '"~"', "'null'"])
    def test_a_word_that_only_looks_like_no_value_is_refused_as_any_word_that_is_no_mode(self, box, typed):
        """None of these is a YAML null. Until decision 14c the wizard wrote them as it wrote
        any word, and the configuration refused them when a service read the file. It accepts
        paper or live and nothing else now: each is asked again, and the Enter that follows
        keeps the file's mode - the file is byte for byte what it was."""
        box.write_yaml('trading_mode: live')
        before = box.trader_yaml.read_bytes()
        run = wizard(box, [typed])
        assert completed(run), run.output
        assert run.output.count(SAID) == 1 and f"'{typed}' {SAID}" in run.output
        assert box.trader_yaml.read_bytes() == before and no_backup(box)
        assert yaml.safe_load(f'trading_mode: {typed}')['trading_mode'] is not None
        assert mode_resolved_without_a_variable(box.trader_yaml, box.home) == 'live'

    def test_the_sixteen_casings_are_the_whole_table_and_yaml_reads_three_of_them_as_no_value(self):
        """What the first class runs over, held to what it claims to be."""
        assert len(EVERY_CASING_OF_NULL) == 16 and {'null', 'Null', 'NULL', 'nUlL'} <= set(EVERY_CASING_OF_NULL)
        read_as_no_value = [word for word in NO_VALUE if yaml.safe_load(f'trading_mode: {word}')['trading_mode'] is None]
        assert sorted(read_as_no_value) == ['NULL', 'Null', 'null', '~']
