"""start_services.sh's setup wizard accepts `paper` or `live` at its mode prompt and nothing else.

WHY THIS FILE EXISTS (decision 14c, the rider of decision 15; fix unit D21)

    The wizard wrote the answer to "Trading mode (paper/live)" into trader.yaml as typed -
    any text. `papr` went into the file and every service then refused to start on it; `Live`
    went in capitalised; an answer that held a `/` broke the `sed` that writes it. The fix of
    BUG-87's wizard part refused two spellings (`~`, `null`: YAML's "no value") and wrote the
    rest. The owner's answer: only paper or live.

WHAT IS STATED

    1. The answer is trimmed and lowered. `paper` and `live`, in any casing, with blanks
       around them, are accepted and written LOWER-CASE. Any other word is not written: the
       wizard says so and asks again.
    2. Enter keeps the file's current mode when that is paper or live (any casing; it is
       written back lower-case). Enter on a line that holds some other text is not an answer:
       the wizard says what the line holds and asks again. (Enter on a line with NO value
       writes paper, as before: tests/test_launcher_mode.py.)
    3. When the input ends with the question open the wizard ends with status 1 and the file
       is byte for byte what it was - whatever was answered before.

    Not stated here, because the owner has not been asked: whether `Live` should rather be
    refused than written `live` (plan, "Not covered" B.12). This file pins the reading that
    was built: the word is a mode, its casing is normalised.

HOW

    The repository's start_services.sh, whole, in the sandbox of tests/launch_mode_sandbox.py:
    `--setup` with the answers on standard input. The wizard starts nothing.
"""
import itertools

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from launch_mode_sandbox import (
    AVAILABLE, REST_OF_THE_YAML, Sandbox, mode_lines, mode_resolved_without_a_variable, services_are_up,
    shipped_template,
)

pytestmark = pytest.mark.skipif(not AVAILABLE, reason='bash scripts')

MODES = ('paper', 'live')
ENTER = ''
SAID = 'is not a trading mode'            # what the wizard says of an answer it will not write
ENOUGH_ENTERS = '\n' * 14                 # Enter at every prompt that follows
BLANKS = ' \t\r\x0b\x0c'                  # what is dropped around an answer (a newline ends it)


def every_casing(word: str) -> list:
    return sorted(''.join(letters) for letters in itertools.product(*((c.lower(), c.upper()) for c in word)))


EVERY_CASING_OF_A_MODE = every_casing('paper') + every_casing('live')         # 32 + 16


def other(mode: str) -> str:
    return 'live' if mode == 'paper' else 'paper'


def wizard(box, answers, enters=ENOUGH_ENTERS):
    """`./scripts/start_services.sh --setup` with ``answers`` typed, one a line, at the wizard's first
    prompt(s), and ``enters`` after them (Enter at every prompt that follows; '' ends the
    input there)."""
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


def is_what_it_was(box, before: bytes) -> bool:
    return box.trader_yaml.read_bytes() == before and no_backup(box)


@pytest.fixture
def box(tmp_path):
    return Sandbox(tmp_path)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 1. A mode, in any casing, with blanks around it, is written lower-case
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestAModeIsWrittenLowerCase:
    def test_the_table_is_every_casing_of_the_two_words(self):
        assert len(EVERY_CASING_OF_A_MODE) == 48 and len(set(EVERY_CASING_OF_A_MODE)) == 48
        assert {word.lower() for word in EVERY_CASING_OF_A_MODE} == set(MODES)
        assert {'paper', 'PAPER', 'Paper', 'pApEr', 'live', 'LIVE', 'Live', 'lIvE'} <= set(EVERY_CASING_OF_A_MODE)

    @pytest.mark.parametrize('typed', EVERY_CASING_OF_A_MODE)
    def test_in_any_casing_it_is_written_lower_case_over_the_other_mode(self, box, typed):
        mode = typed.lower()
        box.write_yaml(f'trading_mode: {other(mode)}')
        run = wizard(box, [typed])
        assert completed(run) and SAID not in run.output, run.output
        assert box.trader_yaml.read_text() == f'trading_mode: {mode}\n' + REST_OF_THE_YAML
        assert reported_mode(run) == [mode]
        assert mode_resolved_without_a_variable(box.trader_yaml, box.home) == mode
        assert no_backup(box)

    @pytest.mark.parametrize('typed', [
        ' live', 'live ', '   Live   ', '\tPAPER\t', ' \t paper \t ',
        # blanks `read` itself does not drop: a carriage return (a pasted Windows line), a
        # vertical tab, a form feed
        'live\r', '\rLIVE\r', '\x0bpaper', 'paper\x0c', ' \r\x0b\x0cLive\x0c\x0b\r ',
    ], ids=repr)
    def test_the_blanks_around_it_are_dropped(self, box, typed):
        mode = typed.strip(BLANKS).lower()
        assert mode in MODES and typed != mode
        box.write_yaml(f'trading_mode: {other(mode)}')
        run = wizard(box, [typed])
        assert completed(run) and SAID not in run.output, run.output
        assert box.trader_yaml.read_text() == f'trading_mode: {mode}\n' + REST_OF_THE_YAML
        assert reported_mode(run) == [mode]

    @pytest.mark.parametrize('typed, mode', [('Live', 'live'), (' PAPER ', 'paper')])
    def test_it_is_written_lower_case_on_the_file_a_deployment_has(self, box, typed, mode):
        """The shipped template: the key on line 19 of two hundred."""
        box.write_template(f'trading_mode: {other(mode)}')
        run = wizard(box, [typed])
        assert completed(run) and SAID not in run.output, run.output
        assert box.trader_yaml.read_text() == shipped_template(f'trading_mode: {mode}')
        assert mode_resolved_without_a_variable(box.trader_yaml, box.home) == mode


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 1. Any other word is asked again and never written
# ═════════════════════════════════════════════════════════════════════════════════════════════
# Each is tried with the input ENDING after it. Whatever a wizard does with a word it should
# not have taken - writes it as typed, writes the mode it begins like, writes first and judges
# afterwards - the file is then not what it was.

NO_MODE = [
    # words that begin like a mode, or that a mode begins
    'p', 'pa', 'pap', 'pape', 'l', 'li', 'liv', 'papers', 'lives', 'paper1', 'livee', 'alive', 'newspaper',
    # both, or one with something beside it
    'paper live', 'live paper', 'paperlive', 'paper/live', 'live,paper', 'paper or live', 'live # the real one',
    'live#', '#live', 'trading_mode: live',
    # quoted, or with a character the shell, `read` or `sed` would take for its own
    '"live"', "'paper'", 'li\\ve', 'pa\\per', 'paper\\', '\\live', 'l?ve', '[l]ive', 'p*', '*', '&', 'a/b', 'live/',
    '$mode', '`live`', '-n', '-e live',
    # words that are no mode
    'papr', 'both', 'sandbox', 'yes', 'y', 'n', '1', '0', 'true', 'demo', 'real', 'production', 'test',
    # how YAML writes "no value", and words that only look like it
    '~', 'null', 'NULL', 'nil', 'none', 'None', '~x', 'null x', '~ # x', '!!null x',
    # letters that are not the ASCII ones
    'LİVE', 'ｌｉｖｅ', 'pаper',
]


class TestAnyOtherWordIsNeverWritten:
    @pytest.mark.parametrize('typed', NO_MODE, ids=repr)
    @pytest.mark.parametrize('current', ['trading_mode: paper'])
    def test_it_is_refused_by_name_and_the_file_is_what_it_was_when_the_input_ends(self, box, current, typed):
        assert typed.strip(BLANKS).lower() not in MODES and typed.strip(BLANKS)
        box.write_yaml(current)
        before = box.trader_yaml.read_bytes()
        run = wizard(box, [typed], enters='')
        assert run.returncode == 1 and 'Setup complete' not in run.output, run.output
        assert run.output.count(SAID) == 1, run.output
        if typed.isascii():
            assert f"'{typed}' {SAID}" in run.output, run.output
        assert 'Nothing was written - answer paper or live.' in run.output
        assert is_what_it_was(box, before)

    @pytest.mark.parametrize('typed', ['pap', 'liv', 'papr', 'li\\ve', 'a/b', 'paper live'], ids=repr)
    @pytest.mark.parametrize('current', ['trading_mode: live'])
    def test_it_is_refused_over_a_live_file_too(self, box, current, typed):
        box.write_yaml(current)
        before = box.trader_yaml.read_bytes()
        run = wizard(box, [typed], enters='')
        assert run.returncode == 1 and run.output.count(SAID) == 1, run.output
        assert is_what_it_was(box, before)

    @pytest.mark.parametrize('refused', [['papr'], ['pap', 'liv', 'sandbox'], ['~', 'Null', 'both', 'li\\ve']], ids=repr)
    @pytest.mark.parametrize('then, written', [('Live', 'live'), ('paper', 'paper'), (ENTER, 'live')])
    def test_it_is_asked_again_and_the_next_answer_that_is_a_mode_is_written(self, box, refused, then, written):
        """Enter, there, keeps the mode the file has - the refused words left nothing behind."""
        box.write_yaml('trading_mode: live')
        run = wizard(box, [*refused, then])
        assert completed(run), run.output
        assert run.output.count(SAID) == len(refused)
        assert box.trader_yaml.read_text() == f'trading_mode: {written}\n' + REST_OF_THE_YAML
        assert reported_mode(run) == [written] and no_backup(box)

    def test_it_is_not_written_on_the_file_a_deployment_has(self, box):
        box.write_template('trading_mode: paper')
        before = box.trader_yaml.read_bytes()
        run = wizard(box, ['papr', 'liv'], enters='')
        assert run.returncode == 1 and run.output.count(SAID) == 2, run.output
        assert is_what_it_was(box, before)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 2. Enter: the file's own mode, when it has one
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestEnter:
    @pytest.mark.parametrize('current', ['Live', 'LIVE', 'lIvE', 'Paper', 'PAPER', 'live', 'paper'])
    def test_it_keeps_a_mode_in_any_casing_and_writes_it_back_lower_case(self, box, current):
        box.write_yaml(f'trading_mode: {current}')
        run = wizard(box, [])
        assert completed(run) and SAID not in run.output, run.output
        assert box.trader_yaml.read_text() == f'trading_mode: {current.lower()}\n' + REST_OF_THE_YAML
        assert reported_mode(run) == [current.lower()]
        assert mode_resolved_without_a_variable(box.trader_yaml, box.home) == current.lower()

    def test_it_keeps_the_mode_of_a_line_that_ends_in_a_carriage_return(self, box):
        """A file saved with Windows line ends: the mode is `live`, not `live\\r`."""
        box.trader_yaml.write_text('trading_mode: Live\r\nib_paper_account: DU111\r\n', newline='')
        run = wizard(box, [])
        assert completed(run) and SAID not in run.output, run.output
        assert mode_lines(box.trader_yaml) == ['trading_mode: live'] and reported_mode(run) == ['live']

    @pytest.mark.parametrize('current', ['papr', 'both', 'pap', 'lives', '"live"', "'paper'", 'paper,live'])
    def test_it_is_no_answer_on_a_line_that_holds_another_word(self, box, current):
        """Asked again at every Enter, each time naming what the line holds; when the input
        ends the file is what it was. (`~` and `null` on the line: the null-mode file.)"""
        box.write_yaml(f'trading_mode: {current}')
        before = box.trader_yaml.read_bytes()
        run = wizard(box, [], enters='\n' * 4)
        assert run.returncode == 1 and 'Setup complete' not in run.output, run.output
        assert run.output.count(SAID) == 4
        assert run.output.count(f"its trading_mode line holds '{current}', which {SAID}") == 4, run.output
        assert is_what_it_was(box, before)

    @pytest.mark.parametrize('current', ['papr', '"live"'])
    @pytest.mark.parametrize('typed, written', [('LIVE', 'live'), ('paper', 'paper')])
    def test_a_mode_typed_over_such_a_line_is_written(self, box, current, typed, written):
        box.write_yaml(f'trading_mode: {current}')
        run = wizard(box, [ENTER, typed])                       # Enter first: asked again; then the mode
        assert completed(run) and run.output.count(SAID) == 1, run.output
        assert box.trader_yaml.read_text() == f'trading_mode: {written}\n' + REST_OF_THE_YAML

    def test_blanks_alone_are_enter(self, box):
        box.write_yaml('trading_mode: Live')
        run = wizard(box, [' \t\r\x0b\x0c '])
        assert completed(run) and SAID not in run.output, run.output
        assert box.trader_yaml.read_text() == 'trading_mode: live\n' + REST_OF_THE_YAML


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 3. Input that ends with the question open
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestInputThatEndsWithTheQuestionOpen:
    @pytest.mark.parametrize('typed_before_the_end', ['live', 'Paper', 'papr', 'pap\nliv', 'papr\n', 'pap\nliv\n', ' '],
                             ids=['inside a mode with no newline', 'inside a capitalised mode', 'inside a word that is none',
                                  'after one refused word, inside another', 'after a refused word',
                                  'after two refused words', 'inside a blank'])
    @pytest.mark.parametrize('current', ['trading_mode: paper', 'trading_mode: live', 'trading_mode: Live'])
    def test_the_wizard_ends_with_status_1_and_the_file_is_what_it_was(self, box, current, typed_before_the_end):
        """A line the input ends INSIDE was never answered - a mode included - and a refused
        word before the end has written nothing. `Live` on the file's line stays `Live`: no
        answer was given, so nothing is normalised either."""
        box.write_yaml(current)
        before = box.trader_yaml.read_bytes()
        run = box.run(box.launcher, '--setup', stdin=typed_before_the_end, until=services_are_up)
        assert run.returncode == 1 and 'Setup complete' not in run.output, run.output
        assert run.launches() == {} and run.probes() == []
        assert is_what_it_was(box, before)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# For ANY answer
# ═════════════════════════════════════════════════════════════════════════════════════════════

# Printable text of one line: letters, digits, punctuation and symbols of any script, the space
# and the blanks above. (No other control character and no separator of another script: what a
# terminal sends for those, and whether a locale calls them blank, is not the wizard's rule.)
printable = st.characters(blacklist_categories=('Cc', 'Cs', 'Cn', 'Zs', 'Zl', 'Zp'), whitelist_characters=BLANKS)
blanks = st.text(alphabet=BLANKS, max_size=3)
a_mode_with_blanks_around_it = st.builds(lambda before, word, after: before + word + after,
                                         blanks, st.sampled_from(EVERY_CASING_OF_A_MODE), blanks)
# ... and what is one edit away from a mode: a letter more, a letter fewer, a character inside
nearly_a_mode = st.builds(lambda word, at, extra: word[:at] + extra + word[at + (len(extra) == 0):],
                          st.sampled_from(EVERY_CASING_OF_A_MODE), st.integers(0, 5), st.text(alphabet=printable, max_size=1))
any_answer = st.one_of(st.text(alphabet=printable, max_size=12), a_mode_with_blanks_around_it, nearly_a_mode)


def ascii_lowered(text: str) -> str:
    return ''.join(c.lower() if c.isascii() else c for c in text)


class TestForAnyAnswer:
    @given(typed=any_answer, current=st.sampled_from(MODES), ends=st.booleans())
    @example(typed='pap', current='paper', ends=True)
    @example(typed=' Live\r', current='paper', ends=False)
    @example(typed='li\\ve', current='paper', ends=True)
    @example(typed='paper\\', current='live', ends=False)
    @example(typed='PAPER ', current='live', ends=False)
    @example(typed='', current='live', ends=False)
    @example(typed='a/b', current='live', ends=True)
    @settings(max_examples=40, deadline=None)
    def test_the_mode_line_is_paper_or_live_or_the_file_is_what_it_was(self, tmp_path_factory, typed, current, ends):
        """Any one line of printable text typed at the mode prompt, over a file that holds a
        mode; then either the input ends, or Enter at every prompt that follows.

        Afterwards the file's mode line is `trading_mode: paper` or `trading_mode: live`, or
        the file is byte for byte what it was and the status is 1. It is the word that was
        typed when that word is a mode; it is the file's own mode when the answer was Enter;
        and when the answer was any other word it is the file's own mode still - refused once,
        and the Enter that follows (if one does) keeps it."""
        box = Sandbox(tmp_path_factory.mktemp('wizard_any'))
        box.write_yaml(f'trading_mode: {current}')
        before = box.trader_yaml.read_bytes()
        word = ascii_lowered(typed.strip(BLANKS))
        refused = word != '' and word not in MODES
        run = wizard(box, [typed], enters='' if ends else '\n' * 9)

        [line] = mode_lines(box.trader_yaml)
        assert line in ('trading_mode: paper', 'trading_mode: live') or (run.returncode == 1 and is_what_it_was(box, before))
        assert run.output.count(SAID) == (1 if refused else 0), run.output
        if refused and ends:
            assert run.returncode == 1 and is_what_it_was(box, before)
            return
        assert line == f'trading_mode: {word if word in MODES else current}'
        assert box.trader_yaml.read_text().split('\n', 1)[1] == REST_OF_THE_YAML
        if not ends:
            assert completed(run) and reported_mode(run) == [word if word in MODES else current], run.output
            assert no_backup(box)
