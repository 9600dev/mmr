"""What MMR_GAUNTLET_ENFORCE holds, what the arm gate reads it as, and what it says (BUG-48).

The switch is OFF when it is unset, empty or exactly ``0``, and ON for every
other value: ``1``, and as much ``true``, ``TRUE``, ``1`` followed by a space,
``false`` or a lone space (owner decision 15, part 13c, of 2026-12-13: "a
misspelt gauntlet switch counts as ON"). Until that was decided only the exact
string ``1`` made the arm gate enforce: with any other value an
``auto_execute`` strategy with no PASS was armed, exactly as with the switch
unset. The rule is ``strategy_runtime.gauntlet_enforced``, a pure function of
the raw value.

Three lines, and what each is said for:

* OFF and no PASS - the WARNING ``... arming anyway (...)``. An unset or empty
  switch keeps the text it had, character for character; ``0``, the one SET
  value that is off, is named with its value as ``repr`` shows it. (Until
  2026-12-11 the line read ``MMR_GAUNTLET_ENFORCE unset`` whatever the variable
  held, and whoever read it went looking for a variable that was set all along.)
* ON and no PASS - the ERROR ``refusing to arm ...``: one line, the same for
  every value that enforces.
* ON by a value that is not exactly ``1`` - one more ERROR at the first arming
  that value refuses, once per process: it names the value as ``repr`` shows it
  (a trailing space is the whole story of ``'1 '``) and says it is read as ON.
  Whoever wrote ``false`` and meant off reads there why nothing was armed.

A strategy that has its PASS is armed whatever the switch holds, and nothing
is said about the switch.

What this file does not state: re-arming after a late PASS (decision 49, N13
in the register) - still pinned as ``xfail(strict)`` in
tests/test_runtime_gauntlet_enable.py.
"""
import logging

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

import trader.strategy.strategy_runtime as runtime_module
from test_runtime_gauntlet_enable import Deployment
from trader.data.backtest_store import compute_strategy_hash
from trader.strategy.strategy_runtime import gauntlet_enforced
from trader.trading.strategy import StrategyState

# ' ' is here on purpose: a switch that holds one space is SET, not unset.
SET_TO_SOMETHING_ELSE = ['true', 'TRUE', 'True', 'yes', 'on', '1 ', ' 1', '0', '00', '11', '1.0', 'enforce',
                         '1\n', '\t1', '１', "it's on", '"1"', 'false', ' ']
UNSET = [None, '']

# What the switch is read as. OFF: unset, empty, '0' - and nothing else.
OFF = UNSET + ['0']
# The values a rule that tidied the switch first would read as off: a '0' with
# white space round it, another case of 'false', a word that means off, a zero
# that is not the character '0'. Each is ON, because nothing is tidied.
ALSO_ON = [' 0', '0 ', '0\n', '\t0', '0.0', '-0', '+0', '０', 'False', 'FALSE', 'off', 'OFF', 'no', 'none', 'None',
           'null', 'disabled', 'warn-only']
# ON, and not the exact string '1': every value of the first list but '0', and those.
READ_AS_ON = [value for value in SET_TO_SOMETHING_ELSE if value != '0'] + ALSO_ON

_ENV_TEXT = st.text(alphabet=st.characters(blacklist_characters='\x00', blacklist_categories=('Cs',)), max_size=12)


@pytest.fixture
def deployment(tmp_path, monkeypatch):
    monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
    return Deployment(tmp_path, monkeypatch)


@pytest.fixture
def said(monkeypatch):
    """(level, message) of everything the runtime's own logger says at WARNING
    and above. Spied at the module's logger: a lazily imported module can
    re-apply the logging configuration mid-test and drop caplog's handler, and
    'exactly one line' must not depend on that."""
    seen = []
    for level, name in ((logging.WARNING, 'warning'), (logging.ERROR, 'error')):
        original = getattr(runtime_module.logging, name)

        def spy(message, *args, _level=level, _original=original, **kwargs):
            seen.append((_level, str(message) % args if args else str(message)))
            return _original(message, *args, **kwargs)
        monkeypatch.setattr(runtime_module.logging, name, spy)
    return seen


def _switch(deployment, value):
    if value is None:
        deployment.monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
    else:
        deployment.enforce(value)


def _ask(deployment):
    return deployment.runtime._gauntlet_allows_arming(deployment.NAME, str(deployment.module), 'V1')


def _gauntlet_lines(said):
    return [(level, message) for level, message in said if 'gauntlet PASS' in message or 'refusing to arm' in message]


def _switch_lines(said):
    """The lines that are about the switch itself and not about a strategy."""
    return [(level, message) for level, message in said if message.startswith('MMR_GAUNTLET_ENFORCE=')]


def _naming_the_switch(said):
    return [(level, message) for level, message in said if 'MMR_GAUNTLET_ENFORCE' in message]


def _refusal(deployment):
    """The ERROR of a refused arming, as the exact string '1' has always had it."""
    code_hash = compute_strategy_hash(str(deployment.module))
    return (f'refusing to arm auto_execute strategy armed: no PASS gauntlet record for current hash '
            f'(current={code_hash} last_pass=<none>) — loading DISARMED; '
            f'run: mmr strategies gauntlet {deployment.module} --class V1')


class TestASwitchThatIsSetToSomethingElseIsNamed:
    """Set, and not to the exact string '1'. Every such value but '0' enforces
    and is named in an ERROR of its own; '0' is off and is named in the
    warn-only line, where every one of them was named before decision 13c."""

    @pytest.mark.parametrize('value', READ_AS_ON, ids=repr)
    def test_the_error_names_the_value_says_it_is_read_as_on_and_does_not_call_it_unset(self, deployment, said,
                                                                                        value):
        _switch(deployment, value)

        assert _ask(deployment) is False

        (level, message), = _switch_lines(said)
        assert level == logging.ERROR
        assert message.startswith(f'MMR_GAUNTLET_ENFORCE={value!r} is read as ON: ')
        assert 'unset' not in message
        assert message.endswith(" Write exactly '1' to enforce without this line, or '0' for warn-only "
                                "(said once per process)")

    @pytest.mark.parametrize('value', READ_AS_ON, ids=repr)
    def test_the_refusal_is_the_line_of_the_exact_string_one_and_nothing_else_is_said(self, deployment, said, value):
        """What ON does is what it did: the refusal of a value that is read as
        ON is, character for character, the refusal of '1'. Beside it stands
        the line about the switch and nothing else - no warn-only line."""
        _switch(deployment, value)
        _ask(deployment)
        assert _gauntlet_lines(said) == [(logging.ERROR, _refusal(deployment))]
        assert len(said) == 2, said

    def test_zero_is_off_and_the_warning_names_it_and_does_not_call_it_unset(self, deployment, said):
        _switch(deployment, '0')

        assert _ask(deployment) is True

        (level, message), = said
        assert level == logging.WARNING
        assert "arming anyway (MMR_GAUNTLET_ENFORCE='0' is not the exact string '1', so enforcement is OFF); " \
            in message
        assert 'unset' not in message

    def test_for_zero_the_rest_of_the_line_is_what_it_was(self, deployment, said):
        """Only the words in the brackets differ from the unset switch's line:
        the strategy, the problem, the two hashes and the command are where
        they were."""
        _switch(deployment, '0')
        _ask(deployment)
        (_, message), = _gauntlet_lines(said)
        code_hash = compute_strategy_hash(str(deployment.module))
        assert message.startswith(
            f'auto_execute strategy armed has no gauntlet PASS: no PASS gauntlet record for current hash '
            f'(current={code_hash} last_pass=<none>) — arming anyway (')
        assert message.endswith(f'); run: mmr strategies gauntlet {deployment.module} --class V1')

    def test_a_trailing_space_is_visible(self, deployment, said):
        """The case that sends people looking: `export MMR_GAUNTLET_ENFORCE="1 "`."""
        _switch(deployment, '1 ')
        _ask(deployment)
        (_, message), = _switch_lines(said)
        assert "MMR_GAUNTLET_ENFORCE='1 ' is read as ON" in message

    def test_it_is_said_once_whichever_of_the_two_places_asks_the_gate_first(self, deployment, said):
        """The two places that ask the gate: an enable, and the load of an
        entry. Every refusal is said; the value is named by the first."""
        deployment.load()                                # armed: nothing is set yet
        del said[:]
        _switch(deployment, 'true')

        assert deployment.enable() == StrategyState.ERROR            # the gate is asked at the enable ...
        assert deployment.enable() == StrategyState.ERROR            # ... again ...
        deployment.load(params={'THRESHOLD': 6})                     # ... and at the load of the edited entry
        assert deployment.strategy.ctx.auto_execute is False

        assert _gauntlet_lines(said) == [(logging.ERROR, _refusal(deployment))] * 3
        (level, message), = _switch_lines(said)
        assert level == logging.ERROR and "MMR_GAUNTLET_ENFORCE='true'" in message

    def test_said_at_a_load_it_is_not_said_again_at_the_next_load(self, deployment, said):
        _switch(deployment, ' 1')
        deployment.load()
        deployment.load(params={'THRESHOLD': 6})
        deployment.load(params={'THRESHOLD': 7})
        assert len(_gauntlet_lines(said)) == 3 and len(_switch_lines(said)) == 1

    def test_another_value_is_named_once_too(self, deployment, said):
        """One line per process FOR A VALUE. A process has one environment, so
        that is one line; a test that changes the variable sees each value."""
        for value in ('true', 'yes', 'true', 'yes', 'true'):
            _switch(deployment, value)
            _ask(deployment)
        assert [message.split(' is read as ON')[0] for _, message in _switch_lines(said)] == [
            "MMR_GAUNTLET_ENFORCE='true'", "MMR_GAUNTLET_ENFORCE='yes'"]
        assert len(_gauntlet_lines(said)) == 5

    def test_a_new_process_says_it_again(self, tmp_path, monkeypatch, said):
        """What was said is remembered by the runtime, and a service process
        has one: its log - and each session's errors file - carries the line."""
        monkeypatch.setenv('MMR_GAUNTLET_ENFORCE', 'on')
        for process in ('first', 'second'):
            started = Deployment(tmp_path / process, monkeypatch)
            _ask(started)
            _ask(started)
        assert len(_switch_lines(said)) == 2 and len(_gauntlet_lines(said)) == 4


class TestAnUnsetOrEmptySwitchKeepsItsText:
    @pytest.mark.parametrize('value', UNSET, ids=['unset', 'empty'])
    def test_the_whole_line_is_the_line_it_was(self, deployment, said, value):
        _switch(deployment, value)

        assert _ask(deployment) is True

        (level, message), = _gauntlet_lines(said)
        code_hash = compute_strategy_hash(str(deployment.module))
        assert level == logging.WARNING
        assert message == (
            f'auto_execute strategy armed has no gauntlet PASS: no PASS gauntlet record for current hash '
            f'(current={code_hash} last_pass=<none>) — arming anyway (MMR_GAUNTLET_ENFORCE unset); '
            f'run: mmr strategies gauntlet {deployment.module} --class V1')

    @pytest.mark.parametrize('value', OFF, ids=['unset', 'empty', "'0'"])
    def test_that_line_is_all_that_is_said_while_the_switch_is_off(self, deployment, said, value):
        """No ERROR about the switch for a value that is off: there is nothing
        to correct."""
        _switch(deployment, value)
        deployment.load()
        assert deployment.enable() == StrategyState.RUNNING
        assert len(_gauntlet_lines(said)) == 2                       # the load and the enable
        assert _switch_lines(said) == [] and all(level == logging.WARNING for level, _ in said)


class TestTheExactStringOne:
    def test_it_enforces_and_its_line_is_untouched(self, deployment, said):
        _switch(deployment, '1')

        assert _ask(deployment) is False

        (level, message), = _gauntlet_lines(said)
        code_hash = compute_strategy_hash(str(deployment.module))
        assert level == logging.ERROR
        assert message == (
            f'refusing to arm auto_execute strategy armed: no PASS gauntlet record for current hash '
            f'(current={code_hash} last_pass=<none>) — loading DISARMED; '
            f'run: mmr strategies gauntlet {deployment.module} --class V1')

    def test_that_line_is_all_that_is_said_and_the_switch_is_not_named(self, deployment, said):
        """'1' is the documented spelling: it is not reported as a misspelling,
        at the first refusal or at a later one."""
        _switch(deployment, '1')
        assert _ask(deployment) is False and _ask(deployment) is False
        assert said == [(logging.ERROR, _refusal(deployment))] * 2

        deployment.load()                                # refused: loads DISARMED
        deployment.load(params={'THRESHOLD': 6})         # refused again
        assert len(_gauntlet_lines(said)) == 4 and _naming_the_switch(said) == []

    @pytest.mark.parametrize('value', UNSET + ['1'] + SET_TO_SOMETHING_ELSE, ids=repr)
    def test_a_strategy_that_has_its_pass_arms_and_nothing_is_said_about_the_switch(self, deployment, said, value):
        deployment.record()
        _switch(deployment, value)
        assert _ask(deployment) is True
        assert _gauntlet_lines(said) == []

    @pytest.mark.parametrize('value', ['1'] + READ_AS_ON, ids=repr)
    def test_with_its_pass_nothing_at_all_names_the_switch_however_it_is_spelt(self, deployment, said, value):
        """The value is named where the reading of the switch refuses an
        arming. A strategy that has its PASS is not refused: through a load, an
        enable and a second ask, no line mentions the variable."""
        deployment.record()
        _switch(deployment, value)
        deployment.load()
        assert deployment.enable() == StrategyState.RUNNING and deployment.may_open()
        assert _ask(deployment) is True
        assert _naming_the_switch(said) == []


class TestWhatTheSwitchIsReadAs:
    """Decision 13c: OFF when unset, empty or exactly '0'; ON for every other
    value. Until it was decided this class stated the rule it replaced - the
    gate enforces for the exact string '1' and for nothing else - as evidence
    that a change of wording had changed no decision; the file said then that
    this class would change with the decision."""

    @pytest.mark.parametrize('value', READ_AS_ON, ids=repr)
    def test_every_other_spelling_is_decided_as_the_exact_string_one_is(self, deployment, value):
        _switch(deployment, '1')
        one = _ask(deployment)
        _switch(deployment, value)
        assert _ask(deployment) is one is False

    def test_zero_is_decided_as_the_unset_switch_is(self, deployment):
        _switch(deployment, None)
        unset = _ask(deployment)
        _switch(deployment, '0')
        assert _ask(deployment) is unset is True

    @settings(max_examples=200, deadline=None, suppress_health_check=list(HealthCheck))
    @given(value=_ENV_TEXT)
    def test_for_all_values_the_gate_enforces_unless_the_switch_is_empty_or_exactly_zero(self, deployment, value):
        _switch(deployment, value)
        assert _ask(deployment) is (value in ('', '0'))

    @pytest.mark.parametrize('value', UNSET + ['1'] + SET_TO_SOMETHING_ELSE + ALSO_ON, ids=repr)
    def test_what_loads_armed_is_what_the_gate_answered(self, deployment, value):
        """The decision reaches the deployment unchanged: armed only while the
        switch is unset, empty or exactly '0'."""
        _switch(deployment, value)
        deployment.load()
        assert deployment.strategy.ctx.auto_execute is (value in OFF)


class TestThePureRule:
    """``gauntlet_enforced``: the rule itself, read as a table and for all text."""

    @pytest.mark.parametrize('value', ['', '0'], ids=repr)
    def test_the_two_values_that_are_off(self, value):
        assert gauntlet_enforced(value) is False

    @pytest.mark.parametrize('value', ['1'] + READ_AS_ON, ids=repr)
    def test_every_other_value_in_the_tables_is_on(self, value):
        assert gauntlet_enforced(value) is True

    @settings(max_examples=1000, deadline=None)
    @given(value=_ENV_TEXT)
    def test_for_all_text_it_enforces_unless_the_text_is_empty_or_exactly_zero(self, value):
        assert gauntlet_enforced(value) is (value not in ('', '0'))

    @settings(max_examples=300, deadline=None)
    @given(padding=st.text(alphabet=' \t\n\r\x0b\x0c 　', min_size=1, max_size=3), before=st.booleans(),
           off=st.sampled_from(['', '0']))
    def test_white_space_round_an_off_value_is_on(self, padding, before, off):
        """Nothing is stripped: ' 0', '0\\n' and a lone space are SET, and set
        to something that is not '0'."""
        assert gauntlet_enforced(padding + off if before else off + padding) is True

    @pytest.mark.parametrize('value', UNSET + ['0', '1', ' 1', '1 ', ' 0', 'false', ' ', 'true'], ids=repr)
    def test_the_gate_asks_it_with_the_value_as_the_environment_holds_it(self, deployment, monkeypatch, value):
        """The gate reads the variable once and hands it over untouched - an
        unset variable as '' - and what the rule answers is what it does."""
        asked = []
        for answer in (True, False):
            monkeypatch.setattr(runtime_module, 'gauntlet_enforced', lambda raw, _answer=answer: asked.append(raw)
                                or _answer)
            _switch(deployment, value)
            assert _ask(deployment) is (not answer)
        assert asked == ['' if value is None else value] * 2
