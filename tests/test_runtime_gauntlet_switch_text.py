"""The gauntlet warning says what MMR_GAUNTLET_ENFORCE holds (BUG-48, the part that is fixed).

Only the exact string ``1`` makes the arm gate enforce. With any other value -
``true``, ``TRUE``, ``1`` followed by a space - an ``auto_execute`` strategy
with no PASS is armed, exactly as with the switch unset, and until 2026-12-11
the WARNING that says so read ``arming anyway (MMR_GAUNTLET_ENFORCE unset)``
whatever the variable held. Whoever read it went looking for a variable that
was set all along.

What is stated here is about that line and nothing else:

* a switch that is set to something other than ``1`` is named, with its value
  as ``repr`` shows it (a trailing space is the whole story of ``'1 '``);
* an unset or empty switch keeps the text it had, character for character;
* the level, the count and the decision are what they were. In particular the
  DECISION is the same function of the switch as before this change, for every
  value: this file checks that the text moved and the decision did not.

It does not say the decision is right. Whether a spelling other than ``1``
should enforce, or refuse to start the service, is the owner's (decision 13c),
and so is re-arming after a late PASS (N13); both are pinned as
``xfail(strict)`` in tests/test_runtime_gauntlet_enable.py. When either is
decided, the last class here changes with it.
"""
import logging

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

import trader.strategy.strategy_runtime as runtime_module
from test_runtime_gauntlet_enable import Deployment
from trader.data.backtest_store import compute_strategy_hash

# ' ' is here on purpose: a switch that holds one space is SET, not unset.
SET_TO_SOMETHING_ELSE = ['true', 'TRUE', 'True', 'yes', 'on', '1 ', ' 1', '0', '00', '11', '1.0', 'enforce',
                         '1\n', '\t1', '１', "it's on", '"1"', 'false', ' ']
UNSET = [None, '']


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


class TestASwitchThatIsSetToSomethingElseIsNamed:
    @pytest.mark.parametrize('value', SET_TO_SOMETHING_ELSE, ids=repr)
    def test_the_warning_names_the_value_and_does_not_call_it_unset(self, deployment, said, value):
        _switch(deployment, value)

        assert _ask(deployment) is True

        (level, message), = _gauntlet_lines(said)
        assert level == logging.WARNING
        assert f"arming anyway (MMR_GAUNTLET_ENFORCE={value!r} is not the exact string '1', so enforcement is OFF); " \
            in message
        assert 'unset' not in message

    @pytest.mark.parametrize('value', SET_TO_SOMETHING_ELSE, ids=repr)
    def test_the_rest_of_the_line_is_what_it_was(self, deployment, said, value):
        """Only the words in the brackets changed: the strategy, the problem,
        the two hashes and the command are where they were."""
        _switch(deployment, value)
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
        (_, message), = _gauntlet_lines(said)
        assert "MMR_GAUNTLET_ENFORCE='1 ' is not the exact string '1'" in message

    def test_it_is_said_when_the_strategy_is_loaded_and_again_when_it_is_enabled(self, deployment, said):
        """The two places that ask the gate. Both name the value."""
        _switch(deployment, 'true')
        deployment.load()
        deployment.enable()
        lines = _gauntlet_lines(said)
        assert len(lines) == 2 and all("MMR_GAUNTLET_ENFORCE='true'" in message for _, message in lines)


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

    @pytest.mark.parametrize('value', UNSET + ['1'] + SET_TO_SOMETHING_ELSE, ids=repr)
    def test_a_strategy_that_has_its_pass_arms_and_nothing_is_said_about_the_switch(self, deployment, said, value):
        deployment.record()
        _switch(deployment, value)
        assert _ask(deployment) is True
        assert _gauntlet_lines(said) == []


class TestTheTextMovedAndTheDecisionDidNot:
    """Today's rule, which this change must leave exactly where it was: the gate
    enforces for the exact string '1' and for nothing else. Stated as
    'identical for every spelling' - every value other than '1' is decided as
    the unset switch is - so that it reads as what it is: a statement that a
    change of wording changed no decision, not a statement of policy."""

    @pytest.mark.parametrize('value', SET_TO_SOMETHING_ELSE, ids=repr)
    def test_every_other_spelling_is_decided_as_the_unset_switch_is(self, deployment, value):
        _switch(deployment, None)
        unset = _ask(deployment)
        _switch(deployment, value)
        assert _ask(deployment) is unset is True

    @settings(max_examples=200, deadline=None, suppress_health_check=list(HealthCheck))
    @given(value=st.text(alphabet=st.characters(blacklist_characters='\x00', blacklist_categories=('Cs',)),
                         max_size=12))
    def test_for_all_values_the_gate_enforces_exactly_for_the_string_one(self, deployment, value):
        _switch(deployment, value)
        assert _ask(deployment) is (value != '1')

    @pytest.mark.parametrize('value', UNSET + ['1'] + SET_TO_SOMETHING_ELSE, ids=repr)
    def test_what_loads_armed_is_what_the_gate_answered(self, deployment, value):
        """The decision reaches the deployment unchanged: armed unless the
        switch is exactly '1'."""
        _switch(deployment, value)
        deployment.load()
        assert deployment.strategy.ctx.auto_execute is (value != '1')
