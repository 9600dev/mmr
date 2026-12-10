"""The three environment switches in front of every unattended opening.

* ``MMR_AUTO_EXECUTE_DISABLED`` - the operator's stop button. ON for ANY value
  other than unset, '', '0', 'false' and 'False'. The loose reading is the safe
  direction for a stop button: an operator who types ``=true``, ``=yes`` or
  ``=off`` (sic) by mistake has still stopped the book.
* ``MMR_AUTO_EXECUTE_LIVE`` - the second arm for real money. ARMED only for
  exactly '1'. The strict reading is the safe direction for an arm.
* ``MMR_STALE_BAR_MULTIPLE`` - how old a bar may be, in bar intervals, before a
  BUY on it is refused. Anything that is not a finite positive number is 3.

Before this file every test that set the kill switch set it to '1' (eleven call
sites), so a parse that honoured ONLY '1' - the live-arm idiom two lines below
it - passed the whole suite while ``=true`` silently disabled nothing. All
three parses were ``@property`` methods, which the mutation run does not
mutate, so none of them had ever been measured either.

The tables are read through the real executor (the property and, for the
values that matter, the worker), so they hold wherever the parse lives.
"""
import os
from unittest import mock

import pandas as pd
import pytest
from hypothesis import given, settings, strategies as st

from test_intent_support import CONID, OWNER, SnapshotSDK, TS, make_work
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutor

KILL = AutoExecutor.KILL_SWITCH_ENV
ARM = AutoExecutor.LIVE_ARM_ENV
MULTIPLE = 'MMR_STALE_BAR_MULTIPLE'

# The only spellings that leave the stop button OFF (plus the variable being unset).
KILL_OFF = ['', '0', 'false', 'False']
KILL_ON = ['1', 'true', 'True', 'TRUE', 'yes', 'on', 'y', 'disabled', '2', '-1',
           # Not the four: these read ON, including words that mean "off".
           'FALSE', 'fALSE', 'no', 'off', 'None', '00', '0.0', ' 0', '0 ', ' ', 'false ', '\tfalse']

# The only spelling that arms live trading.
ARM_OFF = ['', '0', 'true', 'True', 'TRUE', 'yes', 'on', 'armed', ' 1', '1 ', '1\n', '01', '1.0', '11', '+1', '2']

_ENV_TEXT = st.text(alphabet=st.characters(blacklist_categories=('Cs',), blacklist_characters='\x00'),
                    max_size=12)


def test_the_variable_names_are_the_documented_ones():
    assert (KILL, ARM) == ('MMR_AUTO_EXECUTE_DISABLED', 'MMR_AUTO_EXECUTE_LIVE')


def _bare():
    """The properties only read the environment: no stores needed."""
    return AutoExecutor.__new__(AutoExecutor)


def _executor(tmp_path, monkeypatch, *, paper_trading=True, age_seconds=10):
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '0')
    monkeypatch.setattr(AutoExecutor, '_now_utc',
                        lambda self: (TS.tz_localize('UTC') + pd.Timedelta(seconds=age_seconds)).to_pydatetime())
    sdk = SnapshotSDK()
    executor = AutoExecutor(str(tmp_path / 'switches.duckdb'), paper_trading=paper_trading,
                            cooldown_seconds=0, sdk_factory=lambda: sdk)
    return executor, sdk


def _rows(executor):
    return executor.state.db.execute(
        'SELECT action, decision, reason FROM auto_exec_bar_log WHERE strategy=? ORDER BY created',
        [OWNER], fetch='all')


# ---------------------------------------------------------------------------
# The kill switch
# ---------------------------------------------------------------------------

class TestKillSwitch:
    def test_unset_is_off(self, monkeypatch):
        monkeypatch.delenv(KILL, raising=False)
        assert _bare().kill_switch is False

    @pytest.mark.parametrize('value', KILL_OFF)
    def test_the_four_off_spellings(self, monkeypatch, value):
        monkeypatch.setenv(KILL, value)
        assert _bare().kill_switch is False

    @pytest.mark.parametrize('value', KILL_ON)
    def test_everything_else_is_on(self, monkeypatch, value):
        monkeypatch.setenv(KILL, value)
        assert _bare().kill_switch is True

    @settings(max_examples=300, deadline=None)
    @given(value=_ENV_TEXT)
    def test_no_other_text_switches_it_off(self, value):
        with mock.patch.dict(os.environ, {KILL: value}):
            assert _bare().kill_switch is (value not in KILL_OFF)

    @pytest.mark.parametrize('value', ['true', 'yes', 'FALSE', 'off', '2'])
    def test_on_stops_a_buy_at_admission_and_at_the_worker(self, tmp_path, monkeypatch, value):
        """Spellings other than '1': a strict parse would let every one through."""
        monkeypatch.delenv(KILL, raising=False)
        executor, sdk = _executor(tmp_path, monkeypatch)
        monkeypatch.setenv(KILL, value)

        assert executor.submit_signal(make_work(quantity=140)) is False, 'not admitted to the queue'
        assert executor.status_metrics()['queue_depth'] == 0
        executor._process_signal(make_work(quantity=140))

        assert sdk.propose_calls == [] and sdk.approve_calls == [] and sdk.broker == {}
        assert executor.intents.all(strategy=OWNER, conid=CONID) == []

    @pytest.mark.parametrize('value', ['true', 'no'])
    def test_on_also_suppresses_a_strategys_sell_signal(self, tmp_path, monkeypatch, value):
        """The switch stops what the executor DECIDES, exits included; the
        holding keeps its time exit, its stop and the operator's close."""
        monkeypatch.delenv(KILL, raising=False)
        executor, sdk = _executor(tmp_path, monkeypatch)
        executor._process_signal(make_work(quantity=140))
        monkeypatch.setenv(KILL, value)

        executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))

        assert [call['action'] for call in sdk.propose_calls] == ['BUY']
        assert executor.state.open_position(OWNER, CONID)['quantity'] == 140 and sdk.broker[CONID] == 140

    @pytest.mark.parametrize('value', KILL_OFF)
    def test_off_lets_a_buy_through(self, tmp_path, monkeypatch, value):
        """'0' and 'false' are OFF: a parse that reads them as ON stops the roster."""
        monkeypatch.setenv(KILL, value)
        executor, sdk = _executor(tmp_path, monkeypatch)

        executor._process_signal(make_work(quantity=140))

        assert executor.state.open_position(OWNER, CONID)['quantity'] == 140 and sdk.approve_calls == [100]

    @pytest.mark.parametrize('value', ['yes', '1'])
    def test_set_while_the_proposal_is_being_created_it_stops_the_approval(self, tmp_path, monkeypatch, value):
        monkeypatch.delenv(KILL, raising=False)
        executor, sdk = _executor(tmp_path, monkeypatch)
        original = sdk.propose

        def propose(**kwargs):
            monkeypatch.setenv(KILL, value)
            return original(**kwargs)

        monkeypatch.setattr(sdk, 'propose', propose)

        executor._process_signal(make_work(quantity=140))

        opening, = executor.intents.all(kind='OPEN')
        assert opening['status'] == 'REJECTED' and sdk.approve_calls == [] and sdk.broker == {}


# ---------------------------------------------------------------------------
# The live arm
# ---------------------------------------------------------------------------

class TestLiveArm:
    def test_unset_is_disarmed(self, monkeypatch):
        monkeypatch.delenv(ARM, raising=False)
        assert _bare().live_armed is False

    def test_exactly_one_arms(self, monkeypatch):
        monkeypatch.setenv(ARM, '1')
        assert _bare().live_armed is True

    @pytest.mark.parametrize('value', ARM_OFF)
    def test_nothing_else_arms(self, monkeypatch, value):
        monkeypatch.setenv(ARM, value)
        assert _bare().live_armed is False

    @settings(max_examples=300, deadline=None)
    @given(value=_ENV_TEXT)
    def test_no_other_text_arms(self, value):
        with mock.patch.dict(os.environ, {ARM: value}):
            assert _bare().live_armed is (value == '1')

    @pytest.mark.parametrize('value,opens', [('1', True), ('true', False), (' 1', False), ('01', False), ('', False)])
    def test_a_live_executor_opens_only_when_armed_with_exactly_one(self, tmp_path, monkeypatch, value, opens):
        monkeypatch.delenv(KILL, raising=False)
        monkeypatch.setenv(ARM, value)
        executor, sdk = _executor(tmp_path, monkeypatch, paper_trading=False)

        executor._process_signal(make_work(quantity=140))

        assert (sdk.approve_calls == [100]) is opens
        assert (sdk.propose_calls != []) is opens, 'refused before a proposal exists'
        if not opens:
            (action, decision, reason), = _rows(executor)
            assert (action, decision) == ('BUY', 'skip') and ARM in reason

    def test_disarmed_while_the_proposal_is_being_created_stops_the_approval(self, tmp_path, monkeypatch):
        monkeypatch.delenv(KILL, raising=False)
        monkeypatch.setenv(ARM, '1')
        executor, sdk = _executor(tmp_path, monkeypatch, paper_trading=False)
        original = sdk.propose

        def propose(**kwargs):
            monkeypatch.setenv(ARM, 'true')      # no longer exactly '1'
            return original(**kwargs)

        monkeypatch.setattr(sdk, 'propose', propose)

        executor._process_signal(make_work(quantity=140))

        opening, = executor.intents.all(kind='OPEN')
        assert opening['status'] == 'REJECTED' and sdk.approve_calls == [] and sdk.broker == {}

    def test_a_paper_executor_never_reads_the_arm_as_a_requirement(self, tmp_path, monkeypatch):
        monkeypatch.delenv(KILL, raising=False)
        monkeypatch.setenv(ARM, 'nonsense')
        executor, sdk = _executor(tmp_path, monkeypatch, paper_trading=True)
        executor._process_signal(make_work(quantity=140))
        assert sdk.approve_calls == [100]


# ---------------------------------------------------------------------------
# The stale-bar multiple
# ---------------------------------------------------------------------------

class TestStaleBarMultiple:
    def test_unset_is_three(self, monkeypatch):
        monkeypatch.delenv(MULTIPLE, raising=False)
        assert _bare().stale_bar_multiple == 3.0

    @pytest.mark.parametrize('value,multiple', [
        ('2', 2.0), ('0.5', 0.5), ('10', 10.0), (' 4 ', 4.0), ('1e308', 1e308), ('+2.5', 2.5), ('5e-324', 5e-324),
        # Unreadable, non-finite, zero and negative all fall back to three.
        ('', 3.0), ('abc', 3.0), ('3x', 3.0), (' ', 3.0), ('nan', 3.0), ('inf', 3.0), ('-inf', 3.0),
        ('1e999', 3.0), ('0', 3.0), ('0.0', 3.0), ('-0.0', 3.0), ('-1', 3.0), ('-1e-9', 3.0),
    ])
    def test_only_a_finite_positive_number_is_used(self, monkeypatch, value, multiple):
        monkeypatch.setenv(MULTIPLE, value)
        assert _bare().stale_bar_multiple == multiple

    @settings(max_examples=300, deadline=None)
    @given(value=st.one_of(_ENV_TEXT, st.floats(allow_nan=True, allow_infinity=True).map(repr)))
    def test_the_result_is_always_a_finite_positive_number(self, value):
        with mock.patch.dict(os.environ, {MULTIPLE: value}):
            multiple = _bare().stale_bar_multiple
        assert isinstance(multiple, float) and 0 < multiple < float('inf')

    @pytest.mark.parametrize('value,opens', [
        ('1', False),       # a bar 70 s old on a 60 s interval is stale at 1x
        ('2', True),
        ('1.1666', False),  # 69.996 s
        ('1.1667', True),   # 70.002 s
        ('nan', True),      # falls back to 3x: 180 s
        ('0', True),
        ('', True),
    ])
    def test_the_configured_multiple_is_the_one_the_worker_applies(self, tmp_path, monkeypatch, value, opens):
        monkeypatch.delenv(KILL, raising=False)
        monkeypatch.setenv(MULTIPLE, value)
        executor, sdk = _executor(tmp_path, monkeypatch, age_seconds=70)

        executor._process_signal(make_work(quantity=140))

        assert (sdk.approve_calls == [100]) is opens
        if not opens:
            (action, decision, reason), = _rows(executor)
            assert (action, decision) == ('BUY', 'skip') and reason.startswith('stale_bar: bar age 70s')

    def test_the_default_refuses_a_bar_older_than_three_intervals(self, tmp_path, monkeypatch):
        monkeypatch.delenv(KILL, raising=False)
        monkeypatch.delenv(MULTIPLE, raising=False)
        executor, sdk = _executor(tmp_path, monkeypatch, age_seconds=181)
        executor._process_signal(make_work(quantity=140))
        assert sdk.propose_calls == []
        assert _rows(executor)[0][2].startswith('stale_bar: bar age 181s > 3x')


# ---------------------------------------------------------------------------
# The parses themselves: module-level and pure since 2026-12-10, so the
# mutation run measures them. The same tables, with no executor in the way.
# ---------------------------------------------------------------------------

from trader.strategy import auto_executor as auto_executor_module  # noqa: E402
from trader.strategy.auto_executor import (  # noqa: E402
    kill_switch_enabled, live_arm_enabled, parse_stale_bar_multiple,
)


class TestTheParsesThemselves:
    @pytest.mark.parametrize('raw', KILL_OFF)
    def test_kill_switch_off(self, raw):
        assert kill_switch_enabled(raw) is False

    @pytest.mark.parametrize('raw', KILL_ON)
    def test_kill_switch_on(self, raw):
        assert kill_switch_enabled(raw) is True

    @settings(max_examples=500, deadline=None)
    @given(raw=st.text(max_size=12))
    def test_the_kill_switch_is_off_for_exactly_four_texts(self, raw):
        assert kill_switch_enabled(raw) is (raw not in ('', '0', 'false', 'False'))

    def test_live_arm(self):
        assert live_arm_enabled('1') is True
        assert [live_arm_enabled(raw) for raw in ARM_OFF] == [False] * len(ARM_OFF)

    @settings(max_examples=500, deadline=None)
    @given(raw=st.text(max_size=12))
    def test_only_the_text_one_arms(self, raw):
        assert live_arm_enabled(raw) is (raw == '1')

    @pytest.mark.parametrize('raw,multiple', [
        ('', 3.0), ('2', 2.0), ('0.5', 0.5), (' 4 ', 4.0), ('1e308', 1e308), ('5e-324', 5e-324),
        ('abc', 3.0), ('nan', 3.0), ('inf', 3.0), ('-inf', 3.0), ('1e999', 3.0), ('0', 3.0), ('-0.0', 3.0),
        ('-1', 3.0), ('3', 3.0), ('3.0000001', 3.0000001),
    ])
    def test_stale_bar_multiple(self, raw, multiple):
        answer = parse_stale_bar_multiple(raw)
        assert answer == multiple and type(answer) is float

    @settings(max_examples=500, deadline=None)
    @given(value=st.floats(allow_nan=True, allow_infinity=True))
    def test_a_number_is_used_exactly_when_it_is_finite_and_positive(self, value):
        import math
        answer = parse_stale_bar_multiple(repr(value))
        assert answer == (value if math.isfinite(value) and value > 0 else 3.0)

    @pytest.mark.parametrize('name,env,unset_reads', [
        ('kill_switch_enabled', KILL, 'kill_switch'),
        ('live_arm_enabled', ARM, 'live_armed'),
        ('parse_stale_bar_multiple', MULTIPLE, 'stale_bar_multiple'),
    ])
    def test_each_property_hands_its_own_variable_to_its_parse(self, monkeypatch, name, env, unset_reads):
        """Raw, unstripped, and '' when the variable is not set."""
        seen = []
        monkeypatch.setattr(auto_executor_module, name, lambda raw: seen.append(raw) or 'the parse\'s answer')
        for other in (KILL, ARM, MULTIPLE):
            monkeypatch.setenv(other, 'another variable')
        monkeypatch.setenv(env, ' as typed ')
        assert getattr(_bare(), unset_reads) == 'the parse\'s answer'
        monkeypatch.delenv(env)
        assert getattr(_bare(), unset_reads) == 'the parse\'s answer'
        assert seen == [' as typed ', '']
