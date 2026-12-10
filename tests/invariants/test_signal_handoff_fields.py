"""Nothing execution-relevant is lost or invented between a strategy and the executor.

    For ALL signals a strategy returns and ALL deployment contexts, every field
    of the ``SignalWork`` the executor decides on equals its source - the
    signal for what to do (action, size, confidence, the exit rule), the
    deployment for what it may do (the arm, paper_only, the manifest envelope,
    the fixed notional, pyramiding, its generation), the strategy's state for
    RUNNING, and the DISPATCH for the instrument and the bar. A deployment with
    no context can arm nothing.

Every gate in the executor is tested, and every one of them believes what it is
told here. Before this file ``state_running=True``, ``paper_only=False``, a
dropped ``trade_amount``, an empty manifest, ``probability=1.0`` and
``max_hold_bars=None`` could each be written into the hand-off as a constant and
no test failed: the loader's tests stopped at the context and the executor's
started from a hand-built ``SignalWork``. A validated manifest enforced by
nothing, a disabled strategy reported as running, a fixed notional replaced by
the auto-sizer.

The expectation is written out field by field below, not imported from the
implementation. It is stated twice: on the pure function
(``trader/strategy/signal_handoff.build_signal_work``) and through the runtime
method that calls it (``StrategyRuntime._submit_auto_execution``), so the wire
between the two is covered as well.

One thing the hand-off does not do today is pinned as ``xfail(strict)``: a NaN
or infinite probability or risk from an in-process strategy reaches the executor
as it is, where a NaN confidence is sized at full size (BUG-21).
"""
import datetime as dt
import math
from types import SimpleNamespace

import pandas as pd
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from trader.objects import Action, BarSize
from trader.strategy.auto_executor import SignalWork
from trader.strategy.signal_handoff import (
    DEFAULT_SESSION_TZ, bar_interval_seconds, build_signal_work, declared_conids, stated_count, stated_number)
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.strategy import Signal, Strategy, StrategyContext, StrategyState

_SETTINGS = settings(max_examples=250, deadline=None, suppress_health_check=list(HealthCheck))

# Seconds per bar, written out by hand: the denominator of the executor's
# stale-bar gate and the interval its session rule adds to the bar.
SECONDS = {
    BarSize.Secs1: 1.0, BarSize.Secs5: 5.0, BarSize.Secs10: 10.0, BarSize.Secs15: 15.0, BarSize.Secs30: 30.0,
    BarSize.Mins1: 60.0, BarSize.Mins2: 120.0, BarSize.Mins3: 180.0, BarSize.Mins5: 300.0, BarSize.Mins10: 600.0,
    BarSize.Mins15: 900.0, BarSize.Mins20: 1200.0, BarSize.Mins30: 1800.0, BarSize.Hours1: 3600.0,
    BarSize.Hours2: 7200.0, BarSize.Hours3: 10800.0, BarSize.Hours4: 14400.0, BarSize.Hours8: 28800.0,
    BarSize.Days1: 86400.0, BarSize.Weeks1: 604800.0,
}
ZONES = ['Australia/Sydney', 'Asia/Hong_Kong', 'Europe/London', 'America/New_York']

_numbers = st.floats(allow_nan=False, allow_infinity=False) | st.integers(min_value=-10 ** 9, max_value=10 ** 9)
_signals = st.builds(
    Signal,
    source_name=st.text(max_size=8),
    action=st.sampled_from(Action),
    probability=_numbers, risk=_numbers, quantity=_numbers,
    conid=st.integers(min_value=0, max_value=10 ** 9),
    max_hold_bars=st.none() | st.integers(min_value=1, max_value=10 ** 5),
    close_by_time=st.none() | st.times(),
)
_contexts = st.builds(
    StrategyContext,
    name=st.text(max_size=8),
    bar_size=st.sampled_from(sorted(SECONDS)),
    conids=st.lists(st.integers(min_value=1, max_value=10 ** 6), max_size=3),
    universe=st.none(),
    historical_days_prior=st.just(0),
    paper_only=st.booleans(),
    storage=st.none(), universe_accessor=st.none(), logger=st.none(),
    auto_execute=st.booleans(),
    pyramid_max_adds=st.integers(min_value=0, max_value=9),
    trade_amount=st.floats(min_value=0, max_value=1e7, allow_nan=False),
    manifest_allowed_conids=st.none() | st.lists(st.integers(min_value=1, max_value=10 ** 6), max_size=3),
    manifest_direction=st.sampled_from([None, 'long']),
    manifest_max_opens_per_day=st.none() | st.integers(min_value=1, max_value=99),
    manifest_max_opens_per_hour=st.none() | st.integers(min_value=1, max_value=99),
    params=st.just({}) | st.sampled_from(ZONES).map(lambda zone: {'SESSION_TZ': zone, 'THRESHOLD': 5}),
    deployment_generation=st.text(alphabet='0123456789abcdef', min_size=0, max_size=32),
)
_bars = st.datetimes(min_value=dt.datetime(2020, 1, 1), max_value=dt.datetime(2030, 1, 1)).map(
    lambda stamp: pd.Timestamp(stamp, tz='UTC'))
_conids = st.integers(min_value=1, max_value=10 ** 9)


def _expected(signal, ctx, state, conid, bar):
    """Every field of the SignalWork, from its source. Written out, on purpose."""
    zone = ctx.params.get('SESSION_TZ', 'America/New_York')
    return SignalWork(
        # which order this is, and for whom
        strategy_name=ctx.name if ctx.name else 'unknown',
        conid=conid,
        action=signal.action,
        bar_ts=bar.tz_convert(zone),
        bar_size_seconds=SECONDS[ctx.bar_size],
        # what the strategy asked for
        probability=float(signal.probability),
        risk=float(signal.risk),
        quantity=float(signal.quantity),
        close_by_time=signal.close_by_time,
        max_hold_bars=signal.max_hold_bars,
        # what the deployment may do
        auto_execute=ctx.auto_execute,
        paper_only=ctx.paper_only,
        pyramid_max_adds=ctx.pyramid_max_adds,
        trade_amount=ctx.trade_amount,
        deployment_generation=ctx.deployment_generation,
        manifest_allowed_conids=ctx.manifest_allowed_conids,
        manifest_direction=ctx.manifest_direction,
        manifest_max_opens_per_day=ctx.manifest_max_opens_per_day,
        manifest_max_opens_per_hour=ctx.manifest_max_opens_per_hour,
        # what the strategy is doing now
        state_running=(state is StrategyState.RUNNING),
    )


def _assert_carried(work, signal, ctx, state, conid, bar):
    assert work == _expected(signal, ctx, state, conid, bar)
    assert str(work.bar_ts.tz) == ctx.params.get('SESSION_TZ', 'America/New_York')
    assert type(work.probability) is float and type(work.risk) is float and type(work.quantity) is float
    assert type(work.state_running) is bool and type(work.auto_execute) is bool and type(work.paper_only) is bool
    if ctx.manifest_allowed_conids is not None:
        assert work.manifest_allowed_conids is not ctx.manifest_allowed_conids, 'the executor holds its own list'


def _through_the_runtime(strategy, conid, signal, bar):
    handed = []
    runtime = StrategyRuntime.__new__(StrategyRuntime)
    runtime.auto_executor = SimpleNamespace(submit_signal=handed.append)
    runtime._submit_auto_execution(strategy, conid, signal, bar)
    work, = handed
    return work


def _deployed(ctx, state):
    strategy = Strategy()
    strategy.install(ctx)
    strategy.state = state
    return strategy


# ---------------------------------------------------------------------------
# The property.
# ---------------------------------------------------------------------------

class TestEveryFieldEqualsItsSource:
    @_SETTINGS
    @given(signal=_signals, ctx=_contexts, state=st.sampled_from(StrategyState), conid=_conids, bar=_bars)
    def test_on_the_pure_mapping(self, signal, ctx, state, conid, bar):
        work = build_signal_work(signal, ctx, state, conid, bar, name=ctx.name, bar_size=ctx.bar_size)
        _assert_carried(work, signal, ctx, state, conid, bar)

    @_SETTINGS
    @given(signal=_signals, ctx=_contexts, state=st.sampled_from(StrategyState), conid=_conids, bar=_bars)
    def test_through_the_runtime_that_hands_it_to_the_executor(self, signal, ctx, state, conid, bar):
        work = _through_the_runtime(_deployed(ctx, state), conid, signal, bar)
        _assert_carried(work, signal, ctx, state, conid, bar)

    @_SETTINGS
    @given(signal=_signals, ctx=_contexts, state=st.sampled_from(StrategyState), conid=_conids, bar=_bars)
    def test_the_signal_and_the_context_are_left_as_they_were(self, signal, ctx, state, conid, bar):
        before = (repr(signal), repr(ctx))
        build_signal_work(signal, ctx, state, conid, bar, name=ctx.name, bar_size=ctx.bar_size)
        assert (repr(signal), repr(ctx)) == before

    @_SETTINGS
    @given(signal=_signals, ctx=_contexts, conid=_conids, bar=_bars)
    def test_a_naive_live_bar_is_a_utc_instant(self, signal, ctx, conid, bar):
        work = build_signal_work(signal, ctx, StrategyState.RUNNING, conid, bar.tz_localize(None),
                                 name=ctx.name, bar_size=ctx.bar_size)
        assert work.bar_ts == bar and str(work.bar_ts.tz) == ctx.params.get('SESSION_TZ', 'America/New_York')

    @_SETTINGS
    @given(signal=_signals, state=st.sampled_from(StrategyState), conid=_conids, bar=_bars,
           name=st.none() | st.text(max_size=6), bar_size=st.none() | st.sampled_from(sorted(SECONDS)))
    def test_a_deployment_with_no_context_can_arm_nothing(self, signal, state, conid, bar, name, bar_size):
        work = build_signal_work(signal, None, state, conid, bar, name=name, bar_size=bar_size)
        assert work == SignalWork(
            strategy_name=name if name else 'unknown', conid=conid, action=signal.action,
            bar_ts=bar.tz_convert('America/New_York'), bar_size_seconds=SECONDS.get(bar_size, 0.0),
            probability=float(signal.probability), risk=float(signal.risk), quantity=float(signal.quantity),
            close_by_time=signal.close_by_time, max_hold_bars=signal.max_hold_bars,
            state_running=(state is StrategyState.RUNNING),
            # ...and everything a deployment grants is absent:
            auto_execute=False, paper_only=False, pyramid_max_adds=0, trade_amount=0.0,
            deployment_generation='', manifest_allowed_conids=None, manifest_direction=None,
            manifest_max_opens_per_day=None, manifest_max_opens_per_hour=None)

    def test_the_default_session_clock_is_new_york(self):
        assert DEFAULT_SESSION_TZ == 'America/New_York'


# ---------------------------------------------------------------------------
# The finite domains, exhaustively.
# ---------------------------------------------------------------------------

BAR = pd.Timestamp('2026-07-06 00:39:00', tz='UTC')


def _context(**changes):
    values = dict(name='deployed', bar_size=BarSize.Mins5, conids=[1111, 2222], universe=None,
                  historical_days_prior=0, paper_only=False, storage=None, universe_accessor=None, logger=None,
                  auto_execute=True, deployment_generation='g' * 32)
    values.update(changes)
    return StrategyContext(**values)


def _buy(**changes):
    values = dict(source_name='family', action=Action.BUY, probability=0.6, risk=0.4, quantity=10)
    values.update(changes)
    return Signal(**values)


class TestExhaustively:
    @pytest.mark.parametrize('state', list(StrategyState))
    def test_running_is_reported_for_exactly_one_state(self, state):
        for work in (build_signal_work(_buy(), _context(), state, 1111, BAR, name='deployed', bar_size=BarSize.Mins5),
                     _through_the_runtime(_deployed(_context(), state), 1111, _buy(), BAR)):
            assert work.state_running is (state is StrategyState.RUNNING)

    @pytest.mark.parametrize('bar_size', sorted(SECONDS))
    def test_the_interval_of_every_bar_size(self, bar_size):
        assert bar_interval_seconds(bar_size) == SECONDS[bar_size]
        assert type(bar_interval_seconds(bar_size)) is float
        assert _through_the_runtime(_deployed(_context(bar_size=bar_size), StrategyState.RUNNING),
                                    1111, _buy(), BAR).bar_size_seconds == SECONDS[bar_size]

    def test_the_table_above_covers_every_bar_size_but_the_month(self):
        assert set(BarSize) - set(SECONDS) == {BarSize.Months1}

    @pytest.mark.filterwarnings('ignore::Warning')
    def test_a_month_is_never_given_a_plausible_interval(self):
        assert 0.0 <= bar_interval_seconds(BarSize.Months1) < 1.0

    @pytest.mark.parametrize('unknown', [None, '1 min', 'nonsense', 99, 1.5, object()])
    def test_a_bar_size_that_is_not_one_is_an_unknown_interval(self, unknown):
        assert bar_interval_seconds(unknown) == 0.0 and type(bar_interval_seconds(unknown)) is float

    def test_an_interval_that_cannot_be_converted_is_unknown(self, monkeypatch):
        def unavailable(bar_size):
            raise ValueError('no frequency for this bar size')
        monkeypatch.setattr(BarSize, 'to_pandas_freq', unavailable)
        assert bar_interval_seconds(BarSize.Mins1) == 0.0
        assert _through_the_runtime(_deployed(_context(), StrategyState.RUNNING), 1111, _buy(), BAR
                                    ).bar_size_seconds == 0.0

    @pytest.mark.parametrize('action', list(Action))
    def test_every_action_is_carried_as_it_is(self, action):
        assert build_signal_work(_buy(action=action), _context(), StrategyState.RUNNING, 1111, BAR,
                                 name='deployed', bar_size=BarSize.Mins5).action is action


# ---------------------------------------------------------------------------
# The four scalar decisions.
# ---------------------------------------------------------------------------

class TestANumberNobodyStated:
    @pytest.mark.parametrize('nothing', [None, 0, 0.0, -0.0, False, '', [], {}])
    def test_is_zero_and_a_float(self, nothing):
        assert stated_number(nothing) == 0.0 and type(stated_number(nothing)) is float

    @_SETTINGS
    @given(st.floats(allow_nan=False) | st.integers(min_value=-10 ** 15, max_value=10 ** 15))
    def test_a_stated_number_is_carried_exactly(self, value):
        assert stated_number(value) == value and type(stated_number(value)) is float

    def test_an_unreadable_number_stays_unreadable(self):
        assert math.isnan(stated_number(float('nan')))
        assert stated_number(float('inf')) == float('inf') and stated_number(float('-inf')) == float('-inf')

    @pytest.mark.parametrize('value, error', [('half', ValueError), ([0.5], TypeError), ({'p': 1}, TypeError),
                                              (10 ** 400, OverflowError), (object(), TypeError)])
    def test_what_is_not_a_number_is_refused(self, value, error):
        with pytest.raises(error):
            stated_number(value)

    @pytest.mark.parametrize('nothing', [None, 0, 0.0, False, '', []])
    def test_a_count_nobody_stated_is_zero(self, nothing):
        assert stated_count(nothing) == 0 and type(stated_count(nothing)) is int

    @pytest.mark.parametrize('value, expected', [(1, 1), (7, 7), (2.9, 2), (True, 1), ('3', 3)])
    def test_a_stated_count(self, value, expected):
        assert stated_count(value) == expected and type(stated_count(value)) is int

    @pytest.mark.parametrize('value, error', [(float('nan'), ValueError), (float('inf'), OverflowError),
                                              ('many', ValueError), ([2], TypeError)])
    def test_what_is_not_a_count_is_refused(self, value, error):
        with pytest.raises(error):
            stated_count(value)


class TestTheDeclaredEnvelope:
    def test_no_envelope_stays_no_envelope(self):
        assert declared_conids(None) is None

    def test_an_empty_envelope_is_not_no_envelope(self):
        """[] is 'nothing is tradeable'; the executor refuses every open under it."""
        assert declared_conids([]) == [] and declared_conids([]) is not None

    @_SETTINGS
    @given(st.lists(st.integers(), max_size=5))
    def test_the_executor_gets_an_equal_list_of_its_own(self, conids):
        copy = declared_conids(conids)
        assert copy == conids and copy is not conids and type(copy) is list

    def test_a_tuple_is_carried_as_a_list(self):
        assert declared_conids((1111, 2222)) == [1111, 2222]

    def test_end_to_end_an_empty_envelope_reaches_the_executor_as_empty(self):
        work = _through_the_runtime(_deployed(_context(manifest_allowed_conids=[]), StrategyState.RUNNING),
                                    1111, _buy(), BAR)
        assert work.manifest_allowed_conids == []


# ---------------------------------------------------------------------------
# What the hand-off does not do today.
# ---------------------------------------------------------------------------

class TestNumbersTheExecutorCannotUse:
    # This is the HAND-OFF's half of BUG-21, and it stays red until the hand-off
    # itself is changed. The defect is where the executor turns a NaN confidence
    # into full size; a fix made there closes BUG-21 and leaves this xfailed,
    # correctly - what is asked here is that a number the executor cannot use
    # never reaches it from an in-process strategy at all, as it never does
    # from a strategy in a child process.
    @pytest.mark.xfail(strict=True, reason=(
        'BUG-21: a NaN (or infinite) probability or risk from an in-process strategy is handed to the '
        'executor as it is, and max(0.0, min(1.0, nan)) there sizes the open at full confidence'))
    @pytest.mark.parametrize('field', ['probability', 'risk'])
    @pytest.mark.parametrize('value', [float('nan'), float('inf'), float('-inf')])
    def test_a_confidence_or_risk_that_is_not_finite_never_reaches_the_executor(self, field, value):
        try:
            work = _through_the_runtime(_deployed(_context(), StrategyState.RUNNING), 1111,
                                        _buy(**{field: value}), BAR)
        except Exception:                                         # noqa: BLE001 - refused: nothing was handed over
            return
        assert math.isfinite(work.probability) and math.isfinite(work.risk)

    @_SETTINGS
    @given(signal=_signals, ctx=_contexts, conid=_conids, bar=_bars)
    def test_control_finite_numbers_arrive_finite(self, signal, ctx, conid, bar):
        work = _through_the_runtime(_deployed(ctx, StrategyState.RUNNING), conid, signal, bar)
        assert math.isfinite(work.probability) and math.isfinite(work.risk) and math.isfinite(work.quantity)


# ---------------------------------------------------------------------------
# A field nobody stated.
# ---------------------------------------------------------------------------

# What a signal may state beyond its action, and what a deployment may grant
# beyond the arm - each with a value that is not the "nothing stated" one.
_A_SIGNAL_STATES = {'probability': 0.37, 'risk': 0.81, 'quantity': 25.0, 'close_by_time': dt.time(15, 45),
                    'max_hold_bars': 12}
_A_DEPLOYMENT_GRANTS = {'pyramid_max_adds': 2, 'trade_amount': 2000.0, 'manifest_allowed_conids': [1111],
                        'manifest_direction': 'long', 'manifest_max_opens_per_day': 3,
                        'manifest_max_opens_per_hour': 2, 'deployment_generation': 'g' * 32}
# What the executor must be told when that was never stated: no confidence, no
# size, no exit rule; no pyramiding, no fixed notional, no envelope, no generation.
_NOTHING_STATED = {'probability': 0.0, 'risk': 0.0, 'quantity': 0.0, 'close_by_time': None, 'max_hold_bars': None,
                   'pyramid_max_adds': 0, 'trade_amount': 0.0, 'manifest_allowed_conids': None,
                   'manifest_direction': None, 'manifest_max_opens_per_day': None,
                   'manifest_max_opens_per_hour': None, 'deployment_generation': ''}
_OPTIONAL = sorted(_NOTHING_STATED)


def _handed_over_when_only_these_are_stated(stated):
    """The SignalWork for a signal and a deployment object that HAVE only the
    attributes in ``stated`` (beyond the ones every signal and deployment has)."""
    signal = SimpleNamespace(action=Action.BUY, **{name: value for name, value in _A_SIGNAL_STATES.items()
                                                   if name in stated})
    deployment = SimpleNamespace(params={}, auto_execute=True, paper_only=False,
                                 **{name: value for name, value in _A_DEPLOYMENT_GRANTS.items() if name in stated})
    return build_signal_work(signal, deployment, StrategyState.RUNNING, 1111, BAR, name='deployed',
                             bar_size=BarSize.Mins5)


def _assert_nothing_was_invented(work, stated):
    for name in _OPTIONAL:
        expected = {**_A_SIGNAL_STATES, **_A_DEPLOYMENT_GRANTS}[name] if name in stated else _NOTHING_STATED[name]
        value = getattr(work, name)
        assert value == expected and type(value) is type(expected), (
            f'{name} was {"stated as " + repr(expected) if name in stated else "never stated"} '
            f'and the executor was told {value!r}')


class TestNothingIsInventedForAFieldNobodyStated:
    """A signal or a deployment object that predates a field does not have it.
    The executor is then told that nothing was stated - never a default
    confidence, size, exit rule, notional, envelope or generation that would
    size an order or let one through."""

    def test_a_signal_that_states_only_its_action_and_a_deployment_that_grants_only_the_arm(self):
        """The case to read first."""
        work = _handed_over_when_only_these_are_stated(set())
        assert (work.probability, work.risk, work.quantity) == (0.0, 0.0, 0.0)
        assert work.close_by_time is None and work.max_hold_bars is None
        assert (work.pyramid_max_adds, work.trade_amount) == (0, 0.0)
        assert work.manifest_allowed_conids is None and work.manifest_direction is None
        assert work.manifest_max_opens_per_day is None and work.manifest_max_opens_per_hour is None
        assert work.deployment_generation == ''
        assert work.auto_execute is True and work.action is Action.BUY and work.conid == 1111

    @pytest.mark.parametrize('missing', _OPTIONAL)
    def test_one_missing_field_changes_that_field_and_no_other(self, missing):
        stated = set(_OPTIONAL) - {missing}
        _assert_nothing_was_invented(_handed_over_when_only_these_are_stated(stated), stated)

    @pytest.mark.parametrize('present', _OPTIONAL)
    def test_one_stated_field_is_carried_and_no_other_appears(self, present):
        _assert_nothing_was_invented(_handed_over_when_only_these_are_stated({present}), {present})

    @_SETTINGS
    @given(stated=st.sets(st.sampled_from(_OPTIONAL)))
    def test_for_every_combination_of_stated_and_missing_fields(self, stated):
        _assert_nothing_was_invented(_handed_over_when_only_these_are_stated(stated), stated)
