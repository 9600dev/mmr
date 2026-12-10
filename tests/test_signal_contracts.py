"""The contracts beside the signal hand-off and the signal pipe: what they state, and where they run.

``trader/strategy/signal_handoff.py`` and ``trader/trading/signal_codec.py`` hold six
scalar decisions between a strategy's ``Signal`` and the executor. Each exists twice: a
PLAIN function, which the live path runs, and a CONTRACTED function of the same name
without the underscore, which calls the plain one and carries the ``deal`` contract.

1. **The contracts state the answer.** A contract that says "a float" and "0 when
   nothing was stated" is satisfied by a body that returns one more pyramid add than
   the deployment allows, twice the quantity the strategy asked for, an envelope with
   a conId missing, or sixty seconds for every bar size - and a symbolic checker then
   reports "clean" for each of them. Here every such body is put behind the REAL
   contract (the plain function is replaced, the contracted one is called) and must be
   refused. The same bodies are given to CrossHair by hand when a contract changes;
   this file is what keeps the answer from drifting between those runs.
2. **The bar interval is checked for every bar size there is.** CrossHair cannot
   examine that decision (under the checker ``BarSize.to_pandas_freq`` raises and the
   conversion answers "unknown" on every path). Its domain is finite, so the contract
   is evaluated here for all of it.
3. **The contracts' own tables.** Each contract compares with a second statement of
   the rule; these are the tables of those statements.
4. **The contracts are not on the live path.** ``build_signal_work`` and
   ``signal_from_wire`` run the plain functions. What that buys - the hand-off and the
   pipe fail exactly as the code they were extracted from failed - is pinned, against
   that code, in ``tests/test_handoff_conversion_failures.py``.
"""
import datetime as dt
import json
import math
from types import SimpleNamespace

import deal
import pandas as pd
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from trader.objects import Action, BarSize
from trader.strategy import signal_handoff
from trader.strategy.signal_handoff import (
    bar_interval_seconds, build_signal_work, declared_conids, stated_count, stated_number)
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading import signal_codec
from trader.trading.signal_codec import first_non_finite, is_finite_number, signal_from_wire, signal_to_wire
from trader.trading.strategy import Signal, Strategy, StrategyContext, StrategyState

_SETTINGS = settings(max_examples=200, deadline=None, suppress_health_check=list(HealthCheck))
NAN, INF = float('nan'), float('inf')


# ---------------------------------------------------------------------------
# 1. A wrong body behind each contract.
# ---------------------------------------------------------------------------

def _usable(value):
    return not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value)


def _names_the_last(probability, risk, quantity):
    found = None
    for name, value in zip(('probability', 'risk', 'quantity'), (probability, risk, quantity)):
        if not _usable(value):
            found = name
    return found


# (what is wrong, the plain function that is replaced, the wrong body, an input that shows it,
#  words of the statement that must refuse it - '' for a statement that carries none)
WRONG_HAND_OFF = [
    # -- a number as the strategy or its deployment stated it
    ('a number nobody stated is 1.0', '_stated_number', lambda value: float(value or 1.0), None,
     'a number nobody stated is 0.0'),
    ('zero is read as "not stated" and becomes 1.0', '_stated_number', lambda value: float(value or 1.0), 0,
     'a number nobody stated is 0.0'),
    ('a stated float is halved', '_stated_number', lambda value: float(value or 0.0) / 2, 0.5,
     'a float that was stated arrives as stated'),
    ('the sign of a stated float is lost', '_stated_number', lambda value: abs(float(value or 0.0)), -0.25,
     'a float that was stated arrives as stated'),
    ('a NaN is made readable', '_stated_number', lambda value: 0.0 if value != value else float(value or 0.0), NAN,
     'a NaN stays a NaN'),
    ('a stated whole number is doubled', '_stated_number',
     lambda value: float(value or 0.0) * (2 if isinstance(value, int) else 1), 10,
     'a whole number that was stated arrives as that number'),
    ('a stated whole number is one more', '_stated_number',
     lambda value: float(value or 0.0) + (1 if isinstance(value, int) and value else 0), 7,
     'a whole number that was stated arrives as that number'),
    ('the sign of a stated whole number is lost', '_stated_number', lambda value: abs(float(value or 0.0)), -3,
     'a whole number that was stated arrives as that number'),
    ('a whole number stays a whole number', '_stated_number', lambda value: value or 0.0, 3, ''),
    # -- a count as the deployment stated it
    ('one more than the stated count', '_stated_count', lambda value: int(value or 0) + (1 if value else 0), 2,
     'not one more, not one fewer'),
    ('one fewer than the stated count', '_stated_count', lambda value: int(value or 0) - (1 if value else 0), 2,
     'not one more, not one fewer'),
    ('the sign of a count is lost', '_stated_count', lambda value: abs(int(value or 0)), -2,
     'not one more, not one fewer'),
    ('a count nobody stated is 1', '_stated_count', lambda value: int(value or 1), None,
     'a count nobody stated is 0'),
    ('a fraction is rounded to the nearest count', '_stated_count', lambda value: round(value or 0), 2.9,
     'loses its fraction, toward zero'),
    ('a fraction is rounded up', '_stated_count', lambda value: math.ceil(value or 0), 2.1,
     'loses its fraction, toward zero'),
    ('a negative fraction is rounded away from zero', '_stated_count', lambda value: math.floor(value or 0), -2.5,
     'loses its fraction, toward zero'),
    ('the sign of a fractional count is lost', '_stated_count', lambda value: abs(int(value or 0)), -2.5,
     'loses its fraction, toward zero'),
    ('a count is returned as a float', '_stated_count', lambda value: float(int(value or 0)), 2, ''),
    # -- the manifest's envelope
    ("the context's own list is handed over", '_declared_conids', lambda value: value, [1111, 2222],
     "the executor holds its own list"),
    ('an empty envelope is no envelope', '_declared_conids', lambda value: list(value) if value else None, [],
     "None is 'no envelope declared'"),
    ('no envelope is an empty one', '_declared_conids', lambda value: list(value or []), None,
     "None is 'no envelope declared'"),
    ('the first conId is dropped', '_declared_conids',
     lambda value: list(value)[1:] if value is not None else None, [1111, 2222], 'none dropped, none added'),
    ('the last conId is dropped', '_declared_conids',
     lambda value: list(value)[:-1] if value is not None else None, [1111, 2222], 'none dropped, none added'),
    ('a conId is added', '_declared_conids',
     lambda value: list(value) + [3333] if value is not None else None, [1111], 'none dropped, none added'),
    ('a conId is replaced by another', '_declared_conids',
     lambda value: [conid + 1 for conid in value] if value is not None else None, [1111, 2222],
     'none dropped, none added'),
    ('the order is reversed', '_declared_conids',
     lambda value: list(value)[::-1] if value is not None else None, [1111, 2222], 'in the same order'),
    ('the envelope is handed over as a tuple', '_declared_conids',
     lambda value: tuple(value) if value is not None else None, [1111],
     "the executor holds its own list"),
    # -- the bar interval
    ('unknown is NaN', '_bar_interval_seconds', lambda bar_size: NAN, None, 'never negative, never NaN'),
    ('unknown is infinite', '_bar_interval_seconds', lambda bar_size: INF, None, 'never negative, never NaN'),
    ('an interval is negative', '_bar_interval_seconds', lambda bar_size: -60.0, BarSize.Mins1,
     'never negative, never NaN'),
    ('every interval is one minute', '_bar_interval_seconds', lambda bar_size: 60.0, BarSize.Mins5,
     "never another's"),
    ('seconds are reported as minutes', '_bar_interval_seconds',
     lambda bar_size: signal_handoff._SECONDS_IN_ONE_BAR.get(bar_size, 0.0) / 60.0, BarSize.Mins5,
     "never another's"),
    ('a day is read as an hour', '_bar_interval_seconds', lambda bar_size: 3600.0, BarSize.Days1,
     "never another's"),
    ('a month is thirty days', '_bar_interval_seconds', lambda bar_size: 2592000.0, BarSize.Months1,
     "never another's"),
    ('a month is one second', '_bar_interval_seconds', lambda bar_size: 1.0, BarSize.Months1,
     "never another's"),
    ('no bar size at all has an interval', '_bar_interval_seconds', lambda bar_size: 60.0, None,
     "never another's"),
    ('text that names a bar size has an interval', '_bar_interval_seconds', lambda bar_size: 60.0, '1 min',
     "never another's"),
]

WRONG_CODEC = [
    ('a NaN is admitted', '_is_finite_number',
     lambda value: _usable(value) or (isinstance(value, float) and value != value), (NAN,),
     'True exactly for an int or float'),
    ('an infinity is admitted', '_is_finite_number',
     lambda value: not isinstance(value, bool) and isinstance(value, (int, float)) and value == value, (-INF,),
     'True exactly for an int or float'),
    ('True is a number', '_is_finite_number',
     lambda value: isinstance(value, (int, float)) and math.isfinite(value), (True,),
     'True exactly for an int or float'),
    ('text is a number', '_is_finite_number', lambda value: True, ('0.5',), 'True exactly for an int or float'),
    ('nothing is a number', '_is_finite_number', lambda value: False, (0.5,), 'True exactly for an int or float'),
    ('the quantity is never looked at', '_first_non_finite',
     lambda probability, risk, quantity: _names_the_last(probability, risk, 0.0), (0.5, 0.5, NAN),
     'admitted only when all three'),
    ('a usable signal is refused', '_first_non_finite', lambda probability, risk, quantity: 'quantity',
     (0.5, 0.5, 0.5), 'the first one that cannot be used'),
    ('the LAST unusable number is the one named', '_first_non_finite', _names_the_last, (NAN, NAN, 0.5),
     'the first one that cannot be used'),
    ('a refusal always names the probability', '_first_non_finite',
     lambda probability, risk, quantity: None if _names_the_last(probability, risk, quantity) is None
     else 'probability', (0.5, NAN, 0.5), 'the first one that cannot be used'),
]


def _contracted(module, plain):
    return getattr(module, plain[1:])


def _ids(cases):
    return [case[0] for case in cases]


class TestAWrongBodyIsRefusedByTheContract:
    @pytest.mark.filterwarnings('ignore::Warning')               # pandas, about the month's frequency alias
    @pytest.mark.parametrize('what, plain, wrong, shown_by, statement', WRONG_HAND_OFF, ids=_ids(WRONG_HAND_OFF))
    def test_of_the_hand_off(self, monkeypatch, what, plain, wrong, shown_by, statement):
        _contracted(signal_handoff, plain)(shown_by)             # control: the real body keeps its contract
        monkeypatch.setattr(signal_handoff, plain, wrong)
        with pytest.raises(deal.PostContractError) as refusal:
            _contracted(signal_handoff, plain)(shown_by)
        assert statement in (refusal.value.message or ''), (
            f'refused, but by another statement than the one about this: {refusal.value.message!r}')

    @pytest.mark.parametrize('what, plain, wrong, shown_by, statement', WRONG_CODEC, ids=_ids(WRONG_CODEC))
    def test_of_the_pipe(self, monkeypatch, what, plain, wrong, shown_by, statement):
        _contracted(signal_codec, plain)(*shown_by)
        monkeypatch.setattr(signal_codec, plain, wrong)
        with pytest.raises(deal.PostContractError) as refusal:
            _contracted(signal_codec, plain)(*shown_by)
        assert statement in (refusal.value.message or '')

    @pytest.mark.parametrize('contracted, plain, module', [
        (stated_number, '_stated_number', signal_handoff), (stated_count, '_stated_count', signal_handoff),
        (is_finite_number, '_is_finite_number', signal_codec)])
    def test_an_exception_nobody_listed_is_a_broken_contract(self, monkeypatch, contracted, plain, module):
        """The contracted form lists what the conversion may raise for a number.
        This is the statement that must stay off the live path (see part 4)."""
        def fails(*args):
            raise RuntimeError('not one of the exceptions a number raises')
        monkeypatch.setattr(module, plain, fails)
        with pytest.raises(deal.RaisesContractError):
            contracted(0.5)

    def test_the_interval_contract_allows_no_exception_at_all(self, monkeypatch):
        def fails(bar_size):
            raise ValueError('no frequency')
        monkeypatch.setattr(signal_handoff, '_bar_interval_seconds', fails)
        with pytest.raises(deal.RaisesContractError):
            bar_interval_seconds(BarSize.Mins1)

    @pytest.mark.parametrize('value, error', [('half', ValueError), ([0.5], TypeError), (10 ** 400, OverflowError)])
    def test_the_three_exceptions_a_number_raises_are_not_broken_contracts(self, value, error):
        with pytest.raises(error):
            stated_number(value)


# ---------------------------------------------------------------------------
# 2. The bar interval, for every bar size there is.
# ---------------------------------------------------------------------------

# Seconds per unit as an operator writes a bar size in strategy_runtime.yaml
# ('5 mins', '1 hour'). A third statement of the interval, from the NAME.
UNIT = {'secs': 1, 'min': 60, 'mins': 60, 'hour': 3600, 'hours': 3600, 'day': 86400, 'week': 604800}


def _seconds_by_name(bar_size):
    count, unit = str(bar_size).split()
    return float(int(count) * UNIT[unit])


class TestTheBarIntervalForEveryBarSize:
    @pytest.mark.parametrize('bar_size', [size for size in BarSize if size is not BarSize.Months1])
    def test_the_contract_holds_and_the_interval_is_what_the_name_says(self, bar_size):
        assert bar_interval_seconds(bar_size) == _seconds_by_name(bar_size) > 0.0
        assert signal_handoff._bar_interval_seconds(bar_size) == _seconds_by_name(bar_size)

    @pytest.mark.filterwarnings('ignore::Warning')
    def test_the_contract_holds_for_a_month_which_has_no_interval(self):
        assert 0.0 <= bar_interval_seconds(BarSize.Months1) < 1.0

    @pytest.mark.parametrize('unknown', [None, '1 min', 'nonsense', 21, 60, 99, 1.5, -1, [], {}, object()])
    def test_the_contract_holds_for_what_is_not_a_bar_size(self, unknown):
        assert bar_interval_seconds(unknown) == 0.0

    @pytest.mark.parametrize('number, bar_size', [(5, BarSize.Mins1), (5.0, BarSize.Mins1), (True, BarSize.Secs5),
                                                  (0, BarSize.Secs1), (18, BarSize.Days1)])
    def test_a_number_that_equals_a_bar_size_is_read_as_that_bar_size(self, number, bar_size):
        """Recorded, not endorsed. ``BarSize`` is an ``IntEnum`` and
        ``BarSize.to_pandas_freq`` looks its argument up by equality, so the
        plain number 5 is one-minute bars to it. A deployment's bar size is
        parsed from text and is always a ``BarSize``; the contract states what
        the conversion does with whatever it is given."""
        assert number == bar_size and not isinstance(number, BarSize)
        assert bar_interval_seconds(number) == _seconds_by_name(bar_size)
        assert signal_handoff._bar_interval_seconds(number) == _seconds_by_name(bar_size)

    def test_the_domain_checked_above_is_the_whole_enum(self):
        assert len(BarSize) == 21 and [str(size) for size in BarSize] == BarSize.bar_sizes()

    def test_the_contracts_table_has_every_bar_size_but_the_month_and_agrees_with_the_names(self):
        table = signal_handoff._SECONDS_IN_ONE_BAR
        assert set(table) == set(BarSize) - {BarSize.Months1}
        assert all(type(key) is BarSize and type(seconds) is float for key, seconds in table.items())
        assert {size: _seconds_by_name(size) for size in table} == table


# ---------------------------------------------------------------------------
# 3. The contracts' own tables.
# ---------------------------------------------------------------------------

class TestTheIntervalContractsSecondOpinion:
    @pytest.mark.parametrize('bar_size', sorted(signal_handoff._SECONDS_IN_ONE_BAR))
    def test_a_bar_size_has_exactly_its_own_interval(self, bar_size):
        mine = signal_handoff._SECONDS_IN_ONE_BAR[bar_size]
        assert signal_handoff._is_the_interval_of(bar_size, mine) is True
        for other in (mine / 60.0, mine * 60.0, mine + 1.0, mine - 1.0, mine / 2, -mine, NAN, INF, 0.5):
            assert signal_handoff._is_the_interval_of(bar_size, other) is False, (bar_size, other)

    def test_no_two_bar_sizes_share_an_interval(self):
        seconds = list(signal_handoff._SECONDS_IN_ONE_BAR.values())
        assert len(set(seconds)) == len(seconds) and seconds == sorted(seconds)

    @pytest.mark.parametrize('seconds, allowed', [(0.001, True), (0.5, True), (0.999, True), (1.0, False),
                                                  (60.0, False), (2592000.0, False), (2678400.0, False)])
    def test_a_month_is_anything_under_a_second_and_nothing_from_a_second_up(self, seconds, allowed):
        assert signal_handoff._is_the_interval_of(BarSize.Months1, seconds) is allowed

    @pytest.mark.parametrize('not_a_bar_size', [None, '1 min', '5 mins', 21, 60, 99, 1.5, -1, object()])
    @pytest.mark.parametrize('seconds', [0.001, 1.0, 60.0, 300.0])
    def test_what_is_not_a_bar_size_has_no_interval(self, not_a_bar_size, seconds):
        assert signal_handoff._is_the_interval_of(not_a_bar_size, seconds) is False

    def test_a_number_that_equals_a_bar_size_has_that_bar_sizes_interval_and_no_other(self):
        """The second opinion reads a bar size as the conversion reads it - by
        equality - so that it never refuses what the conversion really answers."""
        assert signal_handoff._is_the_interval_of(5, 60.0) is True
        assert signal_handoff._is_the_interval_of(5, 300.0) is False
        assert signal_handoff._is_the_interval_of(20, 0.001) is True         # 20 is the month
        assert signal_handoff._is_the_interval_of(20, 1.0) is False


# ---------------------------------------------------------------------------
# 4. The live path runs the plain functions.
# ---------------------------------------------------------------------------

BAR = pd.Timestamp('2026-07-06 00:39:00', tz='UTC')
_HAND_OFF_CONTRACTED = ['bar_interval_seconds', 'stated_number', 'stated_count', 'declared_conids']
_PIPE_CONTRACTED = ['is_finite_number', 'first_non_finite']


def _never(*args, **kwargs):
    raise AssertionError('a contracted function was called on the live path')


def _context(**changes):
    values = dict(name='deployed', bar_size=BarSize.Mins5, conids=[1111, 2222], universe=None,
                  historical_days_prior=0, paper_only=False, storage=None, universe_accessor=None, logger=None,
                  auto_execute=True, deployment_generation='g' * 32, pyramid_max_adds=2, trade_amount=2000.0,
                  manifest_allowed_conids=[1111, 2222])
    values.update(changes)
    return StrategyContext(**values)


def _buy(**changes):
    values = dict(source_name='family', action=Action.BUY, probability=0.6, risk=0.4, quantity=10)
    values.update(changes)
    return Signal(**values)


class TestTheContractedFormsAreNotOnTheLivePath:
    def test_the_mapping_never_calls_one(self, monkeypatch):
        expected = build_signal_work(_buy(), _context(), StrategyState.RUNNING, 2222, BAR,
                                     name='deployed', bar_size=BarSize.Mins5)
        for name in _HAND_OFF_CONTRACTED:
            monkeypatch.setattr(signal_handoff, name, _never)
        work = build_signal_work(_buy(), _context(), StrategyState.RUNNING, 2222, BAR,
                                 name='deployed', bar_size=BarSize.Mins5)
        assert work == expected
        assert (work.probability, work.risk, work.quantity) == (0.6, 0.4, 10.0)
        assert (work.trade_amount, work.pyramid_max_adds, work.bar_size_seconds) == (2000.0, 2, 300.0)
        assert work.manifest_allowed_conids == [1111, 2222]

    def test_the_runtimes_hand_off_never_calls_one(self, monkeypatch):
        for name in _HAND_OFF_CONTRACTED:
            monkeypatch.setattr(signal_handoff, name, _never)
        handed = []
        runtime = StrategyRuntime.__new__(StrategyRuntime)
        runtime.auto_executor = SimpleNamespace(submit_signal=handed.append)
        strategy = Strategy()
        strategy.install(_context())
        strategy.state = StrategyState.RUNNING
        runtime._submit_auto_execution(strategy, 2222, _buy(), BAR)
        work, = handed
        assert (work.conid, work.quantity, work.trade_amount, work.bar_size_seconds) == (2222, 10.0, 2000.0, 300.0)

    def test_the_parent_side_of_the_pipe_never_calls_one(self, monkeypatch):
        signal = _buy(date_time=dt.datetime(2026, 9, 8, 14, 30), max_hold_bars=20, close_by_time=dt.time(15, 45))
        payload = json.loads(json.dumps(signal_to_wire(signal)))
        for name in _PIPE_CONTRACTED:
            monkeypatch.setattr(signal_codec, name, _never)
        assert signal_from_wire(payload) == signal
        with pytest.raises(ValueError, match='signal risk must be finite numeric data'):
            signal_from_wire({**payload, 'risk': True})

    def test_control_each_contracted_form_calls_the_plain_one(self, monkeypatch):
        """...so what the contracts are checked against IS what the live path runs."""
        called = []
        for module, names in ((signal_handoff, _HAND_OFF_CONTRACTED), (signal_codec, _PIPE_CONTRACTED)):
            for name in names:
                plain = getattr(module, '_' + name)
                monkeypatch.setattr(module, '_' + name,
                                    lambda *args, _plain=plain, _name=name: (called.append(_name), _plain(*args))[1])
        assert bar_interval_seconds(BarSize.Mins5) == 300.0 and stated_number(0.5) == 0.5
        assert stated_count(2) == 2 and declared_conids([1111]) == [1111]
        assert is_finite_number(0.5) is True and first_non_finite(0.5, 0.5, NAN) == 'quantity'
        assert sorted(set(called)) == sorted(_HAND_OFF_CONTRACTED + _PIPE_CONTRACTED)


# ---------------------------------------------------------------------------
# The two forms answer alike for the values the fields are declared to hold.
# ---------------------------------------------------------------------------

def _outcome(function, *arguments):
    try:
        return 'returned', function(*arguments)
    except Exception as error:                                    # noqa: BLE001 - the outcome IS the exception
        return type(error), str(error)


def _same(left, right):
    return left == right or (left[0] == right[0] == 'returned' and left[1] != left[1] and right[1] != right[1])


_numbers = st.none() | st.floats() | st.integers() | st.integers(min_value=-10 ** 400, max_value=10 ** 400)


class TestTheContractedFormAnswersAsThePlainOne:
    @_SETTINGS
    @given(_numbers)
    def test_a_number(self, value):
        assert _same(_outcome(stated_number, value), _outcome(signal_handoff._stated_number, value))

    @_SETTINGS
    @given(_numbers)
    def test_a_count(self, value):
        assert _same(_outcome(stated_count, value), _outcome(signal_handoff._stated_count, value))

    @_SETTINGS
    @given(st.none() | st.lists(st.integers(), max_size=6))
    def test_an_envelope(self, value):
        assert declared_conids(value) == signal_handoff._declared_conids(value)

    @pytest.mark.filterwarnings('ignore::Warning')
    @pytest.mark.parametrize('bar_size', list(BarSize) + [None])
    def test_an_interval(self, bar_size):
        assert bar_interval_seconds(bar_size) == signal_handoff._bar_interval_seconds(bar_size)

    @_SETTINGS
    @given(st.tuples(*[st.none() | st.booleans() | st.floats() | st.integers() | st.text(max_size=3)] * 3))
    def test_the_admission_of_a_signals_three_numbers(self, numbers):
        assert _outcome(first_non_finite, *numbers) == _outcome(signal_codec._first_non_finite, *numbers)
        assert [_outcome(is_finite_number, value) for value in numbers] == [
            _outcome(signal_codec._is_finite_number, value) for value in numbers]

    @_SETTINGS
    @given(st.floats(allow_nan=False) | st.integers(min_value=-2 ** 53, max_value=2 ** 53))
    def test_a_stated_number_up_to_two_to_the_fifty_third_arrives_exactly(self, value):
        assert stated_number(value) == value

    @pytest.mark.parametrize('value', [2 ** 53 + 1, -(2 ** 53) - 1, 10 ** 22 + 1, 2 ** 1023 + 12345, 10 ** 300 + 7])
    def test_a_larger_whole_number_arrives_as_the_nearest_float_and_keeps_its_contract(self, value):
        """A float cannot hold it; the contract says "as exactly as a float can"."""
        assert stated_number(value) == float(value) and abs(int(stated_number(value)) - value) < abs(value) * 2 ** -52
