"""A number the hand-off cannot convert fails as the conversion fails, and nothing is handed over.

``StrategyRuntime._submit_auto_execution`` turns a signal's ``probability``, ``risk``
and ``quantity`` and a deployment's ``trade_amount`` and ``pyramid_max_adds`` into
numbers with ``float(value or 0.0)`` / ``int(value or 0)``, and copies the manifest's
allowed conIds with ``list(value)``. For an in-process strategy
(``strategy_isolate_callbacks: false``) the signal's values are whatever the
strategy's code put in its ``Signal``: nothing has checked them. When one cannot be
converted the hand-off raises, ``_handle_signal`` logs ``auto-execute submission
failed`` with that exception, and the executor is handed nothing. The parent side of
the worker pipe (``callback_worker._signal_from_dict``) judges the same three numbers
with ``math.isfinite``.

What this file pins is WHICH exception that is: the conversion's own, whatever its
type. The exception in that log line is all an operator has to go on, and a wrapper
around these conversions that lists the exceptions it expects replaces every other
one with an error of its own. ``deal.raises`` is such a wrapper - it compares
exception types exactly - and the first cut of the extracted mapping had it on this
path: the ``RuntimeError`` of a value with no truth value, a ``KeyError`` and any
SUBCLASS of ``ValueError`` each surfaced as an empty ``deal.RaisesContractError``.

Everything here goes through the real methods and imports nothing that was added by
the extraction, so the file runs unchanged against the code it characterizes.
"""
import datetime as dt
import json
import logging
import math
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest

from trader.objects import Action, BarSize
from trader.strategy.callback_worker import _signal_dict, _signal_from_dict
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.strategy import Signal, Strategy, StrategyContext, StrategyState

BAR = pd.Timestamp('2026-07-06 00:39:00', tz='UTC')


class NoTruthValue:
    """``bool()`` of it raises - as it does for a tensor of several elements."""

    def __bool__(self):
        raise RuntimeError('Boolean value of Tensor with more than one value is ambiguous')


class NoNumber:
    """``float()`` and ``int()`` of it fail with an exception of the caller's choosing."""

    def __init__(self, error):
        self.error = error

    def __float__(self):
        raise self.error

    def __int__(self):
        raise self.error


class Unreadable:
    def __iter__(self):
        raise RuntimeError('this envelope cannot be read')


# A value and the TYPE of the exception its conversion raises. The first rows of each
# table are the builtins' own refusals; the others are raised by the value itself - a
# type nobody would list, and a subclass of one that somebody might.
NOT_A_NUMBER = [
    ('abc', ValueError), ([0.5], TypeError), (10 ** 400, OverflowError),
    (NoTruthValue(), RuntimeError), (NoNumber(KeyError('no number here')), KeyError),
    (NoNumber(UnicodeError('undecodable')), UnicodeError), (NoNumber(ArithmeticError('no float')), ArithmeticError),
]
NOT_A_COUNT = [
    ('many', ValueError), ([2], TypeError), (float('inf'), OverflowError), (float('nan'), ValueError),
    (NoTruthValue(), RuntimeError), (NoNumber(KeyError('no count here')), KeyError),
    (NoNumber(UnicodeError('undecodable')), UnicodeError),
]
NOT_AN_ENVELOPE = [(7, TypeError), (Unreadable(), RuntimeError)]


def _labels(cases):
    return [f'{type(value).__name__}-{error.__name__}' for value, error in cases]


def _failure_of(conversion, value):
    """The exception ``conversion(value)`` raises, as (exact type, words)."""
    try:
        conversion(value)
    except Exception as error:                                    # noqa: BLE001 - the failure IS the answer
        return type(error), str(error)
    raise AssertionError(f'{value!r} converts; it does not belong in these tables')


def _as_a_number(value):
    return float(value or 0.0)


def _as_a_count(value):
    return int(value or 0)


def _deployed(**context):
    values = dict(name='deployed', bar_size=BarSize.Mins5, conids=[1111, 2222], universe=None,
                  historical_days_prior=0, paper_only=False, storage=None, universe_accessor=None,
                  logger=logging, auto_execute=True, deployment_generation='g' * 32)
    values.update(context)
    strategy = Strategy()
    strategy.install(StrategyContext(**values))
    strategy.state = StrategyState.RUNNING
    return strategy


def _sell(**fields):
    """A SELL: the signal that must not be lost for a reason nobody can read."""
    values = dict(source_name='family', action=Action.SELL, probability=0.6, risk=0.4, quantity=10)
    values.update(fields)
    return Signal(**values)


def _runtime():
    runtime = StrategyRuntime.__new__(StrategyRuntime)
    runtime.handed = []
    runtime.auto_executor = SimpleNamespace(submit_signal=runtime.handed.append)
    runtime.event_store = MagicMock()
    runtime.zmq_messagebus_client = MagicMock()
    return runtime


def _assert_the_hand_off_fails_as(expected, strategy, signal):
    error, words = expected
    runtime = _runtime()
    with pytest.raises(Exception) as failure:                    # noqa: PT011 - the exact type is asserted below
        runtime._submit_auto_execution(strategy, 2222, signal, BAR)
    assert type(failure.value) is error, (
        f'the hand-off raised {type(failure.value).__module__}.{type(failure.value).__name__}; '
        f'the conversion raises {error.__name__}')
    assert str(failure.value) == words
    assert runtime.handed == [], 'nothing reaches the executor'


class TestTheHandOffRaisesWhatTheConversionRaises:
    @pytest.mark.parametrize('value, error', NOT_A_NUMBER, ids=_labels(NOT_A_NUMBER))
    def test_the_tables_say_what_the_conversions_raise(self, value, error):
        assert _failure_of(_as_a_number, value)[0] is error

    @pytest.mark.parametrize('value, error', NOT_A_COUNT, ids=_labels(NOT_A_COUNT))
    def test_and_what_the_count_conversion_raises(self, value, error):
        assert _failure_of(_as_a_count, value)[0] is error

    @pytest.mark.parametrize('field', ['probability', 'risk', 'quantity'])
    @pytest.mark.parametrize('value, error', NOT_A_NUMBER, ids=_labels(NOT_A_NUMBER))
    def test_a_number_of_the_signal(self, field, value, error):
        _assert_the_hand_off_fails_as(_failure_of(_as_a_number, value), _deployed(), _sell(**{field: value}))

    @pytest.mark.parametrize('value, error', NOT_A_NUMBER, ids=_labels(NOT_A_NUMBER))
    def test_the_fixed_notional_of_the_deployment(self, value, error):
        _assert_the_hand_off_fails_as(_failure_of(_as_a_number, value), _deployed(trade_amount=value), _sell())

    @pytest.mark.parametrize('value, error', NOT_A_COUNT, ids=_labels(NOT_A_COUNT))
    def test_the_pyramiding_count_of_the_deployment(self, value, error):
        _assert_the_hand_off_fails_as(_failure_of(_as_a_count, value), _deployed(pyramid_max_adds=value), _sell())

    @pytest.mark.parametrize('value, error', NOT_AN_ENVELOPE, ids=_labels(NOT_AN_ENVELOPE))
    def test_the_manifest_envelope_of_the_deployment(self, value, error):
        expected = _failure_of(list, value)
        assert expected[0] is error
        _assert_the_hand_off_fails_as(expected, _deployed(manifest_allowed_conids=value), _sell())

    def test_the_first_conversion_that_fails_is_the_one_reported(self):
        """The signal's probability, risk and quantity, then the deployment's
        pyramiding count, then its fixed notional."""
        signal = _sell(probability=NoTruthValue(), risk='abc', quantity=[0.5])
        strategy = _deployed(trade_amount=NoNumber(KeyError('notional')), pyramid_max_adds='many')
        _assert_the_hand_off_fails_as(_failure_of(_as_a_number, signal.probability), strategy, signal)
        signal.probability = 0.6
        _assert_the_hand_off_fails_as(_failure_of(_as_a_number, 'abc'), strategy, signal)
        signal.risk = 0.4
        _assert_the_hand_off_fails_as(_failure_of(_as_a_number, [0.5]), strategy, signal)
        signal.quantity = 10
        _assert_the_hand_off_fails_as(_failure_of(_as_a_count, 'many'), strategy, signal)
        strategy.ctx.pyramid_max_adds = 0
        _assert_the_hand_off_fails_as((KeyError, "'notional'"), strategy, signal)

    def test_control_the_same_signal_with_usable_numbers_is_handed_over(self):
        runtime = _runtime()
        runtime._submit_auto_execution(_deployed(trade_amount=2000, pyramid_max_adds=2), 2222, _sell(), BAR)
        work, = runtime.handed
        assert (work.action, work.conid) == (Action.SELL, 2222)
        assert (work.probability, work.risk, work.quantity) == (0.6, 0.4, 10.0)
        assert (work.trade_amount, work.pyramid_max_adds) == (2000.0, 2)


class TestTheRuntimeLogsThatFailureAndCarriesOn:
    """``_handle_signal`` is the caller. One signal that cannot be handed over must
    not stop the feed, and what it logs is the conversion's own exception."""

    @pytest.mark.parametrize('value, error', NOT_A_NUMBER, ids=_labels(NOT_A_NUMBER))
    def test_the_log_line_carries_the_conversions_own_exception(self, value, error, caplog):
        runtime = _runtime()
        with caplog.at_level(logging.ERROR):
            runtime._handle_signal(_deployed(), 2222, _sell(quantity=value), BAR)
        assert runtime.handed == []
        record, = [record for record in caplog.records if 'auto-execute submission failed' in record.getMessage()]
        assert record.getMessage() == 'auto-execute submission failed for deployed conId 2222'
        logged = record.exc_info[1]
        assert (type(logged), str(logged)) == _failure_of(_as_a_number, value)

    def test_the_next_signal_is_handed_over(self):
        runtime, strategy = _runtime(), _deployed()
        runtime._handle_signal(strategy, 2222, _sell(probability=NoTruthValue()), BAR)
        runtime._handle_signal(strategy, 1111, _sell(), BAR + pd.Timedelta(minutes=5))
        work, = runtime.handed
        assert (work.action, work.conid) == (Action.SELL, 1111)


# ---------------------------------------------------------------------------
# The parent side of the worker pipe.
# ---------------------------------------------------------------------------

class WholeNumberWithNoFloat(int):
    """A whole number ``math.isfinite`` cannot judge, for a reason of its own."""

    def __float__(self):
        raise KeyError('no float for this whole number')


def _received(**replaced):
    payload = json.loads(json.dumps(_signal_dict(Signal(
        'orb', Action.SELL, 0.62, 0.31, conid=265598, quantity=7.0, date_time=dt.datetime(2026, 9, 8, 14, 30)))))
    payload.update(replaced)
    return payload


class TestTheParentRaisesWhatJudgingTheNumberRaises:
    """JSON cannot carry the first of these, so no worker can send it. The function
    takes whatever it is handed, and its failure is the number's own."""

    @pytest.mark.parametrize('field', ['probability', 'risk', 'quantity'])
    @pytest.mark.parametrize('value, error', [(WholeNumberWithNoFloat(3), KeyError), (10 ** 400, OverflowError)],
                             ids=['a-whole-number-with-no-float', 'a-whole-number-beyond-the-floats'])
    def test_a_whole_number_that_cannot_be_judged(self, field, value, error):
        expected = _failure_of(math.isfinite, value)
        assert expected[0] is error
        with pytest.raises(Exception) as failure:                # noqa: PT011 - the exact type is asserted below
            _signal_from_dict(_received(**{field: value}))
        assert (type(failure.value), str(failure.value)) == expected

    def test_control_an_ordinary_payload_is_a_signal(self):
        signal = _signal_from_dict(_received())
        assert (signal.action, signal.probability, signal.risk, signal.quantity) == (Action.SELL, 0.62, 0.31, 7.0)
