"""RiskGate.evaluate, characterised against a frozen copy of itself.

WHY THIS FILE EXISTS
    The decision inside ``RiskGate.evaluate`` is extracted into a pure function
    (``trader.trading.gate_decision.gate_decision``) so that it can carry a
    contract and be checked symbolically. An extraction must change nothing a
    caller can observe:

      * the verdict, the reason text and the tri-state record;
      * WHICH event-store reads happen. They are lazy today: a refusal on an
        account input never reads the store, the day's turnover is read only
        when a cap is on and the order is not forex. An eager read would turn
        "refused, daily PnL unreadable" into an exception whenever the store is
        also unavailable;
      * the window each read asks for (the last hour; since local midnight);
      * the log lines.

    ``_evaluate_at_a46ee8a`` below is ``RiskGate.evaluate`` +
    ``_check_daily_turnover`` + ``_daily_open_notional`` exactly as they stood
    at commit a46ee8a, with three globals made parameters: the event store, the
    logger and the clock. The tests run the production gate and the frozen copy
    over the same inputs and require identical observations. Before the
    extraction this compares the code with a copy of itself; after it, it is
    the evidence that the extraction preserved behaviour over every case below.

    The grids are exhaustive over a finite set of values per input chosen to
    sit on both sides of every comparison in the function (each limit and the
    value one step past it, zero, negatives, NaN, +-inf, IBKR's unset sentinel,
    Decimal), so every refusal and every approval path is produced.

    They also go where no caller goes, because "identical" has no domain: limit
    sets ``coerce_limit`` would refuse (a NaN, negative or infinite turnover
    cap, NaN in every limit), and signals that cannot say who sent the order
    (no ``source_name``; one that cannot be a dictionary key). The first review
    of the extraction found it had moved two things exactly there: a log line
    under a NaN cap, and the moment the signal is asked for its owner.

IF THE GATE IS CHANGED ON PURPOSE (a new check, a reworded reason): change
``_evaluate_at_a46ee8a`` in the same commit and say so. A difference this file
reports is otherwise an unintended change of behaviour.
"""

from __future__ import annotations

import datetime as dt
import itertools
import math
import sys
from decimal import Decimal
from types import SimpleNamespace
from typing import Dict, Optional, Tuple

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.objects import Action
from trader.trading import risk_gate as risk_gate_module
from trader.trading.order_math import order_notional
from trader.trading.risk_gate import RiskGate, RiskGateResult, RiskLimits
from trader.trading.strategy import Signal


# --------------------------------------------------------------------------
# The frozen copy. Do not "tidy" it: its value is that it is the old text.
# --------------------------------------------------------------------------

def _evaluate_at_a46ee8a(
    limits: RiskLimits,
    event_store,
    logging,
    now,
    signal: Signal,
    open_order_count: int = 0,
    daily_pnl: float = 0.0,
    portfolio_value: float = 0.0,
    position_value: float = 0.0,
    daily_pnl_evaluable: bool = True,
    portfolio_value_evaluable: bool = True,
    position_value_evaluable: bool = True,
    sec_type: str = '',
    aggregate_position_value: Optional[float] = None,
) -> RiskGateResult:
    checks: Dict[str, str] = {}

    # Max open orders check
    if open_order_count >= limits.max_open_orders:
        checks['max_open_orders'] = 'fail'
        return RiskGateResult(
            approved=False,
            reason=f'max open orders exceeded: {open_order_count} >= {limits.max_open_orders}',
            checks=checks,
        )
    checks['max_open_orders'] = 'pass'

    # Daily loss check — an unreadable daily PnL is NOT a pass.
    if not daily_pnl_evaluable or not math.isfinite(daily_pnl):
        checks['daily_loss'] = 'unevaluable:daily-pnl'
        return RiskGateResult(
            approved=False,
            reason='daily PnL could not be read — refusing to open new exposure '
                   'without the daily-loss check (fail-closed)',
            checks=checks,
        )
    if daily_pnl < -limits.max_daily_loss:
        checks['daily_loss'] = 'fail'
        return RiskGateResult(
            approved=False,
            reason=f'daily loss limit exceeded: {daily_pnl} < -{limits.max_daily_loss}',
            checks=checks,
        )
    checks['daily_loss'] = 'pass'

    if str(sec_type).upper() == 'CASH':
        checks['concentration'] = 'skipped:forex-cash'
    elif not portfolio_value_evaluable or not math.isfinite(portfolio_value):
        checks['concentration'] = 'unevaluable:portfolio-value'
        return RiskGateResult(
            approved=False,
            reason='portfolio value (NetLiquidation) could not be read — refusing to '
                   'open new exposure without the concentration check (fail-closed)',
            checks=checks,
        )
    elif not position_value_evaluable or not math.isfinite(position_value):
        checks['concentration'] = 'unevaluable:position-value'
        return RiskGateResult(
            approved=False,
            reason='no price available to value the position — refusing to open new '
                   'exposure without the concentration check (fail-closed)',
            checks=checks,
        )
    elif position_value > 0:
        if portfolio_value <= 0:
            checks['concentration'] = 'fail'
            return RiskGateResult(
                approved=False,
                reason=f'position concentration too high: position value {position_value:.2f} '
                       f'against portfolio value {portfolio_value:.2f}',
                checks=checks,
            )
        concentration_value = (position_value if aggregate_position_value is None
                               else aggregate_position_value)
        if not math.isfinite(concentration_value) or concentration_value < 0:
            checks['concentration'] = 'unevaluable:aggregate-position'
            return RiskGateResult(False, 'aggregate position could not be valued', checks)
        concentration = concentration_value / portfolio_value
        if concentration > limits.max_position_size_pct:
            checks['concentration'] = 'fail'
            return RiskGateResult(
                approved=False,
                reason=f'position concentration too high: {concentration:.2%} > {limits.max_position_size_pct:.2%}',
                checks=checks,
            )
        checks['concentration'] = 'pass'
    else:
        checks['concentration'] = 'skipped:zero-notional'

    one_hour_ago = now() - dt.timedelta(hours=1)
    recent = event_store.query_since(
        since=one_hour_ago, event_type=EventType.ORDER_SUBMITTED)
    order_count = sum(
        1 for e in recent
        if e.strategy_name == signal.source_name
        and not (e.metadata or {}).get('exit_class'))
    if order_count >= limits.max_signals_per_hour:
        checks['order_rate'] = 'fail'
        return RiskGateResult(
            approved=False,
            reason=f'order rate limit exceeded: {order_count} >= {limits.max_signals_per_hour}/hour',
            checks=checks,
        )
    checks['order_rate'] = 'pass'

    turnover_result = _check_daily_turnover_at_a46ee8a(
        limits, event_store, logging, now, signal, checks, position_value,
        position_value_evaluable, sec_type)
    if turnover_result is not None:
        return turnover_result

    logging.debug(f'risk gate approved signal from {signal.source_name}')
    return RiskGateResult(approved=True, checks=checks)


def _check_daily_turnover_at_a46ee8a(
    limits, event_store, logging, now, signal: Signal, checks: Dict[str, str],
    position_value: float, position_value_evaluable: bool, sec_type: str,
) -> Optional[RiskGateResult]:
    account_cap = float(limits.max_daily_open_notional or 0.0)
    strategy_cap = float(limits.max_daily_open_notional_per_strategy or 0.0)
    if account_cap <= 0 and strategy_cap <= 0:
        return None

    if str(sec_type).upper() == 'CASH':
        logging.debug('daily turnover cap does not apply to a CASH order')
        return None

    this_order = position_value if position_value > 0 else 0.0

    spent, spent_by_strategy, unvaluable, legacy = _daily_open_notional_at_a46ee8a(event_store, now)

    if legacy:
        logging.warning(
            "daily turnover: %d of today's opening submissions predate "
            "order-notional recording, so today's turnover (>= $%s) is a LOWER "
            "BOUND. Proceeding on it; this clears at the day boundary.",
            legacy, f'{spent:,.0f}')
    if unvaluable:
        checks['daily_turnover'] = 'unevaluable:turnover-history'
        return RiskGateResult(
            approved=False,
            reason=f'{unvaluable} of today\'s opening submissions could not be valued '
                   f'by this build, so today\'s turnover (>= ${spent:,.0f}) is only a '
                   f'lower bound — refusing to open while a turnover cap is active '
                   f'(fail-closed). This is a live valuation failure, not old history: '
                   f'check that market data is flowing for the symbols being traded.',
            checks=checks,
        )

    mine = spent_by_strategy.get(signal.source_name, 0.0)
    if strategy_cap > 0 and mine + this_order > strategy_cap:
        checks['daily_turnover'] = 'fail'
        return RiskGateResult(
            approved=False,
            reason=f'daily turnover cap for {signal.source_name}: '
                   f'${mine:,.0f} opened today + ${this_order:,.0f} this order '
                   f'> ${strategy_cap:,.0f}',
            checks=checks,
        )
    if account_cap > 0 and spent + this_order > account_cap:
        checks['daily_turnover'] = 'fail'
        return RiskGateResult(
            approved=False,
            reason=f'daily account turnover cap: ${spent:,.0f} opened today + '
                   f'${this_order:,.0f} this order > ${account_cap:,.0f}',
            checks=checks,
        )
    checks['daily_turnover'] = 'pass'
    return None


def _daily_open_notional_at_a46ee8a(event_store, now) -> Tuple[float, Dict[str, float], int, int]:
    start_of_day = dt.datetime.combine(now().date(), dt.time.min)
    events = event_store.query_since(
        since=start_of_day, event_type=EventType.ORDER_SUBMITTED)
    fill_price: Dict[int, float] = {}
    for f in event_store.query_since(
            since=start_of_day, event_type=EventType.ORDER_FILLED):
        try:
            price = float(f.price)
        except (TypeError, ValueError):
            continue
        if math.isfinite(price) and price > 0 and f.order_id:
            fill_price.setdefault(int(f.order_id), price)
    total = 0.0
    per_strategy: Dict[str, float] = {}
    unvaluable = 0
    legacy = 0
    for e in events:
        meta = e.metadata or {}
        if meta.get('exit_class'):
            continue
        notional = None
        raw = meta.get('notional')
        if meta.get('notional_evaluable') and raw is not None:
            try:
                candidate = float(raw)
            except (TypeError, ValueError):
                candidate = None
            if candidate is not None and math.isfinite(candidate) and candidate >= 0:
                notional = candidate
        if notional is None:
            value, ok = order_notional(
                (e.price, fill_price.get(int(e.order_id or 0))), e.quantity)
            notional = value if ok else None
        if notional is None:
            if 'notional_evaluable' in meta:
                unvaluable += 1
            else:
                legacy += 1
            continue
        total += notional
        per_strategy[e.strategy_name] = per_strategy.get(e.strategy_name, 0.0) + notional
    return (total, per_strategy, unvaluable, legacy)


# --------------------------------------------------------------------------
# Observation harness: the same inputs to both, everything observable recorded
# --------------------------------------------------------------------------

SENTINEL = sys.float_info.max          # ib_async's UNSET_DOUBLE
NAN = float('nan')
INF = float('inf')

# Two instants on purpose. Mid-morning, the last hour and "today" overlap
# completely; twenty minutes past midnight they do not (the last hour reaches
# into yesterday, today's window does not), so the two windows are told apart.
MID_MORNING = dt.datetime(2026, 3, 4, 10, 30, 0)
AFTER_MIDNIGHT = dt.datetime(2026, 3, 4, 0, 20, 0)


class _Clock:
    def __init__(self, instant: dt.datetime):
        self.instant = instant

    def now(self) -> dt.datetime:
        return self.instant


def _clock_namespace(clock: _Clock):
    """Stand-in for the ``dt`` name inside risk_gate: the real module's types,
    with ``datetime.now()`` and ``date.today()`` answering from ``clock``."""

    class _DateTime(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            assert tz is None, 'the gate reads a naive local clock'
            return clock.now()

    class _Date(dt.date):
        @classmethod
        def today(cls):
            return clock.now().date()

    return SimpleNamespace(datetime=_DateTime, date=_Date, time=dt.time,
                           timedelta=dt.timedelta, timezone=dt.timezone)


class _RecordingStore:
    """query_since with EventStore's semantics (>= since, one type, newest
    first), recording every read it is asked for."""

    def __init__(self, events):
        self._events = list(events)
        self.reads = []

    def query_since(self, since, event_type=None):
        self.reads.append((dt.datetime(since.year, since.month, since.day, since.hour,
                                       since.minute, since.second, since.microsecond),
                           event_type))
        rows = [e for e in self._events
                if e.timestamp >= since and (event_type is None or e.event_type == event_type)]
        return sorted(rows, key=lambda e: e.timestamp, reverse=True)


class _RecordingRealStore:
    """The real DuckDB EventStore behind the same read recorder."""

    def __init__(self, store: EventStore):
        self._store = store
        self.reads = []

    def query_since(self, since, event_type=None):
        self.reads.append((dt.datetime(since.year, since.month, since.day, since.hour,
                                       since.minute, since.second, since.microsecond),
                           event_type))
        return self._store.query_since(since=since, event_type=event_type)


class _RecordingLog:
    def __init__(self):
        self.lines = []

    def debug(self, message, *args, **kwargs):
        self.lines.append(('DEBUG', message % args if args else message))

    def warning(self, message, *args, **kwargs):
        self.lines.append(('WARNING', message % args if args else message))


def _outcome(call):
    """What a caller sees: the result, or the exception that came out."""
    try:
        result = call()
    except Exception as ex:                       # noqa: BLE001 - the exception IS the observation
        return ('raised', type(ex).__name__, str(ex))
    assert type(result) is RiskGateResult
    return ('returned', result.approved, type(result.approved).__name__, result.reason,
            tuple(result.checks.items()))


def _observe_production(monkeypatch, limits, make_store, instant, signal, kwargs):
    store = make_store()
    log = _RecordingLog()
    with monkeypatch.context() as patch:
        patch.setattr(risk_gate_module, 'dt', _clock_namespace(_Clock(instant)))
        patch.setattr(risk_gate_module.logging, 'debug', log.debug)
        patch.setattr(risk_gate_module.logging, 'warning', log.warning)
        gate = RiskGate(limits, store)
        outcome = _outcome(lambda: gate.evaluate(signal, **kwargs))
    return outcome, store.reads, log.lines


def _observe_reference(limits, make_store, instant, signal, kwargs):
    store = make_store()
    log = _RecordingLog()
    clock = _Clock(instant)
    outcome = _outcome(lambda: _evaluate_at_a46ee8a(limits, store, log, clock.now, signal, **kwargs))
    return outcome, store.reads, log.lines


def _assert_same(monkeypatch, limits, make_store, instant, signal, kwargs):
    produced = _observe_production(monkeypatch, limits, make_store, instant, signal, kwargs)
    expected = _observe_reference(limits, make_store, instant, signal, kwargs)
    assert produced == expected, (
        f'RiskGate.evaluate no longer behaves as it did at a46ee8a\n'
        f'  limits   {limits}\n  at       {instant}\n'
        f'  source   {getattr(signal, "source_name", signal)!r}\n'
        f'  inputs   {kwargs}\n  produced {produced}\n  expected {expected}')
    return produced


# --------------------------------------------------------------------------
# Inputs
# --------------------------------------------------------------------------

def _signal(source='alpha'):
    return Signal(source_name=source, action=Action.BUY, probability=1.0, risk=0.0, conid=4391)


DEFAULT = RiskLimits()
TIGHT = RiskLimits(max_position_size_pct=0.25, max_daily_loss=500.0, max_open_orders=3,
                   max_signals_per_hour=2)
ZERO = RiskLimits(max_position_size_pct=0.0, max_daily_loss=0.0, max_open_orders=0,
                  max_signals_per_hour=0)
ACCOUNT_CAP = RiskLimits(max_daily_open_notional=5_000.0)
STRATEGY_CAP = RiskLimits(max_daily_open_notional_per_strategy=1_500.0)
BOTH_CAPS = RiskLimits(max_daily_open_notional=5_000.0, max_daily_open_notional_per_strategy=1_500.0,
                       max_signals_per_hour=3)
TINY_CAP = RiskLimits(max_daily_open_notional=0.01)
# a cap below one unit is still a cap that is ON, for either of the two
TINY_STRATEGY_CAP = RiskLimits(max_daily_open_notional_per_strategy=0.5)
INT_CAP = RiskLimits(max_daily_open_notional=5_000, max_signals_per_hour=4)
# Limits ``coerce_limit`` refuses. YAML and the set_risk_limits RPC cannot
# produce them; a RiskLimits built or assigned in code can, and the gate does
# something definite with each. The turnover caps are OFF when both are <= 0.
# A NaN cap answers False to that, so it is ON: the day is read, a forex order
# is told the cap does not apply to it, and nothing ever compares greater than
# the cap. A negative cap is off; an infinite one is on and never binds.
NAN_ACCOUNT_CAP = RiskLimits(max_daily_open_notional=NAN)
NAN_STRATEGY_CAP = RiskLimits(max_daily_open_notional_per_strategy=NAN)
NAN_CAP_BESIDE_A_REAL_ONE = RiskLimits(max_daily_open_notional=NAN,
                                       max_daily_open_notional_per_strategy=1_500.0)
NAN_CAP_BESIDE_A_NEGATIVE_ONE = RiskLimits(max_daily_open_notional=-1.0,
                                           max_daily_open_notional_per_strategy=NAN)
NEGATIVE_CAPS = RiskLimits(max_daily_open_notional=-1.0, max_daily_open_notional_per_strategy=-0.5)
INFINITE_CAP = RiskLimits(max_daily_open_notional=INF)
NAN_EVERYWHERE = RiskLimits(max_position_size_pct=NAN, max_daily_loss=NAN, max_open_orders=NAN,
                            max_signals_per_hour=NAN, max_daily_open_notional=NAN,
                            max_daily_open_notional_per_strategy=NAN)
NAN_CAPS = [NAN_ACCOUNT_CAP, NAN_STRATEGY_CAP, NAN_CAP_BESIDE_A_NEGATIVE_ONE, NAN_EVERYWHERE]
ALL_LIMITS = [DEFAULT, TIGHT, ZERO, ACCOUNT_CAP, STRATEGY_CAP, BOTH_CAPS, TINY_CAP,
              TINY_STRATEGY_CAP, INT_CAP, NAN_ACCOUNT_CAP, NAN_STRATEGY_CAP,
              NAN_CAP_BESIDE_A_REAL_ONE, NAN_CAP_BESIDE_A_NEGATIVE_ONE, NEGATIVE_CAPS,
              INFINITE_CAP, NAN_EVERYWHERE]


def _event(kind, when, strategy='alpha', order_id=0, quantity=1.0, price=0.0, metadata=None):
    return TradingEvent(event_type=kind, timestamp=when, strategy_name=strategy, conid=4391,
                        symbol='AUDIT', action='BUY', quantity=quantity, price=price,
                        order_id=order_id, metadata=metadata)


def _submitted(when, strategy='alpha', **kwargs):
    return _event(EventType.ORDER_SUBMITTED, when, strategy, **kwargs)


def _valued(when, notional, strategy='alpha', order_id=0):
    return _submitted(when, strategy, order_id=order_id, price=SENTINEL,
                      metadata={'notional': notional, 'notional_evaluable': True})


def _histories(now: dt.datetime):
    """Event histories laid out around ``now`` so that every branch of the
    hour count and of the day's fold is taken by at least one of them."""
    minutes = lambda n: now - dt.timedelta(minutes=n)                 # noqa: E731
    midnight = dt.datetime.combine(now.date(), dt.time.min)
    yesterday = midnight - dt.timedelta(seconds=1)
    return {
        'empty': [],
        # the hour count: own opens, another owner's, an exit, one a minute too old, a SIGNAL
        'rate': [
            _submitted(minutes(1), metadata={}),
            _submitted(minutes(59), metadata=None),
            _submitted(minutes(2), 'beta', metadata={}),
            _submitted(minutes(3), metadata={'exit_class': True}),
            _submitted(minutes(61), metadata={}),
            _event(EventType.SIGNAL, minutes(1)),
            _event(EventType.ORDER_FILLED, minutes(1), order_id=0, price=10.0),
        ],
        'rate_at_three': [_submitted(minutes(n), metadata={}) for n in (1, 2, 3)],
        'rate_flood': [_submitted(minutes(n), metadata={}) for n in range(1, 26)],
        # the day's fold: valued rows, an exit, yesterday's row, the first instant of today
        'turnover': [
            _valued(minutes(5), 1_000.0),
            _valued(minutes(6), 2_500.0, 'beta'),
            _submitted(minutes(7), metadata={'exit_class': True, 'notional': 9_999.0,
                                             'notional_evaluable': True}),
            _valued(yesterday, 4_000.0),
            _valued(midnight, 250.0),
        ],
        'at_account_cap': [_valued(minutes(5), 3_500.0), _valued(minutes(6), 1_000.0, 'beta')],
        # this build could not value it, and it never filled
        'unvaluable': [
            _valued(minutes(5), 700.0),
            _submitted(minutes(6), order_id=41, price=SENTINEL,
                       metadata={'notional': 0.0, 'notional_evaluable': False}),
            _submitted(minutes(7), 'beta', order_id=42, price=0.0,
                       metadata={'notional': 0.0, 'notional_evaluable': False}),
        ],
        # ... and one that did fill: the fill values it
        'valued_by_fill': [
            _submitted(minutes(6), order_id=7, quantity=100.0, price=SENTINEL,
                       metadata={'notional': 0.0, 'notional_evaluable': False}),
            _event(EventType.ORDER_FILLED, minutes(5), order_id=7, quantity=100.0, price=12.5),
            _event(EventType.ORDER_FILLED, minutes(4), order_id=7, quantity=100.0, price=99.0),
            _event(EventType.ORDER_FILLED, minutes(4), order_id=8, quantity=1.0, price=NAN),
        ],
        # rows from before notionals were recorded: a usable price column, and none
        'legacy': [
            _submitted(minutes(8), quantity=10.0, price=20.0, metadata={}),
            _submitted(minutes(9), quantity=10.0, price=SENTINEL, metadata={}),
            _submitted(minutes(10), 'beta', quantity=10.0, price=0.0, metadata=None),
            _valued(minutes(11), 1_234.0),
        ],
        # a recorded notional that cannot be believed falls back to the price column
        'nonsense': [
            _submitted(minutes(5), quantity=3.0, price=50.0,
                       metadata={'notional': 'abc', 'notional_evaluable': True}),
            _submitted(minutes(6), quantity=3.0, price=SENTINEL,
                       metadata={'notional': -5.0, 'notional_evaluable': True}),
            _submitted(minutes(7), quantity=2.0, price=40.0,
                       metadata={'notional': None, 'notional_evaluable': True}),
            _submitted(minutes(8), 'beta', quantity=1.0, price=30.0,
                       metadata={'notional': [1], 'notional_evaluable': True}),
        ],
        # this build could not value it, and it is older than the hour: the
        # hour's count is empty (nobody is asked who they are), the day is not
        'unvaluable_earlier_today': [
            _submitted(minutes(120), order_id=43, price=0.0,
                       metadata={'notional': 0.0, 'notional_evaluable': False}),
        ],
        # owners that differ only by case are different owners, in the hour's
        # count and in the day's per-owner total
        'owners_by_case': [
            _valued(minutes(5), 1_000.0, 'Alpha'),
            _valued(minutes(6), 700.0, 'alpha'),
            _valued(minutes(7), 900.0, 'ALPHA'),
            _submitted(minutes(8), 'Alpha', metadata={}),
        ],
        # fills that carry no usable price are passed over, newest first, and
        # the one that does carry a price still values its submission
        'valued_by_an_older_fill': [
            _submitted(minutes(9), order_id=9, quantity=100.0, price=SENTINEL,
                       metadata={'notional': 0.0, 'notional_evaluable': False}),
            _event(EventType.ORDER_FILLED, minutes(3), order_id=9, quantity=100.0, price=NAN),
            _event(EventType.ORDER_FILLED, minutes(4), order_id=9, quantity=100.0, price=0.0),
            _event(EventType.ORDER_FILLED, minutes(5), order_id=9, quantity=100.0, price=-3.0),
            _event(EventType.ORDER_FILLED, minutes(6), order_id=9, quantity=100.0, price=INF),
            _event(EventType.ORDER_FILLED, minutes(7), order_id=9, quantity=100.0, price=12.5),
        ],
    }


HISTORY_NAMES = list(_histories(MID_MORNING))


def _memory(events):
    return lambda: _RecordingStore(events)


BENIGN = dict(open_order_count=0, daily_pnl=0.0, portfolio_value=1_000_000_000.0,
              position_value=1_000.0, daily_pnl_evaluable=True,
              portfolio_value_evaluable=True, position_value_evaluable=True,
              sec_type='STK', aggregate_position_value=None)


# --------------------------------------------------------------------------
# The grids
# --------------------------------------------------------------------------

def test_open_order_cap_and_daily_loss_are_unchanged(monkeypatch):
    """Every combination around the open-order cap and the daily-loss limit."""
    counts = [0, 2, 3, 4, 14, 15, 16]
    pnls = [0.0, 12.5, -0.0, -499.99, -500.0, -500.01, -1000.0, -1000.01, NAN, INF, -INF,
            SENTINEL, -SENTINEL, Decimal('-3'), Decimal('-2000'), Decimal('NaN')]
    seen = set()
    for limits, count, pnl, readable in itertools.product(
            [DEFAULT, TIGHT, ZERO], counts, pnls, [True, False]):
        kwargs = {**BENIGN, 'open_order_count': count, 'daily_pnl': pnl,
                  'daily_pnl_evaluable': readable}
        outcome, _, _ = _assert_same(monkeypatch, limits, _memory([]), MID_MORNING, _signal(), kwargs)
        seen.add(outcome[0:2] if outcome[0] == 'raised' else (outcome[0], outcome[4][-1]))
    # The grid is only evidence if it reached the branches it is about.
    assert ('returned', ('max_open_orders', 'fail')) in seen
    assert ('returned', ('daily_loss', 'unevaluable:daily-pnl')) in seen
    assert ('returned', ('daily_loss', 'fail')) in seen
    assert ('returned', ('order_rate', 'pass')) in seen


def test_concentration_is_unchanged(monkeypatch):
    """Every combination of security type, NetLiquidation, order value, their
    readable flags and the aggregate exposure."""
    sec_types = ['STK', 'CASH', 'cash', '']
    portfolio_values = [100_000.0, 0.0, -5.0, 0.5, NAN, INF, -INF, SENTINEL, Decimal('100000')]
    position_values = [0.0, -50.0, 0.05, 10_000.0, 10_000.01, 25_000.0, 25_000.01, NAN, INF,
                       SENTINEL, Decimal('100')]
    aggregates = [None, NAN, -1.0, INF, 0.0, 10_000.0, 10_000.01, Decimal('5')]
    seen = set()
    for limits, sec_type, portfolio, portfolio_ok, position, position_ok, aggregate in itertools.product(
            [DEFAULT, TIGHT], sec_types, portfolio_values, [True, False],
            position_values, [True, False], aggregates):
        kwargs = {**BENIGN, 'sec_type': sec_type, 'portfolio_value': portfolio,
                  'portfolio_value_evaluable': portfolio_ok, 'position_value': position,
                  'position_value_evaluable': position_ok, 'aggregate_position_value': aggregate}
        outcome, _, _ = _assert_same(monkeypatch, limits, _memory([]), MID_MORNING, _signal(), kwargs)
        if outcome[0] == 'raised':
            seen.add(('raised', outcome[1]))
        else:
            seen.add(dict(outcome[4]).get('concentration'))
    assert {'pass', 'fail', 'skipped:forex-cash', 'skipped:zero-notional',
            'unevaluable:portfolio-value', 'unevaluable:position-value',
            'unevaluable:aggregate-position'} <= seen
    # Decimal and float do not mix: today that surfaces as a TypeError, never an approval.
    assert ('raised', 'TypeError') in seen


@pytest.mark.parametrize('instant', [MID_MORNING, AFTER_MIDNIGHT], ids=['mid-morning', 'after-midnight'])
def test_order_rate_and_daily_turnover_are_unchanged(monkeypatch, instant):
    """Every history against every limit set, for two owners, stock and forex,
    and order values on both sides of each cap."""
    histories = _histories(instant)
    position_values = [0.0, -50.0, 0.5, 500.0, 1_500.0, 1_500.01, 4_000.0, 5_000.0, 5_000.01, NAN]
    seen = set()
    for limits, name, source, sec_type, position, position_ok in itertools.product(
            ALL_LIMITS, HISTORY_NAMES, ['alpha', 'gamma', 'Alpha'], ['STK', 'CASH'],
            position_values, [True, False]):
        kwargs = {**BENIGN, 'sec_type': sec_type, 'position_value': position,
                  'position_value_evaluable': position_ok}
        outcome, reads, lines = _assert_same(
            monkeypatch, limits, _memory(histories[name]), instant, _signal(source), kwargs)
        record = dict(outcome[4])
        seen.add(('order_rate', record.get('order_rate')))
        seen.add(('daily_turnover', record.get('daily_turnover')))
        seen.add(('reads', len(reads)))
        seen.update(('log', level, text.split(':')[0][:28]) for level, text in lines)
    assert {('order_rate', 'pass'), ('order_rate', 'fail'), ('order_rate', None),
            ('daily_turnover', 'pass'), ('daily_turnover', 'fail'), ('daily_turnover', None),
            ('daily_turnover', 'unevaluable:turnover-history'),
            ('reads', 0), ('reads', 1), ('reads', 3)} <= seen
    assert ('log', 'WARNING', 'daily turnover') in seen
    assert ('log', 'DEBUG', 'daily turnover cap does not ') in seen
    assert ('log', 'DEBUG', 'risk gate approved signal fr') in seen


def test_the_event_store_is_read_only_when_a_check_needs_it(monkeypatch):
    """The laziness, stated outright (the grids above compare it case by case).

    A store that cannot be read turns a refusal into an exception the moment a
    read is attempted, so WHEN the gate reads is part of what a caller sees."""
    history = _histories(MID_MORNING)['turnover']
    hour_ago = MID_MORNING - dt.timedelta(hours=1)
    midnight = dt.datetime(2026, 3, 4)

    def reads(limits, **overrides):
        _, seen, _ = _assert_same(monkeypatch, limits, _memory(history), MID_MORNING, _signal(),
                                  {**BENIGN, **overrides})
        return seen

    # refused on an account input: the store is never touched
    assert reads(ACCOUNT_CAP, open_order_count=99) == []
    assert reads(ACCOUNT_CAP, daily_pnl_evaluable=False) == []
    assert reads(ACCOUNT_CAP, daily_pnl=-5_000.0) == []
    assert reads(ACCOUNT_CAP, portfolio_value_evaluable=False) == []
    assert reads(ACCOUNT_CAP, position_value=NAN) == []
    assert reads(ACCOUNT_CAP, portfolio_value=1_000.0, position_value=900.0) == []
    # the account checks pass: exactly the last hour's submissions are read
    assert reads(DEFAULT) == [(hour_ago, EventType.ORDER_SUBMITTED)]
    # refused on the order rate: the day is never read
    assert reads(RiskLimits(max_signals_per_hour=1, max_daily_open_notional=5_000.0)) == [
        (hour_ago, EventType.ORDER_SUBMITTED)]
    # forex under an active cap: the day is never read
    assert reads(ACCOUNT_CAP, sec_type='CASH') == [(hour_ago, EventType.ORDER_SUBMITTED)]
    # a cap is on and it applies: the hour, then today's submissions, then today's fills
    assert reads(ACCOUNT_CAP) == [
        (hour_ago, EventType.ORDER_SUBMITTED),
        (midnight, EventType.ORDER_SUBMITTED),
        (midnight, EventType.ORDER_FILLED),
    ]


def test_an_unreadable_event_store_surfaces_exactly_as_before(monkeypatch):
    """A store that raises: the same exception when a read is needed, the same
    clean refusal when it is not."""
    class _Broken:
        reads = []

        def query_since(self, since, event_type=None):
            raise ConnectionError('event store unavailable')

    for overrides in ({}, {'open_order_count': 99}, {'daily_pnl_evaluable': False},
                      {'sec_type': 'CASH'}, {'position_value': 0.0}):
        outcome, _, _ = _assert_same(monkeypatch, ACCOUNT_CAP, _Broken, MID_MORNING, _signal(),
                                     {**BENIGN, **overrides})
        refused_before_the_store = 'open_order_count' in overrides or 'daily_pnl_evaluable' in overrides
        assert (outcome[0] == 'returned') is refused_before_the_store


def test_the_defaults_of_evaluate_are_unchanged(monkeypatch):
    """evaluate(signal) with nothing else, and each argument left out in turn."""
    _assert_same(monkeypatch, DEFAULT, _memory([]), MID_MORNING, _signal(), {})
    # A loss limit below zero is not a limit coerce_limit lets through. It is
    # used here because it is the only way to SEE that an omitted daily PnL is
    # 0.0: against it, zero is a breach and any positive default is not.
    below_zero = RiskLimits(max_daily_loss=-0.5)
    outcome, _, _ = _assert_same(monkeypatch, below_zero, _memory([]), MID_MORNING, _signal(), {})
    assert outcome[3] == 'daily loss limit exceeded: 0.0 < --0.5'
    for missing in BENIGN:
        kwargs = {key: value for key, value in BENIGN.items() if key != missing}
        for limits in (DEFAULT, BOTH_CAPS, below_zero):
            _assert_same(monkeypatch, limits, _memory(_histories(MID_MORNING)['turnover']),
                         MID_MORNING, _signal(), kwargs)


def test_the_signal_is_first_touched_at_the_order_rate_check(monkeypatch):
    """An order an account input refuses never needed to say who sent it: the
    signal is read for the first time when the hour's count is."""
    not_a_signal = object()
    refused, _, _ = _assert_same(monkeypatch, DEFAULT, _memory([]), MID_MORNING, not_a_signal,
                                 {**BENIGN, 'open_order_count': 99})
    assert refused[0] == 'returned' and refused[1] is False
    raised, _, _ = _assert_same(monkeypatch, DEFAULT, _memory([]), MID_MORNING, not_a_signal, BENIGN)
    assert raised[:2] == ('raised', 'AttributeError')


# --------------------------------------------------------------------------
# Who sent the order: asked exactly where it was asked before
# --------------------------------------------------------------------------
#
# The signal's source_name is read in three places and nowhere else: the hour's
# count (only when the hour holds a submission to compare it with), the owner's
# share of the day (only when a cap is on, the order is not forex and nothing
# in the day is unvalued), and the approval's log line. An order refused before
# one of them was never asked — so a "signal" that cannot answer still got that
# refusal, and one whose answer cannot be a dictionary key failed only at the
# lookup. Neither order path builds such a signal; the extraction must not move
# the question all the same.

class _Nameless:
    """Stands where a Signal should and has no source_name at all."""


def _owned_by(source_name):
    return lambda: Signal(source_name=source_name, action=Action.BUY, probability=1.0, risk=0.0)


_ODD_SIGNALS = {
    'no-source-name': _Nameless,
    'unhashable-source-name': _owned_by(['alpha']),
    'source-name-none': _owned_by(None),
    'source-name-a-number': _owned_by(7),
    'source-name-a-dict': lambda: SimpleNamespace(source_name={'alpha': 1}),
    'not-an-object': lambda: None,
}


def test_who_sent_the_order_is_asked_exactly_where_it_was(monkeypatch):
    """Every odd signal against every limit set and every history, stock and
    forex, an order worth something, nothing, and more than any cap."""
    seen = set()
    for (name, make), limits, history, instant, sec_type, position in itertools.product(
            _ODD_SIGNALS.items(), ALL_LIMITS, HISTORY_NAMES, [MID_MORNING, AFTER_MIDNIGHT],
            ['STK', 'CASH'], [1_000.0, 0.0, 5_000.01]):
        outcome, _, _ = _assert_same(
            monkeypatch, limits, _memory(_histories(instant)[history]), instant, make(),
            {**BENIGN, 'sec_type': sec_type, 'position_value': position})
        seen.add((name, outcome[0], outcome[1] if outcome[0] == 'raised' else outcome[4][-1]))
    # The grid is evidence only if it reached each way the question can end.
    assert ('no-source-name', 'raised', 'AttributeError') in seen
    assert ('no-source-name', 'returned', ('daily_turnover', 'unevaluable:turnover-history')) in seen
    assert ('unhashable-source-name', 'raised', 'TypeError') in seen
    assert ('unhashable-source-name', 'returned', ('daily_turnover', 'unevaluable:turnover-history')) in seen
    assert ('unhashable-source-name', 'returned', ('order_rate', 'pass')) in seen
    assert ('source-name-none', 'returned', ('daily_turnover', 'pass')) in seen
    assert ('not-an-object', 'returned', ('daily_turnover', 'unevaluable:turnover-history')) in seen


@pytest.mark.parametrize('limits', [ACCOUNT_CAP, STRATEGY_CAP, BOTH_CAPS, NAN_ACCOUNT_CAP],
                         ids=['account-cap', 'per-strategy-cap', 'both-caps', 'nan-cap'])
@pytest.mark.parametrize('signal', sorted(_ODD_SIGNALS))
def test_a_day_that_cannot_be_valued_refuses_before_anyone_is_asked_who_they_are(
        monkeypatch, limits, signal):
    """One submission this build could not value, two hours old: outside the
    hour (nothing to compare an owner with), inside the day. With a cap on, the
    order is refused for the day's total — by name, for every signal, including
    the ones that could not have said whose share to look up."""
    history = _histories(MID_MORNING)['unvaluable_earlier_today']
    outcome, reads, _ = _assert_same(monkeypatch, limits, _memory(history), MID_MORNING,
                                     _ODD_SIGNALS[signal](), BENIGN)
    assert outcome[:2] == ('returned', False)
    assert outcome[4][-1] == ('daily_turnover', 'unevaluable:turnover-history')
    assert outcome[3].startswith("1 of today's opening submissions could not be valued by this build")
    assert len(reads) == 3


def test_an_owner_that_cannot_be_looked_up_fails_at_the_lookup_and_not_before(monkeypatch):
    """Pinned, the three ways it can go for a cap that is on."""
    histories = _histories(MID_MORNING)
    unhashable = _ODD_SIGNALS['unhashable-source-name']
    # compared with the hour's submissions (a list equals no owner), never looked up:
    # the day holds an unvalued submission and that is the refusal
    refused, _, _ = _assert_same(monkeypatch, ACCOUNT_CAP, _memory(histories['unvaluable']),
                                 MID_MORNING, unhashable(), BENIGN)
    assert refused[0] == 'returned'
    assert refused[4][-1] == ('daily_turnover', 'unevaluable:turnover-history')
    # a day that can be valued: the owner's share is looked up, and that is where it fails
    raised, reads, _ = _assert_same(monkeypatch, ACCOUNT_CAP, _memory(histories['turnover']),
                                    MID_MORNING, unhashable(), BENIGN)
    assert raised == ('raised', 'TypeError', "unhashable type: 'list'")
    assert len(reads) == 3
    # no source_name at all, and a submission inside the hour: the hour's count asks first
    asked, reads, _ = _assert_same(monkeypatch, ACCOUNT_CAP, _memory(histories['unvaluable']),
                                   MID_MORNING, _Nameless(), BENIGN)
    assert asked[:2] == ('raised', 'AttributeError')
    assert len(reads) == 1


# --------------------------------------------------------------------------
# Caps that are not numbers, not positive, or not finite
# --------------------------------------------------------------------------

@pytest.mark.parametrize('limits', NAN_CAPS,
                         ids=['account', 'per-strategy', 'beside-a-negative-cap', 'every-limit'])
def test_a_turnover_cap_that_is_not_a_number_is_on_and_binds_nothing(monkeypatch, limits):
    """"Off" is ``account <= 0 and strategy <= 0``, and NaN answers False to
    every comparison: a NaN cap is a cap that is ON. So a forex order is told
    the cap does not apply to it (the line is only logged under a cap that is
    on), a stock order has the day read for it, and whatever the day holds is
    within a cap nothing compares greater than — unless the day cannot be
    valued, which refuses under any cap that is on."""
    histories = _histories(MID_MORNING)
    hour_ago = MID_MORNING - dt.timedelta(hours=1)
    midnight = dt.datetime(2026, 3, 4)

    forex, reads, lines = _assert_same(monkeypatch, limits, _memory(histories['turnover']),
                                       MID_MORNING, _signal(), {**BENIGN, 'sec_type': 'CASH'})
    assert forex[:2] == ('returned', True)
    assert lines == [('DEBUG', 'daily turnover cap does not apply to a CASH order'),
                     ('DEBUG', 'risk gate approved signal from alpha')]
    assert reads == [(hour_ago, EventType.ORDER_SUBMITTED)]

    stock, reads, lines = _assert_same(monkeypatch, limits, _memory(histories['at_account_cap']),
                                       MID_MORNING, _signal(), {**BENIGN, 'position_value': 4_000.0})
    assert stock[:2] == ('returned', True)
    assert stock[4][-1] == ('daily_turnover', 'pass')
    assert lines == [('DEBUG', 'risk gate approved signal from alpha')]
    assert reads == [(hour_ago, EventType.ORDER_SUBMITTED), (midnight, EventType.ORDER_SUBMITTED),
                     (midnight, EventType.ORDER_FILLED)]

    blind, _, _ = _assert_same(monkeypatch, limits, _memory(histories['unvaluable']),
                               MID_MORNING, _signal(), BENIGN)
    assert blind[:2] == ('returned', False)
    assert blind[4][-1] == ('daily_turnover', 'unevaluable:turnover-history')


@pytest.mark.parametrize('limits', [DEFAULT, NEGATIVE_CAPS, RiskLimits(max_daily_open_notional=-0.0),
                                    RiskLimits(max_daily_open_notional=None,
                                               max_daily_open_notional_per_strategy=None)],
                         ids=['zero', 'negative', 'minus-zero', 'none'])
def test_turnover_caps_that_are_not_positive_are_off(monkeypatch, limits):
    """The other side of the same condition: nothing is said to a forex order
    about a cap, the day is never read, and a stock's record has no turnover
    entry at all — even on a day that could not be valued."""
    history = _histories(MID_MORNING)['unvaluable']
    hour_ago = MID_MORNING - dt.timedelta(hours=1)
    for sec_type in ('CASH', 'STK'):
        outcome, reads, lines = _assert_same(monkeypatch, limits, _memory(history), MID_MORNING,
                                             _signal(), {**BENIGN, 'sec_type': sec_type})
        assert outcome[:2] == ('returned', True)
        assert 'daily_turnover' not in dict(outcome[4])
        assert lines == [('DEBUG', 'risk gate approved signal from alpha')]
        assert reads == [(hour_ago, EventType.ORDER_SUBMITTED)]


def test_an_infinite_cap_is_on_and_never_binds(monkeypatch):
    outcome, reads, _ = _assert_same(monkeypatch, INFINITE_CAP, _memory(_histories(MID_MORNING)['turnover']),
                                     MID_MORNING, _signal(), {**BENIGN, 'position_value': 5_000.01})
    assert outcome[:2] == ('returned', True)
    assert outcome[4][-1] == ('daily_turnover', 'pass')
    assert len(reads) == 3


# --------------------------------------------------------------------------
# The day's fold, where the grids compare it but do not say what it is
# --------------------------------------------------------------------------

def test_owners_that_differ_only_by_case_are_different_owners(monkeypatch):
    """Alpha has opened 1,000 today, alpha 700, ALPHA 900. Under a 1,500 cap
    per owner, a 600 order fits alpha and does not fit Alpha; the hour holds
    two submissions by Alpha, one by alpha."""
    history = _histories(MID_MORNING)['owners_by_case']
    order = {**BENIGN, 'position_value': 600.0}
    lower, _, _ = _assert_same(monkeypatch, STRATEGY_CAP, _memory(history), MID_MORNING,
                               _signal('alpha'), order)
    assert lower[:2] == ('returned', True)
    title, _, _ = _assert_same(monkeypatch, STRATEGY_CAP, _memory(history), MID_MORNING,
                               _signal('Alpha'), order)
    assert title[:2] == ('returned', False)
    assert title[3] == 'daily turnover cap for Alpha: $1,000 opened today + $600 this order > $1,500'
    rate = RiskLimits(max_signals_per_hour=2)
    assert _assert_same(monkeypatch, rate, _memory(history), MID_MORNING, _signal('alpha'), order)[0][1] is True
    assert _assert_same(monkeypatch, rate, _memory(history), MID_MORNING, _signal('Alpha'), order)[0][3] == (
        'order rate limit exceeded: 2 >= 2/hour')


def test_a_fill_without_a_usable_price_is_passed_over_and_an_older_one_still_values_its_order(monkeypatch):
    """Order 9 could not be valued when it was sent. Its four newest fill rows
    carry NaN, zero, a negative price and infinity; the oldest carries 12.50.
    The day is charged 100 x 12.50 for it — it is neither left unvalued (which
    would refuse every open for the rest of the day) nor valued at nonsense."""
    history = _histories(MID_MORNING)['valued_by_an_older_fill']
    within, _, _ = _assert_same(monkeypatch, ACCOUNT_CAP, _memory(history), MID_MORNING, _signal(),
                                {**BENIGN, 'position_value': 3_750.0})
    assert within[:2] == ('returned', True)
    beyond, _, _ = _assert_same(monkeypatch, ACCOUNT_CAP, _memory(history), MID_MORNING, _signal(),
                                {**BENIGN, 'position_value': 3_750.01})
    assert beyond[3] == 'daily account turnover cap: $1,250 opened today + $3,750 this order > $5,000'


def test_unchanged_against_the_real_event_store(monkeypatch, tmp_path):
    """The same comparison with DuckDB underneath: metadata goes to JSON and
    back, the ordering is the database's, timestamps are compared by SQL."""
    instant = MID_MORNING
    for index, (name, events) in enumerate(_histories(instant).items()):
        store = EventStore(str(tmp_path / f'history_{index}.duckdb'))
        for event in events:
            store.append(event)
        sources = ['alpha', 'Alpha'] if name == 'owners_by_case' else ['alpha', 'gamma']
        for limits, source, position in itertools.product(
                [TIGHT, BOTH_CAPS, TINY_CAP], sources, [500.0, 5_000.01]):
            _assert_same(monkeypatch, limits, lambda: _RecordingRealStore(store), instant,
                         _signal(source), {**BENIGN, 'position_value': position})


_money = st.sampled_from([0.0, -0.0, 0.05, 1.0, 499.99, 500.0, 1_000.0, 1_500.0, 1_500.01, 4_000.0,
                          5_000.0, 5_000.01, 10_000.0, 10_000.01, 100_000.0, 1e9, -50.0, -1_000.01,
                          NAN, INF, -INF, SENTINEL, -SENTINEL, Decimal('100'), Decimal('NaN')])


@settings(max_examples=400, deadline=None,
          suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    limits=st.sampled_from(ALL_LIMITS),
    history=st.sampled_from(HISTORY_NAMES),
    instant=st.sampled_from([MID_MORNING, AFTER_MIDNIGHT]),
    source=st.sampled_from(['alpha', 'beta', 'gamma', '', 'Alpha']),
    count=st.sampled_from([0, 2, 3, 14, 15, 16]),
    pnl=_money, portfolio=_money, position=_money,
    aggregate=st.one_of(st.none(), _money),
    flags=st.tuples(st.booleans(), st.booleans(), st.booleans()),
    sec_type=st.sampled_from(['STK', 'CASH', 'cash', '', 'OPT', 'FUT']),
)
def test_unchanged_across_the_whole_product(monkeypatch, limits, history, instant, source, count,
                                            pnl, portfolio, position, aggregate, flags, sec_type):
    """The grids above each hold the other stages benign; this samples the
    product of every value pool at once, for interactions between stages."""
    kwargs = dict(open_order_count=count, daily_pnl=pnl, portfolio_value=portfolio,
                  position_value=position, daily_pnl_evaluable=flags[0],
                  portfolio_value_evaluable=flags[1], position_value_evaluable=flags[2],
                  sec_type=sec_type, aggregate_position_value=aggregate)
    _assert_same(monkeypatch, limits, _memory(_histories(instant)[history]), instant,
                 _signal(source), kwargs)
