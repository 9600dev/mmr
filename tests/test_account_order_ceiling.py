"""An account-wide ceiling on opening orders per hour, off by default
(owner decision 27 (4); BUG-26, the part the one owner name did not close).

``max_signals_per_hour`` counts the last hour's opening submissions PER OWNER
LABEL. One owner name for the stamp and the count (tests/test_order_owner_bucket.py)
made a label count as itself; it did nothing about a caller that gives each
order a label of its own - one bucket per label, none of them ever full.
Measured before this limit existed: ``max_signals_per_hour = 2`` and four
opens under four labels, on either order path: all four placed.

The owner's answer: "Add an account-wide ceiling on opening orders per hour,
default off (recommended); per-label counting stays".

What is stated here, rule by rule of the unit's brief:

  1. ``max_opening_orders_per_hour`` (int, 0 = off). On: an opening is refused
     once the opening submissions of the last hour, by ANY owner, have reached
     it - "account order rate limit exceeded: <n> >= <limit>/hour". The count
     is the per-owner check's (ORDER_SUBMITTED rows of the last hour without
     the ``exit_class`` stamp) without the owner filter, from the SAME read.
  2. Off: the check records nothing - the decision's record has the entries
     it had, in the order it had them.
  3. On and the history not read: ``unevaluable:order-history-not-read``,
     refused. (Asked for and unreadable: ``unevaluable:order-history``, as
     for every history since decision 16a.)
  4. The per-owner limit and the per-strategy turnover cap are unchanged.
  5. Set under ``risk_limits:`` in trader.yaml or through ``set_risk_limits``;
     validated by ``coerce_limit``: a whole number >= 0.

Through the pure decision, through the real ``RiskGate`` over the real
``EventStore`` (also across a restart of the gate), and through both order
paths at the RPC handler. What an EXIT meets in the state this newly refuses
opens in is tests/test_exits_at_the_account_order_ceiling.py.
"""

from __future__ import annotations

import asyncio
import dataclasses
import datetime as dt

import pytest
import yaml

from gate_harness import (PATHS, GateClock, audit, gate_trader, opening_submissions, place, placed,
                          shut_down)
from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import Action
from trader.trading import gate_decision as gate_decision_module
from trader.trading.gate_decision import (HISTORY_UNREADABLE, GateInputs, GateLimits, TurnoverHistory,
                                          account_order_rate_check, account_order_rate_holds,
                                          approval_is_justified, coerce_limit, gate_decision,
                                          history_was_read)
from trader.trading.risk_gate import OrderHistory, RiskGate, RiskLimits
from trader.trading.strategy import Signal

KEY = 'max_opening_orders_per_hour'
NOON = dt.datetime(2026, 3, 4, 12, 0, 0)

CLEAN = dict(open_order_count=0, daily_pnl=0.0, daily_pnl_evaluable=True,
             portfolio_value=1_000_000.0, portfolio_value_evaluable=True,
             position_value=1_000.0, position_value_evaluable=True, sec_type='STK',
             aggregate_position_value=None, recent_order_count=0,
             turnover=TurnoverHistory('orb_googl', 0.0, 0.0, 0))

# The record an approved stock order has always carried (no turnover cap on).
TODAYS_RECORD = [('max_open_orders', 'pass'), ('daily_loss', 'pass'), ('concentration', 'pass'),
                 ('order_rate', 'pass')]


def _inputs(**changes):
    return GateInputs(**{**CLEAN, **changes})


def _record(result):
    return list(result.checks.items())


# --------------------------------------------------------------------------
# Rule 1: on, the account's count at the ceiling refuses - whatever the owner's is
# --------------------------------------------------------------------------

@pytest.mark.parametrize('ceiling, count, approved', [
    (1, 0, True), (1, 1, False), (1, 2, False),
    (3, 2, True), (3, 3, False), (3, 400, False),
    (30, 29, True), (30, 30, False),
])
def test_an_opening_is_refused_once_the_accounts_count_has_reached_the_ceiling(ceiling, count, approved):
    """The owner of THIS order has submitted nothing (its own count is 0, far
    below its limit of 20): the ceiling is about the account."""
    limits = RiskLimits(max_opening_orders_per_hour=ceiling)
    result = gate_decision(limits, _inputs(recent_order_count=0, recent_account_order_count=count))
    assert result.approved is approved
    if approved:
        assert result.reason == ''
        assert _record(result) == TODAYS_RECORD + [('account_order_rate', 'pass')]
    else:
        assert result.reason == f'account order rate limit exceeded: {count} >= {ceiling}/hour'
        assert _record(result) == TODAYS_RECORD + [('account_order_rate', 'fail')]
    assert account_order_rate_holds(limits, _inputs(recent_account_order_count=count)) is approved
    assert approval_is_justified(limits, _inputs(recent_account_order_count=count)) is approved


def test_the_ceiling_is_asked_after_the_owners_rate_and_before_the_days_turnover():
    names = [name for name, _ in gate_decision_module._CHECKS]
    assert names.index('account_order_rate') == names.index('order_rate') + 1
    assert names.index('account_order_rate') == names.index('daily_turnover') - 1
    assert dict(gate_decision_module._CHECKS)['account_order_rate'] is account_order_rate_check
    # with a turnover cap on as well, the approved record is today's six entries around the new one
    both = RiskLimits(max_opening_orders_per_hour=5, max_daily_open_notional=5_000.0)
    assert _record(gate_decision(both, _inputs(recent_account_order_count=4))) == TODAYS_RECORD + [
        ('account_order_rate', 'pass'), ('daily_turnover', 'pass')]


def test_the_check_alone_says_what_it_found():
    on = RiskLimits(max_opening_orders_per_hour=3)
    assert account_order_rate_check(on, _inputs(recent_account_order_count=2)) == ('pass', '')
    assert account_order_rate_check(on, _inputs(recent_account_order_count=3)) == (
        'fail', 'account order rate limit exceeded: 3 >= 3/hour')
    record, reason = account_order_rate_check(on, _inputs())
    assert record == 'unevaluable:order-history-not-read' and 'fail-closed' in reason
    record, reason = account_order_rate_check(on, _inputs(recent_account_order_count=HISTORY_UNREADABLE))
    assert record == 'unevaluable:order-history' and 'could not be read' in reason


# --------------------------------------------------------------------------
# Rule 2: off, nothing is recorded and nothing is refused
# --------------------------------------------------------------------------

@pytest.mark.parametrize('count', [None, 0, 1, 10 ** 6, HISTORY_UNREADABLE], ids=repr)
@pytest.mark.parametrize('limits', [RiskLimits(), RiskLimits(max_opening_orders_per_hour=0),
                                    RiskLimits(max_daily_open_notional=5_000.0)], ids=['default', 'zero', 'capped'])
def test_off_the_decision_is_the_decision_without_the_field(limits, count):
    """Default 0 = off: the record has the entries it had, in their order,
    whatever the account's count is - read, not read, unreadable, a million."""
    without = gate_decision(limits, _inputs())
    result = gate_decision(limits, _inputs(recent_account_order_count=count))
    assert (result.approved, result.reason, _record(result)) == (without.approved, without.reason, _record(without))
    assert result.approved is True and 'account_order_rate' not in result.checks
    assert account_order_rate_check(limits, _inputs(recent_account_order_count=count)) == ('', '')
    assert account_order_rate_holds(limits, _inputs(recent_account_order_count=count)) is True
    assert history_was_read(limits, _inputs(recent_account_order_count=count)) is True


def test_the_limit_is_off_unless_it_is_set():
    assert RiskLimits().max_opening_orders_per_hour == 0
    assert GateLimits().max_opening_orders_per_hour == 0
    assert type(RiskLimits().max_opening_orders_per_hour) is int
    # ... and the count is not read unless a caller supplies it
    assert _inputs().recent_account_order_count is None


# --------------------------------------------------------------------------
# Rule 3: on, a count that was not read is not zero
# --------------------------------------------------------------------------

def test_on_a_count_that_was_not_read_refuses_and_says_so():
    limits = RiskLimits(max_opening_orders_per_hour=1_000)
    result = gate_decision(limits, _inputs())                      # the field left at its default
    assert result.approved is False
    assert _record(result) == TODAYS_RECORD + [('account_order_rate', 'unevaluable:order-history-not-read')]
    assert 'were not read' in result.reason and 'fail-closed' in result.reason
    assert history_was_read(limits, _inputs()) is False
    assert approval_is_justified(limits, _inputs()) is False


def test_on_a_count_that_could_not_be_read_refuses_as_every_unreadable_history_does():
    limits = RiskLimits(max_opening_orders_per_hour=1_000)
    result = gate_decision(limits, _inputs(recent_account_order_count=HISTORY_UNREADABLE))
    assert result.approved is False
    assert _record(result) == TODAYS_RECORD + [('account_order_rate', 'unevaluable:order-history')]
    assert history_was_read(limits, _inputs(recent_account_order_count=HISTORY_UNREADABLE)) is False


# --------------------------------------------------------------------------
# Rule 4: the per-owner limit and the per-strategy turnover cap are unchanged
# --------------------------------------------------------------------------

def test_the_owners_own_limit_still_refuses_first_and_in_its_own_words():
    limits = RiskLimits(max_signals_per_hour=2, max_opening_orders_per_hour=50)
    result = gate_decision(limits, _inputs(recent_order_count=2, recent_account_order_count=2))
    assert result.reason == 'order rate limit exceeded: 2 >= 2/hour'
    assert _record(result) == TODAYS_RECORD[:3] + [('order_rate', 'fail')]
    # ... and at both limits at once it is still the owner's that answers
    both = gate_decision(RiskLimits(max_signals_per_hour=2, max_opening_orders_per_hour=2),
                         _inputs(recent_order_count=2, recent_account_order_count=2))
    assert both.reason == 'order rate limit exceeded: 2 >= 2/hour'


def test_the_per_strategy_turnover_cap_still_refuses_below_the_ceiling():
    limits = RiskLimits(max_opening_orders_per_hour=50, max_daily_open_notional_per_strategy=1_500.0)
    day = TurnoverHistory('orb_googl', spent=1_000.0, spent_by_source=1_000.0, unvaluable=0)
    result = gate_decision(limits, _inputs(recent_account_order_count=1, turnover=day))
    assert result.approved is False
    assert result.reason == 'daily turnover cap for orb_googl: $1,000 opened today + $1,000 this order > $1,500'
    assert _record(result) == TODAYS_RECORD + [('account_order_rate', 'pass'), ('daily_turnover', 'fail')]


# --------------------------------------------------------------------------
# Rule 5: where it is set, and what is accepted
# --------------------------------------------------------------------------

@pytest.mark.parametrize('written, stored', [(0, 0), (1, 1), (40, 40), (40.0, 40), ('25', 25), (1e3, 1000)])
def test_a_whole_number_that_is_not_negative_is_accepted_as_an_int(written, stored):
    result = coerce_limit(KEY, written)
    assert (result, type(result)) == (stored, int)


@pytest.mark.parametrize('written', [float('nan'), float('inf'), -1, -0.5, 2.5, 0.5, True, False, None, 'lots', 'nan'],
                         ids=repr)
def test_nonsense_is_refused(written):
    with pytest.raises((ValueError, TypeError)):
        coerce_limit(KEY, written)


def test_the_key_is_read_from_the_risk_limits_section_of_trader_yaml(tmp_path):
    path = tmp_path / 'trader.yaml'
    path.write_text(yaml.safe_dump({'risk_limits': {KEY: 12, 'max_signals_per_hour': 4}}))
    limits = RiskLimits.load(str(path))
    assert (limits.max_opening_orders_per_hour, limits.max_signals_per_hour) == (12, 4)
    # a fraction is an operator error: logged, and the default (off) stands for that key
    path.write_text(yaml.safe_dump({'risk_limits': {KEY: 2.5, 'max_signals_per_hour': 4}}))
    limits = RiskLimits.load(str(path))
    assert (limits.max_opening_orders_per_hour, limits.max_signals_per_hour) == (0, 4)
    # a file that does not name it leaves it off
    path.write_text(yaml.safe_dump({'risk_limits': {'max_signals_per_hour': 4}}))
    assert RiskLimits.load(str(path)).max_opening_orders_per_hour == 0


@pytest.mark.asyncio
async def test_a_ceiling_set_through_the_rpc_is_the_ceiling_the_next_order_meets(monkeypatch):
    """One open is placed with the ceiling off. Set to 1 through
    ``set_risk_limits`` the next open is refused for the ceiling; set to 2 it
    is placed; a fraction is refused whole and the ceiling stays where it was."""
    GateClock(NOON).install(monkeypatch)
    trader, _ = gate_trader()
    api = TraderServiceApi(trader)
    try:
        first = await place(trader, 'direct', audit(), 'BUY', 1, limit=10.0, algo_name='one')
        assert first.is_success(), first.error
        assert api.set_risk_limits(**{KEY: 1})[KEY] == 1
        refused = await place(trader, 'direct', audit(), 'BUY', 1, limit=10.0, algo_name='two')
        assert not refused.is_success()
        assert 'account order rate limit exceeded: 1 >= 1/hour' in str(refused.error)
        assert api.set_risk_limits(**{KEY: '2'})[KEY] == 2
        second = await place(trader, 'direct', audit(), 'BUY', 1, limit=10.0, algo_name='two')
        assert second.is_success(), second.error
        with pytest.raises(ValueError):
            api.set_risk_limits(**{KEY: 2.5})
        assert api.get_risk_limits()[KEY] == 2
        assert len(placed(trader)) == 2
    finally:
        shut_down(trader)


# --------------------------------------------------------------------------
# Through the real gate and the real event store
# --------------------------------------------------------------------------

def _signal(owner):
    return Signal(source_name=owner, action=Action.BUY, probability=1.0, risk=0.0)


def _row(owner, minutes_ago=5, exit_class=False, event_type=EventType.ORDER_SUBMITTED, order_id=1):
    metadata = {'notional': 100.0, 'notional_evaluable': True}
    if exit_class:
        metadata['exit_class'] = True
    return TradingEvent(event_type, dt.datetime.now() - dt.timedelta(minutes=minutes_ago), owner,
                        conid=100, symbol='AUDIT', action='SELL' if exit_class else 'BUY',
                        quantity=1.0, price=10.0, order_id=order_id, metadata=metadata)


ACCOUNT = dict(portfolio_value=1_000_000.0, position_value=1_000.0)


def test_n_openings_under_n_labels_are_refused_at_the_ceiling_and_exits_between_them_do_not_count(tmp_path):
    """Ceiling 4, per-label limit 2. Four opens, each under a label of its
    own, with an exit after each: every label's own bucket holds one row and
    is never full. The fifth open - under a fifth label - is refused for the
    account. The four exits written in between are in neither count."""
    store = EventStore(str(tmp_path / 'events.duckdb'))
    gate = RiskGate(RiskLimits(max_signals_per_hour=2, max_opening_orders_per_hour=4), store)
    for index in range(4):
        label = f'label-{index}'
        allowed = gate.evaluate(_signal(label), **ACCOUNT)
        assert allowed.approved, allowed.reason
        assert allowed.checks['order_rate'] == 'pass' and allowed.checks['account_order_rate'] == 'pass'
        store.append(_row(label, order_id=2 * index + 1))
        store.append(_row(label, exit_class=True, order_id=2 * index + 2))
    fifth = gate.evaluate(_signal('label-4'), **ACCOUNT)
    assert fifth.approved is False
    assert fifth.reason == 'account order rate limit exceeded: 4 >= 4/hour'
    assert fifth.checks['order_rate'] == 'pass' and fifth.checks['account_order_rate'] == 'fail'
    assert gate._recent_order_count(_signal('label-4')) == (0, 4)
    assert gate._recent_order_count(_signal('label-0')) == (1, 4)

    # Without the ceiling the same gate lets the fifth through - and a sixth, a seventh ...
    assert RiskGate(RiskLimits(max_signals_per_hour=2), store).evaluate(_signal('label-4'), **ACCOUNT).approved


def test_the_count_is_the_last_hours_opening_submissions_and_nothing_else(tmp_path):
    store = EventStore(str(tmp_path / 'events.duckdb'))
    store.append(_row('a', minutes_ago=59, order_id=1))
    store.append(_row('b', minutes_ago=61, order_id=2))                           # older than the hour
    store.append(_row('c', exit_class=True, order_id=3))                          # an exit
    store.append(_row('d', event_type=EventType.ORDER_FILLED, order_id=4))        # not a submission
    store.append(_row('e', event_type=EventType.SIGNAL, order_id=5))
    store.append(_row('', order_id=6))                                            # a row with no owner counts
    gate = RiskGate(RiskLimits(max_opening_orders_per_hour=3), store)
    assert gate._recent_order_count(_signal('a')) == (1, 2)
    assert gate.evaluate(_signal('z'), **ACCOUNT).approved                         # 2 < 3
    gate.limits.max_opening_orders_per_hour = 2
    assert gate.evaluate(_signal('z'), **ACCOUNT).reason == 'account order rate limit exceeded: 2 >= 2/hour'


def test_the_count_survives_a_restart_of_the_gate(tmp_path):
    """The count is the event store's, not a counter in the gate object: a new
    gate over the same file - what a restarted service has - refuses where
    the old one did."""
    path = str(tmp_path / 'events.duckdb')
    store = EventStore(path)
    for index in range(3):
        store.append(_row(f'label-{index}', order_id=index + 1))
    limits = RiskLimits(max_opening_orders_per_hour=3)
    assert RiskGate(limits, store).evaluate(_signal('new'), **ACCOUNT).approved is False
    restarted = RiskGate(RiskLimits(max_opening_orders_per_hour=3), EventStore(path))
    result = restarted.evaluate(_signal('new'), **ACCOUNT)
    assert result.approved is False
    assert result.reason == 'account order rate limit exceeded: 3 >= 3/hour'


class _CountingStore:
    """The event store, with every ``query_since`` written down."""

    def __init__(self, store):
        self._store = store
        self.reads = []

    def query_since(self, since, event_type=None):
        self.reads.append(event_type)
        return self._store.query_since(since, event_type=event_type)


@pytest.mark.parametrize('ceiling', [0, 1, 50])
def test_both_counts_come_from_one_read_of_the_event_store(tmp_path, ceiling):
    """The account's count is the owner's read without the owner filter: the
    ceiling, on or off, reached or not, costs no read of its own."""
    real = EventStore(str(tmp_path / 'events.duckdb'))
    real.append(_row('someone', order_id=1))
    store = _CountingStore(real)
    gate = RiskGate(RiskLimits(max_opening_orders_per_hour=ceiling), store)
    result = gate.evaluate(_signal('new'), **ACCOUNT)
    assert result.approved is (ceiling != 1)
    assert store.reads == [EventType.ORDER_SUBMITTED]


def test_a_history_handed_over_is_the_history_judged_and_the_store_is_not_read(tmp_path):
    """``evaluate`` with what ``evaluate_off_loop`` read for the order: both
    counts are taken from it."""
    store = _CountingStore(EventStore(str(tmp_path / 'events.duckdb')))
    gate = RiskGate(RiskLimits(max_opening_orders_per_hour=3), store)
    below = gate.evaluate(_signal('new'), **ACCOUNT,
                          history=OrderHistory(recent_order_count=0, recent_account_order_count=2))
    at = gate.evaluate(_signal('new'), **ACCOUNT,
                       history=OrderHistory(recent_order_count=0, recent_account_order_count=3))
    not_read = gate.evaluate(_signal('new'), **ACCOUNT, history=OrderHistory(recent_order_count=0))
    assert below.approved is True and below.checks['account_order_rate'] == 'pass'
    assert at.reason == 'account order rate limit exceeded: 3 >= 3/hour'
    assert not_read.approved is False
    assert not_read.checks['account_order_rate'] == 'unevaluable:order-history-not-read'
    assert store.reads == []


def test_off_the_event_loop_the_ceiling_is_the_same_ceiling_on_one_read(tmp_path):
    """The order paths ask ``evaluate_off_loop``: the same verdict, the read
    made once in the gate's worker; and a read that cannot be made refuses at
    the owner's check, as it did, before the ceiling is asked."""
    real = EventStore(str(tmp_path / 'events.duckdb'))
    for index in range(2):
        real.append(_row(f'label-{index}', order_id=index + 1))
    store = _CountingStore(real)
    gate = RiskGate(RiskLimits(max_opening_orders_per_hour=2), store)

    async def ask(the_gate):
        return await the_gate.evaluate_off_loop(_signal('new'), **ACCOUNT)

    refused = asyncio.run(ask(gate))
    assert refused.reason == 'account order rate limit exceeded: 2 >= 2/hour'
    assert store.reads == [EventType.ORDER_SUBMITTED]

    gate.limits.max_opening_orders_per_hour = 3
    assert asyncio.run(ask(gate)).checks['account_order_rate'] == 'pass'

    class _Broken:
        def query_since(self, since, event_type=None):
            raise OSError('the trading database is held by another process')

    unreadable = asyncio.run(ask(RiskGate(RiskLimits(max_opening_orders_per_hour=3), _Broken())))
    assert unreadable.approved is False
    assert unreadable.checks['order_rate'] == 'unevaluable:order-history'
    assert 'account_order_rate' not in unreadable.checks


def test_off_the_event_loop_an_order_below_the_ceiling_goes_on_to_the_days_turnover(tmp_path):
    """The ceiling ON and a turnover cap ON, the order below both.

    ``evaluate_off_loop`` finds out what to read by asking the decision, read
    by read: the hour's submissions first, and - when the decision then stops
    at the turnover cap for want of the day - the day's turnover. The second
    question has to be put with BOTH counts of the first read. Put with the
    owner's count alone, the decision stops at the ceiling ("not read") and
    never reaches the turnover cap, so the day is never read off the loop
    and ``evaluate`` refuses EVERY opening on both order paths with
    ``unevaluable:turnover-history-not-read`` - whenever the two limits are
    on together, however far below them the account is."""
    real = EventStore(str(tmp_path / 'events.duckdb'))
    real.append(_row('someone', order_id=1))
    store = _CountingStore(real)
    gate = RiskGate(RiskLimits(max_opening_orders_per_hour=5, max_daily_open_notional=1e9), store)

    result = asyncio.run(gate.evaluate_off_loop(_signal('new'), **ACCOUNT))

    assert result.approved, result.reason
    assert result.checks['account_order_rate'] == 'pass'
    assert result.checks['daily_turnover'] == 'pass'
    # The hour once (both counts), then the day (its submissions and its
    # fills) once: all three in the worker, none again in evaluate.
    assert store.reads == [EventType.ORDER_SUBMITTED, EventType.ORDER_SUBMITTED, EventType.ORDER_FILLED]


# --------------------------------------------------------------------------
# Through both order paths (BUG-26's measured case)
# --------------------------------------------------------------------------

LABELS = ['orb_googl', 'momentum', 'vwap.reclaim', 'another', 'and-another']


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_label_per_order_no_longer_buys_an_unlimited_budget(monkeypatch, path):
    """``max_signals_per_hour = 2`` and five opens under five labels. With the
    ceiling at 3: three reach the broker, the fourth and the fifth are refused
    for the account, and nothing of them is sent."""
    GateClock(NOON).install(monkeypatch)
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2, max_opening_orders_per_hour=3))
    outcomes = [await place(trader, path, audit(), 'BUY', 1, limit=10.0, algo_name=label) for label in LABELS]
    shut_down(trader)
    assert [outcome.is_success() for outcome in outcomes] == [True, True, True, False, False], [
        outcome.error for outcome in outcomes]
    for refused in outcomes[3:]:
        assert 'account order rate limit exceeded: 3 >= 3/hour' in str(refused.error)
    assert len(placed(trader)) == 3
    assert [row.strategy_name for row in opening_submissions(trader.event_store.events)] == LABELS[:3]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_with_the_ceiling_off_a_label_per_order_is_placed_as_it_was(monkeypatch, path):
    """The default. Per-label counting stays, and it is all there is: five
    labels, five orders at the broker (the state BUG-26 measured)."""
    GateClock(NOON).install(monkeypatch)
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2))
    outcomes = [await place(trader, path, audit(), 'BUY', 1, limit=10.0, algo_name=label) for label in LABELS]
    shut_down(trader)
    assert [outcome.is_success() for outcome in outcomes] == [True] * 5
    assert len(placed(trader)) == 5
    assert [row.strategy_name for row in opening_submissions(trader.event_store.events)] == LABELS


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_one_label_still_has_its_own_budget_below_the_ceiling(monkeypatch, path):
    """Per-label counting stays: limit 2 per label, ceiling 10. The third open
    under ONE label is refused for that label, in the words it always was."""
    GateClock(NOON).install(monkeypatch)
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2, max_opening_orders_per_hour=10))
    outcomes = [await place(trader, path, audit(), 'BUY', 1, limit=10.0, algo_name='strat') for _ in range(3)]
    other = await place(trader, path, audit(), 'BUY', 1, limit=10.0, algo_name='someone-else')
    shut_down(trader)
    assert [outcome.is_success() for outcome in outcomes] == [True, True, False]
    assert 'order rate limit exceeded: 2 >= 2/hour' in str(outcomes[2].error)
    assert 'account order rate' not in str(outcomes[2].error)
    assert other.is_success(), other.error


def test_the_new_field_of_the_inputs_is_the_only_one_with_a_default():
    defaults = {field.name for field in dataclasses.fields(GateInputs)
                if field.default is not dataclasses.MISSING}
    assert defaults == {'recent_account_order_count'}
    assert [field.name for field in dataclasses.fields(GateInputs)][-1] == 'recent_account_order_count'
