"""A storage failure on the placement path never misreports, duplicates or invents an order.

Between the request and the reply a placement talks to storage a dozen times:
it claims its intent in the journal, reads the reservations of other orders,
reserves a broker order id, writes the submission audit, reads the order
history for the gate, and - after the broker has the order - reads its own row
back and writes its final status. The journal is a SQLite file shared with
strategy_service; every one of those calls can fail (``database is locked``
after five seconds), alone or because the store is down.

This file is the table of those failures, built by experiment rather than
written down: a placement is first run with healthy storage to enumerate every
storage call it makes; then it is run once per call with that call failing -
ONCE (a lock that was held and then freed) and FROM THEN ON (an outage) - on a
process that has just started and on one that has been running; and then the
caller does what a caller does with a failure, and sends the same intent again.

For every cell of that table:

  1. An order the broker holds is never answered as not sent. The reply is a
     success, or says UNKNOWN, or - for an order through zero - PARTIAL with the
     reduction's ids. Never a refusal, and never the ``not_submitted`` flag:
     either reads as "send it again", and the second order is real (harm H5).
  2. The reverse: a reply that says nothing was sent, or that the order is
     placed, is true.
  3. Sending the same intent again never puts an order at the broker twice.
  4. While storage is down no OPENING order leaves, and an opening order that
     did leave (its one failed call was survivable) is in the durable journal:
     the journal is how an open is accounted for, and an open that cannot be
     journaled is not sent (H1).
  5. A running service's EXIT leaves whatever storage does: every call that
     fails has an in-memory fallback for a reduction, and a reduction is never
     held back for a record (H2).

What these do not say: which words a refusal uses, which storage call backs
which step, or that a process which has only just started can always exit (it
cannot when it could not read the reservations of orders sent before it
started - that is the documented cold-start deferral). The second half of 4 is
stated for orders that only open: the opening half of an order through zero can
today be sent under the in-memory journal its reduction fell back to, which is
the register's BUG-12 and is pinned where the journal itself is modelled.

The Trader, journal, lifecycle tracker, executioner and risk gate are the real
ones (the review harness's coordinated Trader); the broker acknowledges and
never fills. The order journal's own model (claims, reservations, restarts) is
``test_order_journal_model.py``; this file is only about what a caller is told.
"""
import datetime as dt
import sqlite3
import threading
from collections import Counter
from types import SimpleNamespace

import duckdb
import pytest
from ib_async import Option, Position, Stock

from review.test_review_order_contract import _coordinated_trader
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.risk_gate import RiskGate, RiskLimits

_LONG = Stock('AUDIT', 'SMART', 'USD', conId=100)        # long 100
_SHORT = Stock('SHRT', 'SMART', 'USD', conId=200)        # short 40
_UNHELD = Stock('OPEN', 'SMART', 'USD', conId=300)       # flat: any order in it opens
_FOREIGN = Stock('BHP', 'SMART', 'AUD', conId=400)       # flat; an AUD is worth 0.65 of the account's USD
_CALLS = Option('AUDIT', '20270115', 12.0, 'C', 'SMART', multiplier='100', currency='USD', conId=500)   # long 3
_QUOTES = {100: (9.98, 10.02, 10.01), 200: (12.48, 12.52, 12.50), 300: (101.20, 101.30, 101.25),
           400: (46.10, 46.20, 46.15), 500: (1.20, 1.30, 1.25)}
_INTENT = 'fault-table'


def _approve_path(trader, contract, action, quantity):
    return trader.place_expressive_order(
        contract, action, quantity, {'order_type': 'MARKET'}, client_intent_id=_INTENT)


def _direct_path(trader, contract, action, quantity):
    return TraderServiceApi(trader).place_order_simple(
        contract, action, None, quantity, None, market_order=True, client_intent_id=_INTENT)


def _protective(trader, contract, action, quantity):
    return TraderServiceApi(trader).place_standalone_order(
        contract, action, quantity, 'STP', aux_price=8.0, client_intent_id=_INTENT)


#: name -> (how it is placed, contract, action, quantity, the orders that REDUCE, the orders that OPEN)
SCENARIOS = {
    'reduce a long, approve path': (_approve_path, _LONG, 'SELL', 60, [('SELL', 60.0, 100)], []),
    'cover a short, direct path': (_direct_path, _SHORT, 'BUY', 40, [('BUY', 40.0, 200)], []),
    'sell 2 of 3 calls, direct path': (_direct_path, _CALLS, 'SELL', 2, [('SELL', 2.0, 500)], []),
    'protect a long': (_protective, _LONG, 'SELL', 100, [('SELL', 100.0, 100)], []),
    'open, approve path': (_approve_path, _UNHELD, 'BUY', 40, [], [('BUY', 40.0, 300)]),
    'open in another currency, direct path': (_direct_path, _FOREIGN, 'BUY', 40, [], [('BUY', 40.0, 400)]),
    'sell through zero, approve path': (
        _approve_path, _LONG, 'SELL', 130, [('SELL', 100.0, 100)], [('SELL', 30.0, 100)]),
    'buy through zero, direct path': (
        _direct_path, _SHORT, 'BUY', 55, [('BUY', 40.0, 200)], [('BUY', 15.0, 200)]),
}
STATES = ('just started', 'running')
LASTING = ('once', 'from then on')


class _Storage:
    """Every storage call of the placement path, counted; one of them fails."""

    def __init__(self, trader):
        self.trader = trader
        self.calls = []                 # (name, nth, orders at the broker when it was made)
        self._counts = Counter()
        self._lock = threading.Lock()
        self.fail_at = None             # (name, nth)
        self.lasting = 'once'
        self.tripped_with = None        # the orders at the broker when the failure began
        self.healed = False
        journal = trader.server_order_journal()
        for attribute in dir(journal):
            if not attribute.startswith('_') and callable(getattr(journal, attribute)):
                self._wrap(journal, attribute, f'journal.{attribute}', sqlite3.OperationalError('database is locked'))
        self._wrap(trader.order_tracker, 'record_submission', 'audit.record_submission',
                   sqlite3.OperationalError('database is locked'))
        for attribute in ('append', 'query_since'):
            self._wrap(trader.event_store, attribute, f'events.{attribute}', duckdb.IOException(
                'IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held'))

    def _wrap(self, owner, attribute, name, failure):
        real = getattr(owner, attribute)

        def call(*args, **kwargs):
            with self._lock:
                self._counts[name] += 1
                point = (name, self._counts[name])
                at_broker = _at_broker(self.trader)
                self.calls.append((*point, at_broker))
                fails = not self.healed and self.fail_at is not None and (
                    point == self.fail_at or (self.lasting == 'from then on' and self.tripped_with is not None))
                if fails and self.tripped_with is None:
                    self.tripped_with = at_broker
            if fails:
                raise failure
            return real(*args, **kwargs)

        setattr(owner, attribute, call)

    def forget(self):
        with self._lock:
            self.calls.clear()
            self._counts.clear()


def _at_broker(trader):
    return [(t.order.action, float(t.order.totalQuantity), t.contract.conId) for t in trader.placed]


def _not_in_the_durable_journal(trader):
    """The orders at the broker whose ids the durable intent row does not hold."""
    row = trader.server_order_journal().get(_INTENT)
    recorded = {leg['orderId'] for leg in (row['orders'] if row else [])}
    return [(t.order.action, float(t.order.totalQuantity), t.contract.conId)
            for t in trader.placed if t.order.orderId not in recorded]


def _trader(directory, state):
    directory.mkdir(parents=True, exist_ok=True)
    trader = _coordinated_trader(directory)
    trader.startup_time = dt.datetime(2026, 12, 8, 14, 0)        # Trader.__init__ sets it; refusals read it
    account = trader.ib_account
    trader.get_positions = lambda: [Position(account, _LONG, 100, 10.0), Position(account, _SHORT, -40, 12.5),
                                    Position(account, _CALLS, 3, 125.0)]
    rows = list(trader.client.ib.accountValues()) + [
        SimpleNamespace(tag='ExchangeRate', currency='AUD', account=account, value='0.65')]
    trader.client.ib.accountValues = lambda: rows

    async def snapshot(contract, *args, **kwargs):
        bid, ask, last = _QUOTES[contract.conId]
        return SimpleNamespace(contract=contract, bid=bid, ask=ask, last=last, close=last)

    trader.client.get_snapshot = snapshot
    trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
    return trader


async def _warm(trader, state):
    if state == 'running':
        # A running service has read the reservations of every earlier order
        # at least once; a process that has just started has not.
        await trader.unobserved_reduction_quantity(_LONG, 'SELL')


def _close(trader):
    trader.order_tracker.close(timeout=2)
    journal = getattr(trader, '_server_order_journal', None)
    if journal is not None:
        journal.journal.close()


def _summary(result):
    return SimpleNamespace(success=result.is_success(), error=str(result.error or ''),
                           not_submitted=bool(result.not_submitted))


async def _one_placement(directory, scenario, state, fail_at=None, lasting='once'):
    """Place once with ``fail_at`` failing; then heal storage and send the same intent again."""
    place, contract, action, quantity, _reduces, _opens = SCENARIOS[scenario]
    trader = _trader(directory, state)
    try:
        await _warm(trader, state)
        storage = _Storage(trader)
        storage.fail_at, storage.lasting = fail_at, lasting
        if lasting == 'from then on' and fail_at[0].startswith('events.'):
            # The event store is down from the audit row's delivery on: the
            # submission audit would wait its whole 5 s, in real time, for a
            # delivery that cannot happen. The wait is shortened; what happens
            # when it runs out is the Trader's.
            trader.executioner._audit_timeout = 0.25
        first = _summary(await place(trader, contract, action, quantity))
        at_broker = _at_broker(trader)
        storage.healed = True
        calls = list(storage.calls)
        unrecorded = _not_in_the_durable_journal(trader)
        again = _summary(await place(trader, contract, action, quantity))
        return SimpleNamespace(
            fail_at=fail_at, lasting=lasting, state=state, calls=calls, reply=first, at_broker=at_broker,
            at_broker_when_storage_failed=storage.tripped_with, unrecorded=unrecorded,
            retry=again, at_broker_after_retry=_at_broker(trader))
    finally:
        _close(trader)


_TABLES: dict = {}


async def _table(scenario, tmp_path_factory):
    """Every cell for one scenario; built once and shared by the properties below."""
    if scenario not in _TABLES:
        base = tmp_path_factory.mktemp('fault-table')
        cells, serial = [], 0
        healthy = {}
        for state in STATES:
            serial += 1
            healthy[state] = await _one_placement(base / str(serial), scenario, state)
            for name, nth, _at_broker_then in healthy[state].calls:
                for lasting in LASTING:
                    serial += 1
                    cells.append(await _one_placement(base / str(serial), scenario, state, (name, nth), lasting))
        _TABLES[scenario] = (healthy, cells)
    return _TABLES[scenario]


def _where(cell):
    return f'{cell.state}, {cell.fail_at[0]} #{cell.fail_at[1]} fails {cell.lasting}'


_SCENARIOS = pytest.mark.parametrize('scenario', list(SCENARIOS))


class TestTheTableIsATable:
    """About this file, not about the Trader: a table with no rows proves anything."""

    @_SCENARIOS
    @pytest.mark.asyncio
    async def test_healthy_storage_places_exactly_the_order(self, scenario, tmp_path_factory):
        healthy, _cells = await _table(scenario, tmp_path_factory)
        _place, _contract, _action, _quantity, reduces, opens = SCENARIOS[scenario]
        for state in STATES:
            assert healthy[state].reply.success, healthy[state].reply.error
            assert healthy[state].at_broker == reduces + opens
            assert healthy[state].at_broker_after_retry == reduces + opens      # idempotent without any fault too

    @_SCENARIOS
    @pytest.mark.asyncio
    async def test_calls_are_failed_before_the_send_and_after_it(self, scenario, tmp_path_factory):
        healthy, cells = await _table(scenario, tmp_path_factory)
        for state in STATES:
            before = [call for call in healthy[state].calls if not call[2]]
            after = [call for call in healthy[state].calls if call[2]]
            assert len(before) >= 3 and len(after) >= 2, healthy[state].calls
        assert len(cells) == 2 * sum(len(healthy[state].calls) for state in STATES)
        assert all(cell.at_broker_when_storage_failed is not None for cell in cells), (
            'a failure that was planned never happened: the placement did not make that call again')


class TestWhatTheCallerIsTold:

    @_SCENARIOS
    @pytest.mark.asyncio
    async def test_an_order_the_broker_holds_is_never_answered_as_not_sent(self, scenario, tmp_path_factory):
        _healthy, cells = await _table(scenario, tmp_path_factory)
        lies = [f'{_where(cell)}: the broker holds {cell.at_broker}; the reply: success={cell.reply.success} '
                f'not_submitted={cell.reply.not_submitted} {cell.reply.error!r}'
                for cell in cells if cell.at_broker and (
                    cell.reply.not_submitted
                    or not (cell.reply.success or cell.reply.error.startswith(('UNKNOWN:', 'PARTIAL:'))))]
        assert not lies, '\n'.join(lies)

    @_SCENARIOS
    @pytest.mark.asyncio
    async def test_a_reply_that_says_nothing_was_sent_or_that_the_order_is_placed_is_true(
            self, scenario, tmp_path_factory):
        _healthy, cells = await _table(scenario, tmp_path_factory)
        lies = [f'{_where(cell)}: the broker holds {cell.at_broker}; the reply: success={cell.reply.success} '
                f'not_submitted={cell.reply.not_submitted} {cell.reply.error!r}'
                for cell in cells
                if (cell.reply.not_submitted and cell.at_broker) or (cell.reply.success and not cell.at_broker)]
        assert not lies, '\n'.join(lies)

    @_SCENARIOS
    @pytest.mark.asyncio
    async def test_sending_the_same_intent_again_never_puts_an_order_at_the_broker_twice(
            self, scenario, tmp_path_factory):
        _healthy, cells = await _table(scenario, tmp_path_factory)
        _place, _contract, _action, _quantity, reduces, opens = SCENARIOS[scenario]
        wanted = Counter(reduces + opens)
        twice = [f'{_where(cell)}: after the retry the broker holds {cell.at_broker_after_retry}'
                 for cell in cells if Counter(cell.at_broker_after_retry) - wanted]
        assert not twice, '\n'.join(twice)


class TestWhatReachesTheBroker:

    @_SCENARIOS
    @pytest.mark.asyncio
    async def test_no_opening_order_leaves_while_storage_is_down(self, scenario, tmp_path_factory):
        _healthy, cells = await _table(scenario, tmp_path_factory)
        _place, _contract, _action, _quantity, _reduces, opens = SCENARIOS[scenario]
        opened = [f'{_where(cell)}: {cell.at_broker} (when storage failed: {cell.at_broker_when_storage_failed})'
                  for cell in cells if cell.lasting == 'from then on'
                  and Counter(o for o in cell.at_broker if o in opens)
                  - Counter(o for o in cell.at_broker_when_storage_failed if o in opens)]
        assert not opened, '\n'.join(opened)

    @pytest.mark.parametrize('scenario', [name for name, spec in SCENARIOS.items() if spec[5] and not spec[4]])
    @pytest.mark.asyncio
    async def test_an_opening_order_that_left_is_in_the_durable_journal(self, scenario, tmp_path_factory):
        healthy, cells = await _table(scenario, tmp_path_factory)
        assert all(not healthy[state].unrecorded for state in STATES)
        assert any(cell.at_broker for cell in cells), 'no cell of this table sent the open: nothing is checked'
        unaccounted = [f'{_where(cell)}: at the broker and not in the journal: {cell.unrecorded}'
                       for cell in cells if cell.unrecorded]
        assert not unaccounted, '\n'.join(unaccounted)

    @_SCENARIOS
    @pytest.mark.asyncio
    async def test_a_running_services_exit_leaves_whatever_storage_does(self, scenario, tmp_path_factory):
        _healthy, cells = await _table(scenario, tmp_path_factory)
        _place, _contract, _action, _quantity, reduces, _opens = SCENARIOS[scenario]
        held_back = [f'{_where(cell)}: the broker holds {cell.at_broker}; {cell.reply.error!r}'
                     for cell in cells if cell.state == 'running' and Counter(reduces) - Counter(cell.at_broker)]
        assert not held_back, '\n'.join(held_back)
