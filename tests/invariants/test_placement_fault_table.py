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
     (This resend FOLLOWS the outage: storage answers again when it is made.
     The resend made while the outage lasts is 6.)
  4. While storage is down no OPENING order leaves, and an opening order that
     did leave (its one failed call was survivable) is in the durable journal:
     the journal is how an open is accounted for, and an open that cannot be
     journaled is not sent (H1).
  5. A running service's EXIT leaves whatever storage does: every call that
     fails has an in-memory fallback for a reduction, and a reduction is never
     held back for a record (H2).
  6. A caller does not know when an outage ends. Sent again WHILE storage is
     still down, the same intent never puts an order at the broker twice
     either - an order that only opens, and every order that reduces. The
     journal that would answer "already sent" is the thing that is down, and a
     reduction is let through without it; what refuses the resend is the
     process itself, which remembers the intent ids under which it reserved
     an order (owner decision 62; until then the reduction went out a second
     time - NEW-WP24-A). Also pinned for such a resend: it adds no opening
     order, and what it leaves working never exceeds the position plus the
     opening half that was asked for.
  7. A reply that says the order is placed - a success that says neither
     UNKNOWN nor PARTIAL - means the WHOLE order is at the broker. An order
     through zero of which only the reduction is there says so, and a reply
     that says PARTIAL carries the id of the order that is there. (2 asks of
     a success only that something is at the broker, and 1 accepts PARTIAL
     without asking what it carries.)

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

from quote_support import live_now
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
        return live_now(SimpleNamespace(contract=contract, bid=bid, ask=ask, last=last, close=last))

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
        """The resend that FOLLOWS the outage: every cell has storage answering
        again before it sends the intent a second time. The resend made while
        the outage lasts is statement 6, further down."""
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


# ---------------------------------------------------------------------------
# Statement 7: a success means the whole order.
# ---------------------------------------------------------------------------

_SAYS_NOT_ALL = ('UNKNOWN:', 'PARTIAL:')


class TestAReplyThatSaysPlacedMeansTheWholeOrder:
    """Statement 2 asks of a success only that the broker holds SOMETHING. An
    order through zero is two orders, and a storage failure between them leaves
    the reduction at the broker and the opening half nowhere: answered as a
    plain success, the caller has a position it believes flipped and that is
    only closed."""

    @_SCENARIOS
    @pytest.mark.asyncio
    async def test_a_success_that_names_no_missing_part_has_every_order_at_the_broker(
            self, scenario, tmp_path_factory):
        _healthy, cells = await _table(scenario, tmp_path_factory)
        _place, _contract, _action, _quantity, reduces, opens = SCENARIOS[scenario]
        wanted = Counter(reduces + opens)
        plain = [cell for cell in cells if cell.reply.success and not cell.reply.error.startswith(_SAYS_NOT_ALL)]
        assert plain, 'no cell of this table was answered as a plain success: nothing is checked'
        lies = [f'{_where(cell)}: the broker holds {cell.at_broker} of {reduces + opens}; the reply: success, '
                f'{cell.reply.error!r}' for cell in plain if Counter(cell.at_broker) != wanted]
        assert not lies, '\n'.join(lies)

    @pytest.mark.parametrize('scenario', [name for name, spec in SCENARIOS.items() if spec[4] and spec[5]])
    @pytest.mark.asyncio
    async def test_an_order_through_zero_with_only_its_reduction_at_the_broker_says_so(
            self, scenario, tmp_path_factory):
        _healthy, cells = await _table(scenario, tmp_path_factory)
        _place, _contract, _action, _quantity, reduces, _opens = SCENARIOS[scenario]
        halves = [cell for cell in cells if Counter(cell.at_broker) == Counter(reduces)]
        assert halves, 'no cell of this table placed the reduction alone: nothing is checked'
        unsaid = [f'{_where(cell)}: the broker holds {cell.at_broker}; the reply: success={cell.reply.success} '
                  f'{cell.reply.error!r}' for cell in halves if not cell.reply.error.startswith(_SAYS_NOT_ALL)]
        assert not unsaid, '\n'.join(unsaid)

    @pytest.mark.parametrize('scenario', [name for name, spec in SCENARIOS.items() if spec[4] and spec[5]])
    @pytest.mark.asyncio
    async def test_a_reply_that_says_partial_carries_the_id_of_the_order_that_is_at_the_broker(
            self, scenario, tmp_path_factory):
        """Statement 1 allows PARTIAL "with the reduction's ids": a caller told
        that half its order is working has to be able to find that half. The
        cells keep a summary of each reply, so every cell that said PARTIAL is
        placed once more here and the reply itself is read."""
        _healthy, cells = await _table(scenario, tmp_path_factory)
        partial = [cell for cell in cells if cell.reply.error.startswith('PARTIAL:')]
        assert partial, 'no cell of this table was answered PARTIAL: nothing is checked'
        base = tmp_path_factory.mktemp('partial')
        unnamed = []
        for serial, cell in enumerate(partial):
            reply, at_broker = await _the_reply_itself(base / str(serial), scenario, cell)
            if not str(reply.error).startswith('PARTIAL:') or not at_broker or not at_broker <= _order_ids_in(reply):
                unnamed.append(f'{_where(cell)}: the broker holds order ids {sorted(at_broker)}; the reply '
                               f'({str(reply.error)[:60]!r}) carries {sorted(_order_ids_in(reply))}')
        assert not unnamed, '\n'.join(unnamed)


async def _the_reply_itself(directory, scenario, cell):
    """The placement of ``cell`` once more: (the reply, the ids of the orders at the broker)."""
    place, contract, action, quantity, _reduces, _opens = SCENARIOS[scenario]
    trader = _trader(directory, cell.state)
    try:
        await _warm(trader, cell.state)
        storage = _Storage(trader)
        storage.fail_at, storage.lasting = cell.fail_at, cell.lasting
        if cell.lasting == 'from then on' and cell.fail_at[0].startswith('events.'):
            trader.executioner._audit_timeout = 0.25        # as in _one_placement
        reply = await place(trader, contract, action, quantity)
        at_broker = {t.order.orderId for t in trader.placed}
        storage.healed = True       # only so that the lifecycle tracker can drain and be closed
        return reply, at_broker
    finally:
        _close(trader)


def _order_ids_in(reply):
    """Every broker order id a reply carries, wherever it carries it: in the
    outcome of an order through zero (reduction and opening half), in the
    trades of a success."""
    outcome = reply.obj if isinstance(reply.obj, dict) else getattr(reply, 'execution_outcome', None)
    ids = {order_id for half in (outcome or {}).values() if isinstance(half, dict)
           for order_id in half.get('order_ids') or []}
    trades = reply.obj if isinstance(reply.obj, list) else [] if isinstance(reply.obj, dict) else [reply.obj]
    return ids | {trade.order.orderId for trade in trades if getattr(trade, 'order', None) is not None}


# ---------------------------------------------------------------------------
# Statement 6: the same intent, sent again while storage is STILL down.
#
# Every cell above has storage answering again before the intent is sent a
# second time. A caller cannot wait for that: it is told UNKNOWN (or nothing -
# its own timeout) and does not know why. So the table is built once more, one
# cell for every storage call of the placement: storage fails from that call
# on, the reply is whatever it is, and the same intent is sent again with
# storage as it was left.
# ---------------------------------------------------------------------------

#: conId -> the size of the position held in it (the book of ``_trader``).
_HELD = {_LONG.conId: 100.0, _SHORT.conId: 40.0, _CALLS.conId: 3.0}
_NOT_WORKING = ('Cancelled', 'ApiCancelled', 'Inactive', 'Filled')


async def _resent_while_storage_is_down(directory, scenario, state, fail_at):
    """Place once with storage failing from ``fail_at`` on; then, storage
    still down, send the same intent again."""
    place, contract, action, quantity, _reduces, _opens = SCENARIOS[scenario]
    trader = _trader(directory, state)
    try:
        await _warm(trader, state)
        storage = _Storage(trader)
        storage.fail_at, storage.lasting = fail_at, 'from then on'
        if fail_at[0].startswith('events.'):
            trader.executioner._audit_timeout = 0.25        # as in _one_placement: the wait is real time
        first = _summary(await place(trader, contract, action, quantity))
        at_broker = _at_broker(trader)
        again = _summary(await place(trader, contract, action, quantity))
        after = _at_broker(trader)
        working = [(t.order.action, float(t.order.totalQuantity), t.contract.conId)
                   for t in trader.placed if t.orderStatus.status not in _NOT_WORKING]
        # Everything is observed. Storage answers again only so that the
        # lifecycle tracker can drain, and be closed, without waiting it out.
        storage.healed = True
        return SimpleNamespace(
            fail_at=fail_at, lasting='from then on', state=state, reply=first, at_broker=at_broker,
            at_broker_when_storage_failed=storage.tripped_with, resend=again, at_broker_after_resend=after,
            working_after_resend=working)
    finally:
        _close(trader)


_RESENDS: dict = {}


async def _resends(scenario, tmp_path_factory):
    """The resend cells of one scenario; built once and shared by the properties below."""
    if scenario not in _RESENDS:
        healthy, _cells = await _table(scenario, tmp_path_factory)
        base = tmp_path_factory.mktemp('resent-while-down')
        cells = []
        for state in STATES:
            for name, nth, _at_broker_then in healthy[state].calls:
                cells.append(await _resent_while_storage_is_down(
                    base / str(len(cells)), scenario, state, (name, nth)))
        _RESENDS[scenario] = cells
    return _RESENDS[scenario]


def _resend_of(cell):
    return (f'{_where(cell)}: the broker held {cell.at_broker} (reply: success={cell.reply.success} '
            f'{cell.reply.error[:60]!r}); after the resend (success={cell.resend.success} '
            f'{cell.resend.error[:60]!r}) it holds {cell.at_broker_after_resend}')


class TestTheSameIntentSentAgainWhileStorageIsStillDown:

    @_SCENARIOS
    @pytest.mark.asyncio
    async def test_the_outage_began_before_the_send_in_some_cells_and_after_it_in_others(
            self, scenario, tmp_path_factory):
        """About this file: a resend proves nothing where nothing failed, or
        where there was never an order to send twice."""
        cells = await _resends(scenario, tmp_path_factory)
        assert all(cell.at_broker_when_storage_failed is not None for cell in cells), (
            'a failure that was planned never happened: the placement did not make that call again')
        assert any(not cell.at_broker_when_storage_failed for cell in cells)
        assert any(cell.at_broker_when_storage_failed for cell in cells)
        assert any(cell.at_broker for cell in cells), 'no cell had an order at the broker before its resend'

    @_SCENARIOS
    @pytest.mark.asyncio
    async def test_it_never_puts_an_order_at_the_broker_twice(self, scenario, tmp_path_factory):
        cells = await _resends(scenario, tmp_path_factory)
        _place, _contract, _action, _quantity, reduces, opens = SCENARIOS[scenario]
        wanted = Counter(reduces + opens)
        twice = [_resend_of(cell) for cell in cells if Counter(cell.at_broker_after_resend) - wanted]
        assert not twice, '\n'.join(twice)

    @_SCENARIOS
    @pytest.mark.asyncio
    async def test_it_adds_no_opening_order(self, scenario, tmp_path_factory):
        """Statement 4 for the resend: whatever it sends, it is not an open."""
        cells = await _resends(scenario, tmp_path_factory)
        _place, _contract, _action, _quantity, _reduces, opens = SCENARIOS[scenario]
        opened = [_resend_of(cell) for cell in cells
                  if Counter(o for o in cell.at_broker_after_resend if o in opens)
                  - Counter(o for o in cell.at_broker if o in opens)]
        assert not opened, '\n'.join(opened)

    @_SCENARIOS
    @pytest.mark.asyncio
    async def test_what_it_leaves_working_never_exceeds_the_position_and_the_opening_half_asked_for(
            self, scenario, tmp_path_factory):
        """Why NEW-WP24-A is a second reduction and not an oversell - and what a
        fix of it has to keep: the orders left working after the resend sell
        (or buy back) no more than is held, plus the opening half the order
        asked for when it is one through zero."""
        cells = await _resends(scenario, tmp_path_factory)
        _place, contract, _action, _quantity, _reduces, opens = SCENARIOS[scenario]
        most = _HELD.get(contract.conId, 0.0) + sum(quantity for _a, quantity, _c in opens)
        beyond = [f'{_resend_of(cell)}; working: {cell.working_after_resend} against {most:g}'
                  for cell in cells if sum(quantity for _a, quantity, _c in cell.working_after_resend) > most]
        assert not beyond, '\n'.join(beyond)


# ---------------------------------------------------------------------------
# Statement 8: a reply that says UNKNOWN or PARTIAL after the send names the
# order the broker holds.
# ---------------------------------------------------------------------------

def _order_ids_named_by(reply):
    """Every broker order id a reply NAMES: in its fields (``_order_ids_in``,
    and the list a failure carries), or in the words ``broker order id(s)
    [..]`` - the direct path's reply crosses the RPC wrapper as words."""
    import re
    ids = set(_order_ids_in(reply)) | set(getattr(reply, 'broker_order_ids', None) or [])
    for listed in re.findall(r'broker order id\(s\) \[([0-9, ]*)\]', str(reply.error or '')):
        ids |= {int(number) for number in listed.split(',') if number.strip()}
    return ids


class TestAReplyThatSaysUnknownOrPartialAfterTheSendNamesTheOrder:
    """Statement 1 lets a reply about an order the broker holds say UNKNOWN or
    PARTIAL, and statement 7 asks a PARTIAL one for the id. An UNKNOWN one is
    the reply an operator acts on - "reconcile before retrying" - and "UNKNOWN:
    intent X: database is locked" does not say WHICH order to look for. For
    every cell whose failing storage call FOLLOWS the send (the broker already
    held an order when storage first failed) and whose reply says UNKNOWN or
    PARTIAL: the reply names every order the broker holds."""

    @_SCENARIOS
    @pytest.mark.asyncio
    async def test_it_carries_the_ids_of_the_orders_the_broker_holds(self, scenario, tmp_path_factory):
        _healthy, cells = await _table(scenario, tmp_path_factory)
        after_the_send = [cell for cell in cells
                          if cell.at_broker_when_storage_failed and cell.reply.error.startswith(_SAYS_NOT_ALL)]
        base = tmp_path_factory.mktemp('named')
        unnamed = []
        for serial, cell in enumerate(after_the_send):
            reply, at_broker = await _the_reply_itself(base / str(serial), scenario, cell)
            if (not str(reply.error).startswith(_SAYS_NOT_ALL) or not at_broker
                    or not at_broker <= _order_ids_named_by(reply)):
                unnamed.append(f'{_where(cell)}: the broker holds order ids {sorted(at_broker)}; the reply '
                               f'({str(reply.error)[:70]!r}) names {sorted(_order_ids_named_by(reply))}')
        assert not unnamed, '\n'.join(unnamed)

    @pytest.mark.asyncio
    async def test_some_cell_of_the_table_is_such_a_reply(self, tmp_path_factory):
        """About this file: the statement above is empty for a scenario none
        of whose storage calls after the send ends in UNKNOWN or PARTIAL."""
        counted = 0
        for scenario in SCENARIOS:
            _healthy, cells = await _table(scenario, tmp_path_factory)
            counted += sum(1 for cell in cells if cell.at_broker_when_storage_failed
                           and cell.reply.error.startswith(_SAYS_NOT_ALL))
        assert counted >= len(SCENARIOS), counted
