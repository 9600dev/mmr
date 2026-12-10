"""Every wait under the account order lock, and what bounds it (G93).

One asyncio lock (``Trader.serialized_orders``) serialises every decision about
exposure through its submission. Whatever is awaited while it is held is time
every other order of the account spends waiting - an exit included. Until this
file nothing said what those waits are, how long each may last, or noticed a
new one: a 0.2 s sleep added after the snapshot of every direct order passed
all 421 tests that reach the line, three seconds on its dark-data branch passed
them too, and three seconds after every snapshot was noticed only by
pytest-timeout.

Three parts.

1. A census, read off the source: every ``await`` in every function that can run
   inside the lock, reduced to what it waits for. An await of another function
   of the census has no time of its own; every other one is listed below with
   its bound and who enforces it. The list is an allow-list that only shrinks:
   an await that is not on it fails here until someone states its bound.
2. The bounds that are timers, each driven to its maximum through the real
   Trader on a virtual clock: the wait ends at exactly the stated second, with
   the stated answer.
3. What a healthy placement costs: no time at all, on either path, for an
   exit, an open or an order through zero.

The census also says what is NOT bounded. That every wait under the lock has a
bound the server enforces is the owner's decision 20, stated at the end as a
strict xfail.
"""
import ast
import asyncio
import inspect
from collections import Counter
from pathlib import Path

import pytest
import reactivex as rx
from ib_async import OrderStatus, Trade

from order_lock_harness import (CALLS, FOREIGN, LONG, SHORT, UNHELD, book_trader, close_trader, named,
                                run_on_virtual_clock, use_virtual_monotonic)
from trader.data.execution_journal import ExecutionJournal
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading import executioner as executioner_module
from trader.trading import order_acceptance
from trader.trading import trading_runtime as runtime_module
from trader.trading.executioner import TradeExecutioner
from trader.trading.trading_runtime import Trader

# long 100, short 40, three calls (multiplier 100); nothing in the US listing or the AUD one
BOOK = {LONG: 100, SHORT: -40, CALLS: 3, UNHELD: 0, FOREIGN: 0}


# =========================================================================== 1. the census

_CLASSES = {'Trader': (Trader, runtime_module), 'TradeExecutioner': (TradeExecutioner, executioner_module)}


def _methods(name):
    _cls, module = _CLASSES[name]
    tree = ast.parse(Path(inspect.getsourcefile(module)).read_text())
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == name:
            return {item.name: item for item in node.body
                    if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef))}
    raise AssertionError(f'class {name} not found')


_METHODS = {name: _methods(name) for name in _CLASSES}
# How one class reaches the other: self.executioner.<method>, self.trader.<method>.
_NEIGHBOUR = {'executioner': 'TradeExecutioner', 'trader': 'Trader'}


def _method_referred_to(node, cls):
    """(class, method) when ``node`` is ``self.m``, ``self.executioner.m`` or ``self.trader.m``."""
    if not isinstance(node, ast.Attribute):
        return None
    owner = node.value
    if isinstance(owner, ast.Name) and owner.id == 'self' and node.attr in _METHODS[cls]:
        return cls, node.attr
    if isinstance(owner, ast.Attribute) and isinstance(owner.value, ast.Name) and owner.value.id == 'self':
        other = _NEIGHBOUR.get(owner.attr)
        if other and node.attr in _METHODS[other]:
            return other, node.attr
    return None


def _takes_the_lock(node):
    return isinstance(node, ast.AsyncWith) and any(
        isinstance(item.context_expr, ast.Call) and isinstance(item.context_expr.func, ast.Attribute)
        and item.context_expr.func.attr == 'serialized_orders' for item in node.items)


def _lock_scope():
    """{(class, method): statements that can run while the order lock is held}.

    Roots: the body of every ``async with self.serialized_orders()`` and every
    method handed to ``_run_order_intent`` to be called inside its lock. From
    there, every method of the two classes those statements refer to, whole.
    """
    scope, pending = {}, []
    for name, function in _METHODS['Trader'].items():
        for node in ast.walk(function):
            if _takes_the_lock(node):
                scope.setdefault(('Trader', name), []).extend(node.body)
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr == '_run_order_intent'):
                pending.extend(filter(None, (_method_referred_to(arg, 'Trader') for arg in node.args)))
    for (cls, _name), statements in list(scope.items()):
        for statement in statements:
            pending.extend(filter(None, (_method_referred_to(n, cls) for n in ast.walk(statement))))
    while pending:
        key = pending.pop()
        if key in scope:
            continue
        scope[key] = _METHODS[key[0]][key[1]].body
        for statement in scope[key]:
            pending.extend(filter(None, (_method_referred_to(n, key[0]) for n in ast.walk(statement))))
    return scope


def _what_it_waits_for(awaited):
    """An awaited expression, reduced to the thing waited for and its timeout."""
    if not isinstance(awaited, ast.Call):
        return ast.unparse(awaited)
    callee = ast.unparse(awaited.func)
    timeout = next((ast.unparse(k.value) for k in awaited.keywords if k.arg == 'timeout'), None)
    if callee == 'asyncio.to_thread':
        return f'asyncio.to_thread({ast.unparse(awaited.args[0])})'
    if callee == 'asyncio.wait_for':
        inner = awaited.args[0]
        inner = ast.unparse(inner.func) if isinstance(inner, ast.Call) else ast.unparse(inner)
        return f'asyncio.wait_for({inner}, timeout={timeout})'
    if callee in ('asyncio.sleep', 'single_flight'):
        return f'{callee}({", ".join(ast.unparse(arg) for arg in awaited.args)})'
    return f'{callee}(timeout={timeout})' if timeout else f'{callee}()'


def _awaits_under_the_lock():
    """Counter of (function, what it waits for), without the awaits of other
    functions of the scope - those have no time of their own."""
    scope = _lock_scope()
    found = Counter()
    for (cls, name), statements in scope.items():
        for statement in statements:
            for node in ast.walk(statement):
                if isinstance(node, (ast.AsyncFor, ast.AsyncWith)) and not _takes_the_lock(node):
                    found[(f'{cls}.{name}', ast.unparse(node).splitlines()[0])] += 1
                if not isinstance(node, ast.Await):
                    continue
                target = _method_referred_to(node.value.func, cls) if isinstance(node.value, ast.Call) else None
                if target in scope:
                    continue
                found[(f'{cls}.{name}', _what_it_waits_for(node.value))] += 1
    return found, scope


# Who enforces the bound.
HERE = 'a timeout set on this path'
SIDECAR = 'the SQLite busy wait of the intent / reservation sidecar'
ADAPTER = 'the broker adapter; this path sets no bound of its own'
INSIDE = 'nothing to wait for: it completes on subscribe, or awaits functions of this census'
NOTHING = 'nothing'

SIDECAR_S = 5.0          # trader/data/execution_journal.py: sqlite3.connect(timeout=5.0)
SNAPSHOT_S = 17.0        # IBAIORx.get_snapshot: 15 s for a first tick, then 2 s more for close / volume

#: (function, what it waits for, how many, seconds, who enforces them). ``None``
#: seconds: no bound. This list only shrinks.
CENSUS = [
    # ---- timers of this path
    ('TradeExecutioner._coordinate_reduction', 'asyncio.sleep(0.05)', 1, 8.0, HERE),     # polls for 8 s PER own order
    ('TradeExecutioner.subscribe_place_order_direct',
     'asyncio.wait_for(observable.pipe, timeout=self.RECEIPT_TIMEOUT_S)', 1, 8.0, HERE),
    ('Trader._place_expressive_order', 'asyncio.wait_for(event.wait, timeout=8.0)', 1, 8.0, HERE),
    ('Trader._place_expressive_order', 'tracker.wait_decisive(timeout=8.0)', 1, 8.0, HERE),
    ('Trader._place_standalone_order',
     "await_acceptance(timeout=getattr(self, 'ACCEPTANCE_TIMEOUT_S', 4.0))", 1, 4.0, HERE),
    ('Trader._resize_position', 'asyncio.wait_for(observable.pipe, timeout=8.0)', 1, 8.0, HERE),
    ('Trader._resize_position',
     "single_flight(self.client.ib, 'openOrders', self.client.ib.reqOpenOrdersAsync, 10.0)", 1, 10.0, HERE),
    ('Trader._resize_position',
     "single_flight(self.client.ib, 'positions', self.client.ib.reqPositionsAsync, 10.0)", 1, 10.0, HERE),
    ('Trader._restore_displaced', 'asyncio.wait_for(obs.pipe, timeout=8.0)', 1, 8.0, HERE),
    ('Trader._restore_displaced',
     "await_acceptance(timeout=getattr(self, 'ACCEPTANCE_TIMEOUT_S', 4.0))", 1, 4.0, HERE),
    ('Trader.check_order_margin',
     'asyncio.wait_for(self.client.ib.whatIfOrderAsync, timeout=self.WHATIF_TIMEOUT_S)', 1, 10.0, HERE),
    # ---- the sidecar, in a worker thread
    ('Trader._run_order_intent', 'asyncio.to_thread(self.server_order_journal)', 1, SIDECAR_S, SIDECAR),
    ('Trader._run_order_intent', 'asyncio.to_thread(journal.claim)', 1, SIDECAR_S, SIDECAR),
    ('Trader._run_order_intent', 'asyncio.to_thread(journal.get)', 3, SIDECAR_S, SIDECAR),
    ('Trader._run_order_intent', 'asyncio.to_thread(journal.finish)', 2, SIDECAR_S, SIDECAR),
    ('Trader._floor_order_ids', 'asyncio.to_thread(self.server_order_journal)', 1, SIDECAR_S, SIDECAR),
    ('Trader._floor_order_ids', 'asyncio.to_thread(journal.max_order_id)', 1, SIDECAR_S, SIDECAR),
    ('Trader._load_reservations', 'asyncio.to_thread(self.server_order_journal)', 1, SIDECAR_S, SIDECAR),
    ('Trader._load_reservations', 'asyncio.to_thread(journal.list_reservations)', 1, SIDECAR_S, SIDECAR),
    ('Trader._load_reservations', 'asyncio.to_thread(journal.reservations)', 1, SIDECAR_S, SIDECAR),
    ('Trader._probe_journal_if_degraded', 'asyncio.to_thread(self.server_order_journal)', 1, SIDECAR_S, SIDECAR),
    ('Trader._probe_journal_if_degraded', 'asyncio.to_thread(journal.reservations)', 1, SIDECAR_S, SIDECAR),
    ('Trader.reserve_broker_order', 'asyncio.to_thread(self.server_order_journal)', 1, SIDECAR_S, SIDECAR),
    ('Trader.reserve_broker_order', 'asyncio.to_thread(journal.reserve_order)', 1, SIDECAR_S, SIDECAR),
    ('Trader.reserve_broker_order', 'asyncio.to_thread(journal.reservations)', 1, SIDECAR_S, SIDECAR),
    ('Trader.unreserve_broker_order', 'asyncio.to_thread(journal.discard_order)', 1, SIDECAR_S, SIDECAR),
    ('Trader.unobserved_reduction_quantity', 'asyncio.to_thread(journal.record_settlement)', 1, SIDECAR_S, SIDECAR),
    ('Trader.unobserved_reduction_quantity', 'asyncio.to_thread(journal.settle_reservations)', 1, SIDECAR_S, SIDECAR),
    ('Trader.settle_order_reservation', 'asyncio.to_thread(journal.record_settlement)', 1, SIDECAR_S, SIDECAR),
    ('Trader.execution_snapshot', 'asyncio.to_thread(self.server_order_journal)', 1, SIDECAR_S, SIDECAR),
    ('Trader.execution_snapshot', 'asyncio.to_thread(journal.get)', 1, SIDECAR_S, SIDECAR),
    # the submission audit: the sidecar's busy wait, then AUDIT_TIMEOUT_S for its delivery
    ('TradeExecutioner._log_event', 'asyncio.to_thread(record)', 1, SIDECAR_S + 5.0, HERE),
    # ---- market data: bounded inside the adapter only
    ('Trader._place_order_simple', 'self.client.get_snapshot()', 1, SNAPSHOT_S, ADAPTER),
    ('Trader._marketable_price', 'self.client.get_snapshot()', 1, SNAPSHOT_S, ADAPTER),
    ('Trader._tier_notional', 'self.client.get_snapshot()', 1, SNAPSHOT_S, ADAPTER),
    # ---- no bound
    # a refusal's RISK_GATE_REJECTED row: DuckDB in a worker thread, no deadline
    ('TradeExecutioner._log_event', 'asyncio.to_thread(self.trader.event_store.append)', 1, None, NOTHING),
    # the audit mirror of an operator settlement: DuckDB again
    ('Trader._mirror_audit_event', 'asyncio.to_thread(store.append)', 1, None, NOTHING),
    # the hand-off itself: the adapter returns once ib_async has the order
    ('TradeExecutioner.subscribe_place_order_direct', 'self.trader.client.subscribe_place_order()', 1, None, NOTHING),
    # removing the restore marker: a local file
    ('Trader.acknowledge_restore_marker', 'asyncio.to_thread(acknowledge_restore_marker)', 1, None, NOTHING),
    # ---- nothing to wait for
    # the coroutines of Trader.reserve_broker_order(...) and Trader.unreserve_broker_order(...)
    ('TradeExecutioner.subscribe_place_order_direct', 'reservation', 1, 0.0, INSIDE),
    ('TradeExecutioner.subscribe_place_order_direct', 'released', 1, 0.0, INSIDE),
    # the method handed to _run_order_intent, and the rx.of / rx.throw it returned
    ('Trader._run_order_intent', 'call()', 3, 0.0, INSIDE),
    ('Trader._run_order_intent', 'observable.pipe()', 1, 0.0, INSIDE),
    # its own inner function, whose awaits are counted with it
    ('Trader._place_expressive_order', '_place_and_wait()', 8, 0.0, INSIDE),
    ('Trader._place_order_simple', 'reduce_obs.pipe()', 1, 0.0, INSIDE),
    ('Trader._place_order_simple', 'open_obs.pipe()', 1, 0.0, INSIDE),
    # an asyncio.Event the observer sets on subscribe
    ('Trader._place_standalone_order', 'task.wait()', 1, 0.0, INSIDE),
]


def _pinned():
    return Counter({(function, wait): count for function, wait, count, _seconds, _who in CENSUS})


def test_no_wait_under_the_order_lock_is_missing_from_the_census():
    found, _scope = _awaits_under_the_lock()
    unknown = found - _pinned()
    assert not unknown, (
        'a wait has appeared under the account order lock that the census does not know. State what '
        'bounds it before adding it to CENSUS - every order of the account, exits included, queues '
        f'behind it: {sorted(unknown.items())}')


def test_the_census_lists_nothing_that_is_no_longer_there():
    """The list only shrinks, and it does shrink: an entry whose wait is gone
    is removed, so that the wait cannot come back unnoticed.

    An entry also goes stale when the call is still made and only its
    ``await asyncio.to_thread(...)`` is gone. That is not the list shrinking:
    the call has moved ONTO the event loop, where it blocks everything."""
    found, _scope = _awaits_under_the_lock()
    stale = _pinned() - found
    assert not stale, (
        f'the code no longer awaits these under the order lock: {sorted(stale.items())}. If the wait itself is '
        'gone, remove the entry from CENSUS. If the call is still made WITHOUT `await asyncio.to_thread(...)`, '
        'do not: it now runs on the event-loop thread, which stands still for as long as the store takes '
        '(tests/test_no_storage_on_event_loop.py names the call)')


def test_the_census_is_reading_the_placement_path():
    """Guards the reader, not the code: an extractor that silently found nothing
    would make the two tests above pass for ever."""
    _found, scope = _awaits_under_the_lock()
    reached = {f'{cls}.{name}' for cls, name in scope}
    assert {'Trader._run_order_intent', 'Trader._place_expressive_order', 'Trader._place_order_simple',
            'Trader._place_standalone_order', 'Trader._resize_position', 'Trader.margin_checks',
            'Trader.reserve_broker_order', 'TradeExecutioner.place_order',
            'TradeExecutioner.subscribe_place_order_direct', 'TradeExecutioner._coordinate_reduction',
            'TradeExecutioner._log_event'} <= reached


@pytest.mark.parametrize('function, wait, _count, seconds, _who', [
    pytest.param(*row, id=f'{row[0].split(".")[1]} #{number}')
    for number, row in enumerate(row for row in CENSUS if row[4] == HERE and 'timeout=' in row[1])])
def test_a_timer_of_this_path_is_as_long_as_the_census_says(function, wait, _count, seconds, _who):
    """The timeout expression of the await, evaluated against the real class."""
    owner = _CLASSES[function.split('.')[0]][0]
    expression = wait[wait.index('timeout=') + len('timeout='):-1]
    assert eval(expression, {'self': owner, 'getattr': getattr}) == seconds     # noqa: S307 - our own source


def test_the_other_bounds_the_census_states_are_the_real_ones(tmp_path):
    assert TradeExecutioner.CANCEL_WAIT_TIMEOUT_S == 8.0          # what the 0.05 s poll runs inside
    assert TradeExecutioner.AUDIT_TIMEOUT_S == 5.0                # the delivery half of the submission audit
    journal = ExecutionJournal(str(tmp_path / 'sidecar.duckdb'))
    try:
        assert journal._connection.execute('PRAGMA busy_timeout').fetchone()[0] == SIDECAR_S * 1000
    finally:
        journal.close()
    single_flight_bounds = [row for row in CENSUS if row[1].startswith('single_flight(')]
    assert all(row[1].endswith(f', {row[3]})') for row in single_flight_bounds) and single_flight_bounds


# =========================================================================== 2. each timer at its maximum

def _pending_forever(trader):
    """A broker that takes the order and never says another word about it."""
    async def place(contract, order):
        order.orderId = len(trader.placed) + 1
        trade = Trade(contract, order, OrderStatus(orderId=order.orderId, status='PendingSubmit'))
        trader.placed.append(trade)
        trader.order_tracker.on_trade(trade)
        return rx.of(trade)

    trader.client.subscribe_place_order.side_effect = place


def _no_receipt(trader):
    """A broker hand-off whose receipt never arrives."""
    place = trader.client.subscribe_place_order.side_effect

    async def lost(contract, order):
        await place(contract, order)
        return rx.never()

    trader.client.subscribe_place_order.side_effect = lost


def _direct(trader, contract, action, quantity):
    return TraderServiceApi(trader).place_order_simple(contract, action, None, quantity, None, market_order=True)


def _approve_path(trader, contract, action, quantity):
    return trader.place_expressive_order(contract, action, quantity, {'order_type': 'MARKET'})


@pytest.mark.parametrize('place', [_direct, _approve_path], ids=['direct path', 'approve path'])
def test_a_receipt_that_never_arrives_is_unknown_after_exactly_eight_seconds(place):
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            _no_receipt(trader)
            result = await named('close', place(trader, SHORT, 'BUY', 40))
            assert trader.lock.held_for('close') == TradeExecutioner.RECEIPT_TIMEOUT_S == 8.0
            assert not result.is_success() and 'UNKNOWN: broker submission did not return a receipt' in result.error
            assert len(trader.placed) == 1, 'the broker has the order: UNKNOWN is the only honest answer'
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('place', [_direct, _approve_path], ids=['direct path', 'approve path'])
def test_a_cancel_that_is_never_confirmed_is_unknown_after_exactly_eight_seconds(place, monkeypatch):
    """The exit's own working stop has to be gone before the exit may be sent."""
    async def main(loop):
        use_virtual_monotonic(monkeypatch, loop, executioner_module)
        trader = book_trader(BOOK)
        try:
            stop = await trader.place_standalone_order(LONG, 'SELL', 100, 'STP', aux_price=8.0)
            assert stop.is_success(), stop.error
            trader.client.ib.cancelOrder.side_effect = lambda order: None       # asked, never confirmed
            result = await named('close', place(trader, LONG, 'SELL', 100))
            assert trader.lock.held_for('close') == pytest.approx(TradeExecutioner.CANCEL_WAIT_TIMEOUT_S, abs=0.051)
            assert not result.is_success()
            assert 'UNKNOWN: competing reduction cancellation not confirmed' in result.error
            assert [t.order.orderType for t in trader.placed] == ['STP'], 'the close must not be sent beside the stop'
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_an_order_the_broker_never_acknowledges_is_reported_placed_after_exactly_eight_seconds():
    """The approve path waits for IB's verdict; silence is not a rejection."""
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            _pending_forever(trader)
            result = await named('close', _approve_path(trader, LONG, 'SELL', 60))
            assert trader.lock.held_for('close') == 8.0
            assert result.is_success(), result.error
            assert len(trader.placed) == 1
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_a_protective_order_the_broker_never_acknowledges_is_reported_placed_after_exactly_four_seconds(
        monkeypatch):
    async def main(loop):
        use_virtual_monotonic(monkeypatch, loop, order_acceptance)
        trader = book_trader(BOOK)
        try:
            _pending_forever(trader)
            result = await named('protect', trader.place_standalone_order(SHORT, 'BUY', 40, 'STP', aux_price=14.0))
            assert trader.lock.held_for('protect') == pytest.approx(4.0, abs=0.051)
            assert result.is_success(), result.error
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('place', [_direct, _approve_path], ids=['direct path', 'approve path'])
def test_a_margin_preview_that_never_answers_refuses_the_open_after_exactly_ten_seconds(place):
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            trader.check_order_margin = Trader.check_order_margin.__get__(trader)       # the real one

            async def never(contract, order):
                await asyncio.Event().wait()

            trader.client.ib.whatIfOrderAsync = never
            result = await named('open', place(trader, UNHELD, 'BUY', 40))
            assert trader.lock.held_for('open') == Trader.WHATIF_TIMEOUT_S == 10.0
            assert not result.is_success() and trader.sent == []
            assert 'no margin reply within 10s' in str(result.error)
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# =========================================================================== 3. a healthy placement

_ORDERS = [
    pytest.param(LONG, 'SELL', 60, [('SELL', 60.0, 100)], id='reduce the long'),
    pytest.param(SHORT, 'BUY', 40, [('BUY', 40.0, 200)], id='cover the short'),
    pytest.param(CALLS, 'SELL', 2, [('SELL', 2.0, 500)], id='sell 2 of 3 calls'),
    pytest.param(UNHELD, 'BUY', 40, [('BUY', 40.0, 300)], id='open'),
    pytest.param(FOREIGN, 'BUY', 40, [('BUY', 40.0, 400)], id='open in another currency'),
    pytest.param(CALLS, 'BUY', 2, [('BUY', 2.0, 500)], id='buy 2 more calls'),
    pytest.param(LONG, 'SELL', 130, [('SELL', 100.0, 100), ('SELL', 30.0, 100)], id='sell through zero'),
    pytest.param(SHORT, 'BUY', 55, [('BUY', 40.0, 200), ('BUY', 15.0, 200)], id='buy through zero'),
]


@pytest.mark.parametrize('contract, action, quantity, expected', _ORDERS)
@pytest.mark.parametrize('place', [_direct, _approve_path], ids=['direct path', 'approve path'])
@pytest.mark.parametrize('durable', [False, True], ids=['no journal', 'durable intent'])
def test_a_healthy_placement_spends_no_time_under_the_lock(tmp_path, durable, place, contract, action,
                                                          quantity, expected):
    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path if durable else None)
        try:
            result = await named('order', place(trader, contract, action, quantity))
            assert result.is_success(), result.error
            assert [(a, q, c) for a, q, c, _when in trader.sent] == expected
            assert trader.lock.held_for('order') == 0.0
            assert loop.time() == 0.0, 'a timer ran on a placement in which nothing was slow'
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# =========================================================================== owner decision 20

def test_the_waits_no_one_bounds_today():
    """Named, so that the list is read: these four hold the lock for as long
    as the thing they wait for takes."""
    unbounded = sorted((function, wait) for function, wait, _count, seconds, _who in CENSUS if seconds is None)
    assert unbounded == [
        ('TradeExecutioner._log_event', 'asyncio.to_thread(self.trader.event_store.append)'),
        ('TradeExecutioner.subscribe_place_order_direct', 'self.trader.client.subscribe_place_order()'),
        ('Trader._mirror_audit_event', 'asyncio.to_thread(store.append)'),
        ('Trader.acknowledge_restore_marker', 'asyncio.to_thread(acknowledge_restore_marker)'),
    ]
    elsewhere = sorted({function for function, _wait, _count, _seconds, who in CENSUS if who == ADAPTER})
    assert elsewhere == ['Trader._marketable_price', 'Trader._place_order_simple', 'Trader._tier_notional']


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'decision needed: 20 - time under the account order lock has no bound the server enforces: four '
    'waits have none at all (a refusal\'s audit row in DuckDB among them) and three quote waits are '
    'bounded only inside the market-data adapter (15.0 s, 4.1 / 6.1 s with a partial quote)'))
def test_every_wait_under_the_order_lock_has_a_bound_this_path_enforces():
    not_bounded_here = [(function, wait) for function, wait, _count, seconds, who in CENSUS
                        if seconds is None or who == ADAPTER]
    assert not_bounded_here == []
