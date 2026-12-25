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

The census counts awaits as they are written, and a wait that is written once
can be made three times: a retry loop around the quote request leaves every
row of the list as it was and turns its 15 s into 45. So, beside it (1b): the
awaits under the lock that sit inside a loop are a list of their own, with what
bounds the repetition, and it only shrinks too; no function of the census is
wrapped in a decorator the census cannot read; and the functions under the
lock that can reach THEMSELVES - a wait made again by a function that calls
itself is neither a loop nor a new wait - are a list as well, with what ends
the recursion.
And (2b): each of the three places a quote is asked from, driven through the
real Trader to the 17 s the census states - one request for the order, made
before it takes the lock (the owner's decision 16a), which is held for none
of it.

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
from ib_async import Order, OrderStatus, Trade

from order_lock_harness import (CALLS, FOREIGN, LONG, SHORT, UNHELD, book_trader, close_trader, named,
                                run_on_virtual_clock, use_virtual_monotonic)
from order_lock_harness import Quotes
from trader.data.execution_journal import ExecutionJournal
from trader.listeners import ibreactive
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
    # the all-clients open-order re-read an exit makes before it is deferred or cut down behind an
    # order this client did not place (owner decision 12, D37): one per pass, and only in such a pass
    ('TradeExecutioner._reread_other_clients_orders',
     'asyncio.wait_for(reread, timeout=self.OPEN_ORDER_REREAD_TIMEOUT_S)', 1, 4.0, HERE),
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
    # IB's verdict on a direct order (`mmr close`, `mmr sell`), waited for ONLY when its placement
    # cancelled one of the caller's own working exits: a rejection puts them back (owner decision 4,
    # and the answer of 2026-12-15 about this door: "Wait for IB's verdict ... at most 4 s"; D57).
    # A direct order that cancelled nothing never reaches the wait (section 3, and
    # tests/test_direct_close_waits_for_the_verdict.py).
    ('Trader._rejected_after_displacing',
     "await_acceptance(timeout=getattr(self, 'ACCEPTANCE_TIMEOUT_S', 4.0))", 1, 4.0, HERE),
    ('Trader.check_order_margin',
     'asyncio.wait_for(self.client.ib.whatIfOrderAsync, timeout=self.WHATIF_TIMEOUT_S)', 1, 10.0, HERE),
    # IB is asked in what unit an instrument is quoted (Cluster L, 2026-12-23): PRICE_UNIT_WAIT_S, once per
    # instrument and process. On this list because Trader._tier_notional, which can run under the lock, calls
    # it - and only where this task does NOT hold the lock: under it nothing is asked
    # (tests/test_prices_in_hundredths.py holds the lock's owner beside every question).
    ('Trader._learn_the_price_unit', 'contract_details_within()', 1, 2.0, HERE),
    # IB's last price of a currency's pair with the dollar, for an opening in a currency the account states no rate for
    # (the owner, 2026-12-25): PairPrices.WAIT_S. As the line above: only where this task does NOT hold the lock
    # (tests/test_an_opening_in_a_currency_not_held.py holds the lock's owner beside every question).
    ('Trader._tier_notional', 'self._pair_prices().ask()', 1, 4.0, HERE),
    # the gate's order history, read in the gate's worker thread (owner decision 16a, D43): each
    # read is given RiskGate.HISTORY_READ_DEADLINE_S, and an opening makes at most two - the hour's
    # submissions, and the day's turnover when a cap is on. One row per order path.
    ('TradeExecutioner.place_order', 'gate.evaluate_off_loop()', 1, 2 * 2.0, HERE),
    ('Trader._place_expressive_order', 'self.risk_gate.evaluate_off_loop()', 1, 2 * 2.0, HERE),
    # ---- the sidecar, in a worker thread
    ('Trader._run_order_intent', 'asyncio.to_thread(self.server_order_journal)', 1, SIDECAR_S, SIDECAR),
    # (one more claim and one more finish than a first request makes: the two writes that claim
    # again the id of an EXIT refused while a connection's setup was owed, at the repeat of that
    # id and nowhere else - owner decision 17a, D07b. The same store, the same busy wait.)
    ('Trader._run_order_intent', 'asyncio.to_thread(journal.claim)', 2, SIDECAR_S, SIDECAR),
    ('Trader._run_order_intent', 'asyncio.to_thread(journal.get)', 3, SIDECAR_S, SIDECAR),
    ('Trader._run_order_intent', 'asyncio.to_thread(journal.finish)', 3, SIDECAR_S, SIDECAR),
    ('Trader._floor_order_ids', 'asyncio.to_thread(self.server_order_journal)', 1, SIDECAR_S, SIDECAR),
    ('Trader._floor_order_ids', 'asyncio.to_thread(journal.max_order_id)', 1, SIDECAR_S, SIDECAR),
    ('Trader._load_reservations', 'asyncio.to_thread(self.server_order_journal)', 1, SIDECAR_S, SIDECAR),
    ('Trader._load_reservations', 'asyncio.to_thread(journal.list_reservations)', 1, SIDECAR_S, SIDECAR),
    ('Trader._load_reservations', 'asyncio.to_thread(journal.reservations)', 1, SIDECAR_S, SIDECAR),
    # the record of a settlement the operator made while the journal was down (decision 17b)
    ('Trader._load_reservations', 'asyncio.to_thread(journal.record_settlement)', 1, SIDECAR_S, SIDECAR),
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
    # ---- market data: bounded inside the adapter only. ONE reader since the owner's decision 16a (D41):
    # the direct path, the marketable price and the approver tier's notional used to ask the adapter
    # themselves, one row each. An order's quote is now read BEFORE the lock and handed on; this row is
    # the request the reader still makes under it, for an opening part that arose there (the position
    # moved while the order queued), and nothing bounds it here.
    ('Trader._quote_for_order', 'self.client.get_snapshot()', 1, SNAPSHOT_S, ADAPTER),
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
    # the coroutine of Trader.prepare_broker_order(...): the refusals of reserve_broker_order that
    # write nothing, asked before coordination's first cancel as well (owner decision 4). Its one
    # wait is Trader._floor_order_ids, whose rows are above: no wait was added, one is made earlier
    ('TradeExecutioner._coordinate_reduction', 'prepared', 1, 0.0, INSIDE),
    # the coroutines of Trader.reserve_broker_order(...) and Trader.unreserve_broker_order(...)
    ('TradeExecutioner.subscribe_place_order_direct', 'reservation', 1, 0.0, INSIDE),
    ('TradeExecutioner.subscribe_place_order_direct', 'released', 1, 0.0, INSIDE),
    # the method handed to _run_order_intent, and the rx.of / rx.throw it returned
    ('Trader._run_order_intent', 'call()', 3, 0.0, INSIDE),
    ('Trader._run_order_intent', 'observable.pipe()', 1, 0.0, INSIDE),
    # its own inner function (the two writes named above are its awaits, counted with the wrapper)
    ('Trader._run_order_intent', 'reopened_for_an_exit()', 1, 0.0, INSIDE),
    # its own inner function, whose awaits are counted with it
    ('Trader._place_expressive_order', '_place_and_wait()', 8, 0.0, INSIDE),
    ('Trader._place_order_simple', 'reduce_obs.pipe()', 1, 0.0, INSIDE),
    ('Trader._place_order_simple', 'open_obs.pipe()', 1, 0.0, INSIDE),
    # the receipt of a direct order that cancelled one of the caller's exits, taken where its
    # verdict is then waited for (the row of Trader._rejected_after_displacing above)
    ('Trader._place_order_simple', 'placed.pipe()', 1, 0.0, INSIDE),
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


def test_the_bound_the_census_states_for_a_quote_is_read_off_the_adapter():
    """17 s is not a number of this path: it is the adapter's hard wait for a
    first tick plus the grace it then gives the previous close - and it is
    stated here in the adapter's own constants, so that a wait changed there
    is a census row out of date here.

    It is those two timers and not quite a bound: the adapter pauses 0.1 s
    before it returns, so one request can take up to (not including) 17.1 s.
    That the real adapter takes exactly these sums, and no request longer, is
    ``tests/test_snapshot_waits_bounds.py``; the request 2b drives is a first
    tick 0.1 s before the hard wait is over, which makes 17.0 with the pause."""
    assert SNAPSHOT_S == ibreactive.HARD_WAIT + ibreactive.EXTRAS_GRACE
    assert Quotes.LATE_FIRST_TICK_S == SNAPSHOT_S, 'the request 2b drives takes what the census states for a quote'
    assert {row[3] for row in CENSUS if row[4] == ADAPTER} == {SNAPSHOT_S}


# =========================================================================== 1b. a wait that can repeat
#
# The census reduces each await to what it waits for and counts the NODES. It
# cannot see how often a node is awaited: put the one quote request of a direct
# order inside ``for attempt in range(3)`` and every row above is still true,
# while a silent stream now holds the lock 45 s instead of 15. An await inside
# a for / while (or a comprehension) is a wait that can be made more than once
# per placement, so each of them is on a list of its own, with what bounds the
# repetition. Unlike the census this list includes awaits of other functions
# of the census: a loop around a call repeats every wait inside the call.

_REPEATS = (ast.For, ast.AsyncFor, ast.While, ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)


def _loops_around_each_await(statement):
    """{id(await node): the loops of its own function that it sits inside}.

    The iterable of a ``for`` and the ``else`` of a loop are evaluated once:
    they are not inside it. A nested function is a new beginning - what a loop
    repeats is the CALL of it, which is an await of its own."""
    inside = {}

    def walk(node, loops):
        if isinstance(node, ast.Await):
            inside[id(node)] = loops
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            loops = ()
        for field, value in ast.iter_fields(node):
            for child in (value if isinstance(value, list) else [value]):
                if not isinstance(child, ast.AST):
                    continue
                once = field == 'orelse' or (field == 'iter' and isinstance(node, (ast.For, ast.AsyncFor)))
                walk(child, loops + (node,) if isinstance(node, _REPEATS) and not once else loops)

    walk(statement, ())
    return inside


def _awaits_that_can_repeat():
    """Counter of (function, what it waits for) for every await under the lock inside a loop."""
    found = Counter()
    for (cls, name), statements in _lock_scope().items():
        for statement in statements:
            loops = _loops_around_each_await(statement)
            for node in ast.walk(statement):
                if isinstance(node, ast.Await) and loops[id(node)]:
                    found[(f'{cls}.{name}', _what_it_waits_for(node.value))] += 1
    return found


#: (function, what it waits for, how many, what bounds the repetition). This list only shrinks.
REPEATED = [
    # the poll for a cancel's confirmation: 8 s for EACH working exit of the same owner on the instrument
    ('TradeExecutioner._coordinate_reduction', 'asyncio.sleep(0.05)', 1,
     'CANCEL_WAIT_TIMEOUT_S per working order of the exit\'s own owner class'),
    # putting back the exits a failed placement had cancelled: one order, one receipt, one verdict for each
    ('Trader._restore_displaced', 'self.executioner.subscribe_place_order_direct()', 1, 'once per displaced exit'),
    ('Trader._restore_displaced', 'asyncio.wait_for(obs.pipe, timeout=8.0)', 1, 'once per displaced exit'),
    ('Trader._restore_displaced', "await_acceptance(timeout=getattr(self, 'ACCEPTANCE_TIMEOUT_S', 4.0))", 1,
     'once per displaced exit'),
    # the record of a reservation IB never acknowledged: one sidecar write for each that is settled
    ('Trader.unobserved_reduction_quantity', 'asyncio.to_thread(journal.record_settlement)', 1,
     'once per phantom reservation'),
    # the record of a settlement the operator made while the journal was down: one sidecar write for each
    # that this process still holds in memory, on every reservation read until it is written
    ('Trader._load_reservations', 'asyncio.to_thread(journal.record_settlement)', 1,
     'once per operator settlement taken in memory and not yet in the journal'),
]


def _pinned_repeats():
    return Counter({(function, wait): count for function, wait, count, _bound in REPEATED})


def test_no_wait_under_the_order_lock_sits_inside_a_loop_that_is_not_on_the_list():
    new = _awaits_that_can_repeat() - _pinned_repeats()
    assert not new, (
        'a wait under the account order lock now sits inside a loop: it can be made more than once per '
        'placement, and the bound the census states for it is the bound of ONE of them. State what bounds '
        f'the repetition before adding it to REPEATED: {sorted(new.items())}')


def test_the_list_of_waits_that_can_repeat_lists_nothing_that_is_no_longer_in_a_loop():
    stale = _pinned_repeats() - _awaits_that_can_repeat()
    assert not stale, f'no longer awaited inside a loop under the order lock - remove from REPEATED: {sorted(stale)}'


def test_every_wait_that_can_repeat_says_what_bounds_the_repetition():
    """... and none of them is a request for market data: a quote is asked for
    once per row of the census (2b drives each row and counts the requests)."""
    assert all(bound.strip() for _function, _wait, _count, bound in REPEATED)
    assert len(_pinned_repeats()) == len(REPEATED), 'a wait is listed twice'
    assert not [row for row in REPEATED if 'get_snapshot' in row[1]]


_SHAPES_OF_A_RETRY = '''
async def place(self, contract, contracts, legs, done):
    for attempt in range(3):
        try:
            tick = await self.client.get_snapshot(contract)
            break
        except Exception:
            continue
    while not done:
        await asyncio.sleep(0.05)
    quotes = [await self.client.get_snapshot(each) for each in contracts]
    for row in await self.rows():
        pass
    else:
        await self.after_the_loop()
    async def inner():
        await self.inside_a_function_of_its_own()
    for leg in legs:
        async def place_leg():
            await self.defined_in_a_loop_and_not_called_by_it()
        await place_leg()
    await self.plain()
'''


def test_the_reader_of_loops_sees_the_shapes_a_retry_takes():
    """Guards the reader, not the code: a reader that marked nothing would make
    the three tests above pass for ever."""
    function, = ast.parse(_SHAPES_OF_A_RETRY).body
    repeated, once = Counter(), Counter()
    for statement in function.body:
        loops = _loops_around_each_await(statement)
        for node in ast.walk(statement):
            if isinstance(node, ast.Await):
                (repeated if loops[id(node)] else once)[ast.unparse(node.value.func)] += 1
    assert repeated == {'self.client.get_snapshot': 2, 'asyncio.sleep': 1, 'place_leg': 1}
    assert once == {'self.rows': 1, 'self.after_the_loop': 1, 'self.inside_a_function_of_its_own': 1,
                    'self.defined_in_a_loop_and_not_called_by_it': 1, 'self.plain': 1}


def test_no_function_under_the_order_lock_is_wrapped_in_a_decorator_the_census_cannot_read():
    """The other way a wait is made again with no loop in sight: a retry
    decorator around the function that makes it (``backoff`` is a dependency
    of this project). ``log_method`` logs the call and makes it once."""
    _found, scope = _awaits_under_the_lock()
    decorators = {ast.unparse(decorator) for cls, name in scope for decorator in _METHODS[cls][name].decorator_list}
    assert decorators <= {'staticmethod', 'classmethod', 'log_method'}, (
        f'a function that can run under the account order lock is wrapped in {sorted(decorators)}: say what the '
        'new decorator does to the waits inside it before allowing it here')
    assert 'log_method' in decorators, 'the reader of decorators is not seeing the placement path'


# And the third way, with neither a loop nor a decorator in sight: a function
# that calls ITSELF when what it waited for did not come - directly, or by way
# of another function of the census. To the census that is an await of a
# function of the census, which "has no time of its own"; to the reader of
# loops it is no loop. The one quote request of an order sized from an amount,
# asked again by ``return await self._place_order_simple(...)``, left every
# list above as it was and held the lock 45 s on a silent stream. So the
# functions under the lock that can reach themselves are a list as well, with
# what ends the recursion - and it only shrinks.

def _references_under_the_lock():
    """{function: the functions of the census it refers to}. A reference is a
    call, or a method handed on to be called (``_run_order_intent`` is given
    the function that places the order)."""
    scope = _lock_scope()
    refers = {}
    for (cls, name), statements in scope.items():
        targets = {_method_referred_to(node, cls) for statement in statements for node in ast.walk(statement)}
        refers[f'{cls}.{name}'] = {f'{target[0]}.{target[1]}' for target in targets if target in scope}
    return refers


def _circles(refers):
    """The groups of functions that can reach themselves through ``refers``: a
    function that refers to itself, or several that refer to each other in a
    ring. Each group as a sorted tuple."""
    def reached_from(start):
        seen, pending = set(), list(refers.get(start, ()))
        while pending:
            function = pending.pop()
            if function not in seen:
                seen.add(function)
                pending.extend(refers.get(function, ()))
        return seen

    reach = {function: reached_from(function) for function in refers}
    return sorted({tuple(sorted(other for other in reached if function in reach.get(other, ())))
                   for function, reached in reach.items() if function in reached})


#: (the functions of the circle, what ends the recursion). This list only shrinks.
CIRCLES = [
    # an order through zero on the approve path is placed as its two halves, each by the function that
    # was asked for the whole
    (('Trader._place_expressive_order', 'Trader._place_flip_split', 'Trader.place_expressive_order'),
     'one level deep: neither half crosses zero again - the reducing half is the position itself, and the '
     'opening half carries force_open, which skips the split'),
]


def test_no_function_under_the_order_lock_can_reach_itself_that_is_not_on_the_list():
    new = set(_circles(_references_under_the_lock())) - {circle for circle, _ends in CIRCLES}
    assert not new, (
        'a function that can run under the account order lock can now reach itself: every wait inside it can '
        'be made again for the same placement, and the bound the census states for it is the bound of ONE '
        f'of them. State what ends the recursion before adding it to CIRCLES: {sorted(new)}')


def test_the_list_of_circles_lists_none_that_is_no_longer_there():
    stale = {circle for circle, _ends in CIRCLES} - set(_circles(_references_under_the_lock()))
    assert not stale, f'these no longer reach themselves under the order lock - remove from CIRCLES: {sorted(stale)}'


def test_every_circle_says_what_ends_it_and_none_of_them_asks_market_data():
    """A quote is asked for once per row of the census: the one function
    that asks (three until D41 gave the path one reader) is in no circle."""
    assert all(ends.strip() for _circle, ends in CIRCLES)
    ask_market_data = {function for function, wait, _count, _seconds, _who in CENSUS if 'get_snapshot' in wait}
    assert ask_market_data == {'Trader._quote_for_order'}
    in_a_circle = {function for circle, _ends in CIRCLES for function in circle}
    assert not ask_market_data & in_a_circle


def test_the_reader_of_circles_sees_a_function_that_calls_itself():
    """Guards the reader, not the code: a reader that found nothing would make
    the three tests above pass for ever."""
    assert _circles({'a': {'a'}, 'b': set()}) == [('a',)]
    assert _circles({'a': {'b'}, 'b': {'c'}, 'c': {'a'}, 'd': {'a'}, 'e': set()}) == [('a', 'b', 'c')]
    assert _circles({'a': {'b'}, 'b': {'c'}, 'c': set()}) == []
    assert _circles({'a': {'a', 'b'}, 'b': {'b'}}) == [('a',), ('b',)]
    # ... and a call of a function to itself is a reference this file reads off the source, whichever
    # of the two classes it is written in and however the function is reached
    asks_again = ast.parse('async def _place_order_simple(self, attempt=0):\n'
                           '    return await self._place_order_simple(attempt + 1)\n').body[0]
    assert {_method_referred_to(node, 'Trader') for node in ast.walk(asks_again)} - {None} == {
        ('Trader', '_place_order_simple')}
    by_way_of_the_other_class = ast.parse('async def place_order(self):\n'
                                          '    return await self.trader._place_order_simple()\n').body[0]
    assert {_method_referred_to(node, 'TradeExecutioner') for node in ast.walk(by_way_of_the_other_class)} - {
        None} == {('Trader', '_place_order_simple')}
    refers = _references_under_the_lock()
    assert 'TradeExecutioner.place_order' in refers['Trader._place_order_simple'], (
        'the reader of references is not seeing the placement path')
    assert 'Trader._place_expressive_order' in refers['Trader.place_expressive_order'], (
        'a function handed on to be called is a reference too')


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


@pytest.mark.parametrize('place', [_direct, _approve_path], ids=['direct path', 'approve path'])
def test_an_all_clients_reread_that_is_never_answered_holds_the_lock_exactly_four_seconds(place):
    """An exit that does not fit behind an order this client did not place
    reads every client's open orders again before it is deferred (owner
    decision 12). IB never answers: the read is given up after its four
    seconds, the exit is judged on the view there was - DEFERRED, as it
    always was - and its answer says that the re-read did not complete."""
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            trader.trading_runtime_ib_client_id = 7
            theirs = Trade(LONG, Order(orderId=41, clientId=9, permId=9041, action='SELL', totalQuantity=100,
                                       orderType='LMT', lmtPrice=20.0, account=trader.ib_account,
                                       orderRef='orb_theirs'),
                           OrderStatus(orderId=41, status='Submitted', filled=0, remaining=100))
            trader.client.ib.openTrades = lambda: [theirs]
            asked = []

            async def never_answered():
                asked.append(loop.time())
                await asyncio.Event().wait()

            trader.client.ib.reqAllOpenOrdersAsync = never_answered
            result = await named('close', place(trader, LONG, 'SELL', 100))
            assert trader.lock.held_for('close') == TradeExecutioner.OPEN_ORDER_REREAD_TIMEOUT_S == 4.0
            assert not result.is_success() and 'DEFERRED' in result.error
            assert 'the open-order re-read did not complete; orders that have ended may still be counted' in result.error
            assert len(asked) == 1 and trader.sent == [] and not trader.client.ib.cancelOrder.called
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


# =========================================================================== 2b. each quote wait, once
#
# Three functions ask for a quote on an order's path - the direct path, the
# marketable price, the approver tier's notional - and what bounds the wait is
# in the adapter: a silent request ends in an error after 15 s, and one whose
# first tick comes just before that takes the 17 s the census states (2 s more
# for a previous close that does not come). Here each is driven to both
# through the real Trader - and what is counted is the REQUESTS: ONE for the
# order, whichever of the three ask.
#
# Revised with the owner's decision 16a (2026-12-13, "an opening's quote read
# before the lock"; D41): the request is made before the order takes the
# account order lock, which is held for 0 s of it. Until then it was made
# under the lock, once by each function that asked, and the lock was held for
# all of them.
# (A pure exit on the direct path is tests/test_exit_quote_wait.py; so is an
# order sized from an amount. The orders below all state their quantity. The
# wait that IS still made under the lock - an opening part that arose there -
# is tests/test_quote_before_the_lock.py.)

def _market_data(kind, *contracts):
    quotes = Quotes()
    for contract in BOOK:
        quotes.full(contract)
    for contract in contracts:
        getattr(quotes, kind)(contract)
    return quotes


def _limit(place, trader, contract, action, quantity, price):
    if place is _direct:
        return TraderServiceApi(trader).place_order_simple(contract, action, None, quantity, price, market_order=False)
    return trader.place_expressive_order(contract, action, quantity, {'order_type': 'LIMIT', 'limit_price': price})


#: (the order, its instrument, the census rows that ask market data on its path)
_OPENS_THAT_NEED_A_QUOTE = [
    # the direct path asks before it knows what the order is ...
    pytest.param(_direct, lambda trader: _direct(trader, UNHELD, 'BUY', 40), UNHELD,
                 ['Trader._place_order_simple'], id='direct path: a market order'),
    pytest.param(_direct, lambda trader: _direct(trader, FOREIGN, 'BUY', 40), FOREIGN,
                 ['Trader._place_order_simple'], id='direct path: a market order in another currency'),
    # ... the approve path only for an order that is valued off the live price
    pytest.param(_approve_path, lambda trader: _approve_path(trader, UNHELD, 'BUY', 40), UNHELD,
                 ['Trader._marketable_price'], id='approve path: a market order'),
    pytest.param(_approve_path, lambda trader: _approve_path(trader, CALLS, 'BUY', 2), CALLS,
                 ['Trader._marketable_price'], id='approve path: two more calls'),
    pytest.param(_approve_path, lambda trader: _limit(_approve_path, trader, UNHELD, 'SELL', 25, 101.5), UNHELD,
                 ['Trader._marketable_price'], id='approve path: a limit order to sell short'),
]


@pytest.mark.parametrize('_place, order, contract, rows', _OPENS_THAT_NEED_A_QUOTE)
def test_an_open_that_market_data_never_answers_is_refused_after_one_request_for_its_quote(
        _place, order, contract, rows):
    """Silent market data: the request ends in an error at 15.0 s. The open
    has no price to be valued at and is refused - when that ONE request is
    over, not when a second or a third is. (Decision 16a: and the account
    order lock is held for none of those 15.0 s.)"""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_market_data('silent', contract))
        try:
            result = await named('open', order(trader))
            assert not result.is_success() and trader.sent == []
            assert trader.quotes.asked == [(contract.conId, 0.0)], (
                f'{rows} is one wait for market data; it was asked {len(trader.quotes.asked)} times: '
                f'{trader.quotes.asked}')
            assert loop.time() == Quotes.SILENT_S == ibreactive.HARD_WAIT, 'refused when the one request was over'
            assert trader.lock.held_for('open') == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('_place, order, contract, rows', _OPENS_THAT_NEED_A_QUOTE)
def test_an_open_whose_quote_takes_the_seventeen_seconds_of_the_census_holds_the_lock_for_exactly_that(
        _place, order, contract, rows):
    """A first tick at the last moment - a last trade and nothing else - after
    17.0 s: what the census states for a quote, reached, and reached once.
    (Whether the open is then placed depends on what it needs of a quote; a
    market buy is valued at the last trade on the approve path and has no ask
    to be valued at on the direct path.)

    Decision 16a: the 17.0 s are spent BEFORE the order takes the account
    order lock, which is held for 0 s of them (the name of this test is the
    one it had when they were spent under it)."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_market_data('late_first_tick', contract))
        try:
            await named('open', order(trader))
            assert trader.quotes.asked == [(contract.conId, 0.0)]
            assert loop.time() == SNAPSHOT_S == 17.0
            assert trader.lock.held_for('open') == 0.0
            assert all(when == SNAPSHOT_S for *_order, when in trader.sent)
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('place, rows', [
    (_approve_path, ['Trader._tier_notional']),
    (_direct, ['Trader._place_order_simple', 'Trader._tier_notional']),
], ids=['approve path: the tier asks', 'direct path: the order asks, and then the tier'])
@pytest.mark.parametrize('kind, one_request', [('silent', 15.0), ('late_first_tick', 17.0)])
def test_the_approver_tier_asks_market_data_once_for_the_order_it_values(place, rows, kind, one_request):
    """``Trader._tier_notional``: reached by an open the gate could value
    without a quote - a limit order to buy - once the approver tier is on.

    Revised with the owner's decision 16a (D41). ONE request, on either path,
    made before the order takes the account order lock, which is held for 0 s
    of it: the tier values the order from the quote that was read for it
    before the lock. (Until then: one request on the approve path, and two on
    the direct path - the order asked, and then the tier - one after the
    other, with the lock held for both.)"""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_market_data(kind, UNHELD))
        trader.approver_required_above_usd = 1_000.0             # 40 at 101.00 is 4,040: above it, and no key
        try:
            result = await named('open', _limit(place, trader, UNHELD, 'BUY', 40, 101.0))
            assert not result.is_success() and trader.sent == []
            assert 'approver' in str(result.error), result.error
            asked = trader.quotes.asked
            assert asked == [(UNHELD.conId, 0.0)], (
                f'{rows}: ONE request for the order; market data was asked {len(asked)} times: {asked}')
            assert loop.time() == one_request, 'refused when the one request was over'
            assert trader.lock.held_for('open') == 0.0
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
    assert elsewhere == ['Trader._quote_for_order']


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'decision needed: 20 - time under the account order lock has no bound the server enforces: four '
    'waits have none at all (a refusal\'s audit row in DuckDB among them) and three quote waits are '
    'bounded only inside the market-data adapter (15.0 s, 4.1 / 6.1 s with a partial quote)'))
def test_every_wait_under_the_order_lock_has_a_bound_this_path_enforces():
    not_bounded_here = [(function, wait) for function, wait, _count, seconds, who in CENSUS
                        if seconds is None or who == ADAPTER]
    assert not_bounded_here == []
