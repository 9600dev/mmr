"""Which order statuses mean "working" and which mean "finished" - by everybody.

An order holds its shares until the broker says it is finished. MMR asks
"is this order still working?" in a dozen places (the open-order count behind
``max_open_orders``, reduction coordination, the acceptance verdict, the
execution journal, the executor's stop bookkeeping, ``to-market``, the
rebalancer) and each place answers from its own hand-written list of status
words. None was ever compared with ib_async, whose ``OrderStatus`` is where
the words come from; removing a word from most of them failed no test.

This file is the comparison:

* ``TestTheStatusesIbAsyncHas`` writes ib_async's own classification out and
  fails when the installed library disagrees (a new status, a moved one).
* ``TestEveryHandWrittenList`` finds every literal collection of status words
  in the source tree - two or more of them, whatever else the collection
  holds, or a single one alone - requires each to be in a catalogue that says
  what it means, and checks its members against ib_async's sets. A new
  hand-written list, or a word added to or dropped from an old one, fails
  here. (Not found: a status compared one at a time with ``==``, and a list
  built at run time.)
* The remaining classes drive the lists that decide something on the order
  path with every status there is: the book's open-order count, the working
  orders reduction coordination sees (on a real ``IB``, with a second
  instrument and a second account on the book), the trades the runtime still
  believes, and the executor's reading of the trader's order rows.

BUG-46: ``ValidationError`` and ``ApiUpdate`` - live orders, in ib_async's
``ActiveStates`` - were missing from every "working" list. The book's own list
gained them in 2026-12 (BUG-46, part b): it names exactly what ib_async calls
active or uncertain. The executor's two lists (BUG-151 / BUG-152) are one set
since owner decision 74 - ``trader/trading/order_status.ACTIVE``, ib_async's
active statuses and nothing else - and the reconciler's list, which nothing
read, is gone. Still pinned as a strict xfail: the book keys orders by order
id alone.
``tests/test_open_order_count_and_exits.py`` follows that count through the
real gate on both order paths - fifteen such orders refuse an opening order
and never an exit.
"""
import ast
import asyncio
import functools
import os
import pathlib
import string
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from hypothesis import given, settings, strategies as st
from ib_async import Order, OrderStatus, Stock, Trade
from ib_async.objects import TradeLogEntry

from ib_boundary_harness import OTHER_ACCOUNT, close_trader, real_ib, trader_on_real_ib
from review.test_review_order_contract import _stock
from trader.common.ib_compat import new_limit_order, new_stop_order
from trader.objects import UNSET_DOUBLE
from trader.strategy.auto_executor import AutoExecutor
from trader.trading.book import BookSubject
from trader.trading.executioner import TradeExecutioner
from trader.trading.trading_runtime import Trader

REPO = pathlib.Path(__file__).resolve().parent.parent
ACCOUNT = 'DU_REVIEW_FAKE'
OTHER = Stock('OTHER', 'SMART', 'USD', conId=200)

# ---------------------------------------------------------------------------
# ib_async's classification, written out.
# ---------------------------------------------------------------------------
ACTIVE = frozenset({'PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel',
                    'ValidationError', 'ApiUpdate'})
DONE = frozenset({'Filled', 'Cancelled', 'ApiCancelled', 'Inactive'})
UNCERTAIN = frozenset({'Disconnected'})
EVERY_STATUS = ACTIVE | DONE | UNCERTAIN
# What the executor's two "working" lists named until owner decision 74 (BUG-151 /
# BUG-152: not ValidationError, not ApiUpdate). The book's list named the same,
# with Disconnected, until BUG-46 (b) was fixed; it is ACTIVE | UNCERTAIN now.
WORKING_BEFORE = frozenset({'PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel'})

BUG_46_KEY = 'BUG-46: the book keys orders by order id alone, so orders of different clients collapse into one'

# Source-text tests are meaningless on mutmut's generated trampolines.
reads_source = pytest.mark.skipif('MUTANT_UNDER_TEST' in os.environ, reason='reads source text; not under mutmut')


class TestTheStatusesIbAsyncHas:
    def test_the_three_sets_above_are_ib_asyncs(self):
        assert ACTIVE == OrderStatus.ActiveStates
        assert DONE == OrderStatus.DoneStates
        assert UNCERTAIN == OrderStatus.UncertainStates

    def test_they_partition_every_status_word_the_library_defines(self):
        words = {value for name, value in vars(OrderStatus).items()
                 if isinstance(value, str) and name == value}
        assert words == EVERY_STATUS, 'ib_async added or dropped an order status: classify it here first'
        assert not ACTIVE & DONE and not ACTIVE & UNCERTAIN and not DONE & UNCERTAIN

    def test_ib_asyncs_own_readers_agree_with_them(self):
        for status in EVERY_STATUS:
            trade = Trade(_stock(), Order(), OrderStatus(status=status))
            assert trade.isActive() is (status in ACTIVE)
            assert trade.isDone() is (status in DONE)

    def test_the_session_lists_an_order_as_open_until_it_is_done(self):
        # Trader.working_trades starts from ib.openTrades(): this is the half
        # of "which orders are working" that ib_async carries.
        ib, gateway = real_ib()
        trade = ib.placeOrder(_stock(), new_stop_order('SELL', 10, 9.0, account=ACCOUNT, tif='GTC'))
        for status in sorted(EVERY_STATUS - DONE) + ['NotAStatusYet']:
            gateway.status(trade.order.orderId, status)
            assert trade.orderStatus.status == status and trade in ib.openTrades(), status
        for status in sorted(DONE):
            gateway.status(trade.order.orderId, status)
            assert trade not in ib.openTrades(), status


# ---------------------------------------------------------------------------
# Every hand-written list
# ---------------------------------------------------------------------------

# What a list may MEAN, and the members that meaning requires.
MEANINGS = {
    # the order is over: nothing more can execute
    'finished': DONE,
    # ... or it is a fill replayed with no order behind it
    'finished or unknown': DONE | {'Unknown'},
    # it ended without (necessarily) filling: rejected, cancelled, expired
    'dead': DONE - {'Filled'},
    # it ended by filling
    'filled': frozenset({'Filled'}),
    # the broker has confirmed it is working
    'confirmed': frozenset({'PreSubmitted', 'Submitted'}),
    'confirmed or filled': frozenset({'PreSubmitted', 'Submitted', 'Filled'}),
    # display only: the two ways an order shows as gone in `mmr orders`
    'shown as gone': frozenset({'Cancelled', 'Inactive'}),
    # it can still execute: every status ib_async calls active, and not
    # Disconnected. The executor's set (trader/trading/order_status.ACTIVE).
    'working': ACTIVE,
    # it can still execute, or might (the socket dropped and nobody knows):
    # every status ib_async calls active or uncertain. The book's list.
    'working or uncertain': ACTIVE | UNCERTAIN,
    # not a broker observation at all: this process lost its socket
    'uncertain': UNCERTAIN,
}
WORKING_MEANINGS = ('working', 'working or uncertain')

# (file, enclosing class / function) -> the meaning of each literal there, in source order.
CATALOGUE = {
    ('trader/mmr_cli.py', '_dispatch'): ['confirmed', 'confirmed', 'shown as gone'],
    ('trader/rebalance/ports.py', '<module>'): ['finished'],
    ('trader/sdk.py', 'MMR'): ['finished'],                                   # _ENDED_ORDER_STATUSES (to-market)
    ('trader/sdk.py', 'MMR.reject'): ['dead'],
    ('trader/sdk.py', 'MMR.compute_resize_plan'): ['finished'],
    # Integration, batch 12 (unit D117, BUG-81: `strategies adopt` shows the stop it would tie): the
    # trigger of a working order is read off trades that have not ended.
    ('trader/sdk.py', 'MMR.working_order_trigger'): ['finished'],
    # Integration, batch 12 (unit D117, BUG-81: a restored holding whose stop is on record but not tied
    # to it), _ENDED_STATUSES and _CANCELLED_STATUSES - a stop that is over, and one that ended without
    # filling (the one a full close is sent for and a new stop replaces). The executor's working statuses
    # are no list of its own: _WORKING_STATUSES is trader/trading/order_status.ACTIVE (owner decision 74).
    ('trader/strategy/auto_executor.py', '<module>'): ['finished', 'dead'],
    ('trader/strategy/auto_executor.py', 'AutoExecutor._reconcile_intent'): ['finished', 'filled'],
    ('trader/strategy/auto_executor.py', 'AutoExecutor._adopt_observed_protectives'): ['finished', 'finished'],
    ('trader/strategy/auto_executor.py', 'AutoExecutor._opening_is_broker_terminal'): ['finished'],
    ('trader/strategy/auto_executor.py', 'AutoExecutor._order_is_terminal'): ['finished'],
    ('trader/triggers/desk_trades.py', 'settle'): ['dead'],                   # an exit that ended without filling whole is waited for no more
    ('trader/trading/book.py', 'BookSubject'): ['working or uncertain'],      # _ACTIVE_STATUSES
    ('trader/trading/execution_replay.py', 'replay_execution_history'): ['finished or unknown', 'finished or unknown'],
    ('trader/trading/executioner.py', 'TradeExecutioner._coordinate_reduction'): ['finished'],
    ('trader/trading/order_acceptance.py', '<module>'): ['confirmed or filled', 'dead'],
    ('trader/trading/order_lifecycle.py', '<module>'): ['confirmed', 'filled', 'dead', 'uncertain'],
    ('trader/trading/order_status.py', '<module>'): ['working'],              # ACTIVE: the executor's set
    ('trader/trading/trading_runtime.py', 'Trader._live_submitted_trades'): ['finished'],
    ('trader/trading/trading_runtime.py', 'Trader.working_trades'): ['finished'],
    ('trader/trading/trading_runtime.py', 'Trader'): ['finished'],            # _TERMINAL_STATUSES
    ('trader/trading/trading_runtime.py', 'Trader._resize_position'): ['finished'],
    # Integration, batch 24 (unit C29, BUG-220: after a put-back that failed, the reply names the stops
    # that are working instead of saying UNPROTECTED whatever is working): a stop is NAMED AS WORKING
    # only in a status by which the broker has confirmed it. A report - nothing is placed, cancelled
    # or counted by this list; a stop in any other live status is not named, and the sentence then
    # says a cancel was requested and not seen to end (PendingCancel, compared by itself) or
    # UNPROTECTED as it did before.
    ('trader/trading/trading_runtime.py', '_after_a_failed_put_back'): ['confirmed'],
    # What a called LLM is told of the account (_ENDED, _WORKING): an order that is over is not listed, and only a stop
    # that the broker has confirmed is said to protect anything.
    ('trader/triggers/account.py', '<module>'): ['finished', 'confirmed'],
}


def _strings_of(node):
    """``(the string members, how many members there are)`` of a literal set /
    tuple / list (also inside ``frozenset(...)`` / ``set(...)``), or None."""
    if (isinstance(node, ast.Call) and getattr(node.func, 'id', '') in ('frozenset', 'set', 'tuple', 'list')
            and len(node.args) == 1):
        node = node.args[0]
    if not isinstance(node, (ast.Set, ast.Tuple, ast.List)) or not node.elts:
        return None
    return ([element.value for element in node.elts
             if isinstance(element, ast.Constant) and isinstance(element.value, str)], len(node.elts))


class _StatusLiterals(ast.NodeVisitor):
    """Every literal collection that holds two or more order-status words -
    whatever else it holds beside them - or one status word and nothing else.

    (One status word among other things is not taken for a status list: a row
    of column headers may say 'Filled'.)"""

    def __init__(self):
        self.scope, self.found, self._inner = [], [], set()

    def _scoped(self, node):
        self.scope.append(node.name)
        self.generic_visit(node)
        self.scope.pop()

    visit_FunctionDef = visit_AsyncFunctionDef = visit_ClassDef = _scoped

    def generic_visit(self, node):
        literal = _strings_of(node)
        if literal is not None and id(node) not in self._inner:
            members, size = frozenset(literal[0]), literal[1]
            statuses = len(members & EVERY_STATUS)
            if statuses >= 2 or (statuses == 1 and size == 1):
                if isinstance(node, ast.Call):
                    self._inner.add(id(node.args[0]))        # frozenset({...}): count the set once
                self.found.append(('.'.join(self.scope) or '<module>', members))
        super().generic_visit(node)


@functools.lru_cache(maxsize=None)
def _literals_in_the_tree():
    found = {}
    for root in ('trader', 'web', 'pycron', 'scripts'):
        for path in sorted((REPO / root).rglob('*.py')):
            visitor = _StatusLiterals()
            visitor.visit(ast.parse(path.read_text()))
            for scope, members in visitor.found:
                found.setdefault((str(path.relative_to(REPO)), scope), []).append(members)
    return found


def _catalogued_working_lists():
    return [(key, index) for key, meanings in CATALOGUE.items()
            for index, meaning in enumerate(meanings) if meaning in WORKING_MEANINGS]


@reads_source
class TestEveryHandWrittenList:
    def test_what_the_scan_takes_for_a_list_of_statuses(self):
        visitor = _StatusLiterals()
        visitor.visit(ast.parse(
            "GONE = {'Cancelled', 'Inactive', ''}\n"                    # status words beside something else
            "FILLED = frozenset({'Filled'})\n"                          # a single status, alone
            "ALSO = ('Filled',)\n"
            "MIXED = {'Submitted', OTHER, 'Filled'}\n"
            "HEADERS = ['Symbol', 'Filled', 'Avg price']\n"             # one status word among other things: not a list
            "PROPOSALS = ('PENDING', 'APPROVED')\n"                     # another vocabulary
            "class Book:\n"
            "    def is_working(self, status):\n"
            "        return status in ('PreSubmitted', 'Submitted', None)\n"))
        assert visitor.found == [
            ('<module>', {'Cancelled', 'Inactive', ''}), ('<module>', {'Filled'}), ('<module>', {'Filled'}),
            ('<module>', {'Submitted', 'Filled'}), ('Book.is_working', {'PreSubmitted', 'Submitted'})]

    def test_every_list_of_status_words_in_the_tree_is_catalogued(self):
        found = _literals_in_the_tree()
        uncatalogued = sorted(set(found) - set(CATALOGUE))
        assert not uncatalogued, (
            f'new hand-written list(s) of order statuses at {uncatalogued}: say what each means in CATALOGUE '
            f'(and prefer an existing list over a new copy)')
        stale = sorted(set(CATALOGUE) - set(found))
        assert not stale, f'CATALOGUE names lists that are no longer in the source: {stale}'
        assert {key: len(members) for key, members in found.items()} == {
            key: len(meanings) for key, meanings in CATALOGUE.items()}

    @pytest.mark.parametrize('key', sorted(CATALOGUE), ids=lambda key: f'{key[0]}:{key[1]}')
    def test_each_list_holds_exactly_what_its_meaning_requires(self, key):
        found = _literals_in_the_tree().get(key, [])
        assert len(found) == len(CATALOGUE[key])
        for members, meaning in zip(found, CATALOGUE[key]):
            assert members == MEANINGS[meaning], (
                f'{key}: a list meaning "{meaning}" holds {sorted(members)}, expected {sorted(MEANINGS[meaning])}')

    def test_no_list_calls_a_finished_order_working_or_a_live_one_finished(self):
        # The two ways a status list does harm, over every list there is.
        for key, lists in _literals_in_the_tree().items():
            for members, meaning in zip(lists, CATALOGUE.get(key, [])):
                if meaning in WORKING_MEANINGS:
                    assert not members & DONE, f'{key}: a finished status is listed as working'
                elif meaning in ('finished', 'finished or unknown', 'dead', 'filled', 'shown as gone'):
                    assert not members & (ACTIVE | UNCERTAIN), f'{key}: a status that may still execute is listed as finished'

    @pytest.mark.parametrize('key, index', _catalogued_working_lists(), ids=lambda value: str(value))
    def test_a_list_of_working_statuses_names_every_status_ib_async_calls_active(self, key, index):
        members = _literals_in_the_tree()[key][index]
        assert ACTIVE <= members, f'{key}: missing {sorted(ACTIVE - members)}'

    def test_the_two_working_lists_there_are_and_both_are_complete(self):
        # The book's was the one complete list until owner decision 74; the
        # executor's two incomplete ones and the reconciler's unread one are
        # replaced by one module's literal. No row of the test above is marked.
        assert _catalogued_working_lists() == [
            (('trader/trading/book.py', 'BookSubject'), 0), (('trader/trading/order_status.py', '<module>'), 0)]

    def test_the_executors_set_is_what_the_installed_library_calls_active(self):
        # Read from the running module and the installed library, not from
        # source text: a status ib_async adds, moves or drops fails here by name.
        from trader.trading import order_status
        assert order_status.ACTIVE == OrderStatus.ActiveStates
        assert not order_status.ACTIVE & (OrderStatus.DoneStates | OrderStatus.UncertainStates)
        assert type(order_status.ACTIVE) is frozenset                  # an explicit, closed set
        assert order_status.ACTIVE - WORKING_BEFORE == {'ValidationError', 'ApiUpdate'}

    def test_the_executor_reads_that_one_set_and_the_reconciler_has_no_list(self):
        from trader.strategy import auto_executor
        from trader.trading import order_status, reconciliation
        assert auto_executor._WORKING_STATUSES is order_status.ACTIVE
        # reconcile() never read a status; the constant nothing read is deleted, not completed.
        assert not hasattr(reconciliation, '_WORKING')

    def test_the_named_constants_are_the_literals_the_scan_found(self):
        # The scan reads text; these are the same lists as the running code holds them.
        from trader import sdk
        from trader.rebalance import ports
        from trader.trading import order_acceptance, order_lifecycle, order_status
        assert BookSubject._ACTIVE_STATUSES == MEANINGS['working or uncertain']
        assert order_status.ACTIVE == MEANINGS['working']
        assert sdk.MMR._ENDED_ORDER_STATUSES == MEANINGS['finished']
        assert Trader._TERMINAL_STATUSES == MEANINGS['finished']
        assert ports.TERMINAL_ORDER_STATUSES == MEANINGS['finished']
        assert (order_acceptance._WORKING, order_acceptance._DEAD) == (MEANINGS['confirmed or filled'], MEANINGS['dead'])
        assert (order_lifecycle._ACCEPTED, order_lifecycle._FILLED, order_lifecycle._DEAD) == (
            MEANINGS['confirmed'], {'Filled'}, MEANINGS['dead'])
        assert order_lifecycle._TRANSPORT_STATUSES == UNCERTAIN


# ---------------------------------------------------------------------------
# The book: the open-order count behind max_open_orders
# ---------------------------------------------------------------------------

def _trade(order_id, status, *, client_id=7, perm_id=0, contract=None, quantity=1, limit=None):
    order = Order(orderId=order_id, clientId=client_id, permId=perm_id, action='SELL', totalQuantity=quantity,
                  orderType='LMT' if limit is not None else 'MKT', lmtPrice=limit, account=ACCOUNT, orderRef='orb_x')
    return Trade(contract or _stock(), order, OrderStatus(orderId=order_id, clientId=client_id, permId=perm_id, status=status))


class TestTheOpenOrderCount:
    @pytest.mark.parametrize('status', sorted(ACTIVE | UNCERTAIN))
    def test_an_order_that_may_still_execute_is_counted(self, status):
        book = BookSubject()
        book.add_update_trade(_trade(1, status))
        assert book.get_open_order_count() == 1

    @pytest.mark.parametrize('status', sorted(DONE))
    def test_a_finished_order_is_not(self, status):
        book = BookSubject()
        book.add_update_trade(_trade(1, status))
        assert book.get_open_order_count() == 0

    def test_an_order_whose_status_is_not_known_is_counted(self):
        # Fail closed: an order the book cannot classify holds a slot.
        book = BookSubject()
        unreported = _trade(1, 'Submitted')
        unreported.orderStatus.status = None
        book.add_update_trade(unreported)
        book.add_update_trade(Order(orderId=2, clientId=7, action='BUY', totalQuantity=1))    # an Order with no Trade
        assert book.get_open_order_count() == 2
        assert book.get_trade(2) is None and book.get_order(2).action == 'BUY'
        statusless = _trade(3, 'Submitted')
        statusless.orderStatus = None                              # a Trade with no status object at all
        book.add_update_trade(statusless)
        assert book.get_open_order_count() == 3

    def test_each_order_counts_once_and_its_latest_observation_decides(self):
        book = BookSubject()
        for order_id in (5, 6, 7):
            book.add_update_trade(_trade(order_id, 'Submitted'))
        assert book.get_open_order_count() == 3
        filled = _trade(5, 'Filled')                           # a later observation of order 5
        book.add_update_trade(filled)
        assert book.get_open_order_count() == 2
        assert book.get_trade(5) is filled and book.get_order(5) is filled.order
        reopened = _trade(8, 'Cancelled')
        book.add_update_trade(reopened)
        book.add_update_trade(_trade(8, 'Submitted'))          # and the other way round
        assert book.get_open_order_count() == 3
        assert [len(observations) for observations in book.get_trades().values()] == [2, 1, 1, 2]

    def test_the_count_follows_the_real_wrapper_through_an_orders_life(self):
        ib, gateway = real_ib()
        book = BookSubject()
        asyncio.run(book.subscribe_to_eventkit_event(             # as Trader.setup_subscriptions subscribes it
            [ib.orderStatusEvent, ib.orderModifyEvent, ib.newOrderEvent, ib.cancelOrderEvent, ib.openOrderEvent]))
        first = ib.placeOrder(_stock(), new_stop_order('SELL', 10, 9.0, account=ACCOUNT, tif='GTC'))
        second = ib.placeOrder(OTHER, new_limit_order('BUY', 5, 20.0, account=ACCOUNT, tif='DAY'))
        assert book.get_open_order_count() == 2                   # PendingSubmit, both
        gateway.accept(first.order.orderId, 'PreSubmitted')
        gateway.accept(second.order.orderId, 'Submitted')
        assert book.get_open_order_count() == 2
        ib.cancelOrder(first.order)
        assert first.orderStatus.status == 'PendingCancel' and book.get_open_order_count() == 2
        gateway.status(first.order.orderId, 'Cancelled')
        assert book.get_open_order_count() == 1
        gateway.status(second.order.orderId, 'Filled', filled=5)
        assert book.get_open_order_count() == 0
        assert sorted(book.get_orders()) == [first.order.orderId, second.order.orderId]    # the book keeps them

    def test_a_live_order_that_draws_a_warning_is_still_counted(self):
        ib, gateway = real_ib()
        book = BookSubject()
        asyncio.run(book.subscribe_to_eventkit_event([ib.orderStatusEvent, ib.newOrderEvent, ib.openOrderEvent]))
        stop = ib.placeOrder(_stock(), new_stop_order('SELL', 10, 9.0, account=ACCOUNT, tif='GTC', outsideRth=True))
        gateway.accept(stop.order.orderId, 'PreSubmitted')
        assert book.get_open_order_count() == 1
        gateway.error(stop.order.orderId, 2109, "Order Event Warning:Attribute 'Outside Regular Trading Hours' is "
                                                'ignored based on the order type and destination.')
        assert stop.isActive()
        assert book.get_open_order_count() == 1

    def test_an_order_that_ended_while_the_socket_was_down_is_not_counted_after_the_resync(self):
        events = lambda ib: [ib.orderStatusEvent, ib.orderModifyEvent, ib.newOrderEvent, ib.cancelOrderEvent, ib.openOrderEvent]
        book = BookSubject()
        old, old_gateway = real_ib()
        asyncio.run(book.subscribe_to_eventkit_event(events(old)))
        ended = old.placeOrder(_stock(), new_stop_order('SELL', 10, 9.0, account=ACCOUNT, tif='GTC'))
        survivor = old.placeOrder(OTHER, new_stop_order('SELL', 5, 19.0, account=ACCOUNT, tif='GTC'))
        old_gateway.accept(ended.order.orderId, 'PreSubmitted')
        old_gateway.accept(survivor.order.orderId, 'PreSubmitted')
        survivor_request = old_gateway.place_requests()[1]
        old_gateway.drop_socket()
        assert ended.orderStatus.status == survivor.orderStatus.status == 'Disconnected'
        assert book.get_open_order_count() == 2                   # right so far: nobody knows

        # `ended` fills during the outage. The reconnect builds a fresh IB,
        # the same book subscribes to it, and the open-orders sync lists the
        # one order the broker still has. This is Trader.setup_subscriptions
        # written out by hand (the book's five events, then book.resync with
        # the orders of reqAllOpenOrdersAsync - BUG-46's outage half, owner
        # decision 11; tests/test_disconnected_orders_resync.py drives the
        # method itself).
        new, new_gateway = real_ib()
        asyncio.run(book.subscribe_to_eventkit_event(events(new)))
        new_gateway.open_order_rows.append((survivor_request, 'PreSubmitted', survivor.orderStatus.permId, 7))

        async def sync():
            book.resync(await new.reqAllOpenOrdersAsync())
        asyncio.run(sync())

        assert [t.order.orderId for t in new.openTrades()] == [survivor.order.orderId]
        assert book.get_open_order_count() == 1

    def test_two_working_orders_of_different_clients_with_one_number_are_two(self):
        book = BookSubject()
        book.add_update_trade(_trade(17, 'Submitted', client_id=7, perm_id=11))
        book.add_update_trade(_trade(17, 'Submitted', client_id=9, perm_id=12, contract=OTHER))
        assert book.get_open_order_count() == 2

    def test_two_manual_orders_are_two(self):
        # Orders placed in TWS carry order id 0 and differ only by permanent id.
        book = BookSubject()
        book.add_update_trade(_trade(0, 'Submitted', client_id=0, perm_id=11))
        book.add_update_trade(_trade(0, 'Submitted', client_id=0, perm_id=12, contract=OTHER))
        assert book.get_open_order_count() == 2

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_46_KEY)
    def test_another_clients_order_does_not_hide_ours_from_a_cancel(self):
        trader = SimpleNamespace(book=BookSubject(), trading_runtime_ib_client_id=7,
                                 client=SimpleNamespace(ib=SimpleNamespace(cancelOrder=MagicMock(return_value='cancelled'))))
        ours = _trade(12, 'Submitted', client_id=7, perm_id=11)
        trader.book.add_update_trade(ours)
        trader.book.add_update_trade(_trade(12, 'Submitted', client_id=9, perm_id=12, contract=OTHER))
        executioner = TradeExecutioner()
        executioner.trader = trader
        assert executioner.cancel_order_id(12) == 'cancelled'
        trader.client.ib.cancelOrder.assert_called_once_with(ours.order)


# The book's list as it stood before BUG-46 (b) was fixed.
_COUNTED_BEFORE = frozenset({'PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel', 'Disconnected'})
# One observation of an order: its number and the status on the Trade (None: never reported).
_OBSERVATION = st.tuples(st.integers(min_value=1, max_value=8), st.sampled_from(sorted(EVERY_STATUS) + [None]))


def _book_of(observations):
    """``(book, {order id: the status of its newest observation})``."""
    book, newest = BookSubject(), {}
    for order_id, status in observations:
        trade = _trade(order_id, status or 'Submitted')
        trade.orderStatus.status = status
        book.add_update_trade(trade)
        newest[order_id] = status
    return book, newest


class TestTheBooksListIsIbAsyncs:
    def test_it_is_exactly_what_the_installed_library_calls_active_or_uncertain(self):
        # Read from the running class and the installed library, not from source
        # text: a status ib_async adds, moves or drops fails here by name.
        assert BookSubject._ACTIVE_STATUSES == OrderStatus.ActiveStates | OrderStatus.UncertainStates
        assert not BookSubject._ACTIVE_STATUSES & OrderStatus.DoneStates
        assert type(BookSubject._ACTIVE_STATUSES) is frozenset          # an explicit, closed set

    def test_the_two_statuses_it_used_to_miss_are_the_two_it_gained(self):
        assert BookSubject._ACTIVE_STATUSES - _COUNTED_BEFORE == {'ValidationError', 'ApiUpdate'}
        assert _COUNTED_BEFORE <= BookSubject._ACTIVE_STATUSES

    @settings(max_examples=300, deadline=None)
    @given(observations=st.lists(_OBSERVATION, max_size=24))
    def test_the_count_rose_by_exactly_the_live_orders_it_used_to_miss(self, observations):
        # Against the count as it was: no order that was counted stopped
        # counting, no finished order started, and the difference is the
        # orders whose newest status is the warning marker or ApiUpdate.
        book, newest = _book_of(observations)
        before = sum(1 for status in newest.values() if status is None or status in _COUNTED_BEFORE)
        missed = sum(1 for status in newest.values() if status in ('ValidationError', 'ApiUpdate'))
        assert book.get_open_order_count() == before + missed
        assert book.get_open_order_count() == sum(
            1 for status in newest.values() if status is None or status in ACTIVE | UNCERTAIN)

    def test_one_order_of_every_status(self):
        book, newest = _book_of(enumerate(sorted(EVERY_STATUS), start=1))
        assert len(newest) == 12
        assert book.get_open_order_count() == len(ACTIVE | UNCERTAIN) == 8


def _sdk_status_over(trades):
    """``MMR.status()`` against a trader_service whose ``get_trades()`` answers
    ``trades`` - the book's own dict, which is what that RPC returns. The other
    reads the status makes get a healthy, empty account: only its order count
    is under test."""
    from trader.sdk import MMR

    service = SimpleNamespace(
        get_ib_account=lambda: ACCOUNT,
        get_status=lambda: {'ib_upstream_connected': True},
        get_account_values=lambda: {'NetLiquidation': {'value': '100000', 'currency': 'USD'}},
        get_portfolio_summary=lambda: [],
        get_trades=lambda: trades,
        get_published_contracts=lambda: [])
    mmr = MMR.__new__(MMR)
    mmr._client = SimpleNamespace(is_setup=True, rpc=lambda **kwargs: service)
    mmr._prop_store = SimpleNamespace(query=lambda **kwargs: [])
    return mmr.status()


class TestTheSdkCountsWhatTheBookCounts:
    """``mmr status`` reports ``open_orders`` from the trades the book holds,
    by a list of its own (the four finished statuses). Its comment says it
    must not contradict the pulse, which reads the book's count; for a live
    order carrying the warning marker the two did (BUG-46 b)."""

    def test_on_a_book_holding_one_order_of_every_status(self):
        book, _ = _book_of(enumerate(sorted(EVERY_STATUS), start=1))
        status = _sdk_status_over(book.get_trades())
        assert status['connected'] is True
        assert status['open_orders'] == book.get_open_order_count() == 8

    @pytest.mark.parametrize('marker', sorted(ACTIVE - WORKING_BEFORE))
    def test_on_one_live_order_carrying_a_marker(self, marker):
        book, _ = _book_of([(1, 'Filled'), (2, marker), (3, 'Cancelled')])
        assert _sdk_status_over(book.get_trades())['open_orders'] == book.get_open_order_count() == 1

    @settings(max_examples=200, deadline=None)
    @given(observations=st.lists(st.tuples(st.integers(min_value=1, max_value=8), st.sampled_from(sorted(EVERY_STATUS))),
                                 max_size=24))
    def test_on_any_book_of_orders_ib_async_has_a_status_for(self, observations):
        book, _ = _book_of(observations)
        assert _sdk_status_over(book.get_trades())['open_orders'] == book.get_open_order_count()


class TestTheRestOfTheBook:
    def test_on_next_records_the_order_and_tells_subscribers(self):
        book, seen = BookSubject(), []
        book.subscribe(on_next=seen.append)
        trade = _trade(3, 'Submitted')
        book.on_next(trade)
        order = Order(orderId=4, clientId=7, action='BUY', totalQuantity=2)
        book.on_next(order)
        assert seen == [trade, order]
        assert book.get_trade(3) is trade and book.get_order(3) is trade.order and book.get_order(4) is order
        assert book.get_trade(4) is None and book.get_trade(99) is None and book.get_order(99) is None
        trades, orders = book.get_book()
        assert trades is book.get_trades() and orders is book.get_orders()
        assert (sorted(trades), sorted(orders)) == ([3], [3, 4])

    def test_something_that_is_neither_a_trade_nor_an_order_is_ignored(self):
        book = BookSubject()
        book.add_update_trade(SimpleNamespace(order=Order(orderId=1), orderId=1))
        assert book.get_orders() == {} and book.get_trades() == {} and book.get_open_order_count() == 0

    def test_a_trade_is_matched_to_a_contract_by_conid(self):
        book = BookSubject()
        assert book.filter_book_by_contract(Stock('AUDIT', 'NYSE', 'USD', conId=100), _trade(1, 'Submitted')) is True
        assert book.filter_book_by_contract(OTHER, _trade(1, 'Submitted')) is False

    def test_the_trade_log_is_one_float_record_per_log_entry_newest_first(self):
        import datetime as dt
        book = BookSubject()
        early, late = dt.datetime(2026, 12, 8, 15, 0, tzinfo=dt.timezone.utc), dt.datetime(2026, 12, 8, 15, 5, tzinfo=dt.timezone.utc)
        limit = _trade(1, 'Submitted', quantity=Decimal('33.5'), limit=Decimal('12.25'), contract=OTHER)
        limit.log = [TradeLogEntry(early, 'PendingSubmit', '', 0), TradeLogEntry(late, 'Submitted', 'ok', 0)]
        market = _trade(2, 'Filled', quantity=None)
        market.log = [TradeLogEntry(early + dt.timedelta(minutes=2), 'Filled', 'Fill 3@9', 2109)]
        for trade in (limit, market):
            book.add_update_trade(trade)
        book.add_update_trade(Order(orderId=3, clientId=7))       # an Order alone has no log

        log = book.get_trade_log()

        assert [(entry.orderId, entry.status, entry.time) for entry in log] == [
            (1, 'Submitted', late), (2, 'Filled', early + dt.timedelta(minutes=2)), (1, 'PendingSubmit', early)]
        newest = log[0]
        assert (newest.conId, newest.symbol, newest.secType, newest.exchange, newest.currency) == (
            200, 'OTHER', 'STK', 'SMART', 'USD')
        assert (newest.clientId, newest.action, newest.orderRef, newest.message, newest.errorCode) == (
            7, 'SELL', 'orb_x', 'ok', 0)
        assert (newest.totalQuantity, newest.lmtPrice) == (33.5, 12.25)
        assert type(newest.totalQuantity) is float and type(newest.lmtPrice) is float
        # an order with no quantity and no limit price keeps the record's own defaults
        assert (log[1].totalQuantity, log[1].lmtPrice) == (0.0, UNSET_DOUBLE)
        assert (log[1].errorCode, log[1].message) == (2109, 'Fill 3@9')         # the code IB sent with the entry

    def test_the_log_of_an_order_is_its_latest_observation(self):
        import datetime as dt
        book = BookSubject()
        stale = _trade(1, 'Submitted')
        stale.log = [TradeLogEntry(dt.datetime(2026, 12, 8, tzinfo=dt.timezone.utc), 'Submitted', 'stale', 0)]
        fresh = _trade(1, 'Cancelled')
        fresh.log = [TradeLogEntry(dt.datetime(2026, 12, 9, tzinfo=dt.timezone.utc), 'Cancelled', 'fresh', 0)]
        book.add_update_trade(stale)
        book.add_update_trade(fresh)
        assert [entry.message for entry in book.get_trade_log()] == ['fresh']


# ---------------------------------------------------------------------------
# Working orders: what reduction coordination and the concentration check see
# ---------------------------------------------------------------------------

@pytest.fixture
def stack(tmp_path):
    made = []

    def build(**kwargs):
        trader, ib, gateway = trader_on_real_ib(tmp_path, **kwargs)
        trader.ACCEPTANCE_TIMEOUT_S = 2.0
        trader.executioner._cancel_wait_timeout = 0.3
        made.append(trader)
        return trader, ib, gateway

    yield build
    for trader in made:
        close_trader(trader)


_STATUS_WORD = st.one_of(st.sampled_from(sorted(EVERY_STATUS)),
                         st.text(alphabet=string.ascii_letters, min_size=1, max_size=16))


class TestWorkingTrades:
    @settings(max_examples=150, deadline=None)
    @given(status=_STATUS_WORD)
    def test_an_order_is_working_until_its_status_is_one_of_the_four_that_end_it(self, status):
        # ... for every status ib_async can report, and any word it may report tomorrow.
        ib, gateway = real_ib()
        trader = object.__new__(Trader)
        trader.ib_account, trader.client = ACCOUNT, SimpleNamespace(ib=ib)
        trade = ib.placeOrder(_stock(), new_stop_order('SELL', 10, 9.0, account=ACCOUNT, tif='GTC'))
        gateway.status(trade.order.orderId, status)
        assert trade.orderStatus.status == status
        assert (trader.working_trades(_stock()) == [trade]) is (status not in DONE)
        assert (trader.working_trades(_stock()) == []) is (status in DONE)

    def test_only_this_instrument_and_this_account(self):
        ib, gateway = real_ib()
        trader = object.__new__(Trader)
        trader.ib_account, trader.client = ACCOUNT, SimpleNamespace(ib=ib)
        mine = ib.placeOrder(_stock(), new_stop_order('SELL', 10, 9.0, account=ACCOUNT, tif='GTC'))
        other_instrument = ib.placeOrder(OTHER, new_stop_order('SELL', 10, 9.0, account=ACCOUNT, tif='GTC'))
        other_account = ib.placeOrder(_stock(), new_stop_order('SELL', 10, 9.0, account=OTHER_ACCOUNT, tif='GTC'))
        for trade in (mine, other_instrument, other_account):
            gateway.accept(trade.order.orderId, 'PreSubmitted')
        assert trader.working_trades(_stock()) == [mine]
        assert trader.working_trades(OTHER) == [other_instrument]

    def test_an_order_seen_both_ways_is_listed_once(self):
        # A locally captured receipt and the session's own record of the same order.
        ib, gateway = real_ib()
        trader = object.__new__(Trader)
        trader.ib_account, trader.client = ACCOUNT, SimpleNamespace(ib=ib)
        trade = ib.placeOrder(_stock(), new_stop_order('SELL', 10, 9.0, account=ACCOUNT, tif='GTC'))
        trader._submitted_trades = [trade]
        assert trader.working_trades(_stock()) == [trade]

    @pytest.mark.parametrize('status', sorted(EVERY_STATUS))
    def test_a_captured_receipt_is_believed_until_its_order_is_finished(self, status):
        ib, gateway = real_ib()
        trader = object.__new__(Trader)
        trader.ib_account, trader.client = ACCOUNT, SimpleNamespace(ib=ib)
        trade = ib.placeOrder(_stock(), new_stop_order('SELL', 10, 9.0, account=ACCOUNT, tif='GTC'))
        trader._submitted_trades = [trade]
        gateway.status(trade.order.orderId, status)
        assert trader._live_submitted_trades() == ([] if status in DONE else [trade])
        assert trader._submitted_trades == ([] if status in DONE else [trade])

    def test_a_captured_receipt_is_still_believed_when_the_sessions_own_list_cannot_be_read(self):
        # Not knowing is not evidence that the receipt is stale: dropped, a just-placed order nobody has
        # confirmed yet would stop counting as working for whoever asks next.
        ib, gateway = real_ib()
        trade = ib.placeOrder(_stock(), new_stop_order('SELL', 10, 9.0, account=ACCOUNT, tif='GTC'))
        gateway.accept(trade.order.orderId, 'PreSubmitted')

        def unreadable():
            raise ConnectionError('the session cannot list its trades')
        trader = object.__new__(Trader)
        trader.ib_account, trader.client = ACCOUNT, SimpleNamespace(ib=SimpleNamespace(trades=unreadable))
        trader._submitted_trades = [trade]
        assert trader._live_submitted_trades() == [trade] and trader._submitted_trades == [trade]
        # ... whereas a session that CAN be read and does not track the receipt has moved on: a frozen copy
        trader.client = SimpleNamespace(ib=SimpleNamespace(trades=lambda: []))
        assert trader._live_submitted_trades() == [] and trader._submitted_trades == []

    @pytest.mark.parametrize('status', sorted(ACTIVE | UNCERTAIN))
    @pytest.mark.asyncio
    async def test_another_clients_unfinished_order_holds_its_shares(self, stack, status):
        # 100 held; another API client's SELL 100 is at the broker in `status`
        # (no reservation of ours stands for it: only the session's order list
        # does). A second SELL 100 beside it is 200 executable against 100.
        trader, ib, gateway = stack(held=100)
        gateway.acknowledge_orders('Submitted')
        theirs = gateway.foreign_order(9001, _stock(), quantity=100, client_id=3, owner='orb_other', status='Submitted')
        gateway.status(9001, status, client_id=3, perm_id=theirs.order.permId)
        assert theirs.orderStatus.status == status

        result = await trader.place_expressive_order(
            _stock(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='orb_x', client_intent_id='exit-1')

        assert not result.is_success() and 'DEFERRED' in result.error, result.error
        assert '9001 (owner orb_other)' in result.error
        assert gateway.place_requests() == [] and gateway.cancel_requests() == []

    @pytest.mark.parametrize('status', sorted(DONE))
    @pytest.mark.asyncio
    async def test_another_clients_finished_order_holds_nothing(self, stack, status):
        trader, ib, gateway = stack(held=100)
        gateway.acknowledge_orders('Submitted')
        theirs = gateway.foreign_order(9001, _stock(), quantity=100, client_id=3, owner='orb_other', status='Submitted')
        gateway.status(9001, status, client_id=3, perm_id=theirs.order.permId, filled=100 if status == 'Filled' else 0)

        result = await trader.place_expressive_order(
            _stock(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='orb_x', client_intent_id='exit-1')

        assert result.is_success(), result.error
        assert [request.order.orderType for request in gateway.place_requests()] == ['MKT']

    @pytest.mark.asyncio
    async def test_an_order_this_trader_placed_for_another_owner_holds_its_shares_too(self, stack):
        trader, ib, gateway = stack(held=100)
        gateway.acknowledge_orders('PreSubmitted')
        resting = await trader.place_standalone_order(_stock(), 'SELL', 100, 'LMT', limit_price=12, order_ref='orb_other')
        assert resting.is_success(), resting.error

        result = await trader.place_expressive_order(
            _stock(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='orb_x', client_intent_id='exit-1')

        assert not result.is_success() and 'DEFERRED' in result.error, result.error
        assert len(gateway.place_requests()) == 1 and gateway.cancel_requests() == []

    @pytest.mark.asyncio
    async def test_the_owners_close_replaces_its_own_resting_stop(self, stack):
        # PreSubmitted is how IB reports every resting stop.
        trader, ib, gateway = stack(held=100)
        gateway.acknowledge_orders('PreSubmitted')
        stop = await trader.place_standalone_order(_stock(), 'SELL', 100, 'STP', aux_price=8)
        assert stop.is_success(), stop.error

        result = await trader.place_expressive_order(
            _stock(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='global', client_intent_id='close-1')

        assert result.is_success(), result.error
        assert [request.order.orderType for request in gateway.place_requests()] == ['STP', 'MKT']
        assert gateway.cancel_requests() == [stop.obj.order.orderId]

    @pytest.mark.asyncio
    async def test_an_order_of_another_account_or_instrument_neither_blocks_an_exit_nor_is_touched(self, stack):
        trader, ib, gateway = stack(held=100)
        gateway.acknowledge_orders('PreSubmitted')
        # both are operator-class SELLs of 100: exactly what the close would displace if they were its own
        other_account = ib.placeOrder(_stock(), new_stop_order('SELL', 100, 8.0, account=OTHER_ACCOUNT, tif='GTC'))
        other_instrument = ib.placeOrder(OTHER, new_stop_order('SELL', 100, 8.0, account=ACCOUNT, tif='GTC'))
        await asyncio.sleep(0)

        result = await trader.place_expressive_order(
            _stock(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='global', client_intent_id='close-2')

        assert result.is_success(), result.error
        assert gateway.cancel_requests() == []
        last = gateway.place_requests()[-1]
        assert (last.order.orderType, Decimal(last.order.totalQuantity), last.contract.conId) == ('MKT', 100, 100)
        assert other_account.orderStatus.status == other_instrument.orderStatus.status == 'PreSubmitted'


# ---------------------------------------------------------------------------
# The executor's reading of the trader's order rows
# ---------------------------------------------------------------------------

def _row(status, *, field='status', owner='orb_other', quantity=100.0, order_id=41):
    row = {'orderId': order_id, 'conId': 100, 'action': 'SELL', 'orderType': 'STP', 'orderRef': owner,
           'totalQuantity': quantity, 'filled': 0.0, 'status': '', 'brokerStatus': ''}
    row[field] = status
    return row


class TestTheExecutorsOrderRows:
    """Before cancelling its own stop for a close, the executor predicts the
    deferral the trader is certain to answer when another owner's working SELL
    covers the whole holding. A working order it does not recognise as working
    costs the holding its own stop for nothing."""

    @pytest.mark.parametrize('field', ['status', 'brokerStatus'])
    @pytest.mark.parametrize('status', sorted(ACTIVE))
    def test_another_owners_working_order_over_the_whole_holding_is_seen(self, status, field):
        verdict = AutoExecutor._foreign_reservation_covering(None, 'orb_x', 100, 100.0, [_row(status, field=field)])
        assert verdict is not None and verdict.startswith('DEFERRED: SELL 100 not placed') and '41 (owner orb_other)' in verdict

    @pytest.mark.parametrize('status', sorted(DONE) + ['', 'Unknown'])
    def test_a_finished_or_unknown_order_predicts_nothing(self, status):
        assert AutoExecutor._foreign_reservation_covering(None, 'orb_x', 100, 100.0, [_row(status)]) is None

    # `Disconnected` is not a finished order. It says this process lost its socket; the order may be working
    # at the broker for all anybody here knows. TODAY neither of the executor's readers counts such a row
    # (the two tests so named, here and below), while the trader's own working set and the book do count it.
    # What an order nobody can see should be taken for is the owner's decision (register G16 / G65, "what an
    # emptied ib_async wrapper means after a socket drop"); this pins today's reading so that it changes on
    # purpose.
    @pytest.mark.parametrize('field', ['status', 'brokerStatus'])
    def test_today_an_order_whose_socket_dropped_predicts_nothing_either(self, field):
        assert UNCERTAIN == {'Disconnected'}
        row = _row('Disconnected', field=field)
        assert AutoExecutor._foreign_reservation_covering(None, 'orb_x', 100, 100.0, [row]) is None

    def test_the_strategys_own_order_and_a_smaller_one_predict_nothing(self):
        covering = AutoExecutor._foreign_reservation_covering
        assert covering(None, 'orb_x', 100, 100.0, [_row('Submitted', owner='orb_x')]) is None
        assert covering(None, 'orb_x', 100, 100.0, [_row('Submitted', quantity=40.0)]) is None
        assert covering(None, 'orb_x', 100, 100.0, [_row('Submitted', quantity=40.0), _row('PreSubmitted', order_id=42)]) is not None

    @pytest.mark.parametrize('status', sorted(ACTIVE))
    def test_the_strategys_own_working_stop_is_a_protective_order(self, status):
        rows = [_row(status, owner='orb_x')]
        assert AutoExecutor._protective_rows(rows, 'orb_x', 100) == rows

    @pytest.mark.parametrize('status', sorted(DONE))
    def test_a_finished_stop_is_not(self, status):
        assert AutoExecutor._protective_rows([_row(status, owner='orb_x')], 'orb_x', 100) == []

    def test_today_a_stop_whose_socket_dropped_is_not_counted_as_protection_either(self):
        # Not finished - unknown (see above). Not counting it errs towards placing a stop again.
        assert AutoExecutor._protective_rows([_row('Disconnected', owner='orb_x')], 'orb_x', 100) == []
