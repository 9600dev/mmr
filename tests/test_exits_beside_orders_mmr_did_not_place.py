"""Orders this client did not place hold their shares and are never cancelled (owner decision 12; fix unit D38).

THE DECISION (2026-12-13, decisions 3 + 13b): "They hold their shares: never cancelled by
MMR; an MMR exit deferred or cut down around them ...; identity by client+order id or permId."
And the owner's two answers of 2026-12-15: protection is no exception ("the stop waits or
shrinks": it covers only the shares the manual order leaves free and is not placed when none
are free), and an exit whose position has shrunk is cut beside ANY working order, not only
beside one MMR placed ("sell what is free": 60 held, a hand-typed sell for 10, an exit for
100 - 50 are sold).

WHAT WAS WRONG (BUG-10, BUG-11). ``TradeExecutioner._coordinate_reduction`` read
``Trader.working_trades`` and left out every row whose order id equalled the new order's -
which is 0 until the order is placed, so every order WITHOUT an API order id (typed into TWS
or the mobile app) was invisible to the first pass and an exit went out in full beside it;
several of them were one row. And the orders an exit may displace were picked by owner name
alone: a cancel was written for another API client's order under that name, carrying the bare
order number under OUR client id - with a collision it landed on our own order of that number.

WHAT HOLDS NOW, rule by rule of the unit's brief:

  1. coordination reads one row per order; the one row left out is the order being placed,
     when it arrived with an id - this client's order of that number;
  2. a competing order is the caller's OWN iff it carries the caller's owner class AND this
     client placed it; every other row is owned elsewhere: never cancelled, its shares held;
  3. nothing free: ``DEFERRED:`` before any cancel, naming each such row - a numbered one as
     before, ``<orderId> (owner <name>)``, plus `` placed by API client <n>`` for another API
     client's; one without an API order id as ``manual order (permId <p>; owner <name>)``;
  4. only own rows are cancelled;
  5. something free: the exit goes out for min(requested, |held| - what the others hold),
     the cut logged at WARNING, the reply a success;
  6. in a book where every working order was placed by this client and has an API order id,
     everything is as it was.

THIS FILE holds (a) THE DIFFERENTIAL OF EXITS - the same nine requests through the real stack
(the RPC handler, the Trader, the chokepoint, coordination, the durable intent journal;
``tests/staged_broker.py``) on the tree before the unit and on the tree with it, in the books
the larger record does not have: an order this client did not place that holds PART of the
position. Run it on the tree before with ``MMR_D38_TREE=before``. (The record of the books in
which such orders hold EVERYTHING is tests/test_manual_orders_at_the_broker.py: 35 of its 61
scenarios differ, each filed there.) And (b) the rules one by one on the coordinator alone.
"""
import asyncio
import datetime as dt
import logging
import os
import re
from unittest.mock import AsyncMock, MagicMock

import pytest
from ib_async import Contract, Order, OrderStatus, Trade

from gate_harness import GateClock
from staged_broker import audit
from test_manual_orders_at_the_broker import Run, lmt, mkt, stp  # noqa: F401
from trader.strategy.auto_executor import _DEFERRED_ORDER_ID
from trader.trading.executioner import TradeExecutioner

TREE = os.environ.get('MMR_D38_TREE', 'now')
assert TREE in ('before', 'now'), TREE


# ---------------------------------------------------------------------------
# (a) The differential of exits
# ---------------------------------------------------------------------------

async def a_plain_close_beside_a_manual_order_for_part(run):
    run.manual(audit(), 'SELL', 30, 9001, 'STP')
    await run.direct(audit(), 'SELL', 100)


async def a_partial_close_that_fits_beside_a_manual_order(run):
    run.manual(audit(), 'SELL', 30, 9001, 'STP')
    await run.direct(audit(), 'SELL', 40)


async def a_close_beside_our_own_stop_and_two_manual_orders(run):
    await run.protect(audit(), 'SELL', 100)
    run.manual(audit(), 'SELL', 20, 9001, 'STP')
    run.manual(audit(), 'SELL', 10, 9002)
    await run.direct(audit(), 'SELL', 100)


async def the_reduction_half_of_a_position_crossing_order(run):
    run.manual(audit(), 'SELL', 30, 9001, 'STP')
    await run.approve(audit(), 'SELL', 150)


async def a_strategys_close_beside_another_clients_order_under_its_name(run):
    """State F5: client 9's SELL 100 #55 carries the strategy's name."""
    run.trader.executioner._cancel_wait_timeout = 0.3        # the wait the tree before spends on #55
    theirs = run.manual(audit(), 'SELL', 100, 9055, 'STP', client_id=9, order_id=55)
    theirs.order.orderRef = 'orb_audit'
    await run.approve(audit(), 'SELL', 100, owner='orb_audit', client_intent_id='close:orb_audit:100:1')


async def a_strategys_stop_beside_a_manual_order_for_part(run):
    """State F6, the owner's answer to C10: the stop covers the shares that are free."""
    run.manual(audit(), 'SELL', 30, 9001)
    await run.protect(audit(), 'SELL', 100, owner='orb_audit')


async def the_emergency_close_beside_a_manual_order_for_part(run):
    run.manual(audit(), 'SELL', 30, 9001, 'STP')
    await run.emergency(audit(), 100, 'orb_audit')


async def a_close_in_a_book_of_this_clients_orders_only(run):
    """State F1 (rule 6): the operator's own stop, placed by this client."""
    await run.protect(audit(), 'SELL', 100)
    await run.direct(audit(), 'SELL', 100)


async def a_crossing_order_whose_reduction_fills_at_once_while_the_position_lags(run):
    """The premise of E06 / E07 of the larger record, kept on both trees: the reduction - 100
    before, the 40 that manual SELL 30 + 30 leave free now - fills the moment it is sent, the
    position read still shows 100, and the opening 10 are judged in that gap."""
    run.cap(0.005)
    run.manual(audit(), 'SELL', 30, 9001, 'STP')
    run.manual(audit(), 'SELL', 30, 9002)
    run.fills_at_once_and_the_position_lags(100 if TREE == 'before' else 40)
    await run.direct(audit(), 'SELL', 110)


HELD_BY_9001 = ('DEFERRED', 'manual order (permId 9001; owner operator)')

#: scenario -> (state of D38's brief, BEFORE, NOW); each side is
#: (the orders sent, the cancels written, the success of each reply, words each failed reply carries)
EXITS = {
    a_plain_close_beside_a_manual_order_for_part: (
        'F2', ([mkt('AUDIT', 'SELL', 100)], [], [True], [None]),
        ([mkt('AUDIT', 'SELL', 70)], [], [True], [None])),
    a_partial_close_that_fits_beside_a_manual_order: (
        'F2', ([mkt('AUDIT', 'SELL', 40)], [], [True], [None]),
        ([mkt('AUDIT', 'SELL', 40)], [], [True], [None])),
    a_close_beside_our_own_stop_and_two_manual_orders: (
        'F3', ([stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 90)], [1], [True, True], [None, None]),
        ([stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 70)], [1], [True, True], [None, None])),
    the_reduction_half_of_a_position_crossing_order: (
        'F2', ([mkt('AUDIT', 'SELL', 100, owner='proposal'), mkt('AUDIT', 'SELL', 50, owner='proposal')], [],
               [True], [None]),
        ([mkt('AUDIT', 'SELL', 70, owner='proposal'), mkt('AUDIT', 'SELL', 50, owner='proposal')], [],
         [True], [None])),
    a_strategys_close_beside_another_clients_order_under_its_name: (
        'F5', ([], [55], [False], ['UNKNOWN: competing reduction cancellation not confirmed']),
        ([], [], [False], ['DEFERRED: SELL 100 not placed: all 100 held are reserved by working reductions owned '
                           'elsewhere [55 (owner orb_audit) placed by API client 9]'])),
    a_strategys_stop_beside_a_manual_order_for_part: (
        'F6', ([stp('AUDIT', 'SELL', 100, 8.25, owner='orb_audit')], [], [True], [None]),
        ([stp('AUDIT', 'SELL', 70, 8.25, owner='orb_audit')], [], [True], [None])),
    the_emergency_close_beside_a_manual_order_for_part: (
        'F2', ([mkt('AUDIT', 'SELL', 100, owner='orb_audit')], [], [True], [None]),
        ([mkt('AUDIT', 'SELL', 70, owner='orb_audit')], [], [True], [None])),
    a_close_in_a_book_of_this_clients_orders_only: (
        'F1', ([stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100)], [1], [True, True], [None, None]),
        ([stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100)], [1], [True, True], [None, None])),
    a_crossing_order_whose_reduction_fills_at_once_while_the_position_lags: (
        'F2', ([mkt('AUDIT', 'SELL', 100)], [], [True], ['opening REJECTED: risk gate rejected: position '
                                                        'concentration too high: 0.60% > 0.50%']),
        ([mkt('AUDIT', 'SELL', 40)], [], [True], ['opening REJECTED: risk gate rejected: position '
                                                  'concentration too high: 0.60% > 0.50%'])),
}


def observe(scenario, tmp_path, monkeypatch):
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)     # one trading day, whatever the wall clock

    async def go():
        run = Run(tmp_path, held=100)
        try:
            await scenario(run)
            assert run.manual_orders_as_they_were(), 'an order this client did not place was cancelled or changed'
            return run.sent(), list(run.broker.cancels), [reply.is_success() for reply in run.replies], [
                str(reply.error) for reply in run.replies]
        finally:
            run.stack.close()

    return asyncio.run(go())


@pytest.mark.parametrize('scenario', list(EXITS), ids=lambda scenario: scenario.__name__)
def test_an_exit_beside_an_order_this_client_did_not_place(scenario, tmp_path, monkeypatch):
    _state, before, now = EXITS[scenario]
    sent, cancels, succeeded, words = before if TREE == 'before' else now

    seen_sent, seen_cancels, seen_succeeded, errors = observe(scenario, tmp_path, monkeypatch)

    assert (seen_sent, seen_cancels, seen_succeeded) == (sent, cancels, succeeded), errors
    for expected, error in zip(words, errors):
        assert (error == 'None') if expected is None else (expected in error), error


def test_every_difference_is_an_exit_made_smaller_or_held_back_and_none_is_larger_or_cancels_more():
    """The table itself. Where the trees differ, the tree with the unit sends the SAME orders
    in the same order with a smaller reduction, or nothing where the tree before failed after
    writing a cancel for an order this client did not place; it never sends more, never an
    order of another side or kind, and never writes a cancel the tree before did not write."""
    differ = {scenario.__name__: row for scenario, row in EXITS.items() if row[1] != row[2]}
    assert sorted(row[0] for row in differ.values()) == ['F2', 'F2', 'F2', 'F2', 'F3', 'F5', 'F6']
    assert sorted(row[0] for row in EXITS.values() if row[1] == row[2]) == ['F1', 'F2']
    for name, (_state, before, now) in differ.items():
        assert set(now[1]) <= set(before[1]), name
        assert len(now[0]) == len(before[0]), name
        for was, order in zip(before[0], now[0]):
            assert was[:2] == order[:2] and was[3:] == order[3:] and order[2] <= was[2], name
    # Beside an order that holds PART of the position no exit is refused: every reply that
    # succeeded before succeeds now. (The one failure is F5, which failed before as well.)
    assert all(now[2] == before[2] for _state, before, now in EXITS.values())


# ---------------------------------------------------------------------------
# (b) The rules, on the coordinator alone
# ---------------------------------------------------------------------------

ACCOUNT, OWN, OTHER_CLIENT, TWS = 'DU1', 7, 9, 0
AMD = Contract(secType='STK', conId=4391, symbol='AMD', exchange='SMART', currency='USD')
DONE = {'Filled', 'Cancelled', 'ApiCancelled', 'Inactive'}
NEVER = 'MMR never cancels an order it did not place: cancel it where it was placed'


def working(quantity, owner='', *, client_id=OWN, order_id, perm_id=0, action='SELL', remaining='all'):
    order = Order(orderId=order_id, clientId=client_id, permId=perm_id, action=action,
                  totalQuantity=float(quantity), orderType='STP', auxPrice=1.0, account=ACCOUNT, orderRef=owner)
    return Trade(AMD, order, OrderStatus(orderId=order_id or 0, status='Submitted',
                                         remaining=float(quantity) if remaining == 'all' else remaining))


def coordinator(held, book, *, client_id=OWN):
    """The coordinator over a trader that states what a Trader states: the position, its
    client id, one row per working order, and - after an all-clients read that completes -
    that nothing has ended elsewhere. A cancel is confirmed at once."""
    trader = MagicMock()
    trader.ib_account = ACCOUNT
    trader.trading_runtime_ib_client_id = client_id
    trader.unobserved_reduction_quantity = AsyncMock(return_value=0.0)
    trader._signed_position = MagicMock(return_value=float(held))
    trader.every_working_order = lambda contract: [t for t in book if t.orderStatus.status not in DONE]
    trader.working_trades = MagicMock(side_effect=AssertionError('coordination reads every_working_order'))
    trader.ended_elsewhere = MagicMock(return_value=False)
    trader._all_clients_view = None

    async def reread(_timeout):
        trader._all_clients_view = object()         # a complete answer was recorded: the view is a new one

    trader.reread_all_open_orders = reread
    cancelled = []

    def cancel(order):
        cancelled.append(order)
        for trade in book:
            if trade.order is order:
                trade.orderStatus.status = 'Cancelled'

    trader.client.ib.cancelOrder = MagicMock(side_effect=cancel)
    executioner = TradeExecutioner()
    executioner.connect(trader)
    return executioner, cancelled


def coordinate(held, book, quantity, owner='global', *, client_id=OWN, order_id=0, action='SELL'):
    """(what the exit goes out for, the orders a cancel was asked for, the refusal or None)"""
    executioner, cancelled = coordinator(held, book, client_id=client_id)
    order = Order(orderId=order_id, action=action, totalQuantity=float(quantity), orderType='MKT',
                  account=ACCOUNT, orderRef=owner)
    try:
        asyncio.run(executioner._coordinate_reduction(AMD, order))
    except RuntimeError as refused:
        return None, cancelled, str(refused)
    return float(order.totalQuantity), cancelled, None


# --- rule 1 ----------------------------------------------------------------------------------

def test_two_orders_without_an_api_order_id_are_two_rows_and_both_hold_their_shares():
    """M-C2 as order_identity has it: such an order is known by its permId, and two of them
    with different permIds are two orders. 100 held, 60 and 30 typed into TWS: 10 are free."""
    book = [working(60, client_id=TWS, order_id=0, perm_id=9001), working(30, client_id=TWS, order_id=0, perm_id=9002)]

    assert coordinate(100, book, 100) == (10.0, [], None)
    assert coordinate(100, book, 5) == (5.0, [], None)


def test_the_order_being_placed_is_left_out_only_as_this_clients_order_of_its_number():
    """An exit that arrives WITH an id (5): this client's working order 5 is the order itself
    and does not compete with it; client 9's order 5 is another order and holds its shares.
    (Until D38 every row of that NUMBER was left out, whoever placed it.)"""
    itself = working(100, 'global', client_id=OWN, order_id=5)
    assert coordinate(100, [itself], 100, order_id=5) == (100.0, [], None)

    theirs = working(100, 'orb_theirs', client_id=OTHER_CLIENT, order_id=5)
    sent, cancelled, refusal = coordinate(100, [theirs], 100, order_id=5)
    assert sent is None and cancelled == [] and refusal.startswith('DEFERRED: SELL 100 not placed')
    assert '[5 (owner orb_theirs) placed by API client 9]' in refusal


# --- rules 2 and 4 ---------------------------------------------------------------------------

NOT_SHOWN_TO_BE_OURS = {
    'another API client': dict(client_id=OTHER_CLIENT, order_id=12),
    'TWS itself, with a number': dict(client_id=TWS, order_id=12),
    'no API order id, under our client id': dict(client_id=OWN, order_id=0, perm_id=9001),
    'a negative order id, under our client id': dict(client_id=OWN, order_id=-3, perm_id=9001),
    'a client id that is not stated': dict(client_id=None, order_id=12),
    'a client id that is text': dict(client_id='7', order_id=12),
    'a client id that is a bool': dict(client_id=True, order_id=12),
    'an order id that is a bool': dict(client_id=OWN, order_id=True),
}


@pytest.mark.parametrize('identity', list(NOT_SHOWN_TO_BE_OURS))
@pytest.mark.parametrize('exit_owner,their_owner', [('global', ''), ('global', 'proposal'), ('orb_googl', 'orb_googl')])
def test_an_order_under_the_exits_own_name_that_is_not_shown_to_be_ours_is_never_cancelled(
        identity, exit_owner, their_owner):
    """Rules 2 and 4. The owner class matches; who placed it does not, or cannot be read.
    It holds its shares: all of them -> DEFERRED and no cancel; part -> the exit is cut."""
    theirs = working(100, their_owner, **NOT_SHOWN_TO_BE_OURS[identity])
    sent, cancelled, refusal = coordinate(100, [theirs], 100, exit_owner)
    assert sent is None and cancelled == [] and refusal.startswith('DEFERRED: SELL 100 not placed'), refusal
    assert NEVER in refusal and 'UNKNOWN' not in refusal

    partly = working(40, their_owner, **NOT_SHOWN_TO_BE_OURS[identity])
    assert coordinate(100, [partly], 100, exit_owner) == (60.0, [], None)
    assert theirs.orderStatus.status == partly.orderStatus.status == 'Submitted'


@pytest.mark.parametrize('client_id', [None, True, '7', 7.0], ids=['none', 'a bool', 'text', 'a float'])
def test_a_trader_that_cannot_say_which_client_it_is_cancels_nothing(client_id):
    """MMR cancels only what it can show it placed: with no client id of its own that is
    nothing, and its own owner's stop holds its shares like any other order."""
    stop = working(100, 'global', client_id=OWN, order_id=11)

    sent, cancelled, refusal = coordinate(100, [stop], 100, 'global', client_id=client_id)

    assert sent is None and cancelled == [] and refusal.startswith('DEFERRED: SELL 100 not placed'), refusal
    assert stop.orderStatus.status == 'Submitted'


def test_this_clients_order_of_the_exits_owner_is_displaced_and_nothing_else_is():
    """Rule 4, and rule 6 in one book: our own stop gives way; client 9's order under the
    same name and a manual order do not, and the exit goes out for what they leave."""
    ours = working(50, 'global', client_id=OWN, order_id=11)
    theirs = working(20, '', client_id=OTHER_CLIENT, order_id=11)        # the same number, another client
    typed = working(10, '', client_id=TWS, order_id=0, perm_id=9001)

    sent, cancelled, refusal = coordinate(100, [theirs, ours, typed], 100, 'global')

    assert (sent, refusal) == (70.0, None) and [order is ours.order for order in cancelled] == [True]
    assert (ours.orderStatus.status, theirs.orderStatus.status, typed.orderStatus.status) == (
        'Cancelled', 'Submitted', 'Submitted')


# --- rule 3 ----------------------------------------------------------------------------------

def test_the_deferral_precedes_any_cancel_and_names_every_order_that_holds_the_shares():
    """Our own stop for 50, client 9's SELL 60 under the exit's name, a manual SELL 40: the
    two this client did not place hold everything. DEFERRED, both named, our stop untouched."""
    ours = working(50, 'global', client_id=OWN, order_id=11)
    theirs = working(60, '', client_id=OTHER_CLIENT, order_id=55)
    typed = working(40, 'orb_typed', client_id=TWS, order_id=0, perm_id=9001)

    sent, cancelled, refusal = coordinate(100, [ours, theirs, typed], 100, 'global')

    assert sent is None and cancelled == [] and ours.orderStatus.status == 'Submitted'
    assert refusal == (
        'DEFERRED: SELL 100 not placed: all 100 held are reserved by working reductions owned elsewhere '
        '[55 (owner operator) placed by API client 9, manual order (permId 9001; owner orb_typed)]; '
        f'that owner must retire them (or cancel them explicitly) before this close; {NEVER}')


def test_the_executors_pattern_finds_the_numbered_orders_and_never_a_permanent_id():
    """R9: the executor reads the order numbers out of this sentence (``(\\d+) \\(owner ``) to
    watch them. A manual order has no number; its permId must not be taken for one."""
    book = [working(60, '', client_id=OTHER_CLIENT, order_id=55),
            working(30, 'orb_other', client_id=OWN, order_id=12),
            working(40, '', client_id=TWS, order_id=0, perm_id=9001)]

    _sent, _cancelled, refusal = coordinate(100, book, 100, 'orb_googl')

    assert _DEFERRED_ORDER_ID.pattern == r'(\d+) \(owner '
    assert _DEFERRED_ORDER_ID.findall(refusal) == ['55', '12']
    assert '9001' in refusal and 'manual order (permId 9001; owner operator)' in refusal


def test_a_deferral_behind_this_clients_own_orders_of_another_owner_reads_as_it_always_did():
    """Rule 6 for the words: another strategy's stop that THIS client placed. Nothing in the
    sentence is new - no client is named and nothing is said about where to cancel it."""
    other = working(100, 'orb_other', client_id=OWN, order_id=12)

    _sent, cancelled, refusal = coordinate(100, [other], 100, 'global')

    assert cancelled == [] and refusal == (
        'DEFERRED: SELL 100 not placed: all 100 held are reserved by working reductions owned elsewhere '
        '[12 (owner orb_other)]; that owner must retire them (or cancel them explicitly) before this close')


def test_the_words_added_to_a_deferral_are_none_a_reply_is_filed_by():
    assert not any(word in NEVER.lower() for word in (
        'unknown', 'deferred', 'partial', 'timeout', 'timed out', 'connection', 'reject', 'refus', 'risk gate',
        'margin', 'leverage'))
    assert not re.search(r'unknown|partial|timeout|timed out|connection|reject|refus|risk gate|margin|leverage',
                         TradeExecutioner._names_competing_order(working(1, client_id=TWS, order_id=0), OWN).lower())


# --- rule 5 ----------------------------------------------------------------------------------

def test_an_exit_whose_position_has_shrunk_is_cut_beside_an_order_typed_into_tws_and_not_without_one(caplog):
    """The owner's answer of 2026-12-15 (C10a), with its own numbers: an exit for 100 is
    sent, the position has meanwhile shrunk to 60, and a hand-typed sell for 10 is working -
    50 are sold, and the cut is a WARNING. With nothing working on that side the position is
    not read at all and the exit goes out as asked (decision 3; unchanged)."""
    typed = working(10, client_id=TWS, order_id=0, perm_id=9001)

    with caplog.at_level(logging.WARNING):
        assert coordinate(60, [typed], 100) == (50.0, [], None)
    assert [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING] == [
        'reduction SELL 100 clamped to 50: 10 reserved by other working reductions or unconfirmed sends']

    assert coordinate(60, [], 100) == (100.0, [], None)


def test_an_order_of_unreadable_size_that_this_client_did_not_place_is_unknown_before_any_cancel():
    """State C8 (not covered by the owner's answer; the standing rule): no size can be read
    off the manual order, so nothing can be said about what is free. Raised in the first
    pass: our own stop is not touched."""
    ours = working(50, 'global', client_id=OWN, order_id=11)
    typed = working(40, client_id=TWS, order_id=0, perm_id=9001)
    typed.order.totalQuantity = None

    sent, cancelled, refusal = coordinate(100, [ours, typed], 100, 'global')

    assert (sent, cancelled, refusal) == (None, [], 'UNKNOWN: competing reduction quantity is unreadable')
    assert ours.orderStatus.status == 'Submitted'
