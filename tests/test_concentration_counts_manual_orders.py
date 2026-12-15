"""Manual orders at the concentration check, through both order paths (BUG-10, the half that is repaired).

An order placed by hand in TWS or the mobile app reaches MMR in the
open-order read with no API order id (``orderId`` 0, a ``permId`` of its
own). The list the concentration check counted working orders from holds one
row for ALL such orders of a client, so with two of them on an instrument one
was not counted, and an opening order was admitted on less than the book
holds. ``tests/test_every_working_order.py`` has the reader and the figure on
their own; here the same book is put under the real stack - the RPC handler,
the durable intent, the real ``RiskGate`` and account reader, the chokepoint -
and every statement is made once for ``mmr buy`` / ``sell`` (the direct path)
and once for ``approve`` / the AutoExecutor (the expressive path).

The account is not a unit (``tests/gate_money_fixtures.py``):

    NetLiquidation 20,000 CAD, cap 10% = 2,000 CAD, 1 USD = 1.40 CAD
    stock   bid 9.90   ask 10.10   last 10.00   (USD)

    two manual BUY orders, 60 + 40, are working
    BUY n at market:    (100 + n) x 10.10 x 1.40 <= 2,000   ->   41 placed, 42 refused
    BUY n limit 9.00:   (100 + n) x  9.00 x 1.40 <= 2,000   ->   58 placed, 59 refused
    (counting one of the two, as before: 101 and 118 went out)

One share either side of the boundary is the assertion, exactly as
``tests/test_direct_path_valuation.py`` states it for one numbered order of
100: a hundred shares working are a hundred shares, however many orders they
are and whoever typed them.

AN EXIT IS NOT ASKED. The second half of the file is the other side of the
repair: in the very books in which an opening order is now refused - and in
the book the first design of the repair broke (two manual SELL orders, the
first of unreadable size, then a close of 100) - every exit goes out as it
did, through the direct path, the expressive path and ``protect``.
"""
from decimal import Decimal

import pytest
from ib_async import Order, OrderStatus, Trade

from gate_money_fixtures import (
    ORDER_PATHS, OTHER_ACCOUNT, close_trader, direct_order, money_trader, option, placed,
    proposal_path_order, resting_order, second_stock, sent, stock, submissions,
)
from trader.messaging.trader_service_api import TraderServiceApi

TOO_CONCENTRATED = 'position concentration too high'
# The two answers to an order of unreadable size. The coordinator's, raised as it always was
# when the order is the one the old list keeps; and an unreadable book, for the order that
# list hides - the refusal both order paths have for a book they cannot count.
UNREADABLE = 'competing reduction quantity is unreadable'
UNREADABLE_BOOK = ('concentration unevaluable — UNKNOWN: working orders unreadable: the quantity of a working '
                   'order on this side cannot be read (order id 0, permId 9001)')
DONE = ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive')
PATHS = sorted(ORDER_PATHS)                     # 'direct', 'proposal'


def manual(trader, action, quantity, perm_id, *, contract=None, account=None, status='Submitted',
           order_type='LMT', filled=0, remaining='unfilled'):
    """A manual TWS / mobile order, as the open-order read reports it: client
    id 0, NO API order id, a permId of its own. It is in the session's list of
    open orders and nowhere else: this client did not place it."""
    total = None if quantity is None else Decimal(str(quantity))
    if remaining == 'unfilled':
        remaining = None if total is None else total - Decimal(str(filled))
    order = Order(orderId=0, clientId=0, permId=perm_id, action=action, totalQuantity=total, orderType=order_type,
                  lmtPrice=9.0 if order_type == 'LMT' else None, auxPrice=8.0 if order_type == 'STP' else None,
                  account=account or trader.ib_account, tif='GTC')
    trade = Trade(contract or stock(), order,
                  OrderStatus(orderId=0, permId=perm_id, clientId=0, status=status,
                              filled=Decimal(str(filled)), remaining=remaining))
    trader.manual_orders.append(trade)
    return trade


@pytest.fixture
def desk(tmp_path):
    """``money_trader`` whose session also lists the manual orders a test adds
    (before this client's own, as orders that were there at connect are)."""
    made = []

    def make(**kwargs):
        trader = money_trader(tmp_path / f'desk{len(made)}', net_liquidation=kwargs.pop('net_liquidation', 20_000.0),
                              **kwargs)
        trader.manual_orders = []
        own = trader.client.ib.openTrades
        trader.client.ib.openTrades = lambda: [
            *(trade for trade in trader.manual_orders if trade.orderStatus.status not in DONE), *own()]
        made.append(trader)
        return trader

    yield make
    for trader in made:
        close_trader(trader)


def judged(trader):
    """What the gate is handed for each opening order: (value of the order,
    exposure it leaves), in the account's base currency."""
    seen = []
    evaluate = trader.risk_gate.evaluate

    def recording(**inputs):
        seen.append((inputs['position_value'], inputs['aggregate_position_value']))
        return evaluate(**inputs)

    trader.risk_gate.evaluate = recording
    return seen


def untouched(trader):
    """No manual order was cancelled or changed by anything the test did."""
    trader.client.ib.cancelOrder.assert_not_called()
    return all(trade.orderStatus.status == 'Submitted' for trade in trader.manual_orders)


# ---------------------------------------------------------------------------
# Sixty and forty count a hundred
# ---------------------------------------------------------------------------

# (side of the manual orders and of the opening order, its limit, the last quantity that fits)
BOUNDARIES = [
    pytest.param('BUY', None, 41, id='buy-at-market'),          # 141 x 10.10 x 1.4 = 1,993.74 of 2,000
    pytest.param('BUY', 9.00, 58, id='buy-limit'),              # 158 x  9.00 x 1.4 = 1,990.80
    pytest.param('SELL', None, 44, id='short-at-market'),       # 144 x  9.90 x 1.4 = 1,995.84
    pytest.param('SELL', 12.00, 19, id='short-limit-above'),    # 119 x 12.00 x 1.4 = 1,999.20
]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize(('action', 'limit', 'fits'), BOUNDARIES)
async def test_the_largest_order_that_fits_beside_two_manual_orders_is_placed(desk, path, action, limit, fits):
    trader = desk()
    manual(trader, action, 60, 9001)
    manual(trader, action, 40, 9002)

    result = await ORDER_PATHS[path](trader, stock(), action, fits, limit)

    assert result.is_success(), result.error
    assert sent(trader) == [(action, float(fits))]
    assert untouched(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize(('action', 'limit', 'fits'), BOUNDARIES)
async def test_one_more_share_is_refused_because_both_manual_orders_count(desk, path, action, limit, fits):
    """Judged beside the 40 alone - which is what happened - every one of
    these went out."""
    trader = desk()
    manual(trader, action, 60, 9001)
    manual(trader, action, 40, 9002)

    result = await ORDER_PATHS[path](trader, stock(), action, fits + 1, limit)

    assert not result.is_success() and TOO_CONCENTRATED in result.error, result.error
    assert trader.placed == [] and submissions(trader) == []
    assert getattr(result, 'not_submitted', False) is True
    assert untouched(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('first', [60, 40])
async def test_the_gate_is_handed_the_position_the_book_can_become(desk, path, first):
    """BUY 10 at a limit of 9.00 beside manual BUY 60 and 40, read in either
    order: (10 + 100) x 9.00 x 1.40 = 1,386 CAD. It was 630 or 882, whichever
    of the two had been read last."""
    trader = desk()
    manual(trader, 'BUY', first, 9001)
    manual(trader, 'BUY', 100 - first, 9002)
    seen = judged(trader)

    assert (await ORDER_PATHS[path](trader, stock(), 'BUY', 10, 9.00)).is_success()

    assert seen == [(pytest.approx(126.0), pytest.approx(1386.0))]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('read_first', ['BUY', 'SELL'])
async def test_one_manual_order_on_each_side(desk, path, read_first):
    """The one row the old list keeps is the last manual order READ, whatever
    its side. A single manual BUY 100 was therefore not counted at all for an
    opening BUY when a manual SELL had been read after it (141 shares went out
    where 41 fit) - and counted when it was the one read last."""
    for quantity in (41, 42):
        trader = desk()
        if read_first == 'BUY':
            manual(trader, 'BUY', 100, 9001)
            manual(trader, 'SELL', 30, 9002, order_type='STP')
        else:
            manual(trader, 'SELL', 30, 9001, order_type='STP')
            manual(trader, 'BUY', 100, 9002)
        result = await ORDER_PATHS[path](trader, stock(), 'BUY', quantity)
        assert result.is_success() is (quantity == 41), result.error
        assert sent(trader) == ([('BUY', 41.0)] if quantity == 41 else [])
        assert untouched(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_five_manual_orders(desk, path):
    """BUY 20 at a limit of 9.00 beside manual BUY 5, 10, 20, 40 and 60:
    155 x 12.60 = 1,953 of 2,000 fits, 159 x 12.60 = 2,003.40 does not."""
    for quantity, fits in ((20, True), (24, False)):
        trader = desk()
        for index, size in enumerate((5, 10, 20, 40, 60)):
            manual(trader, 'BUY', size, 9001 + index)
        result = await ORDER_PATHS[path](trader, stock(), 'BUY', quantity, 9.00)
        assert result.is_success() is fits, result.error
        assert sent(trader) == ([('BUY', float(quantity))] if fits else [])


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize(('held', 'action', 'fits'), [
    pytest.param(50, 'BUY', 41, id='adding-to-a-long'),         # (50 + 30 + 20 + 41) x 14.14 = 1,993.74
    pytest.param(-50, 'SELL', 44, id='adding-to-a-short'),      # (50 + 30 + 20 + 44) x 13.86 = 1,995.84
])
async def test_an_add_is_judged_on_the_holding_and_every_manual_order(desk, path, held, action, fits):
    for quantity in (fits, fits + 1):
        trader = desk(positions=[(stock(), held)])
        manual(trader, action, 30, 9001)
        manual(trader, action, 20, 9002)
        result = await ORDER_PATHS[path](trader, stock(), action, quantity)
        assert result.is_success() is (quantity == fits), result.error
        assert sent(trader) == ([(action, float(fits))] if quantity == fits else [])


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_manual_orders_in_a_contract_with_a_multiplier(desk, path):
    """One option contract is 100 shares: 5.10 x 100 x 1.40 = 714 CAD at the
    ask. Two manual BUY 1 are working; 100,000 CAD, cap 10,000: twelve more
    fit (14 x 714 = 9,996), thirteen do not."""
    for quantity in (12, 13):
        trader = desk(net_liquidation=100_000.0)
        manual(trader, 'BUY', 1, 9001, contract=option())
        manual(trader, 'BUY', 1, 9002, contract=option())
        result = await ORDER_PATHS[path](trader, option(), 'BUY', quantity)
        assert result.is_success() is (quantity == 12), result.error
        assert sent(trader) == ([('BUY', 12.0)] if quantity == 12 else [])


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_partly_filled_manual_order_counts_what_is_left_of_it(desk, path):
    """60 of which 20 have filled (they are in the position by now: 20 held),
    and 40: 20 + 40 + 40 + n. 41 fit (141 x 14.14), 42 do not."""
    for quantity in (41, 42):
        trader = desk(positions=[(stock(), 20)])
        manual(trader, 'BUY', 60, 9001, filled=20)
        manual(trader, 'BUY', 40, 9002)
        result = await ORDER_PATHS[path](trader, stock(), 'BUY', quantity)
        assert result.is_success() is (quantity == 41), result.error


# ---------------------------------------------------------------------------
# What was right before, and still is
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_one_manual_order_counts_once_as_it_always_did(desk, path):
    for quantity in (41, 42):
        trader = desk()
        manual(trader, 'BUY', 100, 9001)
        result = await ORDER_PATHS[path](trader, stock(), 'BUY', quantity)
        assert result.is_success() is (quantity == 41), result.error


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('where', ['the other side', 'another instrument', 'the other managed account',
                                   'finished', 'this client\'s own order beside a manual one'])
async def test_orders_that_are_not_this_exposure_leave_the_whole_cap(desk, path, where):
    """141 shares at the ask are 1,993.74 CAD of the 2,000: the whole cap. It
    is still a cap (142 are refused), and it is not spent on two manual
    orders that are somebody else's exposure, or nobody's any more."""
    for quantity in (141, 142):
        trader = desk()
        expected = []
        if where == 'the other side':
            manual(trader, 'SELL', 60, 9001)
            manual(trader, 'SELL', 40, 9002)
        elif where == 'another instrument':
            manual(trader, 'BUY', 60, 9001, contract=second_stock())
            manual(trader, 'BUY', 40, 9002, contract=second_stock())
        elif where == 'the other managed account':
            manual(trader, 'BUY', 60, 9001, account=OTHER_ACCOUNT)
            manual(trader, 'BUY', 40, 9002, account=OTHER_ACCOUNT)
        elif where == 'finished':
            for index, status in enumerate(DONE):
                manual(trader, 'BUY', 60, 9001 + index, status=status)
        else:
            # A numbered order of the other account and a manual one of it: neither is ours.
            resting_order(trader, stock(), 'BUY', 100, account=OTHER_ACCOUNT)
            manual(trader, 'BUY', 40, 9002, account=OTHER_ACCOUNT)
            expected = [('BUY', 100.0)]
        result = await ORDER_PATHS[path](trader, stock(), 'BUY', quantity)
        assert result.is_success() is (quantity == 141), result.error
        assert sent(trader) == expected + ([('BUY', 141.0)] if quantity == 141 else [])


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_numbered_order_and_two_manual_ones_are_three(desk, path):
    """This client's own resting BUY 30 (order 950), then manual BUY 40 and
    30: a hundred working. 41 more fit at the ask, 42 do not."""
    for quantity in (41, 42):
        trader = desk()
        resting_order(trader, stock(), 'BUY', 30)
        manual(trader, 'BUY', 40, 9001)
        manual(trader, 'BUY', 30, 9002)
        result = await ORDER_PATHS[path](trader, stock(), 'BUY', quantity)
        assert result.is_success() is (quantity == 41), result.error


# ---------------------------------------------------------------------------
# A manual order whose size cannot be read
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('unreadable', ['the first read', 'the last read'])
async def test_an_open_beside_a_manual_order_of_unreadable_size_is_refused(desk, path, unreadable):
    """Unknown is not zero. The order read last was always asked (and refused
    the open); the one read first was not counted at all, and BUY 1 went out
    beside it. Either way nothing is sent and the intent can be tried again
    once the order can be read.

    Whether the REPLY says that nothing was sent depends on how the refusal
    leaves the placement. The order read first is refused by the gate and
    RETURNED: the reply says so on both paths. The order read last is refused
    by a raise inside the placement: the reply says so on the direct path
    only. On the approve path the strategy executor acts on that statement
    (it frees the opening's key and stops charging it to the turnover caps),
    so there the trader's journal is the proof and the reply stays silent -
    the owner's decisions 18 and 19 of 2026-12-13; the rule itself is pinned
    in tests/test_intent_exception_arm_statement.py."""
    trader = desk()
    manual(trader, 'BUY', None if unreadable == 'the first read' else 60, 9001)
    manual(trader, 'BUY', None if unreadable == 'the last read' else 40, 9002)

    result = await ORDER_PATHS[path](trader, stock(), 'BUY', 1, 9.00, client_intent_id='the-open')

    assert not result.is_success()
    assert (UNREADABLE_BOOK if unreadable == 'the first read' else UNREADABLE) in result.error, result.error
    assert trader.placed == [] and submissions(trader) == []
    raised_on_the_approve_path = path == 'proposal' and unreadable == 'the last read'
    assert getattr(result, 'not_submitted', False) is (not raised_on_the_approve_path)
    journal = trader.server_order_journal().get('the-open')     # the proof on every path: no order
    assert (journal['status'], journal['orders']) == ('RETRYABLE', [])
    assert untouched(trader)


# ---------------------------------------------------------------------------
# The opening half of a position-crossing order
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_beside_manual_orders_that_hold_the_whole_position_a_crossing_order_sends_neither_half(desk, path):
    """Long 100 with a manual stop for 60 and a manual take-profit for 40
    (both SELL), and SELL 150 is asked: 100 close, 50 open a short.

    Since owner decision 12 (fix unit D38, state F2: "they hold their
    shares ... an MMR exit deferred or cut down around them") the two manual
    orders hold all 100 shares, so the reduction is DEFERRED naming them -
    nothing sent, nothing cancelled - and the opening half is not attempted.

    Until then the reduction went out in full beside them (200 of sells on
    100 held) and only the short was refused, beside the reduction and the
    hundred manual shares: 150 x 13.86 = 2,079 CAD of 2,000."""
    trader = desk(positions=[(stock(), 100)])
    manual(trader, 'SELL', 60, 9001, order_type='STP')
    manual(trader, 'SELL', 40, 9002)

    result = await ORDER_PATHS[path](trader, stock(), 'SELL', 150)

    assert sent(trader) == [] and submissions(trader) == []
    assert not result.is_success()
    assert ('DEFERRED: SELL 100 not placed: all 100 held are reserved by working reductions owned elsewhere '
            '[manual order (permId 9001; owner operator), manual order (permId 9002; owner operator)]') in result.error
    assert untouched(trader)

    # ... and it is the reduction that waits, not the cap that refuses: with room for the short
    # under the cap (where both halves went out before) neither half is sent either.
    roomy = desk(positions=[(stock(), 100)], net_liquidation=21_000.0)      # cap 2,100
    manual(roomy, 'SELL', 60, 9001, order_type='STP')
    manual(roomy, 'SELL', 40, 9002)
    waiting = await ORDER_PATHS[path](roomy, stock(), 'SELL', 150)
    assert not waiting.is_success() and 'DEFERRED: SELL 100 not placed' in waiting.error, waiting.error
    assert sent(roomy) == [] and untouched(roomy)


# ---------------------------------------------------------------------------
# An exit is not asked
# ---------------------------------------------------------------------------

async def protect(trader, contract, action, quantity, **_ignored):
    """`mmr protect`: a standalone stop for a position that exists."""
    return await TraderServiceApi(trader).place_standalone_order(
        contract, action, quantity, 'STP', aux_price=8.0 if action == 'SELL' else 12.0)


EXIT_DOORS = {'direct': direct_order, 'proposal': proposal_path_order, 'protect': protect}


@pytest.mark.asyncio
@pytest.mark.parametrize('door', sorted(EXIT_DOORS))
@pytest.mark.parametrize(('held', 'adds', 'exit_side'), [(50, 'BUY', 'SELL'), (-50, 'SELL', 'BUY')])
async def test_in_the_book_in_which_an_open_is_now_refused_every_exit_goes_out(desk, door, held, adds, exit_side):
    """50 held and two manual orders, 60 + 40, working on the side that ADDS
    to it. One more share on that side is 151 shares, 2,135 CAD (2,093 for a
    short) of a 2,000 CAD cap: refused now (91 shares beside the 40 alone: it
    went out). The whole holding leaves through every door, in that book."""
    trader = desk(positions=[(stock(), held)])
    manual(trader, adds, 60, 9001)
    manual(trader, adds, 40, 9002)

    for path in PATHS:
        refused = await ORDER_PATHS[path](trader, stock(), adds, 1)
        assert not refused.is_success() and TOO_CONCENTRATED in refused.error, refused.error
    assert trader.placed == []

    result = await EXIT_DOORS[door](trader, stock(), exit_side, 50)

    assert result.is_success(), result.error
    assert sent(trader) == [(exit_side, 50.0)]
    assert untouched(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_partial_exit_and_the_reduction_of_a_crossing_order_in_that_book(desk, path):
    """The same book (50 long, manual BUY 60 + 40, any add refused). SELL 20
    goes out. So does SELL 60: 50 close and 10 open a short, which the two
    manual BUY orders - the other side - have nothing to do with."""
    trader = desk(positions=[(stock(), 50)])
    manual(trader, 'BUY', 60, 9001)
    manual(trader, 'BUY', 40, 9002)
    refused = await ORDER_PATHS[path](trader, stock(), 'BUY', 1)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error

    assert (await ORDER_PATHS[path](trader, stock(), 'SELL', 20)).is_success()
    assert sent(trader) == [('SELL', 20.0)]

    crossing = desk(positions=[(stock(), 50)])
    manual(crossing, 'BUY', 60, 9001)
    manual(crossing, 'BUY', 40, 9002)
    assert (await ORDER_PATHS[path](crossing, stock(), 'SELL', 60)).is_success()
    assert sent(crossing) == [('SELL', 50.0), ('SELL', 10.0)]


@pytest.mark.asyncio
@pytest.mark.parametrize('door', sorted(EXIT_DOORS))
@pytest.mark.parametrize('unreadable', ['no quantity', 'remaining is not a number'])
async def test_an_exit_beside_a_manual_order_of_unreadable_size_is_refused_and_nothing_is_sent(desk, door, unreadable):
    """The book that decided how the concentration repair was built. 100
    long; two manual SELL orders without an order id, the FIRST of a size
    that cannot be read; a close of 100.

    AS IT WAS (until fix unit D38): the list reduction coordination read
    held only the second of them (the last one read), and the close went out
    in full. Had that list been given one row per order - the first design
    of the concentration repair - the coordinator would have met the first
    order, could not have read it, and answered UNKNOWN to an exit that was
    sent then; a repair of the OPENING side could not change what an exit
    does, so that list was left alone and the concentration check got a
    reader of its own.

    NOW (owner decision 12, state C8 of D38's brief): what an exit does
    about orders this client did not place has been decided - they hold
    their shares - and coordination reads one row per order. An order of
    unreadable size is then a competing order like any other: 'UNKNOWN:
    competing reduction quantity is unreadable', in the first pass, nothing
    sent and nothing cancelled. C8 is NOT covered by the owner's answer; it
    is built as the standing rule, as planned, and is with the owner."""
    trader = desk(positions=[(stock(), 100)])
    broken = manual(trader, 'SELL', None if unreadable == 'no quantity' else 60, 9001, order_type='STP')
    if unreadable == 'remaining is not a number':
        broken.orderStatus.remaining = float('nan')
    manual(trader, 'SELL', 40, 9002)

    result = await EXIT_DOORS[door](trader, stock(), 'SELL', 100)

    assert not result.is_success()
    assert 'UNKNOWN: competing reduction quantity is unreadable' in result.error, result.error
    assert sent(trader) == [] and submissions(trader) == []
    assert untouched(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_in_that_book_an_order_that_opens_is_what_is_refused(desk, path):
    """Flat, the same two manual SELL orders, SELL 1 to open a short: the
    order read first cannot be counted, so the short is not opened (it was:
    beside the forty)."""
    flat = desk()
    manual(flat, 'SELL', None, 9001, order_type='STP')
    manual(flat, 'SELL', 40, 9002)

    refused = await ORDER_PATHS[path](flat, stock(), 'SELL', 1)

    assert not refused.is_success() and UNREADABLE_BOOK in refused.error, refused.error
    assert flat.placed == [] and getattr(refused, 'not_submitted', False) is True
    assert untouched(flat)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_in_that_book_a_crossing_order_sends_neither_half_and_the_journal_holds_no_order(desk, path):
    """100 long, the same two manual SELL orders, SELL 150. Since D38 (state
    C8, as the test above) the close of 100 is refused exactly as a plain
    close is - 'UNKNOWN: competing reduction quantity is unreadable', before
    anything is sent - and the 50 that would open a short are not attempted.
    The durable intent row holds no broker order.

    (Until D38 the close of 100 went out and only the opening half was not
    placed; the reply was PARTIAL with the outcome of each half.)"""
    held = desk(positions=[(stock(), 100)])
    manual(held, 'SELL', None, 9001, order_type='STP')
    manual(held, 'SELL', 40, 9002)

    crossing = await ORDER_PATHS[path](held, stock(), 'SELL', 150, client_intent_id='the-crossing-order')

    assert placed(held) == [] and submissions(held) == []
    assert not crossing.is_success()
    assert 'UNKNOWN: competing reduction quantity is unreadable' in crossing.error, crossing.error
    assert 'PARTIAL' not in crossing.error
    journal = held.server_order_journal().get('the-crossing-order')
    assert journal['orders'] == []
    assert untouched(held)
