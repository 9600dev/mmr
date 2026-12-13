"""SPEC: an opening order is judged on every working order the broker reports on its side.

WHY THIS FILE EXISTS
    The concentration cap bounds the POSITION an opening order can leave: what
    is held, the order itself, and what is already working on its side
    ("Working opening orders contribute to aggregate concentration",
    docs/STRATEGY_EXECUTION_CONTRACT.md). The gate compares that figure with a
    fraction of NetLiquidation, so the whole of its protection is the figure.

    The working orders were counted from a list that has one row per
    ``(clientId, orderId)``. An order placed by hand in TWS or the mobile app
    has no API order id - IB reports it with ``orderId`` 0 - so every such
    order of one client was the same row, and of N of them on an instrument
    N - 1 were not counted (BUG-10, reproduced 2026-12-10):

        flat, two manual BUY 400 working, a BUY 100 at 10.00
            judged as 5,000        the book holds 9,000

    Nothing compared the figure with the book. Every test of it had one
    working order, with a number. Since 2026-12 the check reads one row per
    order (``Trader.every_working_order``).

WHAT IS PINNED
    A. For an order that ADDS to the position - flat, or held on its own side
       - on both order paths: it is placed exactly when the holding, the
       order and EVERYTHING working on its side fit under the cap, at the
       price the gate values the order at. "Everything" is this client's own
       working orders, another API client's, and manual ones without an order
       id, however many there are and in whatever order they are read.
       Exactly: it is not refused on less, either, and orders on the other
       side do not count.

    B. No count of working orders stands between a holding and its exit.
       Whatever is working on the side that would ADD to the position - any
       number of orders, of any size, readable or not - an order that reduces
       the position goes out in full, through every door, and the reduction of
       an order that crosses it goes out first and whole.

    NOT pinned here, on purpose. What an exit does about working orders on
    its OWN side that this client did not place: that is the other half of
    BUG-10 and the owner's decision (3); B keeps that side of the book empty.
    And the figure for an order whose position read is on the other side of
    it (the opening half of a crossing order, a position that moved): it is
    never less than it was (tests/test_every_working_order.py), which is a
    statement about a mechanism and not one of record.

    The account is not a unit (tests/gate_money_fixtures.py): 20,000 CAD, cap
    10% = 2,000 CAD, 1 USD = 1.40 CAD, stock 9.90 / 10.10. A BUY at market is
    14.14 CAD a share and a SELL 13.86, so the cap is 141 shares one way and
    144 the other and no whole number of shares sits on it.
"""
import asyncio
import pathlib
import tempfile
from decimal import Decimal

from hypothesis import HealthCheck, event, example, given, settings, strategies as st
from ib_async import Order, OrderStatus, Trade

from gate_money_fixtures import (
    close_trader, direct_order, money_trader, proposal_path_order, resting_order, sent, stock,
)
from trader.messaging.trader_service_api import TraderServiceApi

NET_LIQUIDATION, CAP = 20_000.0, 2_000.0
PER_SHARE = {'BUY': 10.10 * 1.40, 'SELL': 9.90 * 1.40}        # CAD, at the side a market order trades against
OTHER_SIDE = {'BUY': 'SELL', 'SELL': 'BUY'}
DONE = ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive')
MANUAL, OWN, OTHER_CLIENT = 'manual', 'own', 'another client'
_SETTINGS = dict(deadline=None, suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])


def _not_this_clients(trader, kind, action, quantity, index):
    """A working order the session lists and this client did not place: a
    manual one (client id 0, NO order id, a permId of its own) or another API
    client's (its own client id and order number)."""
    client_id, order_id = (0, 0) if kind == MANUAL else (9, 500 + index)
    total = None if quantity is None else Decimal(str(quantity))
    order = Order(orderId=order_id, clientId=client_id, permId=9000 + index, action=action, totalQuantity=total,
                  orderType='LMT', lmtPrice=9.0, account=trader.ib_account, tif='GTC')
    trade = Trade(stock(), order, OrderStatus(orderId=order_id, permId=9000 + index, clientId=client_id,
                                              status='Submitted', filled=Decimal(0), remaining=total))
    trader.elsewhere.append(trade)
    return trade


def _desk(directory, held):
    trader = money_trader(pathlib.Path(directory), positions=[(stock(), held)], net_liquidation=NET_LIQUIDATION)
    trader.elsewhere = []
    own = trader.client.ib.openTrades
    trader.client.ib.openTrades = lambda: [
        *(trade for trade in trader.elsewhere if trade.orderStatus.status not in DONE), *own()]
    return trader


async def _protect(trader, contract, action, quantity):
    return await TraderServiceApi(trader).place_standalone_order(
        contract, action, quantity, 'STP', aux_price=8.0 if action == 'SELL' else 12.0)


DOORS = {'direct': direct_order, 'proposal': proposal_path_order, 'protect': _protect}


# ---------------------------------------------------------------------------
# A. An order that adds is judged on everything working on its side
# ---------------------------------------------------------------------------

def _adding_order_is_placed(path, action, held, working, other_side, quantity):
    """One order that adds to the position, down one path, on a fresh server.
    ``working`` is ``[(who placed it, size)]`` on the order's side, ``other_side``
    the sizes of manual orders on the other. True when it reached the broker."""
    with tempfile.TemporaryDirectory(prefix='mmr-concentration-spec-') as directory:
        trader = _desk(directory, held if action == 'BUY' else -held)
        try:
            resting = []
            for index, (kind, size) in enumerate(working):
                if kind == OWN:
                    resting_order(trader, stock(), action, size, order_id=900 + index)
                    resting.append((action, float(size)))
                else:
                    _not_this_clients(trader, kind, action, size, index)
            for index, size in enumerate(other_side):
                _not_this_clients(trader, MANUAL, OTHER_SIDE[action], size, 100 + index)

            result = asyncio.run(DOORS[path](trader, stock(), action, quantity))

            placed = sent(trader)[len(resting):]
            assert placed in ([], [(action, float(quantity))]), placed
            assert result.is_success() is bool(placed), result.error
            assert all(trade.orderStatus.status == 'Submitted' for trade in trader.elsewhere)
            trader.client.ib.cancelOrder.assert_not_called()
            return bool(placed)
        finally:
            close_trader(trader)


def _fits(action, held, working, quantity):
    return (held + quantity + sum(size for _kind, size in working)) * PER_SHARE[action] <= CAP


@st.composite
def _adds(draw):
    action = draw(st.sampled_from(['BUY', 'SELL']))
    held = draw(st.sampled_from([0, 0, 10, 35]))
    working = draw(st.lists(st.tuples(st.sampled_from([MANUAL, MANUAL, MANUAL, OWN, OTHER_CLIENT]),
                                      st.integers(min_value=1, max_value=45)), max_size=5))
    other_side = draw(st.lists(st.integers(min_value=1, max_value=500), max_size=2))
    room = int(CAP / PER_SHARE[action]) - held - sum(size for _kind, size in working)
    # Half the orders sit on the edge of what is left: the last share that fits, the first that does not.
    quantity = draw(st.one_of(st.sampled_from([room, room + 1]) if room >= 1 else st.just(1),
                              st.integers(min_value=1, max_value=150)))
    return dict(path=draw(st.sampled_from(['direct', 'proposal'])), action=action, held=held,
                working=working, other_side=other_side, quantity=quantity)


def _order(path, action, held, working, quantity, other_side=()):
    return dict(path=path, action=action, held=held, working=list(working), other_side=list(other_side),
                quantity=quantity)


SIXTY_AND_FORTY = [(MANUAL, 60), (MANUAL, 40)]
FOUR_ONES_AND_A_HUNDRED = [(MANUAL, 1), (MANUAL, 1), (MANUAL, 1), (MANUAL, 1), (MANUAL, 100)]
MIXED = [(MANUAL, 40), (OWN, 9), (MANUAL, 30), (OTHER_CLIENT, 20)]


@settings(max_examples=120, **_SETTINGS)
@given(order=_adds())
# The reproduced shape, at the cap, on each path: two manual orders, 60 and 40; 41 more fit, 42 do not.
@example(order=_order('direct', 'BUY', 0, SIXTY_AND_FORTY, 41))
@example(order=_order('direct', 'BUY', 0, SIXTY_AND_FORTY, 42))
@example(order=_order('proposal', 'BUY', 0, SIXTY_AND_FORTY, 42))
@example(order=_order('proposal', 'SELL', 0, SIXTY_AND_FORTY[::-1], 45))
# ... beside this client's own order and another client's, onto a holding: 35 + 99 working + 10 are the cap.
@example(order=_order('direct', 'SELL', 35, MIXED, 10, other_side=[500]))
@example(order=_order('direct', 'SELL', 35, MIXED, 11, other_side=[500]))
# ... and five of them, the largest read last (the one the old list kept): 10 + 104 working + 27 are the cap.
@example(order=_order('proposal', 'BUY', 10, FOUR_ONES_AND_A_HUNDRED, 27, other_side=[500, 500]))
@example(order=_order('proposal', 'BUY', 10, FOUR_ONES_AND_A_HUNDRED, 28, other_side=[500, 500]))
def test_an_order_that_adds_is_placed_exactly_when_it_fits_beside_everything_working_on_its_side(order):
    action, held, working, quantity = order['action'], order['held'], order['working'], order['quantity']
    fits = _fits(action, held, working, quantity)
    manual = sum(1 for kind, _size in working if kind == MANUAL)
    event(f'{"fits" if fits else "does not fit"}; manual orders on its side: {min(manual, 2)}{"+" if manual > 2 else ""}')

    shares = held + quantity + sum(size for _kind, size in working)
    assert _adding_order_is_placed(**order) is fits, (
        f'{action} {quantity} with {held} held and {working} working on its side is '
        f'{shares * PER_SHARE[action]:,.2f} CAD of a {CAP:,.0f} CAD cap')


# ---------------------------------------------------------------------------
# B. No count of working orders stands between a holding and its exit
# ---------------------------------------------------------------------------

@st.composite
def _exits(draw):
    held = draw(st.integers(min_value=1, max_value=120))
    long = draw(st.booleans())
    crossing = draw(st.booleans())
    door = draw(st.sampled_from(['direct', 'proposal'] if crossing else sorted(DOORS)))
    quantity = held + draw(st.integers(min_value=1, max_value=40)) if crossing else draw(st.integers(1, held))
    # Orders on the side that ADDS to the holding: as many and as large as they come, and
    # any of them of a size the broker did not report.
    adding = draw(st.lists(st.one_of(st.integers(min_value=1, max_value=5000), st.none()), max_size=5))
    return dict(door=door, held=held if long else -held, quantity=quantity, adding=adding)


@settings(max_examples=120, **_SETTINGS)
@given(case=_exits())
@example(case=dict(door='direct', held=50, quantity=50, adding=[60, 40]))          # the book of A, at its cap
@example(case=dict(door='proposal', held=-50, quantity=20, adding=[5000, None, 5000]))
@example(case=dict(door='protect', held=100, quantity=100, adding=[None, None]))
@example(case=dict(door='direct', held=100, quantity=140, adding=[None, 5000]))    # crosses: the 100 go out first
def test_an_exit_goes_out_in_full_whatever_is_working_on_the_side_that_adds(case):
    held, quantity = case['held'], case['quantity']
    exit_side = 'SELL' if held > 0 else 'BUY'
    with tempfile.TemporaryDirectory(prefix='mmr-concentration-spec-') as directory:
        trader = _desk(directory, held)
        try:
            for index, size in enumerate(case['adding']):
                _not_this_clients(trader, MANUAL, OTHER_SIDE[exit_side], size, index)

            result = asyncio.run(DOORS[case['door']](trader, stock(), exit_side, quantity))

            placed = sent(trader)
            reduction = float(min(quantity, abs(held)))
            assert placed[:1] == [(exit_side, reduction)], (
                f'{exit_side} {quantity} of {held} held, beside {case["adding"]} on the other side: '
                f'{placed} reached the broker ({result.error})')
            if quantity <= abs(held):
                assert placed == [(exit_side, float(quantity))] and result.is_success(), result.error
            else:
                # The second half opens a position on the exit's side, where nothing else works:
                # it is judged on itself alone and is far inside the cap.
                assert placed[1:] == [(exit_side, float(quantity - abs(held)))], result.error
            assert all(trade.orderStatus.status == 'Submitted' for trade in trader.elsewhere)
            trader.client.ib.cancelOrder.assert_not_called()
        finally:
            close_trader(trader)
