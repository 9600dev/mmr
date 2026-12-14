"""A remembered position row with no size, at the gates and at the broker (BUG-155; owner decision 72).

``tests/test_opening_position.py`` has the rule and the number the gate is
handed. This file puts the same book under the real stack - the RPC handlers,
the durable intent journal, the real ``RiskGate`` and account reader, the
splitter, reduction coordination, the chokepoint - and says, once for
``mmr buy`` / ``sell`` (the direct path) and once for ``approve`` / the
AutoExecutor (the expressive path), what reaches the broker.

THE STATE. ``Trader.get_positions`` answers from MMR's cache before a
connection's first positions sync and when the live read raises. The cache
keeps the last position message of every instrument; if that message carried
no size, the row it serves has none. The exit classifier's reader counts such
a row as nothing held, so every order in the instrument is an OPENING to the
server. The concentration check then judged it as if nothing were held:

    20,000 CAD account, cap 10% = 2,000 CAD, 1 USD = 1.40 CAD, stock 9.90 / 10.10
    150 shares held; BUY 10 limit 9.00
        the row states 150      (150 + 10) x 9.00 x 1.40 = 2,016   refused: over the cap
        the row states no size  (  0 + 10) x 9.00 x 1.40 =   126   PLACED               <- BUG-155
        the position read fails                              NaN   refused: unevaluable

WHAT HOLDS NOW ("Opening side only: a row with no size is unknown for opens").
An order - or the half of one - that the server has classified as opening
exposure, in an instrument one of whose position rows states no size, is
refused with the gate's existing reason for an exposure it cannot value, the
one a failed position read gets. Nothing else changes, and the second half of
this file is that statement measured:

  * every order the server classifies as an EXIT goes out exactly as before,
    in every book - the state above included, where an exit needs a second
    row that does state a size (only a hand-built read has one);
  * the reduction half of a position-crossing order stands when its opening
    half is refused;
  * `protect`, the emergency close and the resize, which never ask for a
    valuation, answer what they answered;
  * a currency pair, whose concentration is not checked, is placed beside a
    size-less row as it was. (When the position read FAILS a pair order is
    refused since the owner's answer of 2026-12-15 - "Refuse, as for stocks":
    tests/test_pair_position_unread.py. That is another change; this one
    gave the pair nothing and took nothing from it.)

THE ONE ORDER THAT IS IN TRUTH A CLOSE. In that state a SELL of a holding the
account really has is an opening to the server - before this change and after
it. It used to pass the opening gates, valued as a new short from flat, and
go out; it is now refused. That is the text of the option the owner chose in
decision 72 ("Newly REFUSED - an opening order in that instrument before the
first positions sync"), and it is pinned here by name so that it cannot be
mistaken for an accident. It ends when the position read states a size: the
same SELL is then an exit and no gate is asked.

THE DIFFERENTIAL. ``Trader._opening_position_read`` is the only thing this
change gave the order path: one position read, answering the position an
opening is valued against (``Trader._opening_position``) and the classifier's
figure of the same rows, which decides whether the working-order book is read.
Putting the classifier's reader back for both on one trader is the tree before
the change (checked against that tree itself: 3,444 scenarios, identical), so
section 6 runs every scenario of a table both ways and holds the difference to
exactly the sentence above.

THE BOOK IS READ AS IT WAS. The first build of this change stopped reading the
working-order book beside a size-less row ("the answer is NaN anyway"). For a
stock that only changed the words of the refusal. For a currency pair, whose
concentration is not looked at, an unreadable book had been the ONLY refusal:
BUY 20,000 EUR.USD at market beside a size-less row, ``openTrades`` raising,
was refused on both paths before and SENT after (found by the review of the
unit). The book is read beside such a row exactly when it was read before, and
sections 3 and 6 hold that: with the book unreadable, nothing at all differs
from the tree before the change.
"""
import ast
import asyncio
import datetime as dt
import math
import pathlib
import re
import sys
import tempfile
from decimal import Decimal
from pathlib import Path

import pytest
from ib_async import Position, Stock

from gate_money_fixtures import (
    ORDER_PATHS, OTHER_ACCOUNT, close_trader, direct_order, money_trader, option, proposal_path_order,
    second_stock, stock, submissions,
)
from ib3_harness import PLACE_ORDER
from ib_boundary_harness import close_trader as close_real_trader, positions_synced, trader_on_real_ib
from non_stock_harness import pair, placed_orders, run, send, started_trader
from non_stock_harness import retire_traders  # noqa: F401  (autouse: stops every Trader that harness built)
from trader.data.event_store import EventType
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.risk_gate import RiskGate, RiskLimits

REPO = pathlib.Path(__file__).resolve().parent.parent
PATHS = sorted(ORDER_PATHS)                      # 'direct', 'proposal'
UNEVALUABLE = 'aggregate position could not be valued'
TOO_CONCENTRATED = 'position concentration too high'
NOT_A_REDUCTION = 'standalone orders are protective/exit-class only'
SENTINEL = sys.float_info.max
S, O, OPT = stock(), second_stock(), option()


# ---------------------------------------------------------------------------
# What the position read answers
# ---------------------------------------------------------------------------

def _the_brokers_table(trader, rows, synced=True):
    """The live table: ``rows`` of the pinned account and a large position of
    the other managed account in every instrument, listed per account as
    ib_async lists them. ``synced``: this connection has completed its
    positions sync."""
    trader.rows = [Position(trader.ib_account, contract, size, 10.0) for contract, size in rows]
    trader.rows += [Position(OTHER_ACCOUNT, contract, 5_000_000.0, 10.0) for contract in (S, O, OPT)]
    broker = trader.client.ib
    broker.positions = lambda account='': [row for row in trader.rows if not account or row.account == account]
    trader._positions_synced_ib = broker if synced else None


def _remembered(trader, rows):
    """MMR's cache: the last position message of each instrument."""
    for account, contract, size in rows:
        trader.portfolio.add_position(Position(account or trader.ib_account, contract, size, 10.0))


def book(live=(), cache=(), synced=True, fails=False, hand_built=None, unreadable=False, no_orders_listed=False):
    """A position book, as a function that arranges a trader's read of it.
    ``no_orders_listed``: and the session cannot list its open orders - the
    working-order book is unreadable."""
    def arrange(trader):
        if no_orders_listed:
            def unlisted():
                raise ConnectionError('socket closed')
            trader.client.ib.openTrades = unlisted
        _the_brokers_table(trader, live, synced)
        _remembered(trader, cache)
        if fails:
            def failed(account=''):
                raise ConnectionError('socket closed')
            trader.client.ib.positions = failed
        if hand_built is not None:
            built = [Position(trader.ib_account, contract, size, 10.0) for contract, size in hand_built]
            trader.get_positions = lambda: list(built)
        if unreadable:
            def raises():
                raise ConnectionError('positions unreadable')
            trader.get_positions = raises
    return arrange


# The state of the defect: the connection has not synced and the cache's last
# word on the instrument is a message without a size.
NO_SIZE = book(synced=False, cache=[(None, S, None)])
# ... and the working-order book cannot be read.
NO_SIZE_AND_NO_BOOK = book(synced=False, cache=[(None, S, None)], no_orders_listed=True)


def _as_the_real_store_selects(store):
    """The review harness's in-memory event store compares an event's time
    BEFORE its type, and a lifecycle event (an order cancelled) carries an
    aware UTC time where the gate asks with a naive one: after any cancel,
    every later gate evaluation raises TypeError on that fake. The real store
    selects in SQL, by type and then by time; so does this."""
    def naive(moment):
        return moment.replace(tzinfo=None) if getattr(moment, 'tzinfo', None) else moment

    def query_since(since, event_type=None):
        return [event for event in store.events
                if (event_type is None or event.event_type == event_type)
                and naive(event.timestamp) >= naive(since)]

    store.query_since = query_since


@pytest.fixture
def desk(tmp_path):
    """The money harness's journaled trader (20,000 CAD unless stated), its
    position read arranged by a ``book``."""
    made = []

    def make(arrange=None, **kwargs):
        trader = money_trader(tmp_path / f'desk{len(made)}',
                              net_liquidation=kwargs.pop('net_liquidation', 20_000.0), **kwargs)
        _as_the_real_store_selects(trader.event_store)
        trader.executioner._cancel_wait_timeout = 0.3
        (arrange or book())(trader)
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


def the_classifiers_reader_put_back(trader):
    """The tree before this change: the concentration check read the exit
    classifier's figure. (Measured against that tree: identical in all 3,444
    scenarios of the unit's differential.)"""
    trader._opening_position_read = lambda conid: (trader._signed_position(conid),) * 2
    return trader


def at_the_broker(trader):
    """Every order the fake broker received, with what the server called it:
    'MKT SELL 100 AUDIT [exit]', 'LMT BUY 10 AUDIT limit 9 [open]'."""
    stamps = {event.order_id: bool(event.metadata.get('exit_class'))
              for event in trader.event_store.events if event.event_type == EventType.ORDER_SUBMITTED}
    lines = []
    for trade in trader.placed:
        order = trade.order
        line = f'{order.orderType} {order.action} {float(order.totalQuantity):g} {trade.contract.symbol}'
        if order.orderType == 'LMT':
            line += f' limit {float(order.lmtPrice):g}'
        if order.orderType in ('STP', 'TRAIL') and order.auxPrice is not None and float(order.auxPrice) < 1e300:
            line += f' stop {float(order.auxPrice):g}'
        if order.parentId:
            line += ' (leg)'
        lines.append(f'{line} [{"exit" if stamps.get(order.orderId) else "open"}]')
    return lines


def cancels(trader):
    return [call.args[0].orderId for call in trader.client.ib.cancelOrder.call_args_list]


# ---------------------------------------------------------------------------
# 1. Newly refused: an opening beside a row with no size
# ---------------------------------------------------------------------------

OPENINGS = [
    pytest.param('BUY', 10, None, id='buy-at-market'),
    pytest.param('BUY', 10, 9.00, id='buy-limit'),
    pytest.param('SELL', 10, None, id='sell-at-market'),
    pytest.param('SELL', 10, 12.00, id='sell-limit'),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize(('action', 'quantity', 'limit'), OPENINGS)
async def test_an_opening_beside_a_remembered_row_with_no_size_is_refused_as_unevaluable(
        desk, path, action, quantity, limit):
    trader = desk(NO_SIZE)
    assert [(p.contract.conId, p.position) for p in trader.get_positions()] == [(S.conId, None)]
    seen = judged(trader)

    result = await ORDER_PATHS[path](trader, S, action, quantity, limit)

    assert not result.is_success() and UNEVALUABLE in str(result.error), result.error
    assert trader.placed == [] and submissions(trader) == []
    assert getattr(result, 'not_submitted', False) is True              # nothing was sent, and the reply says so
    (value, exposure), = seen
    assert value > 0 and math.isnan(exposure)                           # the order could be valued; what it leaves could not
    trader.client.ib.cancelOrder.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_it_is_the_refusal_a_failed_position_read_already_gets(desk, path):
    """Same words, same flag, nothing sent: "unknown" has one meaning at the
    gate, however the position came to be unknown."""
    replies = []
    for arrange in (NO_SIZE, book(unreadable=True)):
        trader = desk(arrange)
        result = await ORDER_PATHS[path](trader, S, 'BUY', 10, 9.00)
        assert trader.placed == []
        replies.append((result.is_success(), str(result.error).splitlines()[0].split(': ', 2)[-1],
                        getattr(result, 'not_submitted', False)))
    assert replies[0] == replies[1]
    assert replies[0][0] is False and UNEVALUABLE in replies[0][1] and replies[0][2] is True


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_figures_of_the_defect_at_the_gate(desk, path):
    """150 held, BUY 10 at a limit of 9.00 (the module docstring's table)."""
    # the size stated: judged on 160 shares, over the cap
    stated = desk(book(synced=False, cache=[(None, S, 150)]))
    seen = judged(stated)
    result = await ORDER_PATHS[path](stated, S, 'BUY', 10, 9.00)
    assert not result.is_success() and TOO_CONCENTRATED in str(result.error)
    assert seen == [(pytest.approx(126.0), pytest.approx(2016.0))] and stated.placed == []

    # no size: it was judged on the ten shares alone, and placed
    before = the_classifiers_reader_put_back(desk(NO_SIZE))
    seen = judged(before)
    assert (await ORDER_PATHS[path](before, S, 'BUY', 10, 9.00)).is_success()
    assert seen == [(pytest.approx(126.0), pytest.approx(126.0))]
    assert at_the_broker(before) == ['LMT BUY 10 AUDIT limit 9 [open]']

    # ... and is refused now
    now = desk(NO_SIZE)
    result = await ORDER_PATHS[path](now, S, 'BUY', 10, 9.00)
    assert not result.is_success() and UNEVALUABLE in str(result.error) and now.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize(('held', 'action', 'limit', 'exposure'), [
    pytest.param(100, 'BUY', 9.00, (100 + 10) * 9.00 * 1.40, id='a-buy-limit-beside-a-long'),       # 1,386 CAD
    pytest.param(100, 'BUY', None, (100 + 10) * 10.10 * 1.40, id='a-buy-at-market-beside-a-long'),
    pytest.param(-30, 'SELL', None, (30 + 10) * 9.90 * 1.40, id='a-sell-beside-a-short'),
])
async def test_with_the_size_stated_the_same_order_is_valued_on_what_is_held_and_the_order(
        desk, path, held, action, limit, exposure):
    """The control: a remembered row that states its size is believed as it
    always was, and an add is judged on held + order."""
    trader = desk(book(synced=False, cache=[(None, S, held)]))
    seen = judged(trader)
    result = await ORDER_PATHS[path](trader, S, action, 10, limit)
    assert result.is_success(), result.error
    assert [aggregate for _, aggregate in seen] == [pytest.approx(exposure)]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('size', [Decimal('sNaN'), 'abc'], ids=['a signalling NaN', 'text'])
async def test_a_hand_built_size_that_is_not_a_number_never_reaches_the_valuation(desk, path, size):
    """No wire message carries such a size. With one in a hand-built read the
    exit classifier's reader - asked first on both paths - raises the
    conversion's own error, as it always did: the order is refused in those
    words and the opening side's reader is not asked at all."""
    trader = desk(book(hand_built=[(S, size)]))
    asked = []
    reader = trader._opening_position_read
    trader._opening_position_read = lambda conid: asked.append(conid) or reader(conid)

    result = await ORDER_PATHS[path](trader, S, 'BUY', 10, 9.00)

    assert not result.is_success() and 'convert' in str(result.error), result.error
    assert UNEVALUABLE not in str(result.error)
    assert asked == [] and trader.placed == []


# ---------------------------------------------------------------------------
# 2. What is flat is still flat
# ---------------------------------------------------------------------------

FLAT = {
    'synced, nothing listed': book(),
    'synced, nothing listed, whatever the cache remembers': book(cache=[(None, S, None)]),
    'not synced, nothing remembered': book(synced=False),
    'not synced, the last word is a zero': book(synced=False, cache=[(None, S, Decimal('0'))]),
    'not synced, a size-less row of another instrument': book(synced=False, cache=[(None, O, None)]),
    'not synced, a size-less row of the other account': book(synced=False, cache=[(OTHER_ACCOUNT, S, None)]),
    'not synced, the live table already lists another instrument': book(
        synced=False, live=[(O, 50)], cache=[(None, S, None)]),
    'the read fails, nothing remembered': book(fails=True),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('state', sorted(FLAT))
async def test_an_opening_from_flat_is_placed_and_judged_on_itself(desk, path, state):
    """"No row" and "a row that says zero" are flat. Only a row that is there
    and states nothing is unknown - of THIS instrument, in THIS account, and
    only while the cache is what answers."""
    trader = desk(FLAT[state])
    seen = judged(trader)
    result = await ORDER_PATHS[path](trader, S, 'BUY', 10, 9.00)
    assert result.is_success(), result.error
    assert at_the_broker(trader) == ['LMT BUY 10 AUDIT limit 9 [open]']
    assert seen == [(pytest.approx(126.0), pytest.approx(126.0))]


# ---------------------------------------------------------------------------
# 3. Instruments that are not stocks
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_option_opening_beside_a_size_less_option_row_is_refused(desk, path):
    """One contract is 100 shares: 5.00 x 100 x 1.40 = 700 CAD at a limit of
    5.00, of a 10,000 cap. Placed from flat; refused beside a row of the
    option that states no size; an order in the UNDERLYING is not touched by
    that row."""
    flat = desk(book(synced=False), net_liquidation=100_000.0)
    assert (await ORDER_PATHS[path](flat, OPT, 'BUY', 1, 5.00)).is_success()

    trader = desk(book(synced=False, cache=[(None, OPT, None)]), net_liquidation=100_000.0)
    result = await ORDER_PATHS[path](trader, OPT, 'BUY', 1, 5.00)
    assert not result.is_success() and UNEVALUABLE in str(result.error) and trader.placed == []
    assert (await ORDER_PATHS[path](trader, S, 'BUY', 10, 9.00)).is_success()
    assert at_the_broker(trader) == ['LMT BUY 10 AUDIT limit 9 [open]']


def _a_pair_beside(unknown, book_unreadable=False, before=False):
    """The non-stock harness's trader for EUR.USD (1,000,000 account), its
    position read answering a row with no size or failing, and - when asked -
    a session whose open orders cannot be listed. ``before``: with the
    classifier's reader put back."""
    contract = pair()
    trader = started_trader(contract, held=0, portfolio_value=1_000_000)
    if unknown == 'a row with no size':
        trader.get_positions = lambda: [Position(trader.ib_account, contract, None, 1.0)]
    else:
        def failed():
            raise ConnectionError('positions unavailable')
        trader.get_positions = failed
    if book_unreadable:
        def unlisted():
            raise ConnectionError('socket closed')
        trader.client.ib.openTrades = unlisted
    return (the_classifiers_reader_put_back(trader) if before else trader), contract


@pytest.mark.parametrize('path', ['direct', 'expressive'])
def test_a_currency_pair_beside_a_size_less_row_is_placed_as_it_was(path):
    """A pair's concentration is not checked (owner decision 18 pins that
    exemption), so the exposure - a number or not - is never looked at: an
    opening pair order beside a size-less row goes out. This change adds no
    check of its own.

    Until 2026-12-15 this test also said "exactly as it does when the
    position cannot be read at all". That half is no longer so: the owner
    answered that a pair order is refused while the position read FAILS
    ("Refuse, as for stocks"), and the test below says it. A size-less row
    is not that state, and is not covered by that answer."""
    trader, contract = _a_pair_beside('a row with no size')
    result = run(send(trader, path, contract, 'BUY', 20_000))
    assert result.is_success(), result.error
    assert placed_orders(trader) == [('BUY', 20_000.0, 'MKT')]


@pytest.mark.parametrize('path', ['direct', 'expressive'])
def test_a_currency_pair_whose_position_read_fails_is_refused_for_the_position(path):
    """Owner's answer of 2026-12-15 (question 15): refused "with the reason
    'the position could not be read'" - where this cell was "placed as it
    is". The rule and its edges: tests/test_pair_position_unread.py."""
    trader, contract = _a_pair_beside('the read fails')
    result = run(send(trader, path, contract, 'BUY', 20_000))
    assert not result.is_success() and 'the position could not be read' in str(result.error), result.error
    assert placed_orders(trader) == []


@pytest.mark.parametrize('path', ['direct', 'expressive'])
def test_a_currency_pair_beside_a_size_less_row_is_still_refused_when_the_working_orders_cannot_be_read(path):
    """... and it takes no check away. The exposure of a pair is never looked
    at, but computing it reads the working-order book, and a book that cannot
    be read refuses the order - beside a size-less row as beside any position
    that was read. The first build of this change left the book unread there
    ("the answer is NaN anyway") and this order was SENT. Refused, in the
    words it was refused in before, and nothing at the broker."""
    replies = []
    for before in (True, False):
        trader, contract = _a_pair_beside('a row with no size', book_unreadable=True, before=before)
        result = run(send(trader, path, contract, 'BUY', 20_000))
        assert not result.is_success(), 'a pair order was sent with the working-order book unreadable'
        assert placed_orders(trader) == []
        assert 'concentration unevaluable' in str(result.error), result.error
        assert 'UNKNOWN: working orders unreadable' in str(result.error), result.error
        replies.append((str(result.error).splitlines()[0], getattr(result, 'not_submitted', None)))
    assert replies[0] == replies[1]


@pytest.mark.parametrize('path', ['direct', 'expressive'])
def test_a_currency_pair_whose_position_read_fails_is_refused_whatever_the_book(path):
    """The neighbouring cell. With the position read FAILED the book is not
    consulted - by either reader - so an unreadable book refuses nothing
    there, and until 2026-12-15 the pair order was PLACED "whatever the
    order book says" (this test said so, and the cell went to the owner as
    question 15). The answer: "Refuse, as for stocks". It is refused for the
    position, not for the book, with either reader."""
    for before in (True, False):
        trader, contract = _a_pair_beside('the read fails', book_unreadable=True, before=before)
        result = run(send(trader, path, contract, 'BUY', 20_000))
        assert not result.is_success(), 'a pair order was sent while its position could not be read'
        assert 'the position could not be read' in str(result.error), result.error
        assert 'working orders unreadable' not in str(result.error)
        assert placed_orders(trader) == []


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize(('action', 'quantity', 'limit'), OPENINGS)
async def test_a_stock_opening_beside_a_size_less_row_and_an_unreadable_book_is_refused_for_the_book_as_it_was(
        desk, path, action, quantity, limit):
    """Refused before for the book, refused now for the book: the same first
    line, nothing sent, and the gate is not asked (the read of the book comes
    before it)."""
    replies = []
    for before in (True, False):
        trader = desk(NO_SIZE_AND_NO_BOOK)
        if before:
            the_classifiers_reader_put_back(trader)
        seen = judged(trader)
        result = await ORDER_PATHS[path](trader, S, action, quantity, limit)
        assert not result.is_success() and 'working orders unreadable' in str(result.error), result.error
        assert trader.placed == [] and submissions(trader) == [] and seen == []
        replies.append((_INTENT_ID.sub('*', str(result.error)).splitlines()[0],
                        getattr(result, 'not_submitted', None)))
    assert replies[0] == replies[1]


# ---------------------------------------------------------------------------
# 4. Exits, in the state in which an opening is refused
# ---------------------------------------------------------------------------

# A book only a hand-built read produces: two records of the instrument, one
# of which states no size. The classifier counts what is stated.
LONG_100_AND_A_SIZE_LESS_ROW = book(hand_built=[(S, 100), (S, None)])
SHORT_40_AND_A_SIZE_LESS_ROW = book(hand_built=[(S, None), (S, -40)])


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize(('arrange', 'action', 'quantity', 'sent'), [
    pytest.param(LONG_100_AND_A_SIZE_LESS_ROW, 'SELL', 100, 'MKT SELL 100 AUDIT [exit]', id='a-plain-close'),
    pytest.param(LONG_100_AND_A_SIZE_LESS_ROW, 'SELL', 60, 'MKT SELL 60 AUDIT [exit]', id='a-partial-close'),
    pytest.param(SHORT_40_AND_A_SIZE_LESS_ROW, 'BUY', 40, 'MKT BUY 40 AUDIT [exit]', id='the-cover-of-a-short'),
    pytest.param(SHORT_40_AND_A_SIZE_LESS_ROW, 'BUY', 15, 'MKT BUY 15 AUDIT [exit]', id='a-partial-cover'),
])
async def test_an_exit_goes_out_in_the_very_book_in_which_an_opening_is_refused(
        desk, path, arrange, action, quantity, sent):
    trader = desk(arrange)
    seen = judged(trader)
    # the opening, in this book: refused
    opening = 'BUY' if action == 'SELL' else 'SELL'
    refused = await ORDER_PATHS[path](trader, S, opening, 10)
    assert not refused.is_success() and UNEVALUABLE in str(refused.error) and trader.placed == []
    seen.clear()

    result = await ORDER_PATHS[path](trader, S, action, quantity)

    assert result.is_success(), result.error
    assert at_the_broker(trader) == [sent]
    assert seen == []                                # no gate was asked about the exit


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_exit_with_no_risk_gate_at_all_still_goes_out_there(desk, path):
    trader = desk(LONG_100_AND_A_SIZE_LESS_ROW)
    trader.risk_gate = None
    result = await ORDER_PATHS[path](trader, S, 'SELL', 100)
    assert result.is_success(), result.error
    assert at_the_broker(trader) == ['MKT SELL 100 AUDIT [exit]']


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_reduction_of_a_crossing_order_stands_and_its_opening_half_is_refused(desk, path):
    """SELL 150 over the stated 100: 100 close, 50 would open a short beside a
    row of unknown size. The reduction goes first and is placed; the opening
    half is refused like any refused remainder."""
    trader = desk(LONG_100_AND_A_SIZE_LESS_ROW)

    result = await ORDER_PATHS[path](trader, S, 'SELL', 150)

    assert at_the_broker(trader) == ['MKT SELL 100 AUDIT [exit]']
    assert 'PARTIAL' in str(result.error) and UNEVALUABLE in str(result.error), result.error
    outcome = result.execution_outcome if hasattr(result, 'execution_outcome') else result.obj
    assert outcome['reduction']['status'] == 'SUBMITTED' and outcome['reduction']['quantity'] == 100.0
    assert outcome['opening']['status'] == 'REJECTED' and outcome['opening']['quantity'] == 50.0

    # before: both halves went out
    before = the_classifiers_reader_put_back(desk(LONG_100_AND_A_SIZE_LESS_ROW))
    assert (await ORDER_PATHS[path](before, S, 'SELL', 150)).is_success()
    assert at_the_broker(before) == ['MKT SELL 100 AUDIT [exit]', 'MKT SELL 50 AUDIT [open]']


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_exit_beside_its_own_working_stop_displaces_it_as_before(desk, path):
    trader = desk(LONG_100_AND_A_SIZE_LESS_ROW)
    stop = await TraderServiceApi(trader).place_standalone_order(S, 'SELL', 100, 'STP', aux_price=8.0)
    assert stop.is_success(), stop.error

    result = await ORDER_PATHS[path](trader, S, 'SELL', 100)

    assert result.is_success(), result.error
    assert at_the_broker(trader) == ['STP SELL 100 AUDIT stop 8 [exit]', 'MKT SELL 100 AUDIT [exit]']
    assert cancels(trader) == [1]
    assert any('cancelled working STP SELL 100' in line for line in result.warnings)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_exit_in_another_instrument_is_untouched_by_a_size_less_row_here(desk, path):
    trader = desk(book(synced=False, cache=[(None, S, None), (None, O, 50)]))
    seen = judged(trader)
    result = await ORDER_PATHS[path](trader, O, 'SELL', 50)
    assert result.is_success(), result.error
    assert at_the_broker(trader) == ['MKT SELL 50 OTHER [exit]'] and seen == []


@pytest.mark.asyncio
async def test_protect_and_the_emergency_close_answer_what_they_answered(desk):
    """Neither asks for a valuation. With the stated 100 beside the size-less
    row `protect` places its stop, and the emergency close - which adds the
    rows up for itself - has "no confirmed broker inventory", as it always
    had. (The resize makes a positions request of its own; it is in the
    table of section 6 with the other two.)"""
    api_of = TraderServiceApi
    trader = desk(LONG_100_AND_A_SIZE_LESS_ROW)
    stop = await api_of(trader).place_standalone_order(S, 'SELL', 100, 'STP', aux_price=8.0)
    assert stop.is_success() and at_the_broker(trader) == ['STP SELL 100 AUDIT stop 8 [exit]']

    trader = desk(LONG_100_AND_A_SIZE_LESS_ROW)
    emergency = await api_of(trader).emergency_close_position(S.conId, 100.0, 'orb_x', 'emergency-1')
    assert not emergency.is_success() and 'no confirmed broker inventory' in str(emergency.error)
    assert trader.placed == []

    # In the state itself - one row, no size - the classifier reads flat, so a
    # stop is "not a reduction" and the emergency close has nothing to act on.
    trader = desk(NO_SIZE)
    stop = await api_of(trader).place_standalone_order(S, 'SELL', 100, 'STP', aux_price=8.0)
    assert not stop.is_success() and NOT_A_REDUCTION in str(stop.error)
    emergency = await api_of(trader).emergency_close_position(S.conId, 100.0, 'orb_x', 'emergency-1')
    assert not emergency.is_success() and 'no confirmed broker inventory' in str(emergency.error)
    assert trader.placed == [] and cancels(trader) == []


# ---------------------------------------------------------------------------
# 5. The one order that is in truth a close
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_sell_of_a_real_holding_is_an_opening_in_that_state_and_is_refused_until_the_size_is_stated(
        desk, path):
    """THE ACCEPTED DIFFERENCE, by name. The account holds 100; the connection
    has not synced and the cache's last word is a message with no size. To the
    server a SELL 100 is an opening - it was before this change too: it went
    out through the opening gates, valued as a new short from flat, and was
    never stamped an exit. It is refused now, as "an opening order in that
    instrument before the first positions sync" (the text of the option the
    owner chose in decision 72), and nothing is cancelled for it.

    It ends with the state. Once the read states the size the same SELL is
    classified as an exit, no gate is asked, and it goes out."""
    # before this change
    before = the_classifiers_reader_put_back(desk(NO_SIZE))
    seen = judged(before)
    assert (await ORDER_PATHS[path](before, S, 'SELL', 100)).is_success()
    assert at_the_broker(before) == ['MKT SELL 100 AUDIT [open]']           # an opening to the server, gated
    assert seen == [(pytest.approx(1386.0), pytest.approx(1386.0))]         # ... as a short of 100 from flat

    # now
    trader = desk(NO_SIZE)
    seen = judged(trader)
    result = await ORDER_PATHS[path](trader, S, 'SELL', 100)
    assert not result.is_success() and UNEVALUABLE in str(result.error)
    assert getattr(result, 'not_submitted', False) is True
    assert trader.placed == [] and cancels(trader) == []
    assert trader.order_reduces_exposure(S, 'SELL', 100) is False           # the classifier, as it was

    # the positions sync completes: the broker lists the 100
    _the_brokers_table(trader, [(S, 100)], synced=True)
    seen.clear()
    result = await ORDER_PATHS[path](trader, S, 'SELL', 100)
    assert result.is_success(), result.error
    assert at_the_broker(trader) == ['MKT SELL 100 AUDIT [exit]'] and seen == []


@pytest.mark.asyncio
async def test_with_proposal_approval_required_that_sell_was_never_placed_by_the_direct_path(desk):
    """The running configuration. A direct order no share of which reduces the
    position the server reads is refused at the RPC gate, before and after:
    with approval required the newly refused orders are the ones that arrive
    with an approved proposal."""
    for arrange in (the_classifiers_reader_put_back, lambda trader: trader):
        trader = arrange(desk(NO_SIZE))
        trader.require_proposal_approval = True
        result = await direct_order(trader, S, 'SELL', 100)
        assert not result.is_success() and 'require_proposal_approval is true' in str(result.error)
        refused = await proposal_path_order(trader, S, 'SELL', 100)
        assert not refused.is_success() and 'Opening authorization refused' in str(refused.error)
        assert trader.placed == []


# ---------------------------------------------------------------------------
# 6. The differential: the classifier's reader put back, scenario by scenario
# ---------------------------------------------------------------------------

BOOKS = {
    'synced: flat': book(),
    'synced: long 100': book(live=[(S, 100)]),
    'synced: short 100': book(live=[(S, -100)]),
    'synced: long 100, the cache remembers a size-less row': book(live=[(S, 100)], cache=[(None, S, None)]),
    'synced: flat, the cache remembers a size-less row': book(cache=[(None, S, None)]),
    'not synced: nothing remembered': book(synced=False),
    'not synced: remembers long 100': book(synced=False, cache=[(None, S, 100)]),
    'not synced: remembers short 100': book(synced=False, cache=[(None, S, -100)]),
    'not synced: remembers a size-less row': NO_SIZE,
    'not synced: remembers a zero row': book(synced=False, cache=[(None, S, Decimal('0'))]),
    'not synced: remembers a size-less row of the other stock only': book(synced=False, cache=[(None, O, None)]),
    'not synced: remembers a size-less row of the other account only': book(
        synced=False, cache=[(OTHER_ACCOUNT, S, None)]),
    'not synced: remembers a size-less option row': book(synced=False, cache=[(None, OPT, None)]),
    'not synced: the live table lists the other stock, the cache a size-less row': book(
        synced=False, live=[(O, 50)], cache=[(None, S, None)]),
    'the read fails: remembers a size-less row': book(fails=True, cache=[(None, S, None)]),
    'the read fails: remembers long 100': book(fails=True, cache=[(None, S, 100)]),
    'hand-built: [NaN]': book(hand_built=[(S, float('nan'))]),
    'hand-built: [inf]': book(hand_built=[(S, float('inf'))]),
    'hand-built: [the unset sentinel]': book(hand_built=[(S, SENTINEL)]),
    'hand-built: [100, no size]': LONG_100_AND_A_SIZE_LESS_ROW,
    'hand-built: [no size, -40]': SHORT_40_AND_A_SIZE_LESS_ROW,
    'hand-built: [no size, no size]': book(hand_built=[(S, None), (S, None)]),
    'hand-built: [a signalling NaN]': book(hand_built=[(S, Decimal('sNaN'))]),
    'the read raises and so does the cache': book(unreadable=True),
}
# The books in which a position row of some instrument states no size when
# the order arrives: nowhere else may anything differ.
WITH_A_SIZE_LESS_ROW = {
    'not synced: remembers a size-less row': {S.conId},
    'not synced: remembers a size-less row of the other stock only': {O.conId},
    'not synced: remembers a size-less option row': {OPT.conId},
    'the read fails: remembers a size-less row': {S.conId},
    'hand-built: [100, no size]': {S.conId},
    'hand-built: [no size, -40]': {S.conId},
    'hand-built: [no size, no size]': {S.conId},
}


def _direct(contract, action, quantity, limit=None, **kwargs):
    return lambda trader: direct_order(trader, contract, action, quantity, limit, **kwargs)


def _proposal(contract, action, quantity, limit=None, **kwargs):
    return lambda trader: proposal_path_order(trader, contract, action, quantity, limit, **kwargs)


def _api(call):
    return lambda trader: call(TraderServiceApi(trader))


def _approval_required(order):
    async def sent(trader):
        trader.require_proposal_approval = True
        return await order(trader)
    return sent


SHAPES = [('BUY', 10, None), ('BUY', 10, 9.0), ('SELL', 10, None), ('SELL', 60, None), ('SELL', 100, None),
          ('SELL', 150, None), ('BUY', 100, None), ('BUY', 150, None)]
ORDERS = {}
for _action, _quantity, _limit in SHAPES:
    _named = f'{_action} {_quantity} ' + ('MKT' if _limit is None else f'LMT {_limit:g}')
    ORDERS[f'direct {_named}'] = _direct(S, _action, _quantity, _limit)
    ORDERS[f'proposal-path {_named}'] = _proposal(S, _action, _quantity, _limit)
ORDERS.update({
    'direct BUY for an amount of 1000': _direct(S, 'BUY', None, amount=1000.0),
    'proposal-path BUY 10 LMT 9 with a bracket': _proposal(S, 'BUY', 10, spec={
        'order_type': 'LIMIT', 'limit_price': 9.0, 'exit_type': 'BRACKET',
        'take_profit_price': 11.0, 'stop_loss_price': 8.0}),
    'proposal-path SELL 100 MKT for a strategy': _proposal(S, 'SELL', 100, algo_name='orb_x'),
    'approval required: direct SELL 100 MKT': _approval_required(_direct(S, 'SELL', 100)),
    'approval required: direct SELL 150 MKT': _approval_required(_direct(S, 'SELL', 150)),
    'approval required: proposal-path SELL 150 MKT, no proposal': _approval_required(_proposal(S, 'SELL', 150)),
    'protect SELL 100 STP 8': _api(lambda api: api.place_standalone_order(S, 'SELL', 100, 'STP', aux_price=8.0)),
    'protect BUY 100 STP 12': _api(lambda api: api.place_standalone_order(S, 'BUY', 100, 'STP', aux_price=12.0)),
    'emergency close 100': _api(lambda api: api.emergency_close_position(S.conId, 100.0, 'orb_x', 'emergency-1')),
    'resize to 50': _api(lambda api: api.resize_position(S, 50, client_intent_id='resize-1')),
    'other stock: direct BUY 10 MKT': _direct(O, 'BUY', 10),
    'other stock: proposal-path SELL 50 MKT': _proposal(O, 'SELL', 50),
    'option: direct BUY 1 LMT 5': _direct(OPT, 'BUY', 1, 5.0),
    'option: proposal-path SELL 1 MKT': _proposal(OPT, 'SELL', 1),
})
# What is working when the order arrives: placed while the book read
# "long 100", before the book of the scenario is arranged.
BESIDE = {
    'own stop for 100': _api(lambda api: api.place_standalone_order(S, 'SELL', 100, 'STP', aux_price=8.0)),
    'a strategy stop for 100': _api(lambda api: api.place_standalone_order(
        S, 'SELL', 100, 'STP', aux_price=8.0, order_ref='orb_x')),
}
BESIDE_ORDERS = ['direct SELL 100 MKT', 'proposal-path SELL 100 MKT', 'direct SELL 150 MKT',
                 'proposal-path SELL 150 MKT', 'proposal-path SELL 100 MKT for a strategy', 'emergency close 100',
                 'direct BUY 10 MKT']
SCENARIOS = [(name, None) for name in ORDERS] + [(name, beside) for beside in BESIDE for name in BESIDE_ORDERS]


def _number(value):
    if value is None:
        return None
    number = float(value)
    if math.isnan(number):
        return 'nan'
    return None if abs(number) > 1e300 else number


_INTENT_ID = re.compile(r'[0-9a-f]{32}')


def _reply(result):
    """(succeeded, said that nothing was sent, the two halves' statuses, the
    first line of the error with the intent id taken out). The direct path's
    refusals carry a status block under that line; it is the same block."""
    outcome = getattr(result, 'execution_outcome', None)
    if outcome is None and isinstance(getattr(result, 'obj', None), dict):
        outcome = result.obj
    statuses = None if outcome is None else {half: outcome[half]['status'] for half in ('reduction', 'opening')
                                             if half in outcome}
    words = _INTENT_ID.sub('*', str(result.error or '')).splitlines()[:1]
    return (bool(result.is_success()), bool(getattr(result, 'not_submitted', False)), statuses, words)


async def _observe(directory, arrange, order, beside, old_reader):
    """One scenario on a fresh journaled trader: every order that reached the
    broker (with its instrument), every cancel, the reply, what the gate was
    handed - and how often the opening side's reader was asked."""
    trader = money_trader(directory, net_liquidation=100_000.0)
    _as_the_real_store_selects(trader.event_store)
    trader.executioner._cancel_wait_timeout = 0.3
    seen = judged(trader)
    asked = []
    try:
        if beside is not None:
            _the_brokers_table(trader, [(S, 100)])
            assert (await beside(trader)).is_success()
            seen.clear()
        arrange(trader)
        if old_reader:
            the_classifiers_reader_put_back(trader)
        reader = trader._opening_position_read
        trader._opening_position_read = lambda conid: asked.append(conid) or reader(conid)
        try:
            reply = _reply(await order(trader))
        except Exception as ex:                      # an RPC handler that raises: the same on both readers
            reply = ('raised', type(ex).__name__, str(ex))
        wire = list(zip(at_the_broker(trader), [trade.contract.conId for trade in trader.placed],
                        [trade.orderStatus.status for trade in trader.placed]))
        return dict(wire=wire, cancels=cancels(trader), reply=reply,
                    judged=[(_number(value), _number(aggregate)) for value, aggregate in seen]), len(asked)
    finally:
        close_trader(trader)


def _classified_exits(observation):
    """Orders the server classified against a position: stamped exit, no parent."""
    return [row for row in observation['wire'] if row[0].endswith('[exit]') and '(leg)' not in row[0]]


def _openings(observation):
    return [row for row in observation['wire'] if row[0].endswith('[open]')]


def _legs(observation):
    """Protective legs staged under an entry: exit-class by construction, and
    at the broker only with their entry."""
    return [row for row in observation['wire'] if '(leg)' in row[0]]


@pytest.mark.parametrize('book_name', sorted(BOOKS))
def test_putting_the_classifiers_reader_back_changes_nothing_but_an_opening_beside_a_size_less_row(book_name):
    """For every order of the table, in this book: what the tree before the
    change did (the classifier's reader in the concentration check) against
    what this one does.

    A scenario in which the opening side's reader is never asked cannot
    differ - the reader is the whole change - and is not run a second time.
    That is every scenario whose order is an exit and nothing else, which is
    asserted too: an order goes out as an opening only after a valuation.
    """
    arrange = BOOKS[book_name]
    sizeless = WITH_A_SIZE_LESS_ROW.get(book_name, set())
    differences = []
    with tempfile.TemporaryDirectory() as scratch:
        for number, (order_name, beside) in enumerate(SCENARIOS):
            name = order_name + (f' | beside: {beside}' if beside else '')
            order, before_it = ORDERS[order_name], BESIDE.get(beside)
            now, asked = asyncio.run(_observe(Path(scratch) / f'now{number}', arrange, order, before_it, False))
            if not asked:
                assert _openings(now) == [], (
                    f'{name}: an opening order went out with no valuation of what it leaves: {now}')
                continue
            before, _ = asyncio.run(_observe(Path(scratch) / f'before{number}', arrange, order, before_it, True))
            if now == before:
                continue
            differences.append(name)
            # 1. No order the server classified as an exit, and no cancel, differs.
            assert _classified_exits(now) == _classified_exits(before), name
            assert now['cancels'] == before['cancels'], name
            # 2. Nothing is sent that was not.
            assert all(row in before['wire'] for row in now['wire']), name
            # 3. What is no longer sent is the scenario's opening order - with the legs staged
            #    under it - in an instrument one of whose rows states no size.
            lost = [row for row in _openings(before) if row not in _openings(now)]
            assert lost and lost == _openings(before), (
                f'{name}: the two differ and a lost opening order does not explain it: {now} / {before}')
            assert all(conid in sizeless for _line, conid, _status in lost), name
            assert _openings(now) == [] and _legs(now) == [], name
            # 4. ... and it is refused with the gate's reason for an exposure it cannot value.
            assert UNEVALUABLE in str(now['reply']), (name, now['reply'])
            assert now['judged'] and all(aggregate == 'nan' for _value, aggregate in now['judged']), name
    if not sizeless:
        assert differences == [], f'{book_name}: no row of this book states no size, yet these differ: {differences}'
    else:
        assert differences, f'{book_name}: an opening beside a size-less row was not refused'


UNREADABLE_BOOKS = {
    'not synced: remembers a size-less row': NO_SIZE_AND_NO_BOOK,
    'hand-built: [100, no size]': book(hand_built=[(S, 100), (S, None)], no_orders_listed=True),
    'hand-built: [no size, -40]': book(hand_built=[(S, None), (S, -40)], no_orders_listed=True),
    'the read raises and so does the cache': book(unreadable=True, no_orders_listed=True),
    'synced: long 100': book(live=[(S, 100)], no_orders_listed=True),
}


@pytest.mark.parametrize('book_name', sorted(UNREADABLE_BOOKS))
def test_with_the_working_order_book_unreadable_nothing_differs_from_before(book_name):
    """Every order of the table, in a book whose position rows are as named
    and whose working orders cannot be listed: what reaches the broker, every
    cancel, the reply and what the gate is handed are what they were with the
    classifier's reader in the concentration check - the size-less row
    included. (There the first build of this change no longer read the book,
    and what an unreadable book had refused went on to the gate: a refusal in
    other words for a stock, and for an order whose concentration is not
    looked at, a send.)"""
    arrange = UNREADABLE_BOOKS[book_name]
    compared = 0
    with tempfile.TemporaryDirectory() as scratch:
        for number, (order_name, beside) in enumerate(SCENARIOS):
            name = order_name + (f' | beside: {beside}' if beside else '')
            order, before_it = ORDERS[order_name], BESIDE.get(beside)
            now, asked = asyncio.run(_observe(Path(scratch) / f'now{number}', arrange, order, before_it, False))
            if not asked:
                assert _openings(now) == [], name
                continue
            before, _ = asyncio.run(_observe(Path(scratch) / f'before{number}', arrange, order, before_it, True))
            assert now == before, f'{name}: {now} / {before}'
            compared += 1
    assert compared, f'{book_name}: no order of the table asked for a valuation'


def test_the_books_named_as_holding_a_size_less_row_are_the_ones_that_do():
    """The table above rests on ``WITH_A_SIZE_LESS_ROW``; this is its check."""
    with tempfile.TemporaryDirectory() as scratch:
        for number, (name, arrange) in enumerate(sorted(BOOKS.items())):
            trader = money_trader(Path(scratch) / f'book{number}', net_liquidation=100_000.0)
            try:
                arrange(trader)
                try:
                    rows = trader.get_positions()
                except ConnectionError:
                    rows = []
                found = {row.contract.conId for row in rows if row.position is None}
                assert found == WITH_A_SIZE_LESS_ROW.get(name, set()), name
            finally:
                close_trader(trader)


# ---------------------------------------------------------------------------
# 7. On a real session
# ---------------------------------------------------------------------------

TARGET = Stock('AUDIT', 'SMART', 'USD', conId=100)


def _on_the_real_stack(scenario, **kwargs):
    """The review harness's coordinated Trader on a real ``IB`` behind a
    scripted gateway (tests/ib_boundary_harness.py), with the real gate: the
    position book is what ib_async made of the gateway's messages, an order is
    its PlaceOrderRequest frame."""
    async def go():
        with tempfile.TemporaryDirectory() as tmp:
            trader, ib, gateway = trader_on_real_ib(Path(tmp), **kwargs)
            trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
            trader.startup_time = dt.datetime(2026, 12, 8, 9, 30)       # the direct path's refusals read it
            trader.executioner._cancel_wait_timeout = 0.3
            gateway.acknowledge_orders('Submitted')
            try:
                return await scenario(trader, ib, gateway)
            finally:
                close_real_trader(trader)
    return asyncio.run(go())


def _on_the_socket(gateway):
    return [(request.order.action, Decimal(request.order.totalQuantity), request.order.orderType)
            for request in gateway.place_requests()]


async def _send(trader, path, action, quantity, limit=None):
    api = TraderServiceApi(trader)
    if path == 'direct':
        return await api.place_order_simple(TARGET, action, None, quantity, limit, limit is None, 0.0)
    spec = {'order_type': 'MARKET'} if limit is None else {'order_type': 'LIMIT', 'limit_price': limit}
    return await api.place_expressive_order(TARGET, action, quantity, spec, algo_name='global')


class TestOnARealSession:
    """The fixture of tests/test_portfolio_summary_source.py's twin tests: a
    connection that has not synced, and a position message with no size as the
    gateway's last word on the instrument."""

    @pytest.mark.parametrize('path', ['direct', 'expressive'])
    @pytest.mark.parametrize('text', [None, '', 'abc', '1.7976931348623157E308'],
                             ids=['no size on the wire', 'an empty size', 'text', 'the sentinel as text'])
    def test_an_opening_after_a_position_message_with_no_size_puts_nothing_on_the_socket(self, path, text):
        """Whatever the gateway wrote where the size belongs, if ib_async's
        decoder cannot read a finite number there the row has no size."""
        async def scenario(trader, ib, gateway):
            trader._positions_synced_ib = None                           # this connection has not synced
            gateway.position(trader.ib_account, TARGET, text)
            assert [(p.contract.conId, p.position) for p in trader.get_positions()] == [(TARGET.conId, None)]
            buy = await _send(trader, path, 'BUY', 10, 9.0)
            sell = await _send(trader, path, 'SELL', 100)
            return buy, sell, gateway.count(PLACE_ORDER)

        buy, sell, sent = _on_the_real_stack(scenario, held=0)
        assert not buy.is_success() and UNEVALUABLE in str(buy.error)
        assert not sell.is_success() and UNEVALUABLE in str(sell.error)    # an opening to the server, as it was
        assert sent == 0

    @pytest.mark.parametrize('path', ['direct', 'expressive'])
    def test_once_the_gateway_states_the_size_the_buy_is_valued_and_the_sell_is_an_exit(self, path):
        async def scenario(trader, ib, gateway):
            trader._positions_synced_ib = None
            gateway.position(trader.ib_account, TARGET, None)
            refused = await _send(trader, path, 'SELL', 100)
            gateway.position(trader.ib_account, TARGET, '100')           # the sync's row arrives
            positions_synced(trader)
            seen = judged(trader)
            sell = await _send(trader, path, 'SELL', 60)
            buy = await _send(trader, path, 'BUY', 10, 9.0)
            return refused, sell, buy, seen, _on_the_socket(gateway)

        refused, sell, buy, seen, sent = _on_the_real_stack(scenario, held=0)
        assert not refused.is_success() and UNEVALUABLE in str(refused.error)
        assert sell.is_success() and buy.is_success(), (sell.error, buy.error)
        assert sent == [('SELL', Decimal('60'), 'MKT'), ('BUY', Decimal('10'), 'LMT')]
        # the exit asked no gate; the BUY was judged on the 100 held, the SELL 60 working and itself
        assert seen == [(pytest.approx(90.0), pytest.approx((100 + 10) * 9.0))]

    @pytest.mark.parametrize('path', ['direct', 'expressive'])
    def test_on_a_synced_connection_the_same_message_means_flat(self, path):
        """ib_async drops a size-less row from its live table, and a synced
        connection that lists nothing is flat: the cache is not asked."""
        async def scenario(trader, ib, gateway):
            gateway.position(trader.ib_account, TARGET, None)
            assert trader.get_positions() == []
            return await _send(trader, path, 'BUY', 10, 9.0), _on_the_socket(gateway)

        buy, sent = _on_the_real_stack(scenario, held=0)
        assert buy.is_success(), buy.error
        assert sent == [('BUY', Decimal('10'), 'LMT')]

    @pytest.mark.parametrize(('answer', 'told', 'believed', 'sent'), [
        pytest.param('100', 100.0, Decimal('100'), [('SELL', Decimal('100'), 'MKT')], id='the request states the size'),
        pytest.param(None, 'unknown', None, [], id='the request has no size either'),
    ])
    def test_what_the_executor_is_told_by_its_own_positions_request_the_server_reads_too(
            self, answer, told, believed, sent):
        """Before it acts the AutoExecutor asks the trader for a fresh
        positions request (``execution_snapshot``). The answer goes through the
        session's own position handler, so it lands in the live table - which
        the server's read asks first - and in the cache. Either the request
        states the holding's size, and then the server reads it too and the
        close is an exit; or it does not, and then the executor is told
        "unknown" (and sends no close: tests/test_opening_position_executor.py).
        "The server reads no size while the executor is told the holding"
        needs two reads that are not one session's."""
        async def scenario(trader, ib, gateway):
            trader._positions_synced_ib = None
            gateway.position(trader.ib_account, TARGET, None)             # the cache's last word: no size
            assert [(p.contract.conId, p.position) for p in trader.get_positions()] == [(TARGET.conId, None)]
            gateway.position_rows = [(trader.ib_account, TARGET, answer, 10.0)]   # the gateway's answer to a request
            snapshot = await trader.execution_snapshot()
            row, = snapshot['positions']
            reads = [(p.contract.conId, p.position) for p in trader.get_positions()]
            sell = await _send(trader, 'expressive', 'SELL', 100)
            return row['position'], reads, sell, _on_the_socket(gateway)

        reported, reads, sell, on_the_socket = _on_the_real_stack(scenario, held=0)
        assert (reported == told) if answer else math.isnan(reported)
        assert reads == [(TARGET.conId, believed)]
        assert sell.is_success() is bool(answer), sell.error
        assert on_the_socket == sent

    def test_an_exit_of_a_stated_holding_goes_out_while_another_instrument_has_no_size(self):
        elsewhere = Stock('OTHER', 'SMART', 'USD', conId=200)

        async def scenario(trader, ib, gateway):
            trader._positions_synced_ib = None
            gateway.position(trader.ib_account, elsewhere, None)         # the other instrument: no size
            sell = await _send(trader, 'expressive', 'SELL', 100)
            return sell, _on_the_socket(gateway)

        sell, sent = _on_the_real_stack(scenario, held=100)
        assert sell.is_success(), sell.error
        assert sent == [('SELL', Decimal('100'), 'MKT')]


# ---------------------------------------------------------------------------
# 8. Who reads which reader
# ---------------------------------------------------------------------------

RUNTIME, EXECUTIONER = 'trader/trading/trading_runtime.py', 'trader/trading/executioner.py'


def _scopes_that_name(attribute):
    """{(file, enclosing class.function): count} of every ``<x>.attribute``
    access and every bare or quoted use of the name under trader/. A
    definition is not a use."""
    found = {}

    class Walk(ast.NodeVisitor):
        def __init__(self, path):
            self.path, self.scope = path, []

        def _scoped(self, node):
            self.scope.append(node.name)
            self.generic_visit(node)
            self.scope.pop()

        visit_FunctionDef = visit_AsyncFunctionDef = visit_ClassDef = _scoped

        def _seen(self):
            key = (self.path, '.'.join(self.scope))
            found[key] = found.get(key, 0) + 1

        def visit_Attribute(self, node):
            if node.attr == attribute:
                self._seen()
            self.generic_visit(node)

        def visit_Name(self, node):
            if node.id == attribute:
                self._seen()

        def visit_Constant(self, node):
            if isinstance(node.value, str) and node.value == attribute:
                self._seen()

    for path in sorted((REPO / 'trader').rglob('*.py')):
        Walk(str(path.relative_to(REPO))).visit(ast.parse(path.read_text()))
    return found


class TestWhoReadsWhichReader:
    def test_the_opening_sides_reader_has_one_caller_and_it_is_the_concentration_check(self):
        """"Opening side only": nothing that classifies an order, splits one,
        coordinates a reduction or places a protective order can have started
        to read it - there it would answer "unknown" for an order already
        classified as an exit."""
        assert _scopes_that_name('_opening_position_read') == {
            (RUNTIME, 'Trader.aggregate_position_value'): 1,
            (RUNTIME, 'Trader._opening_position'): 1}        # the first answer of the same read, by name
        assert _scopes_that_name('_opening_position') == {}
        # ... and the pure rule under it is called by that read alone.
        assert _scopes_that_name('opening_position') == {(RUNTIME, 'Trader._opening_position_read'): 1}

    def test_the_concentration_check_no_longer_reads_the_classifiers_reader(self):
        readers = _scopes_that_name('_signed_position')
        assert (RUNTIME, 'Trader.aggregate_position_value') not in readers
        # ... which the classifier, the splitter, the coordinator and `protect` still do.
        for scope in ((RUNTIME, 'Trader.order_reduces_exposure'), (RUNTIME, 'Trader.split_for_order'),
                      (RUNTIME, 'Trader._place_standalone_order'),
                      (EXECUTIONER, 'TradeExecutioner._coordinate_reduction')):
            assert scope in readers, scope

    def test_the_concentration_check_is_still_asked_only_for_an_order_that_is_not_an_exit(self):
        """The exposure - and with it the new reader - is computed inside the
        ``else`` of ``if is_exit:`` on both order paths, and nowhere else."""
        def under_the_open_branch(path, function):
            tree = ast.parse((REPO / path).read_text())
            target = next(node for node in ast.walk(tree)
                          if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == function)
            calls = []

            def walk(node, in_open_branch):
                if isinstance(node, ast.Call) and getattr(node.func, 'attr', None) == 'aggregate_position_value':
                    calls.append(in_open_branch)
                if isinstance(node, ast.If) and isinstance(node.test, ast.Name) and node.test.id == 'is_exit':
                    for child in node.body:
                        walk(child, False)
                    for child in node.orelse:
                        walk(child, True)
                    return
                for child in ast.iter_child_nodes(node):
                    walk(child, in_open_branch)

            walk(target, False)
            return calls

        assert under_the_open_branch(EXECUTIONER, 'place_order') == [True]
        assert under_the_open_branch(RUNTIME, '_place_expressive_order') == [True]
