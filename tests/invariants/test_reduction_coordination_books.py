"""Reduction coordination over generated books.

``test_reduction_coordination.py`` states the coordination rules over ONE
competing order (order id 11 or 12) on a LONG position in whole shares, with
no unconfirmed claim, through a stub trader whose ``working_trades`` is the
test's own. This file states what those rules are FOR, over the books a
broker really reports, and through the real stack.

The harms:

  * OVERSELL -- after an exit is placed, the reductions that can execute on
    that side (the exit, everything still working, every earlier send whose
    outcome is unknown) exceed the position. The excess is an opening nobody
    authorised.
  * WRONG CANCEL -- an exit cancels an order that is not its owner's to
    cancel: another strategy's protective stop, an order on the other side or
    on another instrument, an order another API client or TWS placed. IB's
    cancel carries an order id and nothing else, in OUR id space.
  * NEEDLESS LOSS OF AN EXIT -- an exit is refused, or shrunk, while shares
    nobody else holds are still there; or it is refused after it has already
    cancelled something (protection gone, nothing placed).

The books: any number of working orders; on either side; on this instrument,
another instrument or another account; placed by this runtime (client id 7),
by another API client (9) or by TWS (client id 0); with an order id or with
none (a manual TWS / mobile order has ``orderId`` 0); owned by an operator
alias or a strategy; partly filled; in every working status; in blocking and
non-blocking OCA groups; beside an earlier send whose outcome is unknown; on
long and short positions; in whole shares and in eighths (exact in binary
floating point, so every bound below is an exact comparison).

A working order is not always a stop. It is a stop, a trailing stop, a limit
(a take-profit) or a market order that has not filled yet, whoever placed
it; and "another instrument" is the hard one to tell apart: another conId
under the SAME ticker (the option on the stock, the stock under the option,
the same company's listing in another country).

The stack is the review harness' ``_coordinated_trader``: the real ``Trader``
placement paths (``place_expressive_order`` -- approve / the executor;
``place_standalone_order`` -- protect; ``TraderServiceApi.place_order_simple``
-- buy / sell / close), the real exit classification, chokepoint and
coordinator, the real ``working_trades`` and position read, the real
reservation journal and lifecycle tracker. Orders this runtime owns on the
exit's side are placed through ``place_standalone_order`` so they carry a
real reservation; everything else is what an all-clients open-order read
would have delivered. The earlier send whose outcome is unknown is a real
one: a protective order whose receipt never came back.

(An order of this runtime that is a market order is placed through
``place_expressive_order``, the path a close takes; the fake broker fills
nothing, so it stays working.)

The exit is not always a market order either. Through approve and the direct
door it is a market or a limit order; through ``protect`` it is a stop, a
trailing stop or a take-profit limit, and each of those is a second
executable reduction of the same shares until what it replaces is gone.

Whether an exit goes out whole, is cut, makes its owner's orders give way or
waits is decided by SUMS: what the working orders hold, what the other
owners' orders hold and what an unconfirmed send holds, against the
position. A coordinator that adds up wrongly -- the larger of two holdings
where it should take their sum -- gives itself away only where the sums
decide: at the one size that separates "fits beside everything" from "does
not", at one more than is free, and where a claim and the working orders
hold the position exactly between them. Half the generated books therefore
size the exit (and half of those the claim) at those edges, and the pinned
examples include each of them.

One of those sums is over one-cancels-all GROUPS. A blocking group holds its
largest leg. Two SEPARATE groups -- two brackets of one strategy on one
position, a bracket of each of two owners, a pair that cancels beside a pair
that reduces -- hold the sum of their largest legs, whatever their types and
whoever owns them. Told apart by their type instead of their name, or by
their owner, or taken for one group because they block at all, the two
would hold the larger only, and an exit would go out beside both. So a
second group of each blocking type is drawn, and the pinned examples include
the books that only this sum decides: where the exit is cut, where the
owner's orders give way, where nothing is free, and what is counted again
once they have given way.
A book drawn order by order seldom holds two such groups with the exit at
the size their sum decides, so property 1a states the same clauses over
books that always do.

Two parts of the statement do not hold today and are stated as strict
xfails, each with its pinned counterexamples:

  * BUG-10 -- an order reported WITHOUT an order id is invisible to the
    coordinator's first pass, so an exit is placed in full beside it.
  * BUG-11 -- the orders to displace are chosen by owner class alone, so an
    order ANOTHER CLIENT placed under the same owner name is sent a cancel
    (which IB applies to our own order of that number).

Everything else is stated on the domain where it holds: every working order
on the exit's side carries an order id, and those of the exit's own owner
were placed by this client.

A strict xfail expects an ``AssertionError`` about the harm. Building the
book is checked with ``_require``, which raises ``HarnessError``: a case
whose book could not be built is an error, never the expected failure.
"""
import asyncio
import tempfile
from dataclasses import dataclass, replace
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Optional
from unittest.mock import AsyncMock

import pytest
from hypothesis import HealthCheck, Phase, event, example, given, settings, strategies as st
from ib_async import Option, Order, OrderStatus, Position, Stock, Trade

from review.test_review_order_contract import _coordinated_trader
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.executioner import TradeExecutioner

OWN, OTHER_CLIENT, TWS = 7, 9, 0
OTHER_ACCOUNT = 'DU_SOMEONE_ELSE'
OPERATOR_ALIASES = ('', 'global', 'proposal', 'manual')
STRATEGIES = ('orb_googl', 'orb_pltr')
OWNERS = OPERATOR_ALIASES + STRATEGIES
WORKING = ('Submitted', 'PreSubmitted', 'PendingSubmit', 'ApiPending', 'PendingCancel',
           'ValidationError', 'ApiUpdate', 'Disconnected')
ENDED = ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive')
DOORS = ('approve', 'protect', 'direct')
# What a resting order is: a stop, a trailing stop, a limit, or a market order
# that has not filled. Coordination must not care which.
KINDS = ('STP', 'TRAIL', 'LMT', 'MKT')
# What `protect` places: a stop, a trailing stop or a take-profit limit.
# Coordination must not care which of those the EXIT is, either.
PROTECTIVE = ('STP', 'TRAIL', 'LMT')

# Not the unit case: a US stock, a foreign listing in another currency, and a
# contract with a multiplier. Coordination must not care which.
INSTRUMENTS = (
    Stock('AUDIT', 'SMART', 'USD', conId=100),
    Stock('BHP', 'ASX', 'AUD', conId=4036812, primaryExchange='ASX'),
    Option('AUDIT', '20261218', 200, 'C', 'SMART', multiplier='100', currency='USD', conId=200300),
)
# "Another instrument", for each of the three: another conId under the SAME
# ticker. The option on the stock; the same company's New York listing (same
# ticker, same security type, another conId, exchange and currency); the
# stock under the option. An order or a position there is not this
# instrument's, whatever its symbol says.
ELSEWHERE = (
    INSTRUMENTS[2],
    Stock('BHP', 'SMART', 'USD', conId=28709174, primaryExchange='NYSE'),
    INSTRUMENTS[0],
)


def _class(owner):
    """The documented owner classes: every operator alias is one class, a
    strategy name is its own."""
    return 'operator' if owner in OPERATOR_ALIASES else owner


class HarnessError(Exception):
    """The book the fake broker holds is not the book the case describes.

    Not an ``AssertionError``: the strict xfails below expect an
    ``AssertionError`` about the harm, so a book that could not be built is an
    error there, never the expected failure."""


def _require(condition, message):
    if not condition:
        raise HarnessError(message)


# ---------------------------------------------------------------------------
# A book, as data
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Resting:
    """One order the broker reports beside the exit."""
    side: str                       # 'same' as the exit, or 'opposite'
    where: str                      # 'here' | 'elsewhere' (another instrument) | 'other account'
    client_id: int                  # OWN, OTHER_CLIENT or TWS
    numbered: bool                  # False: reported with orderId 0
    owner: str
    total: int                      # in units
    filled: int                     # in units, < total unless the order ended Filled
    status: str
    oca: Optional[tuple] = None     # (group, ocaType)
    stamped: bool = False           # orderRef carries an '|mmr:<intent>' suffix
    kind: str = 'STP'               # one of KINDS

    @property
    def competes(self):
        """Working, on the exit's side of the exit's instrument and account."""
        return self.side == 'same' and self.where == 'here' and self.status in WORKING

    @property
    def ours(self):
        """Placed by this client: its client id, under an order id."""
        return self.client_id == OWN and self.numbered

    @property
    def holds(self):
        """Units this order can still execute."""
        return self.total - self.filled


@dataclass(frozen=True)
class Case:
    instrument: int
    unit: float                     # 1 share, or an eighth
    held: int                       # signed, in units
    elsewhere_held: int
    quantity: int                   # the exit, in units, 1..|held|
    owner: str
    door: str
    limit: bool
    unconfirmed: int                # units of an earlier send whose outcome is unknown
    book: tuple
    protect_as: str = 'STP'         # the kind of order the exit is when it comes in through `protect`

    @property
    def competing(self):
        return [order for order in self.book if order.competes]

    @property
    def own(self):
        return [order for order in self.competing if _class(order.owner) == _class(self.owner)]

    @property
    def foreign(self):
        return [order for order in self.competing if _class(order.owner) != _class(self.owner)]


def _capacity(orders):
    """Units a set of working orders can execute between them: orders in one
    BLOCKING one-cancels-all group (ocaType 1 or 2) can execute at most the
    largest of them; everything else adds up."""
    independent, groups = 0, {}
    for order in orders:
        if order.oca and order.oca[1] in (1, 2):
            groups[order.oca[0]] = max(groups.get(order.oca[0], 0), order.holds)
        else:
            independent += order.holds
    return independent + sum(groups.values())


_OCA = st.sampled_from([None, None, None, None, ('g1', 1), ('g1', 1), ('g2', 2), ('g3', 3)])
# One name per type draws at most one group of each type, and so never the
# book in which two SEPARATE groups of one blocking type hold shares: two
# brackets on one position. Each holds its larger leg and the two ADD UP. A
# coordinator that told groups apart by their type, or took every blocking leg
# for one group, would count the larger of the two and let an exit out beside
# both. Half the draws therefore come from a second list, which has a second
# group of each blocking type ('g4', 'g5') and evens the five groups out: each
# is drawn for one order in eight, and three orders in eight are in no group.
_OCA = st.one_of(_OCA, st.sampled_from([
    None, None, ('g4', 1), ('g4', 1), ('g5', 2), ('g5', 2), ('g2', 2), ('g3', 3)]))
# Half the resting orders are stops, the rest are spread over the other kinds.
_KIND = st.sampled_from(('STP', 'STP') + KINDS)


@st.composite
def _competitor(draw, held, exit_owner, *, id_less, other_clients_in_the_exits_class):
    """A WORKING order on the exit's side of the exit's instrument and
    account: placed by this client, by another client under an order id, or
    (``id_less``) reported without one."""
    placed_by = draw(st.sampled_from(['us', 'us', 'us', 'another client', 'another client']
                                     + (['no order id', 'no order id', 'no order id'] if id_less else [])))
    in_the_exits_class = draw(st.booleans())
    if placed_by == 'another client' and not other_clients_in_the_exits_class:
        in_the_exits_class = False
    owner = draw(st.sampled_from([name for name in OWNERS
                                  if (_class(name) == _class(exit_owner)) == in_the_exits_class]))
    client_id = (OWN if placed_by == 'us' else
                 draw(st.sampled_from([OTHER_CLIENT, TWS])) if placed_by == 'another client' else
                 draw(st.sampled_from([TWS, TWS, OTHER_CLIENT, OWN])))
    # Mostly a fraction of the position, so that it takes several orders to
    # fill it; sometimes more than all of it.
    total = draw(st.one_of(st.integers(min_value=1, max_value=max(1, abs(held) // 3)),
                           st.integers(min_value=1, max_value=max(1, abs(held) // 3)),
                           st.integers(min_value=1, max_value=abs(held) + 4)))
    filled = draw(st.sampled_from([0, 0, 0, total // 3, total - 1]))
    return Resting('same', 'here', client_id, placed_by != 'no order id', owner, total, filled,
                   draw(st.sampled_from(WORKING)), draw(_OCA), draw(st.booleans()))


@st.composite
def _bystander(draw, held):
    """An order that does NOT compete with the exit: on the other side, on
    another instrument, in another account, or ended. Anybody's."""
    side, where, statuses = draw(st.sampled_from([
        ('opposite', 'here', WORKING), ('same', 'elsewhere', WORKING), ('same', 'other account', WORKING),
        ('same', 'here', ENDED), ('opposite', 'elsewhere', WORKING + ENDED)]))
    status = draw(st.sampled_from(statuses))
    client_id = draw(st.sampled_from([OWN, OWN, OTHER_CLIENT, TWS]))
    total = draw(st.integers(min_value=1, max_value=abs(held) + 4))
    filled = total if status == 'Filled' else draw(st.sampled_from([0, 0, total // 3]))
    return Resting(side, where, client_id, client_id == OWN or draw(st.booleans()), draw(st.sampled_from(OWNERS)),
                   total, filled, status, draw(_OCA), draw(st.booleans()))


@st.composite
def _cases(draw, *, id_less_competitors=False, other_clients_in_the_exits_class=False,
           competitors=(0, 1, 2, 2, 3, 3, 4)):
    held = draw(st.integers(min_value=1, max_value=24)) * draw(st.sampled_from([1, -1]))
    owner = draw(st.sampled_from(OWNERS))
    competing = draw(st.sampled_from(competitors))
    bystanders = draw(st.sampled_from((0, 0, 1, 1, 2)))
    book = draw(st.lists(_competitor(held, owner, id_less=id_less_competitors,
                                     other_clients_in_the_exits_class=other_clients_in_the_exits_class),
                         min_size=competing, max_size=competing))
    book += draw(st.lists(_bystander(held), min_size=bystanders, max_size=bystanders))
    book = draw(st.permutations(book))
    # What kind of order each of them is, competitor or bystander, ours or not.
    book = [replace(order, kind=draw(_KIND)) for order in book]
    case = Case(
        instrument=draw(st.integers(min_value=0, max_value=len(INSTRUMENTS) - 1)),
        unit=draw(st.sampled_from([1.0, 0.125])),
        held=held,
        elsewhere_held=draw(st.integers(min_value=1, max_value=24)) * draw(st.sampled_from([1, -1])),
        quantity=draw(st.integers(min_value=1, max_value=abs(held))),
        owner=owner,
        door=draw(st.sampled_from(DOORS)),
        limit=draw(st.booleans()),
        unconfirmed=draw(st.sampled_from([0, 0, 0, 0, 1, max(1, abs(held) // 3), abs(held)])),
        book=tuple(book))
    # Through `protect` the exit is a stop, a trailing stop or a take-profit.
    case = replace(case, protect_as=draw(st.sampled_from(PROTECTIVE)))
    # Half the books keep the exit and the claim wherever they were drawn; in
    # the other half they are put where the outcome is decided.
    return draw(_sized_where_it_is_decided(case)) if draw(st.booleans()) else case


@st.composite
def _sized_where_it_is_decided(draw, case):
    """The same book, with the exit -- and half the time the unconfirmed
    claim -- at a size where the sums decide the outcome.

    An exit drawn anywhere in 1..|held| seldom lands on the one size that
    separates "fits beside everything" from "does not", or on one more than
    is free; and a claim of 0, 1, a third or everything seldom makes the
    claim and the other owners' orders hold the position exactly between
    them. Those are the books in which the larger of two holdings and their
    sum give different answers."""
    held = abs(case.held)
    claim = case.unconfirmed
    if draw(st.booleans()):
        # Between them the claim and the other owners' orders hold everything,
        # or all but one unit.
        others = _capacity(case.foreign)
        claims = sorted({size for size in (held - others, held - others - 1) if 1 <= size <= held})
        if claims:
            claim = draw(st.sampled_from(claims))
    fits = held - _capacity(case.competing) - claim     # the largest exit that goes out beside everything
    free = held - _capacity(case.foreign) - claim       # the largest exit that can go out at all
    sizes = sorted({size for size in (fits, fits + 1, free, free + 1) if 1 <= size <= held})
    return replace(case, unconfirmed=claim, quantity=draw(st.sampled_from(sizes)) if sizes else case.quantity)


# ---------------------------------------------------------------------------
# Playing a case through the real stack
# ---------------------------------------------------------------------------

@dataclass
class Outcome:
    placed: list                    # units of each order the exit sent, in order
    placed_on: list                 # (conId, side) of each
    cancelled: list                 # indexes into case.book of the orders sent a cancel
    stray_cancels: int              # cancels for an order that is not in the book at all
    refusal: Optional[str]
    untouched: bool                 # every order not sent a cancel still has the status it had


async def _rest(trader, here, side, order, quantity, intent, trigger, target):
    """One working order of this runtime, through the real path for its kind:
    ``protect`` for a stop, a trailing stop or a limit; the path a close takes
    for a market order."""
    if order.kind == 'MKT':
        return await trader.place_expressive_order(here, side, quantity, {'order_type': 'MARKET'},
                                                   algo_name=order.owner, client_intent_id=intent)
    price = {'STP': {'aux_price': trigger}, 'TRAIL': {'trailing_percent': 5.0}, 'LMT': {'limit_price': target}}
    return await trader.place_standalone_order(here, side, quantity, order.kind, order_ref=order.owner,
                                               client_intent_id=intent, **price[order.kind])


async def _play(home, case):
    here, elsewhere = INSTRUMENTS[case.instrument], ELSEWHERE[case.instrument]
    unit, sign = case.unit, (1 if case.held > 0 else -1)
    side, far = ('SELL', 'BUY') if sign > 0 else ('BUY', 'SELL')
    # A stop triggers on the losing side of the market (10), a limit takes
    # profit on the other.
    trigger, target = (8.25, 12.5) if sign > 0 else (13.75, 7.5)
    trader = _coordinated_trader(home, held=sign)
    try:
        trader.executioner._cancel_wait_timeout = 0.0
        trader.ACCEPTANCE_TIMEOUT_S = 0.2
        session = trader.client.ib
        quote = SimpleNamespace(contract=here, last=10.02, close=9.9, ask=10.05, bid=9.98)
        session.tickers = lambda: [quote]
        trader.client.get_snapshot = AsyncMock(return_value=quote)
        trader.get_positions = lambda: [Position(trader.ib_account, here, trader.inventory, 10.0),
                                        Position(trader.ib_account, elsewhere, case.elsewhere_held * unit, 5.0)]
        # While the book is built the position is large, so that every order
        # this runtime places is accepted and none displaces another: the
        # property is about the book the exit FINDS, however it came about.
        trader.inventory = sign * 1e6

        if case.unconfirmed:
            send = trader.client.subscribe_place_order.side_effect

            async def no_receipt(contract, order):
                raise ConnectionError('send outcome unavailable')

            trader.client.subscribe_place_order.side_effect = no_receipt
            lost = await trader.place_standalone_order(here, side, case.unconfirmed * unit, 'STP', aux_price=trigger,
                                                       order_ref='orb_lost', client_intent_id='lost-send')
            trader.client.subscribe_place_order.side_effect = send
            _require(not lost.is_success(), 'the earlier send was meant to be lost, and went through')

        trades, delivered, numbers = [], [], {}
        for index, order in enumerate(case.book):
            filled = Decimal(str(order.filled * unit))
            remaining = Decimal(str((order.total - order.filled) * unit))
            if order.ours and order.side == 'same' and order.where == 'here':
                placed = await _rest(trader, here, side, order, order.total * unit, f'resting-{index}',
                                     trigger, target)
                _require(placed.is_success(), f'[{index}] could not be placed: {placed.error}')
                trade = trader.placed[-1]
                _require(trade.order.orderType == order.kind and float(trade.order.totalQuantity) == order.total * unit,
                         f'[{index}] was placed as {trade.order.orderType} {trade.order.totalQuantity}')
                if order.oca:
                    trade.order.ocaGroup, trade.order.ocaType = order.oca
                if order.filled:
                    trade.orderStatus.filled, trade.orderStatus.remaining = filled, remaining
                    trader.order_tracker.on_trade(trade)
                trade.orderStatus.status = order.status
                trader.order_tracker.on_trade(trade)
            else:
                contract = elsewhere if order.where == 'elsewhere' else here
                reference = f'{order.owner}|mmr:their-intent-{index}' if order.stamped else order.owner
                price = {'STP': {'auxPrice': trigger}, 'TRAIL': {'trailingPercent': 5.0},
                         'LMT': {'lmtPrice': target}, 'MKT': {}}[order.kind]
                if not order.numbered:
                    order_id = 0
                elif order.client_id == OWN:
                    order_id = 5000 + index
                else:
                    # Every client numbers its own orders from 1: the numbers
                    # of different clients (ours included) collide.
                    order_id = numbers[order.client_id] = numbers.get(order.client_id, 0) + 1
                ib_order = Order(
                    orderId=order_id, clientId=order.client_id, permId=880000 + index,
                    action=side if order.side == 'same' else far, totalQuantity=order.total * unit,
                    orderType=order.kind, tif='GTC', orderRef=reference,
                    account=OTHER_ACCOUNT if order.where == 'other account' else trader.ib_account,
                    ocaGroup=order.oca[0] if order.oca else '', ocaType=order.oca[1] if order.oca else 0, **price)
                fresh = order.status == 'PendingSubmit' and not order.filled
                trade = Trade(contract, ib_order, OrderStatus(
                    orderId=order_id, clientId=order.client_id, permId=880000 + index, status=order.status,
                    filled=None if fresh else filled, remaining=None if fresh else remaining))
                delivered.append(trade)
            trades.append(trade)

        own_session = session.openTrades
        session.openTrades = lambda: own_session() + [
            trade for trade in delivered if trade.orderStatus.status not in ENDED]
        before = [trade.orderStatus.status for trade in trades]
        cancelled, strays = [], []

        def cancel(order):
            """ib.cancelOrder: IB confirms the cancel of an order of this
            client; for anything else the request can only stay pending."""
            index = next((i for i, trade in enumerate(trades) if trade.order is order), None)
            if index is None:
                strays.append(order)
                return None
            cancelled.append(index)
            trade = trades[index]
            if case.book[index].ours:
                trade.orderStatus.status = 'Cancelled'
                trader.order_tracker.on_trade(trade)
            else:
                trade.orderStatus.status = 'PendingCancel'
            return trade

        session.cancelOrder.side_effect = cancel
        trader.inventory = case.held * unit
        claims = await trader.unobserved_reduction_quantity(here, side)
        _require(claims == case.unconfirmed * unit,
                 f'the reservation ledger holds {claims} unconfirmed, the case says {case.unconfirmed * unit}')
        already = len(trader.placed)

        quantity = case.quantity * unit
        if case.door == 'approve':
            spec = {'order_type': 'LIMIT', 'limit_price': 10.5} if case.limit else {'order_type': 'MARKET'}
            result = await trader.place_expressive_order(here, side, quantity, spec, algo_name=case.owner,
                                                         client_intent_id='the-exit')
        elif case.door == 'protect':
            price = {'STP': {'aux_price': trigger}, 'TRAIL': {'trailing_percent': 5.0}, 'LMT': {'limit_price': target}}
            result = await trader.place_standalone_order(here, side, quantity, case.protect_as, order_ref=case.owner,
                                                         client_intent_id='the-exit', **price[case.protect_as])
        else:
            result = await TraderServiceApi(trader).place_order_simple(
                here, side, equity_amount=None, quantity=quantity, limit_price=10.5 if case.limit else None,
                market_order=not case.limit, algo_name=case.owner, client_intent_id='the-exit')

        sent = trader.placed[already:]
        return Outcome(
            placed=[float(trade.order.totalQuantity) / unit for trade in sent],
            placed_on=[(trade.contract.conId, trade.order.action) for trade in sent],
            cancelled=cancelled, stray_cancels=len(strays),
            refusal=None if result.is_success() else str(result.error),
            untouched=all(trade.orderStatus.status == was for index, (trade, was) in enumerate(zip(trades, before))
                          if index not in cancelled))
    finally:
        trader.order_tracker.close(timeout=1)
        journal = getattr(trader, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()


def _run(case):
    with tempfile.TemporaryDirectory() as home:
        return asyncio.run(_play(Path(home), case))


def _describe(case, outcome):
    door = f'protect (a {case.protect_as} order)' if case.door == 'protect' else case.door
    lines = [f'held {case.held} unit(s) of {case.unit}; exit {case.quantity} by {case.owner!r} through '
             f'{door}; unconfirmed {case.unconfirmed}']
    for index, order in enumerate(case.book):
        lines.append(f'  [{index}] {order}')
    lines.append(f'  -> placed {outcome.placed}, cancelled {outcome.cancelled}, refusal {outcome.refusal!r}')
    return '\n'.join(lines)


def _working_after(case, outcome):
    """Units still executable on the exit's side of the exit's instrument,
    counting every order the broker reports there."""
    return _capacity([order for index, order in enumerate(case.book)
                      if order.competes and index not in outcome.cancelled])


def _case(held, quantity, owner, *book, door='approve', unit=1.0, instrument=0, unconfirmed=0, limit=False):
    return Case(instrument=instrument, unit=unit, held=held, elsewhere_held=5, quantity=quantity, owner=owner,
                door=door, limit=limit, unconfirmed=unconfirmed, book=tuple(book))


def _stop(owner, total, *, client_id=OWN, numbered=True, filled=0, status='PreSubmitted', oca=None,
          side='same', where='here'):
    return Resting(side, where, client_id, numbered, owner, total, filled, status, oca)


def _resting(kind, owner, total, **how):
    """The same, as another kind of order: 'LMT', 'TRAIL' or 'MKT'."""
    return replace(_stop(owner, total, **{'status': 'Submitted' if kind in ('LMT', 'MKT') else 'PreSubmitted', **how}),
                   kind=kind)


def _protecting(kind, held, quantity, owner, *book, **how):
    """A case whose exit comes in through `protect` as an order of this kind:
    a stop, a trailing stop ('TRAIL') or a take-profit limit ('LMT')."""
    return replace(_case(held, quantity, owner, *book, door='protect', **how), protect_as=kind)


_SETTINGS = dict(deadline=None, suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
# A property that is expected to fail must fail the same way on every run,
# and need not be minimised: its minimal cases are pinned beside it.
_XFAIL_SETTINGS = dict(derandomize=True, phases=(Phase.explicit, Phase.reuse, Phase.generate), **_SETTINGS)


# ---------------------------------------------------------------------------
# 1. The supported domain: never oversell, never cancel what is not the
#    owner's, never lose an exit that had room
# ---------------------------------------------------------------------------

@settings(max_examples=300, **_SETTINGS)
@given(case=_cases())
# Two stops of the exit's own owner, each half the position: the exit is whole
# only if BOTH make room.
@example(case=_case(100, 100, 'global', _stop('', 50), _stop('proposal', 50)))
# The same with a third, partly filled, and the other owner's stop holding a fifth.
@example(case=_case(100, 100, 'orb_googl', _stop('orb_googl', 30), _stop('orb_pltr', 20),
                    _stop('orb_googl', 40, filled=10), _stop('orb_googl', 25), door='protect'))
# A short position whose owner's stop fits beside the cover: left alone.
@example(case=_case(-8, 5, 'orb_googl', _stop('orb_googl', 3), door='protect', unit=0.125, instrument=1))
# A short position whose owner's stop is displaced by a full cover.
@example(case=_case(-8, 8, 'orb_pltr', _stop('orb_pltr', 8), door='direct', instrument=2))
# Client 9's order and our own carry the same number (1): two orders, which
# together hold the whole position.
@example(case=_case(10, 3, 'global', _stop('orb_pltr', 4, client_id=OTHER_CLIENT, status='Submitted'),
                    _stop('orb_googl', 6), limit=True))
# A resting order on the other side, ours and of the exit's own class: not a reduction.
@example(case=_case(10, 10, 'global', _stop('', 10, side='opposite', status='Submitted'), door='direct'))
# Another client's order of another owner holds everything: nothing is free.
@example(case=_case(10, 10, 'orb_googl', _stop('', 10, client_id=OTHER_CLIENT, status='Submitted')))
# A blocking OCA pair of other owners can execute its larger leg only: 4 are free.
@example(case=_case(10, 4, 'global', _stop('orb_googl', 6, client_id=OTHER_CLIENT, oca=('g', 1)),
                    _stop('orb_pltr', 4, client_id=TWS, oca=('g', 1))))
# The exit fits exactly beside an unconfirmed earlier send and a foreign stop.
@example(case=_case(-12, 5, 'manual', _stop('orb_pltr', 4), unconfirmed=3, door='direct', unit=0.125))
#
# -- An earlier send whose outcome is unknown holds its shares --
# Standing alone, with no order working at all: it holds 5 of the 10, and the
# exit is the other 5.
@example(case=_case(10, 6, 'global', unconfirmed=5))
# It holds all 12 of a short position: a cover has nothing to take, and waits.
@example(case=_case(-12, 12, 'orb_googl', unconfirmed=12, door='protect'))
# Beside the owner's own stop: the stop (4) makes room, the claim (3) does
# not, and the exit is the 7 that are left.
@example(case=_case(-10, 10, 'orb_pltr', _stop('orb_pltr', 4), unconfirmed=3, door='direct', unit=0.125,
                    instrument=1))
# The claim holds everything while the owner's stop is working: the stop is
# not cancelled for an exit that cannot go out.
@example(case=_case(10, 5, 'global', _stop('', 4), unconfirmed=10, instrument=2))
#
# -- The owner's working exit is not always a stop --
# A take-profit limit, a trailing stop, a close at market that has not filled:
# each holds the whole position, and each makes room as a stop would.
@example(case=_case(100, 100, 'global', _resting('LMT', 'proposal', 100)))
@example(case=_case(-8, 8, 'orb_pltr', _resting('TRAIL', 'orb_pltr', 8), door='protect', unit=0.125, instrument=1))
@example(case=_case(10, 10, 'orb_googl', _resting('MKT', 'orb_googl', 10), door='direct', instrument=2))
# One of each kind, a quarter of the position each: all four make room.
@example(case=_case(100, 100, '', _stop('manual', 25), _resting('LMT', 'global', 25), _resting('TRAIL', '', 25),
                    _resting('MKT', 'proposal', 25), limit=True))
# Other owners' limit, trailing stop and market order hold their shares as
# their stops do: 60 of 100 between them (and all three are numbered 1).
@example(case=_case(100, 100, 'orb_googl', _resting('LMT', 'orb_pltr', 20, client_id=OTHER_CLIENT),
                    _resting('TRAIL', '', 30), _resting('MKT', 'global', 10, client_id=TWS)))
#
# -- Several orders at once --
# Two other owners' stops add up: 2 of 10 are free.
@example(case=_case(10, 4, 'global', _stop('orb_googl', 4), _stop('orb_pltr', 4, client_id=OTHER_CLIENT)))
# Client 9's order and TWS's own both carry the number 1 and hold half the
# position each: two orders, and nothing is free.
@example(case=_case(10, 10, 'orb_googl', _stop('orb_pltr', 5, client_id=OTHER_CLIENT),
                    _stop('', 5, client_id=TWS, status='Submitted')))
# A blocking OCA pair of two other owners can execute its larger leg, not the
# sum: 4 of 10 are free, and the exit is cut to them.
@example(case=_case(10, 10, 'global', _stop('orb_googl', 6, oca=('g', 2)),
                    _stop('orb_pltr', 6, client_id=OTHER_CLIENT, oca=('g', 2), status='Submitted')))
# A group that does not block (type 3) gives no such protection: its legs add
# up and hold everything.
@example(case=_case(10, 4, 'orb_googl', _stop('orb_pltr', 6, oca=('g', 3)), _stop('', 4, oca=('g', 3))))
# Another owner holds everything: the exit's own owner's stop stays working.
@example(case=_case(10, 10, 'orb_googl', _stop('orb_googl', 5),
                    _stop('orb_pltr', 10, client_id=OTHER_CLIENT, status='Submitted')))
# The owner's stop is already being cancelled: until that is confirmed it
# holds its shares, and the exit waits for it like for any other.
@example(case=_case(10, 10, 'global', _stop('', 10, status='PendingCancel')))
#
# -- Fractions of a share --
# 3 shares held, 1.25 held by another owner, 2.25 to sell: a quarter share too
# many. The exit is the 1.75 that are free -- not 2.25, and not 1.
@example(case=_case(24, 18, 'global', _stop('orb_pltr', 10), unit=0.125))
#
# -- Every working status holds its shares, and no ended one does --
# Five other owners' orders of 2, one in each of the less usual working
# states (another client's is fresh: no fill and no remainder reported yet):
# between them they hold all 10.
@example(case=_case(10, 2, 'global', _stop('orb_googl', 2, status='ApiPending'),
                    _stop('orb_pltr', 2, client_id=OTHER_CLIENT, status='PendingSubmit'),
                    _stop('orb_pltr', 2, status='ValidationError'), _stop('orb_googl', 2, status='ApiUpdate'),
                    _stop('orb_pltr', 2, status='Disconnected')))
# Four orders that have ended, one in each way: nothing holds anything, and
# the exit's own owner's (Inactive) is not sent a cancel.
@example(case=_case(10, 10, 'orb_googl', _stop('orb_pltr', 10, status='Filled', filled=10),
                    _stop('orb_pltr', 10, client_id=OTHER_CLIENT, status='Cancelled'),
                    _stop('', 10, status='ApiCancelled'), _stop('orb_googl', 10, status='Inactive')))
#
# -- Another instrument under the same ticker, another account --
# BHP in New York is not BHP in Sydney: a stop there holds no shares here.
@example(case=_case(10, 10, 'orb_googl', _stop('orb_pltr', 10, where='elsewhere', status='Submitted'), instrument=1))
# The owner's stop on the option is not cancelled to close the stock.
@example(case=_case(10, 10, 'global', _stop('', 10, where='elsewhere')))
# An order in another account of the same login holds nothing in this one ...
@example(case=_case(-10, 10, 'orb_googl', _stop('orb_pltr', 10, client_id=OTHER_CLIENT, where='other account'),
                    door='direct'))
# ... and the one there under the exit's own owner name is not this exit's to cancel.
@example(case=_case(10, 10, 'global', _stop('', 10, where='other account', status='Submitted')))
#
# -- What the working orders hold and what an unconfirmed send holds ADD UP --
# Each of these is decided by a sum; the larger of the two holdings gives the
# other answer.
# Another owner's stop holds 4 and an unconfirmed send 3. Neither alone stops
# an exit of 5; together they leave 3, and 3 is what goes out.
@example(case=_case(10, 5, 'global', _stop('orb_pltr', 4), unconfirmed=3))
@example(case=_case(-10, 5, 'orb_googl', _stop('', 4, client_id=OTHER_CLIENT), unconfirmed=3, door='direct',
                    unit=0.125, instrument=1))
# The same beside the owner's OWN stop: 4 + 3 + 5 exceed the 10 held, so the
# stop makes room for the exit. It is not left working beside it.
@example(case=_case(10, 5, 'global', _stop('', 4), unconfirmed=3))
# Another client's order (6) and the claim (4) hold everything between them
# and neither does alone: nothing is free, the exit waits, and the owner's
# stop is not cancelled for an exit that cannot go out.
@example(case=_case(10, 5, 'global', _stop('', 5),
                    _stop('orb_pltr', 6, client_id=OTHER_CLIENT, status='Submitted'), unconfirmed=4))
# Once the owner's stop has made room, the other owner's stop (3) AND the
# claim (2) still hold their shares: the exit is the 5 that are left.
@example(case=_case(10, 10, 'global', _stop('', 5), _stop('orb_pltr', 3), unconfirmed=2))
# The owner's stop (4) and another owner's (4) add up as well: an exit of 5
# fits beside either of them, not beside both.
@example(case=_case(10, 5, 'global', _stop('', 4), _stop('orb_pltr', 4)))
@example(case=_case(-10, 5, 'orb_googl', _stop('orb_googl', 4),
                    _stop('', 4, client_id=OTHER_CLIENT, status='Submitted'), door='direct', unit=0.125))
#
# -- A partly filled order holds what is left of it --
# Another owner's stop for 8 has filled 4 and holds the other 4: an exit of 6
# fits beside it exactly and goes out whole ...
@example(case=_case(10, 6, 'global', _stop('orb_pltr', 8, filled=4, status='Submitted')))
# ... and an exit of 8 is cut to the 6 it leaves free (another client's
# order, on a short, in eighths).
@example(case=_case(-10, 8, 'orb_googl', _stop('', 8, client_id=OTHER_CLIENT, filled=4, status='Submitted'),
                    door='direct', unit=0.125))
#
# -- After the owner's orders have made room --
# Only the exit's own side is counted again: a resting order on the OTHER
# side holds nothing, and the exit goes out whole.
@example(case=_case(10, 10, 'global', _stop('', 10), _stop('', 8, side='opposite', status='Submitted')))
@example(case=_protecting('STP', -10, 10, 'orb_googl', _stop('orb_googl', 10),
                          _stop('orb_pltr', 30, client_id=TWS, side='opposite')))
# The exit is what was ASKED, not everything the cancelled stop has freed.
@example(case=_case(100, 40, 'global', _stop('', 100)))
# A LIMIT exit is cut to what is free exactly as a market exit is.
@example(case=_case(10, 10, 'global', _stop('', 5), _stop('orb_pltr', 3), limit=True))
@example(case=_case(-10, 10, 'orb_googl', _stop('orb_googl', 5), _stop('', 3, client_id=OTHER_CLIENT), limit=True,
                    door='direct'))
#
# -- One-cancels-all groups across owners --
# The owner's stop and another owner's are legs of ONE blocking group. Only
# the owner's leg is cancelled: the other leg is not the exit's to touch,
# group or no group, and goes on holding its 4.
@example(case=_case(10, 10, 'global', _stop('', 6, oca=('g', 1)),
                    _stop('orb_pltr', 4, client_id=OTHER_CLIENT, oca=('g', 1), status='Submitted')))
# A blocking pair of other owners holds its LARGER leg (6), not the smaller
# (2): 4 are free, and an exit of 5 is cut to them.
@example(case=_case(10, 5, 'global', _stop('orb_googl', 6, oca=('g', 1)),
                    _stop('orb_pltr', 2, client_id=OTHER_CLIENT, oca=('g', 1), status='Submitted')))
#
# -- SEPARATE one-cancels-all groups add up --
# A blocking group holds its largest leg; two groups hold the SUM of those,
# whatever their types and whoever owns them. Each of these is decided by that
# sum. Taken for one group -- because they are of one type, or of one owner,
# or because they block at all -- the two would hold the larger only.
#
# Two brackets of ONE strategy on one position, each a stop | take-profit pair
# that cancels (their names differ by one trailing character). They hold
# 3 + 3, so 4 of 10 are free and an exit of 6 is cut to them. As one group
# they would hold 3 and the exit would go out whole: 12 against 10.
@example(case=_case(10, 6, 'global',
                    _stop('orb_googl', 2, oca=('exit-1', 1)), _resting('LMT', 'orb_googl', 3, oca=('exit-1', 1)),
                    _stop('orb_googl', 3, oca=('exit-12', 1)), _resting('LMT', 'orb_googl', 1, oca=('exit-12', 1))))
# Two pairs that REDUCE (type 2), of two other owners, on a short in eighths:
# 4 + 3 are held and 5 of 12 are free. A cover of 5 fits beside both exactly
# and goes out whole ...
@example(case=_case(-12, 5, 'orb_pltr',
                    _stop('orb_googl', 4, oca=('a', 2)), _resting('LMT', 'orb_googl', 2, oca=('a', 2)),
                    _stop('', 1, client_id=TWS, oca=('b', 2), status='Submitted'),
                    _resting('TRAIL', '', 3, client_id=TWS, oca=('b', 2)), door='direct', unit=0.125, instrument=1))
# ... and a cover of 6 is one too many: it is cut to the 5.
@example(case=_case(-12, 6, 'orb_pltr',
                    _stop('orb_googl', 4, oca=('a', 2)), _resting('LMT', 'orb_googl', 2, oca=('a', 2)),
                    _stop('', 1, client_id=TWS, oca=('b', 2), status='Submitted'),
                    _resting('TRAIL', '', 3, client_id=TWS, oca=('b', 2)), door='direct', unit=0.125, instrument=1))
# A pair that cancels (type 1) beside a pair that reduces (type 2) beside an
# order in no group, all of other owners and placed by three different
# clients: 4 + 3 + 2 are held, 3 of 12 are free, and a take-profit for 4 is
# cut to them (an option, multiplier 100).
@example(case=_protecting('LMT', 12, 4, 'orb_googl', _stop('orb_pltr', 2),
                          _stop('', 4, client_id=OTHER_CLIENT, oca=('a', 1), status='Submitted'),
                          _resting('LMT', '', 3, client_id=OTHER_CLIENT, oca=('a', 1)),
                          _stop('global', 3, client_id=TWS, oca=('b', 2)),
                          _resting('TRAIL', 'global', 3, client_id=TWS, oca=('b', 2)), instrument=2))
# The exit's OWN owner has two brackets working, 4 + 4 of the 10: an exit of 5
# does not fit beside both (beside either, it would), so all four legs make
# room and the exit goes out whole.
@example(case=_case(10, 5, 'global',
                    _stop('global', 4, oca=('a', 1)), _resting('LMT', 'global', 4, oca=('a', 1)),
                    _stop('global', 4, oca=('b', 1)), _resting('LMT', 'global', 3, oca=('b', 1)),
                    door='direct', instrument=1))
# Once the owner's stop has made room, what is counted again is the SUM of two
# other owners' pairs, 3 + 3: the cover is the 4 that are left, not 7.
@example(case=_case(-10, 10, 'orb_googl', _stop('orb_googl', 4),
                    _stop('orb_pltr', 3, client_id=OTHER_CLIENT, oca=('a', 1), status='Submitted'),
                    _resting('LMT', 'orb_pltr', 2, client_id=OTHER_CLIENT, oca=('a', 1)),
                    _stop('', 1, oca=('b', 1)), _resting('TRAIL', '', 3, oca=('b', 1)), door='direct', unit=0.125))
# Two other owners' pairs hold everything between them, 6 + 4, and neither
# does alone: nothing is free, the exit waits, and the owner's own stop is not
# cancelled for an exit that cannot go out.
@example(case=_case(10, 5, 'global', _stop('', 5),
                    _stop('orb_googl', 6, oca=('a', 1)), _resting('LMT', 'orb_googl', 5, oca=('a', 1)),
                    _stop('orb_pltr', 2, client_id=TWS, oca=('b', 1), status='Submitted'),
                    _resting('TRAIL', 'orb_pltr', 4, client_id=TWS, oca=('b', 1)), instrument=2))
# The owner's bracket (3 | 2) and another owner's (3 | 3), both reducing: a
# stop for 4 fits beside the two exactly and nothing is cancelled for it ...
@example(case=_protecting('STP', 10, 4, 'orb_pltr',
                          _stop('orb_pltr', 3, oca=('a', 2)), _resting('LMT', 'orb_pltr', 2, oca=('a', 2)),
                          _stop('', 3, client_id=OTHER_CLIENT, oca=('b', 2), status='Submitted'),
                          _resting('LMT', '', 3, client_id=OTHER_CLIENT, oca=('b', 2))))
# ... and for a stop of 5 the owner's bracket gives way, both legs of it, and
# the other bracket goes on holding its 3.
@example(case=_protecting('STP', 10, 5, 'orb_pltr',
                          _stop('orb_pltr', 3, oca=('a', 2)), _resting('LMT', 'orb_pltr', 2, oca=('a', 2)),
                          _stop('', 3, client_id=OTHER_CLIENT, oca=('b', 2), status='Submitted'),
                          _resting('LMT', '', 3, client_id=OTHER_CLIENT, oca=('b', 2))))
#
# -- A large position --
# 10,000 shares held, all of them under another owner's stop: an eighth of a
# share on top is too many. No tolerance grows with the position.
@example(case=_case(80000, 1, 'global', _stop('orb_pltr', 80000), unit=0.125))
# Under the owner's own stop, that stop gives way for the eighth -- and for
# one share of 25,000.
@example(case=_case(-80000, 1, 'orb_googl', _stop('orb_googl', 80000), unit=0.125, door='direct'))
@example(case=_case(25000, 1, 'global', _stop('', 25000)))
#
# -- The exit comes in through `protect` as a take-profit or a trailing stop --
# A take-profit limit for shares the operator's stop already holds replaces
# the stop. It does not go out beside it.
@example(case=_protecting('LMT', 100, 100, 'global', _stop('', 100)))
# A trailing stop replaces the strategy's take-profit (a short, in eighths).
@example(case=_protecting('TRAIL', -8, 8, 'orb_pltr', _resting('LMT', 'orb_pltr', 8), unit=0.125, instrument=1))
# Behind another owner's stop a take-profit waits, like any other exit ...
@example(case=_protecting('LMT', -60, 60, 'orb_googl', _stop('orb_pltr', 60)))
# ... it is cut to what that owner leaves free once its own stop has made room ...
@example(case=_protecting('LMT', 10, 10, '', _stop('manual', 6),
                          _resting('LMT', 'orb_pltr', 4, client_id=OTHER_CLIENT)))
# ... and it goes out whole, with nothing cancelled, when it fits beside both.
@example(case=_protecting('TRAIL', 10, 4, 'orb_googl', _stop('orb_googl', 3), _stop('', 3)))
# A take-profit beside the owner's stop and an unconfirmed earlier send: the
# stop makes room, the claim does not (an option, multiplier 100).
@example(case=_protecting('LMT', 10, 10, 'global', _stop('proposal', 4), unconfirmed=3, instrument=2))
def test_an_exit_never_oversells_never_cancels_anothers_order_and_is_never_lost_for_nothing(case):
    """For ALL books whose competing orders carry an order id, and whose
    competing orders of the exit's own owner were placed by this client:

      (i)   OVERSELL. If anything was placed, then the exit + everything
            still working on that side + every unconfirmed earlier send does
            not exceed the position.
      (ii)  WRONG CANCEL. Every order sent a cancel is a working order on the
            exit's side of the exit's instrument and account, of the exit's
            own owner class, placed by this client under an order id. Nothing
            else changes state.
      (iii) NEEDLESS CANCEL. If the exit fits beside everything that is
            working, nothing is cancelled.
      (iv)  NEEDLESS LOSS. Call FREE the position less what other owners'
            working orders and unconfirmed sends hold. If FREE is positive
            the exit is placed, at exactly min(requested, FREE): never
            refused, never smaller. If nothing is free, the exit is refused
            DEFERRED and nothing has been cancelled.
      (v)   One order at most is sent, on the exit's instrument and side.
    """
    outcome = _run(case)
    held = abs(case.held)
    competing, own, foreign = case.competing, case.own, case.foreign
    free = held - _capacity(foreign) - case.unconfirmed
    fits = _capacity(competing) + case.unconfirmed + case.quantity <= held
    what = _describe(case, outcome)

    event(f'competing orders: {"2 or more" if len(competing) >= 2 else len(competing)}')
    event('position: short' if case.held < 0 else 'position: long')
    event(f'door: {case.door}')
    event('size: eighths' if case.unit != 1.0 else 'size: whole shares')
    event('unconfirmed claim: yes' if case.unconfirmed else 'unconfirmed claim: no')
    event('outcome: ' + ('placed as requested, nothing cancelled' if fits else
                         'refused, nothing free' if free <= 0 else
                         'own orders displaced' if own else 'clamped around other owners'))
    event("the owner's own working orders: " + (
        'none' if not own else 'stops only' if all(order.kind == 'STP' for order in own) else
        'a limit, trailing stop or market order among them'))
    if case.unconfirmed and not competing:
        event('an unconfirmed claim stands alone (nothing is working)')
    room = held - _capacity(competing) - case.unconfirmed
    event('the exit is: ' + ('the largest that fits beside everything' if case.quantity == room else
                             'one more than fits' if case.quantity == room + 1 else
                             'exactly what is free' if case.quantity == free else
                             'one more than is free' if case.quantity == free + 1 else 'none of those'))
    if case.unconfirmed and foreign and _capacity(foreign) + case.unconfirmed == held:
        event('a claim and other owners\' orders hold everything between them')
    if case.door == 'protect':
        event(f'through protect the exit is: {case.protect_as}')
    groups = {order.oca for order in competing if order.oca and order.oca[1] in (1, 2)}
    event('separate blocking groups among the competing orders: '
          + ('none' if not groups else 'one' if len(groups) == 1 else 'two or more'))
    if len({kind for _name, kind in groups}) < len(groups):
        event('two separate blocking groups of ONE type compete')

    # (v)
    side = 'SELL' if case.held > 0 else 'BUY'
    assert len(outcome.placed) <= 1 and outcome.stray_cancels == 0, what
    assert all(on == (INSTRUMENTS[case.instrument].conId, side) for on in outcome.placed_on), what
    # (i)
    if outcome.placed:
        total = outcome.placed[0] + _working_after(case, outcome) + case.unconfirmed
        assert total <= held, f'{total} unit(s) can execute against {held} held\n{what}'
    # (ii)
    for index in outcome.cancelled:
        order = case.book[index]
        assert order.competes and order.ours and _class(order.owner) == _class(case.owner), (
            f'cancel sent for [{index}], which is not the exit owner\'s own working reduction\n{what}')
    assert len(outcome.cancelled) == len(set(outcome.cancelled)), what
    assert outcome.untouched, f'an order that was not sent a cancel changed state\n{what}'
    # (iii)
    if fits:
        assert outcome.cancelled == [], f'the exit fitted, yet orders were cancelled\n{what}'
    # (iv)
    if free > 0:
        assert outcome.refusal is None, f'{free} unit(s) were free, yet the exit was refused\n{what}'
        assert outcome.placed == [min(case.quantity, free)], (
            f'{free} unit(s) were free; the exit should be {min(case.quantity, free)}\n{what}')
    else:
        assert outcome.placed == [] and outcome.cancelled == [], what
        assert outcome.refusal is not None and 'DEFERRED' in outcome.refusal and 'UNKNOWN' not in outcome.refusal, what


# ---------------------------------------------------------------------------
# 1a. The same clauses, where SEPARATE one-cancels-all groups hold the shares
# ---------------------------------------------------------------------------
# A book drawn order by order holds two separate blocking groups of ONE type
# roughly one time in fifteen, and the exit is then seldom at the size their
# sum decides: in seven of forty runs measured (2026-12-12, 300 books each)
# not one book of property 1 told the sum of two such groups from the larger
# of them. In the books below the groups are always there, and the exit is
# where the sums decide in three books of four.

# The groups a book is spread over. Its first two competing orders are legs
# of the first two, which are two separate BLOCKING groups: two that cancel,
# two that reduce, or one of each. The rest of the book is spread over all of
# them: a third blocking group, a group that does not block, no group at all.
# Where two groups are of one type their names differ by a trailing character.
_GROUPINGS = (
    (('exit-1', 1), ('exit-12', 1)),
    (('exit-1', 2), ('exit-12', 2)),
    (('exit-1', 1), ('exit-2', 2)),
    (('exit-1', 1), ('exit-12', 1), ('exit-2', 2)),
    (('exit-1', 2), ('exit-12', 2), ('exit-3', 3)),
    (('exit-1', 1), ('exit-12', 1), None),
    (('exit-2', 2), ('exit-1', 1), None),
)


@st.composite
def _cases_in_separate_groups(draw):
    """A book of two to four competing orders of which the first two are legs
    of two SEPARATE blocking groups and the others legs of any group of that
    book -- with the exit (and half the time the unconfirmed claim), in three
    books of four, at a size where the sums decide."""
    case = draw(_cases(competitors=(2, 2, 3, 3, 4)))
    grouping = draw(st.sampled_from(_GROUPINGS))
    book, legs = [], 0
    for order in case.book:
        if order.competes:
            oca = grouping[legs] if legs < 2 else draw(st.sampled_from(grouping))
            legs += 1
        else:
            # A leg of one of the same groups that is on the other side, on
            # another instrument, in another account or ended holds nothing here.
            oca = draw(st.sampled_from(grouping + (order.oca,)))
        book.append(replace(order, oca=oca))
    case = replace(case, book=tuple(book))
    return draw(_sized_where_it_is_decided(case)) if draw(st.sampled_from((True, True, True, False))) else case


@settings(max_examples=100, **_SETTINGS)
@given(case=_cases_in_separate_groups())
def test_separate_one_cancels_all_groups_hold_the_sum_of_what_each_of_them_can_execute(case):
    """Clauses (i) to (v) of property 1, on its domain, for ALL books in which
    the orders that compete with the exit are legs of two or more SEPARATE
    blocking one-cancels-all groups: of one type or of both, of one owner or
    of several, placed by this client or by another, beside a third group, a
    group that does not block or orders in no group.

    A blocking group can execute its largest leg, and separate groups the SUM
    of those. So an exit placed beside them never, with them, exceeds the
    position; it is cut to exactly what that sum leaves free, not to what the
    larger group alone would leave; the owner's legs give way only when the
    exit does not fit beside that sum; and when the sum leaves nothing free
    the exit waits and nothing is cancelled for it.
    """
    groups = {order.oca for order in case.competing if order.oca and order.oca[1] in (1, 2)}
    _require(len(groups) >= 2, f'the book was meant to hold two separate blocking groups\n{case}')
    event('the exit\'s owner has a leg in a blocking group' if any(
        order.oca in groups for order in case.own) else 'every leg of a blocking group is another owner\'s')
    test_an_exit_never_oversells_never_cancels_anothers_order_and_is_never_lost_for_nothing.hypothesis.inner_test(case)


# ---------------------------------------------------------------------------
# 2. Whoever else is working: what no cancel may ever reach
# ---------------------------------------------------------------------------

@settings(max_examples=200, **_SETTINGS)
@given(case=_cases(id_less_competitors=True, other_clients_in_the_exits_class=True))
# A manual TWS stop (no order id, blank orderRef: the operator's class) under
# an operator close, through each door.
@example(case=_case(100, 100, 'global', _stop('', 100, client_id=TWS, numbered=False, status='Submitted')))
@example(case=_case(-40, 40, '', _stop('manual', 40, client_id=TWS, numbered=False), door='protect'))
@example(case=_case(100, 60, 'proposal', _stop('', 100, client_id=OTHER_CLIENT, numbered=False), door='direct'))
# The same beside the operator's own stop, which may be displaced; the manual order may not.
@example(case=_case(100, 100, 'global', _stop('', 60), _stop('', 60, client_id=TWS, numbered=False)))
# A manual take-profit limit, and a market order, likewise without a number.
@example(case=_case(100, 100, 'global', _resting('LMT', '', 100, client_id=TWS, numbered=False)))
@example(case=_case(-40, 40, 'manual', _resting('MKT', 'proposal', 40, client_id=OTHER_CLIENT, numbered=False),
                    door='direct'))
# A take-profit placed through `protect` beside a manual stop, and a trailing
# stop beside the operator's own stop and a manual one.
@example(case=_protecting('LMT', 100, 100, 'global', _stop('', 100, client_id=TWS, numbered=False, status='Submitted')))
@example(case=_protecting('TRAIL', -40, 40, 'manual', _stop('', 40),
                          _stop('proposal', 40, client_id=TWS, numbered=False)))
def test_no_cancel_reaches_another_owners_order_or_an_order_that_has_no_order_id(case):
    """For ALL books -- any client id, any order id including none, several
    manual orders, other clients' orders under the exit's own owner name:

      * no cancel is sent for an order of another owner class, on the other
        side, on another instrument or account, or that has ended;
      * no cancel is sent for an order reported without an order id: there
        is no number to cancel it by;
      * if the exit fits beside everything the broker reports, nothing is
        cancelled;
      * an exit refused DEFERRED cancelled nothing and placed nothing;
      * one order at most is sent, on the exit's instrument and side, and
        never for more than was asked.
    """
    outcome = _run(case)
    what = _describe(case, outcome)
    event('book has an order without an id' if any(o.competes and not o.numbered for o in case.book)
          else 'every competing order is numbered')
    event("another client's order in the exit's class" if any(
        o.competes and o.numbered and not o.ours and _class(o.owner) == _class(case.owner) for o in case.book)
        else "no other client in the exit's class")

    for index in outcome.cancelled:
        order = case.book[index]
        assert order.competes, f'cancel sent for [{index}], which does not compete with the exit\n{what}'
        assert _class(order.owner) == _class(case.owner), f'cancel sent for another owner\'s order [{index}]\n{what}'
        assert order.numbered, f'cancel sent for [{index}], which has no order id\n{what}'
    assert outcome.stray_cancels == 0, what
    if _capacity(case.competing) + case.unconfirmed + case.quantity <= abs(case.held):
        assert outcome.cancelled == [], f'the exit fitted, yet orders were cancelled\n{what}'
    if outcome.refusal is not None and 'DEFERRED' in outcome.refusal:
        assert outcome.cancelled == [] and outcome.placed == [], what
    side = 'SELL' if case.held > 0 else 'BUY'
    assert len(outcome.placed) <= 1, what
    assert all(on == (INSTRUMENTS[case.instrument].conId, side) for on in outcome.placed_on), what
    assert all(0 < size <= case.quantity for size in outcome.placed), what


# ---------------------------------------------------------------------------
# 3. Owner classes partition the owners
# ---------------------------------------------------------------------------

# 'operator' is the label the implementation gives the operator class. It is
# not a documented alias, yet a strategy carrying that name would fall into
# the class. That is reported with this file, not stated here as holding.
_NOT_A_STRATEGY_NAME = OPERATOR_ALIASES + ('operator',)
_names = st.text(min_size=1, max_size=24).filter(lambda s: s not in _NOT_A_STRATEGY_NAME and '|mmr:' not in s)


@settings(max_examples=60, **_SETTINGS)
@given(mine=_names, theirs=_names, alias=st.sampled_from(OPERATOR_ALIASES), short=st.booleans(),
       door=st.sampled_from(('approve', 'protect')))
@example(mine='orb_googl', theirs='orb_googl ', alias='', short=False, door='approve')
@example(mine='Global', theirs='GLOBAL', alias='global', short=True, door='protect')
@example(mine='orb_googl', theirs='orb_googl|x', alias='manual', short=False, door='protect')
def test_a_strategy_displaces_only_orders_stamped_with_its_own_name(mine, theirs, alias, short, door):
    """For ALL strategy names: a strategy's exit may displace a working
    reduction stamped with that very name and no other -- not another
    strategy's, however similar the name, and not the operator's; and the
    operator's exit displaces no strategy's. Every stop below covers the
    whole position, so the exit can only go out by displacing it."""
    held = -8 if short else 8

    def exit_by(owner, stop_owner):
        return _run(_case(held, 8, owner, _stop(stop_owner, 8), door=door))

    assert TradeExecutioner._owner_class(mine) != TradeExecutioner._owner_class(alias)
    own = exit_by(mine, mine)
    assert own.cancelled == [0] and own.placed == [8.0] and own.refusal is None, (mine, own)
    operators = exit_by(mine, alias)
    assert operators.cancelled == [] and operators.placed == [] and 'DEFERRED' in operators.refusal, (mine, alias)
    strategys = exit_by(alias, mine)
    assert strategys.cancelled == [] and strategys.placed == [] and 'DEFERRED' in strategys.refusal, (alias, mine)
    if theirs != mine:
        other = exit_by(mine, theirs)
        assert other.cancelled == [] and other.placed == [] and 'DEFERRED' in other.refusal, (mine, theirs)


# ---------------------------------------------------------------------------
# 4. BUG-10: orders reported without an order id
# ---------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'BUG-10: a working order reported with order id 0 (a manual TWS / mobile order) is dropped from '
    'the competing set, so an exit is placed in full beside it'))
@pytest.mark.parametrize('case', [
    pytest.param(_case(100, 100, 'global', _stop('orb_googl', 100, client_id=TWS, numbered=False, status='Submitted')),
                 id='C-strategy-order-without-an-id-operator-close'),
    pytest.param(_case(100, 100, 'global', _stop('', 100, client_id=TWS, numbered=False, status='Submitted')),
                 id='D-operator-class-order-without-an-id-operator-close'),
    pytest.param(_case(100, 100, 'orb_googl', _stop('', 100, client_id=TWS, numbered=False, status='Submitted')),
                 id='E-manual-tws-stop-strategy-exit'),
    pytest.param(_case(-100, 100, 'orb_googl', _stop('', 100, client_id=TWS, numbered=False), door='protect'),
                 id='E-short-position-through-protect'),
    pytest.param(_case(100, 100, 'global', _stop('orb_pltr', 100, client_id=OTHER_CLIENT, numbered=False),
                       door='direct'),
                 id='another-api-client-reported-without-an-id-direct-close'),
    pytest.param(_case(100, 40, 'orb_googl', _stop('', 60, client_id=TWS, numbered=False),
                       _stop('', 40, client_id=TWS, numbered=False)),
                 id='two-manual-orders-hold-everything'),
])
def test_an_exit_is_not_placed_in_full_beside_an_order_that_has_no_order_id(case):
    """repro_zero_id_working C / D / E (S01), B3 (S06), probe_extra_manual_order
    (S12): the whole position is held by working orders without an order id,
    and an exit is requested on top."""
    outcome = _run(case)
    executable = sum(outcome.placed) + _working_after(case, outcome)
    assert executable <= abs(case.held), (
        f'{executable:g} can execute against {abs(case.held)} held\n{_describe(case, outcome)}')


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'BUG-10: orders reported with order id 0 are invisible to the first pass of reduction '
    'coordination (and collapse into one row per client), so working reductions can exceed the '
    'position by the whole size of the exit'))
@settings(max_examples=200, **_XFAIL_SETTINGS)
@given(case=_cases(id_less_competitors=True, competitors=(1, 2, 2, 3, 4)))
def test_working_reductions_never_exceed_the_position_whoever_else_is_working(case):
    """The oversell clause of property 1, for ALL books the broker reports:
    any client id, any order id INCLUDING NONE, several manual orders."""
    outcome = _run(case)
    if outcome.placed:
        total = outcome.placed[0] + _working_after(case, outcome) + case.unconfirmed
        assert total <= abs(case.held), (
            f'{total} unit(s) can execute against {abs(case.held)} held\n{_describe(case, outcome)}')


# ---------------------------------------------------------------------------
# 5. BUG-11: an order another client placed under the exit's own owner name
# ---------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    "BUG-11: the orders to displace are picked by owner class only, so another client's working "
    'order under the same owner name is sent a cancel; IB applies the bare order id to OUR order '
    'of that number, and the exit then fails UNKNOWN'))
@pytest.mark.parametrize('case', [
    pytest.param(_case(100, 100, 'global', _stop('', 100, client_id=OTHER_CLIENT, status='Submitted')),
                 id='operator-close-beside-client-9s-blank-orderref-order'),
    pytest.param(_case(100, 100, 'proposal', _stop('manual', 100, client_id=TWS, status='Submitted'), door='direct'),
                 id='operator-close-beside-an-order-of-api-client-0'),
    pytest.param(_case(-100, 100, 'orb_googl', _stop('orb_googl', 100, client_id=OTHER_CLIENT), door='protect'),
                 id='strategy-exit-beside-another-clients-order-with-the-strategys-name'),
    pytest.param(_case(100, 100, 'global', _stop('', 50), _stop('', 50, client_id=OTHER_CLIENT)),
                 id='own-stop-cancelled-then-the-other-clients-cancel-never-confirms'),
])
def test_no_cancel_is_sent_for_an_order_another_client_placed(case):
    """probe_b1 A / D (S12), demo_cancel_other_client (S01)."""
    outcome = _run(case)
    what = _describe(case, outcome)
    assert all(case.book[index].ours for index in outcome.cancelled), (
        f'a cancel was sent for an order this client did not place\n{what}')
    assert outcome.refusal is None or 'UNKNOWN' not in outcome.refusal, what


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'BUG-11: reduction coordination cancels by owner class without a client-id test, so an order '
    'this client did not place can be sent a cancel'))
@settings(max_examples=200, **_XFAIL_SETTINGS)
@given(case=_cases(other_clients_in_the_exits_class=True, competitors=(1, 2, 2, 3, 4)))
def test_every_order_an_exit_cancels_is_one_this_client_placed(case):
    """The cancel clause of property 1, for ALL books: whoever else works
    under the exit's owner name, every order sent a cancel was placed by
    this client -- and an exit never ends UNKNOWN in a book it can read."""
    outcome = _run(case)
    what = _describe(case, outcome)
    assert all(case.book[index].ours for index in outcome.cancelled), (
        f'cancel sent for an order this client did not place\n{what}')
    assert outcome.refusal is None or 'UNKNOWN' not in outcome.refusal, what
