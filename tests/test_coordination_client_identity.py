"""An exit cancels only orders this client placed (BUG-11).

To make room for an exit, reduction coordination cancels the working
reductions of the exit's own owner. Until 2026-12 "own" meant the owner NAME
alone (the orderRef). But an IB cancel carries one number, the order id, and
is applied in the id space of the connection it is written on: aimed at
another API client's order it lands on OUR order of that number -- another
strategy's stop on another instrument -- or on nothing, and the exit then
waited eight seconds for a confirmation that could not come and failed
UNKNOWN. An order this client did not place is not this client's to cancel,
whatever name it carries.

The rule now: "own" is the exit's owner class AND an order this client
placed. An order another API client (or TWS) placed under the same owner name
holds its shares like any order owned elsewhere -- the exit is DEFERRED,
naming it and the client, or clamped around it -- and no cancel is ever
written for it.

Four things are stated here, each at the level where it can be seen:

1. ``TradeExecutioner._placed_by_another_client``: the whole truth table.
   Another client's only when BOTH client ids are integers and they differ.
   An identity that cannot be read is not evidence of a foreign order.
2. The coordinator on a stub trader (the idiom of the invariants spec, here
   with a real client id on the trader): what is cancelled, what is placed
   and what the refusal says, over generated books.
3. The real stack on a real ib_async session (``tests/ib3_harness`` under the
   wire harness of ``test_coordination_wire_identity``): what is WRITTEN TO
   THE SOCKET. An own order re-delivered at connect is still displaced by its
   number; an exit beside another client's order goes out for what is free.
4. What the change must NOT change. Every exit of the table at the bottom
   was driven through this stack on the tree before the change and on the
   tree after it and wrote the same cancels and the same orders; the table
   keeps those values.

One cost is stated rather than hidden (``TestTheStatedCost``): when the
session learns INSIDE the cancel wait that the other client's order has ended
-- a status pushed to a master client, or a completed-orders reply -- the old
code went on and sent the exit, after having written a cancel for an order it
did not own. The exit is now DEFERRED at once, and goes out on the retry.
"""
import asyncio
import tempfile
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import reactivex as rx
from hypothesis import HealthCheck, event, given, settings, strategies as st
from ib_async import Contract, Order, OrderStatus, Trade
from ib_async.order import OrderState

from test_coordination_wire_identity import (  # noqa: F401  (``desk`` is a fixture)
    AAA, BBB, KINDS, OTHER_CLIENT, OWN, TWS, _class, _OWNERS, _play, _require, desk)
from trader.objects import ContractOrderPair, ExecutorCondition
from trader.strategy.auto_executor import _DEFERRED_ORDER_ID
from trader.trading.executioner import TradeExecutioner

ACCOUNT = 'DU1'
OPERATOR = ('', 'global', 'proposal', 'manual')
STRATEGIES = ('orb_googl', 'orb_pltr')
TERMINAL = {'Filled', 'Cancelled', 'ApiCancelled', 'Inactive'}


# ---------------------------------------------------------------------------
# 1. The predicate: the whole truth table
# ---------------------------------------------------------------------------

_A_MOCK, _ANOTHER_MOCK = MagicMock(), MagicMock()


def _asked(ours, theirs):
    """``_placed_by_another_client`` for a trader that connected as ``ours``
    and a working order stamped ``theirs``."""
    executioner = TradeExecutioner()
    executioner.connect(SimpleNamespace(trading_runtime_ib_client_id=ours))
    return executioner._placed_by_another_client(SimpleNamespace(order=SimpleNamespace(clientId=theirs)))


# (our client id, the order's client id, placed by another client?)
# {int, bool, None, MagicMock, str} x {equal, different}, in both positions.
_TRUTH_TABLE = [
    # two integers: another client's exactly when they differ
    (5, 5, False), (0, 0, False), (7, 7, False),
    (5, 9, True), (9, 5, True), (5, 0, True), (0, 5, True), (7, -1, True),
    # a bool is not a client id, although True == 1 and False == 0
    (True, True, False), (False, False, False), (True, False, False),
    (True, 1, False), (1, True, False), (False, 0, False), (0, False, False), (True, 5, False), (5, True, False),
    # nothing to read
    (None, None, False), (None, 5, False), (5, None, False), (None, 0, False), (0, None, False),
    # a stub (the spec's trader is a MagicMock: every attribute "exists")
    (_A_MOCK, _A_MOCK, False), (_A_MOCK, _ANOTHER_MOCK, False), (_A_MOCK, 5, False), (5, _A_MOCK, False),
    # text, equal or not, and text beside the integer it spells
    ('5', '5', False), ('5', '9', False), ('5', 5, False), (5, '5', False), (5, '9', False), ('', 0, False),
]


@pytest.mark.parametrize('ours,theirs,expected', _TRUTH_TABLE,
                         ids=[f'{type(ours).__name__}:{ours!s:.12}-{type(theirs).__name__}:{theirs!s:.12}'
                              for ours, theirs, _expected in _TRUTH_TABLE])
def test_an_order_is_another_clients_only_when_both_client_ids_are_integers_that_differ(ours, theirs, expected):
    assert _asked(ours, theirs) is expected


@settings(max_examples=300, deadline=None)
@given(ours=st.integers(), theirs=st.integers())
def test_for_two_integer_client_ids_the_answer_is_whether_they_differ(ours, theirs):
    assert _asked(ours, theirs) is (ours != theirs)


_not_a_client_id = st.one_of(
    st.none(), st.booleans(), st.text(max_size=6), st.floats(allow_nan=True), st.decimals(allow_nan=False),
    st.binary(max_size=4), st.builds(MagicMock), st.tuples(st.integers()))


@settings(max_examples=300, deadline=None)
@given(unreadable=_not_a_client_id, other=st.one_of(st.integers(), _not_a_client_id))
def test_an_identity_that_is_not_an_integer_is_never_evidence_of_another_client(unreadable, other):
    """Whichever side cannot be read, and whatever the other side is. (A float
    or a Decimal that equals an integer is still not a client id: ib_async
    writes plain ints, and anything else was put there by something else.)"""
    assert _asked(unreadable, other) is False
    assert _asked(other, unreadable) is False


def test_a_trader_or_an_order_without_the_field_is_not_evidence_either():
    """The review harness' plain trader has no ``trading_runtime_ib_client_id``
    attribute at all, and a fake order may have no ``clientId``. Neither
    raises on the path every exit takes."""
    executioner = TradeExecutioner()
    executioner.connect(SimpleNamespace())                       # no client id attribute
    stamped = SimpleNamespace(order=SimpleNamespace(clientId=9))
    assert executioner._placed_by_another_client(stamped) is False
    executioner.connect(SimpleNamespace(trading_runtime_ib_client_id=5))
    assert executioner._placed_by_another_client(SimpleNamespace(order=SimpleNamespace())) is False
    assert executioner._placed_by_another_client(SimpleNamespace()) is False
    assert executioner._placed_by_another_client(stamped) is True, 'control: the same executioner does say yes'


def test_a_real_ib_async_order_carries_an_integer_client_id():
    """What the table's integers stand for: ``Order.clientId`` defaults to the
    int 0, and a real ``Trade`` built around it is read as it is."""
    executioner = TradeExecutioner()
    executioner.connect(SimpleNamespace(trading_runtime_ib_client_id=5))
    for client_id, expected in ((5, False), (9, True), (0, True)):
        order = Order(orderId=1, clientId=client_id, action='SELL', totalQuantity=1)
        assert type(order.clientId) is int
        assert executioner._placed_by_another_client(Trade(Contract(conId=1), order, OrderStatus())) is expected
    assert type(Order().clientId) is int and Order().clientId == 0


# ---------------------------------------------------------------------------
# 2. The coordinator on a stub trader that has a client id
# ---------------------------------------------------------------------------

def _contract():
    return Contract(secType='STK', conId=4391, symbol='AMD', exchange='SMART', currency='USD')


def _working(order_id, quantity, owner, client_id):
    """A working protective reduction as the broker reports it."""
    order = Order(orderId=order_id, action='SELL', totalQuantity=float(quantity), orderType='STP',
                  auxPrice=1.0, account=ACCOUNT, orderRef=f'{owner}|mmr:reserved-{order_id}')
    order.clientId = client_id                     # an int, or whatever the case says could not be read
    return Trade(_contract(), order, OrderStatus(orderId=order_id, status='Submitted', remaining=float(quantity)))


def _coordinator(held, working, ours=OWN):
    """The stub-trader idiom of ``tests/invariants/test_reduction_coordination.py``
    -- exit-class predicate answers True, no unobserved claims, the given
    working reductions on the book -- with one difference: this trader says
    which API client it is. ``cancelOrder`` confirms a cancel for any order
    it is handed, so a cancel aimed at another client's order would SHOW (it
    would go ``Cancelled``): nothing here relies on such a cancel hanging."""
    trader = MagicMock()
    trader.ib_account = ACCOUNT
    trader.trading_runtime_ib_client_id = ours
    trader.event_store = MagicMock()
    trader.order_reduces_exposure = MagicMock(return_value=True)
    trader.enforce_approver_tier = AsyncMock(return_value=None)
    trader.unobserved_reduction_quantity = AsyncMock(return_value=0.0)
    trader._signed_position = MagicMock(return_value=float(held))
    trader.working_trades = lambda contract: [t for t in working if t.orderStatus.status not in TERMINAL]
    placed = []

    async def place(contract, order):
        placed.append(order)
        return rx.from_iterable([MagicMock()])

    def cancel(order):
        for trade in working:
            if trade.order is order:
                trade.orderStatus.status = 'Cancelled'

    trader.client = MagicMock()
    trader.client.subscribe_place_order = AsyncMock(side_effect=place)
    trader.client.ib.cancelOrder = MagicMock(side_effect=cancel)
    executioner = TradeExecutioner()
    executioner.connect(trader)
    return executioner, trader, placed


def _exit(executioner, quantity, owner):
    order = Order(action='SELL', totalQuantity=float(quantity), orderType='MKT', account=ACCOUNT, orderRef=owner)
    errors = []

    async def run():
        observable = await executioner.place_order(
            ContractOrderPair(contract=_contract(), order=order), condition=ExecutorCondition.NO_CHECKS)
        observable.subscribe(on_next=lambda _: None, on_error=errors.append)

    asyncio.run(run())
    return errors


def _cancelled(trader):
    return [call.args[0].orderId for call in trader.client.ib.cancelOrder.call_args_list]


@st.composite
def _same_class_pair(draw):
    """(the exit's owner, a working order's owner) in ONE owner class: two
    operator aliases, or one strategy name twice."""
    exit_owner = draw(st.sampled_from(OPERATOR + STRATEGIES))
    return exit_owner, draw(st.sampled_from(OPERATOR)) if exit_owner in OPERATOR else exit_owner


_SETTINGS = settings(max_examples=80, deadline=None, suppress_health_check=[HealthCheck.too_slow])
_clients = st.sampled_from([(7, 9), (7, 0), (5, 7), (0, 9), (5, 6)])       # (ours, theirs), never equal


@_SETTINGS
@given(owners=_same_class_pair(), clients=_clients, held=st.integers(min_value=1, max_value=10_000),
       data=st.data())
def test_an_order_another_client_placed_under_the_exits_own_name_holds_its_shares_and_is_never_cancelled(
        owners, clients, held, data):
    """For ALL sizes and every owner class: the other client's order is not
    sent a cancel and stays working. With every share under it the exit is
    refused DEFERRED -- cleanly, before any side effect, naming the order and
    the client. Otherwise the exit goes out for what is left (R7: the fix
    never costs an exit that had room)."""
    exit_owner, their_owner = owners
    ours, theirs_client = clients
    reserved = data.draw(st.integers(min_value=1, max_value=held), label='held by the other client')
    quantity = data.draw(st.integers(min_value=1, max_value=2 * held), label='exit')
    theirs = _working(12, reserved, their_owner, theirs_client)
    executioner, trader, placed = _coordinator(held, [theirs], ours=ours)

    errors = _exit(executioner, quantity, exit_owner)

    assert _cancelled(trader) == [], 'a cancel was sent for an order another client placed'
    assert theirs.orderStatus.status == 'Submitted'
    free = held - reserved
    event('nothing free: deferred' if free == 0 else 'fits beside it' if reserved + quantity <= held else 'clamped')
    if free == 0:
        assert placed == [], 'nothing may be sent against fully reserved inventory'
        (error,) = errors
        text = str(error)
        assert 'DEFERRED' in text and 'UNKNOWN' not in text, text
        named = f'12 (owner {their_owner or "operator"}, placed by API client {theirs_client})'
        assert named in text, text
        assert _DEFERRED_ORDER_ID.findall(text) == ['12'], 'the executor reads the order id out of this text'
    else:
        assert errors == [], f'shares were free, yet the exit was refused: {errors}'
        (order,) = placed
        assert order.totalQuantity == float(min(quantity, free))


@_SETTINGS
@given(owners=_same_class_pair(), clients=_clients, held=st.integers(min_value=2, max_value=10_000),
       data=st.data())
def test_beside_another_clients_order_the_exits_own_orders_still_make_room(owners, clients, held, data):
    """This client's order and another client's, both under the exit's owner
    name. Whatever the order the book lists them in: only ours is cancelled
    (the old rule cancelled ours and then hung on theirs, leaving neither a
    stop nor an exit), and the exit goes out for everything the other
    client's order leaves free -- or, if that is nothing, is DEFERRED with
    our own order still working."""
    exit_owner, their_owner = owners
    ours_client, theirs_client = clients
    theirs_holds = data.draw(st.integers(min_value=1, max_value=held), label='held by the other client')
    ours_holds = data.draw(st.integers(min_value=1, max_value=held), label='held by our own order')
    quantity = data.draw(st.integers(min_value=1, max_value=2 * held), label='exit')
    mine = _working(11, ours_holds, exit_owner, ours_client)
    theirs = _working(12, theirs_holds, their_owner, theirs_client)
    book = [mine, theirs] if data.draw(st.booleans(), label='ours listed first') else [theirs, mine]
    executioner, trader, placed = _coordinator(held, book, ours=ours_client)

    errors = _exit(executioner, quantity, exit_owner)

    assert 12 not in _cancelled(trader) and theirs.orderStatus.status == 'Submitted'
    free = held - theirs_holds
    if ours_holds + theirs_holds + quantity <= held:
        assert _cancelled(trader) == [] and errors == []
        assert [order.totalQuantity for order in placed] == [float(quantity)]
    elif free == 0:
        assert _cancelled(trader) == [] and mine.orderStatus.status == 'Submitted', (
            'our own order was cancelled for an exit that could not go out')
        assert placed == [] and 'DEFERRED' in str(errors[0]) and 'UNKNOWN' not in str(errors[0])
    else:
        assert _cancelled(trader) == [11] and mine.orderStatus.status == 'Cancelled'
        assert errors == [], errors
        assert [order.totalQuantity for order in placed] == [float(min(quantity, free))]


_unreadable = st.sampled_from([None, True, False, '7', '9', 7.0, MagicMock()])


@_SETTINGS
@given(owners=_same_class_pair(), held=st.integers(min_value=1, max_value=10_000), data=st.data())
def test_an_order_whose_client_cannot_be_read_keeps_the_owner_class_its_name_gives_it(owners, held, data):
    """R7, the other direction: wherever one of the two identities is not an
    integer -- on the trader, on the order, or both -- the order is the exit
    owner's own, exactly as before: displaced when the exit does not fit,
    left alone when it does. Never a refusal."""
    exit_owner, own_owner = owners
    which = data.draw(st.sampled_from(['trader', 'order', 'both']))
    ours = data.draw(_unreadable) if which in ('trader', 'both') else 7
    theirs = data.draw(_unreadable) if which in ('order', 'both') else 9
    reserved = data.draw(st.integers(min_value=1, max_value=held))
    quantity = data.draw(st.integers(min_value=1, max_value=2 * held))
    own = _working(11, reserved, own_owner, theirs)
    executioner, trader, placed = _coordinator(held, [own], ours=ours)

    errors = _exit(executioner, quantity, exit_owner)

    assert errors == [], f'an unreadable client id refused an exit: {errors}'
    (order,) = placed
    if reserved + quantity <= held:
        assert _cancelled(trader) == [] and own.orderStatus.status == 'Submitted'
        assert order.totalQuantity == float(quantity)
    else:
        assert _cancelled(trader) == [11] and own.orderStatus.status == 'Cancelled'
        assert order.totalQuantity == float(min(quantity, held))


@pytest.mark.parametrize('ours', [7, 5, 0])
@pytest.mark.parametrize('exit_owner,own_owner', [('global', ''), ('proposal', 'manual'), ('orb_googl', 'orb_googl')])
def test_an_order_this_client_placed_is_displaced_as_before(ours, exit_owner, own_owner):
    """The same client id on the trader and on the order -- 0 included, which
    is also what a fake that never stamps its orders carries."""
    own = _working(11, 100, own_owner, ours)
    executioner, trader, placed = _coordinator(100, [own], ours=ours)

    errors = _exit(executioner, 100, exit_owner)

    assert errors == [] and _cancelled(trader) == [11] and own.orderStatus.status == 'Cancelled'
    assert [order.totalQuantity for order in placed] == [100.0]


def test_the_refusal_names_the_client_only_for_an_order_of_the_exits_own_class():
    """Three orders hold a position of 100 between them: another strategy's
    (this client's), another strategy's placed by client 9, and one under the
    operator's own name placed by client 9. An operator close is DEFERRED and
    names all three. The first two read exactly as they always did -- their
    owner already says whose they are, and
    ``tests/test_order_status_tables.py`` holds that text for another
    client's order of another owner. The third says which client placed it:
    without that the text reads "owned elsewhere [43 (owner operator)]" to
    the operator."""
    book = [_working(41, 30, 'orb_googl', 7), _working(42, 30, 'orb_pltr', 9), _working(43, 40, 'manual', 9)]
    executioner, trader, placed = _coordinator(100, book, ours=7)

    (error,) = _exit(executioner, 100, 'global')

    text = str(error)
    assert placed == [] and _cancelled(trader) == []
    assert ('owned elsewhere [41 (owner orb_googl), 42 (owner orb_pltr), '
            '43 (owner manual, placed by API client 9)]') in text, text
    assert text.count('placed by API client') == 1
    # What the executor does with it: the three order ids, and nothing else
    # (not the client number, not the quantities).
    assert _DEFERRED_ORDER_ID.findall(text) == ['41', '42', '43']
    # R9: the added words are none a caller classifies replies by.
    added = ', placed by API client 9'
    for word in ('UNKNOWN', 'DEFERRED', 'PARTIAL', 'unknown', 'timeout', 'timed out', 'connection', 'reject',
                 'refus', 'risk gate', 'margin', 'leverage'):
        assert word not in added


def test_a_blank_owner_name_reads_operator_beside_the_client():
    theirs = _working(55, 100, '', 9)
    executioner, _trader, _placed = _coordinator(100, [theirs], ours=7)
    (error,) = _exit(executioner, 100, 'proposal')
    assert '[55 (owner operator, placed by API client 9)]' in str(error)
    assert _DEFERRED_ORDER_ID.findall(str(error)) == ['55']


# ---------------------------------------------------------------------------
# 3. The real stack on a real ib_async session: what is written to the socket
# ---------------------------------------------------------------------------

def _written(d, since):
    """(side, quantity, order type) of each PlaceOrderRequest written after
    ``since``. Quantities compare as numbers: the wire carries '100.0' for an
    exit the coordinator re-sized and '100' for one it left alone."""
    return [(request.order.action, Decimal(request.order.totalQuantity), request.order.orderType)
            for request in d.gateway.placed[since:]]


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['STP', 'TRAIL', 'LMT', 'MKT'])
@pytest.mark.parametrize('aaa,bbb', [(100, 50), (-80, -30)])
async def test_an_own_order_re_delivered_at_connect_is_still_displaced_by_its_number(desk, aaa, bbb, kind):
    """After a restart this client's working exit is not a Trade this session
    created: it arrives in the connect-time read, as other clients' orders
    do -- under OUR client id and with its original order id (measured on the
    paper gateway, 2026-12-10: a GTC stop came back as (5, 3517) after a
    trader_service restart and after a gateway restart). It is still its
    owner's to replace. Client 9 has an order with the same number on the
    other instrument; nothing is written about that one."""
    d = desk(aaa, bbb)
    side = 'SELL' if aaa > 0 else 'BUY'
    d.gateway.other_order(AAA, side, abs(aaa), client_id=OWN, order_id=12, owner='orb_aaa', order_type=kind)
    d.gateway.other_order(BBB, 'SELL' if bbb > 0 else 'BUY', abs(bbb), client_id=OTHER_CLIENT, order_id=12,
                          owner='orb_aaa')
    await d.connect_time_read()
    earlier = d.ib.wrapper.trades[(OWN, 12)]
    _require(earlier.order.clientId == OWN and d.believed_working(AAA) == [(OWN, 12)],
             f'premise: the earlier-session order is believed working under our client id ({d.believed_working(AAA)})')
    before = len(d.gateway.placed)

    result = await d.exit(AAA, abs(aaa), 'orb_aaa')

    assert result.is_success(), result.error
    assert d.gateway.cancels == [12], f'the earlier-session {kind} order was not displaced: {d.gateway.cancels}'
    assert earlier.orderStatus.status == 'Cancelled'
    assert _written(d, before) == [(side, abs(aaa), 'MKT')]
    assert d.ib.wrapper.trades[(OTHER_CLIENT, 12)].orderStatus.status == 'Submitted'


@pytest.mark.asyncio
async def test_an_operators_earlier_session_stop_and_take_profit_both_make_room(desk):
    d = desk()
    d.gateway.other_order(AAA, 'SELL', 60, client_id=OWN, order_id=12, owner='', order_type='STP')
    d.gateway.other_order(AAA, 'SELL', 40, client_id=OWN, order_id=13, owner='proposal', order_type='LMT')
    await d.connect_time_read()
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, 'global')

    assert result.is_success(), result.error
    assert d.gateway.cancels == [12, 13]
    assert _written(d, before) == [('SELL', 100, 'MKT')]


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_owner,their_owner,kind', [
    ('global', '', 'MKT'), ('proposal', 'manual', 'MKT'), ('orb_aaa', 'orb_aaa', 'MKT'),
    ('global', 'global', 'STP'), ('orb_aaa', 'orb_aaa', 'TRAIL'), ('', 'proposal', 'LMT')])
async def test_an_exit_beside_another_clients_order_under_its_own_name_goes_out_for_what_is_free(
        desk, exit_owner, their_owner, kind):
    """R7. Client 9's order holds 40 of 100 under the exit's own owner name.
    The exit -- a close at market, or a stop, a trailing stop or a take-profit
    through `protect` -- is written for the other 60, and nothing else is:
    no cancel (before the fix: a cancel for #55, eight seconds, UNKNOWN,
    nothing sent)."""
    d = desk()
    untouched = await d.protect(BBB, 50, owner='orb_bbb')
    theirs = d.gateway.other_order(AAA, 'SELL', 40, order_id=55, owner=their_owner)
    await d.connect_time_read()
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, exit_owner, kind=kind)

    assert result.is_success(), result.error
    assert d.gateway.cancels == []
    assert _written(d, before) == [('SELL', 60, kind)]
    assert d.gateway.working_at_the_broker(AAA, 'SELL') == 100
    assert d.ib.wrapper.trades[(OTHER_CLIENT, theirs.orderId)].orderStatus.status == 'Submitted'
    assert untouched.orderStatus.status == 'PreSubmitted'


@pytest.mark.asyncio
@pytest.mark.parametrize('ours', ['placed this session', 'from an earlier session, listed after theirs'])
async def test_our_stop_makes_room_and_another_clients_order_under_the_same_name_does_not(desk, ours):
    """Our stop for 50 and client 9's order for 50, both under the operator's
    name and both carrying the SAME order number; our stop is one this
    session placed (the coordinator comes to it first), or one from an
    earlier session that the connect-time read lists after client 9's (it
    comes to theirs first). ONE cancel is written, and it is applied to our
    stop; the close goes out for the 50 that frees. Before the fix the close
    cancelled our stop, wrote a second cancel for the same number and failed
    UNKNOWN with nothing placed -- or, the other way round, hung on theirs
    before it got to ours."""
    d = desk()
    if ours == 'placed this session':
        mine = await d.protect(AAA, 50, owner='')
        number = mine.order.orderId
        d.gateway.other_order(AAA, 'SELL', 50, order_id=number)
        await d.connect_time_read()
    else:
        number = 12
        d.gateway.other_order(AAA, 'SELL', 50, order_id=number)
        d.gateway.other_order(AAA, 'SELL', 50, client_id=OWN, order_id=number, owner='', order_type='STP')
        await d.connect_time_read()
        mine = d.ib.wrapper.trades[(OWN, number)]
        _require([(t.order.clientId, t.order.orderId) for t in d.trader.working_trades(AAA)]
                 == [(OTHER_CLIENT, number), (OWN, number)], 'premise: client 9\'s order is listed first')
    _require(d.believed_working(AAA) == [(OWN, number), (OTHER_CLIENT, number)],
             f'premise: both orders are #{number} and believed working ({d.believed_working(AAA)})')
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, 'global')

    assert result.is_success(), result.error
    assert d.gateway.cancels == [number] and mine.orderStatus.status == 'Cancelled'
    assert d.ib.wrapper.trades[(OTHER_CLIENT, number)].orderStatus.status == 'Submitted'
    assert _written(d, before) == [('SELL', 50, 'MKT')]


@pytest.mark.asyncio
@pytest.mark.parametrize('client_id,order_id,their_owner,exit_owner', [
    (OTHER_CLIENT, 55, '', 'global'), (TWS, 3, 'manual', 'proposal'), (OTHER_CLIENT, 100, 'orb_aaa', 'orb_aaa')])
async def test_the_real_refusal_names_the_order_and_the_client_and_the_executor_reads_the_order_id(
        desk, client_id, order_id, their_owner, exit_owner):
    """The whole position is under another client's order that carries the
    exit's own owner name (an order of API client 0 with a number included).
    The reply of the real placement path."""
    d = desk()
    await d.protect(BBB, 50, owner='orb_bbb')                      # our order 100, on another instrument
    d.gateway.other_order(AAA, 'SELL', 100, client_id=client_id, order_id=order_id, owner=their_owner)
    await d.connect_time_read()
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, exit_owner)

    assert not result.is_success()
    assert result.error.startswith('DEFERRED: SELL 100 not placed: all 100 held are reserved by working '
                                   'reductions owned elsewhere'), result.error
    assert f'[{order_id} (owner {their_owner or "operator"}, placed by API client {client_id})]' in result.error
    assert 'UNKNOWN' not in result.error
    assert _DEFERRED_ORDER_ID.findall(result.error) == [str(order_id)]
    assert d.gateway.cancels == [] and d.gateway.placed_orders(before) == []


# -- over generated books, other clients' orders under the exit's own name included --

@st.composite
def _wire_books_with_other_clients_under_the_exits_name(draw):
    """``_wire_books`` of the wire file without its restriction: a numbered
    order of client 9 or of API client 0 on the exit's side may carry an
    owner name of the exit's OWN class (two times in three it does)."""
    held = draw(st.integers(min_value=4, max_value=40)) * draw(st.sampled_from([1, -1]))
    bbb = draw(st.integers(min_value=4, max_value=40)) * draw(st.sampled_from([1, -1]))
    exit_owner = draw(st.sampled_from(_OWNERS))
    quantity = draw(st.integers(min_value=1, max_value=abs(held)))
    mine = [owner for owner in _OWNERS if _class(owner) == _class(exit_owner)]
    in_class_mostly = st.one_of(st.sampled_from(mine), st.sampled_from(mine), st.sampled_from(_OWNERS))
    ours = draw(st.lists(st.tuples(st.sampled_from(['AAA', 'AAA', 'BBB']), st.sampled_from(['same', 'same', 'opposite']),
                                   st.integers(min_value=1, max_value=40), in_class_mostly, st.sampled_from(KINDS)),
                         max_size=3))
    theirs, numbers = [], set()
    for _ in range(draw(st.integers(min_value=1, max_value=3))):
        side = draw(st.sampled_from(['same', 'same', 'same', 'opposite']))
        client_id = draw(st.sampled_from([OTHER_CLIENT, TWS]))
        order_id = draw(st.sampled_from([100, 101, 102, 55]))
        if (client_id, order_id) in numbers:
            continue                        # one client never has two orders with one number
        numbers.add((client_id, order_id))
        theirs.append((side, client_id, order_id, draw(st.integers(min_value=1, max_value=40)),
                       draw(in_class_mostly), draw(st.sampled_from(KINDS))))
    exit_kind = draw(st.sampled_from(('MKT', 'MKT', 'MKT', 'STP', 'TRAIL', 'LMT')))
    return held, bbb, exit_owner, quantity, ours, theirs, exit_kind


@settings(max_examples=150, deadline=None, derandomize=True,
          suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
@given(book=_wire_books_with_other_clients_under_the_exits_name())
def test_whoever_else_works_under_the_exits_name_only_this_sessions_orders_are_named_and_the_exit_takes_what_is_free(
        book):
    """For ALL such books (every competing order carries a number):

      * every CancelOrderRequest carries the number of an order THIS session
        placed, on the exit's instrument and side, for the exit's own owner;
        no order of another client is touched (none goes PendingCancel), nor
        any order of ours on the other side or the other instrument;
      * the exit never ends UNKNOWN;
      * FREE is the position less everything another owner OR ANOTHER CLIENT
        has working on that side. If FREE is positive the exit is written,
        once, for exactly min(asked, FREE); this session's orders of the
        exit's owner are all cancelled if the exit did not fit beside
        everything and none of them otherwise. If nothing is free the exit
        is refused DEFERRED and nothing at all is written;
      * what is then working at the broker does not exceed the position."""
    held, bbb, exit_owner, quantity, ours, theirs, exit_kind = book
    with tempfile.TemporaryDirectory() as home:
        seen = asyncio.run(_play(Path(home), held, bbb, exit_owner, quantity, ours, theirs, exit_kind))

    own = [(trade, size) for (trade, contract, action, owner), (_symbol, _side, size, _owner, _kind)
           in zip(seen.mine, ours)
           if contract is AAA and action == seen.side and _class(owner) == _class(exit_owner)]
    displaceable = {trade.order.orderId for trade, _size in own}
    elsewhere = sum(size for (trade, contract, action, owner), (_symbol, _side, size, _owner, _kind)
                    in zip(seen.mine, ours)
                    if contract is AAA and action == seen.side and _class(owner) != _class(exit_owner))
    elsewhere += sum(size for side, _client, _order_id, size, _owner, _kind in theirs if side == 'same')
    free = abs(held) - elsewhere
    fits = sum(size for _trade, size in own) + elsewhere + quantity <= abs(held)
    in_class = any(side == 'same' and _class(owner) == _class(exit_owner)
                   for side, _client, _order_id, _size, owner, _kind in theirs)
    event("another client's order under the exit's name: " + ('yes' if in_class else 'no'))
    event('outcome: ' + ('nothing free' if free <= 0 else 'fits' if fits else
                         'own orders displaced' if own else 'clamped'))

    assert set(seen.cancels) <= displaceable, (
        f'cancel written for {sorted(set(seen.cancels) - displaceable)}; this session placed '
        f'{sorted(displaceable)} for those shares')
    assert len(seen.cancels) == len(set(seen.cancels))
    for trade, contract, action, owner in seen.mine:
        if trade.order.orderId not in seen.cancels:
            assert trade.orderStatus.status == seen.statuses[id(trade)], (
                f'order {trade.order.orderId} ({contract.symbol} {action}, {owner!r}) went '
                f'{seen.statuses[id(trade)]} -> {trade.orderStatus.status}')
    assert all(state not in ('PendingCancel', 'Cancelled') for _client, _order, state in seen.foreign_states), (
        seen.foreign_states)
    assert 'UNKNOWN' not in str(seen.result.error or ''), seen.result.error
    if free > 0:
        assert seen.result.is_success(), f'{free} were free, yet: {seen.result.error}'
        assert seen.placed == [(AAA.conId, seen.side, min(quantity, free))], (seen.placed, free)
        assert set(seen.cancels) == (set() if fits else displaceable)
        assert seen.working <= abs(held), f'{seen.working:g} working against {abs(held)} held'
    else:
        assert not seen.result.is_success() and 'DEFERRED' in seen.result.error, seen.result.error
        assert seen.placed == [] and seen.cancels == []


# ---------------------------------------------------------------------------
# The stated cost: the session learns inside the wait that the order has ended
# ---------------------------------------------------------------------------

class TestTheStatedCost:
    """With another client's order in its own list the old code wrote a cancel
    for a number it did not own and waited. It never got an answer about that
    order -- unless something else told the session, inside the wait, that
    the order had ended: its status pushed to a master client, or a
    completed-orders reply. Then the old code went on and SENT the exit. The
    exit is now DEFERRED at once in that book (no cancel is written), and is
    sent on the retry, when the order is no longer believed working.

    Both need a second API client on the account, which is not a supported
    configuration, and a coincidence of a few seconds.

    (No timer here: the new code does not wait, so the news is delivered
    right after its answer. That the old code sent when the same news landed
    inside its wait was measured on the tree before the change.)"""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('how', ['status pushed', 'completed-orders reply'])
    async def test_the_exit_is_deferred_once_without_a_cancel_and_goes_out_on_the_retry(self, desk, how):
        d = desk()
        theirs = d.gateway.other_order(AAA, 'SELL', 100, order_id=55)
        await d.connect_time_read()
        trade = d.ib.wrapper.trades[(OTHER_CLIENT, 55)]

        first = await d.exit(AAA, 100, 'global', intent='first')

        assert not first.is_success() and 'DEFERRED' in first.error and 'UNKNOWN' not in first.error, first.error
        assert d.gateway.cancels == [] and d.gateway.placed == []
        assert trade.orderStatus.status == 'Submitted', 'nothing was done to the other client\'s order'

        # Client 9's order ends, and this session is told.
        d.gateway.ends_elsewhere(theirs)
        if how == 'status pushed':
            d.ib.wrapper.orderStatus(55, 'Cancelled', Decimal(0), Decimal(0), Decimal(0), theirs.permId, 0,
                                     Decimal(0), OTHER_CLIENT, '')
        else:
            d.ib.wrapper.completedOrder(AAA, theirs, OrderState(status='Cancelled'))
        _require(trade.orderStatus.status == 'Cancelled', f'premise: the session was told ({trade.orderStatus.status})')

        retry = await d.exit(AAA, 100, 'global', intent='retry')

        assert retry.is_success(), retry.error
        assert d.gateway.cancels == []
        assert _written(d, 0) == [('SELL', 100, 'MKT')]

    @pytest.mark.asyncio
    async def test_an_order_another_client_has_staged_but_not_transmitted_is_not_cancelled_either(self, desk):
        """ib_async marks an order ``Cancelled`` LOCALLY when asked to cancel
        one that is PendingSubmit and was never transmitted (TWS confirms no
        such cancel). Handed another client's staged order, that made the old
        code believe its own stray cancel at once: it cancelled our order of
        that number (the BBB stop here), recorded client 9's order as the
        protection it had displaced, and sent the close in full beside it.
        Whether a gateway reports another client's order this way is not
        established; if one does, the close now waits like behind any order
        owned elsewhere, and nothing of ours is touched."""
        d = desk()
        bbb_stop = await d.protect(BBB, 50, owner='orb_bbb')
        theirs = d.gateway.other_order(AAA, 'SELL', 100, order_id=100, status='PendingSubmit')
        theirs.transmit = False
        await d.connect_time_read()
        staged = d.ib.wrapper.trades[(OTHER_CLIENT, 100)]
        _require(bbb_stop.order.orderId == 100 and staged.order.transmit is False
                 and staged.orderStatus.status == 'PendingSubmit',
                 f'premise: a staged order #100 of client 9 beside our BBB stop #100 ({staged})')
        before = len(d.gateway.placed)

        result = await d.exit(AAA, 100, 'global')

        assert not result.is_success() and 'DEFERRED' in result.error, result.error
        assert d.gateway.cancels == [] and d.gateway.placed_orders(before) == []
        assert bbb_stop.orderStatus.status == 'PreSubmitted' and staged.orderStatus.status == 'PendingSubmit'
        assert d.trader.executioner.pop_displaced() == []


# ---------------------------------------------------------------------------
# 4. What the change must not change
# ---------------------------------------------------------------------------
#
# Each row: a book, an exit, and what the exit wrote to the socket -- the order
# ids its CancelOrderRequests named (by the name the book gives each order),
# its PlaceOrderRequests as (side, quantity, type), and the verdict. Every row
# was driven through this stack on the tree BEFORE the change (768b2d5) and on
# the tree after it, frame by frame, and the two agreed; these are those
# values. (So were 1,059 generated books of the invariants spec, 150 of the
# wire file and 46 flips, closes and executor closes: no difference in any
# book that holds no order of another client under the exit's own name.)

async def _book(d, *orders):
    """Put the book's working orders in place. ``('ours', name, contract,
    quantity, owner, kind)`` is placed by this session through the real
    path; ``('earlier', ...)`` is this client's order from before a
    reconnect; ``('theirs', name, contract, side, quantity, owner, client,
    order id)`` is another client's. Returns the order id of each name."""
    ids = {}
    delivered = False
    for kind_of, name, *rest in orders:
        if kind_of == 'ours':
            contract, quantity, owner, kind = rest
            ids[name] = (await d.protect(contract, quantity, owner=owner, kind=kind)).order.orderId
        elif kind_of == 'earlier':
            contract, side, quantity, owner, kind, order_id = rest
            d.gateway.other_order(contract, side, quantity, client_id=OWN, order_id=order_id, owner=owner,
                                  order_type=kind)
            ids[name], delivered = order_id, True
        else:
            contract, side, quantity, owner, client_id, order_id = rest
            d.gateway.other_order(contract, side, quantity, client_id=client_id, order_id=order_id, owner=owner)
            ids[name], delivered = order_id, True
    if delivered:
        await d.connect_time_read()
    return ids


# (id, (aaa, bbb), book, (quantity, owner, kind), cancels by name, orders written, verdict)
_UNCHANGED = [
    ('plain-close', (100, 50), [], (100, 'global', 'MKT'), [], [('SELL', 100, 'MKT')], 'sent'),
    ('partial-close', (100, 50), [], (40, 'global', 'MKT'), [], [('SELL', 40, 'MKT')], 'sent'),
    ('cover-of-a-short', (-80, -30), [], (80, 'proposal', 'MKT'), [], [('BUY', 80, 'MKT')], 'sent'),
    ('partial-cover-fits-beside-the-owners-stop', (-80, -30),
     [('ours', 'stop', AAA, 30, 'orb_aaa', 'STP')],
     (50, 'orb_aaa', 'MKT'), [], [('BUY', 50, 'MKT')], 'sent'),
    ('strategy-exit-displaces-its-own-stop', (100, 50),
     [('ours', 'bbb', BBB, 50, 'orb_bbb', 'STP'), ('ours', 'stop', AAA, 100, 'orb_aaa', 'STP')],
     (100, 'orb_aaa', 'MKT'), ['stop'], [('SELL', 100, 'MKT')], 'sent'),
    ('operator-close-displaces-the-operators-stop-and-take-profit', (100, 50),
     [('ours', 'stop', AAA, 60, '', 'STP'), ('ours', 'target', AAA, 40, 'proposal', 'LMT')],
     (100, 'global', 'MKT'), ['stop', 'target'], [('SELL', 100, 'MKT')], 'sent'),
    ('operator-close-clamped-around-a-strategys-stop', (100, 50),
     [('ours', 'stop', AAA, 33.5, 'orb_other', 'STP')],
     (100, 'global', 'MKT'), [], [('SELL', Decimal('66.5'), 'MKT')], 'sent'),
    ('operator-close-deferred-behind-a-strategys-stop', (100, 50),
     [('ours', 'stop', AAA, 100, 'orb_other', 'STP')],
     (100, 'global', 'MKT'), [], [], 'DEFERRED [{stop} (owner orb_other)]'),
    ('protect-a-trailing-stop-replaces-the-operators-stop', (100, 50),
     [('ours', 'stop', AAA, 100, '', 'STP')],
     (100, 'global', 'TRAIL'), ['stop'], [('SELL', 100, 'TRAIL')], 'sent'),
    ('protect-a-take-profit-deferred-behind-a-strategys-stop', (100, 50),
     [('ours', 'stop', AAA, 100, 'orb_other', 'STP')],
     (100, 'global', 'LMT'), [], [], 'DEFERRED [{stop} (owner orb_other)]'),
    ('earlier-session-stop-displaced', (100, 50),
     [('earlier', 'stop', AAA, 'SELL', 100, 'orb_aaa', 'STP', 12)],
     (100, 'orb_aaa', 'MKT'), ['stop'], [('SELL', 100, 'MKT')], 'sent'),
    ('another-clients-order-of-another-owner-holds-everything', (100, 50),
     [('ours', 'bbb', BBB, 50, 'orb_bbb', 'STP'), ('theirs', 'theirs', AAA, 'SELL', 100, 'orb_theirs', OTHER_CLIENT, 100)],
     (100, 'global', 'MKT'), [], [], 'DEFERRED [{theirs} (owner orb_theirs)]'),
    ('another-clients-order-of-another-owner-holds-part', (100, 50),
     [('theirs', 'theirs', AAA, 'SELL', 40, 'orb_theirs', OTHER_CLIENT, 41)],
     (100, 'global', 'MKT'), [], [('SELL', 60, 'MKT')], 'sent'),
    ('two-clients-orders-share-a-number', (100, 50),
     [('ours', 'stop', AAA, 60, 'orb_aaa', 'STP'), ('theirs', 'theirs', AAA, 'SELL', 40, 'orb_theirs', OTHER_CLIENT, 100)],
     (30, 'global', 'MKT'), [], [], 'DEFERRED [{stop} (owner orb_aaa), {theirs} (owner orb_theirs)]'),
    ('another-clients-order-on-the-other-side-in-the-exits-class', (100, 50),
     [('theirs', 'theirs', AAA, 'BUY', 100, '', OTHER_CLIENT, 41)],
     (100, 'global', 'MKT'), [], [('SELL', 100, 'MKT')], 'sent'),
    ('another-clients-order-on-the-other-instrument-in-the-exits-class', (100, 50),
     [('theirs', 'theirs', BBB, 'SELL', 50, 'global', OTHER_CLIENT, 41)],
     (100, 'global', 'MKT'), [], [('SELL', 100, 'MKT')], 'sent'),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('held,book,exit_,cancels,written,verdict',
                         [row[1:] for row in _UNCHANGED], ids=[row[0] for row in _UNCHANGED])
async def test_an_exit_in_a_book_without_another_clients_order_under_its_name_writes_what_it_always_wrote(
        desk, held, book, exit_, cancels, written, verdict):
    d = desk(*held)
    ids = await _book(d, *book)
    before = len(d.gateway.placed)
    quantity, owner, kind = exit_

    result = await d.exit(AAA, quantity, owner, kind=kind)

    assert d.gateway.cancels == [ids[name] for name in cancels]
    assert _written(d, before) == [(side, Decimal(str(size)), order_type) for side, size, order_type in written]
    if verdict == 'sent':
        assert result.is_success(), result.error
    else:
        assert not result.is_success()
        named = verdict.removeprefix('DEFERRED ').format(**ids)
        assert result.error.startswith('DEFERRED: ') and f'owned elsewhere {named};' in result.error, result.error
        assert 'placed by API client' not in result.error
