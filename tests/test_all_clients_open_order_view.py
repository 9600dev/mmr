"""The Trader's view of the orders this client did not place (D37, decision 12).

``Trader.reread_all_open_orders`` is the Trader's one all-clients open-order
read; what a COMPLETE answer lists is recorded per IB object as SEEN (every
identity any complete answer of that object listed) and LATEST (what the
most recent one listed). ``Trader.ended_elsewhere(trade)`` is True exactly
for an order this client did not place that is in SEEN and not in LATEST.

What reaches the broker because of it is
``tests/test_exits_beside_orders_that_ended_elsewhere.py``. Here: who feeds
the view (the connect-time read of ``setup_subscriptions``, ``reconcile``'s
read, any later re-read), that a re-read does not feed the book, and the rule
over generated answers against a model written out in the test.
"""
import asyncio
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st

from test_coordination_wire_identity import (AAA, BBB, OTHER_CLIENT, OWN, TWS, _runtime, _shutdown,  # noqa: F401
                                             desk)
from trader.trading.order_identity import order_identity, placed_by
from trader.trading.trading_runtime import Trader


class _Session:
    """As much of an ``ib_async.IB`` as the record reads."""

    def __init__(self, connected=True):
        self.connected = connected

    def isConnected(self):
        return self.connected


def _record(client_id, order_id, perm_id):
    return SimpleNamespace(order=SimpleNamespace(clientId=client_id, orderId=order_id, permId=perm_id))


def _bare_trader(session):
    trader = Trader.__new__(Trader)
    trader.client = SimpleNamespace(ib=session)
    trader.trading_runtime_ib_client_id = OWN
    return trader


# what a record of an order carries: (client id, order id, permId)
_RECORDS = st.tuples(st.sampled_from([OWN, OTHER_CLIENT, TWS, None]), st.sampled_from([0, 12, 41, 42, -3, None]),
                     st.sampled_from([0, 9001, 9002]))
# one step: ('answer', which session, connected?, the records it lists) or ('reconnect',)
_STEPS = st.lists(st.one_of(
    st.tuples(st.just('answer'), st.booleans(), st.lists(_RECORDS, max_size=4)),
    st.tuples(st.just('reconnect'))), max_size=8)


@settings(max_examples=300, deadline=None)
@given(steps=_STEPS, asked=_RECORDS)
def test_an_order_counts_unless_a_complete_answer_of_this_connection_listed_it_and_the_latest_does_not(steps, asked):
    session = _Session()
    trader = _bare_trader(session)
    seen, latest = set(), None                  # the model: of the CURRENT session only
    for step in steps:
        if step[0] == 'reconnect':
            session = _Session()
            trader.client.ib = session
            seen, latest = set(), None
            continue
        _kind, complete, listed = step
        session.connected = complete
        trader._record_all_clients_answer(session, [_record(*record) for record in listed])
        session.connected = True
        if complete:                            # an answer on a socket that is not connected records nothing
            latest = {order_identity(*record) for record in listed} - {None}
            seen |= latest
    identity = order_identity(*asked)
    expected = (latest is not None and not placed_by(asked[0], asked[1], OWN)
                and identity is not None and identity in seen and identity not in latest)
    assert trader.ended_elsewhere(_record(*asked)) is expected
    if placed_by(asked[0], asked[1], OWN):
        assert trader.ended_elsewhere(_record(*asked)) is False     # whatever any answer lists


def test_what_one_connection_saw_is_not_what_the_next_one_saw():
    """Listed on the old connection, absent from the new connection's first
    answer: nothing on the NEW connection ever listed it, so it is not
    'ended' there (ib_async's list of the new session does not hold it
    either; a record that somehow survived must not be released on it)."""
    old, new = _Session(), _Session()
    trader = _bare_trader(old)
    theirs = _record(OTHER_CLIENT, 41, 9001)
    trader._record_all_clients_answer(old, [theirs])
    trader.client.ib = new
    assert trader.ended_elsewhere(theirs) is False          # the view is the old connection's
    trader._record_all_clients_answer(new, [])
    assert trader.ended_elsewhere(theirs) is False          # never listed on this one
    trader._record_all_clients_answer(new, [theirs])
    trader._record_all_clients_answer(new, [])
    assert trader.ended_elsewhere(theirs) is True


@pytest.mark.parametrize('answer', [None, 'no answer', 7, [object()], [SimpleNamespace()]], ids=repr)
def test_an_answer_that_cannot_be_read_records_nothing_and_never_raises(answer):
    session = _Session()
    trader = _bare_trader(session)
    theirs = _record(OTHER_CLIENT, 41, 9001)
    trader._record_all_clients_answer(session, [theirs])
    before = trader._all_clients_view
    trader._record_all_clients_answer(session, answer)
    assert trader._all_clients_view is before and trader.ended_elsewhere(theirs) is False


@pytest.mark.asyncio
async def test_the_connect_time_read_feeds_the_view_and_a_later_read_does_not_feed_the_book(tmp_path):
    trader, gateway = _runtime(tmp_path)
    theirs = gateway.other_order(AAA, 'SELL', 100, order_id=41)
    manual = gateway.other_order(BBB, 'BUY', 25, client_id=TWS, order_id=0)
    try:
        await asyncio.wait_for(trader.setup_subscriptions(), 20)
        their_trade, = trader.working_trades(AAA)
        manual_trade, = trader.working_trades(BBB)
        assert not trader.ended_elsewhere(their_trade) and not trader.ended_elsewhere(manual_trade)
        in_the_book = {key: list(orders) for key, orders in trader.book.get_orders().items()}

        gateway.ends_elsewhere(theirs)
        gateway.ends_elsewhere(manual)
        answer = await trader.reread_all_open_orders(5)

        assert answer == []
        assert trader.ended_elsewhere(their_trade) is True and trader.ended_elsewhere(manual_trade) is True
        # ib_async still lists both as working: nothing told this client they ended
        assert trader.working_trades(AAA) == [their_trade] and trader.working_trades(BBB) == [manual_trade]
        assert {key: list(orders) for key, orders in trader.book.get_orders().items()} == in_the_book
    finally:
        _shutdown(trader)


@pytest.mark.asyncio
async def test_the_read_is_bounded_and_a_read_that_fails_raises_and_records_nothing(desk):  # noqa: F811
    d = desk()
    theirs = d.gateway.other_order(AAA, 'SELL', 100, order_id=41)
    await d.trader.reread_all_open_orders(5)
    view = d.trader._all_clients_view
    d.gateway.ends_elsewhere(theirs)
    d.gateway._answer_open_orders = lambda every_client: None        # IB does not answer
    started = asyncio.get_running_loop().time()

    with pytest.raises(asyncio.TimeoutError):
        await d.trader.reread_all_open_orders(0.2)

    assert asyncio.get_running_loop().time() - started < 2.0
    assert d.trader._all_clients_view is view
    assert d.trader.ended_elsewhere(d.ib.wrapper.trades[(OTHER_CLIENT, 41)]) is False


@pytest.mark.asyncio
async def test_reconciles_read_feeds_the_view(desk):  # noqa: F811
    """An order another client placed since connect is first delivered by
    ``reconcile_with_broker``'s all-clients read. That answer is recorded: the
    order counts (it defers the exit, as today), and once a later reconcile no
    longer lists it, it stops counting."""
    d = desk()
    await d.trader.reread_all_open_orders(5)                         # the connect-time read: nothing
    theirs = d.gateway.other_order(AAA, 'SELL', 100, order_id=41, owner='orb_theirs')
    await d.trader.reconcile_with_broker()
    trade = d.ib.wrapper.trades[(OTHER_CLIENT, 41)]
    assert d.trader.ended_elsewhere(trade) is False
    deferred = await d.exit(AAA, 100, 'global', intent='first')
    assert not deferred.is_success() and 'DEFERRED' in deferred.error, deferred.error

    d.gateway.ends_elsewhere(theirs)
    await d.trader.reconcile_with_broker()

    assert d.trader.ended_elsewhere(trade) is True
    before = len(d.gateway.placed)
    sent = await d.exit(AAA, 100, 'global', intent='second')
    assert sent.is_success(), sent.error
    assert [(request.order.action, request.order.totalQuantity) for request in d.gateway.placed[before:]] == [
        ('SELL', '100')]
    assert d.gateway.cancels == []
