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

An answer is COMPLETE only when it is certainly that read's: on a connection
on which any request has been given up before its answer came (ib_async's own
counters), an "all-clients answer" may be the late answer to an own-orders
read - the two share one request key - and records nothing.
"""
import asyncio
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st

from test_coordination_wire_identity import (AAA, BBB, OTHER_CLIENT, OWN, REQ_ALL_OPEN_ORDERS, TWS,  # noqa: F401
                                             _runtime, _shutdown, desk)
from trader.listeners.ibreactive import single_flight
from trader.trading.order_identity import order_identity, placed_by
from trader.trading.trading_runtime import Trader


class _Session:
    """As much of an ``ib_async.IB`` as the record reads: whether the socket
    is connected, and ib_async's counters of the requests given up on it."""

    def __init__(self, connected=True, abandoned=0, withdrawn=0):
        self.connected, self.abandoned, self.withdrawn = connected, abandoned, withdrawn

    def isConnected(self):
        return self.connected

    def runtimeState(self):
        return SimpleNamespace(counters=SimpleNamespace(requestsAbandoned=self.abandoned,
                                                        requestsWithdrawn=self.withdrawn))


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
# one step: ('answer', connected?, the records it lists), ('reconnect',), or a request given up on
# the current session: ('abandoned',) by its caller, ('withdrawn',) by single_flight
_ANSWER = st.tuples(st.just('answer'), st.booleans(), st.lists(_RECORDS, max_size=4))
_STEPS = st.lists(st.one_of(_ANSWER, _ANSWER, _ANSWER, st.tuples(st.just('reconnect')),
                            st.tuples(st.sampled_from(['abandoned', 'withdrawn']))), max_size=8)


@settings(max_examples=300, deadline=None)
@given(steps=_STEPS, asked=_RECORDS)
def test_an_order_counts_unless_a_complete_answer_of_this_connection_listed_it_and_the_latest_does_not(steps, asked):
    session = _Session()
    trader = _bare_trader(session)
    seen, latest, given_up = set(), None, False     # the model: of the CURRENT session only
    for step in steps:
        if step[0] == 'reconnect':
            session = _Session()
            trader.client.ib = session
            seen, latest, given_up = set(), None, False
            continue
        if step[0] in ('abandoned', 'withdrawn'):
            setattr(session, step[0], getattr(session, step[0]) + 1)
            given_up = True
            continue
        _kind, complete, listed = step
        session.connected = complete
        trader._record_all_clients_answer(session, [_record(*record) for record in listed])
        session.connected = True
        # An answer on a socket that is not connected records nothing, and
        # neither does one on a session on which a request was given up: it
        # may be the late answer to that request.
        if complete and not given_up:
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


# --------------------------------------------------------------------------- an answer that may be another request's
#
# ``reqOpenOrders`` (this client's orders) and ``reqAllOpenOrders`` share one
# request key, and IB's answer names no request. ``single_flight`` withdraws a
# request it gives up on, so the answer to it, when it is only late, completes
# the NEXT request on the key. An "all-clients answer" on a connection on
# which a request was given up may therefore list this client's orders only.

@pytest.mark.parametrize('counters', [
    dict(abandoned=1), dict(withdrawn=1), dict(abandoned=2, withdrawn=3), dict(abandoned=-1),
    dict(abandoned=False, withdrawn=False), dict(abandoned=None), dict(withdrawn='0'), dict(abandoned=0.0),
], ids=repr)
def test_on_a_session_on_which_a_request_was_given_up_or_that_cannot_say_nothing_is_recorded(counters):
    session = _Session()
    trader = _bare_trader(session)
    theirs = _record(OTHER_CLIENT, 41, 9001)
    trader._record_all_clients_answer(session, [theirs])
    before = trader._all_clients_view
    for name, value in counters.items():
        setattr(session, name, value)

    trader._record_all_clients_answer(session, [])

    assert trader._all_clients_view is before
    assert trader.ended_elsewhere(theirs) is False          # the view stays the one there was


def test_a_session_without_ib_asyncs_counters_records_nothing():
    class Bare:
        def isConnected(self):
            return True

    session = Bare()
    trader = _bare_trader(session)
    trader._record_all_clients_answer(session, [_record(OTHER_CLIENT, 41, 9001)])
    assert getattr(trader, '_all_clients_view', None) is None


def test_what_was_recorded_before_a_request_was_given_up_stays(caplog):
    """An order a clean answer no longer listed HAD ended; one it listed
    counts. Neither changes when recording stops, and the trader says once,
    per connection, that it has stopped."""
    session = _Session()
    trader = _bare_trader(session)
    ended, working = _record(OTHER_CLIENT, 41, 9001), _record(OTHER_CLIENT, 42, 9002)
    trader._record_all_clients_answer(session, [ended, working])
    trader._record_all_clients_answer(session, [working])
    session.withdrawn = 1
    with caplog.at_level('WARNING'):
        trader._record_all_clients_answer(session, [])
        trader._record_all_clients_answer(session, [])
    assert trader.ended_elsewhere(ended) is True and trader.ended_elsewhere(working) is False
    said = [record.getMessage() for record in caplog.records if 'no longer recorded' in record.getMessage()]
    assert len(said) == 1 and '1 request(s) were given up' in said[0] and '0 abandoned, 1 withdrawn' in said[0]


@pytest.mark.asyncio
async def test_the_real_sessions_counters_are_the_ones_the_rule_reads(desk):  # noqa: F811
    """Against ib_async itself: a request ``single_flight`` gives up on is
    counted WITHDRAWN, one whose caller simply stops waiting ABANDONED, and
    a session on which every request was answered counts neither."""
    d = desk()
    await d.connect_time_read()
    await d.trader.reconcile_with_broker()
    counters = d.ib.runtimeState().counters
    assert (counters.requestsAbandoned, counters.requestsWithdrawn) == (0, 0)
    assert d.trader._no_request_given_up(d.ib) is True

    answer = d.gateway._answer_open_orders
    d.gateway._answer_open_orders = lambda every_client: None        # IB does not answer
    with pytest.raises(asyncio.TimeoutError):
        await single_flight(d.ib, 'openOrders', d.ib.reqOpenOrdersAsync, 0.2)
    counters = d.ib.runtimeState().counters
    assert (counters.requestsAbandoned, counters.requestsWithdrawn) == (0, 1)
    assert d.trader._no_request_given_up(d.ib) is False

    other = desk()
    other.gateway._answer_open_orders = lambda every_client: None
    waiting = asyncio.ensure_future(other.ib.reqOpenOrdersAsync())
    await asyncio.sleep(0)
    waiting.cancel()                                                # its caller stops waiting; nothing is withdrawn
    await asyncio.sleep(0.05)
    counters = other.ib.runtimeState().counters
    assert (counters.requestsAbandoned, counters.requestsWithdrawn) == (1, 0)
    assert other.trader._no_request_given_up(other.ib) is False
    other.gateway._answer_open_orders = answer


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['MKT', 'STP'])
async def test_a_late_answer_to_an_own_orders_read_does_not_end_another_clients_working_order(desk, kind):  # noqa: F811
    """The sequence of the review of D37 (2026-12-15), on the real session.
    Client 9's SELL 100 #41 is listed by the connect-time read and working
    throughout. An own-orders read times out; the gateway delivers its answer
    while ``reconcile_with_broker``'s all-clients request is in flight, then
    that request's own answer. Recorded as an all-clients answer, the late
    one made #41 'ended elsewhere' and a close of 100 (a stop for 100) went
    out beside the live SELL 100. It records nothing: the exit is DEFERRED
    and nothing is written, as before the unit."""
    from test_exits_beside_orders_that_ended_elsewhere import (_an_open_order_read_is_given_up,
                                                               _the_late_answer_arrives_inside_the_next_read)
    d = desk()
    theirs = d.gateway.other_order(AAA, 'SELL', 100, order_id=41, owner='orb_theirs')
    await d.connect_time_read()
    trade = d.ib.wrapper.trades[(OTHER_CLIENT, 41)]
    view = d.trader._all_clients_view
    owed = await _an_open_order_read_is_given_up(d)
    _the_late_answer_arrives_inside_the_next_read(d, owed)

    await d.trader.reconcile_with_broker()
    await asyncio.sleep(0.05)

    assert owed == []           # the reconcile was handed the late answer: this client's orders, so none
    assert theirs in [entry[1] for entry in d.gateway.elsewhere] and trade.orderStatus.status == 'Submitted'
    assert d.trader._all_clients_view is view
    assert d.trader.ended_elsewhere(trade) is False
    requests = len(d.gateway.requests)
    result = await d.exit(AAA, 100, 'global' if kind == 'MKT' else '', kind=kind)
    assert not result.is_success() and 'DEFERRED' in str(result.error), result.error
    assert d.gateway.placed == [] and d.gateway.cancels == []
    assert d.gateway.working_at_the_broker(AAA, 'SELL') == 100
    # The exit would be deferred behind an order this client did not place, so
    # it makes its ONE all-clients re-read (the rest of D37, rule 3) - and on
    # this connection that answer is not an all-clients answer either: it
    # records nothing, the view stays, and the reply says the re-read did not
    # complete (rule 5).
    assert d.gateway.requests[requests:].count(REQ_ALL_OPEN_ORDERS) == 1
    assert d.trader._all_clients_view is view and d.trader.ended_elsewhere(trade) is False
    assert 'the open-order re-read did not complete; orders that have ended may still be counted' in str(result.error)


# --------------------------------------------------------------------------- two clauses nothing held

@pytest.mark.asyncio
async def test_the_bound_of_the_read_covers_the_wait_for_its_turn(desk):  # noqa: F811
    """``single_flight`` runs one open-order request at a time and bounds the
    REQUEST, not the wait for its turn. With an unanswered own-orders read
    holding the key for three seconds, an all-clients read bounded at 0.3 s
    ends at 0.3 s (the connect-time read of ``setup_subscriptions`` likewise
    ends at its 30 s, the wait included) and has sent nothing."""
    d = desk()
    await d.connect_time_read()
    view = d.trader._all_clients_view
    d.gateway._answer_open_orders = lambda every_client: None        # IB does not answer
    holder = asyncio.ensure_future(single_flight(d.ib, 'openOrders', d.ib.reqOpenOrdersAsync, 3.0))
    await asyncio.sleep(0.05)                                        # it holds the key now
    sent = len(d.gateway.requests)
    started = asyncio.get_running_loop().time()
    try:
        with pytest.raises(asyncio.TimeoutError):
            await d.trader.reread_all_open_orders(0.3)
        waited = asyncio.get_running_loop().time() - started
    finally:
        holder.cancel()
        await asyncio.gather(holder, return_exceptions=True)

    assert 0.25 <= waited < 1.5, waited
    assert d.gateway.requests[sent:] == []                           # its turn never came: nothing was asked
    assert d.trader._all_clients_view is view


@pytest.mark.parametrize('own', [None, True, '7', 7.0, 'absent'], ids=repr)
def test_a_trader_that_cannot_read_its_own_client_id_ends_no_order(own):
    """Without its own client id a trader cannot tell the orders it placed
    from the others, and an order this client placed is never judged by
    absence from an answer: nothing is 'ended elsewhere' - not client 7's
    order 12, not (``True == 1``) client 1's, not another client's."""
    session = _Session()
    trader = _bare_trader(session)
    records = [_record(OWN, 12, 9001), _record(1, 12, 9002), _record(OTHER_CLIENT, 41, 9003), _record(TWS, 0, 9004)]
    trader._record_all_clients_answer(session, records)
    trader._record_all_clients_answer(session, [])
    assert [trader.ended_elsewhere(record) for record in records] == [False, True, True, True]   # premise
    if own == 'absent':
        del trader.trading_runtime_ib_client_id
    else:
        trader.trading_runtime_ib_client_id = own
    assert [trader.ended_elsewhere(record) for record in records] == [False, False, False, False]
