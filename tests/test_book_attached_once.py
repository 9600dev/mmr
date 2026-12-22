"""The order book hears each order event of the live connection once.

``Trader.setup_subscriptions`` subscribes the order book to five ib_async
events - order status, new order, open order, order modified, order
cancelled - through ``EventSubject.subscribe_to_eventkit_event``. eventkit
calls a listener as often as it was connected, and the book is already on
those events when setup runs in two situations: after a reconnect
(``IBAIORx.connect_async`` carries the old IB object's listeners to the new
one) and when the reconnect loop runs a failed setup again on the same
connection. Connected without asking, the book was on four of the five
events twice after every reconnect (1 2 2 2 2), three times after a retried
setup (2 3 3 3 3), five times after a setup retried three times (4 5 5 5 5):
every new, opened, modified and cancelled order was entered in the book and
published that often (BUG-105).

Three things are stated here.

THE FUNCTION. Whatever the order of subscriptions, carry-overs and other
listeners, a subject is on an event it was subscribed to exactly once - and
"already connected" means THIS subject, not "some listener with the same
function": the wrapper's trade stream is another EventSubject on the status
event, and a subscription that took its slot for the book's would leave the
book off that event for good.

THE STACK. On the real driver (``tests/reconnect_harness.py``: Trader,
IBAIORx and all of ib_async over a gateway in memory), after every sequence
of reconnects, failed setups and retried setups: the book has one slot on
each of the five order events of the live IB object, no listener is on any
carried event twice, and one emit is one book entry and one update.

EXITS. What a reconnect leaves behind does not change what an exit does: the
same orders and cancels reach the gateway, with the same answers, on a
connection that was reconnected or set up twice as on the first one - a
close beside its stop, a cover, a partial close, the reduction half of a
flip, a strategy's close beside its own stop, a cancel by order id (which
looks the order up in the book), cancel-all (which walks it).
"""
import asyncio
import collections
import contextlib
import shutil
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest
from eventkit import Event
from hypothesis import HealthCheck, Phase, given, settings
from hypothesis import strategies as st
from ib_async import Order, Trade
from ib_async._pb import (CancelOrderRequest_pb2, OpenOrder_pb2, Order_pb2, OrderState_pb2,
                          PlaceOrderRequest_pb2)

from ib3_harness import proto_frame
from reconnect_harness import REQUEST_NAMES, LinkWorld, handler_count, stock
from trader.common.dataclass_cache import UpdateEvent
from trader.common.reactivex import EventSubject
from trader.listeners.ibreactive import (_PRESERVED_IB_EVENTS, _restore_event_handlers,
                                         _snapshot_event_handlers)
from trader.messaging.trader_service_api import TraderServiceApi

AAPL = stock(265598, 'AAPL')                                    # held long, USD
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')     # held short, AUD
NVDA = stock(4815747, 'NVDA')                                   # not held; a published ticker
ORDER_EVENTS = ['orderStatusEvent', 'newOrderEvent', 'openOrderEvent', 'orderModifyEvent', 'cancelOrderEvent']
MARKET = {'order_type': 'MARKET'}
IN_OPEN_ORDER = 5                                               # the id of the message TWS lists an open order with


@contextlib.contextmanager
def entries_made(book):
    """Order ids, once for each time the book took an order in. Counted where
    it does: the book itself keeps ONE entry of an order's record however
    many events it had (``BookSubject._newest_first``)."""
    made: list = []
    take_in = book.add_update_trade

    def counted(seen):
        made.append(seen.order.orderId if isinstance(seen, Trade) else seen.orderId)
        return take_in(seen)
    book.add_update_trade = counted
    try:
        yield made
    finally:
        del book.add_update_trade


def listeners(event) -> collections.Counter:
    """(owner, function) of every live listener on an eventkit event, with
    how many times it is connected."""
    found: collections.Counter = collections.Counter()
    for slot in event._slots.slots:
        owner = slot.weakref() if slot.weakref is not None else slot.obj
        if slot.weakref is not None and owner is None:
            continue                                        # collected, its slot not yet removed
        found[(id(owner) if owner is not None else None, slot.func)] += 1
    return found


# ================================================================================ the function

def _subscribe(subject, events) -> None:
    asyncio.run(subject.subscribe_to_eventkit_event(events))


def _heard_per_emit(subject, event) -> int:
    """How many times one emit on ``event`` reaches the subject's observers."""
    heard = []
    subscription = subject.subscribe(on_next=heard.append)
    try:
        event.emit('one emit')
    finally:
        subscription.dispose()
    return len(heard)


@pytest.mark.parametrize('how', ['one event', 'a list of one', 'a list that names it twice'])
@pytest.mark.parametrize('times', [1, 2, 5])
def test_a_subject_subscribed_to_an_event_any_number_of_times_is_on_it_once(how, times):
    subject, event = EventSubject(), Event('orderStatusEvent')
    for _ in range(times):
        _subscribe(subject, {'one event': event, 'a list of one': [event],
                             'a list that names it twice': [event, event]}[how])
    assert handler_count(event, subject.on_eventkit_update) == 1
    assert _heard_per_emit(subject, event) == 1


@pytest.mark.parametrize('as_a_list', [False, True])
def test_another_subject_on_the_event_does_not_stand_in_for_this_one(as_a_list):
    """The production pair: the wrapper's trade stream is on the status event
    before the book ever is, with the same FUNCTION. The book must still get
    its own slot. A subscription that asked "is this function connected?" -
    which is how the carry-over de-duplicates - would leave the book off the
    one event that tells it an order has filled or was cancelled."""
    event = Event('orderStatusEvent')
    trade_stream, book = EventSubject(event), EventSubject()
    _subscribe(book, [event] if as_a_list else event)
    assert handler_count(event, trade_stream.on_eventkit_update) == 1
    assert handler_count(event, book.on_eventkit_update) == 1
    assert _heard_per_emit(book, event) == 1 and _heard_per_emit(trade_stream, event) == 1
    # ... and in the other order, and again
    _subscribe(trade_stream, [event] if as_a_list else event)
    _subscribe(book, [event] if as_a_list else event)
    assert listeners(event) == {(id(trade_stream), EventSubject.on_eventkit_update): 1,
                                (id(book), EventSubject.on_eventkit_update): 1}


@pytest.mark.parametrize('as_a_list', [False, True])
def test_a_subject_the_event_holds_strongly_is_connected_already(as_a_list):
    """However the slot came to be there - a weak reference (``event +=``,
    the carry-over) or a strong one - the listener is called once per slot."""
    subject, event = EventSubject(), Event('newOrderEvent')
    event.connect(subject.on_eventkit_update, keep_ref=True)
    _subscribe(subject, [event] if as_a_list else event)
    assert handler_count(event, subject.on_eventkit_update) == 1
    assert _heard_per_emit(subject, event) == 1


@pytest.mark.parametrize('already_on', range(2 ** len(ORDER_EVENTS)), ids=lambda bits: format(bits, '05b'))
def test_a_subject_on_some_events_of_a_list_is_added_to_the_others_and_only_to_them(already_on):
    """Each event of a list is judged by itself, wherever it stands in the
    list. Every reconnect leaves the book on four of the five (the carry-over
    took it across) and off the fifth (it was dropped from the status event);
    here it is every subset of the five - all 32 - so that neither "it is on
    the first, so it is on all of them" nor "it is missing from one, so add
    it to all of them" can pass."""
    events = [Event(name) for name in ORDER_EVENTS]
    book = EventSubject()
    for index, event in enumerate(events):
        if already_on >> index & 1:
            event += book.on_eventkit_update
    _subscribe(book, events)
    assert [handler_count(event, book.on_eventkit_update) for event in events] == [1, 1, 1, 1, 1]
    assert [_heard_per_emit(book, event) for event in events] == [1, 1, 1, 1, 1]


@pytest.mark.parametrize('as_a_list', [False, True])
def test_another_listener_of_the_same_subject_does_not_stand_in_for_this_one(as_a_list):
    """"Already connected" is this object AND this function. Something else
    of the subject's on the event - here its completion - is not the listener
    that feeds it."""
    subject, event = EventSubject(), Event('cancelOrderEvent')
    event += subject.on_completed
    _subscribe(subject, [event] if as_a_list else event)
    assert handler_count(event, subject.on_eventkit_update) == 1
    assert handler_count(event, subject.on_completed) == 1


def test_the_subject_given_its_events_at_construction_is_not_given_them_again():
    """IBAIORx builds its own streams this way; a later subscription to the
    same event must not double them either."""
    event = Event('pendingTickersEvent')
    subject = EventSubject(eventkit_event=event)
    _subscribe(subject, event)
    _subscribe(subject, [event])
    assert handler_count(event, subject.on_eventkit_update) == 1


# -- every order of subscriptions, carry-overs and other listeners -----------------------------------

class _Connection:
    """What IBAIORx.connect_async does to listeners, and nothing else: a
    fresh object with fresh events, to which the old one's listeners are
    carried by the production functions."""

    def __init__(self) -> None:
        for name in ORDER_EVENTS:
            setattr(self, name, Event(name))

    def events(self) -> list:
        return [getattr(self, name) for name in ORDER_EVENTS]

    def replaced(self) -> '_Connection':
        fresh = _Connection()
        _restore_event_handlers(fresh, _snapshot_event_handlers(self))
        return fresh


_STEPS = st.one_of(
    st.tuples(st.just('the book is subscribed to one event'), st.integers(0, 4)),
    st.tuples(st.just('the book is subscribed to a list of events'),
              st.lists(st.integers(0, 4), min_size=1, max_size=7)),
    st.tuples(st.just('another subject of the same class is put on an event'), st.integers(0, 4)),
    st.tuples(st.just('the book is connected to an event with a strong reference'), st.integers(0, 4)),
    st.tuples(st.just('the connection is replaced and its listeners are carried over'), st.just(0)),
)


@settings(max_examples=300, deadline=None)
@given(st.lists(_STEPS, max_size=14))
def test_after_any_sequence_a_subject_is_on_each_event_it_was_subscribed_to_once_and_on_no_event_twice(steps):
    connection, book, other = _Connection(), EventSubject(), EventSubject()
    for kind, where in steps:
        events = connection.events()
        named: list = []
        others_before = [handler_count(event, other.on_eventkit_update) for event in events]
        if kind == 'the book is subscribed to one event':
            _subscribe(book, events[where])
            named = [where]
        elif kind == 'the book is subscribed to a list of events':
            _subscribe(book, [events[index] for index in where])
            named = where
        elif kind == 'another subject of the same class is put on an event':
            if other.on_eventkit_update not in events[where]:
                events[where] += other.on_eventkit_update
            others_before[where] = 1
        elif kind == 'the book is connected to an event with a strong reference':
            if book.on_eventkit_update not in events[where]:
                events[where].connect(book.on_eventkit_update, keep_ref=True)
        else:
            connection = connection.replaced()
            events = connection.events()
            others_before = [handler_count(event, other.on_eventkit_update) for event in events]
        counts = [handler_count(event, book.on_eventkit_update) for event in events]
        assert all(count <= 1 for count in counts), f'after {kind}: the book is on an event {max(counts)} times'
        assert all(counts[index] == 1 for index in named), f'after {kind}: the book is not on an event it was given'
        # one emit is heard as often as the book is connected: once, or not at all
        assert [_heard_per_emit(book, event) for event in events] == counts
        # and nothing a subscription of the book does touches another subject's listeners
        assert [handler_count(event, other.on_eventkit_update) for event in events] == others_before


# ================================================================================== the stack

class _World:
    """One trader on the real stack, with its own directory and patches (a
    generated example cannot use pytest's function-scoped fixtures).

    Always with the order path wired (the executioner, and an event store
    behind the order tracker). The exits need it; the rest need the second
    half only: every setup replays the broker's history and then waits - in
    real time, up to a second - for the tracker to have journaled what it
    holds, and a tracker with nowhere to journal never has."""

    def __init__(self) -> None:
        self.directory = Path(tempfile.mkdtemp(prefix='book-attached-once-'))
        self.monkeypatch = pytest.MonkeyPatch()
        try:
            self.world = world = LinkWorld(self.directory, self.monkeypatch, order_path=True)
            world.hold(AAPL, 100.0, 150.25)
            world.hold(BHP, -40.0, 45.5)
            world.gateway.acknowledge_orders = True
        except BaseException:
            self.close()
            raise

    def __enter__(self):
        return self.world

    def __exit__(self, *_exc) -> None:
        self.close()

    def close(self) -> None:
        try:
            world = getattr(self, 'world', None)
            if world is not None:
                world.close()
        finally:
            self.monkeypatch.undo()
            shutil.rmtree(self.directory, ignore_errors=True)


def _reconnect(world) -> None:
    world.drop()
    world.reconnected()


def _ib_says_data_lost(world) -> None:
    world.gateway.error(1101, 'Connectivity between IB and TWS has been restored - data lost.')
    world.reconnected()


def _reconnect_and_the_first_setup_times_out_at_the_open_orders(world) -> None:
    world.gateway.unanswered['allOpenOrders'] = 1           # ... and setup is run again on the SAME IB object
    sessions = len(world.gateway.sessions)
    _reconnect(world)
    assert len(world.gateway.sessions) == sessions + 1 and len(world.gateway.session.asked('allOpenOrders')) == 2


def _reconnect_and_the_first_setup_times_out_at_the_positions(world) -> None:
    world.gateway.fail('positions', 'silent', 2)            # setup's own read (ib_async's connect made the first)
    sessions = len(world.gateway.sessions)
    _reconnect(world)
    assert len(world.gateway.sessions) == sessions + 1 and world.gateway.failures_pending() == []


def _reconnect_and_the_first_setup_is_cut_by_a_second_drop(world) -> None:
    world.gateway.fail('positions', 'hangup', 2)
    sessions = len(world.gateway.sessions)
    _reconnect(world)
    assert len(world.gateway.sessions) == sessions + 2 and world.gateway.failures_pending() == []


def _reconnect_and_setup_is_run_four_times(world) -> None:
    world.gateway.unanswered['allOpenOrders'] = 3
    _reconnect(world)
    assert len(world.gateway.session.asked('allOpenOrders')) == 4


def _the_setup_is_run_again_on_the_live_connection(world) -> None:
    """What the reconnect loop does when its own call follows a setup that
    ib_async's connected event has already finished: the same setup, twice,
    on one IB object."""
    world.run(world.trader.connected_event())
    world.settle()


def _a_setup_on_the_live_connection_fails_after_the_book_step(world) -> None:
    """The failed try of a retried setup, on its own: the book has been
    subscribed, the open orders never come, the setup raises. Nothing runs it
    again here - the next step may, or a reconnect may come first."""
    world.gateway.unanswered['allOpenOrders'] = 1
    with pytest.raises(asyncio.TimeoutError):
        world.run(world.trader.connected_event())
    world.settle()


RECONNECT = 'the socket drops and the trader reconnects'
RETRIED = 'a reconnect whose first setup times out at the open orders'
CUT = 'a reconnect whose first setup is cut by a second drop'
AGAIN = 'the setup is run again on the live connection'
FAILED = 'a setup on the live connection fails after the book step'
STEPS = {
    RECONNECT: _reconnect,
    'IB says 1101 and the trader reconnects by itself': _ib_says_data_lost,
    RETRIED: _reconnect_and_the_first_setup_times_out_at_the_open_orders,
    'a reconnect whose first setup times out at the positions': _reconnect_and_the_first_setup_times_out_at_the_positions,
    CUT: _reconnect_and_the_first_setup_is_cut_by_a_second_drop,
    'a reconnect whose setup is run four times': _reconnect_and_setup_is_run_four_times,
    AGAIN: _the_setup_is_run_again_on_the_live_connection,
    FAILED: _a_setup_on_the_live_connection_fails_after_the_book_step,
}
# The five ways the book can meet a setup: on a new IB object that was given its listeners by the
# carry-over (a reconnect), on the same IB object after a failure inside the reconnect loop, on the
# second new IB object of one outage, on the same IB object after a setup that worked, and - the
# state in between - after a setup that failed and has not been run again. The other three steps
# are one of these with another trigger or another count.
MECHANISMS = [RECONNECT, RETRIED, CUT, AGAIN, FAILED]


def _the_book_is_attached_once(world, after: str, setup_finished: bool = True) -> None:
    trader, client, ib = world.trader, world.client, world.ib
    book = trader.book
    assert ib.isConnected(), f'after {after}: not connected'
    # one slot owned by the book on each of the five order events of the live IB object
    on_each = {name: world.handlers(getattr(ib, name), book.on_eventkit_update) for name in ORDER_EVENTS}
    assert on_each == {name: 1 for name in ORDER_EVENTS}, f'after {after}: {on_each}'
    # the other EventSubject of the status event still has its own
    assert world.handlers(ib.orderStatusEvent, client.trades_subject.on_eventkit_update) == 1, after
    # no listener is on any event the wrapper carries from one IB object to the next twice
    twice = [(name, count) for name in _PRESERVED_IB_EVENTS
             for count in listeners(getattr(ib, name)).values() if count != 1]
    assert twice == [], f'after {after}: {twice}'
    # ONE EMIT, ONE ENTRY, ONE UPDATE. A real order first: ib_async emits the new-order event when it is
    # placed and the status event when the gateway answers.
    heard: list = []
    subscription = book.subscribe(on_next=heard.append)
    try:
        world.publisher.clear()
        order = Order(orderId=ib.client.getReqId(), action='BUY', totalQuantity=3, orderType='LMT', lmtPrice=44.0,
                      tif='DAY', account='DU_FAKE')
        with entries_made(book) as made:
            trade = ib.placeOrder(BHP, order)
            world.settle()
            assert trade.orderStatus.status == 'Submitted'
            assert (len(heard), len(made)) == (2, 2), \
                f'after {after}: a new order and its status were {len(heard)} updates'
            # ... then the three events only the book listens to, with that order
            for position, name in enumerate(['openOrderEvent', 'orderModifyEvent', 'cancelOrderEvent'], start=3):
                getattr(ib, name).emit(trade)
                assert (len(heard), len(made)) == (position, position), f'after {after}: one {name} was not one update'
        assert set(made) == {order.orderId} and all(item is trade for item in heard)
        # (The order is placed through ib_async itself, whose ids start again on every connection: an earlier
        # connection's order of this id keeps its record behind this one's. The trader's own orders never
        # repeat an id: they are numbered past the journal's.)
        assert [held is trade for held in book.get_trades()[order.orderId]].count(True) == 1
        assert book.get_trade(order.orderId) is trade and book.get_order(order.orderId) is order
    finally:
        subscription.dispose()
    if setup_finished:
        # and what the trader itself publishes of them, once a setup has run to its end
        assert world.set_up(), f'after {after}: the connection is not subscribed'
        published = [value for topic, value in world.publisher.published
                     if topic == 'dataclass' and isinstance(value, UpdateEvent) and value.item is trade]
        assert len(published) == 5, f'after {after}: five order events were published {len(published)} times'
    assert world.errors == [], f'after {after}'


def _run(*steps: str) -> None:
    with _World() as world:
        world.start()
        world.publish(NVDA)
        _the_book_is_attached_once(world, 'the first connection')
        for index, step in enumerate(steps, start=1):
            with world.quietly():                           # a timed-out setup and its backoff are hundreds of lines
                STEPS[step](world)
            _the_book_is_attached_once(world, f'step {index} of {list(steps)} ({step})',
                                       setup_finished=step != FAILED)


def test_on_the_first_connection_the_book_is_attached_once():
    _run()


@pytest.mark.parametrize('step', sorted(STEPS))
def test_after_each_kind_of_step_the_book_is_attached_once(step):
    _run(step)


@pytest.mark.parametrize('first', MECHANISMS)
@pytest.mark.parametrize('second', MECHANISMS)
def test_after_every_two_steps_in_a_row_the_book_is_attached_once(first, second):
    """Every ordered pair of the five mechanisms, the same one twice
    included: a retried setup and then a reconnect, a failed setup and then
    its retry, a failed setup and then a reconnect that never retried it on
    that connection, two failed setups in a row."""
    _run(first, second)


# No shrinking: every example boots a trader, and a failing sequence of at most six steps is short
# enough to read as it is.
@settings(max_examples=10, deadline=None, suppress_health_check=[HealthCheck.too_slow],
          phases=(Phase.explicit, Phase.reuse, Phase.generate))
@given(st.lists(st.sampled_from(sorted(STEPS)), min_size=3, max_size=6))
def test_after_any_sequence_of_reconnects_and_setups_the_book_is_attached_once(steps):
    _run(*steps)


def test_a_link_that_reconnects_forty_times_leaves_the_book_attached_once():
    """Not only the first few: a book that gains a slot now and then - one in
    ten reconnects, or one for every retried setup - passes any short
    sequence. Forty reconnects, every fourth with a setup that is run twice;
    the book is looked at after each of them."""
    with _World() as world:
        world.start()
        with world.quietly():
            for reconnect in range(1, 41):
                if reconnect % 4 == 0:
                    world.gateway.unanswered['allOpenOrders'] = 1
                _reconnect(world)
                on_each = [world.handlers(getattr(world.ib, name), world.trader.book.on_eventkit_update)
                           for name in ORDER_EVENTS]
                assert on_each == [1, 1, 1, 1, 1], f'after reconnect {reconnect}: {on_each}'
        _the_book_is_attached_once(world, 'forty reconnects')


# ====================================================================================== exits

def _expressive(world, contract, action, quantity, intent, spec=MARKET, owner='proposal', allow_open=True):
    return world.run(world.trader.place_expressive_order(
        contract, action, quantity, spec, algo_name=owner, client_intent_id=intent, allow_open=allow_open))


def _stop(world, contract, action, quantity, price, intent, owner=''):
    return world.run(world.trader.place_standalone_order(
        contract, action, quantity, 'STP', aux_price=price, order_ref=owner, client_intent_id=intent))


def _close_beside_its_stop(world, say) -> None:
    say('the stop', _stop(world, AAPL, 'SELL', 100, 138.25, 'stop-aapl'))
    say('the close', _expressive(world, AAPL, 'SELL', 100, 'close-aapl'))


def _cover_beside_its_stop(world, say) -> None:
    say('the stop', _stop(world, BHP, 'BUY', 40, 49.9, 'stop-bhp'))
    say('the cover', _expressive(world, BHP, 'BUY', 40, 'cover-bhp'))


def _partial_close_at_a_limit(world, say) -> None:
    say('the trim', _expressive(world, AAPL, 'SELL', 40, 'trim-aapl',
                                {'order_type': 'LIMIT', 'limit_price': 151.5, 'tif': 'DAY'}))


def _reduction_half_of_a_flip(world, say) -> None:
    # No risk gate is wired in this harness, so the opening 50 are refused (fail closed) in every
    # history; the 100 that close the long are an exit and are sent.
    say('the flip', _expressive(world, AAPL, 'SELL', 150, 'flip-aapl'))


def _a_strategy_closes_beside_its_own_stop(world, say) -> None:
    say('the strategy\'s stop', _stop(world, AAPL, 'SELL', 100, 138.23, 'orb-stop', owner='orb_aapl'))
    say('the strategy\'s close', _expressive(world, AAPL, 'SELL', 100, 'orb-close', owner='orb_aapl',
                                             allow_open=False))


def _a_strategy_closes_beside_the_operators_stop(world, say) -> None:
    # Another owner's working reduction claims 60 of the 100: it is left working and the close is
    # clamped around it.
    say('the operator\'s stop', _stop(world, AAPL, 'SELL', 60, 138.25, 'operator-stop'))
    say('the strategy\'s close', _expressive(world, AAPL, 'SELL', 100, 'orb-close', owner='orb_aapl',
                                             allow_open=False))


def _the_direct_path(world, say) -> None:
    api = TraderServiceApi(world.trader)
    say('sell 100', world.run(api.place_order_simple(AAPL, 'SELL', None, 100, None, market_order=True,
                                                     client_intent_id='direct-aapl')))
    say('buy 40 at a limit', world.run(api.place_order_simple(BHP, 'BUY', None, 40, 45.9,
                                                              client_intent_id='direct-bhp')))


def _cancel_by_order_id(world, say) -> None:
    """`mmr cancel N` looks the order up in the BOOK (and nowhere else)."""
    api = TraderServiceApi(world.trader)
    say('the stop', _stop(world, AAPL, 'SELL', 100, 138.25, 'stop-aapl'))
    say('the resting exit', _expressive(world, BHP, 'BUY', 40, 'limit-bhp',
                                        {'order_type': 'LIMIT', 'limit_price': 41.0, 'tif': 'GTC'}))
    for order_id in sorted(world.trader.book.get_orders()):
        say('cancel by id', api.cancel_order(order_id))
        world.settle()
    say('cancel an id the book does not have', api.cancel_order(987_654))


def _cancel_all(world, say) -> None:
    """`mmr cancel-all` walks the book: one cancel for each order in it."""
    say('a stop', _stop(world, AAPL, 'SELL', 60, 138.25, 'stop-aapl'))
    say('another', _stop(world, BHP, 'BUY', 40, 49.9, 'stop-bhp'))
    say('a resting exit', _expressive(world, AAPL, 'SELL', 40, 'limit-aapl',
                                      {'order_type': 'LIMIT', 'limit_price': 171.0, 'tif': 'GTC'}))
    result = TraderServiceApi(world.trader).cancel_all()
    world.settle()
    say('cancel-all', result, cancelled=len(result.obj or []))


EXITS = {
    'a close beside its stop': _close_beside_its_stop,
    'a cover of the short beside its stop': _cover_beside_its_stop,
    'a partial close at a limit': _partial_close_at_a_limit,
    'the reduction half of a flip': _reduction_half_of_a_flip,
    'a strategy closes beside its own stop': _a_strategy_closes_beside_its_own_stop,
    'a strategy closes beside the operator\'s stop': _a_strategy_closes_beside_the_operators_stop,
    'the direct path: a sell and a buy to cover': _the_direct_path,
    'cancel by order id': _cancel_by_order_id,
    'cancel-all': _cancel_all,
}

HISTORIES = {
    'a reconnect': [_reconnect],
    'a reconnect whose setup was run twice': [_reconnect_and_the_first_setup_times_out_at_the_open_orders],
    'three reconnects, the last with a setup run four times': [_reconnect, _ib_says_data_lost,
                                                               _reconnect_and_setup_is_run_four_times],
}


def _what_an_exit_does(exit_name: str, history: list) -> dict:
    """Run one exit scenario on the connection ``history`` leaves, and say
    what it did in terms that do not depend on which connection that is or
    where its order ids start: every order and cancel the gateway received,
    every answer, and what the book then holds."""
    with _World() as world:
        world.start()
        world.publish(NVDA)
        with world.quietly():
            for step in history:
                step(world)
        assert world.set_up()
        connection, ib, book = world.gateway.session, world.ib, world.trader.book
        world.publisher.clear()
        answers: list = []
        # What ib_async says happened to each order from here on, counted beside the book and not by
        # it: one for every emit of each of the five order events.
        happened: collections.Counter = collections.Counter()

        def count(trade, *_rest) -> None:
            happened[trade.order.orderId] += 1

        for name in ORDER_EVENTS:
            getattr(ib, name).connect(count)

        def say(label, result, **more) -> None:
            answers.append((label, result.is_success(), str(result.error or ''),
                            bool(getattr(result, 'not_submitted', False)), sorted(more.items())))

        with entries_made(book) as made:
            EXITS[exit_name](world, say)
            world.settle()

        assert world.gateway.session is connection and world.ib is ib, 'the scenario itself lost the connection'
        every_id = sorted(set(book.get_orders()) | {detail['orderId'] for detail in connection.asked('placeOrder')})
        nth = {order_id: index for index, order_id in enumerate(every_id)}      # an order by its place, not its id
        wire = []
        for name, detail in connection.requests:
            if name == 'placeOrder':
                wire.append(('order', nth[detail['orderId']], detail['conId'], detail['action'],
                             float(detail['totalQuantity']), detail['orderType'], detail['account'],
                             detail['orderRef']))
            elif name == 'cancelOrder':
                wire.append(('cancel', nth.get(detail, detail)))
        return {
            'answers': answers,
            'wire': wire,
            'accounts named': sorted(set(connection.accounts_named('placeOrder'))),
            'book': [(nth[order_id], book.get_order(order_id).action, float(book.get_order(order_id).totalQuantity),
                      book.get_order(order_id).orderType, book.get_trade(order_id).orderStatus.status)
                     for order_id in sorted(book.get_orders())],
            'open orders': book.get_open_order_count(),
            'what the service lists': [(nth[order_id], observations[0].orderStatus.status)
                                       for order_id, observations in
                                       sorted(TraderServiceApi(world.trader).get_trades().items())],
            # (order, events ib_async emitted for it, times the book took it in, records it keeps of it)
            'events and book entries': [(nth[order_id], happened[order_id], made.count(order_id),
                                         len(book.get_trades()[order_id])) for order_id in sorted(book.get_orders())],
            'updates published': len([1 for topic, value in world.publisher.published
                                      if topic == 'dataclass' and isinstance(value, UpdateEvent)
                                      and isinstance(value.item, Trade)]),
            'errors': list(world.errors),
        }


_ON_THE_FIRST_CONNECTION: dict = {}


def _on_the_first_connection(exit_name: str) -> dict:
    if exit_name not in _ON_THE_FIRST_CONNECTION:
        _ON_THE_FIRST_CONNECTION[exit_name] = _what_an_exit_does(exit_name, [])
    return _ON_THE_FIRST_CONNECTION[exit_name]


def _one_entry_and_one_update_per_event(name: str, seen: dict) -> None:
    """The book took every order in once for each event ib_async emitted for
    it (placed, accepted, asked to cancel, cancelled ...), keeps one record of
    it, and each of those events was published once."""
    for _order, events, entries, records in seen['events and book entries']:
        assert events >= 2 and (entries, records) == (events, 1), (name, seen['events and book entries'])
    assert seen['updates published'] == sum(events for _order, events, *_rest in seen['events and book entries']), name


def test_on_the_first_connection_every_exit_goes_out_and_every_cancel_is_sent_once():
    """The scenarios themselves, where nothing has reconnected - so that
    "the same after a reconnect" below is not the same nothing."""
    did = {name: _on_the_first_connection(name) for name in EXITS}
    orders = {name: [entry[1:6] for entry in seen['wire'] if entry[0] == 'order'] for name, seen in did.items()}
    cancels = {name: [entry[1] for entry in seen['wire'] if entry[0] == 'cancel'] for name, seen in did.items()}
    stop, close = (0, AAPL.conId, 'SELL', 100.0, 'STP'), (1, AAPL.conId, 'SELL', 100.0, 'MKT')
    assert orders['a close beside its stop'] == [stop, close] and cancels['a close beside its stop'] == [0]
    assert orders['a cover of the short beside its stop'] == [(0, BHP.conId, 'BUY', 40.0, 'STP'),
                                                             (1, BHP.conId, 'BUY', 40.0, 'MKT')]
    assert cancels['a cover of the short beside its stop'] == [0]
    assert orders['a partial close at a limit'] == [(0, AAPL.conId, 'SELL', 40.0, 'LMT')]
    assert orders['the reduction half of a flip'] == [(0, AAPL.conId, 'SELL', 100.0, 'MKT')]
    assert orders['a strategy closes beside its own stop'] == [stop, close]
    assert cancels['a strategy closes beside its own stop'] == [0]
    # another owner's stop is not cancelled; the close is clamped to what it does not claim
    assert orders['a strategy closes beside the operator\'s stop'] == [(0, AAPL.conId, 'SELL', 60.0, 'STP'),
                                                                       (1, AAPL.conId, 'SELL', 40.0, 'MKT')]
    assert cancels['a strategy closes beside the operator\'s stop'] == []
    assert [order[2:] for order in orders['the direct path: a sell and a buy to cover']] == [
        ('SELL', 100.0, 'MKT'), ('BUY', 40.0, 'LMT')]
    assert cancels['cancel by order id'] == [0, 1] and cancels['cancel-all'] == [0, 1, 2]
    for name, seen in did.items():
        assert seen['errors'] == [] and seen['accounts named'] == ['DU_FAKE'], name
        _one_entry_and_one_update_per_event(name, seen)
    refused = [answer for answer in did['cancel by order id']['answers'] if not answer[1]]
    assert [label for label, *_rest in refused] == ['cancel an id the book does not have']
    assert did['cancel by order id']['open orders'] == 0 and did['cancel-all']['open orders'] == 0


@pytest.mark.parametrize('history', sorted(HISTORIES))
@pytest.mark.parametrize('exit_name', sorted(EXITS))
def test_an_exit_does_the_same_after_a_reconnect_or_a_retried_setup_as_on_the_first_connection(exit_name, history):
    """"An exit is never refusable", for a change that refuses nothing: in
    the very state it changes - a connection that was reconnected, or set up
    more than once - an exit is sent exactly as before, its displaced stop is
    cancelled exactly once, and a cancel by id still finds its order in the
    book. And the book has one entry, and the publisher one update, per event
    (before the fix: two, three or five of each for a new, opened, modified
    or cancelled order)."""
    before, after = _on_the_first_connection(exit_name), _what_an_exit_does(exit_name, HISTORIES[history])
    for what in before:
        assert after[what] == before[what], f'{exit_name}, after {history}: {what} differs'
    _one_entry_and_one_update_per_event(f'{exit_name}, after {history}', after)


# -- the stop that was there before the reconnect -----------------------------------------------------

def _the_gateway_remembers_its_orders(world) -> None:
    """The harness's gateway forgets the orders it was sent: a new connection
    is told of none, and the trader then holds their shares as claimed by an
    order nobody can see. A broker does not forget. With this, an order that
    was placed and not cancelled is listed to every new connection inside
    the answer to its open-orders requests - an openOrder and an orderStatus
    each, as TWS lists it."""
    gateway, working = world.gateway, {}
    handle, answer = gateway.handle, gateway._answer

    def handle_and_remember(session, canonical, payload):
        name = REQUEST_NAMES.get(canonical)
        if name == 'placeOrder':
            request = PlaceOrderRequest_pb2.PlaceOrderRequest.FromString(payload)
            working[request.orderId] = (request, session.client_id)
        elif name == 'cancelOrder':
            working.pop(CancelOrderRequest_pb2.CancelOrderRequest.FromString(payload).orderId, None)
        return handle(session, canonical, payload)

    def answer_with_what_is_working(session, name, detail):
        frames = answer(session, name, detail)
        if name not in ('openOrders', 'allOpenOrders'):
            return frames
        listed = []
        for order_id, (request, client_id) in sorted(working.items()):
            order = Order_pb2.Order()
            order.CopyFrom(request.order)
            order.orderId, order.clientId, order.permId = order_id, client_id, 900_000 + order_id
            listed.append(proto_frame(IN_OPEN_ORDER, OpenOrder_pb2.OpenOrder(
                orderId=order_id, contract=request.contract, order=order,
                orderState=OrderState_pb2.OrderState(status='PreSubmitted'))))
            listed.append(gateway._order_status(session, order_id, 'PreSubmitted', request.order.totalQuantity))
        return listed + frames

    gateway.handle, gateway._answer = handle_and_remember, answer_with_what_is_working


@pytest.mark.parametrize('history', sorted(HISTORIES))
@pytest.mark.parametrize('contract, action, quantity, stop_price', [
    pytest.param(AAPL, 'SELL', 100, 138.25, id='the long'), pytest.param(BHP, 'BUY', 40, 49.9, id='the short')])
def test_a_stop_from_before_the_reconnect_is_displaced_once_by_the_close_after_it(
        history, contract, action, quantity, stop_price):
    """What a close of a protected holding is on any day after the first: the
    stop was placed on an earlier connection (a GTC stop outlives every
    nightly gateway restart), the broker lists it to the new one, and the
    close has to retire it before it may go out. One cancel, one order, on
    the live connection - and the close is then in the book, where `mmr
    cancel` looks for it."""
    with _World() as world:
        _the_gateway_remembers_its_orders(world)
        world.start()
        assert _stop(world, contract, action, quantity, stop_price, 'the-stop').is_success()
        stop_id = world.gateway.session.asked('placeOrder')[0]['orderId']
        with world.quietly():
            for step in HISTORIES[history]:
                step(world)
        assert world.set_up()
        connection, book, api = world.gateway.session, world.trader.book, TraderServiceApi(world.trader)
        # the broker listed the stop to this connection; it is working, and it is one open order
        assert [(trade.order.orderId, trade.orderStatus.status) for trade in world.ib.openTrades()] == [
            (stop_id, 'PreSubmitted')]
        assert book.get_open_order_count() == 1 and book.get_trade(stop_id).orderStatus.status == 'PreSubmitted'

        close = _expressive(world, contract, action, quantity, 'the-close')
        world.settle()

        assert close.is_success(), close.error
        close_id = close.obj[0].order.orderId
        assert connection.asked('cancelOrder') == [stop_id], 'the stop was not cancelled exactly once'
        assert [(sent['orderId'], sent['conId'], sent['action'], float(sent['totalQuantity']), sent['orderType'],
                 sent['account']) for sent in connection.asked('placeOrder')] == [
            (close_id, contract.conId, action, float(quantity), 'MKT', 'DU_FAKE')]
        assert book.get_trade(stop_id).orderStatus.status == 'Cancelled'
        assert book.get_trade(close_id).orderStatus.status == 'Submitted' and book.get_open_order_count() == 1
        # ... and the close can be cancelled by its number
        assert api.cancel_order(close_id).is_success()
        world.settle()
        assert connection.asked('cancelOrder') == [stop_id, close_id] and book.get_open_order_count() == 0
        assert world.errors == []


def test_the_carry_over_and_the_setup_together_are_what_keeps_the_book_on_the_status_event():
    """Why the fix is in the subscription and not in the setup: after the
    carry-over alone the book is off the status event (the trade stream took
    the slot the de-duplication had for that function) and on the other four;
    the setup's subscription is what puts it back."""
    with _World() as world:
        world.start()
        client, book = world.client, world.trader.book
        fresh = SimpleNamespace(**{name: Event(name) for name in _PRESERVED_IB_EVENTS})
        _restore_event_handlers(fresh, _snapshot_event_handlers(world.ib))
        carried = [handler_count(getattr(fresh, name), book.on_eventkit_update) for name in ORDER_EVENTS]
        assert carried == [0, 1, 1, 1, 1]
        assert handler_count(fresh.orderStatusEvent, client.trades_subject.on_eventkit_update) == 1
        world.run(book.subscribe_to_eventkit_event([getattr(fresh, name) for name in ORDER_EVENTS]))
        assert [handler_count(getattr(fresh, name), book.on_eventkit_update) for name in ORDER_EVENTS] == [1] * 5
