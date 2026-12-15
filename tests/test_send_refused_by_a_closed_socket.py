"""An order ib_async refused to send on a closed socket reserves nothing and is
answered "not sent".

``Trader.reconnect()`` takes no order lock and a peer can close the socket at
any moment, so an order can be reserved on a live socket and handed to a dead
one. ib_async refuses that hand-over itself: its client checks the socket
before the frame is queued, and the session records the Trade only after the
send has returned. Until 2026-12 the placement chokepoint filed that like any
send whose receipt was lost - UNKNOWN, the reservation kept - and because a
claim older than the next session's replay is never released by absence, the
shares stayed spoken for until an operator ran ``mmr reservations settle``:
every later exit of them was DEFERRED, the executor neither retried its close
nor re-placed its stop (the register's UNSURE-02).

The owner's decision 17b (2026-12-13): "a synchronous Not-connected from the
send proves nothing left the process". So:

1. the proof is ONE fact, established where the order is handed to ib_async
   (``ib_compat.place_order_checked``): the library's own ``ConnectionError``,
   on a client that reports not connected, with no Trade on record;
2. on it the chokepoint releases the order's reservation and answers a
   refusal that reads neither UNKNOWN nor DEFERRED; the intent is journaled
   REJECTED with no order and the reply says that nothing was sent;
3. a reservation that cannot be released stays, and the answer stays UNKNOWN;
4. a later exit of the same shares is not deferred behind that send, and the
   same intent id replays its refusal and sends nothing;
5. a send that fails in any OTHER way is UNKNOWN with its reservation, as
   before;
6. the proof is about one order: a leg cut after an earlier order of the same
   placement was handed over leaves the placement UNKNOWN;
7. exits that coordination cancelled to make room for the order are named and
   not re-placed, as for an UNKNOWN;
8. the opening half of a position-crossing order cut after its reduction went
   out is REJECTED, the order PARTIAL.

Everything here runs on the real stack of ``tests/reconnect_harness.py`` with
the order path wired - the real ``Trader``, executioner, reduction
coordination, durable intent journal, ``IBAIORx`` and ib_async - against a
gateway in memory that records every frame it decodes: "sent" means an order
frame the gateway received. The account holds a long position in USD and a
short one in AUD, so every statement is made for a SELL and for a BUY to cover.
(The harness has no risk gate; the tests that place an OPENING order install
the gate with fixed inputs, and say so.)
"""
import asyncio
import re
import sqlite3
import time as _real_time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from quote_support import live_now
from reconnect_harness import CLIENT_ID, LinkWorld, stock
from trader.common.ib_compat import OrderNotSent
from trader.data.event_store import EventType
from trader.data.proposal_store import ProposalStore
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR
from trader.trading import submission_outcome
from trader.trading.executioner import ORDER_NOT_SENT, OrderNotSentRefusal
from trader.trading.position_sizing import PortfolioState
from trader.trading.proposal import ExecutionSpec
from trader.trading.risk_gate import RiskGate, RiskInputs, RiskLimits

AAPL = stock(265598, 'AAPL')                                    # long 100, USD
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')     # short 40, AUD
NVDA = stock(4815747, 'NVDA')                                   # not held
MARKET = {'order_type': 'MARKET'}
QUOTES = {AAPL.conId: dict(bid=150.10, ask=150.30, last=150.20),
          BHP.conId: dict(bid=45.40, ask=45.60, last=45.50),
          NVDA.conId: dict(bid=399.90, ask=400.10, last=400.00)}
STOPS = {AAPL.conId: 138.25, BHP.conId: 49.75}                  # a stop below the long, above the short
NOT_ACKNOWLEDGED = 'UNKNOWN: broker submission did not return a receipt: Not connected'    # the words until 2026-12


class World(LinkWorld):
    """The harness world with the order path and this file's book."""

    def __init__(self, tmp_path, monkeypatch):
        super().__init__(tmp_path, monkeypatch, order_path=True)
        self.hold(AAPL, 100.0, 150.25)
        self.hold(BHP, -40.0, 45.5)
        self.gateway.acknowledge_orders = True
        self.gateway.quotes.update({con_id: dict(quote) for con_id, quote in QUOTES.items()})
        self.start()

    def opens_allowed(self) -> None:
        """Give the trader a risk gate, with the inputs of a healthy account
        held fixed: what the gate decides is another file's subject. An
        opening order then reaches the chokepoint, as it does in production."""
        trader = self.trader
        events = trader.event_store
        # The harness's in-memory store compares naive with aware timestamps
        # once the tracker has written to it; the gate only needs WHICH
        # submissions exist.
        events.query_since = lambda since, event_type=None: [
            event for event in events.events if event_type is None or event.event_type == event_type]
        trader.risk_gate = RiskGate(RiskLimits(max_signals_per_hour=1_000_000), events)
        trader.gather_risk_inputs = lambda: RiskInputs(
            open_order_count=0, daily_pnl=0.0, daily_pnl_evaluable=True,
            portfolio_value=1_000_000.0, portfolio_value_evaluable=True)
        trader.check_order_margin = AsyncMock(return_value={
            'initMarginAfter': 100.0, 'equityWithLoanAfter': 1_000_000.0})
        trader.convert_notional = lambda value, currency, target='BASE': value
        # (Integration of unit D60, batch 20; owner decision 7: an opening part is not placed on a quote
        # that is not usable.) The quote is held fixed as well - received just now, live - because what
        # the rule decides about a quote is another file's subject (tests/test_opening_quote_is_judged.py).
        # As this harness hands it over it is neither: its gateway answers a snapshot with prices and no
        # market-data type, and the trader's modules read a virtual ``time`` whose epoch is arbitrary
        # while ib_async stamps a Ticker with the real clock - by the trader's reading the quote was a
        # month old. So the age is read against the clock that stamped it, and each read is stamped as
        # every other fixture quote is (tests/quote_support.py).
        trader._quote_clock = _real_time.time
        read = trader.client.get_snapshot

        async def read_just_now_and_live(*args, **kwargs):
            return live_now(await read(*args, **kwargs))

        trader.client.get_snapshot = read_just_now_and_live

    # -- what the gateway received ---------------------------------------------------------------
    def frames(self, intent=None) -> list:
        """(connection, order id, side, quantity, type) of every order frame
        the gateway received - for one intent, when given."""
        return [(session.index, frame['orderId'], frame['action'], float(frame['totalQuantity']),
                 frame['orderType'])
                for session in self.gateway.sessions for frame in session.asked('placeOrder')
                if intent is None or frame['orderRef'].endswith(f'|mmr:{intent}')]

    def cancels(self) -> list:
        return [order_id for session in self.gateway.sessions for order_id in session.asked('cancelOrder')]

    # -- what the trader wrote down --------------------------------------------------------------
    def journal(self, intent):
        row = self.trader.server_order_journal().get(intent)
        return row['status'], [order['orderId'] for order in row['orders']]

    def reserved(self, contract, action) -> float:
        return self.run(self.trader.unobserved_reduction_quantity(contract, action))

    def on_the_books(self) -> list:
        """Every reservation an operator would see with `mmr reservations`."""
        return sorted((row['intent_id'], row['order_id'])
                      for row in self.run(self.trader.list_order_reservations()))


@pytest.fixture
def worlds(tmp_path, monkeypatch):
    """World factory. A second call is a RESTART: a new trader process on the
    same journal file, after the first was closed (``restart``)."""
    made = []

    def make() -> World:
        made.append(World(tmp_path, monkeypatch))
        return made[-1]

    yield make
    for world in made:
        _shut(world)


def _shut(world) -> None:
    world.close()
    journal = getattr(world.trader, '_server_order_journal', None)
    if journal is not None:
        journal.journal.close()
        world.trader._server_order_journal = None


@pytest.fixture
def world(worlds):
    return worlds()


def restart(world, worlds) -> World:
    _shut(world)
    return worlds()


# ============================================================================== the requests

def _approve(world, contract, action, quantity, intent, spec=MARKET, owner='proposal'):
    """The door approve, the executor and the emergency close use."""
    return world.trader.place_expressive_order(contract, action, quantity, dict(spec), algo_name=owner,
                                               client_intent_id=intent)


def _direct(world, contract, action, quantity, intent):
    """`mmr close` / `mmr sell --quantity` as the RPC handler receives it."""
    return TraderServiceApi(world.trader).place_order_simple(
        contract, action, None, quantity, None, market_order=True, client_intent_id=intent)


def _standalone(world, contract, action, quantity, intent, owner='', price=None):
    """`mmr protect`, and the executor's disaster stop."""
    return world.trader.place_standalone_order(
        contract, action, quantity, 'STP', aux_price=price or STOPS[contract.conId], order_ref=owner,
        client_intent_id=intent)


PATHS = {'approve': _approve, 'direct': _direct, 'standalone': _standalone}
ORDER_TYPE = {'approve': 'MKT', 'direct': 'MKT', 'standalone': 'STP'}
SIDES = [pytest.param(AAPL, 'SELL', 100, id='sell the long'),
         pytest.param(BHP, 'BUY', 40, id='cover the short')]
EVERY_PATH = pytest.mark.parametrize('path', list(PATHS))
BOTH_SIDES = pytest.mark.parametrize('contract, action, quantity', SIDES)


def ask(world, path, contract, action, quantity, intent):
    return world.run(PATHS[path](world, contract, action, quantity, intent))


def cut(world, act, nth=1, close=None):
    """Do ``act()`` - a request, made through any door - with the socket
    closing right after the request's ``nth`` order was reserved: between
    that reservation and its send. ``close`` is how it closes (the gateway
    drops it, unless said otherwise)."""
    trader = world.trader
    real = trader.reserve_broker_order
    reserved = []
    close = close or world.drop

    async def reserve_then_the_socket_closes(order, is_exit=False, contract=None):
        await real(order, is_exit=is_exit, contract=contract)
        reserved.append(order)
        if len(reserved) == nth:
            close()

    trader.reserve_broker_order = reserve_then_the_socket_closes
    try:
        return act()
    finally:
        del trader.reserve_broker_order


def cut_exit(world, path, contract, action, quantity, intent, close=None):
    return cut(world, lambda: ask(world, path, contract, action, quantity, intent), close=close)


CLOSERS = [pytest.param('the gateway closes it', id='peer close'),
           pytest.param('reconnect() closes it', id='forced reconnect')]


def _closer(world, how):
    return world.drop if how == 'the gateway closes it' else world.trader.reconnect


def _reads_neither_unknown_nor_deferred(reply) -> bool:
    return 'UNKNOWN' not in str(reply.error) and 'DEFERRED' not in str(reply.error)


# ============================================================ 1, 2, 4: every path, both sides

@pytest.mark.parametrize('how', CLOSERS)
@BOTH_SIDES
@EVERY_PATH
def test_an_exit_that_met_a_closed_socket_is_not_sent_reserves_nothing_and_the_next_one_goes_out(
        world, path, contract, action, quantity, how):
    """For every door, both sides and both ways a socket closes: no frame at
    the gateway, the journal REJECTED with no order, the reply flagged,
    nothing reserved after the reconnect, at most one frame per intent however
    often it is asked again - and the next exit of the same shares is placed,
    once, on the live connection, with no operator in between."""
    refused = cut_exit(world, path, contract, action, quantity, 'the-cut', close=_closer(world, how))

    assert not refused.is_success()
    assert refused.not_submitted is True
    assert ORDER_NOT_SENT in refused.error and _reads_neither_unknown_nor_deferred(refused)
    assert world.journal('the-cut') == ('REJECTED', [])
    assert world.frames() == [], 'an order frame reached the gateway'
    assert world.ib.trades() == []

    world.reconnected()
    assert world.set_up()
    assert world.reserved(contract, action) == 0.0 and world.on_the_books() == []
    for _ in range(3):
        again = ask(world, path, contract, action, quantity, 'the-cut')
        assert not again.is_success() and ORDER_NOT_SENT in again.error, 'a REJECTED intent replays its refusal'
        assert world.journal('the-cut') == ('REJECTED', []) and world.frames() == []

    later = ask(world, path, contract, action, quantity, 'the-next')
    assert later.is_success(), later.error
    (connection, _order_id, side, size, order_type), = world.frames()
    assert (connection, side, size, order_type) == (1, action, float(quantity), ORDER_TYPE[path])
    assert world.frames('the-cut') == [] and len(world.frames('the-next')) == 1


@BOTH_SIDES
@EVERY_PATH
def test_the_refusal_is_the_chokepoints_own_type_and_text(world, path, contract, action, quantity):
    """What the chokepoint throws for the proof: ``OrderNotSentRefusal``, with
    a fixed text that carries none of the words a reply is filed by."""
    thrown = []
    real = world.trader.executioner.subscribe_place_order_direct

    async def watched(approved):
        observable = await real(approved)
        observable.subscribe(on_next=lambda trade: None, on_error=thrown.append)
        return observable

    world.trader.executioner.subscribe_place_order_direct = watched
    cut_exit(world, path, contract, action, quantity, 'the-cut')

    refusal, = thrown
    assert type(refusal) is OrderNotSentRefusal and isinstance(refusal, RuntimeError)
    assert str(refusal) == ORDER_NOT_SENT
    assert ORDER_NOT_SENT == ('order not sent: the IB socket was not connected when the order was handed to it; '
                              'nothing left this process and its reservation was released')
    filed_by = ('unknown', 'deferred', 'partial', 'timeout', 'timed out', 'connection', 'reject', 'refus',
                'risk gate', 'margin', 'leverage')
    assert not [word for word in filed_by if word in ORDER_NOT_SENT.lower()]


@pytest.mark.parametrize('kind, path', [(submission_outcome.CLOSE, 'approve'),
                                        (submission_outcome.PROTECTIVE, 'standalone')])
def test_the_executor_files_such_a_reply_as_refused_not_as_unknown(world, kind, path):
    """What the AutoExecutor makes of the reply (``submission_outcome``):
    REJECTED - a refused close is retried and its stop put back, a refused
    stop is retried - where the words of the old reply made it UNKNOWN: no
    retry and no stop until an operator resolved the intent."""
    refused = cut_exit(world, path, AAPL, 'SELL', 100, 'the-cut')
    filed = submission_outcome.classify_submission(
        kind, True, False, str(refused.error), refused.not_submitted is True, False)
    assert filed == submission_outcome.REJECTED
    # ... and the reply of that day, for the same order:
    assert submission_outcome.classify_submission(
        kind, True, False, f'UNKNOWN: intent the-cut: {NOT_ACKNOWLEDGED}', False, False) == submission_outcome.UNKNOWN


# ================================================================ 3: the release cannot be made

RELEASE_FAILURES = [
    pytest.param(sqlite3.OperationalError('database is locked'), id='the journal is locked'),
    pytest.param(OSError('database or disk is full'), id='the disk is full'),
    pytest.param(TimeoutError('journal write timed out'), id='the write timed out'),
]


@pytest.mark.parametrize('failure', RELEASE_FAILURES)
@BOTH_SIDES
@EVERY_PATH
def test_a_reservation_that_cannot_be_released_stays_and_the_answer_is_unknown(
        world, path, contract, action, quantity, failure):
    """The release decides the answer. While the journal cannot write the
    reservation off, the order is answered exactly as before the proof
    existed: UNKNOWN, not flagged, its shares reserved, the next exit of them
    deferred until an operator settles it."""
    journal = world.trader.server_order_journal()
    release = journal.discard_order = MagicMock(side_effect=failure)
    try:
        unknown = cut_exit(world, path, contract, action, quantity, 'the-cut')
    finally:
        del journal.discard_order

    assert release.call_count == 1, 'the release was not tried, or was tried again'
    assert not unknown.is_success()
    assert unknown.not_submitted is not True, 'told "nothing was sent" with the order still reserved'
    assert NOT_ACKNOWLEDGED in unknown.error and ORDER_NOT_SENT not in unknown.error
    status, order_ids = world.journal('the-cut')
    assert status == 'UNKNOWN' and len(order_ids) == 1
    assert world.frames() == []

    world.reconnected()
    assert world.reserved(contract, action) == quantity
    assert world.on_the_books() == [('the-cut', order_ids[0])]
    later = ask(world, path, contract, action, quantity, 'the-next')
    assert not later.is_success() and 'DEFERRED:' in later.error
    assert f'the-cut/{CLIENT_ID}/{order_ids[0]}' in later.error and world.frames() == []
    # the documented way out is still there
    settled = world.run(world.trader.settle_order_reservation(
        'the-cut', CLIENT_ID, order_ids[0], 'the send raised Not connected: nothing reached IB'))
    assert settled['settled'] is True
    assert ask(world, path, contract, action, quantity, 'after-the-settlement').is_success()
    assert len(world.frames()) == 1


@EVERY_PATH
def test_a_release_that_raises_inside_the_trader_is_the_same(world, path):
    """Not only a failed write: whatever ``unreserve_broker_order`` raises."""
    async def cannot(order):
        raise RuntimeError('the reservation cache is being rebuilt')

    world.trader.unreserve_broker_order = cannot
    try:
        unknown = cut_exit(world, path, AAPL, 'SELL', 100, 'the-cut')
    finally:
        del world.trader.unreserve_broker_order
    assert not unknown.is_success() and unknown.not_submitted is not True
    assert NOT_ACKNOWLEDGED in unknown.error
    status, order_ids = world.journal('the-cut')
    assert status == 'UNKNOWN' and len(order_ids) == 1 and world.frames() == []


# ========================================================= 2 (the exception): held in memory

@BOTH_SIDES
@EVERY_PATH
def test_a_reservation_held_only_in_memory_is_discarded_too_and_the_same_id_is_never_sent(
        world, worlds, path, contract, action, quantity):
    """The durable reservation write had failed, so the exit's reservation
    was kept in memory (an exit does not wait on storage). Its send then met
    the closed socket. The in-memory row is discarded on every path. The
    approve and standalone replies are flagged: they are answered by the
    branch that reads the journal in force. The DIRECT reply is not - its
    branch never states "nothing was sent" after a fallback to memory, the
    standing rule of tests/test_intent_exception_arm_statement.py, and this
    unit does not change it. On every path the same id sends nothing when it
    is asked again, by this process and by the next."""
    trader = world.trader
    journal = trader.server_order_journal()
    journal.reserve_order = MagicMock(side_effect=sqlite3.OperationalError('database is locked'))
    try:
        refused = cut_exit(world, path, contract, action, quantity, 'the-cut')
    finally:
        del journal.reserve_order

    assert not refused.is_success() and ORDER_NOT_SENT in refused.error
    assert world.frames() == []
    memory = trader._emergency_order_journal
    assert memory.get('the-cut')['orders'] == [], 'the in-memory reservation is still there'
    assert memory.list_reservations(None, include_settled=True) == []
    assert journal.list_reservations(None, include_settled=True) == []
    assert (refused.not_submitted is True) is (path != 'direct')

    world.reconnected()
    assert world.reserved(contract, action) == 0.0 and world.on_the_books() == []
    again = ask(world, path, contract, action, quantity, 'the-cut')
    assert not again.is_success() and world.frames() == [], 'the same id was sent by the process that refused it'

    world = restart(world, worlds)
    later = ask(world, path, contract, action, quantity, 'the-cut')
    assert not later.is_success() and world.frames() == [], 'the same id was sent by the next process'
    # ... while a NEW exit of those shares is placed
    assert ask(world, path, contract, action, quantity, 'the-next').is_success()
    assert len(world.frames()) == 1


# ====================================================== 5: every other failure of the send

@EVERY_PATH
def test_a_connection_error_raised_above_the_adapter_is_an_unconfirmed_send_even_with_the_socket_down(
        world, path):
    """The proof is not the words and not the state of the socket. A
    ``ConnectionError('Not connected')`` that does not come from the hand-over
    itself - here raised in place of the adapter, while the socket really is
    closed - says nothing about what the adapter did: UNKNOWN, reserved."""
    async def the_receipt_is_lost(contract, order):
        world.drop()
        raise ConnectionError('Not connected')

    world.trader.client.subscribe_place_order = the_receipt_is_lost
    try:
        unknown = ask(world, path, AAPL, 'SELL', 100, 'the-cut')
    finally:
        del world.trader.client.subscribe_place_order
    assert not world.ib.isConnected()
    assert not unknown.is_success() and unknown.not_submitted is not True
    assert NOT_ACKNOWLEDGED in unknown.error
    status, order_ids = world.journal('the-cut')
    assert status == 'UNKNOWN' and len(order_ids) == 1
    world.reconnected()
    assert world.reserved(AAPL, 'SELL') == 100


@pytest.mark.parametrize('failure', [ConnectionError('Not connected'), BrokenPipeError(32, 'Broken pipe'),
                                     RuntimeError('the transport is closing')], ids=lambda e: type(e).__name__)
@EVERY_PATH
def test_a_write_that_fails_while_the_socket_is_up_is_an_unconfirmed_send(world, path, failure):
    """ib_async with the socket UP: its own check has passed and the frame is
    being written. Whatever is raised from there on - in the library's own
    words, even - is not the proof."""
    def the_write_fails():
        def write(frame):
            raise failure
        world.ib.client.conn.sendMsg = write

    unknown = cut(world, lambda: ask(world, path, AAPL, 'SELL', 100, 'the-cut'), close=the_write_fails)
    assert world.ib.client.isConnected() is True
    assert not unknown.is_success() and unknown.not_submitted is not True
    assert 'UNKNOWN: broker submission did not return a receipt' in unknown.error
    status, order_ids = world.journal('the-cut')
    assert status == 'UNKNOWN' and len(order_ids) == 1
    assert world.reserved(AAPL, 'SELL') == 100


@EVERY_PATH
def test_the_proof_counts_only_once_the_submission_has_begun(world, path):
    """``OrderNotSent`` is raised by the hand-over and by nothing else. Should
    the type ever leave an earlier step of the chokepoint - here the
    reservation itself, before anything could be sent - it is that step's
    failure and is answered as it always was: there is no send to speak of
    and no reservation to give back, so the refusal must not say there was."""
    def answered(failure, intent):
        async def cannot_reserve(order, is_exit=False, contract=None):
            raise failure

        world.trader.reserve_broker_order = cannot_reserve
        try:
            reply = ask(world, path, AAPL, 'SELL', 100, intent)
        finally:
            del world.trader.reserve_broker_order
        words = re.sub(r'startup_time: [0-9-]+ [0-9:.]+', 'startup_time: T', str(reply.error)).replace(intent, 'I')
        return reply.is_success(), reply.not_submitted, world.journal(intent), world.frames(), words

    as_always = answered(ConnectionError('Not connected'), 'the-first-exit')
    leaked = answered(OrderNotSent('Not connected'), 'the-second-exit')
    assert as_always[:4] == (False, True, ('REJECTED', []), []) and ORDER_NOT_SENT not in as_always[4]
    assert leaked[:4] == as_always[:4] and ORDER_NOT_SENT not in leaked[4]
    assert leaked[4] == as_always[4].replace("<class 'ConnectionError'>", "<class 'trader.common.ib_compat.OrderNotSent'>")


def test_an_order_that_left_before_the_socket_closed_keeps_its_reservation(world):
    """The frame reached the gateway and the socket closed before any answer:
    the hand-over returned, so there is nothing to prove. The order may be
    working; its shares stay spoken for through the reconnect."""
    world.gateway.hangup_on['placeOrder'] = 1
    placed = ask(world, 'approve', AAPL, 'SELL', 100, 'in-flight')
    assert placed.is_success()
    (_connection, order_id, *_), = world.frames()
    world.reconnected()
    assert world.journal('in-flight') == ('SUBMITTED', [order_id])
    assert world.reserved(AAPL, 'SELL') == 100
    later = ask(world, 'approve', AAPL, 'SELL', 100, 'the-next')
    assert not later.is_success() and later.error.startswith('DEFERRED:')
    assert len(world.frames()) == 1


# ======================================================= 7: the exits coordination cancelled

def _a_working_stop(world, contract=AAPL, action='SELL', quantity=100, owner='') -> int:
    stop = world.run(_standalone(world, contract, action, quantity, 'the-working-stop', owner=owner))
    assert stop.is_success(), stop.error
    (_connection, order_id, *_), = world.frames('the-working-stop')
    return order_id


def _the_link_is_back_before_the_reply(world) -> None:
    """From now on a released reservation is followed, inside the placement,
    by the whole reconnect: the reply is built on a live connection."""
    real = world.trader.unreserve_broker_order

    async def released_and_then_the_link_comes_back(order):
        await real(order)
        while world.reconnect_loops() or world.reconnecting():
            await asyncio.sleep(0.25)
        assert world.ib.isConnected(), 'the reconnect did not complete'

    world.trader.unreserve_broker_order = released_and_then_the_link_comes_back


LINK_AT_THE_REPLY = [pytest.param('still down', id='the socket is still down'),
                     pytest.param('back', id='the reconnect has completed')]


@pytest.mark.parametrize('link', LINK_AT_THE_REPLY)
@pytest.mark.parametrize('owner', ['', 'orb_aapl'], ids=['mmr protect', "the executor's stop"])
def test_a_protect_whose_send_met_a_closed_socket_re_places_nothing(world, owner, link):
    """`protect` (and the executor's stop) displaces the caller's own working
    stop first. Its send then meets the closed socket. The refusal does not
    read UNKNOWN - and that is no licence to put the old stop back: nothing is
    placed on a link that has just refused a send, whether it is still down
    when the reply is built or already back. The reply names the cancelled
    order, as it did for the UNKNOWN of that day."""
    stop_id = _a_working_stop(world, owner=owner)
    if link == 'still down':
        world.gateway.down = True
    else:
        _the_link_is_back_before_the_reply(world)

    refused = cut(world, lambda: world.run(_standalone(world, AAPL, 'SELL', 100, 'the-new-stop', owner=owner,
                                                       price=141.0)))

    assert not refused.is_success() and refused.not_submitted is True
    assert refused.error == (
        f'{ORDER_NOT_SENT}. Working exit order(s) [{stop_id}] were CANCELLED to make room for this placement '
        'and were NOT re-placed: check `mmr orders` and re-protect AAPL if it is still held.')
    assert world.cancels() == [stop_id]
    assert [frame[1] for frame in world.frames()] == [stop_id], 'an order was placed by a restore'
    assert world.journal('the-new-stop') == ('REJECTED', [])
    assert world.ib.isConnected() is (link == 'back')


@pytest.mark.parametrize('path', ['approve', 'direct'])
def test_a_close_whose_send_met_a_closed_socket_names_the_stop_it_cancelled(world, path):
    """The other two doors never put a cancelled exit back; their sentence
    about it is unchanged, and stands behind a refusal that says not sent."""
    stop_id = _a_working_stop(world)
    refused = cut_exit(world, path, AAPL, 'SELL', 100, 'the-close')
    assert not refused.is_success() and refused.not_submitted is True
    assert ORDER_NOT_SENT in refused.error and _reads_neither_unknown_nor_deferred(refused)
    assert refused.error.endswith(
        f'Working exit order(s) [{stop_id}] were CANCELLED to make room for this placement and were NOT '
        're-placed: check `mmr orders` and re-protect AAPL if it is still held.')
    assert world.cancels() == [stop_id] and [frame[1] for frame in world.frames()] == [stop_id]
    world.reconnected()
    # Unprotected and still held - and the next close is not deferred behind anything.
    assert world.reserved(AAPL, 'SELL') == 0.0
    assert ask(world, path, AAPL, 'SELL', 100, 'the-next-close').is_success()


# ============================================================ 6: a placement of several orders

ENTRY = {'order_type': 'LIMIT', 'limit_price': 400.0}
PLACEMENTS = {
    'bracket': dict(ENTRY, exit_type='BRACKET', take_profit_price=440.0, stop_loss_price=380.0),
    'stop-loss': dict(ENTRY, exit_type='STOP_LOSS', stop_loss_price=380.0),
    'trailing stop': dict(ENTRY, exit_type='TRAILING_STOP', trailing_stop_percent=2.0),
}
# (placement, which of its orders met the closed socket)
CUT_LEGS = [('bracket', 2), ('bracket', 3), ('stop-loss', 2), ('trailing stop', 2)]


@pytest.mark.parametrize('placement, leg', CUT_LEGS)
def test_a_leg_cut_after_its_entry_was_handed_over_leaves_the_placement_unknown(world, placement, leg):
    """The proof is about ONE order. The cut leg was not sent and its own
    reservation is released; the entry (and a leg before it) WAS handed to
    ib_async, is reserved and may be at the gateway, and no cancel can be
    sent for it on a closed socket. So the placement is what it was before:
    UNKNOWN, reply and journal - never "order rejected; entry rolled back",
    and no cancel is attempted."""
    world.opens_allowed()
    unknown = cut(world, lambda: world.run(_approve(world, NVDA, 'BUY', 10, 'the-placement',
                                                    spec=PLACEMENTS[placement])), nth=leg)

    handed_over = [frame[1] for frame in world.frames()]
    assert len(handed_over) == leg - 1
    assert not unknown.is_success() and unknown.not_submitted is not True
    assert unknown.error.startswith(
        'UNKNOWN: intent the-placement: UNKNOWN: broker submission did not return a receipt: ')
    assert f'after order(s) {handed_over} of the same placement had been handed to IB' in unknown.error
    assert 'rolled back' not in unknown.error and 'rejected' not in unknown.error.lower()
    assert world.cancels() == [], 'a cancel was sent (or tried) for an order on a closed socket'
    assert world.journal('the-placement') == ('UNKNOWN', handed_over), 'the cut leg is still reserved'
    # asked again, the same id sends nothing
    world.reconnected()
    again = world.run(_approve(world, NVDA, 'BUY', 10, 'the-placement', spec=PLACEMENTS[placement]))
    assert not again.is_success() and len(world.frames()) == leg - 1


@pytest.mark.parametrize('placement', list(PLACEMENTS))
def test_the_same_placement_with_its_entry_cut_is_simply_not_sent(world, placement):
    """Only when the FIRST order of a placement is the one that met the closed
    socket is the whole placement answered "not sent"."""
    world.opens_allowed()
    refused = cut(world, lambda: world.run(_approve(world, NVDA, 'BUY', 10, 'the-placement',
                                                    spec=PLACEMENTS[placement])), nth=1)
    assert not refused.is_success() and refused.not_submitted is True
    assert refused.error == ORDER_NOT_SENT
    assert world.journal('the-placement') == ('REJECTED', [])
    assert world.frames() == [] and world.cancels() == []


def test_an_opening_that_met_a_closed_socket_is_not_sent_either_and_stays_charged(world):
    """The proof is a fact about the send, not a choice per side: an OPENING
    cut the same way is REJECTED with no order (the executor files it so: the
    key is free, no cooldown). Its submission stays in the audit trail - it
    was charged before the send, and still counts toward the order rate and
    the turnover cap, which is the conservative side."""
    world.opens_allowed()
    refused = cut(world, lambda: world.run(_approve(world, NVDA, 'BUY', 10, 'the-open', spec=ENTRY)))
    assert not refused.is_success() and refused.not_submitted is True and refused.error == ORDER_NOT_SENT
    assert world.journal('the-open') == ('REJECTED', []) and world.frames() == []
    assert submission_outcome.classify_submission(
        submission_outcome.OPEN, True, False, str(refused.error), True, False) == submission_outcome.REJECTED
    submissions = [event for event in world.trader.event_store.events
                   if event.event_type == EventType.ORDER_SUBMITTED]
    assert [(event.action, event.quantity, event.conid) for event in submissions] == [('BUY', 10.0, NVDA.conId)]
    assert not submissions[0].metadata.get('exit_class')
    # after the reconnect the same order, asked for afresh, goes out
    world.reconnected()
    assert world.run(_approve(world, NVDA, 'BUY', 10, 'the-next-open', spec=ENTRY)).is_success()
    assert [frame[2:] for frame in world.frames()] == [('BUY', 10.0, 'LMT')]


# ================================================= 8: an order through zero, its opening half cut

def _sdk_over(world, contract):
    """The real SDK and proposal store over this world's trader, the way
    `mmr approve` reaches it."""
    world.trader.require_proposal_approval = True           # the deployed setting
    proposals = ProposalStore(world.trader.duckdb_path)
    api = TraderServiceApi(world.trader)
    rpc = SimpleNamespace(
        place_expressive_order=lambda **kwargs: world.run(api.place_expressive_order(**kwargs)),
        get_fx_rates=lambda: {'USD': 1.0},
        get_account_values=lambda: {},
        get_positions=lambda: world.trader.get_positions(),
        get_trades=lambda: {})
    sdk = MMR.__new__(MMR)
    sdk._prop_store = proposals
    sdk._client = SimpleNamespace(is_setup=True, rpc=lambda **kwargs: rpc)
    sdk.resolve = lambda symbol, **kwargs: [contract] if symbol in (contract.conId, contract.symbol) else []
    sdk.snapshot = lambda *args, **kwargs: None
    sdk._get_portfolio_state = lambda: PortfolioState()
    return sdk, proposals


def test_a_crossing_order_whose_opening_half_met_a_closed_socket_is_partial_and_its_proposal_failed(
        world):
    """SELL 150 against 100 held, approved: the reduction of 100 goes out, the
    socket closes, the opening 50 is not sent. That is what the reply now
    says - PARTIAL, the opening half REJECTED, the reduction's order in the
    reply - and `approve` files the proposal FAILED with the reduction's
    order id. (Until 2026-12 the half that was never sent read UNKNOWN, the
    whole intent with it, and the proposal stayed APPROVED.)"""
    world.opens_allowed()
    sdk, proposals = _sdk_over(world, AAPL)
    proposal_id, _, _ = sdk.propose(
        symbol='AAPL', action='SELL', quantity=150, execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'),
        sec_type='STK', exchange='SMART', currency='USD', metadata={'con_id': AAPL.conId})

    reply = cut(world, lambda: sdk.approve(proposal_id), nth=2)

    (_connection, reduction_id, side, size, order_type), = world.frames()
    assert (side, size, order_type) == ('SELL', 100.0, 'MKT')
    assert not reply.is_success() and reply.not_submitted is not True
    assert reply.error == (f'PARTIAL: flip split: reduction 100 submitted, but the opening remainder of 50 was '
                           f'refused: {ORDER_NOT_SENT}')
    assert reply.obj == {
        'reduction': {'status': 'SUBMITTED', 'quantity': 100.0, 'order_ids': [reduction_id]},
        'opening': {'status': 'REJECTED', 'quantity': 50.0, 'error': ORDER_NOT_SENT}}
    assert world.journal(f'proposal:{proposal_id}') == ('PARTIAL', [reduction_id])
    row = proposals.get(proposal_id)
    assert (row.status, row.order_ids) == ('FAILED', [reduction_id])
    assert row.metadata['submission_outcome'] == reply.obj


def test_the_same_through_the_direct_door(world):
    """`mmr sell AAPL --quantity 150` against 100 held."""
    world.opens_allowed()
    reply = cut(world, lambda: ask(world, 'direct', AAPL, 'SELL', 150, 'the-flip'), nth=2)
    (_connection, reduction_id, side, size, order_type), = world.frames()
    assert (side, size, order_type) == ('SELL', 100.0, 'MKT')
    assert reply.is_success() and reply.obj.order.orderId == reduction_id      # the reduction's receipt
    assert reply.error == f'PARTIAL: reduction SUBMITTED; opening REJECTED: {ORDER_NOT_SENT}'
    assert reply.execution_outcome == {
        'reduction': {'status': 'SUBMITTED', 'quantity': 100.0, 'order_ids': [reduction_id]},
        'opening': {'status': 'REJECTED', 'quantity': 50.0, 'error': ORDER_NOT_SENT}}
    assert world.journal('the-flip') == ('PARTIAL', [reduction_id])


@pytest.mark.parametrize('path', ['approve', 'direct'])
def test_a_crossing_order_whose_reduction_met_the_closed_socket_is_not_sent_at_all(world, path):
    """The reduction is the first order of the placement: nothing went out,
    the opening half is not attempted, and the reply says so."""
    world.opens_allowed()
    refused = cut(world, lambda: ask(world, path, AAPL, 'SELL', 150, 'the-flip'), nth=1)
    assert not refused.is_success() and refused.not_submitted is True
    assert ORDER_NOT_SENT in refused.error and _reads_neither_unknown_nor_deferred(refused)
    assert world.journal('the-flip') == ('REJECTED', []) and world.frames() == []
    world.reconnected()
    assert world.reserved(AAPL, 'SELL') == 0.0


# ======================================================================== the trim of a resize

def test_a_resize_trim_that_met_a_closed_socket_reserves_nothing_and_can_be_asked_again(world):
    """The trim's own door wraps every failure of the chokepoint in its
    standing words (``UNKNOWN: resize submission requires reconciliation``),
    and this unit does not touch it. What changed underneath: the trim's
    reservation is released, so the journal - which holds no order - files
    the attempt RETRYABLE and the reply is flagged; the shares are free, and
    the same request, asked again once the link is back, is evaluated afresh
    and sent once."""
    refused = cut(world, lambda: world.run(world.trader.resize_position(AAPL, 60.0, client_intent_id='the-trim')))
    assert not refused.is_success() and refused.not_submitted is True
    assert refused.error == f'UNKNOWN: resize submission requires reconciliation: {ORDER_NOT_SENT}'
    assert world.journal('the-trim') == ('RETRYABLE', []) and world.frames() == []

    world.reconnected()
    assert world.reserved(AAPL, 'SELL') == 0.0 and world.on_the_books() == []
    again = world.run(world.trader.resize_position(AAPL, 60.0, client_intent_id='the-trim'))
    assert again.is_success(), again.error
    assert [frame[2:] for frame in world.frames('the-trim')] == [('SELL', 40.0, 'MKT')]
    # and no third time
    assert not world.run(world.trader.resize_position(AAPL, 60.0, client_intent_id='the-trim')).is_success()
    assert len(world.frames()) == 1


# ================================================== what the proof rests on, on MMR's own side

def test_an_order_reaches_its_reservation_without_an_id_and_is_handed_over_once(world):
    """The proof says that nothing was written for ONE hand-over. That is
    "the order was not sent" because an order id is handed over once: every
    order arrives at its reservation with no id of its own, is given one
    there, and goes through the chokepoint a single time. Held here for every
    door, a placement of three orders, an order through zero, a restore and
    the trim."""
    world.opens_allowed()
    arrived, handed = [], []
    reserve, place = world.trader.reserve_broker_order, world.client.subscribe_place_order

    async def reserving(order, is_exit=False, contract=None):
        arrived.append(int(order.orderId or 0))
        await reserve(order, is_exit=is_exit, contract=contract)

    async def placing(contract, order):
        handed.append(order.orderId)
        return await place(contract, order)

    world.trader.reserve_broker_order = reserving
    world.client.subscribe_place_order = placing
    for path, (contract, action, quantity) in zip(PATHS, [(BHP, 'BUY', 15), (BHP, 'BUY', 10), (AAPL, 'SELL', 100)]):
        assert ask(world, path, contract, action, quantity, f'{path}-exit').is_success()
    assert world.run(_approve(world, NVDA, 'BUY', 10, 'a-bracket', spec=PLACEMENTS['bracket'])).is_success()
    assert ask(world, 'approve', AAPL, 'SELL', 30, 'a-trim-beside-the-stop').is_success()   # displaces the stop
    assert world.run(world.trader.resize_position(BHP, -5.0, client_intent_id='a-resize')).is_success()

    assert len(arrived) == len(handed) >= 8
    assert set(arrived) == {0}, 'an order arrived at its reservation with an id already on it'
    assert len(set(handed)) == len(handed), 'an order id was handed to ib_async twice'
