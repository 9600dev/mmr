"""``IBAIORx.connect_async``: the IB object is replaced on every reconnect.

A reconnect does not revive the old ``ib_async.IB``: ``connect_async`` builds
a new one, carries every handler across, re-attaches its error handler, clears
the wrapper's shut-down flag and connects. Each of those is a line whose
absence looks like a healthy reconnect - the socket comes up, the status flags
turn green - and leaves the service connected and deaf: no ticks, no order
status, no errors, or a 10197 recovery loop that exits before it starts.

Until this file the method was executed by no test (its four mentions in the
suite were fakes assigned over it). Here the real method runs against real
ib_async over an in-memory transport (``tests/reconnect_harness.py``), so the
connect it makes is ib_async's own: the handshake, the start-up requests, and
the ``connectedEvent`` at the end that the trader's whole setup hangs off.
"""
import asyncio
import logging
from types import SimpleNamespace

import backoff._sync
import pytest
from hypothesis import assume, given, settings
from hypothesis import strategies as st
from ib_async import Contract

from reconnect_harness import CLIENT_ID_IN_USE, Wire, collector_off, handler_count, stock
from trader.listeners.ibreactive import _PRESERVED_IB_EVENTS

AAPL = stock(265598, 'AAPL')
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')


@pytest.fixture
def wire(monkeypatch):
    wire = Wire(monkeypatch)
    yield wire
    wire.close()


class _Listener:
    """A bound-method listener, the kind the trader registers (eventkit keeps
    only a weak reference to its owner)."""

    def __init__(self):
        self.heard = []

    def on_event(self, *args):
        self.heard.append(args)


# ---------------------------------------------------------------------------------- it connects

def test_it_connects_as_this_client_and_asks_for_this_accounts_updates(wire):
    client = wire.wrapper(client_id=11)
    assert client.ib.isConnected() is False

    returned = wire.run(client.connect_async())

    assert returned is client
    assert client.ib.isConnected() is True, 'connect_async returned without a connection'
    session = wire.gateway.session
    assert session.client_id == 11
    assert session.asked('accountUpdates') == [wire.account]
    assert 'openOrders' in session.names(), 'a wrapper that places orders must not connect read-only'
    # The login manages four accounts - the master first, and a sibling on
    # either side of the wrapper's own: the updates asked for above are that
    # account's because the wrapper NAMED it. No rule of thumb finds it in this
    # list: it is not the first, nor the last, nor the first or the last that is
    # not a master, nor the first or the last of those in alphabetical order.
    managed = client.ib.managedAccounts()
    assert managed == ['DF_MASTER', 'DU_SIBLING', 'DU_FAKE', 'DU_ELDER'] and wire.account == 'DU_FAKE'
    sub_accounts = [account for account in managed if not account.startswith(('F', 'DF'))]
    for rule_of_thumb in (managed[0], managed[-1], sub_accounts[0], sub_accounts[-1],
                          min(managed), max(managed), min(sub_accounts), max(sub_accounts)):
        assert rule_of_thumb != wire.account
    # ... and the history client beside it is made once, on the next client id
    assert client.history_worker is not None and client.history_worker.ib_client_id == 12


def test_every_connection_it_makes_is_to_this_gateway_as_this_client_for_this_account(monkeypatch):
    """Not only the first. This file's subject is the connection that REPLACES
    one, and what a replacement must not change is who the service is: where
    its gateway is, its client id (the orders it placed belong to the id it
    journals them under; coming back under another one is the tempting answer
    to IB 326 "client id is already in use"), and its account.

    The login manages four accounts, as an IB login can: the master, listed
    first, and a sibling sub-account on either side of the wrapper's own. A
    connect that names NO account then gets no portfolio at all (with one
    managed account ib_async picks it by itself - which is how ``account=''``
    used to pass here); one that names the first managed account gets the
    master's; one that names the last, or the first that is not a master
    (which is how "the account the login lists last" and "the first
    sub-account" used to pass here, when the master was the only other
    account), gets a sibling's. So the account is asserted where it shows:
    the account-update request of every connection, and the portfolio the
    wrapper ends up holding. Neither the address, the id nor the account is
    the harness's default, and the host is not ib_async's own default
    either."""
    wire = Wire(monkeypatch, account='DU5550001')
    try:
        wire.gateway.positions.append((BHP, -40.0, 45.5))
        client = wire.wrapper(client_id=23, host='ib-gateway', port=4004)
        wire.run(client.connect_async())
        for _ in range(3):
            wire.drop()
            wire.settle()
            wire.run(client.connect_async())

        assert client.ib.managedAccounts() == ['DF_MASTER', 'DU_SIBLING', 'DU5550001', 'DU_ELDER']
        assert wire.gateway.attempt_addresses == [('ib-gateway', 4004)] * 4
        assert wire.connections() == [('ib-gateway', 4004, 23, ['DU5550001'])] * 4
        for session in wire.gateway.sessions:
            assert 'openOrders' in session.names(), f'connection {session.index} was made read-only'
        # what the last of them was given is that account's portfolio - not the
        # master's 9,000 AAPL and short MSFT, not the 700 NVDA of the sibling
        # listed before it, not the 1,250 BHP of the one listed after (where this
        # account is SHORT 40), and not nothing
        assert [(item.account, item.contract.conId, float(item.position)) for item in client.ib.portfolio()] == [
            ('DU5550001', BHP.conId, -40.0)]
        # ... and the history client beside it is still the one made at first, on the next id
        assert client.history_worker.ib_client_id == 24
    finally:
        wire.close()


def test_told_that_its_client_id_is_in_use_it_fails_with_ibs_reason_and_comes_back_under_the_same_id(monkeypatch):
    """IB 326. The one failed attempt that INVITES the wrapper to come back as
    somebody else: "Unable to connect as the client id is already in use.
    Retry with a unique client id." It is what a reconnect is told while the
    gateway still holds the connection it replaces (live, 2026-12-09: a link
    that had died on the gateway's side kept the id until the gateway dropped
    it), and the gateway does drop it - so the answer is to ask again as the
    same client. A wrapper that takes the invitation is let in at once, under
    an id none of its orders belong to.

    The message is not a hung-up socket with a guess attached: TWS says 326
    on the error channel and then closes, so it reaches the wrapper's error
    handler (where every other IB code is acted on) and its error stream
    before the connect fails. Both are asserted, so that what is refused here
    is the invitation itself and not a failure that never showed it."""
    wire = Wire(monkeypatch, account='DU5550001')
    try:
        wire.gateway.positions.append((BHP, -40.0, 45.5))
        client = wire.wrapper(client_id=23, host='ib-gateway', port=4004)
        heard = []
        client.error_subject.subscribe(on_next=heard.append)
        wire.run(client.connect_async())
        wire.drop()
        wire.settle()

        wire.gateway.connects.extend(['in_use'] * 3)
        for _ in range(3):
            started = wire.loop.time()
            with pytest.raises(ConnectionError, match='^Error 326: Unable to connect as the client id is already in use'):
                wire.run(client.connect_async())
            wire.settle()
            assert wire.loop.time() == started, 'IB had answered: there was nothing to wait for'
            assert client.ib.isConnected() is False and wire.gateway.live == []
        assert [(error.reqId, error.errorCode, error.errorString) for error in heard] == [(-1, *CLIENT_ID_IN_USE)] * 3

        wire.run(client.connect_async())                    # the gateway has let go of the id

        me = ('ib-gateway', 4004, 23, ['DU5550001'])
        refused = ('ib-gateway', 4004, 23, [])              # it said who it was, and got no further
        assert wire.connections() == [me, refused, refused, refused, me]
        assert [session.told for session in wire.gateway.sessions] == [[], [CLIENT_ID_IN_USE], [CLIENT_ID_IN_USE],
                                                                       [CLIENT_ID_IN_USE], []]
        assert client.ib.isConnected() and 'openOrders' in wire.gateway.session.names()
        assert [(item.account, item.contract.conId, float(item.position)) for item in client.ib.portfolio()] == [
            ('DU5550001', BHP.conId, -40.0)]
        # ... and the history client beside it has not moved either
        assert client.history_worker.ib_client_id == 24
        # the handler that heard 326 three times is still on the live IB object, once
        assert handler_count(client.ib.errorEvent, client._IBAIORx__handle_error) == 1
    finally:
        wire.close()


HOW_AN_ATTEMPT_ENDS = ['ok', 'refuse', 'oserror', 'hangup', 'timeout', 'mute', 'in_use']


@settings(max_examples=40, deadline=None)
@given(client_id=st.integers(min_value=1, max_value=32_000),
       account=st.from_regex(r'DU[0-9]{5,7}', fullmatch=True),
       host=st.sampled_from(['ib-gateway', '127.0.0.1', '10.0.4.17', 'gateway.internal']),
       port=st.integers(min_value=1024, max_value=65_535),
       attempts=st.lists(st.sampled_from(HOW_AN_ATTEMPT_ENDS), min_size=1, max_size=8))
def test_for_any_wrapper_and_any_run_of_attempts_every_connection_is_made_as_that_wrapper(
        client_id, account, host, port, attempts):
    """The rule the examples above are instances of. Whatever the wrapper was
    configured with, and however each attempt ends - accepted, refused,
    unreachable, hung up on inside the handshake, never answered, told that
    its client id is in use (IB 326) - every attempt goes to the configured
    address, and every connection that gets as far as saying who it is says
    the configured client id and asks for the configured account's updates
    and no other. What happened to the attempts before it changes nothing
    about the next one."""
    with pytest.MonkeyPatch.context() as monkeypatch:
        wire = Wire(monkeypatch, account=account)
        try:
            client = wire.wrapper(client_id=client_id, host=host, port=port)
            for outcome in attempts + ['ok']:
                if client.ib.isConnected():
                    wire.drop()
                    wire.settle()
                wire.gateway.connects.append(outcome)
                try:
                    wire.run(client.connect_async())
                except (OSError, TimeoutError):
                    assert outcome != 'ok', 'a connection the gateway accepted was reported as failed'
                else:
                    assert outcome == 'ok', f'an attempt that ended in {outcome!r} was reported as connected'
                wire.settle()

            me = (host, port, client_id, [account])
            said_nothing = (host, port, None, [])           # accepted, and over before it had said who it was
            refused = (host, port, client_id, [])           # told its client id is in use: it had said which
            seen_as = {'ok': me, 'hangup': said_nothing, 'mute': said_nothing, 'in_use': refused}
            assert wire.gateway.attempt_addresses == [(host, port)] * (len(attempts) + 1)
            assert wire.connections() == [seen_as[outcome] for outcome in attempts + ['ok'] if outcome in seen_as]
            assert client.ib.isConnected()
            assert client.ib.managedAccounts() == ['DF_MASTER', 'DU_SIBLING', account, 'DU_ELDER']
        finally:
            wire.close()


# IB's account names: U... and F... (a master), with a D in front on paper.
ACCOUNT_NAMES = st.from_regex(r'D?[UF][0-9]{5,7}', fullmatch=True)


@settings(max_examples=60, deadline=None)
@given(mine=ACCOUNT_NAMES,
       others=st.lists(ACCOUNT_NAMES, max_size=5, unique=True),
       place=st.integers(min_value=0, max_value=5),
       first_connection=st.sampled_from(['connect', 'connect_async']),
       reconnects=st.integers(min_value=1, max_value=3))
def test_for_any_login_every_connection_asks_for_the_wrappers_own_account_wherever_the_login_lists_it(
        mine, others, place, first_connection, reconnects):
    """The same rule for the other thing a wrapper could go by: the login.
    Whatever accounts the login manages beside the wrapper's own - none, or
    up to five, masters and sub-accounts, live-looking and paper-looking -
    and wherever in its list the wrapper's own stands, every connection asks
    for the updates of the account the wrapper was CONFIGURED with, and what
    it ends up holding is that account's portfolio. So no rule that reads
    the account off the list - by its place, its prefix or its spelling -
    can stand in for the configured name: for each such rule there is a
    login here that it gets wrong.

    Both ways in are drawn: the first connection is the synchronous one of
    a starting service or the asynchronous one, and one to three
    replacements follow."""
    assume(mine not in others)
    managed = others[:place] + [mine] + others[place:]
    with pytest.MonkeyPatch.context() as monkeypatch:
        wire = Wire(monkeypatch, account=mine)
        try:
            wire.gateway.managed = list(managed)
            # each of the others has a book of its own, in the instrument this account is short
            wire.gateway.other_positions = {other: [(BHP, 250.0 * (index + 1), 44.9 + index)]
                                            for index, other in enumerate(others)}
            wire.gateway.positions.append((BHP, -40.0, 45.5))
            client = wire.wrapper(client_id=23, host='ib-gateway', port=4004)
            if first_connection == 'connect':
                with collector_off():
                    client.connect()
            else:
                wire.run(client.connect_async())
            for _ in range(reconnects):
                wire.drop()
                wire.settle()
                wire.run(client.connect_async())

            assert client.ib.managedAccounts() == managed
            assert wire.connections() == [('ib-gateway', 4004, 23, [mine])] * (reconnects + 1)
            assert [(item.account, item.contract.conId, float(item.position)) for item in client.ib.portfolio()] == [
                (mine, BHP.conId, -40.0)]
        finally:
            wire.close()


def test_the_synchronous_connect_of_a_starting_service_is_made_as_the_same_wrapper_and_so_is_its_replacement(
        monkeypatch):
    """There are two ways in, and each names the gateway, the client id and
    the account in an argument list of its own, twenty lines apart. A
    starting service makes its FIRST connection with the synchronous
    ``connect`` (``Trader.connect()``); ``connect_async`` makes every one
    after it. Everything else here connects the asynchronous way, and the
    tests of ``Trader.connect()`` put a fake where ib_async's connect is - so
    a synchronous connect that named no account (no portfolio from the first
    minute of a start, when the login manages more than one) or no address
    passed them all. The same statement, then, for the connection a real
    start makes - and for the one that replaces it."""
    wire = Wire(monkeypatch, account='DU5550001')
    try:
        wire.gateway.positions.append((BHP, -40.0, 45.5))
        client = wire.wrapper(client_id=23, host='ib-gateway', port=4004)

        with collector_off():                               # see reconnect_harness.collector_off
            assert client.connect() is client               # synchronous: it drives the loop itself

        me = ('ib-gateway', 4004, 23, ['DU5550001'])
        assert client.ib.isConnected() is True
        assert wire.connections() == [me] and wire.gateway.attempt_addresses == [me[:2]]
        assert 'openOrders' in wire.gateway.session.names(), 'the first connection was made read-only'
        assert [(item.account, item.contract.conId, float(item.position)) for item in client.ib.portfolio()] == [
            ('DU5550001', BHP.conId, -40.0)]
        assert client.history_worker is not None and client.history_worker.ib_client_id == 24

        wire.drop()
        wire.settle()
        wire.run(client.connect_async())                    # ... and the asynchronous one replaces it
        assert wire.connections() == [me, me]
        assert handler_count(client.ib.errorEvent, client._IBAIORx__handle_error) == 1
    finally:
        wire.close()


def _synchronous_tries_without_their_waits(monkeypatch) -> list:
    """The synchronous connect is retried by ``backoff`` (five tries), which
    sleeps a random time of up to a second, two, four ... between them. That
    sleep is taken out - nothing here is about its length - and each wait it
    asked for is kept instead."""
    waits = []
    monkeypatch.setattr(backoff._sync, 'time', SimpleNamespace(sleep=waits.append))
    return waits


TURNED_AWAY = [
    pytest.param(['in_use'], id='told once that the client id is in use'),
    pytest.param(['hangup'], id='hung up on inside the handshake'),
    pytest.param(['in_use', 'hangup', 'in_use', 'in_use'], id='four times: in use, hung up on, in use twice'),
]


@pytest.mark.parametrize('turned_away', TURNED_AWAY)
def test_a_starting_service_that_is_turned_away_tries_again_as_the_same_client_for_the_same_account(
        monkeypatch, turned_away):
    """A service that is restarted while the gateway still holds its previous
    connection is told IB 326 on its FIRST connection - the synchronous one,
    which has a retry of its own and a handler of its own for a socket that
    closes on it (it takes every such close for "clientId already in use").
    That handler is where a change of client id would be written for a
    starting service, and until this test no failed synchronous connect was
    run at all. Each try is the same wrapper's: the configured address, the
    configured client id, and - on the one that is let in - the configured
    account."""
    wire = Wire(monkeypatch, account='DU5550001')
    waits = _synchronous_tries_without_their_waits(monkeypatch)
    try:
        wire.gateway.positions.append((BHP, -40.0, 45.5))
        client = wire.wrapper(client_id=23, host='ib-gateway', port=4004)
        wire.gateway.connects.extend(turned_away)

        with collector_off():
            assert client.connect() is client

        me = ('ib-gateway', 4004, 23, ['DU5550001'])
        seen_as = {'in_use': ('ib-gateway', 4004, 23, []),          # it had said who it was
                   'hangup': ('ib-gateway', 4004, None, [])}        # it had not got that far
        assert wire.connections() == [seen_as[outcome] for outcome in turned_away] + [me]
        assert wire.gateway.attempt_addresses == [me[:2]] * (len(turned_away) + 1)
        assert len(waits) == len(turned_away), 'one wait before each new try, and none after the one that got in'
        assert client.ib.isConnected() is True and len(wire.gateway.live) == 1
        assert [(item.account, item.contract.conId, float(item.position)) for item in client.ib.portfolio()] == [
            ('DU5550001', BHP.conId, -40.0)]
        assert client.history_worker is not None and client.history_worker.ib_client_id == 24
        assert wire.errors == []
    finally:
        wire.close()


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'NEW-WP-22-2: the synchronous connect says "clientId already in use" at ERROR for EVERY socket that closes '
    'during a connect - one hung up on inside the handshake, one it closed itself after its own ten-second '
    'timeout - although IB said 326 in neither case.'))
@pytest.mark.parametrize('first_try, what_happened', [('hangup', 'Peer closed connection during the handshake'),
                                                      ('mute', 'TimeoutError')])
def test_a_synchronous_connect_says_the_client_id_is_in_use_only_when_ib_said_so(
        monkeypatch, caplog, first_try, what_happened):
    """An ERROR that names a cause is read as the cause. "clientId already in
    use" sends an operator looking for a second instance of the service, or
    for a connection the gateway has not let go of; during a gateway restart
    there is neither. IB says when the id is in use (326, and ib_async 3
    reports it: the test above), so anything else that closes the socket is
    something else.

    (Only the last line is the property. That the scenario happened - a
    first try that failed for the reason named, with nothing said by IB - is
    checked with an error of another type, so that this expected failure
    cannot be met by a scenario that never took place.)"""
    wire = Wire(monkeypatch)
    _synchronous_tries_without_their_waits(monkeypatch)
    try:
        client = wire.wrapper(client_id=23)
        wire.gateway.connects.append(first_try)
        with caplog.at_level(logging.INFO), collector_off():
            client.connect()
        said = [record.getMessage() for record in caplog.records]
        happened = (client.ib.isConnected()
                    and any(what_happened in line for line in said if line.startswith('Backing off connect'))
                    and [session.told for session in wire.gateway.sessions] == [[], []])
        if not happened:
            raise RuntimeError(f'the scenario did not take place: {wire.connections()}, {said[-5:]}')
        assert not [line for line in said if 'already in use' in line]
    finally:
        wire.close()


def test_a_wrapper_that_is_connected_is_left_exactly_as_it_is(wire):
    """The reconnect loop calls connect_async again after a setup that failed
    on a live socket. That call must be a no-op: replacing a working IB object
    would close the connection it had just made."""
    client = wire.wrapper()
    wire.run(client.connect_async())
    ib, session, worker = client.ib, wire.gateway.session, client.history_worker
    asked = len(session.requests)

    assert wire.run(client.connect_async()) is client
    wire.settle()

    assert client.ib is ib and ib.isConnected()
    assert len(wire.gateway.attempts) == 1 and session.open
    assert len(session.requests) == asked and client.history_worker is worker


def test_after_a_drop_it_connects_a_new_ib_object_and_leaves_the_dead_one_dead(wire):
    """Several rules in the trader are keyed on the IB OBJECT - the order-id
    floor, 'positions were read on this connection', the upstream flag, the
    ping, trades captured before a reconnect. They are right only if a new
    connection is a new object."""
    client = wire.wrapper()
    wire.run(client.connect_async())
    dead, worker = client.ib, client.history_worker
    wire.drop()
    wire.settle()
    assert dead.isConnected() is False

    wire.run(client.connect_async())

    assert client.ib is not dead
    assert client.ib.isConnected() is True and dead.isConnected() is False
    assert len(wire.gateway.sessions) == 2 and wire.gateway.session.open
    assert client.history_worker is worker


# -------------------------------------------------------------------------- handlers are carried

class _Tracker:
    """A listener of another class, connected strongly as the order tracker is."""

    def __init__(self):
        self.seen = []

    def on_trade(self, *args):
        self.seen.append(args)


@pytest.mark.parametrize('reconnects', [1, 2, 3])
def test_every_listener_on_the_old_ib_object_is_on_the_new_one_exactly_once(wire, reconnects):
    """A bound method, a plain function and a strongly held listener, on
    every event the wrapper promises to carry."""
    client = wire.wrapper()
    owner = _Listener()
    kept = _Tracker()
    plain_heard = []

    def plain(*args):
        plain_heard.append(args)

    for name in _PRESERVED_IB_EVENTS:
        event = getattr(client.ib, name)
        event += owner.on_event                             # weakly held, as `event += trader.method`
        event += plain
        event.connect(kept.on_trade, keep_ref=True)         # as the order tracker connects
    wire.run(client.connect_async())
    for _ in range(reconnects):
        wire.drop()
        wire.settle()
        wire.run(client.connect_async())

    ib = client.ib
    counts = {name: (handler_count(getattr(ib, name), owner.on_event),
                     handler_count(getattr(ib, name), plain),
                     handler_count(getattr(ib, name), kept.on_trade))
              for name in _PRESERVED_IB_EVENTS}
    assert counts == {name: (1, 1, 1) for name in _PRESERVED_IB_EVENTS}
    # ... and each is CALLED once: the event reaches the owner it was registered for
    del owner.heard[:], kept.seen[:], plain_heard[:]
    ib.orderStatusEvent.emit('a trade')
    assert (owner.heard, kept.seen, plain_heard) == ([('a trade',)], [('a trade',)], [('a trade',)])


def test_today_two_listeners_that_share_one_method_are_carried_as_one(wire):
    """Pinned by name, not endorsed. The carry-over de-duplicates by FUNCTION
    (ibreactive.py:250-258), so of two objects of one class listening to the
    same event only the first registered reaches the new IB object. In
    production the two are the wrapper's own trade stream and the trader's
    order book, both ``EventSubject.on_eventkit_update`` on orderStatusEvent:
    every reconnect drops the book from that event, and it is there afterwards
    only because setup_subscriptions attaches it again (the statement that
    doubles it on the four other order events - BUG-105)."""
    client = wire.wrapper()
    first, second = _Listener(), _Listener()
    client.ib.orderStatusEvent += first.on_event
    client.ib.orderStatusEvent += second.on_event
    wire.run(client.connect_async())
    wire.drop()
    wire.settle()
    wire.run(client.connect_async())
    event = client.ib.orderStatusEvent
    assert (handler_count(event, first.on_event), handler_count(event, second.on_event)) == (1, 0)
    # the production pair: the wrapper's trade stream is carried, a second EventSubject is not
    from trader.common.reactivex import EventSubject
    book_like = EventSubject()
    client.ib.orderStatusEvent += book_like.on_eventkit_update
    wire.drop()
    wire.settle()
    wire.run(client.connect_async())
    event = client.ib.orderStatusEvent
    assert handler_count(event, client.trades_subject.on_eventkit_update) == 1
    assert handler_count(event, book_like.on_eventkit_update) == 0


def test_the_connect_it_makes_reaches_a_listener_registered_before_it(wire):
    """The trader's setup runs off ib_async's connectedEvent. The listener is
    put on the IB object that exists BEFORE the connect; the event is emitted
    by the one connect_async builds."""
    client = wire.wrapper()
    owner = _Listener()
    client.ib.connectedEvent += owner.on_event
    client.ib.disconnectedEvent += owner.on_event
    wire.run(client.connect_async())
    assert len(owner.heard) == 1                            # connected
    wire.drop()
    wire.settle()
    assert len(owner.heard) == 2                            # disconnected
    wire.run(client.connect_async())
    assert len(owner.heard) == 3                            # connected again, heard once


def test_ticks_on_the_new_connection_reach_a_subscriber_from_before_the_drop(wire):
    client = wire.wrapper()
    seen = []
    client.contracts_subject.subscribe(on_next=seen.append)
    wire.run(client.connect_async())
    client.subscribe_contract_direct(BHP)
    wire.gateway.tick(BHP.conId, bid=45.10, ask=45.30, last=45.20)
    wire.settle()
    assert [(t.contract.conId, t.bid, t.ask, t.last) for t in seen] == [(BHP.conId, 45.10, 45.30, 45.20)]

    wire.drop()
    wire.settle()
    wire.run(client.connect_async())
    client.subscribe_contract_direct(BHP)
    del seen[:]
    wire.gateway.tick(BHP.conId, bid=45.40, ask=45.60, last=45.50)
    wire.settle()
    assert [(t.contract.conId, t.bid, t.ask, t.last) for t in seen] == [(BHP.conId, 45.40, 45.60, 45.50)]


# --------------------------------------------------------------------------- the error handler

@pytest.mark.parametrize('reconnects', [0, 1, 2])
def test_an_ib_message_reaches_the_error_stream_once_on_every_connection(wire, reconnects):
    """1100 / 1101 / 1102, the farm codes and 10197 all arrive here; a wrapper
    with no error handler hears none of them."""
    client = wire.wrapper()
    errors = []
    client.error_subject.subscribe(on_next=errors.append)
    wire.run(client.connect_async())
    for _ in range(reconnects):
        wire.drop()
        wire.settle()
        wire.run(client.connect_async())
    del errors[:]

    wire.gateway.error(2105, 'HMDS data farm connection is broken:ushmds')
    wire.gateway.error(1100, 'Connectivity between IB and TWS has been lost.')
    wire.gateway.error(200, 'No security definition has been found for the request', req_id=17)
    wire.settle()

    assert [(e.reqId, e.errorCode, e.errorString) for e in errors] == [
        (-1, 2105, 'HMDS data farm connection is broken:ushmds'),
        (-1, 1100, 'Connectivity between IB and TWS has been lost.'),
        (17, 200, 'No security definition has been found for the request')]
    assert handler_count(client.ib.errorEvent, client._IBAIORx__handle_error) == 1


# -------------------------------------------------------------------------- the shut-down flag

def test_a_wrapper_connected_this_way_can_be_shut_down(wire):
    """A new IBAIORx starts 'shut down'. connect_async must clear that, or
    shutdown() believes there is nothing to close and leaves the socket (and
    the client id at the gateway) in use."""
    client = wire.wrapper()
    wire.run(client.connect_async())
    session = wire.gateway.session
    wire.run(client.shutdown())
    wire.settle()
    assert session.closed_by == 'client' and client.ib.isConnected() is False


def test_market_data_recovery_runs_on_a_wrapper_connected_this_way(wire):
    """The 10197 recovery loop runs 'while not shut down'. With the flag left
    set it ends before its first pass and a lost feed is never re-requested."""
    client = wire.wrapper()
    wire.run(client.connect_async())
    client.subscribe_contract_direct(AAPL)
    session = wire.gateway.session
    first, = session.asked('mktData')
    wire.gateway.error(10197, 'No market data during competing live session', req_id=first['reqId'])
    wire.advance(61)
    assert session.asked('cancelMktData') == [first['reqId']]
    assert [request['conId'] for request in session.asked('mktData')] == [AAPL.conId, AAPL.conId]


# ------------------------------------------------------------------------ a connect that fails

@pytest.mark.parametrize('outcome, error, after', [
    ('refuse', ConnectionRefusedError, 0),
    ('oserror', OSError, 0),
    ('hangup', ConnectionError, 0),
    ('timeout', TimeoutError, 10),          # nothing answers the TCP connect
    ('mute', TimeoutError, 10),             # the socket opens and the API never starts
    ('in_use', ConnectionError, 0),         # IB 326: another connection holds the client id
])
def test_a_failed_connect_raises_leaves_nothing_connected_and_can_be_tried_again(wire, outcome, error, after):
    client = wire.wrapper()
    wire.gateway.connects.append(outcome)
    started = wire.loop.time()

    with pytest.raises(error):
        wire.run(client.connect_async())
    wire.settle()

    assert wire.loop.time() - started == after
    assert client.ib.isConnected() is False
    assert wire.gateway.live == [], 'a socket was left open at the gateway (the client id stays in use)'
    wire.run(client.connect_async())                        # the next attempt is a fresh one
    assert client.ib.isConnected() is True and len(wire.gateway.attempts) == 2
    # ... made where the failed one was, as the same client, for the same account
    # (a failure is not a reason to come back as somebody else)
    assert wire.gateway.attempt_addresses == [('127.0.0.1', 4002)] * 2
    assert wire.connections()[-1] == ('127.0.0.1', 4002, 7, ['DU_FAKE'])


def test_a_startup_request_nobody_answers_delays_the_connect_and_does_not_fail_it(wire):
    """ib_async's own connect asks for positions, orders and account values
    and gives each ten seconds. One that gets no answer is logged, not raised:
    the connection is up, and setup_subscriptions asks again with its own
    bound."""
    client = wire.wrapper()
    wire.gateway.unanswered['positions'] = 1
    started = wire.loop.time()
    wire.run(client.connect_async())
    assert wire.loop.time() - started == 10
    assert client.ib.isConnected() is True and wire.gateway.session.open


def test_today_the_answer_to_the_next_request_is_taken_for_the_abandoned_start_up_one(wire):
    """Pinned by name, not endorsed. ib_async goes on expecting the answer to
    the start-up request it gave up on (for a minute) and discards the NEXT
    answer for that key as the late one. MMR withdraws the requests IT gives
    up on (``ib_compat.forget_unanswered``); nothing withdraws the ones
    ib_async's connect gave up on. So when the gateway never answers the
    start-up positions request, the positions request setup_subscriptions
    makes straight after the connect loses its reply too."""
    client = wire.wrapper()
    wire.gateway.positions.append((BHP, -40.0, 45.5))
    wire.gateway.unanswered['positions'] = 1
    wire.run(client.connect_async())
    answered = len(wire.gateway.session.asked('positions'))
    with pytest.raises(asyncio.TimeoutError):
        wire.run(asyncio.wait_for(client.ib.reqPositionsAsync(), 30))
    assert len(wire.gateway.session.asked('positions')) == answered + 1     # asked, and answered by the gateway
    # once the abandoned request is withdrawn (what single_flight does on its timeout) the next one is heard
    from trader.common.ib_compat import forget_unanswered
    assert forget_unanswered(client.ib, 'positions') is True
    positions = wire.run(asyncio.wait_for(client.ib.reqPositionsAsync(), 30))
    # (the library's answer is every managed account's positions, in the order the
    # login lists the accounts: the master's, a sibling's, this account's, the other sibling's)
    assert [(p.account, p.contract.conId, float(p.position)) for p in positions] == [
        ('DF_MASTER', AAPL.conId, 9000.0), ('DF_MASTER', 272093, -310.0), ('DU_SIBLING', 4815747, 700.0),
        ('DU_FAKE', BHP.conId, -40.0), ('DU_ELDER', BHP.conId, 1250.0)]


def test_an_unqualified_contract_is_refused_by_the_library_before_anything_is_sent(wire):
    """The fact the republish relies on when it isolates one contract's
    failure from the rest: ib_async will not stream a contract with no conId,
    and says so synchronously."""
    client = wire.wrapper()
    wire.run(client.connect_async())
    before = len(wire.gateway.session.requests)
    with pytest.raises(ValueError):
        client.subscribe_contract_direct(Contract(secType='STK', symbol='XYZ', exchange='SMART', currency='USD'))
    assert len(wire.gateway.session.requests) == before
