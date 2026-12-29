"""What a reconnect re-establishes: ``Trader.connected_event`` past its guard.

A reconnect that leaves the socket up and nothing subscribed looks healthy
from every status flag. ``connected_event`` is what prevents that - it ends
the previous connection's subscriptions, runs ``setup_subscriptions`` on the
new one, asks IB again for every ticker a client had asked for, and clears
its in-progress marker - and until this file no test ran any of those lines:
every fixture preset the marker, so the three tests that entered the function
left at its coalescing check (trading_runtime.py:863-865).

Here the real function runs on the real stack (``tests/reconnect_harness.py``):
a real ``Trader`` and ``IBAIORx`` over real ib_async, a gateway that exists
only in memory, and a clock that jumps from timer to timer. What is asserted
is read where an outsider could read it: the requests each connection
received, in order; the handlers on the live IB object; what was put on the
publisher. The account is not a unit fixture: a long position in USD and a
short one in AUD on another exchange, one ticker published live and one
delayed.
"""
import datetime
import logging

import pytest
from ib_async import Order
from reactivex.disposable import Disposable

from reconnect_harness import SETUP_REQUESTS, LinkWorld, stock
from trader.common.dataclass_cache import UpdateEvent
from trader.trading.trading_runtime import Trader

AAPL = stock(265598, 'AAPL')                                    # held long, USD
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')     # held short, AUD
NVDA = stock(4815747, 'NVDA')                                   # not held; published live

BROKEN = [(2105, 'HMDS data farm connection is broken:ushmds'),
          (2103, 'Market data farm connection is broken:usfarm'),
          (2157, 'Sec-def data farm connection is broken:secdefil')]


@pytest.fixture
def world(tmp_path, monkeypatch):
    world = LinkWorld(tmp_path, monkeypatch)
    world.hold(AAPL, 100.0, 150.25)
    world.hold(BHP, -40.0, 45.5)
    yield world
    world.close()


def _reconnect(world) -> None:
    world.drop()
    world.reconnected()


def _publications(session):
    """(conId, 'live' | 'delayed') for each ticker stream asked for on a
    connection, in order. A delayed request is the one the client brackets
    with 'delayed data allowed' (type 3) and 'live again' (type 1)."""
    out, requests = [], session.requests
    for index, (name, detail) in enumerate(requests):
        if name != 'mktData' or detail['snapshot']:
            continue
        before = requests[index - 1] if index else (None, None)
        after = requests[index + 1] if index + 1 < len(requests) else (None, None)
        delayed = before == ('marketDataType', 3) and after == ('marketDataType', 1)
        out.append((detail['conId'], 'delayed' if delayed else 'live'))
    return out


# ------------------------------------------------------------------------------- the order of it

def test_the_previous_subscriptions_end_before_the_new_ones_are_made_and_tickers_come_last(world):
    world.start()
    world.publish(NVDA, delayed=False)
    world.publish(BHP, delayed=True)
    trader, gateway = world.trader, world.gateway
    ended = []
    # One more subscription of the connection that is about to die. When it is
    # ended, note what the NEW connection has been asked for so far.
    trader.disposables.append(Disposable(lambda: ended.append(gateway.session.names())))
    old = gateway.session

    _reconnect(world)

    new = gateway.session
    assert new is not old and new.open and not old.open
    assert len(ended) == 1, 'the old connection\'s subscriptions must be ended exactly once'
    # ... before setup_subscriptions asked the new connection for anything. (The
    # account PnL request is made first, on purpose: connected_event binds it
    # before it does anything else. ib_async's own connect asked for positions
    # and completed orders once each.)
    so_far = ended[0]
    assert [so_far.count(name) for name in ('positions', 'completedOrders', 'executions')] == [1, 1, 1], so_far
    assert not {'marketDataType', 'allOpenOrders', 'mktData', 'pnlSingle'} & set(so_far), so_far
    names = new.names()
    setup = [names.index(name, names.index('pnl')) for name in SETUP_REQUESTS]
    assert setup == sorted(setup), f'setup ran out of order on the new connection: {names}'
    assert names.index('mktData') > max(setup), 'tickers were asked for before the setup had finished'
    assert _publications(new) == [(NVDA.conId, 'live'), (BHP.conId, 'delayed')]
    assert trader._in_connected_event is False


def test_setup_runs_once_for_a_connection_that_asks_for_it_twice(tmp_path, monkeypatch):
    """A reconnect asks twice: ib_async emits connectedEvent when its connect
    completes, and the reconnect loop then calls connected_event itself. The
    first invocation does the work and the second leaves at once - which is
    only safe because the first clears its marker when it ends."""
    invocations = []
    original = Trader.connected_event

    def counted(self):
        invocations.append(self.client.ib)
        return original(self)

    monkeypatch.setattr(Trader, 'connected_event', counted)       # a tap: it alters nothing
    world = LinkWorld(tmp_path, monkeypatch)
    try:
        world.start()
        assert invocations == [world.ib]                           # the first connect: the event alone
        for _ in range(2):
            del invocations[:]
            _reconnect(world)
            assert invocations == [world.ib, world.ib], 'both the event and the loop must have asked'
            session = world.gateway.session
            for name in ('pnl', 'allOpenOrders'):
                assert len(session.asked(name)) == 1, f'{name} was requested {len(session.asked(name))} times'
            assert world.set_up()
    finally:
        world.close()


# ----------------------------------------------------------- everything, on every new connection

@pytest.mark.parametrize('reconnects', [1, 2, 3])
def test_every_reconnect_subscribes_the_new_connection_completely(world, reconnects):
    """Not only the first: an in-progress marker left set after one reconnect
    makes every later one skip the whole re-subscription."""
    world.start()
    world.publish(NVDA, delayed=False)
    world.publish(BHP, delayed=True)
    trader, gateway = world.trader, world.gateway
    for _ in range(reconnects):
        dead = world.ib
        _reconnect(world)
        session, ib = gateway.session, world.ib
        assert ib is not dead and ib.isConnected() and not dead.isConnected()
        # it is made as the trader the first one was: to the same address, under the
        # same client id, for the same account - the login manages a master account
        # too and lists it first, and a sibling sub-account on either side of the
        # trader's - and every request of the trader's own that names an account
        # names that one
        assert world.connections()[-1] == ('127.0.0.1', 4002, 7, ['DU_FAKE'])
        assert set(session.accounts_named('pnl', 'pnlSingle')) == {'DU_FAKE'}
        # what setup asks IB for, each exactly once on this connection
        names = session.names()
        assert [names.count(name) for name in ('pnl', 'marketDataType', 'allOpenOrders')] == [1, 3, 1], names
        assert names.count('positions') == 2 and names.count('completedOrders') == 2      # ib_async's connect + ours
        # the per-position PnL feeds: both holdings, once each
        assert sorted(session.asked('pnlSingle')) == [AAPL.conId, BHP.conId]
        # the tickers clients had asked for, once each, as they were asked for
        assert session.streams() == {NVDA.conId: 1, BHP.conId: 1}
        assert _publications(session) == [(NVDA.conId, 'live'), (BHP.conId, 'delayed')]
        # and what setup leaves behind in the process
        assert world.set_up()
        assert trader._positions_synced_ib is ib
        assert sorted((p.contract.conId, float(p.position)) for p in trader.get_positions()) == [
            (AAPL.conId, 100.0), (BHP.conId, -40.0)]
        assert trader._execution_history_ready is True
        assert trader.order_tracker.health['replay_required'] is False
        assert trader._in_connected_event is False and world.reconnecting() is False
        assert session.unhandled == [] and world.errors == []


ENDINGS = ['the gateway closes the socket', 'IB says 1101: data lost', 'four live requests in a row get no answer']


def test_a_link_that_fails_a_hundred_and_fifty_times_is_reconnected_and_resubscribed_the_150th_as_the_first(world):
    """Not only the first three. A trader that reconnects ten times and not an
    eleventh - a breaker on rapid reconnects, a budget that runs out - is
    disconnected and idle from then on, and three reconnects cannot tell it
    from one that goes on. Here the link fails every minute or two for more
    than four hours, in the three ways it can end while the gateway is
    reachable, in turn. Each ending is followed by exactly one new
    connection, and that connection is the trader's in full: subscribed,
    both tickers streaming, one heartbeat."""
    world.start()
    world.publish(NVDA, delayed=False)
    world.publish(BHP, delayed=True)
    gateway = world.gateway
    with world.quietly():
        for failure in range(1, 151):
            ending = ENDINGS[failure % 3]
            world.advance(61)                                   # two heartbeats, both answered
            old = gateway.session
            assert world.probes(old) == 2, f'{world.probes(old)} live requests in a minute on connection {failure}'
            if ending == 'the gateway closes the socket':
                world.drop()
            elif ending == 'IB says 1101: data lost':
                gateway.error(1101, 'Connectivity between IB and TWS has been restored - data lost.')
            else:
                gateway.unanswered['currentTime'] = 4
                world.advance(4 * 30 + 6)
            world.reconnected()
            assert len(gateway.sessions) == failure + 1, (
                f'after failure {failure} ({ending}) there have been {len(gateway.sessions) - 1} reconnects')
            assert old.closed_by == ('gateway' if ending == 'the gateway closes the socket' else 'client')
            assert world.connections()[-1] == ('127.0.0.1', 4002, 7, ['DU_FAKE']), (
                f'after failure {failure} ({ending}) the trader came back as {world.connections()[-1]}')
            assert world.set_up(), f'after failure {failure} ({ending}) the new connection is not subscribed'
            assert gateway.session.streams() == {NVDA.conId: 1, BHP.conId: 1}, (
                f'after failure {failure} the tickers were not asked for again')
            assert sorted(gateway.session.asked('pnlSingle')) == [AAPL.conId, BHP.conId]
    assert len(gateway.live) == 1 and world.errors == []
    # the 150th connection publishes a tick once, like the first
    world.publisher.clear()
    assert world.gateway.tick(NVDA.conId, bid=131.10, ask=131.14, last=131.12) == 1
    world.settle()
    assert len(world.publisher.tickers(NVDA.conId)) == 1


# ------------------------------------------------------------ the same trader on every connection

HOW_A_CONNECTION_ENDS = ENDINGS + ['two attempts fail before the gateway accepts one',
                                   'the socket drops again while the new connection is being set up',
                                   'the gateway says twice that the client id is in use before it lets the trader in']


@pytest.mark.parametrize('ending', HOW_A_CONNECTION_ENDS)
def test_however_a_connection_ends_the_next_is_made_to_the_same_gateway_as_the_same_client_for_the_same_account(
        tmp_path, monkeypatch, ending):
    """WHO the trader is must not depend on how many times it has connected,
    nor on what the last attempt met. A reconnect that comes back under
    another client id is up and subscribed while its order journal goes on
    reserving under the old one; one that names no account - the login here
    manages four, as an IB login can - is given no portfolio; one that names
    the first managed account watches the master's book, and one that names
    the last, or the first that is not a master, a sibling's. Each of them
    is "connected, subscribed, every flag green".

    The trader here is none of the harness's defaults: client 23 of the
    gateway at ib-gateway:4004, pinned to DU5550001. The master account,
    listed first, holds 9,000 AAPL and a short in MSFT; the sibling listed
    before the trader's account holds 700 NVDA, and the one listed after it
    1,250 BHP - where the trader is short 40."""
    world = LinkWorld(tmp_path, monkeypatch, account='DU5550001', client_id=23, host='ib-gateway', port=4004)
    try:
        world.hold(AAPL, 100.0, 150.25)
        world.hold(BHP, -40.0, 45.5)
        world.start()
        world.publish(NVDA)
        gateway = world.gateway
        for _ in range(2):
            if ending == 'the gateway closes the socket':
                world.drop()
            elif ending == 'IB says 1101: data lost':
                gateway.error(1101, 'Connectivity between IB and TWS has been restored - data lost.')
            elif ending == 'four live requests in a row get no answer':
                world.advance(61)
                gateway.unanswered['currentTime'] = 4
                world.advance(4 * 30 + 6)
            elif ending == 'two attempts fail before the gateway accepts one':
                gateway.connects.extend(['refuse', 'hangup'])
                world.drop()
            elif ending == 'the gateway says twice that the client id is in use before it lets the trader in':
                # IB 326, "Retry with a unique client id": the one failure that asks for another identity
                gateway.connects.extend(['in_use', 'in_use'])
                world.drop()
            else:
                gateway.fail('positions', 'hangup', 2)      # setup's own positions request on the next connection
                world.drop()
            world.reconnected()

        me = ('ib-gateway', 4004, 23, ['DU5550001'])
        made = world.connections()
        assert len(made) >= 3 and set(gateway.attempt_addresses) == {('ib-gateway', 4004)}
        assert made[0] == me and made[-1] == me, f'the trader started as {made[0]} and is now {made[-1]}'
        # in between, a connection that was cut short said less - never something else
        for host, port, client_id, accounts in made:
            assert (host, port) == me[:2] and client_id in (None, 23) and accounts in ([], ['DU5550001']), made
        if 'the client id is in use' in ending:
            # each refused attempt had said who it was - client 23, both times, both rounds
            told_in_use = ('ib-gateway', 4004, 23, [])
            assert made == [me, told_in_use, told_in_use, me, told_in_use, told_in_use, me]
        # and what the trader asks for and holds on the connection it has now is that
        # account's: its two positions (not the master's 9,000 AAPL beside its own 100,
        # not a sibling's 1,250 BHP for its own short 40, and no NVDA)
        session = gateway.session
        assert world.ib.managedAccounts() == ['DF_MASTER', 'DU_SIBLING', 'DU5550001', 'DU_ELDER']
        assert set(session.accounts_named('pnl', 'pnlSingle')) == {'DU5550001'}
        assert sorted(session.asked('pnlSingle')) == [AAPL.conId, BHP.conId]
        mine = [('DU5550001', AAPL.conId, 100.0), ('DU5550001', BHP.conId, -40.0)]
        assert sorted((p.account, p.contract.conId, float(p.position)) for p in world.trader.get_positions()) == mine
        # ... and the portfolio the account-update stream of this connection delivered is that account's
        assert sorted((item.account, item.contract.conId, float(item.position))
                      for item in world.ib.portfolio()) == mine
        assert world.set_up() and world.errors == []
        assert gateway.session.streams() == {NVDA.conId: 1}
    finally:
        world.close()


MINE = 'DU5550001'
WHERE_THE_LOGIN_LISTS_IT = [
    pytest.param([MINE], id='the only account'),
    pytest.param([MINE, 'DF_MASTER', 'DU_SIBLING', 'DU_ELDER'], id='first of four'),
    pytest.param(['DF_MASTER', MINE, 'DU_SIBLING', 'DU_ELDER'], id='second of four: the first that is not a master'),
    pytest.param(['DF_MASTER', 'DU_SIBLING', MINE, 'DU_ELDER'], id='third of four: a sibling on either side'),
    pytest.param(['DF_MASTER', 'DU_SIBLING', 'DU_ELDER', MINE], id='last of four'),
    pytest.param(['DU_SIBLING', MINE, 'DF_MASTER'], id='the middle of three, the master last'),
    pytest.param(['DU_ELDER', 'DF_MASTER', 'DU_SIBLING', MINE, 'DU_COUSIN', 'DU_NEPHEW'], id='fourth of six'),
]


@pytest.mark.parametrize('managed', WHERE_THE_LOGIN_LISTS_IT)
def test_wherever_the_login_lists_the_traders_account_every_connection_asks_for_that_account_and_holds_its_book(
        tmp_path, monkeypatch, managed):
    """The account a connection is made for is the one the trader is
    CONFIGURED with. The login's own list is no guide to it: the account
    can be anywhere in that list, and every other entry is an account with
    a book of its own. A reconnect that takes "the account the login lists
    last", or first, or "the first that is not a master", or the one at the
    place the trader's own had last time, is connected, subscribed and
    green - and from then on the trader's portfolio is somebody else's.

    Seven logins, the trader's account at every place a list of up to six
    has, with and without a master, and once alone. The same trader each
    time, through three reconnects (the gateway closes the socket; IB says
    1101; an attempt is told the client id is in use before the next is let
    in)."""
    world = LinkWorld(tmp_path, monkeypatch, account=MINE, client_id=23, host='ib-gateway', port=4004)
    try:
        gateway = world.gateway
        gateway.managed = list(managed)
        gateway.other_positions['DU_COUSIN'] = [(AAPL, 55.0, 149.8)]
        gateway.other_positions['DU_NEPHEW'] = [(BHP, -1_800.0, 46.05), (NVDA, 12.0, 128.9)]
        world.hold(AAPL, 100.0, 150.25)
        world.hold(BHP, -40.0, 45.5)
        world.start()
        world.publish(NVDA)
        world.drop()
        world.reconnected()
        gateway.error(1101, 'Connectivity between IB and TWS has been restored - data lost.')
        world.reconnected()
        gateway.connects.append('in_use')
        world.drop()
        world.reconnected()

        me = ('ib-gateway', 4004, 23, [MINE])
        told_in_use = ('ib-gateway', 4004, 23, [])
        assert world.ib.managedAccounts() == managed
        assert world.connections() == [me, me, me, told_in_use, me]
        for session in gateway.sessions:
            # every request of the trader's own that names an account, on every connection
            assert set(session.accounts_named('accountUpdates', 'pnl', 'pnlSingle')) <= {MINE}, session.accounts
        book = [(MINE, AAPL.conId, 100.0), (MINE, BHP.conId, -40.0)]
        assert sorted((item.account, item.contract.conId, float(item.position))
                      for item in world.ib.portfolio()) == book
        assert sorted((p.account, p.contract.conId, float(p.position)) for p in world.trader.get_positions()) == book
        assert sorted(gateway.session.asked('pnlSingle')) == [AAPL.conId, BHP.conId]
        assert world.set_up() and world.errors == []
        assert gateway.session.streams() == {NVDA.conId: 1}
    finally:
        world.close()


THE_OTHER_LOGIN = ['DF_MASTER', 'DU_SIBLING', 'DU_ELDER']


def _a_trader_whose_gateway_comes_back_on_a_login_that_does_not_manage_its_account(world) -> None:
    """The gateway is restarted on another login while the trader runs: the
    socket drops, and the connection the trader gets back lists a master and
    two sub-accounts, none of them the trader's. Twice, so that what the
    second reconnect does with what the first one learned is seen too."""
    world.hold(AAPL, 100.0, 150.25)
    world.hold(BHP, -40.0, 45.5)
    world.start()
    world.publish(NVDA)
    world.gateway.managed = list(THE_OTHER_LOGIN)
    for _ in range(2):
        world.drop()
        world.reconnected()
    if not world.ib.isConnected() or world.ib.managedAccounts() != THE_OTHER_LOGIN:
        raise RuntimeError(f'the scenario did not take place: {world.ib.managedAccounts()}')


def test_a_login_that_does_not_manage_the_traders_account_is_no_reason_to_take_one_that_it_does_manage(
        tmp_path, monkeypatch):
    """One step past "wherever the login lists it": the login does not list
    it. The configured account with a fallback - "ours if the login has it,
    otherwise the first sub-account" - is the same trader as the correct one
    on every login above, and on this one it adopts a stranger's book.

    What is asserted is what the trader ASKS for and what it takes: on both
    connections to the other login it asks for its own account's updates and
    its own account's PnL, as it always did, and no position of any other
    account has become its own. (What IB answers about an account the login
    does not manage is not modelled, and whether the trader should carry on
    at all in this state is the expected failure below.)"""
    world = LinkWorld(tmp_path, monkeypatch, account=MINE, client_id=23, host='ib-gateway', port=4004)
    try:
        _a_trader_whose_gateway_comes_back_on_a_login_that_does_not_manage_its_account(world)

        me = ('ib-gateway', 4004, 23, [MINE])
        assert world.connections() == [me, me, me]
        for session in world.gateway.sessions:
            assert set(session.accounts_named('accountUpdates', 'pnl', 'pnlSingle')) <= {MINE}, session.accounts
        assert {item.account for item in world.ib.portfolio()} <= {MINE}
        assert {position.account for position in world.trader.get_positions()} <= {MINE}
        assert world.errors == []
    finally:
        world.close()


def test_a_trader_reconnected_to_a_login_that_does_not_manage_its_account_says_so(tmp_path, monkeypatch, caplog):
    """At START the service refuses such a login ("SAFETY: configured
    ib_account ... is not among IB managed accounts ... Refusing to
    continue"). After a reconnect the same login is accepted in silence: no
    position is listed for an account the login cannot see, which the trader
    reads as "flat"; every status flag is green. The least that is owed is
    the sentence - at WARNING or above, naming the account and the accounts
    the login does manage. (What else the trader should do then is the
    owner's decision; this pins only that it is not silent.)"""
    world = LinkWorld(tmp_path, monkeypatch, account=MINE, client_id=23, host='ib-gateway', port=4004)
    try:
        with caplog.at_level(logging.WARNING):
            _a_trader_whose_gateway_comes_back_on_a_login_that_does_not_manage_its_account(world)
            world.advance(61)                               # two heartbeats on that login
        # today: subscribed, green, and "flat"
        if not (world.set_up() and world.trader.status()['ib_connected'] is True
                and world.trader.get_positions() == []):
            raise RuntimeError('the scenario did not take place')
        said = [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING]
        assert [line for line in said if MINE in line and 'DU_SIBLING' in line], (
            'nothing said that the login manages ' + ', '.join(THE_OTHER_LOGIN) + ' and not ' + MINE)
    finally:
        world.close()


def test_a_tick_on_the_new_connection_is_published_once(world):
    world.start()
    world.publish(NVDA, delayed=False)
    world.publish(BHP, delayed=True)
    for round_ in range(3):
        _reconnect(world)
        world.publisher.clear()
        assert world.gateway.tick(NVDA.conId, bid=131.10, ask=131.14, last=131.12) == 1
        assert world.gateway.tick(BHP.conId, bid=45.10, ask=45.30, last=45.20) == 1
        world.settle()
        nvda, bhp = world.publisher.tickers(NVDA.conId), world.publisher.tickers(BHP.conId)
        assert len(nvda) == 1 and len(bhp) == 1, f'after reconnect {round_ + 1}: {len(nvda)} and {len(bhp)} copies'
        assert (nvda[0].bid, nvda[0].ask, nvda[0].last) == (131.10, 131.14, 131.12)
        assert (bhp[0].bid, bhp[0].ask, bhp[0].last) == (45.10, 45.30, 45.20)


# -------------------------------------------------------------------------------- one heartbeat

def test_there_is_one_heartbeat_however_often_the_trader_reconnects(world):
    """The pulse, the PnL pump and the replay retry are timers of the
    connection that made them. If a reconnect does not end them, each one
    stacks another set; the pulse is the one an outsider can count, by the
    live request it sends every 30 s."""
    world.start()
    world.advance(61)
    assert world.probes() == 2
    for _ in range(3):
        _reconnect(world)
    since = world.loop.time()
    world.advance(91)
    assert world.probes(since=since) == 3


def test_the_heartbeat_names_the_broken_farms_and_raises_the_one_alert_there_is(world, caplog):
    """While the gateway itself cannot reach IBKR every status flag stays
    green; the farm messages are the only signal, and the pulse is what says
    them (2026-12-09)."""
    world.start()
    for code, message in BROKEN:
        world.gateway.error(code, message)
    world.settle()
    with caplog.at_level(logging.INFO):
        world.advance(121)                                  # four pulses; every class down for two minutes
    pulses = [r.getMessage() for r in caplog.records if r.getMessage().startswith('pulse ')]
    assert len(pulses) == 4
    assert all(line.endswith(' farms_down=[secdefil,usfarm,ushmds]') for line in pulses), pulses
    alerts = [r for r in caplog.records
              if r.levelno == logging.ERROR and r.getMessage().startswith('every class of IB data farm')]
    assert len(alerts) == 1, 'every class broken for a minute is ONE error, said by the pulse'
    assert 'secdefil, usfarm, ushmds' in alerts[0].getMessage()
    assert world.trader.status()['ib_farms_down'] == ['secdefil', 'usfarm', 'ushmds']
    assert world.trader.status()['ib_upstream_connected'] is True       # still not a disconnect


def test_a_healthy_heartbeat_says_nothing_about_farms(world, caplog):
    world.start()
    with caplog.at_level(logging.INFO):
        world.advance(31)
    pulse, = [r.getMessage() for r in caplog.records if r.getMessage().startswith('pulse ')]
    assert 'farms_down' not in pulse and pulse.endswith('ib_answering=None')


# ------------------------------------------------- nothing believed from the previous connection

def test_a_new_connection_does_not_inherit_the_farms_the_old_one_reported_broken(world, caplog):
    world.start()
    for code, message in BROKEN:
        world.gateway.error(code, message)
    world.advance(61)                                       # ... long enough for the alert to have been said
    assert world.trader.status()['ib_farms_down'] == ['secdefil', 'usfarm', 'ushmds']

    _reconnect(world)

    world.advance(2)                                        # past status()'s one-second cache
    assert world.trader.status()['ib_farms_down'] == []
    caplog.clear()
    with caplog.at_level(logging.INFO):
        world.advance(61)
    assert not [r for r in caplog.records if 'data farm' in r.getMessage()], (
        'neither the alert nor its "no longer" belongs to a connection that reported nothing')
    assert all('farms_down' not in r.getMessage() for r in caplog.records if r.getMessage().startswith('pulse '))
    # ... and the new connection's own outage is said in full, from its own first report
    for code, message in BROKEN:
        world.gateway.error(code, message)
    world.settle()
    caplog.clear()
    with caplog.at_level(logging.ERROR):
        world.advance(91)
    assert len([r for r in caplog.records if r.getMessage().startswith('every class of IB data farm')]) == 1


# ... and believed for what IT said - from its first word. IB Gateway tells a
# new client the state of its farms as soon as the client has said who it is:
# inside the handshake, before the client's connect has returned. It says a
# farm's state once.

def _the_gateway_says_while_a_connection_is_being_made(world, connection: int, messages) -> None:
    """``messages`` are said on the gateway's ``connection``-th connection
    (0: the first) the moment that connection has said who it is - before
    the gateway's own answer to that, so before the connect returns."""
    gateway, said = world.gateway, []

    def as_soon_as_it_has_said_who_it_is() -> None:
        if not said and len(gateway.sessions) > connection and 'startApi' in gateway.sessions[connection].names():
            said.append(True)
            for code, message in messages:
                gateway.error(code, message, session=gateway.sessions[connection])

    gateway.observers.append(as_soon_as_it_has_said_who_it_is)


def _heard_by_the_trader(monkeypatch) -> list:
    """The code of every IB message the trader's own watcher is handed, in
    order (a tap: it alters nothing)."""
    heard, original = [], Trader._on_ib_error

    def tapped(self, error):
        heard.append(error.errorCode)
        return original(self, error)

    monkeypatch.setattr(Trader, '_on_ib_error', tapped)
    return heard


# NEW-WP-22-5, repaired 2026-12-11 ("a connection's farm report belongs to the
# connection that made it"). What was wrong: Trader.connected_event wiped the
# farms a NEW connection reported broken while it was being made. The gateway
# states them inside the handshake; the trader heard and recorded them; and the
# reconnect then called connected_event, which reset the farm list "for a new
# connection" - after that connection had spoken. IB says a farm's state once,
# so a trader that reconnected to a gateway with every farm broken reported
# none, and the one alert there is for a gateway cut off from IBKR was never
# raised. Since the repair the list is the connection's from its first message
# (Trader._farm_epoch) and connected_event resets only a connection that has
# said nothing. The test below was written as a strict expected failure, on a
# tree without the repair; with the repair it is a plain test.

def test_the_farms_a_reconnect_is_told_are_broken_while_it_connects_are_known_to_the_trader(
        world, monkeypatch, caplog):
    """The gateway comes back from a drop cut off from IBKR, and tells the
    new connection so in the only way it does while its own link is still
    being counted as up: every class of farm is broken. It says it as it
    says it to every new client - at once, inside the handshake.

    The trader heard all three (its watcher has been listening since the
    start). A minute later it reports them, and has raised the alert.

    (Only the last two statements are the property. That the scenario took
    place - a second connection, set up, told the three messages before its
    setup began, and the trader handed each of them - is checked with an
    error of another type.)"""
    heard = _heard_by_the_trader(monkeypatch)
    world.start()
    _the_gateway_says_while_a_connection_is_being_made(world, 1, BROKEN)
    del heard[:]
    world.drop()
    world.reconnected()
    with caplog.at_level(logging.ERROR):
        world.advance(91)                                   # three pulses on the new connection
    session = world.gateway.session
    if not (world.set_up() and len(world.gateway.sessions) == 2 and session.told == BROKEN
            and heard == [code for code, _message in BROKEN]):
        raise RuntimeError(f'the scenario did not take place: {session.told}, {heard}')
    assert world.trader.status()['ib_farms_down'] == ['secdefil', 'usfarm', 'ushmds'], (
        'the new connection said that every class of farm is broken, the trader heard it, and reports none')
    assert len([r for r in caplog.records if r.getMessage().startswith('every class of IB data farm')]) == 1


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'NEW-WP-22-6: nothing of the trader is listening while its FIRST connection is being made. Trader.connect() '
    'attaches the watcher of IB\'s status messages when the synchronous connect has returned '
    '(trading_runtime.py 397, 400), and the gateway states its farms inside the handshake: a service started '
    'against a gateway with every farm broken never hears it, reports no farm down and never raises the alert '
    '- until a farm changes state again.'))
def test_the_farms_the_first_connection_is_told_are_broken_while_it_connects_are_known_to_the_trader(
        world, monkeypatch, caplog):
    """The same at a START, which is where a stack that comes up during an
    IBKR outage is: the gateway tells the trader's first connection, inside
    its handshake, that every class of farm is broken.

    Here the trader is not even handed the three messages (asserted, as
    part of the scenario: that is today's sequence, and the world's start
    is production's) - so what is pinned is the outcome an operator needs,
    not the way to it: a minute later the trader reports the three farms,
    and has raised the alert."""
    heard = _heard_by_the_trader(monkeypatch)
    _the_gateway_says_while_a_connection_is_being_made(world, 0, BROKEN)
    world.start()
    with caplog.at_level(logging.ERROR):
        world.advance(91)
    session = world.gateway.session
    if not (world.set_up() and len(world.gateway.sessions) == 1 and session.told == BROKEN):
        raise RuntimeError(f'the scenario did not take place: {session.told}')
    assert world.trader.status()['ib_farms_down'] == ['secdefil', 'usfarm', 'ushmds'], (
        f'the first connection was told that every class of farm is broken; the trader was handed {heard} '
        'and reports none')
    assert len([r for r in caplog.records if r.getMessage().startswith('every class of IB data farm')]) == 1


def test_positions_are_read_from_the_new_connection_not_remembered(world):
    """The position list is the new connection's own answer: what the account
    holds can have changed while the link was down."""
    world.start()
    world.gateway.positions[:] = [(AAPL, 60.0, 150.25)]                 # 40 sold and the short covered meanwhile
    _reconnect(world)
    assert [(p.contract.conId, float(p.position)) for p in world.trader.get_positions()] == [(AAPL.conId, 60.0)]
    assert sorted(world.gateway.session.asked('pnlSingle')) == [AAPL.conId]


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'NEW-WP-22-4: Trader.last_connect_time is written once, by Trader.connect(), and no reconnect writes it: '
    'after any number of reconnects it still names the instant of the FIRST connection - and that is what a '
    'TraderException prints as "last_connect_time".'))
def test_after_a_reconnect_last_connect_time_is_when_the_trader_last_connected(world):
    """``last_connect_time`` is one of the two instants a ``TraderException``
    carries ("startup_time: ... last_connect_time: ..."): what an operator
    reads to tell how old the connection was when something failed. The
    other is the process's start. A reconnect is a connect, and the last one
    is the one the trader is on.

    The trader has been up for three hours when its socket drops; it
    reconnects and is subscribed again. Its last connect was a moment ago.

    (Only the last line is the property. That the scenario happened - a
    first connection three hours old, a second one made and set up - is
    checked with an error of another type. Until 2026-12-12 no world's
    trader had this field at all: the harness did not start it as
    ``Trader.connect()`` does.)"""
    world.start()
    world.up_for(3 * 3600.0)
    first_connected = world.trader.last_connect_time
    _reconnect(world)
    now = datetime.datetime.now()
    if not (world.set_up() and len(world.gateway.sessions) == 2
            and now - first_connected >= datetime.timedelta(hours=3)):
        raise RuntimeError('the scenario did not take place')
    assert now - world.trader.last_connect_time < datetime.timedelta(minutes=1), (
        f'last_connect_time is {world.trader.last_connect_time}: the first connection\'s, three hours ago')


# ------------------------------------------------------------------ the handlers on the new IB

def _connection_handlers(world):
    """(event, handler) for everything that must be on the live IB object
    exactly once: the driver's two, the order tracker's two, the book on the
    status stream, and the wrapper's own."""
    trader, client, ib = world.trader, world.client, world.ib
    return {
        'connected_event': (ib.connectedEvent, trader.connected_event),
        'disconnected_event': (ib.disconnectedEvent, trader.disconnected_event),
        'tracker.on_trade': (ib.orderStatusEvent, trader.order_tracker.on_trade),
        'tracker.on_execution': (ib.execDetailsEvent, trader.order_tracker.on_execution),
        'book on order status': (ib.orderStatusEvent, trader.book.on_eventkit_update),
        'error handler': (ib.errorEvent, client._IBAIORx__handle_error),
        'market-data liveness note': (ib.pendingTickersEvent, client._note_market_data),
        'ticker stream': (ib.pendingTickersEvent, client._contracts_source.on_eventkit_update),
        'positions stream': (ib.positionEvent, client.positions_subject.on_eventkit_update),
        'portfolio stream': (ib.updatePortfolioEvent, client.portfolio_subject.on_eventkit_update),
        'pnl stream': (ib.pnlSingleEvent, client.pnl_subject.on_eventkit_update),
        'trade receipts': (ib.orderStatusEvent, client.trades_subject.on_eventkit_update),
    }


@pytest.mark.parametrize('reconnects', [0, 1, 2, 3])
def test_each_handler_is_on_the_live_connection_exactly_once(world, reconnects):
    world.start()
    for _ in range(reconnects):
        _reconnect(world)
    counts = {name: world.handlers(event, handler) for name, (event, handler) in _connection_handlers(world).items()}
    assert counts == {name: 1 for name in counts}
    # the account PnL callback: one, and it is this connection's
    assert len(world.ib.pnlEvent) == 1


ORDER_EVENTS = ['orderStatusEvent', 'newOrderEvent', 'openOrderEvent', 'orderModifyEvent', 'cancelOrderEvent']


def _book_handlers(world) -> dict:
    return {name: world.handlers(getattr(world.ib, name), world.trader.book.on_eventkit_update)
            for name in ORDER_EVENTS}


def _publications_of_one_new_order(world) -> int:
    """Place one order through ib_async on the live connection (the gateway
    accepts it) and count how often the book's observers put it on the
    publisher: once for the new order, once for its 'Submitted' status."""
    world.gateway.acknowledge_orders = True
    world.publisher.clear()
    order = Order(action='BUY', totalQuantity=40, orderType='MKT', tif='DAY', account='DU_FAKE')
    trade = world.ib.placeOrder(BHP, order)                 # ib_async emits newOrderEvent ...
    world.settle()                                          # ... and orderStatusEvent when the gateway answers
    assert trade.orderStatus.status == 'Submitted'
    return len([value for topic, value in world.publisher.published
                if topic == 'dataclass' and isinstance(value, UpdateEvent) and value.item is trade])


def test_before_any_reconnect_the_book_hears_each_order_event_once(world):
    world.start()
    assert _book_handlers(world) == {name: 1 for name in ORDER_EVENTS}
    assert _publications_of_one_new_order(world) == 2


@pytest.mark.parametrize('reconnects', [1, 2])
def test_after_a_reconnect_the_book_hears_each_order_event_once(world, reconnects):
    world.start()
    for _ in range(reconnects):
        _reconnect(world)
    assert _book_handlers(world) == {name: 1 for name in ORDER_EVENTS}
    assert _publications_of_one_new_order(world) == 2


def test_a_setup_retried_on_one_connection_leaves_the_book_attached_once(world):
    world.start()
    world.gateway.unanswered['allOpenOrders'] = 1           # the reconnect's first setup times out (30 s) ...
    _reconnect(world)                                       # ... and is run again on the same IB object
    assert len(world.gateway.sessions) == 2 and len(world.gateway.session.asked('allOpenOrders')) == 2
    assert _book_handlers(world)['orderStatusEvent'] == 1
    assert _publications_of_one_new_order(world) == 2


def test_after_a_reconnect_the_book_is_on_each_order_event_once_and_the_trade_stream_keeps_its_slot(world):
    """The status stream is the one order event with TWO EventSubjects on it:
    the wrapper's own trade stream and the trader's order book, both by way
    of ``EventSubject.on_eventkit_update``. The carry-over de-duplicates by
    function (see test_connect_async_replacement), so on every reconnect it
    takes the trade stream to the new IB object and drops the book from that
    event - while on the four other order events, where the book is alone, it
    takes the book across. setup_subscriptions then attaches the book where
    it is not attached: the status event, and no other. One slot each.

    Both halves are needed, and each alone is wrong in its own way. Leave the
    attaching to the carry-over and the book hears no order status after the
    first reconnect. Ask "is it attached already?" by function, as the
    carry-over does, and the trade stream's slot answers for the book, which
    is then never on the status event at all. (Until 2026-12 setup attached
    the book without asking, and this test pinned the result by name: once on
    the status event - dropped, then added - and twice on the other four -
    carried, then added again. BUG-105.)"""
    world.start()
    _reconnect(world)
    assert _book_handlers(world) == {name: 1 for name in ORDER_EVENTS}
    assert world.handlers(world.ib.orderStatusEvent, world.client.trades_subject.on_eventkit_update) == 1


def test_a_setup_retried_on_one_connection_keeps_one_order_tracker_and_one_heartbeat(world):
    """What IS idempotent in a retried setup (the tracker detaches before it
    attaches; the timers of the failed try are ended by the next try)."""
    world.start()
    world.gateway.unanswered['allOpenOrders'] = 1
    _reconnect(world)
    ib, trader = world.ib, world.trader
    assert world.handlers(ib.orderStatusEvent, trader.order_tracker.on_trade) == 1
    assert world.handlers(ib.execDetailsEvent, trader.order_tracker.on_execution) == 1
    since = world.loop.time()
    world.advance(61)
    assert world.probes(since=since) == 2


def test_a_subscription_that_cannot_be_ended_does_not_stop_the_resubscription(world):
    """One disposable that raises must not leave the new connection deaf."""
    world.start()

    def broken():
        raise RuntimeError('already gone')

    world.trader.disposables.insert(0, Disposable(broken))
    _reconnect(world)
    assert world.set_up() and world.errors == []
    since = world.loop.time()
    world.advance(61)
    assert world.probes(since=since) == 2


# ------------------------------------------------- the report-only reconciliation (pinned by name)

def test_the_startup_reconciliation_runs_once_eight_seconds_after_the_first_connect_and_never_again(world):
    """Today's behaviour, by name: it is a one-shot of the PROCESS. A
    reconnect - however long the outage - does not run it again."""
    trader = world.trader
    trader._startup_reconciled = False
    ran = []

    async def report():
        ran.append(world.loop.time())

    trader.reconcile_with_broker = report                   # the report itself is not under test
    world.start()
    started = world.loop.time()
    world.advance(7.5)
    assert ran == []
    world.advance(1)
    assert ran == [started + 8]
    for _ in range(2):
        _reconnect(world)
        world.advance(30)
    assert ran == [started + 8]


def test_a_startup_reconciliation_that_fails_is_a_warning_and_nothing_more(world, caplog):
    trader = world.trader
    trader._startup_reconciled = False

    async def report():
        raise RuntimeError('proposal store unreadable')

    trader.reconcile_with_broker = report
    world.start()
    with caplog.at_level(logging.WARNING):
        world.advance(9)
    assert 'startup reconciliation failed: proposal store unreadable' in caplog.text
    assert world.set_up() and world.errors == []


@pytest.mark.parametrize('fails', [False, True])
def test_the_reservations_are_read_after_the_report_of_the_start_also_when_that_failed(world, fails):
    trader = world.trader
    trader._startup_reconciled = False
    ran = []

    async def report():
        ran.append('report')
        if fails:
            raise RuntimeError('proposal store unreadable')

    async def read():
        ran.append('reservations')

    trader.reconcile_with_broker, trader._read_reservations_after_the_start = report, read
    world.start()
    world.advance(9)
    _reconnect(world)
    world.advance(30)
    assert ran == ['report', 'reservations']
