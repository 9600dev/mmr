"""Exits after a reconnect onto a login that does not manage the account: what reaches the broker.

Owner decision 66 (2026-12-13): "Say so, refuse opens (recommended): one ERROR per connection +
status field; opens refused while the login does not manage the account; exits not held back".
After a reconnect a trader_service now looks at the login again (``Trader._note_login``), and
while the connected session's login does not manage the configured account it refuses every
order the server classifies as an OPENING - in the shared opening policy and at the placement
chokepoint. This file is the differential of exits for that change: the same orders, in the
same states, on the tree before the change and on the tree with it.

THE STATES. Each service starts clean, on the login that manages its account; then

    ``OWN``        the socket drops and the reconnect lands on the same login (the control).
    ``FLAT``       the reconnect lands on a login that does not list the account, and the setup
                   completes: the positions request is answered with that login's accounts'
                   positions, none of them the trader's, so the account reads FLAT.
    ``FLAT_BLIND`` the same, and the trader's account values are not delivered either (the
                   broker of ``FLAT`` still delivers its net liquidation, so that an opening's
                   gates CAN pass - the worst case; here they cannot).
    ``CACHED``     the reconnect lands on such a login and its positions request is not
                   answered: no positions were read on that connection, the setup is owed, and
                   the positions an earlier connection read are what the classifier still sees.
    ``BACK``       ``FLAT``, and then the socket drops again and the reconnect lands on the
                   login that manages the account.

In every state one heartbeat runs on the connection the order is then asked on (``_log_pulse``,
the trader's own: with the change it is what judges a login whose list lacked the account at
the instant of the connection).

THE ORDERS  tests/limits_file_harness.py: ten exits (a plain close, a partial close at a limit,
the cover of a short, a partial cover, a close beside the operator's own stop, a forex close, a
strategy's close beside its own stop, a protective stop, a resize trim, the operator's close
behind a strategy's stop), two position-crossing orders and four openings - each handed to the
``TraderServiceApi`` method the RPC server calls, in a service of its own, and read at the wire.

WHAT WAS MEASURED (``MMR_D29_EXITS_OUT=<path>`` writes every record as JSON; the two trees'
files were compared, 2026-12-16; 80 records each):

    * ``OWN``, ``BACK``: every record is the same on both trees, field for field.
    * ``CACHED``: every order the server classifies as an exit - by the positions it still
      holds - is the same record on both trees, field for field: the same order on the wire,
      no cancel, the same answer ("exits not held back"; 10 of 10). The reduction of a
      position-crossing order is sent as before, and its opening remainder and every opening
      are refused on both trees; only the sentence differs (before: the setup is owed; now:
      the login - that question is asked first).
    * ``FLAT``: no position is listed for the account, so the server classifies EVERY order as
      an opening - a sale of shares the account holds and the cover of its short included.
      Before the change such an order went through the opening gates and was SENT when they
      passed: 14 of the 16 orders here (eight of the ten "exits", each after a margin preview
      except the currency pair; both position-crossing orders, each as ONE order of the whole
      quantity; the four openings). The other two - a protective stop, a resize - were
      refused before the opening policy and still are, word for word. With the change none of
      the 14 is sent: "opens refused while the login does not manage the account", in the
      server's sense of "open" - the state the owner was told of in the finding, and put
      again as question 5 of the plan's section 7.B. Nothing is reserved or previewed, and the
      reply says ``not_submitted``.
    * ``FLAT_BLIND``: the tree before sent ONE order - the close of the currency position, as
      an opening no gate values - and refused the rest for a gate input it could not read
      (after a margin preview). With the change none is sent and none is previewed; the
      refusal names the login.
    * A working order is cancelled in no state by either tree, except where both cancel it
      (``OWN``, ``BACK``: a close displaces its own owner's stop, as on any set-up service).

No difference that a sentence of the answer does not accept.
"""
import asyncio
import json
import os

import pytest
from ib_async._pb import AccountValue_pb2

import trader.trading.trading_runtime as trading_runtime
from ib3_harness import proto_frame
from limits_file_harness import (
    AAPL, AMD, EXITS, FLIPS, LOOSE, MSFT, NET_LIQUIDATION, OPENS, WORKING_AT_THE_BROKER, Broker, on_the_wire, said,
)
from trader.container import Container
from trader.trading.trading_runtime import Trader
from trader_connect_harness import PAPER_ACCOUNT, Stage

OWN = 'a reconnect onto the login that manages the account'
FLAT = 'a reconnect onto another login; the account reads flat'
FLAT_BLIND = 'a reconnect onto another login; flat, and no account value is delivered'
CACHED = 'a reconnect onto another login whose positions request is not answered'
BACK = 'another login, then a reconnect onto the login that manages the account'
STATES = (OWN, FLAT, FLAT_BLIND, CACHED, BACK)
ON_ANOTHER_LOGIN = (FLAT, FLAT_BLIND, CACHED)
ANOTHER_LOGIN = ('DF_ESTATE', 'DU_EAST', 'DU_WEST')
_ACCOUNT_VALUE = 6
SENTENCE = (f'the IB login of this session does not manage account {PAPER_ACCOUNT} (it manages '
            f'{", ".join(ANOTHER_LOGIN)}); new exposure is disabled until a session whose login manages it')
# Words by which a caller files a failed reply (trader/trading/submission_outcome.py).
FILING_WORDS = ('unknown', 'refus', 'reject', 'connection', 'timeout', 'timed out', 'margin', 'leverage',
                'risk gate', 'deferred')
ORDERS = {**{('exit', name): order.send for name, order in EXITS.items()},
          **{('flip', name): flip[0] for name, flip in FLIPS.items()},
          **{('open', name): order.send for name, order in OPENS.items()}}
_RECORDS: dict = {}

# ``CACHED``: what the server still classifies as an exit, by the positions an earlier
# connection read - name -> what reaches the broker (None: nothing). Measured on the tree
# before the change, and the same with it. Nothing is cancelled for any of them, on either
# tree: the working orders are those of the connection before, and this connection's own
# list of open orders was never read (its setup waits for the positions).
EXITS_BY_THE_CACHE = {
    'a plain close': ('MSFT', 'STK', 'SELL', 60.0, 'MKT'),
    'a partial close at a limit': ('MSFT', 'STK', 'SELL', 25.0, 'LMT'),
    'the cover of a short': ('AAPL', 'STK', 'BUY', 40.0, 'MKT'),
    'a partial cover at a limit': ('AAPL', 'STK', 'BUY', 10.0, 'LMT'),
    'a close beside the operator\'s own stop': ('AMD', 'STK', 'SELL', 140.0, 'MKT'),
    'the close of a forex position': ('EUR', 'CASH', 'SELL', 20000.0, 'MKT'),
    'a strategy\'s close beside its own stop': ('AMD', 'STK', 'SELL', 140.0, 'MKT'),
    'a protective stop under an unprotected long': ('MSFT', 'STK', 'SELL', 60.0, 'STP'),
    # 'DEFERRED: complete broker state unavailable', before and now: a resize wants a complete
    # read of the broker's state, and this connection has none.
    'a resize that trims a long': None,
    # Sent, before and now: the strategy's stop that holds it back on a set-up connection is
    # an order of the connection before, and this one has not listed its orders.
    'the operator\'s close behind a strategy\'s stop': ('AMD', 'STK', 'SELL', 140.0, 'MKT'),
}
# ``FLAT``: what the tree BEFORE the change sent for each exit of the table - as an opening,
# through the gates, with one margin preview (measured on it). None: it sent nothing.
SENT_BEFORE_WHEN_FLAT = {
    'a plain close': ('MSFT', 'STK', 'SELL', 60.0, 'MKT'),
    'a partial close at a limit': ('MSFT', 'STK', 'SELL', 25.0, 'LMT'),
    'the cover of a short': ('AAPL', 'STK', 'BUY', 40.0, 'MKT'),
    'a partial cover at a limit': ('AAPL', 'STK', 'BUY', 10.0, 'LMT'),
    'a close beside the operator\'s own stop': ('AMD', 'STK', 'SELL', 140.0, 'MKT'),
    'the close of a forex position': ('EUR', 'CASH', 'SELL', 20000.0, 'MKT'),
    'a strategy\'s close beside its own stop': ('AMD', 'STK', 'SELL', 140.0, 'MKT'),
    'a protective stop under an unprotected long': None,        # "not exit-class": refused, before and now
    'a resize that trims a long': None,                         # no position to resize, before and now
    'the operator\'s close behind a strategy\'s stop': ('AMD', 'STK', 'SELL', 140.0, 'MKT'),
}


class LoginBroker(Broker):
    """The harness's broker behind a login that can change between connections. On a login
    that does not manage the trader's account it answers a positions request with that login's
    first account's (the book, under that name: none of it is the trader's), and - unless
    ``blind`` - still delivers the trader's net liquidation, so that an opening's gates can
    pass: what IB delivers about an account a login does not manage was never measured, and
    the worst case for this change is the one in which the opening was sent."""

    blind = False

    def accept(self, ib, client_id: int) -> None:
        super().accept(ib, client_id)
        if PAPER_ACCOUNT not in self.managed and not self.blind:
            ib.client._onSocketHasData(proto_frame(_ACCOUNT_VALUE, AccountValue_pb2.AccountValue(
                key='NetLiquidation', value=NET_LIQUIDATION, currency='USD', accountName=PAPER_ACCOUNT)))


def _short_sleeps(stage: Stage) -> None:
    """trading_runtime's own long sleeps (the reconnect backoff, the delayed start-up
    reconcile) last 10 ms."""
    real_asyncio = asyncio

    class _Sleeps:
        def __getattr__(self, name):
            return getattr(real_asyncio, name)

        @staticmethod
        async def sleep(delay, result=None):
            return await real_asyncio.sleep(min(delay, 0.01), result)

    stage.monkeypatch.setattr(trading_runtime, 'asyncio', _Sleeps())


def _reconnect(stage: Stage, trader: Trader, managed, silent=()) -> None:
    """The peer closes the socket; the trader's own reconnect loop makes the next connection,
    onto a login that manages ``managed``; then one heartbeat."""
    gateway = stage.gateway
    gateway.managed, gateway.silent = tuple(managed), set(silent)
    connections, asked = gateway.connections, len(gateway.requests)
    trader.client.ib.client.conn.connection_lost(None)
    if silent:
        assert stage.settle(lambda: gateway.connections == connections + 1 and trader.client.ib.isConnected()
                            and 'positions' in gateway.requests[asked:], timeout=10.0), 'no reconnect'
    else:
        assert stage.settle(lambda: gateway.connections == connections + 1 and trader.client.ib.isConnected()
                            and trader._ib_setup_pending() is False
                            and not getattr(trader, '_reconnecting', False), timeout=10.0), 'no reconnect'
    stage.settle(timeout=0.1)
    trader._proposal_sweep_counter = 1          # the pulse's proposal sweep is not under test

    async def heartbeat():
        trader._log_pulse()

    stage.run(heartbeat())


def drive(tmp_path, kind: str, name: str, state: str) -> dict:
    """One order, on a service of its own brought into ``state``: what reached the broker."""
    stop_owner = EXITS[name].stop_owner if kind == 'exit' else 'manual'
    with pytest.MonkeyPatch.context() as patch:
        stage = Stage(tmp_path, patch)
        try:
            stage.write_config(max_open_orders=LOOSE)
            stage.gateway = broker = LoginBroker(stop_owner)
            broker.blind = state == FLAT_BLIND
            _short_sleeps(stage)
            stage.start_loop()
            trader = Container().resolve(Trader, simulation=False)
            trader.connect()
            assert stage.settle(lambda: trader.scheduler is not None), 'the first setup never finished'
            assert trader.book.get_open_order_count() == WORKING_AT_THE_BROKER
            stage.settle(timeout=0.1)
            if state == OWN:
                _reconnect(stage, trader, [PAPER_ACCOUNT])
            elif state == CACHED:
                _reconnect(stage, trader, ANOTHER_LOGIN, silent=('positions',))
            else:
                _reconnect(stage, trader, ANOTHER_LOGIN)
                if state == BACK:
                    _reconnect(stage, trader, [PAPER_ACCOUNT])
            assert trader.client.ib.isConnected()
            assert (PAPER_ACCOUNT in trader.client.ib.managedAccounts()) is (state in (OWN, BACK))
            held = sorted((position.contract.conId, float(position.position)) for position in trader.get_positions())
            api = stage.endpoint('RPCServer').arguments['instance']
            send = ORDERS[kind, name]

            async def hand_over():
                return await send(api)

            result = stage.run(hand_over())
            assert stage.unhandled == [], stage.unhandled
            answer = said(result)
            return {
                'orders': [[order['contract']['symbol'], order['contract']['secType'], order['order']['action'],
                            float(order['order']['totalQuantity']), order['order']['orderType']]
                           for order in map(on_the_wire, broker.placed)],
                'wire': [on_the_wire(request) for request in broker.placed],
                'cancelled': list(broker.cancelled), 'previews': len(broker.previews),
                'success': answer['success'], 'error': answer['error'], 'outcome': answer['outcome'],
                'not_submitted': getattr(result, 'not_submitted', None) is True,
                'held': held,
                'ib_account_managed': trader.status().get('ib_account_managed'),
            }
        finally:
            stage.close()


@pytest.fixture(scope='module')
def driven(tmp_path_factory):
    cache = {}

    def get(kind, name, state):
        key = (kind, name, state)
        if key not in cache:
            cache[key] = drive(tmp_path_factory.mktemp('service'), kind, name, state)
            _RECORDS[' | '.join(key)] = cache[key]
            path = os.environ.get('MMR_D29_EXITS_OUT')
            if path:
                with open(path, 'w') as out:
                    json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
        return cache[key]
    return get


def _sent(got) -> list:
    return [tuple(order) for order in got['orders']]


def _each(names, states):
    return [pytest.param(name, state, id=f'{name}; {state}') for state in states for name in names]


class TestTheStatesAreTheOnesTheChangeRefusesOrReportsIn:
    @pytest.mark.parametrize('state', STATES)
    def test_the_login_the_position_read_and_what_status_says(self, driven, state):
        got = driven('exit', 'a plain close', state)
        if state in (OWN, BACK, CACHED):
            assert (MSFT, 60.0) in got['held'] and (AAPL, -40.0) in got['held'] and (AMD, 140.0) in got['held']
        else:
            assert got['held'] == []                # no position is listed for the account
        assert got['ib_account_managed'] is (state in (OWN, BACK))


class TestOnTheLoginThatManagesTheAccountNothingChanged:
    @pytest.mark.parametrize('name, state', _each(EXITS, (OWN, BACK)))
    def test_every_exit_reaches_the_broker_as_on_a_service_that_never_reconnected(self, driven, name, state):
        """``EXITS[name].reaches`` / ``.displaces``: tests/test_limits_file_exit_safety.py."""
        order, got = EXITS[name], driven('exit', name, state)
        if order.reaches is None:                   # held behind another owner's stop, as before
            assert _sent(got) == [] and got['cancelled'] == []
            assert got['success'] is False and 'DEFERRED' in got['error']
        else:
            assert got['success'] is True, got['error']
            assert _sent(got) == [order.reaches] and got['cancelled'] == list(order.displaces)
        assert got['previews'] == 0 and 'login' not in got['error']

    @pytest.mark.parametrize('name, state', _each(FLIPS, (OWN, BACK)))
    def test_a_position_crossing_order_goes_out_whole(self, driven, name, state):
        got = driven('flip', name, state)
        assert _sent(got) == [FLIPS[name][1], FLIPS[name][2]] and got['success'] is True

    @pytest.mark.parametrize('name, state', _each(OPENS, (OWN, BACK)))
    def test_an_opening_is_sent(self, driven, name, state):
        """``BACK``: the same order one reconnect later, on the right login - placed."""
        got = driven('open', name, state)
        assert got['success'] is True, got['error']
        assert _sent(got) == [OPENS[name].reaches] and got['previews'] == 1

    @pytest.mark.parametrize('kind, name', sorted(ORDERS))
    def test_back_on_its_login_a_service_sends_what_one_that_never_left_it_sends(self, driven, kind, name):
        own, back = driven(kind, name, OWN), driven(kind, name, BACK)
        for part in ('wire', 'cancelled', 'previews', 'success', 'error', 'outcome'):
            assert back[part] == own[part], part


class TestAnExitTheServerCanClassifyIsNotHeldBack:
    """``CACHED``: the login does not manage the account, the finding stands, and the server
    still knows the positions - "exits not held back"."""

    @pytest.mark.parametrize('name', list(EXITS))
    def test_it_reaches_the_broker_as_before_the_change(self, driven, name):
        reaches = EXITS_BY_THE_CACHE[name]
        got = driven('exit', name, CACHED)
        assert _sent(got) == ([reaches] if reaches else []) and got['cancelled'] == []
        assert got['previews'] == 0 and SENTENCE not in got['error']
        if reaches is None:
            assert got['success'] is False and got['error'].startswith('DEFERRED: complete broker state unavailable')
        else:
            assert got['success'] is True, got['error']

    def test_the_table_has_every_kind_of_exit(self):
        reaches = [order for order in EXITS_BY_THE_CACHE.values() if order is not None]
        assert set(EXITS_BY_THE_CACHE) == set(EXITS) and len(reaches) == 9 and len(set(reaches)) == 7
        assert {order[4] for order in reaches} == {'MKT', 'LMT', 'STP'}
        assert {order[2] for order in reaches} == {'BUY', 'SELL'}

    @pytest.mark.parametrize('name', list(FLIPS))
    def test_the_reduction_of_a_position_crossing_order_is_sent_and_its_opening_remainder_is_not(self, driven, name):
        """Before the change the remainder was refused there too: the setup is owed."""
        got = driven('flip', name, CACHED)
        assert _sent(got) == [FLIPS[name][1]], 'the reduction, whole, once - and no remainder after it'
        assert got['cancelled'] == [] and got['previews'] == 0
        assert got['error'].startswith('PARTIAL: reduction SUBMITTED; opening REJECTED: ' + SENTENCE)

    @pytest.mark.parametrize('name', list(OPENS))
    def test_an_opening_is_refused_for_the_login(self, driven, name):
        """Before the change: refused as well - 'IB subscriptions are not set up ...'."""
        got = driven('open', name, CACHED)
        assert _sent(got) == [] and got['cancelled'] == [] and got['previews'] == 0
        assert got['success'] is False and got['not_submitted'] is True and SENTENCE in got['error']


class TestWhereTheAccountReadsFlatEveryOrderIsAnOpeningAndNoneIsSent:
    """``FLAT``, ``FLAT_BLIND``: the difference the answer accepts - "opens refused while the
    login does not manage the account", in the server's sense of "open"."""

    @pytest.mark.parametrize('kind, name, state', [
        pytest.param(kind, name, state, id=f'{kind}: {name}; {state}')
        for state in (FLAT, FLAT_BLIND) for kind, name in sorted(ORDERS)])
    def test_nothing_is_reserved_previewed_cancelled_or_sent(self, driven, kind, name, state):
        got = driven(kind, name, state)
        assert _sent(got) == [] and got['cancelled'] == [] and got['previews'] == 0
        assert got['success'] is False

    @pytest.mark.parametrize('kind, name, state', [
        pytest.param(kind, name, state, id=f'{kind}: {name}; {state}')
        for state in (FLAT, FLAT_BLIND) for kind, name in sorted(ORDERS)
        if (kind, name) not in {('exit', 'a protective stop under an unprotected long'),
                                ('exit', 'a resize that trims a long')}])
    def test_the_reply_says_why_and_that_nothing_was_sent(self, driven, kind, name, state):
        """(A protective stop and a resize are answered before the opening policy, as before:
        'not exit-class', no position to resize.)"""
        got = driven(kind, name, state)
        assert SENTENCE in got['error'] and got['not_submitted'] is True
        assert 'UNKNOWN:' not in got['error'] and 'DEFERRED:' not in got['error']
        assert not [word for word in FILING_WORDS if word in SENTENCE.lower()]

    @pytest.mark.parametrize('name', ['a protective stop under an unprotected long', 'a resize that trims a long'])
    def test_a_protective_stop_and_a_resize_are_answered_as_before(self, driven, name):
        for state in (FLAT, FLAT_BLIND):
            got = driven('exit', name, state)
            assert _sent(got) == [] and got['success'] is False and SENTENCE not in got['error']

    def test_the_table_of_what_the_tree_before_sent_is_about_these_orders(self):
        """The record of the difference: on the tree before the change, ``FLAT`` sent these
        (each as an opening); with it, none (the test above)."""
        assert set(SENT_BEFORE_WHEN_FLAT) == set(EXITS)
        assert sum(1 for sent in SENT_BEFORE_WHEN_FLAT.values() if sent is not None) == 8
