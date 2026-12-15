"""An exit asked while a connection's setup is owed, or while the link is being re-made for it.

Owner decision 17a: "Retry, never exit: force the reconnect path with one ERROR; opens refused,
exits served until setup completes". The unit that built it (BUG-69: a setup that does not
complete is run again, and no opening until one has) refused two exits FOR GOOD that the tree
before it had placed. Both were found by the end-to-end execution model; this file reproduces
them with the suite's own stack (tests/limits_file_harness.py: the real Container, Trader.connect(),
the RPC handler, the order path, ib_async, and a broker read at the wire) and is the
differential of exits for the repair - the same orders, in the same states, on the tree before
that unit, on the tree with it, and on the tree with the repair.

THE STATES

    ``NO_POSITIONS``    the service starts and the first setup's positions request is never
                        answered. The setup failed once, the reconnect path was forced, and the
                        setup's request waits again on a second connection that is UP. No read
                        of the account's positions exists: the process takes the account for
                        flat and a close for an opening.
    ``RERUN_DOWN``      the service starts and the first setup's open-orders request is never
                        answered (the positions were read). The setup failed, and the service
                        has closed its own socket to run it again: for the seconds of that
                        reconnection (held here, at the backoff before the first attempt) the
                        link is down by the service's own doing.
    ``RECONNECT_NO_POSITIONS``  a clean start; the socket drops; on the new connection the
                        setup's positions request waits. The positions an earlier connection
                        read are still held, so a close is known for an exit; an instrument
                        they do not list cannot be told from one opened meanwhile.
    ``DOWN_FOR_ANOTHER_REASON``  a clean start; the socket drops and the gateway refuses the
                        first reconnect attempt. The link is down, a setup is owed on the new
                        IB object - and it is the gateway's doing, not a setup being run again.
    ``RERUN_THEN_DOWN_FOR_ANOTHER_REASON``  RERUN_DOWN, then the broker answers and a setup
                        completes; THEN the socket drops and the gateway refuses the reconnect.
                        The process has once forced a re-run; this outage is not one.

EVERY ORDER is asked under an intent id, in the state; then the broker answers again, a setup
completes, and THE SAME INTENT is asked again.

WHAT WAS MEASURED on the three trees (``MMR_D07B_EXITS_OUT=<path>`` writes every record as
JSON; 2026-12-15), as (symbol, action, quantity, order type):

    * the tree before the unit (``BEFORE``): in NO_POSITIONS every one of these exits was taken
      for an opening, judged by the opening gates of a half-wired process and SENT (one margin
      preview; the position-crossing order as ONE order of the whole quantity). In RERUN_DOWN
      nothing forced a reconnect, the socket stayed up, and every exit was sent at once.
    * the tree with the unit: nothing is sent at the first ask in either state (NO_POSITIONS:
      'IB subscriptions are not set up on this connection ...; new exposure is disabled';
      RERUN_DOWN: the hand-over fails, 'Not connected'), the order journal keeps the intent
      REJECTED, and the same intent asked again after a setup has completed is answered with
      the stored refusal. Nothing is ever sent: the exit is refused for good.
    * the tree with the repair: the first answer is the same, word for word, and says that
      nothing was sent; the journal keeps the intent REJECTED, as with the unit - so what the
      trader STATES about the claim (``execution_snapshot``: ``intent_claim``, ``retry_safe``,
      ``never_sent``) is what it stated - and the process REMEMBERS the intent as refused
      while a setup was owed; asked again after a setup has completed, a remembered request
      that is an exit by its direction is claimed again and PLACED - as a set-up service
      places it (``AFTER``: no margin preview, a working stop of the same owner displaced, a
      position-crossing order as its reduction and its remainder).

THE DIFFERENCES between the tree before the unit and the repair, each with its sentence:

    * an exit is placed on the repeat of its intent, not at the first ask - "opens refused,
      exits served until setup completes": where the process cannot tell the two apart
      (NO_POSITIONS) or has no link (RERUN_DOWN) the order is refused, nothing is sent, and the
      refusal is not kept for good;
    * in NO_POSITIONS it is then placed as an EXIT and not as an opening (no margin preview;
      the operator's or the strategy's own stop is displaced, as by any close): the setup has
      read the positions by then;
    * an OPENING stays refused in both states, at the first ask and at every repeat, before
      and after the setup (the unit's own rule, unchanged): its repeat is the stored refusal.
      In NO_POSITIONS, where no order can be told from an exit, it is remembered like every
      other - and that changes nothing for it: it is not an exit when it is repeated.

NOT CHANGED, and pinned at the end: an exit refused while the link is down for any other reason
is not remembered and its repeat is the stored refusal (an older finding, and not this
repair's) - also in a process that has once forced a re-run; an intent that reserved a broker
order is never remembered, and a row that lists one is never claimed again; and an intent the
in-memory journal holds (a claim or a reservation that could not be written durably) is
answered as it was.

NOT REPAIRED: the memory is the process's. After a restart of trader_service the row replays
its refusal, as with the unit alone. (A mark in the journal is a new write of that store, and
every write of it is part of the two-connections specification under tests/invariants/.)
"""
import asyncio
import json
import os
import sqlite3

import pytest
from ib_async import IB

import trader.listeners.ibreactive as ibreactive
import trader.trading.trading_runtime as trading_runtime
from limits_file_harness import (
    AAPL, AMD, COVER_ORDER_ID, EUR, LOOSE, MSFT, NVDA, STOP_ORDER_ID, WORKING_AT_THE_BROKER, Broker, instrument,
    on_the_wire, said,
)
from trader.common.ib_compat import OrderNotSent
from trader.container import Container
from trader.data.server_order_journal import EmergencyOrderJournal, ServerOrderJournal
from trader.trading.executioner import ORDER_NOT_SENT
from trader.trading.trading_runtime import Trader
from trader_connect_harness import Stage

NO_POSITIONS = 'the setup is owed on a connection that is up; no positions were read'
RERUN_DOWN = 'the link is down while the service reconnects to run its setup again'
RECONNECT_NO_POSITIONS = 'a reconnect whose setup waits for the positions'
DOWN_FOR_ANOTHER_REASON = 'the link is down because the gateway refuses the reconnect'
RERUN_THEN_DOWN_FOR_ANOTHER_REASON = 'a forced re-run completed; then the gateway refuses a reconnect'
WINDOWS = (NO_POSITIONS, RERUN_DOWN)
FIRST_BOUND_S, HELD_S = 0.3, 300.0
INTENT = 'a-request-asked-while-a-setup-is-owed'
SETUP_OWED = 'IB subscriptions are not set up on this connection (setup pending or being retried); new exposure is disabled'
NOT_CONNECTED = "inner_exception:\n    <class 'ConnectionError'>: Not connected"
_RECORDS: dict = {}


def _simple(con_id, action, quantity, limit=None):
    return lambda api, intent: api.place_order_simple(
        instrument(con_id), action, None, quantity, limit, market_order=limit is None, client_intent_id=intent)


def _approved(con_id, action, quantity, owner='proposal'):
    return lambda api, intent: api.place_expressive_order(
        instrument(con_id), action, quantity, {'order_type': 'MARKET'}, algo_name=owner, client_intent_id=intent)


def _amount(con_id, action, amount):
    return lambda api, intent: api.place_order_simple(
        instrument(con_id), action, amount, None, None, market_order=True, client_intent_id=intent)


# name -> (the owner of the AMD stop working at the broker, the request).
EXITS = {
    'a plain close': ('manual', _simple(MSFT, 'SELL', 60)),
    'a partial close': ('manual', _simple(MSFT, 'SELL', 25)),
    'the cover of a short': ('manual', _simple(AAPL, 'BUY', 40)),
    'a close beside the operator\'s own stop': ('manual', _simple(AMD, 'SELL', 140)),
    'a strategy\'s close beside its own stop': ('orb_amd', _approved(AMD, 'SELL', 140, 'orb_amd')),
    'a close through the approve path': ('manual', _approved(MSFT, 'SELL', 60)),
    'the close of a forex position': ('manual', _simple(EUR, 'SELL', 20000)),
    'a sell through a long': ('manual', _simple(MSFT, 'SELL', 100, 401.0)),      # its reduction is the exit
    'an amount-sized sell of a long': ('manual', _amount(MSFT, 'SELL', 6600.0)),         # no quantity is stated
    'an amount-sized buy covering a short': ('manual', _amount(AAPL, 'BUY', 5300.0)),
}
SIZED_BY_AMOUNT = {name for name in EXITS if 'amount' in name}
OPENS = {
    'a new long at a limit': ('manual', _simple(NVDA, 'BUY', 5, 181.6)),
    'an approved opening at the market': ('manual', _approved(NVDA, 'BUY', 5)),
}
ORDERS = {**EXITS, **OPENS}
DIRECT = {name for name in ORDERS if 'approve' not in name and 'strategy' not in name}       # mmr buy / sell / close

# BEFORE: what the tree before the unit sent at the FIRST ask (measured on it). NO_POSITIONS:
# as an opening, whole. RERUN_DOWN: at once, on a socket that stayed up - the reduction and the
# opening remainder of the position-crossing order both.
BEFORE = {
    NO_POSITIONS: {
        'a plain close': [('MSFT', 'SELL', 60.0, 'MKT')],
        'a partial close': [('MSFT', 'SELL', 25.0, 'MKT')],
        'the cover of a short': [('AAPL', 'BUY', 40.0, 'MKT')],
        'a close beside the operator\'s own stop': [('AMD', 'SELL', 140.0, 'MKT')],
        'a strategy\'s close beside its own stop': [('AMD', 'SELL', 140.0, 'MKT')],
        'a close through the approve path': [('MSFT', 'SELL', 60.0, 'MKT')],
        'the close of a forex position': [('EUR', 'SELL', 20000.0, 'MKT')],
        'a sell through a long': [('MSFT', 'SELL', 100.0, 'LMT')],
        'an amount-sized sell of a long': [('MSFT', 'SELL', 16.0, 'MKT')],
        'an amount-sized buy covering a short': [('AAPL', 'BUY', 15.0, 'MKT')],
    },
    RERUN_DOWN: {
        'a plain close': [('MSFT', 'SELL', 60.0, 'MKT')],
        'a partial close': [('MSFT', 'SELL', 25.0, 'MKT')],
        'the cover of a short': [('AAPL', 'BUY', 40.0, 'MKT')],
        'a close beside the operator\'s own stop': [('AMD', 'SELL', 140.0, 'MKT')],
        'a strategy\'s close beside its own stop': [('AMD', 'SELL', 140.0, 'MKT')],
        'a close through the approve path': [('MSFT', 'SELL', 60.0, 'MKT')],
        'the close of a forex position': [('EUR', 'SELL', 20000.0, 'MKT')],
        'a sell through a long': [('MSFT', 'SELL', 60.0, 'LMT'), ('MSFT', 'SELL', 40.0, 'LMT')],
        'an amount-sized sell of a long': [('MSFT', 'SELL', 16.0, 'MKT')],
        'an amount-sized buy covering a short': [('AAPL', 'BUY', 15.0, 'MKT')],
    },
}
# AFTER: what the repeat of the intent places once a setup has completed - (the orders, the
# working orders cancelled to make room). It is what a set-up service places for the same
# request (tests/test_limits_file_exit_safety.py), in either state.
AFTER = {
    'a plain close': ([('MSFT', 'SELL', 60.0, 'MKT')], []),
    'a partial close': ([('MSFT', 'SELL', 25.0, 'MKT')], []),
    'the cover of a short': ([('AAPL', 'BUY', 40.0, 'MKT')], [COVER_ORDER_ID]),
    'a close beside the operator\'s own stop': ([('AMD', 'SELL', 140.0, 'MKT')], [STOP_ORDER_ID]),
    'a strategy\'s close beside its own stop': ([('AMD', 'SELL', 140.0, 'MKT')], [STOP_ORDER_ID]),
    'a close through the approve path': ([('MSFT', 'SELL', 60.0, 'MKT')], []),
    'the close of a forex position': ([('EUR', 'SELL', 20000.0, 'MKT')], []),
    'a sell through a long': ([('MSFT', 'SELL', 60.0, 'LMT'), ('MSFT', 'SELL', 40.0, 'LMT')], []),
    'an amount-sized sell of a long': ([('MSFT', 'SELL', 16.0, 'MKT')], []),
    'an amount-sized buy covering a short': ([('AAPL', 'BUY', 15.0, 'MKT')], []),
}
# What the trader STATES about a refused intent that reserved nothing (execution_snapshot), on
# the tree with the unit and on this one: the claim ended REJECTED, it is proof that nothing
# was sent, and it is not a RETRYABLE claim. The AutoExecutor resolves a lost reply by it.
STATED_AS_WITH_THE_UNIT = {'intent_claim': {'status': 'REJECTED', 'reserved_orders': 0},
                           'retry_safe': False, 'never_sent': True}


class _Bounds:
    """How long MMR waits for its own positions and open-orders requests: ``seconds`` (the
    production value is 30 s). After the FIRST request that is given up on, every later one
    waits ``HELD_S`` - longer than a test - so the state after the failure holds still."""

    def __init__(self, stage: Stage):
        self.seconds, self.given_up = 30.0, []
        real, bounds = ibreactive.single_flight, self

        async def bounded(ib, key, call, timeout=10.0):
            try:
                return await real(ib, key, call, min(timeout, bounds.seconds))
            except TimeoutError:
                bounds.given_up.append(key)
                bounds.seconds = HELD_S
                raise

        stage.monkeypatch.setattr(ibreactive, 'single_flight', bounded)
        stage.monkeypatch.setattr(trading_runtime, 'single_flight', bounded)


class _Backoff:
    """trading_runtime's own long sleeps (the reconnect backoff, the delayed start-up
    reconcile) wait until ``released`` is set; its short ones last 10 ms. ``hold`` decides:
    while it is False nothing waits."""

    def __init__(self, stage: Stage):
        self.released, self.hold, self.waiting = asyncio.Event(), False, 0
        real_asyncio, backoff = asyncio, self

        class _Sleeps:
            def __getattr__(self, name):
                return getattr(real_asyncio, name)

            @staticmethod
            async def sleep(delay, result=None):
                if delay < 1.0 or not backoff.hold or backoff.released.is_set():
                    return await real_asyncio.sleep(min(delay, 0.01), result)
                backoff.waiting += 1
                try:
                    await backoff.released.wait()
                finally:
                    backoff.waiting -= 1
                return result

        stage.monkeypatch.setattr(trading_runtime, 'asyncio', _Sleeps())


def _pending(trader: Trader):
    """Whether the connection's setup is owed - None on a tree that has no such notion."""
    owed = getattr(trader, '_ib_setup_pending', None)
    return owed() if callable(owed) else None


def _started_clean(stage: Stage, trader: Trader) -> None:
    trader.connect()
    assert stage.settle(lambda: trader.scheduler is not None
                        and trader.book.get_open_order_count() == WORKING_AT_THE_BROKER)
    stage.settle(timeout=0.2)                    # the start-up reconciliation (10 ms after the setup) has run


def _enter(stage: Stage, trader: Trader, bounds: _Bounds, backoff: _Backoff, state: str) -> None:
    gateway = stage.gateway
    if state == NO_POSITIONS:
        gateway.silent, bounds.seconds = {'positions'}, FIRST_BOUND_S
        trader.connect()
        assert stage.settle(lambda: bounds.given_up, timeout=10.0), 'the first setup never gave up on its request'
        # Before the unit nothing more happens, ever. With it: a second connection, and the
        # setup's request made again on it (and held).
        stage.settle(lambda: gateway.connections == 2 and gateway.requests.count('positions') >= 2
                     and trader.client.ib.isConnected(), timeout=1.0)
    elif state == RERUN_DOWN:
        gateway.silent, bounds.seconds, backoff.hold = {'openOrders'}, FIRST_BOUND_S, True
        trader.connect()
        assert stage.settle(lambda: bounds.given_up, timeout=10.0), 'the first setup never gave up on its request'
        # Before the unit the socket stays up, for good. With it: the service closes it and
        # waits out its backoff before the first reconnect attempt (held).
        stage.settle(lambda: backoff.waiting > 0 and not trader.client.ib.isConnected(), timeout=1.0)
    elif state == RECONNECT_NO_POSITIONS:
        _started_clean(stage, trader)
        bounds.seconds, asked = HELD_S, len(gateway.requests)
        gateway.silent = {'positions'}
        trader.client.ib.client.conn.connection_lost(None)                  # the peer closes the socket
        assert stage.settle(lambda: gateway.connections == 2 and 'positions' in gateway.requests[asked:]
                            and trader.client.ib.isConnected(), timeout=10.0)
    else:
        assert state in (DOWN_FOR_ANOTHER_REASON, RERUN_THEN_DOWN_FOR_ANOTHER_REASON), state
        if state == DOWN_FOR_ANOTHER_REASON:
            _started_clean(stage, trader)
        else:
            _enter(stage, trader, bounds, backoff, RERUN_DOWN)
            assert _let_a_setup_complete(stage, trader, bounds, backoff), 'the forced re-run never completed'
            backoff.released.clear()
        backoff.hold, refused, connect_async = True, [], IB.connectAsync

        async def refusing(ib, *args, **kwargs):
            if not refused:                       # the gateway is not there for the first attempt
                refused.append(ib)
                backoff.released.clear()          # ... and the backoff before the second is held
                raise ConnectionRefusedError('the gateway is not listening')
            return await connect_async(ib, *args, **kwargs)

        stage.monkeypatch.setattr(IB, 'connectAsync', refusing)
        trader.client.ib.client.conn.connection_lost(None)
        assert stage.settle(lambda: backoff.waiting > 0, timeout=10.0)
        backoff.released.set()                   # the first attempt goes, and is refused
        assert stage.settle(lambda: refused and backoff.waiting > 0, timeout=10.0)


def _let_a_setup_complete(stage: Stage, trader: Trader, bounds: _Bounds, backoff: _Backoff) -> bool:
    """The broker answers again - the request that is waiting, too - and the backoff runs out."""
    gateway, ib = stage.gateway, trader.client.ib
    waiting = gateway.silent
    gateway.silent, bounds.seconds = set(), 30.0
    backoff.released.set()

    async def answer_what_is_waiting():
        if ib.isConnected():
            for name in waiting:
                for reply in gateway._replies(name, b''):
                    ib.client._onSocketHasData(reply)

    stage.run(answer_what_is_waiting())
    done = stage.settle(lambda: trader.client.ib.isConnected() and trader.scheduler is not None
                        and _pending(trader) is False and not getattr(trader, '_reconnecting', False)
                        and trader.book.get_open_order_count() >= WORKING_AT_THE_BROKER, timeout=5.0)
    stage.settle(timeout=0.2)                    # the start-up reconciliation has run
    return bool(done)


def drive(tmp_path, name: str, state: str, *, repeat_while_owed: bool = False, lose_the_receipt: bool = False,
          no_durable_reservation: bool = False, no_durable_claim: bool = False,
          an_order_listed_meanwhile: bool = False) -> dict:
    """One request, under one intent id, in one state, through a service of its own; then
    the same intent again after a setup has completed. What reached the broker each time."""
    stop_owner, send = ORDERS[name]
    with pytest.MonkeyPatch.context() as patch:
        stage = Stage(tmp_path, patch)
        try:
            stage.write_config(max_open_orders=LOOSE)
            stage.gateway = Broker(stop_owner)
            broker = stage.gateway
            bounds = _Bounds(stage)
            stage.start_loop()
            backoff = _Backoff(stage)
            trader = Container().resolve(Trader, simulation=False)
            _enter(stage, trader, bounds, backoff, state)
            api = stage.endpoint('RPCServer').arguments['instance']
            if lose_the_receipt:
                async def no_receipt(contract, order):
                    raise RuntimeError('the hand-over to the broker did not return')
                patch.setattr(trader.client, 'subscribe_place_order', no_receipt)
            if no_durable_reservation:
                # The exit's reservation cannot be written durably (it is made in memory), and
                # ib_async then refuses the hand-over on a socket that is not connected: the
                # one failure of a send that provably sent nothing, after which the
                # reservation is released (ib_compat.OrderNotSent).
                def locked(self, *args, **kwargs):
                    raise sqlite3.OperationalError('database is locked')

                async def not_sent(contract, order):
                    raise OrderNotSent('Not connected')
                patch.setattr(ServerOrderJournal, 'reserve_order', locked)
                patch.setattr(trader.client, 'subscribe_place_order', not_sent)
            outage = {'on': no_durable_claim}
            if no_durable_claim:
                # The journal cannot be written at all while the request is asked: the exit is
                # claimed in memory, and its hand-over is refused on a socket that is not
                # connected. Both end with the first ask.
                durable_claim, hand_over_of_the_client = ServerOrderJournal.claim, trader.client.subscribe_place_order

                def claim(self, *args, **kwargs):
                    if outage['on']:
                        raise sqlite3.OperationalError('database is locked')
                    return durable_claim(self, *args, **kwargs)

                async def refused_while_the_outage_lasts(contract, order):
                    if outage['on']:
                        raise OrderNotSent('Not connected')
                    return await hand_over_of_the_client(contract, order)
                patch.setattr(ServerOrderJournal, 'claim', claim)
                patch.setattr(trader.client, 'subscribe_place_order', refused_while_the_outage_lasts)
            asked = {'connected': bool(trader.client.ib.isConnected()), 'connections': broker.connections,
                     'setup_owed': _pending(trader)}
            taken = {'placed': 0, 'cancelled': 0, 'previews': 0}

            def ask(statement: bool = True) -> dict:
                async def hand_over():
                    return await send(api, INTENT)

                result = stage.run(hand_over())
                answer = said(result)
                row = trader.server_order_journal().get(INTENT)
                in_memory = (getattr(trader, '_emergency_order_journal', None) or EmergencyOrderJournal()).get(INTENT)
                stated = None
                if statement:
                    # What the trader states about the claim. (Not asked between two asks made
                    # while the setup is owed: a second snapshot joins the setup's own request,
                    # which this file holds for longer than a test.)
                    try:
                        snapshot = stage.run(api.execution_snapshot(intent_id=INTENT))
                        stated = {key: snapshot.get(key) for key in ('intent_claim', 'retry_safe', 'never_sent')}
                    except Exception as ex:
                        stated = {'raised': f'{type(ex).__name__}: {ex}'}
                record = {
                    'orders': [(order['contract']['symbol'], order['order']['action'],
                                float(order['order']['totalQuantity']), order['order']['orderType'])
                               for order in map(on_the_wire, broker.placed[taken['placed']:])],
                    'cancelled': list(broker.cancelled[taken['cancelled']:]),
                    'previews': len(broker.previews) - taken['previews'],
                    'success': answer['success'], 'error': answer['error'],
                    'full_error': str(getattr(result, 'error', '') or ''),
                    'not_submitted': getattr(result, 'not_submitted', None),
                    'journal': row and row['status'], 'reserved': row and len(row['orders']),
                    # (what the process remembers as refused while a setup was owed)
                    'remembered': INTENT in (getattr(trader, '_setup_owed_refusals', None) or {}), 'stated': stated,
                    'in_memory': in_memory and (in_memory['status'], len(in_memory['orders'])),
                }
                taken.update(placed=len(broker.placed), cancelled=len(broker.cancelled), previews=len(broker.previews))
                return record

            got = {'asked': asked, 'first': ask(statement=not repeat_while_owed)}
            outage['on'] = False
            if an_order_listed_meanwhile:
                # Hand-made: the row comes to list a broker order while it is still REJECTED.
                journal = trader.server_order_journal()
                journal.reserve_order(INTENT, 990001, 7)
                journal.finish(INTENT, 'REJECTED', SETUP_OWED)
            if repeat_while_owed:
                got['again_while_owed'] = ask(statement=False)
            got['setup_completed'] = _let_a_setup_complete(stage, trader, bounds, backoff)
            got['connections'] = broker.connections
            got['repeat'] = ask()
            got['unretrieved'] = len(stage.unhandled)
            return got
        finally:
            stage.close()


@pytest.fixture(scope='module')
def driven(tmp_path_factory):
    cache = {}

    def get(name, state, **how):
        key = (name, state, *sorted(option for option, wanted in how.items() if wanted))
        if key not in cache:
            cache[key] = drive(tmp_path_factory.mktemp('service'), name, state, **how)
            _RECORDS[' | '.join(key)] = cache[key]
            path = os.environ.get('MMR_D07B_EXITS_OUT')
            if path:
                with open(path, 'w') as out:
                    json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
        return cache[key]
    return get


def _each(names, states=WINDOWS):
    return [pytest.param(name, state, id=f'{name}; {state}') for state in states for name in names]


class TestTheStatesAreTheTwoInWhichTheUnitRefusedAnExitForGood:
    def test_the_setup_is_owed_on_a_second_connection_that_is_up(self, driven):
        got = driven('a plain close', NO_POSITIONS)
        assert got['asked'] == {'connected': True, 'connections': 2, 'setup_owed': True}

    def test_the_link_is_down_by_the_services_own_doing_before_any_second_connection(self, driven):
        got = driven('a plain close', RERUN_DOWN)
        assert got['asked'] == {'connected': False, 'connections': 1, 'setup_owed': True}

    @pytest.mark.parametrize('state', WINDOWS)
    def test_a_setup_completes_on_the_second_connection_once_the_broker_answers(self, driven, state):
        got = driven('a plain close', state)
        assert got['setup_completed'] is True and got['connections'] == 2 and got['unretrieved'] == 0


class TestTheFirstAnswerIsWhatItWasAndSaysThatNothingWasSent:
    """Nothing about the first ask changes: not what reaches the broker (nothing), not a word
    of the reply, not the journal row's status, not what the trader states about the claim."""

    @pytest.mark.parametrize('name, state', _each(ORDERS))
    def test_nothing_reaches_the_broker_and_the_reply_says_so(self, driven, name, state):
        first = driven(name, state)['first']
        assert first['orders'] == [] and first['cancelled'] == [] and first['previews'] == 0
        assert first['success'] is False and first['not_submitted'] is True
        assert first['reserved'] == 0

    @pytest.mark.parametrize('name', list(ORDERS))
    def test_with_no_positions_read_the_refusal_is_the_opening_policys(self, driven, name):
        first = driven(name, NO_POSITIONS)['first']
        prefix = 'REJECTED: intent <intent>: '.replace('<intent>', INTENT) if name in DIRECT else ''
        assert first['error'] == prefix + SETUP_OWED

    @pytest.mark.parametrize('name', [name for name in EXITS if name not in SIZED_BY_AMOUNT])
    def test_with_the_link_down_the_hand_over_fails_not_connected(self, driven, name):
        first = driven(name, RERUN_DOWN)['first']
        prefix = 'REJECTED: intent <intent>: '.replace('<intent>', INTENT) if name in DIRECT else ''
        assert first['error'] == prefix + 'place_order()' and first['full_error'].endswith(NOT_CONNECTED)

    @pytest.mark.parametrize('name', sorted(SIZED_BY_AMOUNT))
    def test_with_the_link_down_an_amount_cannot_be_sized(self, driven, name):
        first = driven(name, RERUN_DOWN)['first']
        symbol = AFTER[name][0][0][0]
        assert first['error'] == (f'REJECTED: intent {INTENT}: Cannot size {symbol} from an amount: '
                                  'no market data (Not connected)')

    @pytest.mark.parametrize('name, state', _each(ORDERS))
    def test_the_row_is_rejected_and_the_trader_states_the_claim_as_it_did_with_the_unit(self, driven, name, state):
        """THE PIN of the review. What the AutoExecutor reads to resolve a lost reply
        (``execution_snapshot``) is the claim's status: REJECTED with no order is "never sent";
        RETRYABLE is "unproven" for an opening, and a holding's exits then wait behind an add
        that was refused. The first version of this repair kept these rows RETRYABLE."""
        first = driven(name, state)['first']
        assert (first['journal'], first['reserved']) == ('REJECTED', 0)
        assert first['stated'] == STATED_AS_WITH_THE_UNIT


class TestTheRefusalOfAnExitIsNotKeptForGood:
    @pytest.mark.parametrize('name, state', _each(EXITS))
    def test_the_process_remembers_the_refusal_as_made_while_a_setup_was_owed(self, driven, name, state):
        assert driven(name, state)['first']['remembered'] is True

    @pytest.mark.parametrize('name, state', _each(EXITS))
    def test_the_same_intent_asked_again_after_a_setup_has_completed_is_placed(self, driven, name, state):
        """THE PIN. With the unit alone: nothing, and the stored refusal again - for ever."""
        got = driven(name, state)
        orders, displaced = AFTER[name]
        repeat = got['repeat']
        assert got['setup_completed'] is True
        assert repeat['orders'] == orders and repeat['cancelled'] == displaced
        assert repeat['success'] is True, repeat['error']
        assert repeat['journal'] == 'SUBMITTED' and repeat['reserved'] == len(orders)
        assert repeat['remembered'] is False, 'the memory is spent by the claim that used it'

    @pytest.mark.parametrize('name, state', _each([name for name in EXITS if name != 'a sell through a long']))
    def test_it_is_placed_as_an_exit_with_no_margin_preview(self, driven, name, state):
        assert driven(name, state)['repeat']['previews'] == 0

    @pytest.mark.parametrize('state', WINDOWS)
    def test_a_position_crossing_order_is_placed_as_its_reduction_and_its_gated_remainder(self, driven, state):
        repeat = driven('a sell through a long', state)['repeat']
        assert repeat['orders'] == [('MSFT', 'SELL', 60.0, 'LMT'), ('MSFT', 'SELL', 40.0, 'LMT')]
        assert repeat['previews'] == 1, 'the remainder is an opening: one margin preview, for it'

    def test_asked_again_while_the_positions_are_still_not_read_it_is_the_stored_refusal(self, driven):
        """It cannot be told from an opening yet: nothing is claimed, nothing is sent, and it
        stays remembered - the repeat after the setup is still placed."""
        got = driven('a plain close', NO_POSITIONS, repeat_while_owed=True)
        again = got['again_while_owed']
        assert again['orders'] == [] and again['previews'] == 0 and again['success'] is False
        assert again['error'] == SETUP_OWED and again['not_submitted'] is True
        assert (again['journal'], again['remembered']) == ('REJECTED', True)
        assert got['repeat']['orders'] == [('MSFT', 'SELL', 60.0, 'MKT')] and got['repeat']['success'] is True

    def test_asked_again_while_the_link_is_still_down_it_is_judged_again_and_remembered_again(self, driven):
        """The positions were read: it is known for an exit, claimed again, and the hand-over
        fails again. Nothing is sent, and the refusal is remembered again."""
        got = driven('a plain close', RERUN_DOWN, repeat_while_owed=True)
        again = got['again_while_owed']
        assert again['orders'] == [] and again['success'] is False and again['not_submitted'] is True
        assert again['error'] == f'REJECTED: intent {INTENT}: place_order()'
        assert (again['journal'], again['remembered']) == ('REJECTED', True)
        assert got['repeat']['orders'] == [('MSFT', 'SELL', 60.0, 'MKT')] and got['repeat']['success'] is True


class TestEveryExitTheTreeBeforeTheUnitPlacedIsPlaced:
    """The acceptance of the repair: what the tree before the unit sent at the first ask is,
    share for share, what the repeat of the intent sends on this one."""

    @pytest.mark.parametrize('name, state', _each(EXITS))
    def test_the_same_instrument_side_and_quantity(self, driven, name, state):
        def total(orders):
            return {(symbol, action): sum(quantity for s, a, quantity, _ in orders if (s, a) == (symbol, action))
                    for symbol, action, _, _ in orders}

        assert total(driven(name, state)['repeat']['orders']) == total(BEFORE[state][name])

    def test_the_table_has_every_kind_of_exit_the_differential_asks_for(self):
        """A plain close, a partial close, an exit beside a working stop, the reduction half
        of a position-crossing order, a strategy's close - and a cover, the approve path,
        forex, and the two that state an amount and no quantity."""
        assert set(BEFORE[NO_POSITIONS]) == set(BEFORE[RERUN_DOWN]) == set(AFTER) == set(EXITS)
        assert len({tuple(orders) for orders, _ in AFTER.values()}) == 8
        assert {action for orders, _ in AFTER.values() for _, action, _, _ in orders} == {'BUY', 'SELL'}
        assert len(SIZED_BY_AMOUNT) == 2


class TestAnOpeningStaysRefused:
    @pytest.mark.parametrize('name, state', _each(OPENS))
    def test_at_the_first_ask_by_the_opening_policy(self, driven, name, state):
        first = driven(name, state)['first']
        assert first['orders'] == [] and first['previews'] == 0 and first['success'] is False
        assert first['error'].endswith(SETUP_OWED)

    @pytest.mark.parametrize('name, state', _each(OPENS))
    def test_and_for_good_its_repeat_after_a_setup_has_completed_is_the_stored_refusal(self, driven, name, state):
        """As with the unit alone, in both states. With no positions read it is remembered
        like every other (no order can be told from an exit there) and that changes nothing:
        it is not an exit when it is repeated."""
        got = driven(name, state)
        assert got['setup_completed'] is True
        assert got['first']['remembered'] is (state == NO_POSITIONS)
        repeat = got['repeat']
        assert repeat['orders'] == [] and repeat['previews'] == 0 and repeat['success'] is False
        assert repeat['error'] == SETUP_OWED and repeat['journal'] == 'REJECTED'
        assert repeat['stated'] == STATED_AS_WITH_THE_UNIT

    @pytest.mark.parametrize('name', list(OPENS))
    def test_with_no_positions_read_it_is_refused_again_for_as_long_as_the_setup_is_owed(self, driven, name):
        got = driven(name, NO_POSITIONS, repeat_while_owed=True)
        again = got['again_while_owed']
        assert again['orders'] == [] and again['previews'] == 0 and again['success'] is False
        assert again['error'] == SETUP_OWED


class TestAReconnectWhoseSetupWaitsForThePositions:
    """The positions an earlier connection read are held, so a close is an exit and is placed
    at once, as on every tree. What they do not list cannot be told from a position opened
    while the link was down."""

    def test_a_close_of_what_the_earlier_connection_read_is_placed_at_once(self, driven):
        got = driven('a plain close', RECONNECT_NO_POSITIONS)
        assert got['asked'] == {'connected': True, 'connections': 2, 'setup_owed': True}
        first = got['first']
        assert first['orders'] == [('MSFT', 'SELL', 60.0, 'MKT')] and first['success'] is True
        assert first['previews'] == 0 and first['journal'] == 'SUBMITTED' and first['remembered'] is False

    def test_an_opening_is_refused_stated_as_with_the_unit_and_its_repeat_is_the_stored_refusal(self, driven):
        got = driven('an approved opening at the market', RECONNECT_NO_POSITIONS)
        first, repeat = got['first'], got['repeat']
        assert first['orders'] == [] and first['previews'] == 0 and first['success'] is False
        assert first['error'] == SETUP_OWED and first['journal'] == 'REJECTED'
        assert first['stated'] == STATED_AS_WITH_THE_UNIT
        assert got['setup_completed'] is True
        assert repeat['orders'] == [] and repeat['success'] is False and repeat['error'] == SETUP_OWED

    def test_an_exit_whose_order_was_reserved_is_never_remembered(self, driven):
        """The hand-over to the broker does not return: the intent holds a reserved order and
        the outcome is not known. It stays UNKNOWN - a row that could be claimed again would
        send the same close a second time - and the repeat sends nothing."""
        got = driven('a plain close', RECONNECT_NO_POSITIONS, lose_the_receipt=True)
        first, repeat = got['first'], got['repeat']
        assert first['success'] is False and 'UNKNOWN' in first['error'] and first['not_submitted'] is not True
        assert (first['journal'], first['reserved'], first['remembered']) == ('UNKNOWN', 1, False)
        assert repeat['orders'] == [] and repeat['success'] is False and 'UNKNOWN' in repeat['error']
        assert (repeat['journal'], repeat['reserved']) == ('UNKNOWN', 1)


class TestALinkThatIsDownForAnotherReasonIsNotThisRepairs:
    def test_today_an_exit_refused_while_the_gateway_refuses_the_reconnect_keeps_its_refusal(self, driven):
        """A setup is owed on the new IB object and the link is down - and no setup is being
        run again: the gateway is not there. As before the repair (and before the unit): the
        hand-over fails, the row is REJECTED, and the repeat is the stored refusal."""
        got = driven('a plain close', DOWN_FOR_ANOTHER_REASON)
        assert got['asked'] == {'connected': False, 'connections': 1, 'setup_owed': True}
        first, repeat = got['first'], got['repeat']
        assert first['orders'] == [] and first['success'] is False and first['not_submitted'] is True
        assert first['full_error'].endswith(NOT_CONNECTED)
        assert (first['journal'], first['remembered']) == ('REJECTED', False)
        assert got['setup_completed'] is True
        assert repeat['orders'] == [] and repeat['success'] is False and repeat['journal'] == 'REJECTED'

    def test_also_in_a_process_that_once_forced_a_re_run_and_has_completed_a_setup_since(self, driven):
        """The marker of a forced re-run ends where a setup completes. Left standing, every
        later outage of the link - the gateway's doing - would read as the service's own, and
        the generic refusal above would stop being for good without anybody deciding that."""
        got = driven('a plain close', RERUN_THEN_DOWN_FOR_ANOTHER_REASON)
        assert got['asked'] == {'connected': False, 'connections': 2, 'setup_owed': True}
        first, repeat = got['first'], got['repeat']
        assert first['orders'] == [] and first['success'] is False and first['not_submitted'] is True
        assert first['full_error'].endswith(NOT_CONNECTED)
        assert (first['journal'], first['remembered']) == ('REJECTED', False)
        assert got['setup_completed'] is True and got['connections'] == 3
        assert repeat['orders'] == [] and repeat['success'] is False and repeat['journal'] == 'REJECTED'
        assert repeat['error'] == 'place_order()'


class TestAnIntentTheInMemoryJournalHoldsIsAnsweredAsItWas:
    """A reconnect whose setup waits for the positions (a setup owed, the link up, no positions
    read on the IB object in force - the first state a refusal is remembered in). A close of
    what the earlier connection read is an exit. The journal cannot be written, so the exit's
    reservation - or its claim - is made in memory, and ib_async then refuses the hand-over on
    a socket that is not connected: the reservation is released and the in-memory row reads
    REJECTED with no order. The in-memory journal is the one in force for that id from then
    on, and no id it holds is claimed again: after a durable write that failed, "no order
    here" is not "nothing was sent" (BUG-145, BUG-160: the same exit sent twice). The tree
    with the unit alone answers the same."""

    def test_a_reservation_that_could_not_be_written_durably(self, driven):
        got = driven('a plain close', RECONNECT_NO_POSITIONS, no_durable_reservation=True)
        assert got['asked'] == {'connected': True, 'connections': 2, 'setup_owed': True}
        first, repeat = got['first'], got['repeat']
        assert first['orders'] == [] and first['success'] is False
        assert first['error'] == f'REJECTED: intent {INTENT}: {ORDER_NOT_SENT}'
        assert first['not_submitted'] is not True, 'read from another journal than the one the intent started with'
        assert first['in_memory'] == ('REJECTED', 0) and (first['journal'], first['reserved']) == ('CLAIMED', 0)
        assert got['setup_completed'] is True
        assert repeat['orders'] == [] and repeat['cancelled'] == [] and repeat['success'] is False
        assert repeat['error'] == 'intent ID reused with a different account or payload'
        assert (repeat['journal'], repeat['in_memory']) == ('CLAIMED', ('REJECTED', 0))

    def test_a_claim_that_could_not_be_written_durably(self, driven):
        """The durable journal answers again before the repeat; the in-memory row - the same
        request, REJECTED, no order, and remembered - is still the one in force, and its
        refusal is replayed."""
        got = driven('a plain close', RECONNECT_NO_POSITIONS, no_durable_claim=True)
        first, repeat = got['first'], got['repeat']
        assert first['orders'] == [] and first['success'] is False and first['not_submitted'] is True
        assert first['error'] == f'REJECTED: intent {INTENT}: {ORDER_NOT_SENT}'
        assert first['in_memory'] == ('REJECTED', 0) and first['journal'] is None
        assert first['remembered'] is True
        assert got['setup_completed'] is True
        assert repeat['orders'] == [] and repeat['cancelled'] == [] and repeat['success'] is False
        assert repeat['error'] == ORDER_NOT_SENT
        assert repeat['in_memory'] == ('REJECTED', 0) and repeat['journal'] is None


class TestARowThatListsABrokerOrderIsNeverClaimedAgain:
    def test_a_remembered_refusal_whose_row_has_come_to_list_an_order_is_replayed_and_left_as_it_is(self, driven):
        """Hand-made (the wrapper files REJECTED only for a row with no order): something may
        be at the broker under the id, and a second claim would be a second send."""
        got = driven('a plain close', NO_POSITIONS, an_order_listed_meanwhile=True)
        first, repeat = got['first'], got['repeat']
        assert (first['journal'], first['reserved'], first['remembered']) == ('REJECTED', 0, True)
        assert got['setup_completed'] is True
        assert repeat['orders'] == [] and repeat['cancelled'] == [] and repeat['success'] is False
        assert repeat['error'] == SETUP_OWED and repeat['not_submitted'] is not True
        assert (repeat['journal'], repeat['reserved']) == ('REJECTED', 1)
