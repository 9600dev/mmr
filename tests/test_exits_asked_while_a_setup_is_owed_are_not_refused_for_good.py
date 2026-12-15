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
      nothing was sent; the journal keeps the intent RETRYABLE; asked again after a setup has
      completed, the exit is PLACED - as a set-up service places it (``AFTER``: no margin
      preview, a working stop of the same owner displaced, a position-crossing order as its
      reduction and its remainder).

THE DIFFERENCES between the tree before the unit and the repair, each with its sentence:

    * an exit is placed on the repeat of its intent, not at the first ask - "opens refused,
      exits served until setup completes": where the process cannot tell the two apart
      (NO_POSITIONS) or has no link (RERUN_DOWN) the order is refused, nothing is sent, and the
      refusal is not kept for good;
    * in NO_POSITIONS it is then placed as an EXIT and not as an opening (no margin preview;
      the operator's or the strategy's own stop is displaced, as by any close): the setup has
      read the positions by then;
    * an OPENING stays refused in both states (the unit's own rule, unchanged). Asked with the
      positions read, or in RERUN_DOWN, it also keeps its REJECTED row: the repeat is the
      stored refusal. In NO_POSITIONS, where no order can be told from an exit, its row is
      RETRYABLE like every other: the repeat after the setup is judged as any new request is.

NOT CHANGED, and pinned at the end: an exit refused while the link is down for any other reason
keeps its REJECTED row (an older finding, and not this repair's), and an intent that reserved a
broker order is never made retryable.
"""
import asyncio
import json
import os

import pytest
from ib_async import IB

import trader.listeners.ibreactive as ibreactive
import trader.trading.trading_runtime as trading_runtime
from limits_file_harness import (
    AAPL, AMD, COVER_ORDER_ID, EUR, LOOSE, MSFT, NVDA, STOP_ORDER_ID, WORKING_AT_THE_BROKER, Broker, instrument,
    on_the_wire, said,
)
from trader.container import Container
from trader.trading.trading_runtime import Trader
from trader_connect_harness import Stage

NO_POSITIONS = 'the setup is owed on a connection that is up; no positions were read'
RERUN_DOWN = 'the link is down while the service reconnects to run its setup again'
RECONNECT_NO_POSITIONS = 'a reconnect whose setup waits for the positions'
DOWN_FOR_ANOTHER_REASON = 'the link is down because the gateway refuses the reconnect'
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
}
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
}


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
        assert state == DOWN_FOR_ANOTHER_REASON, state
        _started_clean(stage, trader)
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


def drive(tmp_path, name: str, state: str, *, repeat_while_owed: bool = False, lose_the_receipt: bool = False) -> dict:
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
            asked = {'connected': bool(trader.client.ib.isConnected()), 'connections': broker.connections,
                     'setup_owed': _pending(trader)}
            taken = {'placed': 0, 'cancelled': 0, 'previews': 0}

            def ask() -> dict:
                async def hand_over():
                    return await send(api, INTENT)

                result = stage.run(hand_over())
                answer = said(result)
                row = trader.server_order_journal().get(INTENT)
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
                }
                taken.update(placed=len(broker.placed), cancelled=len(broker.cancelled), previews=len(broker.previews))
                return record

            got = {'asked': asked, 'first': ask()}
            if repeat_while_owed:
                got['again_while_owed'] = ask()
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
    of the reply. Only what the journal keeps under the intent does."""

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

    @pytest.mark.parametrize('name', list(EXITS))
    def test_with_the_link_down_the_hand_over_fails_not_connected(self, driven, name):
        first = driven(name, RERUN_DOWN)['first']
        prefix = 'REJECTED: intent <intent>: '.replace('<intent>', INTENT) if name in DIRECT else ''
        assert first['error'] == prefix + 'place_order()' and first['full_error'].endswith(NOT_CONNECTED)


class TestTheRefusalOfAnExitIsNotKeptForGood:
    @pytest.mark.parametrize('name, state', _each(EXITS))
    def test_the_journal_keeps_the_intent_retryable_with_no_order(self, driven, name, state):
        """THE PIN. With the unit alone this row was REJECTED, and a REJECTED row replays its
        stored refusal on every repeat of the intent id."""
        first = driven(name, state)['first']
        assert (first['journal'], first['reserved']) == ('RETRYABLE', 0)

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

    @pytest.mark.parametrize('name, state', _each([name for name in EXITS if name != 'a sell through a long']))
    def test_it_is_placed_as_an_exit_with_no_margin_preview(self, driven, name, state):
        assert driven(name, state)['repeat']['previews'] == 0

    @pytest.mark.parametrize('state', WINDOWS)
    def test_a_position_crossing_order_is_placed_as_its_reduction_and_its_gated_remainder(self, driven, state):
        repeat = driven('a sell through a long', state)['repeat']
        assert repeat['orders'] == [('MSFT', 'SELL', 60.0, 'LMT'), ('MSFT', 'SELL', 40.0, 'LMT')]
        assert repeat['previews'] == 1, 'the remainder is an opening: one margin preview, for it'

    def test_asked_again_while_the_setup_is_still_owed_it_is_judged_again_and_nothing_is_sent(self, driven):
        got = driven('a plain close', NO_POSITIONS, repeat_while_owed=True)
        again = got['again_while_owed']
        assert again['orders'] == [] and again['previews'] == 0 and again['success'] is False
        assert again['error'] == f'REJECTED: intent {INTENT}: ' + SETUP_OWED and again['journal'] == 'RETRYABLE'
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
        of a position-crossing order, a strategy's close - and a cover, the approve path and
        forex."""
        assert set(BEFORE[NO_POSITIONS]) == set(BEFORE[RERUN_DOWN]) == set(AFTER) == set(EXITS)
        assert len({tuple(orders) for orders, _ in AFTER.values()}) == 6
        assert {action for orders, _ in AFTER.values() for _, action, _, _ in orders} == {'BUY', 'SELL'}


class TestAnOpeningStaysRefused:
    @pytest.mark.parametrize('name, state', _each(OPENS))
    def test_at_the_first_ask_by_the_opening_policy(self, driven, name, state):
        first = driven(name, state)['first']
        assert first['orders'] == [] and first['previews'] == 0 and first['success'] is False
        assert first['error'].endswith(SETUP_OWED)

    @pytest.mark.parametrize('name', list(OPENS))
    def test_asked_while_the_link_is_down_it_keeps_its_rejected_row_and_the_repeat_is_the_stored_refusal(
            self, driven, name):
        """The positions were read: the server knows this order for an opening. As with the
        unit alone."""
        got = driven(name, RERUN_DOWN)
        assert got['first']['journal'] == 'REJECTED' and got['setup_completed'] is True
        repeat = got['repeat']
        assert repeat['orders'] == [] and repeat['previews'] == 0 and repeat['success'] is False
        assert repeat['error'] == SETUP_OWED and repeat['journal'] == 'REJECTED'

    @pytest.mark.parametrize('name', list(OPENS))
    def test_with_no_positions_read_it_is_refused_again_for_as_long_as_the_setup_is_owed(self, driven, name):
        got = driven(name, NO_POSITIONS, repeat_while_owed=True)
        again = got['again_while_owed']
        assert again['orders'] == [] and again['previews'] == 0 and again['success'] is False
        assert again['error'].endswith(SETUP_OWED)

    @pytest.mark.parametrize('name', list(OPENS))
    def test_with_no_positions_read_its_repeat_after_the_setup_is_judged_by_the_opening_gates(self, driven, name):
        """No order can be told from an exit there, so no refusal is kept for good. The repeat
        is what the same request under a new id is: an opening, judged by every gate (one
        margin preview) on a connection that is set up."""
        got = driven(name, NO_POSITIONS)
        assert got['first']['journal'] == 'RETRYABLE'
        repeat = got['repeat']
        assert repeat['previews'] == 1 and repeat['success'] is True, repeat['error']
        assert repeat['orders'] == [('NVDA', 'BUY', 5.0, 'LMT' if 'limit' in name else 'MKT')]


class TestAReconnectWhoseSetupWaitsForThePositions:
    """The positions an earlier connection read are held, so a close is an exit and is placed
    at once, as on every tree. What they do not list cannot be told from a position opened
    while the link was down."""

    def test_a_close_of_what_the_earlier_connection_read_is_placed_at_once(self, driven):
        got = driven('a plain close', RECONNECT_NO_POSITIONS)
        assert got['asked'] == {'connected': True, 'connections': 2, 'setup_owed': True}
        first = got['first']
        assert first['orders'] == [('MSFT', 'SELL', 60.0, 'MKT')] and first['success'] is True
        assert first['previews'] == 0 and first['journal'] == 'SUBMITTED'

    def test_an_order_on_an_instrument_they_do_not_list_is_refused_and_not_for_good(self, driven):
        first = driven('a new long at a limit', RECONNECT_NO_POSITIONS)['first']
        assert first['orders'] == [] and first['previews'] == 0 and first['success'] is False
        assert first['error'].endswith(SETUP_OWED) and first['journal'] == 'RETRYABLE'

    def test_an_exit_whose_order_was_reserved_is_never_made_retryable(self, driven):
        """The hand-over to the broker does not return: the intent holds a reserved order and
        the outcome is not known. It stays UNKNOWN - a row that could be claimed again would
        send the same close a second time - and the repeat sends nothing."""
        got = driven('a plain close', RECONNECT_NO_POSITIONS, lose_the_receipt=True)
        first, repeat = got['first'], got['repeat']
        assert first['success'] is False and 'UNKNOWN' in first['error'] and first['not_submitted'] is not True
        assert (first['journal'], first['reserved']) == ('UNKNOWN', 1)
        assert repeat['orders'] == [] and repeat['success'] is False and 'UNKNOWN' in repeat['error']
        assert (repeat['journal'], repeat['reserved']) == ('UNKNOWN', 1)


class TestALinkThatIsDownForAnotherReasonIsNotThisRepairs:
    def test_today_an_exit_refused_while_the_gateway_refuses_the_reconnect_keeps_its_rejected_row(self, driven):
        """A setup is owed on the new IB object and the link is down - and no setup is being
        run again: the gateway is not there. As before the repair (and before the unit): the
        hand-over fails, the row is REJECTED, and the repeat is the stored refusal."""
        got = driven('a plain close', DOWN_FOR_ANOTHER_REASON)
        assert got['asked'] == {'connected': False, 'connections': 1, 'setup_owed': True}
        first, repeat = got['first'], got['repeat']
        assert first['orders'] == [] and first['success'] is False and first['not_submitted'] is True
        assert first['full_error'].endswith(NOT_CONNECTED) and first['journal'] == 'REJECTED'
        assert got['setup_completed'] is True
        assert repeat['orders'] == [] and repeat['success'] is False and repeat['journal'] == 'REJECTED'
