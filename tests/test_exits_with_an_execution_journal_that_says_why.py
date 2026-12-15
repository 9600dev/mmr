"""Exits while the execution journal is not healthy: what reaches the broker (BUG-171).

The unit this file belongs to changes WORDS only: the refusal of an opening
says why the execution journal is not healthy, the status carries it, the log
says it (tests/test_execution_journal_says_why.py). The refusal is built on
the path every order takes to the opening policy, so this is the differential
of exits for it: the same orders, in the states the change newly reports in,
on the tree before the change and on the tree with it.

THE STATES
    ``TWO_ROWS``      trader_service restarted on an execution journal that
                      holds one order as two rows - a finished stop on the SAME
                      instrument, in the same account, of the same owner as the
                      exits below (the hardest order for them).
    ``REPLAY_OWED``   a replay of the broker's executions is owed and nothing
                      else is wrong (the refusal now says "not confirmed yet").
    ``HEALTHY``       the control.

THE ORDERS  a plain close, a partial close at a limit, a close beside a working
stop that leaves room for it, a close that has to displace the operator's own
stop, a strategy's close, a protective stop, a resize trim, and a
position-crossing order (its reduction half is an exit, its remainder an
opening) - through the review harness's trader: the real runtime, gate,
splitter, tracker, journal and placement chokepoint over a broker that
acknowledges and never fills.

WHAT IS HELD HERE  in every state each exit reaches the broker as the same
orders, with the same cancels beside them and the same answer, as with a
healthy journal; the reduction of the position-crossing order goes out and its
remainder does not. ``MMR_C19_EXITS_OUT=<path>`` writes every record as JSON:
the file of the tree before the change and the file of the tree with it were
compared on 2026-12-15 and are identical in every record but the WORDS of the
refused remainder (the stated change).
"""
import asyncio
import datetime as dt
import json
import os

import pytest

from test_execution_replay_session import _identities_ambiguous, _replay_owed

HEALTHY, TWO_ROWS, REPLAY_OWED = 'healthy', 'two rows', 'replay owed'


ENTER = {HEALTHY: lambda trader: None, TWO_ROWS: _identities_ambiguous, REPLAY_OWED: _replay_owed}
MARKET = {'order_type': 'MARKET'}


async def _plain_close(trader, stock):
    return await trader.place_expressive_order(stock, 'SELL', 100, MARKET, client_intent_id='plain-close')


async def _partial_close(trader, stock):
    return await trader.place_expressive_order(stock, 'SELL', 10, {'order_type': 'LIMIT', 'limit_price': 10.0},
                                               client_intent_id='partial-close')


async def _close_beside_a_stop(trader, stock):
    return await trader.place_expressive_order(stock, 'SELL', 50, MARKET, client_intent_id='close-beside')


async def _close_displacing_a_stop(trader, stock):
    return await trader.place_expressive_order(stock, 'SELL', 100, MARKET, client_intent_id='close-displacing')


async def _strategy_close(trader, stock):
    return await trader.place_expressive_order(stock, 'SELL', 100, MARKET, algo_name='owner',
                                               client_intent_id='owner:close')


async def _protective_stop(trader, stock):
    return await trader.place_standalone_order(stock, 'SELL', 100, 'STP', aux_price=8, order_ref='owner',
                                               client_intent_id='owner:stop')


async def _resize_trim(trader, stock):
    return await trader.resize_position(stock, 60, client_intent_id='trim')


async def _crossing(trader, stock):
    return await trader.place_expressive_order(stock, 'SELL', 150, {'order_type': 'LIMIT', 'limit_price': 10.0},
                                               client_intent_id='crossing')


# name -> (the stop that is working when the order is sent (quantity) or None, the order)
EXITS = {
    'a plain close': (None, _plain_close),
    'a partial close at a limit': (None, _partial_close),
    'a close beside a working stop': (50, _close_beside_a_stop),
    'a close that displaces the operator\'s own stop': (100, _close_displacing_a_stop),
    'a strategy\'s close': (None, _strategy_close),
    'a protective stop': (None, _protective_stop),
    'a resize trim': (None, _resize_trim),
}
CROSSING = 'a position-crossing order'


def _wire(trade) -> dict:
    order = trade.order
    return {'action': order.action, 'type': order.orderType, 'quantity': float(order.totalQuantity),
            'limit': None if order.lmtPrice is None else float(order.lmtPrice),
            'aux': None if order.auxPrice is None else float(order.auxPrice),
            'tif': order.tif, 'ref': order.orderRef, 'oca': order.ocaGroup, 'transmit': order.transmit,
            'status': trade.orderStatus.status}


def drive(tmp_path, state: str, name: str) -> dict:
    from review.test_review_order_contract import _coordinated_trader, _stock
    from trader.trading.risk_gate import RiskGate, RiskLimits
    stop, send = EXITS[name] if name in EXITS else (None, _crossing)
    trader = _coordinated_trader(tmp_path, held=100)
    trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
    try:
        ENTER[state](trader)        # (the states' helpers drive an event loop of their own)
        assert trader.order_tracker.health['healthy'] is (state == HEALTHY)

        async def run():
            if stop:
                # Placed IN the state: a stop is an exit, and the tracker the
                # state leaves behind is the one that has to know it.
                working = await trader.place_standalone_order(_stock(), 'SELL', stop, 'STP', aux_price=8,
                                                              client_intent_id='working-stop')
                assert working.is_success(), working.error
            return len(trader.placed), await send(trader, _stock())

        before, result = asyncio.run(run())
        return {'state': state, 'order': name,
                'success': result.is_success(), 'error': None if result.is_success() else str(result.error),
                'not_submitted': getattr(result, 'not_submitted', None),
                'sent': [_wire(trade) for trade in trader.placed[before:]],
                'working_before': [_wire(trade) for trade in trader.placed[:before]],
                'cancels': [call.args[0].orderId for call in trader.client.ib.cancelOrder.call_args_list]}
    finally:
        trader.order_tracker.close(timeout=1)


# The instant tests/conftest.py judges orders at (its ORDER_INSTANT: a Tuesday,
# 15:00 New York). conftest pins it for each test FUNCTION; ``driven`` is
# module-scoped, so it sent its orders before that pin, on the wall clock, and
# with the US extended session closed (20:00 to 04:00 New York) the HEALTHY
# service refused the opening remainder of the position-crossing order for the
# overnight rule: the two tests of that order passed by day and failed by
# night, on the tree before batch 11 as on the tree with it (found by the
# integration of batch 11; no assertion is changed).
ORDER_INSTANT = dt.datetime(2026, 12, 8, 20, 0, tzinfo=dt.timezone.utc)


@pytest.fixture(scope='module')
def driven(tmp_path_factory):
    from trader.trading import trading_runtime
    with pytest.MonkeyPatch.context() as pinned:
        pinned.setattr(trading_runtime.Trader, '_order_instant', staticmethod(lambda: ORDER_INSTANT))
        records = {(state, name): drive(tmp_path_factory.mktemp('exits'), state, name)
                   for state in ENTER for name in list(EXITS) + [CROSSING]}
    out = os.environ.get('MMR_C19_EXITS_OUT')
    if out:
        with open(out, 'w') as handle:
            json.dump([records[key] for key in sorted(records)], handle, indent=1, sort_keys=True)
    return records


@pytest.mark.parametrize('name', list(EXITS))
@pytest.mark.parametrize('state', [TWO_ROWS, REPLAY_OWED])
def test_every_exit_reaches_the_broker_as_it_does_with_a_healthy_journal(driven, state, name):
    got, healthy = dict(driven[(state, name)]), dict(driven[(HEALTHY, name)])
    assert got.pop('state') == state and healthy.pop('state') == HEALTHY
    assert got == healthy
    assert got['success'] is True and got['sent'], f'{name} is an exit and went out: {got}'


def test_the_exits_are_the_ones_meant(driven):
    """So that "the same as healthy" is not "nothing, as with healthy"."""
    sent = {name: [(order['action'], order['type'], order['quantity']) for order in driven[(HEALTHY, name)]['sent']]
            for name in EXITS}
    assert sent == {
        'a plain close': [('SELL', 'MKT', 100.0)],
        'a partial close at a limit': [('SELL', 'LMT', 10.0)],
        'a close beside a working stop': [('SELL', 'MKT', 50.0)],
        'a close that displaces the operator\'s own stop': [('SELL', 'MKT', 100.0)],
        'a strategy\'s close': [('SELL', 'MKT', 100.0)],
        'a protective stop': [('SELL', 'STP', 100.0)],
        'a resize trim': [('SELL', 'MKT', 40.0)],
    }
    assert driven[(HEALTHY, 'a close that displaces the operator\'s own stop')]['cancels'], 'the stop made room'
    assert driven[(HEALTHY, 'a close beside a working stop')]['cancels'] == []


@pytest.mark.parametrize('state', [TWO_ROWS, REPLAY_OWED])
def test_the_reduction_of_a_position_crossing_order_goes_out_and_its_remainder_does_not(driven, state):
    got, healthy = driven[(state, CROSSING)], driven[(HEALTHY, CROSSING)]
    assert [(o['action'], o['quantity']) for o in healthy['sent']] == [('SELL', 100.0), ('SELL', 50.0)]
    assert got['sent'] == healthy['sent'][:1], 'the reduction, as the healthy service sends it'
    assert got['cancels'] == healthy['cancels'] == []
    assert got['success'] is False and 'execution journal degraded; new exposure is disabled' in got['error']
