"""What reaches the broker for a holding whose conId is in no universe - the same as before fix unit D97.

Owner decision 46: "a holding's exit never depends on a row an operator can
delete". `portfolio` - the only universe many held instruments are in - is
emptied at every trader start, and until IB has reported the holdings again
the catalogue has no row for them. A strategy's executor asks the catalogue to
describe a conId before every close and before every stop it places
(``AutoExecutor._resolve_exact``: 'conId N not found in universe DB — refusing
to trade a stale conId'), so in that state it sends neither.

Every scenario here runs the real stack down to a recording broker
(``tests/catalogue_order_world.py``: the CLI, the SDK, the RPC handlers,
resolution over a real catalogue, the Trader with both order paths, the risk
gate, the flip split, the placement chokepoint, reduction coordination and
the durable intent journal; a real ``AutoExecutor``) in ONE state: the account
holds 104 BHP in New York (conId 4721) - 100 the operator's, 4 a strategy's -
its only row was in `portfolio`, and the trader has just started. Each states
what the broker is sent, what is cancelled, what is working afterwards, and
what is there once every working market order has filled and two management
passes have run.

WHAT THE UNIT LANDED, AND WHAT THIS FILE IS FOR
    The unit landed two things that send no order: the early-close shift of a
    time exit takes the venue from the broker's record of the position
    (tests/test_early_close_shift_without_a_catalogue_row.py), and the exit
    feed of a holding is published from IB's own definition of its conId
    (tests/test_runtime_managed_dispatch.py). This file is the differential of
    exits for them: it names nothing the unit added, it passes as it stands on
    the tree before the unit (eb00e312), and with ``MMR_D97_EXIT_DUMP`` set to
    a path every scenario appends what it observed there as one JSON line -
    the two trees' files were identical in all thirteen scenarios.

WHAT WAS BUILT, MEASURED HERE AND NOT LANDED
    Both were run through these scenarios; both are with the owner.

    The STOP placed on the broker's own record (three scenarios: the operator
    cancels the strategy's stop, the rest of a half-filled entry fills, the
    first again with IB unable to describe the conId). Built, the stop went
    out again - SELL 4 STP 55.2 GTC through SMART / NYSE, the order the
    row-present run sends, with no question to IB - where today it is
    cancelled and NOTHING replaces it. Not landed because a landed test the
    unit's brief does not name requires today's behaviour
    (tests/test_auto_executor.py::test_native_protective_repair_error_retains_owner_instrument_and_trace:
    no row, the broker lists the position, 'protection repair deferred' and
    no stop).

    The CLOSE by the emergency reduction (the SELL signal, the time exit, the
    retry of a close request, `mmr close` of everything). Built, each went
    out - SELL 4 MKT DAY - and with it the operator's own 100 of `mmr close`.
    But with the strategy's stop working, in this account, the trader's
    coordination does not displace the stop (the operator's 100 leave room
    for both): the close filled, the holding was retired, and the stop stayed
    working with no holding behind it; `mmr close` of everything sold 100 of
    the 104 beside it and answered '104: submitted'. The brief states the
    stop is displaced; where the strategy holds the whole position it is.

    Until those are answered every scenario pins today's behaviour.
"""
from __future__ import annotations

import json
import os
from decimal import Decimal

import pandas as pd
import pytest

from catalogue_harness import BHP_ADR, BHP_ASX, listings
from catalogue_order_world import World
from test_catalogue_writers_exits_at_the_broker import (
    ADR, PRICE, STOP_ORDER, STRATEGY, restart, rows, the_operator_cancels_the_stop, the_rest_of_the_entry_fills,
    the_strategy_signals_sell, the_third_bar_arrives,
)

TRADED = BHP_ADR
CONID = TRADED['con_id']
NOT_IN_A_UNIVERSE = 'conId 4721 not found in universe DB — refusing to trade a stale conId'
STP_4 = (4721, 'SELL', 4.0, 'STP')


def operator(*argv):
    return lambda world, executor, ts: world.command(*argv)


def a_management_pass(world, executor, ts):
    executor.manage_positions()
    executor.manage_positions()


def the_strategys_close_was_cancelled_at_the_broker(world, executor, ts):
    """Before the trader starts: the strategy signals SELL (its close is working, a durable
    request), and the order is cancelled at the broker without a fill. The request stays, and
    every management pass tries again."""
    the_strategy_signals_sell(world, executor, ts)
    close = world.broker.sent[-1].order_id
    assert world.broker.record(close).order_type == 'MKT'
    assert world.command('cancel', close)['success'] is True
    assert world.trader.order_tracker.flush(timeout=5)


def the_operators_own_stop(world, executor, ts):
    assert world.command('protect', 'BHP', '--stop', 30, '--quantity', 100)['success'] is True


def ib_knows_nothing(contract):
    raise ConnectionError('the sec-def farm is broken')


NOTHING = dict(sent=[], cancels=[], working=[], then=dict(sent=[], cancels=[], working=[], left=104.0))
STOP_STAYS = dict(sent=[], cancels=[], working=[STP_4], then=dict(sent=[], cancels=[], working=[STP_4], left=104.0))
# the stop is cancelled - by the operator, or by the executor resizing it - and nothing replaces it
STOP_GONE = dict(sent=[], cancels=[STOP_ORDER], working=[], then=dict(sent=[], cancels=[], working=[], left=104.0))

# name -> the strategy's stop percentage, what happens while the row is still there (`before`),
# what happens once the trader has started (`act`), and then what the broker was sent, what was
# cancelled, what is working, and - once every working market order has filled and two
# management passes have run - what else was sent, cancelled and is working, and how many
# shares are left.
SCENARIOS = {
    # --- the strategy's stop: not placed again (see the module docstring) ------------------------
    'the operator cancels the stop, then a management pass': dict(
        stop=8, act=the_operator_cancels_the_stop, **STOP_GONE),
    'the rest of a half-filled entry fills, then a management pass': dict(
        stop=8, first_fill=2, act=the_rest_of_the_entry_fills, **STOP_GONE),
    'the operator cancels the stop, a management pass, and IB cannot describe the conId': dict(
        stop=8, ib_dead=True, act=the_operator_cancels_the_stop, **STOP_GONE),
    # --- the strategy's own exits: refused (see the module docstring) ----------------------------
    'the strategy signals SELL': dict(act=the_strategy_signals_sell, **NOTHING),
    'a time exit at the third bar': dict(max_hold_bars=2, act=the_third_bar_arrives, **NOTHING),
    'the strategy signals SELL beside its working stop': dict(
        stop=8, act=the_strategy_signals_sell, **STOP_STAYS),
    'a close request whose order was cancelled is retried by the management pass': dict(
        before=the_strategys_close_was_cancelled_at_the_broker, act=a_management_pass, **NOTHING),
    'the strategy signals SELL and IB cannot describe the conId': dict(
        stop=8, ib_dead=True, act=the_strategy_signals_sell, **STOP_STAYS),
    # --- an operator's `mmr close` of everything: the strategy's 4 go through its executor -------
    '`mmr close --conid 4721 --yes`': dict(
        act=operator('close', '--conid', CONID, '--yes'), refused=True, **NOTHING),
    "`mmr close --conid 4721 --yes` beside the strategy's working stop": dict(
        stop=8, act=operator('close', '--conid', CONID, '--yes'), refused=True, **STOP_STAYS),
    # --- exits the operator types himself: never the executor's lookup ---------------------------
    'a partial close: `mmr close --conid 4721 --quantity 40 --yes`': dict(
        act=operator('close', '--conid', CONID, '--quantity', 40, '--yes'),
        sent=[(*ADR, 'SELL', 40.0, 'MKT', None, None, 'DAY', 'global')], cancels=[],
        working=[(4721, 'SELL', 40.0, 'MKT')], then=dict(sent=[], cancels=[], working=[], left=64.0)),
    # (his stop of 100 beside a close of 40, on 104 held: the stop is his own and is displaced)
    "a partial close beside the operator's own stop": dict(
        before=the_operators_own_stop, act=operator('close', '--conid', CONID, '--quantity', 40, '--yes'),
        sent=[(*ADR, 'SELL', 40.0, 'MKT', None, None, 'DAY', 'global')], cancels=[STOP_ORDER],
        working=[(4721, 'SELL', 40.0, 'MKT')], then=dict(sent=[], cancels=[], working=[], left=64.0)),
    'the reduction half of a sell across zero (proposals required)': dict(
        act=operator('sell', 'BHP', '--market', '--quantity', 150, '--exchange', 'NYSE', '--currency', 'USD'),
        sent=[(*ADR, 'SELL', 104.0, 'MKT', None, None, 'DAY', 'global')], cancels=[],
        working=[(4721, 'SELL', 104.0, 'MKT')], then=dict(sent=[], cancels=[], working=[], left=0.0)),
}


def play(tmp_path, monkeypatch, name: str) -> dict:
    """A real ``AutoExecutor`` opens a holding of four through ``MMR.propose`` / ``approve`` and
    the real stack (beside 100 the operator holds); the trader starts; then the scenario."""
    from review.test_review_strategy_contract import TS, make_work
    from trader.strategy.auto_executor import AutoExecutor
    from trader.trading.position_sizing import PortfolioState, PositionSizingConfig

    scenario = SCENARIOS[name]
    first_fill = scenario.get('first_fill', 4)
    monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', str(scenario.get('stop', 0)))
    bar = TS.tz_localize('America/New_York')            # 10:39 in New York: inside the regular session
    monkeypatch.setattr(AutoExecutor, '_now_utc',
                        lambda self: (bar + pd.Timedelta(seconds=10)).tz_convert('UTC').to_pydatetime())
    sizing = PositionSizingConfig(base_position_usd=1000, min_position_usd=1, max_position_usd=10000,
                                  min_confidence_scale=0, volatility_adjustment=False)
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: sizing))
    world = World(tmp_path, monkeypatch, holdings=[(TRADED, 100, PRICE[CONID])],
                  catalogue=dict(portfolio=[TRADED]), ib=listings(TRADED, BHP_ASX),
                  quoted=[(BHP_ASX, PRICE[BHP_ASX['con_id']])], proposal_gate=True)
    sdk = world.sdk()                                   # the strategy service's SDK: one for its life
    sdk.snapshot = lambda *args, **kwargs: None
    sdk._get_portfolio_state = lambda: PortfolioState()
    executor = AutoExecutor(str(tmp_path / 'executor.duckdb'), paper_trading=True, cooldown_seconds=0,
                            sdk_factory=lambda: sdk)
    world.attach(executor)
    try:
        extra = dict(max_hold_bars=scenario['max_hold_bars']) if 'max_hold_bars' in scenario else {}
        executor._process_signal(make_work(strategy_name=STRATEGY, conid=CONID, quantity=4, bar_ts=bar, **extra))
        entry_id = world.broker.sent[-1].order_id
        world.broker.trades[entry_id].orderStatus.avgFillPrice = Decimal('60.0')
        world.broker.fill(entry_id, first_fill)
        assert world.trader.order_tracker.flush(timeout=5)
        executor.manage_positions()
        executor.manage_positions()
        assert executor.state.open_position(STRATEGY, CONID)['quantity'] == first_fill
        if 'before' in scenario:
            scenario['before'](world, executor, bar)

        restart(world)                                  # `portfolio` is emptied: conId 4721 is in no universe
        assert not any(world.catalogue().values())      # ... nor any other row at all
        if scenario.get('ib_dead'):
            world.ib_script = ib_knows_nothing
        sent, cancelled, asked = len(world.orders), len(world.broker.cancels), len(world.ib_requests)
        answer = scenario['act'](world, executor, bar)
        seen = dict(sent=rows(world.orders[sent:]), cancels=world.broker.cancels[cancelled:],
                    working=world.working(), asked_ib=len(world.ib_requests) - asked,
                    answer=None if answer is None else [answer['success'], answer['said']])

        # ... and then the market: every working market order fills, and the executor manages
        sent, cancelled = len(world.orders), len(world.broker.cancels)
        for order in [o for o in world.broker.working() if o.order_type == 'MKT']:
            world.broker.fill(order.order_id)
        assert world.trader.order_tracker.flush(timeout=5)
        executor.manage_positions()
        executor.manage_positions()
        seen['then'] = dict(sent=rows(world.orders[sent:]), cancels=world.broker.cancels[cancelled:],
                            working=world.working(), left=float(world.broker.positions[CONID][1]))
        seen['still_the_strategys'] = executor.state.open_position(STRATEGY, CONID) is not None
        return seen
    finally:
        executor.intents.journal.close()
        world.close()


def _plain(value):
    return json.loads(json.dumps(value))


@pytest.mark.parametrize('name', list(SCENARIOS))
def test_what_reaches_the_broker_for_a_holding_in_no_universe(tmp_path, monkeypatch, name):
    seen = play(tmp_path, monkeypatch, name)
    dump = os.environ.get('MMR_D97_EXIT_DUMP')
    if dump:
        with open(dump, 'a') as out:
            out.write(json.dumps(dict(scenario=name, **seen), sort_keys=True) + '\n')
    scenario = SCENARIOS[name]
    assert seen['sent'] == scenario['sent'], seen['answer']
    assert seen['cancels'] == scenario['cancels']
    assert seen['working'] == scenario['working']
    assert _plain(seen['then']) == _plain(scenario['then'])
    # the strategy's holding is still the strategy's: nothing of it was sold by its executor
    assert seen['still_the_strategys'] is True
    if scenario.get('refused'):
        assert seen['answer'][0] is False and NOT_IN_A_UNIVERSE in seen['answer'][1]


def test_the_scenarios_are_the_ones_that_were_compared():
    assert len(SCENARIOS) == 13
