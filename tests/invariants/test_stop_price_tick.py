"""A stop price the system computes can be placed, and is in the instrument's own unit.

HARM. The strategy executor's disaster stop is the only protection that
survives a dead feed or a dead strategy service while a position is held. Its
price is computed by MMR, not typed by anyone:

  * it is floored to ONE CENT whatever the instrument's minimum tick. A stop
    at 4.71 for an option that ticks in 0.05, at 4601.15 for a future that
    ticks in 0.25, or at 113.52 for a Hong Kong stock that ticks in 0.10 is a
    price the exchange does not have: IB rejects it, the executor retries with
    backoff, and the holding has no disaster stop (BUG-111);
  * when a holding is ADOPTED without a stated cost, the entry price is taken
    from the broker's average cost - which for an option or a future is per
    CONTRACT (price x multiplier). An option bought at 5.00 is adopted at 500
    and its SELL stop is planned at 460: above the market, so it fires at
    once (BUG-110).

``protective_stop_plan`` is proven for what its contract states - never
oversell, strictly below a per-unit entry, on a one-cent grid
(``test_protective_stop.py``). Nothing above it states the instrument's tick
or the unit of the cost it is handed. Both defects are latent while the
executor trades long stock that ticks in cents.

WHAT IS STATED, through the executor's own planning step (the one production
caller of the kernel) and, for the examples, all the way to the order it
sends:

  1. For every tick that divides a cent, every entry on that tick's grid and
     every stop distance: the planned stop is a multiple of the tick, above
     zero and strictly below the entry - or no stop is planned. True today.
  2. The same for every tick (xfail: BUG-111).
  3. A holding adopted without a stated cost has its stop priced below the
     instrument's own price, or the adoption is refused (xfail: BUG-110).

The tick of an instrument is read here from ``minTick`` of its catalogue row
(``SecurityDefinition.minTick``, stored today and read by nothing on the order
path); where the tick comes from, and what the unit of an adopted cost is, are
the owner's decision 18.
"""
from decimal import Decimal

import pytest
from hypothesis import example, given, settings, strategies as st
from ib_async import Contract

import test_legacy_holding_adoption as legacy
from non_stock_harness import definition
from test_intent_support import CONID, OWNER, SnapshotSDK, build_executor, make_work
from trader.strategy.auto_executor import AutoExecutionError

_SETTINGS = settings(max_examples=300, deadline=None)

# Ticks that divide one cent, and ticks that do not (an option above 3.00, an
# index future, a Hong Kong stock, a Tokyo stock, a bond future in 1/8ths ...).
FINE_TICKS = ('0.01', '0.005', '0.001', '0.0001')
COARSE_TICKS = ('0.05', '0.1', '0.25', '0.5', '1', '5', '0.02', '0.125')


def _on_grid(price: float, tick: str) -> bool:
    return Decimal(repr(price)) % Decimal(tick) == 0


@pytest.fixture(scope='module')
def planner(tmp_path_factory):
    """One real AutoExecutor for the module: planning a stop reads the holding
    and the broker snapshot it is handed, and nothing else."""
    with pytest.MonkeyPatch.context() as patch:
        sdk = SnapshotSDK()
        executor, _path = build_executor(tmp_path_factory.mktemp('stop-tick'), sdk, patch)
        yield executor, sdk, patch


def _planned(planner, entry: float, percent: float, tick: str, quantity: float = 7.0):
    """The stop the executor plans for a holding of ``quantity`` bought at
    ``entry`` in an instrument whose minimum tick is ``tick``."""
    executor, sdk, patch = planner
    sdk.secdef.minTick = float(tick)
    patch.setenv('MMR_PROTECTIVE_STOP_PCT', repr(percent))
    holding = {'quantity': quantity, 'avg_cost': entry}
    broker = {'positions_complete': True,
              'positions': [{'conId': CONID, 'position': quantity, 'avgCost': entry}]}
    return executor._protective_plan(CONID, holding, broker)


@st.composite
def _holdings(draw, ticks):
    """(entry on the tick's own grid, stop distance in percent, tick)."""
    tick = draw(st.sampled_from(ticks))
    steps = draw(st.integers(min_value=1, max_value=2_000_000))
    entry = float(Decimal(tick) * steps)
    percent = draw(st.integers(min_value=5, max_value=500)) / 10.0        # 0.5% .. 50%
    return entry, percent, tick


def _assert_placeable(plan, entry, tick):
    if plan is None:
        return                      # no stop is planned; the executor retries on the next bar
    assert 0 < plan.stop_price < entry, f'stop {plan.stop_price} is not strictly below entry {entry}'
    assert _on_grid(plan.stop_price, tick), (
        f'stop {plan.stop_price} for an entry of {entry} is not a multiple of the tick {tick}')


# --------------------------------------------------------------------------
# 1. Ticks that divide a cent (true today)
# --------------------------------------------------------------------------

@_SETTINGS
@given(holding=_holdings(FINE_TICKS))
def test_the_planned_stop_is_on_the_grid_of_an_instrument_that_ticks_in_cents_or_finer(planner, holding):
    entry, percent, tick = holding
    _assert_placeable(_planned(planner, entry, percent, tick), entry, tick)


# --------------------------------------------------------------------------
# 2. Every tick (BUG-111)
# --------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, reason='BUG-111: the planned stop price is on a one-cent grid whatever the '
                                       'instrument\'s minimum tick (decision needed: 18 - where the tick '
                                       'comes from)')
@_SETTINGS
@example(holding=(5.13, 8.0, '0.05'))               # an option above 3.00 -> 4.71
@example(holding=(5001.25, 8.0, '0.25'))            # ES -> 4601.15
@example(holding=(123.40, 8.0, '0.1'))              # a Hong Kong stock -> 113.52
@given(holding=_holdings(FINE_TICKS + COARSE_TICKS))
def test_the_planned_stop_is_a_multiple_of_the_instrument_s_minimum_tick(planner, holding):
    entry, percent, tick = holding
    _assert_placeable(_planned(planner, entry, percent, tick), entry, tick)


def _sent_stop(tmp_path, monkeypatch, entry, tick):
    """Open a holding at ``entry`` through the executor's real pipeline and
    return the stop order it hands the SDK."""
    sdk = SnapshotSDK()
    sdk.avg_cost = entry
    sdk.secdef.minTick = float(tick)
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    executor._process_signal(make_work(quantity=7))
    stop, = sdk.protective_calls
    return stop


def test_the_stop_that_is_sent_is_the_one_that_was_planned(tmp_path, monkeypatch):
    """The link between the statements above and the broker: for a holding
    bought at 123.45 in a one-cent instrument the order carries 113.57."""
    stop = _sent_stop(tmp_path, monkeypatch, 123.45, '0.01')
    assert (stop['action'], stop['order_type'], stop['quantity'], stop['con_id']) == ('SELL', 'STP', 7.0, CONID)
    assert stop['aux_price'] == 113.57 and _on_grid(stop['aux_price'], '0.01')


@pytest.mark.xfail(strict=True, reason='BUG-111: the planned stop price is on a one-cent grid whatever the '
                                       'instrument\'s minimum tick')
@pytest.mark.parametrize('entry, tick', [(5.13, '0.05'), (5001.25, '0.25'), (123.40, '0.1')])
def test_the_stop_sent_for_a_coarser_tick_is_a_price_the_exchange_has(tmp_path, monkeypatch, entry, tick):
    stop = _sent_stop(tmp_path, monkeypatch, entry, tick)
    assert 0 < stop['aux_price'] < entry
    assert _on_grid(stop['aux_price'], tick)


# --------------------------------------------------------------------------
# 3. The unit of an adopted cost (BUG-110)
# --------------------------------------------------------------------------

def _adoptable(tmp_path, monkeypatch, *, price, multiplier):
    """A legacy holding of 10 whose broker average cost is what IB reports
    for it: per unit for a stock, per CONTRACT for anything with a multiplier."""
    monkeypatch.delenv('MMR_PROTECTIVE_STOP_PCT', raising=False)          # the documented default, 8%
    executor = legacy._legacy_executor(tmp_path, broker_position=10.0, avg_cost=price * multiplier)
    sec_type = 'STK' if multiplier == 1 else 'OPT'
    contract = Contract(conId=legacy.CONID, symbol='AUDIT', secType=sec_type, exchange='SMART', currency='USD',
                        multiplier='' if multiplier == 1 else str(multiplier))
    sdk = executor._get_sdk()
    sdk.execution_snapshot()['positions'][0]['contract'] = contract       # as the trader's snapshot carries it
    sdk.resolve = lambda symbol, **hints: [definition(
        conId=legacy.CONID, symbol='AUDIT', secType=sec_type, exchange='SMART', currency='USD',
        multiplier=contract.multiplier)]
    return executor


def _stop_after_adoption(executor, **adoption):
    executor.adopt_legacy_holding(legacy.OWNER, legacy.CONID, **adoption)
    holding = executor.state.open_position(legacy.OWNER, legacy.CONID)
    return executor._protective_plan(legacy.CONID, holding, executor._get_sdk().execution_snapshot())


def test_an_adopted_stock_holding_gets_a_stop_below_its_price(tmp_path, monkeypatch):
    plan = _stop_after_adoption(_adoptable(tmp_path, monkeypatch, price=25.50, multiplier=1))
    assert (plan.quantity, plan.stop_price) == (10.0, 23.46)


@pytest.mark.parametrize('price, multiplier', [(5.00, 100), (5001.25, 50)])
def test_a_cost_stated_per_unit_at_adoption_puts_the_stop_below_the_instrument_s_price(
        tmp_path, monkeypatch, price, multiplier):
    """The way out that exists today: `strategies adopt ... --avg-cost`."""
    plan = _stop_after_adoption(_adoptable(tmp_path, monkeypatch, price=price, multiplier=multiplier),
                                avg_cost=price)
    assert 0 < plan.stop_price < price


@pytest.mark.xfail(strict=True, reason='BUG-110: adopting an option or futures holding without a stated cost '
                                       'prices its stop from the broker\'s per-contract average cost')
@pytest.mark.parametrize('price, multiplier', [(5.00, 100), (5001.25, 50)])
def test_a_holding_with_a_multiplier_adopted_without_a_cost_gets_a_stop_below_its_price_or_is_refused(
        tmp_path, monkeypatch, price, multiplier):
    executor = _adoptable(tmp_path, monkeypatch, price=price, multiplier=multiplier)
    try:
        plan = _stop_after_adoption(executor)
    except AutoExecutionError:
        return                      # refusing, and asking for the cost per unit, is a correct answer
    assert plan is None or plan.stop_price < price, (
        f'a SELL stop at {plan.stop_price} for an instrument trading at {price} fires at once')
