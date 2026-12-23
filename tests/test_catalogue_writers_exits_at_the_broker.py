"""What reaches the broker TODAY after a catalogue writer has run - and so what a repair of the writers costs.

`mmr universe add`, `mmr data migrate-symbols` and the conId registration of
`mmr strategies deploy` store the FIRST row of whatever their lookup answered
(BUG-70). They place no order. What they change is which rows the catalogue
holds, and two kinds of later order read the catalogue:

  * anything typed with a bare ticker - `sell BHP`, `buy BHP`, `propose BHP` -
    is an order for whichever BHP row is stored (``MMR._resolve_contract``);
  * a strategy's executor looks its conId up in the catalogue before every
    close and before every stop it places (``AutoExecutor._resolve_exact``:
    'conId N not found in universe DB — refusing to trade a stale conId'), and
    `mmr close` hands a strategy's holding to that executor.

A repair of the three writers - a writer stores the one listing its request
names, or nothing - was written by fix unit U23 and taken out again
(2026-12-13), because of what this file states: in the scenarios below the row
a writer stores BY ACCIDENT is what lets an exit, or a protective stop, go
out. Each scenario was run through the real stack down to a recording broker
(``tests/catalogue_order_world.py``) on the tree without the repair and on the
tree with it (2aab9bd); each test here is one run in which the two differed,
or a control beside it, and asserts what the broker is sent TODAY. The first
pass of the repair measured the six `sell` / `buy` orders of part 1 and a SELL
signal; its review found the rest; D1's other orders and E6 were measured
when the repair was taken out.

None of these tests says the accident row is right. They are what a repair
of the writers has to leave alone - or what the owner has to be asked about
first (decision 19). In each scenario `repaired` is what the bare ticker meant
on the tree with the repair, where that differed from today:

  S1, S2, M1, D1   an accident row is the HELD listing, in a catalogue that
                   otherwise does not hold it (it never did, or the trader
                   has just started and `portfolio` is empty). Today a bare
                   exit resolves; repaired, nothing is stored and the ticker
                   is ambiguous. S1 and S2 are the two sequences the
                   remediation plan names, for `sell`; the rest of this file
                   is what it does not name.
  X1               both listings are stored and `--currency USD` is typed.
                   Today a copy of the FIRST row (the held one) is stored;
                   repaired, the listing asked for. Once the watchlist that
                   held the other listing is gone, today's catalogue is back
                   to one listing and the repaired one holds two.
  S1b, M1b         the accident row is the OTHER listing: today a bare `sell`
                   is an opening short of an instrument that is not held (the
                   harm BUG-70 names). Repaired: ambiguous.
  X2               the other direction. Today the ticker is ambiguous and
                   nothing is sent; repaired, the catalogue holds only the
                   listing the operator registered and a bare order MEANS it
                   - an opening order, also through propose -> approve with
                   `require_proposal_approval` on.
  T2c, FUT1, F2, O2  the same accident for a second ticker on the command
                   line, a future, a currency pair, an option.
  E2, E3, E5, E6   a strategy's holding whose conId is in no universe but
                   `portfolio`, a trader start, and an accident row from each
                   writer. Today `mmr close`, the SELL signal, the time exit
                   and the re-placing of the stop go out; repaired - and
                   today wherever no row was stored (E0b; E0c until
                   2026-12-23) - none does:
                   a stop that has to grow is cancelled and none is placed
                   for the whole holding, and a stop the operator cancelled
                   is not placed again.

The same file inside 2aab9bd: 159 failed, 25 passed - the failures are
exactly the tests of the scenarios that carry `repaired`, the 25 are the
controls and the two counts.
"""
from __future__ import annotations

from decimal import Decimal

import pandas as pd
import pytest

from catalogue_harness import (
    AAPL_PUT, BHP_ADR, BHP_ASX, ES_DEC, ES_JUN, ES_MAR, EURGBP, EURUSD, details, idealpro, listings,
)
from catalogue_order_world import World, held_contract
from trader.data.duckdb_store import DuckDBDataStore

HELD = BHP_ASX                  # 100 shares of the Sydney listing (conId 4036812, AUD)
OTHER = BHP_ADR                 # the New York ADR (conId 4721, USD): never held in the stock scenarios
RIO = dict(con_id=4036900, symbol='RIO', exchange='ASX', primary='ASX', currency='AUD', valid='ASX,SMART')
PRICE = {HELD['con_id']: 45.0, OTHER['con_id']: 60.0}

STRATEGY_SOURCE = '''
from trader.trading.strategy import Strategy


class Quiet(Strategy):
    def on_prices(self, prices):
        return None
'''


# ---------------------------------------------------------------------------
# What is done to the catalogue before the order
# ---------------------------------------------------------------------------

def add(*argv):
    return lambda world: world.mmr('universe', 'add', *argv)


def restart(world):
    """The trader starts: `portfolio` is emptied. This is the moment before IB has reported the
    holdings again."""
    world.trader_restarts()


def resync(holding):
    """... and IB has reported them: the trader has put its holding back into `portfolio`."""
    def step(world):
        world.trader_restarts()
        world.holding_is_reported_again(holding)
    return step


def delete(name):
    def step(world):
        world.monkeypatch.setattr('builtins.input', lambda prompt='': 'y')
        world.mmr('universe', 'delete', name)
    return step


def migrate(world):
    """Old ticker-keyed bars of BHP are in the history store; `data migrate-symbols` files them."""
    index = pd.date_range('2026-11-02', periods=3, freq='D', tz='Australia/Sydney', name='date')
    DuckDBDataStore(world.history).write('BHP', pd.DataFrame(
        {'open': 45.10, 'high': 46.25, 'low': 44.80, 'close': 45.65, 'volume': 1.2e6, 'bar_size': '1 day'},
        index=index))
    world.mmr('data', 'migrate-symbols')


def deploy(conid):
    def step(world):
        module = world.tmp_path / 'quiet.py'
        module.write_text(STRATEGY_SOURCE)
        world.mmr('strategies', 'deploy', 'quiet', '--conids', conid, '--module', module, '--class', 'Quiet')
    return step


def a_conid_question_is_answered_with(listing, *ticker_rows):
    """An IB that answers a conId question with ``listing`` whatever conId was asked (what the
    deploy registration trusts), and a ticker question with ``ticker_rows``."""
    return lambda contract: [details(**listing)] if contract.conId else listings(*ticker_rows)(contract)


# ===========================================================================
# 1. Orders an operator types with the bare ticker
# ===========================================================================

BOTH = dict(portfolio=[HELD], watch=[OTHER])
USD = ('us', 'BHP', '--currency', 'USD')

# Each scenario: the catalogue before, what IB lists, the steps - and what the BARE ticker means
# for an order afterwards: 'held' = the held listing, 'other' = the listing that is not held,
# 'ambiguous' = the order is refused naming both conIds and nothing is sent. `repaired`: what it
# meant on the tree with the withdrawn repair, where that differed.
SCENARIOS = {
    # --- controls: nothing is typed at the catalogue ------------------------------------------
    'C1 the holding is in `portfolio`, nothing else': dict(
        catalogue=dict(portfolio=[HELD]), ib=[HELD, OTHER], steps=[], means='held'),
    'C3 nothing is stored at all': dict(
        catalogue={}, ib=[HELD, OTHER], steps=[], means='ambiguous'),
    # --- an accident row is the held listing ----------------------------------------------------
    'S1 unhinted add; the holding is not in the catalogue; IB lists the held listing first': dict(
        catalogue={}, ib=[HELD, OTHER], steps=[add('watch', 'BHP')], means='held', repaired='ambiguous'),
    'S2 --currency USD beside the held row, then the trader starts (holding not yet back)': dict(
        catalogue=dict(portfolio=[HELD]), ib=[OTHER, HELD],
        steps=[add('us_watch', 'BHP', '--currency', 'USD'), restart], means='held', repaired='ambiguous'),
    'M1 migrate-symbols; the holding is not in the catalogue; IB lists the held listing first': dict(
        catalogue={}, ib=[HELD, OTHER], steps=[migrate], means='held', repaired='ambiguous'),
    'D1 deploy --conids 111, and IB answers the conId question with the held listing': dict(
        catalogue={}, ib=a_conid_question_is_answered_with(HELD, HELD, OTHER), steps=[deploy(111)],
        means='held', repaired='ambiguous'),
    # --- both listings stored, and --currency names the one that is not first -------------------
    'X1 both stored, --currency USD, the watchlist deleted, a trader start, the holding back': dict(
        catalogue=BOTH, ib=[OTHER, HELD], steps=[add(*USD), delete('watch'), resync(HELD)],
        means='held', repaired='ambiguous'),
    'X2 both stored, --currency USD, then the trader starts (holding not yet back)': dict(
        catalogue=BOTH, ib=[OTHER, HELD], steps=[add(*USD), restart], means='ambiguous', repaired='other'),
    # --- an accident row is the OTHER listing: the harm ------------------------------------------
    'S1b unhinted add; the holding is not in the catalogue; IB lists the OTHER listing first': dict(
        catalogue={}, ib=[OTHER, HELD], steps=[add('watch', 'BHP')], means='other', repaired='ambiguous'),
    'M1b migrate-symbols; the holding is not in the catalogue; IB lists the OTHER listing first': dict(
        catalogue={}, ib=[OTHER, HELD], steps=[migrate], means='other', repaired='ambiguous'),
}

# What the broker is sent, written out: (conId, route, listing venue, currency, side, quantity,
# type, limit, stop, time in force, owner). The SDK routes a listing that can go through SMART
# that way and names its venue; `protect` sends the position's own contract, with the venue
# where IB reports it.
ASX = (4036812, 'SMART', 'ASX', 'AUD')
ASX_AS_HELD = (4036812, 'ASX', '', 'AUD')
ADR = (4721, 'SMART', 'NYSE', 'USD')
MARKET = ('MKT', None, None, 'DAY', 'global')
STOP = (*ASX_AS_HELD, 'SELL', 100.0, 'STP', None, 30.0, 'GTC', '')
LIMIT = (*ASX, 'SELL', 100.0, 'LMT', 50.0, None, 'DAY', 'global')
NAMED = ('--exchange', 'ASX', '--currency', 'AUD')


def typed(*argv):
    return lambda world: [world.command(*argv)]


def propose_then_approve(world):
    proposed = world.command('propose', 'BHP', 'SELL', '--market', '--quantity', 100)
    number = (proposed['data'] or {}).get('proposal_id')
    return [proposed] + ([world.command('approve', number)] if number is not None else [])


def a_limit_sell_part_filled(world):
    """Before anything is typed at the catalogue: a limit sell of the whole holding, placed with
    its listing named, of which 40 fill."""
    world.command('sell', 'BHP', '--limit', 50, '--quantity', 100, *NAMED)
    world.broker.fill(world.broker.sent[-1].order_id, 40)
    assert world.trader.order_tracker.flush(timeout=5)


def a_working_stop(world):
    """Before anything is typed at the catalogue: the operator's own stop under the holding."""
    assert world.command('protect', 'BHP', '--stop', 30)['success'] is True


def the_position_moves_then(*argv):
    def act(world):
        world.broker.hold(held_contract(HELD), 60, PRICE[HELD['con_id']])       # 40 were sold elsewhere
        return [world.command(*argv)]
    return act


def dark_then(*argv):
    def act(world):
        world.go_dark()
        return [world.command(*argv)]
    return act


# label -> the signed holding, what is at the broker BEFORE the catalogue is written (and the
# orders that puts there), the commands typed AFTER it, and - when the ticker means the held
# listing - the orders they send and the cancels they make; `gated`: what an order that crosses
# zero sends with `require_proposal_approval` on, when its opening half is refused.
ORDERS = {
    'sell all': dict(holding=100, act=typed('sell', 'BHP', '--market', '--quantity', 100),
                     sent=[(*ASX, 'SELL', 100.0, *MARKET)]),
    'sell part': dict(holding=100, act=typed('sell', 'BHP', '--market', '--quantity', 40),
                      sent=[(*ASX, 'SELL', 40.0, *MARKET)]),
    'limit sell': dict(holding=100, act=typed('sell', 'BHP', '--limit', 50, '--quantity', 100), sent=[LIMIT]),
    # the reduction first, then the opening half (which the gates pass in this account)
    'sell across zero': dict(holding=100, act=typed('sell', 'BHP', '--market', '--quantity', 150),
                             sent=[(*ASX, 'SELL', 100.0, *MARKET), (*ASX, 'SELL', 50.0, *MARKET)],
                             gated=[(*ASX, 'SELL', 100.0, *MARKET)]),
    'sell beside a working stop': dict(holding=100, before=a_working_stop, there=[STOP],
                                       act=typed('sell', 'BHP', '--market', '--quantity', 100),
                                       sent=[(*ASX, 'SELL', 100.0, *MARKET)], cancels=[1]),
    'buy to cover a short': dict(holding=-100, act=typed('buy', 'BHP', '--market', '--quantity', 100),
                                 sent=[(*ASX, 'BUY', 100.0, *MARKET)]),
    'propose, then approve, a sell of all': dict(
        holding=100, act=propose_then_approve, sent=[(*ASX, 'SELL', 100.0, 'MKT', None, None, 'DAY', 'proposal')]),
    'buy across zero from a short': dict(holding=-100, act=typed('buy', 'BHP', '--market', '--quantity', 150),
                                         sent=[(*ASX, 'BUY', 100.0, *MARKET), (*ASX, 'BUY', 50.0, *MARKET)],
                                         gated=[(*ASX, 'BUY', 100.0, *MARKET)]),
    'sell the rest of a part-filled limit': dict(
        holding=100, before=a_limit_sell_part_filled, there=[LIMIT],
        act=typed('sell', 'BHP', '--market', '--quantity', 60), sent=[(*ASX, 'SELL', 60.0, *MARKET)], cancels=[1]),
    'sell 100 after the position moved to 60': dict(
        holding=100, act=the_position_moves_then('sell', 'BHP', '--market', '--quantity', 100),
        sent=[(*ASX, 'SELL', 60.0, *MARKET), (*ASX, 'SELL', 40.0, *MARKET)], gated=[(*ASX, 'SELL', 60.0, *MARKET)]),
    'sell all with market data dark': dict(holding=100, act=dark_then('sell', 'BHP', '--market', '--quantity', 100),
                                           sent=[(*ASX, 'SELL', 100.0, *MARKET)]),
}
# The six the first pass of the repair measured (`sell` and `buy`); its review added the other five.
FIRST_PASS = ['sell all', 'sell part', 'limit sell', 'sell across zero', 'sell beside a working stop',
              'buy to cover a short']
# Run with `require_proposal_approval` on as well: the three that cross zero, and the exit that
# goes the way the gate prescribes.
GATED_TOO = sorted(label for label, order in ORDERS.items() if 'gated' in order) + [
    'propose, then approve, a sell of all']


def rows(orders) -> list:
    return [(o['conId'], o['exchange'], o['primaryExchange'], o['currency'], o['action'], o['quantity'], o['type'],
             o['limit'], o['stop'], o['tif'], o['owner']) for o in orders]


def play(tmp_path, monkeypatch, scenario_name: str, order_name: str, gate: bool = False) -> dict:
    """One scenario, one order, in a world of its own. Returns what was observed."""
    from trader.trading.position_sizing import PositionSizingConfig
    scenario, order = SCENARIOS[scenario_name], ORDERS[order_name]
    sizing = PositionSizingConfig(base_position_usd=1000, min_position_usd=1, max_position_usd=10000,
                                  min_confidence_scale=0, volatility_adjustment=False)
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: sizing))
    ib = scenario['ib'] if callable(scenario['ib']) else listings(*scenario['ib'])
    world = World(tmp_path, monkeypatch, holdings=[(HELD, order['holding'], PRICE[HELD['con_id']])],
                  catalogue=scenario['catalogue'], ib=ib, quoted=[(OTHER, PRICE[OTHER['con_id']])],
                  proposal_gate=gate)
    try:
        if 'before' in order:
            order['before'](world)
        there, cancelled = len(world.orders), len(world.broker.cancels)
        for step in scenario['steps']:
            step(world)
        commands = order['act'](world)
        return dict(there=rows(world.orders[:there]), sent=rows(world.orders[there:]),
                    cancels=world.broker.cancels[cancelled:], commands=commands, working=world.working())
    finally:
        world.close()


def expected(means: str, order_name: str, gate: bool):
    """(orders the typed commands put at the broker, cancels, was the last command answered as
    placed, a phrase of its answer) for what the bare ticker means."""
    order = ORDERS[order_name]
    if means == 'held':
        if gate and 'gated' in order:
            # the reduction is never held back; the opening half needs an approved proposal
            return order['gated'], [], False, 'PARTIAL: reduction SUBMITTED; opening REJECTED'
        return order['sent'], order.get('cancels', []), True, ''
    if means == 'ambiguous':
        # the resolver's refusal: nothing is sent, and what was working stays working
        return [], [], False, 'Ambiguous contract'
    # 'other': ONE order, for the listing that is NOT held - an opening order in that instrument,
    # for the whole quantity typed (there is no position in it to reduce first, and nothing of
    # the operator's under the held one is displaced).
    side, quantity = order['sent'][0][4], sum(row[5] for row in order['sent'])
    if gate:
        return [], [], False, 'require_proposal_approval is true'
    return [(*ADR, side, quantity, *order['sent'][0][6:])], [], True, ''


def runs() -> list:
    """(scenario, order, gate on?) - every run in which the two trees differed, and the controls."""
    out = []
    for name, scenario in SCENARIOS.items():
        if name.startswith('C'):
            wanted, gated = ['sell all', 'propose, then approve, a sell of all'], []
        elif scenario['means'] == 'other':
            wanted, gated = FIRST_PASS, FIRST_PASS
        elif scenario['means'] == 'ambiguous':                      # X2
            wanted, gated = list(ORDERS), FIRST_PASS + [order for order in GATED_TOO if order not in FIRST_PASS]
        else:
            wanted, gated = list(ORDERS), GATED_TOO
        out += [(name, order, False) for order in wanted] + [(name, order, True) for order in gated]
    return out


RUNS = runs()


def test_the_set_is_the_size_it_was_measured_at():
    assert (len(SCENARIOS), len(ORDERS), len(RUNS)) == (10, 11, 123)
    assert GATED_TOO == ['buy across zero from a short', 'sell 100 after the position moved to 60',
                         'sell across zero', 'propose, then approve, a sell of all']
    assert sorted(name.split()[0] for name, scenario in SCENARIOS.items() if 'repaired' in scenario) == [
        'D1', 'M1', 'M1b', 'S1', 'S1b', 'S2', 'X1', 'X2']


@pytest.mark.parametrize('scenario,order,gate', RUNS, ids=[
    f'{scenario.split()[0]}-{order}{"-gate on" if gate else ""}' for scenario, order, gate in RUNS])
def test_what_a_bare_ticker_order_puts_at_the_broker_today(tmp_path, monkeypatch, scenario, order, gate):
    """An exit typed with the bare ticker goes out wherever the catalogue holds the held
    listing and no other - also where the only such row is one a writer stored by accident
    (S1, S2, M1, D1), or a copy it stored in the place of the listing asked for (X1). With
    `require_proposal_approval` on, the reduction of an order that crosses zero still goes
    out and its opening half is refused; an exit through propose -> approve goes out."""
    seen = play(tmp_path, monkeypatch, scenario, order, gate)
    sent, cancels, placed, phrase = expected(SCENARIOS[scenario]['means'], order, gate)
    last = seen['commands'][-1]
    assert seen['sent'] == sent, last['said']
    assert seen['cancels'] == cancels
    assert last['success'] is placed, last
    assert phrase in last['said']
    assert seen['there'] == ORDERS[order].get('there', [])
    if SCENARIOS[scenario]['means'] != 'held':
        # what the operator had working under the holding is not touched by an order that is
        # refused, or that is for another instrument
        untouched = [(row[0], row[4], row[5], row[6]) for row in ORDERS[order].get('there', [])]
        assert [row for row in seen['working'] if row[0] == HELD['con_id']] == untouched


# ---------------------------------------------------------------------------
# The same accident for a second ticker, a future, a currency pair, an option
# ---------------------------------------------------------------------------

EUR_GBP = (12087807, 'IDEALPRO', '', 'GBP')
EUR_USD = (12087792, 'IDEALPRO', '', 'USD')
PUT = (700010, 'SMART', '', 'USD')
ES_DECEMBER = (495512563, 'CME', '', 'USD')
AAPL_CALL = dict(AAPL_PUT, con_id=700011)
SELL_EUR = ('sell', 'EUR', '--sectype', 'CASH', '--market', '--quantity', 20000)
SELL_ES = ('sell', 'ES', '--sectype', 'FUT', '--market', '--quantity', 2)
SELL_AAPL = ('sell', 'AAPL', '--sectype', 'OPT', '--market', '--quantity', 2)

# name -> what is held, the catalogue before, what IB lists, the steps, the command typed and the
# orders it puts at the broker today; `repaired`: on the tree with the withdrawn repair.
OTHER_WORLDS = {
    'T2c `universe add w BHP RIO` (BHP listed twice, RIO once), both held, then sell BHP': dict(
        holdings=[(HELD, 100, 45.0), (RIO, 50, 120.0)], catalogue={}, ib=listings(HELD, OTHER, RIO),
        steps=[add('w', 'BHP', 'RIO')], command=('sell', 'BHP', '--market', '--quantity', 100),
        sent=[(*ASX, 'SELL', 100.0, *MARKET)], repaired=[]),
    'T2 the same, then sell RIO (the ticker beside the one listed twice)': dict(
        holdings=[(HELD, 100, 45.0), (RIO, 50, 120.0)], catalogue={}, ib=listings(HELD, OTHER, RIO),
        steps=[add('w', 'BHP', 'RIO')], command=('sell', 'RIO', '--market', '--quantity', 50),
        sent=[(4036900, 'SMART', 'ASX', 'AUD', 'SELL', 50.0, *MARKET)]),
    'FUT1 `universe add fut ES --sectype FUT`; the held month is not in the catalogue; IB lists it first': dict(
        holdings=[(ES_DEC, 2, 6000.0)], catalogue={}, ib=listings(ES_DEC, ES_MAR, ES_JUN),
        steps=[add('fut', 'ES', '--sectype', 'FUT')], command=SELL_ES,
        sent=[(*ES_DECEMBER, 'SELL', 2.0, *MARKET)], repaired=[]),
    'FUT4 nothing is stored and nothing is typed': dict(
        holdings=[(ES_DEC, 2, 6000.0)], catalogue={}, ib=listings(ES_DEC, ES_MAR, ES_JUN), steps=[],
        command=SELL_ES, sent=[]),
    # 20,000 EUR.GBP are held. A bare base currency is whichever pair the catalogue holds, or
    # EUR.USD when it holds none (BUG-71, the owner's): F3 is the control of that.
    'F2 `universe add fx EUR --sectype CASH --currency USD` beside the held EUR.GBP row, then a trader start': dict(
        holdings=[(EURGBP, 20_000, 0.86)], catalogue=dict(portfolio=[EURGBP]), ib=idealpro,
        steps=[add('fx', 'EUR', '--sectype', 'CASH', '--currency', 'USD'), restart], command=SELL_EUR,
        # the handler copied the held EUR.GBP row for a request that said USD, and the copy
        # answers the bare base: the holding is sold. Repaired, nothing is stored and the bare
        # base is completed with USD: an order for EUR.USD, which is not held.
        sent=[(*EUR_GBP, 'SELL', 20000.0, *MARKET)], repaired=[(*EUR_USD, 'SELL', 20000.0, *MARKET)]),
    'F3 nothing is typed, and the trader has just started': dict(
        holdings=[(EURGBP, 20_000, 0.86)], catalogue=dict(portfolio=[EURGBP]), ib=idealpro, steps=[restart],
        command=SELL_EUR, sent=[(*EUR_USD, 'SELL', 20000.0, *MARKET)]),
    # Two AAPL put contracts are held; IB lists that put and a call under the ticker.
    'O2 `universe add derivs AAPL --sectype OPT`; the holding is not in the catalogue; IB lists it first': dict(
        holdings=[(AAPL_PUT, 2, 3.5)], catalogue={}, ib=listings(AAPL_PUT, AAPL_CALL),
        steps=[add('derivs', 'AAPL', '--sectype', 'OPT')], command=SELL_AAPL,
        # Until 129e1bcc the chain lookup stored whichever contract IB listed first (BUG-97) and
        # the bare sell then met the held put by accident: SELL 2. A ticker with OPT names a whole
        # chain, so both commands are refused; the holding is closed with `mmr close` (its conId).
        sent=[], repaired=[], refused='names a whole chain, not a contract'),
    'O4 nothing is stored and nothing is typed': dict(
        holdings=[(AAPL_PUT, 2, 3.5)], catalogue={}, ib=listings(AAPL_PUT, AAPL_CALL), steps=[],
        command=SELL_AAPL, sent=[], refused='names a whole chain, not a contract'),
}


@pytest.mark.parametrize('name', sorted(OTHER_WORLDS), ids=lambda name: name.split()[0])
def test_the_same_for_a_second_ticker_a_future_a_pair_and_an_option(tmp_path, monkeypatch, name):
    """T2c, FUT1: the accident row is the held instrument and the bare sell is its exit;
    with nothing stored the same command is refused as ambiguous (FUT4). O2, O4: an option
    asked for by its ticker alone is refused before anything is looked up. F2: the copy of
    the held pair answers the bare base currency, where an empty catalogue completes it with
    USD (F3 - an order for a pair that is not held, BUG-71)."""
    scenario = OTHER_WORLDS[name]
    world = World(tmp_path, monkeypatch, holdings=scenario['holdings'], catalogue=scenario['catalogue'],
                  ib=scenario['ib'], quoted=[(OTHER, 60.0), (ES_MAR, 6050.0), (ES_JUN, 6100.0), (EURUSD, 1.07),
                                             (AAPL_CALL, 4.2)])
    try:
        for step in scenario['steps']:
            step(world)
        answer = world.command(*scenario['command'])
        assert rows(world.orders) == scenario['sent'], answer['said']
        assert answer['success'] is bool(scenario['sent'])
        assert scenario['sent'] or scenario.get('refused', 'Ambiguous contract') in answer['said']
    finally:
        world.close()


# ===========================================================================
# 2. A holding a strategy's executor attributes to itself
# ===========================================================================

STRATEGY = 'orb_bhp'
TRADED = BHP_ADR                # the strategy's instrument: the ADR (conId 4721, USD), 4 of the 104 held
AUD_HINT = ('au_watch', 'BHP', '--currency', 'AUD')       # a request for the OTHER listing

# name -> the catalogue when the strategy opened its holding, what IB answers, the steps after it,
# and whether the catalogue then holds the conId at all (`serves`); `repaired`: on the tree with
# the withdrawn repair nothing was stored, so nothing served.
EXECUTOR = {
    'E0b the row is only in `portfolio`, nothing typed, and the trader has just started': dict(
        catalogue=dict(portfolio=[TRADED]), steps=[restart], serves=False),
    # How a strategy's conId came to be in `portfolio` and nowhere else: until 2026-12-23
    # `strategies deploy` registered a conId only when NO universe held it, so a deploy for an
    # instrument that was already held registered nothing - and `portfolio` is emptied at a start.
    # None of the three acts below reached the broker. It registers the conId it was given in a
    # universe that lasts now, and all three go out as they do in E1 (seen on paper: a strategy
    # RUNNING without a bar after a restart). No row is withheld: decision 19 is not touched.
    'E0c deploy --conids 4721 while `portfolio` alone holds it (it is registered), then the trader starts': dict(
        catalogue=dict(portfolio=[TRADED]), steps=[deploy(4721), restart], serves=True),
    'E1 the conId is in a universe of its own; --currency AUD is typed and the trader starts': dict(
        catalogue=dict(downloads=[TRADED], portfolio=[TRADED]), steps=[add(*AUD_HINT), restart], serves=True),
    'E2 the row is only in `portfolio`; --currency AUD is typed and the trader starts': dict(
        catalogue=dict(portfolio=[TRADED]), steps=[add(*AUD_HINT), restart], serves=True, repaired=False),
    'E3 the trader starts, then an unhinted add with IB listing the held listing first': dict(
        catalogue=dict(portfolio=[TRADED]), steps=[restart, add('watch', 'BHP')], serves=True, repaired=False),
    'E5 the trader starts, then migrate-symbols with IB listing the held listing first': dict(
        catalogue=dict(portfolio=[TRADED]), steps=[restart, migrate], serves=True, repaired=False),
    'E6 the trader starts, then deploy --conids 111 is answered with the held listing': dict(
        catalogue=dict(portfolio=[TRADED]), ib=a_conid_question_is_answered_with(TRADED, TRADED, BHP_ASX),
        steps=[restart, deploy(111)], serves=True, repaired=False),
}

CLOSE_OF_4 = (*ADR, 'SELL', 4.0, 'MKT', None, None, 'DAY', STRATEGY)
CLOSE_OF_100 = (*ADR, 'SELL', 100.0, 'MKT', None, None, 'DAY', 'global')
STOP_FOR_4 = (*ADR, 'SELL', 4.0, 'STP', None, 55.2, 'GTC', STRATEGY)        # 8% under the fill at 60
STOP_ORDER = 2                                                               # the entry is order 1
NOT_IN_A_UNIVERSE = 'conId 4721 not found in universe DB — refusing to trade a stale conId'
MKT_4, MKT_100, STP_4 = (4721, 'SELL', 4.0, 'MKT'), (4721, 'SELL', 100.0, 'MKT'), (4721, 'SELL', 4.0, 'STP')


def operator_closes(*argv, dark=False):
    def act(world, executor, ts):
        if dark:
            world.go_dark()
        return world.command('close', *argv, '--yes')
    return act


def the_strategy_signals_sell(world, executor, ts):
    from review.test_review_strategy_contract import make_work
    from trader.objects import Action
    executor._process_signal(make_work(strategy_name=STRATEGY, conid=TRADED['con_id'], action=Action.SELL,
                                       bar_ts=ts + pd.Timedelta(minutes=1)))


def the_third_bar_arrives(world, executor, ts):
    from trader.strategy.auto_executor import BarWork
    position = executor.state.open_position(STRATEGY, TRADED['con_id'])
    executor._process_bar(BarWork(strategy_name=STRATEGY, conid=TRADED['con_id'], bar_ts=ts + pd.Timedelta(minutes=3),
                                  bars_held=3, entry_bar_ts=position['entry_bar_ts']))


def the_operator_cancels_the_stop(world, executor, ts):
    """`mmr cancel` of the strategy's working stop, then the executor's management pass, whose
    job it is to put protection back."""
    assert world.command('cancel', STOP_ORDER)['success'] is True
    assert world.trader.order_tracker.flush(timeout=5)
    executor.manage_positions()
    executor.manage_positions()


def the_rest_of_the_entry_fills(world, executor, ts):
    """The entry of 4 was half filled when the catalogue was written (a stop for 2 is working);
    the other half fills, and the management pass resizes the stop to the whole holding."""
    entry = world.broker.sent[0].order_id
    world.broker.fill(entry)
    assert world.trader.order_tracker.flush(timeout=5)
    executor.manage_positions()
    executor.manage_positions()


# name -> the stop percentage, max_hold_bars, how much of the entry of 4 fills before the
# catalogue is written, what happens - and then, with the conId in a universe (`served`) and in
# none (`unserved`): the orders at the broker, the cancels, what is working afterwards.
ACTS = {
    '`mmr close BHP --yes`': dict(
        act=operator_closes('BHP'), served=([CLOSE_OF_4, CLOSE_OF_100], [], [MKT_4, MKT_100]), unserved=([], [], [])),
    '`mmr close --conid 4721 --yes`': dict(
        act=operator_closes('--conid', 4721), served=([CLOSE_OF_4, CLOSE_OF_100], [], [MKT_4, MKT_100]),
        unserved=([], [], [])),
    '`mmr close BHP --yes` with market data dark': dict(
        act=operator_closes('BHP', dark=True), served=([CLOSE_OF_4, CLOSE_OF_100], [], [MKT_4, MKT_100]),
        unserved=([], [], [])),
    'the strategy signals SELL': dict(
        act=the_strategy_signals_sell, served=([CLOSE_OF_4], [], [MKT_4]), unserved=([], [], [])),
    'a time exit (max_hold_bars=2) at the third bar': dict(
        max_hold_bars=2, act=the_third_bar_arrives, served=([CLOSE_OF_4], [], [MKT_4]), unserved=([], [], [])),
    # with a stop of 8% under the holding: order 2, SELL 4 STP 55.2
    'stop: `mmr close BHP --yes`': dict(
        stop=8, act=operator_closes('BHP'), served=([CLOSE_OF_4, CLOSE_OF_100], [STOP_ORDER], [MKT_4, MKT_100]),
        unserved=([], [], [STP_4])),
    'stop: the strategy signals SELL': dict(
        stop=8, act=the_strategy_signals_sell, served=([CLOSE_OF_4], [STOP_ORDER], [MKT_4]),
        unserved=([], [], [STP_4])),
    # the two in which the stop itself has to be placed again: unserved, it is cancelled - by
    # the operator, or by the executor resizing it - and NOTHING replaces it
    'stop: the operator cancels it, then a management pass': dict(
        stop=8, act=the_operator_cancels_the_stop, served=([STOP_FOR_4], [STOP_ORDER], [STP_4]),
        unserved=([], [STOP_ORDER], [])),
    'stop: the rest of a half-filled entry fills, then a management pass': dict(
        stop=8, first_fill=2, act=the_rest_of_the_entry_fills, served=([STOP_FOR_4], [STOP_ORDER], [STP_4]),
        unserved=([], [STOP_ORDER], [])),
}
# E0c and E1 with three of the nine: an operator's close, an exit of the executor's own, the stop.
THREE_ACTS = ('`mmr close BHP --yes`', 'a time exit (max_hold_bars=2) at the third bar',
              'stop: the rest of a half-filled entry fills, then a management pass')
EXECUTOR_RUNS = [(state, act) for state in EXECUTOR for act in ACTS
                 if not state.startswith(('E0c', 'E1')) or act in THREE_ACTS]


def play_executor(tmp_path, monkeypatch, state: str, act_name: str) -> dict:
    """A real ``AutoExecutor`` opens a holding of four through ``MMR.propose`` / ``approve`` and
    the real stack (beside 100 the operator holds), the scenario's steps follow, then the act."""
    from review.test_review_strategy_contract import TS, make_work
    from trader.strategy.auto_executor import AutoExecutor
    from trader.trading.position_sizing import PortfolioState, PositionSizingConfig

    scenario, act = EXECUTOR[state], ACTS[act_name]
    first_fill = act.get('first_fill', 4)
    monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', str(act.get('stop', 0)))
    # The strategy's instrument is the New York ADR, so its bar is an aware instant inside the
    # NYSE's regular session - 10:39 in New York - and the clock is ten seconds after it, in
    # the same zone. (It was the bare 10:39 beside a clock showing those digits in UTC: 06:39
    # in New York, "in session" only because a bar without a zone is read as the venue's own
    # wall clock.)
    bar = TS.tz_localize('America/New_York')
    monkeypatch.setattr(AutoExecutor, '_now_utc',
                        lambda self: (bar + pd.Timedelta(seconds=10)).tz_convert('UTC').to_pydatetime())
    sizing = PositionSizingConfig(base_position_usd=1000, min_position_usd=1, max_position_usd=10000,
                                  min_confidence_scale=0, volatility_adjustment=False)
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: sizing))
    world = World(tmp_path, monkeypatch, holdings=[(TRADED, 100, PRICE[TRADED['con_id']])],
                  catalogue=scenario['catalogue'], ib=scenario.get('ib') or listings(TRADED, BHP_ASX),
                  quoted=[(BHP_ASX, PRICE[BHP_ASX['con_id']])], proposal_gate=True)
    sdk = world.sdk()                                   # the strategy service's SDK: one for its life
    sdk.snapshot = lambda *args, **kwargs: None
    sdk._get_portfolio_state = lambda: PortfolioState()
    executor = AutoExecutor(str(tmp_path / 'executor.duckdb'), paper_trading=True, cooldown_seconds=0,
                            sdk_factory=lambda: sdk)
    world.attach(executor)
    try:
        extra = dict(max_hold_bars=act['max_hold_bars']) if 'max_hold_bars' in act else {}
        executor._process_signal(make_work(strategy_name=STRATEGY, conid=TRADED['con_id'], quantity=4, bar_ts=bar,
                                           **extra))
        entry, = world.orders
        assert (entry['conId'], entry['action'], entry['quantity']) == (TRADED['con_id'], 'BUY', 4.0)
        entry_id = world.broker.sent[-1].order_id
        world.broker.trades[entry_id].orderStatus.avgFillPrice = Decimal('60.0')
        world.broker.fill(entry_id, first_fill)
        assert world.trader.order_tracker.flush(timeout=5)
        executor.manage_positions()
        executor.manage_positions()
        assert executor.state.open_position(STRATEGY, TRADED['con_id'])['quantity'] == first_fill
        # with a stop configured, it is working under what has filled: order 2
        assert [row for row in world.working() if row[1] == 'SELL'] == (
            [(4721, 'SELL', float(first_fill), 'STP')] if act.get('stop') else [])

        for step in scenario['steps']:
            step(world)
        sent, cancelled = len(world.orders), len(world.broker.cancels)
        answer = act['act'](world, executor, bar)
        closing = executor.intents.all(strategy=STRATEGY, conid=TRADED['con_id'], kind='CLOSE')
        return dict(sent=rows(world.orders[sent:]), cancels=world.broker.cancels[cancelled:], answer=answer,
                    close_intents=[intent['status'] for intent in closing], working=world.working(),
                    still_held=executor.state.open_position(STRATEGY, TRADED['con_id']) is not None)
    finally:
        executor.intents.journal.close()
        world.close()


def test_the_executor_set_is_the_size_it_was_measured_at():
    assert (len(EXECUTOR), len(ACTS), len(EXECUTOR_RUNS)) == (7, 9, 51)
    assert [name.split()[0] for name, scenario in EXECUTOR.items() if 'repaired' in scenario] == [
        'E2', 'E3', 'E5', 'E6']


@pytest.mark.parametrize('state,act', EXECUTOR_RUNS,
                         ids=[f'{state.split()[0]}-{act}' for state, act in EXECUTOR_RUNS])
def test_what_a_strategys_holding_is_sent_today(tmp_path, monkeypatch, state, act):
    """The executor closes, and protects, by conId - and before it sends anything it asks the
    catalogue to describe that conId (``_resolve_exact``). So every exit of a strategy's
    holding, and every stop placed for it, needs the conId to be in SOME universe:

      * with the row only in `portfolio` and the trader just started (E0b) NOTHING goes out
        today: `mmr close` fails - the operator's own 100 included -, the SELL signal and the
        time exit leave no order and no durable CLOSE intent, and a stop that the operator
        cancelled, or that had to be resized, is not placed again. A strategy deployed on an
        instrument that was already held was in that state after every trader start (E0c)
        until its deployment registered the conId;
      * a universe of the strategy's own serves it (E1), and so does the row a writer stored
        by accident (E2, E3, E5, E6): the exits go out and the stop is placed for the whole
        holding. That row is the ONLY thing that serves them there.
    """
    seen = play_executor(tmp_path, monkeypatch, state, act)
    served = EXECUTOR[state]['serves']
    sent, cancels, working = ACTS[act]['served' if served else 'unserved']
    assert seen['sent'] == sent, seen['answer']
    assert seen['cancels'] == cancels
    assert seen['working'] == working
    assert seen['still_held'] is True                    # nothing has filled: the holding is still the strategy's
    closes = CLOSE_OF_4 in sent
    assert seen['close_intents'] == (['WORKING'] if closes else [])
    if seen['answer'] is not None:                       # an operator's `mmr close`
        assert seen['answer']['success'] is served, seen['answer']
        assert ('close BHP 104: submitted' if served else NOT_IN_A_UNIVERSE) in seen['answer']['said']
