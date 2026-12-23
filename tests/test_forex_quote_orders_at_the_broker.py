"""A forex quote is not an order: what reaches the broker with the IB-source quote commands typed first (unit U30).

`forex snapshot` and `forex quote` place nothing, and no order, sizing,
conversion or protective path calls them. The fix of BUG-95 changed which
contract the two functions fetch a quote for. It must not change an order -
and there IS a road from a quote to an order, which no reading of the callers
shows: trader_service remembers what its catalogue answered until it writes a
universe itself (BUG-96), a later order is answered from that memory, and a
quote is one of the commands that fill it.

The first version of the fix walked down that road. It asked the catalogue for
the pair's six-letter text where the two functions had asked for the base
currency, and for the conId six digits spell where they had asked for the one
the base spells. In a differential run of 93 sequences on the tree before the
fix and the tree with that version, 29 differed, all of one shape: an
IB-source quote; a catalogue edit by ANOTHER process (`mmr universe add /
remove / create`, a row removed); then an order by the bare base currency, or
- with a row filed under a pair's six letters - spelled whole, or a strategy
executor's close or stop repair after a digits-only text had been typed into a
quote command. In 15 of the 16 scenarios an exit, a cover, the reduction half
of a flip or a protective stop that the tree before the fix sent was no longer
sent (or another instrument was sold short).

The fix as it stands asks trader_service's catalogue exactly what the two
functions asked before - the base currency, through `MMR.resolve`, the
numeric-symbol guard included - and only does something else with the answer
(tests/test_forex_quote_pair_property.py). Measured again: in those 93
sequences and in the 220 of the first differential (55 scenarios: closes,
partial closes, covers, exits beside a working stop, both halves of a position
crossing with the proposal gate off and on, propose -> approve, a currency
pair, a future, an option, a strategy's executor; no quote typed, the quotes
typed by one-shot processes, the same inside one SDK session) every order,
every cancel and every answer of an order command is the same on the two
trees.

This file is the durable part of those runs:

  1  the callers of the two functions and of the helper they share;
  2  sixteen orders, written out, three ways each;
  3  a strategy's executor, and an exit typed right after a refused quote;
  4  a row filed under a pair's six letters: a quote typed first changes
     nothing; and the exits that do not rest on what a bare base means;
  5  TODAY: every sequence [quote; catalogue edit by another process; order]
     in which the first version differed - the order is the one the tree
     before the fix sent;
  6  TODAY: the same for a strategy's executor and a digits-only text.

Sections 5 and 6 pin TODAY's behaviour by name, not what it should be. That a
bare base currency means the one stored pair of that base is BUG-71 (owner
decision 21b refuses the spelling), and that a running service goes on
answering with a row another process removed is BUG-96 (decision 46 ends it).
What this unit owes is narrower and is what those tests hold: typing a quote
does to a later order exactly what it did before the fix.
"""
from __future__ import annotations

import ast
import contextlib
import io
import json
import pathlib
import threading
from decimal import Decimal

import pandas as pd
import pytest

from catalogue_harness import (
    AAPL_PUT, AUDJPY, BHP_ADR, BHP_ASX, ES_DEC, ES_JUN, ES_MAR, EURGBP, EURUSD, IDEALPRO_PAIRS, LIBRARY, definition,
    listings, quiet_logs,
)
from catalogue_order_world import World
from command_harness import run_cli
from trader.data.universe import Universe, UniverseAccessor

REPO = pathlib.Path(__file__).resolve().parent.parent


def pair(base: str, quote: str) -> dict:
    return dict(con_id=IDEALPRO_PAIRS[(base, quote)], symbol=base, exchange='IDEALPRO', primary='', currency=quote,
                sec_type='CASH')


USDJPY, GBPUSD = pair('USD', 'JPY'), pair('GBP', 'USD')
AAPL_CALL = dict(AAPL_PUT, con_id=700011)
RIO = dict(con_id=4036900, symbol='RIO', exchange='ASX', primary='ASX', currency='AUD', valid='ASX,SMART')
# A row filed under the six-letter text itself, with an integer conId: only code that writes
# definitions directly can store one ...
SIX_LETTERS = dict(con_id=999001, symbol='EURGBP', exchange='IDEALPRO', primary='', currency='GBP', sec_type='CASH')
# ... and the row `mmr universe import` files for the same line of a CSV: every field text, the
# conId included (BUG-91), which the resolver never matches.
SIX_LETTERS_CSV = 'symbol,secType,conId,exchange,primaryExchange,currency\nEURGBP,CASH,999001,IDEALPRO,,GBP\n'
# What IB lists: every row that satisfies what a question states (the pairs one way round only).
IB_ROWS = [BHP_ASX, BHP_ADR, ES_DEC, ES_MAR, ES_JUN, AAPL_PUT, AAPL_CALL, EURUSD, EURGBP, USDJPY, GBPUSD, AUDJPY]
PAIR_QUOTES = [(EURUSD, 1.07), (EURGBP, 0.86), (USDJPY, 151.2), (GBPUSD, 1.25), (AUDJPY, 98.3)]

# The quote commands typed before an order: every outcome the two functions have. The first
# three are answered (the third only since the fix: it asked for USD.USD); the fourth is one
# currency alone - typed because an operator can type it, with nothing said here about what it
# answers (decision 21b); the last two name a pair IB lists the other way round and are refused
# since the fix (before it they were answered with GBP.USD's quote).
QUOTES = [
    ('forex', 'snapshot', 'EURGBP', '--source', 'ib'),
    ('forex', 'quote', 'EUR', 'USD', '--source', 'ib'),
    ('forex', 'snapshot', 'USDJPY', '--source', 'ib'),
    ('forex', 'snapshot', 'EUR', '--source', 'ib'),
    ('forex', 'snapshot', 'GBPEUR', '--source', 'ib'),
    ('forex', 'quote', 'GBP', 'EUR', '--source', 'ib'),
]
# The quote commands of sections 4 and 5: pairs only, in every spelling, of the held pair's
# base and of others, answered and refused.
QUOTES_OF_PAIRS = [
    ('forex', 'snapshot', 'EURGBP', '--source', 'ib'),
    ('forex', 'quote', 'EUR', 'GBP', '--source', 'ib'),
    ('forex', 'snapshot', 'eur/usd', '--source', 'ib'),
    ('forex', 'snapshot', 'USDJPY', '--source', 'ib'),
    ('forex', 'snapshot', 'GBPEUR', '--source', 'ib'),
    ('forex', 'quote', 'AUD', 'JPY', '--source', 'ib'),
    ('forex', 'snapshot', 'C:GBPUSD', '--source', 'ib'),
]


def typed(world: World, *argv, sdk=None) -> dict:
    """One `mmr --json <argv>` by a new process (or by ``sdk``): the JSON document it printed,
    what it wrote for people (--json sends that to stderr), and what it put at the broker."""
    orders, cancels = len(world.orders), len(world.broker.cancels)
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err), quiet_logs():
        run_cli(sdk or world.sdk(), [str(word) for word in argv])
    documents = []
    for line in out.getvalue().splitlines():
        with contextlib.suppress(ValueError):
            documents.append(json.loads(line))
    document = documents[-1] if documents and isinstance(documents[-1], dict) else {}
    return dict(document=document, success=document.get('success'),
                said=str(document.get('error') or document.get('message') or ''),
                written=' '.join(err.getvalue().split()), orders=world.orders[orders:],
                cancels=world.broker.cancels[cancels:])


def quotes(world: World, sdk=None, commands=QUOTES) -> list:
    """Type every quote command; none of them may reach the broker."""
    answers = []
    for argv in commands:
        answer = typed(world, *argv, sdk=sdk)
        assert answer['orders'] == [] and answer['cancels'] == [], f'{" ".join(argv)} reached the broker: {answer}'
        answers.append(answer)
    return answers


def rows(orders) -> list:
    return [(o['conId'], o['exchange'], o['primaryExchange'], o['currency'], o['action'], o['quantity'], o['type'],
             o['limit'], o['stop'], o['tif'], o['owner']) for o in orders]


def import_the_six_letter_row(world: World):
    """`mmr universe import imported rows.csv`, as an operator types it: the row is filed under
    `EURGBP` with the TEXT conId '999001'."""
    csv_file = world.tmp_path / 'rows.csv'
    csv_file.write_text(SIX_LETTERS_CSV)
    typed(world, 'universe', 'import', 'imported', csv_file)
    filed, = UniverseAccessor(world.db, LIBRARY).get('imported').security_definitions
    assert (filed.symbol, filed.secType, filed.conId, filed.currency) == ('EURGBP', 'CASH', '999001', 'GBP')


def a_world(tmp_path, monkeypatch, *, holdings, catalogue, quoted=(), gate=False) -> World:
    from trader.trading.position_sizing import PositionSizingConfig
    sizing = PositionSizingConfig(base_position_usd=1000, min_position_usd=1, max_position_usd=10000,
                                  min_confidence_scale=0, volatility_adjustment=False)
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: sizing))
    return World(tmp_path, monkeypatch, holdings=holdings, catalogue=catalogue, ib=listings(*IB_ROWS),
                 quoted=[*quoted, *PAIR_QUOTES], proposal_gate=gate)


def another_process(world: World) -> UniverseAccessor:
    """ANOTHER process's view of the catalogue: its own accessor on the same file (what `mmr
    universe add / remove / create` opens). The running service is not told what it writes
    (BUG-96)."""
    return UniverseAccessor(world.db, LIBRARY)


def another_process_removes(world: World, universe: str, symbol: str):
    accessor = another_process(world)
    kept = accessor.get(universe)
    kept.security_definitions = [row for row in kept.security_definitions if row.symbol != symbol]
    accessor.update(kept)


def the_service_writes_a_universe(world: World):
    """A new position is reported: the service files its row in `portfolio` itself - and
    forgets every catalogue answer it remembered."""
    world.trader.universe_accessor.insert('portfolio', definition(**RIO))


# ===========================================================================
# 1. No order path calls the two functions
# ===========================================================================

SOURCES = ('trader', 'web', 'scripts', 'strategies', 'pycron', 'skills')      # everything that is not a test
NAMES = ('forex_snapshot', 'forex_quote')


def reads_of(names=NAMES) -> tuple:
    """Where the names are READ in the sources (an attribute `x.forex_snapshot`, or the bare
    name): file -> how often anywhere in it, and (file, function) -> how often inside that
    function. And the files that spell one of the names as a string of its own, as a dynamic
    lookup would (`getattr(mmr, 'forex_quote')`)."""
    per_file, per_function, as_text = {}, {}, []
    for top in SOURCES:
        for path in sorted((REPO / top).rglob('*.py')):
            name = str(path.relative_to(REPO))
            tree = ast.parse(path.read_text(), filename=str(path))

            def reads(node):
                return sum((isinstance(inner, ast.Attribute) and inner.attr in names)
                           or (isinstance(inner, ast.Name) and inner.id in names) for inner in ast.walk(node))

            if reads(tree):
                per_file[name] = reads(tree)
            for function in ast.walk(tree):
                if isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)) and reads(function):
                    per_function[(name, function.name)] = reads(function)
            as_text += [name for node in ast.walk(tree) if isinstance(node, ast.Constant) and node.value in names]
    return per_file, per_function, as_text


def test_the_only_caller_of_the_two_quote_functions_is_the_forex_command():
    """`MMR.forex_snapshot` and `MMR.forex_quote` are read in one place in the whole source
    tree: the handler of `mmr forex snapshot|quote`, which prints what they return. Nothing
    that places, sizes, values, converts or protects an order reads them, at module level or
    in a function, and no source spells either name as a string for a dynamic lookup. (The
    agent helpers of the same names run that CLI command.)"""
    per_file, per_function, as_text = reads_of()
    assert per_file == {'trader/mmr_cli.py': 2}
    assert per_function == {('trader/mmr_cli.py', '_handle_forex'): 2}
    assert as_text == []


def test_the_only_callers_of_the_pair_lookup_are_the_two_quote_functions():
    """The helper the fix added, `MMR._forex_pair_contract`, is read twice in the whole source
    tree: once in each of the two quote functions. No order path resolves a contract with it."""
    per_file, per_function, as_text = reads_of(('_forex_pair_contract',))
    assert per_file == {'trader/sdk.py': 2}
    assert per_function == {('trader/sdk.py', 'forex_snapshot'): 1, ('trader/sdk.py', 'forex_quote'): 1}
    assert as_text == []


def test_the_quote_commands_put_nothing_at_the_broker_and_leave_a_working_stop_working(tmp_path, monkeypatch):
    """Every quote command, answered or refused, beside a held pair with the operator's stop
    under a stock: no order, no cancel, and the stop is still working afterwards. (What the
    fourth command - one currency alone - answers is not said here: decision 21b.)"""
    world = a_world(tmp_path, monkeypatch, holdings=[(BHP_ASX, 100, 45.0), (EURGBP, 20_000, 0.86)],
                    catalogue=dict(portfolio=[BHP_ASX, EURGBP]))
    try:
        assert typed(world, 'protect', 'BHP', '--stop', 30)['success'] is True
        working = world.working()
        assert working == [(4036812, 'SELL', 100.0, 'STP')]
        answers = quotes(world)                                # asserts, for each: no order, no cancel
        assert [answer['document']['data']['pair'] for answer in answers[:3]] == ['EUR/GBP', 'EUR/USD', 'USD/JPY']
        assert [bool(answer['document']) for answer in answers[4:]] == [False, False]
        assert all('Could not resolve symbol: GBPEUR' in answer['written'] for answer in answers[4:])
        assert len(world.orders) == 1                          # the stop, and nothing since
        assert world.broker.cancels == [] and world.working() == working
    finally:
        world.close()


# ===========================================================================
# 2. An order is the same order with the quotes typed first
# ===========================================================================

ASX = (4036812, 'SMART', 'ASX', 'AUD')
ASX_AS_HELD = (4036812, 'ASX', '', 'AUD')
EUR_GBP = (12087807, 'IDEALPRO', '', 'GBP')
MARKET = ('MKT', None, None, 'DAY', 'global')
STOP = (*ASX_AS_HELD, 'SELL', 100.0, 'STP', None, 30.0, 'GTC', '')
PARTIAL = 'PARTIAL: reduction SUBMITTED; opening REJECTED'
GATE = 'require_proposal_approval is true'
SELL_PAIR = ('sell', 'EURGBP', '--sectype', 'CASH', '--market')
BUY_PAIR = ('buy', 'EURGBP', '--sectype', 'CASH', '--market')
SELL_BASE = ('sell', 'EUR', '--sectype', 'CASH', '--market')


def stock(holding=100, gate=False):
    return dict(holdings=[(BHP_ASX, holding, 45.0)], catalogue=dict(portfolio=[BHP_ASX]), quoted=[(BHP_ADR, 60.0)],
                gate=gate)


def fx(holding=20_000, gate=False, catalogue=None):
    return dict(holdings=[(EURGBP, holding, 0.86)], catalogue=catalogue or dict(portfolio=[EURGBP]), gate=gate)


# name -> the world, the commands typed (the quotes go before each of them), every order the
# broker is sent, the cancels, and a phrase of the last command's answer when it is not a plain
# success. The orders are written out: (conId, route, listing venue, currency, side, quantity,
# type, limit, stop, time in force, owner).
ORDERS = {
    'a plain close': dict(
        world=stock(), commands=[('close', 'BHP', '--yes')], sent=[(*ASX_AS_HELD, 'SELL', 100.0, *MARKET)]),
    'a partial close': dict(
        world=stock(), commands=[('sell', 'BHP', '--market', '--quantity', 40)], sent=[(*ASX, 'SELL', 40.0, *MARKET)]),
    'the cover of a short': dict(
        world=stock(-100), commands=[('buy', 'BHP', '--market', '--quantity', 100)],
        sent=[(*ASX, 'BUY', 100.0, *MARKET)]),
    # (inside one session the sale is routed as the position row `protect` has just read names
    # it - the listing venue, no primary exchange - where a new process routes it through SMART)
    'an exit beside a working stop': dict(
        world=stock(), commands=[('protect', 'BHP', '--stop', 30), ('sell', 'BHP', '--market', '--quantity', 100)],
        sent=[STOP, (*ASX, 'SELL', 100.0, *MARKET)], in_one_session=[STOP, (*ASX_AS_HELD, 'SELL', 100.0, *MARKET)],
        cancels=[1]),
    'a sale across zero': dict(
        world=stock(), commands=[('sell', 'BHP', '--market', '--quantity', 150)],
        sent=[(*ASX, 'SELL', 100.0, *MARKET), (*ASX, 'SELL', 50.0, *MARKET)]),
    'a sale across zero with the proposal gate on (the reduction half)': dict(
        world=stock(gate=True), commands=[('sell', 'BHP', '--market', '--quantity', 150)],
        sent=[(*ASX, 'SELL', 100.0, *MARKET)], says=PARTIAL),
    'an opening buy with the proposal gate on': dict(
        world=stock(gate=True), commands=[('buy', 'BHP', '--market', '--quantity', 10)], sent=[], says=GATE),
    'a close with market data dark': dict(
        world=stock(), dark=True, commands=[('close', 'BHP', '--yes')], sent=[(*ASX_AS_HELD, 'SELL', 100.0, *MARKET)]),
    'the sale of a held pair': dict(
        world=fx(), commands=[(*SELL_PAIR, '--quantity', 20000)], sent=[(*EUR_GBP, 'SELL', 20000.0, *MARKET)]),
    'the sale of part of a held pair': dict(
        world=fx(), commands=[(*SELL_PAIR, '--quantity', 5000)], sent=[(*EUR_GBP, 'SELL', 5000.0, *MARKET)]),
    'the cover of a short pair': dict(
        world=fx(-20_000), commands=[(*BUY_PAIR, '--quantity', 20000)], sent=[(*EUR_GBP, 'BUY', 20000.0, *MARKET)]),
    'a sale of a pair across zero with the proposal gate on (the reduction half)': dict(
        world=fx(gate=True), commands=[(*SELL_PAIR, '--quantity', 30000)],
        sent=[(*EUR_GBP, 'SELL', 20000.0, *MARKET)], says=PARTIAL),
    'the close of a held pair by its conId': dict(
        world=fx(), commands=[('close', '--conid', 12087807, '--yes')], sent=[(*EUR_GBP, 'SELL', 20000.0, *MARKET)]),
    # TODAY (BUG-71, decision 21): a bare base currency is the one stored pair of that base.
    'today, the sale of a held pair typed as its base currency': dict(
        world=fx(), commands=[(*SELL_BASE, '--quantity', 20000)], sent=[(*EUR_GBP, 'SELL', 20000.0, *MARKET)]),
    'the sale of a held future': dict(
        world=dict(holdings=[(ES_DEC, 2, 6000.0)], catalogue=dict(fut=[ES_DEC]),
                   quoted=[(ES_MAR, 6050.0), (ES_JUN, 6100.0)], gate=False),
        commands=[('sell', 'ES', '--sectype', 'FUT', '--market', '--quantity', 2)],
        sent=[(495512563, 'CME', '', 'USD', 'SELL', 2.0, *MARKET)]),
    'the sale of a held option': dict(
        world=dict(holdings=[(AAPL_PUT, 2, 3.5)], catalogue=dict(derivs=[AAPL_PUT]), quoted=[(AAPL_CALL, 4.2)],
                   gate=False),
        commands=[('sell', 'AAPL', '--sectype', 'OPT', '--market', '--quantity', 2)],
        sent=[(700010, 'SMART', '', 'USD', 'SELL', 2.0, *MARKET)]),
}
HOW = ('no quote typed', 'the quotes typed before each command', 'the quotes typed in the same session')


@pytest.mark.parametrize('how', HOW)
@pytest.mark.parametrize('name', sorted(ORDERS))
def test_an_order_is_the_same_order_with_the_quotes_typed_first(tmp_path, monkeypatch, name, how):
    """Each order three ways - nothing typed before it; every quote command typed before each
    of its commands, by one-shot processes; the same inside ONE SDK session, as the REPL has -
    against ONE written-out expectation: the orders the broker is sent, with their contracts,
    the cancels, and the answer. They are the orders the tree before the fix sent. (What a
    session does differently from one-shot processes it does with no quote typed too: the
    differential compared a session without quotes as well.)"""
    order = ORDERS[name]
    world = a_world(tmp_path, monkeypatch, **order['world'])
    session = world.sdk() if how == HOW[2] else None    # None: a new SDK for every command
    try:
        for argv in order['commands']:
            if how != HOW[0]:
                quotes(world, sdk=session)
                if order.get('dark'):
                    world.go_dark()
                    quotes(world, sdk=session)            # ... and none can be had: still nothing at the broker
            elif order.get('dark'):
                world.go_dark()
            answer = typed(world, *argv, sdk=session)
        expected = order.get('in_one_session', order['sent']) if session is not None else order['sent']
        assert rows(world.orders) == expected, answer
        assert world.broker.cancels == order.get('cancels', [])
        if 'says' in order:
            assert answer['success'] is False and order['says'] in answer['said'], answer
        else:
            assert answer['success'] is True, answer
    finally:
        world.close()


def test_the_set_of_orders_is_the_one_that_was_measured():
    assert len(ORDERS) == 16 and len(HOW) == 3
    kinds = ' '.join(sorted(ORDERS))
    for kind in ('plain close', 'partial close', 'cover of a short', 'beside a working stop', 'reduction half',
                 'held pair', 'held future', 'held option', 'market data dark'):
        assert kind in kinds, kind


# ===========================================================================
# 3. A strategy's executor, and an exit after each quote the fix newly refuses
# ===========================================================================

STRATEGY = 'orb_bhp'
TRADED = BHP_ADR                                     # the strategy's 4, beside 100 the operator holds
ADR = (4721, 'SMART', 'NYSE', 'USD')
ENTRY = (*ADR, 'BUY', 4.0, 'MKT', None, None, 'DAY', STRATEGY)
STOP_FOR_4 = (*ADR, 'SELL', 4.0, 'STP', None, 55.2, 'GTC', STRATEGY)        # 8% under the fill at 60
CLOSE_OF_4 = (*ADR, 'SELL', 4.0, 'MKT', None, None, 'DAY', STRATEGY)
CLOSE_OF_100 = (*ADR, 'SELL', 100.0, *MARKET)


@contextlib.contextmanager
def a_strategys_holding(tmp_path, monkeypatch, before_the_entry=lambda world: None):
    """A real ``AutoExecutor`` over the real stack, with the proposal gate on: it opens four
    shares through ``MMR.propose`` / ``approve`` (order 1), they fill at 60 and it protects them
    (order 2). Yields (world, executor, the bar's timestamp) with that stop working."""
    from review.test_review_strategy_contract import TS, make_work
    from trader.strategy.auto_executor import AutoExecutor
    from trader.trading.position_sizing import PortfolioState

    monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '8')
    # The strategy's instrument is the New York ADR, so its bar is an aware instant inside the
    # NYSE's regular session - 10:39 in New York - and the clock is ten seconds after it, in
    # the same zone. (It was the bare 10:39 beside a clock showing those digits in UTC: 06:39
    # in New York, "in session" only because a bar without a zone is read as the venue's own
    # wall clock.)
    bar = TS.tz_localize('America/New_York')
    monkeypatch.setattr(AutoExecutor, '_now_utc',
                        lambda self: (bar + pd.Timedelta(seconds=10)).tz_convert('UTC').to_pydatetime())
    world = a_world(tmp_path, monkeypatch, holdings=[(TRADED, 100, 60.0)],
                    catalogue=dict(downloads=[TRADED], portfolio=[TRADED]), quoted=[(BHP_ASX, 45.0)], gate=True)
    sdk = world.sdk()                                   # the strategy service's SDK: one for its life
    sdk.snapshot = lambda *args, **kwargs: None
    sdk._get_portfolio_state = lambda: PortfolioState()
    executor = AutoExecutor(str(tmp_path / 'executor.duckdb'), paper_trading=True, cooldown_seconds=0,
                            sdk_factory=lambda: sdk)
    world.attach(executor)
    assert executor._worker is threading.current_thread()
    try:
        before_the_entry(world)
        executor._process_signal(make_work(strategy_name=STRATEGY, conid=TRADED['con_id'], quantity=4, bar_ts=bar))
        entry_id = world.broker.sent[-1].order_id
        world.broker.trades[entry_id].orderStatus.avgFillPrice = Decimal('60.0')
        world.broker.fill(entry_id, 4)
        assert world.trader.order_tracker.flush(timeout=5)
        executor.manage_positions()
        executor.manage_positions()
        assert rows(world.orders) == [ENTRY, STOP_FOR_4]
        assert world.working() == [(4721, 'SELL', 4.0, 'STP')] and world.broker.cancels == []
        yield world, executor, bar
    finally:
        executor.intents.journal.close()
        world.close()


def the_strategy_signals_sell(world, executor, ts):
    from review.test_review_strategy_contract import make_work
    from trader.objects import Action
    executor._process_signal(make_work(strategy_name=STRATEGY, conid=TRADED['con_id'], action=Action.SELL,
                                       bar_ts=ts + pd.Timedelta(minutes=1)))


def the_operator_closes(world, executor, ts):
    assert typed(world, 'close', 'BHP', '--yes')['success'] is True


def the_operator_cancels_the_stop(world, executor, ts):
    assert typed(world, 'cancel', 2)['success'] is True
    assert world.trader.order_tracker.flush(timeout=5)
    executor.manage_positions()
    executor.manage_positions()


# name -> what happens after the holding is open and protected (entry: order 1, its stop:
# order 2), the orders the broker is then sent and the cancels.
EXECUTOR_ACTS = {
    'the strategy signals SELL': (the_strategy_signals_sell, [CLOSE_OF_4], [2]),
    'the operator closes the instrument': (the_operator_closes, [CLOSE_OF_4, CLOSE_OF_100], [2]),
    'the operator cancels the stop and the executor puts it back': (
        the_operator_cancels_the_stop, [STOP_FOR_4], [2]),
}


@pytest.mark.parametrize('with_quotes', [False, True], ids=['no quote typed', 'the quotes typed'])
@pytest.mark.parametrize('name', sorted(EXECUTOR_ACTS))
def test_a_strategys_exit_and_its_stop_are_the_same_with_the_quotes_typed(tmp_path, monkeypatch, name, with_quotes):
    """A real ``AutoExecutor`` opens four shares through ``MMR.propose`` / ``approve`` and the
    real stack, with the proposal gate on, and protects them. The quote commands are typed
    before the entry and again while the stop is working; then the strategy's own SELL, an
    operator's `mmr close` (handed to the executor) or the repair of a cancelled stop. The
    stop is never touched by a quote, and every order and cancel is what it is with no quote."""
    act, sent, cancels = EXECUTOR_ACTS[name]
    with a_strategys_holding(tmp_path, monkeypatch, before_the_entry=quotes if with_quotes else lambda world: None) as (
            world, executor, ts):
        if with_quotes:
            quotes(world)
        assert world.working() == [(4721, 'SELL', 4.0, 'STP')] and world.broker.cancels == []
        act(world, executor, ts)
        assert rows(world.orders[2:]) == sent
        assert world.broker.cancels == cancels
        assert executor.state.open_position(STRATEGY, TRADED['con_id']) is not None      # nothing has filled


NEWLY_REFUSED = {
    # what is typed -> what the refusal says, and the exit typed right after it
    'a pair IB lists the other way round (snapshot), then the pair sold spelled whole': (
        ('forex', 'snapshot', 'GBPEUR', '--source', 'ib'), 'Could not resolve symbol: GBPEUR',
        (*SELL_PAIR, '--quantity', 20000)),
    'a pair IB lists the other way round (quote), then the pair closed by conId': (
        ('forex', 'quote', 'GBP', 'EUR', '--source', 'ib'), 'Could not resolve symbol: GBPEUR',
        ('close', '--conid', 12087807, '--yes')),
    'a pair IB does not list in its quote currency (snapshot), then the pair closed by conId': (
        ('forex', 'snapshot', 'EURJPY', '--source', 'ib'), 'Could not resolve symbol: EURJPY',
        ('close', '--conid', 12087807, '--yes')),
}


@pytest.mark.parametrize('gate', [False, True], ids=['gate off', 'proposal gate on'])
@pytest.mark.parametrize('name', sorted(NEWLY_REFUSED))
def test_an_exit_goes_out_right_after_a_quote_the_fix_newly_refuses(tmp_path, monkeypatch, name, gate):
    """The states in which the fix refuses where the old code answered with another pair's
    quote (GBP.USD under the label GBP/EUR; the held EUR.GBP under the label EUR/JPY). The
    refusal is a failed quote and nothing else: no order, no cancel. The exit of the held pair
    typed right after it - spelled whole or by conId - is placed, with the proposal gate on as
    well: it is a reduction."""
    quote, refusal, exit_command = NEWLY_REFUSED[name]
    world = a_world(tmp_path, monkeypatch, **fx(gate=gate))
    try:
        refused = typed(world, *quote)
        assert refused['document'] == {} and refusal in refused['written'], refused
        assert refused['orders'] == [] and refused['cancels'] == []
        answer = typed(world, *exit_command)
        assert answer['success'] is True, answer
        assert rows(world.orders) == [(*EUR_GBP, 'SELL', 20000.0, *MARKET)]
        assert world.broker.cancels == []
    finally:
        world.close()


# ===========================================================================
# 4. A row filed under a pair's six letters, and exits that do not rest on a bare base
# ===========================================================================

@pytest.mark.parametrize('gate', [False, True], ids=['gate off', 'proposal gate on'])
@pytest.mark.parametrize('quote', [('forex', 'snapshot', 'EURGBP', '--source', 'ib'),
                                   ('forex', 'quote', 'EUR', 'GBP', '--source', 'ib')], ids=['snapshot', 'quote'])
@pytest.mark.parametrize('row', ['an integer conId', 'the row a CSV import files'])
def test_a_row_filed_under_the_six_letters_changes_neither_the_quote_nor_the_exit_typed_after_it(
        tmp_path, monkeypatch, row, quote, gate):
    """A catalogue row whose symbol is `EURGBP` beside the held EUR.GBP. A quote never asks
    the catalogue for the six letters, so the quote of the pair is the held pair's own - as it
    was before the fix, by way of the base - and the exit typed after it, by conId or (today,
    BUG-71) as the base currency, is placed for the held pair, with the proposal gate on as
    well. (The first version of the fix asked for the six letters, was answered with the row
    and refused the quote.) While such a row is stored the pair SPELLED WHOLE is an order for
    the row, or - the imported row - no order, on the tree before the fix as well."""
    exit_command = ('close', '--conid', 12087807, '--yes') if quote[1] == 'snapshot' else (
        *SELL_BASE, '--quantity', 20000)
    world = a_world(tmp_path, monkeypatch, **fx(
        gate=gate, catalogue=dict(portfolio=[EURGBP], imported=[SIX_LETTERS]) if row == 'an integer conId' else None))
    try:
        if row != 'an integer conId':
            import_the_six_letter_row(world)
        answered = typed(world, *quote)
        assert answered['document']['data']['pair'] == 'EUR/GBP'
        assert answered['document']['data']['last'] == 0.86                  # the held pair's quote, not the row's
        assert answered['orders'] == [] and answered['cancels'] == []
        answer = typed(world, *exit_command)
        assert answer['success'] is True, answer
        assert rows(world.orders) == [(*EUR_GBP, 'SELL', 20000.0, *MARKET)]
        assert world.broker.cancels == []
    finally:
        world.close()


@pytest.mark.parametrize('before_the_removal', ['nothing', 'the quotes'])
def test_a_removed_six_letter_row_does_not_answer_a_later_order_because_a_quote_was_typed(
        tmp_path, monkeypatch, before_the_removal):
    """A row filed under `EURGBP` with an integer conId is in the catalogue (while it is there,
    `sell EURGBP --sectype CASH` is an order for IT on either tree: local-first, BUG-71).
    Another process removes it; `sell EURGBP` is typed. With nothing typed before, the removal
    is seen, the pair is asked of IB and the holding is sold. With the quotes typed before, the
    same: a quote asks the catalogue for `EUR`, never for `EURGBP`, so it leaves nothing
    behind that could answer for the text. (The first version of the fix asked for `EURGBP`:
    the service remembered the row, and the later sell was an order for the removed row - an
    opening short of conId 999001 - instead of the exit.)"""
    world = a_world(tmp_path, monkeypatch, **fx(catalogue=dict(portfolio=[EURGBP], imported=[SIX_LETTERS])))
    try:
        if before_the_removal == 'the quotes':
            quotes(world, commands=QUOTES_OF_PAIRS)
        another_process_removes(world, 'imported', 'EURGBP')
        assert typed(world, *SELL_PAIR, '--quantity', 20000)['success'] is True
        assert rows(world.orders) == [(*EUR_GBP, 'SELL', 20000.0, *MARKET)]
        assert world.broker.cancels == []
    finally:
        world.close()


@pytest.mark.parametrize('before_the_removal', ['nothing', 'a quote of the pair', 'an attempt to sell the pair'])
def test_today_the_row_a_csv_import_files_is_remembered_after_an_order_for_its_text_never_after_a_quote(
        tmp_path, monkeypatch, before_the_removal):
    """The same with the row `mmr universe import` really files (a TEXT conId, BUG-91). While
    such a row is stored, `sell EURGBP --sectype CASH` is refused on either tree ('No exact
    contract': the catalogue answers the text, the resolver never matches a conId that is not
    an int). Another process removes the row:

      * nothing typed before: the removal is seen, the pair is asked of IB, the holding is sold;
      * a quote of the pair typed before (answered, with the held pair's quote): the same - a
        quote does not ask for the six letters. (The first version of the fix did: its quote
        was refused, the service remembered the row, and the spelled exit stayed refused.)
      * TODAY (BUG-96; decisions 46 and 28 end it), pinned by name: an attempt to SELL the
        pair typed before (refused) makes trader_service remember the row, and the sell is
        refused again - on the tree before the fix as well. `mmr close` places the exit, and
        the spelled sell is placed again once the service has written a universe itself."""
    world = a_world(tmp_path, monkeypatch, **fx())
    sell = (*SELL_PAIR, '--quantity', 20000)
    no_contract = "No exact contract for 'EURGBP'"
    try:
        import_the_six_letter_row(world)
        if before_the_removal == 'a quote of the pair':
            answered = typed(world, 'forex', 'snapshot', 'EURGBP', '--source', 'ib')
            assert answered['document']['data']['pair'] == 'EUR/GBP'
        elif before_the_removal == 'an attempt to sell the pair':
            refused = typed(world, *sell)
            assert refused['success'] is False and no_contract in refused['said']
        another_process_removes(world, 'imported', 'EURGBP')
        answer = typed(world, *sell)
        if before_the_removal != 'an attempt to sell the pair':
            assert answer['success'] is True
            assert rows(world.orders) == [(*EUR_GBP, 'SELL', 20000.0, *MARKET)]
        else:
            assert answer['success'] is False and no_contract in answer['said']
            assert world.orders == []
            # `mmr close` never asked the catalogue for the text ...
            assert typed(world, 'close', '--conid', 12087807, '--quantity', 5000, '--yes')['success'] is True
            # ... and the row stops answering when the service writes a universe itself
            the_service_writes_a_universe(world)
            assert typed(world, *SELL_PAIR, '--quantity', 1000)['success'] is True
            assert rows(world.orders) == [(*EUR_GBP, 'SELL', 5000.0, *MARKET), (*EUR_GBP, 'SELL', 1000.0, *MARKET)]
        assert world.broker.cancels == []
    finally:
        world.close()


@pytest.mark.parametrize('exit_command', [(*SELL_PAIR, '--quantity', 20000), ('close', '--conid', 12087807, '--yes'),
                                          ('close', 'EUR', '--yes')], ids=['spelled whole', 'close by conId',
                                                                           'close by its symbol'])
def test_the_same_holding_is_still_exited_by_close_and_spelled_whole_after_the_row_is_removed(
        tmp_path, monkeypatch, exit_command):
    """... with the quotes typed, the row removed by another process and the proposal gate on:
    every exit that does not rest on what a bare base currency means goes out for the held pair."""
    world = a_world(tmp_path, monkeypatch, **fx(gate=True))
    try:
        quotes(world)
        another_process_removes(world, 'portfolio', 'EUR')
        assert typed(world, *exit_command)['success'] is True
        assert rows(world.orders) == [(*EUR_GBP, 'SELL', 20000.0, *MARKET)]
    finally:
        world.close()


# ===========================================================================
# 5. TODAY: a quote, then another process's catalogue edit, then an order
# ===========================================================================

EUR_USD = (12087792, 'IDEALPRO', '', 'USD')           # the pair a bare `EUR` is completed with: not held
APPROVED = ('MKT', None, None, 'DAY', 'proposal')
BUY_BASE = ('buy', 'EUR', '--sectype', 'CASH', '--market')


class Typing:
    """The commands of one sequence, typed by one-shot processes (a new SDK for each, as `mmr
    <command>` has) or inside ONE SDK session (as the REPL has) - with the quote commands at
    the point the sequence names, or without them."""

    def __init__(self, world: World, how: str):
        self.world = world
        self.with_quotes = how != HOW[0]
        self.session = world.sdk() if how == HOW[2] else None
        self.answer: dict = {}

    def quotes(self):
        if self.with_quotes:
            quotes(self.world, sdk=self.session, commands=QUOTES_OF_PAIRS)

    def cmd(self, *argv, by_another_process=False) -> dict:
        self.answer = typed(self.world, *argv, sdk=None if by_another_process else self.session)
        return self.answer


def the_usd_pair_is_added_then_the_base_is_sold(t: Typing):
    t.quotes()
    t.cmd('universe', 'add', 'fx', 'EURUSD', '--sectype', 'CASH', by_another_process=True)      # the real command
    assert t.world.catalogue() == {'portfolio': [EUR_GBP], 'fx': [EUR_USD]}
    t.cmd(*SELL_BASE, '--quantity', 20000)


def the_row_is_removed_by_the_cli_then_the_short_is_covered_by_the_base(t: Typing):
    t.quotes()
    t.cmd('universe', 'remove', 'portfolio', 'EUR', by_another_process=True)                    # the real command
    assert t.world.catalogue() == {'portfolio': []}
    t.cmd(*BUY_BASE, '--quantity', 20000)


def the_row_is_removed_then_the_base_is_sold(quantity):
    def act(t: Typing):
        t.quotes()
        another_process_removes(t.world, 'portfolio', 'EUR')
        t.cmd(*SELL_BASE, '--quantity', quantity)
    return act


def the_row_is_removed_then_the_base_is_proposed_and_approved(t: Typing):
    t.quotes()
    another_process_removes(t.world, 'portfolio', 'EUR')
    proposed = t.cmd('propose', 'EUR', 'SELL', '--sectype', 'CASH', '--market', '--quantity', 20000)
    t.cmd('approve', proposed['document']['data']['proposal_id'])


def the_universe_is_emptied_then_the_base_is_sold(t: Typing):
    t.quotes()
    # `universe create portfolio` was the step that emptied it (BUG-97). The real command
    # refuses a name that is taken (decision 9), so another process writes the empty one.
    t.cmd('universe', 'create', 'portfolio', by_another_process=True)
    assert t.world.catalogue() == {'portfolio': [EUR_GBP]}
    another_process(t.world).update(Universe('portfolio', []))
    assert t.world.catalogue() == {'portfolio': []}
    t.cmd(*SELL_BASE, '--quantity', 20000)


def the_row_is_replaced_by_the_usd_pair_then_the_base_is_sold(t: Typing):
    t.quotes()
    another_process_removes(t.world, 'portfolio', 'EUR')
    another_process(t.world).insert('portfolio', definition(**EURUSD))
    t.cmd(*SELL_BASE, '--quantity', 20000)


def a_limit_exit_is_working_the_row_is_removed_then_the_base_is_sold_at_market(t: Typing):
    t.cmd(*SELL_PAIR[:-1], '--limit', 0.95, '--quantity', 20000)
    assert t.world.working() == [(12087807, 'SELL', 20000.0, 'LMT')]
    t.quotes()
    assert t.world.working() == [(12087807, 'SELL', 20000.0, 'LMT')]         # a quote does not touch it
    another_process_removes(t.world, 'portfolio', 'EUR')
    t.cmd(*SELL_BASE, '--quantity', 20000)


def half_is_sold_the_usd_pair_is_added_then_the_other_half_is_sold(t: Typing):
    t.cmd(*SELL_BASE, '--quantity', 10000)
    t.world.broker.fill(t.world.broker.sent[-1].order_id)
    assert t.world.trader.order_tracker.flush(timeout=5)
    the_service_writes_a_universe(t.world)                    # it forgets what the first sale made it remember
    t.quotes()
    another_process(t.world).insert('fx', definition(**EURUSD))
    t.cmd(*SELL_BASE, '--quantity', 10000)


def the_six_letter_row_is_removed_then_the_short_is_covered_spelled_whole(t: Typing):
    t.quotes()
    another_process_removes(t.world, 'junk', 'EURGBP')
    t.cmd(*BUY_PAIR, '--quantity', 20000)


def the_six_letter_row_is_removed_then_the_pair_is_proposed_and_approved(t: Typing):
    t.quotes()
    another_process_removes(t.world, 'junk', 'EURGBP')
    proposed = t.cmd('propose', 'EURGBP', 'SELL', '--sectype', 'CASH', '--market', '--quantity', 20000)
    t.cmd('approve', proposed['document']['data']['proposal_id'])


SELL_20000, BUY_20000 = (*EUR_GBP, 'SELL', 20000.0, *MARKET), (*EUR_GBP, 'BUY', 20000.0, *MARKET)
SELL_10000 = (*EUR_GBP, 'SELL', 10000.0, *MARKET)
LIMIT_EXIT = (*EUR_GBP, 'SELL', 20000.0, 'LMT', 0.95, None, 'DAY', 'global')
AMBIGUOUS = "Ambiguous contract 'EUR': conIds [12087807, 12087792]"
WITH_A_SIX_LETTER_ROW = dict(portfolio=[EURGBP], junk=[SIX_LETTERS])

# name -> the world (20,000 EUR.GBP held, or short), the sequence, and what reaches the broker
# when the quotes are typed where the sequence says: the orders, the cancels, a phrase of the
# last answer when it is not a plain success. That is what the tree BEFORE the fix sent, from
# the measured run. `without` is the same sequence with no quote typed, on either tree.
# (The label in brackets is the scenario's name in the review that found these.)
SEQUENCES = {
    "the held pair's row is removed; its base is sold": dict(
        world=fx(), act=the_row_is_removed_then_the_base_is_sold(20000), sent=[SELL_20000],
        without=dict(sent=[(*EUR_USD, 'SELL', 20000.0, *MARKET)])),
    "the held pair's row is removed; its base is sold (proposal gate on)": dict(
        world=fx(gate=True), act=the_row_is_removed_then_the_base_is_sold(20000), sent=[SELL_20000],
        without=dict(sent=[], says=GATE)),
    '[R01] `mmr universe add fx EURUSD`; the base is sold': dict(
        world=fx(), act=the_usd_pair_is_added_then_the_base_is_sold, sent=[SELL_20000],
        without=dict(sent=[], says=AMBIGUOUS)),
    '[R01g] `mmr universe add fx EURUSD`; the base is sold (proposal gate on)': dict(
        world=fx(gate=True), act=the_usd_pair_is_added_then_the_base_is_sold, sent=[SELL_20000],
        without=dict(sent=[], says=AMBIGUOUS)),
    '[R02] a short pair; `mmr universe remove portfolio EUR`; covered by the base (proposal gate on)': dict(
        world=fx(-20_000, gate=True), act=the_row_is_removed_by_the_cli_then_the_short_is_covered_by_the_base,
        sent=[BUY_20000], without=dict(sent=[], says=GATE)),
    '[R03] the row is removed; 30,000 of the 20,000 held are sold by the base (proposal gate on)': dict(
        world=fx(gate=True), act=the_row_is_removed_then_the_base_is_sold(30000), sent=[SELL_20000], says=PARTIAL,
        without=dict(sent=[], says=GATE)),
    '[R03n] the row is removed; 30,000 of the 20,000 held are sold by the base': dict(
        world=fx(), act=the_row_is_removed_then_the_base_is_sold(30000), sent=[SELL_20000, SELL_10000],
        without=dict(sent=[(*EUR_USD, 'SELL', 30000.0, *MARKET)])),
    '[R04] the row is removed; the base is proposed and approved (proposal gate on)': dict(
        world=fx(gate=True), act=the_row_is_removed_then_the_base_is_proposed_and_approved,
        sent=[(*EUR_GBP, 'SELL', 20000.0, *APPROVED)], without=dict(sent=[(*EUR_USD, 'SELL', 20000.0, *APPROVED)])),
    '[R05] the universe is written over empty; the base is sold (proposal gate on)': dict(
        world=fx(gate=True), act=the_universe_is_emptied_then_the_base_is_sold, sent=[SELL_20000],
        without=dict(sent=[], says=GATE)),
    '[R06] the row is replaced by the USD pair; the base is sold (proposal gate on)': dict(
        world=fx(gate=True), act=the_row_is_replaced_by_the_usd_pair_then_the_base_is_sold, sent=[SELL_20000],
        without=dict(sent=[], says=GATE)),
    '[R07] a limit exit is working; the row is removed; the base is sold at market': dict(
        world=fx(), act=a_limit_exit_is_working_the_row_is_removed_then_the_base_is_sold_at_market,
        sent=[LIMIT_EXIT, SELL_20000], cancels=[1],
        without=dict(sent=[LIMIT_EXIT, (*EUR_USD, 'SELL', 20000.0, *MARKET)])),
    '[R07g] a limit exit is working; the row is removed; the base is sold at market (proposal gate on)': dict(
        world=fx(gate=True), act=a_limit_exit_is_working_the_row_is_removed_then_the_base_is_sold_at_market,
        sent=[LIMIT_EXIT, SELL_20000], cancels=[1], without=dict(sent=[LIMIT_EXIT], says=GATE)),
    '[R08] a short pair; a six-letter row is removed; covered spelled whole (proposal gate on)': dict(
        world=fx(-20_000, gate=True, catalogue=WITH_A_SIX_LETTER_ROW),
        act=the_six_letter_row_is_removed_then_the_short_is_covered_spelled_whole, sent=[BUY_20000],
        without=dict(sent=[BUY_20000])),
    '[R09] a six-letter row is removed; the pair is proposed and approved (proposal gate on)': dict(
        world=fx(gate=True, catalogue=WITH_A_SIX_LETTER_ROW),
        act=the_six_letter_row_is_removed_then_the_pair_is_proposed_and_approved,
        sent=[(*EUR_GBP, 'SELL', 20000.0, *APPROVED)], without=dict(sent=[(*EUR_GBP, 'SELL', 20000.0, *APPROVED)])),
    '[R11] half is sold by the base and fills; the USD pair is added; the other half (proposal gate on)': dict(
        world=fx(gate=True), act=half_is_sold_the_usd_pair_is_added_then_the_other_half_is_sold,
        sent=[SELL_10000, SELL_10000], without=dict(sent=[SELL_10000], says=AMBIGUOUS)),
}


@pytest.mark.parametrize('how', HOW)
@pytest.mark.parametrize('name', sorted(SEQUENCES))
def test_today_the_order_after_a_quote_and_another_processs_catalogue_edit_is_the_one_sent_before_the_fix(
        tmp_path, monkeypatch, name, how):
    """TODAY's sequences, pinned by name - every one in which the first version of the fix
    changed what reached the broker. An IB-source quote is typed; ANOTHER process edits the
    catalogue (`mmr universe add / remove`, or rows removed or replaced); an order
    is typed by the bare base currency, or - beside a row filed under the six letters -
    spelled whole.

    trader_service remembers what its catalogue answered until it writes a universe itself
    (BUG-96; decision 46 ends that), and a quote of a pair asks it for the pair's BASE
    currency, as `sell EUR --sectype CASH` does. So with the quotes typed the later order is
    answered from memory with the held pair's row: the exit, the cover, the reduction half or
    the approved exit goes out for the HELD pair. Those are the orders written out, and they
    are what the tree before the fix sent. The first version of the fix asked for the
    six-letter text instead; the order then got what it gets with no quote typed (`without`):
    a refusal - 'Ambiguous contract', or the proposal gate refusing what had become an opening
    of EUR.USD - or, gate off or under an approval, an opening short of EUR.USD while the held
    pair and its resting exit stayed.

    Nothing here says a bare base SHOULD mean the stored pair (BUG-71: decision 21b refuses
    the spelling, and these sequences then end in that refusal with or without a quote).
    What this unit owes is that a quote does to the order exactly what it did before the fix."""
    sequence = SEQUENCES[name]
    world = a_world(tmp_path, monkeypatch, **sequence['world'])
    try:
        typing = Typing(world, how)
        sequence['act'](typing)
        expected = sequence if typing.with_quotes else sequence['without']
        assert rows(world.orders) == expected['sent'], typing.answer
        assert world.broker.cancels == expected.get('cancels', [])
        if 'says' in expected:
            assert typing.answer['success'] is False and expected['says'] in typing.answer['said'], typing.answer
        else:
            assert typing.answer['success'] is True, typing.answer
    finally:
        world.close()


def test_the_sequences_are_the_ones_that_were_measured():
    assert len(SEQUENCES) == 15
    labels = [name.split(']')[0][1:] for name in SEQUENCES if name.startswith('[')]
    assert labels == ['R01', 'R01g', 'R02', 'R03', 'R03n', 'R04', 'R05', 'R06', 'R07', 'R07g', 'R08', 'R09', 'R11']
    # in every one but the two with a six-letter row, the quote is what the sequence turns on
    same = [name for name, sequence in SEQUENCES.items() if sequence['without']['sent'] == sequence['sent']]
    assert [name.split(']')[0][1:] for name in same] == ['R08', 'R09']
    # the quote commands of these sections name pairs only: six letters, or two currencies
    assert all(len(command[2].replace('/', '').replace('C:', '')) == (6 if command[1] == 'snapshot' else 3)
               for command in QUOTES_OF_PAIRS)


# ===========================================================================
# 6. TODAY: the same for a strategy's executor and a digits-only text
# ===========================================================================

FOUR_DIGITS = [('forex', 'snapshot', '4721', '--source', 'ib'), ('forex', 'quote', '4721', 'USD', '--source', 'ib')]
SIX_DIGITS = [('forex', 'snapshot', '004721', '--source', 'ib'), ('forex', 'quote', '004', '721', '--source', 'ib')]
# name -> the digits-only quote commands typed, what happens after the strategy's instrument
# has been removed from the catalogue by another process, and - with the quotes typed - the
# orders the broker is then sent, the cancels and what is working at the end. As measured on
# the tree before the fix. `without`: the same with no quote typed, on either tree.
DIGITS = {
    '[E11] `forex snapshot 4721`; the rows are removed; the strategy signals SELL': dict(
        quotes=FOUR_DIGITS, act=the_strategy_signals_sell, sent=[CLOSE_OF_4], cancels=[2],
        working=[(4721, 'SELL', 4.0, 'MKT')], without=dict(sent=[], cancels=[], working=[(4721, 'SELL', 4.0, 'STP')])),
    '[E12] `forex snapshot 4721`; the rows are removed; the operator cancels the stop': dict(
        quotes=FOUR_DIGITS, act=the_operator_cancels_the_stop, sent=[STOP_FOR_4], cancels=[2],
        working=[(4721, 'SELL', 4.0, 'STP')], without=dict(sent=[], cancels=[2], working=[])),
    '[E13] `forex snapshot 004721`; the rows are removed; the strategy signals SELL': dict(
        quotes=SIX_DIGITS, act=the_strategy_signals_sell, sent=[], cancels=[],
        working=[(4721, 'SELL', 4.0, 'STP')], without=dict(sent=[], cancels=[], working=[(4721, 'SELL', 4.0, 'STP')])),
}


@pytest.mark.parametrize('with_quotes', [False, True], ids=['no quote typed', 'the quotes typed'])
@pytest.mark.parametrize('name', sorted(DIGITS))
def test_today_a_strategys_exit_after_a_digits_only_quote_and_a_catalogue_edit_is_the_one_sent_before_the_fix(
        tmp_path, monkeypatch, name, with_quotes):
    """TODAY's sequences, pinned by name - the three in which the first version of the fix
    changed what a strategy's executor sent. The executor holds 4 BHP (conId 4721) with its
    stop. The service writes a universe (so it remembers nothing), a digits-only text is typed
    into a quote command, another process removes the instrument's rows from the catalogue,
    and then the strategy signals SELL - or the operator cancels the stop and the executor's
    management pass repairs it.

    The executor finds its instrument by conId, and with the rows gone it finds none: no
    close ('conId 4721 not found in universe DB'), no stop repair (`without`; decision 46: a
    holding's exit must not depend on a row an operator can delete). Typed into the CLI,
    `4721` is refused as ambiguous by the numeric-symbol guard - which asked the catalogue
    for conId 4721, the executor's own question, so the service REMEMBERS the row and the
    close and the repair go out [E11, E12]. `004721` is read as a pair of two three-digit
    texts and the guard asks for conId 4: nothing is remembered and nothing goes out [E13].

    That is what the tree before the fix did, and what a quote must go on doing. The first
    version of the fix handed the guard the pair's whole text instead of its base: `4721USD`
    is not digits and asked nothing, so the close of [E11] and the stop of [E12] were no
    longer sent, and `004721` asked for conId 4721, so [E13] sent a close the tree before the
    fix did not."""
    case = DIGITS[name]
    with a_strategys_holding(tmp_path, monkeypatch) as (world, executor, ts):
        the_service_writes_a_universe(world)
        if with_quotes:
            answers = quotes(world, commands=case['quotes'])
            assert all(answer['document'] == {} for answer in answers)          # each is refused, as before the fix
        for universe in ('downloads', 'portfolio'):
            another_process_removes(world, universe, 'BHP')
        case['act'](world, executor, ts)
        expected = case if with_quotes else case['without']
        assert rows(world.orders[2:]) == expected['sent']
        assert world.broker.cancels == expected['cancels']
        assert world.working() == expected['working']
        assert executor.state.open_position(STRATEGY, TRADED['con_id']) is not None      # nothing has filled
