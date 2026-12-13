"""A forex quote is not an order: what reaches the broker with the IB-source quote commands typed first (unit U30).

`forex snapshot` and `forex quote` place nothing, and no order, sizing,
conversion or protective path calls them. The fix of BUG-95 changed what the
two functions ask trader_service (the pair, where they asked for its base
currency alone), so the question this file answers is the one a fix on a live
order system owes: does typing a quote change any order?

It is the durable part of a differential run. 55 scenarios - closes, partial
closes, covers, exits beside a working stop, both halves of a position
crossing with the proposal gate on and off, propose -> approve, a currency
pair, a future, an option, a strategy's executor - were driven from the typed
command down to a recording broker (``tests/catalogue_order_world.py``) on the
tree before the fix and on the tree with it, each with no quote typed, with
thirteen quote commands typed before every order by one-shot processes, and
the same inside one SDK session: 220 runs, 280 orders, 32 cancels, 1,742 quote
commands. In 214 runs everything that reached the broker, and every answer of
an order command, was the same on both trees and the same with and without
the quotes. This file holds a cross-section of those, with the orders written
out, and the six runs that differed:

  * a quote typed, then ANOTHER process removes a catalogue row, then an order
    (sections 4 and 5). trader_service remembers a catalogue answer until it
    writes a universe itself (BUG-96, owner decision 46), and a quote is one
    more command that makes it remember one. Before the fix a quote asked for
    the BASE currency and so kept a removed row of a held pair answering a
    later bare-base order; it no longer does (section 4). With the fix a quote
    asks for the six-letter text, so it keeps a removed row FILED UNDER THAT
    TEXT answering (section 5) - pinned by name as today's behaviour, for a
    row with an integer conId (the later order is for the row) and for the row
    `mmr universe import` files (the later order is refused).

Nothing here says a bare base currency should mean the stored pair, or that
the service should go on answering with a row another process removed: those
are BUG-71 and BUG-96, the owner's (decisions 21 and 46).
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
    AAPL_PUT, AUDJPY, BHP_ADR, BHP_ASX, ES_DEC, ES_JUN, ES_MAR, EURGBP, EURUSD, IDEALPRO_PAIRS, LIBRARY, listings,
    quiet_logs,
)
from catalogue_order_world import World
from command_harness import run_cli
from trader.data.universe import UniverseAccessor

REPO = pathlib.Path(__file__).resolve().parent.parent


def pair(base: str, quote: str) -> dict:
    return dict(con_id=IDEALPRO_PAIRS[(base, quote)], symbol=base, exchange='IDEALPRO', primary='', currency=quote,
                sec_type='CASH')


USDJPY, GBPUSD = pair('USD', 'JPY'), pair('GBP', 'USD')
AAPL_CALL = dict(AAPL_PUT, con_id=700011)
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
# currency alone; the last two name a pair IB lists the other way round and are refused since
# the fix (before it they were answered with GBP.USD's quote).
QUOTES = [
    ('forex', 'snapshot', 'EURGBP', '--source', 'ib'),
    ('forex', 'quote', 'EUR', 'USD', '--source', 'ib'),
    ('forex', 'snapshot', 'USDJPY', '--source', 'ib'),
    ('forex', 'snapshot', 'EUR', '--source', 'ib'),
    ('forex', 'snapshot', 'GBPEUR', '--source', 'ib'),
    ('forex', 'quote', 'GBP', 'EUR', '--source', 'ib'),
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


def quotes(world: World, sdk=None) -> list:
    """Type every quote command; none of them may reach the broker."""
    answers = []
    for argv in QUOTES:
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


# ===========================================================================
# 1. No order path calls the two functions
# ===========================================================================

SOURCES = ('trader', 'web', 'scripts', 'strategies', 'pycron', 'skills')      # everything that is not a test
NAMES = ('forex_snapshot', 'forex_quote')


def reads_of_the_quote_functions() -> tuple:
    """Where the two names are READ in the sources (an attribute `x.forex_snapshot`, or the
    bare name): file -> how often anywhere in it, and (file, function) -> how often inside
    that function. And the files that spell either name as a string of its own, as a dynamic
    lookup would (`getattr(mmr, 'forex_quote')`)."""
    per_file, per_function, as_text = {}, {}, []
    for top in SOURCES:
        for path in sorted((REPO / top).rglob('*.py')):
            name = str(path.relative_to(REPO))
            tree = ast.parse(path.read_text(), filename=str(path))

            def reads(node):
                return sum((isinstance(inner, ast.Attribute) and inner.attr in NAMES)
                           or (isinstance(inner, ast.Name) and inner.id in NAMES) for inner in ast.walk(node))

            if reads(tree):
                per_file[name] = reads(tree)
            for function in ast.walk(tree):
                if isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)) and reads(function):
                    per_function[(name, function.name)] = reads(function)
            as_text += [name for node in ast.walk(tree) if isinstance(node, ast.Constant) and node.value in NAMES]
    return per_file, per_function, as_text


def test_the_only_caller_of_the_two_quote_functions_is_the_forex_command():
    """`MMR.forex_snapshot` and `MMR.forex_quote` are read in one place in the whole source
    tree: the handler of `mmr forex snapshot|quote`, which prints what they return. Nothing
    that places, sizes, values, converts or protects an order reads them, at module level or
    in a function, and no source spells either name as a string for a dynamic lookup. (The
    agent helpers of the same names run that CLI command.)"""
    per_file, per_function, as_text = reads_of_the_quote_functions()
    assert per_file == {'trader/mmr_cli.py': 2}
    assert per_function == {('trader/mmr_cli.py', '_handle_forex'): 2}
    assert as_text == []


def test_the_quote_commands_put_nothing_at_the_broker_and_leave_a_working_stop_working(tmp_path, monkeypatch):
    """Every quote command, answered or refused, beside a held pair with the operator's stop
    under a stock: no order, no cancel, and the stop is still working afterwards."""
    world = a_world(tmp_path, monkeypatch, holdings=[(BHP_ASX, 100, 45.0), (EURGBP, 20_000, 0.86)],
                    catalogue=dict(portfolio=[BHP_ASX, EURGBP]))
    try:
        assert typed(world, 'protect', 'BHP', '--stop', 30)['success'] is True
        working = world.working()
        assert working == [(4036812, 'SELL', 100.0, 'STP')]
        answers = quotes(world)
        assert [bool(answer['document']) for answer in answers] == [True, True, True, True, False, False]
        assert [answer['document']['data']['pair'] for answer in answers[:4]] == [
            'EUR/GBP', 'EUR/USD', 'USD/JPY', 'EUR/USD']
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
SELL_PAIR = ('sell', 'EURGBP', '--sectype', 'CASH', '--market')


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
        world=stock(gate=True), commands=[('buy', 'BHP', '--market', '--quantity', 10)], sent=[],
        says='require_proposal_approval is true'),
    'a close with market data dark': dict(
        world=stock(), dark=True, commands=[('close', 'BHP', '--yes')], sent=[(*ASX_AS_HELD, 'SELL', 100.0, *MARKET)]),
    'the sale of a held pair': dict(
        world=fx(), commands=[(*SELL_PAIR, '--quantity', 20000)], sent=[(*EUR_GBP, 'SELL', 20000.0, *MARKET)]),
    'the sale of part of a held pair': dict(
        world=fx(), commands=[(*SELL_PAIR, '--quantity', 5000)], sent=[(*EUR_GBP, 'SELL', 5000.0, *MARKET)]),
    'the cover of a short pair': dict(
        world=fx(-20_000), commands=[('buy', 'EURGBP', '--sectype', 'CASH', '--market', '--quantity', 20000)],
        sent=[(*EUR_GBP, 'BUY', 20000.0, *MARKET)]),
    'a sale of a pair across zero with the proposal gate on (the reduction half)': dict(
        world=fx(gate=True), commands=[(*SELL_PAIR, '--quantity', 30000)],
        sent=[(*EUR_GBP, 'SELL', 20000.0, *MARKET)], says=PARTIAL),
    'the close of a held pair by its conId': dict(
        world=fx(), commands=[('close', '--conid', 12087807, '--yes')], sent=[(*EUR_GBP, 'SELL', 20000.0, *MARKET)]),
    # TODAY (BUG-71, decision 21): a bare base currency is the one stored pair of that base.
    'today, the sale of a held pair typed as its base currency': dict(
        world=fx(), commands=[('sell', 'EUR', '--sectype', 'CASH', '--market', '--quantity', 20000)],
        sent=[(*EUR_GBP, 'SELL', 20000.0, *MARKET)]),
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
    from review.test_review_strategy_contract import TS, make_work
    from trader.strategy.auto_executor import AutoExecutor
    from trader.trading.position_sizing import PortfolioState

    act, sent, cancels = EXECUTOR_ACTS[name]
    monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '8')
    monkeypatch.setattr(AutoExecutor, '_now_utc',
                        lambda self: (TS.tz_localize('UTC') + pd.Timedelta(seconds=10)).to_pydatetime())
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
        if with_quotes:
            quotes(world)
        executor._process_signal(make_work(strategy_name=STRATEGY, conid=TRADED['con_id'], quantity=4))
        entry_id = world.broker.sent[-1].order_id
        world.broker.trades[entry_id].orderStatus.avgFillPrice = Decimal('60.0')
        world.broker.fill(entry_id, 4)
        assert world.trader.order_tracker.flush(timeout=5)
        executor.manage_positions()
        executor.manage_positions()
        assert rows(world.orders) == [ENTRY, STOP_FOR_4]
        if with_quotes:
            quotes(world)
        assert world.working() == [(4721, 'SELL', 4.0, 'STP')] and world.broker.cancels == []
        act(world, executor, TS)
        assert rows(world.orders[2:]) == sent
        assert world.broker.cancels == cancels
        assert executor.state.open_position(STRATEGY, TRADED['con_id']) is not None      # nothing has filled
    finally:
        executor.intents.journal.close()
        world.close()


NEWLY_REFUSED = {
    # what is typed -> the catalogue, what the refusal says, and the exit typed right after it
    'a pair IB lists the other way round (snapshot)': (
        ('forex', 'snapshot', 'GBPEUR', '--source', 'ib'), dict(portfolio=[EURGBP]),
        'Could not resolve symbol: GBPEUR', (*SELL_PAIR, '--quantity', 20000)),
    'a pair IB lists the other way round (quote)': (
        ('forex', 'quote', 'GBP', 'EUR', '--source', 'ib'), dict(portfolio=[EURGBP]),
        'Could not resolve symbol: GBPEUR', ('close', '--conid', 12087807, '--yes')),
    'the pair, with a row filed under its six letters in the catalogue': (
        ('forex', 'snapshot', 'EURGBP', '--source', 'ib'), dict(portfolio=[EURGBP], imported=[SIX_LETTERS]),
        'No quote for EUR/GBP: EURGBP resolved to EURGBP.GBP (conId 999001)',
        ('close', '--conid', 12087807, '--yes')),
    'the same through forex quote': (
        ('forex', 'quote', 'EUR', 'GBP', '--source', 'ib'), dict(portfolio=[EURGBP], imported=[SIX_LETTERS]),
        'No quote for EUR/GBP: EURGBP resolved to EURGBP.GBP (conId 999001)',
        ('sell', 'EUR', '--sectype', 'CASH', '--market', '--quantity', 20000)),
    # the row `mmr universe import` files: its conId is text, so the resolver itself refuses it
    'the pair, with the row a CSV import files under its six letters (snapshot)': (
        ('forex', 'snapshot', 'EURGBP', '--source', 'ib'), 'import',
        "No exact contract for 'EURGBP' with sec_type='CASH', exchange='', currency='GBP'",
        ('close', '--conid', 12087807, '--yes')),
    'the pair, with the row a CSV import files under its six letters (quote)': (
        ('forex', 'quote', 'EUR', 'GBP', '--source', 'ib'), 'import',
        "No exact contract for 'EURGBP' with sec_type='CASH', exchange='', currency='GBP'",
        ('sell', 'EUR', '--sectype', 'CASH', '--market', '--quantity', 20000)),
}


@pytest.mark.parametrize('gate', [False, True], ids=['gate off', 'proposal gate on'])
@pytest.mark.parametrize('name', sorted(NEWLY_REFUSED))
def test_an_exit_goes_out_right_after_a_quote_the_fix_newly_refuses(tmp_path, monkeypatch, name, gate):
    """The states in which the fix refuses where the old code answered (with another pair's
    quote, or - with a row filed under the six letters - with the right one by way of the base
    currency). The refusal is a failed quote and nothing else: no order, no cancel. The exit
    of the held pair typed right after it - spelled whole, by conId, or (today, BUG-71) as its
    base currency - is placed, with the proposal gate on as well: it is a reduction. (While a
    row is filed under the six letters, the pair spelled whole is an order for that row, or -
    the imported row - no order, on the tree before the fix as well: those two are exited by
    conId or as the base.)"""
    quote, catalogue, refusal, exit_command = NEWLY_REFUSED[name]
    world = a_world(tmp_path, monkeypatch, **fx(gate=gate, catalogue=None if catalogue == 'import' else catalogue))
    try:
        if catalogue == 'import':
            import_the_six_letter_row(world)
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
# 4. A quote no longer keeps a removed row answering for its base currency
# ===========================================================================

def another_process_removes(world: World, universe: str, symbol: str):
    """A catalogue edit by ANOTHER process (`mmr universe remove`, or `universe create` over
    the name): its own accessor on the same file. The running service is not told (BUG-96)."""
    accessor = UniverseAccessor(world.db, LIBRARY)
    kept = accessor.get(universe)
    kept.security_definitions = [row for row in kept.security_definitions if row.symbol != symbol]
    accessor.update(kept)


EUR_USD = (12087792, 'IDEALPRO', '', 'USD')
SELL_BASE = ('sell', 'EUR', '--sectype', 'CASH', '--market', '--quantity', 20000)


@pytest.mark.parametrize('gate', [False, True], ids=['gate off', 'proposal gate on'])
@pytest.mark.parametrize('with_quotes', [False, True], ids=['no quote typed', 'the quotes typed first'])
def test_after_another_process_removed_a_held_pairs_row_a_bare_base_order_is_what_it_is_without_a_quote(
        tmp_path, monkeypatch, with_quotes, gate):
    """One of the two sequences in which the trees differed. 20,000 EUR.GBP are held; the
    quotes are typed; another process removes the pair's row from `portfolio`; `sell EUR
    --sectype CASH` is typed.

    With NO quote typed, both trees complete the bare base with USD: an order for EUR.USD,
    which is not held - an opening short, refused when the proposal gate is on (BUG-71: a bare
    base is whichever pair is stored, else its USD pair; decision 21b refuses the spelling).

    Before the fix a quote of ANY pair of that base, typed before the removal, changed that:
    the defective lookup asked trader_service for `EUR`, the service remembered the row, and
    the later order was answered with the removed row - the held pair was sold. The fix does
    not ask for the base, so a quote no longer does that: the order is the one typed with no
    quote. The same holding still goes out by `mmr close` and spelled whole (below)."""
    world = a_world(tmp_path, monkeypatch, **fx(gate=gate))
    try:
        if with_quotes:
            quotes(world)
        another_process_removes(world, 'portfolio', 'EUR')
        answer = typed(world, *SELL_BASE)
        if gate:
            assert rows(world.orders) == [] and answer['success'] is False
            assert 'require_proposal_approval is true' in answer['said']
        else:
            assert rows(world.orders) == [(*EUR_USD, 'SELL', 20000.0, *MARKET)] and answer['success'] is True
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
# 5. TODAY: a quote makes the service remember a row filed under the six letters
# ===========================================================================

def test_today_a_quote_keeps_a_removed_six_letter_row_answering_until_the_service_writes_a_universe(
        tmp_path, monkeypatch):
    """TODAY's behaviour, pinned by name - the other sequence in which the trees differed, and
    the one the fix ADDS. A row filed under `EURGBP` is in the catalogue (while it is there,
    `sell EURGBP --sectype CASH` is an order for IT on either tree: local-first, BUG-71). The
    pair is quoted: refused, naming the row - and trader_service now remembers that row for
    the text `EURGBP`, as it does after any command that resolves the text (BUG-96). Another
    process removes the row; the service is not told; a later `sell EURGBP` is answered with
    the removed row. Before the fix the quote asked for `EUR`, remembered nothing for
    `EURGBP`, and the same sell went to IB and sold the held pair.

    The row stops answering when the service writes a universe itself (a new position) or
    restarts; `mmr close` never depended on it. Decision 46 (a running service sees another
    process's catalogue edit) ends this; this test is then rewritten."""
    catalogue = dict(portfolio=[EURGBP], imported=[SIX_LETTERS])
    sell = (*SELL_PAIR, '--quantity', 20000)
    removed_row = (999001, 'IDEALPRO', '', 'GBP', 'SELL', 20000.0, *MARKET)

    # no quote typed: the removal is seen, the pair is asked of IB, the holding is sold
    world = a_world(tmp_path / 'no-quote', monkeypatch, **fx(catalogue=catalogue))
    try:
        another_process_removes(world, 'imported', 'EURGBP')
        assert typed(world, *sell)['success'] is True
        assert rows(world.orders) == [(*EUR_GBP, 'SELL', 20000.0, *MARKET)]
    finally:
        world.close()

    # the quote typed first: the service goes on answering `EURGBP` with the removed row ...
    world = a_world(tmp_path / 'quote', monkeypatch, **fx(catalogue=catalogue))
    try:
        refused = typed(world, 'forex', 'snapshot', 'EURGBP', '--source', 'ib')
        assert 'No quote for EUR/GBP' in refused['written'] and refused['orders'] == []
        another_process_removes(world, 'imported', 'EURGBP')
        assert typed(world, *sell)['success'] is True
        assert rows(world.orders) == [removed_row]
        # ... until it writes a universe itself; and `close` never asked the catalogue for the text
        world.trader.universe_accessor.insert('portfolio', world.trader.universe_accessor.get('portfolio')
                                              .security_definitions[0])
        assert typed(world, 'close', '--conid', 12087807, '--quantity', 5000, '--yes')['success'] is True
        assert typed(world, *SELL_PAIR, '--quantity', 1000)['success'] is True
        assert rows(world.orders)[1:] == [(*EUR_GBP, 'SELL', 5000.0, *MARKET), (*EUR_GBP, 'SELL', 1000.0, *MARKET)]
    finally:
        world.close()


@pytest.mark.parametrize('before_the_removal', ['nothing', 'a quote of the pair', 'an attempt to sell the pair'])
def test_today_the_row_a_csv_import_files_keeps_the_spelled_exit_refused_after_it_is_removed(
        tmp_path, monkeypatch, before_the_removal):
    """TODAY's behaviour, pinned by name: the same sequence with the row `mmr universe import`
    really files (a TEXT conId, BUG-91), where it ends in NO order instead of an order for the
    row. While such a row is stored, `sell EURGBP --sectype CASH` is refused on either tree
    ('No exact contract': the catalogue answers the text, the resolver never matches a conId
    that is not an int). Another process removes the row:

      * nothing typed before: the removal is seen, the pair is asked of IB, the holding is sold;
      * an attempt to sell the pair typed before (refused): trader_service remembers the row,
        and the sell is refused again - on the tree before the fix as well (BUG-96);
      * a quote of the pair typed before (refused the same way): the same. THIS is what the fix
        adds: before it a quote asked for `EUR`, was answered, and left nothing behind for
        `EURGBP`, so the sell after the removal went out.

    In all three `mmr close` places the exit, and the spelled sell is placed again once the
    service has written a universe itself (or restarted). Decision 46 ends this; decision 28
    (the catalogue stores IB-confirmed rows only) ends the row."""
    world = a_world(tmp_path, monkeypatch, **fx())
    sell = (*SELL_PAIR, '--quantity', 20000)
    no_contract = "No exact contract for 'EURGBP'"
    try:
        import_the_six_letter_row(world)
        if before_the_removal == 'a quote of the pair':
            refused = typed(world, 'forex', 'snapshot', 'EURGBP', '--source', 'ib')
            assert refused['document'] == {} and no_contract in refused['written']
        elif before_the_removal == 'an attempt to sell the pair':
            refused = typed(world, *sell)
            assert refused['success'] is False and no_contract in refused['said']
        another_process_removes(world, 'imported', 'EURGBP')
        answer = typed(world, *sell)
        if before_the_removal == 'nothing':
            assert answer['success'] is True
            assert rows(world.orders) == [(*EUR_GBP, 'SELL', 20000.0, *MARKET)]
        else:
            assert answer['success'] is False and no_contract in answer['said']
            assert world.orders == []
            # `mmr close` never asked the catalogue for the text ...
            assert typed(world, 'close', '--conid', 12087807, '--quantity', 5000, '--yes')['success'] is True
            # ... and the row stops answering when the service writes a universe itself
            world.trader.universe_accessor.insert('portfolio', world.trader.universe_accessor.get('portfolio')
                                                  .security_definitions[0])
            assert typed(world, *SELL_PAIR, '--quantity', 1000)['success'] is True
            assert rows(world.orders) == [(*EUR_GBP, 'SELL', 5000.0, *MARKET), (*EUR_GBP, 'SELL', 1000.0, *MARKET)]
        assert world.broker.cancels == []
    finally:
        world.close()
