"""Exits an agent asks for, in the states BUG-75's repair reports differently:
what reaches trader_service is what reached it before. (U25)

The repair changed three things in skills/mmr-skill/scripts/mmr_helpers.py, all
of them on the helper's side of the command it starts: what a helper RETURNS
when its budget runs out (UNKNOWN, where it said "unresponsive" - or raised),
HOW LONG it waits (90 s / 185 s where it waited 30 s), and the budget the escape
hatch gives a command. None of it may change the command.

So every exit an agent can ask a helper for is sent here through the real stack
this suite has for the agent surface - the real helper, the real CLI run in
process on the argv and stdin the helper gave it, the real ``MMR`` SDK, and a
recording trader_service under it - in two states:

* ``answered``: the command ends and the helper reads its answer;
* ``the answer is lost``: the command runs to its end, every request reaches
  trader_service, and THEN the helper's budget expires - the state whose report
  changed.

What is held is everything trader_service was asked for, in order, with every
argument (:data:`AT_THE_ORDER_ENTRY`), and the command line and stdin the helper
gave its command. The table was written on the tree BEFORE the repair
(5f00f521) and this file passes there unchanged: nothing it asserts is about
what the helper returns or how long it waits. A row that moves is an exit that
changed.
"""
from __future__ import annotations

import asyncio
import re
import subprocess

import pytest

from agent_surface_harness import (AccountRpc, Holding, InProcessMmr, load_helpers,  # noqa: F401 (fixtures)
                                   no_role_from_the_shell, nothing_leaves_the_process, sdk_over)

BOOK = [
    Holding('F', 9599491, 100.0, primary='NYSE', price=11.2, daily_pnl=14.0),
    Holding('BHP', 4036812, -34.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6, daily_pnl=-3.0),
    Holding('GOOGL', 208813719, 7.5, price=171.3, daily_pnl=2.0),
]

# name -> the helper call an agent makes
EXITS = {
    'a plain close': lambda h: h.sell('F', market=True, quantity=100),
    'a partial close at a limit': lambda h: h.sell('GOOGL', limit_price=171.25, quantity=2.5),
    'the cover of a short on another exchange': lambda h: h.buy('BHP', market=True, quantity=34, exchange='ASX',
                                                                currency='AUD'),
    'a sell that crosses the position (its reduction half is the server\'s to split off)':
        lambda h: h.sell('F', market=True, quantity=150),
    'the close command, beside whatever is working': lambda h: h.cli('close F --yes'),
    'an option sold to close': lambda h: h.sell_option('AAPL', '2027-01-15', 250.0, 'C', 5, limit_price=3.5),
    'the liquidation, typed with its consent': lambda h: h.cli('close-all-positions --yes'),
    'the liquidation helper': lambda h: h.close_all_positions(),
    'a cancel': lambda h: h.cancel(12345),
    'a cancel of everything': lambda h: h.cancel_all(),
}
STATES = ('answered', 'the answer is lost')


class _LostAfterTheCommandRan:
    """The command runs to its end and then the helper's budget expires."""

    def __init__(self, sdk):
        self.command = InProcessMmr(sdk)

    def __call__(self, run):
        self.command(run)
        raise subprocess.TimeoutExpired(run.argv, run.timeout)


def _resolver():
    from ib_async import Contract
    listed = {holding.symbol: holding for holding in BOOK}

    def resolve(asked, sec_type='STK', exchange='', currency=''):
        held = (next((h for h in BOOK if h.con_id == asked), None) if isinstance(asked, int)
                else listed.get(str(asked)))
        return Contract(conId=held.con_id if held else 265598, symbol=held.symbol if held else str(asked),
                        secType=sec_type, exchange=exchange or 'SMART', primaryExchange=held.primary if held else '',
                        currency=currency or (held.currency if held else 'USD'))

    def option(symbol, expiration, strike, right):
        return Contract(conId=701234567, symbol=str(symbol), secType='OPT', exchange='SMART', currency='USD',
                        lastTradeDateOrContractMonth=str(expiration).replace('-', ''), strike=float(strike),
                        right=str(right), multiplier='100')

    return resolve, option


_INTENT = re.compile(r'^([a-z_]+:)[0-9a-f-]{8,}$')


def _plain(value):
    """An argument as a plain value: a contract by its identity, a fresh intent id
    by its kind (the hex after the colon is new for every order, on any tree)."""
    if hasattr(value, 'conId') and hasattr(value, 'secType'):
        return (f'{value.secType} {value.symbol} conId={value.conId} {value.exchange}/{value.primaryExchange} '
                f'{value.currency}'
                + (f' {value.lastTradeDateOrContractMonth} {value.strike:g}{value.right}' if value.secType == 'OPT'
                   else ''))
    if isinstance(value, str) and _INTENT.match(value):
        return _INTENT.match(value).group(1) + '<new>'
    return value


def _sent(name: str, state: str):
    """(every request trader_service received, the commands the helper started)."""
    rpc = AccountRpc(BOOK, get_trades=lambda: {}, get_fx_rates=lambda: {'USD': 1.0, 'AUD': 0.66},
                     cancel_order=lambda order_id: None)
    sdk = sdk_over(rpc)
    sdk._resolve_contract, sdk._resolve_option_contract = _resolver()
    respond = InProcessMmr(sdk) if state == 'answered' else _LostAfterTheCommandRan(sdk)
    module, fake = load_helpers(respond=respond)
    try:
        asyncio.run(EXITS[name](module.MMRHelpers))
    except subprocess.TimeoutExpired:                    # what the caller is handed is not this file's subject
        pass
    requests = [(call.name, call.args, tuple(sorted((key, _plain(value)) for key, value in call.kwargs.items())),
                 tuple(sorted((key, value) for key, value in call.options.items() if key != 'return_type')))
                for call in rpc.calls]
    return requests, [(run.cli_argv, run.input) for run in fake.runs]


F, GOOGL, BHP = ('STK F conId=9599491 SMART/NYSE USD', 'STK GOOGL conId=208813719 SMART/NASDAQ USD',
                 'STK BHP conId=4036812 ASX/ASX AUD')
AAPL_CALL = 'OPT AAPL conId=701234567 SMART/ USD 20270115 250C'


def _asked(name, *args):
    """A request with no keyword argument and no option of its own (a read, a cancel)."""
    return (name, args, (), ())


def _order(action, quantity, contract, *, market, limit=None, **more):
    """A request to the direct order entry: the eight arguments every such request
    has, and ``more`` - what the path it came by adds."""
    return ('place_order_simple', (), tuple(sorted({
        'action': action, 'contract': contract, 'debug': False, 'equity_amount': None, 'limit_price': limit,
        'market_order': market, 'quantity': quantity, 'stop_loss_percentage': 0.0, **more}.items())), ())


# `buy` / `sell` name a fresh intent and carry the two permissions an opening needs;
# `close` and the liquidation say whether the risk gate is skipped; an option order
# carries neither (BUG-73's finding, unchanged).
_TYPED = {'allow_overnight': False, 'approver_key': '', 'client_intent_id': 'direct:<new>'}
STATUS, PORTFOLIO = _asked('get_status'), _asked('get_portfolio_summary')


def test_every_exit_is_sent_in_both_states():
    assert len(EXITS) >= 5 and set(AT_THE_ORDER_ENTRY) == set(EXITS) == set(STARTED)


@pytest.mark.parametrize('state', STATES)
@pytest.mark.parametrize('name', EXITS)
def test_what_reaches_trader_service_is_what_reached_it_before_the_repair(name, state):
    """Every request, in order, with every argument and the options it was made
    with - the same whether the helper read the answer or lost it."""
    requests, _ = _sent(name, state)
    assert requests == AT_THE_ORDER_ENTRY[name]


@pytest.mark.parametrize('state', STATES)
@pytest.mark.parametrize('name', EXITS)
def test_the_helper_starts_the_one_command_it_always_started(name, state):
    """One command per call, in either state - the argv and the stdin it had."""
    _, started = _sent(name, state)
    assert started == [STARTED[name]]


def test_an_exit_whose_answer_is_lost_is_not_sent_a_second_time():
    """The state the repair reports differently, in one statement: for every exit,
    losing the answer adds no request and removes none."""
    for name in EXITS:
        assert _sent(name, 'the answer is lost')[0] == _sent(name, 'answered')[0], name


def test_the_table_has_orders_and_cancels_in_it():
    """The control: the comparison is not between empty lists (but for the
    liquidation helper, whose command asks for a confirmation it is not given -
    BUG-65, the owner's - and so sends nothing, on either tree)."""
    names = {name: [request[0] for request in requests] for name, requests in AT_THE_ORDER_ENTRY.items()}
    assert sum(sent.count('place_order_simple') for sent in names.values()) == 9
    assert names['a cancel'].count('cancel_order') == 1 and names['a cancel of everything'].count('cancel_all') == 1
    assert names['the liquidation, typed with its consent'].index('cancel_all') < \
        names['the liquidation, typed with its consent'].index('place_order_simple')
    assert 'place_order_simple' not in names['the liquidation helper']
    assert 'cancel_all' not in names['the liquidation helper']


STARTED = {
    'a plain close': (['sell', 'F', '--market', '--quantity', '100'], None),
    'a partial close at a limit': (['sell', 'GOOGL', '--limit', '171.25', '--quantity', '2.5'], None),
    'the cover of a short on another exchange': (
        ['buy', 'BHP', '--market', '--quantity', '34', '--exchange', 'ASX', '--currency', 'AUD'], None),
    'a sell that crosses the position (its reduction half is the server\'s to split off)': (
        ['sell', 'F', '--market', '--quantity', '150'], None),
    'the close command, beside whatever is working': (['close', 'F', '--yes'], None),
    'an option sold to close': (
        ['options', 'sell', 'AAPL', '-e', '2027-01-15', '-s', '250.0', '-r', 'C', '-q', '5', '--limit', '3.5'], None),
    'the liquidation, typed with its consent': (['close-all-positions', '--yes'], None),
    'the liquidation helper': (['close-all-positions'], 'y\n'),
    'a cancel': (['cancel', '12345'], None),
    'a cancel of everything': (['cancel-all'], None),
}

# Written on 5f00f521, the tree before the repair, and unchanged since - but for one
# keyword, which is not the helper's doing: since fix unit D34 (BUG-03, decision 25:
# "`mmr close` may only reduce: the close tells the server so, in every
# configuration") `close` and the typed liquidation send `reduce_only=True` with
# their order. Action, quantity, contract and every other argument are as written
# on 5f00f521; `sell` / `buy` and the option order do not carry the keyword.
# And one read, behind every order of the typed liquidation: which currency pairs
# are still held, since it closes none.
AT_THE_ORDER_ENTRY = {
    'a plain close': [STATUS, _order('SELL', 100.0, F, market=True, **_TYPED)],
    'a partial close at a limit': [STATUS, _order('SELL', 2.5, GOOGL, market=False, limit=171.25, **_TYPED)],
    'the cover of a short on another exchange': [STATUS, _order('BUY', 34.0, BHP, market=True, **_TYPED)],
    'a sell that crosses the position (its reduction half is the server\'s to split off)': [
        STATUS, _order('SELL', 150.0, F, market=True, **_TYPED)],
    'the close command, beside whatever is working': [
        STATUS, PORTFOLIO, _asked('list_strategy_holdings', 9599491),
        _order('SELL', 100.0, F, market=True, skip_risk_gate=False, reduce_only=True)],        # D34
    'an option sold to close': [_order('SELL', 5.0, AAPL_CALL, market=False, limit=3.5)],
    'the liquidation, typed with its consent': [
        PORTFOLIO, _asked('cancel_all'),
        _asked('list_strategy_holdings', 9599491),
        _order('SELL', 100.0, F, market=True, skip_risk_gate=True, reduce_only=True),          # D34
        _asked('list_strategy_holdings', 208813719),
        _order('SELL', 7.5, GOOGL, market=True, skip_risk_gate=True, reduce_only=True),        # D34
        _asked('list_strategy_holdings', 4036812),
        _order('BUY', 34.0, BHP, market=True, skip_risk_gate=True, reduce_only=True),          # D34
        _asked('get_pairs_held')],                                                             # what it leaves held, after the last close (2026-12-29)
    'the liquidation helper': [PORTFOLIO],
    'a cancel': [STATUS, _asked('cancel_order', 12345)],
    'a cancel of everything': [STATUS, _asked('cancel_all')],
}
