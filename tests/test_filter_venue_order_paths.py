"""The trading filter judges where an instrument is LISTED — on both order paths.

``deny_exchanges: [ASX]`` is a rule about the venue an instrument trades on. An
order names the venue it is ROUTED through, and that is almost always SMART.
``TradingFilter.is_allowed`` knows the difference when it is handed the
contract's ``primaryExchange`` — and both order paths could stop handing it over
(``primary_exchange=''``) with every one of 2,093 tests still green: the rule
was pinned inside the filter and nowhere above it.

Each test places a real order through the RPC handler on the review harness and
looks at what reached the fake broker. The account is CAD; BHP is quoted in AUD
and listed on the ASX but routed SMART; AUDIT is a US stock.

HARM: an instrument the operator denied by venue is traded because the order
went through a router.
"""

from __future__ import annotations

import ast
import pathlib

import pytest
from ib_async import Stock

from gate_harness import PATHS, audit, bhp, gate_trader, place, placed, shut_down, submissions
from trader.trading.trading_filter import TradingFilter

REPO = pathlib.Path(__file__).resolve().parent.parent


def _trader_with(trading_filter):
    trader, books = gate_trader()
    trader.risk_gate.trading_filter = trading_filter
    books.quote(bhp(), bid=44.10, ask=44.16, last=44.12)
    return trader, books


async def _buy(trader, path, contract, quantity=10, limit=None):
    limit = limit if limit is not None else (44.10 if contract.symbol == 'BHP' else 10.0)
    return await place(trader, path, contract, 'BUY', quantity, limit=limit)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_denied_listing_venue_is_refused_when_the_order_is_routed_smart(path):
    trader, _ = _trader_with(TradingFilter(deny_exchanges=['ASX']))
    result = await _buy(trader, path, bhp())
    shut_down(trader)
    assert not result.is_success()
    assert placed(trader) == []
    assert submissions(trader.event_store.events) == []
    assert 'exchange ASX is denied' in result.error


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_same_order_is_placed_when_its_venue_is_not_the_denied_one(path):
    """The control for the test above: the ASX order is fine without the rule,
    and a NASDAQ listing is fine with it."""
    without_rule, _ = _trader_with(TradingFilter())
    unrestricted = await _buy(without_rule, path, bhp())
    shut_down(without_rule)
    assert unrestricted.is_success(), unrestricted.error
    assert placed(without_rule) == [(102, 'BUY', 10.0, 'LMT', 44.10)]

    with_rule, _ = _trader_with(TradingFilter(deny_exchanges=['ASX']))
    elsewhere = await _buy(with_rule, path, audit())
    shut_down(with_rule)
    assert elsewhere.is_success(), elsewhere.error
    assert placed(with_rule) == [(100, 'BUY', 10.0, 'LMT', 10.0)]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_exchange_allow_list_admits_by_listing_venue_not_by_route(path):
    """``exchanges: [NASDAQ]`` must not need SMART on it (which would admit
    every SMART-routable venue), and must not admit an ASX listing because it
    happens to route through the same router as a NASDAQ one."""
    trader, _ = _trader_with(TradingFilter(exchanges=['NASDAQ']))
    listed_there = await _buy(trader, path, audit())
    listed_elsewhere = await _buy(trader, path, bhp())
    shut_down(trader)
    assert listed_there.is_success(), listed_there.error
    assert not listed_elsewhere.is_success()
    assert 'not in allowed exchanges' in listed_elsewhere.error
    assert placed(trader) == [(100, 'BUY', 10.0, 'LMT', 10.0)]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('shape', ['listing-as-route', 'no-route'])
async def test_a_broker_inventory_record_is_judged_on_its_listing_venue(path, shape):
    """The two shapes IB reports a held stock in. The RPC boundary re-routes
    both through SMART before the gates run; the venue rule must survive that."""
    if shape == 'listing-as-route':
        # ib.positions(): the listing exchange in `exchange`, no primaryExchange
        contract, rule = Stock('AUDIT', 'NASDAQ', 'USD', conId=100), TradingFilter(deny_exchanges=['NASDAQ'])
    else:
        # a portfolio record under ib_async 2: blank exchange, listing in primaryExchange
        contract, rule = Stock('BHP', '', 'AUD', conId=102, primaryExchange='ASX'), TradingFilter(deny_exchanges=['ASX'])
    trader, _ = _trader_with(rule)
    result = await _buy(trader, path, contract)
    shut_down(trader)
    assert not result.is_success()
    assert placed(trader) == []
    assert 'is denied' in result.error


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_reduction_on_a_denied_venue_is_placed_and_the_opening_half_of_a_flip_is_not(path):
    """Held 10 on a venue denied after the position was opened. SELL 10 closes
    it and must go out. SELL 15 is a close of 10 plus a new short of 5 on the
    denied venue: the close goes out, the short does not."""
    trader, books = _trader_with(TradingFilter(deny_exchanges=['ASX']))
    books.hold(bhp(), 10)
    close = await place(trader, path, bhp(), 'SELL', 10, limit=44.16)
    assert close.is_success(), close.error
    assert placed(trader) == [(102, 'SELL', 10.0, 'LMT', 44.16)]

    flip = await place(trader, path, bhp(), 'SELL', 15, limit=44.16)
    shut_down(trader)
    assert placed(trader)[1:] == [(102, 'SELL', 10.0, 'LMT', 44.16)], (
        f'the flip must place its reduction and nothing else: {placed(trader)[1:]} ({flip.error})')
    assert 'exchange ASX is denied' in (flip.error or '')


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_short_cover_on_a_denied_venue_is_placed(path):
    """The same rule for the other side: buying back a short is a reduction."""
    trader, books = _trader_with(TradingFilter(deny_exchanges=['ASX'], denylist=['BHP']))
    books.hold(bhp(), -25)
    cover = await place(trader, path, bhp(), 'BUY', 25, limit=44.10)
    shut_down(trader)
    assert cover.is_success(), cover.error
    assert placed(trader) == [(102, 'BUY', 25.0, 'LMT', 44.10)]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_under_a_durable_intent_the_venue_rule_gives_the_same_answers(tmp_path, path):
    """The tests above place orders without a durable intent, a branch
    production never takes. The same rule on the branch it does take
    (``_coordinated_trader``: every order claimed in a real server order
    journal before the gates run)."""
    trader, books = gate_trader(durable_dir=tmp_path)
    trader.risk_gate.trading_filter = TradingFilter(deny_exchanges=['ASX'])
    books.quote(bhp(), bid=44.10, ask=44.16, last=44.12)
    denied = await _buy(trader, path, bhp())
    elsewhere = await _buy(trader, path, audit())
    shut_down(trader)
    assert not denied.is_success() and 'exchange ASX is denied' in denied.error
    assert elsewhere.is_success(), elsewhere.error
    assert placed(trader) == [(100, 'BUY', 10.0, 'LMT', 10.0)]


def _check_instrument_calls():
    calls = []
    for path in sorted((REPO / 'trader').rglob('*.py')):
        tree = ast.parse(path.read_text(encoding='utf-8'))
        for node in ast.walk(tree):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr == 'check_instrument'):
                calls.append((str(path.relative_to(REPO)), node))
    return calls


def test_every_order_path_call_hands_the_filter_the_contracts_listing_venue():
    """Static pin. The four call sites (an opening check and an exit
    observation on each order path) must pass ``primary_exchange`` and must
    read it from the contract — a constant there is exactly the defect."""
    calls = _check_instrument_calls()
    sites = sorted({where for where, _ in calls})
    assert sites == ['trader/trading/executioner.py', 'trader/trading/trading_runtime.py'], sites
    assert len(calls) == 4, [(where, node.lineno) for where, node in calls]
    for where, node in calls:
        keywords = {keyword.arg: keyword.value for keyword in node.keywords}
        assert set(keywords) == {'symbol', 'exchange', 'sec_type', 'primary_exchange'}, (
            f'{where}:{node.lineno} check_instrument must name all four fields, got {sorted(keywords)}')
        reads = {n.value for n in ast.walk(keywords['primary_exchange']) if isinstance(n, ast.Constant)}
        reads |= {n.attr for n in ast.walk(keywords['primary_exchange']) if isinstance(n, ast.Attribute)}
        assert 'primaryExchange' in reads, (
            f'{where}:{node.lineno} primary_exchange is not read from the contract\'s primaryExchange')
        for field, attribute in (('symbol', 'symbol'), ('exchange', 'exchange'), ('sec_type', 'secType')):
            attributes = {n.attr for n in ast.walk(keywords[field]) if isinstance(n, ast.Attribute)}
            assert attribute in attributes, f'{where}:{node.lineno} {field} is not read from the contract'
