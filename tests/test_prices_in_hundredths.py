"""Instruments IB quotes in hundredths of their currency: sizes and values are in money.

Shares of London are quoted, sent and filled in pence, grain futures in cents, and IB says so
per contract (``priceMagnifier``; docs/AUDIT_ROADMAP.md, Cluster L). Every price was read as whole
currency: an ``--amount`` bought 100 times too few, and the risk gate refused an opening above
a thousandth of the account.

The order path here is the real one of ``tests/staged_broker.py`` with the real risk gate: a
net liquidation of 100,000 USD, a cap of 10% a position, a pound at 1.25.
"""

from __future__ import annotations

import datetime as dt
import logging
import math
from types import SimpleNamespace

import pytest
from hypothesis import given, strategies as st
from ib_async import Contract, ContractDetails, Future, Stock

from staged_broker import ACCOUNT, audit, staged_stack
from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.listeners.ibreactive import contract_details_within
from trader.trading import price_unit_registry
from trader.trading.executioner import TradeExecutioner
from trader.trading.price_units import (MAGNIFIERS, checked_money_multiplier, may_be_magnified, money_multiplier,
                                        usable_magnifier)

LONDON, FUND, CORN, OIL = 7001, 7002, 7003, 7004


def london(con_id=LONDON) -> Contract:
    return Stock('VOD', 'SMART', 'GBP', conId=con_id)


def corn() -> Contract:
    return Future('MZC', '202703', 'CBOT', multiplier='500', currency='USD', conId=CORN)


# ── the rule ─────────────────────────────────────────────────────────────────

@pytest.mark.parametrize('stated, magnifier', [(1, 1), (100, 100), (100.0, 100), ('100', 100), (10, 10), (1000, 1000), (0, None),
                                               (None, None), ('', None), ('x', None), (math.nan, None), (math.inf, None),
                                               (-100, None), (True, None), (250, None), (0.01, None), (10 ** 400, None)])
def test_only_a_power_of_ten_that_ib_uses_is_a_magnifier(stated, magnifier):
    assert usable_magnifier(stated) == magnifier


@pytest.mark.parametrize('multiplier, magnifier, worth', [(1.0, 100, 0.01), (5000.0, 100, 50.0), (1000.0, 1, 1000.0), (1.0, None, 1.0),
                                                          (1.0, 0, 1.0), (1.0, 7, 1.0), (5e-324, 100, 5e-324)])
def test_what_a_price_of_one_is_worth(multiplier, magnifier, worth):
    assert money_multiplier(multiplier, magnifier) == checked_money_multiplier(multiplier, magnifier) == worth


def test_a_contract_whose_size_is_not_known_stays_not_known():
    assert math.isnan(checked_money_multiplier(math.nan, 100)) and math.isnan(checked_money_multiplier(math.nan, None))


@given(st.floats(), st.one_of(st.none(), st.integers(-1000, 1000), st.sampled_from(MAGNIFIERS)))
def test_the_contract_holds_for_every_number(multiplier, magnifier):
    checked_money_multiplier(multiplier, magnifier)


@pytest.mark.parametrize('sec_type, currency, asked', [('STK', 'GBP', True), ('STK', 'zar', True), ('stk', 'ILS', True), ('OPT', 'GBP', True),
                                                       ('FUT', 'USD', True), ('FOP', 'EUR', True), ('CASH', 'GBP', False),
                                                       ('STK', 'USD', False), ('OPT', 'USD', False), ('', '', False), (None, None, False)])
def test_which_instruments_are_worth_a_question(sec_type, currency, asked):
    assert may_be_magnified(sec_type, currency) is asked


# ── what IB said ─────────────────────────────────────────────────────────────

def _details(contract, magnifier) -> ContractDetails:
    return ContractDetails(contract=contract, priceMagnifier=magnifier)


@pytest.mark.asyncio
async def test_every_answer_of_ib_about_a_contract_is_read_for_its_unit():
    async def answer(_contract):
        return [_details(london(), 100), _details(london(FUND), 1), _details(audit(), 1), _details(corn(), 0), SimpleNamespace(), None]
    details = await contract_details_within(SimpleNamespace(reqContractDetailsAsync=answer), london())
    assert len(details) == 6                                                     # handed on as it came
    assert [price_unit_registry.stated_magnifier(each) for each in (LONDON, FUND, audit().conId, CORN, None, '7001')] == [
        100, 1, None, None, None, None]                                          # a share in dollars is not in question
    assert [price_unit_registry.not_known(each) for each in (london(), london(FUND), corn(), audit(), london(0))] == [
        False, False, True, False, False]


def test_an_answer_that_cannot_be_read_costs_the_lookup_nothing(caplog):
    class Broken:
        @property
        def contract(self):
            raise RuntimeError('no')
    price_unit_registry.remember([Broken()])
    assert 'were not read' in caplog.text


@pytest.mark.parametrize('contract, magnifier, worth', [(london(), 100, 0.01), (london(FUND), 1, 1.0), (corn(), 100, 5.0), (corn(), None, 500.0),
                                                        (Future('MZC', conId=CORN), 100, math.nan), (london(0), 100, 1.0)])
def test_what_one_unit_is_worth_on_the_order_path(contract, magnifier, worth):
    if magnifier is not None:
        price_unit_registry.remember([_details(Contract(conId=contract.conId, secType=contract.secType, currency='GBP'), magnifier)])
    assert TradeExecutioner._multiplier(contract) == pytest.approx(worth, nan_ok=True)


# ── an order ─────────────────────────────────────────────────────────────────

@pytest.fixture
def desk(tmp_path):
    """The staged stack, IB's details of the three instruments, and what was asked of it."""
    stack = staged_stack(tmp_path, gate=True)
    stated = {LONDON: 100, FUND: 1, CORN: 100}
    contracts = {LONDON: london(), FUND: london(FUND), CORN: corn()}
    stack.asked, stack.under_the_lock = [], []

    async def details(contract):
        stack.asked.append((contract.conId, len(stack.broker.sent)))
        stack.under_the_lock += [contract.conId] if getattr(stack.trader, '_order_lock_owner', None) is not None else []
        if stated[contract.conId] is None:
            raise ConnectionError('no answer')
        return [_details(contracts[contract.conId], stated[contract.conId])]

    stack.stated = stated
    stack.trader.client.ib.reqContractDetailsAsync = details
    rows = stack.trader.client.ib.accountValues() + [
        SimpleNamespace(tag='ExchangeRate', currency='GBP', account=ACCOUNT, value='1.25')]
    stack.trader.client.ib.accountValues = lambda: rows
    for contract, price in ((london(), 126.0), (london(FUND), 126.0), (corn(), 440.0)):
        stack.broker.quote(contract, bid=price - 0.5, ask=price, last=price)
    yield stack
    stack.close()
    assert stack.under_the_lock == []           # no question while an order of the account holds the others up


async def _order(stack, path, contract, action, quantity=None, *, amount=None, limit=None):
    before = len(stack.broker.sent)
    if path == 'direct':
        reply = await stack.api.place_order_simple(contract, action, amount, quantity, limit, market_order=limit is None)
    else:
        spec = {'order_type': 'LIMIT', 'limit_price': limit} if limit else {'order_type': 'MARKET'}
        reply = await stack.api.place_expressive_order(contract, action, quantity, spec)
    return [(sent.action, sent.quantity) for sent in stack.broker.sent[before:]], '' if reply.is_success() else str(reply.error)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct', 'expressive'])
@pytest.mark.parametrize('limit', [None, 126.0])
@pytest.mark.parametrize('contract, fits, too_many', [(london(), 6000, 6400), (london(FUND), 60, 64), (corn(), 4, 5)])
async def test_an_opening_is_valued_in_money(desk, path, limit, contract, fits, too_many):
    """6,000 at 126 pence are 9,450 USD: under the cap of 10,000. 60 of the fund next to it, in whole
    pounds, are as much. Corn at 440 cents is 2,200 USD a contract of 500 bushels."""
    limit = limit and (440.0 if contract.conId == CORN else limit)
    assert await _order(desk, path, contract, 'BUY', fits, limit=limit) == ([('BUY', fits)], '')
    assert desk.asked == [(contract.conId, 0)]                      # once, and before anything was sent
    desk.broker.sent.clear()
    sent, refused = await _order(desk, path, contract, 'BUY', too_many, limit=limit)
    assert sent == [] and ('concentration' in refused or 'position' in refused)
    assert len(desk.asked) == 1


@pytest.mark.asyncio
async def test_an_amount_buys_what_it_pays_for(desk):
    """1,000 USD are 800 GBP."""
    assert (await _order(desk, 'direct', london(), 'BUY', amount=1000.0))[0] == [('BUY', 634)]        # 6 before
    assert (await _order(desk, 'direct', london(FUND), 'BUY', amount=1000.0))[0] == [('BUY', 6)]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct', 'expressive'])
async def test_a_unit_ib_does_not_state_refuses_as_it_did(desk, path, caplog):
    desk.stated[LONDON] = None
    with caplog.at_level(logging.WARNING):
        sent, refused = await _order(desk, path, london(), 'BUY', 600)
    assert sent == [] and refused and 'valued 100 times too high' in caplog.text
    assert (await _order(desk, path, london(), 'BUY', 60))[0] == [('BUY', 60)]          # its value would be 9,450 in pounds


@pytest.mark.asyncio
async def test_ib_is_waited_for_no_longer_than_the_bound(desk, monkeypatch):
    import asyncio
    monkeypatch.setattr(type(desk.trader), 'PRICE_UNIT_WAIT_S', 0.05)

    async def never(_contract):
        await asyncio.sleep(3600)
    desk.trader.client.ib.reqContractDetailsAsync = never
    assert (await asyncio.wait_for(_order(desk, 'expressive', london(), 'BUY', 60, limit=126.0), 20))[0] == [('BUY', 60)]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct', 'expressive'])
@pytest.mark.parametrize('limit', [None, 120.0])
async def test_an_exit_asks_nothing_and_waits_for_nothing(desk, path, limit):
    desk.broker.hold(london(), 9000)
    assert (await _order(desk, path, london(), 'SELL', 9000, limit=limit))[0] == [('SELL', 9000)]
    assert desk.asked == []


@pytest.mark.asyncio
async def test_the_part_that_closes_is_sent_before_the_unit_is_asked_for(desk):
    desk.broker.hold(london(), 100)
    sent, _ = await _order(desk, 'expressive', london(), 'SELL', 160)
    assert sent[0] == ('SELL', 100)
    assert all(already_sent for _con_id, already_sent in desk.asked)


@pytest.mark.asyncio
async def test_an_opening_part_that_is_valued_under_the_lock_asks_nothing_there(desk):
    """The approver tier values the opening half of an order through zero while the lock is held: too high, and refused."""
    desk.trader.approver_required_above_usd, desk.trader.approver_key = 2000.0, 'a-key-nobody-sends'
    desk.broker.hold(london(), 100)
    sent, _ = await _order(desk, 'expressive', london(), 'SELL', 160)
    assert sent == [('SELL', 100)] and desk.asked == []


@pytest.mark.asyncio
async def test_the_approver_threshold_is_compared_with_money(desk):
    desk.trader.approver_required_above_usd, desk.trader.approver_key = 2000.0, 'a-key-nobody-sends'
    assert (await _order(desk, 'expressive', london(), 'BUY', 1200, limit=126.0))[0] == [('BUY', 1200)]        # 1,890 USD
    sent, refused = await _order(desk, 'expressive', london(), 'BUY', 1300, limit=126.0)
    assert sent == [] and 'approver' in refused.lower()


# ── the client ───────────────────────────────────────────────────────────────

def _client(rows, from_ib=()):
    from trader.sdk import MMR
    asked = []
    sdk = MMR.__new__(MMR)
    sdk.resolve = lambda con_id, sec_type='STK': asked.append(('catalogue', con_id)) or list(rows)
    rpc = SimpleNamespace(resolve_contract=lambda contract: asked.append(('ib', contract.conId)) or list(from_ib))
    sdk._client = SimpleNamespace(is_setup=True, rpc=lambda **_: rpc)
    return sdk, asked


def _row(magnifier, con_id=LONDON, currency='GBP', sec_type='STK'):
    return SimpleNamespace(conId=con_id, priceMagnifier=magnifier, currency=currency, secType=sec_type, symbol='VOD')


def test_the_client_asks_the_catalogue_once_and_ib_when_its_row_does_not_say():
    sdk, asked = _client([_row(100)])
    assert [sdk._price_magnifier_of(london()) for _ in range(2)] == [100, 100] and asked == [('catalogue', LONDON)]
    for rows in ([], [_row(0)], [_row(100, con_id=1)]):
        sdk, asked = _client(rows, from_ib=[_row(1, con_id=2), _row(100)])
        assert sdk._price_magnifier_of(london()) == 100 and asked == [('catalogue', LONDON), ('ib', LONDON)]


def test_the_client_asks_nothing_about_a_share_in_dollars_and_guesses_nothing():
    sdk, asked = _client([_row(100, con_id=audit().conId, currency='USD')])
    assert sdk._price_magnifier_of(audit()) == 1 and asked == []
    sdk, asked = _client([])
    assert [sdk._price_magnifier_of(london()) for _ in range(2)] == [1, 1] and len(asked) == 4       # not kept: asked again


# ── the ledger ───────────────────────────────────────────────────────────────

@pytest.mark.parametrize('recorded, magnifier, realized, entry', [('GBP', 100, 8.0, 1.2), ('', 100, 8.0, 1.2), ('GBP', 1, 800.0, 120.0),
                                                                  ('USD', 100, 800.0, 120.0)])
def test_a_profit_is_in_the_currency_and_not_in_pence(tmp_path, recorded, magnifier, realized, entry):
    store = EventStore(str(tmp_path / 'events.duckdb'))
    for second, (action, quantity, price) in enumerate((('BUY', 100, 120.0), ('SELL', 80, 130.0))):
        store.append(TradingEvent(EventType.ORDER_FILLED, dt.datetime(2026, 12, 23, 9, 0, second), 'orb_vod', conid=LONDON, symbol='VOD',
                                  action=action, quantity=quantity, price=price, order_id=second + 1,
                                  metadata={'currency': recorded} if recorded else {}))
    asked = []
    report = store.realized_pnl_by_strategy(magnifier_of=lambda conid: asked.append(conid) or magnifier)['strategies']['orb_vod']
    assert report['realized_total'] == pytest.approx(realized) and report['open_lots'][0]['entry_price'] == pytest.approx(entry)
    assert asked == ([] if recorded == 'USD' else [LONDON])
    as_before = store.realized_pnl_by_strategy()['strategies']['orb_vod']
    assert as_before['realized_total'] == pytest.approx(800.0)


# ── approve, orders, adopt ───────────────────────────────────────────────────

def _desk_of(magnifier, tmp_duckdb_path):
    import test_sdk as fakes
    client = fakes._make_mock_rpc()
    listing = fakes.FakeSecurityDefinition('VOD', LONDON, exchange='LSE', primaryExchange='LSE', currency='GBP')
    listing.priceMagnifier = magnifier
    rpc = client.rpc.return_value
    rpc.resolve_symbol.return_value = [listing]
    ticker = fakes.FakeTicker()
    ticker.last = 126.0
    rpc.get_opening_quote.return_value = fakes.opening_quote_answer(fakes.live_now(ticker))
    rpc.get_fx_rates.return_value = {'USD': 1.0, 'GBP': 1.25}
    mmr = fakes._make_mmr_with_mock(client)
    mmr._container.config.return_value = {'duckdb_path': tmp_duckdb_path}
    return mmr, rpc, fakes


@pytest.mark.parametrize('magnifier, shares', [(100, 634), (1, 6)])
def test_an_approved_amount_buys_what_it_pays_for(tmp_duckdb_path, magnifier, shares):
    from trader.common.reactivex import SuccessFail
    from trader.data.proposal_store import ProposalStore
    from trader.trading.proposal import ExecutionSpec, TradeProposal
    mmr, rpc, _ = _desk_of(magnifier, tmp_duckdb_path)
    rpc.place_expressive_order.return_value = SuccessFail.success(obj=[])
    proposal_id = ProposalStore(tmp_duckdb_path).add(TradeProposal(
        symbol='VOD', action='BUY', amount=1000.0, exchange='LSE', currency='GBP', execution=ExecutionSpec(order_type='MARKET')))
    result = mmr.approve(proposal_id)
    assert result.is_success(), result.error
    assert rpc.place_expressive_order.call_args.kwargs['quantity'] == shares


@pytest.mark.parametrize('magnifier, value', [(100, 126.0), (1, 12_600.0)])
def test_a_working_order_shows_its_value_in_the_currency(tmp_duckdb_path, magnifier, value):
    mmr, rpc, fakes = _desk_of(magnifier, tmp_duckdb_path)
    trade = fakes.FakeTrade(fakes.FakeContract(LONDON, 'VOD', currency='GBP'),
                            fakes.FakeOrder(42, orderType='LMT', lmtPrice=126.0, totalQuantity=100), fakes.FakeOrderStatus(remaining=100))
    rpc.get_trades.return_value = {42: [trade]}
    row = mmr.orders().iloc[0]
    assert (row['orderValue'], row['lmtPrice']) == (pytest.approx(value), 126.0)


@pytest.mark.parametrize('currency, stated, words', [
    ('GBP', [100], 'is quoted in 1/100 of a GBP'), ('GBP', [], 'may be quoted in hundredths of a GBP, and no catalogue row says'),
    ('GBP', [0], 'may be quoted in hundredths of a GBP, and no catalogue row says'), ('GBP', [1], None), ('USD', [], None), ('USD', [1], None)])
def test_a_holding_in_pence_is_not_adopted_at_a_cost_in_pounds(tmp_path, currency, stated, words):
    """The stop of a share held at 1.26 GBP and quoted at 126 would have gone out at 1.16 pence."""
    import test_adoption_cost_per_unit as adoption
    from trader.strategy.auto_executor import AutoExecutionError
    contract = Contract(conId=adoption.CONID, symbol='VOD', secType='STK', currency=currency)
    rows = [SimpleNamespace(multiplier='', priceMagnifier=each, currency=currency) for each in stated]
    executor = adoption._holding(tmp_path, avg_cost=1.26, row_contract=contract, catalogue=rows)
    if words is None:
        assert executor.adopt_legacy_holding(adoption.OWNER, adoption.CONID)['avg_cost'] == 1.26
        return
    with pytest.raises(AutoExecutionError, match=words) as refused:
        executor.adopt_legacy_holding(adoption.OWNER, adoption.CONID)
    assert '--avg-cost' in str(refused.value) and adoption._untouched(executor)
    assert executor.adopt_legacy_holding(adoption.OWNER, adoption.CONID, avg_cost=126.0)['avg_cost'] == 126.0
