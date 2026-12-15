"""A close names the holding's instrument - in every field it carries, and at the broker.

The instrument of an OPENING proposal was asserted argument by argument; the
instrument of a CLOSE was not. Zeroing the conId in the proposal's metadata,
replacing its symbol, or blanking its exchange and currency each passed all
175 tests that reach the line (2026-12 review, S11-D53): the suite had one
instrument, so whatever a close said still resolved to it.

Two layers, because they catch different things:

* the model broker (tests/executor_model_broker.py) holds TWO instruments that
  share nothing - symbol, venue, currency, price - so every field of the
  proposal is compared with the holding's own listing, on every route a close
  can take (signal, operator, time exit, the residual after a partial fill);
* the native stack (real ``MMR.propose`` / ``approve``, the real
  ``TraderServiceApi`` and coordinated ``Trader`` of the review harness over a
  fake broker transport) holds two listings in one account, so what is
  asserted is the BOOK: which contract the SELL was placed for and which
  inventory moved. There a close whose conId names the other listing sells the
  other listing's shares, and a close that names no conId cannot be proposed
  at all once the symbol is ambiguous.
"""
import asyncio
import copy
from types import SimpleNamespace

import pandas as pd
import pytest
from ib_async import Position, Stock

from executor_model_broker import ALPHA, BRAVO, ExecutorHarness
from opening_quote_support import opening_quote_answer
from quote_support import live_now
from review.test_review_strategy_contract import TS, make_work
from trading_identity_support import paper_identity
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutor

OWNER = 'orb_alpha'


@pytest.fixture
def harness():
    with ExecutorHarness() as built:
        yield built


def _close_by(route, harness, instrument):
    """Close the holding in ``instrument`` by one of the routes a close can take;
    return the SELL proposals it made, oldest first."""
    broker = harness.broker
    if route == 'time exit':
        harness.clock.advance(60)
        assert harness.bar(OWNER, instrument.conid) is not None
    elif route == 'operator close':
        harness.operator_close(OWNER, instrument.conid, 'identity check')
    elif route == 'sell signal':
        harness.clock.advance(60)
        harness.sell(OWNER, instrument.conid)
    else:
        assert route == 'residual after a partial fill'
        broker.fill_next = 9                    # the first close fills 9 and rests
        harness.clock.advance(60)
        harness.sell(OWNER, instrument.conid)
        first, = broker.working_closes(OWNER, instrument.conid)
        broker.broker_cancels(first['orderId'])  # the broker ends it; the request is not fulfilled
        broker.fill_next = None
        harness.manage()
    return [call for call in broker.propose_calls
            if call['action'] == 'SELL' and call['metadata']['strategy'] == OWNER]


@pytest.mark.parametrize('route', ['sell signal', 'operator close', 'time exit', 'residual after a partial fill'])
@pytest.mark.parametrize('instrument, other', [(ALPHA, BRAVO), (BRAVO, ALPHA)], ids=['WDS-on-LSE', 'KGC-on-IBIS'])
def test_every_field_of_a_close_proposal_is_the_holdings_own_listing(harness, route, instrument, other):
    broker = harness.broker
    for item, quantity in ((instrument, 24), (other, 31)):
        harness.buy(OWNER, item.conid, quantity, max_hold_bars=1)
        assert harness.holding(OWNER, item.conid)['quantity'] == quantity

    proposals = _close_by(route, harness, instrument)

    assert [proposal['quantity'] for proposal in proposals] == (
        [24, 15] if route == 'residual after a partial fill' else [24])
    for proposal in proposals:
        listing = dict(symbol=proposal['symbol'], sec_type=proposal['sec_type'],
                       exchange=proposal['exchange'], currency=proposal['currency'])
        assert listing == dict(symbol=instrument.symbol, sec_type=instrument.sec_type,
                               exchange=instrument.exchange, currency=instrument.currency)
        metadata = proposal['metadata']
        assert (metadata['con_id'], metadata['conid']) == (instrument.conid, instrument.conid)
        assert metadata['auto_executed'] is True and metadata['strategy'] == OWNER
        close = harness.executor.intents.get(metadata['client_intent_id'])
        assert (close['kind'], close['strategy'], close['conid']) == ('CLOSE', OWNER, instrument.conid)
    # ...and the book: this holding was sold, the other was not touched.
    assert {row['conId'] for row in broker.placed(owner=OWNER, action='SELL', kinds=('close',))} \
        == {instrument.conid}
    assert broker.position(instrument.conid) == 0 and broker.position(other.conid) == 31
    assert harness.holding(OWNER, instrument.conid) is None
    assert harness.holding(OWNER, other.conid)['quantity'] == 31
    other_stop, = broker.working_stops(OWNER, other.conid)
    assert broker.remainder(other_stop) == 31
    assert broker.violations == []


def test_the_model_broker_refuses_an_identity_that_names_no_listing(harness):
    """The judge is not lenient: the model resolves a proposal as ``MMR.propose`` /
    ``approve`` do. No conId and a symbol nobody lists cannot be proposed; a conId
    whose venue and currency hints name another listing is refused at approval."""
    broker = harness.broker
    harness.buy(OWNER, ALPHA.conid, 24)
    with pytest.raises(ValueError, match='cannot propose'):
        broker.propose(action='SELL', quantity=24, symbol='ZZZZ', sec_type='STK', exchange='ASX', currency='AUD',
                       metadata={'strategy': OWNER, 'client_intent_id': 'x1', 'con_id': 0, 'conId': 0})
    proposal_id, _leverage, _snapshot = broker.propose(
        action='SELL', quantity=24, symbol='WDS', sec_type='STK', exchange='NYSE', currency='USD',
        metadata={'strategy': OWNER, 'client_intent_id': 'x2', 'con_id': ALPHA.conid})
    reply = broker.approve(proposal_id)
    assert not reply.is_success() and reply.not_submitted is True
    assert broker.placed(action='SELL', kinds=('close',)) == [] and broker.position(ALPHA.conid) == 24


# ---------------------------------------------------------------------------
# The native stack: two listings in one account.
# ---------------------------------------------------------------------------

NATIVE_OWNER = 'native_identity'
HELD = Stock('AUDIT', 'SMART', 'USD', conId=100)        # the review harness's instrument
OTHER = Stock('OTHER', 'SMART', 'USD', conId=200)       # same venue and currency, another company


@pytest.fixture
def native(tmp_path, monkeypatch):
    """Real SDK proposal / approval, the real TraderServiceApi and the review harness's
    coordinated Trader over a fake broker transport - tests/test_auto_executor.py's
    ``native_submit_owner``, with a catalogue and an account that hold TWO listings."""
    from review.test_review_order_contract import _coordinated_trader
    from trader.data.event_store import EventStore
    from trader.data.proposal_store import ProposalStore
    from trader.messaging.trader_service_api import TraderServiceApi
    from trader.sdk import MMR
    from trader.trading.order_lifecycle import OrderLifecycleTracker
    from trader.trading.position_sizing import PortfolioState, PositionSizingConfig
    from trader.trading.risk_gate import RiskGate, RiskLimits

    monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '0')
    monkeypatch.setattr(AutoExecutor, '_now_utc',
                        lambda self: (TS.tz_localize('UTC') + pd.Timedelta(seconds=10)).to_pydatetime())
    sizing = PositionSizingConfig(base_position_usd=1000, min_position_usd=1, max_position_usd=10000,
                                  min_confidence_scale=0, volatility_adjustment=False)
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: sizing))
    server = _coordinated_trader(tmp_path, held=100)
    manager = None
    try:
        previous = server.order_tracker
        previous.close(timeout=1)
        if previous._journal is not None:
            previous._journal.close()
        if previous._temporary is not None:
            previous._temporary.cleanup()
        server.event_store = EventStore(server.duckdb_path)
        server.order_tracker = OrderLifecycleTracker(server.event_store)
        server.risk_gate = RiskGate(RiskLimits(), server.event_store)
        server.require_proposal_approval = True
        api = TraderServiceApi(server)
        proposals = ProposalStore(server.duckdb_path)
        ctx = SimpleNamespace(server=server, api=api, proposals=proposals, catalogue=[HELD, OTHER],
                              inventory={HELD.conId: 100.0, OTHER.conId: 50.0})   # manual shares of both
        server.get_positions = lambda: [
            Position(server.ib_account, contract, ctx.inventory[contract.conId], 10)
            for contract in (HELD, OTHER) if ctx.inventory[contract.conId]]

        def listings(symbol, sec_type='STK', exchange='', universe='', currency=''):
            return [contract for contract in ctx.catalogue
                    if symbol in (contract.conId, contract.symbol)
                    and (not sec_type or contract.secType == sec_type)
                    and (not exchange or exchange in (contract.exchange, contract.primaryExchange))
                    and (not currency or contract.currency == currency)]

        rpc = SimpleNamespace(
            get_trading_identity=paper_identity,        # the trader states paper (decision 14a)
            place_expressive_order=lambda **kwargs: asyncio.run(api.place_expressive_order(**kwargs)),
            execution_snapshot=lambda **kwargs: asyncio.run(api.execution_snapshot(**kwargs)),
            get_snapshot=lambda contract, generic: live_now(server.client.ib.tickers()[0]),
            # Integration, batch 21 (D61; owner decision 7): `approve` asks the server
            # `get_opening_quote`, and no longer `get_snapshot`, before it turns an AMOUNT
            # into shares for an entry that does not reduce a position (the executor's
            # auto-sized opens). This surface stands where trader_service does, so it
            # answers from the SAME quote `get_snapshot` hands out - the production
            # reader's own verdict on it (tests/opening_quote_support.py), as D61 gave
            # its own fake surfaces. Without it such an opening was refused for
            # "'SimpleNamespace' object has no attribute 'get_opening_quote'".
            get_opening_quote=lambda contract: opening_quote_answer(live_now(server.client.ib.tickers()[0])),
            get_fx_rates=lambda: {'USD': 1.0},
            get_account_values=lambda: {},
            resolve_contract=lambda contract: listings(contract.conId or contract.symbol, contract.secType,
                                                       contract.exchange, '', contract.currency))
        sdk = MMR.__new__(MMR)
        sdk._prop_store = proposals
        sdk._client = SimpleNamespace(is_setup=True, rpc=lambda **kwargs: rpc)
        sdk.resolve = listings
        sdk.snapshot = lambda *args, **kwargs: None
        sdk._get_portfolio_state = lambda: PortfolioState()
        manager = AutoExecutor(str(tmp_path / 'identity_executor.duckdb'), paper_trading=True,
                               cooldown_seconds=0, sdk_factory=lambda: sdk)

        def fill(trade):
            assert any(existing is trade for existing in server.placed)
            quantity = float(trade.order.totalQuantity)
            ctx.inventory[trade.contract.conId] += quantity * (1 if trade.order.action == 'BUY' else -1)
            trade.order.filledQuantity = quantity
            trade.orderStatus.filled = quantity
            trade.orderStatus.remaining = 0.0
            trade.orderStatus.avgFillPrice = 10
            trade.orderStatus.status = 'Filled'
            server.order_tracker.on_trade(trade)
            assert server.order_tracker.flush(timeout=1)

        ctx.manager, ctx.sdk, ctx.fill = manager, sdk, fill
        yield ctx
    finally:
        try:
            if manager is not None:
                manager.intents.journal.close()
        finally:
            server.order_tracker.close(timeout=1)
            if server.order_tracker._journal is not None:
                server.order_tracker._journal.close()
            journal = getattr(server, '_server_order_journal', None)
            if journal is not None:
                journal.journal.close()
            if server.order_tracker._temporary is not None:
                server.order_tracker._temporary.cleanup()


def _native_holding_of_four(ctx):
    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, quantity=4))
    entry, = ctx.server.placed
    assert (entry.contract.conId, entry.order.action, entry.order.totalQuantity) == (HELD.conId, 'BUY', 4)
    ctx.fill(entry)
    ctx.manager.manage_positions()
    assert ctx.manager.state.open_position(NATIVE_OWNER, HELD.conId)['quantity'] == 4
    assert ctx.inventory == {HELD.conId: 104.0, OTHER.conId: 50.0}


def _native_sell(ctx):
    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, action=Action.SELL,
                                          bar_ts=TS + pd.Timedelta(minutes=1)))
    return [trade for trade in ctx.server.placed if trade.order.action == 'SELL']


@pytest.mark.parametrize('ambiguous_symbol', [False, True], ids=['two-listings', 'symbol-names-two-conids'])
def test_native_close_sells_the_holdings_contract_and_no_other(native, ambiguous_symbol):
    """With ``ambiguous_symbol`` the catalogue answers the holding's SYMBOL with two conIds
    (a re-issued contract kept beside its predecessor): only the conId the executor pins
    still names one listing."""
    ctx = native
    if ambiguous_symbol:
        duplicate = copy.copy(HELD)
        duplicate.conId = 1100
        ctx.catalogue.append(duplicate)
    _native_holding_of_four(ctx)

    sells = _native_sell(ctx)

    assert [(trade.contract.conId, trade.contract.symbol, trade.order.totalQuantity) for trade in sells] \
        == [(HELD.conId, 'AUDIT', 4)], 'the close was not placed, or was placed for another contract'
    closing, = ctx.manager.intents.all(strategy=NATIVE_OWNER, conid=HELD.conId, kind='CLOSE')
    proposal = ctx.proposals.get(closing['payload']['proposal_id'])
    # The durable proposal - what an operator reviews and the ledger keeps - describes that order.
    assert (proposal.status, proposal.action, proposal.quantity) == ('EXECUTED', 'SELL', 4)
    assert (proposal.symbol, proposal.sec_type, proposal.exchange, proposal.currency) \
        == (sells[0].contract.symbol, sells[0].contract.secType, 'SMART', sells[0].contract.currency)
    assert (proposal.metadata['con_id'], proposal.metadata['conid']) == (HELD.conId, HELD.conId)
    assert proposal.order_ids == [sells[0].order.orderId]
    ctx.fill(sells[0])
    ctx.manager.manage_positions()
    assert ctx.inventory == {HELD.conId: 100.0, OTHER.conId: 50.0}, 'the other listing\'s shares moved'
    assert ctx.manager.state.open_position(NATIVE_OWNER, HELD.conId) is None
