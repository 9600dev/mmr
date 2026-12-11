"""An order whose value underflows: what refuses it, and what never does (BUG-61).

``quantity x price x multiplier`` can round to zero: 1e-200 shares of an
instrument quoted at 1e-200. ``order_notional`` reported that as a valuation of
0.0 until 2026-12-11. It now says the order could not be valued, as it always
did for a product that overflows. Nothing reachable with market data changes.
What changes formally, and only for OPENING orders, is pinned here through the
real stack (``tests/staged_broker.py``: the RPC entry, the Trader, the gates,
the chokepoint and its audit writer; only the far side of the IB adapter is a
fake):

  * the approver tier refuses the open as "could not be valued" - a zero is
    under every threshold, so it used to go out with no key;
  * the audit record of a submission says it could not be valued - it used to
    say $0, with confidence;
  * a day holding such a submission refuses further opens while a turnover cap
    is on - it used to count as free;
  * an approved AMOUNT does not cover the quantity - a zero fits every budget;
  * ``propose`` records no leverage estimate for it.

And what does not change: in each of those states an EXIT reaches the broker
exactly as it did. The valuation is never asked whether an exit may go out.
"""
import datetime as dt
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from gate_harness import GateClock
from staged_broker import ACCOUNT, audit, other, staged_stack
from trader.data.event_store import EventType, TradingEvent
from trader.data.proposal_store import ProposalStore
from trader.sdk import MMR
from trader.trading.proposal import ExecutionSpec, TradeProposal
from trader.trading.risk_gate import RiskGate, RiskLimits

TINY = 1e-200                 # a number of shares, and the price of one: their product rounds to zero
KEY = 'server-secret'
NOT_VALUED = 'could not be valued'
BOTH_PATHS = pytest.mark.parametrize('path', ['direct', 'expressive'])


def _quote_at(stack, contract, price):
    stack.broker.quote(contract, bid=price, ask=price, last=price)


def _tier_on(stack, threshold=3000.0):
    """The approver tier, with a key configured that no order here supplies unless it says so."""
    stack.trader.approver_required_above_usd = threshold
    stack.trader.approver_key = KEY


async def _order(stack, path, contract, action, quantity, **kwargs):
    """A MARKET order through one of the two order paths, entered at the RPC handler."""
    if path == 'direct':
        return await stack.api.place_order_simple(
            contract, action, None, quantity, None, market_order=True, **kwargs)
    return await stack.api.place_expressive_order(
        contract, action, quantity, {'order_type': 'MARKET'}, algo_name='global', **kwargs)


def _sent(stack):
    return [(s.symbol, s.action, s.quantity, s.order_type) for s in stack.broker.sent]


def _submissions(stack):
    """The ORDER_SUBMITTED rows, oldest first: (side, quantity, exit-class, notional, evaluable)."""
    rows = stack.trader.event_store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_SUBMITTED)
    return [(row.action, row.quantity, bool((row.metadata or {}).get('exit_class')),
             row.metadata['notional'], row.metadata['notional_evaluable'])
            for row in sorted(rows, key=lambda row: row.order_id)]


def _flip_outcome(result, path):
    return result.execution_outcome if path == 'direct' else result.obj


# ---------------------------------------------------------------------------
# The approver tier
# ---------------------------------------------------------------------------

@BOTH_PATHS
@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['BUY', 'SELL'], ids=['a-long', 'a-short'])
async def test_an_open_whose_value_underflows_is_not_valued_at_the_tier(tmp_path, path, action):
    """It is not "worth nothing, so under the threshold": the tier cannot say what it is
    worth, and what the tier cannot value does not open - with the key or without it."""
    stack = staged_stack(tmp_path, gate=True)
    try:
        _quote_at(stack, audit(), TINY)
        _tier_on(stack)

        refused = await _order(stack, path, audit(), action, TINY)
        assert not refused.is_success() and NOT_VALUED in refused.error
        keyed = await _order(stack, path, audit(), action, TINY, approver_key=KEY)
        assert not keyed.is_success() and NOT_VALUED in keyed.error       # a key is not a price
        assert stack.broker.sent == []

        # The control: ONE share at that price is worth 1e-200 - a number, and under the
        # threshold. So what refused the orders above is the product, not the tiny price.
        placed = await _order(stack, path, audit(), action, 1)
        assert placed.is_success(), placed.error
        assert _sent(stack) == [('AUDIT', action, 1.0, 'MKT')]
    finally:
        stack.close()


@BOTH_PATHS
@pytest.mark.asyncio
@pytest.mark.parametrize('held, action', [(100, 'SELL'), (-100, 'BUY'), (TINY, 'SELL'), (-TINY, 'BUY')],
                         ids=['part-of-a-long', 'part-of-a-short', 'a-whole-long', 'a-whole-short'])
async def test_an_exit_whose_value_underflows_goes_out_with_no_key(tmp_path, path, held, action):
    """The same quantity at the same price as the open the tier refuses above, on the side
    that reduces the position: sent as asked, nothing cancelled, no key asked for."""
    stack = staged_stack(tmp_path, held=held, gate=True)
    try:
        _quote_at(stack, audit(), TINY)
        _tier_on(stack)

        result = await _order(stack, path, audit(), action, TINY)

        assert result.is_success(), result.error
        (sent,) = stack.broker.sent
        assert (sent.con_id, sent.action, sent.quantity, sent.order_type, sent.account, sent.transmit) == (
            100, action, TINY, 'MKT', ACCOUNT, True)
        assert stack.broker.cancels == []
        # ... and the audit row says what is true of it: an exit that could not be valued.
        assert _submissions(stack) == [(action, TINY, True, 0.0, False)]
    finally:
        stack.close()


@BOTH_PATHS
@pytest.mark.asyncio
async def test_the_reduction_of_a_flip_goes_out_when_its_opening_half_cannot_be_valued(tmp_path, path):
    """Long 1e-200, SELL 3e-200: the close is placed; the short it would open is the open
    the tier cannot value."""
    stack = staged_stack(tmp_path, held=TINY, gate=True)
    try:
        _quote_at(stack, audit(), TINY)
        _tier_on(stack)

        result = await _order(stack, path, audit(), 'SELL', 3 * TINY)

        assert _sent(stack) == [('AUDIT', 'SELL', TINY, 'MKT')]          # the reduction, and only it
        outcome = _flip_outcome(result, path)
        assert outcome['reduction']['status'] == 'SUBMITTED'
        assert outcome['opening']['status'] == 'REJECTED' and NOT_VALUED in outcome['opening']['error']
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# The audit record, and the day's turnover that is read from it
# ---------------------------------------------------------------------------

@BOTH_PATHS
@pytest.mark.asyncio
async def test_the_audit_record_says_an_underflowed_value_could_not_be_valued(tmp_path, path, caplog):
    """With the tier off the open is placed (the concentration check does its own
    arithmetic and reads a zero). Its record does not claim a valuation of $0."""
    stack = staged_stack(tmp_path, gate=True)
    try:
        _quote_at(stack, audit(), TINY)
        with caplog.at_level('WARNING'):
            result = await _order(stack, path, audit(), 'BUY', TINY)
        assert result.is_success(), result.error
        assert _submissions(stack) == [('BUY', TINY, False, 0.0, False)]
        assert 'could not value BUY' in caplog.text and 'recorded as not evaluable' in caplog.text
    finally:
        stack.close()


@BOTH_PATHS
@pytest.mark.asyncio
async def test_a_day_holding_an_open_that_could_not_be_valued_refuses_opens_and_never_an_exit(
        tmp_path, monkeypatch, path):
    """A turnover cap is a sum, and a day with a term nobody could value has no sum: no
    further open that day. The exit is not an open, and is not asked."""
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)     # one day, whatever the wall clock
    stack = staged_stack(tmp_path, other_held=30, gate=True)
    try:
        stack.trader.risk_gate.limits = RiskLimits(max_daily_open_notional=1_000_000.0)
        _quote_at(stack, audit(), TINY)
        unvalued = await _order(stack, path, audit(), 'BUY', TINY)
        assert unvalued.is_success(), unvalued.error
        stack.broker.quote(audit(), bid=9.98, ask=10.02, last=10.0)       # an ordinary market again

        refused = await _order(stack, path, audit(), 'BUY', 10)
        closing = await _order(stack, path, other(), 'SELL', 30)

        assert not refused.is_success()
        assert "1 of today's opening submissions could not be valued by this build" in refused.error
        assert closing.is_success(), closing.error
        assert _sent(stack) == [('AUDIT', 'BUY', TINY, 'MKT'), ('OTHER', 'SELL', 30.0, 'MKT')]
        assert _submissions(stack)[-1] == ('SELL', 30.0, True, 30 * 20.0, True)
    finally:
        stack.close()


@BOTH_PATHS
@pytest.mark.asyncio
async def test_a_day_of_ordinary_opens_is_still_a_sum(tmp_path, monkeypatch, path):
    """The control for the test above: the same cap, the same second order, after an open
    that COULD be valued."""
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)
    stack = staged_stack(tmp_path, gate=True)
    try:
        stack.trader.risk_gate.limits = RiskLimits(max_daily_open_notional=1_000_000.0)
        for quantity in (1, 10):
            result = await _order(stack, path, audit(), 'BUY', quantity)
            assert result.is_success(), result.error
        assert [row[3:] for row in _submissions(stack)] == [(10.0, True), (100.0, True)]
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# The turnover reader's own fallback
# ---------------------------------------------------------------------------
#
# A row whose record carries no usable notional is valued from its price
# column, and then from the price its order filled at. That fallback is the
# same arithmetic: a price column that IS a price and underflows against the
# quantity is not a valuation of zero.

NOON = dt.datetime(2026, 12, 8, 12, 0)
UNVALUED = {'notional': 0.0, 'notional_evaluable': False}     # what the chokepoint writes when it cannot value
LEGACY = {}                                                   # a row from before notionals were recorded


@pytest.mark.parametrize('metadata, price, quantity, fill, expected', [
    # expected: (the day's total, rows this build could not value, rows of old history)
    (UNVALUED, TINY, TINY, None, (0.0, 1, 0)),                # was (0.0, 0, 0): counted, at nothing
    (LEGACY, TINY, TINY, None, (0.0, 0, 1)),                  # was (0.0, 0, 0)
    # the price column decides: it IS a price, so the fill after it is not tried
    (UNVALUED, TINY, TINY, 10.0, (0.0, 1, 0)),                # was (0.0, 0, 0)
    # controls. No price in the column (a MARKET order): the fill values the row, as it always did
    (UNVALUED, 0.0, TINY, 10.0, (TINY * 10.0, 0, 0)),
    (UNVALUED, 0.0, 4.0, 12.5, (50.0, 0, 0)),
    # ... and a price column that multiplies out is a valuation
    (UNVALUED, 12.5, 4.0, None, (50.0, 0, 0)),
    (LEGACY, 12.5, 4.0, None, (50.0, 0, 0)),
], ids=['unvalued-row', 'legacy-row', 'unvalued-row-with-a-fill', 'market-row-valued-by-its-fill',
        'ordinary-market-row', 'ordinary-limit-row', 'ordinary-legacy-row'])
def test_the_turnover_reader_does_not_read_an_underflowing_price_as_zero_dollars(
        event_store, monkeypatch, metadata, price, quantity, fill, expected):
    GateClock(NOON).install(monkeypatch)                      # the reader's "today", whatever the wall clock
    row = dict(timestamp=NOON, strategy_name='orb_audit', conid=100, symbol='AUDIT', action='BUY',
               quantity=quantity, order_id=7)
    event_store.append(TradingEvent(event_type=EventType.ORDER_SUBMITTED, price=price,
                                    metadata=dict(metadata), **row))
    if fill is not None:
        event_store.append(TradingEvent(event_type=EventType.ORDER_FILLED, price=fill, metadata={}, **row))

    gate = RiskGate(RiskLimits(max_daily_open_notional=1_000_000.0), event_store)
    total, _by_owner, unvaluable, legacy = gate._daily_open_notional()

    assert (total, unvaluable, legacy) == expected


# ---------------------------------------------------------------------------
# An approved amount
# ---------------------------------------------------------------------------

def _approved_amount(stack, action, amount):
    """An APPROVED proposal for a MARKET order sized by an account-base AMOUNT, as the
    store holds it once it has been reviewed. Returns (proposal id, the wire request)."""
    stack.trader.require_proposal_approval = True
    store = ProposalStore(stack.trader.duckdb_path)
    proposal = TradeProposal(symbol='AUDIT', action=action, amount=amount, sec_type='STK',
                             execution=ExecutionSpec(order_type='MARKET'), metadata={'con_id': 100})
    pid = store.add(proposal)
    assert store.try_transition(pid, 'PENDING', 'APPROVED')
    request = dict(contract=audit(), action=action, execution_spec=proposal.execution.to_dict(),
                   algo_name='proposal', client_intent_id=f'proposal:{pid}', proposal_id=pid)
    return pid, request


@pytest.mark.asyncio
async def test_an_approved_amount_does_not_cover_a_quantity_whose_value_underflows(tmp_path):
    """The budget match values the submitted quantity at the server's own price. A value
    that rounds to zero is not "within 500 dollars": it is no value, and approves nothing."""
    stack = staged_stack(tmp_path, gate=True)
    try:
        _quote_at(stack, audit(), TINY)
        _pid, request = _approved_amount(stack, 'BUY', 500.0)

        refused = await stack.api.place_expressive_order(quantity=TINY, **request)

        assert not refused.is_success()
        assert 'Opening authorization refused' in refused.error and 'does not match' in refused.error
        assert stack.broker.sent == []
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_same_approved_amount_covers_a_quantity_it_can_value(tmp_path):
    """The control: 50 shares at 10.00 are 500 dollars."""
    stack = staged_stack(tmp_path, gate=True)
    try:
        _pid, request = _approved_amount(stack, 'BUY', 500.0)
        placed = await stack.api.place_expressive_order(quantity=50, **request)
        assert placed.is_success(), placed.error
        assert _sent(stack) == [('AUDIT', 'BUY', 50.0, 'MKT')]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_an_exit_under_an_amount_it_cannot_be_valued_against_still_goes_out(tmp_path):
    """Approval is required to OPEN. The request that the budget cannot be matched for is
    placed all the same when every share of it reduces the position."""
    stack = staged_stack(tmp_path, held=100, gate=True)
    try:
        _quote_at(stack, audit(), TINY)
        _pid, request = _approved_amount(stack, 'SELL', 500.0)

        result = await stack.api.place_expressive_order(quantity=TINY, **request)

        assert result.is_success(), result.error
        assert _sent(stack) == [('AUDIT', 'SELL', TINY, 'MKT')]
        assert stack.broker.cancels == []
        assert _submissions(stack) == [('SELL', TINY, True, 0.0, False)]
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# propose: the leverage estimate
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('quantity, estimated', [(1, 0.3), (TINY, None)],
                         ids=['a-value', 'a-value-that-underflows'])
def test_propose_estimates_no_leverage_for_a_value_it_cannot_compute(quantity, estimated):
    """An enrichment only: the proposal is stored either way. One share at 100 moves the
    estimate from 0.2 to 0.3; 1e-200 shares at 1e-200 have no value to add, and the
    estimate is left out rather than reported as "unchanged"."""
    mmr = MMR.__new__(MMR)
    store = MagicMock()
    store.add.return_value = 1
    mmr._proposal_store = lambda: store
    price = 100 if estimated is not None else TINY
    mmr.snapshot = MagicMock(return_value={'last': price, 'bid': price, 'ask': price})
    mmr._client = MagicMock()
    mmr._client.is_setup = True
    mmr._client.rpc.return_value.get_account_values.return_value = {
        'NetLiquidation': {'value': '1000'}, 'GrossPositionValue': {'value': '200'},
        'BuyingPower': {'value': '1000'}}
    mmr._fx_rates = lambda: {'USD': 1.0}
    mmr._resolve_contract = MagicMock(return_value=SimpleNamespace(
        conId=123, secType='STK', currency='USD', multiplier=''))

    proposal_id, leverage, _snapshot = mmr.propose('TEST', 'BUY', quantity=quantity, currency='USD')

    assert proposal_id == 1 and store.add.call_count == 1
    if estimated is None:
        assert leverage is None
    else:
        assert (leverage['current_leverage'], leverage['estimated_leverage']) == (0.2, estimated)
