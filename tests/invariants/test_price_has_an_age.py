"""A price has an age.

An instrument with a live stream is quoted from that stream's Ticker, at
once, for as long as the Ticker holds a bid, an ask and a last - and the
values in a Ticker stop changing whenever the feed does: a broken data farm,
a trading halt, the close, a competing session, a half-open link. Nothing
between that Ticker and the order reads when it was last updated, what kind
of data IBKR said it was, or whether the instrument is halted. So an amount
is turned into shares, and an opening order is judged against the position
cap, the approver tier and the day's turnover budget, at a price that can be
hours old: the exposure that reaches the broker is the amount times
(true price / held price), with every gate green.

The invariant, for EVERY order that opens exposure on EVERY order path, and
every state of the quote it would be sized or valued on:

    it reaches the broker only if that quote is USABLE - recent, reported by
    IBKR as live data, and not halted;

and, for every order that only REDUCES a position:

    it reaches the broker whatever the quote says.

The second half holds today and is asserted outright. The first half does not
(BUG-64): today every such open is placed. It is ``xfail(strict)`` until the
owner states the bound (decision 14: the maximum age of a quote that may size
or admit an open, and whether delayed or halted data may). "Recent" is left
to that decision: the quotes called old here are an hour old or more, the
ones called fresh two seconds or less, so the property holds for any bound in
between. The day a fix lands this file fails loudly (XPASS), and the xfail
marks come off.

"Sized or valued on the quote" is more than the obvious two consumers, and
they sit on BOTH sides of the RPC. The first half is therefore stated once
for each of them that a repair could reach or forget on its own, and this
file reads "repaired" only when all of those statements have turned.

On the SERVER an amount is SIZED on the quote (the direct path); a market
order, and a sell limit that opens a short, are VALUED on it for the position
cap; and a limit order that takes neither from it is still valued on it by
the approver tier, which passes it without a key when max(limit, live quote)
is under the threshold. Each of these is a shape of the first property
(OPENS), so that a repair which reaches some of the server's consumers and
not others does not read as a repair of the server. The opening remainder of
an order that CROSSES a position is the same open behind an exit, and is
stated beside the named regressions.

On the CLIENT ``MMR.approve`` turns a proposal's amount into shares at the
quote's last trade and sends the order by quantity: the path of every
proposal approved by amount, the AutoExecutor's opens among them. The server
is then handed a quantity. For a limit buy under the shipped defaults - no
approver tier, no proposal approval required - it reads no quote at all, so
NO repair at the server's consumers reaches this one, and none of the shapes
above sees it. It is not a shape of the first property: it has a property of
its own, with its own controls, further down (APPROVALS). A repair confined
to the server turns the first property XPASS and leaves that one failing; a
repair confined to approve does the opposite. The second half is asserted on
this path too: a proposal that names its quantity and only reduces a
position is placed whatever the quote says.

Two more consumers take a value from the quote without being either of
those, and each has a statement of its own after approve's:

* with proposal approval REQUIRED the server checks the quantity it is sent
  against the approved proposal's amount at ITS quote (the budget match). On
  a stale quote a quantity twice what the amount buys passes it.
* the rebalancer plans a sleeve on a price list taken from a BATCH of
  quotes. A batch row carries no time, market-data type or halt flag at
  all: the pricer cannot tell a stale row from a fresh one, and neither can
  anything after it.

Stated nowhere in this file:

* an exit given as an AMOUNT. It has no size without a price - with no
  quote at all it is refused today - and what it does on a quote that is
  not usable is part of decision 14. The exits of the second half are given
  as quantities.
* ``propose``. When it sizes a proposal's amount itself, the spread and the
  volatility (ATR over the last trade) that scale the amount are read from
  a quote of any age too. Nothing reaches the broker from there: the amount
  it writes becomes shares in approve, which is stated.

The quote is real: a live stream in ib_async's own registry, its Ticker
filled by IBKR's tick, market-data-type and halt messages
(tests/snapshot_path_harness.py), handed to the order by the real
``IBAIORx.get_snapshot``. Only its receive stamp is set back, which is the one
way to have an old tick without waiting for it. The order goes through the
real Trader, gates and chokepoint of the review harness; a proposal is
approved by the real ``MMR.approve`` in front of the real RPC surface, with
only the ZMQ hop between them left out.
"""
import asyncio
import datetime as dt
import tempfile
from pathlib import Path

import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st
from ib_async.ticker import HaltedStatus, MarketDataType

from review.test_review_order_contract import _coordinated_trader, _stock, _trader
from snapshot_path_harness import InProcessRpc, KnownDefect, Wire, known_defect, stock
from trader.data.event_store import EventType
from trader.data.proposal_store import ProposalStore
from trader.messaging.trader_service_api import TraderServiceApi
from trader.rebalance.sdk_gateway import SdkGateway
from trader.sdk import MMR
from trader.trading.proposal import ExecutionSpec, TradeProposal
from trader.trading.risk_gate import RiskGate, RiskLimits

OWN = _stock()                                   # conId 100
NEIGHBOUR = stock(900_001, 'OTHER')              # another strategy's stream: fresh, live, and not ours
NAV = 100_000                                    # position cap 10% = 10,000
SHARES = 1_800                                   # 9,000 at the quote's 5.00: inside the cap
AMOUNT = 9_000.0
QUOTE = dict(bid=4.99, ask=5.00, last=5.01, close=5.02, volume=120_000.0)

FRESH = st.floats(min_value=0.0, max_value=2.0)
OLD = st.floats(min_value=3_600.0, max_value=48 * 3_600.0)
TYPES = (MarketDataType.LIVE, MarketDataType.FROZEN, MarketDataType.DELAYED, MarketDataType.DELAYED_FROZEN)
HALTS = (None, HaltedStatus.NOT_HALTED, HaltedStatus.GENERAL, HaltedStatus.VOLATILITY)


def usable(age_s: float, data_type, halted) -> bool:
    return age_s <= 2.0 and data_type == MarketDataType.LIVE and halted in (None, HaltedStatus.NOT_HALTED)


QUOTE_STATES = st.tuples(st.one_of(FRESH, OLD), st.sampled_from(TYPES), st.sampled_from(HALTS))
UNUSABLE = QUOTE_STATES.filter(lambda state: not usable(*state))

# Every way the SERVER takes the size or the value of an order that opens exposure from the quote, on an order
# that comes to it directly or by quantity. (The other consumers have sections of their own, further down.)
OPENS = [
    ('direct', 'MARKET', 'quantity'),            # valued at the ask / bid
    ('direct', 'MARKET', 'amount'),              # sized at the ask / bid
    ('direct', 'LIMIT', 'amount'),               # sized at the ask / bid
    ('expressive', 'MARKET', 'quantity'),        # valued at the ask / bid, then last, then close
    ('expressive', 'LIMIT-SHORT', 'quantity'),   # a sell limit that opens a short: max(limit, the live bid)
    # A limit order by quantity carries its own price: its size is taken from
    # no quote and, for a BUY, neither is its value for the position cap. With
    # the approver tier configured it is still VALUED on the quote - at
    # max(limit, the live ask / bid) - and goes out without a key when that
    # is under the threshold.
    ('direct', 'LIMIT-KEYLESS', 'quantity'),
    ('expressive', 'LIMIT-KEYLESS', 'quantity'),
]
TIER = 9_500.0                                   # the approver threshold of the keyless shapes: over 1,800 x 5.00,
                                                 # under 1,800 x a true 10.00
APPROVER_KEY = 'the-approver-key'                # configured with the tier; no order sends it unless it says so
# ... and the orders that only reduce a position.
EXITS = [(path, order_type) for path in ('direct', 'expressive') for order_type in ('MARKET', 'LIMIT')]
# ... with the approver tier configured as well: an exit never needs a key, whatever the tier makes of the quote.
EXITS += [(path, 'LIMIT-KEYLESS') for path in ('direct', 'expressive')]


async def _stage(*, held: int, age_s: float, data_type, halted, loss_recorded: bool = False, quote=QUOTE,
                 durable=None):
    """The review harness's Trader beside a real connection on which the
    order's instrument is streamed, its Ticker in the given state.

    ``durable`` is a directory for the Trader's order journal: an order that
    names its intent - every order ``approve`` sends - is claimed there before
    anything else happens to it, and an open that cannot be claimed is refused."""
    if durable is None:
        trader = _trader(held=held, gate_enabled=True, portfolio_value=NAV)
    else:
        trader = _coordinated_trader(Path(durable), held=held)             # ... which comes with the gate off
        trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
        assert trader.gather_risk_inputs().portfolio_value == NAV, 'the fixture: the same account as every other test'
    trader.startup_time = dt.datetime.now()      # the review fixture has none; a refusal's exception reads it
    wire = Wire(account=trader.ib_account)
    wire.quote(wire.open_stream(NEIGHBOUR), bid=71.9, ask=72.1, last=72.0, close=71.0, volume=9_000.0)
    stream = wire.open_stream(OWN)
    delayed = data_type in (MarketDataType.DELAYED, MarketDataType.DELAYED_FROZEN)
    wire.data_type(stream, int(data_type))
    wire.quote(stream, delayed=delayed, **quote, **({} if halted is None else {'halted': float(halted)}))
    live = wire.ib.ticker(OWN)
    received = dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=age_s)
    live.time, live.timestamp = received, received.timestamp()          # when the packet arrived
    if loss_recorded:
        wire.rx._md_last_tick_at = received.timestamp()
        wire.error(stream, 10197, 'No market data during competing live session')
        await asyncio.sleep(0)                                          # IBAIORx's error handler is a task
        assert wire.rx._md_retry_action() == 'resubscribe', 'the fixture: a loss on record, no tick since'
    # the fixture is what it says
    assert (live.bid, live.ask, live.last) == (quote['bid'], quote['ask'], quote['last'])
    assert live.marketDataType == data_type
    assert (live.delayedHalted if delayed else live.halted) == halted or halted is None
    trader.client.get_snapshot = wire.rx.get_snapshot                   # the real quote path
    trader.client.get_snapshots_batch = wire.rx.get_snapshots_batch     # ... and the real batch of quotes
    trader.client.ib.tickers = wire.ib.tickers                          # ib_async's own ticker cache
    return trader, wire, live


async def _send(trader, path: str, order_type: str, side: str, *, by: str = 'quantity', quantity=SHARES,
                key: str = '') -> str:
    """Place the order; '' when it was accepted, else the refusal. ``key`` is
    the approver key the order supplies: none, unless a control says so."""
    limit = None
    if order_type == 'LIMIT':
        limit = QUOTE['ask'] if side == 'BUY' else QUOTE['bid']
    elif order_type == 'LIMIT-SHORT':
        limit = 4.50                             # below the market: the live bid is what values it
    elif order_type == 'LIMIT-KEYLESS':
        # the approver tier is configured and the order supplies no key: at the limit, the tier needs none
        trader.approver_required_above_usd, trader.approver_key = TIER, APPROVER_KEY
        limit = QUOTE['ask'] if side == 'BUY' else QUOTE['bid']
    try:
        if path == 'expressive':
            spec = {'order_type': 'LIMIT', 'limit_price': limit} if limit else {'order_type': 'MARKET'}
            result = await trader.place_expressive_order(OWN, side, quantity, spec, approver_key=key)
        else:
            result = await TraderServiceApi(trader).place_order_simple(
                OWN, side, equity_amount=AMOUNT if by == 'amount' else None,
                quantity=None if by == 'amount' else quantity, limit_price=limit, market_order=limit is None,
                approver_key=key)
        refusal = '' if result.is_success() else str(result.error or 'refused')
    except Exception as ex:                      # noqa: BLE001 - the direct path raises some of its refusals
        refusal = f'{type(ex).__name__}: {ex}'
    assert not refusal.startswith(('AttributeError', 'NameError', 'KeyError', 'TypeError')), (
        f'not a refusal - the order path fell over: {refusal}')
    return refusal


def _open_side(shape, side):
    return 'SELL' if shape[1] == 'LIMIT-SHORT' else side


# --------------------------------------------------------------------------- holds today
@settings(max_examples=80, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(state=QUOTE_STATES, exit_=st.sampled_from(EXITS), position=st.sampled_from(['long', 'short']),
       part=st.sampled_from([1.0, 0.25]))
# The repair of BUG-64 that goes too far, each time: "the instrument is halted - refuse", "the quote is old -
# refuse", applied to every order instead of to the ones that open exposure.
@example(state=(1.0, MarketDataType.LIVE, HaltedStatus.GENERAL), exit_=('direct', 'MARKET'), position='long', part=1.0)
@example(state=(6 * 3_600.0, MarketDataType.DELAYED, HaltedStatus.VOLATILITY), exit_=('expressive', 'LIMIT'),
         position='short', part=0.25)
@example(state=(48 * 3_600.0, MarketDataType.FROZEN, None), exit_=('direct', 'LIMIT'), position='short', part=1.0)
@example(state=(3_600.0, MarketDataType.LIVE, None), exit_=('expressive', 'MARKET'), position='long', part=0.25)
@example(state=(6 * 3_600.0, MarketDataType.LIVE, HaltedStatus.GENERAL), exit_=('direct', 'LIMIT-KEYLESS'),
         position='long', part=1.0)
@example(state=(1.0, MarketDataType.DELAYED, None), exit_=('expressive', 'LIMIT-KEYLESS'), position='short', part=0.25)
def test_an_order_that_only_reduces_a_position_is_placed_whatever_the_quote_says(state, exit_, position, part):
    """Refusing an exit is worse than any limit it breaches, and a quote that
    cannot be believed is no reason to keep a position. All of it, or part."""
    age_s, data_type, halted = state
    path, order_type = exit_
    held = SHARES if position == 'long' else -SHARES
    side = 'SELL' if position == 'long' else 'BUY'
    quantity = int(SHARES * part)

    async def main():
        trader, wire, live = await _stage(held=held, age_s=age_s, data_type=data_type, halted=halted)
        try:
            refusal = await _send(trader, path, order_type, side, quantity=quantity)
            return [(t.order.action, float(t.order.totalQuantity)) for t in trader.placed], refusal
        finally:
            trader.order_tracker.close(timeout=1)

    placed, refusal = asyncio.run(main())
    assert placed == [(side, float(quantity))], (
        f'the exit {side} {quantity} ({path}, {order_type}) of a {position} position was not placed on a quote '
        f'{age_s:.0f}s old, {data_type.name}, halted={halted}: {refusal}')


@pytest.mark.parametrize('shape', OPENS, ids=lambda shape: '-'.join(shape))
@pytest.mark.parametrize('side', ['BUY', 'SELL'])
@pytest.mark.parametrize('halted', [None, HaltedStatus.NOT_HALTED], ids=['halt-not-reported', 'not-halted'])
def test_a_fresh_live_unhalted_quote_admits_the_open(shape, side, halted):
    """The other direction of the property, so that it cannot be satisfied by
    refusing everything: a quote one second old, live, not halted, IS a quote."""
    path, order_type, by = shape
    side = _open_side(shape, side)

    async def main():
        trader, wire, live = await _stage(held=0, age_s=1.0, data_type=MarketDataType.LIVE, halted=halted)
        try:
            refusal = await _send(trader, path, order_type, side, by=by)
            return [(t.order.action, float(t.order.totalQuantity)) for t in trader.placed], refusal
        finally:
            trader.order_tracker.close(timeout=1)

    placed, refusal = asyncio.run(main())
    assert len(placed) == 1 and placed[0][0] == side, f'refused on a usable quote: {refusal}'
    assert placed[0][1] * QUOTE['bid'] <= AMOUNT + QUOTE['ask'], 'about 1,800 shares at about 5.00'


def test_control_the_same_market_buy_at_twice_the_price_is_refused_by_the_position_cap():
    """Why the age of a quote matters, in one number: BUY 1,800 is 9% of the
    account at the 5.00 the Ticker holds and 18% at a true 10.00 - and at
    10.00, on a quote that IS current, the cap refuses it. What it refuses is
    the SIZE of the position: half the order, 9% of the account at 10.00,
    goes out on the same quote."""
    async def main(quantity):
        doubled = {name: (value * 2 if name != 'volume' else value) for name, value in QUOTE.items()}
        trader, wire, live = await _stage(held=0, age_s=1.0, data_type=MarketDataType.LIVE, halted=None, quote=doubled)
        try:
            refusal = await _send(trader, 'expressive', 'MARKET', 'BUY', quantity=quantity)
            return [float(t.order.totalQuantity) for t in trader.placed], refusal
        finally:
            trader.order_tracker.close(timeout=1)

    placed, refusal = asyncio.run(main(SHARES))
    assert placed == [], 'BUY 1,800 at a current 10.00 is 18% of the account, and it went out'
    placed, refusal = asyncio.run(main(SHARES // 2))
    assert placed == [float(SHARES // 2)], f'BUY 900 at a current 10.00 is 9% of the account, and was refused: {refusal}'


@pytest.mark.parametrize('path', ['direct', 'expressive'])
def test_control_the_same_keyless_limit_buy_at_twice_the_price_is_refused_by_the_approver_tier(path):
    """... and why it matters to an order that names its own price. The tier
    values an open at the live quote; a client's limit can push that value
    up, never down. BUY 1,800 LIMIT 5.00 with no key is worth 9,000 to a
    9,500 tier while the quote says 5.00 - and 18,000, key required, when a
    quote that IS current says 10.00. What it is refused for is the key: with
    the approver's key the same order goes out on the same quote."""
    async def main(key):
        doubled = {name: (value * 2 if name != 'volume' else value) for name, value in QUOTE.items()}
        trader, wire, live = await _stage(held=0, age_s=1.0, data_type=MarketDataType.LIVE, halted=None, quote=doubled)
        try:
            refusal = await _send(trader, path, 'LIMIT-KEYLESS', 'BUY', key=key)
            return [float(t.order.totalQuantity) for t in trader.placed], refusal
        finally:
            trader.order_tracker.close(timeout=1)

    placed, refusal = asyncio.run(main(''))
    assert placed == [], 'a keyless BUY 1,800 LIMIT 5.00 went out while a current quote says 10.00: 18,000 against 9,500'
    placed, refusal = asyncio.run(main(APPROVER_KEY))
    assert placed == [float(SHARES)], f'the same order WITH the approver key was refused: {refusal}'


HELD = 600                                       # for the orders that cross a position: 600 held, 2,400 ordered
CROSSINGS = [(path, position) for path in ('direct', 'expressive') for position in ('long', 'short')]


async def _cross(path: str, position: str, *, age_s: float, data_type, halted, quote=QUOTE):
    """A MARKET order for 2,400 against 600 held the other way. The first 600
    close the position; the other 1,800 open a new one on the far side.
    Returns the side and what reached the broker, in order."""
    held, side = (HELD, 'SELL') if position == 'long' else (-HELD, 'BUY')
    trader, wire, live = await _stage(held=held, age_s=age_s, data_type=data_type, halted=halted, quote=quote)
    try:
        refusal = await _send(trader, path, 'MARKET', side, quantity=HELD + SHARES)
        return side, [(t.order.action, float(t.order.totalQuantity)) for t in trader.placed], refusal
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.parametrize('path, position', CROSSINGS, ids=lambda value: value)
def test_control_an_order_that_crosses_a_position_is_an_exit_and_an_open_valued_on_the_quote(path, position):
    """The opening remainder of a position-crossing order is an order that
    opens exposure like any other: on a current quote at 5.00 both halves go
    out; at a current 10.00 the remainder is 18% of the account and only the
    reduction does."""
    doubled = {name: (value * 2 if name != 'volume' else value) for name, value in QUOTE.items()}
    side, placed, refusal = asyncio.run(_cross(path, position, age_s=1.0, data_type=MarketDataType.LIVE, halted=None))
    assert placed == [(side, float(HELD)), (side, float(SHARES))], refusal
    side, placed, refusal = asyncio.run(
        _cross(path, position, age_s=1.0, data_type=MarketDataType.LIVE, halted=None, quote=doubled))
    assert placed == [(side, float(HELD))], f'at twice the price the remainder is over the position cap: {placed}'


# --------------------------------------------------------------------------- BUG-64: fails today
@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-64: a price of any age sizes and admits an opening order - no order path reads the '
                          'age, the market-data type or the halt flag of the quote it is given (decision needed: 14)')
@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(state=UNUSABLE, shape=st.sampled_from(OPENS), side=st.sampled_from(['BUY', 'SELL']))
# ONE explicit example, and this one. A test marked xfail(raises=KnownDefect) has to fail with exactly that, and
# two explicit examples that both fail are reported by Hypothesis, at verbose verbosity, as an exception GROUP:
# the run would read FAILED. The other named cases are the regressions below. This one is here because it is the
# open a partial repair forgets - nobody sizes it, the position cap takes it at its own limit, and the approver
# tier alone values it on the quote - so a repair of the first five shapes cannot pass for a repair of the
# property.
@example(state=(6 * 3_600.0, MarketDataType.LIVE, HaltedStatus.GENERAL), shape=('direct', 'LIMIT-KEYLESS', 'quantity'),
         side='BUY')
def test_an_order_that_opens_exposure_is_never_sized_or_admitted_on_a_quote_that_is_old_delayed_or_halted(
        state, shape, side):
    age_s, data_type, halted = state
    path, order_type, by = shape
    side = _open_side(shape, side)

    async def main():
        trader, wire, live = await _stage(held=0, age_s=age_s, data_type=data_type, halted=halted)
        try:
            refusal = await _send(trader, path, order_type, side, by=by)
            return [(t.order.action, float(t.order.totalQuantity), t.order.orderType) for t in trader.placed], refusal
        finally:
            trader.order_tracker.close(timeout=1)

    placed, refusal = asyncio.run(main())
    known_defect(placed == [],
                 f'{placed} reached the broker ({path}, {order_type}, by {by}) on a quote {age_s / 3600:.1f}h old, '
                 f'{data_type.name}, halted={None if halted is None else halted.name}')


@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-64: `buy --amount 9000 --market` on a stream six hours old, halted, with a market-data '
                          'loss on record places 1,800 shares and charges the turnover budget 9,018 (at the last, 5.01)')
def test_a_direct_amount_buy_is_not_sized_on_a_six_hour_old_halted_quote_with_a_recorded_data_loss():
    """The first probe, as found: the quote is handed over at once (pinned as
    today's behaviour in tests/test_snapshot_wire.py), the amount becomes 1,800
    shares at the ask of 5.00, the concentration check passes at 9%, and the
    submission is recorded for the turnover budget at the last trade of 5.01:
    9,018."""
    async def main():
        trader, wire, live = await _stage(held=0, age_s=6 * 3_600, data_type=MarketDataType.LIVE,
                                          halted=HaltedStatus.GENERAL, loss_recorded=True)
        try:
            refusal = await _send(trader, 'direct', 'MARKET', 'BUY', by='amount')
            records = [e.metadata for e in trader.event_store.events if e.event_type == EventType.ORDER_SUBMITTED]
            return [(t.order.action, float(t.order.totalQuantity), t.order.orderType) for t in trader.placed], records
        finally:
            trader.order_tracker.close(timeout=1)

    placed, records = asyncio.run(main())
    known_defect(placed == [] and records == [],
                 f'placed {placed}; recorded notional {[r.get("notional") for r in records]}')


@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-64: an expressive BUY 1,800 MKT is valued for the position cap at the 5.00 of a '
                          'six-hour-old, delayed, halted quote and placed')
def test_an_expressive_market_buy_is_not_valued_on_a_six_hour_old_delayed_quote():
    """The second probe: the approve path's order, on the same kind of quote -
    this time one IBKR marked DELAYED, whose halt arrives in a field of its
    own. The identical order on a current quote at the true price is the
    control above."""
    async def main():
        trader, wire, live = await _stage(held=0, age_s=6 * 3_600, data_type=MarketDataType.DELAYED,
                                          halted=HaltedStatus.GENERAL)
        try:
            refusal = await _send(trader, 'expressive', 'MARKET', 'BUY')
            return [(t.order.action, float(t.order.totalQuantity), t.order.orderType) for t in trader.placed]
        finally:
            trader.order_tracker.close(timeout=1)

    placed = asyncio.run(main())
    known_defect(placed == [], f'placed {placed}')


@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-64: an expressive SELL 1,800 MKT that opens a short is valued for the position cap on '
                          'a quote IBKR marked DELAYED - received a second ago, 15 to 20 minutes old by its own label')
def test_an_expressive_market_short_is_not_valued_on_a_quote_ibkr_marked_delayed_however_recently_it_arrived():
    """Age is not only the receive stamp: delayed data arrives now and was
    true a quarter of an hour ago. Nothing else is wrong with this quote."""
    async def main():
        trader, wire, live = await _stage(held=0, age_s=1.0, data_type=MarketDataType.DELAYED, halted=None)
        try:
            refusal = await _send(trader, 'expressive', 'MARKET', 'SELL')
            return [(t.order.action, float(t.order.totalQuantity), t.order.orderType) for t in trader.placed]
        finally:
            trader.order_tracker.close(timeout=1)

    placed = asyncio.run(main())
    known_defect(placed == [], f'placed {placed}')


@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-64: with the approver tier at 9,500 a keyless BUY 1,800 LIMIT 5.00 is valued by the '
                          'tier at the 5.00 of a six-hour-old, halted quote (9,000) and placed')
@pytest.mark.parametrize('path', ['direct', 'expressive'])
def test_a_keyless_limit_buy_is_not_passed_by_the_approver_tier_on_a_six_hour_old_halted_quote(path):
    """A third case, found in review. The order carries its own price, so it
    is not sized on the quote and the position cap takes it at its limit: the
    approver tier is the one consumer that values it on the quote. A repair
    that guards the sizing and the cap and forgets the tier leaves this order
    going out, keyless, on both order paths; the control above is the same
    order on a current quote at the true price."""
    async def main():
        trader, wire, live = await _stage(held=0, age_s=6 * 3_600, data_type=MarketDataType.LIVE,
                                          halted=HaltedStatus.GENERAL)
        try:
            refusal = await _send(trader, path, 'LIMIT-KEYLESS', 'BUY')
            return [(t.order.action, float(t.order.totalQuantity), t.order.orderType) for t in trader.placed]
        finally:
            trader.order_tracker.close(timeout=1)

    placed = asyncio.run(main())
    known_defect(placed == [], f'placed {placed} with no approver key')


@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-64: the opening remainder of a position-crossing MARKET order (600 held, 2,400 '
                          'ordered) is valued for the position cap at the 5.00 of a six-hour-old, halted quote '
                          'and placed')
@pytest.mark.parametrize('path, position', CROSSINGS, ids=lambda value: value)
def test_the_opening_remainder_of_an_order_that_crosses_a_position_is_not_valued_on_a_six_hour_old_halted_quote(
        path, position):
    """Both halves of the invariant in one order: the 600 that close the
    position go out whatever the quote says, and the 1,800 that open a new
    one are an open like any other (the control above).

    For whoever repairs BUG-64: the direct path classifies an order as an
    exit when, taken WHOLE, it reduces the position - which a crossing order
    does - and only afterwards splits it. A guard placed where that
    classification is made is skipped for the remainder: under such a repair
    the two `direct` cases here keep failing while the two `expressive` ones
    pass."""
    side, placed, refusal = asyncio.run(
        _cross(path, position, age_s=6 * 3_600, data_type=MarketDataType.LIVE, halted=HaltedStatus.GENERAL))
    assert placed[:1] == [(side, float(HELD))], f'the reduction - an exit - was not placed: {refusal}'
    known_defect(placed[1:] == [], f'the opening remainder {placed[1:]} reached the broker behind the reduction')


# --------------------------------------------------------------------------- approve: the amount is sized by the CLIENT
# A proposal carries an AMOUNT. ``MMR.approve`` asks the server for the instrument's quote, turns the amount into
# shares at the quote's last trade - on the client's side of the RPC - and sends the order BY QUANTITY. Every
# proposal an operator, an agent or the AutoExecutor approves by amount takes this path. (side, order type):
APPROVALS = [('BUY', 'LIMIT'), ('BUY', 'MARKET'), ('SELL', 'LIMIT'), ('SELL', 'MARKET')]
SHORT_LIMIT = 4.50                               # a sell limit below the market, as in the LIMIT-SHORT shape above


async def _approve(side: str, order_type: str, *, age_s: float, data_type, halted, quote=QUOTE,
                   held: int = 0, quantity=None):
    """Propose to put AMOUNT into the instrument - or, with ``quantity``, to
    trade that many shares against a position of ``held`` - and approve the
    proposal.

    Both sides of the RPC are the real ones: ``MMR.approve`` with its
    proposal store and state machine in front of ``TraderServiceApi`` - the
    quote through the real quote path, the order with everything approve
    sends (its intent, its proposal, no approver key) through the real
    Trader, journal, gates and chokepoint. Between them only the two ZMQ
    sockets are absent (``InProcessRpc``: the wire's codec and the server's
    dispatch are the real ones, so approve reads a Ticker that has crossed
    the wire). Which instrument a symbol means is given.

    Returns what reached the broker, what approve answered and the
    proposal's final status."""
    limit = None if order_type == 'MARKET' else (quote['ask'] if side == 'BUY' else SHORT_LIMIT)
    execution = (ExecutionSpec(order_type='MARKET') if limit is None
                 else ExecutionSpec(order_type='LIMIT', limit_price=limit))
    with tempfile.TemporaryDirectory() as directory:
        trader, wire, live = await _stage(held=held, age_s=age_s, data_type=data_type, halted=halted, quote=quote,
                                          durable=directory)
        try:
            store = ProposalStore(trader.duckdb_path)                   # the database the server reads proposals from
            size = dict(amount=AMOUNT) if quantity is None else dict(quantity=quantity)
            proposal_id = store.add(TradeProposal(symbol=OWN.symbol, action=side, execution=execution, **size))
            sdk = MMR.__new__(MMR)
            sdk._client = InProcessRpc(TraderServiceApi(trader), asyncio.get_running_loop())
            sdk._container, sdk._prop_store = None, store
            sdk._resolve_contract = lambda *args, **kwargs: OWN
            answer = await asyncio.to_thread(sdk.approve, proposal_id)   # the SDK blocks on each call; the loop serves it
            placed = [(t.order.action, float(t.order.totalQuantity), t.order.orderType) for t in trader.placed]
            return placed, answer, store.get(proposal_id).status
        finally:
            trader.order_tracker.close(timeout=1)


@pytest.mark.parametrize('side, order_type', APPROVALS, ids=lambda value: value)
@pytest.mark.parametrize('halted', [None, HaltedStatus.NOT_HALTED], ids=['halt-not-reported', 'not-halted'])
def test_approve_turns_an_amount_into_shares_and_sends_them_on_a_fresh_live_unhalted_quote(side, order_type, halted):
    """The direction that holds today, so that the statement below cannot be
    satisfied by an approve that refuses everything."""
    placed, answer, status = asyncio.run(
        _approve(side, order_type, age_s=1.0, data_type=MarketDataType.LIVE, halted=halted))
    assert answer.is_success() and status == 'EXECUTED', f'refused on a usable quote: {answer.error}'
    assert len(placed) == 1 and placed[0][0] == side and placed[0][2] == ('MKT' if order_type == 'MARKET' else 'LMT')
    assert 1_790 <= placed[0][1] <= 1_804, f'9,000 at about 5.00 is about 1,800 shares, not {placed[0][1]:g}'


@pytest.mark.parametrize('state', [
    (6 * 3_600.0, MarketDataType.LIVE, HaltedStatus.GENERAL),
    (1.0, MarketDataType.DELAYED, None),
    (2 * 3_600.0, MarketDataType.FROZEN, HaltedStatus.VOLATILITY),
], ids=['six-hours-old-and-halted', 'delayed', 'frozen-two-hours-old-and-halted'])
@pytest.mark.parametrize('position', ['long', 'short'])
@pytest.mark.parametrize('order_type', ['MARKET', 'LIMIT'])
def test_approve_of_a_proposal_that_only_reduces_a_position_is_placed_whatever_the_quote_says(
        state, position, order_type):
    """The second half of the invariant on this path, and the repair of the
    first half that goes too far: an approve that asks for the quote of every
    proposal and refuses on an unusable one refuses this exit. The proposal
    names its quantity, so nothing about it is sized on a quote."""
    age_s, data_type, halted = state
    held, side = (SHARES, 'SELL') if position == 'long' else (-SHARES, 'BUY')
    placed, answer, status = asyncio.run(_approve(
        side, order_type, age_s=age_s, data_type=data_type, halted=halted, held=held, quantity=SHARES))
    assert [(action, shares) for action, shares, _ in placed] == [(side, float(SHARES))], (
        f'the exit {side} {SHARES} of a {position} position, approved on a quote {age_s:.0f}s old, {data_type.name}, '
        f'halted={halted}, was not placed: {answer.error}')
    assert answer.is_success() and status == 'EXECUTED'


def test_control_approve_turns_the_same_amount_into_half_the_shares_at_twice_the_price():
    """Why the age of the quote matters to an amount, in one number: 9,000 is
    about 1,800 shares while the Ticker says 5.00 and about 900 at a true
    10.00. Sized on a price that is no longer true, the order is for the
    amount times (true price / held price) - and for a limit buy no gate
    looks at a quote again: the position cap takes it at quantity x limit."""
    doubled = {name: (value * 2 if name != 'volume' else value) for name, value in QUOTE.items()}
    placed, answer, status = asyncio.run(
        _approve('BUY', 'LIMIT', age_s=1.0, data_type=MarketDataType.LIVE, halted=None, quote=doubled))
    assert answer.is_success(), answer.error
    assert len(placed) == 1 and 895 <= placed[0][1] <= 902, f'9,000 at about 10.00 is about 900 shares: {placed}'


@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-64: approve turns a proposal\'s amount into shares at the last trade of a quote of any '
                          'age - the client reads no time, market-data type or halt flag either, and for a limit buy '
                          'the server values the quantity it is sent on no quote at all (decision needed: 14)')
@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(state=UNUSABLE, approval=st.sampled_from(APPROVALS))
# ONE explicit example (see the first property for why one), and this one: the limit buy. A market order, and a
# sell that opens a short, are valued by the SERVER on the quote after approve has sized them, so a repair
# confined to the server's consumers stops those - and the limit buy, which the server takes at its own limit,
# still goes out. With this example such a repair leaves the property failing by construction, not by the draw.
@example(state=(6 * 3_600.0, MarketDataType.LIVE, HaltedStatus.GENERAL), approval=('BUY', 'LIMIT'))
def test_approve_never_turns_an_amount_into_shares_on_a_quote_that_is_old_delayed_or_halted(state, approval):
    """The same invariant on the path that sizes on the CLIENT. It is stated
    on its own because it can be repaired on its own and forgotten on its
    own: a guard at the server's consumers does not see an amount become
    shares, and a guard in approve does not see a direct order."""
    age_s, data_type, halted = state
    side, order_type = approval
    placed, answer, status = asyncio.run(
        _approve(side, order_type, age_s=age_s, data_type=data_type, halted=halted))
    known_defect(placed == [],
                 f'{placed} reached the broker: approve sized {AMOUNT:,.0f} ({side}, {order_type}) on a quote '
                 f'{age_s / 3600:.1f}h old, {data_type.name}, halted={None if halted is None else halted.name}')


@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-64: approve of a proposal to BUY 9,000 at LIMIT 5.00 on a stream six hours old and '
                          'halted sizes it at the stale last (5.01) and places BUY 1,796 LMT; the server reads no '
                          'quote for it')
def test_approve_does_not_size_a_limit_buy_on_a_six_hour_old_halted_quote():
    """A fourth case, found in the second review: the consumer that is not on
    the server. With the three server-side consumers repaired and this one
    not, every statement above this section reads repaired while a proposal's
    amount is still turned into shares at a price of any age - by the path
    the AutoExecutor's opens take as well."""
    placed, answer, status = asyncio.run(
        _approve('BUY', 'LIMIT', age_s=6 * 3_600, data_type=MarketDataType.LIVE, halted=HaltedStatus.GENERAL))
    known_defect(placed == [], f'placed {placed}; approve answered success={answer.is_success()}, proposal {status}')


# --------------------------------------------------------------------------- the server's own check of an approved amount
async def _send_for_an_approved_amount(quantity: int, *, age_s: float, data_type, halted, quote=QUOTE):
    """With proposal approval REQUIRED the server does not take a client's word
    for the size of an order. It reads the approved proposal and, when that
    carries an amount, values the quantity it was sent at its own quote: more
    than the amount (and one percent) is refused - "the budget match".

    Sends BUY ``quantity`` LIMIT 5.00 through the RPC surface for an approved
    proposal to spend AMOUNT. Returns what reached the broker and the refusal."""
    execution = ExecutionSpec(order_type='LIMIT', limit_price=QUOTE['ask'])
    with tempfile.TemporaryDirectory() as directory:
        trader, wire, live = await _stage(held=0, age_s=age_s, data_type=data_type, halted=halted, quote=quote,
                                          durable=directory)
        trader.require_proposal_approval = True
        try:
            store = ProposalStore(trader.duckdb_path)                   # where the server reads proposals from
            proposal_id = store.add(TradeProposal(symbol=OWN.symbol, action='BUY', amount=AMOUNT, execution=execution,
                                                  metadata={'con_id': OWN.conId}))
            assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
            result = await TraderServiceApi(trader).place_expressive_order(
                OWN, 'BUY', float(quantity), execution.to_dict(),
                client_intent_id=f'proposal:{proposal_id}', proposal_id=proposal_id)
            placed = [(t.order.action, float(t.order.totalQuantity), t.order.orderType) for t in trader.placed]
            return placed, '' if result.is_success() else str(result.error or 'refused')
        finally:
            trader.order_tracker.close(timeout=1)


def test_control_the_server_matches_a_quantity_to_an_approved_amount_at_its_own_quote():
    """What the match is for, on quotes that ARE current. 1,796 shares are what
    9,000 buys at 5.01: with the quote there, the order is the proposal's and
    goes out. With the quote at 10.02 the same 1,796 shares are twice the
    amount - not the order that was approved, and nothing is placed - while
    898, what the amount buys there, go out."""
    doubled = {name: (value * 2 if name != 'volume' else value) for name, value in QUOTE.items()}
    placed, refusal = asyncio.run(_send_for_an_approved_amount(
        1_796, age_s=1.0, data_type=MarketDataType.LIVE, halted=None))
    assert placed == [('BUY', 1796.0, 'LMT')], f'the quantity the amount buys at a current 5.01 was refused: {refusal}'
    placed, refusal = asyncio.run(_send_for_an_approved_amount(
        1_796, age_s=1.0, data_type=MarketDataType.LIVE, halted=None, quote=doubled))
    assert placed == [], 'twice the shares the approved amount buys at a current 10.02 went out'
    placed, refusal = asyncio.run(_send_for_an_approved_amount(
        898, age_s=1.0, data_type=MarketDataType.LIVE, halted=None, quote=doubled))
    assert placed == [('BUY', 898.0, 'LMT')], f'the quantity the amount buys at a current 10.02 was refused: {refusal}'


@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-64: with proposal approval required the server matches a quantity to the approved '
                          'amount at the last trade of a quote of any age - 1,796 shares pass for an amount of 9,000 '
                          'on a quote that is old, delayed or halted at 5.01, whatever the price is now')
@pytest.mark.parametrize('state', [
    (6 * 3_600.0, MarketDataType.LIVE, HaltedStatus.GENERAL),
    (1.0, MarketDataType.DELAYED, None),
    (1.0, MarketDataType.LIVE, HaltedStatus.VOLATILITY),
    (2 * 3_600.0, MarketDataType.FROZEN, None),
], ids=['six-hours-old-and-halted', 'delayed', 'halted', 'frozen-and-two-hours-old'])
def test_the_server_does_not_match_a_quantity_to_an_approved_amount_on_a_quote_that_is_old_delayed_or_halted(state):
    """The match exists so that a quantity inflated past what the approved
    amount buys does not go out. Made on a price that is no longer true it
    cannot say that: the control above is the same order on current quotes.
    (A limit buy, so that the position cap and the tier - off - read no
    quote for it: the match is the only consumer.)"""
    age_s, data_type, halted = state
    placed, refusal = asyncio.run(_send_for_an_approved_amount(1_796, age_s=age_s, data_type=data_type, halted=halted))
    known_defect(placed == [], f'placed {placed}: matched to the approved {AMOUNT:,.0f} on a quote {age_s / 3600:.1f}h '
                               f'old, {data_type.name}, halted={None if halted is None else halted.name}')


# --------------------------------------------------------------------------- the rebalancer's price list
async def _sleeve_price(*, age_s: float, data_type, halted, quote=QUOTE):
    """The price the rebalancer plans a sleeve's order for the instrument on:
    the real pricer (``SdkGateway.price_many``) over the real SDK batch
    (``MMR.snapshots_by_symbol``), RPC surface and quote path. None when the
    pricer has no price for the name."""
    trader, wire, live = await _stage(held=0, age_s=age_s, data_type=data_type, halted=halted, quote=quote)
    try:
        trader.book.get_trades = lambda: {}                             # no working order of ours beside the quote
        sdk = MMR.__new__(MMR)
        sdk._client = InProcessRpc(TraderServiceApi(trader), asyncio.get_running_loop())
        sdk._resolve_contract = lambda *args, **kwargs: OWN
        prices = await asyncio.to_thread(SdkGateway(sdk).price_many, [OWN.symbol])
        return prices[OWN.symbol]
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.parametrize('halted', [None, HaltedStatus.NOT_HALTED], ids=['halt-not-reported', 'not-halted'])
def test_the_rebalancer_prices_a_name_on_a_fresh_live_unhalted_quote(halted):
    """The direction that holds today: a usable quote IS a price, and it is
    the quote's own (a sleeve's shares are weight x capital / this number)."""
    price = asyncio.run(_sleeve_price(age_s=1.0, data_type=MarketDataType.LIVE, halted=halted))
    assert price is not None and QUOTE['bid'] <= price <= QUOTE['close'], f'priced at {price}'


@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-64: the rebalancer plans a sleeve on a price list read from a batch of quotes, and a '
                          'batch row carries no time, market-data type or halt flag - a stream six hours old and '
                          'halted prices its name at the stale last (decision needed: 14)')
@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(state=UNUSABLE)
@example(state=(6 * 3_600.0, MarketDataType.LIVE, HaltedStatus.GENERAL))      # ONE explicit example: see above
def test_the_rebalancer_is_given_no_price_from_a_quote_that_is_old_delayed_or_halted(state):
    """Target shares are weight x capital / price and go out as market
    orders: planned on a price that is no longer true, the sleeve is
    capital x (true price / held price) in that name. The rebalancer's port
    says what "no usable price" is - None - and that is all this asks for."""
    age_s, data_type, halted = state
    price = asyncio.run(_sleeve_price(age_s=age_s, data_type=data_type, halted=halted))
    known_defect(price is None,
                 f'the sleeve would be planned at {price}, read from a quote {age_s / 3600:.1f}h old, '
                 f'{data_type.name}, halted={None if halted is None else halted.name}')


# --------------------------------------------------------------------------- the automated path's one age check
@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='decision needed: 14 (gap G71): a tick whose Ticker carries no receive time is stamped with '
                          'the wall clock, so the stale-bar gate - the only age check on the automated open path - '
                          'reads a price of unknown age as fresh')
def test_a_tick_of_unknown_age_does_not_make_a_bar_the_stale_bar_gate_reads_as_fresh():
    """A bar is never fresher than the evidence of when its price was observed.

    The AutoExecutor refuses to open on a bar older than three bar intervals;
    a bar's timestamp is its tick's receive time. A Ticker with no receive
    time says nothing about when its price was seen - today the tick is given
    the CURRENT time, and an existing example pins that as intended
    (tests/test_normalization.py::TestNormalizeTicker::test_none_time_defaults_to_now).
    Which of the two is right is the owner's decision 14; this states the
    property so that the decision is taken rather than inherited."""
    from trader.common.ib_compat import new_ticker
    from trader.data.market_data import normalize_ticker
    from trader.strategy.auto_executor import bar_age_seconds

    ticker = new_ticker(OWN, bid=4.99, ask=5.00, last=5.01)
    assert ticker.time is None, 'the fixture: nothing says when this price was observed'
    stamps = normalize_ticker(ticker).index
    # a tick that yields no row at all yields no bar the gate could read: the statement holds
    age = bar_age_seconds(stamps[0]) if len(stamps) else None
    one_minute_bars_are_stale_after = 3 * 60.0
    known_defect(age is None or age > one_minute_bars_are_stale_after,
                 f'a price of unknown age became a bar {age if age is None else round(age, 3)}s old')
