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

The quote is real: a live stream in ib_async's own registry, its Ticker
filled by IBKR's tick, market-data-type and halt messages
(tests/snapshot_path_harness.py), handed to the order by the real
``IBAIORx.get_snapshot``. Only its receive stamp is set back, which is the one
way to have an old tick without waiting for it. The order goes through the
real Trader, gates and chokepoint of the review harness.
"""
import asyncio
import datetime as dt

import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st
from ib_async.ticker import HaltedStatus, MarketDataType

from review.test_review_order_contract import _stock, _trader
from snapshot_path_harness import KnownDefect, Wire, known_defect, stock
from trader.data.event_store import EventType
from trader.messaging.trader_service_api import TraderServiceApi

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

# Every way an order that OPENS exposure takes its size or its value from the quote.
OPENS = [
    ('direct', 'MARKET', 'quantity'),            # valued at the ask / bid
    ('direct', 'MARKET', 'amount'),              # sized at the ask / bid
    ('direct', 'LIMIT', 'amount'),               # sized at the ask / bid
    ('expressive', 'MARKET', 'quantity'),        # valued at the ask / bid, then last, then close
    ('expressive', 'LIMIT-SHORT', 'quantity'),   # a sell limit that opens a short: max(limit, the live bid)
]
# ... and the orders that only reduce a position.
EXITS = [(path, order_type) for path in ('direct', 'expressive') for order_type in ('MARKET', 'LIMIT')]


async def _stage(*, held: int, age_s: float, data_type, halted, loss_recorded: bool = False, quote=QUOTE):
    """The review harness's Trader beside a real connection on which the
    order's instrument is streamed, its Ticker in the given state."""
    trader = _trader(held=held, gate_enabled=True, portfolio_value=NAV)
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
    trader.client.ib.tickers = wire.ib.tickers                          # ib_async's own ticker cache
    return trader, wire, live


async def _send(trader, path: str, order_type: str, side: str, *, by: str = 'quantity', quantity=SHARES) -> str:
    """Place the order; '' when it was accepted, else the refusal."""
    limit = None
    if order_type == 'LIMIT':
        limit = QUOTE['ask'] if side == 'BUY' else QUOTE['bid']
    elif order_type == 'LIMIT-SHORT':
        limit = 4.50                             # below the market: the live bid is what values it
    try:
        if path == 'expressive':
            spec = {'order_type': 'LIMIT', 'limit_price': limit} if limit else {'order_type': 'MARKET'}
            result = await trader.place_expressive_order(OWN, side, quantity, spec)
        else:
            result = await TraderServiceApi(trader).place_order_simple(
                OWN, side, equity_amount=AMOUNT if by == 'amount' else None,
                quantity=None if by == 'amount' else quantity, limit_price=limit, market_order=limit is None)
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
    10.00, on a quote that IS current, the cap refuses it."""
    async def main():
        doubled = {name: (value * 2 if name != 'volume' else value) for name, value in QUOTE.items()}
        trader, wire, live = await _stage(held=0, age_s=1.0, data_type=MarketDataType.LIVE, halted=None, quote=doubled)
        try:
            refusal = await _send(trader, 'expressive', 'MARKET', 'BUY')
            return trader.placed, refusal
        finally:
            trader.order_tracker.close(timeout=1)

    placed, refusal = asyncio.run(main())
    assert placed == [] and 'concentration' in refusal.lower() and '18.00%' in refusal


# --------------------------------------------------------------------------- BUG-64: fails today
@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-64: a price of any age sizes and admits an opening order - no order path reads the '
                          'age, the market-data type or the halt flag of the quote it is given (decision needed: 14)')
@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(state=UNUSABLE, shape=st.sampled_from(OPENS), side=st.sampled_from(['BUY', 'SELL']))
@example(state=(6 * 3_600.0, MarketDataType.LIVE, HaltedStatus.GENERAL), shape=('direct', 'MARKET', 'amount'), side='BUY')
@example(state=(1.0, MarketDataType.DELAYED, None), shape=('expressive', 'MARKET', 'quantity'), side='SELL')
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
                          'loss on record places 1,800 shares and charges the turnover budget 9,000')
def test_a_direct_amount_buy_is_not_sized_on_a_six_hour_old_halted_quote_with_a_recorded_data_loss():
    """The first probe, as found: the quote is handed over at once (pinned as
    today's behaviour in tests/test_snapshot_wire.py), the amount becomes 1,800
    shares at 5.00, the concentration check passes at 9%, and the submission
    is recorded at 9,000."""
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
    age = bar_age_seconds(normalize_ticker(ticker).index[0])
    one_minute_bars_are_stale_after = 3 * 60.0
    known_defect(age is None or age > one_minute_bars_are_stale_after,
                 f'a price of unknown age became a bar {age:.3f}s old')
