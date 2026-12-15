"""``approve`` turns an AMOUNT into shares, for an entry that does not reduce a position,
only on a quote the SERVER calls usable for an opening (D61; BUG-64, the consumer on the
client's side; owner decision 7 of 2026-12-13: "... unknown age refuses; openings only").

``MMR.approve`` sizes a proposal's amount on the client's side of the RPC and sends the
order BY QUANTITY. For a limit BUY the server then reads no quote at all, so nothing
behind approve could stop an amount that was sized at a price six hours old. The rules
held here (the spec's two statements are in tests/invariants/test_price_has_an_age.py):

1. An entry that positively does NOT reduce a position - the positions read answered:
   flat, or held on the entry's own side - is sized only when the server's
   ``get_opening_quote`` says ``usable``. Otherwise nothing is sent and the proposal ends
   FAILED, flagged "nothing was sent", with the server's reason.
2. THREE answers, not two. An entry that REDUCES a position, and an entry whose position
   the client could NOT READ (the read raised, or a row has no size), are sized exactly
   as before: through ``get_snapshot``, on the quote as it is - an amount-sized CLOSE
   goes out whatever the quote says and whether or not the client can read positions.
   A proposal that states its quantity asks nothing.
2a. An entry that reduces AND crosses is sized as before; as a BUY LIMIT with the
   approver tier off and approval not required both parts are placed (N19: stated and
   pinned, not changed); as a MARKET order the server refuses the opening part.

And what a repair could get wrong: the verdict is the SERVER's (its clock, its setting),
the prices are the ones of the quote that was judged, and the refusal ends the proposal.

Both sides of the RPC are the real ones: ``MMR.approve`` with its proposal store in
front of ``TraderServiceApi`` over the review harness's Trader, the quote a real ib_async
Ticker filled by IBKR's messages and handed out by the real ``IBAIORx.get_snapshot``;
only the two ZMQ sockets are absent (``InProcessRpc``).
"""
from __future__ import annotations

import asyncio
import datetime as dt
import tempfile
import time
from pathlib import Path

import pytest
from ib_async import Position
from ib_async.ticker import HaltedStatus, MarketDataType

from review.test_review_order_contract import _coordinated_trader, _stock
from snapshot_path_harness import InProcessRpc, Wire
from trader.data.proposal_store import ProposalStore
from trader.messaging.clientserver import rpcmethod
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR
from trader.trading.proposal import ExecutionSpec, TradeProposal
from trader.trading.risk_gate import RiskGate, RiskLimits

OWN = _stock()                                   # conId 100
AMOUNT = 6_300.0
QUOTE = dict(bid=6.98, ask=7.00, last=7.02, close=6.90, volume=41_000.0)
ABOUT = 897                                      # 6,300 at the last trade of 7.02
SIX_HOURS = 6 * 3_600.0

FRESH = (1.0, MarketDataType.LIVE, None)
UNUSABLE = {
    'six hours old': ((SIX_HOURS, MarketDataType.LIVE, None), 'the last tick arrived'),
    'delayed': ((1.0, MarketDataType.DELAYED, None), 'delayed data, not live'),
    'halted': ((1.0, MarketDataType.LIVE, HaltedStatus.GENERAL), 'halted'),
    'six hours old, halted': ((SIX_HOURS, MarketDataType.LIVE, HaltedStatus.GENERAL), ''),
}


class _TheClientCannotReadPositions(TraderServiceApi):
    """trader_service, except that the CLIENT's read of positions does not answer. The
    server's own reads - the ones it classifies an order on - are untouched."""

    @rpcmethod
    def get_positions(self):
        raise TimeoutError('get_positions timed out')


class _ARowHasNoSize(TraderServiceApi):
    """... or answers with a row of the instrument that states no size."""

    @rpcmethod
    def get_positions(self):
        return [Position(self.trader.ib_account, OWN, None, None)]


class _AnOlderService(TraderServiceApi):
    """A trader_service from before the question existed (version skew)."""
    get_opening_quote = None


async def _approve(side: str, order_type: str, state, *, held: int = 0, amount=AMOUNT, quantity=None,
                   api=TraderServiceApi, arrange=None):
    """Propose ``amount`` (or ``quantity``) of the instrument against a position of
    ``held`` and approve it, on a quote in ``state`` = (age, market-data type, halt).
    ``arrange(trader)`` changes the server before the approval.

    Returns what reached the broker, what approve answered, the proposal's final status
    and how often the server read each of the two quote calls."""
    age_s, data_type, halted = state
    limit = None if order_type == 'MARKET' else QUOTE['ask'] if side == 'BUY' else QUOTE['bid']
    execution = (ExecutionSpec(order_type='MARKET') if limit is None
                 else ExecutionSpec(order_type='LIMIT', limit_price=limit))
    with tempfile.TemporaryDirectory() as directory:
        trader = _coordinated_trader(Path(directory), held=held)
        trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
        trader.startup_time = dt.datetime.now()
        wire = Wire(account=trader.ib_account)
        stream = wire.open_stream(OWN)
        delayed = data_type in (MarketDataType.DELAYED, MarketDataType.DELAYED_FROZEN)
        wire.data_type(stream, int(data_type))
        wire.quote(stream, delayed=delayed, **QUOTE, **({} if halted is None else {'halted': float(halted)}))
        live = wire.ib.ticker(OWN)
        received = dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=age_s)
        live.time, live.timestamp = received, received.timestamp()
        assert (live.bid, live.ask, live.last) == (QUOTE['bid'], QUOTE['ask'], QUOTE['last'])
        trader.client.get_snapshot = wire.rx.get_snapshot
        trader.client.ib.tickers = wire.ib.tickers
        asked = {'get_snapshot': 0, 'get_opening_quote': 0}
        served = api(trader)
        snapshot, judged = served.get_snapshot, trader.opening_quote

        async def counted_opening_quote(contract):
            asked['get_opening_quote'] += 1
            return await judged(contract)

        trader.opening_quote = counted_opening_quote
        if arrange is not None:
            arrange(trader)

        class _Counting(type(served)):
            @rpcmethod
            async def get_snapshot(self, contract, delayed):
                asked['get_snapshot'] += 1
                return await snapshot(contract, delayed)

        served.__class__ = _Counting
        try:
            store = ProposalStore(trader.duckdb_path)
            size = dict(amount=amount) if quantity is None else dict(quantity=quantity)
            proposal_id = store.add(TradeProposal(symbol=OWN.symbol, action=side, execution=execution, **size))
            sdk = MMR.__new__(MMR)
            sdk._client = InProcessRpc(served, asyncio.get_running_loop())
            sdk._container, sdk._prop_store = None, store
            sdk._resolve_contract = lambda *args, **kwargs: OWN
            answer = await asyncio.to_thread(sdk.approve, proposal_id)
            placed = [(t.order.action, float(t.order.totalQuantity), t.order.orderType) for t in trader.placed]
            return placed, answer, store.get(proposal_id).status, asked
        finally:
            trader.order_tracker.close(timeout=1)


def _run(*args, **kwargs):
    return asyncio.run(_approve(*args, **kwargs))


APPROVALS = [('BUY', 'LIMIT'), ('BUY', 'MARKET'), ('SELL', 'LIMIT'), ('SELL', 'MARKET')]


# --------------------------------------------------------------------------- rule 1
@pytest.mark.parametrize('side, order_type', APPROVALS, ids=lambda value: value)
@pytest.mark.parametrize('name', list(UNUSABLE))
def test_an_amount_that_opens_is_not_sized_on_a_quote_the_server_does_not_call_usable(name, side, order_type):
    """Flat: every approval opens. Nothing is sent, the proposal is FAILED and flagged
    "nothing was sent", and the reply carries the server's reason."""
    state, words = UNUSABLE[name]
    placed, answer, status, asked = _run(side, order_type, state)

    assert placed == [], f'{placed} reached the broker on a quote that is {name}'
    assert not answer.is_success() and answer.not_submitted is True
    assert status == 'FAILED', f'the proposal was left {status}'
    assert f'{OWN.symbol} has no quote an opening can be sized on - ' in answer.error and words in answer.error
    assert 'Re-propose when it trades.' in answer.error
    assert 'UNKNOWN' not in answer.error and 'DEFERRED' not in answer.error      # none of the classifier words
    assert asked == {'get_snapshot': 0, 'get_opening_quote': 1}


@pytest.mark.parametrize('side', ['BUY', 'SELL'])
def test_an_amount_that_adds_to_a_position_is_an_opening_too(side):
    """Held on the entry's OWN side: the entry does not reduce, and is judged."""
    held = 200 if side == 'BUY' else -200
    placed, answer, status, _ = _run(side, 'LIMIT', UNUSABLE['six hours old'][0], held=held)
    assert placed == [] and status == 'FAILED' and answer.not_submitted is True, (placed, answer.error)


@pytest.mark.parametrize('side, order_type', APPROVALS, ids=lambda value: value)
def test_on_a_usable_quote_the_amount_is_sized_on_the_quote_that_was_judged(side, order_type):
    """One read of the quote, by the call that judges it - and no second one to size on."""
    placed, answer, status, asked = _run(side, order_type, FRESH)

    assert answer.is_success() and status == 'EXECUTED', answer.error
    assert [(action, kind) for action, _, kind in placed] == [(side, 'MKT' if order_type == 'MARKET' else 'LMT')]
    assert ABOUT - 3 <= placed[0][1] <= ABOUT + 3, f'6,300 at about 7.02 is about {ABOUT} shares: {placed}'
    assert asked == {'get_snapshot': 0, 'get_opening_quote': 1}


def test_the_prices_are_those_of_the_quote_the_server_judged_not_of_another_read():
    """The wrong repair: ask ``get_opening_quote`` for the verdict and ``get_snapshot`` for
    the prices - sized on a quote other than the one judged. Here the judged answer says
    21.00 where the stream says 7.02: the shares are 6,300 / 21."""
    def the_judged_quote_says_another_price(trader):
        judged = trader.opening_quote

        async def at_twenty_one(contract):
            answer = await judged(contract)
            return {**answer, 'last': 21.0, 'ask': 21.0, 'bid': 21.0}
        trader.opening_quote = at_twenty_one

    placed, answer, _, _ = _run('BUY', 'LIMIT', FRESH, arrange=the_judged_quote_says_another_price)
    assert answer.is_success(), answer.error
    assert placed == [('BUY', 300.0, 'LMT')]


# --------------------------------------------------------------------------- whose verdict
def test_the_verdict_is_the_servers_clock_not_the_clients():
    """The quote arrived a second ago by this process's clock; the SERVER's clock (its own
    seam) reads an hour later. The server refuses, so approve sends nothing."""
    def an_hour_later(trader):
        trader._quote_clock = lambda: time.time() + 3_600.0

    placed, answer, status, _ = _run('BUY', 'LIMIT', FRESH, arrange=an_hour_later)
    assert placed == [] and status == 'FAILED', (placed, answer.error)
    assert 'the last tick arrived' in answer.error


def test_the_bound_is_the_servers_setting():
    """... and a quote six hours old is sized on when the server's bound allows a day."""
    def a_day_is_allowed(trader):
        trader._opening_quote_max_age_s = 86_400.0

    placed, answer, status, _ = _run('BUY', 'LIMIT', UNUSABLE['six hours old'][0], arrange=a_day_is_allowed)
    assert answer.is_success() and status == 'EXECUTED', answer.error
    assert len(placed) == 1 and ABOUT - 3 <= placed[0][1] <= ABOUT + 3


def test_a_service_that_does_not_have_the_question_places_nothing_and_says_so():
    """Version skew (a newer client, an older service): the call fails before anything is
    placed, and approve files it as every failure before placement - never UNKNOWN."""
    placed, answer, status, _ = _run('BUY', 'LIMIT', FRESH, api=_AnOlderService)
    assert placed == [] and status == 'FAILED' and answer.not_submitted is True
    assert 'UNKNOWN' not in str(answer.error)


# --------------------------------------------------------------------------- rule 2
def _raises_if_asked(trader):
    async def not_for_this_entry(contract):
        raise AssertionError('get_opening_quote was asked for an entry that is not an opening')
    trader.opening_quote = not_for_this_entry


@pytest.mark.parametrize('name', list(UNUSABLE))
@pytest.mark.parametrize('position, side', [('long', 'SELL'), ('short', 'BUY')])
@pytest.mark.parametrize('order_type', ['MARKET', 'LIMIT'])
def test_an_amount_sized_close_is_sized_and_sent_whatever_the_quote_says(name, position, side, order_type):
    """The entry REDUCES: today's lines, today's call, and the new question is not asked
    (a server that raises on it). 2,100 at 7.02 is 299 shares of a holding of 600."""
    held = 600 if position == 'long' else -600
    placed, answer, status, asked = _run(side, order_type, UNUSABLE[name][0], held=held, amount=2_100.0,
                                         arrange=_raises_if_asked)
    assert answer.is_success() and status == 'EXECUTED', f'the exit was not placed: {answer.error}'
    assert placed == [(side, 299.0, 'MKT' if order_type == 'MARKET' else 'LMT')]
    assert asked == {'get_snapshot': 1, 'get_opening_quote': 0}


@pytest.mark.parametrize('api', [_TheClientCannotReadPositions, _ARowHasNoSize], ids=lambda api: api.__name__)
@pytest.mark.parametrize('name', list(UNUSABLE))
@pytest.mark.parametrize('order_type', ['MARKET', 'LIMIT'])
def test_an_amount_sized_close_goes_out_when_the_client_cannot_read_the_position(api, name, order_type):
    """The third answer. ``_entry_reduces_position`` says False for flat, for the same side
    AND for a read that failed; used alone it would send this close to the new question
    and, on an unusable quote, FAIL it. The position is not known: today's lines."""
    placed, answer, status, asked = _run('SELL', order_type, UNUSABLE[name][0], held=600, amount=2_100.0,
                                         api=api, arrange=_raises_if_asked)
    assert placed == [('SELL', 299.0, 'MKT' if order_type == 'MARKET' else 'LMT')], (
        f'an amount-sized close was not placed while the client could not read positions: {answer.error}')
    assert answer.is_success() and status == 'EXECUTED'
    assert asked == {'get_snapshot': 1, 'get_opening_quote': 0}


@pytest.mark.parametrize('held, side', [(600, 'SELL'), (-600, 'BUY'), (0, 'BUY'), (0, 'SELL')])
@pytest.mark.parametrize('name', list(UNUSABLE))
def test_a_proposal_that_states_its_quantity_asks_nothing(name, held, side):
    """Nothing about it is sized on a quote: neither call is made for its size. (Flat, a
    limit order by quantity opens on no quote at all - before the unit and after it.)"""
    placed, answer, status, asked = _run(side, 'LIMIT', UNUSABLE[name][0], held=held, quantity=250,
                                         arrange=_raises_if_asked)
    assert asked == {'get_snapshot': 0, 'get_opening_quote': 0}
    if held:
        assert placed == [(side, 250.0, 'LMT')] and answer.is_success() and status == 'EXECUTED', answer.error


# --------------------------------------------------------------------------- rule 2a (N19)
def test_n19_an_amount_sized_limit_buy_that_also_covers_a_short_opens_its_remainder_on_a_quote_nobody_judges():
    """NOT CHANGED, and pinned by name (N19; the owner declined, twice, to cut the order
    down on the client). Short 100, BUY LIMIT by amount 6,300 on a quote six hours old and
    halted, the approver tier off and approval not required: the entry reduces, so it is
    sized as before (897 at 7.02) - 100 cover the short, and the 797 beyond it are an
    opening that the server takes at its own limit and reads no quote for."""
    placed, answer, status, asked = _run('BUY', 'LIMIT', UNUSABLE['six hours old, halted'][0], held=-100,
                                         arrange=_raises_if_asked)
    assert placed == [('BUY', 100.0, 'LMT'), ('BUY', 797.0, 'LMT')]
    assert answer.is_success() and status == 'EXECUTED'
    assert asked == {'get_snapshot': 1, 'get_opening_quote': 0}


def test_the_same_order_at_market_covers_the_short_and_the_server_refuses_what_would_open():
    """As a MARKET order the opening part is valued on the quote by the SERVER, which
    refuses it (D60): the cover - the exit - is placed, sized as before."""
    placed, answer, status, _ = _run('BUY', 'MARKET', UNUSABLE['six hours old, halted'][0], held=-100,
                                     arrange=_raises_if_asked)
    assert placed == [('BUY', 100.0, 'MKT')], answer.error
    assert not answer.is_success() and 'no quote this opening can be sized or valued on' in str(answer.error)
