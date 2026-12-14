"""The server judges an opening MARKET entry's exit legs against the quote (BUG-44).

BUY 10 at market with a stop at 50, on a stock quoted 10.00: the entry was
placed and a SELL stop at 50 with it - a round trip at market for a raw RPC
caller, or for a proposal whose market moved through its stop before it was
approved. ``propose`` refused that order; the server, which asks for the
quote moments later to value the order, judged the legs of a MARKET entry
against nothing.

Since 2026-12 ``Trader._place_expressive_order`` judges them where it has the
quote in hand, against ``proposal.market_entry_reference`` - the last trade,
else the midpoint of a two-sided quote, else nothing - which is the function
``propose`` applies. What is stated here, through the real stack
(``tests/staged_broker.py``):

1. THE SAME ANSWER AT BOTH DOORS. One quote, one order: what propose stores
   the server places, entry and legs; what propose refuses the server refuses,
   in the same words, and sends nothing. Row by row over the quotes that tell
   the candidates apart (the last trade, the midpoint, the side the order
   trades against, the previous close), and for drawn quotes and legs.
2. NOTHING IS RESERVED OR SENT for a refused entry, and the refusal says it
   provably sent nothing.
3. ONE REQUEST for the quote: the reference is read off the snapshot the
   valuation already asks for.
4. AN ORDER THAT CROSSES THE POSITION keeps its reduction: the opening half
   is refused for its legs and the reply is PARTIAL.

What the rule must never touch - an order the server classifies as an exit,
and one whose position it could not read when it classified it - is
``tests/test_market_entry_legs_exits_at_the_broker.py``, which also holds on
the tree before the rule.
"""
import asyncio
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest
from hypothesis import HealthCheck, Phase, given, settings, strategies as st

from staged_broker import audit, staged_stack
from trader.sdk import MMR
from trader.trading.proposal import ExecutionSpec, exit_geometry_errors, market_entry_reference

OWNER = 'orb_audit'
NAN = float('nan')


class _Sdk:
    """A real ``MMR`` with a real proposal store, beside the stack: its RPC answers the one
    question ``propose`` asks about the book, and its quote is the one handed in."""

    def __init__(self, stack, directory, quote):
        class Rpc:
            is_setup = True

            def rpc(self, return_type=None):
                class Calls:
                    def get_positions(self):
                        return stack.trader.get_positions()

                    def __getattr__(self, name):
                        raise ConnectionError(f'{name} is not part of this test')
                return Calls()

        mmr = MMR.__new__(MMR)
        mmr._client = Rpc()
        mmr._position_map, mmr._contract_map = {}, {}
        mmr._container = type('Container', (), {
            'config_file': str(directory / 'trader.yaml'),
            'config': staticmethod(lambda: {'duckdb_path': str(directory / 'proposals.duckdb')})})()
        mmr.snapshot = lambda symbol, **kwargs: dict(quote)
        self.mmr = mmr

    def refusal(self, side, spec):
        """Why propose refuses this order (its ``ValueError``), or None: it was stored."""
        try:
            self.mmr.propose('AUDIT', side, quantity=37, execution=ExecutionSpec.from_dict(dict(spec)),
                             metadata={'con_id': audit().conId, 'strategy': OWNER})
        except ValueError as refused:
            return refused
        return None


def _the_server_is_quoted(stack, quote):
    """``quote`` as the broker's snapshot answers it: a field it does not carry is unset (NaN)."""
    stack.broker.quotes[audit().conId] = SimpleNamespace(
        contract=audit(), **{field: quote.get(field, NAN) for field in ('bid', 'ask', 'last', 'close')})


def _market_entry_with(legs):
    return {'order_type': 'MARKET', 'exit_type': 'BRACKET' if 'take_profit_price' in legs else 'STOP_LOSS', **legs}


def _placed_with(side, legs):
    """The entry and every leg of it, as they cross the adapter."""
    other = 'SELL' if side == 'BUY' else 'BUY'
    sent = [('MKT', side, 37.0, None, None, False)]
    if 'take_profit_price' in legs:
        sent.append(('LMT', other, 37.0, None, legs['take_profit_price'], True))
    return sent + [('STP', other, 37.0, legs['stop_loss_price'], None, True)]


def _orders(broker):
    return [(s.order_type, s.action, s.quantity, s.aux_price, s.limit_price, s.parent_id != 0) for s in broker.sent]


# =========================================================================== 1. both doors

SKEWED = {'last': 10.0, 'bid': 9.96, 'ask': 10.02, 'close': 10.0}     # midpoint 9.99: no two of the four coincide
NO_LAST = {'bid': 9.96, 'ask': 10.02, 'close': 10.0}

_WHICH_PRICE = [
    # (id, quote, side, legs, placed?, why)
    ('buy-stop-between-midpoint-and-last', SKEWED, 'BUY', {'stop_loss_price': 9.995}, True,
     'below the last trade: not reached, although it is above the bid and above the midpoint'),
    ('buy-stop-at-the-last', SKEWED, 'BUY', {'stop_loss_price': 10.0}, False, 'AT the last trade'),
    ('buy-stop-between-last-and-ask', SKEWED, 'BUY', {'stop_loss_price': 10.01}, False,
     'the last trade is through it, although it is below the ask the order is valued at'),
    ('sell-stop-between-last-and-ask', SKEWED, 'SELL', {'stop_loss_price': 10.01}, True,
     'above the last trade: not reached'),
    ('sell-stop-between-bid-and-last', SKEWED, 'SELL', {'stop_loss_price': 9.995}, False,
     'the last trade is through it, although it is above the bid the order is valued at'),
    ('buy-target-between-last-and-ask', SKEWED, 'BUY', {'take_profit_price': 10.01, 'stop_loss_price': 8.25}, True,
     'above the last trade - although below the ask: judged against the ask, propose and the server would disagree'),
    ('sell-target-between-bid-and-last', SKEWED, 'SELL', {'take_profit_price': 9.98, 'stop_loss_price': 11.75}, True,
     'below the last trade - although above the bid'),
    ('buy-target-at-the-last', SKEWED, 'BUY', {'take_profit_price': 10.0, 'stop_loss_price': 8.25}, False,
     'the target is AT the last trade'),
    ('sell-target-above-the-last', SKEWED, 'SELL', {'take_profit_price': 10.01, 'stop_loss_price': 11.75}, False,
     'a target above the market fills at once'),
    # no last trade: the midpoint (9.99) of the two-sided quote stands in
    ('no-last-buy-stop-below-the-midpoint', NO_LAST, 'BUY', {'stop_loss_price': 9.98}, True,
     'below the midpoint, although above the bid'),
    ('no-last-buy-stop-through-the-midpoint', NO_LAST, 'BUY', {'stop_loss_price': 10.0}, False,
     'through the midpoint, although below the ask the order is valued at'),
    ('nan-last-sell-stop-above-the-midpoint', {**NO_LAST, 'last': NAN}, 'SELL', {'stop_loss_price': 10.0}, True,
     'a NaN last is no last trade: above the midpoint'),
    ('zero-last-sell-stop-through-the-midpoint', {**NO_LAST, 'last': 0}, 'SELL', {'stop_loss_price': 9.98}, False,
     'a zero last is no last trade: the midpoint is through it, although it is above the bid'),
    # the previous close values the order and is never what its legs are judged against
    ('a-close-on-the-other-side-of-the-stop', {**SKEWED, 'close': 12.0}, 'BUY', {'stop_loss_price': 11.0}, False,
     'the last trade is through the stop; the close is not asked'),
    ('a-close-through-the-stop', {**SKEWED, 'close': 9.0}, 'BUY', {'stop_loss_price': 9.5}, True,
     'the last trade is not through the stop; the close is not asked'),
    ('no-last-a-close-through-the-stop', {**NO_LAST, 'close': 9.0}, 'BUY', {'stop_loss_price': 9.5}, True,
     'the midpoint is not through the stop; the close is not asked'),
    # nothing to judge against: one side of the book, the close alone, the broker's "none"
    ('a-bid-and-a-close', {'bid': 9.96, 'close': 10.0}, 'BUY', {'stop_loss_price': 50.0}, True,
     'one side of the book is not a price, and the close the order is valued at is not the market'),
    ('an-ask-and-a-close', {'ask': 10.02, 'close': 10.0}, 'SELL', {'stop_loss_price': 5.0}, True,
     'one side of the book is not a price, and the close the order is valued at is not the market'),
    ('a-close-only', {'close': 10.0}, 'BUY', {'take_profit_price': 9.0, 'stop_loss_price': 8.0}, True,
     'what a snapshot answers at night: nothing current'),
    ('the-brokers-minus-ones', {'last': -1, 'bid': -1, 'ask': 10.02, 'close': 10.0}, 'BUY',
     {'stop_loss_price': 50.0}, True, "the broker's -1 is 'none', not a price"),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('quote, side, legs, placed, why', [case[1:] for case in _WHICH_PRICE],
                         ids=[case[0] for case in _WHICH_PRICE])
async def test_at_one_quote_the_server_places_what_propose_stores_and_refuses_what_propose_refuses(
        tmp_path, quote, side, legs, placed, why):
    stack = staged_stack(tmp_path, gate=True)                 # flat: every entry opens
    broker = stack.broker
    try:
        spec = _market_entry_with(legs)
        _the_server_is_quoted(stack, quote)
        at_propose = _Sdk(stack, tmp_path, quote).refusal(side, spec)
        assert (at_propose is None) == placed, (why, at_propose)

        result = await stack.api.place_expressive_order(
            audit(), side, 37, dict(spec), algo_name=OWNER, client_intent_id='entry')
        if placed:
            assert result.is_success(), (why, result.error)
            assert _orders(broker) == _placed_with(side, legs), why
            assert [s.order_id for s in broker.working()] == [s.order_id for s in broker.sent]
        else:
            assert not result.is_success(), why
            assert result.error == str(at_propose), 'the two doors refuse in the same words'
            assert result.error.startswith('Invalid execution spec: ') and 'current price' in result.error
            # nothing was sent, cancelled or reserved, and the reply says so
            assert broker.sent == [] and broker.cancels == []
            row = stack.journal('entry')
            assert row['status'] == 'REJECTED' and row['orders'] == [] and result.not_submitted is True
    finally:
        stack.close()


@pytest.mark.parametrize('side', ['BUY', 'SELL'])
def test_for_all_quotes_and_legs_an_order_reaches_the_broker_exactly_when_its_legs_clear_the_reference(side):
    """Drawn on a grid of half-cents around 10.00, so that legs land on, between and beside
    every price of the quote: the entry and its legs are placed if and only if the pure rule
    finds nothing wrong with them against ``market_entry_reference`` of that quote - and
    otherwise nothing at all is sent."""
    price = st.integers(min_value=1960, max_value=2040).map(lambda half_cents: half_cents / 200.0)   # 9.80 .. 10.20

    @settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow],
              phases=[Phase.explicit, Phase.reuse, Phase.generate])
    @given(bid=price, spread=st.integers(min_value=0, max_value=12).map(lambda half_cents: half_cents / 200.0),
           last=st.one_of(price, st.sampled_from([None, NAN, -1.0, 0.0])),
           close=price, stop=price, target=st.one_of(st.none(), price))
    def check(bid, spread, last, close, stop, target):
        quote = {'bid': bid, 'ask': round(bid + spread, 3), 'close': close}
        if last is not None:
            quote['last'] = last
        legs = {'stop_loss_price': stop, **({} if target is None else {'take_profit_price': target})}
        spec = _market_entry_with(legs)
        reference = market_entry_reference(quote.get('last'), quote['bid'], quote['ask'])
        assert reference is not None                                    # a two-sided quote always has one
        wrong = exit_geometry_errors(side, 'MARKET', None, spec['exit_type'], take_profit_price=target,
                                     stop_loss_price=stop, reference_price=reference)

        async def place(directory):
            stack = staged_stack(directory, gate=True)
            try:
                _the_server_is_quoted(stack, quote)
                result = await stack.api.place_expressive_order(audit(), side, 37, dict(spec), algo_name=OWNER)
                if wrong:
                    assert not result.is_success() and 'Invalid execution spec' in str(result.error)
                    assert stack.broker.sent == []
                else:
                    assert result.is_success(), result.error
                    assert _orders(stack.broker) == _placed_with(side, legs)
            finally:
                stack.close()

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(place(Path(directory)))

    check()


# =========================================================================== 2. held on the entry's own side

@pytest.mark.asyncio
@pytest.mark.parametrize('held, side, legs', [
    (100, 'BUY', {'stop_loss_price': 50.0}), (-100, 'SELL', {'stop_loss_price': 5.0}),
    (0.5, 'BUY', {'take_profit_price': 9.0, 'stop_loss_price': 8.0}),
], ids=['adds-to-a-long', 'adds-to-a-short', 'adds-to-half-a-share'])
async def test_an_entry_that_adds_to_a_position_the_server_has_read_is_judged_like_one_from_flat(
        tmp_path, held, side, legs):
    stack = staged_stack(tmp_path, held=held, gate=True)
    try:
        result = await stack.api.place_expressive_order(
            audit(), side, 37, _market_entry_with(legs), algo_name=OWNER, client_intent_id='adds')
        assert not result.is_success() and str(result.error).startswith('Invalid execution spec: ')
        assert stack.broker.sent == [] and stack.journal('adds')['status'] == 'REJECTED'
    finally:
        stack.close()


# =========================================================================== 3. one request for the quote

@pytest.mark.asyncio
@pytest.mark.parametrize('legs, placed', [({'stop_loss_price': 8.25}, True), ({'stop_loss_price': 50.0}, False)],
                         ids=['placed', 'refused'])
async def test_the_reference_is_read_off_the_one_snapshot_the_valuation_asks_for(tmp_path, legs, placed):
    """A second request would be seconds on a cold instrument, under the account order lock."""
    stack = staged_stack(tmp_path, gate=True)
    try:
        result = await stack.api.place_expressive_order(audit(), 'BUY', 37, _market_entry_with(legs), algo_name=OWNER)
        assert result.is_success() == placed
        assert stack.trader.client.get_snapshot.await_count == 1
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_marketable_price_is_what_it_was_and_the_reference_comes_beside_it(tmp_path):
    """``_marketable_price`` keeps its answer - the side the order trades against, then the
    last trade, then the close - and ``_marketable_price_and_reference`` adds the reference
    from the same snapshot: two different questions of one quote."""
    stack = staged_stack(tmp_path)
    trader, asked = stack.trader, stack.trader.client.get_snapshot
    try:
        _the_server_is_quoted(stack, SKEWED)
        assert await trader._marketable_price(audit(), 'BUY') == 10.02
        assert await trader._marketable_price(audit(), 'SELL') == 9.96
        before = asked.await_count
        assert await trader._marketable_price_and_reference(audit(), 'BUY') == (10.02, 10.0)
        assert await trader._marketable_price_and_reference(audit(), 'SELL') == (9.96, 10.0)
        assert asked.await_count == before + 2                                          # one request each

        _the_server_is_quoted(stack, NO_LAST)
        assert await trader._marketable_price_and_reference(audit(), 'BUY') == (10.02, (9.96 + 10.02) / 2.0)
        _the_server_is_quoted(stack, {'close': 10.0})                                    # valued, not judged
        assert await trader._marketable_price_and_reference(audit(), 'BUY') == (10.0, None)
        _the_server_is_quoted(stack, {'bid': 9.96, 'close': 10.0})
        assert await trader._marketable_price_and_reference(audit(), 'SELL') == (9.96, None)
        del stack.broker.quotes[audit().conId]                                           # no market data
        assert await trader._marketable_price_and_reference(audit(), 'BUY') == (None, None)
    finally:
        stack.close()


# =========================================================================== 4. across the position

@pytest.mark.asyncio
@pytest.mark.parametrize('held, side, legs, protected', [
    (100, 'SELL', {'stop_loss_price': 5.0}, {'stop_loss_price': 11.75}),
    (-100, 'BUY', {'stop_loss_price': 50.0}, {'stop_loss_price': 8.25}),
    (100, 'SELL', {'take_profit_price': 12.0, 'stop_loss_price': 13.0},
     {'take_profit_price': 7.5, 'stop_loss_price': 11.75}),
], ids=['sell-stop-below-the-market', 'buy-stop-above-the-market', 'sell-target-above-the-market'])
async def test_an_order_that_crosses_the_position_keeps_its_reduction_and_loses_the_half_whose_leg_fires(
        tmp_path, held, side, legs, protected):
    """137 against 100 held. The 100 are an exit: one order, no legs, sent first, and it
    stands. The 37 open the other way with a leg the market is already through: nothing of
    them is sent, and the reply is PARTIAL - an order IS at the broker. The control, on a
    book of its own: the same order with its legs on their side goes out whole."""
    stack = staged_stack(tmp_path / 'fires', held=held, gate=True)
    broker = stack.broker
    try:
        result = await stack.api.place_expressive_order(
            audit(), side, 137, _market_entry_with(legs), algo_name=OWNER, client_intent_id='crossing')
        assert not result.is_success()
        assert str(result.error).startswith('PARTIAL: ') and 'Invalid execution spec' in str(result.error)
        (reduction,) = broker.sent
        assert (reduction.order_type, reduction.action, reduction.quantity, reduction.parent_id, reduction.transmit) == (
            'MKT', side, 100.0, 0, True)
        assert broker.working() == [reduction] and broker.staged() == [] and broker.cancels == []
        row = stack.journal('crossing')
        assert [order['orderId'] for order in row['orders']] == [reduction.order_id]
        assert row['status'] != 'REJECTED' and result.not_submitted is not True
    finally:
        stack.close()

    stack = staged_stack(tmp_path / 'protects', held=held, gate=True)
    try:
        result = await stack.api.place_expressive_order(
            audit(), side, 137, _market_entry_with(protected), algo_name=OWNER, client_intent_id='crossing')
        assert result.is_success(), result.error
        assert [(s.action, s.quantity, s.parent_id != 0) for s in stack.broker.sent][:2] == [
            (side, 100.0, False), (side, 37.0, False)]
        assert len(stack.broker.sent) == 2 + (2 if 'take_profit_price' in protected else 1)
    finally:
        stack.close()
