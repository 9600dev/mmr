"""What the placement chokepoint writes to the audit trail for each order.

The daily turnover caps sum the ``notional`` of the ``ORDER_SUBMITTED`` rows
the chokepoint writes before the broker sees an order. The reader of those rows
(``RiskGate._daily_open_notional``) is tested on rows fabricated by its own
tests; the writer had one assertion in the whole suite (``notional == 10``, a
unit stock at a unit FX rate). So the multiplier could be dropped, the limit
price ignored, an unvalued order stamped as a valid zero and the order of the
cached prices reversed, each with every test green.

These are characterization tests: they pin the row as it is written TODAY, per
order kind, through both order paths on the review harness, with numbers that
no two of those mistakes leave unchanged — a CAD account, USD and JPY
instruments, an option of multiplier 100, and a quote whose bid, ask, last and
close are four different prices.

One of today's rules is a known defect and is marked where it is pinned: a
MARKET order is charged at the last trade, and a short-opening SELL limit at
its limit, which under-charge the day (BUG-25; the correct property is the
xfail in tests/invariants/test_turnover_cap_machine.py).
"""

from __future__ import annotations

import pytest

from gate_harness import (PATHS, audit, audit_call, bhp, gate_trader, kite, place, shut_down,
                          submissions)

USD, JPY, AUD = 1.42, 0.0094, 0.91            # base CAD per unit, as the harness account reports them


async def _one_row(path, contract, action, quantity, limit, *, held=0, owner='orb_googl', prepare=None):
    trader, books = gate_trader(net_liquidation=1e9)
    books.quote(audit(), bid=9.98, ask=10.02, last=10.00, close=9.90)
    books.quote(kite(), bid=1500.0, ask=1503.0, last=1501.0, close=1490.0)
    books.quote(audit_call(), bid=4.90, ask=5.10, last=5.00, close=4.80)
    books.quote(bhp(), bid=44.10, ask=44.16, last=44.12, close=43.90)
    if held:
        books.hold(contract, held)
    if prepare is not None:
        prepare(books)
    result = await place(trader, path, contract, action, quantity, limit=limit, algo_name=owner)
    shut_down(trader)
    assert result.is_success(), result.error
    row, = submissions(trader.event_store.events)
    return row, trader


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('contract, action, quantity, limit, expected', [
    # a limit order is charged at its limit, not at any quote: 10.50 is none of 9.98 / 10.00 / 10.02 / 9.90
    (audit, 'BUY', 100, 10.50, 100 * 10.50 * USD),
    (audit, 'BUY', 100, 9.50, 100 * 9.50 * USD),
    # a second currency
    (kite, 'BUY', 200, 1503.0, 200 * 1503.0 * JPY),
    # a multiplier: ten contracts are a thousand shares' worth of premium
    (audit_call, 'BUY', 10, 5.10, 10 * 5.10 * 100 * USD),
    # a short opened at or above the bid is worth at least its limit
    (audit, 'SELL', 300, 10.40, 300 * 10.40 * USD),
], ids=['stock-limit-above', 'stock-limit-below', 'yen-stock', 'option-x100', 'short-above-bid'])
async def test_a_limit_order_is_charged_quantity_times_limit_times_multiplier_in_base_currency(
        path, contract, action, quantity, limit, expected):
    row, trader = await _one_row(path, contract(), action, quantity, limit)
    assert row.metadata['notional'] == pytest.approx(expected, rel=1e-12)
    assert row.metadata['notional_evaluable'] is True
    assert row.metadata['notional_currency'] == 'BASE'
    assert row.metadata['account'] == trader.ib_account
    assert 'exit_class' not in row.metadata
    assert (row.strategy_name, row.action, row.quantity, row.price) == ('orb_googl', action, quantity, limit)
    assert (row.conid, row.symbol) == (contract().conId, contract().symbol)


def _only(*kept):
    """Leave the streamed AUDIT quote with only the named prices."""
    def prepare(books):
        ticker = books.tickers[100]
        for name in ('last', 'close', 'ask', 'bid'):
            if name not in kept:
                setattr(ticker, name, float('nan'))
    return prepare


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('kept, price', [
    (('last', 'close', 'ask', 'bid'), 10.00),      # the last trade first
    (('close', 'ask', 'bid'), 9.90),               # then the previous close
    (('ask', 'bid'), 10.02),                       # then the ask
], ids=['last', 'close', 'ask'])
async def test_a_market_order_is_charged_at_the_first_cached_price_last_close_ask_bid(path, kept, price):
    """TODAY's rule for an order that carries no price of its own (BUG-25: for
    a BUY this is below the ask it will pay; when that is fixed this pin moves
    with it). The order of the candidates is what is pinned here."""
    row, _ = await _one_row(path, audit(), 'SELL', 100, None, held=500, prepare=_only(*kept))
    assert row.metadata['notional'] == pytest.approx(100 * price * USD, rel=1e-12)
    assert row.metadata['notional_evaluable'] is True
    assert row.metadata['exit_class'] is True
    assert row.price == 0.0                        # no limit: the price column says nothing


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_market_open_with_a_live_stream_is_charged_at_the_last_trade(path):
    row, _ = await _one_row(path, audit(), 'BUY', 100, None)
    assert row.metadata['notional'] == pytest.approx(100 * 10.00 * USD, rel=1e-12)
    assert row.metadata['notional_evaluable'] is True
    assert 'exit_class' not in row.metadata


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_order_with_no_price_to_hand_is_recorded_as_not_valued_never_as_zero(path):
    """A market exit in an instrument with only a bid cached is still valued
    (at the bid); with nothing cached it is recorded as NOT evaluable. The
    flag is what tells the turnover cap a zero from an unknown."""
    with_a_bid, _ = await _one_row(path, audit(), 'SELL', 100, None, held=500, prepare=_only('bid'))
    assert with_a_bid.metadata['notional'] == pytest.approx(100 * 9.98 * USD, rel=1e-12)
    assert with_a_bid.metadata['notional_evaluable'] is True

    with_nothing, _ = await _one_row(path, audit(), 'SELL', 100, None, held=500, prepare=_only())
    assert with_nothing.metadata['notional'] == 0.0
    assert with_nothing.metadata['notional_evaluable'] is False
    assert with_nothing.metadata['notional_currency'] == 'BASE'


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_exit_in_a_currency_with_no_rate_is_placed_and_recorded_as_not_valued(path):
    """No FX rate is never "rate one": the row says it could not be valued. It
    is an exit, so it is placed all the same."""
    def without_the_yen_rate(books):
        books.fx.pop('JPY')

    row, _ = await _one_row(path, kite(), 'SELL', 100, 1500.0, held=400, prepare=without_the_yen_rate)
    assert row.metadata['exit_class'] is True
    assert (row.metadata['notional'], row.metadata['notional_evaluable']) == (0.0, False)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_short_opening_sell_limit_below_the_bid_is_charged_at_its_limit_today(path):
    """BUG-25, as it stands: SELL 300 with a limit of 1.00 against a bid of
    9.98 is recorded as 300 x 1.00, although it trades at the bid. Pinned so
    the writer's rule cannot drift unnoticed in either direction; the correct
    behaviour is the strict xfail in the invariants."""
    row, _ = await _one_row(path, audit(), 'SELL', 300, 1.00)
    assert row.metadata['notional'] == pytest.approx(300 * 1.00 * USD, rel=1e-12)
    assert row.metadata['notional_evaluable'] is True


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('label, stamped', [('orb_googl', 'orb_googl'), (None, None)])
async def test_the_row_is_stamped_with_the_orders_owner(path, label, stamped):
    default = {'expressive': 'proposal', 'direct': 'global'}[path]
    trader, _ = gate_trader(net_liquidation=1e9)
    result = await place(trader, path, audit(), 'BUY', 10, limit=10.0, algo_name=label)
    shut_down(trader)
    assert result.is_success(), result.error
    row, = submissions(trader.event_store.events)
    assert row.strategy_name == (stamped or default)
    assert row.metadata['submission_phase'] == 'BEFORE_BROKER_SEND'
