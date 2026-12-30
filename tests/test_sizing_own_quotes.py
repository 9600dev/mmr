"""Our own resting limit order must not masquerade as the market's best bid/ask."""
import datetime as dt
import math

import pytest
from ib_async import Contract, ContractDetails, Order, OrderStatus, Ticker, Trade

from trader.data.data_access import SecurityDefinition
from trader.trading.position_sizing import LiquidityInfo, discount_own_quotes


def test_own_buy_limit_as_bid_is_dropped():
    # Observed: resting BUY LMT 10 on F, NBBO ~12.39 -> snapshot bid=10.0
    bid, ask, notes = discount_own_quotes(10.0, 12.40, 12.39, [('BUY', 10.0)])
    assert bid == 0.0 and ask == 12.40 and notes
    assert LiquidityInfo(bid=bid, ask=ask, last=12.39).spread == 0.0   # no phantom spread penalty


def test_own_sell_limit_as_ask_is_dropped():
    bid, ask, notes = discount_own_quotes(12.38, 15.0, 12.39, [('SELL', 15.0)])
    assert ask == 0.0 and bid == 12.38 and notes


def test_genuine_wide_market_untouched():
    bid, ask, notes = discount_own_quotes(10.0, 12.40, 12.39, [('BUY', 9.5)])
    assert (bid, ask, notes) == (10.0, 12.40, [])


def test_own_order_at_touch_near_last_kept():
    # Our BUY joined at the real NBBO bid — it IS the market; keep it.
    bid, ask, notes = discount_own_quotes(12.38, 12.40, 12.39, [('BUY', 12.38)])
    assert (bid, ask, notes) == (12.38, 12.40, [])


def test_side_mismatch_and_no_orders():
    assert discount_own_quotes(10.0, 12.4, 12.39, [('SELL', 10.0)])[:2] == (10.0, 12.4)
    assert discount_own_quotes(10.0, 12.4, 12.39, [])[:2] == (10.0, 12.4)
    assert discount_own_quotes(10.0, 12.4, 0.0, [('BUY', 10.0)])[:2] == (10.0, 12.4)  # no last: can't judge


# ── a currency pair has no last trade: one side is held against the other (paper, 2026-12-29) ──

@pytest.mark.parametrize('bid, ask, own, told', [
    (0.64897, 0.6580, [('SELL', 0.6580)], (0.64897, 0.0)),                      # 2,000 AUD.USD for sale at 0.6580, and the market at 0.64897 to 0.64899
    (0.6420, 0.64899, [('BUY', 0.6420)], (0.0, 0.64899)),
    (0.6420, 0.6580, [('BUY', 0.6420), ('SELL', 0.6580)], (0.0, 0.0)),          # both sides are ours: nothing is known
    (0.64897, 0.64899, [('SELL', 0.64899)], (0.64897, 0.64899)),                # ours, and where the market is: it is the market
    (0.64897, 0.6580, [('SELL', 0.6590)], (0.64897, 0.6580)), (0.64897, 0.6580, [('BUY', 0.6580)], (0.64897, 0.6580)), (0.0, 0.6580, [('SELL', 0.6580)], (0.0, 0.6580))])
def test_an_own_order_in_a_pair_is_known_by_the_other_side(bid, ask, own, told):
    assert discount_own_quotes(bid, ask, 0.0, own, quoted_only=True)[:2] == told
    assert discount_own_quotes(bid, ask, 0.0, own)[:2] == (bid, ask)            # of a share without a trade nothing is said, as before


def _sdk(quote, contract, own):
    """The real SDK over a trader that has one order working on ``contract`` and says ``quote`` of it."""
    from command_harness import Desk, sdk_over
    desk = Desk()
    desk.asked = []
    desk.get_working_trades = lambda: desk.asked.append(1) or [Trade(contract, Order(orderId=7, action=action, lmtPrice=price, orderType='LMT'), OrderStatus(status='Submitted')) for action, price in own]
    desk.get_snapshot = lambda contract, delayed: Ticker(contract=contract, time=dt.datetime(2026, 12, 30, tzinfo=dt.timezone.utc), **quote)
    desk.resolve_contract = lambda **asked: [SecurityDefinition.from_contract_details(ContractDetails(contract=contract))]
    desk.get_glance = lambda contracts: [{'minutes': [[1_798_610_000.0, 0.64898, 0.64899, 0.64894, 0.64898, 0, 0, 0]], 'days': [], 'quote': dict(quote), 'hours': None, 'at': 1_798_610_060.0, 'wrong': []} for _ in contracts]
    return sdk_over(desk)[0], desk


AUDUSD = Contract(secType='CASH', symbol='AUD', currency='USD', exchange='IDEALPRO', conId=14433401, localSymbol='AUD.USD')
OURS = {'bid': 0.64897, 'bidSize': 1_000_000.0, 'ask': 0.6580, 'askSize': 2_000.0}


@pytest.mark.parametrize('ask', [lambda sdk: sdk.snapshot('AUDUSD', sec_type='CASH'), lambda sdk: sdk.forex_snapshot('AUDUSD'), lambda sdk: sdk.forex_quote('AUD', 'USD')],
                         ids=['snapshot', 'forex snapshot', 'forex quote'])
def test_no_quote_of_a_pair_shows_an_own_order_as_the_market(ask):
    sdk, _ = _sdk(OURS, AUDUSD, [('SELL', 0.6580)])
    told = ask(sdk)
    assert told['bid'] == 0.64897 and math.isnan(told['ask']) and 'our own resting SELL limit' in told['quote_notes'][0]


def test_a_quote_whose_sides_are_together_asks_for_no_orders():
    sdk, desk = _sdk({**OURS, 'ask': 0.64899}, AUDUSD, [('SELL', 0.64899)])
    assert sdk.forex_quote('AUD', 'USD')['ask'] == 0.64899 and desk.asked == []


def test_a_glance_has_no_own_order_for_the_market():
    sdk, _ = _sdk(OURS, AUDUSD, [('SELL', 0.6580)])
    told, = sdk.glance(['AUDUSD'], sec_type='CASH')
    assert (told['price'], told['bid'], told['ask'], told['spread_pct']) == (0.64898, 0.64897, None, None) and [note for note in told['notes'] if 'our own resting SELL limit' in note]


@pytest.mark.parametrize('sizes, price', [((1e6, 1e6), 0.653485), ((1e6, 2_000), 0.64897), ((2_000, 1e6), 0.6580), ((2_000, 2_000), None), ((None, None), 0.653485)])
def test_a_trigger_on_a_pair_is_not_set_off_by_an_own_order(sizes, price):
    """The middle of 0.64897 and the own target of 2,000 at 0.6580 is above 0.65, and the pair was not."""
    from trader.triggers.feed import price_of
    told = price_of(Ticker(contract=AUDUSD, bid=0.64897, ask=0.6580, bidSize=sizes[0], askSize=sizes[1]))
    assert (told and told['price']) == (price and pytest.approx(price))
    assert price_of(Ticker(contract=AUDUSD, bid=0.64897, ask=0.64899, bidSize=2_000, askSize=2_000))['price'] == pytest.approx(0.64898)       # together they are the market, whatever their size
