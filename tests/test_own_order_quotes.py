"""IB quotes never present our own resting limit order as the market's bid/ask."""
import math
from types import SimpleNamespace
from unittest.mock import MagicMock

from trader.sdk import MMR


def _trade(sym, action, lmt, status='Submitted', oid=1):
    return [SimpleNamespace(contract=SimpleNamespace(symbol=sym, conId=9599491),
                            order=SimpleNamespace(action=action, lmtPrice=lmt, auxPrice=0.0, orderId=oid,
                                                  orderType='LMT', totalQuantity=1.0, tif='DAY', parentId=0),
                            orderStatus=SimpleNamespace(status=status, filled=0.0, remaining=1.0, avgFillPrice=0.0))]


def _mmr(trades, batch=None):
    m = object.__new__(MMR)
    rpc = MagicMock()
    rpc.get_trades.return_value = trades
    rpc.get_snapshots_batch.return_value = batch or []
    rpc.get_account_values.return_value = {}
    client = MagicMock()
    client.is_setup = True
    client.rpc.return_value = rpc
    m._client = client
    m._to_contract = lambda c: c
    return m, rpc


def test_own_bid_nulled_with_note():
    m, _ = _mmr({1: _trade('F', 'BUY', 1.0)})
    q = m._strip_own_quotes([{'symbol': 'F', 'bid': 1.0, 'bidSize': 100.0, 'ask': 12.57, 'last': 12.565}])[0]
    assert math.isnan(q['bid']) and q['ask'] == 12.57 and q['quote_notes']


def test_untouched_without_own_orders_or_on_rpc_failure():
    m, _ = _mmr({})
    q = m._strip_own_quotes([{'symbol': 'F', 'bid': 10.0, 'ask': 12.4, 'last': 12.39}])[0]
    assert q['bid'] == 10.0 and 'quote_notes' not in q
    m2, rpc2 = _mmr({})
    rpc2.get_trades.side_effect = RuntimeError('down')
    q2 = m2._strip_own_quotes([{'symbol': 'F', 'bid': 10.0, 'ask': 12.4, 'last': 12.39}])[0]
    assert q2['bid'] == 10.0


def test_filled_or_cancelled_orders_ignored():
    m, _ = _mmr({1: _trade('F', 'BUY', 1.0, status='Cancelled')})
    q = m._strip_own_quotes([{'symbol': 'F', 'bid': 1.0, 'ask': 12.57, 'last': 12.565}])[0]
    assert q['bid'] == 1.0


def test_orders_view_uses_live_quotes_and_hides_own_bid():
    m, rpc = _mmr({1: _trade('F', 'BUY', 1.0)},
                  batch=[{'symbol': 'F', 'bid': 1.0, 'ask': 12.57, 'last': 12.565}])
    df = m.orders()
    row = df.iloc[0]
    assert row['bid'] is None or (isinstance(row['bid'], float) and math.isnan(row['bid']))
    assert row['ask'] == 12.57
    assert rpc.get_snapshots_batch.call_args[0][1] is False      # live, not delayed


def _gold(bid_size=2.0, ask=3543.0, ask_size=3.0, last=3528.25):
    return {'symbol': '1OZ', 'conId': 9599491, 'bid': 3528.0, 'bidSize': bid_size, 'ask': ask, 'askSize': ask_size, 'last': last}


def _for_sale(lmt, left=3.0, whole=3.0, oid=1):
    (trade,) = _trade('1OZ', 'SELL', lmt, oid=oid)
    trade.orderStatus.remaining, trade.order.totalQuantity = left, whole
    return [trade]


def test_our_order_that_stands_there_alone_is_not_the_market_close_to_the_last_trade_either():
    """3 1OZ for sale at 3543 on 2026-12-30: the trader's connection had 3528.00 to 3543.00, 3 asked, and another connection 3528.00 to 3528.50.
    0.42% from the last trade, and the bound is half a percent."""
    m, _ = _mmr({1: _for_sale(3543.0)})
    q = m._strip_own_quotes([_gold()])[0]
    assert math.isnan(q['ask']) and math.isnan(q['askSize']) and (q['bid'], q['bidSize']) == (3528.0, 2.0)
    assert q['quote_notes'] == ['ask 3543 is our own resting SELL limit — ignored for spread']


def test_two_of_ours_at_one_price_are_counted_together_and_what_is_filled_is_not():
    both = {1: _for_sale(3543.0, left=1.0), 2: _for_sale(3543.0, left=2.0, oid=2)}
    assert math.isnan(_mmr(both)[0]._strip_own_quotes([_gold(ask_size=3.0)])[0]['ask'])
    assert _mmr({1: _for_sale(3543.0, left=2.0)})[0]._strip_own_quotes([_gold(ask_size=3.0)])[0]['ask'] == 3543.0


def test_the_market_where_others_stand_beside_us_or_that_is_at_our_price_is_left_as_it_is():
    m, _ = _mmr({1: _for_sale(3543.0)})
    for quote in (_gold(ask_size=24.0),                      # others ask that price too
                  _gold(ask_size=0.0), _gold(ask_size=float('nan')),        # how much is asked is not known
                  _gold(last=3542.0),                        # the last trade was there: 0.03% away
                  _gold(ask=3543.25)):
        assert m._strip_own_quotes([dict(quote)])[0]['ask'] == quote['ask']


def test_the_limits_for_the_sizer_are_what_they_were():
    m, _ = _mmr({1: _for_sale(3543.0)})
    assert m._own_working_limits('1OZ', 9599491) == [('SELL', 3543.0)]


def test_a_quote_of_a_batch_has_the_sizes_that_an_own_order_is_known_by():
    """`mmr orders` asks for its quotes together, and those had no sizes: 3 1OZ for sale at 3541.50 stood there as the ask of the market,
    while `snapshot` knew better (2026-12-30)."""
    from ib_async import Contract
    from trader.common.ib_compat import new_ticker
    from trader.listeners.ibreactive import IBAIORx
    gold = Contract(symbol='1OZ', conId=9599491, exchange='COMEX', currency='USD', secType='FUT')
    ticker = new_ticker(gold)
    ticker.bid, ticker.bidSize, ticker.ask, ticker.askSize, ticker.last = 3533.0, 1.0, 3541.5, 3.0, 3533.25
    row = IBAIORx._quote_row(gold, ticker)
    m, _ = _mmr({1: _for_sale(3541.5)}, batch=[row])
    assert (row['bidSize'], row['askSize']) == (1.0, 3.0)
    listed = m.orders().iloc[0]
    assert listed['bid'] == 3533.0 and (listed['ask'] is None or math.isnan(listed['ask']))
