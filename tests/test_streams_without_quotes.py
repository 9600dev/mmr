"""A stream that tells of trades and not of bid and ask is asked for anew until it has them (2026-12-31).

The gateway lost IBKR for three and a half minutes that morning. Ten seconds after it was back the streams were asked for anew, all
nineteen, once; an hour later nine of them (KR, LEN, GLD ...) had told of trades alone, and nothing looked. Cancelled and asked for
again, all nine had bid and ask within a second. What was held in them was shown and sized without a quote until then."""
import asyncio
import logging
from decimal import Decimal
from types import SimpleNamespace

import pytest
from ib_async import Contract

from test_ib_farms import _trader
from trader.common.orders_first import MANY
from trader.listeners.ibreactive import IBAIORx
from trader.trading.ib_farms import QuotesGone

A, B, C = (10.0, 10.1, 3.0, 4.0), (10.0, 10.1, 3.0, 5.0), (10.1, 10.2, 1.0, 1.0)


def _looks(watch, told, key=8908, began=0.0):
    """One stream, looked at every 30 seconds: the times at which it is asked for, with how many in a row that makes."""
    return [(began + n * 30.0, due[key]) for n, each in enumerate(told) if (due := watch.look(began + n * 30.0, {key: each}))]


def _trades(quote, count, first=0):
    return [(quote, (10.05, float(first + n))) for n in range(count)]


def test_nine_of_nineteen_are_asked_for_again_a_minute_after_the_outage():
    names = list(range(100, 119))
    watch, dark, asked = QuotesGone(), set(names[:9]), []
    for n in range(12):
        due = watch.look(n * 30.0, {name: (None if name in dark and n > 2 else (10.0 + n, 10.1 + n, 1.0, 1.0), (10.05, float(n))) for name in names})
        if n == 2:
            watch.all_asked()                                       # the outage is over, and every stream was asked for
        if due:
            asked.append((n, sorted(due)))
            dark.clear()
    assert asked == [(4, sorted(names[:9]))]                        # none at the look 3 and at the look 4, with a trade between


def test_what_stays_dark_is_asked_for_less_and_less_often_and_never_given_up():
    asked = _looks(QuotesGone(), _trades(None, 500))
    assert [turn for _, turn in asked] == list(range(1, len(asked) + 1))
    assert [round(b - a) for (a, _), (b, _) in zip(asked, asked[1:])][:6] == [120, 240, 480, 960, 1800, 1800]


@pytest.mark.parametrize('told', [
    _trades(None, 1) + [(None, (10.05, 0.0))] * 50,                 # closed: no quote and no trade either
    [(None, None)] * 50,                                            # nothing was ever told
    [(A, None)] * 50,                                               # a pair, a metal: no trades
    [(A, (10.05, 1.0))] * 50,                                       # nothing happens
    [((10.0, 10.1, 3.0, float(n % 2)), (10.05, float(n))) for n in range(50)],
    (_trades(A, 4) + _trades(B, 4)) * 5,                            # it moves at every fourth look
    [(None, (10.05, 1.0)), (A, (10.05, 2.0))] * 25])                # no quote at one look, and at the next it is there
def test_what_is_well_or_silent_is_left_alone(told):
    assert _looks(QuotesGone(), told) == []


def test_a_quote_that_stands_still_while_it_is_traded():
    """The outage of the day before: new trades, and for three hours the bid and ask of before it."""
    asked = _looks(QuotesGone(), _trades(A, 40))
    assert asked[0] == (120.0, 1) and [turn for _, turn in asked] == list(range(1, len(asked) + 1))
    assert _looks(QuotesGone(), _trades((10.0, None, 3.0, None), 5)) == [(120.0, 1)]            # one side is a quote


def test_the_old_quote_said_once_more_is_no_quote_and_a_new_one_is():
    """A new stream says the last pair of the old one before it says its own."""
    watch = QuotesGone()
    assert _looks(watch, _trades(A, 5)) == [(120.0, 1)]
    assert _looks(watch, _trades(None, 1, 5) + _trades(A, 5, 6), began=150.0) == [(300.0, 2)]
    assert _looks(watch, _trades(C, 5, 20), began=330.0) == [(450.0, 1)]                        # it had moved: counted from the beginning


def test_what_is_no_longer_streamed_is_forgotten():
    watch = QuotesGone()
    watch.look(0.0, {8908: (None, (1.0, 1.0))})
    watch.look(30.0, {})
    assert watch.look(60.0, {8908: (None, (1.0, 2.0))}) == {} and watch.look(90.0, {8908: (None, (1.0, 3.0))}) == {8908: 1}


# --- the trader ---------------------------------------------------------------------------------------------------------------------

def _pulses(trader, told, monkeypatch, upstream=lambda n: True):
    """What was asked for at which pulse."""
    asked, clock = [], SimpleNamespace(now=1000.0)
    monkeypatch.setattr('trader.trading.trading_runtime.time.monotonic', lambda: clock.now)
    trader.client.renew_some_streams = lambda keys: asked.append((n, sorted(keys))) or ['KR'] * len(list(keys))
    for n, each in enumerate(told):
        clock.now += 30.0
        trader._ib_upstream_connected = upstream(n)
        trader.client.what_streams_tell = lambda each=each: {7: each}
        trader._look_for_lost_quotes()
    return asked


def test_the_pulse_asks_and_says_so_and_the_fourth_time_in_a_row_is_a_warning(monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    asked = _pulses(_trader(), _trades(None, 40), monkeypatch)
    assert asked == [(1, [7]), (5, [7]), (13, [7]), (29, [7])]
    said = [(record.levelname, record.getMessage()) for record in caplog.records]
    assert [level for level, _ in said] == ['INFO', 'INFO', 'INFO', 'WARNING']
    assert said[0][1] == 'asked IB anew for the stream of KR: new trades, and no new bid and ask (time 1 in a row)'


def test_while_it_is_cut_from_ibkr_nothing_is_asked(monkeypatch):
    assert _pulses(_trader(), _trades(None, 10), monkeypatch, upstream=lambda n: n >= 6) == [(7, [7])]


def test_a_connection_that_was_made_anew_begins_anew(monkeypatch):
    trader = _trader()
    assert _pulses(trader, _trades(None, 3), monkeypatch) == [(1, [7])]
    trader.client.ib = SimpleNamespace(isConnected=lambda: True)
    assert _pulses(trader, _trades(None, 3), monkeypatch) == [(1, [7])]


def test_what_fails_costs_the_pulse_nothing(caplog):
    trader = _trader()
    trader.client.what_streams_tell = lambda: 1 / 0
    trader._look_for_lost_quotes()
    assert 'whether the streams still tell of bid and ask could not be seen' in caplog.text


def test_after_an_outage_every_stream_begins_anew(monkeypatch):
    """The look right after it finds no quote yet: that is no reason to ask for them all a second time."""
    trader = _trader()
    trader.client.renew_streams = lambda: 1
    assert _pulses(trader, _trades(A, 2), monkeypatch) == []
    trader._note_an_outage(1100, 'lost')
    trader._ask_for_the_streams_anew(trader.client.ib)
    assert _pulses(trader, _trades(None, 1, 5) + _trades(C, 3, 6), monkeypatch) == []


# --- what the streams tell, and the request ------------------------------------------------------------------------------------------

@pytest.fixture
def rx():
    rx = IBAIORx('tcp://127.0.0.1', 4002, ib_client_id=99)
    named = [Contract(conId=1, symbol='KR', secType='STK'), Contract(conId=2, symbol='GLD', secType='STK'), Contract(conId=3, symbol='VIX', secType='IND'),
             Contract(conId=4, symbol='LEN', secType='STK'), Contract(conId=5, symbol='SO', secType='STK'), Contract(conId=6, symbol='T', secType='STK')]
    rx._streaming_contracts = {each.conId: each for each in named}
    nan = float('nan')
    tickers = {1: SimpleNamespace(bid=nan, ask=nan, bidSize=nan, askSize=nan, last=66.5, volume=Decimal('1200')),
               2: SimpleNamespace(bid=371.1, ask=371.2, bidSize=Decimal('3'), askSize=None, last=None, volume=None),
               3: SimpleNamespace(bid=nan, ask=nan, bidSize=nan, askSize=nan, last=17.0, volume=nan),
               4: SimpleNamespace(bid=1.0, ask=2.0, bidSize=1.0, askSize=1.0, last=1.5, volume=1.0),
               5: SimpleNamespace(bid=1.0, ask=2.0, bidSize=1.0, askSize=1.0, last=1.5, volume=1.0)}
    rx.ib.ticker = lambda contract: tickers.get(contract.conId)
    return rx


def test_what_streams_tell(rx):
    rx._shortable_readers[4] = 1                                    # opened for a moment
    rx._quote_waits[5] = 1                                          # an order waits for its quote
    assert rx.what_streams_tell() == {1: (None, (66.5, 1200.0)), 2: ((371.1, 371.2, 3.0, None), None)}


def test_only_those_are_cancelled_and_asked_for_behind_the_orders(rx):
    from trader.common import orders_first
    said, rank = [], next(value for value in vars(orders_first).values() if type(value).__name__ == 'ContextVar')
    rx._cancel_stream_quietly = lambda contract: said.append(('cancel', contract.conId, rank.get()))
    rx.ib.reqMktData = lambda **asked: said.append(('ask', asked['contract'].conId, rank.get()))
    rx._contracts_source.call_event_subscriber_sync = lambda fn, asend_result=False: fn()
    rx._streaming_contracts[4] = Contract(conId=4)                  # asked for by its number alone, as what is held is
    rx.ib.portfolio = lambda: [SimpleNamespace(contract=Contract(conId=4, symbol='LEN'))]
    assert rx.renew_some_streams([1, 99, 4]) == ['KR', 'LEN']       # 99 has ended since
    assert said == [('cancel', 1, MANY), ('ask', 1, MANY), ('cancel', 4, MANY), ('ask', 4, MANY)]
    said.clear()
    assert rx.renew_some_streams([99]) == [] and said == []         # and never all of them instead
