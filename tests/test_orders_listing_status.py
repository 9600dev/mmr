"""`mmr orders` shows an order's status by the rule the order replies use, and
says IB's words where the row keeps ib_async's warning marker.

Found on the paper stack on 2026-12-21. A SELL that opened a short was held by
IB while it located the shares (IB 404). Moments after it was placed
``mmr orders`` listed it ``PreSubmitted``; a minute later the same row read

    'status': 'ValidationError'

and nothing else - no message, no note. The order was alive at IB the whole
time.

Two things were so. The listing printed ``trade.orderStatus.status`` raw: it
never asked ``ib_informational.order_status_and_warnings``, the rule every
order REPLY has shown its status by since 2026-11-16 - so the everyday 2109
that each MARKET / STOP order draws, and the 399 "held until the venue opens"
notice, read ``ValidationError`` in the listing for as long as IB sent no
further status (for an order held over a weekend: until Monday). And the
listing had no place for IB's messages, so a row whose marker the rule KEEPS
(321, an unknown code and, until the same day, the five notices of decision
48 - 404 among them) said that something was flagged and not what.

Now, for the command line: ``status`` is the rule's, and a new ``status_notes``
column carries what IB is saying about the order now beyond the everyday 2109
(``ib_informational.standing_order_notices``): for a kept marker each message
that keeps it, and for an order IB is holding for the open IB's own notice,
which names the time. The five notices of decision 48 show the broker's
status too since that day (tests/test_order_status_reported.py), so the order
as found reads ``PreSubmitted`` with IB's sentence. The rule stays the command
line's
(``mmr_cli._listed_order_status``, set on the SDK by the dispatcher as
``listed_order_status``): the SDK, which places orders, imports no display
rule, and a programmatic caller of ``MMR.orders()`` is listed as before.
"""
from __future__ import annotations

import datetime as dt
from unittest.mock import MagicMock

import pytest
from ib_async import MarketOrder, OrderStatus, Stock, StopOrder, Trade
from ib_async.objects import TradeLogEntry

from agent_surface_harness import no_role_from_the_shell, run_mmr  # noqa: F401 (fixture)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from trader import mmr_cli, sdk
from trader.sdk import MMR

NOW = dt.datetime(2026, 12, 21, 0, 45, tzinfo=dt.timezone.utc)      # Monday 11:45 Sydney: the ASX is open
BHP = Stock('BHP', 'ASX', 'AUD', conId=4036812)

OUTSIDE_RTH = ("Warning 2109, reqId 4458: Order Event Warning:Attribute 'Outside Regular Trading Hours' is "
               "ignored based on the order type and destination. PlaceOrder is now being processed.")
LOCATING = 'Warning 404, reqId 4458: Order held while securities are located.'
HELD = ('Warning 399, reqId 4458: Order Message:\nSELL 10 BHP ASX\nWarning: Your order will not be placed at the '
        'exchange until 2026-12-21 10:00:00 Australia/Sydney')
HELD_ON_ONE_LINE = ' '.join(HELD.split())
MISSING_EXCHANGE = 'Error 321, reqId 4458: Error validating request.-1: Missing order exchange'


def _entry(status, message='', code=0):
    return TradeLogEntry(time=NOW, status=status, message=message, errorCode=code)


def _listed(status, *log, order=None):
    order = order or MarketOrder('SELL', 10)
    order.orderId = 4458
    return {4458: [Trade(contract=BHP, order=order, orderStatus=OrderStatus(status=status, remaining=10),
                         log=list(log))]}


class _Listing(MMR):
    """The real SDK over a recording RPC; connecting and closing do nothing."""

    def connect(self, probe: bool = False):
        return self

    def close(self):
        pass

    def check_ib_upstream(self):
        return None


def _mmr(trades, *, as_the_command_line: bool = True, quotes=None) -> MMR:
    m = object.__new__(_Listing)
    if as_the_command_line:                                # what `dispatch` sets before any command
        m.listed_order_status = mmr_cli._listed_order_status
    rpc = MagicMock()
    rpc.get_trades.return_value = trades
    rpc.get_account_values.return_value = {}
    rpc.get_snapshots_batch.side_effect = lambda contracts, delayed, quote_only=False: [
        dict(symbol=c.symbol, conId=c.conId, **(quotes or {})) for c in contracts]
    client = MagicMock()
    client.is_setup = True
    client.rpc.return_value = rpc
    m._client = client
    return m


@pytest.fixture(autouse=True)
def the_asx_is_open(monkeypatch):
    monkeypatch.setattr(sdk, '_utc_now', lambda: NOW)


def _row(trades) -> dict:
    return _mmr(trades).orders().iloc[0].to_dict()


# --------------------------------------------------------------------------- the status

def test_the_everyday_notice_does_not_make_a_working_order_read_validation_error():
    """Every MARKET / STOP order draws 2109, and ib_async leaves its marker on
    the order until IB's next status."""
    stop = StopOrder('SELL', 10, 55.5)
    row = _row(_listed('ValidationError', _entry('PendingSubmit'), _entry('PreSubmitted'),
                       _entry('ValidationError', OUTSIDE_RTH, 2109), order=stop))

    assert row['status'] == 'PreSubmitted'
    assert row['status_notes'] is None                     # nothing to say about an ordinary working stop


def test_an_order_ib_is_holding_for_the_open_reads_as_the_broker_said_and_says_it_is_held():
    row = _row(_listed('ValidationError', _entry('PendingSubmit'), _entry('PreSubmitted'),
                       _entry('ValidationError', HELD, 399)))

    assert row['status'] == 'PreSubmitted'
    # IB's own notice, on one line: it carries the time the order is held
    # until, so it cannot go on saying "held" after the venue has opened.
    assert row['status_notes'] == [HELD_ON_ONE_LINE]


def test_an_order_held_while_shares_are_located_reads_as_the_broker_said_and_says_why():
    """As found: 404, the marker current. The row read 'ValidationError' and
    nothing else; the order was alive. It reads the broker's status now, with
    IB's sentence beside it."""
    row = _row(_listed('ValidationError', _entry('PendingSubmit'), _entry('PreSubmitted'),
                       _entry('ValidationError', OUTSIDE_RTH, 2109), _entry('ValidationError', LOCATING, 404)))

    assert row['status'] == 'PreSubmitted'
    assert row['status_notes'] == [LOCATING]               # IB's words about it, not the everyday 2109


def test_a_marker_kept_for_a_real_failure_says_which():
    row = _row(_listed('ValidationError', _entry('PendingSubmit'), _entry('ValidationError', MISSING_EXCHANGE, 321)))

    assert row['status'] == 'ValidationError'
    assert row['status_notes'] == [MISSING_EXCHANGE]


def test_a_marker_with_nothing_behind_it_stays_and_has_nothing_to_say():
    row = _row(_listed('ValidationError', _entry('PendingSubmit')))

    assert (row['status'], row['status_notes']) == ('ValidationError', None)


@pytest.mark.parametrize('status', ['Submitted', 'PreSubmitted', 'PendingSubmit', 'PendingCancel'])
def test_an_order_with_no_marker_is_listed_as_it_was(status):
    row = _row(_listed(status, _entry('PendingSubmit'), _entry(status)))

    assert (row['status'], row['status_notes']) == (status, None)


def test_an_order_that_has_ended_is_still_left_out_of_the_listing():
    assert _mmr(_listed('Cancelled', _entry('PendingSubmit'), _entry('Cancelled'))).orders().empty


def test_the_notice_stands_while_the_order_is_in_the_state_the_broker_reported_after_it():
    """As seen on the paper gateway 2026-12-21 (order 4582, a SELL that opens a
    short): PendingSubmit, 2109, 404, PreSubmitted, all within 300 ms. The
    order then sat PreSubmitted, held for the locate, for minutes - and that
    status is the state the notice describes."""
    held = (_entry('PendingSubmit'), _entry('ValidationError', OUTSIDE_RTH, 2109),
            _entry('ValidationError', LOCATING, 404), _entry('PreSubmitted'))

    row = _row(_listed('PreSubmitted', *held))

    assert (row['status'], row['status_notes']) == ('PreSubmitted', [LOCATING])


def test_once_the_order_moves_on_the_notice_is_not_repeated():
    """Located and placed at the exchange, or part filled: the order has left
    the state the notice was about, and the row does not go on saying it."""
    held = (_entry('PendingSubmit'), _entry('ValidationError', LOCATING, 404), _entry('PreSubmitted'))

    placed = _row(_listed('Submitted', *held, _entry('Submitted')))
    assert (placed['status'], placed['status_notes']) == ('Submitted', None)

    part_filled = _row(_listed('PreSubmitted', *held, _entry('PreSubmitted', 'Fill 4.0@57.6')))
    assert (part_filled['status'], part_filled['status_notes']) == ('PreSubmitted', None)


def test_a_marker_drawn_again_names_only_what_stands_behind_it_now():
    row = _row(_listed('ValidationError', _entry('PendingSubmit'), _entry('ValidationError', MISSING_EXCHANGE, 321),
                       _entry('PreSubmitted'), _entry('ValidationError', LOCATING, 404),
                       _entry('ValidationError', LOCATING, 404)))

    assert row['status_notes'] == [LOCATING]               # once, and not the 321 of the earlier marker


def test_the_everyday_notice_alone_leaves_nothing_standing_after_the_status_that_follows_it():
    row = _row(_listed('Submitted', _entry('PendingSubmit'), _entry('ValidationError', OUTSIDE_RTH, 2109),
                       _entry('Submitted')))

    assert (row['status'], row['status_notes']) == ('Submitted', None)


def test_a_programmatic_caller_of_the_sdk_is_listed_ib_asyncs_own_word_as_before():
    """The rule is the command line's and is handed to the SDK, not imported
    by it: the module that places orders reads no display status
    (tests/test_order_status_reported.py holds that for the whole tree)."""
    trades = _listed('ValidationError', _entry('PendingSubmit'), _entry('PreSubmitted'),
                     _entry('ValidationError', LOCATING, 404))

    row = _mmr(trades, as_the_command_line=False).orders().iloc[0].to_dict()

    assert (row['status'], row['status_notes']) == ('ValidationError', None)
    assert MMR.listed_order_status is None


def test_a_rule_that_raises_does_not_cost_the_listing():
    m = _mmr(_listed('Submitted', _entry('PendingSubmit'), _entry('Submitted')))
    m.listed_order_status = lambda trade: 1 / 0

    row = m.orders().iloc[0].to_dict()

    assert (row['status'], row['status_notes']) == ('Submitted', None)


def test_the_dispatcher_sets_the_rule_on_the_sdk_it_is_given():
    m = _mmr(_listed('Submitted', _entry('PendingSubmit'), _entry('Submitted')), as_the_command_line=False)

    run_mmr(['orders'], m)

    assert m.listed_order_status is mmr_cli._listed_order_status


# --------------------------------------------------------------------------- the command

def test_mmr_orders_prints_ibs_words_beside_an_order_held_for_a_locate():
    trades = _listed('ValidationError', _entry('PendingSubmit'), _entry('PreSubmitted'),
                     _entry('ValidationError', LOCATING, 404))

    result = run_mmr(['orders'], _mmr(trades, as_the_command_line=False))

    assert '#4458' in result.flat and 'PreSubmitted' in result.flat and 'ValidationError' not in result.flat
    assert 'Order held while securities are located' in result.flat


def test_mmr_orders_prints_ibs_words_beside_a_row_that_keeps_the_marker():
    trades = _listed('ValidationError', _entry('PendingSubmit'), _entry('ValidationError', MISSING_EXCHANGE, 321))

    result = run_mmr(['orders'], _mmr(trades, as_the_command_line=False))

    assert '#4458' in result.flat and 'ValidationError' in result.flat
    assert 'Missing order exchange' in result.flat


def test_mmr_orders_says_that_a_held_order_is_held():
    trades = _listed('ValidationError', _entry('PendingSubmit'), _entry('PreSubmitted'),
                     _entry('ValidationError', HELD, 399))

    result = run_mmr(['orders'], _mmr(trades, as_the_command_line=False))

    assert 'PreSubmitted' in result.flat and 'ValidationError' not in result.flat
    assert 'will not be placed at the exchange until 2026-12-21 10:00:00 Australia/Sydney' in result.flat


def test_a_notice_of_ib_is_one_line_without_the_number_of_its_request(monkeypatch):
    said = 'Warning 399, reqId 4956: Order Message:\nSELL 20K AUD.USD Forex\nWarning: Your order size is below the AUD 25000 IdealPro minimum and will be routed as an odd lot order.'
    monkeypatch.setattr(mmr_cli, '_listed_order_status', lambda *_: ('Submitted', [said]))
    trades = _listed('Submitted', _entry('PendingSubmit'), _entry('Submitted'))
    assert 'IB: SELL 20K AUD.USD Forex Warning: Your order size is below the AUD 25000 IdealPro minimum' in run_mmr(['orders'], _mmr(trades)).flat


def test_an_ordinary_working_order_is_printed_with_no_note():
    trades = _listed('Submitted', _entry('PendingSubmit'), _entry('Submitted'))

    result = run_mmr(['orders'], _mmr(trades, as_the_command_line=False))

    assert '#4458' in result.flat and 'Submitted' in result.flat
    assert 'IB:' not in result.flat and 'Warning' not in result.flat


# --------------------------------------------------------------------------- a market order that carries a price

def test_a_market_order_is_printed_as_a_market_order_with_the_price_ib_reports_for_it():
    """Seen 2026-12-21: `#4582 SELL BHP x10 MKT (limit $57.58) PreSubmitted ...
    at/below bid`. IB reports a price on an ASX market order (it works it as a
    marketable limit); the row read like a limit order of ours, and the hint
    said it should be filling while IB was holding it for a locate."""
    order = MarketOrder('SELL', 10)
    order.lmtPrice = 57.58
    trades = _listed('PreSubmitted', _entry('PendingSubmit'), _entry('PreSubmitted'), order=order)

    result = run_mmr(['orders'], _mmr(trades, as_the_command_line=False, quotes={'bid': 57.60, 'ask': 57.61}))

    assert 'MKT (MARKET; IB reports limit AUD 57.58)' in result.flat
    assert 'MKT (limit' not in result.flat
    assert 'at/below bid' not in result.flat and 'above bid' not in result.flat   # no fill hint for a market order


def test_a_market_order_with_no_price_reads_market_as_before():
    trades = _listed('Submitted', _entry('PendingSubmit'), _entry('Submitted'))

    result = run_mmr(['orders'], _mmr(trades, as_the_command_line=False))

    assert 'MKT (MARKET)' in result.flat


def test_a_limit_order_keeps_its_line_and_its_fill_hint():
    from ib_async import LimitOrder
    order = LimitOrder('SELL', 10, 58.00)
    trades = _listed('Submitted', _entry('PendingSubmit'), _entry('Submitted'), order=order)

    result = run_mmr(['orders'], _mmr(trades, as_the_command_line=False, quotes={'bid': 57.60, 'ask': 57.61}))

    assert 'LMT (limit AUD 58' in result.flat and 'above bid' in result.flat


def test_a_quote_beside_an_order_is_shown_in_full():
    """AUD/USD read `bid $0.65 / ask $0.65  stop $0.00 below bid` (paper, 2026-12-23), and a buy stop above the market `at/above ask`, as if it were about to fill."""
    from decimal import Decimal
    from ib_async import LimitOrder
    states = [_entry('PendingSubmit'), _entry('Submitted')]
    quotes = {'bid': 0.65195, 'ask': 0.652}

    def said(order):
        return run_mmr(['orders'], _mmr(_listed('Submitted', *states, order=order), as_the_command_line=False, quotes=quotes)).flat
    assert 'mkt: bid AUD 0.65195 / ask AUD 0.652' in said(LimitOrder('BUY', 20000, 0.6517)) and 'AUD 0.0003 below ask' in said(LimitOrder('BUY', 20000, 0.6517))
    stop = StopOrder('SELL', 20000, 0.6506)
    stop.lmtPrice = Decimal('0.6519')                                           # a figure of IB's own
    assert 'stop AUD 0.00135 below bid' in said(stop)
    from ib_async import StopLimitOrder
    waiting = said(StopLimitOrder('BUY', 20000, 0.6550, 0.6542))                 # above the market with its limit as well, and nothing of it works before the stop
    assert 'stop AUD 0.0022 above ask' in waiting and 'at/above ask' not in waiting
    above = said(StopOrder('BUY', 20000, 0.6542))
    assert 'stop AUD 0.0022 above ask' in above and 'at/above ask' not in above


# --------------------------------------------------------------------------- a trailing stop

def _trail(**fields):
    from ib_async import Order
    order = Order(orderType='TRAIL', action='SELL', totalQuantity=2, tif='GTC', **fields)
    return _listed('PreSubmitted', _entry('PendingSubmit'), _entry('PreSubmitted'), order=order)


def test_a_trailing_stop_is_listed_by_its_trail_not_as_a_market_order():
    """Seen 2026-12-21: `#5410 SELL PFE x2 TRAIL (MARKET) PreSubmitted GTC` - a 3% trailing stop,
    with its trail nowhere in the row, in text or in JSON."""
    from decimal import Decimal
    trades = _trail(trailingPercent=Decimal('3'))

    row = _row(trades)
    assert row['trailingPercent'] == 3.0 and row['trailStopPrice'] is None

    said = run_mmr(['orders'], _mmr(trades, as_the_command_line=False)).flat
    assert 'TRAIL (trail 3%)' in said and 'MARKET' not in said


def test_a_trailing_stop_says_the_stop_ib_holds_it_at_and_drops_the_price_nobody_set():
    """As a BUY trail read on Ford: `TRAIL (limit $12.24)`."""
    from decimal import Decimal
    trades = _trail(trailingPercent=Decimal('3'), trailStopPrice=Decimal('25.02'), lmtPrice=Decimal('12.24'))

    said = run_mmr(['orders'], _mmr(trades, as_the_command_line=False, quotes={'bid': 25.79, 'ask': 25.80})).flat

    assert 'TRAIL (trail 3%, stop now AUD 25.02)' in said
    assert 'limit' not in said and 'below bid' not in said and 'above bid' not in said


def test_a_trailing_stop_by_amount_is_said_as_an_amount():
    from decimal import Decimal
    trades = _trail(auxPrice=Decimal('0.5'))

    said = run_mmr(['orders'], _mmr(trades, as_the_command_line=False)).flat

    assert 'TRAIL (trail AUD 0.5' in said and 'stop AUD 0.5' not in said


def test_a_plain_stop_is_listed_as_it_was():
    stop = StopOrder('SELL', 10, 55.5)
    trades = _listed('PreSubmitted', _entry('PendingSubmit'), _entry('PreSubmitted'), order=stop)

    row = _row(trades)
    assert row['trailingPercent'] is None and row['trailStopPrice'] is None
    assert 'STP (stop AUD 55.5' in run_mmr(['orders'], _mmr(trades, as_the_command_line=False)).flat


# --------------------------------------------------------------------------- an option

def _option_order(contract, order):
    order.orderId = 5833
    return {5833: [Trade(contract=contract, order=order, orderStatus=OrderStatus(status='Submitted', remaining=2),
                         log=[_entry('PendingSubmit'), _entry('Submitted')])]}


def _ford_call(**fields):
    from ib_async import Contract
    return Contract(conId=944490427, symbol='F', secType='OPT', exchange='SMART', currency='USD',
                    multiplier='100', **fields)


def test_an_option_order_is_listed_as_its_contract_in_contracts_and_valued_with_its_multiplier():
    """Seen 2026-12-22 on the first option order approved from a proposal: `#5742 BUY F x1 LMT (limit
    $0.01) ... $0` - an order for one call read like an order for one share, and a contract that costs
    $1 was valued at one cent."""
    from ib_async import LimitOrder
    trades = _option_order(_ford_call(lastTradeDateOrContractMonth='20261231', strike=12.5, right='C'),
                           LimitOrder('BUY', 2, 0.01))

    row = _row(trades)
    assert (row['symbol'], row['secType'], row['contract']) == ('F', 'OPT', 'F 2026-12-31 12.5 C')
    assert row['orderValue'] == 2.0

    said = run_mmr(['orders'], _mmr(trades, as_the_command_line=False)).flat
    assert 'BUY F 2026-12-31 12.5 C x2 ct LMT (limit $0.01)' in said


def test_an_option_order_whose_contract_states_no_terms_says_so_and_is_still_an_option():
    from ib_async import LimitOrder
    row = _row(_option_order(_ford_call(), LimitOrder('BUY', 2, 0.01)))
    assert (row['secType'], row['contract']) == ('OPT', 'F ? ? ?')


def test_a_derivative_whose_multiplier_cannot_be_read_is_not_valued():
    from ib_async import Contract, LimitOrder
    unreadable = Contract(conId=944490427, symbol='F', secType='OPT', exchange='SMART', currency='USD',
                          lastTradeDateOrContractMonth='20261231', strike=12.5, right='C')
    assert _row(_option_order(unreadable, LimitOrder('BUY', 2, 0.01)))['orderValue'] is None
    odd = Contract(conId=944490427, symbol='F', secType='OPT', exchange='SMART', currency='USD', multiplier='x')
    assert _row(_option_order(odd, LimitOrder('BUY', 2, 0.01)))['orderValue'] is None


def test_a_stock_order_is_a_stock_order_and_is_valued_as_it_was():
    from ib_async import LimitOrder
    order = LimitOrder('SELL', 10, 58.00)
    row = _row(_listed('Submitted', _entry('PendingSubmit'), _entry('Submitted'), order=order))
    assert (row['secType'], row['contract'], row['orderValue']) == ('STK', None, 580.0)


def test_only_a_trailing_order_has_a_trail():
    """IB reports a "trail stop price" on a plain limit order too (1.01 beside a limit of 0.01,
    2026-12-22): it is nothing the order was given, and the row does not carry it."""
    from decimal import Decimal
    from ib_async import LimitOrder
    order = LimitOrder('BUY', 2, 0.01)
    order.trailStopPrice = Decimal('1.01')
    row = _row(_listed('Submitted', _entry('PendingSubmit'), _entry('Submitted'), order=order))
    assert row['trailStopPrice'] is None and row['trailingPercent'] is None
