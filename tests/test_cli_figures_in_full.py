"""The command line shows an order's size and price as the order carries them (BUG-357).

`close` asked "Close X (N shares) at market?" with N rounded to six
significant digits - 12,345.67 held read 12345.7 and 1,234,567 read
1.23457e+06 - and reported the same figure, while the order went out with the
exact one. `protect`, the `proposals` listing, `proposals show` (a fill price
to FOUR digits), the text view of `orders` (sizes as whole numbers, prices to
two decimals) and the plan `resize-positions` shows before it asks rounded the
same way. The operator consented to, and was told about, a number that was
not the one sent.

One formatter (``trader.sdk.figure_in_full``) writes a number with every
digit it has and no exponent. In `close` and `resize-positions` it runs
BEFORE the order is sent, so it must not raise for anything the old formats
printed: that is held here for the values a broker can report.

Whole sizes below a million and two-decimal prices read as they did (the
controls). Every ``quantity`` field and every --json document is unchanged.
"""
from __future__ import annotations

import datetime as dt
import json
import math
from decimal import Decimal
from fractions import Fraction
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st
from ib_async import Contract

from agent_surface_harness import (AccountRpc, Holding, RecordingSdk, SentOrder,  # noqa: F401 (fixtures)
                                   no_role_from_the_shell, nothing_leaves_the_process, run_mmr, sdk_over)
from trader import mmr_cli
from trader.common.reactivex import SuccessFail
from trader.sdk import MMR, figure_in_full

BOOK = (Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
        Holding('WDS', 500001, 7.5, currency='AUD', exchange='ASX', primary='ASX', price=24.1, daily_pnl=-2.0),
        Holding('BIG', 600001, 1234567.0, primary='NYSE', price=1.0, daily_pnl=-3.0),
        Holding('ODD', 700001, 12345.67, primary='NYSE', price=2.0, daily_pnl=-4.0),
        Holding('HI', 800001, 3.0, primary='NYSE', price=20000.0, daily_pnl=-5.0))
CON_IDS = {holding.symbol: holding.con_id for holding in BOOK}


def _trade(order_id: int = 1091):
    return SimpleNamespace(order=SimpleNamespace(orderId=order_id), orderStatus=SimpleNamespace(status='Submitted'),
                           log=[])


def _account(**answers):
    answers.setdefault('place_order_simple', lambda **order: SuccessFail.success(obj=_trade()))
    answers.setdefault('place_standalone_order', lambda **order: SuccessFail.success(obj=_trade()))
    rpc = AccountRpc(BOOK, **answers)
    sdk = sdk_over(rpc)
    sdk._resolve_contract = lambda symbol, sec_type='STK', exchange='', currency='': Contract(
        conId=CON_IDS[str(symbol)], symbol=str(symbol), secType=sec_type, exchange=exchange or 'SMART',
        primaryExchange='NYSE', currency=currency or 'USD')
    return sdk, rpc


# --------------------------------------------------------------------------- the formatter

@pytest.mark.parametrize('value, text', [
    (100.0, '100'), (7.5, '7.5'), (0.4, '0.4'), (12345.67, '12345.67'), (1234567.0, '1234567'),
    (1.08345, '1.08345'), (1234.567, '1234.567'), (-2.5, '-2.5'), (-34.0, '-34'), (0.0, '0'), (-0.0, '0'),
    (2e-9, '0.000000002'), (1e22, '10000000000000000000000'), (40, '40'), (Decimal('12345.67'), '12345.67'),
    (np.float64(7.5), '7.5'),
])
def test_a_figure_is_written_with_every_digit_and_no_exponent(value, text):
    assert figure_in_full(value) == text


@settings(max_examples=300, deadline=None)
@given(value=st.floats(allow_nan=False, allow_infinity=False))
@example(value=12345.67)
@example(value=1.23457e+06)
@example(value=5e-324)
def test_read_back_as_a_number_the_figure_is_the_number(value):
    text = figure_in_full(value)
    assert float(text) == value and 'e' not in text.lower()


@pytest.mark.parametrize('value', [
    float('nan'), float('inf'), float('-inf'), 1e22, 0.4, 1e308, Decimal('NaN'), Decimal('Infinity'),
    Decimal('1e400'), Fraction(15, 2), np.float32(2.5), np.int64(40), np.nan, True, None, 'forty', '', [], object(),
])
def test_the_formatter_never_raises(value):
    """It runs before the order is sent in `close` and `resize-positions`: whatever
    it is handed, it answers with a text."""
    assert isinstance(figure_in_full(value), str)
    assert isinstance(mmr_cli._price_in_full(value), str)
    assert isinstance(mmr_cli._signed_in_full(value), str)


def test_what_is_not_a_finite_number_reads_as_it_did():
    assert figure_in_full(float('nan')) == 'nan' and figure_in_full(float('inf')) == 'inf'
    assert figure_in_full(float('-inf')) == '-inf'


@pytest.mark.parametrize('value, text', [(165.0, '165.00'), (1.08, '1.08'), (10.4, '10.40'), (1.08345, '1.08345'),
                                         (0.004, '0.004'), (12345.678, '12345.678'), (1234567.0, '1234567.00')])
def test_a_price_keeps_two_decimals_and_gains_the_ones_it_has(value, text):
    assert mmr_cli._price_in_full(value) == text


@pytest.mark.parametrize('value, text', [(-2.5, '-2.5'), (2.5, '+2.5'), (0.0, '+0'), (-34.0, '-34'), (12.0, '+12')])
def test_a_change_of_size_keeps_its_sign(value, text):
    assert mmr_cli._signed_in_full(value) == text


# --------------------------------------------------------------------------- close

@pytest.mark.parametrize('symbol, shown, sent', [
    ('ODD', '12345.67', 12345.67),
    ('BIG', '1234567', 1234567.0),
    ('WDS', '7.5', 7.5),            # control: six digits were enough
    ('F', '100', 100.0),            # control
])
def test_close_asks_about_and_reports_the_size_it_sends(symbol, shown, sent):
    sdk, rpc = _account()
    result = run_mmr(['close', symbol], sdk, stdin='y\n', tty=True)
    assert f'Close {symbol} ({shown} shares) at market? [y/N]' in result.flat
    assert f'Close {symbol} {shown}: submitted — order 1091, Submitted' in result.flat
    assert rpc.orders == [SentOrder(CON_IDS[symbol], symbol, 'SELL', sent, True, None)]


@pytest.mark.parametrize('symbol, shown, sent', [('ODD', '12345.67', 12345.67), ('BIG', '1234567', 1234567.0)])
def test_the_json_message_of_a_close_carries_the_size_sent(symbol, shown, sent):
    sdk, rpc = _account()
    document = json.loads(run_mmr(['--json', 'close', symbol, '--yes'], sdk).stdout)
    assert document['message'] == f'close {symbol} {shown}: submitted'
    assert document['quantity'] == sent and rpc.orders[0].quantity == sent


def test_a_strategys_holding_is_named_at_its_size():
    assert mmr_cli._strategy_close_line({'strategy': 'orb', 'status': 'CLOSED', 'quantity': 12345.67}).startswith(
        '12345.67 held by strategy orb')
    assert mmr_cli._strategy_close_line({'strategy': 'orb', 'status': 'CLOSED', 'quantity': 100.0}).startswith(
        '100 held by strategy orb')


def test_two_listings_of_one_ticker_are_named_at_their_sizes():
    rows = pd.DataFrame([{'conId': 1, 'currency': 'USD', 'position': 12345.67},
                         {'conId': 2, 'currency': 'AUD', 'position': -1234567.0}])
    assert 'conId 1 (USD, 12345.67), conId 2 (AUD, -1234567)' in MMR._ambiguous_position_error('BHP', rows)


# --------------------------------------------------------------------------- protect

def test_protect_reports_the_trigger_and_the_size_it_placed():
    sdk, rpc = _account()
    result = run_mmr(['protect', 'HI', '--stop', '12345.67'], sdk)
    assert 'Protective SELL STP placed: stop @ 12345.67 for 3 HI (GTC) — order 1091, Submitted' in result.flat
    placed = rpc.made('place_standalone_order')[0].kwargs
    assert (placed['aux_price'], placed['quantity']) == (12345.67, 3.0)


def test_protect_reports_a_fractional_trigger_and_a_large_size():
    sdk, rpc = _account()
    document = json.loads(run_mmr(['--json', 'protect', 'ODD', '--stop', '1.234567'], sdk).stdout)
    assert document['message'] == 'SELL STP (stop @ 1.234567) for 12345.67 ODD'
    placed = rpc.made('place_standalone_order')[0].kwargs
    assert (placed['aux_price'], placed['quantity']) == (1.234567, 12345.67)


@pytest.mark.parametrize('symbol, trigger, size, placed_size', [
    ('ODD', '1.5', '12345.67', 12345.67),         # it read 'for 12345.7 ODD'
    ('BIG', '0.5', '1234567', 1234567.0),         # it read 'for 1.23457e+06 BIG'
])
def test_protect_says_in_text_mode_the_size_it_placed_in_full(symbol, trigger, size, placed_size):
    """The line an operator reads after `protect`: the size of the order that was
    placed, with every digit and no exponent - the --json message above says the
    same, and neither is the figure rounded to six digits."""
    sdk, rpc = _account()
    result = run_mmr(['protect', symbol, '--stop', trigger], sdk)
    assert (f'Protective SELL STP placed: stop @ {trigger} for {size} {symbol} (GTC) — order 1091, Submitted'
            in result.flat)
    assert rpc.made('place_standalone_order')[0].kwargs['quantity'] == placed_size
    assert result.returncode == 0


def test_protect_names_both_sizes_of_a_request_above_the_position():
    sdk, rpc = _account()
    result = run_mmr(['protect', 'ODD', '--stop', '1.5', '--quantity', '1234567.5'], sdk)
    assert 'ODD: requested 1234567.5 exceeds position size 12345.67' in result.flat
    assert rpc.made('place_standalone_order') == []


def test_protect_reads_as_it_did_for_a_whole_size_and_a_two_decimal_price():
    sdk, _ = _account()
    result = run_mmr(['protect', 'F', '--trail', '2.5'], sdk)
    assert 'Protective SELL TRAIL placed: 2.5% trailing stop for 100 F (GTC)' in result.flat


# --------------------------------------------------------------------------- proposals

def _proposal(number, **over):
    fields = dict(id=number, action='BUY', symbol='AMD', sec_type='STK', quantity=10.0, amount=None, status='PENDING',
                  execution=SimpleNamespace(order_type='MARKET', limit_price=None, exit_type='NONE'),
                  reasoning='', confidence=0.0, metadata={}, created_at=dt.datetime(2026, 12, 14, 9, 30))
    fields.update(over)
    return SimpleNamespace(**fields)


def _listing(proposals):
    store = SimpleNamespace(expire_stale=lambda ttl: 0, query=lambda status=None, limit=None: list(proposals))
    return RecordingSdk(_proposal_store=lambda: store, _proposal_ttl=lambda: None,
                        _proposal_fill_outcomes=lambda props: {})


def test_the_proposals_listing_shows_the_limit_and_the_share_count_in_full():
    limit = SimpleNamespace(order_type='LIMIT', limit_price=12345.67, exit_type='NONE')
    quoted = {'snapshot': {'bid': 12345.678, 'ask': 1234567.5, 'last': 1.08}}
    result = run_mmr(['proposals'], _listing([_proposal(1, quantity=12345.67, execution=limit, metadata=quoted),
                                              _proposal(2, quantity=1234567.0)]))
    assert '#1 BUY AMD 12345.67 shares LIMIT @12345.67' in result.flat
    assert 'bid 12345.678 / ask 1234567.5 / last 1.08' in result.flat
    assert '#2 BUY AMD 1234567 shares MARKET' in result.flat


def test_the_proposals_listing_reads_as_it_did_for_whole_sizes_and_short_prices():
    limit = SimpleNamespace(order_type='LIMIT', limit_price=165.0, exit_type='BRACKET')
    result = run_mmr(['proposals'], _listing([_proposal(1, quantity=100.0, execution=limit)]))
    assert '#1 BUY AMD 100 shares LIMIT @165 +bracket' in result.flat


def test_proposals_show_gives_the_fill_price_and_the_filled_size_in_full():
    detail = {'trusted': {'symbol': 'AMD'}, 'untrusted': {}, 'metadata': {}, 'created_at': 'c', 'updated_at': 'u',
              'fill': {'outcome': 'filled', 'filled_quantity': 12345.67, 'avg_fill_price': 1234.56,
                       'exit_filled_quantity': 1234567.0, 'exit_avg_fill_price': 1234.56}}
    result = run_mmr(['proposals', 'show', '4'], RecordingSdk(proposal_detail=lambda proposal_id: detail))
    assert '(filled 12345.67 @ 1234.56)' in result.flat
    assert 'exit legs filled: 1234567 @ 1234.56' in result.flat


# --------------------------------------------------------------------------- orders

def _orders(**row):
    base = {'orderId': 7, 'symbol': 'EUR', 'name': '', 'action': 'BUY', 'orderType': 'LMT', 'quantity': 100.0,
            'status': 'Submitted', 'lmtPrice': 165.0, 'auxPrice': None, 'tif': 'DAY', 'filled': 0.0}
    base.update(row)
    return RecordingSdk(orders=lambda: pd.DataFrame([base]))


def test_orders_shows_a_fractional_size_and_a_limit_in_full():
    result = run_mmr(['orders'], _orders(quantity=2.5, lmtPrice=1.08345, filled=1.5, avgFillPrice=1.08))
    assert 'x2.5 LMT (limit $1.08345)' in result.flat
    assert 'filled 1.5/2.5 @ $1.08' in result.flat


def test_orders_shows_a_sub_cent_stop_in_full():
    result = run_mmr(['orders'], _orders(orderType='STP', lmtPrice=None, auxPrice=0.004, quantity=1234567.0))
    assert 'x1234567 STP (stop $0.004)' in result.flat


def test_orders_reads_as_it_did_for_a_whole_size_and_a_two_decimal_price():
    result = run_mmr(['orders'], _orders(auxPrice=10.4, filled=40.0))
    assert 'x100 LMT (limit $165.00, stop $10.40)' in result.flat and 'filled 40/100' in result.flat


def test_the_json_orders_view_is_the_frame():
    result = run_mmr(['--json', 'orders'], _orders(quantity=2.5, lmtPrice=1.08345))
    row = json.loads(result.stdout)['data'][0]
    assert (row['quantity'], row['lmtPrice']) == (2.5, 1.08345)


# --------------------------------------------------------------------------- resize-positions

def _plan(current, target, stop_quantity=None):
    order = [{'orderType': 'STP', 'action': 'SELL', 'quantity': stop_quantity, 'auxPrice': 20.0, 'lmtPrice': 0.0,
              'trailingPercent': 0.0}] if stop_quantity is not None else []
    return {'current_total': 180.75, 'target_total': 120.5, 'scale_factor': 0.67, 'adjustments': [{
        'symbol': 'WDS', 'current_qty': current, 'target_qty': target, 'delta_qty': target - current,
        'action': 'SELL' if target < current else 'BUY', 'current_value': 180.75, 'target_value': 120.5,
        'associated_orders': order}]}


def _cells(result) -> list:
    return [cell.strip() for line in result.text.splitlines() if 'WDS' in line and '│' in line
            for cell in line.split('│')[1:-1]]


def test_the_resize_plan_lists_a_fractional_trim_as_it_will_be_made():
    """7.5 held, trimmed to 5: the table shown before 'Proceed?' said 7 / 5 / -2."""
    sdk = RecordingSdk(compute_resize_plan=lambda **bounds: _plan(7.5, 5.0, stop_quantity=7.5))
    result = run_mmr(['resize-positions', '--max-bound', '120', '--dry-run'], sdk)
    assert _cells(result)[:5] == ['WDS', '7.5', '5', '-2.5', 'SELL']
    assert 'WDS: STP SELL 7.5 @ $20.00 → STP SELL 5 @ $20.00' in result.flat
    assert sdk.made('execute_resize_plan') == []


def test_the_resize_plan_says_the_fractional_size_a_stop_beside_the_holding_is_adjusted_to():
    """7.5 held beside a stop for 7.5, trimmed to 2.5: the 'Associated orders to
    adjust' line said the stop would become one for 2 (the target as a whole
    number), and for 0 when the target was 0.4."""
    sdk = RecordingSdk(compute_resize_plan=lambda **bounds: _plan(7.5, 2.5, stop_quantity=7.5))
    result = run_mmr(['resize-positions', '--max-bound', '60', '--dry-run'], sdk)
    assert _cells(result)[:5] == ['WDS', '7.5', '2.5', '-5', 'SELL']
    assert 'WDS: STP SELL 7.5 @ $20.00 → STP SELL 2.5 @ $20.00' in result.flat
    sdk = RecordingSdk(compute_resize_plan=lambda **bounds: _plan(7.5, 0.4, stop_quantity=7.5))
    result = run_mmr(['resize-positions', '--max-bound', '10', '--dry-run'], sdk)
    assert 'WDS: STP SELL 7.5 @ $20.00 → STP SELL 0.4 @ $20.00' in result.flat
    assert sdk.made('execute_resize_plan') == []


def test_the_resize_plan_reads_as_it_did_for_whole_sizes():
    sdk = RecordingSdk(compute_resize_plan=lambda **bounds: _plan(100.0, 140.0))
    result = run_mmr(['resize-positions', '--min-bound', '300', '--dry-run'], sdk)
    assert _cells(result)[:5] == ['WDS', '100', '140', '+40', 'BUY']


@pytest.mark.parametrize('where', ['current', 'target', 'the stop beside it'])
@pytest.mark.parametrize('size', [float('nan'), float('inf')])
def test_a_resize_plan_with_a_size_that_is_no_number_still_ends_before_anything_is_asked(size, where):
    """Control (passes before and after): `int()` raised on nan and inf while the
    table was drawn, so such a plan was never shown, never asked about and never
    executed. The table no longer needs `int()`; the plan must still end there -
    a formatter that cannot raise must not let it through to 'Proceed?'."""
    plan = _plan(size if where == 'current' else 7.5, size if where == 'target' else 5.0,
                 stop_quantity=size if where == 'the stop beside it' else 7.5)
    sdk = RecordingSdk(compute_resize_plan=lambda **bounds: plan)
    result = run_mmr(['resize-positions', '--max-bound', '120', '--yes'], sdk)
    assert sdk.made('execute_resize_plan') == []
    assert 'cannot convert float' in result.flat and result.returncode == 1
    assert 'Proceed?' not in result.flat and 'Done:' not in result.flat


def test_a_resize_plan_with_a_very_large_size_is_shown_without_an_exponent():
    sdk = RecordingSdk(compute_resize_plan=lambda **bounds: _plan(1e22, 5.0))
    result = run_mmr(['resize-positions', '--max-bound', '120', '--dry-run'], sdk)
    assert _cells(result)[1] == '10000000000000000000000'


def test_the_json_resize_plan_is_the_plan():
    plan = _plan(7.5, 5.0, stop_quantity=7.5)
    document = json.loads(run_mmr(['--json', 'resize-positions', '--max-bound', '120', '--dry-run'],
                                  RecordingSdk(compute_resize_plan=lambda **bounds: plan)).stdout)
    assert document['adjustments'] == plan['adjustments']
