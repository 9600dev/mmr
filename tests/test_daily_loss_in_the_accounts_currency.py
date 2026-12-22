"""The sizer's daily-loss stop is asked in the account's currency. (CLIENT-11, review of
2026-12-22)

IB reports a position's day P&L in the instrument's currency. The session state added those
figures as they came, and the sizer compared the sum with a limit in the account's currency:
a small loss in a small currency blocked every auto-sized proposal, and a loss over the limit
in a currency worth more than the account's passed.

An EXIT never loses its size to the conversion: where the plain sum lets the sizer size it,
it is sized. The account below is in EUR and the limit is 2,000.
"""
from __future__ import annotations

import pytest
from ib_async import Position, Stock

from approve_pipeline_fakes import AMD, FX, NVDA, sent
from test_propose_sizer_wiring import BASE, _position, desk  # noqa: F401 (fixture)

GBP = 1.17
#                currency, day P&L, the same in EUR
SMALL_LOSS = ('AUD', -3_000.0, -3_000.0 * FX['AUD'])         # 1,830: under the limit, 3,000 as it comes
LARGE_LOSS = ('GBP', -1_900.0, -1_900.0 * GBP)               # 2,223: over the limit, 1,900 as it comes


def _the_day(desk, currency, loss, _in_eur=None):
    desk.rpc.fx['GBP'] = GBP
    desk.rpc.portfolio = [_position('ELSE', 77, currency, 100, 40.0, loss)]


def _holds(desk, quantity):
    desk.rpc.positions = [Position('DU_DESK', Stock('NVDA', 'SMART', 'USD', conId=NVDA.con_id), quantity, 90.0)]


@pytest.mark.parametrize('day', [SMALL_LOSS, LARGE_LOSS], ids=['AUD', 'GBP'])
def test_the_session_states_the_days_pnl_in_the_accounts_currency(desk, day):
    _the_day(desk, *day)
    session = desk.sdk.session_status()
    assert session['portfolio']['daily_pnl'] == pytest.approx(day[2])
    assert session['portfolio']['daily_pnl_currency'] == 'EUR' and session['portfolio']['rpc_errors'] == []
    assert 'without conversion' not in session['currency_note']


def test_an_opening_is_stopped_by_what_the_loss_is_worth(desk):
    _the_day(desk, *SMALL_LOSS)
    assert desk.propose(NVDA).amount == pytest.approx(BASE)
    _the_day(desk, *LARGE_LOSS)
    refused = desk.propose(NVDA)
    assert refused.amount is None and refused.metadata['sizing_result']['capped_by'] == 'daily_loss_limit'


def test_without_a_rate_the_plain_sum_stands_and_the_session_says_so(desk):
    _the_day(desk, *LARGE_LOSS)
    del desk.rpc.fx['GBP']
    portfolio = desk.sdk.session_status()['portfolio']
    assert (portfolio['daily_pnl'], portfolio['daily_pnl_currency']) == (-1_900.0, 'GBP')
    (said,) = portfolio['rpc_errors']
    assert 'not converted to EUR' in said and 'GBP' in said
    assert desk.propose(NVDA).amount == pytest.approx(BASE)


def test_a_book_in_the_accounts_currency_asks_for_no_rate(desk):
    desk.rpc.portfolio = [_position('SAP', 78, 'EUR', 100, 40.0, -500.0), _position('OLD', 79, 'USD', 0, 40.0, 0.0)]
    assert desk.sdk._get_portfolio_state().daily_pnl == -500.0
    assert 'get_fx_rates' not in [name for name, _, _ in desk.rpc.calls]


def _exit_sent(desk, action):
    proposal = desk.propose(NVDA, action)
    desk.sdk.approve(proposal.id)
    return proposal.amount, [(order['action'], order['quantity']) for order in sent(desk.rpc)]


@pytest.mark.parametrize('day', [None, SMALL_LOSS, LARGE_LOSS], ids=['no loss', 'AUD', 'GBP'])
@pytest.mark.parametrize(('held', 'action'), [(500, 'SELL'), (-500, 'BUY'), ('unreadable', 'SELL')])
def test_an_exit_keeps_the_size_it_has(desk, day, held, action):
    """The same exit is sent after a day with no loss and after either loss. (The GBP day
    sent it before the conversion as well; the AUD day did not.)"""
    if day:
        _the_day(desk, *day)
    if held == 'unreadable':                # may be an exit: it is treated as one
        desk.rpc.faults['get_positions'] = TimeoutError('RPC get_positions timed out')
    else:
        _holds(desk, held)
    amount, orders = _exit_sent(desk, action)
    assert amount == pytest.approx(BASE) and [side for side, _ in orders] == [action]
    assert orders[0][1] == int(BASE / FX['USD'] / 100.2) or orders[0][1] == int(BASE / FX['USD'] / 99.8)


def test_an_order_on_the_side_held_is_an_opening(desk):
    _the_day(desk, *LARGE_LOSS)
    _holds(desk, 500)
    assert desk.propose(NVDA, 'BUY').amount is None
