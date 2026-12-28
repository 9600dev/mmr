"""`mmr portfolio-risk` says what is held and owed in each foreign currency. (2026-12-27)

IBKR lists no position for a currency pair: after a sale of 20,000 AUDUSD the paper account had less
AUD and more USD, and nothing else. The largest trade of the account, a fifth of what it is worth,
was in none of the report's figures. The cash balances have the whole of it, together with what the
holdings in that currency are worth: a loan in USD under US shares is no bet against the dollar.
"""
import pytest

from trader import mmr_cli as cli
from trader.trading.portfolio_risk import PortfolioRiskAnalyzer

US_SHARE = {'symbol': 'NCLH', 'conId': 1, 'secType': 'STK', 'currency': 'USD', 'marketValue': 18_000.0}
GOLD = {'symbol': '1OZ', 'conId': 2, 'secType': 'FUT', 'currency': 'USD', 'marketValue': -5_200.0}
HOME = {'symbol': 'SHOP', 'conId': 3, 'secType': 'STK', 'currency': 'CAD', 'marketValue': 4_000.0}


def _cash(**balances):
    """``AUD=(-28_900, 0.93)``: the balance and what one is worth in CAD."""
    return {'account': 'DUX0000001', 'base_currency': 'CAD', 'currencies': {
        name: {'cash': cash, 'exchange_rate': rate, 'base_value': None if rate is None else cash * rate} for name, (cash, rate) in balances.items()}}


def _report(positions=(), cash=None, worth=100_000.0, **more):
    return PortfolioRiskAnalyzer().analyze(list(positions), worth, cash=cash, **more)


def _of(report, currency):
    return next((row for row in report.currency_exposure if row['currency'] == currency), None)


def test_a_sold_pair_is_there_as_what_is_owed_in_its_currency():
    report = _report([US_SHARE], _cash(AUD=(-30_000.0, 0.9), USD=(100.0, 1.4), CAD=(90_000.0, 1.0)))
    assert _of(report, 'AUD') == {'currency': 'AUD', 'cash': -30_000.0, 'cash_value': -27_000.0, 'holdings_value': 0.0, 'net_value': -27_000.0, 'net_pct': -0.27}
    assert any(w['level'] == 'warning' and w['symbols'] == ['AUD'] and 'AUD' in w['message'] and 'short' in w['message'] and '27.0%' in w['message'] for w in report.warnings)
    assert 'AUD -27%' in report.summary and [row['currency'] for row in report.currency_exposure] == ['AUD', 'USD']        # the largest first, and not the account's own


def test_a_loan_under_shares_of_its_currency_is_no_bet_against_it():
    report = _report([US_SHARE], _cash(USD=(-12_857.142857, 1.4)))
    assert _of(report, 'USD')['net_value'] == pytest.approx(0.0, abs=0.01) and _of(report, 'USD')['holdings_value'] == 18_000.0 and not [w for w in report.warnings if w['symbols'] == ['USD']]


def test_shares_bought_with_changed_money_are_no_currency_trade():
    """Everything in US shares and no USD beside them: they are weighed as shares, and warned of as such."""
    report = _report([{**US_SHARE, 'marketValue': 60_000.0}], _cash(USD=(0.0, 1.4)))
    assert _of(report, 'USD')['net_pct'] == 0.6 and not [w for w in report.warnings if w['symbols'] == ['USD']]


def test_a_future_is_no_money_of_its_currency():
    """What a future is worth is owed by nobody: only its gain is paid in that currency."""
    assert _of(_report([US_SHARE, GOLD], _cash(USD=(0.0, 1.4))), 'USD')['holdings_value'] == 18_000.0


def test_the_other_figures_of_the_report_are_what_they_were():
    positions = [US_SHARE, GOLD, HOME]
    before, after = (_report(positions, cash).to_dict() for cash in (None, _cash(AUD=(-30_000.0, 0.9), USD=(10.0, 1.4))))
    for name in ('gross_exposure_pct', 'net_exposure_pct', 'long_exposure_pct', 'short_exposure_pct', 'hhi', 'top_positions', 'total_positions', 'group_allocations', 'correlation_clusters'):
        assert before[name] == after[name], name


def test_an_account_with_a_currency_trade_and_no_position_has_a_report():
    report = _report([], _cash(AUD=(-30_000.0, 0.9)))
    assert _of(report, 'AUD')['net_pct'] == -0.27 and 'AUD -27%' in report.summary and [w['symbols'] for w in report.warnings] == [['AUD']]
    assert _report([], None).summary == 'No positions or account data available.' and _report([], _cash(CAD=(5.0, 1.0))).currency_exposure == []


def test_small_change_is_left_out():
    assert _report([US_SHARE], _cash(EUR=(-7.16, 1.5), USD=(-45.0, 1.4))).currency_exposure == [_of(_report([US_SHARE], _cash(USD=(-45.0, 1.4))), 'USD')]


@pytest.mark.parametrize('cash, says', [
    ({}, 'the cash balances could not be read'), ({'currencies': None}, 'the cash balances could not be read'), (_cash(JPY=(5_000_000.0, None)), 'JPY'),
    (_cash(JPY=(float('nan'), 0.009)), 'JPY')])
def test_what_could_not_be_read_is_said_and_not_a_zero(cash, says):
    report = _report([US_SHARE], cash)
    assert any(each.startswith('currencies: ') and says in each for each in report.unavailable) and any('NOT CHECKED - currencies' in w['message'] for w in report.warnings)
    assert all(row['currency'] != 'JPY' for row in report.currency_exposure)


def test_why_the_caller_has_no_balances_is_said():
    assert 'currencies: TimeoutError: no answer' in _report([US_SHARE], None, cash_unavailable='TimeoutError: no answer').unavailable
    assert _report([US_SHARE], None).unavailable == []                         # a caller that asks for none is told of none


def test_the_command_shows_them(capsys, monkeypatch):
    from types import SimpleNamespace
    monkeypatch.setattr(cli, '_json_mode', False)              # another file's `--json` stays on in a process that ran it
    report = {**_report([US_SHARE], _cash(AUD=(-30_000.0, 0.9), USD=(100.0, 1.4))).to_dict(), 'currency': 'CAD'}
    cli._handle_portfolio_risk(SimpleNamespace(risk_report=lambda: report), SimpleNamespace())
    said = capsys.readouterr().out
    assert 'Currencies' in said and 'AUD' in said and '-27.0%' in said and '-30,000.00' in said
