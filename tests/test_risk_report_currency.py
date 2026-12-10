"""`mmr portfolio-risk`: weights, exposure and warnings are in base currency.

The risk analyzer divides every position value by NetLiquidation, which IB
reports in the account's base currency. ``MMR.risk_report`` therefore converts
each position's market value to base first. Without that step a CAD account
reads its US positions 1.4 times too small - a 13% position reads 9.3% and its
concentration warning never fires - and a yen position a hundred times too
large.

Before this file the only test of ``risk_report`` used an empty portfolio, so
the conversion (and everything after it) was never executed (register G55,
S15-D42). Three wrong implementations passed every test that reaches the
method: no conversion, ``abs()`` of the converted value (a short becomes a
long), and a missing rate read as 1.

The analyzer is the production ``PortfolioRiskAnalyzer`` and the group budget
is read from a real ``PositionGroupStore``; both use a database in the test's
temporary directory.
"""
import json

import pytest

from command_harness import (AMD, AMD_CALL, BHP_ADR, BHP_ASX, SHOP, TOYOTA, Desk, Holding, no_role_and_no_key,
                             run_cli, sdk_over)

CALL = AMD_CALL.local_symbol


@pytest.fixture(autouse=True)
def _an_operators_shell():
    with no_role_and_no_key():
        yield


def _book():
    """NetLiquidation 100,000 CAD. Each position is on a different side of a
    threshold in base currency than in its own:

        AMD     9,300 USD  -> 13,020 CAD   13.0%   warning   (9.3% unconverted: none)
        call   11,000 USD  -> 15,400 CAD   15.4%   critical  (11.0%: warning)
        BHP    16,000 AUD  -> 14,400 CAD   14.4%   warning   (16.0%: critical)
        7203    1.0m  JPY  ->  9,500 CAD    9.5%   none      (1,000%: critical)
        SHOP   -5,000 CAD  ->  a 5% short
    """
    return Desk(net_liquidation=100_000.0, holdings=[
        Holding(AMD, 62, 150.0),
        Holding(AMD_CALL, 22, 5.0),
        Holding(BHP_ASX, 2000, 8.0),
        Holding(TOYOTA, 400, 2500.0),
        Holding(SHOP, -50, 100.0),
    ])


@pytest.fixture
def risk(tmp_path):
    """``risk(desk)`` -> the SDK's report for that book; ``risk.groups`` is the group store it reads."""
    from trader.data.position_groups import PositionGroupStore
    database = str(tmp_path / 'risk.duckdb')
    groups = PositionGroupStore(database)

    def report(desk):
        mmr, _ = sdk_over(desk)
        mmr._container.config.return_value = {'duckdb_path': database}
        return mmr.risk_report()

    report.groups = groups
    report.database = database
    return report


def _warnings(report, level):
    return sorted(symbol for w in report['warnings'] if w['level'] == level for symbol in w['symbols'])


class TestTheReportIsInBaseCurrency:

    def test_exposure_is_a_fraction_of_net_liquidation_in_base(self, risk):
        report = risk(_book())

        assert report['currency'] == 'CAD'
        assert report['net_liquidation'] == 100_000.0
        assert report['gross_exposure_pct'] == pytest.approx(0.5732)     # 10.41 unconverted
        assert report['long_exposure_pct'] == pytest.approx(0.5232)
        assert report['short_exposure_pct'] == pytest.approx(0.05)
        assert report['net_exposure_pct'] == pytest.approx(0.4732)       # the short is still a short

    def test_every_weight_is_the_converted_value_over_net_liquidation(self, risk):
        report = risk(_book())

        assert [(p['symbol'], p['value'], p['pct'], p['signed_pct'], p['is_short'])
                for p in report['top_positions']] == [
            (CALL, 15400.0, 0.154, 0.154, False),
            ('BHP', 14400.0, 0.144, 0.144, False),
            ('AMD', 13020.0, 0.1302, 0.1302, False),
            ('7203', 9500.0, 0.095, 0.095, False),
            ('SHOP', 5000.0, 0.05, -0.05, True),
        ]

    def test_concentration_warnings_are_judged_on_base_values(self, risk):
        report = risk(_book())

        assert _warnings(report, 'critical') == [CALL]              # 15.4% in CAD; 11% in USD
        assert _warnings(report, 'warning') == ['AMD', 'BHP']       # AMD 9.3% in USD; BHP 16% in AUD
        assert '7203' not in json.dumps(report['warnings'])         # 1,000,000 yen is 9.5% of the account

    def test_a_group_budget_is_judged_on_base_values(self, risk):
        risk.groups.create_group('us_tech', max_allocation_pct=0.12)
        risk.groups.add_member('us_tech', 'AMD')
        risk.groups.create_group('japan', max_allocation_pct=0.12)
        risk.groups.add_member('japan', '7203')

        report = risk(_book())

        by_name = {g['name']: g for g in report['group_allocations']}
        assert by_name['us_tech']['value'] == 13020.0 and by_name['us_tech']['over_budget'] is True
        assert by_name['us_tech']['pct'] == pytest.approx(0.1302)
        assert by_name['japan']['value'] == 9500.0 and by_name['japan']['over_budget'] is False

    def test_a_short_stays_a_short(self, risk):
        """A book that is one long and one equal short is hedged: net zero."""
        report = risk(Desk(net_liquidation=100_000.0, holdings=[
            Holding(AMD, 50, 100.0),            #  5,000 USD ->  7,000 CAD
            Holding(BHP_ADR, -50, 100.0),       # -5,000 USD -> -7,000 CAD
        ]))
        assert report['gross_exposure_pct'] == pytest.approx(0.14)
        assert report['net_exposure_pct'] == pytest.approx(0.0)
        assert report['short_exposure_pct'] == pytest.approx(0.07)
        assert sorted((p['symbol'], p['signed_pct']) for p in report['top_positions']) == [
            ('AMD', 0.07), ('BHP', -0.07)]

    def test_the_command_prints_the_base_currency_report(self, risk, capsys):
        mmr, _ = sdk_over(_book())
        mmr._container.config.return_value = {'duckdb_path': risk.database}

        run_cli(mmr, ['portfolio-risk'])

        report = json.loads(capsys.readouterr().out)['data']
        assert report['currency'] == 'CAD'
        assert report['gross_exposure_pct'] == pytest.approx(0.5732)
        assert report['net_exposure_pct'] == pytest.approx(0.4732)

    def test_the_command_reports_a_missing_rate_instead_of_a_report(self, risk, capsys):
        desk = _book()
        desk.fx_rates = {'CAD': 1.0}
        mmr, _ = sdk_over(desk)
        mmr._container.config.return_value = {'duckdb_path': risk.database}

        run_cli(mmr, ['portfolio-risk'])

        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is False and 'FX rate unavailable' in reply['message']


class TestARateThatCannotBeUsedIsNotReadAsOne:

    @pytest.mark.parametrize('rates', [
        {'CAD': 1.0, 'AUD': 0.9, 'JPY': 0.0095},                    # no USD rate
        {'CAD': 1.0, 'USD': 1.4, 'AUD': 0.9},                       # no JPY rate
        {'CAD': 1.0, 'USD': 0.0, 'AUD': 0.9, 'JPY': 0.0095},
        {'CAD': 1.0, 'USD': -1.4, 'AUD': 0.9, 'JPY': 0.0095},
        {'CAD': 1.0, 'USD': float('nan'), 'AUD': 0.9, 'JPY': 0.0095},
        {},
    ])
    def test_the_report_fails(self, risk, rates):
        desk = _book()
        desk.fx_rates = rates
        with pytest.raises(ValueError, match='FX'):
            risk(desk)

    def test_rates_that_cannot_be_fetched_fail_the_report(self, risk):
        desk = _book()

        def unreachable():
            raise TimeoutError('trader_service did not answer')
        desk.get_fx_rates = unreachable
        with pytest.raises(ValueError, match='could not fetch account FX rates'):
            risk(desk)

    def test_the_base_currency_itself_needs_a_rate_too(self, risk):
        """Nothing is assumed about any currency, the base included."""
        desk = _book()
        desk.fx_rates = {'USD': 1.4, 'AUD': 0.9, 'JPY': 0.0095}
        with pytest.raises(ValueError, match="FX rate unavailable for 'CAD'"):
            risk(desk)
