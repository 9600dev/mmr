"""TwelveData's statistics are read in the shape the client hands them over.

Found on 2026-12-21: `mmr financials ratios AAPL` answered ``No data`` on the
default data source, for Apple, while ``--source massive`` answered. The REST
answer of ``/statistics`` wraps its sections in a ``statistics`` key; the
client's ``as_json()`` returns the sections themselves. Both readers looked
for the key in what ``as_json()`` returned - ``MMR.ratios`` and the ideas
scanner's fundamentals - so the first read "no data" for every symbol and the
second carried no fundamentals for any. Their tests fed the wrapped shape.

Either shape is read now (``idea_scanner.twelvedata_statistics``).

With it, the same command line: financial statements under ``--json`` are one
document (they were a table on standard error and nothing on standard
output), "no data" is a failure that says for what, and a numpy integer is
formatted like any other number.
"""
from __future__ import annotations

import json
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest

from agent_surface_harness import (RecordingSdk, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from trader import mmr_cli
from trader.sdk import MMR
from trader.tools.idea_scanner import TwelveDataIdeaScanner, twelvedata_statistics

# As `get_statistics(symbol='AAPL').as_json()` answered on 2026-12-21 (figures shortened).
SECTIONS = {
    'valuations_metrics': {'market_capitalization': 4908389937641, 'trailing_pe': 36.59372, 'forward_pe': 31.945704},
    'financials': {'fiscal_year_ends': '2026-09-26', 'gross_margin': 0.4788, 'profit_margin': 0.27604},
    'stock_statistics': {'shares_outstanding': 14532259000},
    'stock_price_summary': {'fifty_two_week_low': 243.42, 'beta': 1.071},
    'dividends_and_splits': {'forward_annual_dividend_rate': 1.08},
}
WRAPPED = {'meta': {'symbol': 'AAPL', 'name': 'Apple Inc', 'currency': 'USD'}, 'statistics': SECTIONS}


# --------------------------------------------------------------------------- the reader

def test_the_sections_are_read_bare_as_the_client_hands_them_over_and_wrapped_as_the_api_sends_them():
    assert twelvedata_statistics(SECTIONS) is SECTIONS
    assert twelvedata_statistics(WRAPPED) is SECTIONS


@pytest.mark.parametrize('payload', [None, {}, [], 'text', 7,
                                     {'code': 404, 'message': 'symbol is missing or invalid', 'status': 'error'},
                                     {'statistics': None}, {'statistics': 'none'}, {'valuations_metrics': None}])
def test_anything_that_holds_no_sections_is_nothing(payload):
    assert twelvedata_statistics(payload) == {}


# --------------------------------------------------------------------------- MMR.ratios

def _sdk(payload) -> MMR:
    m = object.__new__(MMR)
    client = MagicMock()
    client.get_statistics.return_value.as_json.return_value = payload
    m._twelvedata_rest_client = client
    return m


@pytest.mark.parametrize('payload', [SECTIONS, WRAPPED], ids=['as the client hands it over', 'as the API sends it'])
def test_ratios_from_twelvedata_is_one_row_of_the_flattened_sections(payload, monkeypatch):
    m = _sdk(payload)
    monkeypatch.setattr(MMR, '_twelvedata_client', property(lambda self: self._twelvedata_rest_client))

    frame = m.ratios('AAPL', source='twelvedata')

    assert len(frame) == 1
    row = frame.iloc[0]
    assert row['valuations_metrics.trailing_pe'] == pytest.approx(36.59372)
    assert row['valuations_metrics.market_capitalization'] == 4908389937641
    assert row['stock_price_summary.beta'] == pytest.approx(1.071)


def test_ratios_with_no_sections_is_an_empty_frame(monkeypatch):
    monkeypatch.setattr(MMR, '_twelvedata_client', property(lambda self: self._twelvedata_rest_client))

    assert _sdk({}).ratios('AAPL', source='twelvedata').empty


# --------------------------------------------------------------------------- the ideas scanner

@pytest.mark.parametrize('payload', [SECTIONS, WRAPPED], ids=['as the client hands it over', 'as the API sends it'])
def test_the_ideas_scanner_reads_fundamentals_from_either_shape(payload):
    scanner = TwelveDataIdeaScanner(td_client=None)
    scanner._client = MagicMock()
    scanner._client.get_statistics.return_value.as_json.return_value = payload

    fundamentals = scanner._fetch_fundamentals(['AAPL'])

    read = {column: value for column, value in fundamentals['AAPL'].items() if value is not None}
    assert read, 'no fundamental was read out of a statistics answer that holds them'
    assert 36.59 in [round(value, 2) for value in read.values()]          # the trailing P/E


# --------------------------------------------------------------------------- the command line

def test_financials_ratios_with_nothing_to_show_is_a_failure_that_says_for_what():
    result = run_mmr(['--json', 'financials', 'ratios', 'AAPL', '--source', 'twelvedata'],
                     RecordingSdk(ratios=pd.DataFrame()))

    assert json.loads(result.stdout) == {'success': False, 'message': 'No ratios for AAPL from twelvedata'}
    assert result.returncode == 1


@pytest.mark.parametrize('statement, method', [('balance', 'balance_sheet'), ('income', 'income_statement'),
                                               ('cashflow', 'cash_flow')])
def test_a_financial_statement_under_json_is_one_document_of_its_rows(statement, method):
    frame = pd.DataFrame([{'fiscal_date': '2026-09-30', 'quarter': 4, 'year': 2026, 'assets.total_assets': 3.59e11}])

    result = run_mmr(['--json', 'financials', statement, 'AAPL'], RecordingSdk(**{method: frame}))

    document = json.loads(result.stdout)
    assert document['data'] == [{'fiscal_date': '2026-09-30', 'quarter': 4, 'year': 2026,
                                 'assets.total_assets': 3.59e11}]
    assert result.returncode == 0


def test_a_financial_statement_for_people_is_still_the_table():
    frame = pd.DataFrame([{'period_end': '2026-09-30', 'total_assets': 3.59e11}])

    result = run_mmr(['financials', 'balance', 'AAPL'], RecordingSdk(balance_sheet=frame))

    assert 'Total Assets' in result.flat and '359.00B' in result.flat and '{' not in result.text


@pytest.mark.parametrize('value, shown', [
    (np.int64(4908389937641), '4,908.39B'), (4908389937641, '4,908.39B'),
    (np.float64(36.59372), '36.59'), (np.int64(14_532_259), '14.5M'), (np.int32(950), '950.00'),
    (None, '-'), (float('nan'), '-'), ('2026-09-26', '2026-09-26'),
])
def test_a_figure_out_of_a_frame_is_formatted_like_any_other_number(value, shown):
    assert mmr_cli._fmt_financial_value(value) == shown
