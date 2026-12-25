"""The nightly daily prices of the holdings, which `mmr portfolio-risk` says how they move together by.

A job for the universe `portfolio` as it stood would have failed every night from the day an option or a future of it
expired, and with a share in Sydney beside those in New York one of the two was asked of a source that does not have it.
"""

import json
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from trader import mmr_cli as cli

ROOT = Path(__file__).resolve().parents[1]


def _of(symbol, sec_type='STK', venue='NYSE', currency='USD', con_id=1):
    return SimpleNamespace(symbol=symbol, secType=sec_type, primaryExchange=venue, exchange='SMART', currency=currency, conId=con_id, timeZoneId='US/Eastern')


AIG, BRK, PREFERRED = _of('AIG', con_id=1), _of('BRK B', con_id=2), _of('JPM PRC', con_id=3)
BHP, TOYOTA = _of('BHP', venue='ASX', currency='AUD', con_id=4), _of('7203', venue='TSEJ', currency='JPY', con_id=5)
CALL, FUTURE, OLD_ROW = _of('SPY', 'OPT', '', con_id=6), _of('MNQ', 'FUT', 'CME', con_id=7), _of('IBM', '', con_id=8)
HOLDINGS = {'universe': 'portfolio', 'optional': True, 'stocks_only': True, 'bar_size': '1 day', 'days': 365}


@pytest.fixture
def refresh(monkeypatch, capsys):
    asked = []

    def run(spec, members, *, key='a key', answer=None):
        monkeypatch.setattr(cli, '_load_data_refresh_yaml', lambda: {'jobs': {'holdings_daily': spec}})
        monkeypatch.setattr('trader.container.Container.instance', classmethod(lambda cls: SimpleNamespace(config=lambda: {'twelvedata_api_key': key})))
        monkeypatch.setattr('trader.data.universe.UniverseAccessor', lambda *a, **k: SimpleNamespace(get=lambda name: SimpleNamespace(security_definitions=list(members))))
        monkeypatch.setattr(cli, '_handle_data_download', lambda args: asked.append((args.source, args.symbols, [sd.conId for sd in args.security_definitions])) or (answer or {}).get(
            args.source, {'completed': len(args.symbols), 'failed': 0, 'no_data': 0, 'skipped_up_to_date': 0}))
        monkeypatch.setattr(cli, '_json_mode', True)
        monkeypatch.setattr(cli.sys, 'argv', ['mmr', 'data', 'refresh'])
        asked.clear()
        status = 0
        try:
            cli._handle_data_refresh(cli.build_parser().parse_args(['data', 'refresh', 'holdings_daily']))
        except SystemExit as ended:
            status = ended.code
        return status, asked, json.loads(capsys.readouterr().out)
    return run


def test_each_listing_is_asked_of_who_has_it_and_a_contract_that_expires_of_nobody(refresh):
    status, asked, said = refresh(HOLDINGS, [AIG, CALL, BHP, BRK, FUTURE, PREFERRED, TOYOTA, OLD_ROW])
    assert status == 0 and asked == [('twelvedata', ['AIG', 'BRK B', 'IBM'], [1, 2, 8]), ('ib', ['BHP', 'JPM PRC', '7203'], [4, 3, 5])]
    assert [row['left_out'] for row in said['results']] == [['SPY (OPT)', 'MNQ (FUT)']] * 2 and (said['ok'], said['failed']) == (1, 0)                # one job, of two sources


def test_without_a_key_ib_is_asked_for_all(refresh):
    assert refresh(HOLDINGS, [AIG, BHP], key='')[1] == [('ib', ['AIG', 'BHP'], [1, 4])]


def test_the_failure_of_one_source_fails_the_job_and_the_other_is_still_asked(refresh):
    status, asked, said = refresh(HOLDINGS, [AIG, BHP], answer={'twelvedata': {'completed': 0, 'failed': 1, 'no_data': 0, 'skipped_up_to_date': 0}})
    assert status == 1 and [source for source, *_ in asked] == ['twelvedata', 'ib']
    assert [(row['source'], row['success']) for row in said['results']] == [('twelvedata', False), ('ib', True)] and (said['ok'], said['failed']) == (0, 1)


def test_a_holding_that_nothing_came_for_is_named(refresh):
    """AIG and BHP had their bars, BRK B none, and the job said that all was well (the critic, 146)."""
    status, asked, said = refresh(HOLDINGS, [AIG, BRK, BHP], answer={'twelvedata': {'completed': 1, 'failed': 0, 'no_data': 1, 'nothing_came': ['BRK B'], 'skipped_up_to_date': 0}})
    assert status == 0 and [row.get('nothing_came') for row in said['results']] == [['BRK B'], None] and (said['ok'], said['failed']) == (1, 0)


def test_nothing_but_contracts_is_skipped_and_said(refresh):
    status, asked, said = refresh(HOLDINGS, [CALL, FUTURE])
    assert (status, asked) == (0, []) and said['skipped'] == 1 and 'no stock among the 2 instrument(s)' in said['results'][0]['reason']
    assert refresh(HOLDINGS, [])[0] == 0


@pytest.mark.parametrize('stated', [None, False, 'yes', 1])                          # only a YAML true leaves anything out
def test_a_job_that_does_not_say_so_takes_every_member_as_before(refresh, stated):
    spec = {'universe': 'downloads', 'source': 'twelvedata', 'bar_size': '1 day', 'days': 365, **({} if stated is None else {'stocks_only': stated})}
    status, asked, said = refresh(spec, [AIG, CALL, BHP])
    assert asked == [('twelvedata', ['AIG', 'SPY', 'BHP'], [1, 6, 4])] and 'left_out' not in said['results'][0]


def test_the_template_has_the_job_and_the_night_it_runs():
    job = yaml.safe_load((ROOT / 'config_defaults/data_refresh.yaml').read_text())['jobs']['holdings_daily']
    assert job == HOLDINGS
    scheduled = {each['name']: each for each in yaml.safe_load((ROOT / 'config_defaults/pycron.yaml').read_text())['jobs']}
    assert scheduled['data_refresh_holdings']['arguments'] == '-m trader.mmr_cli data refresh holdings_daily'

    def minute(name):
        minutes, hours, *_days, weekdays = scheduled[name]['start'].split()
        assert weekdays == '1-5'
        return int(hours) * 60 + int(minutes)
    assert minute('data_refresh_asx') < minute('data_refresh_holdings') < minute('data_audit')      # Sydney's day is over, and the audit reads what it wrote


def test_data_status_counts_the_members_the_job_is_about(tmp_path, monkeypatch, capsys):
    from trader.data.duckdb_store import DuckDBDataStore
    monkeypatch.setattr(cli, '_load_data_refresh_yaml', lambda: {'jobs': {'holdings_daily': HOLDINGS}})
    monkeypatch.setattr('trader.container.Container.instance', classmethod(lambda cls: SimpleNamespace(config=lambda: {'duckdb_path': str(tmp_path / 'a.duckdb')})))
    monkeypatch.setattr('trader.data.universe.UniverseAccessor', lambda *a, **k: SimpleNamespace(get=lambda name: SimpleNamespace(security_definitions=[AIG, CALL, FUTURE])))
    monkeypatch.setattr(DuckDBDataStore, 'last_bars', lambda self, keys, bar_size: {})
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._handle_data_status()
    row, = json.loads(capsys.readouterr().out)['data']
    assert (row['total'], [each['symbol'] for each in row['uncovered_members']]) == (1, ['AIG'])
