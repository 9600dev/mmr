"""`mmr history <source> --symbol X` downloads ONE listing, or names the ones it could not
choose between (BUG-371).

`mmr history <source> --symbol X [--force]` is the repair command the documents give for a
bad stored series. The data service resolved the ticker by taking the FIRST stored listing:
with BHP stored as the Sydney listing and as the New York ADR, `mmr history ib --symbol BHP
--force` rewrote one of them without saying which. A symbol found in no universe was dropped
with a WARNING in the data service's log only, so a request for several symbols reported
success with one left out.

The rule is the one `mmr data download` already has (one function, in
``trader/data/listing_guard.py``): a bare name must come down to exactly one listing in the
market the source serves, counted by distinct conId.

Every case runs the real ``DataService`` - its resolver, its planner, its download tasks, the
listing guard inside them, the seam check and ``TickData.write`` - over a scratch catalogue
and a scratch history store. Only the vendor / IB worker is replaced, by one that answers
any range with plain daily bars and records what it was asked for.
"""
from __future__ import annotations

import asyncio
import datetime as dt
import json
from types import SimpleNamespace

import pandas as pd
import pytest

import trader.data_service as ds
import trader.mmr_cli as cli
from tests.catalogue_harness import AMD, BHP_ADR, BHP_ASX, definition
from trader.data.duckdb_store import DuckDBDataStore
from trader.data.universe import Universe, UniverseAccessor

ASX_ID, ADR_ID, AMD_ID = BHP_ASX['con_id'], BHP_ADR['con_id'], AMD['con_id']
# One ticker, two US listings (nothing but the conId and the venue tells them apart).
XYZ_NYSE = dict(con_id=9001, symbol='XYZ', exchange='NYSE', primary='NYSE', currency='USD', valid='SMART,NYSE')
XYZ_NASDAQ = dict(con_id=9002, symbol='XYZ', exchange='NASDAQ', primary='NASDAQ', currency='USD',
                  valid='SMART,NASDAQ')


def _frame(start, end, zone):
    days = pd.bdate_range(pd.Timestamp(start).date(), pd.Timestamp(end).date())
    index = pd.DatetimeIndex([pd.Timestamp(day.date(), tz=zone) for day in days], name='date')
    return pd.DataFrame({'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': 10.5, 'volume': 1000.0,
                         'average': 10.5, 'bar_count': 100, 'bar_size': '1 day', 'what_to_show': 1},
                        index=index)


class _Vendor:
    """TwelveData / Massive: asked for a bare ticker, answers any range."""
    asked: list = []

    def __init__(self, *args, **kwargs):
        pass

    def get_history(self, ticker, bar_size, start_date, end_date, timezone='US/Eastern'):
        type(self).asked.append(ticker)
        return _frame(start_date, end_date, timezone)


class _IB:
    """IB: asked for a contract, answers any range."""
    asked: list = []

    def __init__(self, *args, **kwargs):
        pass

    async def connect_async(self):
        return self

    async def get_contract_history(self, *, security, tz_info, start_date, end_date, **kwargs):
        type(self).asked.append(int(security.conId))
        return _frame(start_date, end_date, tz_info)

    def shutdown(self):
        pass


@pytest.fixture
def book(tmp_path, monkeypatch):
    """``book(universes)`` -> (service, written): a DataService over a scratch catalogue
    holding ``universes`` ({name: [listing, ...]}, stored in that order) and an empty history
    store; ``written()`` is the set of conIds the store holds bars for."""
    _Vendor.asked, _IB.asked = [], []
    monkeypatch.setattr(ds, 'TwelveDataHistoryWorker', _Vendor)
    monkeypatch.setattr(ds, 'MassiveHistoryWorker', _Vendor)
    monkeypatch.setattr(ds, 'IBHistoryWorker', _IB)
    main, history = str(tmp_path / 'main.duckdb'), str(tmp_path / 'history.duckdb')

    def build(universes):
        accessor = UniverseAccessor(main, 'Universes')
        for name, rows in universes.items():
            accessor.update(Universe(name, [definition(**row) for row in rows]))
        service = ds.DataService(massive_api_key='k', twelvedata_api_key='k',
                                 duckdb_path=main, history_duckdb_path=history)

        def written():
            found = DuckDBDataStore(history)._db.execute(
                'SELECT DISTINCT symbol FROM tick_data', fetch='all')
            return {int(row[0]) for row in found}
        return service, written
    return build


def _pull(service, source, symbols=None, universe=None):
    pull = {'ib': service.pull_ib, 'twelvedata': service.pull_twelvedata, 'massive': service.pull_massive}[source]
    return asyncio.run(pull(symbols=symbols, universe=universe, bar_size='1 day', prev_days=10, force=True))


def _summary(source, result, symbol=None, universe=None):
    args = SimpleNamespace(symbol=symbol, universe=universe, bar_size='1 day', prev_days=10)
    return cli._history_pull_summary(source, args, result)


TWO_BHP = {'book': [BHP_ASX, BHP_ADR]}            # the Sydney listing stored FIRST
TWO_BHP_ADR_FIRST = {'book': [BHP_ADR, BHP_ASX]}


# ---------------------------------------------------------------------------
# IB as the source: every stored listing of the ticker is a candidate
# ---------------------------------------------------------------------------

def test_ib_a_ticker_stored_for_two_instruments_is_not_downloaded_and_both_are_named(book):
    """Before: the first stored listing (the Sydney conId) was downloaded without a word."""
    service, written = book(TWO_BHP)
    result = _pull(service, 'ib', ['BHP'])
    assert written() == set() and _IB.asked == []
    assert result['symbols'] == [] and result['enqueued'] == 0
    said = ' '.join(result['errors'])
    assert f'{ASX_ID} (ASX/AUD)' in said and f'{ADR_ID} (NYSE/USD)' in said
    assert '--symbol BHP.ASX' in said and '--symbol BHP.NYSE' in said and '--universe' in said
    assert _summary('ib', result, symbol='BHP')['success'] is False


@pytest.mark.parametrize('spelling,con_id', [('BHP.ASX', ASX_ID), ('BHP.NYSE', ADR_ID)])
def test_ib_the_exchange_spelling_downloads_exactly_that_listing(book, spelling, con_id):
    service, written = book(TWO_BHP)
    result = _pull(service, 'ib', [spelling])
    assert written() == {con_id} and set(_IB.asked) == {con_id}
    assert result['errors'] == [] and result['failed'] == 0 and result['completed'] >= 1


def test_ib_a_universe_that_holds_one_of_them_downloads_exactly_that_listing(book):
    service, written = book({'au': [BHP_ASX], 'us': [BHP_ADR]})
    assert _pull(service, 'ib', ['BHP'], universe='us')['errors'] == []
    assert written() == {ADR_ID}
    assert _pull(service, 'ib', ['BHP'], universe='au')['errors'] == []
    assert written() == {ADR_ID, ASX_ID}


def test_ib_two_listings_inside_the_one_universe_named_are_not_chosen_between(book):
    """`--symbol X --universe U`: the first row of that universe was taken."""
    service, written = book(TWO_BHP)
    result = _pull(service, 'ib', ['BHP'], universe='book')
    assert written() == set()
    said = ' '.join(result['errors'])
    assert str(ASX_ID) in said and str(ADR_ID) in said and "universe 'book'" in said


def test_one_instrument_stored_in_two_universes_is_one_listing_and_is_downloaded_once(book):
    """Records of ONE conId that differ only in routing are one instrument, not an ambiguity."""
    service, written = book({'first': [AMD], 'second': [dict(AMD, exchange='NASDAQ')]})
    result = _pull(service, 'ib', ['AMD'])
    assert written() == {AMD_ID} and result['errors'] == []
    assert result['symbols'] == ['AMD']                         # one security: downloaded once
    assert {task['conId'] for task in result['tasks']} == {AMD_ID}
    assert len(_IB.asked) == len(result['tasks'])


def test_a_symbol_with_one_stored_listing_is_downloaded_as_before(book):
    service, written = book({'us': [AMD], 'au': [BHP_ASX]})
    for source in ('ib', 'twelvedata', 'massive'):
        result = _pull(service, source, ['AMD'])
        assert result['errors'] == [] and result['symbols'] == ['AMD'], source
    assert written() == {AMD_ID}


def test_a_whole_universe_pull_downloads_every_member_as_before(book):
    """The rule is about a NAME: a universe holding both listings is not asked to choose."""
    service, written = book(TWO_BHP)
    result = _pull(service, 'ib', universe='book')
    assert written() == {ASX_ID, ADR_ID} and result['errors'] == []


# ---------------------------------------------------------------------------
# A US vendor as the source: only the stored US listings are candidates
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('source', ['twelvedata', 'massive'])
def test_vendor_with_the_foreign_listing_stored_first_downloads_nothing_and_names_the_us_one(book, source):
    """Must not change: this request is refused today (the listing guard refuses the Sydney
    conId) and stays so - the US listing beside it is NOT downloaded in its place. New: the
    answer names that listing and the spelling that selects it."""
    service, written = book(TWO_BHP)
    result = _pull(service, source, ['BHP'])
    assert written() == set() and _Vendor.asked == []
    said = ' '.join(result['errors'])
    assert f"{source} serves the US listing of 'BHP'" in said and str(ASX_ID) in said
    assert f'{ADR_ID} (NYSE/USD)' in said and '--symbol BHP.NYSE' in said
    assert _summary(source, result, symbol='BHP')['success'] is False


@pytest.mark.parametrize('source', ['twelvedata', 'massive'])
def test_vendor_with_the_us_listing_stored_first_downloads_the_us_listing_only(book, source):
    service, written = book(TWO_BHP_ADR_FIRST)
    result = _pull(service, source, ['BHP'])
    assert written() == {ADR_ID} and result['errors'] == []      # never the Sydney conId


@pytest.mark.parametrize('source', ['twelvedata', 'massive'])
def test_vendor_two_stored_us_listings_are_not_chosen_between(book, source):
    """Before: the first stored US listing was downloaded."""
    service, written = book({'book': [XYZ_NYSE, XYZ_NASDAQ]})
    result = _pull(service, source, ['XYZ'])
    assert written() == set() and _Vendor.asked == []
    said = ' '.join(result['errors'])
    assert '9001 (NYSE/USD)' in said and '9002 (NASDAQ/USD)' in said
    assert '--symbol XYZ.NYSE' in said and '--symbol XYZ.NASDAQ' in said


@pytest.mark.parametrize('source', ['twelvedata', 'massive'])
def test_the_listing_guard_still_refuses_a_non_us_conid_for_a_us_vendor(book, source):
    """Named outright (`BHP.ASX`) and reached through a whole-universe pull: nothing is ever
    written under the Sydney conId from a vendor that answers with the US listing."""
    service, written = book({'au': [BHP_ASX], 'us': [BHP_ADR]})
    named = _pull(service, source, ['BHP.ASX'])
    assert f"{source} serves the US listing of 'BHP'" in ' '.join(named['errors'])
    whole = _pull(service, source, universe='au')
    assert whole['failed'] >= 1 and f"{source} serves the US listing of 'BHP'" in ' '.join(whole['errors'])
    assert written() == set() and _Vendor.asked == []


# ---------------------------------------------------------------------------
# A name that is in no universe
# ---------------------------------------------------------------------------

def test_a_name_in_no_universe_is_an_error_of_the_result_and_the_others_are_downloaded(book):
    """Before: success, with NOSUCH missing from the list and a line in the service's log."""
    service, written = book({'us': [AMD]})
    result = _pull(service, 'ib', ['NOSUCH', 'AMD'])
    assert written() == {AMD_ID} and result['symbols'] == ['AMD']
    assert any("'NOSUCH'" in error and 'in no universe' in error for error in result['errors'])
    summary = _summary('ib', result)
    assert summary['success'] is False and "'NOSUCH'" in summary['message']
    assert summary['completed'] >= 1 and summary['rows_written'] > 0


def test_a_single_name_in_no_universe_is_named(book):
    service, written = book({'us': [AMD]})
    result = _pull(service, 'ib', ['NOSUCH'])
    assert written() == set() and result['enqueued'] == 0
    assert "'NOSUCH'" in ' '.join(result['errors'])
    in_universe = _pull(service, 'ib', ['NOSUCH'], universe='us')
    assert "'NOSUCH'" in ' '.join(in_universe['errors']) and "universe 'us'" in ' '.join(in_universe['errors'])


def test_the_command_line_answers_success_false_and_exit_status_1(book, monkeypatch, capsys):
    """`mmr --json history ib --symbol BHP --force` through the handler: one JSON document,
    success false, the listings named, exit status 1."""
    service, written = book(TWO_BHP)
    monkeypatch.setattr(cli, '_json_mode', True)
    monkeypatch.setattr(cli, '_exit_code', 0)
    args = cli.build_parser().parse_args(
        ['--json', 'history', 'ib', '--symbol', 'BHP', '--bar_size', '1 day', '--prev_days', '10', '--force'])
    over_the_service = SimpleNamespace(pull_ib=lambda **kw: asyncio.run(service.pull_ib(
        **{key: value for key, value in kw.items()})))
    capsys.readouterr()
    cli._handle_history(over_the_service, args)
    document = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert document['success'] is False and cli._exit_code == 1
    assert str(ASX_ID) in document['message'] and str(ADR_ID) in document['message']
    assert written() == set()


# ---------------------------------------------------------------------------
# One rule, shared with `mmr data download`
# ---------------------------------------------------------------------------

def test_the_candidates_are_counted_by_the_function_data_download_uses(book, monkeypatch):
    """`data download` and the data service ask ONE function which listings a source can be
    asked for; a rule changed there changes both."""
    from trader.data import listing_guard
    seen = []
    real = listing_guard.source_listings

    def recording(definitions, source, exchange='', currency=''):
        seen.append(source)
        return real(definitions, source, exchange, currency)
    monkeypatch.setattr(listing_guard, 'source_listings', recording)
    service, _ = book(TWO_BHP_ADR_FIRST)
    _pull(service, 'twelvedata', ['BHP'])
    assert 'twelvedata' in seen
    seen.clear()
    accessor = UniverseAccessor(service.duckdb_path, 'Universes')
    chosen, why, _ = cli._resolve_download_listing('BHP', 'twelvedata', accessor, None)
    assert seen == ['twelvedata'] and chosen.conId == ADR_ID and why == ''


def test_source_listings_is_one_per_conid_in_the_sources_market():
    from trader.data.listing_guard import describe_listings, source_listings
    asx, adr = definition(**BHP_ASX), definition(**BHP_ADR)
    routed = definition(**dict(BHP_ADR, exchange='SMART'))
    assert [d.conId for d in source_listings([asx, adr, routed], 'ib')] == [ASX_ID, ADR_ID]
    assert [d.conId for d in source_listings([asx, adr, routed], 'twelvedata')] == [ADR_ID]
    assert [d.conId for d in source_listings([asx, adr], 'massive', exchange='ASX')] == [ASX_ID]
    assert [d.conId for d in source_listings([asx, adr], 'massive', currency='AUD')] == [ASX_ID]
    assert source_listings([], 'ib') == [] and source_listings(None, 'ib') == []
    assert describe_listings([asx, adr]) == f'{ASX_ID} (ASX/AUD), {ADR_ID} (NYSE/USD)'
