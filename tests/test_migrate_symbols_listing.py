"""`mmr data migrate-symbols`: which listing ticker-keyed bars are filed under (G100, BUG-70).

The command takes bars stored under a ticker ('BHP'), asks the SDK what the
ticker is, registers the answer in the `downloads` universe and re-keys the
bars to its conId. It takes ``resolved[0]``: with one listing that is the
instrument; with two it is whichever came first - Sydney-session bars filed
under the New York ADR, and the ADR registered where every later bare `BHP`
finds it. Its two existing tests answer with a one-listing fake.

The three statements about two listings below are xfail(strict) and wait for
decision 19: fix unit U23 repaired the handler and took the repair out again
(2026-12-13), because the row it registers by accident is, in some states,
what lets a later exit go out
(tests/test_catalogue_writers_exits_at_the_broker.py). Their assertions are as
they were written.

Here the command runs through the real parser and dispatch; the short-lived
SDK it builds is a real MMR over the real service methods and a scripted IB;
the bars are in a real history DuckDB and the catalogue in a real main one.
"""
from __future__ import annotations

from types import SimpleNamespace

import pandas as pd
import pytest

import trader.sdk
from catalogue_harness import (
    AMD, BHP_ADR, BHP_ASX, LIBRARY, STM_MILAN, STM_PARIS, Service, catalogue_config, definition, json_cli,
    listings, sdk_for, stored,
)
from trader.data.duckdb_store import DuckDBConnection, DuckDBDataStore
from trader.data.universe import Universe, UniverseAccessor


@pytest.fixture
def stores(tmp_path, monkeypatch):
    main, history = str(tmp_path / 'main.duckdb'), str(tmp_path / 'history.duckdb')
    catalogue_config(monkeypatch, main, history_duckdb_path=history,
                     zmq_rpc_server_address='tcp://127.0.0.1', zmq_rpc_server_port=1)
    return SimpleNamespace(main=main, history=history)


def ticker_keyed_bars(history, ticker, tz='Australia/Sydney', sessions=3):
    """Daily bars filed under a ticker instead of a conId (what an old download left)."""
    index = pd.date_range('2026-11-02', periods=sessions, freq='D', tz=tz, name='date')
    DuckDBDataStore(history).write(ticker, pd.DataFrame(
        {'open': 45.10, 'high': 46.25, 'low': 44.80, 'close': 45.65, 'volume': 1.2e6, 'bar_size': '1 day'},
        index=index))


def bar_keys(history):
    rows = DuckDBConnection.get_instance(history).execute(
        'SELECT symbol, count(*) FROM tick_data GROUP BY symbol ORDER BY symbol', fetch='all')
    return {row[0]: row[1] for row in rows}


def migrate(stores, monkeypatch, capsys, ib, accessor=None):
    """Run `mmr --json data migrate-symbols`; returns (the JSON answer, the service)."""
    service = Service(accessor or UniverseAccessor(stores.main, LIBRARY), ib=ib)

    def connected(*args, **kwargs):                                # the SDK the handler builds for itself
        sdk = sdk_for(service)
        sdk.connect = lambda *a, **k: sdk
        sdk.close = lambda: None
        return sdk

    monkeypatch.setattr(trader.sdk, 'MMR', connected)
    return json_cli(sdk_for(service), capsys, 'data', 'migrate-symbols'), service


# ---------------------------------------------------------------------------
# One listing: the bars follow the instrument
# ---------------------------------------------------------------------------

def test_bars_of_a_ticker_with_one_listing_are_filed_under_its_conid_and_it_is_registered(
        stores, monkeypatch, capsys):
    ticker_keyed_bars(stores.history, 'BHP')
    ticker_keyed_bars(stores.history, 'AMD', tz='America/New_York', sessions=2)
    answer, service = migrate(stores, monkeypatch, capsys, listings(BHP_ASX, AMD))
    assert answer == {'success': True, 'migrated': 2, 'skipped': 0, 'total': 2}
    assert bar_keys(stores.history) == {'4036812': 3, '4391': 2}
    # (the command walks the tickers in whatever order the store lists them)
    assert sorted(stored(stores.main, 'downloads'), key=lambda row: row.conId) == [
        definition(**AMD), definition(**BHP_ASX)]
    assert sorted(service.asked_of_ib()) == [('AMD', 'STK', '', ''), ('BHP', 'STK', '', '')]


def test_a_listing_already_registered_is_not_registered_twice(stores, monkeypatch, capsys):
    """AMD has one listing and `downloads` holds it already: its bars follow it, and the
    universe still holds it once."""
    UniverseAccessor(stores.main, LIBRARY).update(Universe('downloads', [definition(**AMD)]))
    ticker_keyed_bars(stores.history, 'AMD', tz='America/New_York')
    answer, _ = migrate(stores, monkeypatch, capsys, listings(AMD, BHP_ASX))
    assert answer['migrated'] == 1
    assert bar_keys(stores.history) == {'4391': 3}
    assert stored(stores.main, 'downloads') == [definition(**AMD)]


def test_today_bars_follow_the_one_registered_listing_of_a_ticker_although_ib_lists_another(
        stores, monkeypatch, capsys):
    """TODAY, pinned by name (BUG-71's local-first lookup as this command sees it; owner decision
    19): STM is registered in `downloads` as the Paris listing while IB lists Paris and Milan.
    The bars are filed under the registered listing and IB is never asked about the ticker."""
    UniverseAccessor(stores.main, LIBRARY).update(Universe('downloads', [definition(**STM_PARIS)]))
    ticker_keyed_bars(stores.history, 'STM', tz='Europe/Paris')
    answer, service = migrate(stores, monkeypatch, capsys, listings(STM_PARIS, STM_MILAN))
    assert answer['migrated'] == 1
    assert bar_keys(stores.history) == {'1001': 3}
    assert stored(stores.main, 'downloads') == [definition(**STM_PARIS)]
    assert service.ib_requests == []                               # the catalogue knew the ticker


def test_a_ticker_nobody_can_resolve_keeps_its_bars_and_registers_nothing(stores, monkeypatch, capsys):
    ticker_keyed_bars(stores.history, 'DELISTED')
    ticker_keyed_bars(stores.history, 'AMD', tz='America/New_York')
    answer, _ = migrate(stores, monkeypatch, capsys, listings(AMD))
    assert (answer['success'], answer['migrated'], answer['skipped'], answer['total']) == (False, 1, 1, 2)
    assert bar_keys(stores.history) == {'4391': 3, 'DELISTED': 3}
    assert stored(stores.main, 'downloads') == [definition(**AMD)]


def test_with_every_series_already_keyed_by_conid_nothing_is_asked_or_written(stores, monkeypatch, capsys):
    ticker_keyed_bars(stores.history, '4036812')
    answer, service = migrate(stores, monkeypatch, capsys, listings(BHP_ASX))
    assert answer['success'] is True and 'Nothing to migrate' in answer['message']
    assert bar_keys(stores.history) == {'4036812': 3}
    assert stored(stores.main, 'downloads') == [] and service.local_questions == [] and service.ib_requests == []


# ---------------------------------------------------------------------------
# Two listings: nothing may be picked
# ---------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, reason='decision needed: 19 (what a catalogue writer may store; BUG-70, handed back by '
                                       'fix unit U23) - `data migrate-symbols` takes resolved[0]: of two listings '
                                       'the first is registered in `downloads` and the bars are re-keyed to it')
@pytest.mark.parametrize('first', ['adr first', 'asx first'])
def test_bars_of_a_ticker_with_two_listings_are_not_filed_under_either(stores, monkeypatch, capsys, first):
    """BHP bars with Sydney sessions; IB lists the ADR and the Sydney listing. Whichever comes
    first, the bars stay under the ticker, nothing is registered, and the command says the
    symbol was not migrated."""
    ticker_keyed_bars(stores.history, 'BHP')
    rows = [BHP_ADR, BHP_ASX] if first == 'adr first' else [BHP_ASX, BHP_ADR]
    answer, _ = migrate(stores, monkeypatch, capsys, listings(*rows))
    assert stored(stores.main, 'downloads') == [], 'one of two listings was registered'
    assert bar_keys(stores.history) == {'BHP': 3}, 'the bars were re-keyed to one of two listings'
    assert (answer['migrated'], answer['skipped']) == (0, 1)


@pytest.mark.xfail(strict=True, reason='decision needed: 19 (what a catalogue writer may store; BUG-70, handed back by '
                                       'fix unit U23) - two instruments under one ticker AND one currency (STM, Paris '
                                       'and Milan): `data migrate-symbols` files the bars under the first')
def test_bars_of_a_ticker_with_two_instruments_in_one_currency_are_not_filed_under_either(
        stores, monkeypatch, capsys):
    ticker_keyed_bars(stores.history, 'STM', tz='Europe/Paris')
    migrate(stores, monkeypatch, capsys, listings(STM_MILAN, STM_PARIS))
    assert stored(stores.main, 'downloads') == []
    assert bar_keys(stores.history) == {'STM': 3}


@pytest.mark.xfail(strict=True, reason='decision needed: 19 (what a catalogue writer may store; BUG-70, handed back by '
                                       'fix unit U23) - with both listings of a ticker in the catalogue, `data '
                                       'migrate-symbols` files the bars under the row resolution ranks first')
def test_bars_of_a_ticker_with_two_stored_listings_are_not_filed_under_either(stores, monkeypatch, capsys):
    """The same choice fed by the catalogue instead of IB: BHP (ASX) held and the ADR on a
    watchlist. The bars stay under the ticker and `downloads` gains nothing."""
    accessor = UniverseAccessor(stores.main, LIBRARY)
    accessor.update(Universe('portfolio', [definition(**BHP_ASX)]))
    accessor.update(Universe('us_watch', [definition(**BHP_ADR)]))
    ticker_keyed_bars(stores.history, 'BHP')
    migrate(stores, monkeypatch, capsys, listings(BHP_ADR, BHP_ASX), accessor=accessor)
    assert bar_keys(stores.history) == {'BHP': 3}
    assert stored(stores.main, 'downloads') == []


# ---------------------------------------------------------------------------
# A row with no conId: no bar may be lost, or filed under a key that names nothing
# ---------------------------------------------------------------------------

def keys_that_name_nothing(keys, tickers) -> list:
    """Storage keys that are neither a ticker the bars came from nor a positive conId."""
    return sorted(key for key in keys if key not in tickers and not (key.isdigit() and int(key) > 0))


@pytest.mark.xfail(strict=True, reason='decision needed: 19 (what a catalogue writer may store; BUG-70, handed back by '
                                       'fix unit U23) - `data migrate-symbols` takes resolved[0] whatever its conId '
                                       'is: a row with none sends the bars to the empty symbol, and the bars of the '
                                       'next such ticker are deleted against them')
def test_bars_of_tickers_whose_catalogue_rows_have_no_conid_are_not_lost(stores, monkeypatch, capsys):
    """Found while the repair of this command was planned (the triage of BUG-70), and the worst
    it does. Two tickers whose catalogue rows an import stored from a file with no conId column;
    three daily bars each. Today the first ticker's bars are re-keyed to the EMPTY symbol, the
    second's are DELETED against them (same dates, same bar size: the fold that protects a
    conId's own bars) and the answer is `{"success": true, "migrated": 2}` - of six stored bars
    three are left, all under ''. Stated as the harm and nothing more: every bar is still
    stored, and none under a key that is neither its ticker nor a positive conId. (Whether the
    bars then stay under the ticker, or follow the listing IB names, is the repair's to say.)"""
    UniverseAccessor(stores.main, LIBRARY).update_from_csv_str(
        'imported', 'symbol,exchange,secType,primaryExchange,currency\n'
                    'AMD,SMART,STK,NASDAQ,USD\nZZZ,SMART,STK,NYSE,USD\n')
    ticker_keyed_bars(stores.history, 'AMD', tz='America/New_York')
    ticker_keyed_bars(stores.history, 'ZZZ', tz='America/New_York')
    migrate(stores, monkeypatch, capsys, listings(AMD))
    keys = bar_keys(stores.history)
    assert sum(keys.values()) == 6, f'bars were deleted: {keys}'
    assert keys_that_name_nothing(keys, {'AMD', 'ZZZ'}) == [], f'bars were filed under {keys}'


@pytest.mark.xfail(strict=True, reason='decision needed: 19 (what a catalogue writer may store; BUG-70, handed back by '
                                       'fix unit U23) - `data migrate-symbols` files the bars under str(conId) of '
                                       'resolved[0] whatever that is: `0`, `-1`, a word')
@pytest.mark.parametrize('con_id', [0, -1, 'n/a'], ids=['zero', 'minus one', 'a word'])
def test_bars_are_never_filed_under_a_conid_that_names_no_instrument(stores, monkeypatch, capsys, con_id):
    """The other shapes of 'no conId' a stored row can have. Today the bars are filed under `0`,
    `-1` or `n/a`, where no reader of bars looks for them."""
    UniverseAccessor(stores.main, LIBRARY).update(Universe('imported', [
        definition(con_id, 'AMD', 'SMART', 'NASDAQ', 'USD')]))
    ticker_keyed_bars(stores.history, 'AMD', tz='America/New_York')
    migrate(stores, monkeypatch, capsys, listings(AMD))
    keys = bar_keys(stores.history)
    assert sum(keys.values()) == 3 and keys_that_name_nothing(keys, {'AMD'}) == [], f'bars were filed under {keys}'
