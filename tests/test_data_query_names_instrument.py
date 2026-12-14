"""`mmr data query` says whose bars it shows (BUG-370).

`mmr data query 4391` reads a digits-only argument as a conId - its help says
"Symbol or conId", and it is the only way to read a series whose instrument is
in no universe - while every other command reads such an argument as a ticker.
It returned the stored bars of the instrument whose conId is 4391 (AMD) under
the title "Data: 4391": someone who typed the Tokyo ticker 4391 was shown
another company's bars and nothing said so. A ticker stored for two
instruments was answered with the first stored listing's bars under a title
that named neither.

What the command READS is unchanged (the rows asserted here are the rows the
old handler returned); what is new is that the answer names the instrument:
in the title, and as fields of the `--json` document.

Every case runs the production parser and dispatcher over a scratch catalogue
(a DuckDB file) and a scratch history store.
"""
from __future__ import annotations

import datetime as dt
import json
from types import SimpleNamespace

import pandas as pd
import pytest

import trader.mmr_cli as cli
from tests.catalogue_harness import AMD, BHP_ADR, BHP_ASX, definition, TOKYO_4391
from trader.data.duckdb_store import DuckDBDataStore
from trader.data.universe import Universe, UniverseAccessor

_PARSER = cli.build_parser()

# One close per instrument, so a row says whose it is.
CLOSE = {'amd': 251.5, 'tokyo': 3120.0, 'bhp_asx': 45.25, 'bhp_adr': 61.75, 'orphan': 7.5, 'raw': 10.5}


def _weekdays():
    today = dt.date.today()
    monday = today - dt.timedelta(days=today.weekday() + 7)
    return [(monday + dt.timedelta(days=i)).isoformat() for i in range(5)]


def _bars(close, zone='America/New_York'):
    idx = pd.DatetimeIndex([pd.Timestamp(d, tz=zone) for d in _weekdays()])
    df = pd.DataFrame({'open': close, 'high': close + 1.0, 'low': close - 1.0, 'close': close,
                       'volume': 1000.0, 'bar_size': '1 day', 'what_to_show': 1}, index=idx)
    df.index.name = 'date'
    return df


@pytest.fixture
def stores(tmp_path, monkeypatch):
    """A catalogue with AMD (conId 4391), the Tokyo ticker 4391, and BHP stored for two
    instruments (the Sydney listing FIRST); a history store with bars for each, for a conId
    that is in no universe (555001) and for a raw ticker key (ZZQ)."""
    history = str(tmp_path / 'history.duckdb')
    main = str(tmp_path / 'main.duckdb')
    accessor = UniverseAccessor(main, 'Universes')
    accessor.update(Universe('book', [definition(**BHP_ASX), definition(**BHP_ADR),
                                      definition(**AMD), definition(**TOKYO_4391)]))
    store = DuckDBDataStore(history)
    store.write(str(AMD['con_id']), _bars(CLOSE['amd']))
    store.write(str(TOKYO_4391['con_id']), _bars(CLOSE['tokyo'], 'Asia/Tokyo'))
    store.write(str(BHP_ASX['con_id']), _bars(CLOSE['bhp_asx'], 'Australia/Sydney'))
    store.write(str(BHP_ADR['con_id']), _bars(CLOSE['bhp_adr']))
    store.write('555001', _bars(CLOSE['orphan']))
    store.write('ZZQ', _bars(CLOSE['raw']))
    from trader.container import Container
    monkeypatch.setattr(Container, 'instance', classmethod(
        lambda cls: SimpleNamespace(config=lambda: {
            'duckdb_path': main, 'history_duckdb_path': history, 'universe_library': 'Universes'})))
    # Process globals of the CLI that dispatch() writes: start as a new process does, and
    # put back what was found.
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli, '_exit_code', 0)
    monkeypatch.setenv('COLUMNS', '240')
    return accessor


def _json_query(capsys, *argv):
    capsys.readouterr()
    cli.dispatch(None, _PARSER.parse_args(['--json', 'data', 'query', *argv]))
    out = capsys.readouterr().out
    return json.loads(out.strip().splitlines()[-1])


def _closes(document):
    return [row['close'] for row in document['data']]


def _dates(document):
    return [row['date'][:10] for row in document['data']]


# ---------------------------------------------------------------------------
# A digits-only argument
# ---------------------------------------------------------------------------

def test_a_number_is_read_as_a_conid_and_the_answer_names_the_instrument(stores, capsys):
    """`--json data query 4391`: AMD's bars, as before - and now the document says so."""
    document = _json_query(capsys, '4391')
    assert _closes(document) == [CLOSE['amd']] * 5              # the rows the old handler returned
    assert _dates(document) == _weekdays()
    assert document['instrument'] == {'conId': 4391, 'symbol': 'AMD', 'exchange': 'NASDAQ', 'currency': 'USD'}
    assert document['title'] == 'Data: conId 4391 - AMD (NASDAQ, USD) (1 day)'
    assert document['notes'] == []


def test_the_rows_of_a_number_are_the_conids_never_the_tickers(stores, capsys):
    """Control (passes before and after): what a digits-only argument MEANS here is unchanged -
    the Tokyo ticker 4391 is stored too, and its bars are not what `4391` reads."""
    document = _json_query(capsys, '4391')
    assert _closes(document) == [CLOSE['amd']] * 5
    assert CLOSE['tokyo'] not in _closes(document)


def test_a_conid_that_is_in_no_universe_is_still_read_and_said_to_be_in_none(stores, capsys):
    """Reading by conId is the only way to read a series whose instrument is in no universe."""
    document = _json_query(capsys, '555001')
    assert _closes(document) == [CLOSE['orphan']] * 5
    assert document['instrument'] == {'conId': 555001, 'symbol': None, 'exchange': None, 'currency': None}
    assert document['title'] == 'Data: conId 555001 - no instrument with this conId is in a universe (1 day)'


def test_an_empty_answer_for_a_number_says_a_number_is_read_as_a_conid(stores, capsys):
    """A Tokyo or Hong Kong ticker typed here finds nothing: the answer says how it was read
    and which command looks a numeric ticker up."""
    document = _json_query(capsys, '7203')
    assert document['data'] == []
    assert document['instrument']['conId'] == 7203 and document['instrument']['symbol'] is None
    note = ' '.join(document['notes'])
    assert 'a number is read as a conId' in note
    assert '`mmr resolve <ticker> --exchange <venue>`' in note


def test_a_number_is_read_even_when_the_catalogue_cannot_name_it(stores, capsys, monkeypatch):
    """The read never looked at the catalogue for a number, so a catalogue that cannot be
    read must not take the bars away: they are returned, and the note says why they are
    not named."""
    def unreadable(self, symbol, *args, **kwargs):
        raise ValueError('multiplier conflict in the stored catalogue')
    monkeypatch.setattr(UniverseAccessor, 'resolve_symbol', unreadable)
    document = _json_query(capsys, '4391')
    assert _closes(document) == [CLOSE['amd']] * 5
    assert document['instrument'] == {'conId': 4391, 'symbol': None, 'exchange': None, 'currency': None}
    assert 'multiplier conflict in the stored catalogue' in ' '.join(document['notes'])


# ---------------------------------------------------------------------------
# A ticker
# ---------------------------------------------------------------------------

def test_a_ticker_stored_for_two_instruments_names_the_one_read_and_the_other(stores, capsys):
    """BHP is stored as the Sydney listing (first) and as the New York ADR: the first
    listing's rows, as before, and a note naming both conIds."""
    document = _json_query(capsys, 'BHP')
    assert _closes(document) == [CLOSE['bhp_asx']] * 5          # the first stored listing, as before
    assert document['instrument'] == {'conId': 4036812, 'symbol': 'BHP', 'exchange': 'ASX', 'currency': 'AUD'}
    assert document['title'] == 'Data: BHP - conId 4036812 (ASX, AUD) (1 day)'
    assert document['other_listings'] == [
        {'conId': 4721, 'symbol': 'BHP', 'exchange': 'NYSE', 'currency': 'USD'}]
    note = ' '.join(document['notes'])
    assert '4036812' in note and '4721 (NYSE/USD)' in note


def test_the_other_listing_is_read_by_its_conid_or_its_exchange(stores, capsys):
    """Both spellings the note gives read the ADR's bars."""
    by_conid = _json_query(capsys, '4721')
    assert _closes(by_conid) == [CLOSE['bhp_adr']] * 5
    assert by_conid['instrument']['exchange'] == 'NYSE'
    by_exchange = _json_query(capsys, 'BHP.NYSE')
    assert _closes(by_exchange) == [CLOSE['bhp_adr']] * 5
    assert by_exchange['instrument'] == {'conId': 4721, 'symbol': 'BHP', 'exchange': 'NYSE', 'currency': 'USD'}
    assert by_exchange['other_listings'] == [] and by_exchange['notes'] == []


def test_one_instrument_in_two_universes_is_not_another_listing(stores, capsys):
    """Records of ONE conId in two universes are one instrument: no note."""
    stores.update(Universe('second', [definition(**dict(AMD, exchange='NASDAQ'))]))
    document = _json_query(capsys, 'AMD')
    assert _closes(document) == [CLOSE['amd']] * 5
    assert document['instrument']['conId'] == 4391
    assert document['other_listings'] == [] and document['notes'] == []


def test_a_ticker_in_no_universe_is_read_under_its_raw_key_as_before(stores, capsys):
    """Control for the rows (bars downloaded before the symbol was registered stay readable);
    the answer says the name is in no universe."""
    document = _json_query(capsys, 'ZZQ')
    assert _closes(document) == [CLOSE['raw']] * 5
    assert document['title'] == 'Data: ZZQ (1 day)'
    assert document['instrument'] == {'conId': None, 'symbol': 'ZZQ', 'exchange': None, 'currency': None}
    assert 'in no universe' in ' '.join(document['notes'])


def test_the_json_answer_keeps_the_fields_it_had(stores, capsys):
    """Control (passes before and after): rows, title and the placeholder count are still there."""
    document = _json_query(capsys, 'BHP', '--tail', '2')
    assert {'data', 'title', 'placeholders_dropped'} <= set(document)
    assert len(document['data']) == 2 and document['placeholders_dropped'] == 0


# ---------------------------------------------------------------------------
# On the screen
# ---------------------------------------------------------------------------

def test_the_table_is_titled_with_the_instrument_and_the_note_is_printed(stores, capsys):
    capsys.readouterr()
    cli.dispatch(None, _PARSER.parse_args(['data', 'query', '4391']))
    said = ' '.join(capsys.readouterr().out.split())
    assert 'Data: conId 4391 - AMD (NASDAQ, USD) (1 day)' in said
    cli.dispatch(None, _PARSER.parse_args(['data', 'query', 'BHP']))
    said = ' '.join(capsys.readouterr().out.split())
    assert 'Data: BHP - conId 4036812 (ASX, AUD) (1 day)' in said
    assert '4721 (NYSE/USD)' in said
    cli.dispatch(None, _PARSER.parse_args(['data', 'query', '7203']))
    said = ' '.join(capsys.readouterr().out.split())
    assert 'a number is read as a conId' in said


def test_the_help_states_how_a_number_is_read(capsys):
    with pytest.raises(SystemExit):
        _PARSER.parse_args(['data', 'query', '--help'])
    help_text = ' '.join(capsys.readouterr().out.split())
    assert 'digits-only argument is read as a conId' in help_text
