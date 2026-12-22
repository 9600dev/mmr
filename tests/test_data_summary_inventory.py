"""`data summary` is ONE grouped query, and it is correct per bar size.

Field finding 2026-11-05 (28 GB history DB, 1,144 series): `mmr data summary`
took 5m25s. It looped every bar size x every symbol and, per pair, issued
min_date + max_date — each its own DuckDB connection open/close — plus a
universe re-read per conId. It was also WRONG: list_symbols() and
min_date()/max_date() never filtered on bar size, so a symbol holding only
daily bars was listed under "1 min" with daily extents (AUDIT_2026-07).

The oracle here is an independent per-(symbol, bar_size) computation over the
same tmp DuckDB, not a restatement of the grouped SQL.
"""
from __future__ import annotations

import json
from types import SimpleNamespace

import pandas as pd
import pytest
from ib_async import Contract, ContractDetails

import trader.mmr_cli as cli
from trader.data.data_access import SecurityDefinition, TickStorage
from trader.data.duckdb_store import DuckDBConnection, DuckDBDataStore
from trader.data.universe import Universe, UniverseAccessor


def _definition(conid, symbol, sec_type='STK'):
    return SecurityDefinition.from_contract_details(ContractDetails(contract=Contract(
        conId=conid, exchange='SMART', primaryExchange='NASDAQ', secType=sec_type,
        symbol=symbol, currency='USD')))


def _bars(start, periods, freq, bar_size, placeholders_at=()):
    idx = pd.date_range(start, periods=periods, freq=freq, tz='America/New_York')
    df = pd.DataFrame({
        'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': 10.5, 'volume': 100.0,
        'bar_size': bar_size,
    }, index=idx)
    df.index.name = 'date'
    for i in placeholders_at:
        df.iloc[i, df.columns.get_indexer(['open', 'high', 'low', 'close', 'volume'])] = float('nan')
    return df


@pytest.fixture
def history(tmp_path):
    path = str(tmp_path / 'history.duckdb')
    store = DuckDBDataStore(path)
    # conId 1001: daily + 1-min; trailing daily placeholder must not set `end`.
    store.write('1001', _bars('2026-10-01', 10, 'D', '1 day', placeholders_at=(0, 9)))
    store.write('1001', _bars('2026-10-22 09:30', 30, 'min', '1 min'))
    # conId 1002: daily only. Must NOT appear under 1 min (the old bug).
    store.write('1002', _bars('2026-09-01', 5, 'D', '1 day'))
    # A raw-ticker key from a pre-registration `data download`.
    store.write('ZZZT', _bars('2026-08-03', 3, 'D', '1 day'))
    # A conId the catalogue does not know.
    store.write('999', _bars('2026-08-03', 2, 'D', '1 day'))
    main = str(tmp_path / 'main.duckdb')
    accessor = UniverseAccessor(main, 'Universes')
    accessor.update(Universe('us', [_definition(1001, 'AAA'), _definition(1002, 'BBB')]))
    return path, main, store, accessor


def _oracle(store, symbol, bar_size):
    rows = store._db.execute(
        'SELECT MIN(date), MAX(date), COUNT(*), COUNT(close) FROM tick_data '
        'WHERE symbol = ? AND bar_size = ? AND close IS NOT NULL',
        [symbol, bar_size], fetch='one')
    total = store._db.execute(
        'SELECT COUNT(*) FROM tick_data WHERE symbol = ? AND bar_size = ?',
        [symbol, bar_size], fetch='one')[0]
    return pd.Timestamp(rows[0]).tz_convert('UTC'), pd.Timestamp(rows[1]).tz_convert('UTC'), total, rows[3]


def test_grouped_inventory_matches_per_series_oracle(history):
    path, _, store, _ = history
    inv = TickStorage(path).series_summary()
    pairs = {(r.symbol, r.bar_size) for r in inv.itertuples()}
    assert pairs == {('1001', '1 day'), ('1001', '1 min'), ('1002', '1 day'),
                     ('ZZZT', '1 day'), ('999', '1 day')}
    for r in inv.itertuples():
        start, end, total, bars = _oracle(store, r.symbol, r.bar_size)
        assert (r.start, r.end, r.rows, r.bars) == (start, end, total, bars)


def test_daily_only_symbol_is_not_listed_under_one_minute(history):
    """The fabricated-coverage bug: 1002 has no 1-min bars at all."""
    path, main, _, accessor = history
    df = cli._data_summary_frame(TickStorage(path), accessor)
    assert df[(df['conId'] == '1002')]['bar_size'].tolist() == ['1 day']
    one_min = df[df['bar_size'] == '1 min']
    assert one_min['symbol'].tolist() == ['AAA']
    # and its extent is the 1-min extent, not the daily one
    assert one_min['start'].iloc[0] == pd.Timestamp('2026-10-22 09:30', tz='America/New_York')
    assert one_min['end'].iloc[0] == pd.Timestamp('2026-10-22 09:59', tz='America/New_York')


def test_placeholders_do_not_set_the_extent_but_are_counted(history):
    path, _, _, accessor = history
    df = cli._data_summary_frame(TickStorage(path), accessor)
    row = df[(df['conId'] == '1001') & (df['bar_size'] == '1 day')].iloc[0]
    assert row['start'] == pd.Timestamp('2026-10-02', tz='America/New_York')
    assert row['end'] == pd.Timestamp('2026-10-09', tz='America/New_York')
    assert (row['rows'], row['placeholders']) == (10, 2)


def test_symbol_resolution_covers_conids_tickers_and_unknowns(history):
    path, _, _, accessor = history
    df = cli._data_summary_frame(TickStorage(path), accessor)
    by_key = {(r.conId, r.symbol) for r in df.itertuples()}
    assert ('1001', 'AAA') in by_key and ('1002', 'BBB') in by_key
    assert ('', 'ZZZT') in by_key          # ticker key: shown, conId empty
    assert ('999', '999') in by_key        # unknown conId: shown as-is


def test_symbol_map_prefers_stk_like_resolve_symbol(tmp_path):
    accessor = UniverseAccessor(str(tmp_path / 'm.duckdb'), 'Universes')
    accessor.update(Universe('a', [_definition(7, 'SEVEN_OPT', 'OPT')]))
    accessor.update(Universe('b', [_definition(7, 'SEVEN', 'STK')]))
    expected = accessor.resolve_symbol(7, first_only=True)[0].symbol
    assert cli._conid_symbol_map(accessor)[7] == expected == 'SEVEN'


def _count_connections(monkeypatch):
    calls = []
    real = DuckDBConnection.execute_atomic

    def counting(self, fn, **kwargs):
        calls.append(self.db_path)
        return real(self, fn, **kwargs)
    monkeypatch.setattr(DuckDBConnection, 'execute_atomic', counting)
    return calls


def test_query_count_does_not_grow_with_the_number_of_series(tmp_path, monkeypatch):
    """5m25s came from O(series) connection round-trips. Prove O(1)."""
    def run(n_series):
        path = str(tmp_path / f'h{n_series}.duckdb')
        store = DuckDBDataStore(path)
        defs = []
        for i in range(n_series):
            store.write(str(5000 + i), _bars('2026-10-01', 3, 'D', '1 day'))
            store.write(str(5000 + i), _bars('2026-10-01 09:30', 3, 'min', '1 min'))
            defs.append(_definition(5000 + i, f'S{i}'))
        accessor = UniverseAccessor(str(tmp_path / f'm{n_series}.duckdb'), 'Universes')
        accessor.update(Universe('u', defs))
        storage = TickStorage(path)
        calls = _count_connections(monkeypatch)
        df = cli._data_summary_frame(storage, accessor)
        monkeypatch.undo()
        assert len(df) == 2 * n_series
        return len(calls)

    small, large = run(2), run(40)
    assert small == large
    assert large <= 6


def test_json_output_carries_offsets_and_row_counts(history, monkeypatch, capsys):
    path, main, _, _ = history
    from trader.container import Container
    monkeypatch.setattr(Container, 'instance', classmethod(
        lambda cls: SimpleNamespace(config=lambda: {
            'duckdb_path': main, 'history_duckdb_path': path,
            'universe_library': 'Universes'})))
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._handle_data_summary()
    out = json.loads(capsys.readouterr().out)
    rows = {(r['conId'] or r['symbol'], r['bar_size']): r for r in out['data']}
    r = rows[('1001', '1 min')]
    assert set(r) == {'conId', 'symbol', 'bar_size', 'start', 'end', 'rows', 'placeholders'}
    assert r['start'] == '2026-10-22T09:30:00-04:00'
    assert pd.Timestamp(r['end']).tzinfo is not None
    assert r['rows'] == 30


def test_empty_history_db_prints_empty_table(tmp_path, monkeypatch, capsys):
    from trader.container import Container
    path = str(tmp_path / 'empty.duckdb')
    monkeypatch.setattr(Container, 'instance', classmethod(
        lambda cls: SimpleNamespace(config=lambda: {
            'duckdb_path': str(tmp_path / 'main.duckdb'), 'history_duckdb_path': path})))
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._handle_data_summary()
    assert json.loads(capsys.readouterr().out)['data'] == []


# ---------------------------------------------------------------------------
# A catalogue row whose conId is not a number (BUG-91, the part that is fixed)
# ---------------------------------------------------------------------------
#
# `mmr universe import` builds every field of a row from CSV text, so a file
# without a conId column stores rows whose conId is '' - and ONE such row, in
# any universe, ended `mmr data summary` with `ValueError: invalid literal for
# int() with base 10: ''` before a single series was named. The map now leaves
# such a row out and says so; what the import may store is the owner's
# (decision 19) and is not changed here.

def _row(con_id, symbol, sec_type='STK'):
    """A catalogue row carrying exactly this conId, whatever it is."""
    return SecurityDefinition.from_contract_details(ContractDetails(contract=Contract(
        conId=con_id, exchange='SMART', primaryExchange='NYSE', secType=sec_type,
        symbol=symbol, currency='USD')))


# conId as stored -> is it a number int() reads? The five shapes the brief of the repair names.
CONIDS = {
    'an int': (4391, True),
    'digit text': ('265598', True),
    'blank': ('', False),
    'None': (None, False),
    'text that is no number': ('n/a', False),
}


def _said(capsys):
    return ' '.join(capsys.readouterr().out.split())


def test_the_name_map_holds_every_row_whose_conid_is_a_number_and_names_the_others(tmp_path, capsys):
    """One universe holding all five shapes at once: the map is built from the two rows whose
    conId is a number - the int, and the digit text an import stores, by the number it spells -
    and ONE note names the other three with their universe, their ticker and the conId as it is
    stored, and says how many there are."""
    accessor = UniverseAccessor(str(tmp_path / 'm.duckdb'), 'Universes')
    rows = [_row(con_id, f'T{index}') for index, (con_id, _) in enumerate(CONIDS.values())]
    accessor.update(Universe('imported', rows))
    capsys.readouterr()
    assert cli._conid_symbol_map(accessor) == {4391: 'T0', 265598: 'T1'}
    said = _said(capsys)
    assert said.count('Note:') == 1 and said.startswith('Note: 3 catalogue row(s)'), said
    assert "imported: 'T2' (conId '')" in said
    assert "imported: 'T3' (conId None)" in said
    assert "imported: 'T4' (conId 'n/a')" in said
    assert 'T0' not in said and 'T1' not in said, 'a row that IS in the map was reported as left out'


@pytest.mark.parametrize('shape', sorted(CONIDS))
def test_each_shape_of_conid_alone_beside_a_row_that_is_a_number(tmp_path, capsys, shape):
    """Each shape by itself, in a second universe beside one ordinary row: the ordinary row is
    always in the map; the row under test is in it exactly when its conId is a number, and is
    named in a note exactly when it is not. Nothing raises."""
    con_id, is_a_number = CONIDS[shape]
    accessor = UniverseAccessor(str(tmp_path / 'm.duckdb'), 'Universes')
    accessor.update(Universe('us', [_row(1001, 'AAA')]))
    accessor.update(Universe('other', [_row(con_id, 'ZZZ')]))
    capsys.readouterr()
    names = cli._conid_symbol_map(accessor)
    said = _said(capsys)
    assert names[1001] == 'AAA'
    if is_a_number:
        assert names == {1001: 'AAA', int(con_id): 'ZZZ'} and said == ''
    else:
        assert names == {1001: 'AAA'}
        assert said == (f"Note: 1 catalogue row(s) have a conId that is not a number and name no series here "
                        f"- other: 'ZZZ' (conId {con_id!r})")


def test_a_catalogue_of_numbers_only_says_nothing(history, capsys):
    """The ordinary case, unchanged: no note, and the same map as before."""
    _, _, _, accessor = history
    capsys.readouterr()
    assert cli._conid_symbol_map(accessor) == {1001: 'AAA', 1002: 'BBB'}
    assert capsys.readouterr().out == ''


def test_digit_text_is_ranked_with_the_int_rows_of_its_number(tmp_path):
    """A digit-text conId stays mapped (decision 19 is what may be STORED): it joins the rows
    of the number it spells, and the secType ranking chooses among them as it always did."""
    accessor = UniverseAccessor(str(tmp_path / 'm.duckdb'), 'Universes')
    accessor.update(Universe('a', [_row('7', 'SEVEN_OPT', 'OPT')]))
    accessor.update(Universe('b', [_row(7, 'SEVEN', 'STK')]))
    assert cli._conid_symbol_map(accessor) == {7: 'SEVEN'}
    accessor.update(Universe('b', [_row('7', 'SEVEN_TEXT', 'STK')]))
    assert cli._conid_symbol_map(accessor) == {7: 'SEVEN_TEXT'}


def test_a_row_that_is_left_out_lends_its_name_to_no_other_conid(tmp_path):
    """Left out means left out: a stock row without a conId, stored directly after an OPTION
    row, is not filed under the option's number (where, being a stock, it would outrank the
    option and rename its series)."""
    accessor = UniverseAccessor(str(tmp_path / 'm.duckdb'), 'Universes')
    accessor.update(Universe('mixed', [_row(7, 'SEVEN_OPT', 'OPT'), _row('', 'GHOST'), _row(None, 'GHOST2'),
                                       _row(8, 'EIGHT')]))
    assert cli._conid_symbol_map(accessor) == {7: 'SEVEN_OPT', 8: 'EIGHT'}


@pytest.mark.parametrize('count', [10, 11, 25])
def test_at_most_ten_rows_are_named_and_the_total_is_always_said(tmp_path, capsys, count):
    """`count` rows without a conId over three universes: the note names the first ten in
    catalogue order, says how many more there are, and leads with the total."""
    accessor = UniverseAccessor(str(tmp_path / 'm.duckdb'), 'Universes')
    for index, name in enumerate(('one', 'two', 'three')):
        accessor.update(Universe(name, [_row('', f'{name.upper()}{n}') for n in range(index, count, 3)]))
    capsys.readouterr()
    assert cli._conid_symbol_map(accessor) == {}
    said = _said(capsys)
    assert said.startswith(f'Note: {count} catalogue row(s) have a conId that is not a number')
    assert said.count("(conId '')") == 10
    assert said.endswith(f', and {count - 10} more') is (count > 10), said
    assert ('more' in said) is (count > 10)
    in_catalogue_order = [f'{u.name}: {d.symbol!r}' for u in accessor.get_all() for d in u.security_definitions]
    assert [name for name in in_catalogue_order if name in said] == in_catalogue_order[:10]


def test_a_ticker_or_a_conid_text_with_brackets_is_printed_as_it_is(tmp_path, capsys):
    """What an import stored is shown as stored: square brackets in a ticker or in the conId
    text are not read as console markup (and do not raise)."""
    accessor = UniverseAccessor(str(tmp_path / 'm.duckdb'), 'Universes')
    accessor.update(Universe('imported', [_row('[red]4391[/red]', 'AMD[/]')]))
    capsys.readouterr()
    assert cli._conid_symbol_map(accessor) == {}
    assert "imported: 'AMD[/]' (conId '[red]4391[/red]')" in _said(capsys)


@pytest.fixture
def summary_with_an_imported_row(history, monkeypatch):
    """The `history` store, with one row an import left without a conId in the catalogue."""
    path, main, _, accessor = history
    accessor.update_from_csv_str('imported', 'symbol\nAMD\n')
    from trader.container import Container
    monkeypatch.setattr(Container, 'instance', classmethod(
        lambda cls: SimpleNamespace(config=lambda: {
            'duckdb_path': main, 'history_duckdb_path': path, 'universe_library': 'Universes'})))
    # Two process globals of the CLI. dispatch() sets the first; a failing command raises the
    # second and nothing lowers it again, so it holds whatever an earlier test of the same
    # process left there. A command here starts with the values a new process has, and what
    # was found is put back afterwards.
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli, '_exit_code', 0)
    monkeypatch.setenv('COLUMNS', '240')
    return path, main


def test_data_summary_names_every_series_and_reports_the_row_it_could_not_read(
        summary_with_an_imported_row, capsys):
    """`mmr data summary` through the real parser and dispatch, with ONE catalogue row that an
    import stored without a conId: every stored series is still listed under its name, the
    row is reported, and the command does not fail (exit status 0)."""
    capsys.readouterr()
    cli.dispatch(None, cli.build_parser().parse_args(['data', 'summary']))
    captured = capsys.readouterr()
    said = ' '.join(captured.out.split())
    assert "Note: 1 catalogue row(s) have a conId that is not a number and name no series here - " \
           "imported: 'AMD' (conId '')" in said
    for series in ('AAA', 'BBB', 'ZZZT', '999'):
        assert series in said, f'{series} is missing from the summary'
    assert cli._exit_code == 0 and captured.err == ''


def test_json_data_summary_stays_one_document_and_the_note_goes_to_stderr(
        summary_with_an_imported_row, capsys):
    """`mmr --json data summary`: stdout is the ONE JSON document, with every series; the note
    about the unreadable row is on stderr, where it cannot break a parser."""
    capsys.readouterr()
    cli.dispatch(None, cli.build_parser().parse_args(['--json', 'data', 'summary']))
    captured = capsys.readouterr()
    document = json.loads(captured.out)
    assert {(row['conId'] or row['symbol'], row['symbol'], row['bar_size']) for row in document['data']} == {
        ('1001', 'AAA', '1 day'), ('1001', 'AAA', '1 min'), ('1002', 'BBB', '1 day'),
        ('ZZZT', 'ZZZT', '1 day'), ('999', '999', '1 day')}
    assert "imported: 'AMD' (conId '')" in ' '.join(captured.err.split())
    assert 'Note' not in captured.out


def test_cached_inventory_matches_the_scan_and_reuses_it_across_clients(tmp_path, monkeypatch):
    path = str(tmp_path / 'history.duckdb')
    store = DuckDBDataStore(path)
    store.write('0001', _bars('2026-10-01 09:30:00.123456', 2, 'min', '1 min'))
    store.write('none', _bars('2026-09-01', 1, 'D', '1 day', placeholders_at=(0,)))
    expected = store.series_summary()
    calls = _count_connections(monkeypatch)
    for _ in range(3):
        actual = TickStorage(path).series_summary()
        pd.testing.assert_frame_equal(actual, expected, check_dtype=False)
    assert len(calls) == 1


def test_inventory_invalidates_after_sql_and_replacement_and_on_damaged_cache(history, tmp_path):
    path, _, store, _ = history
    storage = TickStorage(path)
    initial = storage.series_summary()
    store._db.execute("DELETE FROM tick_data WHERE symbol = 'ZZZT'")
    assert len(storage.series_summary()) == len(initial) - 1
    cache, = tmp_path.glob('.*.inventory-v1.json')
    version, rows, check = json.loads(cache.read_text())
    cache.write_text(json.dumps([version, '[]', check]))
    assert len(storage.series_summary()) == len(initial) - 1
    other = tmp_path / 'replacement.duckdb'
    DuckDBDataStore(str(other)).write('new', _bars('2026-08-01', 1, 'D', '1 day'))
    other.replace(path)
    assert storage.series_summary()['symbol'].tolist() == ['new']


def test_inventory_bypasses_wal_and_never_publishes_an_unstable_read(tmp_path):
    from trader.data.series_inventory import series_inventory
    db = tmp_path / 'sample.duckdb'
    db.write_bytes(b'first')
    wal = tmp_path / 'sample.duckdb.wal'
    calls = []

    def scan():
        calls.append(1)
        return pd.DataFrame([['A', '1 day', None, None, 1, 0]],
                            columns=['symbol', 'bar_size', 'start', 'end', 'rows', 'bars'])

    def concurrent_change():
        db.write_bytes(b'replaced')
        return scan()

    series_inventory(str(db), concurrent_change)
    series_inventory(str(db), scan)
    series_inventory(str(db), scan)
    assert len(calls) == 2
    wal.touch()
    series_inventory(str(db), scan)
    series_inventory(str(db), scan)
    assert len(calls) == 4
