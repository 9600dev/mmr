"""The audit's large-jump classification against `corporate_splits`.

`unexplained_jumps` (pure, in bar_quality) reports every large daily move and
declines to judge. `explained_by_split` (pure, spec'd in
tests/invariants/test_bar_quality.py) judges one move against one ratio. The
piece under test here is the WIRING between them —
`mmr_cli._classify_jumps_against_splits` — which owns the two decisions the
pure kernel does not: which splits are in the (previous bar, this bar] window,
and that bad reference rows are skipped rather than raised on (deal's
precondition on `explained_by_split` would raise, so the filter is
load-bearing, not defensive decoration).
"""
import datetime

import pytest

from trader.data.bar_quality import Bar, Finding, unexplained_jumps
import trader.mmr_cli as cli
from trader.mmr_cli import _classify_jumps_against_splits


def _series(closes, start=datetime.date(2024, 3, 4)):
    """Daily bars with the given closes on consecutive dates."""
    bars, dates = [], []
    d = start
    for c in closes:
        dates.append(d)
        ts = datetime.datetime.combine(d, datetime.time()).timestamp()
        bars.append(Bar(ts=ts, open=c, high=c, low=c, close=c, volume=1000.0))
        d += datetime.timedelta(days=1)
    return bars, dates


def _jumps(bars):
    found = unexplained_jumps(bars, threshold=0.30)
    assert found, 'test series must actually contain a large jump'
    return found


class TestSplitExplainsJump:
    def test_forward_split_on_jump_date_is_reclassified(self):
        # 4:1 split: split_to=4, split_from=1, expected move -75%
        bars, dates = _series([100.0, 25.0])
        out = _classify_jumps_against_splits(
            _jumps(bars), bars, dates, [(dates[1], 4.0, 1.0)])
        assert [f.rule for f in out] == ['split_explained_jump']
        assert '4:1 split' in out[0].detail
        assert str(dates[1]) in out[0].detail

    def test_reverse_split_is_reclassified(self):
        # 1:10 reverse split: expected move +900%
        bars, dates = _series([1.0, 10.0])
        out = _classify_jumps_against_splits(
            _jumps(bars), bars, dates, [(dates[1], 1.0, 10.0)])
        assert [f.rule for f in out] == ['split_explained_jump']

    def test_split_on_non_bar_day_between_bars_still_explains(self):
        # Friday bar, Monday bar, split executed Saturday: the move from
        # Friday's close to Monday's close carries it.
        friday = datetime.date(2024, 3, 1)
        monday = datetime.date(2024, 3, 4)
        bars, _ = _series([100.0, 25.0])
        out = _classify_jumps_against_splits(
            _jumps(bars), bars, [friday, monday],
            [(datetime.date(2024, 3, 2), 4.0, 1.0)])
        assert [f.rule for f in out] == ['split_explained_jump']

    def test_refresh_seam_days_before_execution_still_explains(self):
        # The CRWD shape: incremental refresh puts the discontinuity at the
        # last download BEFORE the split, so the jump bar precedes the
        # execution date. Observed live: seam 2026-06-28, execution 2026-07-02.
        bars, dates = _series([100.0, 25.0])
        exec_date = dates[1] + datetime.timedelta(days=4)
        out = _classify_jumps_against_splits(
            _jumps(bars), bars, dates, [(exec_date, 4.0, 1.0)])
        assert [f.rule for f in out] == ['split_explained_jump']


class TestJumpStaysUnexplained:
    def test_no_split_keeps_large_jump(self):
        bars, dates = _series([100.0, 25.0])
        out = _classify_jumps_against_splits(_jumps(bars), bars, dates, [])
        assert [f.rule for f in out] == ['large_jump']

    def test_wrong_direction_keeps_large_jump(self):
        # A 4:1 split predicts -75%; the price went UP 75%.
        bars, dates = _series([100.0, 175.0])
        out = _classify_jumps_against_splits(
            _jumps(bars), bars, dates, [(dates[1], 4.0, 1.0)])
        assert [f.rule for f in out] == ['large_jump']

    def test_split_outside_window_keeps_large_jump(self):
        bars, dates = _series([100.0, 100.0, 25.0, 25.0])
        splits = [(dates[1], 4.0, 1.0),                              # at the previous bar, not after it
                  (dates[2] + datetime.timedelta(days=8), 4.0, 1.0)]  # beyond the 7-day seam slack
        out = _classify_jumps_against_splits(
            _jumps(bars), bars, dates, splits)
        assert [f.rule for f in out] == ['large_jump']

    def test_wrong_magnitude_keeps_large_jump(self):
        # -90% is far outside a 2:1 split's -50% even with tolerance.
        bars, dates = _series([100.0, 10.0])
        out = _classify_jumps_against_splits(
            _jumps(bars), bars, dates, [(dates[1], 2.0, 1.0)])
        assert [f.rule for f in out] == ['large_jump']


class TestBadReferenceData:
    """A nonsense split row must be skipped, not raised on — deal's
    precondition on `explained_by_split` raises for non-positive ratios, so
    reaching it with one would take the whole audit down on one bad row."""

    @pytest.mark.parametrize('to,frm', [
        (0.0, 1.0), (4.0, 0.0), (-4.0, 1.0),
        (float('nan'), 1.0), (4.0, float('inf'))])
    def test_nonsense_ratio_is_skipped_silently(self, to, frm):
        bars, dates = _series([100.0, 25.0])
        out = _classify_jumps_against_splits(
            _jumps(bars), bars, dates, [(dates[1], to, frm)])
        assert [f.rule for f in out] == ['large_jump']

    def test_bad_row_does_not_mask_a_good_one(self):
        bars, dates = _series([100.0, 25.0])
        splits = [(dates[1], 0.0, 1.0), (dates[1], 4.0, 1.0)]
        out = _classify_jumps_against_splits(_jumps(bars), bars, dates, splits)
        assert [f.rule for f in out] == ['split_explained_jump']


class TestPassThrough:
    def test_other_findings_untouched(self):
        bars, dates = _series([100.0, 25.0])
        other = Finding('empty_bar', 'warn', 0, 'placeholder')
        out = _classify_jumps_against_splits(
            [other] + _jumps(bars), bars, dates, [(dates[1], 4.0, 1.0)])
        assert out[0] == other
        assert out[1].rule == 'split_explained_jump'

    def test_indexless_finding_untouched(self):
        f = Finding('large_jump', 'warn', None, 'no index')
        bars, dates = _series([100.0, 25.0])
        out = _classify_jumps_against_splits(
            [f], bars, dates, [(dates[1], 4.0, 1.0)])
        assert out == [f]


# --------------------------------------------------------------------------
# 2026-11-14: the gate was permanently red, for weeks, with nothing wrong
# --------------------------------------------------------------------------

def _audit(tmp_path, monkeypatch, capsys, frames, baseline, **how):
    """Run the real handler on a temp store; return (document, exit_code)."""
    import json as _json

    out, code = _run_audit(tmp_path, monkeypatch, capsys, frames, baseline, **how)
    return _json.loads(out), code            # json.loads fails on more than one document


def _run_audit(tmp_path, monkeypatch, capsys, frames, baseline, catalogue=None, json_mode=True,
               splits=False):
    """Run the real handler on a temp store; return (what it printed, exit_code).

    ``catalogue(accessor)`` writes the universes itself; without it one
    universe 'us' holds an ordinary row per stored series. ``splits`` gives
    the store the split table a store the nightly jobs run on has, so the run
    has no failing note of its own about that table missing: empty for True,
    else with these (ticker, conid, execution_date, split_to, split_from) rows."""
    import argparse
    import json as _json
    import sys as _sys
    from types import SimpleNamespace

    from test_data_status_freshness import _definition
    from trader.container import Container
    from trader.data.duckdb_store import DuckDBDataStore
    from trader.data.universe import Universe, UniverseAccessor

    history, main = str(tmp_path / 'history.duckdb'), str(tmp_path / 'main.duckdb')
    store = DuckDBDataStore(history)
    for key, frame in frames.items():
        store.write(key, frame)
    if splits:
        import duckdb
        con = duckdb.connect(history)
        con.execute('CREATE TABLE corporate_splits (ticker VARCHAR, conid VARCHAR, execution_date DATE, '
                    'split_to DOUBLE, split_from DOUBLE, fetched_at TIMESTAMPTZ)')
        for row in () if splits is True else splits:
            con.execute('INSERT INTO corporate_splits VALUES (?, ?, ?, ?, ?, now())', list(row))
        con.close()
    accessor = UniverseAccessor(main, 'Universes')
    if catalogue is None:
        accessor.update(Universe('us', [_definition(int(key), f'S{key}') for key in frames]))
    else:
        catalogue(accessor)
    monkeypatch.setattr(Container, 'instance', classmethod(
        lambda cls: SimpleNamespace(config=lambda: {
            'duckdb_path': main, 'history_duckdb_path': history,
            'universe_library': 'Universes'})))
    recorded = tmp_path / 'baseline.json'
    recorded.write_text(_json.dumps({'counts': baseline}))
    monkeypatch.setattr(cli, 'DATA_QUALITY_BASELINE', recorded)
    monkeypatch.setattr(cli, '_json_mode', json_mode)
    monkeypatch.setattr(_sys, 'argv', ['mmr', 'data', 'audit'])
    capsys.readouterr()
    code = 0
    try:
        cli._handle_data_audit(argparse.Namespace(bar_size=None, update_baseline=False, limit_symbols=0))
    except SystemExit as stop:
        code = int(stop.code or 0)
    return capsys.readouterr().out, code


def _daily(days, empty=()):
    import pandas as pd
    index = pd.DatetimeIndex([pd.Timestamp(day, tz='America/New_York') for day in days])
    frame = pd.DataFrame({'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': 10.5, 'volume': 1000.0,
                          'bar_size': '1 day'}, index=index)
    for day in empty:
        frame.loc[pd.Timestamp(day, tz='America/New_York'), ['open', 'high', 'low', 'close', 'volume']] = float('nan')
    return frame


class TestClosedDayMarkers:
    def test_a_weekend_marker_is_not_a_finding(self, tmp_path, monkeypatch, capsys):
        """One no-data marker is written for every weekend and holiday of every
        IB-sourced series. Counted as `empty_bar` the total grew every week by
        construction, so the gate could never pass its recorded baseline."""
        frame = _daily(['2026-11-05', '2026-11-06', '2026-11-07', '2026-11-08', '2026-11-09'],
                       empty=['2026-11-07', '2026-11-08'])          # Saturday, Sunday
        document, code = _audit(tmp_path, monkeypatch, capsys, {'1': frame}, baseline={})
        assert code == 0 and document['success'] is True
        assert document['data']['counts'] == {}
        assert document['data']['info'] == {'1 day|closed_day_marker': 2}

    def test_the_markers_of_an_instrument_in_no_universe_are_not_judged_and_that_is_said(self, tmp_path, monkeypatch, capsys):
        """Three Sydney shares taken out of their universe: their Saturdays, stored at 13:00
        UTC of the Friday, were 76 missing sessions, and the nightly job failed (2026-12-23)."""
        import pandas as pd
        from test_data_status_freshness import _definition
        from trader.data.universe import Universe
        frame = _daily(['2026-11-05', '2026-11-06', '2026-11-09'], empty=['2026-11-06'])
        sydney = frame.set_axis(pd.DatetimeIndex(['2026-11-06', '2026-11-07', '2026-11-09'], tz='Australia/Sydney'))
        document, code = _audit(tmp_path, monkeypatch, capsys, {'1': frame, '7002': sydney}, baseline={}, splits=True,
                                catalogue=lambda accessor: accessor.update(Universe('us', [_definition(1, 'S1')])))
        assert document['data']['counts'] == {'1 day|empty_bar': 1}          # the listed one's Friday still is
        (advisory,) = document['data']['advisories']
        assert '1 stored series belong to no instrument in a universe (7002)' in advisory
        assert '1 no-data markers cannot be told from missing sessions' in advisory
        (tmp_path / 'b').mkdir()
        alone, code = _audit(tmp_path / 'b', monkeypatch, capsys, {'7002': sydney}, baseline={}, splits=True,
                             catalogue=lambda accessor: accessor.update(Universe('us', [_definition(1, 'S1')])))
        assert code == 0 and alone['success'] is True and alone['data']['advisories']

    def test_an_empty_bar_on_a_session_day_is_still_a_finding(self, tmp_path, monkeypatch, capsys):
        frame = _daily(['2026-11-05', '2026-11-06', '2026-11-09'], empty=['2026-11-06'])   # a Friday
        document, code = _audit(tmp_path, monkeypatch, capsys, {'1': frame}, baseline={})
        assert code == 1 and document['success'] is False
        assert document['data']['counts'] == {'1 day|empty_bar': 1}
        assert document['data']['regressions'] == {'1 day|empty_bar': [1, 0]}
        (example,) = document['data']['recent']['1 day|empty_bar']
        assert example['series'] == 'S1 (1)' and example['date'].startswith('2026-11-06')

    def test_within_the_recorded_baseline_passes(self, tmp_path, monkeypatch, capsys):
        frame = _daily(['2026-11-05', '2026-11-06', '2026-11-09'], empty=['2026-11-06'])
        document, code = _audit(tmp_path, monkeypatch, capsys, {'1': frame},
                                baseline={'1 day|empty_bar': 1})
        assert code == 0 and document['data']['regressions'] == {}


class TestStoreUsageAdvisory:
    """The history database grew to 28.6 GiB for 5 GB of content and no check
    said so. The nightly audit now reports dead space — as advice, never as a
    finding: a red gate nobody can clear by fixing data gets switched off."""

    def test_the_audit_reports_dead_space_without_failing(self, tmp_path, monkeypatch, capsys):
        import duckdb

        document, code = _audit(tmp_path, monkeypatch, capsys,
                                {'101': _daily(['2026-11-09', '2026-11-10'])}, baseline={})
        assert code == 0 and document['success'] is True
        store = document['data']['store']
        assert store['db'] == 'history.duckdb' and store['live_rows'] == 2
        assert store['worth_compacting'] is False and store['legacy_indexes'] == []

        con = duckdb.connect(str(tmp_path / 'history.duckdb'))
        con.execute('CREATE INDEX idx_tick_data_symbol_date ON tick_data(symbol, date)')
        con.close()
        document, code = _audit(tmp_path, monkeypatch, capsys,
                                {'101': _daily(['2026-11-09', '2026-11-10'])}, baseline={})
        store = document['data']['store']
        assert code == 0 and document['success'] is True               # advice, not a finding
        assert store['worth_compacting'] is True and 'idx_tick_data_symbol_date' in store['reason']

    def test_an_unreadable_store_report_never_breaks_the_audit(self, tmp_path, monkeypatch, capsys):
        from trader.data import db_compact

        def broken(path):
            raise RuntimeError('storage report unavailable')

        monkeypatch.setattr(db_compact, 'database_usage', broken)
        document, code = _audit(tmp_path, monkeypatch, capsys,
                                {'101': _daily(['2026-11-09', '2026-11-10'])}, baseline={})
        assert code == 0 and document['success'] is True
        assert document['data']['store'] == {
            'error': 'RuntimeError: storage report unavailable', 'worth_compacting': False}


# --------------------------------------------------------------------------
# BUG-372: one catalogue row with no readable conId lost the rest of the catalogue
# --------------------------------------------------------------------------
#
# The audit reads the catalogue to learn which days each series' venue was
# closed. That read was ONE loop inside ONE guard: `int(sd.conId)` on a row
# whose conId is blank or not a number (what `universe import` stores from a
# file with no conId column) ended it. The run said "universes unreadable"
# (which sets the exit status), carried on without every instrument it had not
# reached, and counted their weekend and holiday markers as findings: a gate
# red every night for a reason that has nothing to do with the data.

WEEK = ['2026-11-05', '2026-11-06', '2026-11-07', '2026-11-08', '2026-11-09']
WEEKEND = ['2026-11-07', '2026-11-08']                      # Saturday, Sunday
UNREADABLE = 'universes unreadable'


def _row(con_id, symbol):
    """A catalogue row carrying exactly this conId, whatever it is."""
    from ib_async import Contract, ContractDetails
    from trader.data.data_access import SecurityDefinition

    return SecurityDefinition.from_contract_details(ContractDetails(contract=Contract(
        conId=con_id, exchange='SMART', primaryExchange='NYSE', secType='STK',
        symbol=symbol, currency='USD')))


def _before_in_the_same_universe(accessor):
    from trader.data.universe import Universe
    accessor.update(Universe('us', [_row('', 'ZZZ'), _row(1, 'S1')]))


def _in_the_universes_around(accessor):
    """One bad row in a universe on either side of 'us' in any listing order."""
    from trader.data.universe import Universe
    accessor.update(Universe('aaa', [_row('', 'ZZZ')]))
    accessor.update(Universe('us', [_row(1, 'S1')]))
    accessor.update(Universe('zzz', [_row('', 'ZZZ')]))


def _as_universe_import_stores_it(accessor):
    """The production writer: a file with no conId column, read before 'us'."""
    from trader.data.universe import Universe
    assert accessor.update_from_csv_str(
        'imported', 'symbol,exchange,primaryExchange,secType,currency\nZZZ,SMART,NYSE,STK,USD\n') == 1
    assert [row.conId for row in accessor.get('imported').security_definitions] == ['']
    accessor.update(Universe('us', [_row(1, 'S1')]))


def _last_in_the_same_universe(accessor):
    from trader.data.universe import Universe
    accessor.update(Universe('us', [_row(1, 'S1'), _row('', 'ZZZ')]))


# arrangement -> (the writer, the rows the advisory must name)
ARRANGEMENTS = {
    'before, same universe': (_before_in_the_same_universe, ["us: 'ZZZ' (conId '')"]),
    'before and after, other universes': (_in_the_universes_around,
                                          ["aaa: 'ZZZ' (conId '')", "zzz: 'ZZZ' (conId '')"]),
    'before, as universe import stores it': (_as_universe_import_stores_it, ["imported: 'ZZZ' (conId '')"]),
    'last, same universe': (_last_in_the_same_universe, ["us: 'ZZZ' (conId '')"]),
}


class TestACatalogueRowWithNoReadableConId:
    @pytest.mark.parametrize('arrangement', sorted(ARRANGEMENTS))
    def test_every_other_instrument_keeps_its_venue_calendar(self, tmp_path, monkeypatch, capsys, arrangement):
        """The weekend markers of instrument 1 are closed-day markers wherever
        the bad row stands. (With the bad row LAST this held before the repair:
        the rows read before it kept their calendars.)"""
        catalogue, _named = ARRANGEMENTS[arrangement]
        document, _code = _audit(tmp_path, monkeypatch, capsys, {'1': _daily(WEEK, empty=WEEKEND)},
                                 baseline={}, splits=True, catalogue=catalogue)
        assert document['data']['info'] == {'1 day|closed_day_marker': 2}
        assert document['data']['counts'] == {} and document['data']['regressions'] == {}

    @pytest.mark.parametrize('arrangement', sorted(ARRANGEMENTS))
    def test_the_row_is_named_in_one_advisory_and_the_run_does_not_fail(
            self, tmp_path, monkeypatch, capsys, arrangement):
        """One note names every row left out - universe, ticker, the conId as
        stored - as an ADVISORY: not among the failing notes, not a finding, and
        the exit status of a run over clean data is 0."""
        catalogue, named = ARRANGEMENTS[arrangement]
        monkeypatch.setattr(cli, '_exit_code', 0)
        document, code = _audit(tmp_path, monkeypatch, capsys, {'1': _daily(WEEK, empty=WEEKEND)},
                                baseline={}, splits=True, catalogue=catalogue)
        (advisory,) = document['data']['advisories']
        assert advisory.startswith(f'catalogue: {len(named)} row(s) have a conId that is not a number'), advisory
        for row in named:
            assert row in advisory, advisory
        assert 'S1' not in advisory, 'a row that was read is reported as left out'
        assert document['data']['notes'] == [], 'the advisory is among the notes that fail the run'
        assert UNREADABLE not in str(document)
        assert code == 0 and document['success'] is True and cli._exit_code == 0

    @pytest.mark.parametrize('stored', ['', None, 'n/a', float('inf'), float('nan')], ids=repr)
    def test_each_conid_that_cannot_be_read_as_a_number(self, tmp_path, monkeypatch, capsys, stored):
        """Blank, missing, text that is no number, and the two floats `int()`
        refuses: each is left out and named by what is stored, as text."""
        from trader.data.universe import Universe

        monkeypatch.setattr(cli, '_exit_code', 0)
        document, code = _audit(
            tmp_path, monkeypatch, capsys, {'1': _daily(WEEK, empty=WEEKEND)}, baseline={}, splits=True,
            catalogue=lambda accessor: accessor.update(Universe('us', [_row(stored, 'ZZZ'), _row(1, 'S1')])))
        assert document['data']['info'] == {'1 day|closed_day_marker': 2} and document['data']['counts'] == {}
        (advisory,) = document['data']['advisories']
        assert f"us: 'ZZZ' (conId {stored!r})" in advisory, advisory
        assert document['data']['notes'] == [] and code == 0 and cli._exit_code == 0

    def test_a_conid_stored_as_digit_text_still_answers_for_its_series(self, tmp_path, monkeypatch, capsys):
        """Control (held before the repair): an import WITH a conId column
        stores '1', which `int()` reads - that row is the series' instrument,
        and nothing is said about it."""
        from trader.data.universe import Universe

        monkeypatch.setattr(cli, '_exit_code', 0)
        document, code = _audit(
            tmp_path, monkeypatch, capsys, {'1': _daily(WEEK, empty=WEEKEND)}, baseline={}, splits=True,
            catalogue=lambda accessor: accessor.update(Universe('us', [_row('1', 'S1')])))
        assert document['data']['info'] == {'1 day|closed_day_marker': 2} and document['data']['counts'] == {}
        assert document['data']['notes'] == [] and document['data'].get('advisories', []) == []
        assert code == 0 and cli._exit_code == 0

    def test_the_row_left_out_answers_for_no_series(self, tmp_path, monkeypatch, capsys):
        """Control (held before the repair): the audit finds a series'
        instrument by its conId, so a row without a readable one answers for no
        series - not for one stored under the text of its conId, and not for
        one stored under its ticker. Their markers stay findings and their
        label stays the bare key."""
        from trader.data.universe import Universe

        frames = {'ZZZ': _daily(WEEK, empty=WEEKEND), 'YYY': _daily(WEEK, empty=WEEKEND)}
        document, code = _audit(
            tmp_path, monkeypatch, capsys, frames, baseline={}, splits=True,
            catalogue=lambda accessor: accessor.update(Universe('us', [_row('ZZZ', 'XXX'), _row('', 'YYY')])))
        assert document['data']['counts'] == {'1 day|empty_bar': 4, '1 day|ticker_keyed_series': 2}
        assert document['data']['info'] == {}
        assert {example['series'] for example in document['data']['recent']['1 day|empty_bar']} == {'ZZZ', 'YYY'}
        assert code == 1 and document['success'] is False

    def test_more_rows_than_the_note_names_are_counted(self, tmp_path, monkeypatch, capsys):
        from trader.data.universe import Universe

        rows = [_row('', f'Z{index:02d}') for index in range(13)] + [_row(1, 'S1')]
        document, code = _audit(tmp_path, monkeypatch, capsys, {'1': _daily(WEEK, empty=WEEKEND)}, baseline={}, splits=True,
                                catalogue=lambda accessor: accessor.update(Universe('us', rows)))
        (advisory,) = document['data']['advisories']
        assert advisory.startswith('catalogue: 13 row(s) have a conId that is not a number'), advisory
        assert "us: 'Z09' (conId '')" in advisory and 'Z10' not in advisory and ', and 3 more' in advisory
        assert document['data']['info'] == {'1 day|closed_day_marker': 2} and code == 0

    def test_for_people_the_advisory_is_printed_once_and_is_not_a_failure_line(
            self, tmp_path, monkeypatch, capsys):
        """Without --json: said once, in words, and not in red (a red line sets
        the exit status); the closed-day markers are reported as expected."""
        monkeypatch.setattr(cli, '_exit_code', 0)
        out, code = _run_audit(tmp_path, monkeypatch, capsys, {'1': _daily(WEEK, empty=WEEKEND)}, baseline={}, splits=True,
                               catalogue=_before_in_the_same_universe, json_mode=False)
        said = ' '.join(out.split())
        assert said.count('have a conId that is not a number') == 1, said
        assert "catalogue: 1 row(s) have a conId that is not a number" in said and "us: 'ZZZ' (conId '')" in said
        assert '1 day|closed_day_marker: 2' in said and UNREADABLE not in said
        assert code == 0 and cli._exit_code == 0

    def test_a_catalogue_that_cannot_be_opened_still_fails_the_run(self, tmp_path, monkeypatch, capsys):
        """Control (held before the repair): this is not a row left out. The
        run says the universes are unreadable among its failing notes, exits
        non-zero, and - having no calendar - counts the markers as findings."""
        from trader.data.universe import UniverseAccessor

        def locked(self):
            raise RuntimeError('catalogue locked')

        monkeypatch.setattr(UniverseAccessor, 'get_all', locked)
        monkeypatch.setattr(cli, '_exit_code', 0)
        document, code = _audit(tmp_path, monkeypatch, capsys, {'1': _daily(WEEK, empty=WEEKEND)}, baseline={}, splits=True)
        assert document['data']['notes'] == [
            'universes unreadable (catalogue locked); closed-day markers cannot be told '
            'from missing sessions on this run']
        assert document['data'].get('advisories', []) == []
        assert document['data']['counts'] == {'1 day|empty_bar': 2} and document['data']['info'] == {}
        assert code == 1 and cli._exit_code == 1

    def test_a_row_that_is_no_definition_at_all_still_fails_the_run(self, tmp_path, monkeypatch, capsys):
        """Control (held before the repair): only the conversion of a row's
        conId is guarded. A catalogue whose content is not rows of definitions
        is still 'universes unreadable', never an advisory."""
        from types import SimpleNamespace
        from trader.data.universe import UniverseAccessor

        monkeypatch.setattr(UniverseAccessor, 'get_all', lambda self: [
            SimpleNamespace(name='us', security_definitions=[object(), _row(1, 'S1')])])
        monkeypatch.setattr(cli, '_exit_code', 0)
        document, _code = _audit(tmp_path, monkeypatch, capsys, {'1': _daily(WEEK, empty=WEEKEND)}, baseline={}, splits=True)
        (note,) = document['data']['notes']
        assert note.startswith(UNREADABLE) and document['data'].get('advisories', []) == []
        assert cli._exit_code == 1


# --------------------------------------------------------------------------
# 2026-12-22: an intraday history that is on two bases was never reported
# --------------------------------------------------------------------------

def _minutes(sessions, tz='America/New_York', markers=()):
    """1-minute bars: ``sessions`` maps the first minute of a session to its
    closes; ``markers`` are days with one all-empty row at venue midnight."""
    import pandas as pd
    stamps, closes = [], []
    for start, session in sessions.items():
        first = pd.Timestamp(start, tz=tz)
        stamps += [first + pd.Timedelta(minutes=n) for n in range(len(session))]
        closes += session
    for day in markers:
        stamps.append(pd.Timestamp(day, tz=tz))
        closes.append(float('nan'))
    close = pd.Series(closes, index=pd.DatetimeIndex(stamps), dtype=float).sort_index()
    return pd.DataFrame({'open': close, 'high': close, 'low': close, 'close': close,
                         'volume': close * 0 + 1000.0, 'bar_size': '1 min'})


def _asx_listing(accessor):
    from dataclasses import replace
    from trader.data.universe import Universe
    accessor.update(Universe('asx', [replace(_row(7, 'S7'), exchange='ASX', primaryExchange='ASX',
                                             currency='AUD')]))


class TestIntradaySeriesOnTwoBases:
    """The strategy runtime's own priming writes are not checked for a change
    of basis, and what is written about them says that this audit reports one.
    It looked at daily series only (DATA-5)."""

    # Friday's close to Monday's open, with the weekend's two markers between.
    SPLIT = {'2026-11-06 15:58': [100.0, 101.0], '2026-11-09 09:30': [25.0, 25.2]}
    WEEKEND = ('2026-11-07', '2026-11-08')

    def test_a_split_between_two_sessions_is_reported_as_the_split(self, tmp_path, monkeypatch, capsys):
        document, code = _audit(tmp_path, monkeypatch, capsys, {'1': _minutes(self.SPLIT, markers=self.WEEKEND)},
                                baseline={}, splits=[('S1', '1', datetime.date(2026, 11, 9), 4.0, 1.0)])
        assert document['data']['counts'] == {'1 min|split_explained_jump': 1}
        assert code == 1 and document['success'] is False
        (example,) = document['data']['recent']['1 min|split_explained_jump']
        assert example['series'] == 'S1 (1)'
        assert example['date'] == '2026-11-09T09:30:00-05:00'
        assert '(101 -> 25)' in example['detail'] and '4:1 split on 2026-11-09' in example['detail']

    def test_a_move_no_split_explains_is_a_large_jump(self, tmp_path, monkeypatch, capsys):
        document, code = _audit(tmp_path, monkeypatch, capsys, {'1': _minutes(self.SPLIT, markers=self.WEEKEND)},
                                baseline={}, splits=True)
        assert document['data']['counts'] == {'1 min|large_jump': 1} and code == 1

    def test_a_move_inside_one_session_is_not_a_change_of_basis(self, tmp_path, monkeypatch, capsys):
        """One print far from its neighbours, or a halt that reopens lower, is
        what a session holds; a fetch does not start in the middle of one."""
        frame = _minutes({'2026-11-06 10:00': [100.0, 60.0, 100.0], '2026-11-09 09:30': [101.0]})
        document, code = _audit(tmp_path, monkeypatch, capsys, {'1': frame}, baseline={}, splits=True)
        assert document['data']['counts'] == {} and code == 0

    def test_the_session_is_the_venues_day_and_not_utcs(self, tmp_path, monkeypatch, capsys):
        """Sydney's 11:00 is midnight UTC in summer: a move there is inside one
        session, and the next session starts at 10:00."""
        inside = _minutes({'2026-11-05 10:59': [40.0, 20.0]}, tz='Australia/Sydney')
        document, code = _audit(tmp_path, monkeypatch, capsys, {'7': inside}, baseline={},
                                catalogue=_asx_listing, splits=True)
        assert document['data']['counts'] == {} and code == 0

    def test_a_split_on_sydneys_date_is_matched_on_sydneys_date(self, tmp_path, monkeypatch, capsys):
        """10:00 on the 6th in Sydney is still the 5th in UTC."""
        between = _minutes({'2026-11-05 15:58': [40.0, 40.0], '2026-11-06 10:00': [20.0]}, tz='Australia/Sydney')
        document, _ = _audit(tmp_path, monkeypatch, capsys, {'7': between}, baseline={},
                             catalogue=_asx_listing, splits=[('S7', '7', datetime.date(2026, 11, 6), 2.0, 1.0)])
        assert document['data']['counts'] == {'1 min|split_explained_jump': 1}


@pytest.mark.parametrize('jump, code', [(None, 0), (20, 1), (0.25, 1), (0.5, 1), (2 / 3, 1), (1.5, 1), (0.4, 1), (0.58, 0), (1.4, 0)])
def test_a_store_without_the_split_table_fails_only_when_a_jump_wants_it(tmp_path, monkeypatch, capsys, jump, code):
    """A new install has no `corporate_splits` and, at first, no jump either: its nightly audit
    failed all the same, for a table nothing needed. A jump of the size of a split is still said and
    still fails, also when the count is an accepted one. One of another size is a price that moved: two
    of those in ninety days of fifteen shares, and the audit had failed the next morning (2026-12-25)."""
    days = ['2026-11-02', '2026-11-03', '2026-11-04', '2026-11-05']
    frame = _daily(days)
    if jump:
        frame.loc[frame.index[2]:, ['open', 'high', 'low', 'close']] *= jump
    monkeypatch.setattr(cli, '_exit_code', 0)
    document, _ = _audit(tmp_path, monkeypatch, capsys, {'101': frame}, {'1 day|large_jump': 5})
    data = document['data']
    assert document['success'] is not bool(code)
    assert cli._exit_code == code           # what the process ends with; the jump itself is an accepted one
    assert any('corporate_splits' in note and 'S101' in note and '2026-11-04' in note for note in data['notes']) is bool(code)
    assert any('corporate_splits' in advisory for advisory in data['advisories']) is not bool(code)


def test_a_split_over_a_weekend_is_seen_across_the_empty_days(tmp_path, monkeypatch, capsys):
    """IB's daily series have a row without data for every Saturday and Sunday: the Monday was compared with the empty
    Sunday, and a split that is executed on a Monday, as most are, was never looked at (the critic, 144)."""
    frame = _daily(['2026-11-05', '2026-11-06', '2026-11-07', '2026-11-08', '2026-11-09'], empty=['2026-11-07', '2026-11-08'])
    frame.loc[frame.index[4]:, ['open', 'high', 'low', 'close']] /= 2
    monkeypatch.setattr(cli, '_exit_code', 0)
    document, _ = _audit(tmp_path, monkeypatch, capsys, {'101': frame}, {'1 day|large_jump': 5}, splits=[('S101', '101', datetime.date(2026, 11, 9), 2.0, 1.0)])
    assert document['data']['counts'] == {'1 day|split_explained_jump': 1}
