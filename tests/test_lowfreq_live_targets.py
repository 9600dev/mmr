"""``targets`` on a temporary research DB (C02 criteria 2 + 3, fake data):
D08 document validity, staleness refusals, hold-day refusal, and parity with
what ``engine.run_window`` (the real ``Backtester.run_panel`` path) issued."""
from __future__ import annotations

import contextlib
import datetime as dt
import json
import sys
from pathlib import Path

import pandas as pd
import pytest

import importlib.util  # noqa: E402

_REPO = Path(__file__).resolve().parents[1]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))


def _load_research_conftest():
    # An installed top-level `tests` package shadows the namespace import, so load by path.
    spec = importlib.util.spec_from_file_location('lowfreq_research_conftest', _REPO / 'tests' / 'research' / 'conftest.py')
    mod = importlib.util.module_from_spec(spec)
    sys.modules['lowfreq_research_conftest'] = mod
    spec.loader.exec_module(mod)
    return mod


_rc = _load_research_conftest()
research_env = _rc.research_env          # fixture re-export
write_family = _rc.write_family
from trader.lowfreq_live import targets as T
from trader.research.lowfreq import engine, loaders, registry
from trader.research.lowfreq.costs import base_costs

CANDIDATE = {'id': 'tiny_s2p', 'role': 'candidate', 'hypothesis': 'h', 'rationale': 'r',
             'strategy': {'module': 'tests/lowfreq_live_synthetic.py', 'class': 'TinySalesToPrice'},
             'params': {}, 'benchmarks': ['eq_ew_covered'], 'registered_at': '2026-09-29'}
BENCH = {'id': 'eq_ew_covered', 'role': 'benchmark', 'hypothesis': 'h', 'rationale': 'r',
         'strategy': {'module': 'trader.research.lowfreq.reference_strategies', 'class': 'EqEwCovered'},
         'params': {}, 'benchmarks': [], 'registered_at': '2026-09-29'}
AS_OF = dt.date(2017, 6, 1)      # first NYSE session of June 2017: a rebalance day; inside the fixture's bars


@pytest.fixture
def equity_family(research_env):
    write_family(research_env['root'], 'equity', [BENCH, CANDIDATE], universe='equity',
                 dev_period={'start': '2016-10-01', 'end': '2018-01-01'},
                 walk_forward={'train_days': 200, 'test_days': 100}, warmup_days=60, top_n=500)
    return research_env


def test_targets_document_is_valid_d08_and_written(equity_family, tmp_path):
    res = T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, AS_OF)
    doc = res.document
    T.validate_targets_document(doc)
    assert doc['schema'] == 'mmr.targets.v1' and doc['as_of'] == '2017-06-01' == doc['prices_as_of']
    assert doc['strategy']['module'] == 'tests/lowfreq_live_synthetic.py'
    assert len(doc['strategy']['source_sha256']) == 64
    assert 0 < sum(doc['weights'].values()) <= 1.0 + 1e-9
    assert set(doc['weights']) <= {'AAA', 'BBB', 'CCC'} and len(doc['weights']) == 2   # QUANTILE 0.67 of 3
    assert res.benchmarks['eq_ew_covered'] is None            # D05 benchmark holds below 30 covered names
    out = tmp_path / 't' / 'paper_s2p' / '2017-06-01.json'
    T.write_targets(res, path=out)
    assert json.loads(out.read_text()) == doc
    side = json.loads(T.benchmark_sidecar_path(out).read_text())
    assert side['schema'] == T.BENCHMARK_SCHEMA and side['benchmarks'] == {'eq_ew_covered': None}
    with pytest.raises(T.TargetsRefused):
        T.write_targets(res, path=out)                 # never silently overwrite a record
    assert T.list_sleeve_targets('paper_s2p', str(tmp_path / 't')) == [out]


def test_targets_refuses_hold_day_and_stale_inputs(equity_family):
    with pytest.raises(T.TargetsRefused, match='no instruction'):
        T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, dt.date(2017, 6, 2))
    # bars stored through ~2018-03-13; a decision session after that has no bar
    panel = loaders.load_equity_panel(start='2017-12-01', end='2018-03-13')
    with pytest.raises(T.TargetsRefused, match='STALE BARS'):
        T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, dt.date(2018, 4, 2), panel=panel)
    # nobody has asked for filings since that session closed
    _refreshes(equity_family, ('2018-03-01 20:59:00+00', None))
    with pytest.raises(T.TargetsRefused, match='STALE FUNDAMENTALS'):
        T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, dt.date(2018, 3, 1))
    assert T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, dt.date(2018, 3, 1),
                             max_fundamentals_lag_days=1).document['weights']
    with pytest.raises(T.TargetsRefused, match='sleeve'):
        T.compute_targets('equity', 'tiny_s2p', 'Paper-S2P', 25_000.0, AS_OF)
    with pytest.raises(registry.RegistryError):
        T.compute_targets('equity', 'nope', 'paper_s2p', 25_000.0, AS_OF)


def _refreshes(env, *runs):
    """Replace the recorded refreshes with ``runs``: (when it began, what was wrong with it or None)."""
    import duckdb
    con = duckdb.connect(str(env['main']))
    try:
        con.execute('DELETE FROM fundamentals_refreshes')
        for began, problem in runs:
            con.execute('INSERT INTO fundamentals_refreshes VALUES (?, ?, 3, 0, 0, ?)', [began, began, problem])
    finally:
        con.close()


MARCH = dt.date(2018, 3, 1)                # a rebalance day; the fixture's newest filing is 25 days older


class TestFreshFundamentals:
    """Until 2026-12-22 the test was the age of the newest stored filing: seven days. Hardly anybody files
    between Christmas and the first session of January, so a decision was refused for the calendar and not
    for the data. What matters is that both sources were asked, after the session, and could be read."""

    def _decide(self, **over):
        return T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, MARCH, **over)

    def test_a_quiet_month_is_not_a_stale_one(self, equity_family):
        _refreshes(equity_family, ('2018-03-02 04:30:00+00', None))          # 23:30 New York that evening
        res = self._decide()
        assert res.document['weights']
        assert res.diagnostics['fundamentals_asked_at'] == '2018-03-02T04:30:00+00:00'
        assert res.diagnostics['latest_fundamentals_acceptance'].startswith('2018-02-04')

    def test_a_refresh_from_before_the_session_closed_can_have_missed_a_filing(self, equity_family):
        _refreshes(equity_family, ('2018-03-01 20:59:59+00', None))          # one second before 16:00 New York
        with pytest.raises(T.TargetsRefused, match='STALE FUNDAMENTALS: .* last asked successfully at 2018-03-01 20:59'):
            self._decide()
        _refreshes(equity_family, ('2018-03-01 21:00:00+00', None))
        assert self._decide().document['weights']

    def test_sources_that_were_never_asked_are_refused(self, equity_family):
        _refreshes(equity_family)
        with pytest.raises(T.TargetsRefused, match='STALE FUNDAMENTALS: .* never asked successfully'):
            self._decide()

    def test_a_store_that_records_no_refresh_is_refused(self, equity_family):
        import duckdb
        con = duckdb.connect(str(equity_family['main']))
        con.execute('DROP TABLE fundamentals_refreshes')
        con.close()
        with pytest.raises(T.TargetsRefused, match='STALE FUNDAMENTALS: .* never asked successfully'):
            self._decide()

    def test_answers_that_could_not_be_read_do_not_count_and_the_refusal_says_what_was_wrong(self, equity_family):
        _refreshes(equity_family, ('2018-02-01 23:00:00+00', None), ('2018-03-02 04:30:00+00', '612 of 612 names unread'))
        with pytest.raises(T.TargetsRefused, match='612 of 612 names unread'):
            self._decide()

    def test_a_good_refresh_after_the_session_stands_when_a_later_one_fails(self, equity_family):
        """The next evening's retry: everything the decision may use was already asked for."""
        _refreshes(equity_family, ('2018-03-02 04:30:00+00', None), ('2018-03-03 04:30:00+00', 'an outage'))
        assert self._decide().document['weights']

    def test_an_empty_store_is_refused_however_recently_it_was_asked(self, equity_family):
        import duckdb
        panel = loaders.load_equity_panel(start='2017-12-01', end='2018-03-01')
        con = duckdb.connect(str(equity_family['main']))
        con.execute('DELETE FROM fundamentals')
        con.close()
        with pytest.raises(T.TargetsRefused, match='empty or missing'):
            self._decide(panel=panel)


def test_a_decision_written_days_later_is_the_one_its_own_session_would_have_written(equity_family):
    """The retry runs `targets --as-of <first session>` on a later evening, on a store that has moved on: later
    bars, and filings accepted after the decision session's close - one of them the same evening, one with
    revenue a thousand times larger. None of it may reach the decision or its benchmark."""
    import duckdb
    before = T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, AS_OF)
    con = duckdb.connect(str(equity_family['main']))
    later = con.execute("SELECT count(*) FROM fundamentals WHERE accepted_at >= '2017-06-01 20:00:00+00'").fetchone()[0]
    assert later > 0                                       # the fixture's store already runs on past AS_OF
    for accepted, accession in (('2017-06-01 20:00:00+00', 'at-the-close'), ('2017-06-01 23:00:00+00', 'that-evening'),
                                ('2017-06-05 12:00:00+00', 'days-later')):
        con.execute("INSERT INTO fundamentals SELECT conid, ticker, DATE '2017-04-30', ?, form_type, ? || ticker, "
                    "revenue * 1000, net_income, gross_profit, operating_income, total_assets, total_liabilities, "
                    "stockholders_equity, cash_from_operations, shares_diluted, now() FROM fundamentals "
                    "WHERE ticker = 'AAA' AND period_end = DATE '2016-03-31'", [accepted, accession])
    con.close()
    with_later_filings = T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, AS_OF)
    con = duckdb.connect(str(equity_family['main']))
    con.execute("DELETE FROM fundamentals WHERE accepted_at >= '2017-06-01 20:00:00+00'")
    con.close()
    con = duckdb.connect(str(equity_family['hist']))
    con.execute("DELETE FROM pit_daily_bars WHERE day > '2017-06-01'")
    con.close()
    that_evening = T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, AS_OF)
    for res in (with_later_filings, that_evening):
        assert res.document['weights'] == before.document['weights']
        assert res.document['as_of'] == res.document['prices_as_of'] == '2017-06-01'
        assert res.benchmarks == before.benchmarks


def test_validate_targets_document_rules():
    good = {'schema': 'mmr.targets.v1', 'sleeve': 'paper_s2p', 'as_of': '2026-09-01',
            'generated_at': '2026-09-01T21:00:00+00:00',
            'strategy': {'family': 'equity', 'id': 'x', 'module': 'm', 'class': 'C', 'params': {}, 'source_sha256': 'a' * 64},
            'capital_usd': 1000.0, 'prices_as_of': '2026-09-01', 'weights': {'AAA': 0.5, 'BBB': 0.5}, 'notes': ''}
    T.validate_targets_document(good)
    for bad in ({'weights': {'AAA': 0.6, 'BBB': 0.5}}, {'weights': {'AAA': 0.0}}, {'weights': {'aaa': 0.5}},
                {'sleeve': 'Bad Sleeve'}, {'capital_usd': 0}, {'schema': 'v0'}, {'generated_at': '2026-09-01T21:00:00'},
                {'strategy': dict(good['strategy'], source_sha256='xyz')}):
        with pytest.raises(ValueError):
            T.validate_targets_document(dict(good, **bad))


@contextlib.contextmanager
def recording(cid: str):
    """Wrap engine.make_strategy so the EXECUTING instance's on_panel
    instructions are recorded per decision session (positive weights only),
    and RESTORE the real function on exit - the patch must not be active when
    `targets` runs, or the comparison would be targets against targets."""
    real = engine.make_strategy
    recorded: dict = {}

    def wrapped(entry, cell, panel, coverage=None):
        inst = real(entry, cell, panel, coverage)
        if entry['id'] == cid:
            orig = inst.on_panel

            def on_panel(panel_, state, i):
                w = orig(panel_, state, i)
                if w is not None:
                    recorded[pd.Timestamp(panel_.index[i]).date()] = {k: float(v) for k, v in w.items() if v > 0}
                return w
            inst.on_panel = on_panel
        return inst
    engine.make_strategy = wrapped
    try:
        yield recorded
    finally:
        engine.make_strategy = real


def test_parity_with_run_panel_on_fake_db(equity_family):
    fam = registry.load_family('equity')
    entry = fam.get('tiny_s2p')
    panel = loaders.load_equity_panel(start='2017-02-01', end='2017-09-15')
    real = engine.make_strategy
    with recording('tiny_s2p') as rec:
        engine.run_window(entry, {}, panel, dt.date(2017, 2, 1), dt.date(2017, 4, 1), dt.date(2017, 9, 15),
                          base_costs('equity'))
    issued = {d: dict(w) for d, w in rec.items()}          # snapshot of what run_panel consumed
    assert engine.make_strategy is real                     # targets runs UNPATCHED
    dates = [d for d in sorted(issued) if d >= dt.date(2017, 4, 1)]
    assert len(dates) >= 3
    for d in dates[:3]:
        sub = panel.sliced(pd.Timestamp('2017-02-01'), pd.Timestamp(d) + pd.Timedelta(days=1))
        res = T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 10_000.0, d, panel=sub)
        assert res.document['weights'] == pytest.approx(issued[d]), d
    assert {d: dict(w) for d, w in rec.items()} == issued    # nothing was recorded during targets


def test_written_weights_of_69_equal_names_load_through_the_rebalancer_reader(tmp_path):
    """Cross-component contract (D08): ``trader.rebalance.targets.load_targets`` parses weights with
    ``parse_float=Decimal`` and sums them EXACTLY as written. 69 x repr(1/69) sums to
    1.000000000000000014 as decimals, and the first end-to-end run was refused on it; the writer now
    floors each weight to 1e-10 so the written sum can never exceed 1.0."""
    from decimal import Decimal
    from trader.rebalance.targets import TargetsError, load_targets
    raw = {f'T{i:02d}': 1 / 69 for i in range(69)}
    assert sum(Decimal(repr(w)) for w in raw.values()) > 1               # what the reader saw
    w = T.written_weights(raw)
    assert len(w) == 69 and T.written_weight_sum(w) <= 1
    assert all(0 <= raw[k] - w[k] < 1e-10 for k in raw)                  # floored, never raised
    good = {'schema': 'mmr.targets.v1', 'sleeve': 'paper_s2p', 'as_of': '2026-09-01',
            'generated_at': '2026-09-01T21:00:00+00:00',
            'strategy': {'family': 'equity', 'id': 'x', 'module': 'm', 'class': 'C', 'params': {}, 'source_sha256': 'a' * 64},
            'capital_usd': 100_000.0, 'prices_as_of': '2026-09-01', 'weights': w, 'notes': ''}
    T.validate_targets_document(good)
    path = tmp_path / '2026-09-01.json'
    path.write_text(json.dumps(good, indent=2) + '\n')
    loaded = load_targets(path)                                          # the reader accepts the file as written
    assert set(loaded.weights) == set(w) and float(sum(loaded.weights.values())) == pytest.approx(1.0)
    # the unquantised weights are refused by BOTH sides, for the same reason
    with pytest.raises(ValueError, match='as written'):
        T.validate_targets_document(dict(good, weights=raw))
    bad = tmp_path / 'bad.json'
    bad.write_text(json.dumps(dict(good, weights=raw)) + '\n')
    with pytest.raises(TargetsError, match='> 1.0'):
        load_targets(bad)
