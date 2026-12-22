"""Targeted tests for behavioural mutants that survived the 2026-09-29 mutation pass over
trader/lowfreq_live/targets.py (the D08 writer). Each test names the mutant(s) it kills; the ledger
is docs/MUTATION_REBALANCE.md. The research-DB fixture is the one tests/test_lowfreq_live_targets.py uses."""
from __future__ import annotations

import datetime as dt
import importlib.util
import json
import sys
from pathlib import Path

import pandas as pd
import pytest

_REPO = Path(__file__).resolve().parents[1]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))


def _load_research_conftest():
    spec = importlib.util.spec_from_file_location('lowfreq_research_conftest_kills', _REPO / 'tests' / 'research' / 'conftest.py')
    mod = importlib.util.module_from_spec(spec)
    sys.modules['lowfreq_research_conftest_kills'] = mod
    spec.loader.exec_module(mod)
    return mod


_rc = _load_research_conftest()
research_env = _rc.research_env          # fixture re-export
write_family = _rc.write_family
from trader.lowfreq_live import targets as T
from trader.research.lowfreq import loaders, registry

CANDIDATE = {'id': 'tiny_s2p', 'role': 'candidate', 'hypothesis': 'h', 'rationale': 'r',
             'strategy': {'module': 'tests/lowfreq_live_synthetic.py', 'class': 'TinySalesToPrice'},
             'params': {}, 'benchmarks': ['eq_ew_covered'], 'registered_at': '2026-09-29'}
BENCH = {'id': 'eq_ew_covered', 'role': 'benchmark', 'hypothesis': 'h', 'rationale': 'r',
         'strategy': {'module': 'trader.research.lowfreq.reference_strategies', 'class': 'EqEwCovered'},
         'params': {}, 'benchmarks': [], 'registered_at': '2026-09-29'}
AS_OF = dt.date(2017, 6, 1)


@pytest.fixture
def equity_family(research_env):
    write_family(research_env['root'], 'equity', [BENCH, CANDIDATE], universe='equity',
                 dev_period={'start': '2016-10-01', 'end': '2018-01-01'},
                 walk_forward={'train_days': 200, 'test_days': 100}, warmup_days=60, top_n=500)
    return research_env


GOOD = {'schema': 'mmr.targets.v1', 'sleeve': 'paper_s2p', 'as_of': '2026-09-01',
        'generated_at': '2026-09-01T21:00:00+00:00',
        'strategy': {'family': 'equity', 'id': 'x', 'module': 'm', 'class': 'C', 'params': {}, 'source_sha256': 'a' * 64},
        'capital_usd': 1000.0, 'prices_as_of': '2026-09-01', 'weights': {'AAA': 0.5, 'BBB': 0.5}, 'notes': ''}


# ============================================================ pure: validate_targets_document

@pytest.mark.parametrize('bad, why', [
    ({'generated_at': pd.Timestamp('2026-09-01T21:00:00Z')}, 'generated_at'),       # _36: a non-string, even tz-aware, is refused
    ({'strategy': dict(GOOD['strategy'], family='')}, 'strategy.family'),           # _61: empty string
    ({'capital_usd': True}, 'capital_usd'),                                         # _87: bool is not a number
    ({'weights': {}}, 'weights'),                                                   # _98: empty mapping
    ({'weights': {'AAA': True}}, 'weight for AAA'),                                 # _115: bool weight
    ({'weights': {'AAA': 1.5}}, r'weight for AAA must be in \(0, 1\]'),             # _122: refused per-weight, not by the sum
])
def test_document_rules_refuse_the_edge_cases(bad, why):
    with pytest.raises(ValueError, match=why):
        T.validate_targets_document(dict(GOOD, **bad))


# BUG-399. SLEEVE_RE ended in `$` and is applied with `match`, which in Python also matches just before
# a trailing newline: the writer could produce a file for the sleeve "paper_s2p\n", which the rebalancer's
# loader (same pattern shape) accepted as a sleeve of its own. Anchored at the true end of the text.
@pytest.mark.parametrize('sleeve', ['paper_s2p', 'x', '9_'])
def test_the_document_check_and_the_writer_refuse_a_sleeve_name_that_ends_in_a_newline(tmp_path, sleeve):
    T.validate_targets_document(dict(GOOD, sleeve=sleeve))                          # the name itself: accepted
    for ended in (sleeve + '\n', sleeve + '\n\n', sleeve + '\r\n'):
        with pytest.raises(ValueError, match=r"sleeve '.*' must match"):
            T.validate_targets_document(dict(GOOD, sleeve=ended))
        with pytest.raises(ValueError, match=r"sleeve '.*' must match"):
            T.write_targets(T.TargetsResult(document=dict(GOOD, sleeve=ended), benchmarks={}),
                            targets_dir=str(tmp_path))
    assert list(tmp_path.iterdir()) == []                                           # and nothing was written


def test_compute_targets_refuses_a_sleeve_name_that_ends_in_a_newline(equity_family):
    with pytest.raises(T.TargetsRefused) as exc:
        T.compute_targets('equity', 'tiny_s2p', 'paper_s2p\n', 25_000.0, AS_OF)
    assert str(exc.value).startswith("sleeve 'paper_s2p\\n' must match ") and str(exc.value).endswith(' (D08)')
    assert T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, AS_OF).document['sleeve'] == 'paper_s2p'


def test_fractional_capital_is_a_valid_document():                                  # _91
    T.validate_targets_document(dict(GOOD, capital_usd=0.5))


def test_positive_drops_zero_weights():                                             # _positive_5
    assert T._positive({'A': 0.0, 'B': 0.5, 'C': -0.1}) == {'B': 0.5}


# ============================================================ pure: write_targets / list_sleeve_targets

def _result(**over) -> T.TargetsResult:
    doc = dict(GOOD, **over)
    return T.TargetsResult(document=doc, benchmarks={'eq_ew': {'ZZZ': 0.5, 'AAA': 0.5}, 'holds': None})


def test_default_path_is_targets_dir_sleeve_as_of_and_existing_dirs_are_fine(tmp_path):   # write_targets_7..15, 22, 24, 26
    res = _result(sleeve='mutkill_zz')
    expected = tmp_path / 'mutkill_zz' / '2026-09-01.json'
    expected.parent.mkdir(parents=True)                       # the sleeve folder already exists
    out = T.write_targets(res, targets_dir=str(tmp_path))
    assert out.path == expected and expected.is_file()
    assert out.benchmark_path == tmp_path / 'mutkill_zz' / '2026-09-01.benchmark.json'


def test_sidecar_sorts_benchmark_weights_and_the_d08_file_keeps_schema_first(tmp_path):    # write_targets_52,53,66..80
    out = T.write_targets(_result(), path=tmp_path / 'p' / '2026-09-01.json')
    side = json.loads(out.benchmark_path.read_text())
    assert side['benchmarks'] == {'eq_ew': {'AAA': 0.5, 'ZZZ': 0.5}, 'holds': None}
    assert list(side['benchmarks']['eq_ew']) == ['AAA', 'ZZZ']
    text = out.path.read_text()
    assert text.startswith('{\n  "schema": "mmr.targets.v1",\n  "sleeve": "paper_s2p",\n') and text.endswith('}\n')
    assert out.benchmark_path.read_text().startswith('{\n  "schema": "mmr.lowfreq_benchmark.v1",\n')


def test_list_sleeve_targets_only_lists_dated_d08_files(tmp_path):                 # list_sleeve_targets_11
    root = tmp_path / 'paper_s2p'
    root.mkdir()
    for name in ('2026-09-01.json', '2026-09-01.benchmark.json', 'README.json', 'notes.json'):
        (root / name).write_text('{}')
    assert T.list_sleeve_targets('paper_s2p', str(tmp_path)) == [root / '2026-09-01.json']


# BUG-398. The rebalancer's lookup and the nightly job read a file name with `date.fromisoformat`, which
# since Python 3.11 also reads 20260915, 2026-W38-2 and 2026W382: such a file was their newest decision
# and did not exist for this listing, whose caller (`track` / `rebuild`) is the check that stops a sleeve
# when a file for another sleeve or strategy lies in its folder. It is refused here, with the file named.
@pytest.mark.parametrize('stray', ['20260915.json', '2026-W38-2.json', '2026W382.json'])
@pytest.mark.parametrize('beside', [['2026-09-01.json', '2026-09-01.benchmark.json'], ['2026-10-01.json'], []],
                         ids=['the stray file is the newest', 'a newer decision exists', 'the stray file is alone'])
def test_list_sleeve_targets_refuses_a_date_in_another_spelling_by_name(tmp_path, stray, beside):
    root = tmp_path / 'paper_s2p'
    root.mkdir()
    for name in (*beside, stray, 'notes.json'):
        (root / name).write_text('{}')
    with pytest.raises(T.TargetsRefused) as exc:
        T.list_sleeve_targets('paper_s2p', str(tmp_path))
    assert str(exc.value) == (f'{root / stray}: a targets file is named YYYY-MM-DD.json and this name is a date in '
                              f'another spelling (2026-09-15); rename or move it')


@pytest.mark.parametrize('ignored', ['20260915.benchmark.json', '2026-W38-2.benchmark.json', 'notes.json',
                                     'README.json', '2026-09-01.json.tmp', '20260915.txt', '0000-00-00.benchmark.json'])
def test_list_sleeve_targets_still_ignores_a_name_that_is_not_a_date(tmp_path, ignored):
    root = tmp_path / 'paper_s2p'
    root.mkdir()
    for name in ('2026-09-01.json', ignored):
        (root / name).write_text('{}')
    assert T.list_sleeve_targets('paper_s2p', str(tmp_path)) == [root / '2026-09-01.json']


# ============================================================ research-DB fixture: compute_targets / freshness / loader

def test_targets_diagnostics_and_provenance_fields(equity_family):                 # compute_targets_183,197,217,231,234,237; check_freshness_27,30
    res = T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, AS_OF)
    doc, diag = res.document, res.diagnostics
    assert doc['strategy']['class'] == 'TinySalesToPrice' and doc['strategy']['module'] == 'tests/lowfreq_live_synthetic.py'
    assert '.' not in doc['generated_at'] and doc['generated_at'].endswith('+00:00')
    entry_sha = registry.entry_sha256(registry.load_family('equity').get('tiny_s2p'))
    assert doc['notes'].startswith('2 names, gross ') and f'registry entry sha256 {entry_sha}' in doc['notes']   # compute_targets_219
    assert diag['universe'] == 'equity' and diag['n_names'] == 2 and diag['gross'] == pytest.approx(sum(doc['weights'].values()))
    assert diag['registry_entry_sha256'] == registry.entry_sha256(registry.load_family('equity').get('tiny_s2p'))
    assert diag['latest_fundamentals_acceptance'].startswith('2018-02-04')
    assert diag['fundamentals_asked_at'] == '2018-03-12T22:00:00+00:00'
    assert diag['last_bar'] == '2017-06-01' and diag['n_bars'] > 0
    assert T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, AS_OF, notes='mine').document['notes'] == 'mine'


def test_fundamentals_lag_limit_is_inclusive(equity_family):                       # check_freshness_34
    # the last refresh began exactly two days before the session's close (16:00 New York)
    import duckdb
    con = duckdb.connect(str(equity_family['main']))
    con.execute("UPDATE fundamentals_refreshes SET started_at = '2018-02-27 21:00:00+00'")
    con.close()
    assert T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, dt.date(2018, 3, 1),
                             max_fundamentals_lag_days=2).document['weights']
    with pytest.raises(T.TargetsRefused, match='STALE FUNDAMENTALS'):
        T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, dt.date(2018, 3, 1), max_fundamentals_lag_days=1)


def test_capital_and_params_rules(equity_family):                                  # compute_targets_9,10,17,20,21,22,23
    with pytest.raises(T.TargetsRefused, match='capital'):
        T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 0.0, AS_OF)
    assert T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 0.5, AS_OF).document['capital_usd'] == 0.5
    explicit_default = T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, AS_OF, params={})
    assert explicit_default.document['strategy']['params'] == {}
    with pytest.raises(T.TargetsRefused, match='not a registered grid cell'):
        T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, AS_OF, params={'bogus': 1})


def test_unchecked_panel_must_still_end_on_the_decision_session(equity_family):    # compute_targets_57..63
    ends_on = loaders.load_equity_panel(start='2017-02-01', end='2017-06-01')
    res = T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, AS_OF, panel=ends_on, check_fresh=False)
    assert res.document['prices_as_of'] == '2017-06-01' and 'last_bar' not in res.diagnostics
    ends_before = loaders.load_equity_panel(start='2017-02-01', end='2017-05-25')
    with pytest.raises(T.TargetsRefused, match='must end at'):
        T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, AS_OF, panel=ends_before, check_fresh=False)


def test_load_panel_for_uses_the_entry_warmup_and_refuses_an_unknown_universe(equity_family):   # load_panel_for_3,9,23,26,36
    fam = registry.load_family('equity')
    entry = fam.get('tiny_s2p')
    panel = T.load_panel_for(fam, entry, AS_OF)
    first = pd.Timestamp(panel.close.index[0]).date()
    assert AS_OF - dt.timedelta(days=60) <= first <= AS_OF                    # family warmup_days=60, not the whole history
    short = T.load_panel_for(fam, dict(entry, warmup_days=10), AS_OF)
    assert pd.Timestamp(short.close.index[0]).date() >= AS_OF - dt.timedelta(days=10)
    assert len(short.close.index) < len(panel.close.index)
    with pytest.raises(T.TargetsRefused, match='unknown universe'):
        T.load_panel_for(fam, dict(entry, universe='crypto'), AS_OF)


# ============================================================ round 3: sidecar keys, ETF loader path, benchmark plumbing, entry overrides

TINY_BENCH = {'id': 'tiny_eq_ew', 'role': 'benchmark', 'hypothesis': 'h', 'rationale': 'r',
              'strategy': {'module': 'tests/lowfreq_live_synthetic.py', 'class': 'TinyEqEwCovered'},
              'params': {}, 'benchmarks': [], 'registered_at': '2026-09-29'}
ETF_BENCH = {'id': 'bench_ew', 'role': 'benchmark', 'hypothesis': 'h', 'rationale': 'r',
             'strategy': {'module': 'trader.research.lowfreq.reference_strategies', 'class': 'EtfEqualWeight'},
             'params': {}, 'benchmarks': [], 'registered_at': '2026-09-28'}
ETF_CAND = {'id': 'spy', 'role': 'candidate', 'hypothesis': 'h', 'rationale': 'r',
            'strategy': {'module': 'tests/research/synthetic_strategies.py', 'class': 'HoldOne'},
            'params': {}, 'benchmarks': ['bench_ew'], 'registered_at': '2026-09-28'}
ETF_AS_OF = dt.date(2016, 6, 1)


def test_sidecar_document_has_exactly_the_benchmark_schema(tmp_path):              # write_targets_32..47 (sidecar keys)
    out = T.write_targets(_result(), path=tmp_path / 'p' / '2026-09-01.json')
    assert json.loads(out.benchmark_path.read_text()) == {
        'schema': 'mmr.lowfreq_benchmark.v1', 'sleeve': 'paper_s2p', 'as_of': '2026-09-01', 'candidate': 'x',
        'capital_usd': 1000.0, 'benchmarks': {'eq_ew': {'AAA': 0.5, 'ZZZ': 0.5}, 'holds': None}}


@pytest.fixture
def etf_family(research_env):
    write_family(research_env['root'], 'etffam', [ETF_BENCH, ETF_CAND])        # write_family's default universe is etf
    return research_env


def test_etf_universe_targets_through_the_etf_loader(etf_family):                 # load_panel_for_36..47; compute_targets universe plumbing
    res = T.compute_targets('etffam', 'spy', 'paper_spy', 10_000.0, ETF_AS_OF)
    assert res.document['weights'] == {'SPY': 1.0} and res.diagnostics['universe'] == 'etf'
    assert 'fundamentals_asked_at' not in res.diagnostics                           # no fundamentals check for ETFs
    bench = res.benchmarks['bench_ew']
    assert isinstance(bench, dict) and len(bench) >= 2 and all(w > 0 for w in bench.values())
    fam = registry.load_family('etffam')
    entry = fam.get('spy')
    panel = T.load_panel_for(fam, entry, ETF_AS_OF)
    idx = [pd.Timestamp(x).date() for x in panel.close.index]
    assert idx[-1] == ETF_AS_OF and idx[0] >= ETF_AS_OF - dt.timedelta(days=40) and len(panel.frames()) >= 2
    only_spy = T.load_panel_for(fam, dict(entry, tickers=['SPY']), ETF_AS_OF)
    assert len(only_spy.frames()) == 1 < len(panel.frames())                         # the entry's tickers reach the loader


@pytest.fixture
def equity_family_with_tiny_bench(research_env):
    cand = dict(CANDIDATE, benchmarks=['eq_ew_covered', 'tiny_eq_ew'])
    write_family(research_env['root'], 'equity', [BENCH, TINY_BENCH, cand], universe='equity',
                 dev_period={'start': '2016-10-01', 'end': '2018-01-01'},
                 walk_forward={'train_days': 200, 'test_days': 100}, warmup_days=60, top_n=500)
    return research_env


def test_a_benchmark_that_issues_weights_reaches_the_sidecar_equal_weighted(equity_family_with_tiny_bench, tmp_path):   # compute_targets_117..161
    res = T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, AS_OF)
    assert res.benchmarks['eq_ew_covered'] is None                                   # still holds below 30 names
    tiny = res.benchmarks['tiny_eq_ew']
    assert isinstance(tiny, dict) and 1 <= len(tiny) <= 3 and set(tiny) <= {'AAA', 'BBB', 'CCC'}
    values = list(tiny.values())
    assert all(v > 0 for v in values) and max(values) - min(values) < 1e-9          # equal weight over the covered names
    assert sum(values) == pytest.approx(1.0)
    out = T.write_targets(res, path=tmp_path / 'paper_s2p' / '2017-06-01.json')
    side = json.loads(out.benchmark_path.read_text())
    assert side['benchmarks']['tiny_eq_ew'] == pytest.approx(tiny) and side['benchmarks']['eq_ew_covered'] is None


def test_entry_level_universe_and_top_n_overrides_are_honoured(equity_family):      # compute_targets_28, 32, 33; load_panel_for_28, 30, 34, 35
    fam = registry.load_family('equity')
    entry = fam.get('tiny_s2p')
    panel = loaders.load_equity_panel(start='2017-02-01', end='2017-06-01')
    # an entry that declares universe 'etf' skips the fundamentals-freshness rule and costs as an ETF
    from trader.research.lowfreq import registry as R
    real_get = R.Family.get

    def patched_get(self, cid):
        e = dict(real_get(self, cid))
        if cid == 'tiny_s2p':
            e['universe'] = 'etf'
        return e
    R.Family.get = patched_get
    try:
        res = T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, AS_OF, panel=panel)
    finally:
        R.Family.get = real_get
    assert res.diagnostics['universe'] == 'etf' and 'fundamentals_asked_at' not in res.diagnostics
    two = T.load_panel_for(fam, dict(entry, top_n=2), AS_OF)
    three = T.load_panel_for(fam, entry, AS_OF)
    assert len(two.frames()) == 2 < len(three.frames()) == 3


def test_benchmark_owns_exactly_the_candidates_covered_names(equity_family_with_tiny_bench):   # compute_targets_117, 118, 126, 141, 145
    """After session 250 of the fixture CCC leaves the top-500 (dv_rank 600) but keeps trading, so the
    candidate's point-in-time coverage is {AAA, BBB} while the panel still has three closes. The covered
    benchmark must receive that coverage: with it, equal weight over AAA/BBB; without it (the mutants),
    it would equal-weight all three names it can price."""
    as_of = dt.date(2017, 10, 2)                     # first NYSE session of October 2017: a rebalance day
    res = T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, as_of)
    assert set(res.document['weights']) <= {'AAA', 'BBB'}                      # CCC is outside the PIT universe
    tiny = res.benchmarks['tiny_eq_ew']
    assert tiny == {'AAA': pytest.approx(0.5), 'BBB': pytest.approx(0.5)}, tiny


def test_benchmark_excludes_a_member_whose_signal_the_candidate_cannot_compute(equity_family_with_tiny_bench):   # compute_targets_117, 118, 126, 141, 145
    """Coverage = member AND close AND computable signal. Strip BBB's fundamentals: it stays a point-in-time
    MEMBER with closes, but the candidate cannot price it, so its coverage is {AAA, CCC}. The covered
    benchmark must equal-weight exactly those two; a benchmark handed no coverage falls back to membership
    and would hold all three — which is what the coverage mutants do."""
    import duckdb
    con = duckdb.connect(str(equity_family_with_tiny_bench['main']))
    try:
        con.execute("DELETE FROM fundamentals WHERE ticker = 'BBB'")
    finally:
        con.close()
    res = T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, AS_OF)
    assert 'BBB' not in res.document['weights']
    assert res.benchmarks['tiny_eq_ew'] == {'AAA': pytest.approx(0.5), 'CCC': pytest.approx(0.5)}, res.benchmarks


def test_benchmark_excludes_a_member_with_shares_but_no_revenue(equity_family_with_tiny_bench):   # compute_targets_117, 118, 126, 141, 145
    """The fixture on which the candidate's coverage and EqEwCovered's OWN fallback coverage DIFFER.

    EqEwCovered.precompute_panel without set_coverage: cov = shares_diluted.notna() & member & close.notna()
    (reference_strategies.py). CoveredTilt.precompute_panel: cov = member & close.notna() & signal.notna(), and
    TinySalesToPrice's signal is revenue_ttm / (close x shares_diluted). Deleting BBB's fundamentals (the test
    above) removes BOTH frames, so both rules exclude BBB and the coverage handoff is unobservable. Here BBB
    keeps its closes, its membership and its as-of shares_diluted but its revenue_ttm is NaN on every session:
    the benchmark's fallback INCLUDES it (three names), the candidate's coverage EXCLUDES it ({AAA, CCC}).
    compute_targets must hand the candidate's frame to the benchmark, so the sidecar reads {AAA: .5, CCC: .5};
    any of the five coverage mutants (coverage=None, cov=None, candidate_coverage(None)) drops the handoff and
    the benchmark equal-weights all three."""
    from trader.research.lowfreq import engine
    panel = loaders.load_equity_panel(start='2017-02-01', end='2017-06-01')
    rev, shares, member = panel.fields['revenue_ttm'], panel.fields['shares_diluted'], panel.fields['member']
    assert rev['BBB'].notna().any() and shares['BBB'].notna().any()               # the fixture does give BBB fundamentals
    rev.loc[:, 'BBB'] = float('nan')
    last = panel.close.index[-1]
    assert pd.Timestamp(last).date() == AS_OF
    assert bool(member['BBB'].loc[last]) and pd.notna(panel.close['BBB'].loc[last]) and pd.notna(shares['BBB'].loc[last])

    # 1. The two coverage rules really disagree on this panel (otherwise the assertion below proves nothing).
    fam = registry.load_family('equity')
    wide = engine.wide_panel(panel.frames())
    cand_cov = engine.candidate_coverage(
        engine.make_strategy(fam.get('tiny_s2p'), {}, panel).precompute_panel(wide))
    bench_own_cov = engine.make_strategy(fam.get('tiny_eq_ew'), {}, panel).precompute_panel(wide)['coverage']
    assert cand_cov is not None
    assert set(cand_cov.columns[cand_cov.iloc[-1].to_numpy(dtype=bool)]) == {'AAA', 'CCC'}
    assert set(bench_own_cov.columns[bench_own_cov.iloc[-1].to_numpy(dtype=bool)]) == {'AAA', 'BBB', 'CCC'}

    # 2. compute_targets hands the CANDIDATE's coverage to the benchmark.
    res = T.compute_targets('equity', 'tiny_s2p', 'paper_s2p', 25_000.0, AS_OF, panel=panel, check_fresh=False)
    assert 'BBB' not in res.document['weights']
    assert res.benchmarks['tiny_eq_ew'] == {'AAA': pytest.approx(0.5), 'CCC': pytest.approx(0.5)}, res.benchmarks
    assert res.benchmarks['eq_ew_covered'] is None                                # MIN_NAMES=30: the real benchmark holds
