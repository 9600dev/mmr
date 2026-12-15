"""Which files in a sleeve's targets folder are its monthly decisions (BUG-398).

Three programs read ``<targets dir>/<sleeve>/``: the nightly job (scripts/sleeve_upkeep.py), the
rebalancer's lookup (``plan`` / ``propose --sleeve``, ``status``) and the paper ledger's listing
(``track`` / ``rebuild``). The writer names a decision ``YYYY-MM-DD.json``. The job and the rebalancer
read a name with ``date.fromisoformat``, which since Python 3.11 also reads ``20260915``, ``2026-W38-2``
and ``2026W382``; the ledger listed only ``YYYY-MM-DD.json``. So a hand-made ``20260915.json`` was the
newest decision for planning and for the job and did not exist for the ledger - whose input check is
the step that stops a sleeve when a file for another sleeve or strategy lies in its folder.

Now the two readers outside the job refuse such a file by name. The job's own reader is not edited (it
is held word for word to a reviewed copy): in the job ``track`` runs before the monthly steps and fails.
"""
from __future__ import annotations

import datetime as dt
import importlib.util
import io
import json
import sys
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from rebalance_fakes import FakeGateway, held, make_doc
from trader.lowfreq_live import __main__ as ledger_cli
from trader.lowfreq_live import ledger as L
from trader.lowfreq_live import targets as T
from trader.rebalance.__main__ import main as rebalance_main
from trader.rebalance.plan import PositionLimits
from trader.rebalance.targets import TargetsError, latest_targets_path

_SPEC = importlib.util.spec_from_file_location(
    'sleeve_upkeep_decision_files', Path(__file__).resolve().parent.parent / 'scripts' / 'sleeve_upkeep.py')
upkeep = importlib.util.module_from_spec(_SPEC)
sys.modules['sleeve_upkeep_decision_files'] = upkeep         # dataclasses resolve their module by name
_SPEC.loader.exec_module(upkeep)

PRICES = {'AAPL': 200.0, 'MSFT': 400.0, 'TSLA': 250.0}
TODAY = ['--today', '2026-09-29']
OTHER_SPELLINGS = ['20260915.json', '2026-W38-2.json', '2026W382.json']      # all three: 2026-09-15


def _complaint(path) -> str:
    return (f'{path}: a targets file is named YYYY-MM-DD.json and this name is a date in another spelling '
            f'(2026-09-15); rename or move it')


@pytest.fixture(autouse=True)
def _no_operator_directories(monkeypatch, tmp_path):
    monkeypatch.setenv('MMR_TARGETS_DIR', str(tmp_path / 'default-targets-dir'))
    monkeypatch.setenv('TRADER_CONFIG', str(tmp_path / 'no-trader.yaml'))
    monkeypatch.delenv('MMR_REBALANCE_DEBUG', raising=False)


# ---------------------------------------------------------------------------
# One table of file names, put to the three readers
# ---------------------------------------------------------------------------

def _job_says(base: Path, sleeve: str) -> str:
    return 'decision' if any(upkeep._as_of(path) is not None for path in (base / sleeve).glob('*.json')) else 'ignored'


def _rebalancer_says(base: Path, sleeve: str) -> str:
    try:
        return 'decision' if latest_targets_path(sleeve, base) is not None else 'ignored'
    except TargetsError:
        return 'refused'


def _ledger_says(base: Path, sleeve: str) -> str:
    try:
        return 'decision' if T.list_sleeve_targets(sleeve, str(base)) else 'ignored'
    except T.TargetsRefused:
        return 'refused'


@pytest.mark.parametrize('name, job, others', [
    ('2026-09-15.json', 'decision', 'decision'),
    ('2026-09-15.benchmark.json', 'ignored', 'ignored'),
    ('notes.json', 'ignored', 'ignored'),
    ('README.json', 'ignored', 'ignored'),
    ('20260915.json', 'decision', 'refused'),
    ('2026-W38-2.json', 'decision', 'refused'),
    ('2026W382.json', 'decision', 'refused'),
])
def test_the_three_readers_of_a_sleeves_folder_agree_on_which_files_are_decisions(tmp_path, name, job, others):
    (tmp_path / 'x').mkdir()
    (tmp_path / 'x' / name).write_text(json.dumps(make_doc(sleeve='x')))
    said = {'job': _job_says(tmp_path, 'x'), 'rebalancer': _rebalancer_says(tmp_path, 'x'),
            'ledger': _ledger_says(tmp_path, 'x')}
    assert said == {'job': job, 'rebalancer': others, 'ledger': others}
    # the property the table is an instance of: no file is a decision for one reader and absent for another
    assert not ('decision' in said.values() and 'ignored' in said.values())


# ---------------------------------------------------------------------------
# The rebalancer: plan / propose --sleeve, status
# ---------------------------------------------------------------------------

def _run(argv, gateway=None, *, factory=None):
    out = io.StringIO()
    code = rebalance_main(argv, gateway_factory=factory or (lambda: gateway), limits=PositionLimits(), out=out)
    return code, out.getvalue()


def _never():
    raise AssertionError('this command must not build a gateway')


def _folder_with_a_stray_file(tmp_path, stray, says):
    """s2p's own decision of 2026-08-31 and a newer hand-made file whose name is a date in another spelling."""
    folder = tmp_path / 'targets' / 's2p'
    folder.mkdir(parents=True)
    (folder / '2026-08-31.json').write_text(json.dumps(make_doc(as_of='2026-08-31', prices_as_of='2026-08-31')))
    path = folder / stray
    path.write_text(json.dumps(make_doc(sleeve=says, as_of='2026-09-15', prices_as_of='2026-09-15',
                                        capital_usd=77_777.0)))
    return tmp_path / 'targets', path


def _listing(base: Path):
    return sorted((path.relative_to(base).as_posix(), path.read_bytes()) for path in base.rglob('*') if path.is_file())


@pytest.mark.parametrize('says', ['s2p', 'other'], ids=['the stray file names this sleeve', 'it names another'])
@pytest.mark.parametrize('stray', OTHER_SPELLINGS)
@pytest.mark.parametrize('argv', [['plan'], ['propose'], ['plan', '--json'], ['propose', '--json'],
                                  ['plan', '--offline']])
def test_plan_and_propose_by_sleeve_refuse_the_folder_and_build_no_gateway(tmp_path, capsys, argv, stray, says):
    base, path = _folder_with_a_stray_file(tmp_path, stray, says)
    before = _listing(tmp_path)
    code, out = _run([*argv, '--sleeve', 's2p', '--targets-dir', str(base), *TODAY], factory=_never)
    assert (code, out) == (2, '')
    assert capsys.readouterr().err == f'targets refused: {_complaint(path)}\n'
    assert _listing(tmp_path) == before


@pytest.mark.parametrize('says', ['s2p', 'other'], ids=['the stray file names this sleeve', 'it names another'])
@pytest.mark.parametrize('stray', OTHER_SPELLINGS)
@pytest.mark.parametrize('flags', [[], ['--json']])
def test_status_refuses_the_folder_and_writes_nothing(tmp_path, capsys, flags, stray, says):
    base, path = _folder_with_a_stray_file(tmp_path, stray, says)
    before = _listing(tmp_path)
    gateway = FakeGateway(prices=PRICES, fills=held('s2p', AAPL=25, MSFT=7), positions={'AAPL': 25.0, 'MSFT': 7.0})
    code, out = _run(['status', 's2p', '--targets-dir', str(base), *flags], gateway)
    assert (code, out) == (2, '')
    assert capsys.readouterr().err == f'targets refused: {_complaint(path)}\n'
    assert gateway.method_names.isdisjoint({'propose', 'record_fills', 'ensure_group'}) and gateway.recorded == []
    assert _listing(tmp_path) == before


def test_the_same_file_given_by_path_is_planned_as_before(tmp_path):
    """Only the folder lookup has a rule about names: a path given outright is the operator's choice."""
    base, path = _folder_with_a_stray_file(tmp_path, '20260915.json', 's2p')
    code, out = _run(['plan', str(path), '--today', '2026-09-16', '--json'], FakeGateway(prices=PRICES))
    plan = json.loads(out)
    assert code == 0 and plan['targets_file'] == str(path) and plan['as_of'] == '2026-09-15'
    assert [(o['action'], o['symbol'], o['quantity']) for o in plan['orders']] == [('BUY', 'AAPL', 194), ('BUY', 'MSFT', 58)]


def test_once_the_stray_file_is_moved_the_sleeve_is_planned_from_its_own_decision(tmp_path):
    base, path = _folder_with_a_stray_file(tmp_path, '20260915.json', 'other')
    path.rename(tmp_path / 'moved.json')
    code, out = _run(['plan', '--sleeve', 's2p', '--targets-dir', str(base), '--today', '2026-09-01', '--json'],
                     FakeGateway(prices=PRICES))
    assert code == 0 and json.loads(out)['targets_file'] == str(base / 's2p' / '2026-08-31.json')


# ---------------------------------------------------------------------------
# The paper ledger: track / rebuild
# ---------------------------------------------------------------------------

def _document(sleeve, as_of, weights, capital=10_000.0, candidate='s2p_top_quintile'):
    return {'schema': 'mmr.targets.v1', 'sleeve': sleeve, 'as_of': as_of, 'generated_at': '2026-09-01T21:00:00+00:00',
            'strategy': {'family': 'equity', 'id': candidate, 'module': 'm', 'class': 'C', 'params': {},
                         'source_sha256': 'a' * 64},
            'capital_usd': capital, 'prices_as_of': as_of, 'weights': weights, 'notes': ''}


@pytest.fixture
def ledger_world(tmp_path):
    """Sleeve x: one decision (2026-09-01, with its benchmark sidecar), a fills journal with no fills, and
    eight stored sessions of two names. Returns the pieces and the command line's common arguments."""
    tdir = tmp_path / 'targets'
    T.write_targets(T.TargetsResult(document=_document('x', '2026-09-01', {'AAA': 0.5}),
                                    benchmarks={'eq_ew_covered': {'AAA': 0.5, 'BBB': 0.5}}), targets_dir=str(tdir))
    store = L.LedgerStore(str(tmp_path / 'ledger.duckdb'))
    store.db.execute(L.SLEEVE_FILLS_DDL, fetch='none')
    hist = tmp_path / 'hist.duckdb'
    con = duckdb.connect(str(hist))
    con.execute('CREATE TABLE pit_daily_bars(day DATE, ticker VARCHAR, open DOUBLE, high DOUBLE, low DOUBLE, '
                'close DOUBLE, volume DOUBLE, dollar_volume DOUBLE, dv_rank INTEGER, PRIMARY KEY(day, ticker))')
    for n, ts in enumerate(pd.bdate_range('2026-09-01', periods=8)):
        for ticker, close in (('AAA', 10.0 + n), ('BBB', 20.0 + n)):
            con.execute('INSERT INTO pit_daily_bars VALUES (?,?,?,?,?,?,?,?,?)',
                        [ts.date(), ticker, close, close, close, close, 1e6, 1e7, 1])
    con.close()
    common = ['--ledger-db', str(tmp_path / 'ledger.duckdb'), '--bars-db', str(hist), '--targets-dir', str(tdir)]
    return {'tdir': tdir, 'store': store, 'common': common}


def _stray_for_another_sleeve(tdir: Path, name: str = '20260915.json') -> Path:
    path = tdir / 'x' / name
    path.write_text(json.dumps(_document('y', '2026-09-15', {'BBB': 0.5}, capital=77_777.0, candidate='another')))
    return path


@pytest.mark.parametrize('stray', OTHER_SPELLINGS)
def test_track_and_rebuild_refuse_the_folder_and_write_no_ledger_row(ledger_world, monkeypatch, capsys, stray):
    store, common = ledger_world['store'], ledger_world['common']
    monkeypatch.setattr(ledger_cli, '_ib_positions', lambda: {})
    path = _stray_for_another_sleeve(ledger_world['tdir'], stray)

    assert ledger_cli.main(['track', '--sleeve', 'x', *common]) == 2
    assert capsys.readouterr().err == f'ERROR: {_complaint(path)}\n'
    assert ledger_cli.main(['rebuild', '--sleeve', 'x', '--reason', 'r', '--attest', *common]) == 2
    assert capsys.readouterr().err == f'ERROR: {_complaint(path)}\n'
    assert len(store.ledger('x')) == 0

    path.unlink()                                             # the control: without it the sleeve is tracked
    assert ledger_cli.main(['track', '--sleeve', 'x', *common]) == 0
    assert len(store.ledger('x')) == 8


# ---------------------------------------------------------------------------
# The nightly job, with the real input check of `track`
# ---------------------------------------------------------------------------

def test_in_the_job_a_stray_file_for_another_sleeve_stops_the_sleeve_before_its_monthly_step(ledger_world):
    """The measured case. Sleeve x has its own decision; a newer `20260915.json` in x's folder says sleeve
    y, capital 77,777, another strategy. The job's reader (not edited) takes it as the newest and builds
    October's `targets` command from it. Until the repair `track`'s check of every decision file passed -
    it never saw the file - and that command ran: x's monthly decision was written from y's figures."""
    tdir, store = ledger_world['tdir'], ledger_world['store']
    path = _stray_for_another_sleeve(tdir)
    session = dt.date(2026, 10, 1)
    steps = upkeep.plan_steps(session, upkeep.discover_sleeves(tdir), tdir, first_of_month=True, python='python3',
                              reports_dir=tdir.parent / 'reports', skip_bars=True)
    assert [(step.name, step.sleeve) for step in steps] == [
        ('reconcile', 'x'), ('track', 'x'), ('fundamentals', ''), ('targets', 'x'), ('plan', 'x')]
    built = next(step for step in steps if step.name == 'targets')
    assert built.argv[4:9] == ('equity/another', '--sleeve', 'x', '--capital', '77777')     # from the stray file

    ran = []

    def runner(step):
        ran.append(step.name)
        if step.name != 'track':
            return 0, ''
        try:
            L.load_inputs(step.sleeve, store, str(tdir))      # what `track` checks before it writes anything
        except RuntimeError as exc:                           # the command line's exit status for it
            return 2, f'ERROR: {exc}'
        return 0, ''

    outcomes = upkeep.run_steps(steps, runner)
    assert ran == ['reconcile', 'track', 'fundamentals']
    assert [(o.step.name, o.returncode, o.skipped_because) for o in outcomes] == [
        ('reconcile', 0, ''), ('track', 2, ''), ('fundamentals', 0, ''),
        ('targets', None, 'an earlier step for x failed'), ('plan', None, 'an earlier step for x failed')]
    assert outcomes[1].output == f'ERROR: {_complaint(path)}'
    assert upkeep.summarise(outcomes)[0] is False
