"""The capital and the sleeve of a decision are the targets file's, exactly (gap register G62).

Two places copy them and neither was pinned beyond the round numbers the fixtures happen to use:

* ``scripts/sleeve_upkeep.py`` reads the capital of a sleeve's newest targets file and hands it to next
  month's ``lowfreq_live targets`` as ``--capital``. The only capitals any test ever serialised were
  50,000 and 10,000, so rounding it to the nearest $1,000 passed all 103 tests (S14-D93);
* ``python -m trader.rebalance plan|propose --sleeve NAME`` picks the newest file in NAME's directory and
  then plans for whatever sleeve the file itself names (S14-D73).

BUG-60 is both: the capital is written with six significant digits, and the sleeve is never compared.
Both halves are fixed. ``plan`` / ``propose --sleeve NAME`` refuse such a file (``WRONG_SLEEVE``), as
``status NAME`` always did; the capital is passed on as text that reads back as exactly the number the
file declared (``sleeve_upkeep.capital_argument``).
"""
from __future__ import annotations

import datetime as dt
import io
import json
import tempfile
from pathlib import Path

import pytest
from hypothesis import example, given, settings, strategies as st

from rebalance_fakes import FakeGateway, held, make_doc
from test_sleeve_upkeep import upkeep
from trader.rebalance.__main__ import main
from trader.rebalance.plan import PositionLimits

SESSION = dt.date(2026, 10, 1)                     # a month's first session: the decision is due
PRICES = {'AAPL': 200.0, 'MSFT': 400.0}


def _capital_argument(capital) -> str:
    """What ``--capital`` the upkeep job would run next month's ``targets`` with, for a sleeve whose
    newest targets file declares ``capital``. Through the real plan_steps and a real file."""
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp) / 'paper_s2p'
        folder.mkdir()
        document = make_doc(sleeve='paper_s2p', capital_usd=capital, as_of='2026-08-31', prices_as_of='2026-08-31')
        (folder / '2026-08-31.json').write_text(json.dumps(document), encoding='utf-8')
        steps = upkeep.plan_steps(SESSION, ['paper_s2p'], Path(tmp), first_of_month=True, skip_bars=True,
                                  python='python3', reports_dir=Path(tmp) / 'reports')
    (targets,) = [step for step in steps if step.name == 'targets']
    argv = list(targets.argv)
    assert argv.count('--capital') == 1
    return argv[argv.index('--capital') + 1]


# ---------------------------------------------------------------------------
# The capital (S14-D93)
# ---------------------------------------------------------------------------

@settings(max_examples=300, deadline=None)
@example(capital=12_345)                           # not a multiple of 1,000
@example(capital=50_000)
@example(capital=999_999)
@example(capital=1)
@given(capital=st.integers(min_value=1, max_value=999_999))
def test_a_capital_of_whole_dollars_below_a_million_reaches_next_months_decision_unchanged(capital):
    """Six digits is all the job keeps, so this is every whole-dollar capital it does carry exactly."""
    assert float(_capital_argument(capital)) == capital
    assert float(_capital_argument(float(capital))) == capital


@pytest.mark.parametrize('capital', [25_000.5, 9_999.99, 123.45, 0.5, 100_000.0, 250_000.0, 123_456.0])
def test_a_capital_of_at_most_six_significant_digits_reaches_next_months_decision_unchanged(capital):
    assert float(_capital_argument(capital)) == capital


def test_the_capital_is_that_of_the_sleeves_newest_decision_not_of_an_older_one():
    """Three months of decisions with three capitals (and a sidecar and a stray file that are not
    decisions): next month is sized on the newest decision's capital."""
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp) / 'paper_s2p'
        folder.mkdir()
        for as_of, capital in (('2026-06-30', 11_111), ('2026-08-31', 33_333), ('2026-07-31', 22_222)):
            document = make_doc(sleeve='paper_s2p', capital_usd=capital, as_of=as_of, prices_as_of=as_of)
            (folder / f'{as_of}.json').write_text(json.dumps(document), encoding='utf-8')
        (folder / '2026-09-30.benchmark.json').write_text(json.dumps({'capital_usd': 99_999}), encoding='utf-8')
        (folder / 'notes.json').write_text(json.dumps({'capital_usd': 88_888}), encoding='utf-8')
        steps = upkeep.plan_steps(SESSION, ['paper_s2p'], Path(tmp), first_of_month=True, skip_bars=True,
                                  python='python3', reports_dir=Path(tmp) / 'reports')
    (targets,) = [step for step in steps if step.name == 'targets']
    assert float(targets.argv[targets.argv.index('--capital') + 1]) == 33_333


CHANGED_TODAY = [1_234_567.89, 123_456.78, 1_000_001.0, 12_345.67, 100_000.5, 2_500_000.25]


@pytest.mark.parametrize('capital', CHANGED_TODAY)
def test_the_capital_next_months_decision_is_sized_on_is_the_capital_the_file_declared(capital):
    assert float(_capital_argument(capital)) == capital


@settings(max_examples=200, deadline=None, report_multiple_bugs=False)
@example(capital=1_234_567.89)
@given(capital=st.floats(min_value=0.01, max_value=1e9, allow_nan=False, allow_infinity=False))
def test_every_capital_a_targets_file_can_declare_survives_the_upkeep_command_line(capital):
    assert float(_capital_argument(capital)) == capital


# What the text is, capital by capital. The six digits `:g` keeps are enough for every capital the job
# had ever carried, and those are written exactly as they always were; only where they are not enough
# is the text another one - the shortest that reads back as the same number.
WRITTEN_AS = [
    (50_000.0, '50000'), (10_000.0, '10000'), (25_000.5, '25000.5'), (1_000_000.0, '1e+06'), (0.5, '0.5'),
    (123_456.0, '123456'), (9_999.99, '9999.99'), (999_999.0, '999999'),              # six digits carry these
    (1_234_567.89, '1234567.89'), (123_456.78, '123456.78'), (1_000_001.0, '1000001.0'), (12_345.67, '12345.67'),
    (100_000.5, '100000.5'), (2_500_000.25, '2500000.25'), (0.1 + 0.2, '0.30000000000000004'),
    (1_234_567.0, '1234567.0'), (123_456.7, '123456.7'),
]


@pytest.mark.parametrize('capital, text', WRITTEN_AS)
def test_a_capital_is_written_as(capital, text):
    assert upkeep.capital_argument(capital) == text == _capital_argument(capital)
    assert float(text) == capital


@settings(max_examples=2000, deadline=None)
@example(capital=5e-324)                           # the smallest positive double
@example(capital=1.7976931348623157e308)           # the largest
@example(capital=999_999.5)                        # six digits round it UP to a million
@example(capital=0.1 + 0.2)
@given(capital=st.floats(min_value=0, exclude_min=True, allow_nan=False, allow_infinity=False))
def test_for_every_finite_positive_capital_the_text_reads_back_exactly_and_is_the_old_text_where_that_did(capital):
    text = upkeep.capital_argument(capital)
    assert float(text) == capital
    old_text = f'{capital:g}'
    assert text == (old_text if float(old_text) == capital else repr(capital))
    assert text == text.strip() and not any(character.isspace() for character in text)      # one argv word


@settings(max_examples=300, deadline=None)
@example(capital=1_234_567.89)
@example(capital=50_000.0)
@given(capital=st.floats(min_value=0.01, max_value=1e12, allow_nan=False, allow_infinity=False))
def test_the_command_the_job_issues_is_read_by_the_targets_command_as_the_capital_the_file_declared(capital):
    """End to end over the seam the text crosses: the argv the upkeep job plans, parsed by the REAL
    parser of `python -m trader.lowfreq_live targets`, whose --capital sizes the next decision."""
    from trader.lowfreq_live.__main__ import build_parser
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp) / 'paper_s2p'
        folder.mkdir()
        document = make_doc(sleeve='paper_s2p', capital_usd=capital, as_of='2026-08-31', prices_as_of='2026-08-31')
        (folder / '2026-08-31.json').write_text(json.dumps(document), encoding='utf-8')
        steps = upkeep.plan_steps(SESSION, ['paper_s2p'], Path(tmp), first_of_month=True, skip_bars=True,
                                  python='python3', reports_dir=Path(tmp) / 'reports')
    (targets,) = [step for step in steps if step.name == 'targets']
    assert list(targets.argv[:3]) == ['python3', '-m', 'trader.lowfreq_live']
    read = build_parser().parse_args(list(targets.argv[3:]))
    assert (read.cmd, read.sleeve, read.capital, read.as_of) == ('targets', 'paper_s2p', capital, SESSION.isoformat())


# ---------------------------------------------------------------------------
# Several sleeves in one run: each decided from its OWN file, each command about its own sleeve
# ---------------------------------------------------------------------------
#
# Every test above runs the job for one sleeve, and the one existing test with two
# (tests/test_sleeve_upkeep.py: "two sleeves share the data steps and keep their own spec") has only one
# of them due. So a job that sized every due sleeve's decision from the FIRST due sleeve's file - its
# capital, its candidate, its parameters - passed everything, as did one that issued every sleeve's
# reconcile, track or plan command for the first sleeve (second review, 2026-12-11).

# sleeve -> what its NEWEST targets file declares: capital, strategy family / id, parameters
DECLARED = {
    'alpha': (10_000, 'equity', 's2p_top_quintile', {'quantile': 0.2}),
    'beta': (250_000, 'equity', 'momentum_12_1', {'lookback': 12, 'skip': 1}),
    'gamma': (37_500.5, 'fx', 'carry', {}),
    'x9': (99_000, 'equity', 's2p_top_decile', {'quantile': 0.1}),
}
DAY = SESSION.isoformat()


def _steps_for(decided=(), sleeves=tuple(DECLARED)):
    """The job's steps on a month's first session for ``sleeves``, of which ``decided`` already have
    this session's file. Each sleeve also has an OLDER file that declares another sleeve's capital,
    candidate and parameters: only its newest one counts."""
    with tempfile.TemporaryDirectory() as tmp:
        names = list(DECLARED)
        for sleeve in sleeves:
            folder = Path(tmp) / sleeve
            folder.mkdir()
            somebody_else = names[(names.index(sleeve) + 1) % len(names)]
            for as_of, whose in (('2026-07-31', somebody_else), ('2026-08-31', sleeve)):
                capital, family, candidate, params = DECLARED[whose]
                document = make_doc(sleeve=sleeve, capital_usd=capital, as_of=as_of, prices_as_of=as_of,
                                    strategy={'family': family, 'id': candidate, 'params': params})
                (folder / f'{as_of}.json').write_text(json.dumps(document), encoding='utf-8')
            if sleeve in decided:
                (folder / f'{DAY}.json').write_text(json.dumps(make_doc(sleeve=sleeve, as_of=DAY)), encoding='utf-8')
        return upkeep.plan_steps(SESSION, list(sleeves), Path(tmp), first_of_month=True, skip_bars=True,
                                 python='python3', reports_dir=Path(tmp) / 'reports')


@pytest.mark.parametrize('decided', [(), ('x9',), ('alpha',), ('beta', 'gamma')],
                         ids=['all four due', 'the last has decided', 'the first has decided',
                              'two in the middle have'])
def test_sleeves_due_in_the_same_session_are_each_decided_from_their_own_newest_file(decided):
    steps = _steps_for(decided)
    decisions = {step.sleeve: list(step.argv) for step in steps if step.name == 'targets'}
    assert list(decisions) == [sleeve for sleeve in DECLARED if sleeve not in decided]
    for sleeve, argv in decisions.items():
        capital, family, candidate, params = DECLARED[sleeve]
        assert argv[:8] == ['python3', '-m', 'trader.lowfreq_live', 'targets', f'{family}/{candidate}',
                            '--sleeve', sleeve, '--capital'], sleeve
        assert float(argv[8]) == capital, f'{sleeve}: decided on a capital of {argv[8]}, its file declares {capital}'
        assert argv[9:11] == ['--as-of', DAY]
        assert argv[11:] == (['--params', json.dumps(params, sort_keys=True)] if params else []), sleeve


@pytest.mark.parametrize('decided', [(), ('alpha',), ('beta', 'x9')])
def test_every_command_filed_under_a_sleeve_is_about_that_sleeve(decided):
    steps = _steps_for(decided)
    due = [sleeve for sleeve in DECLARED if sleeve not in decided]
    assert [(step.name, step.sleeve) for step in steps] == (
        [pair for sleeve in DECLARED for pair in (('reconcile', sleeve), ('track', sleeve))]
        + ([('fundamentals', '')] if due else [])
        + [pair for sleeve in due for pair in (('targets', sleeve), ('plan', sleeve))])
    for step in steps:
        argv = list(step.argv)
        if not step.sleeve:
            assert '--sleeve' not in argv
            continue
        assert argv.count('--sleeve') == 1 and argv[argv.index('--sleeve') + 1] == step.sleeve, step
        assert [part for part in argv if part in DECLARED] == [step.sleeve], step     # ... and names no other sleeve
        if step.name == 'plan':                                  # the dry run is saved under its own sleeve's name
            assert step.save_output_to.name == f'sleeve_{step.sleeve}_{DAY}_plan.txt'
    assert sorted(step.save_output_to.name for step in steps if step.save_output_to is not None) == sorted(
        f'sleeve_{sleeve}_{DAY}_plan.txt' for sleeve in due)


@settings(max_examples=100, deadline=None)
@given(capitals=st.lists(st.integers(1, 999_999), min_size=4, max_size=4, unique=True),
       due=st.lists(st.booleans(), min_size=4, max_size=4))
def test_every_due_sleeve_is_sized_on_its_own_capital_whatever_the_other_sleeves_declare(capitals, due):
    """For ALL assignments of different whole-dollar capitals to four sleeves, due or not."""
    names = list(DECLARED)
    with tempfile.TemporaryDirectory() as tmp:
        for sleeve, capital, is_due in zip(names, capitals, due):
            folder = Path(tmp) / sleeve
            folder.mkdir()
            document = make_doc(sleeve=sleeve, capital_usd=capital, as_of='2026-08-31', prices_as_of='2026-08-31')
            (folder / '2026-08-31.json').write_text(json.dumps(document), encoding='utf-8')
            if not is_due:
                (folder / f'{DAY}.json').write_text(json.dumps(document), encoding='utf-8')
        steps = upkeep.plan_steps(SESSION, names, Path(tmp), first_of_month=True, skip_bars=True,
                                  python='python3', reports_dir=Path(tmp) / 'reports')
    sized = {step.sleeve: float(step.argv[step.argv.index('--capital') + 1])
             for step in steps if step.name == 'targets'}
    assert sized == {sleeve: capital for sleeve, capital, is_due in zip(names, capitals, due) if is_due}


# ---------------------------------------------------------------------------
# The sleeve (S14-D73)
# ---------------------------------------------------------------------------

def _mis_filed(tmp_path) -> Path:
    """<dir>/s2p/2026-09-28.json whose own ``sleeve`` field says 'other'."""
    folder = tmp_path / 'targets' / 's2p'
    folder.mkdir(parents=True)
    (folder / '2026-09-28.json').write_text(json.dumps(make_doc(sleeve='other')), encoding='utf-8')
    return tmp_path / 'targets'


def _two_sleeves() -> FakeGateway:
    """Sleeve s2p holds 25 AAPL and 7 MSFT (on target); sleeve 'other' holds 10 AAPL; the account, 35 and 7."""
    return FakeGateway(prices=PRICES, fills={**held('s2p', AAPL=25, MSFT=7), **held('other', AAPL=10)},
                       positions={'AAPL': 35.0, 'MSFT': 7.0})


def _run(argv, gateway):
    out = io.StringIO()
    code = main(argv, gateway_factory=lambda: gateway, limits=PositionLimits(), out=out)
    return code, out.getvalue()


@pytest.mark.parametrize('command', ['plan', 'propose'])
def test_a_targets_file_written_for_another_sleeve_is_not_planned_or_proposed_under_this_ones_name(
        tmp_path, command):
    gateway = _two_sleeves()
    code, out = _run([command, '--sleeve', 's2p', '--targets-dir', str(_mis_filed(tmp_path)),
                      '--today', '2026-09-29'], gateway)
    assert (code != 0, out, gateway.propose_calls) == (True, '', [])
    # Refused for being another sleeve's file - not for something found while planning from that
    # sleeve's journal (a broker book the other sleeve's journal does not explain refuses too).
    assert [call for call in gateway.calls if call[1] in ({'sleeve': 'other'}, {'group': 'sleeve_other'})] == []


def test_control_status_refuses_the_same_mis_filed_file(tmp_path, capsys):
    code, out = _run(['status', 's2p', '--targets-dir', str(_mis_filed(tmp_path))], _two_sleeves())
    assert (code, out) == (1, '')
    assert capsys.readouterr().err.startswith('refused (WRONG_SLEEVE): ')


def test_control_the_same_run_over_a_file_for_this_sleeve_plans_this_sleeve(tmp_path):
    """The scenario of the BUG-60 case with the file's ``sleeve`` saying what its directory says: sleeve
    s2p is on target, nothing is planned, and the other sleeve's journal is not what was read."""
    folder = tmp_path / 'targets' / 's2p'
    folder.mkdir(parents=True)
    (folder / '2026-09-28.json').write_text(json.dumps(make_doc()), encoding='utf-8')
    gateway = _two_sleeves()
    code, out = _run(['plan', '--sleeve', 's2p', '--targets-dir', str(tmp_path / 'targets'),
                      '--today', '2026-09-29', '--json'], gateway)
    plan = json.loads(out)
    assert code == 0 and (plan['sleeve'], plan['group']) == ('s2p', 'sleeve_s2p')
    assert plan['holdings_before'] == {'AAPL': 25, 'MSFT': 7} and plan['orders'] == []
    assert ('sleeve_holdings', {'sleeve': 's2p'}) in gateway.calls
    assert ('sleeve_holdings', {'sleeve': 'other'}) not in gateway.calls
