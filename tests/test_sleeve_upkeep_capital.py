"""The capital and the sleeve of a decision are the targets file's, exactly (gap register G62).

Two places copy them and neither was pinned beyond the round numbers the fixtures happen to use:

* ``scripts/sleeve_upkeep.py`` reads the capital of a sleeve's newest targets file and hands it to next
  month's ``lowfreq_live targets`` as ``--capital``. The only capitals any test ever serialised were
  50,000 and 10,000, so rounding it to the nearest $1,000 passed all 103 tests (S14-D93);
* ``python -m trader.rebalance plan|propose --sleeve NAME`` picks the newest file in NAME's directory and
  then plans for whatever sleeve the file itself names (S14-D73).

BUG-60 is both: the capital is written with six significant digits, and the sleeve is never compared.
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


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='BUG-60: sleeve_upkeep re-serialises the capital with six significant digits '
                          "(f'{capital:g}'), so next month's decision is sized on 1,234,570 where the file "
                          'declared 1,234,567.89')
@pytest.mark.parametrize('capital', CHANGED_TODAY)
def test_the_capital_next_months_decision_is_sized_on_is_the_capital_the_file_declared(capital):
    assert float(_capital_argument(capital)) == capital


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='BUG-60: for ALL capitals a targets file can declare, the --capital the upkeep job '
                          'passes on must read back as the same number; six significant digits are kept')
@settings(max_examples=200, deadline=None, report_multiple_bugs=False)
@example(capital=1_234_567.89)
@given(capital=st.floats(min_value=0.01, max_value=1e9, allow_nan=False, allow_infinity=False))
def test_every_capital_a_targets_file_can_declare_survives_the_upkeep_command_line(capital):
    assert float(_capital_argument(capital)) == capital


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


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason="BUG-60: plan / propose --sleeve X never compare X with the file's own sleeve, so a "
                          "mis-filed targets file is sized from another sleeve's journal and proposed into "
                          "another sleeve's group (status refuses the same file as WRONG_SLEEVE)")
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
