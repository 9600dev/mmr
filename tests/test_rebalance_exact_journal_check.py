"""`plan` and `propose` refuse exactly when `reconcile` would journal something (decision 70, BUG-124).

Until 2026-12-14 the journal check set per-ticker SUMS side by side: it refused when a name's
executions exceeded its journal sum, and only then. Two things passed it:

* a SELL that filled and was not journaled. The journal then holds MORE than the sleeve does; the plan
  takes ``min(journal, IB)`` as the holding, and when the account holds other shares of the name IB does
  not clamp it: the sleeve held 100 AAA (journal 100), sold 50, the account also held 40 AAA of someone
  else's, IB showed 90 - and SELL 40 was proposed, of shares the sleeve did not own
  (``tests/test_rebalance_machine.py::test_a_filled_sell_is_not_proposed_again_because_outside_shares_hide_it``);
* an unjournaled purchase and an unjournaled sale of one name that cancel in the sum.

The check is now by execution id: an execution of the sleeve's EXECUTED proposals is a row of THIS
sleeve's journal, or the plan is refused. One test per rule of the unit (D123), over the fake journal
and over the production one (``SleeveFillsStore`` on a DuckDB file), and the three wrong checks the
unit names - each fails a test here or in ``tests/test_rebalance_fills.py``:

  a sum in both directions (``abs(executed - journal) > eps``)
      -> ``test_no_sum_decides_it`` (the cancelling pair must refuse; shares no execution explains must not)
  ids compared with the WHOLE table, or with another sleeve's rows
      -> ``test_an_execution_filed_under_another_sleeves_name_is_not_in_this_sleeves_journal``
  the journal read after the insert
      -> ``test_a_run_that_writes_reports_what_the_journal_lacked_when_it_was_read``
"""
from __future__ import annotations

import datetime as dt
import io
import json
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from rebalance_broker import StoredJournalGateway
from rebalance_fakes import (
    FakeGateway, evidence, executed, filled_order, held, journaled, make_doc, observed, receipt, write_targets,
)
from test_rebalance_gateway import FakeMMR
from test_rebalance_offline import _bars_db
from trader.rebalance.__main__ import main
from trader.rebalance.fills import check_journal_current, reconcile_sleeve
from trader.rebalance.offline import OfflineEmptySleeve
from trader.rebalance.plan import PositionLimits, Refusal
from trader.rebalance.render import reconcile_to_dict, render_reconcile
from trader.rebalance.sdk_gateway import SdkGateway

NOW = dt.datetime(2026, 9, 29, 15, 0, tzinfo=dt.timezone.utc)
PRICES = {'AAPL': 200.0, 'MSFT': 400.0}


def refusal_of(sleeve: str, gateway) -> Refusal:
    with pytest.raises(Refusal) as refusal:
        check_journal_current(sleeve, gateway, now=NOW)
    return refusal.value


def run(argv, gateway) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    import contextlib
    with contextlib.redirect_stderr(err):
        code = main(argv, gateway_factory=lambda: gateway, limits=PositionLimits(), out=out)
    return code, out.getvalue(), err.getvalue()


def _bought_then_sold(gateway_class=FakeGateway, **kwargs):
    """BUG-124's sleeve in the test's names: BUY 100 AAPL filled last month (execution b1, order 901),
    SELL 50 AAPL filled this morning (s1, order 902). The account holds 40 AAPL that are not the sleeve's,
    so IB shows 90. The targets (make_doc) want 25 AAPL and 7 MSFT of $10,000."""
    bought, bought_receipt = filled_order(901, 'AAPL', 'BUY', 100, 200.0, exec_id='b1')
    sold, sold_receipt = filled_order(902, 'AAPL', 'SELL', 50, 200.0, exec_id='s1')
    return gateway_class(proposals=[executed(1, 'AAPL', 'BUY', 100), executed(2, 'AAPL', 'SELL', 50)],
                         evidence=evidence([bought, sold], [bought_receipt, sold_receipt]),
                         positions={'AAPL': 90}, prices=PRICES, **kwargs)


# ---------------------------------------------------------------------------
# Rule 1 - the journal port's one new read
# ---------------------------------------------------------------------------

def _tables(path) -> set:
    if not Path(path).exists():
        return set()
    con = duckdb.connect(str(path), read_only=True)
    try:
        return {row[0] for row in con.execute('SELECT table_name FROM duckdb_tables()').fetchall()}
    finally:
        con.close()


def test_the_production_adapter_reads_the_sleeves_rows_with_their_execution_ids_and_creates_nothing(tmp_path):
    path = tmp_path / 'main.duckdb'
    gateway = SdkGateway(FakeMMR([], pd.DataFrame(), {}, duckdb_path=str(path)))
    assert list(gateway.sleeve_fills('s2p')) == []                       # no journal yet: no rows ...
    assert 'sleeve_fills' not in _tables(path)                           # ... and reading did not make one
    mine = [journaled('b1', 'AAPL', 100, order_id=901, proposal_id=1), journaled('s1', 'AAPL', -50, order_id=902,
                                                                                 proposal_id=2)]
    theirs = [journaled('z9', 'AAPL', 7, sleeve='beta', order_id=903, proposal_id=3)]
    assert gateway.record_fills(mine + theirs) == 3
    rows = list(gateway.sleeve_fills('s2p'))
    assert [(row.exec_id, row.ticker, row.quantity, row.sleeve) for row in rows] == [
        ('b1', 'AAPL', 100.0, 's2p'), ('s1', 'AAPL', -50.0, 's2p')]
    assert [row.exec_id for row in gateway.sleeve_fills('beta')] == ['z9']        # a sleeve's rows are its own
    assert list(gateway.sleeve_fills('nobody')) == []


def test_the_offline_sleeve_has_no_rows(tmp_path):
    gateway = OfflineEmptySleeve(str(_bars_db(tmp_path, PRICES)), dt.date(2026, 9, 28))
    assert tuple(gateway.sleeve_fills('s2p')) == ()


# ---------------------------------------------------------------------------
# Rule 2 - reconcile, dry or not, says which matched executions the journal lacked
# ---------------------------------------------------------------------------

def test_a_dry_run_lists_the_executions_it_would_add_and_adds_none():
    gateway = _bought_then_sold(rows=[journaled('b1', 'AAPL', 100)])
    report = reconcile_sleeve('s2p', gateway, dry_run=True, now=NOW)
    assert [(f.exec_id, f.ticker, f.quantity) for f in report.unjournaled] == [('s1', 'AAPL', -50.0)]
    assert [f.exec_id for f in report.matched] == ['b1', 's1'] and report.inserted == 0
    assert gateway.recorded == [] and 'record_fills' not in gateway.method_names
    assert [f['exec_id'] for f in reconcile_to_dict(report)['unjournaled']] == ['s1']
    assert "  not in the journal of s2p when it was read (1): AAPL -50 (exec s1)" in render_reconcile(report)


def test_a_run_that_writes_reports_what_the_journal_lacked_when_it_was_read():
    """Read BEFORE the insert. Read after it, a writing run would always answer "nothing was missing"."""
    gateway = _bought_then_sold(rows=[journaled('b1', 'AAPL', 100)])
    report = reconcile_sleeve('s2p', gateway, now=NOW)
    assert [f.exec_id for f in report.unjournaled] == ['s1'] and report.inserted == 1
    assert [f.exec_id for f in gateway.recorded] == ['s1']
    assert not any('another sleeve' in warning for warning in report.warnings)
    again = reconcile_sleeve('s2p', gateway, now=NOW)
    assert again.unjournaled == () and again.inserted == 0
    assert 'not in the journal' not in render_reconcile(again)


def test_a_journal_that_lacks_nothing_reports_nothing_and_is_asked_for_its_rows_once():
    gateway = _bought_then_sold(rows=[journaled('b1', 'AAPL', 100), journaled('s1', 'AAPL', -50)])
    report = reconcile_sleeve('s2p', gateway, now=NOW)
    assert report.unjournaled == () and report.inserted == 0
    assert [name for name, _ in gateway.calls].count('sleeve_fills') == 1
    assert ('sleeve_fills', {'sleeve': 's2p'}) in gateway.calls


@pytest.mark.parametrize('stored', [False, True], ids=['the fake journal', 'the production journal'])
def test_an_execution_filed_under_another_sleeves_name_is_not_in_this_sleeves_journal(tmp_path, stored):
    """The execution id is the table's key whatever the sleeve, so `reconcile` cannot add a row that is
    already there under another name (a renamed sleeve; a row written by hand). The shares are then
    counted for the other name and this sleeve would buy them again: it stays refused - compared with
    THIS sleeve's rows, not with the table's - and a run that writes says what is in the way."""
    bought, got = filled_order(901, 'AAPL', 'BUY', 25, 200.0, exec_id='x1')
    world = dict(proposals=[executed(1, 'AAPL', 'BUY', 25)], evidence=evidence([bought], [got]),
                 positions={'AAPL': 25}, prices=PRICES, rows=[journaled('x1', 'AAPL', 25, sleeve='s2p_old')])
    gateway = StoredJournalGateway(duckdb_path=tmp_path / 'j.duckdb', **world) if stored else FakeGateway(**world)
    refusal = refusal_of('s2p', gateway)
    assert refusal.code == 'UNRECONCILED_EXECUTIONS' and 'for 1 ticker(s): AAPL +25.' in refusal.message
    report = reconcile_sleeve('s2p', gateway, now=NOW)
    assert report.inserted == 0 and [f.exec_id for f in report.unjournaled] == ['x1']
    assert 'AAPL +25: in the journal under another sleeve name; put right by hand' in report.warnings
    assert dict(gateway.sleeve_holdings('s2p')) == {} and dict(gateway.sleeve_holdings('s2p_old')) == {'AAPL': 25.0}
    assert refusal_of('s2p', gateway).code == 'UNRECONCILED_EXECUTIONS'          # ... until put right by hand
    dry = reconcile_sleeve('s2p', gateway, dry_run=True, now=NOW)                # a dry run writes nothing, warns nothing
    assert [f.exec_id for f in dry.unjournaled] == ['x1']
    assert not any('another sleeve' in warning for warning in dry.warnings)


def test_what_is_under_another_name_is_said_per_ticker_and_side_beside_what_was_added():
    aapl, aapl_receipt = filled_order(901, 'AAPL', 'BUY', 25, 200.0, exec_id='x1')
    msft, msft_receipt = filled_order(902, 'MSFT', 'SELL', 7, 400.0, exec_id='x2')
    more, more_receipt = filled_order(903, 'MSFT', 'BUY', 3, 400.0, exec_id='x3')
    gateway = FakeGateway(
        proposals=[executed(1, 'AAPL', 'BUY', 25), executed(2, 'MSFT', 'SELL', 7), executed(3, 'MSFT', 'BUY', 3)],
        evidence=evidence([aapl, msft, more], [aapl_receipt, msft_receipt, more_receipt]), positions={'AAPL': 25},
        rows=[journaled('x2', 'MSFT', -7, sleeve='elsewhere')])
    report = reconcile_sleeve('s2p', gateway, now=NOW)
    assert report.inserted == 2 and [f.exec_id for f in report.unjournaled] == ['x1', 'x2', 'x3']
    assert [w for w in report.warnings if 'another sleeve' in w] == [
        'MSFT -7: in the journal under another sleeve name; put right by hand']


# ---------------------------------------------------------------------------
# Rule 3 - the refusal: a purchase the journal lacks AND a sale it lacks, each named with its direction
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('command', ['plan', 'propose'])
def test_a_filled_sell_that_is_not_journaled_refuses_the_plan_although_outside_shares_hide_it(tmp_path, command):
    """BUG-124 through the command line. Before: exit 0 and SELL 65 AAPL planned / proposed - min(100, 90)
    = 90 held against a target of 25 - of which 40 are not the sleeve's."""
    gateway = _bought_then_sold(rows=[journaled('b1', 'AAPL', 100)])
    code, out, err = run([command, str(write_targets(tmp_path)), '--today', '2026-09-29'], gateway)
    assert (code, out) == (1, '')
    assert err == ('refused (UNRECONCILED_EXECUTIONS): broker executions of sleeve s2p are not in the sleeve_fills '
                   'journal for 1 ticker(s): AAPL -50. The sleeve would be read wrong (- is sold and not journaled: '
                   'still counted as held). Run `python -m trader.rebalance reconcile --sleeve s2p` first\n')
    assert gateway.propose_calls == [] and gateway.recorded == [] and gateway.groups == {}
    assert not {'price', 'propose', 'ensure_group', 'record_fills'} & gateway.method_names
    # the remedy the refusal names: after it the sleeve holds 50 and sells what is ITS above the target
    assert run(['reconcile', '--sleeve', 's2p'], gateway)[0] == 0
    code, out, err = run(['plan', str(write_targets(tmp_path)), '--today', '2026-09-29', '--json'], gateway)
    assert code == 0, err
    assert [(o['action'], o['quantity'], o['symbol']) for o in json.loads(out)['orders']] == [
        ('SELL', 25, 'AAPL'), ('BUY', 7, 'MSFT')]


def test_no_sum_decides_it():
    """A purchase and a sale of one name that are both missing cancel in a sum: refused, both named, both
    directions said. Shares the journal holds that no matched execution explains are in nobody's way."""
    bought, bought_receipt = filled_order(901, 'AAPL', 'BUY', 7, 200.0, exec_id='b1')
    sold, sold_receipt = filled_order(902, 'AAPL', 'SELL', 7, 200.0, exec_id='s1')
    world = dict(proposals=[executed(1, 'AAPL', 'BUY', 7), executed(2, 'AAPL', 'SELL', 7)],
                 evidence=evidence([bought, sold], [bought_receipt, sold_receipt]))
    message = refusal_of('s2p', FakeGateway(**world)).message
    assert 'for 1 ticker(s): AAPL +7, AAPL -7. The sleeve would be read wrong (' in message
    assert ('+ is bought and not journaled: would be bought again; '
            '- is sold and not journaled: still counted as held). Run ') in message
    # every sum equal, executions and journal - and the journal holds neither execution
    assert refusal_of('s2p', FakeGateway(fills=held(AAPL=0.0, MSFT=3.0), **world)).code == 'UNRECONCILED_EXECUTIONS'
    # both executions are rows, beside 40 AAPL and 3 MSFT that no execution of the sleeve explains
    ahead = FakeGateway(fills=held(AAPL=40, MSFT=3), rows=[journaled('b1', 'AAPL', 7), journaled('s1', 'AAPL', -7)],
                        **world)
    assert check_journal_current('s2p', ahead, now=NOW) is None


def test_only_a_purchase_missing_says_only_that_it_would_be_bought_again():
    bought, got = filled_order(901, 'AAPL', 'BUY', 25, 200.0, exec_id='x1')
    message = refusal_of('s2p', FakeGateway(proposals=[executed(1, 'AAPL', 'BUY', 25)],
                                            evidence=evidence([bought], [got]))).message
    assert message.endswith('for 1 ticker(s): AAPL +25. The sleeve would be read wrong (+ is bought and not '
                            'journaled: would be bought again). Run `python -m trader.rebalance reconcile '
                            '--sleeve s2p` first')
    assert 'sold' not in message and 'still counted' not in message


def test_the_cut_at_twelve_counts_figures_and_the_count_of_tickers_counts_names():
    """A name with a missing purchase AND a missing sale is one ticker and two figures."""
    proposals, observations, receipts = [], [], []
    for index in range(7):
        name = f'T{index:02d}'
        for offset, (side, shares) in enumerate((('BUY', 10 + index), ('SELL', 1 + index))):
            order_id = 901 + 2 * index + offset
            order, got = filled_order(order_id, name, side, shares, exec_id=f'e{order_id}')
            proposals.append(executed(order_id - 900, name, side, shares))
            observations.append(order)
            receipts.append(got)
    message = refusal_of('s2p', FakeGateway(proposals=proposals, evidence=evidence(observations, receipts))).message
    assert 'for 7 ticker(s): T00 +10, T00 -1, T01 +11, T01 -2, ' in message
    assert 'T05 +15, T05 -6, and 2 more. The sleeve' in message and 'T06' not in message


# ---------------------------------------------------------------------------
# Rule 5 - the order of the refusals is unchanged: the evidence, then the journal, then the orders
# ---------------------------------------------------------------------------

def test_evidence_that_settles_nothing_is_said_before_the_journal_is_read():
    gateway = _bought_then_sold(rows=[journaled('b1', 'AAPL', 100)], fail_evidence=True)
    assert refusal_of('s2p', gateway).code == 'JOURNAL_UNCONFIRMED'
    assert 'sleeve_fills' not in gateway.method_names


def test_a_missing_sale_is_said_before_an_order_that_has_not_finished():
    bought, bought_receipt = filled_order(901, 'AAPL', 'BUY', 100, 200.0, exec_id='b1')
    part = observed(902, 'AAPL', 'SELL', 'Submitted', filled=20, total=50)
    world = dict(proposals=[executed(1, 'AAPL', 'BUY', 100), executed(2, 'AAPL', 'SELL', 50)],
                 evidence=evidence([bought, part], [bought_receipt, receipt('s1', 902, 20, 200.0)]),
                 positions={'AAPL': 120})
    behind = FakeGateway(rows=[journaled('b1', 'AAPL', 100)], **world)
    refusal = refusal_of('s2p', behind)
    assert refusal.code == 'UNRECONCILED_EXECUTIONS' and 'AAPL -20.' in refusal.message
    reconcile_sleeve('s2p', behind, now=NOW)
    assert refusal_of('s2p', behind).code == 'ORDERS_WORKING'


# ---------------------------------------------------------------------------
# Rule 6 - status shows the same condition as its warning; what reconcile writes is unchanged
# ---------------------------------------------------------------------------

def test_status_warns_of_the_unjournaled_sale_in_the_refusals_words_and_exits_zero(tmp_path):
    write_targets(tmp_path, make_doc(), sleeve_dir=True)
    gateway = _bought_then_sold(rows=[journaled('b1', 'AAPL', 100)])
    said = refusal_of('s2p', gateway)
    code, out, err = run(['status', 's2p', '--targets-dir', str(tmp_path), '--json'], gateway)
    assert code == 0 and err == ''
    assert json.loads(out)['journal'] == {'current': False, 'detail': f'{said.code}: {said.message}'}
    code, out, _ = run(['status', 's2p', '--targets-dir', str(tmp_path)], gateway)
    assert code == 0 and out.startswith('WARNING: the holdings below are NOT current — UNRECONCILED_EXECUTIONS: ')
    assert 'AAPL -50. The sleeve would be read wrong (- is sold and not journaled: still counted as held)' in out
    assert gateway.recorded == [] and gateway.propose_calls == []                 # status creates nothing


@pytest.mark.parametrize('stored', [False, True], ids=['the fake journal', 'the production journal'])
def test_reconcile_writes_what_it_wrote_before_each_missing_execution_once(tmp_path, stored):
    world = dict(rows=[journaled('b1', 'AAPL', 100, order_id=901, proposal_id=1)])
    gateway = (_bought_then_sold(StoredJournalGateway, duckdb_path=tmp_path / 'j.duckdb', **world) if stored
               else _bought_then_sold(**world))
    assert reconcile_sleeve('s2p', gateway, now=NOW).inserted == 1
    assert sorted((row.exec_id, row.quantity, row.sleeve) for row in gateway.sleeve_fills('s2p')) == [
        ('b1', 100.0, 's2p'), ('s1', -50.0, 's2p')]
    assert dict(gateway.sleeve_holdings('s2p')) == {'AAPL': 50.0}
    assert check_journal_current('s2p', gateway, now=NOW) is None
