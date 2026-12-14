"""The rebalancer refuses a broker book it cannot believe (BUG-18; the owner's decision 44, a and b).

A sleeve's holdings are ``min(journal, IB)`` per name, and a name IB does not show is flat. Two reads
were taken for "IB does not show it" that say nothing of the kind:

* a position read that was NOT COMPLETE. ``MMR.positions()`` answers a failed read from the trader's
  cache, or - before the first sync, with IB disconnected, after a request that timed out - as an empty
  frame. An empty frame was a flat book: journal {AAPL 25, MSFT 7}, `propose` exits 0 and creates BUY 25
  AAPL and BUY 7 MSFT again;
* a position reported WITHOUT A SIZE. The size arrives as NaN, the clamp makes 0 of it, the name is
  "IB shows none - treated as flat", and a targeted name is bought again.

After the fix the production adapter reads the book from the trader's execution snapshot, which says
whether its position read was complete, and raises for a snapshot that does not say so and for a stock
row whose size is not a finite number; and the planner itself refuses a book that carries such a size
for a name the journal holds or the targets name, whatever gateway handed it over. What the answer
KEEPS is pinned here too: a COMPLETE book is read as before - a name it does not list is flat, with its
warning, for one name or for every name.

The rules below are numbered as in the unit's brief (D121).
"""
from __future__ import annotations

import io
import math
from decimal import Decimal

import pandas as pd
import pytest
from hypothesis import example, given, settings, strategies as st
from ib_async import Contract, Stock

from rebalance_fakes import TODAY, FakeGateway, journaled, make_doc, write_targets
from test_rebalance_gateway import ACCOUNT, FakeMMR, _row, order_row, receipt_row, snapshot_reply
from trader.rebalance.__main__ import main
from trader.rebalance.fills import reconcile_sleeve
from trader.rebalance.plan import PositionLimits, Refusal, make_plan, sleeve_state
from trader.rebalance.sdk_gateway import SdkGateway
from trader.rebalance.status import sleeve_status
from trader.rebalance.targets import validate_targets

NAN, INF = float('nan'), float('inf')
MISSING = object()
NOT_A_SIZE = [None, NAN, INF, -INF, 'n/a', '']
PRICES = {'AAPL': {'last': 200.0}, 'MSFT': {'last': 400.0}, 'NVDA': {'last': 120.0}}


def line(symbol, size, account=ACCOUNT, contract=None) -> dict:
    """One position row as Trader.execution_snapshot writes it: the size as a float beside the ib_async
    contract of the position."""
    return {'conId': 1, 'position': size, 'avgCost': 0.0, 'account': account,
            'contract': Stock(symbol, 'SMART', 'USD') if contract is None else contract}


def snapshot(book, complete=True, **over) -> dict:
    """The runtime's reply with ``book`` as its position rows and ``complete`` for `positions_complete`
    (MISSING: the key is not there)."""
    reply = snapshot_reply(positions=book, **over)
    if complete is MISSING:
        del reply['positions_complete']
    else:
        reply['positions_complete'] = complete
    return reply


class _Sdk(FakeMMR):
    """The fake SDK, answering with exactly the snapshot it holds, and keeping every proposal made."""

    def __init__(self, reply, rows=(), duckdb_path=''):
        super().__init__(list(rows), pd.DataFrame(), PRICES, duckdb_path=duckdb_path, exec_snapshot=reply)
        self._exec_snapshot = reply                          # also when it is None: the fake's default is a reply
        self.proposed: list[tuple] = []

    def execution_snapshot(self, intent_id='', order_ids=None, client_intent_id=''):
        self.calls.append(('execution_snapshot', intent_id, list(order_ids or [])))
        return self._exec_snapshot

    def propose(self, **kw):
        self.proposed.append((kw['action'], kw['quantity'], kw['symbol']))
        return super().propose(**kw)


def book_of(reply) -> dict:
    return dict(SdkGateway(_Sdk(reply)).stock_positions())


# ---------------------------------------------------------------------------
# Rule 1 - a snapshot that does not say `positions_complete: true` is not a book
# ---------------------------------------------------------------------------

THE_ACCOUNTS_BOOK = [line('AAPL', 25.0), line('MSFT', 7.0)]


def test_a_complete_snapshot_is_the_book_and_it_is_asked_about_no_order():
    sdk = _Sdk(snapshot(THE_ACCOUNTS_BOOK))
    assert SdkGateway(sdk).stock_positions() == {'AAPL': 25.0, 'MSFT': 7.0}
    assert sdk.calls == [('execution_snapshot', '', [])]     # MMR.positions (the fake's explodes) is not read


@pytest.mark.parametrize('said', [False, None, MISSING, 'true', 'false', 'True', 1, 0, [True]],
                         ids=lambda said: 'the key is missing' if said is MISSING else repr(said))
@pytest.mark.parametrize('book', [THE_ACCOUNTS_BOOK, []], ids=['a book of two names', 'no rows'])
def test_a_snapshot_that_does_not_say_its_position_read_was_complete_is_not_a_book(said, book):
    """Not the boolean True - False, nothing, the key missing, a string that says true, a number - is
    "not complete", whatever rows came with it: they may be the trader's cache, or nothing at all."""
    with pytest.raises(ConnectionError) as failure:
        book_of(snapshot(book, complete=said))
    assert 'the IB position read is not complete' in str(failure.value)


@pytest.mark.parametrize('rows', [MISSING, None, 'AAPL', {'AAPL': 25.0}, 25.0],
                         ids=['the key is missing', 'None', 'text', 'a mapping', 'a number'])
def test_a_snapshot_that_says_complete_and_carries_no_rows_is_not_an_empty_book(rows):
    reply = snapshot([], complete=True)
    if rows is MISSING:
        del reply['positions']
    else:
        reply['positions'] = rows
    with pytest.raises(ConnectionError, match='not a book'):
        book_of(reply)


@pytest.mark.parametrize('reply', [None, [], 'down', 7])
def test_a_reply_that_is_not_a_snapshot_is_a_failed_read_of_the_book(reply):
    with pytest.raises(ConnectionError, match='not a snapshot'):
        book_of(reply)


# ---------------------------------------------------------------------------
# Rule 2 - a stock row whose size is not a finite number is not a book either
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('size', NOT_A_SIZE, ids=repr)
def test_a_stock_row_without_a_size_raises_and_names_the_symbol(size):
    with pytest.raises(ValueError) as failure:
        book_of(snapshot([line('MSFT', 7.0), line('AAPL', size)]))
    assert str(failure.value).startswith(f'AAPL: IB reports a position size of {size!r}, which is not a finite number')


@pytest.mark.parametrize('size', NOT_A_SIZE, ids=repr)
def test_two_rows_of_one_symbol_of_which_one_has_no_size_are_not_the_size_of_the_other(size):
    for rows in ([line('AAPL', 25.0), line('AAPL', size)], [line('AAPL', size), line('AAPL', 25.0)]):
        with pytest.raises(ValueError, match='^AAPL: IB reports a position size of'):
            book_of(snapshot(rows + [line('MSFT', 7.0)]))


def test_two_sizes_that_are_each_unreadable_never_add_up_to_a_readable_one():
    """+inf and -inf sum to NaN, and NaN compares False with everything: judged after the sum, by a
    comparison, the name would be "IB shows none"."""
    with pytest.raises(ValueError, match=r'^AAPL: IB reports a position size of inf'):
        book_of(snapshot([line('AAPL', INF), line('AAPL', -INF)]))


# ---------------------------------------------------------------------------
# Rule 5 - only stock rows of the pinned account, summed per upper-cased symbol
# ---------------------------------------------------------------------------

def test_only_stock_rows_of_the_snapshots_account_are_the_book():
    book = book_of(snapshot([
        line('aapl', 25.0), line('AAPL', 5.0), line('MSFT', Decimal('7')), line('MSFT', -2.0),
        line('EUR', 20_000.0, contract=Contract(secType='CASH', symbol='EUR', localSymbol='EUR.USD')),
        line('AAPL', NAN, contract=Contract(secType='OPT', symbol='AAPL', localSymbol='AAPL  261218C00200000')),
        line('ES', None, contract=Contract(secType='FUT', symbol='ES')),          # not a stock: its size is not read
        line('AAPL', 1_000.0, account='U22222222'),                               # another account's
        line('NVDA', NAN, account='U22222222'),
        line('TSLA', 3.0, account=''),                                            # a row that names no account
    ]))
    assert book == {'AAPL': 30.0, 'MSFT': 5.0, 'TSLA': 3.0}
    assert all(type(size) is float for size in book.values())


def test_a_contract_that_does_not_say_what_it_is_counts_as_a_stock_and_the_ticker_is_the_local_symbol():
    book = book_of(snapshot([line('', 25.0, contract=Contract(symbol='AAPL')),
                             line('', 4.0, contract=Contract(secType='STK', symbol='BRK', localSymbol='BRK B'))]))
    assert book == {'AAPL': 25.0, 'BRK B': 4.0}              # as MMR.positions() named them


@pytest.mark.parametrize('row, why', [
    ('AAPL 25', 'not a row'),
    ({'conId': 1, 'position': 25.0, 'account': ACCOUNT}, 'carries no contract'),
    ({'conId': 1, 'position': 25.0, 'account': ACCOUNT, 'contract': None}, 'carries no contract'),
    ({'conId': 1, 'position': 25.0, 'account': ACCOUNT, 'contract': Contract(secType='STK')}, 'does not name its symbol'),
])
def test_a_row_that_cannot_be_read_as_a_position_is_a_failed_read_not_a_row_left_out(row, why):
    with pytest.raises(ValueError, match=why):
        book_of(snapshot([line('MSFT', 7.0), row]))


# ---------------------------------------------------------------------------
# Rules 1 and 2 through the commands: nothing priced, sized, proposed or journaled
# ---------------------------------------------------------------------------

def _the_sleeve_journaled(duckdb_path, reply_for) -> tuple[SdkGateway, _Sdk]:
    """Last month's batch (BUY 25 AAPL, BUY 7 MSFT) executed, filled and journaled in a real DuckDB; the
    targets have not changed. ``reply_for(orders, executions)`` is what the trader answers from then on."""
    rows = [_row(1, 'AAPL', 'BUY', 25, 'EXECUTED', meta={'submission_quantity': 25.0}, order_ids=[901]),
            _row(2, 'MSFT', 'BUY', 7, 'EXECUTED', meta={'submission_quantity': 7.0}, order_ids=[902])]
    evidence = dict(orders=[order_row(901, 'AAPL', 'BUY', filled=25.0), order_row(902, 'MSFT', 'BUY', filled=7.0)],
                    executions=[receipt_row('x1', 901, 25.0, 200.0), receipt_row('x2', 902, 7.0, 400.0)])
    sdk = _Sdk(snapshot(THE_ACCOUNTS_BOOK, **evidence), rows, duckdb_path)
    gateway = SdkGateway(sdk)
    assert reconcile_sleeve('s2p', gateway).inserted == 2 and gateway.sleeve_holdings('s2p') == {'AAPL': 25.0, 'MSFT': 7.0}
    sdk._exec_snapshot = reply_for(**evidence)
    sdk.calls.clear()
    return gateway, sdk


def _run(gateway, argv, capsys) -> tuple[int, str]:
    capsys.readouterr()
    code = main(argv, gateway_factory=lambda: gateway, limits=PositionLimits(), out=io.StringIO())
    return code, capsys.readouterr().err


NOT_BELIEVABLE = {
    'the position read was not complete, and came back empty':
        lambda **evidence: snapshot([], complete=False, **evidence),
    'the position read was not complete, and came back with the cache':
        lambda **evidence: snapshot(THE_ACCOUNTS_BOOK, complete=False, **evidence),
    'the snapshot does not say whether its position read was complete':
        lambda **evidence: snapshot([], complete=MISSING, **evidence),
    'one name is reported without a size':
        lambda **evidence: snapshot([line('AAPL', NAN), line('MSFT', 7.0)], **evidence),
}
WHY = {name: ('AAPL: IB reports a position size of nan' if 'without a size' in name
              else 'the IB position read is not complete') for name in NOT_BELIEVABLE}


@pytest.mark.parametrize('state', list(NOT_BELIEVABLE))
@pytest.mark.parametrize('command', ['plan', 'propose'])
def test_plan_and_propose_refuse_a_book_they_cannot_believe_and_create_nothing(
        tmp_path, tmp_duckdb_path, capsys, command, state):
    """Before: the empty read was a flat book and `propose` exited 0 with BUY 25 AAPL and BUY 7 MSFT - the
    whole sleeve again; the NaN was "IB shows none" and BUY 25 AAPL."""
    gateway, sdk = _the_sleeve_journaled(tmp_duckdb_path, NOT_BELIEVABLE[state])
    targets = write_targets(tmp_path, make_doc())
    code, said = _run(gateway, [command, str(targets), '--today', '2026-09-29'], capsys)
    assert code == 1 and said.startswith('refused (')
    assert 'IB_UNREADABLE' in said and WHY[state] in said
    assert sdk.proposed == [] and 'propose' not in sdk.calls and '_group_store' not in sdk.calls
    assert not any(call == 'snapshot' or (isinstance(call, tuple) and call[0] == 'snapshots_by_symbol')
                   for call in sdk.calls), 'a price was asked for'
    assert gateway.sleeve_holdings('s2p') == {'AAPL': 25.0, 'MSFT': 7.0}


@pytest.mark.parametrize('state', list(NOT_BELIEVABLE))
def test_a_sleeve_with_nothing_executed_is_refused_by_the_planner_itself_as_ib_unreadable(
        tmp_path, tmp_duckdb_path, capsys, state):
    """With no EXECUTED proposal the journal check has nothing to ask and the plan's own read of the book
    is the first: the code is IB_UNREADABLE outright."""
    sdk = _Sdk(NOT_BELIEVABLE[state](), duckdb_path=tmp_duckdb_path)
    code, said = _run(SdkGateway(sdk), ['propose', str(write_targets(tmp_path, make_doc())), '--today', '2026-09-29'],
                      capsys)
    assert code == 1 and said.startswith('refused (IB_UNREADABLE): ') and WHY[state] in said
    assert sdk.proposed == []


@pytest.mark.parametrize('state', list(NOT_BELIEVABLE))
def test_status_refuses_a_book_it_cannot_believe_instead_of_showing_a_flat_sleeve(
        tmp_path, tmp_duckdb_path, capsys, state):
    gateway, sdk = _the_sleeve_journaled(tmp_duckdb_path, NOT_BELIEVABLE[state])
    targets = write_targets(tmp_path, make_doc())
    code, said = _run(gateway, ['status', 's2p', '--targets-file', str(targets)], capsys)
    assert code == 1 and said.startswith('refused (IB_UNREADABLE): ') and WHY[state] in said
    with pytest.raises(Refusal) as refusal:
        sleeve_status('s2p', gateway, targets_file=str(targets))
    assert refusal.value.code == 'IB_UNREADABLE'


@pytest.mark.parametrize('state', list(NOT_BELIEVABLE))
def test_reconcile_under_a_book_it_cannot_believe_journals_nothing_and_says_why(tmp_duckdb_path, capsys, state):
    """A third order (BUY 8 NVDA) has filled and is not journaled yet. `reconcile` reads the book for its
    warnings before it writes: refused, nothing written - and it journals on its next run."""
    rows = [_row(3, 'NVDA', 'BUY', 8, 'EXECUTED', meta={'submission_quantity': 8.0}, order_ids=[903])]
    evidence = dict(orders=[order_row(903, 'NVDA', 'BUY', filled=8.0)],
                    executions=[receipt_row('x3', 903, 8.0, 120.0)])
    sdk = _Sdk(NOT_BELIEVABLE[state](**evidence), rows, tmp_duckdb_path)
    gateway = SdkGateway(sdk)
    code, said = _run(gateway, ['reconcile', '--sleeve', 's2p'], capsys)
    assert code == 1 and said.startswith('refused (IB_UNREADABLE): cannot read IB positions: ') and WHY[state] in said
    assert gateway.sleeve_holdings('s2p') == {}
    sdk._exec_snapshot = snapshot([line('NVDA', 8.0)], **evidence)                 # the next run
    code, _ = _run(gateway, ['reconcile', '--sleeve', 's2p'], capsys)
    assert code == 0 and gateway.sleeve_holdings('s2p') == {'NVDA': 8.0}


# ---------------------------------------------------------------------------
# Rule 4 - what the answer keeps: a COMPLETE book is read as before
# ---------------------------------------------------------------------------

def test_a_complete_book_that_lists_none_of_the_sleeve_plans_every_name_as_flat_with_its_warning(
        tmp_path, tmp_duckdb_path, capsys):
    """The single-name rule, for every name (the owner's answer: "a COMPLETE empty book keeps the pinned
    single-name rule"): an account closed out by hand is planned again, as PENDING proposals, and says so."""
    gateway, sdk = _the_sleeve_journaled(tmp_duckdb_path, lambda **evidence: snapshot([], **evidence))
    state = sleeve_state('s2p', gateway)
    assert state.holdings == {} and list(state.warnings) == [
        'AAPL: journal holds 25 but IB shows none — treated as flat',
        'MSFT: journal holds 7 but IB shows none — treated as flat']
    code, _ = _run(gateway, ['propose', str(write_targets(tmp_path, make_doc())), '--today', '2026-09-29'], capsys)
    assert code == 0 and sorted(sdk.proposed) == [('BUY', 7.0, 'MSFT'), ('BUY', 25.0, 'AAPL')]


@pytest.mark.parametrize('book, holdings, warned', [
    ([line('MSFT', 7.0)], {'MSFT': 7}, ['AAPL: journal holds 25 but IB shows none — treated as flat']),
    ([line('AAPL', 0.0), line('MSFT', 7.0)], {'MSFT': 7}, ['AAPL: journal holds 25 but IB shows none — treated as flat']),
    ([line('AAPL', 10.0), line('MSFT', 7.0)], {'AAPL': 10, 'MSFT': 7}, ['AAPL: journal holds 25, IB shows 10 — using 10']),
    ([line('AAPL', 60.0), line('MSFT', 7.0), line('TSLA', 3.0)], {'AAPL': 25, 'MSFT': 7}, []),     # outside shares
])
def test_a_complete_book_is_read_as_before_absent_is_flat_less_clamps_more_is_outside(
        tmp_duckdb_path, book, holdings, warned):
    gateway, _ = _the_sleeve_journaled(tmp_duckdb_path, lambda **evidence: snapshot(book, **evidence))
    state = sleeve_state('s2p', gateway)
    assert (state.holdings, list(state.warnings)) == (holdings, warned)


# ---------------------------------------------------------------------------
# Rule 3 - the planner itself refuses, whatever gateway handed the book over
# ---------------------------------------------------------------------------

FAKE_PRICES = {'AAPL': 200.0, 'MSFT': 400.0, 'NVDA': 120.0}


def _plan_through_a_fake(journal, book, weights):
    gateway = FakeGateway(fills={'s2p': dict(journal)}, positions=dict(book), prices=FAKE_PRICES)
    return gateway, lambda: make_plan(validate_targets(make_doc(weights=weights)), gateway, today=TODAY, band_pct=0.0)


@pytest.mark.parametrize('size', NOT_A_SIZE, ids=repr)
@pytest.mark.parametrize('weights', [{'AAPL': 0.5, 'MSFT': 0.28}, {'MSFT': 0.28}], ids=['still targeted', 'left the targets'])
def test_a_held_name_whose_size_is_not_a_number_refuses_the_plan_as_ib_unreadable(size, weights):
    """Journal 25 AAPL, the book's AAPL is not a number. Before: "IB shows none", and a targeted AAPL
    was BUY 25 again. None and text ended as a TypeError, or as a refusal that blamed the JOURNAL."""
    gateway, plan = _plan_through_a_fake({'AAPL': 25.0, 'MSFT': 7.0}, {'AAPL': size, 'MSFT': 7.0}, weights)
    with pytest.raises(Refusal) as refusal:
        plan()
    assert refusal.value.code == 'IB_UNREADABLE'
    assert f'AAPL: the journal holds 25 and IB reports a position size of {size!r}' in refusal.value.message
    assert 'price' not in gateway.method_names                # nothing priced, nothing sized
    with pytest.raises(Refusal) as refusal:                  # ... and `status` reads the same state
        sleeve_state('s2p', gateway)
    assert refusal.value.code == 'IB_UNREADABLE'


@pytest.mark.parametrize('size', NOT_A_SIZE, ids=repr)
def test_a_targeted_name_the_sleeve_does_not_hold_whose_size_is_not_a_number_refuses_the_plan(size):
    """NVDA is a new target; the account holds some NVDA outside the sleeve, of a size nobody could read.
    Before: `max(nan - held, 0.0)` is NaN, every comparison with it is False, and the BUY's
    position-limit flag was silently dropped."""
    gateway, plan = _plan_through_a_fake({'MSFT': 7.0}, {'MSFT': 7.0, 'NVDA': size}, {'MSFT': 0.28, 'NVDA': 0.12})
    with pytest.raises(Refusal) as refusal:
        plan()
    assert refusal.value.code == 'IB_UNREADABLE' and f'NVDA ({size!r})' in refusal.value.message
    assert 'price' not in gateway.method_names


@pytest.mark.parametrize('size', NOT_A_SIZE, ids=repr)
def test_an_unreadable_size_for_a_name_neither_held_nor_targeted_does_not_refuse_the_plan(size):
    """Outside shares of a name that is none of the sleeve's business (TSLA): the planner that was handed
    the book plans exactly as if the row were not there. (The production adapter refuses such a book
    before the planner sees it - rule 2; this is the planner alone.)"""
    journal, weights = {'AAPL': 25.0, 'MSFT': 5.0}, {'AAPL': 0.5, 'MSFT': 0.28}
    _, with_the_row = _plan_through_a_fake(journal, {'AAPL': 30.0, 'MSFT': 5.0, 'TSLA': size}, weights)
    _, without_it = _plan_through_a_fake(journal, {'AAPL': 30.0, 'MSFT': 5.0}, weights)
    assert with_the_row() == without_it()
    assert [(o.action, o.quantity, o.symbol) for o in with_the_row().orders] == [('BUY', 2, 'MSFT')]


def test_control_the_same_sleeve_with_a_readable_book_is_planned():
    _, plan = _plan_through_a_fake({'AAPL': 25.0, 'MSFT': 7.0}, {'AAPL': 25.0, 'MSFT': 7.0}, {'MSFT': 0.28})
    assert [(o.action, o.quantity, o.symbol) for o in plan().orders] == [('SELL', 25, 'AAPL')]


# ---------------------------------------------------------------------------
# For all journals, books, completeness flags and targets, through the production adapter
# ---------------------------------------------------------------------------

NAMES = ['AAPL', 'MSFT', 'NVDA']
_sizes = st.one_of(st.floats(-20.0, 800.0, allow_nan=False, allow_infinity=False),
                   st.sampled_from([NAN, INF, -INF, None, 'n/a', 0.0, 25.0]))
_books = st.lists(st.tuples(st.sampled_from(NAMES), _sizes), max_size=5)
_flags = st.sampled_from([True, True, True, False, None, MISSING, 'true', 1])
_journals = st.dictionaries(st.sampled_from(NAMES), st.floats(-50.0, 600.0, allow_nan=False, allow_infinity=False),
                            max_size=3)
_weights = st.dictionaries(st.sampled_from(NAMES), st.sampled_from([0.05, 0.125, 0.25]), min_size=1, max_size=3)


class _JournalOf(SdkGateway):
    """The production adapter, with the journal's sums handed in (no database per example)."""

    def __init__(self, sdk, journal):
        super().__init__(sdk)
        self._journal = dict(journal)

    def sleeve_holdings(self, sleeve):
        return dict(self._journal)

    def sleeve_fills(self, sleeve):                          # the planner reads the journal's ROWS (D125)
        return [journaled(f'handed-in:{name}', name, shares, sleeve=sleeve) for name, shares in self._journal.items()]

    def splits_for(self, tickers):                           # ... and the split history: none recorded
        return {}


def _readable(size) -> bool:
    return isinstance(size, (int, float)) and math.isfinite(size)


@settings(max_examples=300, deadline=None)
@example(journal={'AAPL': 50.0}, book=[('AAPL', NAN)], flag=True, weights={'AAPL': 0.25})        # the register's case
@example(journal={'AAPL': 25.0, 'MSFT': 7.0}, book=[], flag=False, weights={'AAPL': 0.25})        # the empty read
@example(journal={'AAPL': 25.0}, book=[('AAPL', 25.0)], flag='true', weights={'AAPL': 0.25})
@example(journal={'AAPL': 25.0}, book=[('AAPL', 25.0), ('AAPL', None)], flag=True, weights={'MSFT': 0.25})
@example(journal={}, book=[('NVDA', INF)], flag=True, weights={'AAPL': 0.25})
@given(journal=_journals, book=_books, flag=_flags, weights=_weights)
def test_a_plan_is_refused_or_holds_at_most_the_journal_and_a_finite_broker_size(journal, book, flag, weights):
    sdk = _Sdk(snapshot([line(name, size) for name, size in book], complete=flag))
    targets = validate_targets(make_doc(weights=weights, capital_usd=60_000.0))
    try:
        plan = make_plan(targets, _JournalOf(sdk, journal), today=TODAY, band_pct=0.0)
    except Refusal as refusal:
        assert refusal.code == 'IB_UNREADABLE' or (flag is True and all(_readable(size) for _, size in book)), refusal
        return
    assert flag is True, 'planned on a position read that was not complete'
    assert all(_readable(size) for _, size in book), 'planned on a stock row without a size'
    shown = {name: sum(size for row, size in book if row == name) for name in {row for row, _ in book}}
    for name, shares in plan.holdings.items():
        assert 1 <= shares <= journal[name] and shares <= shown[name]
    for order in plan.sells:
        assert order.quantity <= plan.holdings[order.symbol]


# ---------------------------------------------------------------------------
# The fake's own book: what the other files of the suite hand the adapter
# ---------------------------------------------------------------------------

def test_the_shared_fake_serves_its_frame_as_the_snapshots_book_and_no_frame_as_an_incomplete_read():
    frame = pd.DataFrame([{'symbol': 'AAPL', 'secType': 'STK', 'position': 25.0},
                          {'symbol': 'EUR', 'secType': 'CASH', 'position': 20_000.0}])
    assert SdkGateway(FakeMMR([], frame, {})).stock_positions() == {'AAPL': 25.0}
    assert SdkGateway(FakeMMR([], pd.DataFrame(), {})).stock_positions() == {}
    with pytest.raises(ConnectionError, match='not complete'):
        SdkGateway(FakeMMR([], None, {})).stock_positions()
    with pytest.raises(AssertionError, match='gateway touched MMR.positions'):
        FakeMMR([], frame, {}).positions()
