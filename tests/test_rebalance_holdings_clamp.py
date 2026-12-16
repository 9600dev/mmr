"""The sleeve's holdings clamp (trader/rebalance/plan.reconcile_holdings).

A sleeve holds ``floor(min(journal, IB))`` shares of a name; a broker size of zero or less, and a name
the book does not list, is "IB shows none"; a size that is PRESENT and not a finite number is refused
(``BrokerSizeUnreadable`` - BUG-18, decision 44). Before that refusal the clamp alone stood between such
a size and the sleeve's inventory, as one conjunct in one ``if``:

    if not math.isfinite(broker_qty) or broker_qty <= 0:

and until this file nothing failed when it was deleted (gap register G39, S14-D12): ``min(25.0, nan)``
is 25.0 and ``nan <= 0`` is False, so with the guard gone a size IB could not report is held in full and a
name that left the targets is SOLD against it.

These tests were written against the inline expression, before the clamp was handed to the contracted
kernel (``order_math.reducible_quantity``), and they pass unchanged after: a table of exact outcomes, the
rule restated independently over every float, and the statement that the kernel and the inline expression
are one function on everything the planner can hand them.
"""
from __future__ import annotations

import math

import pytest
from hypothesis import example, given, settings, strategies as st

from rebalance_fakes import TODAY, FakeGateway, held, make_doc
from trader.rebalance.plan import BrokerSizeUnreadable, Refusal, make_plan, reconcile_holdings
from trader.rebalance.targets import validate_targets
from trader.trading.order_math import reducible_quantity

NAN = float('nan')
INF = float('inf')
ABSENT = object()
FLAT = 'journal holds 25 but IB shows none — treated as flat'


def _reconcile(journal, ib):
    return reconcile_holdings({'AAPL': journal}, {} if ib is ABSENT else {'AAPL': ib})


# ---------------------------------------------------------------------------
# Exact outcomes, one name
# ---------------------------------------------------------------------------
#
# Until the fix of BUG-18 (decision 44) the first test below said "treated as flat" of a size nobody
# could read as well - NaN, +inf, -inf - and the sleeve then bought the name again. Those three rows now
# raise; zero, a negative size and a name the book does not list stay "IB shows none" (the owner's
# answer keeps the single-name rule for a book that was read completely). The two "IB shows more: the
# sleeve's 25" rows of the next table STAND after the fix of BUG-19 (decision 44, 10 c): IB at a multiple
# of the journal with no split RECORDED is outside shares, as before, and never a refusal on the bare
# numbers. What changed is upstream of this function: the quantity it is handed is the journal in
# today's shares - each fill multiplied by the recorded splits executed after its trade date
# (trader.rebalance.splits, tests/test_rebalance_splits.py) - so after a recorded 2-for-1 split it is
# handed 50, not 25.

@pytest.mark.parametrize('ib', [0.0, -0.0, -3.0, ABSENT])
def test_a_broker_size_that_is_not_a_positive_finite_number_is_ib_shows_none(ib):
    assert _reconcile(25.0, ib) == ({}, [f'AAPL: {FLAT}'])


@pytest.mark.parametrize('ib', [NAN, INF, -INF, None, 'n/a', ''])
def test_a_broker_size_that_is_not_a_number_is_refused_and_names_the_name(ib):
    """NaN is what the runtime's snapshot holds for a position reported without a size; +inf is no size
    either; None and text cannot be converted at all (they used to end as a TypeError, or as a refusal
    that blamed the JOURNAL)."""
    with pytest.raises(BrokerSizeUnreadable) as refused:
        _reconcile(25.0, ib)
    assert str(refused.value) == (f'AAPL: the journal holds 25 and IB reports a position size of {ib!r}, '
                                  f'which is not a finite number')
    assert isinstance(refused.value, ValueError)             # the spec's P8 reads a ValueError as "refused"


@pytest.mark.parametrize('ib', [NAN, INF, -INF, None, 'n/a'])
def test_an_unreadable_size_for_a_name_the_journal_does_not_hold_is_not_this_sleeves(ib):
    """Outside shares, a journal that is flat or net short in the name: the size is never read."""
    assert reconcile_holdings({'AAPL': 25.0}, {'AAPL': 30.0, 'MSFT': ib}) == ({'AAPL': 25}, [])
    assert reconcile_holdings({'AAPL': 25.0, 'MSFT': 0.0}, {'AAPL': 30.0, 'MSFT': ib}) == ({'AAPL': 25}, [])
    assert reconcile_holdings({'MSFT': -5.0}, {'MSFT': ib})[0] == {}


@pytest.mark.parametrize('journal, ib, holding, warnings', [
    (25.0, 25.0, {'AAPL': 25}, []),
    (25.7, 30.0, {'AAPL': 25}, None),                                   # fractional journal: whole shares
    (1.0, 1.0, {'AAPL': 1}, []),                                        # one share is a holding
    (1.9, 1.0, {'AAPL': 1}, ['AAPL: journal holds 1.9, IB shows 1 — using 1']),
    (25.0, 10.0, {'AAPL': 10}, ['AAPL: journal holds 25, IB shows 10 — using 10']),
    (25.0, 24.5, {'AAPL': 24}, ['AAPL: journal holds 25, IB shows 24.5 — using 24']),
    (25.0, 0.5, {}, ['AAPL: journal holds 25, IB shows 0.5 — using 0']),
    (0.4, 30.0, {}, None),                                              # under one share: nothing held
    (25.0, 50.0, {'AAPL': 25}, None),                                   # IB shows more: the sleeve's 25
    (25.0, 1e300, {'AAPL': 25}, None),
])
def test_the_holding_is_the_whole_shares_of_the_smaller_of_journal_and_ib(journal, ib, holding, warnings):
    got, said = _reconcile(journal, ib)
    assert got == holding
    if warnings is not None:
        assert said == warnings


@pytest.mark.parametrize('journal', [0.0, -5.0])
def test_a_journal_that_holds_nothing_never_reaches_the_clamp(journal):
    for ib in (25.0, NAN, INF, ABSENT):
        assert _reconcile(journal, ib)[0] == {}


# ---------------------------------------------------------------------------
# The rule over every float, restated independently of the code
# ---------------------------------------------------------------------------

def _rule(journal: float, ib) -> int:
    """Whole shares the sleeve holds of one name: 0 unless both sides are above zero - and no answer at
    all (REFUSED) when the journal holds the name and the book's size for it is not a finite number."""
    if not (journal > 0):
        return 0
    if ib is ABSENT:
        return 0
    if not math.isfinite(ib):
        return REFUSED
    if not (ib > 0):
        return 0
    return math.floor(min(journal, ib))


REFUSED = -1


NAMES = ['AAA', 'BBB', 'CCC']
_journal_qty = st.one_of(st.floats(-50.0, 600.0, allow_nan=False, allow_infinity=False), st.integers(-3, 60).map(float))
_ib_qty = st.one_of(st.floats(-20.0, 800.0, allow_nan=False, allow_infinity=False), st.integers(-3, 60).map(float),
                    st.sampled_from([NAN, INF, -INF, 0.0, 1e300]), st.floats(allow_nan=True, allow_infinity=True))


@settings(max_examples=400, deadline=None)
@example(journal={'AAA': 25.0}, ib={'AAA': NAN})
@example(journal={'AAA': 25.0}, ib={'AAA': INF})
@example(journal={'AAA': 25.0}, ib={'AAA': -INF})
@example(journal={'AAA': 1.0}, ib={'AAA': 1.0})
@example(journal={'AAA': 25.0, 'BBB': 7.0}, ib={})
@given(journal=st.dictionaries(st.sampled_from(NAMES), _journal_qty, max_size=3),
       ib=st.dictionaries(st.sampled_from(NAMES), _ib_qty, max_size=3))
def test_holdings_follow_the_rule_for_every_journal_and_every_broker_book(journal, ib):
    expected = {name: _rule(journal[name], ib.get(name, ABSENT)) for name in journal}
    if REFUSED in expected.values():
        with pytest.raises(BrokerSizeUnreadable) as refused:
            reconcile_holdings(journal, ib)
        (name, _) = str(refused.value).split(':', 1)
        assert expected[name] == REFUSED, (journal, ib)
        return
    holdings, warnings = reconcile_holdings(journal, ib)
    assert holdings == {name: shares for name, shares in expected.items() if shares > 0}
    assert all(isinstance(shares, int) and shares > 0 for shares in holdings.values())
    for name, quantity in journal.items():
        shows_none = name not in ib or not ib[name] > 0
        said_flat = [w for w in warnings if w.startswith(f'{name}: ') and 'IB shows none' in w]
        assert len(said_flat) == (1 if quantity > 0 and shows_none else 0), (name, quantity, ib.get(name), warnings)


@settings(max_examples=400, deadline=None)
@example(journal=25.0, ib=NAN)
@example(journal=25.0, ib=INF)
@example(journal=25.0, ib=-INF)
@example(journal=25.0, ib=0.0)
@example(journal=1.0, ib=1.0)
@example(journal=5e-324, ib=5e-324)
@given(journal=st.floats(min_value=0.0, exclude_min=True, allow_nan=False, allow_infinity=False),
       ib=st.floats(allow_nan=True, allow_infinity=True))
def test_the_contracted_kernel_and_the_inline_clamp_are_one_function(journal, ib):
    """order_math.reducible_quantity(journal, ib) against the expression reconcile_holdings was written with,
    for every finite journal quantity above zero (the only kind that reaches the clamp) and EVERY broker
    float. 0.0 from the kernel is the inline guard's "IB shows none"."""
    inline_flat = not math.isfinite(ib) or ib <= 0
    kernel = reducible_quantity(journal, ib)
    assert (kernel <= 0) == inline_flat
    if not inline_flat:
        assert kernel == min(journal, ib)
        assert math.floor(kernel) == math.floor(min(journal, ib))


# ---------------------------------------------------------------------------
# Through the planner: what an unreadable size may and may not do
# ---------------------------------------------------------------------------

PRICES = {'AAPL': 200.0, 'MSFT': 400.0}


@pytest.mark.parametrize('unreadable', [NAN, INF, -INF])
def test_a_name_whose_broker_size_cannot_be_read_is_neither_held_nor_sold(unreadable):
    """AAPL left the targets. The journal says 25; IB's size for it is not a number. Selling 25 would be
    selling against a position nobody could read. (Refusing the whole plan is the other right answer:
    it is what BUG-18's fix may do, and this test does not stand in its way.)"""
    gateway = FakeGateway(fills=held(AAPL=25, MSFT=7), positions={'AAPL': unreadable, 'MSFT': 7}, prices=PRICES)
    try:
        plan = make_plan(validate_targets(make_doc(weights={'MSFT': 0.3})), gateway, today=TODAY)
    except Refusal:
        return
    assert plan.holdings == {'MSFT': 7}
    assert all(order.symbol != 'AAPL' for order in plan.orders)
    assert [w for w in plan.warnings if 'AAPL' in w] == [f'AAPL: {FLAT}']


def test_control_the_same_name_with_a_readable_size_is_sold_in_full():
    gateway = FakeGateway(fills=held(AAPL=25, MSFT=7), positions={'AAPL': 25, 'MSFT': 7}, prices=PRICES)
    plan = make_plan(validate_targets(make_doc(weights={'MSFT': 0.3})), gateway, today=TODAY)
    assert [(o.action, o.symbol, o.quantity) for o in plan.orders] == [('SELL', 'AAPL', 25)]


# ---------------------------------------------------------------------------
# NEW-WP-16-2: what the kernel's purity markers did to the process while a sleeve was reconciled
# ---------------------------------------------------------------------------
#
# Handing the clamp to ``order_math.reducible_quantity`` was right, for the reason at the top of this
# file, and it was not free. Until the contract fix R-01 (commit dcc47357) that function carried
# ``@deal.has()`` and ``@deal.pure``, and deal enforces them by replacing ``sys.stdout``, ``sys.stderr``
# and ``socket.socket`` for the whole PROCESS while the call runs; the inline ``min()`` it replaced did
# nothing of the kind. ``plan`` and ``propose`` therefore swapped the three once for every name the
# journal holds (measured 2026-12-14: 0, 1, 3 and 12 held names - 0, 1, 3 and 12 swaps), on top of the
# swaps for every name they sized, which ``order_math.whole_shares_for_notional`` and
# ``_floor_shares_for_notional`` (``@deal.has()`` each) made before this package. The defect was the
# kernel's markers and not the planner's call - R-01 removed them from all three functions, and the two
# tests below, strict xfails until then, hold: the first with ``reducible_quantity``'s alone gone, the
# second only with the sizing functions' as well. What bounded the harm meanwhile is pinned in
# tests/test_rebalance_contracts.py: the process the rebalancer runs in has one Python thread.

from test_rebalance_contracts import replaced_during    # noqa: E402 - the instrument; it is tested there


def test_a_journal_that_holds_nothing_reaches_no_contracted_call_and_nothing_is_swapped():
    """The control for the two tests below, written when they were strict xfails: no held name, no call
    of the kernel, and the watcher is quiet - so what it reported there was the kernel's doing and not
    the planner's own."""
    assert replaced_during(reconcile_holdings, ({'AAPL': 0.0, 'MSFT': -5.0}, {'AAPL': 25.0, 'MSFT': 7.0})) == []
    assert replaced_during(reconcile_holdings, ({}, {'AAPL': 25.0})) == []


# NEW-WP-16-2: a strict xfail until the contract fix R-01 (dcc47357) took the purity markers off reducible_quantity.
def test_reconciling_a_sleeves_holdings_leaves_the_process_streams_and_the_socket_class_alone():
    journal, book = {'AAPL': 25.0, 'MSFT': 7.0, 'NVDA': 4.0}, {'AAPL': 30.0, 'MSFT': 5.0}
    # not an assertion: under the strict xfail this test was, it would have read as the defect
    if reconcile_holdings(journal, book)[0] != {'AAPL': 25, 'MSFT': 5}:
        raise RuntimeError('the scenario is no longer three held names of which two are at the broker')
    assert replaced_during(reconcile_holdings, (journal, book)) == []


# NEW-WP-16-2: a strict xfail until the contract fix R-01 (dcc47357) took them off the two sizing functions as well.
def test_a_whole_plan_leaves_the_process_streams_and_the_socket_class_alone():
    """The clamp and the sizing together, as `plan` runs them (prices from a fake: the adapter's own
    marker was NEW-WP-16-1, pinned with the adapter)."""
    gateway = FakeGateway(fills=held(AAPL=25, MSFT=7), positions={'AAPL': 25, 'MSFT': 7}, prices=PRICES)
    targets = validate_targets(make_doc(weights={'MSFT': 0.3}))
    assert replaced_during(make_plan, (targets, gateway), {'today': targets.as_of}) == []
