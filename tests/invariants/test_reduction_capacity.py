"""Invariant of record: what the working reductions on a position reserve.

``test_reduction_coordination.py`` says what an exit may do to OTHER working
orders (displace its own class, never another's). Every one of those decisions
starts from one number — how many shares the working orders on that side can
still execute — and this file states what that number must be:

  1. A working order reserves at least what it can still execute: its
     unfilled quantity, and the remainder the broker last reported, whichever
     is larger. It never reserves more than that.
  2. A report that cannot be believed (not a finite number, negative, or
     IBKR's unset sentinel) is UNKNOWN. It is never read as a quantity — not
     as a large one, and not as zero.
  3. A book of working orders reserves the largest quantity that can execute
     under ANY fill scenario the one-cancels-all rules allow: orders that can
     all fill add up; of the members of a blocking group (ocaType 1 or 2) only
     one fills. A group with no overfill protection (ocaType 3) is not
     blocking.
  4. That number does not depend on the order in which the broker lists the
     orders, and adding a working order never frees a share.

Reserving LESS than can execute is the harm: an exit placed beside working
orders that together exceed the position sells (or buys back) more than is
held. Reserving more defers or shrinks an exit that had room, which is why 1
and 3 are equalities and not just lower bounds.

  5. So no book of working orders lets an exit oversell: what the exit sends
     plus the most the book can still execute never exceeds the position, and
     an exit that fits beside that worst case is not shrunk. Stated at the
     REAL sink, on a long and on a short position.

The decisions are the pure ``trader.trading.reduction_capacity`` functions
(contracted, CrossHair-checked, mutation-tested). Properties 1 and 2 are also
stated through ``executioner._working_reduction_quantity`` on real ib_async
``Trade`` objects, which is how every caller reaches them; property 5 runs
``TradeExecutioner.subscribe_place_order_direct`` on the review harness (real
Trader, coordinator, reservation journal and tracker; only the IB adapter
replaced).

Field origin (assessment of 2026-12-10, register gap G05): the arithmetic was
a closure inside the coordinator. Summing replaced by taking the maximum
passed 717 tests (stops of 60 and 40 on 100 held, a third SELL 30 placed: 130
working against 100); the group branch was executed by no test; the reported
remainder and the sentinel clause could each be deleted unnoticed. Each is
pinned below as a regression.

Arithmetic. Quantities here are multiples of 1/8 share unless a test says
otherwise, so every sum is exact in binary floating point and the equalities
are exact. One property (``..._on_arbitrary_doubles``) covers the rest of the
doubles with an explicit allowance for rounding; the contract on
``reserved_capacity`` states the same bounds.
"""
import asyncio
import itertools
import math
import pathlib
import sys
import tempfile
from decimal import Decimal
from fractions import Fraction

import pytest
from hypothesis import HealthCheck, event, given, settings, strategies as st
from ib_async import Order, OrderStatus, Stock, Trade

from review.test_review_order_contract import _coordinated_trader, _stock
from trader.common.ib_compat import new_market_order
from trader.trading.approved_order import ExitReason, mint_approved_order
from trader.trading.executioner import _working_reduction_quantity
from trader.trading.reduction_capacity import is_blocking, reserved_capacity, working_quantity

_SETTINGS = settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.too_slow])

UNSET = sys.float_info.max           # ib_async's UNSET_DOUBLE: finite, positive, and not a quantity


# ---------------------------------------------------------------------------
# Generators
# ---------------------------------------------------------------------------

_EIGHTHS = st.integers(min_value=0, max_value=80_000).map(lambda n: n / 8)        # 0 .. 10,000 shares, exact
_BELIEVABLE = st.one_of(_EIGHTHS, st.floats(min_value=0, max_value=1e12, allow_nan=False),
                        st.sampled_from([0.0, 5e-324, 1e-9, 0.1, 1 / 3, 33.3, 1e15, 1.7976931348623155e308]))
_UNBELIEVABLE = st.one_of(
    st.sampled_from([float('nan'), float('inf'), float('-inf'), UNSET, -UNSET, -5e-324, -0.125, -1.0]),
    st.floats(max_value=0, exclude_max=True, allow_nan=False))

# The ocaType values IB defines (0 = not in a group, 1 = cancel with block,
# 2 = reduce with block, 3 = reduce without block), and group names.
_OCA_TYPES = st.sampled_from([0, 1, 1, 2, 3])
_GROUPS = st.sampled_from(['', 'bracket-7', 'bracket-7', 'g2', 'G2'])
_BOOK = st.lists(st.tuples(_EIGHTHS, _GROUPS, _OCA_TYPES), max_size=7)


def _alternatives(book):
    """Blocking groups of a book, written from IB's definition, not from the
    implementation: {group name: [quantities]} for ocaType 1 and 2."""
    groups = {}
    for quantity, group, oca_type in book:
        if group != '' and oca_type in (1, 2):
            groups.setdefault(group, []).append(quantity)
    return groups


def _worst_case_fill(book):
    """The largest quantity that can execute, by ENUMERATING every scenario:
    each order outside a blocking group fills in full, and in each blocking
    group exactly one member fills (any of them). Exact arithmetic."""
    independent = sum(Fraction(q) for q, group, oca_type in book
                      if not (group != '' and oca_type in (1, 2)))
    groups = list(_alternatives(book).values())
    scenarios = itertools.product(*groups) if groups else [()]
    return max(independent + sum(Fraction(q) for q in filled) for filled in scenarios)


# ---------------------------------------------------------------------------
# 1. One working order reserves what it can still execute, no less, no more
# ---------------------------------------------------------------------------

@_SETTINGS
@given(total=_BELIEVABLE, filled=_BELIEVABLE, remaining=_BELIEVABLE)
def test_a_working_order_reserves_what_it_can_still_execute(total, filled, remaining):
    reserved = working_quantity(total, filled, remaining)
    assert reserved >= 0.0
    assert reserved >= total - filled, 'reserved less than the unfilled quantity'
    assert reserved >= remaining, 'reserved less than the broker reports as remaining'
    assert reserved <= max(total, remaining), 'reserved more than either estimate allows'
    assert reserved == max(0.0, total - filled, remaining)


@_SETTINGS
@given(total=_EIGHTHS, data=st.data())
def test_an_order_reported_consistently_reserves_exactly_its_remainder(total, data):
    """When the status agrees with the order (remaining == total - filled),
    that remainder is the reservation; a fully filled order reserves nothing."""
    filled = data.draw(st.integers(min_value=0, max_value=int(total * 8))) / 8
    assert working_quantity(total, filled, total - filled) == total - filled
    assert working_quantity(total, total, 0.0) == 0.0


# ---------------------------------------------------------------------------
# 2. An unbelievable report is UNKNOWN, never a quantity
# ---------------------------------------------------------------------------

@_SETTINGS
@given(values=st.tuples(_BELIEVABLE, _BELIEVABLE, _BELIEVABLE), bad=_UNBELIEVABLE,
       where=st.integers(min_value=0, max_value=2))
def test_an_unbelievable_report_is_never_read_as_a_quantity(values, bad, where):
    report = list(values)
    report[where] = bad
    with pytest.raises(RuntimeError, match='UNKNOWN'):
        working_quantity(*report)


def _trade(total, filled, remaining):
    order = Order(orderId=7, action='SELL', orderType='STP', auxPrice=8, totalQuantity=total)
    return Trade(Stock('AUDIT', 'SMART', 'USD', conId=100), order,
                 OrderStatus(orderId=7, status='Submitted', filled=filled, remaining=remaining))


_DECIMALS = st.decimals(min_value=Decimal(0), max_value=Decimal(10_000), places=3)


@_SETTINGS
@given(total=_DECIMALS, filled=st.one_of(st.none(), _DECIMALS), remaining=st.one_of(st.none(), _DECIMALS))
def test_through_a_real_trade_nothing_reported_yet_reserves_the_whole_order(total, filled, remaining):
    """As ib_async 3 delivers it: Decimals, and ``None`` for a status field TWS
    has not reported. An unreported field never REDUCES the reservation: with
    no fill reported the whole order works."""
    reserved = _working_reduction_quantity(_trade(total, filled, remaining))
    assert type(reserved) is float
    assert reserved >= float(total) - float(filled or 0)
    assert reserved >= float(remaining or 0)
    if filled is None:
        assert reserved >= float(total)


@_SETTINGS
@given(filled=st.one_of(st.none(), _DECIMALS), remaining=st.one_of(st.none(), _DECIMALS),
       total=st.sampled_from([None, float('nan'), float('inf'), UNSET, -1, 'x']))
def test_through_a_real_trade_an_order_with_no_readable_quantity_is_unknown(filled, remaining, total):
    trade = _trade(Decimal(1), filled, remaining)
    trade.order.totalQuantity = total
    with pytest.raises(RuntimeError, match='UNKNOWN'):
        _working_reduction_quantity(trade)


@_SETTINGS
@given(total=_DECIMALS, good=st.one_of(st.none(), _DECIMALS), field=st.sampled_from(['filled', 'remaining']),
       bad=st.sampled_from([float('nan'), float('inf'), UNSET, Decimal(repr(UNSET)), Decimal('-0.001'), -1.0, 'x']))
def test_through_a_real_trade_an_unbelievable_status_is_unknown(total, good, field, bad):
    trade = _trade(total, good, good)
    setattr(trade.orderStatus, field, bad)
    with pytest.raises(RuntimeError, match='UNKNOWN'):
        _working_reduction_quantity(trade)


# ---------------------------------------------------------------------------
# 3. A book reserves the worst case over every fill scenario
# ---------------------------------------------------------------------------

# The classification, as an exhaustive table over IB's four OCA types and
# "names a group or not". Written out literally: this IS the rule.
_BLOCKING_TABLE = {
    ('', 0): False, ('', 1): False, ('', 2): False, ('', 3): False,
    ('bracket-7', 0): False,      # a group name with no OCA type is not a group
    ('bracket-7', 1): True,       # cancel the others, with block
    ('bracket-7', 2): True,       # reduce the others, with block
    ('bracket-7', 3): False,      # reduce WITHOUT block: both can fill
}


@pytest.mark.parametrize('group, oca_type', sorted(_BLOCKING_TABLE))
def test_only_a_named_group_of_type_1_or_2_holds_alternatives(group, oca_type):
    assert is_blocking(group, oca_type) is _BLOCKING_TABLE[(group, oca_type)]


@_SETTINGS
@given(group=st.text(max_size=12), oca_type=st.integers(min_value=-5, max_value=12))
def test_no_other_group_or_type_is_ever_blocking(group, oca_type):
    assert is_blocking(group, oca_type) == (group != '' and oca_type in (1, 2))


@_SETTINGS
@given(book=_BOOK)
def test_a_book_reserves_the_largest_quantity_any_fill_scenario_can_execute(book):
    groups = _alternatives(book)
    event(f'orders: {min(len(book), 4)}{"+" if len(book) > 4 else ""}')
    event(f'blocking groups: {len(groups)}; with 2+ members: {sum(len(m) > 1 for m in groups.values())}')
    assert Fraction(reserved_capacity(book)) == _worst_case_fill(book)


@_SETTINGS
@given(quantities=st.lists(_EIGHTHS, max_size=8), oca_type=st.sampled_from([0, 3]),
       group=st.sampled_from(['', 'bracket-7']))
def test_orders_that_can_all_execute_reserve_their_sum(quantities, oca_type, group):
    """No group, a group name with no type, or a type-3 group: every order can
    fill, so every share of every order is reserved."""
    book = [(q, group, oca_type) for q in quantities]
    assert Fraction(reserved_capacity(book)) == sum(Fraction(q) for q in quantities)


@_SETTINGS
@given(quantities=st.lists(_EIGHTHS, min_size=1, max_size=8), types=st.data())
def test_alternatives_reserve_their_largest_member(quantities, types):
    book = [(q, 'bracket-7', types.draw(st.sampled_from([1, 2]))) for q in quantities]
    assert reserved_capacity(book) == max(quantities)


def test_an_empty_book_reserves_nothing():
    assert reserved_capacity([]) == 0.0


# ---------------------------------------------------------------------------
# 4. Listing order does not matter; another working order never frees a share
# ---------------------------------------------------------------------------

@_SETTINGS
@given(book=_BOOK, data=st.data())
def test_the_reservation_does_not_depend_on_the_order_the_broker_lists_orders_in(book, data):
    shuffled = data.draw(st.permutations(book))
    assert reserved_capacity(shuffled) == reserved_capacity(book)


@_SETTINGS
@given(book=_BOOK, extra=st.tuples(_EIGHTHS, _GROUPS, _OCA_TYPES), where=st.integers(min_value=0, max_value=7))
def test_another_working_order_never_frees_a_share(book, extra, where):
    before = reserved_capacity(book)
    grown = list(book)
    grown.insert(min(where, len(grown)), extra)
    after = reserved_capacity(grown)
    assert after >= before
    assert after <= before + extra[0], 'one more order reserved more than its own quantity'


@_SETTINGS
@given(book=st.lists(st.tuples(_BELIEVABLE, _GROUPS, _OCA_TYPES), max_size=7))
def test_the_bounds_hold_on_arbitrary_doubles(book):
    """Not only eighths: any finite non-negative quantities. Never less than a
    single order, never less than the orders that can all execute, never more
    than every order in full — the last two up to float rounding (n ulps)."""
    reserved = reserved_capacity(book)
    assert all(reserved >= quantity for quantity, _group, _type in book)
    if not math.isfinite(reserved):
        return                                    # the doubles overflowed: nothing finite to bound
    allowance = Fraction(len(book) + 2, 2 ** 52)
    additive = sum(Fraction(q) for q, group, oca_type in book if not (group != '' and oca_type in (1, 2)))
    everything = sum(Fraction(q) for q, _group, _type in book)
    assert Fraction(reserved) >= additive * (1 - allowance)
    assert Fraction(reserved) <= everything * (1 + allowance)
    assert abs(Fraction(reserved) - _worst_case_fill(book)) <= _worst_case_fill(book) * allowance


# ---------------------------------------------------------------------------
# 5. The harm itself, at the real sink: no book lets an exit oversell
# ---------------------------------------------------------------------------

def _competing(account, order_id, quantity, group, oca_type, action, owner):
    """Another owner's working order as the session reports it."""
    quantity = Decimal(quantity.numerator) / Decimal(quantity.denominator)
    order = Order(orderId=order_id, clientId=3, permId=7000 + order_id, action=action, totalQuantity=quantity,
                  orderType='STP', auxPrice=8, account=account, orderRef=owner, tif='GTC',
                  ocaGroup=group, ocaType=oca_type)
    return Trade(Stock('AUDIT', 'SMART', 'USD', conId=100), order,
                 OrderStatus(orderId=order_id, permId=7000 + order_id, status='Submitted',
                             filled=Decimal(0), remaining=quantity))


_SHARES = st.integers(min_value=1, max_value=1600).map(lambda n: Fraction(n, 8))


@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(book=st.lists(st.tuples(_SHARES, _GROUPS, _OCA_TYPES), min_size=1, max_size=6),
       slack=st.integers(min_value=-160, max_value=1600).map(lambda n: Fraction(n, 8)),
       requested=_SHARES, short=st.booleans(), exit_owner=st.sampled_from(['global', 'orb_x']))
def test_no_book_of_working_orders_lets_an_exit_oversell_the_position(book, slack, requested, short, exit_owner):
    """Through the real coordinator on the review harness (real Trader,
    executioner, reservation journal, tracker; only the IB adapter replaced).

    For ALL books of another owner's working orders, on a long or a short
    position: whatever the exit sends fits beside the most the book can still
    execute under any fill scenario — the two together never exceed the
    position. And the other half — an exit that fits beside that worst case
    goes out whole: the reservation is not allowed to be merely "large
    enough"."""
    worst = _worst_case_fill([(float(q), group, oca_type) for q, group, oca_type in book])
    held = max(Fraction(1, 8), worst + slack)
    action = 'BUY' if short else 'SELL'
    foreign_owner = 'orb_googl' if exit_owner == 'global' else 'proposal'
    event(f'the exit {"fits" if requested + worst <= held else "does not fit"}; short: {short}')

    async def run(directory):
        trader = _coordinated_trader(pathlib.Path(directory), held=float(-held if short else held))
        try:
            trades = [_competing(trader.ib_account, 9001 + i, quantity, group, oca_type, action, foreign_owner)
                      for i, (quantity, group, oca_type) in enumerate(book)]
            trader.client.ib.openTrades = lambda: list(trades)
            order = new_market_order(action, float(requested), account=trader.ib_account, tif='DAY',
                                     orderRef=exit_owner)
            observable = await trader.executioner.subscribe_place_order_direct(mint_approved_order(
                _stock(), order, is_exit=True, exit_reason=ExitReason.POSITION_CLASSIFIED))
            observable.subscribe(on_next=lambda _trade: None, on_error=lambda _error: None)
            assert trader.client.ib.cancelOrder.call_count == 0, "another owner's working order was cancelled"
            return sum(Fraction(float(t.order.totalQuantity)) for t in trader.placed)
        finally:
            trader.order_tracker.close(timeout=1)
            journal = getattr(trader, '_server_order_journal', None)
            if journal is not None:
                journal.journal.close()

    with tempfile.TemporaryDirectory(prefix='spec-capacity-') as directory:
        sent = asyncio.run(run(directory))

    # Whatever is sent fits beside the worst case. (A book that by itself
    # already covers or exceeds the position is not this exit's doing; then
    # the exit must add nothing.)
    assert sent == 0 or sent + worst <= held, (
        f'{float(sent)} sent beside {float(worst)} that can still execute, against {float(held)} held')
    if requested + worst <= held:
        assert sent == requested, f'an exit that fits ({float(requested)}) went out as {float(sent)}'


# ---------------------------------------------------------------------------
# Pinned regressions (register G05; skeptic catalogues S06 and S12)
# ---------------------------------------------------------------------------

def test_regression_independent_orders_counted_by_their_largest():
    """S06:M12 — ``independent += qty`` -> ``max(independent, qty)`` passed 717
    tests: stops of 60 and 40 on 100 held, then a third SELL 30 fits (130
    working against 100)."""
    assert reserved_capacity([(60.0, '', 0), (40.0, '', 0)]) == 100.0
    assert reserved_capacity([(40.0, '', 0), (60.0, '', 0)]) == 100.0


def test_regression_only_the_last_order_counted():
    """S06 'only the last order counts' — ``independent = qty`` passed 325 tests."""
    assert reserved_capacity([(60.0, '', 0), (40.0, '', 0), (5.0, '', 0)]) == 105.0


def test_regression_a_type_3_group_treated_as_blocking():
    """S06 'ocaType 3 treated as blocking' — the branch was executed by no
    test. Type 3 reduces siblings WITHOUT blocking: both can fill."""
    assert not is_blocking('bracket-7', 3)
    assert reserved_capacity([(60.0, 'bracket-7', 3), (40.0, 'bracket-7', 3)]) == 100.0
    assert reserved_capacity([(60.0, 'bracket-7', 1), (40.0, 'bracket-7', 2)]) == 60.0


def test_regression_the_reported_remainder_dropped():
    """S06:M13 / S12:D27-M7a — ``max(0, total - filled, remaining)`` ->
    ``max(0, total - filled)``: a stop this session knows as 60 that was raised
    to 100 at the broker reserved 60."""
    assert working_quantity(60.0, 0.0, 100.0) == 100.0
    assert _working_reduction_quantity(_trade(Decimal(60), Decimal(0), Decimal(100))) == 100.0


def test_regression_the_unset_sentinel_believed():
    """S06:M14 / S12:D27-M64 — the ``>= sys.float_info.max`` clause deleted.
    The sentinel is finite and positive: as a fill it makes a working order
    reserve nothing, as a remainder it reserves 1.8e308 shares."""
    for report in ((100.0, UNSET, 0.0), (100.0, 0.0, UNSET), (UNSET, 0.0, 0.0)):
        with pytest.raises(RuntimeError, match='UNKNOWN'):
            working_quantity(*report)
    for field in ('filled', 'remaining'):
        trade = _trade(Decimal(100), Decimal(0), Decimal(100))
        setattr(trade.orderStatus, field, UNSET)
        with pytest.raises(RuntimeError, match='UNKNOWN'):
            _working_reduction_quantity(trade)
