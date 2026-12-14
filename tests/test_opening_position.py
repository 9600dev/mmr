"""The position an OPENING order is valued against (BUG-155; owner decision 72, 2026-12-13).

WHAT WAS WRONG. The concentration check judges an opening order on the
position it leaves: what is held, plus the order, plus what is already
working on its side (``Trader.aggregate_position_value``). "What is held" was
read with the exit classifier's reader, ``Trader._signed_position``, which
counts a position row that states NO size as 0.0. For the classifier that is
the safe answer - no order becomes an exit by it. For a valuation it is the
unsafe one: an add to a holding of unknown size was judged as if nothing were
held.

    account holds 100 of a 10.00 stock; BUY 100 worth 1,000
        the row states 100      (100 + 100) x 10.00 = 2,000   judged on 2,000
        the row states no size  (  0 + 100) x 10.00 = 1,000   judged on 1,000    <- BUG-155
        the read fails                                         NaN: refused

Such a row is what MMR's cache keeps when the last position message for the
instrument carried no size, and ``Trader.get_positions`` answers from the
cache before a connection's first positions sync and when the live read
raises.

WHAT HOLDS NOW (the owner's answer: "Opening side only: a row with no size is
unknown for opens; the sentinel row stays pinned"). The concentration check
has a reader of its own, ``Trader._opening_position``, over the pure,
contracted ``gate_valuation.opening_position``:

  * a row of the instrument with no size makes the position UNKNOWN (``None``):
    the exposure is NaN and the gate refuses the opening as unevaluable -
    exactly what a position read that fails already gives;
  * every other book is read as the classifier reads it - the same rows, the
    same arithmetic, in the same order - a size that is NaN, an infinity or
    IBKR's unset sentinel included;
  * the classifier's reader is not touched: ``_signed_position`` still says 0.0
    for a size-less row, and nothing that classifies an order, splits one or
    coordinates a reduction reads the new function.

This file is about the two functions and the number the gate is handed. What
reaches the broker on both order paths, and that no exit changes, is
tests/test_opening_position_order_paths.py.
"""
import logging
import math
import sys
from decimal import Decimal
from fractions import Fraction
from types import SimpleNamespace

import deal
import numpy as np
import pytest
from hypothesis import example, given, settings, strategies as st
from ib_async import Contract, Order, OrderStatus, Position, Trade

from trader.trading.gate_valuation import _added_in_order, _same_number, aggregate_exposure, opening_position
from trader.trading.executioner import WorkingOrdersUnreadableError
from trader.trading.trading_runtime import Trader

ACCOUNT = 'DU1'
AMD = Contract(secType='STK', conId=4391, symbol='AMD', exchange='SMART', currency='USD')
ELSEWHERE = Contract(secType='STK', conId=265598, symbol='AAPL', exchange='SMART', currency='USD')
NAN, INF = float('nan'), float('inf')
SENTINEL = sys.float_info.max           # IBKR's "unset", held as a size


def _same(a, b):
    """Equal, where NaN equals NaN - and None equals only None."""
    if a is None or b is None:
        return a is None and b is None
    try:
        if math.isnan(a) and math.isnan(b):
            return True
    except (TypeError, ValueError):
        pass
    return a == b


def _outcome(call):
    """What a call did: ('value', result) or ('raised', exception type)."""
    try:
        return ('value', call())
    except Exception as ex:
        return ('raised', type(ex))


def runtime(sizes=(), *, rows=None, working=()):
    """A bare Trader whose position read answers one row of AMD per entry of
    ``sizes`` (or exactly ``rows``) and whose session reports ``working``."""
    trader = object.__new__(Trader)
    trader.ib_account = ACCOUNT
    trader._submitted_trades = []
    answered = list(rows) if rows is not None else [Position(ACCOUNT, AMD, size, 10.0) for size in sizes]
    trader.get_positions = lambda: list(answered)
    trader.client = SimpleNamespace(ib=SimpleNamespace(openTrades=lambda: list(working)))
    return trader


def the_classifiers_reader_put_back(trader):
    """The tree before this change, on one trader: the concentration check
    read the exit classifier's figure, for the number and for whether the
    working-order book is read."""
    trader._opening_position_read = lambda conid: (trader._signed_position(conid),) * 2
    return trader


# ---------------------------------------------------------------------------
# The rule
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(('sizes', 'position'), [
    # every row states a size: their sum, as a float (ib_async hands Decimals)
    ([100.0], 100.0),
    ([Decimal('11')], 11.0),
    ([Decimal('-40.5')], -40.5),
    ([100, -40], 60.0),
    ([Decimal('100'), Decimal('-40'), 7], 67.0),
    ([0.1, 0.2, 0.3], 0.1 + 0.2 + 0.3),
    # a row that SAYS nothing is held is a statement, not a missing one
    ([0], 0.0),
    ([0.0], 0.0),
    ([-0.0], 0.0),
    ([Decimal('0')], 0.0),
    ([Decimal('0'), 25], 25.0),
    # no row of the instrument at all: flat
    ([], 0.0),
    # a row with no size: unknown, wherever it stands and whatever stands beside it
    ([None], None),
    ([100, None], None),
    ([None, 100], None),
    ([None, -40], None),
    ([None, None], None),
    ([0, None], None),
    ([Decimal('0'), None], None),
    ([None, NAN], None),
    ([INF, None], None),
    ([SENTINEL, None], None),
])
def test_what_an_opening_is_valued_against(sizes, position):
    answer = opening_position(sizes)
    assert _same(answer, position), answer
    assert answer is None or type(answer) is float


@pytest.mark.parametrize(('sizes', 'position'), [
    ([NAN], NAN),
    ([Decimal('NaN')], NAN),
    ([INF], INF),
    ([-INF], -INF),
    ([Decimal('Infinity')], INF),
    ([INF, -INF], NAN),                             # as the classifier's reader adds them
    ([SENTINEL], SENTINEL),                         # the sentinel row "stays pinned": a number, as there
    ([Decimal(repr(SENTINEL))], SENTINEL),
    ([-SENTINEL], -SENTINEL),
    ([SENTINEL, SENTINEL], INF),
    ([100, NAN], NAN),
])
def test_a_size_that_cannot_be_believed_is_read_as_the_classifier_reads_it(sizes, position):
    """Decision 72 changes ONE reading - a missing size - and for the opening
    side only. NaN, an infinity and the unset sentinel are read by both
    readers as before (NaN and an infinity already make the exposure NaN; the
    sentinel is BUG-146, which the same answer leaves pinned)."""
    assert _same(opening_position(sizes), position)
    assert _same(runtime(sizes)._signed_position(AMD.conId), position)
    assert _same(runtime(sizes)._opening_position(AMD.conId), position)


def test_the_sizes_are_added_in_order_not_summed():
    """Since Python 3.12 ``sum()`` compensates for rounding. That is a better
    sum and another number: the two readers of one position would differ in
    the last place, and "the classifier's own figure" would not be it."""
    sizes = [1e16, 1.0, -1e16]
    assert sum(sizes) == 1.0                        # what the builtin makes of them
    assert opening_position(sizes) == 0.0           # what adding them in order does
    assert runtime(sizes)._signed_position(AMD.conId) == 0.0
    tenths = [0.1] * 10
    assert opening_position(tenths) == runtime(tenths)._signed_position(AMD.conId) == 0.9999999999999999
    assert sum(tenths) == 1.0
    # ... and "in order" is from the first row to the last: the same three
    # sizes are 0.0 one way round and 1.0 the other.
    assert opening_position([1.0, 1e16, -1e16]) == runtime([1.0, 1e16, -1e16])._signed_position(AMD.conId) == 0.0
    assert opening_position([-1e16, 1e16, 1.0]) == runtime([-1e16, 1e16, 1.0])._signed_position(AMD.conId) == 1.0


# What a position row can state, and what a hand-built one can: a size, a zero,
# nothing, NaN, an infinity, the unset sentinel - as floats, ints and Decimals.
_a_size = st.one_of(
    st.integers(min_value=-1_000_000, max_value=1_000_000),
    st.floats(min_value=-1e9, max_value=1e9, allow_nan=False),
    st.decimals(min_value=Decimal('-50000'), max_value=Decimal('50000'), places=4),
    st.sampled_from([0, 0.0, -0.0, Decimal('0'), Decimal('-0'), 1e16, -1e16, 1.0, 5e-324, 0.1, 1e308,
                     NAN, Decimal('NaN'), INF, -INF, Decimal('Infinity'), Decimal('-Infinity'),
                     SENTINEL, -SENTINEL, Decimal(repr(SENTINEL)), Decimal('1.7976931348623157E308')]),
)
_sizes = st.lists(st.one_of(_a_size, _a_size, st.none()), max_size=6)


@settings(max_examples=600, deadline=None)
@given(sizes=_sizes)
@example(sizes=[1e16, 1.0, -1e16])
@example(sizes=[1.0, 1e16, -1e16])
@example(sizes=[None])
@example(sizes=[NAN])
@example(sizes=[0.0, None, NAN])
@example(sizes=[SENTINEL, SENTINEL, -INF])
def test_unknown_exactly_when_a_size_is_missing_and_the_classifiers_figure_otherwise(sizes):
    """The differential the unit is held to. ``Trader._signed_position`` - the
    exit classifier's reader, which the concentration check used until
    2026-12 - on a Trader whose position read answers these rows, against the
    new function on the same sizes:

      * a size is missing: unknown (the classifier's reader has a number);
      * none is missing: the very same number, to the last place.
    """
    answer = opening_position(sizes)
    classifier = runtime(sizes)._signed_position(AMD.conId)
    assert type(classifier) is float                # it always has a number
    if any(size is None for size in sizes):
        assert answer is None
    else:
        assert answer is not None and _same(answer, classifier), (answer, classifier)
    # ... and the Trader's reader is that function over the rows' sizes.
    assert _same(runtime(sizes)._opening_position(AMD.conId), answer)


@pytest.mark.parametrize('unconvertible', [Decimal('sNaN'), 'abc', 10 ** 400, [1], object()],
                         ids=['signalling NaN', 'text', 'an integer beyond a float', 'a list', 'an object'])
def test_a_size_that_is_not_a_number_at_all(unconvertible):
    """No wire message carries one: ib_async's decoder delivers a finite
    ``Decimal`` or nothing (tests/invariants/test_position_readers.py). For a
    hand-built row the classifier's reader raises the conversion's own error -
    and it is asked first on both order paths, so such an order never reaches
    the valuation. Asked directly, the new function is ``deal.safe`` and says
    so with a contract error whose cause is that same error; either way
    nothing is valued. With a size missing as well the answer is "unknown":
    the missing size is looked for first."""
    raised = _outcome(lambda: runtime([unconvertible])._signed_position(AMD.conId))
    assert raised[0] == 'raised' and raised[1] in (ValueError, TypeError, OverflowError)
    with pytest.raises(deal.RaisesContractError) as refused:
        opening_position([unconvertible])
    assert type(refused.value.__cause__) is raised[1]
    with pytest.raises(deal.RaisesContractError):
        runtime([unconvertible])._opening_position(AMD.conId)
    assert opening_position([unconvertible, None]) is None
    assert opening_position([None, unconvertible]) is None


# ---------------------------------------------------------------------------
# The contract
# ---------------------------------------------------------------------------

UNKNOWN_IFF_MISSING = ('the position an opening is valued against is unknown exactly when one of its rows '
                       'states no size')
THE_CLASSIFIERS_SUM = ('a position whose every row states a size is those sizes added as the exit classifier '
                       'adds them')


def _clauses_that_refuse(sizes, result):
    """The messages of the postconditions that refuse ``result`` as the
    function's answer for ``sizes``."""
    refused = []
    for contract in deal.introspection.get_contracts(opening_position):
        if not isinstance(contract, deal.introspection.Ensure):
            continue
        try:
            contract.validate(sizes, result=result)
        except deal.PostContractError:
            refused.append(contract.message)
    return sorted(refused)


@pytest.mark.parametrize(('sizes', 'wrong', 'refused_by'), [
    # BUG-155 itself: the size-less row skipped, the rest summed
    ([None], 0.0, [UNKNOWN_IFF_MISSING]),
    ([1000.0, None], 1000.0, [UNKNOWN_IFF_MISSING]),
    ([None, -40.0], -40.0, [UNKNOWN_IFF_MISSING]),
    # "not a number" is not "unknown": NaN is what a row whose size IS NaN reads as
    ([None], NAN, [UNKNOWN_IFF_MISSING]),
    ([100.0, None], NAN, [UNKNOWN_IFF_MISSING]),
    # unknown although every row states a size - an opening refused for nothing
    ([100.0], None, [UNKNOWN_IFF_MISSING]),
    ([], None, [UNKNOWN_IFF_MISSING]),
    ([0.0], None, [UNKNOWN_IFF_MISSING]),
    ([NAN], None, [UNKNOWN_IFF_MISSING]),
    # another number than the classifier's
    ([100.0, -40.0], 100.0, [THE_CLASSIFIERS_SUM]),             # the last row dropped
    ([100.0, -40.0], -40.0, [THE_CLASSIFIERS_SUM]),             # only the last row
    ([100.0, -40.0], 140.0, [THE_CLASSIFIERS_SUM]),             # sizes, not signed positions
    ([100.0, -40.0], -60.0, [THE_CLASSIFIERS_SUM]),             # the sign lost
    ([], 1.0, [THE_CLASSIFIERS_SUM]),
    ([0.0], 1.0, [THE_CLASSIFIERS_SUM]),
    ([1e16, 1.0, -1e16], 1.0, [THE_CLASSIFIERS_SUM]),           # sum(): compensated
    ([NAN], 0.0, [THE_CLASSIFIERS_SUM]),                        # NaN read as flat
    ([INF], SENTINEL, [THE_CLASSIFIERS_SUM]),
    ([SENTINEL], INF, [THE_CLASSIFIERS_SUM]),
    ([SENTINEL], 0.0, [THE_CLASSIFIERS_SUM]),                   # the sentinel read as flat: not this unit's
    # what is right is not refused
    ([None], None, []),
    ([100.0, None], None, []),
    ([100.0, -40.0], 60.0, []),
    ([], 0.0, []),
    ([NAN], NAN, []),
    ([INF, -INF], NAN, []),
    ([SENTINEL], SENTINEL, []),
    ([1e16, 1.0, -1e16], 0.0, []),
    ([Decimal('11'), Decimal('-40.5')], -29.5, []),
])
def test_the_contract_refuses_each_wrong_answer_by_the_clause_that_names_it(sizes, wrong, refused_by):
    assert _clauses_that_refuse(sizes, wrong) == sorted(refused_by)


@pytest.mark.parametrize(('body', 'sizes', 'refused_by'), [
    # the three wrong implementations the unit is held to
    (lambda sizes: sum(float(size or 0.0) for size in sizes if size is not None), [1000.0, None],
     UNKNOWN_IFF_MISSING),                                      # the size-less row skipped: valued as flat again
    (lambda sizes: NAN if any(size is None for size in sizes) else 0.0 + sum(sizes), [None],
     UNKNOWN_IFF_MISSING),                                      # NaN for a missing size
    (lambda sizes: None if None in sizes else math.fsum(sizes), [1e16, 1.0, -1e16],
     THE_CLASSIFIERS_SUM),                                      # an exact sum is not the classifier's
])
def test_the_contract_is_enforced_when_the_function_runs(monkeypatch, body, sizes, refused_by):
    """Not only stated: with a wrong body in its place the call raises."""
    contracts = getattr(opening_position, '__deal_contract')
    assert _outcome(lambda: opening_position(sizes))[0] == 'value'
    monkeypatch.setattr(contracts, 'func', body)
    with pytest.raises(deal.PostContractError) as fired:
        opening_position(sizes)
    assert refused_by in str(fired.value)


def test_the_contract_holds_on_generated_inputs():
    """``deal.cases`` draws arguments from the annotation - sequences of
    floats and ``None`` - and runs the contract on every call: a postcondition
    that fires, or anything raised (the function is ``deal.safe``), fails."""
    for case in deal.cases(opening_position, count=400):
        case()


# Callers hand in more than floats: ib_async delivers Decimals, a fake hands
# in ints, a frame numpy scalars. A postcondition that is false for one of
# those would be an exception where the classifier's reader has a number.
_any_kind_of_number = st.one_of(
    _a_size,
    st.integers(min_value=-2 ** 70, max_value=2 ** 70),
    st.sampled_from([True, False, Fraction(1, 3), Fraction(-7, 2), Decimal(2 ** 53 + 1), 2 ** 53 + 1,
                     np.float64(10.1), np.float32(1.4), np.float16(2.5), np.int64(7), np.int8(-128),
                     np.uint64(2 ** 63), '10', '', b'7']),
)


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy scalars overflow, by design
@settings(max_examples=1500, deadline=None)
@given(sizes=st.lists(st.one_of(_any_kind_of_number, st.none()), max_size=5))
@example(sizes=[np.float32(1.4), Decimal('0.1'), 2 ** 53 + 1])
@example(sizes=[np.int8(-128), np.int8(-128)])
@example(sizes=['', 0, False])
def test_no_postcondition_fires_on_what_the_function_returns(sizes):
    """For sizes of every kind the function answers what the classifier's
    reader answers for the same rows - or "unknown" - and no postcondition
    objects to its own answer."""
    try:
        answer = opening_position(sizes)
    except deal.PostContractError as ex:
        raise AssertionError(f'a postcondition fired on the function\'s own answer: {ex}')
    if any(size is None for size in sizes):
        assert answer is None
    else:
        assert _same(answer, runtime(sizes)._signed_position(AMD.conId))


@pytest.mark.parametrize(('sizes', 'total'), [
    ([], 0.0), ([0], 0.0), ([0.0, 0], 0.0), ([5.0], 5.0), ([5.0, -2.0], 3.0), ([-2.0, 5.0, 0.5], 3.5),
    ([Decimal('11'), Decimal('0')], 11.0), ([1e16, 1.0, -1e16], 0.0), ([1.0, 1e16, -1e16], 0.0),
    ([-1e16, 1e16, 1.0], 1.0), (['', 3], 3.0),
])
def test_the_clauses_own_sum_is_a_fold_from_zero_in_the_order_given(sizes, total):
    """The contract restates "added as the exit classifier adds them" for
    itself (``_added_in_order``), so a wrong sum in the body is caught, not
    repeated. This is that statement: from 0.0, left to right, each size as
    ``float(size or 0.0)``."""
    assert _added_in_order(sizes) == total and type(_added_in_order(sizes)) is float
    assert _added_in_order(sizes) == runtime(sizes)._signed_position(AMD.conId)


@pytest.mark.parametrize(('a', 'b', 'same'), [
    (1.0, 1.0, True), (0.0, -0.0, True), (INF, INF, True), (NAN, NAN, True), (SENTINEL, SENTINEL, True),
    (1.0, 2.0, False), (INF, -INF, False), (NAN, 1.0, False), (1.0, NAN, False), (NAN, INF, False),
    (INF, NAN, False), (0.0, 5e-324, False),
])
def test_the_clauses_equality_takes_nan_for_nan_and_nothing_else_for_it(a, b, same):
    assert _same_number(a, b) is same


# ---------------------------------------------------------------------------
# Trader._opening_position: the classifier's read and row filter
# ---------------------------------------------------------------------------

class TestTheReaderOnATrader:
    def test_it_reads_the_rows_of_the_instrument_and_no_others(self):
        rows = [Position(ACCOUNT, AMD, Decimal('100'), 10.0), Position(ACCOUNT, ELSEWHERE, Decimal('7'), 10.0),
                Position(ACCOUNT, AMD, Decimal('-40'), 10.0)]
        trader = runtime(rows=rows)
        assert trader._opening_position(AMD.conId) == trader._signed_position(AMD.conId) == 60.0
        assert trader._opening_position(ELSEWHERE.conId) == trader._signed_position(ELSEWHERE.conId) == 7.0
        assert trader._opening_position(999) == trader._signed_position(999) == 0.0

    def test_a_size_less_row_of_another_instrument_says_nothing_about_this_one(self):
        rows = [Position(ACCOUNT, AMD, Decimal('100'), 10.0), Position(ACCOUNT, ELSEWHERE, None, 10.0)]
        trader = runtime(rows=rows)
        assert trader._opening_position(AMD.conId) == 100.0
        assert trader._opening_position(ELSEWHERE.conId) is None
        assert trader._signed_position(ELSEWHERE.conId) == 0.0          # the classifier's reader, as it was

    def test_a_row_without_a_contract_or_without_a_conid_is_passed_over_as_the_classifier_passes_it_over(self):
        nameless = Contract(secType='STK', symbol='AMD', exchange='SMART', currency='USD')      # conId 0
        rows = [SimpleNamespace(contract=None, position=None), Position(ACCOUNT, nameless, None, 10.0),
                Position(ACCOUNT, AMD, Decimal('5'), 10.0)]
        trader = runtime(rows=rows)
        assert trader._opening_position(AMD.conId) == trader._signed_position(AMD.conId) == 5.0

    def test_a_record_with_no_position_field_at_all_is_nothing_held_to_both_readers(self):
        """Not a row ib_async can hand over; the classifier's reader takes a
        record without the field for 0.0, and so does this one - "no size" is
        a field that is there and empty."""
        trader = runtime(rows=[SimpleNamespace(contract=AMD)])
        assert trader._opening_position(AMD.conId) == trader._signed_position(AMD.conId) == 0.0

    def test_no_rows_and_no_answer_at_all_are_flat(self):
        assert runtime()._opening_position(AMD.conId) == 0.0
        trader = runtime()
        trader.get_positions = lambda: None
        assert trader._opening_position(AMD.conId) == trader._signed_position(AMD.conId) == 0.0

    def test_a_read_that_fails_is_unknown_and_says_so(self, caplog):
        trader = runtime()

        def failed():
            raise ConnectionError('positions unavailable')

        trader.get_positions = failed
        with caplog.at_level(logging.WARNING):
            assert trader._opening_position(AMD.conId) is None
        assert 'could not read broker positions to value an opening order: positions unavailable' in caplog.text
        assert trader._signed_position(AMD.conId) is None                # as the classifier's reader

    def test_it_asks_the_pure_function_with_the_sizes_as_the_rows_state_them(self, monkeypatch):
        """The Decimal is handed over as it is - the conversion is the pure
        function's, where the contract, CrossHair and the mutation run see it."""
        handed = []
        monkeypatch.setattr('trader.trading.trading_runtime.opening_position',
                            lambda sizes: handed.append(list(sizes)) or 'the answer')
        rows = [Position(ACCOUNT, AMD, Decimal('100'), 10.0), Position(ACCOUNT, ELSEWHERE, Decimal('7'), 10.0),
                Position(ACCOUNT, AMD, None, 10.0)]
        assert runtime(rows=rows)._opening_position(AMD.conId) == 'the answer'
        assert handed == [[Decimal('100'), None]] and type(handed[0][0]) is Decimal


# ---------------------------------------------------------------------------
# What the gate is handed
# ---------------------------------------------------------------------------

def working(action, quantity, order_id):
    """A working order of this client on AMD, unfilled."""
    order = Order(orderId=order_id, clientId=7, action=action, totalQuantity=Decimal(quantity), orderType='LMT',
                  lmtPrice=10.0, account=ACCOUNT, tif='GTC')
    return Trade(AMD, order, OrderStatus(orderId=order_id, clientId=7, status='Submitted',
                                         filled=Decimal(0), remaining=Decimal(quantity)))


class TestTheExposureTheGateIsHanded:
    def test_the_figures_of_the_defect(self):
        """BUY 100 worth 1,000 beside a holding of 100 at 10.00."""
        assert runtime([100]).aggregate_position_value(AMD, 'BUY', 100, 1000.0) == 2000.0
        # the size is missing: it was 1,000 - the add alone
        missing = runtime([None])
        assert math.isnan(missing.aggregate_position_value(AMD, 'BUY', 100, 1000.0))
        assert aggregate_exposure(missing._signed_position(AMD.conId), 'BUY', 100, 0.0, 1000.0) == 1000.0
        # ... and now reads what a failed read always read

        def failed():
            raise ConnectionError('positions unavailable')

        unreadable = runtime()
        unreadable.get_positions = failed
        assert math.isnan(unreadable.aggregate_position_value(AMD, 'BUY', 100, 1000.0))

    @pytest.mark.parametrize('action', ['BUY', 'SELL'])
    @pytest.mark.parametrize('sizes', [[None], [100, None], [None, -40], [None, None], [Decimal('0'), None]])
    def test_a_size_less_row_makes_the_exposure_nan_on_either_side(self, sizes, action):
        assert math.isnan(runtime(sizes).aggregate_position_value(AMD, action, 10, 100.0))

    def test_with_the_position_read_failed_the_working_order_book_is_not_read(self):
        """As it was: the book is not consulted when the position could not
        be READ, so an unreadable book cannot turn that into another refusal."""
        def not_read():
            raise AssertionError('the working-order book was read although the position read failed')

        def failed():
            raise ConnectionError('positions unavailable')

        trader = runtime()
        trader.get_positions = failed
        trader.client.ib = SimpleNamespace(openTrades=not_read)
        assert math.isnan(trader.aggregate_position_value(AMD, 'BUY', 10, 100.0))
        assert math.isnan(the_classifiers_reader_put_back(trader).aggregate_position_value(AMD, 'BUY', 10, 100.0))

    @pytest.mark.parametrize('sizes', [[None], [100, None], [None, -40], [None, None]])
    def test_beside_a_size_less_row_an_unreadable_book_is_still_raised(self, sizes):
        """The decision changed the number, not the book. While a size-less
        row counted as nothing held the working orders were read beside it,
        and a book that could not be read refused the order on both paths.
        For an order whose concentration is not looked at - a currency pair -
        that is the ONLY refusal there is: with the book left unread beside
        such a row, BUY 20,000 EUR.USD at market was sent where it had been
        refused. (The review of this unit measured it; the paths are
        tests/test_opening_position_order_paths.py.)"""
        def unreadable():
            raise ConnectionError('socket closed')

        outcomes = []
        for before in (True, False):
            trader = runtime(sizes)
            trader.client.ib = SimpleNamespace(openTrades=unreadable)
            if before:
                the_classifiers_reader_put_back(trader)
            with pytest.raises(WorkingOrdersUnreadableError) as raised:
                trader.aggregate_position_value(AMD, 'BUY', 10, 100.0)
            outcomes.append(str(raised.value))
        assert outcomes[0] == outcomes[1] and 'working orders unreadable' in outcomes[0]

    def test_beside_a_size_less_row_a_working_order_of_unreadable_quantity_is_still_the_coordinators_unknown(self):
        """The other error the book can raise: an order the coordinator's list
        holds whose quantity cannot be read. As it was beside such a row."""
        unread = working('BUY', 30, 901)
        unread.order.totalQuantity = None
        for before in (True, False):
            trader = runtime([None], working=[unread])
            if before:
                the_classifiers_reader_put_back(trader)
            with pytest.raises(RuntimeError, match='UNKNOWN: competing reduction quantity is unreadable'):
                trader.aggregate_position_value(AMD, 'BUY', 10, 100.0)

    def test_beside_a_size_less_row_a_book_that_can_be_read_changes_nothing_the_answer_is_nan(self):
        read = []
        trader = runtime([None])
        trader.client.ib = SimpleNamespace(openTrades=lambda: read.append(1) or [working('BUY', 30, 901)])
        assert math.isnan(trader.aggregate_position_value(AMD, 'BUY', 10, 100.0))
        assert read                                                     # ... and the book was read for it

    @pytest.mark.parametrize(('sizes', 'quantity'), [
        ([NAN, None], 10),          # the classifier's figure is not a number: the book was not read
        ([INF, None], 10),
        ([None], 0),                # an order with no size: nor then
        ([None], -5),
    ])
    def test_the_book_is_read_beside_a_size_less_row_exactly_when_it_was(self, sizes, quantity):
        def not_read():
            raise AssertionError('the working-order book was read where it was not read before')

        for before in (True, False):
            trader = runtime(sizes)
            trader.client.ib = SimpleNamespace(openTrades=not_read)
            if before:
                the_classifiers_reader_put_back(trader)
            assert math.isnan(trader.aggregate_position_value(AMD, 'BUY', quantity, 100.0))

    @pytest.mark.parametrize('sizes', [[], [100], [None], [100, None]])
    def test_the_position_is_read_once_for_both_answers(self, sizes):
        """One read decides the number and whether the book is read. Two could
        disagree, and a read that fails once must stay the failed read it was:
        no book, NaN."""
        trader = runtime(sizes)
        answer, reads = trader.get_positions, []
        trader.get_positions = lambda: reads.append(1) or answer()
        trader.aggregate_position_value(AMD, 'BUY', 10, 100.0)
        assert len(reads) == 1

        def fails_once():
            reads.append(1)
            if len(reads) == 2:
                raise ConnectionError('positions unavailable')
            return answer()

        def not_read():
            raise AssertionError('the working-order book was read although the position read failed')

        trader.get_positions = fails_once
        trader.client.ib = SimpleNamespace(openTrades=not_read)
        assert math.isnan(trader.aggregate_position_value(AMD, 'BUY', 10, 100.0))
        assert len(reads) == 2

    @pytest.mark.parametrize(('sizes', 'both'), [
        ([], (0.0, 0.0)),
        ([100, -40], (60.0, 60.0)),
        ([None], (None, 0.0)),
        ([100, None], (None, 100.0)),
        ([None, Decimal('-40')], (None, -40.0)),
        ([1e16, None, 1.0, -1e16], (None, 0.0)),        # added in order, as the classifier adds
    ])
    def test_the_second_answer_of_the_read_is_the_classifiers_figure_of_the_same_rows(self, sizes, both):
        trader = runtime(sizes)
        assert trader._opening_position_read(AMD.conId) == both
        assert trader._opening_position_read(AMD.conId)[1] == trader._signed_position(AMD.conId)
        assert trader._opening_position(AMD.conId) == both[0]

    def test_a_failed_read_is_unknown_in_both_answers(self):
        def failed():
            raise ConnectionError('positions unavailable')

        trader = runtime()
        trader.get_positions = failed
        assert trader._opening_position_read(AMD.conId) == (None, None)

    @pytest.mark.parametrize(('sizes', 'action', 'expected'), [
        ([], 'BUY', (10 + 30) * 10.0),                      # flat: the order and what is working on its side
        ([100], 'BUY', (100 + 10 + 30) * 10.0),
        ([Decimal('100')], 'BUY', (100 + 10 + 30) * 10.0),
        ([100, -40], 'BUY', (60 + 10 + 30) * 10.0),
        ([-100], 'SELL', (100 + 10 + 20) * 10.0),
        ([0], 'BUY', (10 + 30) * 10.0),                     # a row that says flat is flat
        ([Decimal('0')], 'SELL', (10 + 20) * 10.0),
    ])
    def test_every_book_whose_rows_state_a_size_is_judged_as_it_was(self, sizes, action, expected):
        book = [working('BUY', 30, 901), working('SELL', 20, 902)]
        trader = runtime(sizes, working=book)
        assert trader.aggregate_position_value(AMD, action, 10, 100.0) == expected
        # ... which is the classifier's figure in the same arithmetic
        pending = 30.0 if action == 'BUY' else 20.0
        assert expected == aggregate_exposure(trader._signed_position(AMD.conId), action, 10, pending, 100.0)

    @pytest.mark.parametrize('size', [NAN, INF, -INF, Decimal('NaN')])
    def test_a_size_that_is_not_a_finite_number_is_nan_as_it_was(self, size):
        assert math.isnan(runtime([size]).aggregate_position_value(AMD, 'BUY', 10, 100.0))

    def test_the_sentinel_row_is_valued_as_a_holding_of_that_size_as_it_was(self):
        """BUG-146 stays pinned (the same decision): the unset sentinel held
        as a size is a number to both readers. Here that number overflows the
        exposure, which the gate refuses as not finite - the sentinel was never
        a way AROUND the concentration check, only around the classifier."""
        assert runtime([SENTINEL]).aggregate_position_value(AMD, 'BUY', 10, 100.0) == INF
        assert runtime([SENTINEL])._signed_position(AMD.conId) == SENTINEL

    @settings(max_examples=300, deadline=None)
    @given(sizes=_sizes, action=st.sampled_from(['BUY', 'SELL']),
           quantity=st.one_of(st.integers(min_value=1, max_value=5000),
                              st.floats(min_value=0.001, max_value=5000.0, allow_nan=False)),
           per_share=st.floats(min_value=0.01, max_value=500.0, allow_nan=False))
    def test_the_gate_gets_nan_for_a_missing_size_and_the_old_figure_for_every_other_book(
            self, sizes, action, quantity, per_share):
        """The whole change, at the number the gate is handed: what the method
        computed from the classifier's reader until 2026-12, for every book in
        which no size is missing; NaN for every book in which one is."""
        book = [working('BUY', 30, 901), working('SELL', 20, 902)]
        trader = runtime(sizes, working=book)
        handed = trader.aggregate_position_value(AMD, action, quantity, quantity * per_share)
        if any(size is None for size in sizes):
            assert math.isnan(handed)
            return
        held = trader._signed_position(AMD.conId)
        pending = 30.0 if action == 'BUY' else 20.0
        before = aggregate_exposure(held, action, quantity, pending, quantity * per_share)
        assert _same(handed, before), (handed, before)


# ---------------------------------------------------------------------------
# The exit classifier's reader is the reader it was
# ---------------------------------------------------------------------------

class TestTheClassifierIsNotAsked:
    @pytest.mark.parametrize('action', ['BUY', 'SELL'])
    def test_a_size_less_row_is_still_flat_to_the_classifier(self, action):
        trader = runtime([None])
        assert trader._signed_position(AMD.conId) == 0.0
        assert trader.order_reduces_exposure(AMD, action, 10) is False
        plan = trader.split_for_order(AMD, action, 10)
        assert (plan.reduce_qty, plan.open_qty) == (0.0, 10.0)

    def test_beside_a_row_that_states_a_size_the_classifier_reads_that_size(self):
        """Two records of one instrument, one without a size (a book only a
        hand-built read produces): the classifier counts what is stated, so a
        SELL of the stated holding is still an exit - and the part of an order
        beyond it is an opening that cannot be valued."""
        trader = runtime([100, None])
        assert trader._signed_position(AMD.conId) == 100.0
        assert trader.order_reduces_exposure(AMD, 'SELL', 60) is True
        plan = trader.split_for_order(AMD, 'SELL', 150)
        assert (plan.reduce_qty, plan.open_qty) == (100.0, 50.0)
        assert trader._opening_position(AMD.conId) is None
        assert math.isnan(trader.aggregate_position_value(AMD, 'SELL', 50, 500.0))

    def test_the_classifier_does_not_call_the_new_reader_nor_the_valuation_the_old_one(self):
        """Each reader has its own callers. A classifier that asked the
        opening side's reader would answer "unknown" for [100, None] and gate
        a real exit as an open; a valuation that asked the classifier's would
        be BUG-155 again."""
        trader = runtime([100, None])

        def not_asked(conid):
            raise AssertionError('the opening side\'s reader was asked to classify an order')

        trader._opening_position = trader._opening_position_read = not_asked
        assert trader.order_reduces_exposure(AMD, 'SELL', 60) is True
        assert trader.split_for_order(AMD, 'SELL', 60).reduce_qty == 60.0

        valuing = runtime([100, None])

        def not_asked_either(conid):
            raise AssertionError('the exit classifier\'s reader was asked to value an opening')

        valuing._signed_position = not_asked_either
        assert math.isnan(valuing.aggregate_position_value(AMD, 'BUY', 10, 100.0))

