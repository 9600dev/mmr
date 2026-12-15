"""The opening part of a position-crossing order is never judged on less than itself (BUG-426).

WHAT WAS WRONG. An order larger than the position it closes goes out as two
orders: the closing part first, then the opening part, which is judged against
the position cap. The figure the cap is asked about is ``|held +/- (the part +
what is working on its side)|`` shares, and ``held`` is read again at that
moment. IB reports an execution before the position it makes (0.38 s was seen
on 2026-12-09). When the closing part has filled and the position read still
shows the holding, the opening part is netted against shares that are already
gone: 100 held, SELL 250, the closing 100 filled and the read still at 100 -
the opening 150 were judged on ``|100 - 150| = 50`` shares, 499.00 under a cap
of 500, and placed: a short of 150 shares, 1,497 against a cap of 500. The same
order a moment earlier (the closing part still working) and a moment later (the
position read caught up), and the same 150 shares from flat, are refused.

WHAT IT DOES NOW. For the part the server itself has split off as opening - on
both order paths - the figure handed to the gate is the larger of the one it
was and the value of the part by itself from a flat position
(``gate_valuation.opening_part_exposure``). Nothing changes for any other order
and nothing on a path an exit takes.

WHAT IS NOT BUILT, and pinned here as it is: beside other working orders on
its side the part is still netted against the stale holding as far as that
holding reaches (the last test of ``TestBothOrderPaths``). Counting those
orders "from flat" as well is only right when the closing part took the whole
holding, and the figure is not told that: where the closing part was cut down
around another owner's working exit, the shares that exit holds are still
there and its order closes them (``TestBesideAnotherOwnersExit``: judged from
flat with every other order, an opening part of 50 would be judged on 90
shares at every moment, not only in the gap).

The broker is ``tests/staged_broker.py``; everything above the IB adapter is
real. The rows are the ones of tests/test_manual_orders_at_the_broker.py.
"""
import asyncio
import datetime as dt

import pytest
from ib_async import Position

from gate_harness import GateClock
from staged_broker import audit, other
from test_manual_orders_at_the_broker import Run, mkt, stp
from trader.trading.executioner import WorkingOrdersUnreadableError
from trader.trading.gate_valuation import aggregate_exposure, opening_part_exposure
from trader.trading.trading_runtime import Trader
from test_every_working_order import ACCOUNT, AMD, OWN, record, runtime

NAN = float('nan')
PATHS = ('direct', 'approve')
OWNER = {'direct': 'global', 'approve': 'proposal'}


def at_the_broker(tmp_path, monkeypatch, requests, **stack_kwargs):
    """Run ``requests(run)`` on a stack of its own; what the broker was sent, what is
    left working there, and each reply."""
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)

    async def go():
        run = Run(tmp_path, **stack_kwargs)
        try:
            await requests(run)
            assert run.manual_orders_as_they_were(), 'a manual order was cancelled or changed'
            return run.sent(), run.working(), list(run.replies), list(run.broker.cancels)
        finally:
            run.stack.close()

    return asyncio.run(go())


def said(reply) -> str:
    """Everything a reply says about the opening part, whichever path answered."""
    outcome = getattr(reply, 'execution_outcome', None) or (reply.obj if isinstance(reply.obj, dict) else {})
    return f'{reply.error} {(outcome or {}).get("opening", "")}'


def crossing(path, contract, side, quantity):
    async def request(run):
        await getattr(run, path)(contract, side, quantity)
    return request


class TestBothOrderPaths:
    """A cap of 500 (0.5% of 100,000). AUDIT is quoted 9.98 / 10.02, OTHER 19.90 / 20.10."""

    @pytest.mark.parametrize('path', PATHS)
    def test_the_short_is_not_opened_past_the_cap_while_the_position_read_lags(self, path, tmp_path, monkeypatch):
        """100 held, SELL 250, nothing else working. The closing 100 fill at once and the
        position read still says 100. The opening 150 are worth 1,497."""
        async def requests(run):
            run.cap(0.005)
            run.fills_at_once_and_the_position_lags(100)
            await getattr(run, path)(audit(), 'SELL', 250)

        sent, working, replies, cancels = at_the_broker(tmp_path, monkeypatch, requests, held=100)

        assert sent == [mkt('AUDIT', 'SELL', 100, owner=OWNER[path])], 'the opening part was placed past the cap'
        assert working == [] and cancels == []
        assert 'concentration' in said(replies[0])

    @pytest.mark.parametrize('path', PATHS)
    def test_the_long_is_not_opened_past_the_cap_while_the_position_read_lags(self, path, tmp_path, monkeypatch):
        """The mirror: short 40, BUY 100. The covering 40 fill at once and the read still
        says -40; the opening 60 were judged on |-40 + 60| = 20 shares (402.00) and are
        worth 1,206."""
        async def requests(run):
            run.cap(0.005)
            run.fills_at_once_and_the_position_lags(40)
            await getattr(run, path)(other(), 'BUY', 100)

        sent, working, replies, cancels = at_the_broker(tmp_path, monkeypatch, requests, other_held=-40)

        assert sent == [mkt('OTHER', 'BUY', 40, owner=OWNER[path])], 'the opening part was placed past the cap'
        assert working == [] and cancels == []
        assert 'concentration' in said(replies[0])

    @pytest.mark.parametrize('path', PATHS)
    def test_the_answer_is_the_one_of_the_moment_before(self, path, tmp_path, monkeypatch):
        """Control, the same on the tree before: the closing part still working. The
        opening 150 are judged on |100 - (150 + 100)| = 150 shares and refused."""
        async def requests(run):
            run.cap(0.005)
            await getattr(run, path)(audit(), 'SELL', 250)

        sent, working, replies, _cancels = at_the_broker(tmp_path, monkeypatch, requests, held=100)

        assert sent == [mkt('AUDIT', 'SELL', 100, owner=OWNER[path])]
        assert working == [('AUDIT', 'SELL', 100.0, 'MKT')]
        assert 'concentration' in said(replies[0])

    @pytest.mark.parametrize('path', PATHS)
    def test_and_the_one_the_same_shares_get_from_flat(self, path, tmp_path, monkeypatch):
        """Control, the same on the tree before: SELL 150 with nothing held."""
        async def requests(run):
            run.cap(0.005)
            await getattr(run, path)(audit(), 'SELL', 150)

        sent, _working, replies, _cancels = at_the_broker(tmp_path, monkeypatch, requests)

        assert sent == [] and not replies[0].is_success()
        assert 'concentration' in said(replies[0])

    @pytest.mark.parametrize('path', PATHS)
    def test_an_opening_part_that_fits_is_placed_as_it_was(self, path, tmp_path, monkeypatch):
        """Control, the same on the tree before: SELL 150 of 100 held in the same gap.
        The opening 50 are worth 499.00, and |100 - 50| shares are 499.00 too."""
        async def requests(run):
            run.cap(0.005)
            run.fills_at_once_and_the_position_lags(100)
            await getattr(run, path)(audit(), 'SELL', 150)

        sent, working, replies, _cancels = at_the_broker(tmp_path, monkeypatch, requests, held=100)

        assert sent == [mkt('AUDIT', 'SELL', 100, owner=OWNER[path]), mkt('AUDIT', 'SELL', 50, owner=OWNER[path])]
        assert working == [('AUDIT', 'SELL', 50.0, 'MKT')]
        assert replies[0].is_success()

    @pytest.mark.parametrize('path', PATHS)
    def test_the_opposite_error_is_left_as_it_is(self, path, tmp_path, monkeypatch):
        """Control, the same on the tree before: SELL 130 of 100 held in the same gap.
        The opening 30 are worth 299.40 and would fit; they are judged on |100 - 30| =
        70 shares (698.60) and refused. Correcting that would place an order that is
        refused today: the figure is never lowered."""
        async def requests(run):
            run.cap(0.005)
            run.fills_at_once_and_the_position_lags(100)
            await getattr(run, path)(audit(), 'SELL', 130)

        sent, _working, replies, _cancels = at_the_broker(tmp_path, monkeypatch, requests, held=100)

        assert sent == [mkt('AUDIT', 'SELL', 100, owner=OWNER[path])]
        assert 'concentration' in said(replies[0])

    @pytest.mark.parametrize('path', PATHS)
    def test_beside_manual_orders_that_reach_past_the_holding_neither_half_is_sent(self, path, tmp_path, monkeypatch):
        """SELL 110 of 100 held beside manual SELL 30 + 100, and beside manual SELL
        60 + 100. Since owner decision 12 (fix unit D38, state F2) orders this client
        did not place hold their shares: here they hold more than the position, so
        the reduction is DEFERRED behind them, nothing is sent, and the opening 10
        are not attempted - in both books.

        Until then this was a control of the gap: the reduction of 100 went out
        beside the manual orders and filled at once, and the opening 10 were judged
        on |100 - (10 + 130)| = 40 shares (399.20) and placed; beside manual SELL
        60 + 100 on 70 shares, refused. That state - an opening half judged in the
        gap beside manual orders that reach past the holding - is no longer reached
        by a crossing order: its reduction waits."""
        async def fits(run):
            run.cap(0.005)
            run.manual(audit(), 'SELL', 30, 9001, 'STP')
            run.manual(audit(), 'SELL', 100, 9002)
            run.fills_at_once_and_the_position_lags(100)
            await getattr(run, path)(audit(), 'SELL', 110)

        async def does_not(run):
            run.cap(0.005)
            run.manual(audit(), 'SELL', 60, 9001, 'STP')
            run.manual(audit(), 'SELL', 100, 9002)
            run.fills_at_once_and_the_position_lags(100)
            await getattr(run, path)(audit(), 'SELL', 110)

        for book, where in ((fits, 'fits'), (does_not, 'not')):
            sent, working, replies, cancels = at_the_broker(tmp_path / where, monkeypatch, book, held=100)
            assert sent == [] and working == [] and cancels == []
            assert not replies[0].is_success()
            assert 'DEFERRED: SELL 100 not placed: all 100 held are reserved' in said(replies[0])
            assert 'manual order (permId 9001; owner operator), manual order (permId 9002; owner operator)' in said(
                replies[0])

    @pytest.mark.xfail(strict=True, reason=(
        'BUG-426, the part that is not built (handed back): in the gap, other working orders on the side of '
        'the opening part are still netted against the holding the stale position read shows. Judging them '
        'from flat as well needs to know that the closing part took the whole holding, which the figure is '
        'not told (see TestBesideAnotherOwnersExit)'))
    @pytest.mark.parametrize('path', PATHS)
    def test_beside_manual_orders_short_of_the_holding_the_gap_still_admits_it(self, path, tmp_path, monkeypatch):
        """SELL 110 of 100 held beside manual SELL 30 + 60, the closing 100 filled and the
        read still at 100. From flat the book can become short 100 (998.00); the opening
        10 are judged on the larger of |100 - (10 + 60)| = 30 shares and their own 10,
        and placed. A moment earlier or later they are refused."""
        async def requests(run):
            run.cap(0.005)
            run.manual(audit(), 'SELL', 30, 9001, 'STP')
            run.manual(audit(), 'SELL', 60, 9002)
            run.fills_at_once_and_the_position_lags(100)
            await getattr(run, path)(audit(), 'SELL', 110)

        sent, *_rest = at_the_broker(tmp_path, monkeypatch, requests, held=100)

        assert sent == [mkt('AUDIT', 'SELL', 100, owner=OWNER[path])]


class TestBesideAnotherOwnersExit:
    """Why the part is not simply judged "from flat with everything else on its side".

    100 held and a strategy's stop for 40 working. An approved SELL 150 goes out as SELL 60
    (the closing part, cut down to what the stop leaves free) and SELL 50 (the opening part,
    sent in full: BUG-211, the owner's decision 103). When everything trades the account is
    short 50 - the figure the gate gets today, at every moment. The stop is "working on the
    side of the part and not its own closing part"; counted from flat it would make 90
    shares of the 50. A cap of 600 holds 50 shares (499.00) and not 90 (898.20)."""

    def requests(self, lag):
        async def requests(run):
            run.cap(0.006)
            await run.protect(audit(), 'SELL', 40, owner='orb_audit')
            if lag:
                run.fills_at_once_and_the_position_lags(60)
            await run.approve(audit(), 'SELL', 150)
        return requests

    @pytest.mark.parametrize('lag', [False, True], ids=['the closing part working', 'filled, the position read lagging'])
    def test_the_opening_part_is_placed_as_it_was(self, lag, tmp_path, monkeypatch):
        sent, working, replies, cancels = at_the_broker(tmp_path, monkeypatch, self.requests(lag), held=100)

        assert sent == [stp('AUDIT', 'SELL', 40, 8.25, owner='orb_audit'),
                        mkt('AUDIT', 'SELL', 60, owner='proposal'), mkt('AUDIT', 'SELL', 50, owner='proposal')]
        assert cancels == [] and [reply.is_success() for reply in replies] == [True, True]
        assert ('AUDIT', 'SELL', 40.0, 'STP') in working and ('AUDIT', 'SELL', 50.0, 'MKT') in working


# ---------------------------------------------------------------------------
# The figure, on a Trader with a book and a position
# ---------------------------------------------------------------------------

class TestTheFigure:
    def test_the_case_it_was_found_with(self):
        """100 is what the position read says, the closing 100 have filled and left the
        book, the opening part is SELL 150 worth 1,497."""
        trader = runtime([], held=100)

        assert trader.aggregate_position_value(AMD, 'SELL', 150, 1497.0) == pytest.approx(499.0)
        assert trader.aggregate_position_value(AMD, 'SELL', 150, 1497.0, opening_part=True) == 1497.0

    @pytest.mark.parametrize(('held', 'action', 'quantity', 'working', 'shares'), [
        # the position read, the opening part, what is working on its side, the shares it is judged on
        (100, 'SELL', 150, (), 150),                 # the gap: itself, not |100 - 150|
        (-40, 'BUY', 60, (), 60),
        (100, 'SELL', 10, (30, 30), 60),             # E06 / E07: the kept reading is the larger, and stands
        (100, 'SELL', 10, (30, 60), 30),             # ... the stale holding still nets what is short of it
        (100, 'SELL', 10, (60, 30), 60),
        (100, 'SELL', 10, (30, 100), 40),            # what reaches past the holding is counted as it was
        (100, 'SELL', 50, (200, 200), 350),
        (100, 'SELL', 30, (), 70),                   # the opposite error: never lowered
        (1000, 'SELL', 10, (), 990),
        (0, 'SELL', 150, (), 150),                   # the position read caught up: as it was
        (0, 'SELL', 150, (40,), 190),
        (-25, 'SELL', 150, (), 175),                 # ... or already shows part of the short
        (-100, 'BUY', 10, (30, 30), 60),
        (-100, 'BUY', 50, (200, 200), 350),
    ])
    def test_the_larger_of_what_it_was_and_the_part_itself(self, held, action, quantity, working, shares):
        book = [record(action, size, perm_id=9001 + index) for index, size in enumerate(working)]
        value = quantity * 10.0

        as_it_was = runtime(book, held=held).aggregate_position_value(AMD, action, quantity, value)
        handed = runtime(book, held=held).aggregate_position_value(AMD, action, quantity, value, opening_part=True)

        assert handed == shares * 10.0
        assert handed == max(as_it_was, value)

    def test_the_closing_part_still_working_is_not_counted_twice(self):
        """The usual state, and the figure it always had: the closing part (SELL 100, this
        client's order 41) working beside manual SELL 60 + 40, the opening part SELL 50.
        |100 - (50 + 100 + 100)| = 150 shares - not 50 + 200 from flat."""
        closing = record('SELL', 100, client_id=OWN, order_id=41, perm_id=500)
        book = [record('SELL', 60, perm_id=9001), record('SELL', 40, perm_id=9002), closing]
        trader = runtime(book, captured=[closing], held=100)

        assert trader.aggregate_position_value(AMD, 'SELL', 50, 500.0, opening_part=True) == 1500.0

    @pytest.mark.parametrize('held', [100, 0, -100])
    @pytest.mark.parametrize('action', ['BUY', 'SELL'])
    def test_an_order_that_is_no_such_part_is_judged_as_it_was(self, held, action):
        """An entry, an add, an order that is "opening" because its position could not be
        read or moved after it was classified: the figure is the one it was, also where
        the read is on the other side of the order."""
        book = [record(action, 30, perm_id=9001)]
        sign = 1 if action == 'BUY' else -1

        handed = runtime(book, held=held).aggregate_position_value(AMD, action, 50, 500.0)

        assert handed == abs(held + sign * 80) * 10.0
        assert runtime(book, held=held).aggregate_position_value(AMD, action, 50, 500.0, opening_part=False) == handed

    def test_a_position_that_cannot_be_read_is_still_not_a_number(self):
        """Not a number is "unevaluable", which the gate refuses. The floor never turns it
        into the value of the part."""
        trader = runtime([])

        def unreadable():
            raise ConnectionError('Not connected')

        trader.get_positions = unreadable
        assert math_isnan(trader.aggregate_position_value(AMD, 'SELL', 150, 1497.0, opening_part=True))

        sizeless = runtime([])
        sizeless.get_positions = lambda: [Position(ACCOUNT, AMD, None, 10.0)]
        assert math_isnan(sizeless.aggregate_position_value(AMD, 'SELL', 150, 1497.0, opening_part=True))

    def test_a_book_that_cannot_be_read_is_still_raised(self):
        trader = runtime([record('SELL', None, perm_id=9001), record('SELL', 40, perm_id=9002)], held=100)

        with pytest.raises(WorkingOrdersUnreadableError):
            trader.aggregate_position_value(AMD, 'SELL', 150, 1497.0, opening_part=True)

    def test_an_order_that_cannot_be_valued_has_no_value_to_be_held_to(self):
        """The direct path hands in 0.0 beside "not evaluable"; the gate refuses on that."""
        assert runtime([], held=100).aggregate_position_value(AMD, 'SELL', 150, 0.0, opening_part=True) == 0.0


def math_isnan(value) -> bool:
    return isinstance(value, float) and value != value


# ---------------------------------------------------------------------------
# The pure rule
# ---------------------------------------------------------------------------

from hypothesis import given, settings, strategies as st      # noqa: E402

_shares = st.integers(min_value=1, max_value=4000).map(lambda n: n / 8)
_position = st.one_of(st.just(0.0), _shares, _shares.map(lambda n: -n))
_working = st.one_of(st.just(0.0), _shares)
_price = st.integers(min_value=1, max_value=200000).map(lambda n: n / 100)


class TestThePureRule:
    @settings(max_examples=500, deadline=None)
    @given(held=_position, action=st.sampled_from(['BUY', 'SELL']), quantity=_shares, working=_working, price=_price)
    def test_never_below_its_own_value_whatever_the_position_read_says(self, held, action, quantity, working, price):
        value = quantity * price
        counted = aggregate_exposure(held, action, quantity, working, value)
        alone = aggregate_exposure(0.0, action, quantity, 0.0, value)

        handed = opening_part_exposure(counted, quantity, value)

        assert handed >= alone, 'an opening part was judged on less than itself'
        assert handed >= counted, 'the figure was lowered'
        assert handed in (counted, alone), 'a third figure'

    @pytest.mark.parametrize(('counted', 'quantity', 'value', 'expected'), [
        (499.0, 150.0, 1497.0, 1497.0),
        (1497.0, 150.0, 1497.0, 1497.0),
        (2000.0, 150.0, 1497.0, 2000.0),
        (0.0, 150.0, 1497.0, 1497.0),
        (0.0, 150.0, 0.0, 0.0),
        (float('inf'), 150.0, 1497.0, float('inf')),
    ])
    def test_the_larger_of_the_two(self, counted, quantity, value, expected):
        assert opening_part_exposure(counted, quantity, value) == expected

    @pytest.mark.parametrize(('counted', 'quantity', 'value'), [
        (NAN, 150.0, 1497.0),                        # the position was not read
        (499.0, 150.0, NAN),                         # no value
        (499.0, 0.0, 1497.0), (499.0, -1.0, 1497.0), (499.0, NAN, 1497.0),      # no size
        (499.0, float('inf'), 1497.0),
    ])
    def test_not_a_number_stays_not_a_number(self, counted, quantity, value):
        assert math_isnan(opening_part_exposure(counted, quantity, value))


# ---------------------------------------------------------------------------
# Where it is said
# ---------------------------------------------------------------------------

class TestWhereItIsSaid:
    """The part is named at the two places the server judges an order it has NOT
    classified as an exit, by the flag that is set only for the opening part of a split."""

    @staticmethod
    def calls(path, function):
        import ast
        import pathlib
        source = (pathlib.Path(__file__).resolve().parent.parent / path).read_text()
        target = next(node for node in ast.walk(ast.parse(source))
                      if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == function)
        return [ast.unparse(node) for node in ast.walk(target)
                if isinstance(node, ast.Call) and getattr(node.func, 'attr', None) == 'aggregate_position_value']

    @pytest.mark.parametrize(('path', 'function'), [
        ('trader/trading/executioner.py', 'place_order'),
        ('trader/trading/trading_runtime.py', '_place_expressive_order'),
    ])
    def test_both_order_paths_say_it_and_only_for_such_a_part(self, path, function):
        (call,) = self.calls(path, function)

        assert "**{'opening_part': True} if force_open else {}" in call

    def test_the_default_is_an_order_that_is_no_such_part(self):
        import inspect
        assert inspect.signature(Trader.aggregate_position_value).parameters['opening_part'].default is False
