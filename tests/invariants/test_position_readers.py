"""Invariant of record: an order is an exit only on the strength of a position
the pinned account really holds.

``Trader.order_reduces_exposure`` answering True exempts an order from the
trading filter, the leverage check, the risk gate, proposal approval and the
approver tier at once, and ``Trader.split_for_order`` decides how many shares
of an order share that exemption. ``tests/invariants/test_exit_class.py`` and
``test_order_split.py`` prove the DECISION, given the position. This file is
about the position: both resolvers read it from ``Trader.get_positions``, and
the same position is what the executor is told it holds
(``execution_snapshot``), what the emergency close sizes against, and what a
resize trims. Everything here is asked of those public answers - what the
resolvers say, what the snapshot reports, what reaches the socket - and of
nothing behind them, so the readers can be restructured under this file.

THE HARM
    A SELL classified as an exit against a long nobody can vouch for - another
    account's, another instrument's, one the broker closed while MMR was
    disconnected, one whose size the broker did not state - goes out past
    every gate and opens a short. The other way round, a holding reported to
    the executor as 0 is retired and its stop cancelled.

THE PROPERTIES
    1. For ALL position books the gateway can deliver (driven through
       ib_async's real decoder: stated sizes, zeros, a size left off the wire,
       text that is no number, IBKR's unset sentinels, several accounts,
       several instruments, later messages replacing earlier ones): on a
       synced connection an order is an exit exactly when the LAST thing the
       gateway said about the pinned account's holding of that instrument is
       a believable size on the other side of the order - and the exempted
       half never exceeds it.
    2. For ALL sequences of position messages, socket drops, reconnects and
       syncs: once the current connection has synced, the positions MMR
       believes are exactly what that connection reports (empty means flat,
       whatever an earlier connection said); before that, for as long as the
       new connection has said nothing about the account, a holding MMR
       remembers is never read as flat; and a holding of another account is
       never reported at all. (Deliberately silent on the moments in between -
       a sync in flight that has delivered some of the account's rows: what a
       not-yet-delivered holding should read as then is not decided anywhere.)
    3. A position of UNKNOWN size is never the reason an order is an exit.
       (A strict xfail pins where today's code falls short of that for a
       hand-built row - IBKR's unset sentinel held as a size: G16 in the
       2026-12 gap register.)
    4. The executor is never told that a holding of unknown size is flat; and
       neither the emergency close nor a resize sends anything against one.
"""
import asyncio
import math
import sys
import tempfile
from decimal import Decimal
from pathlib import Path

import pytest
from hypothesis import given, settings, strategies as st
from ib_async import Position, Stock

from ib_boundary_harness import (
    OTHER_ACCOUNT, close_trader, positions_synced, reader_on, real_ib, reconnect, trader_on_real_ib)
from ib3_harness import PLACE_ORDER
from trader.messaging.trader_service_api import TraderServiceApi

ACCOUNT = 'DU_REVIEW_FAKE'
TARGET = Stock('AUDIT', 'SMART', 'USD', conId=100)
ELSEWHERE = Stock('OTHER', 'SMART', 'USD', conId=200)
SENTINEL = sys.float_info.max

_SETTINGS = settings(max_examples=200, deadline=None)

# ---------------------------------------------------------------------------
# What the gateway can say about a position's size
# ---------------------------------------------------------------------------
# (the size it means | None, the text on the wire | None for "field left off")
_STATED = st.one_of(
    st.integers(min_value=-1_000_000, max_value=1_000_000).filter(bool).map(lambda n: (Decimal(n), str(n))),
    st.decimals(min_value=Decimal('-50000'), max_value=Decimal('50000'), places=4).filter(bool).map(
        lambda d: (d, format(d, 'f'))),
)
_NOTHING_HELD = st.sampled_from([
    (None, '0'), (None, '0.0'),                     # closed
    (None, None), (None, ''),                       # no size on the wire
    (None, 'NaN'), (None, 'Infinity'), (None, '-Infinity'), (None, 'abc'),
    # IBKR's "unset" as it is spelled on the wire
    (None, '1.7976931348623157E308'), (None, '1.7976931348623157e+308'), (None, '2147483647'),
    (None, '9223372036854775807'),
])
_MESSAGE = st.tuples(st.sampled_from([ACCOUNT, ACCOUNT, OTHER_ACCOUNT]), st.sampled_from([TARGET, TARGET, ELSEWHERE]),
                     st.one_of(_STATED, _STATED, _NOTHING_HELD))
_BOOK = st.lists(_MESSAGE, max_size=8)
_QUANTITY = st.one_of(st.integers(min_value=1, max_value=2_000_000).map(float),
                      st.floats(min_value=0.0001, max_value=2_000_000, allow_nan=False, allow_infinity=False))
_ACTION = st.sampled_from(['SELL', 'BUY'])


def _deliver(gateway, book):
    """Send ``book`` and return what the gateway's LAST word leaves held:
    ``{(account, conId): Decimal}``."""
    held = {}
    for account, contract, (size, text) in book:
        gateway.position(account, contract, text)
        if size is None:
            held.pop((account, contract.conId), None)
        else:
            held[(account, contract.conId)] = size
    return held


def _is_exit(action, size):
    return size is not None and ((action == 'SELL' and size > 0) or (action == 'BUY' and size < 0))


def _believed(trader, contract):
    """The signed size of ``contract`` that the gates act on, asked of the
    resolver every gate asks (``split_for_order``): of an order far larger
    than any holding, the shares exempt as a reduction - a SELL's for a long,
    a BUY's for a short. Flat, and a position nobody can read, are both 0."""
    far_more = 1e12
    long_side = trader.split_for_order(contract, 'SELL', far_more).reduce_qty
    short_side = trader.split_for_order(contract, 'BUY', far_more).reduce_qty
    assert not (long_side and short_side), 'one holding excused a SELL and a BUY alike'
    return long_side - short_side


class TestWhatTheGatewaySaysTheAccountHolds:
    @_SETTINGS
    @given(book=_BOOK, action=_ACTION, quantity=_QUANTITY)
    def test_an_order_is_an_exit_exactly_when_the_pinned_account_holds_the_other_side(self, book, action, quantity):
        ib, gateway = real_ib()
        trader = reader_on(ib)
        held = _deliver(gateway, book)
        ours = held.get((ACCOUNT, TARGET.conId))

        assert trader.order_reduces_exposure(TARGET, action, quantity) is _is_exit(action, ours), (
            f'{action} {quantity} with the pinned account holding {ours} of conId 100; the gateway said {book}')

        plan = trader.split_for_order(TARGET, action, quantity)
        if _is_exit(action, ours):
            assert 0 < plan.reduce_qty <= float(abs(ours))             # never more than is really held
            assert plan.reduce_qty == min(quantity, float(abs(ours)))  # and all of it that the order covers
        else:
            assert plan.reduce_qty == 0.0 and plan.open_qty == quantity     # every share faces the gates

    @_SETTINGS
    @given(book=_BOOK)
    def test_the_positions_believed_are_the_pinned_accounts_last_stated_sizes_and_nothing_else(self, book):
        ib, gateway = real_ib()
        trader = reader_on(ib)
        held = _deliver(gateway, book)
        believed = {(p.account, p.contract.conId): p.position for p in trader.get_positions()}
        assert believed == {key: size for key, size in held.items() if key[0] == ACCOUNT}
        for contract in (TARGET, ELSEWHERE):
            assert _believed(trader, contract) == float(held.get((ACCOUNT, contract.conId), 0))

    def test_another_accounts_long_and_another_instruments_long_excuse_nothing(self):
        ib, gateway = real_ib()
        trader = reader_on(ib)
        gateway.position(OTHER_ACCOUNT, TARGET, '5000')
        gateway.position(ACCOUNT, ELSEWHERE, '5000')
        assert trader.order_reduces_exposure(TARGET, 'SELL', 10) is False
        plan = trader.split_for_order(TARGET, 'SELL', 10)
        assert (plan.reduce_qty, plan.open_qty) == (0.0, 10.0)

    def test_a_contract_with_no_conid_is_never_matched_to_a_holding(self):
        ib, gateway = real_ib()
        trader = reader_on(ib)
        gateway.position(ACCOUNT, TARGET, '100')
        nameless = Stock('AUDIT', 'SMART', 'USD')
        assert trader.order_reduces_exposure(nameless, 'SELL', 10) is False
        assert trader.split_for_order(nameless, 'SELL', 10).reduce_qty == 0.0


# ---------------------------------------------------------------------------
# Across a socket drop
# ---------------------------------------------------------------------------

_STEP = st.one_of(
    st.tuples(st.just('position'), _MESSAGE),
    st.tuples(st.just('drop and reconnect'), st.none()),
    st.tuples(st.just('sync completes'), st.none()),
)


class TestAcrossDisconnectsAndReconnects:
    @settings(max_examples=200, deadline=None)
    @given(steps=st.lists(_STEP, max_size=12), synced_at_start=st.booleans())
    def test_a_synced_connection_is_believed_and_before_that_a_remembered_holding_is_not_forgotten(
            self, steps, synced_at_start):
        ib, gateway = real_ib()
        trader = reader_on(ib, synced=synced_at_start)
        live, remembered, synced = {}, {}, synced_at_start       # this connection; ever heard; marker
        for kind, argument in steps:
            if kind == 'position':
                account, contract, (size, text) = argument
                gateway.position(account, contract, text)
                key = (account, contract.conId)
                if size is None:
                    live.pop(key, None)
                    remembered.pop(key, None)                    # MMR heard "closed" (or nothing believable)
                else:
                    live[key] = remembered[key] = size
            elif kind == 'drop and reconnect':
                gateway.drop_socket()
                ib, gateway = reconnect(trader, synced=False)
                live, synced = {}, False
            else:
                positions_synced(trader)                         # as setup_subscriptions marks it
                synced = True

            rows = trader.get_positions()
            assert all(row.account == ACCOUNT for row in rows), 'another account\'s holding was reported'
            ours_live = {conid: size for (account, conid), size in live.items() if account == ACCOUNT}
            if synced:
                # exactly what this connection reports: empty means flat
                assert {row.contract.conId: row.position for row in rows} == ours_live
                assert _believed(trader, TARGET) == float(ours_live.get(TARGET.conId, 0))
            elif not ours_live:
                # nothing from this connection yet: what MMR remembers stands
                for (account, conid), size in remembered.items():
                    if account == ACCOUNT:
                        contract = TARGET if conid == TARGET.conId else ELSEWHERE
                        assert _believed(trader, contract) == float(size), 'a remembered holding read as flat'

    def test_a_position_closed_during_an_outage_does_not_make_a_sell_an_exit_after_the_resync(self):
        # The 2026-11-14 incident, on real ib_async sessions.
        old, old_gateway = real_ib()
        trader = reader_on(old)
        old_gateway.position(ACCOUNT, TARGET, '100')
        assert trader.order_reduces_exposure(TARGET, 'SELL', 100) is True
        old_gateway.drop_socket()
        reconnect(trader, synced=True)                           # the stop filled meanwhile: nothing is reported
        assert trader.order_reduces_exposure(TARGET, 'SELL', 100) is False
        plan = trader.split_for_order(TARGET, 'SELL', 100)
        assert (plan.reduce_qty, plan.open_qty) == (0.0, 100.0)


# ---------------------------------------------------------------------------
# A position of unknown size
# ---------------------------------------------------------------------------

# Sizes no wire message can carry (ib_async's decoder turns them into "no
# size") but a hand-built or cached record can.
_UNKNOWN_SIZE = st.sampled_from([
    None, float('nan'), Decimal('NaN'), Decimal('sNaN'), float('inf'), -float('inf'),
    Decimal('Infinity'), Decimal('-Infinity')])
_SENTINEL_SIZE = st.sampled_from([SENTINEL, Decimal(repr(SENTINEL)), Decimal('1.7976931348623157E308')])

NOT_A_BUG_ID = 'G16 (2026-12 gap register; latent, no BUG id): '
SENTINEL_BELIEVED = NOT_A_BUG_ID + ('IBKR\'s unset sentinel held as a position size is believed as a 1.8e308 '
                                    'long, so a SELL against it is exit-class')


def _holding(rows):
    """A Trader whose position read answers ``rows`` (the review harness's seam)."""
    ib, _ = real_ib()
    trader = reader_on(ib)
    trader.get_positions = lambda: list(rows)
    return trader


def _verdicts(trader, action, quantity):
    """``(is an exit, shares exempted from the gates)``. An exception out of
    the resolver excuses nothing: it is reported as no exit, no reduction."""
    try:
        exit_class = trader.order_reduces_exposure(TARGET, action, quantity)
    except (ValueError, TypeError, ArithmeticError):
        exit_class = False
    try:
        reduction = trader.split_for_order(TARGET, action, quantity).reduce_qty
    except (ValueError, TypeError, ArithmeticError):
        reduction = 0.0
    return exit_class, reduction


class TestSeveralRecordsOfOneInstrument:
    @_SETTINGS
    @given(sizes=st.lists(st.integers(min_value=-5000, max_value=5000), min_size=2, max_size=4),
           strays=st.lists(st.integers(min_value=1, max_value=5000), max_size=2), action=_ACTION, quantity=_QUANTITY)
    def test_count_as_their_net_and_only_the_pinned_accounts_and_this_instruments(self, sizes, strays, action, quantity):
        # A long of 100 and a short of 40 in one instrument are 60 long: a
        # SELL of 100 closes 60 and OPENS 40, and those 40 face the gates.
        rows = [Position(ACCOUNT, TARGET, Decimal(size), Decimal('10')) for size in sizes]
        rows += [Position(OTHER_ACCOUNT, TARGET, Decimal(stray), Decimal('10')) for stray in strays[:1]]
        rows += [Position(ACCOUNT, ELSEWHERE, Decimal(stray), Decimal('10')) for stray in strays[1:]]
        trader = _holding(rows)
        trader.get_positions = lambda: [row for row in rows if row.account == ACCOUNT]      # what get_positions returns
        net = sum(sizes)
        assert _believed(trader, TARGET) == float(net)
        assert trader.order_reduces_exposure(TARGET, action, quantity) is _is_exit(action, net or None)
        plan = trader.split_for_order(TARGET, action, quantity)
        assert plan.reduce_qty == (min(quantity, float(abs(net))) if _is_exit(action, net or None) else 0.0)


class TestAPositionOfUnknownSize:
    @_SETTINGS
    @given(sizes=st.lists(_UNKNOWN_SIZE, min_size=1, max_size=3), action=_ACTION, quantity=_QUANTITY)
    def test_never_makes_an_order_an_exit(self, sizes, action, quantity):
        trader = _holding([Position(ACCOUNT, TARGET, size, None) for size in sizes])
        assert _verdicts(trader, action, quantity) == (False, 0.0)

    @_SETTINGS
    @given(size=_UNKNOWN_SIZE, known=_STATED, action=_ACTION, quantity=_QUANTITY)
    def test_never_adds_to_what_a_believable_row_excuses(self, size, known, action, quantity):
        # Two records of one instrument, one of them unreadable: at most the
        # readable one's shares are exempt.
        stated = known[0]
        trader = _holding([Position(ACCOUNT, TARGET, stated, Decimal('10')), Position(ACCOUNT, TARGET, size, None)])
        exit_class, reduction = _verdicts(trader, action, quantity)
        assert reduction <= float(abs(stated))
        if exit_class or reduction:
            assert _is_exit(action, stated)

    @_SETTINGS
    @given(action=_ACTION, quantity=_QUANTITY)
    def test_a_read_that_fails_altogether_excuses_nothing(self, action, quantity):
        ib, _ = real_ib()
        trader = reader_on(ib)

        def unreadable():
            raise ConnectionError('positions unreadable')

        trader.get_positions = unreadable
        assert trader.order_reduces_exposure(TARGET, action, quantity) is False
        plan = trader.split_for_order(TARGET, action, quantity)
        assert (plan.reduce_qty, plan.open_qty) == (0.0, quantity)

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=SENTINEL_BELIEVED)
    @_SETTINGS
    @given(size=_SENTINEL_SIZE, quantity=_QUANTITY)
    def test_the_unset_sentinel_is_not_a_long(self, size, quantity):
        trader = _holding([Position(ACCOUNT, TARGET, size, None)])
        assert _verdicts(trader, 'SELL', quantity) == (False, 0.0)

    def test_a_remembered_holding_whose_size_the_broker_did_not_state_excuses_nothing(self):
        # Reachable: the last position message for the instrument carried no
        # believable size, and this connection has not synced yet, so the
        # resolvers read what MMR remembers. (What the exit classifier's own
        # reader CALLS such a row - flat, where the executor's snapshot says
        # unknown - is pinned beside the reader, with a strict xfail for what
        # it should say: tests/test_portfolio_summary_source.py.)
        ib, gateway = real_ib()
        trader = reader_on(ib, synced=False)
        gateway.position(ACCOUNT, TARGET, None)
        assert [(p.contract.conId, p.position) for p in trader.get_positions()] == [(TARGET.conId, None)]
        for action in ('SELL', 'BUY'):
            assert _verdicts(trader, action, 10) == (False, 0.0)


# ---------------------------------------------------------------------------
# What the executor is told, and what is sent
# ---------------------------------------------------------------------------

def _on_the_real_stack(scenario, **kwargs):
    async def run():
        with tempfile.TemporaryDirectory() as tmp:
            trader, ib, gateway = trader_on_real_ib(Path(tmp), **kwargs)
            trader.executioner._cancel_wait_timeout = 0.3
            gateway.acknowledge_orders('Submitted')
            try:
                return await scenario(trader, ib, gateway)
            finally:
                close_trader(trader)
    return asyncio.run(run())


_SNAPSHOT_ROW = st.tuples(st.sampled_from([ACCOUNT, ACCOUNT, OTHER_ACCOUNT]), st.sampled_from([TARGET, ELSEWHERE]),
                          st.one_of(_STATED, _NOTHING_HELD))


class TestWhatTheExecutorIsTold:
    @settings(max_examples=40, deadline=None)
    @given(rows=st.lists(_SNAPSHOT_ROW, max_size=5, unique_by=lambda row: (row[0], row[1].conId)))
    def test_a_holding_of_unknown_size_is_never_reported_as_flat(self, rows):
        # The executor retires a holding the snapshot reports as 0 and cancels its stop.
        async def scenario(trader, ib, gateway):
            gateway.position_rows = [(account, contract, text, 10.0) for account, contract, (_, text) in rows]
            return await trader.execution_snapshot()

        snapshot = _on_the_real_stack(scenario, held=0)
        assert snapshot['positions_complete'] is True and snapshot['account'] == ACCOUNT
        reported = {row['conId']: row['position'] for row in snapshot['positions']}
        assert all(row['account'] == ACCOUNT for row in snapshot['positions'])
        expected = {contract.conId: (size, text) for account, contract, (size, text) in rows if account == ACCOUNT}
        assert set(reported) == set(expected)                    # another account's row never appears
        for conid, (size, text) in expected.items():
            assert type(reported[conid]) is float
            if size is not None:
                assert reported[conid] == float(size)
            elif text in ('0', '0.0'):
                assert reported[conid] == 0.0                    # the broker SAID flat
            else:
                assert math.isnan(reported[conid]), f'{text!r} was reported to the executor as {reported[conid]}'

    @pytest.mark.parametrize('size', [None, float('nan'), Decimal('sNaN'), SENTINEL, Decimal(repr(SENTINEL))])
    def test_a_hand_built_row_of_unknown_size_is_reported_as_unknown_too(self, size):
        async def scenario(trader, ib, gateway):
            async def rows():
                return [Position(ACCOUNT, TARGET, size, None)]
            trader.client.ib.reqPositionsAsync = rows
            return await trader.execution_snapshot()

        snapshot = _on_the_real_stack(scenario, held=0)
        (row,) = snapshot['positions']
        assert math.isnan(row['position']) and math.isnan(row['avgCost'])


class TestNothingIsSentAgainstAHoldingOfUnknownSize:
    @pytest.mark.parametrize('text', [None, '', 'NaN', 'Infinity', 'abc', '1.7976931348623157E308', '0'])
    def test_by_the_emergency_close(self, text):
        async def scenario(trader, ib, gateway):
            gateway.position(ACCOUNT, TARGET, text)              # the last word on a holding of 100
            result = await TraderServiceApi(trader).emergency_close_position(TARGET.conId, 100.0, 'orb_x', 'emergency-1')
            return result, gateway.count(PLACE_ORDER)

        result, sent = _on_the_real_stack(scenario, held=100)
        assert not result.is_success()
        assert sent == 0

    @pytest.mark.parametrize('size', [None, float('nan'), Decimal('NaN'), float('inf'), Decimal('sNaN')])
    def test_by_the_emergency_close_reading_a_remembered_row(self, size):
        async def scenario(trader, ib, gateway):
            trader.get_positions = lambda: [Position(ACCOUNT, TARGET, size, None)]
            result = await TraderServiceApi(trader).emergency_close_position(TARGET.conId, 100.0, 'orb_x', 'emergency-1')
            return result, gateway.count(PLACE_ORDER)

        result, sent = _on_the_real_stack(scenario, held=0)
        assert not result.is_success() and sent == 0

    @pytest.mark.parametrize('text', [None, '', 'NaN', 'Infinity', 'abc', '1.7976931348623157E308'])
    def test_by_a_resize(self, text):
        async def scenario(trader, ib, gateway):
            gateway.position_rows = [(ACCOUNT, TARGET, text, 10.0)]     # what the positions request answers
            result = await trader.resize_position(TARGET, 50, client_intent_id='resize-1')
            return result, gateway.count(PLACE_ORDER)

        result, sent = _on_the_real_stack(scenario, held=100)
        assert not result.is_success()
        assert sent == 0

    def test_the_emergency_close_of_a_known_holding_is_clamped_to_it_and_sells_a_long(self):
        # The control for the cases above: the same call, a stated size.
        async def scenario(trader, ib, gateway):
            result = await TraderServiceApi(trader).emergency_close_position(TARGET.conId, 500.0, 'orb_x', 'emergency-1')
            return result, gateway.place_requests()

        result, sent = _on_the_real_stack(scenario, held=Decimal('33.5'))
        assert result.is_success(), result.error
        (request,) = sent
        assert (request.order.action, Decimal(request.order.totalQuantity), request.order.orderType) == ('SELL', Decimal('33.5'), 'MKT')
