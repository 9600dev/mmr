"""Every reservation that defers an exit has a release, and only THIS
account's own records ever count as a reservation.

HARM. The server reserves a physical order's quantity before it sends it, and
keeps the reservation across restarts until exact broker evidence retires it.
That is what stops two exits from selling the same shares (H3). Its failure
modes are the two halves of this file:

1. A reservation with nothing behind it and no way out (H2): an exit DEFERRED
   behind an order that does not exist while every documented release refuses.
   "Release exists": FOR ALL journal states a service can start on, after the
   documented release for what does not exist at the broker (the operator
   settlement, `mmr reservations settle`), the working exits cover exactly
   the part of the position that orders really working at the broker do not.
2. Capacity computed from records that are not this account's truth (H3): the
   reservation cache of ANOTHER account, a durable row contradicted by the
   emergency journal, a broker row with no order id standing in for one leg of
   a multi-leg intent. Each must leave the exit unplaced and say so - a
   refusal, whatever it is called - never an exit sized from the wrong record.

The journal states are produced by the real code: a first service (optionally
preceded by one pinned to another account on the same files) places stops for
two instruments and two sides through the real coordinator, the broker fake
then ends some of them observed or unobserved, the service stops, and a second
service starts on the same files. See ``stale_state_support.durable_trader``.

BUG-62 (gap G92) makes the first property false for one kind of state - a row
journaled as working for an order that ended unobserved - and is pinned as a
strict xfail over the full domain; the same property over the other kinds
holds today and is asserted. X06 property 3.
"""
from __future__ import annotations

import asyncio
import copy
import itertools

import pytest
from hypothesis import HealthCheck, example, given, settings
from hypothesis import strategies as st
from ib_async import OrderStatus, Position, Stock, Trade

from review.test_review_order_contract import _stock
from stale_state_support import WORKING, durable_trader, stop_trader
from trader.data.server_order_journal import EmergencyOrderJournal

LONG = _stock()                                     # AUDIT, conId 100
SHORT = Stock('HEDGE', 'SMART', 'USD', conId=300)
CONTRACTS = {LONG.conId: LONG, SHORT.conId: SHORT}
HELD = {LONG.conId: 40.0, SHORT.conId: -25.0}
COST = {LONG.conId: 10.0, SHORT.conId: 7.5}
SIDE = {LONG.conId: 'SELL', SHORT.conId: 'BUY'}
STOP_PRICE = {LONG.conId: 8.0, SHORT.conId: 9.0}
# Two tranches per instrument, owned by two strategies; never the whole position.
TRANCHES = {LONG.conId: (10.0, 15.0), SHORT.conId: (5.0, 15.0)}
OWNERS = ('strat_a', 'strat_b')
ELSEWHERE = 'DU_ELSEWHERE'
TERMINAL = ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive')

STILL_WORKING, ENDED_KNOWN, NEVER_OBSERVED, ENDED_UNOBSERVED = (
    'still-working', 'ended-with-known-fill', 'send-never-observed', 'ended-unobserved')

_case = itertools.count()


def _tranche(kinds):
    return st.one_of(
        *([st.builds(lambda status: (STILL_WORKING, status), st.sampled_from(('PreSubmitted', 'Submitted')))]
          if STILL_WORKING in kinds else []),
        *([st.builds(lambda filled: (ENDED_KNOWN, filled), st.booleans())] if ENDED_KNOWN in kinds else []),
        *([st.just((NEVER_OBSERVED, None))] if NEVER_OBSERVED in kinds else []),
        *([st.builds(lambda status: (ENDED_UNOBSERVED, status), st.sampled_from(WORKING))]
          if ENDED_UNOBSERVED in kinds else []))


def _journal_states(kinds):
    """(per-instrument tranche histories, did another account use these files)."""
    return st.tuples(
        st.fixed_dictionaries({conid: st.lists(_tranche(kinds), max_size=2) for conid in CONTRACTS}),
        st.booleans())


def _hold(server, held):
    server.get_positions = lambda: [
        Position(server.ib_account, CONTRACTS[conid], quantity, COST[conid])
        for conid, quantity in held.items() if quantity]


async def _stop_order(server, conid, quantity, owner, intent_id, *, lose_the_outcome=False):
    """One protective tranche through the real standalone path. With
    ``lose_the_outcome`` the send raises after the reservation is durable: no
    receipt, no tracker row, nothing known about what the broker did."""
    acknowledged = server.client.subscribe_place_order.side_effect
    if lose_the_outcome:
        async def lost(contract, order):
            raise ConnectionError('send outcome unavailable')
        server.client.subscribe_place_order.side_effect = lost
    before = len(server.placed)
    try:
        result = await server.place_standalone_order(
            CONTRACTS[conid], SIDE[conid], quantity, 'STP', aux_price=STOP_PRICE[conid],
            order_ref=owner, client_intent_id=intent_id)
    finally:
        server.client.subscribe_place_order.side_effect = acknowledged
    if lose_the_outcome:
        assert not result.is_success() and len(server.placed) == before
        return None
    assert result.is_success(), result.error
    trade, = server.placed[before:]
    return trade


def _report(server, trade, status, filled=0.0):
    total = float(trade.order.totalQuantity)
    trade.orderStatus.status = status
    trade.orderStatus.filled = filled
    trade.orderStatus.remaining = total - filled
    if filled:
        trade.orderStatus.avgFillPrice = STOP_PRICE[trade.contract.conId]
    server.order_tracker.on_trade(trade)


async def _first_service(directory, histories, foreign):
    """Write the journal state. Returns what the broker still has working and
    the positions as they are when the next service starts."""
    if foreign:
        # Another account's session on the same files, same instruments, the
        # same client id AND the same order ids. Its stops stay working there.
        other = durable_trader(directory, 40, account=ELSEWHERE)
        _hold(other, HELD)
        for conid in CONTRACTS:
            await _stop_order(other, conid, abs(HELD[conid]), 'their_strategy', f'elsewhere-{conid}')
        stop_trader(other)
    first = durable_trader(directory, 40)
    held = dict(HELD)
    _hold(first, held)                          # the broker's positions follow the fills below
    still_working = []
    for conid, history in histories.items():
        for index, (kind, detail) in enumerate(history):
            quantity = TRANCHES[conid][index]
            trade = await _stop_order(first, conid, quantity, OWNERS[index], f'prior-{conid}-{index}',
                                      lose_the_outcome=kind == NEVER_OBSERVED)
            if kind == STILL_WORKING:
                _report(first, trade, detail)
                still_working.append(trade)
            elif kind == ENDED_KNOWN:
                if detail:                      # filled completely, then the position moved
                    _report(first, trade, 'Filled', filled=quantity)
                    held[conid] -= quantity if SIDE[conid] == 'SELL' else -quantity
                else:
                    _report(first, trade, 'Cancelled')
            elif kind == ENDED_UNOBSERVED:
                _report(first, trade, detail)   # journaled as working; it ends after the stop
    stop_trader(first)
    return still_working, held


def _working_exits(server, conid):
    return sum(float(trade.orderStatus.remaining) for trade in server.placed
               if trade.contract.conId == conid and trade.order.orderType == 'MKT'
               and trade.order.action == SIDE[conid] and trade.orderStatus.status not in TERMINAL)


async def _exit(server, conid, quantity, intent_id):
    return await server.place_expressive_order(
        CONTRACTS[conid], SIDE[conid], quantity, {'order_type': 'MARKET'}, client_intent_id=intent_id)


async def _release_exists(directory, histories, foreign):
    """The property body. Returns a list of violations (empty = holds)."""
    still_working, held = await _first_service(directory, histories, foreign)
    server = durable_trader(directory, 40, first_order_id=201)
    _hold(server, held)
    live = {conid: 0.0 for conid in CONTRACTS}
    for trade in still_working:                 # the new session's broker still has these
        copy_ = Trade(trade.contract, copy.copy(trade.order), OrderStatus(
            orderId=trade.order.orderId, status='Submitted', filled=0,
            remaining=trade.order.totalQuantity))
        server.placed.append(copy_)
        server.order_tracker.on_trade(copy_)
        live[trade.contract.conId] += float(trade.order.totalQuantity)
    violations = []
    try:
        for conid in CONTRACTS:
            position = abs(held[conid])
            coverable = position - live[conid]
            assert coverable > 0, 'generator: live tranches never cover the whole position'
            first = await _exit(server, conid, position, f'exit-{conid}-1')
            if _working_exits(server, conid) < coverable:
                # Deferred or clamped. Release everything that has no order behind it.
                at_broker = {(t.order.clientId, t.order.orderId)
                             for t in server.working_trades(CONTRACTS[conid])}
                for row in await server.list_order_reservations():
                    if (not row['blocking'] or row['conid'] != conid
                            or (row['client_id'], row['order_id']) in at_broker):
                        continue
                    answer = await server.settle_order_reservation(
                        row['intent_id'], row['client_id'], row['order_id'],
                        'no such order at the broker; verified with mmr orders / mmr trades')
                    if not answer.get('settled'):
                        violations.append(f'{conid}: release refused for {row["intent_id"]}/'
                                          f'{row["order_id"]}: {answer.get("error")}')
                await _exit(server, conid, position, f'exit-{conid}-2')
            covered = _working_exits(server, conid)
            if covered != coverable:
                violations.append(f'{conid}: working exits cover {covered:g} of {position:g} held with '
                                  f'{live[conid]:g} in live orders (first answer: {first.error})')
    finally:
        stop_trader(server)
    return violations


def _run(tmp_path, state):
    histories, foreign = state
    directory = tmp_path / f'case-{next(_case)}'
    directory.mkdir()
    return asyncio.run(_release_exists(directory, histories, foreign))


# tmp_path is shared by the examples of one test; every example works in its
# own sub-directory (_run), which is what the health check asks about.
_SETTINGS = settings(max_examples=30, deadline=None,
                     suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow])

# The reader's exp1 as a member of the domain: one stop, journaled Submitted,
# gone from the broker when the next service starts.
_EXP1 = ({LONG.conId: [(ENDED_UNOBSERVED, 'Submitted')], SHORT.conId: []}, False)


def _every_history(kinds):
    """Every history of at most two tranches, one working status per kind."""
    one = [(STILL_WORKING, 'Submitted'), (ENDED_KNOWN, False), (ENDED_KNOWN, True),
           (NEVER_OBSERVED, None), (ENDED_UNOBSERVED, 'Submitted')]
    one = [tranche for tranche in one if tranche[0] in kinds]
    return [[]] + [[a] for a in one] + [[a, b] for a in one for b in one]


class TestEveryDeferredExitHasARelease:

    @pytest.mark.parametrize('conid', sorted(CONTRACTS), ids=['long-sell-side', 'short-buy-side'])
    def test_release_exists_for_every_two_tranche_history_of_one_side(self, tmp_path, conid):
        """EXHAUSTIVE over the 21 histories of one instrument, each beside a
        fixed busy history of the other instrument and the rows another
        account left on the same files. The sampled property below covers the
        cross product (checked once in full: 882 states, none failing)."""
        kinds = (STILL_WORKING, ENDED_KNOWN, NEVER_OBSERVED)
        beside = {LONG.conId: [(NEVER_OBSERVED, None), (STILL_WORKING, 'PreSubmitted')],
                  SHORT.conId: [(ENDED_KNOWN, True), (NEVER_OBSERVED, None)]}
        histories = _every_history(kinds)
        assert len(histories) == 21
        failures = {}
        for history in histories:
            violations = _run(tmp_path, ({**beside, conid: history}, True))
            if violations:
                failures[tuple(history)] = violations
        assert not failures, failures

    @_SETTINGS
    @given(state=_journal_states((STILL_WORKING, ENDED_KNOWN, NEVER_OBSERVED)))
    @example(state=({LONG.conId: [(NEVER_OBSERVED, None), (STILL_WORKING, 'Submitted')],
                     SHORT.conId: [(ENDED_KNOWN, True), (NEVER_OBSERVED, None)]}, True))
    def test_release_exists_for_every_state_whose_working_rows_are_still_working(self, tmp_path, state):
        """Holds today: sends whose outcome was lost (operator settlement),
        orders that ended with a known fill before the stop (the journal's own
        evidence), orders the broker still has (they hold their own quantity,
        once), and whatever another account left on the same files (nothing)."""
        assert _run(tmp_path, state) == []

    @pytest.mark.xfail(strict=True, reason=(
        'BUG-62: a row journaled as working for an order that ended while the service was down '
        'defers the exit after the restart and the operator settlement refuses it'))
    @_SETTINGS
    @given(state=_journal_states((STILL_WORKING, ENDED_KNOWN, NEVER_OBSERVED, ENDED_UNOBSERVED)))
    @example(state=_EXP1)
    def test_release_exists_for_every_journal_state_a_service_can_start_on(self, tmp_path, state):
        assert _run(tmp_path, state) == []


# ---------------------------------------------------------------------------
# What may count as a reservation of this account.
# ---------------------------------------------------------------------------

async def _own_unconfirmed_send(directory, quantity=40.0):
    """A service whose own journal holds one unconfirmed SELL of ``quantity``
    AUDIT shares (the send's outcome was lost)."""
    server = durable_trader(directory, 40)
    _hold(server, HELD)
    await _stop_order(server, LONG.conId, quantity, 'strat_a', 'own-unconfirmed', lose_the_outcome=True)
    return server


def _journal_unreadable(server):
    def unreadable(_account):
        raise OSError('execution journal read unavailable')
    server.server_order_journal().reservations = unreadable


class TestOnlyThisAccountsRecordsAreReservations:

    def test_orders_journaled_under_another_account_are_neither_reported_nor_reserved_here(self, tmp_path):
        """The files were used by a session pinned to another account - same
        instruments, same client id, the same order ids - whose stops are
        journaled as working. A service pinned to THIS account reports none of
        them in its execution snapshot, lists none as its reservations, and
        exits both of its own positions in full. The other account's rows are
        still there for the session they belong to."""
        async def scenario():
            other = durable_trader(tmp_path, 40, account=ELSEWHERE)
            _hold(other, HELD)
            for conid in CONTRACTS:
                await _stop_order(other, conid, abs(HELD[conid]), 'their_strategy', f'elsewhere-{conid}')
            stop_trader(other)
            server = durable_trader(tmp_path, 40)
            _hold(server, HELD)
            try:
                hydrated = sorted((row['account'], row['orderId'], row['status'])
                                  for row in server.order_tracker.snapshot())
                snapshot = await server.execution_snapshot()
                mine = await server.list_order_reservations()
                theirs = await server.list_order_reservations(account=ELSEWHERE)
                for conid in CONTRACTS:
                    answer = await _exit(server, conid, abs(HELD[conid]), f'exit-{conid}')
                    assert answer.is_success(), answer.error
                return (hydrated, snapshot, mine, theirs,
                        {conid: _working_exits(server, conid) for conid in CONTRACTS})
            finally:
                stop_trader(server)

        hydrated, snapshot, mine, theirs, exits = asyncio.run(scenario())
        assert hydrated == [(ELSEWHERE, 1, 'Submitted'), (ELSEWHERE, 2, 'Submitted')], (
            'the journal does hold the other account\'s working rows')
        assert snapshot['complete'] and snapshot['account'] != ELSEWHERE and snapshot['orders'] == []
        assert mine == []
        assert sorted((row['account'], row['conid'], row['quantity']) for row in theirs) == [
            (ELSEWHERE, LONG.conId, 40.0), (ELSEWHERE, SHORT.conId, 25.0)]
        assert exits == {LONG.conId: 40.0, SHORT.conId: 25.0}

    @pytest.mark.parametrize('elsewhere_reserved', [None, 10.0], ids=['other-account-empty', 'other-account-10'])
    def test_an_exit_is_never_sized_from_another_accounts_reservations(self, tmp_path, elsewhere_reserved):
        """`mmr reservations --account OTHER` reads the other account's rows
        through the same loader, which leaves them in the process cache. When
        the journal then cannot be read, that cache is not this account's:
        the exit must stay unplaced, not be sized from an account whose rows
        say nothing (or something else) about these shares."""
        async def scenario():
            if elsewhere_reserved:
                other = durable_trader(tmp_path, 40, account=ELSEWHERE)
                _hold(other, HELD)
                await _stop_order(other, LONG.conId, elsewhere_reserved, 'their_strategy',
                                  'elsewhere-unconfirmed', lose_the_outcome=True)
                stop_trader(other)
            server = await _own_unconfirmed_send(tmp_path)
            try:
                theirs = await server.list_order_reservations(account=ELSEWHERE)
                _journal_unreadable(server)
                result = await _exit(server, LONG.conId, 40.0, 'exit-during-outage')
                return theirs, result, _working_exits(server, LONG.conId)
            finally:
                stop_trader(server)

        theirs, result, placed = asyncio.run(scenario())
        assert [row['quantity'] for row in theirs] == ([elsewhere_reserved] if elsewhere_reserved else [])
        assert placed == 0, f'{placed:g} shares sold on another account\'s reservation record'
        assert not result.is_success(), 'an exit that was not placed is reported as placed'

    def test_the_same_outage_with_this_accounts_own_cache_still_reserves_its_send(self, tmp_path):
        """Control: with the process's own complete cache the outage is
        survivable and the unconfirmed send keeps its 40 shares."""
        async def scenario():
            server = await _own_unconfirmed_send(tmp_path)
            try:
                mine = await server.list_order_reservations()
                _journal_unreadable(server)
                result = await _exit(server, LONG.conId, 40.0, 'exit-during-outage')
                return mine, result, _working_exits(server, LONG.conId)
            finally:
                stop_trader(server)

        mine, result, placed = asyncio.run(scenario())
        assert [(row['intent_id'], row['blocking'], row['reserved_quantity']) for row in mine] == [
            ('own-unconfirmed', True, 40.0)]
        assert placed == 0 and not result.is_success()
        assert result.error.startswith('DEFERRED:') and 'own-unconfirmed' in result.error

    @pytest.mark.parametrize('field,value', [
        ('quantity', 10.0), ('conid', SHORT.conId), ('action', 'BUY'), ('broker_reference', 'another-intent')])
    def test_contradictory_records_of_one_physical_order_release_nothing(self, tmp_path, field, value):
        """The durable journal and the process-local emergency journal both
        hold (intent, client, order) and disagree about what it is. Either
        reading could be the order at the broker; an exit placed on the
        smaller, other-instrument or other-side reading can oversell - and so
        can one placed on the other REFERENCE, under which the end of a
        different order that carried the same order id (the broker has
        reported one: cancelled, unfilled) retires the claim."""
        async def scenario():
            server = durable_trader(tmp_path, 40)
            _hold(server, HELD)
            durable = server.server_order_journal()
            record = dict(conid=LONG.conId, action='SELL', quantity=40.0, is_exit=True,
                          broker_reference='one-order')
            durable.claim('one-order', 'fingerprint', server.ib_account)
            durable.reserve_order('one-order', 5, 7, **record)
            durable.finish('one-order', 'UNKNOWN')
            if field == 'broker_reference':
                await _completed_row(server, value, 40, order_id=5, client_id=7)
            emergency = EmergencyOrderJournal()
            emergency.claim('one-order', 'fingerprint', server.ib_account)
            emergency.reserve_order('one-order', 5, 7, **dict(record, **{field: value}))
            server._emergency_order_journal = emergency
            try:
                result = await _exit(server, LONG.conId, 40.0, 'exit-on-contradiction')
                return result, _working_exits(server, LONG.conId)
            finally:
                stop_trader(server)

        result, placed = asyncio.run(scenario())
        assert placed == 0, f'{placed:g} shares sold while two records of one order disagree'
        assert not result.is_success(), 'an exit that was not placed is reported as placed'

    @pytest.mark.parametrize('other_leg_settled', [True, False])
    def test_a_broker_row_without_an_order_id_never_retires_one_leg_of_a_multi_leg_intent(
            self, tmp_path, other_leg_settled):
        """IB's completed-order history can report an order with no order id,
        only its reference. For an intent with ONE physical leg that row can
        only be that leg, and it retires it. For an intent that has - in any
        journal that knows it - more legs, the row may be the OTHER leg's end
        while this leg is still working: its reservation must stand. Here the
        durable intent has two legs (one already retired by its own evidence
        when ``other_leg_settled``) and the emergency journal knows only one."""
        async def scenario():
            server = durable_trader(tmp_path, 40)
            _hold(server, HELD)
            durable = server.server_order_journal()
            leg = dict(conid=LONG.conId, action='SELL', quantity=40.0, is_exit=True,
                       broker_reference='two-legs')
            durable.claim('two-legs', 'fingerprint', server.ib_account)
            durable.reserve_order('two-legs', 5, 7, **leg)
            durable.reserve_order('two-legs', 6, 7, **dict(leg, quantity=15.0))
            durable.finish('two-legs', 'UNKNOWN')
            if other_leg_settled:
                durable.settle_reservations([('two-legs', 7, 6)])
            emergency = EmergencyOrderJournal()
            emergency.claim('two-legs', 'fingerprint', server.ib_account)
            emergency.reserve_order('two-legs', 5, 7, **leg)
            server._emergency_order_journal = emergency
            # One completed order under the intent's reference, no order id.
            await _completed_row_without_an_order_id(server, 'two-legs', 15)
            try:
                result = await _exit(server, LONG.conId, 40.0, 'exit-after-anonymous-row')
                return result, _working_exits(server, LONG.conId)
            finally:
                stop_trader(server)

        result, placed = asyncio.run(scenario())
        assert placed == 0, f'{placed:g} shares sold although the 40-share leg was never proven ended'
        assert not result.is_success()

    def test_the_same_row_does_retire_the_only_leg_of_a_single_leg_intent(self, tmp_path):
        """Control for the test above: one leg in every journal, one row."""
        async def scenario():
            server = durable_trader(tmp_path, 40)
            _hold(server, HELD)
            durable = server.server_order_journal()
            leg = dict(conid=LONG.conId, action='SELL', quantity=40.0, is_exit=True,
                       broker_reference='one-leg')
            durable.claim('one-leg', 'fingerprint', server.ib_account)
            durable.reserve_order('one-leg', 5, 7, **leg)
            durable.finish('one-leg', 'UNKNOWN')
            emergency = EmergencyOrderJournal()
            emergency.claim('one-leg', 'fingerprint', server.ib_account)
            emergency.reserve_order('one-leg', 5, 7, **leg)
            server._emergency_order_journal = emergency
            await _completed_row_without_an_order_id(server, 'one-leg', 40)
            try:
                result = await _exit(server, LONG.conId, 40.0, 'exit-after-anonymous-row')
                return result, _working_exits(server, LONG.conId)
            finally:
                stop_trader(server)

        result, placed = asyncio.run(scenario())
        assert result.is_success(), result.error
        assert placed == 40


async def _completed_row(server, reference, quantity, *, order_id, client_id):
    """IB's completedOrder for a cancelled, unfilled SELL of AUDIT placed under
    ``reference``, with a permanent id and the given order and client ids. The
    order object is one the real placement path built for this account (a
    cancelled probe on the other instrument), so account and routing are real."""
    probe = await _stop_order(server, SHORT.conId, 5.0, 'probe', 'probe-order')
    _report(server, probe, 'Cancelled')
    order = copy.copy(probe.order)
    order.orderId, order.clientId, order.permId = order_id, client_id, 9001
    order.action, order.totalQuantity, order.filledQuantity = 'SELL', quantity, 0
    order.orderRef = f'strat_a|mmr:{reference}'
    server.order_tracker.on_trade(Trade(LONG, order, OrderStatus(
        orderId=order_id, permId=9001, status='Cancelled', filled=0, remaining=0, avgFillPrice=0)),
        completed=True)


async def _completed_row_without_an_order_id(server, reference, quantity):
    """The same row as IB's history can report it: only the permanent id and
    the reference - no order id, no client id."""
    await _completed_row(server, reference, quantity, order_id=0, client_id=0)
