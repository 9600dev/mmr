"""Exits in the state BUG-426's repair is about: what reaches the broker, written down.

The repair (tests/test_opening_part_is_judged_on_itself.py) raises one figure -
the exposure the position cap is asked about - for the opening part of a
position-crossing order, and it matters in one state: an order has just filled
and the position read does not show it yet, under a cap the part does not fit.
It is reached only from the two branches an order takes when the server has NOT
classified it as an exit. That is by construction; this file is the same
statement measured, in that very state: a fill the position read lags, a cap of
500 (0.5% of the account).

Every exit below was run through the real stack (``tests/staged_broker.py``:
the RPC handler, the Trader, the real risk gate on a real event store, the
chokepoint, reduction coordination and the durable intent journal are the real
ones) on the tree before the repair (826ff6bf) and on the tree with it. Each
row is one order as it crossed the IB adapter, in every field - the rows of
tests/test_manual_orders_at_the_broker.py - with the cancels and the success
of every reply. The file passes on both trees as it stands: nothing an exit
sends, cancels or answers differs.

The one difference between the trees is the one the repair states, and it is
not an exit: the OPENING part of a crossing order that does not fit under the
cap (``TestTheClosingPartOfACrossingOrder``: the closing part is the first
row on both trees; what follows it is asserted in the other file).

Note what several of these rows are. An exit sent while the read lags is
classified against the stale holding, so a second close of 100 goes out for
shares the first has already sold (the owner's question BUG-282, decision 80).
That is today's behaviour on both trees and is written down here as it is, not
as it should be.
"""
import asyncio
import datetime as dt

import pytest

from gate_harness import GateClock
from staged_broker import audit, other
from test_manual_orders_at_the_broker import Run, lmt, mkt, stp

PATHS = ('direct', 'approve')
OWNER = {'direct': 'global', 'approve': 'proposal'}


def at_the_broker(tmp_path, monkeypatch, requests, **stack_kwargs):
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)

    async def go():
        run = Run(tmp_path, **stack_kwargs)
        try:
            run.cap(0.005)
            await requests(run)
            return dict(sent=run.sent(), cancels=list(run.broker.cancels), working=run.working(),
                        succeeded=[reply.is_success() for reply in run.replies],
                        errors=[str(reply.error) for reply in run.replies],
                        statuses=[run.broker.status(sent.order_id) for sent in run.broker.sent])
        finally:
            run.stack.close()

    return asyncio.run(go())


class TestExitsInTheGap:
    def test_a_plain_close_direct(self, tmp_path, monkeypatch):
        """SELL 100 fills at once; the read still says 100; SELL 100 again."""
        async def requests(run):
            run.fills_at_once_and_the_position_lags(100)
            await run.direct(audit(), 'SELL', 100)
            await run.direct(audit(), 'SELL', 100)

        seen = at_the_broker(tmp_path, monkeypatch, requests, held=100)

        assert seen['sent'] == [mkt('AUDIT', 'SELL', 100), mkt('AUDIT', 'SELL', 100)]
        assert seen['succeeded'] == [True, True] and seen['cancels'] == []
        assert seen['statuses'] == ['Filled', 'Submitted']

    def test_a_plain_close_approved(self, tmp_path, monkeypatch):
        async def requests(run):
            run.fills_at_once_and_the_position_lags(100)
            await run.approve(audit(), 'SELL', 100)
            await run.approve(audit(), 'SELL', 100)

        seen = at_the_broker(tmp_path, monkeypatch, requests, held=100)

        assert seen['sent'] == [mkt('AUDIT', 'SELL', 100, owner='proposal'), mkt('AUDIT', 'SELL', 100, owner='proposal')]
        assert seen['succeeded'] == [True, True] and seen['cancels'] == []

    def test_a_partial_close_at_a_limit(self, tmp_path, monkeypatch):
        """SELL 60 fills at once; the read still says 100; an approved SELL 40 at 9.50."""
        async def requests(run):
            run.fills_at_once_and_the_position_lags(60)
            await run.direct(audit(), 'SELL', 60)
            await run.approve(audit(), 'SELL', 40, limit=9.5)

        seen = at_the_broker(tmp_path, monkeypatch, requests, held=100)

        assert seen['sent'] == [mkt('AUDIT', 'SELL', 60), lmt('AUDIT', 'SELL', 40, 9.5, owner='proposal')]
        assert seen['succeeded'] == [True, True] and seen['cancels'] == []
        assert seen['working'] == [('AUDIT', 'SELL', 40.0, 'LMT')]

    def test_an_exit_beside_another_owners_working_stop(self, tmp_path, monkeypatch):
        """A strategy's stop for 40 is working. SELL 60 fills at once; the read still says
        100; a second SELL 60 goes out beside the stop."""
        async def requests(run):
            await run.protect(audit(), 'SELL', 40, owner='orb_audit')
            run.fills_at_once_and_the_position_lags(60)
            await run.direct(audit(), 'SELL', 60)
            await run.direct(audit(), 'SELL', 60)

        seen = at_the_broker(tmp_path, monkeypatch, requests, held=100)

        assert seen['sent'] == [stp('AUDIT', 'SELL', 40, 8.25, owner='orb_audit'),
                                mkt('AUDIT', 'SELL', 60), mkt('AUDIT', 'SELL', 60)]
        assert seen['succeeded'] == [True, True, True] and seen['cancels'] == []
        assert seen['working'] == [('AUDIT', 'SELL', 40.0, 'STP'), ('AUDIT', 'SELL', 60.0, 'MKT')]

    def test_an_exit_beside_the_operators_own_working_stop(self, tmp_path, monkeypatch):
        """The operator's stop for the whole holding is working. A close of 60 makes it give
        way and fills at once; the read still says 100; a new stop for the 100 it shows."""
        async def requests(run):
            await run.protect(audit(), 'SELL', 100)
            run.fills_at_once_and_the_position_lags(60)
            await run.direct(audit(), 'SELL', 60)
            await run.protect(audit(), 'SELL', 100, aux_price=9.0)

        seen = at_the_broker(tmp_path, monkeypatch, requests, held=100)

        assert seen['sent'] == [stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 60), stp('AUDIT', 'SELL', 100, 9.0)]
        assert seen['succeeded'] == [True, True, True] and seen['cancels'] == [1]
        assert seen['working'] == [('AUDIT', 'SELL', 100.0, 'STP')]

    def test_a_strategys_close(self, tmp_path, monkeypatch):
        """The executor's door: the expressive path, the strategy as owner, its own intent
        id. Its close of 60 fills at once; the read still says 100; its close of 40."""
        async def requests(run):
            run.fills_at_once_and_the_position_lags(60)
            await run.approve(audit(), 'SELL', 60, owner='orb_audit', client_intent_id='close:orb_audit:100:1')
            await run.approve(audit(), 'SELL', 40, owner='orb_audit', client_intent_id='close:orb_audit:100:2')

        seen = at_the_broker(tmp_path, monkeypatch, requests, held=100)

        assert seen['sent'] == [mkt('AUDIT', 'SELL', 60, owner='orb_audit'), mkt('AUDIT', 'SELL', 40, owner='orb_audit')]
        assert seen['succeeded'] == [True, True] and seen['cancels'] == []
        assert seen['working'] == [('AUDIT', 'SELL', 40.0, 'MKT')]

    def test_the_emergency_close(self, tmp_path, monkeypatch):
        async def requests(run):
            run.fills_at_once_and_the_position_lags(60)
            await run.direct(audit(), 'SELL', 60)
            await run.emergency(audit(), 40, 'orb_audit')

        seen = at_the_broker(tmp_path, monkeypatch, requests, held=100)

        assert seen['sent'] == [mkt('AUDIT', 'SELL', 60), mkt('AUDIT', 'SELL', 40, owner='orb_audit')]
        assert seen['succeeded'] == [True, True] and seen['cancels'] == []

    def test_a_cover_of_a_short(self, tmp_path, monkeypatch):
        """The mirror: short 40. BUY 25 fills at once; the read still says -40; BUY 15."""
        async def requests(run):
            run.fills_at_once_and_the_position_lags(25)
            await run.direct(other(), 'BUY', 25)
            await run.approve(other(), 'BUY', 15)

        seen = at_the_broker(tmp_path, monkeypatch, requests, other_held=-40)

        assert seen['sent'] == [mkt('OTHER', 'BUY', 25), mkt('OTHER', 'BUY', 15, owner='proposal')]
        assert seen['succeeded'] == [True, True] and seen['cancels'] == []

    def test_a_stop_for_the_holding_the_read_shows(self, tmp_path, monkeypatch):
        async def requests(run):
            run.fills_at_once_and_the_position_lags(60)
            await run.direct(audit(), 'SELL', 60)
            await run.protect(audit(), 'SELL', 100)

        seen = at_the_broker(tmp_path, monkeypatch, requests, held=100)

        assert seen['sent'] == [mkt('AUDIT', 'SELL', 60), stp('AUDIT', 'SELL', 100, 8.25)]
        assert seen['succeeded'] == [True, True] and seen['cancels'] == []


class TestTheClosingPartOfACrossingOrder:
    """The closing part goes first and goes out whole, whatever becomes of the part
    that opens."""

    @pytest.mark.parametrize('path', PATHS)
    def test_it_is_the_first_order_at_the_broker_and_it_fills(self, path, tmp_path, monkeypatch):
        """100 held, SELL 250, the closing 100 filling at once: the state in which the
        opening 150 are refused now and were placed before."""
        async def requests(run):
            run.fills_at_once_and_the_position_lags(100)
            await getattr(run, path)(audit(), 'SELL', 250)

        seen = at_the_broker(tmp_path, monkeypatch, requests, held=100)

        assert seen['sent'][0] == mkt('AUDIT', 'SELL', 100, owner=OWNER[path])
        assert seen['statuses'][0] == 'Filled' and seen['cancels'] == []
        assert all(row[1] == 'SELL' and row[2] == 150.0 for row in seen['sent'][1:]), 'something else was sent'

    @pytest.mark.parametrize('path', PATHS)
    def test_a_second_crossing_order_in_the_gap(self, path, tmp_path, monkeypatch):
        """A close of 100 fills at once; the read still says 100; SELL 250. Its closing
        part is sized by that read and goes out for 100, on both trees."""
        async def requests(run):
            run.fills_at_once_and_the_position_lags(100)
            await getattr(run, path)(audit(), 'SELL', 100)
            await getattr(run, path)(audit(), 'SELL', 250)

        seen = at_the_broker(tmp_path, monkeypatch, requests, held=100)

        assert seen['sent'][:2] == [mkt('AUDIT', 'SELL', 100, owner=OWNER[path])] * 2
        assert seen['statuses'][:2] == ['Filled', 'Submitted'] and seen['cancels'] == []
        assert all(row[1] == 'SELL' and row[2] == 150.0 for row in seen['sent'][2:]), 'something else was sent'

    @pytest.mark.parametrize('path', PATHS)
    def test_with_an_opening_part_that_fits_both_go_out(self, path, tmp_path, monkeypatch):
        async def requests(run):
            run.fills_at_once_and_the_position_lags(100)
            await getattr(run, path)(audit(), 'SELL', 150)

        seen = at_the_broker(tmp_path, monkeypatch, requests, held=100)

        assert seen['sent'] == [mkt('AUDIT', 'SELL', 100, owner=OWNER[path]), mkt('AUDIT', 'SELL', 50, owner=OWNER[path])]
        assert seen['succeeded'] == [True] and seen['cancels'] == []

    @pytest.mark.parametrize('path', PATHS)
    def test_the_cover_that_crosses(self, path, tmp_path, monkeypatch):
        async def requests(run):
            run.fills_at_once_and_the_position_lags(40)
            await getattr(run, path)(other(), 'BUY', 100)

        seen = at_the_broker(tmp_path, monkeypatch, requests, other_held=-40)

        assert seen['sent'][0] == mkt('OTHER', 'BUY', 40, owner=OWNER[path])
        assert seen['statuses'][0] == 'Filled' and seen['cancels'] == []
        assert all(row[1] == 'BUY' and row[2] == 60.0 for row in seen['sent'][1:]), 'something else was sent'
