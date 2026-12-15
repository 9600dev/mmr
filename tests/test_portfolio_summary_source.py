"""Which source answers "what do we hold?" - the broker, or MMR's own cache.

Two server-side readers answer that question for everything above them:

* ``Trader.get_positions`` - the exit classifier, the flip splitter, reduction
  coordination and the emergency close read it;
* ``Trader._get_portfolio_summary_sync`` - ``mmr portfolio``, ``mmr close``,
  ``resize-positions``, the risk report and the strategy runtime read it.

Each asks ib_async first and has a fallback: ``Trader.portfolio``, a cache fed
by position / portfolio events that never removes an entry and has no account
filter. ``get_positions`` learned on 2026-11-14 that an EMPTY live answer on a
synced connection means flat (the cache had reported a position closed during
an outage, and a SELL against it went out ungated). The summary never learned
it (BUG-23), and by the owner's decision it is not taught: "exits keep the
cache" (2026-12-13, row 11 of the decisions log; the question was remediation
decision 6). A repair that stopped listing such rows was built in 2026-12 and
taken out again, because an order sized from one of them is an exit whenever
the position is reported before the order arrives -
tests/test_stale_portfolio_row_at_the_broker.py has what was measured. So the
summary serves what the cache remembers whenever ``ib.portfolio()`` fails or
lists nothing, and this file says so in plain tests (until fix unit D66 four
of them were strict xfails that asked for the opposite), together with what
``mmr close`` then sends. What bounds it: ``close`` may only reduce (decision
25, fix unit D34), and asks the positions read when the row reads zero or has
no size (fix unit D64).

What the same answer leaves as it is: both readers answer a read that RAISES
from the cache (the tests of that carry the words they were written with), and
the exit classifier's reader calls a remembered row whose size was never
stated flat.

Everything runs on a real ``IB`` (``tests/ib_boundary_harness.py``): the live
tables are ib_async's own, filled from the gateway's frames, and the cache is
fed by the same events that feed it in production.
"""
import math
import os
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from ib_async import PnLSingle, Stock

from ib_boundary_harness import OTHER_ACCOUNT, reader_on as _trader, real_ib, reconnect as _reconnected
from trader.data.data_access import PortfolioSummary

ACCOUNT = 'DU_REVIEW_FAKE'
AIG = Stock('AIG', 'NYSE', 'USD', conId=61319701)
XOM = Stock('XOM', 'NYSE', 'USD', conId=13977)
BHP = Stock('BHP', 'ASX', 'AUD', conId=4036812)

def _rows(summary):
    return sorted((row.account, row.contract.symbol, row.position) for row in summary)


# ---------------------------------------------------------------------------
# The summary
# ---------------------------------------------------------------------------

class TestTheSummaryIsTheBrokersPortfolio:
    def test_it_lists_the_pinned_accounts_items_as_floats(self):
        ib, gateway = real_ib()
        trader = _trader(ib)
        gateway.portfolio(ACCOUNT, AIG, '11', price=79.06)
        gateway.portfolio(ACCOUNT, BHP, '-40.5', price=44.0)
        trader.pnl.cache[str((ACCOUNT, AIG.conId))] = PnLSingle(account=ACCOUNT, conId=AIG.conId, dailyPnL=-12.5)

        summary = trader._get_portfolio_summary_sync()

        assert _rows(summary) == [(ACCOUNT, 'AIG', 11.0), (ACCOUNT, 'BHP', -40.5)]
        aig = next(row for row in summary if row.contract.symbol == 'AIG')
        assert isinstance(aig, PortfolioSummary)
        assert (aig.marketPrice, aig.marketValue, aig.averageCost, aig.dailyPNL) == (79.06, 11 * 79.06, 79.06, -12.5)
        numbers = (aig.position, aig.marketValue, aig.averageCost, aig.unrealizedPNL, aig.realizedPNL,
                   aig.marketPrice, aig.dailyPNL)
        assert all(type(number) is float for number in numbers)
        bhp = next(row for row in summary if row.contract.symbol == 'BHP')
        assert math.isnan(bhp.dailyPNL)             # no daily PnL computed for it yet

    def test_another_accounts_item_is_not_listed(self):
        # Two managed accounts under one login: the wrapper holds both.
        ib, gateway = real_ib()
        trader = _trader(ib)
        gateway.portfolio(ACCOUNT, AIG, '11')
        gateway.portfolio(OTHER_ACCOUNT, XOM, '5000')
        assert len(ib.portfolio()) == 2
        assert _rows(trader._get_portfolio_summary_sync()) == [(ACCOUNT, 'AIG', 11.0)]

    def test_what_the_broker_lists_wins_over_anything_the_cache_remembers(self):
        ib, gateway = real_ib()
        trader = _trader(ib)
        gateway.portfolio(ACCOUNT, AIG, '11')
        gateway.portfolio(ACCOUNT, XOM, '30')
        gateway.portfolio(OTHER_ACCOUNT, BHP, '700')
        gateway.portfolio(ACCOUNT, XOM, '0')          # XOM is closed: ib_async drops it, the cache keeps a zero row
        gateway.portfolio(ACCOUNT, AIG, '7')          # and AIG is trimmed
        assert sorted(item.contract.symbol for item in trader.portfolio.get_portfolio_items()) == ['AIG', 'BHP', 'XOM']

        assert _rows(trader._get_portfolio_summary_sync()) == [(ACCOUNT, 'AIG', 7.0)]

    def test_nothing_held_and_nothing_remembered_is_an_empty_summary(self):
        ib, gateway = real_ib()
        assert _trader(ib)._get_portfolio_summary_sync() == []

    def test_with_no_account_configured_every_account_is_listed(self):
        ib, gateway = real_ib()
        trader = _trader(ib)
        trader.ib_account = ''
        gateway.portfolio(ACCOUNT, AIG, '11')
        gateway.portfolio(OTHER_ACCOUNT, XOM, '5000')
        assert _rows(trader._get_portfolio_summary_sync()) == [(ACCOUNT, 'AIG', 11.0), (OTHER_ACCOUNT, 'XOM', 5000.0)]


class TestTheSummarysFallbackToTheCache:
    """Today's behaviour, as it is. The first is the documented reason for the
    fallback; the second is pending the owner's decision on failed reads."""

    def test_before_the_connection_has_synced_an_empty_portfolio_is_answered_from_the_cache(self):
        # "If ib_async returned empty (e.g. subscription not ready) but our
        # local cache has items from a prior event, prefer the cache."
        old, old_gateway = real_ib()
        trader = _trader(old, synced=False)
        old_gateway.portfolio(ACCOUNT, AIG, '11')
        old_gateway.drop_socket()
        fresh, _ = real_ib()                          # reconnected; nothing has arrived on it yet
        trader.client = SimpleNamespace(ib=fresh)
        assert fresh.portfolio() == []

        assert _rows(trader._get_portfolio_summary_sync()) == [(ACCOUNT, 'AIG', 11.0)]

    def test_a_portfolio_read_that_raises_is_answered_from_the_cache(self, caplog):
        ib, gateway = real_ib()
        trader = _trader(ib)
        gateway.portfolio(ACCOUNT, AIG, '11')
        broken = SimpleNamespace(portfolio=MagicMock(side_effect=ConnectionError('socket closed')))
        trader.client = SimpleNamespace(ib=broken)

        assert _rows(trader._get_portfolio_summary_sync()) == [(ACCOUNT, 'AIG', 11.0)]
        assert 'ib.portfolio() failed, falling back to local cache' in caplog.text
        broken.portfolio.assert_called_once_with(account=ACCOUNT)


class TestTheSummaryServesTheCacheWhenTheBrokerListsNothing:
    """Decided 2026-12-13: exits keep the cache (decision 11; BUG-23 stays as
    it is in the code). Each test says what the summary SERVES when
    ``ib.portfolio()`` lists nothing for the account, and fails on a tree whose
    summary filters the cache - by what the broker holds, by the account, or by
    a size of zero - so that such a filter cannot land unnoticed: it would
    delay an exit in the moment a position is reported
    (tests/test_stale_portfolio_row_at_the_broker.py, the race). The control
    is the class at the top: what the broker lists wins over anything the
    cache remembers."""

    def test_a_position_closed_while_disconnected_is_still_listed_after_the_resync(self):
        old, old_gateway = real_ib()
        trader = _trader(old)
        old_gateway.portfolio(ACCOUNT, AIG, '11')
        old_gateway.position(ACCOUNT, AIG, '11')
        old_gateway.drop_socket()
        # AIG is sold while MMR is down (its stop fills). The new session
        # syncs and has nothing: the account is flat.
        fresh, _ = _reconnected(trader)
        assert fresh.portfolio(ACCOUNT) == [] and fresh.positions(ACCOUNT) == []
        assert trader.get_positions() == []           # the positions reader says flat ...

        # ... and the summary goes on listing the row the cache remembers
        assert _rows(trader._get_portfolio_summary_sync()) == [(ACCOUNT, 'AIG', 11.0)]

    def test_the_last_position_closing_on_a_live_connection_leaves_its_zero_row_in_the_summary(self):
        # ib_async emits the closing item with position 0 and drops it from
        # ib.portfolio(); the cache keeps the zero row and the fallback serves it.
        # (It is how the sizer hears of the day's loss of a position closed
        # since, and a zero row sends `close` on to the positions read: D64.)
        ib, gateway = real_ib()
        trader = _trader(ib)
        gateway.portfolio(ACCOUNT, AIG, '11')
        gateway.portfolio(ACCOUNT, AIG, '0')
        assert ib.portfolio(ACCOUNT) == []
        assert _rows(trader._get_portfolio_summary_sync()) == [(ACCOUNT, 'AIG', 0.0)]

    def test_a_remembered_item_of_another_account_is_listed(self):
        # The cache has no account filter and the fallback adds none: a row of
        # another account of the same login is served beside our own ...
        ib, gateway = real_ib()
        trader = _trader(ib)
        gateway.portfolio(OTHER_ACCOUNT, XOM, '5000')
        gateway.portfolio(OTHER_ACCOUNT, XOM, '0')    # gone from the live table, remembered by the cache
        gateway.portfolio(ACCOUNT, AIG, '11')
        gateway.portfolio(ACCOUNT, AIG, '0')
        assert ib.portfolio() == []
        assert _rows(trader._get_portfolio_summary_sync()) == [(ACCOUNT, 'AIG', 0.0), (OTHER_ACCOUNT, 'XOM', 0.0)]

        # ... with the size it was last heard with, when that was not zero.
        old, old_gateway = real_ib()
        trader = _trader(old)
        old_gateway.portfolio(OTHER_ACCOUNT, XOM, '5000')
        old_gateway.drop_socket()
        fresh, _ = _reconnected(trader)
        assert fresh.portfolio() == []
        assert _rows(trader._get_portfolio_summary_sync()) == [(OTHER_ACCOUNT, 'XOM', 5000.0)]

    # (This file is in a mutation run's test selection for the broker-number readers; the whole
    # stack of the test below is not that run's oracle and is left out of it.)
    @pytest.mark.skipif('MUTANT_UNDER_TEST' in os.environ, reason='drives the whole order stack; not under mutmut')
    @pytest.mark.asyncio
    async def test_close_of_a_position_the_broker_no_longer_has_is_asked_for_reduce_only_and_nothing_is_sent(
            self, tmp_path):
        # What the stale row costs now, through the real command line, SDK,
        # RPC handler and Trader over ib_async's own IB: `mmr close AIG` still
        # finds the row and sizes its order from it - SELL 11 - and says that
        # the order may only reduce (decision 25). The server reads the
        # position itself, finds nothing to reduce and sends nothing. (Until
        # fix unit D34 it sold 11 short with the proposal requirement off.)
        from test_stale_portfolio_row_at_the_broker import FLAT_WITH_A_STALE_ROW, _observe as at_a_real_server
        seen = await at_a_real_server(tmp_path, FLAT_WITH_A_STALE_ROW, ['close AIG --yes'])

        assert seen.listed == [(ACCOUNT, 'AIG', 11.0)] and seen.held == []
        assert seen.calls == [('place_order_simple', 'SELL', 11.0)]     # asked for, sized from the row ...
        assert seen.reduce_only == [True]                               # ... reduce-only ...
        assert seen.sent == [] and seen.working == []                   # ... and nothing reaches the broker
        assert seen.replies[-1]['success'] is False
        assert 'nothing was sent' in seen.replies[-1]['message']


# ---------------------------------------------------------------------------
# The positions reader
# ---------------------------------------------------------------------------

class TestThePositionsReader:
    def test_it_lists_the_pinned_accounts_live_rows(self):
        ib, gateway = real_ib()
        trader = _trader(ib)
        gateway.position(ACCOUNT, AIG, '11')
        gateway.position(ACCOUNT, BHP, '-40.5')
        gateway.position(OTHER_ACCOUNT, XOM, '5000')
        assert sorted((p.contract.symbol, p.position) for p in trader.get_positions()) == [
            ('AIG', Decimal('11')), ('BHP', Decimal('-40.5'))]

    @pytest.mark.parametrize('synced', [True, False])
    def test_with_no_account_configured_no_holding_is_believed(self, synced):
        # TODAY'S BEHAVIOUR, and the opposite of the summary's (which lists every account when none is
        # pinned): the reader the exit classifier asks believes no row at all - live or remembered - so no
        # order is an exit on the strength of whichever account happens to hold the instrument. While an
        # account IS pinned, ib_async's own per-account table makes the reader's account filter on live
        # rows redundant; here it is the only thing between another account's long and an ungated SELL.
        ib, gateway = real_ib()
        trader = _trader(ib, synced=synced)
        trader.ib_account = ''
        gateway.position(ACCOUNT, AIG, '11')
        gateway.position(OTHER_ACCOUNT, XOM, '5000')
        assert len(ib.positions()) == 2 and len(trader.portfolio.get_positions()) == 2
        assert trader.get_positions() == []
        for contract in (AIG, XOM):
            assert trader.order_reduces_exposure(contract, 'SELL', 5) is False
            plan = trader.split_for_order(contract, 'SELL', 5)
            assert (plan.reduce_qty, plan.open_qty) == (0.0, 5.0)

    def test_empty_on_a_synced_connection_is_flat_whatever_the_cache_remembers(self):
        old, old_gateway = real_ib()
        trader = _trader(old)
        old_gateway.position(ACCOUNT, AIG, '11')
        old_gateway.drop_socket()
        _reconnected(trader)
        assert [p.position for p in trader.portfolio.get_positions()] == [Decimal('11')]
        assert trader.get_positions() == []
        assert trader._signed_position(AIG.conId) == 0.0

    def test_before_the_connection_has_synced_the_cache_bridges_the_gap(self):
        old, old_gateway = real_ib()
        trader = _trader(old)
        old_gateway.position(ACCOUNT, AIG, '11')
        old_gateway.position(OTHER_ACCOUNT, XOM, '5000')
        old_gateway.drop_socket()
        fresh, _ = real_ib()
        trader.client = SimpleNamespace(ib=fresh)     # reconnected, positions not synced yet
        assert [(p.account, p.contract.symbol) for p in trader.get_positions()] == [(ACCOUNT, 'AIG')]

    def test_a_marker_left_by_an_earlier_connection_does_not_count(self):
        old, old_gateway = real_ib()
        trader = _trader(old)                          # synced on the OLD connection
        old_gateway.position(ACCOUNT, AIG, '11')
        fresh, _ = real_ib()
        trader.client = SimpleNamespace(ib=fresh)
        assert [p.contract.symbol for p in trader.get_positions()] == ['AIG']

    def test_a_positions_read_that_raises_is_answered_from_the_cache(self, caplog):
        # TODAY'S BEHAVIOUR, pending the owner's decision: a failed live read
        # is not "unknown" to the exit classifier, it is whatever the cache
        # last heard - for the pinned account only.
        ib, gateway = real_ib()
        trader = _trader(ib)
        gateway.position(ACCOUNT, AIG, '11')
        gateway.position(OTHER_ACCOUNT, XOM, '5000')
        broken = SimpleNamespace(positions=MagicMock(side_effect=ConnectionError('socket closed')),
                                 isConnected=lambda: True)
        trader.client = SimpleNamespace(ib=broken)
        trader._positions_synced_ib = broken

        assert [(p.account, p.contract.symbol, p.position) for p in trader.get_positions()] == [
            (ACCOUNT, 'AIG', Decimal('11'))]
        assert 'ib.positions() failed, using cache' in caplog.text
        assert trader._signed_position(AIG.conId) == 11.0
        assert trader.order_reduces_exposure(AIG, 'SELL', 5) is True     # exit-class, on the cache's word

    def test_when_the_cache_cannot_be_read_either_the_position_is_unknown(self):
        ib, gateway = real_ib()
        trader = _trader(ib, synced=False)

        class Unreadable:
            def get_positions(self):
                raise RuntimeError('cache unreadable')

        trader.portfolio = Unreadable()
        with pytest.raises(RuntimeError):
            trader.get_positions()
        assert trader._signed_position(AIG.conId) is None
        assert trader.order_reduces_exposure(AIG, 'SELL', 5) is False    # not provably an exit: gated like an open

    def test_a_remembered_row_whose_size_was_never_stated_is_read_as_flat(self):
        # Decided 2026-12-13: the exit classifier's reader is unchanged; the
        # opening side's reader says unknown. This reader says 0.0 - flat -
        # for the row the executor's snapshot reports as NaN and the
        # emergency close refuses, and no order becomes an exit by it. The
        # reader an OPENING is valued on is the next test.
        ib, gateway = real_ib()
        trader = _trader(ib, synced=False)
        gateway.position(ACCOUNT, AIG, None)                 # the last word on AIG: a message with no size
        assert [(p.contract.conId, p.position) for p in trader.get_positions()] == [(AIG.conId, None)]
        assert trader._signed_position(AIG.conId) == 0.0
        assert trader.order_reduces_exposure(AIG, 'SELL', 5) is False    # flat: a SELL is an open, and gated as one

    def test_the_reader_an_opening_is_valued_on_calls_a_size_the_broker_did_not_state_unknown(self):
        # The decided statement (owner decision 72, 2026-12-13: "a row with no size is unknown for opens").
        # Until then this test asked it of every reader, the exit classifier's included, and was a strict
        # xfail; the classifier's reader keeps its answer (the test above) and no order is excused by it (the
        # spec, tests/invariants/test_position_readers.py). What was a harm is the VALUATION: an add to a
        # holding of unknown size was judged for concentration as if nothing were held (BUG-155). The reader
        # an opening is valued on says unknown, and the exposure handed to the gate is NaN - unevaluable, as
        # when the read fails. Through both order paths: tests/test_opening_position_order_paths.py.
        ib, gateway = real_ib()
        trader = _trader(ib, synced=False)
        gateway.position(ACCOUNT, AIG, None)
        assert [(p.contract.conId, p.position) for p in trader.get_positions()] == [(AIG.conId, None)]
        assert trader._opening_position(AIG.conId) is None
        assert math.isnan(trader.aggregate_position_value(AIG, 'BUY', 100, 1000.0))
