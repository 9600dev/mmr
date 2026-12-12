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
it: BUG-23, pinned here as strict xfails, together with what ``mmr close``
then sends. They wait for the owner (decision 6): a repair that stopped
listing such rows was built in 2026-12 and taken out again, because an order
sized from one of them is an exit whenever the position is reported before the
order arrives - tests/test_stale_portfolio_row_at_the_broker.py has what was
measured and the question.

What is pinned as it is TODAY, pending the owner's decision on what a failed
live read should mean ("use the cache" or "unknown"): both readers answer a
read that RAISES from the cache, and the exit classifier's reader calls a
remembered row whose size was never stated flat.

Everything runs on a real ``IB`` (``tests/ib_boundary_harness.py``): the live
tables are ib_async's own, filled from the gateway's frames, and the cache is
fed by the same events that feed it in production.
"""
import math
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from ib_async import PnLSingle, Stock

from ib_boundary_harness import OTHER_ACCOUNT, reader_on as _trader, real_ib, reconnect as _reconnected
from trader.common.reactivex import SuccessFail
from trader.data.data_access import PortfolioSummary

ACCOUNT = 'DU_REVIEW_FAKE'
AIG = Stock('AIG', 'NYSE', 'USD', conId=61319701)
XOM = Stock('XOM', 'NYSE', 'USD', conId=13977)
BHP = Stock('BHP', 'ASX', 'AUD', conId=4036812)

BUG_23 = ('decision needed: 6 (BUG-23, returned to the owner by the review of fix unit U27, 2026-12-13) - when '
          'ib.portfolio() is empty the portfolio summary answers from a cache that never removes an entry and '
          'has no account filter. Not listing such a row loses an order the server calls an exit when the '
          'position is reported between the client\'s read and the server\'s: '
          'tests/test_stale_portfolio_row_at_the_broker.py')
UNKNOWN_READ_AS_FLAT = ('G16 (2026-12 gap register; latent, no BUG id): a remembered position whose size the '
                        'broker did not state reads 0.0 (flat) to the exit classifier, NaN to the executor\'s '
                        'snapshot')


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


class TestBug23TheSummaryServesTheCacheWhenTheBrokerSaysFlat:
    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_23)
    def test_a_position_closed_while_disconnected_is_not_listed_after_the_resync(self):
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

        assert trader._get_portfolio_summary_sync() == []      # ... and so must the summary

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_23)
    def test_the_last_position_closing_on_a_live_connection_leaves_an_empty_summary(self):
        # ib_async emits the closing item with position 0 and drops it from
        # ib.portfolio(); the cache keeps the zero row and the fallback serves it.
        ib, gateway = real_ib()
        trader = _trader(ib)
        gateway.portfolio(ACCOUNT, AIG, '11')
        gateway.portfolio(ACCOUNT, AIG, '0')
        assert ib.portfolio(ACCOUNT) == []
        assert trader._get_portfolio_summary_sync() == []

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_23)
    def test_a_remembered_item_of_another_account_is_never_listed(self):
        ib, gateway = real_ib()
        trader = _trader(ib)
        gateway.portfolio(OTHER_ACCOUNT, XOM, '5000')
        gateway.portfolio(OTHER_ACCOUNT, XOM, '0')    # gone from the live table, remembered by the cache
        gateway.portfolio(ACCOUNT, AIG, '11')
        gateway.portfolio(ACCOUNT, AIG, '0')
        assert all(row.account == ACCOUNT for row in trader._get_portfolio_summary_sync())

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_23)
    def test_close_sends_nothing_for_a_position_the_broker_no_longer_has(self):
        # What the stale row costs: `mmr close AIG` sizes its order from the
        # summary. The broker is flat, so SELL 11 at market is an opening short.
        from trader.sdk import MMR
        old, old_gateway = real_ib()
        trader = _trader(old)
        old_gateway.portfolio(ACCOUNT, AIG, '11')
        old_gateway.drop_socket()
        _reconnected(trader)

        client = MagicMock()
        client.is_setup = True
        rpc = client.rpc.return_value
        rpc.get_portfolio_summary.return_value = trader._get_portfolio_summary_sync()
        rpc.list_strategy_holdings.return_value = []
        rpc.place_order_simple.return_value = SuccessFail.success(obj=None)
        mmr = MMR.__new__(MMR)
        mmr._client, mmr._timeout, mmr._subscriptions = client, 5, []
        mmr._position_map, mmr._contract_map, mmr._container = {}, {}, MagicMock()
        mmr.strategy_holdings = lambda con_id: []
        mmr._market_order_notes = lambda contract: []

        result = mmr.close_position('AIG')

        assert not result.is_success()
        rpc.place_order_simple.assert_not_called()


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
        # TODAY'S BEHAVIOUR, pending the owner's decision on what an unknown
        # size means: the exit classifier's reader says 0.0 - flat - for the
        # row the executor's snapshot reports as NaN and the emergency close
        # refuses. What it should say is the spec's strict xfail
        # (tests/invariants/test_position_readers.py: every reader calls a
        # size the broker did not state unknown); this is what it says now.
        ib, gateway = real_ib()
        trader = _trader(ib, synced=False)
        gateway.position(ACCOUNT, AIG, None)                 # the last word on AIG: a message with no size
        assert [(p.contract.conId, p.position) for p in trader.get_positions()] == [(AIG.conId, None)]
        assert trader._signed_position(AIG.conId) == 0.0
        assert trader.order_reduces_exposure(AIG, 'SELL', 5) is False    # flat: a SELL is an open, and gated as one

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=UNKNOWN_READ_AS_FLAT)
    def test_every_reader_calls_a_size_the_broker_did_not_state_unknown(self):
        # What it should say. The same record is NaN in the executor's snapshot and refused by the emergency
        # close; the exit classifier's reader alone has an answer for it, and the answer is "flat". No order
        # is excused by it (the spec, tests/invariants/test_position_readers.py, holds that through the
        # resolvers), so this is a reader that disagrees with its neighbours, not a harm - which is why it
        # is pinned here, beside the reader, by its private name.
        ib, gateway = real_ib()
        trader = _trader(ib, synced=False)
        gateway.position(ACCOUNT, AIG, None)
        assert [(p.contract.conId, p.position) for p in trader.get_positions()] == [(AIG.conId, None)]
        signed = trader._signed_position(AIG.conId)
        assert signed is None or math.isnan(signed), f'unknown size read as {signed!r}'
