"""A holding the broker holds only PART of is kept, protected for what is
there, and exits what is there.

The rule (auto_executor ``_reconcile_once``): attribution is stripped - the
holding marked CLOSED_EXTERNALLY and its disaster stop cancelled - only when a
fresh, complete broker read shows the instrument FLAT. Fewer shares than
attributed is not flat: some of the strategy's shares were sold elsewhere (or
the journal is older than the broker, gap G82), the rest are still its own,
and stripping them leaves shares at the broker with no stop, no time exit and
no owner, while the next BUY opens on top of them.

Nothing pinned "kept while the broker holds fewer shares than attributed"
before this file: retiring the holding and cancelling its stop whenever
0 < broker < attributed (X06 skeptic mutant D43-a2) passed all 1,575 tests of
the 82 executor files (register correction 12; X06 extra 1). The table below
is exhaustive over the boundary: flat, one share, one short of the lot, the
lot, more than the lot - for two instruments with different lots, prices,
venues and currencies, and for two strategies sharing one instrument. The
flat side has a condition of its own, stated by its own control: a flat read
is believed only once the strategy's opening fill is older than the
position-report grace.

A real ``AutoExecutor`` on a real DuckDB + SQLite sidecar; the broker is the
``AccountBroker`` fake. An external sale is something that happened long after
the opening fill (``age_opening_fills``), as it is in life.
"""
from __future__ import annotations

import pytest

from stale_state_support import (
    AMD, PRICES, WDS, AccountBroker, Clock, executor_environment, signal, start_executor,
    stop_executor)
from test_intent_support import age_opening_fills
from trader.objects import Action

LOT = {WDS.conId: 140.0, AMD.conId: 30.0}
STOP_PCT = 8.0


@pytest.fixture
def book(tmp_path, monkeypatch):
    """(executor, broker, clock) with the strategy's lots opened and stopped."""
    clock = Clock()
    executor_environment(monkeypatch, clock, protective_pct=str(int(STOP_PCT)))
    broker = AccountBroker()
    executor = start_executor(tmp_path / 'mmr.duckdb', broker)
    built = []

    def open_lots(*keys):
        for strategy, conid in keys:
            executor._process_signal(signal(strategy, conid, Action.BUY, clock.next_bar(),
                                            quantity=LOT[conid]))
            assert executor.state.open_position(strategy, conid)['quantity'] == LOT[conid]
        built.append(True)
        return executor, broker, clock

    yield open_lots
    stop_executor(executor)


def _external(broker, executor, conid, now_held):
    """Sales (or purchases) made elsewhere leave the account holding
    ``now_held`` of the instrument, well after the strategy's fill."""
    broker.broker[conid] = now_held
    age_opening_fills(executor)


def _stops(broker, strategy, conid):
    return sorted((order_id, stop['quantity']) for order_id, stop in broker.active_stops.items()
                  if stop['order_ref'] == strategy and int(stop['con_id']) == conid)


BOUNDARY = [
    # (instrument, shares the account still holds)
    (WDS, 1.0), (WDS, 70.0), (WDS, 139.0),
    (AMD, 0.5), (AMD, 15.0), (AMD, 29.0),
]


@pytest.mark.parametrize('instrument,now_held', BOUNDARY,
                         ids=[f'{inst.symbol}-{held:g}-of-{LOT[inst.conId]:g}' for inst, held in BOUNDARY])
def test_fewer_shares_than_attributed_keeps_the_holding_protects_and_exits_what_is_there(
        book, instrument, now_held):
    conid = instrument.conId
    executor, broker, clock = book(('alpha', conid))
    (original, _), = _stops(broker, 'alpha', conid)
    _external(broker, executor, conid, now_held)

    # The reconciliation that decides whether the holding still exists.
    executor._reconciled = False
    executor._snapshot_cache = None
    executor._reconcile_once()
    holding = executor.state.open_position('alpha', conid)
    assert holding is not None and holding['quantity'] == LOT[conid], 'attribution was stripped'
    assert _stops(broker, 'alpha', conid) == [(original, LOT[conid])], 'reconciliation itself cancels nothing'

    # A full management pass then re-protects exactly what the account holds.
    executor.manage_positions()
    holding = executor.state.open_position('alpha', conid)
    assert holding is not None and holding['quantity'] == LOT[conid]
    (_new, covered), = _stops(broker, 'alpha', conid)
    assert covered == now_held, 'the stop must cover what is there: never more, never nothing'
    assert not [sent for sent in broker.sent if sent['kind'] == 'order' and sent['action'] == 'SELL']
    assert executor.status_metrics()['managed_positions'] == 1

    # And the strategy's exit sells what is there: not the lot, not nothing.
    executor._process_signal(signal('alpha', conid, Action.SELL, clock.next_bar()))
    sells = [(sent['quantity'], sent['held_before']) for sent in broker.sent
             if sent['kind'] == 'order' and sent['action'] == 'SELL']
    assert sells == [(now_held, now_held)]
    assert broker.broker[conid] == 0 and _stops(broker, 'alpha', conid) == []


@pytest.mark.parametrize('instrument,now_held', [(WDS, 140.0), (WDS, 141.0), (WDS, 640.0),
                                                 (AMD, 30.0), (AMD, 90.0)],
                         ids=['WDS-exactly-the-lot', 'WDS-one-more', 'WDS-with-500-of-the-operators',
                              'AMD-exactly-the-lot', 'AMD-with-60-of-the-operators'])
def test_control_at_least_the_lot_keeps_the_holding_and_its_original_stop(book, instrument, now_held):
    conid = instrument.conId
    executor, broker, _clock = book(('alpha', conid))
    before = _stops(broker, 'alpha', conid)
    _external(broker, executor, conid, now_held)
    executor.manage_positions()
    assert executor.state.open_position('alpha', conid)['quantity'] == LOT[conid]
    assert _stops(broker, 'alpha', conid) == before == [(before[0][0], LOT[conid])]
    # 8% below the entry price of THIS instrument, on its own cost.
    stop_price = broker.active_stops[before[0][0]]['aux_price']
    assert stop_price == pytest.approx(PRICES[conid] * (1 - STOP_PCT / 100), abs=0.01)


@pytest.mark.parametrize('instrument', [WDS, AMD], ids=['WDS', 'AMD'])
def test_control_a_flat_account_retires_the_holding_and_cancels_its_stop(book, instrument):
    """The other side of the boundary, so the table above is a boundary: zero
    shares is the one quantity that strips attribution."""
    conid = instrument.conId
    executor, broker, _clock = book(('alpha', conid))
    _external(broker, executor, conid, 0.0)
    executor.manage_positions()
    assert executor.state.open_position('alpha', conid) is None
    assert _stops(broker, 'alpha', conid) == []
    assert not [sent for sent in broker.sent if sent['kind'] == 'order' and sent['action'] == 'SELL']


@pytest.mark.parametrize('instrument', [WDS, AMD], ids=['WDS', 'AMD'])
def test_control_a_flat_read_inside_the_position_report_grace_retires_nothing(book, monkeypatch, instrument):
    """Flat has a condition of its own: it has to be believable. The broker
    reports an execution before the position it creates, so for a while after
    the strategy's own opening fill a complete position read may not list the
    instrument (live, ASX, 2026-12-09: bought, absent from a read 0.38 s
    later). Stripping the attribution on that read leaves shares that ARE
    there with no stop, no exit and no owner, and the next BUY doubles them.

    The same flat read as the control above, with the same hour-old fill; the
    only difference is that the grace is a day instead of a minute (stated
    through the executor's own setting, not left to the test's clock)."""
    conid = instrument.conId
    executor, broker, clock = book(('alpha', conid))
    before = _stops(broker, 'alpha', conid)
    monkeypatch.setenv('MMR_POSITION_REPORT_GRACE_S', '86400')
    _external(broker, executor, conid, 0.0)
    executor.manage_positions()
    holding = executor.state.open_position('alpha', conid)
    assert holding is not None and holding['quantity'] == LOT[conid], 'attribution was stripped on a flat read'
    assert _stops(broker, 'alpha', conid) == before, 'its stop was cancelled'
    assert not [sent for sent in broker.sent if sent['kind'] == 'cancel']

    broker.broker[conid] = LOT[conid]            # the position report catches up
    executor.manage_positions()
    assert executor.state.open_position('alpha', conid)['quantity'] == LOT[conid]
    assert _stops(broker, 'alpha', conid) == before
    executor._process_signal(signal('alpha', conid, Action.SELL, clock.next_bar()))
    assert [(sent['quantity'], sent['held_before']) for sent in broker.sent
            if sent['kind'] == 'order' and sent['action'] == 'SELL'] == [(LOT[conid], LOT[conid])]
    assert broker.broker[conid] == 0 and _stops(broker, 'alpha', conid) == []


def test_two_strategies_sharing_an_instrument_both_keep_holdings_the_account_holds_part_of(book):
    """The account holds 100 WDS; alpha and beta are each attributed 140, and
    alpha also holds its full AMD lot. Neither WDS holding is stripped, no
    stop is larger than the account holds, the 100 shares that are there are
    covered, and AMD is untouched.

    Each strategy asks for a stop on the same 100 shares. This fake accepts
    both; the real trader's reduction coordination lets one stand and defers
    the other. What is asserted is true of either."""
    executor, broker, _clock = book(('alpha', WDS.conId), ('beta', WDS.conId), ('alpha', AMD.conId))
    amd_before = _stops(broker, 'alpha', AMD.conId)
    _external(broker, executor, WDS.conId, 100.0)
    executor.manage_positions()
    covered = []
    for strategy in ('alpha', 'beta'):
        holding = executor.state.open_position(strategy, WDS.conId)
        assert holding is not None and holding['quantity'] == 140, f'{strategy}: attribution was stripped'
        covered += [quantity for _order_id, quantity in _stops(broker, strategy, WDS.conId)]
    assert covered and max(covered) <= 100, f'a stop larger than the 100 shares the account holds: {covered}'
    assert sum(covered) >= 100, f'shares that are there are left without a stop: {covered}'
    assert executor.state.open_position('alpha', AMD.conId)['quantity'] == 30
    assert _stops(broker, 'alpha', AMD.conId) == amd_before
    assert executor.status_metrics()['managed_positions'] == 3
