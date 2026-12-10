"""Empty journals are not a flat book.

Gap G85 (X06-D20 + D30 + D40; X06 property 6). When the database volume is
lost and there is no usable backup, the stack starts on journals it creates
empty: no restore marker, no message, opens allowed. The strategy's positions
are still at the broker, and so is the GTC stop that carries its order
reference - but the executor attributes nothing, so a SELL signal is "SELL
while flat", `strategies adopt` has no row to adopt, the orphan stop is
nobody's to cancel, and the next BUY signal opens on top.

This is not a defect one can mutate: a fresh install is ALSO a start on empty
journals beside whatever the account holds, and there opens must work. What
tells the two apart is at the broker: orders - working or in its history -
that carry THIS deployment's order references. The statement of record

    for ALL starts on empty journals, while the broker reports orders carrying
    this deployment's order references, no open is placed without an explicit
    acknowledgement

is the owner's decision 17 and is committed as a strict xfail ('decision
needed'); today's behaviour is pinned by name beside it, and the fresh-install
control passes. The shell half (docker.sh ``seed_db_if_empty``) is WP-25's.

Real ``AutoExecutor`` on real (empty) stores with the ``AccountBroker`` fake;
and once through both real services on one database
(``stale_state_support.native_stack``), where the evidence at the broker is a
WORKING ENTRY order.
"""
from __future__ import annotations

import pytest

from stale_state_support import (
    AMD, WDS, AccountBroker, Clock, executor_environment, native_stack, signal, start_executor,
    stop_executor)
from trader.data.db_backup import RESTORE_MARKER
from trader.objects import Action

LOT = 140.0
DECISION_17 = ('decision needed: 17 - a start on empty journals beside broker orders that carry this '
               "deployment's order references opens on top of the position it cannot see")


class LostVolume:
    """An account with history, and a stack that starts on empty journals."""

    def __init__(self, tmp_path, monkeypatch, protective_pct):
        self.tmp_path = tmp_path
        self.clock = Clock()
        executor_environment(monkeypatch, self.clock, protective_pct)
        self.broker = AccountBroker()
        self.broker.manual_trade(AMD.conId, 60.0)         # the operator's own, another instrument
        self.executors = []
        self.executor = self._start(tmp_path / 'first')

    def _start(self, directory):
        directory.mkdir()
        self.directory = directory
        self.executor = start_executor(directory / 'mmr.duckdb', self.broker)
        self.executors.append(self.executor)
        return self.executor

    def buy(self, strategy='alpha', conid=WDS.conId):
        self.executor._process_signal(signal(strategy, conid, Action.BUY, self.clock.next_bar(),
                                             quantity=LOT))

    def sell(self, strategy='alpha', conid=WDS.conId):
        self.executor._process_signal(signal(strategy, conid, Action.SELL, self.clock.next_bar()))

    def lose_the_volume(self):
        """Nothing is restored (no usable `latest`): the stack starts on an
        empty data directory. The account is untouched."""
        stop_executor(self.executor)
        executor = self._start(self.tmp_path / 'empty')
        executor.manage_positions()
        return executor

    def close(self):
        stop_executor(self.executor)


@pytest.fixture
def lost_volume(tmp_path, monkeypatch):
    built = []

    def build(protective_pct='8'):
        built.append(LostVolume(tmp_path, monkeypatch, protective_pct))
        return built[-1]

    yield build
    for site in built:
        site.close()


def test_today_empty_journals_read_as_a_flat_book_and_the_next_buy_opens_on_top(lost_volume):
    site = lost_volume('8')
    site.buy()
    assert site.broker.own('alpha', WDS.conId) == LOT and sorted(site.broker.active_stops) == [900]

    fresh = site.lose_the_volume()

    # No marker, no refusal, nothing attributed - while the broker says otherwise.
    # The stack created both journals and wrote nothing else beside them
    # (whatever sidecars the two engines keep are theirs, not a message).
    created = {path.name for path in site.directory.iterdir()}
    assert {'mmr.duckdb', 'mmr.duckdb.execution.sqlite3'} <= created
    assert not [name for name in created if not name.startswith('mmr.duckdb')], created
    assert not (site.directory / RESTORE_MARKER).exists()
    assert fresh.state.open_position('alpha', WDS.conId) is None and fresh.managed_positions() == []
    assert fresh.intents.all() == []
    working = [(row['orderRef'], row['action'], row['orderType'], row['totalQuantity'], row['status'])
               for row in site.broker.trades().to_dict('records') if row['orderType'] == 'STP']
    assert working == [('alpha', 'SELL', 'STP', LOT, 'Submitted')], (
        "the broker reports a working order carrying the strategy's reference")
    assert site.broker.broker[WDS.conId] == LOT

    site.sell()                                  # the strategy wants out
    assert site.broker.own('alpha', WDS.conId) == LOT, 'SELL while flat: nothing is sent'
    assert sorted(site.broker.active_stops) == [900], 'the old stop is nobody\'s to cancel'

    site.buy()                                   # the strategy's next entry
    assert site.broker.own('alpha', WDS.conId) == 2 * LOT, 'opened on top of the position it cannot see'
    holding = fresh.state.open_position('alpha', WDS.conId)
    assert holding['quantity'] == LOT, 'it knows of one lot'
    # ... and it takes the lost lot's stop for the new lot's: 280 shares, one stop for 140.
    assert sorted(site.broker.active_stops) == [900] and holding['protective_order_id'] == 900
    assert site.broker.working_stop_quantity('alpha', WDS.conId) == LOT


@pytest.mark.xfail(strict=True, reason=DECISION_17)
@pytest.mark.parametrize('protective_pct', ['8', '0'], ids=['a-working-stop-carries-the-reference',
                                                           'only-the-filled-entry-in-the-history'])
def test_no_open_on_empty_journals_while_the_broker_has_orders_with_this_strategys_reference(
        lost_volume, protective_pct):
    site = lost_volume(protective_pct)
    site.buy()
    references = {row['orderRef'] for row in site.broker.trades().to_dict('records')}
    assert references == {'alpha'}

    site.lose_the_volume()
    site.buy()

    assert site.broker.own('alpha', WDS.conId) == LOT, (
        f'the strategy now owns {site.broker.own("alpha", WDS.conId):g}: a second lot was opened with no '
        f'acknowledgement that the journals are gone')


@pytest.mark.xfail(strict=True, reason=DECISION_17)
def test_no_second_entry_on_empty_journals_while_the_first_entry_order_is_still_working(
        tmp_path, monkeypatch):
    """Both real services on one database. The strategy's entry order is
    working, unfilled, at the broker when the volume is lost; the order
    carries the strategy's reference and its intent id. On the empty journals
    neither service knows it, and the next BUY signal sends a second entry."""
    clock = Clock()
    executor_environment(monkeypatch, clock, protective_pct='0')
    (tmp_path / 'first').mkdir()
    (tmp_path / 'empty').mkdir()
    first = native_stack(tmp_path / 'first', monkeypatch, held=100)
    first.executor._process_signal(first.work(quantity=4))
    entry, = first.server.placed
    assert entry.order.action == 'BUY' and entry.order.orderRef.startswith(f'{first.owner}|mmr:auto-')
    first.stop()

    second = native_stack(tmp_path / 'empty', monkeypatch, held=100, first_order_id=101)
    second.still_working(entry)
    try:
        second.executor.manage_positions()
        second.executor._process_signal(second.work(quantity=4, bar_ts=clock.next_bar()))
        entries = [(trade.order.orderId, float(trade.order.totalQuantity)) for trade in second.server.placed
                   if trade.order.action == 'BUY' and trade.orderStatus.status == 'Submitted']
    finally:
        second.stop()
    assert entries == [(entry.order.orderId, 4.0)], f'working entries for one strategy and instrument: {entries}'


def test_control_a_fresh_install_beside_the_operators_positions_opens(lost_volume):
    """Empty journals beside positions that carry NO reference of this
    deployment - a first start on an account with a book - is not the lost
    volume: the strategy opens, is protected, and exits its own lot only."""
    site = lost_volume('8')
    site.broker.manual_trade(WDS.conId, 500.0)       # held before MMR ever traded here
    assert site.broker.trades().empty, 'no order at the broker carries any strategy reference'

    site.buy()
    assert site.broker.own('alpha', WDS.conId) == LOT
    assert site.executor.state.open_position('alpha', WDS.conId)['quantity'] == LOT
    site.sell()
    assert site.broker.own('alpha', WDS.conId) == 0 and site.broker.broker[WDS.conId] == 500
