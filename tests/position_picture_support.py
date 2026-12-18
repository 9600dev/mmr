"""The position picture as the trader is TOLD it, beside what the broker holds.

Not a test module: the helper the tests about the position picture share
(test_order_waits_for_the_position_picture, test_position_picture_exit_differential,
test_close_beside_a_row_without_size_and_an_unusable_quote).

``tests/staged_broker.py`` moves the position in the instant an order fills, and
the Trader reads that position directly. The broker does not work that way: it
reports an execution first and the position that execution made a moment later
(0.38 s after a fill a complete read did not list the holding, measured on the
paper gateway on 2026-12-09; the execution model uses 0.5 s). ``Picture`` puts
that moment between the two:

  * ``broker.positions`` stays what the broker HOLDS (it moves at the fill);
  * ``picture.told`` is what the trader has been told: every position read of
    the Trader answers from it, and it follows the broker only when a REPORT
    arrives - ``lag`` seconds of the event loop's clock after each fill, at
    once (``lag=0``), never (``lag=None``), or BEFORE the fill's own status
    (``lag='ahead'``: the order of the two measured on the paper gateway after
    a fill to flat, an add and a partial sale; after a fill from flat the
    report was late, and a message repeating the old size came first -
    ``tell``);
  * a report is delivered the way the adapter delivers one: to the Trader's own
    positions observer (``Trader.__update_positions``), after the read answers
    the new figure - as ib_async updates ``ib.positions()`` before it emits
    ``positionEvent``.

Nothing here decides anything about an order, and nothing here names a function
of the rule under test: it runs unchanged on the tree before the rule (which is
how the exit differential's base column was recorded).
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Optional

from ib_async import Position

from staged_broker import ACCOUNT


class Picture:
    def __init__(self, stack, *, lag: Optional[float] = 0.4):
        self.stack, self.broker, self.trader = stack, stack.broker, stack.trader
        self.lag = lag
        #: conId -> the signed quantity the trader has been told; None: a row that states no size
        self.told: dict = {conid: quantity for conid, (_contract, quantity, _cost) in self.broker.positions.items()}
        self.reads = 0                      # position reads the Trader made
        self.quote_reads = 0                # quote requests the Trader made
        self.reports: list = []             # (loop time, conId, quantity) of every report delivered
        self.unreadable = False             # every position read raises
        self._install()
        self.connected()

    # ------------------------------------------------------------------ wiring
    def _install(self):
        trader, broker = self.trader, self.broker
        # the cache the positions observer writes to: nothing reads it here
        trader.portfolio = SimpleNamespace(add_position=lambda position: None, get_positions=lambda: [])
        trader.get_positions = self.read
        fill = broker.fill

        def filled(order_id, quantity=None, *, notify=True):
            conid = int(broker.trades[order_id].contract.conId)
            if self.lag == 'ahead':
                fill(order_id, quantity, notify=False)      # the exchange fills it ...
                self.report(conid)                          # ... the position report arrives first ...
                if notify:
                    trader.order_tracker.on_trade(broker.trades[order_id])     # ... and then its status
                return
            fill(order_id, quantity, notify=notify)
            if self.lag is None:
                return
            if self.lag == 0:
                self.report(conid)
            else:
                asyncio.get_running_loop().call_later(self.lag, self.report, conid)

        broker.fill = filled
        # The broker's word about an order reaches the lifecycle tracker AND the Trader's own
        # note of it: ``Trader.setup_subscriptions`` registers both on the same events. This
        # stack hands the word to the tracker by hand, so the second registration is made here
        # (the tree before the rule has no such note, and registers nothing).
        told, note = trader.order_tracker.on_trade, getattr(trader, '_own_order_reported', None)

        def both(trade, **more):
            told(trade, **more)
            if note is not None:
                note(trade)

        trader.order_tracker.on_trade = both
        snapshot = trader.client.get_snapshot.side_effect

        def counted(contract, *args, **kwargs):
            self.quote_reads += 1
            return snapshot(contract, *args, **kwargs)

        trader.client.get_snapshot.side_effect = counted

    def connected(self) -> None:
        """The Trader has a connection in force: it connected, the set-up of that connection
        completed, and with it the read of the account's positions (from which on position
        reports arrive). What ``Trader.connect()`` leaves behind; the review harness's Trader
        is built without one."""
        trader = self.trader
        trader._setup_owed = True
        trader._setup_complete_ib = trader._positions_synced_ib = trader.client.ib
        # ... as the set-up leaves it: the positions observer was handed the rows the read
        # answered (its subscription begins with them), and the read was noted as complete -
        # from here an instrument without a row is flat. (The tree before the rule has no such
        # note; its observer only files the rows.)
        trader._Trader__update_positions(self.rows())
        note = getattr(trader, '_note_positions_read', None)
        if note is not None:
            note()

    # ------------------------------------------------------------------ what the trader reads
    def read(self) -> list:
        self.reads += 1
        if self.unreadable:
            raise ConnectionError('positions unavailable')
        return self.rows()

    def rows(self) -> list:
        """The rows the trader has been told (not counted as a read of the Trader's)."""
        rows = []
        for conid, quantity in self.told.items():
            contract, _held, cost = self.broker.positions[conid]
            if quantity is None or quantity:
                rows.append(Position(ACCOUNT, contract, quantity, cost))
        return rows

    # ------------------------------------------------------------------ what the broker tells it
    def report(self, conid: int) -> None:
        """The broker's position report for one instrument arrives: what the broker holds."""
        self.tell(conid, self.broker.positions[conid][1])

    def tell(self, conid: int, quantity) -> None:
        """A position message for one instrument arrives carrying ``quantity`` - which need not
        be what the broker holds by now: after a fill that opens a position from flat the
        gateway first sends a message that repeats the OLD size (measured on paper: 16 ms after
        the fill, the size that reflects it 1.4 to 1.5 s later)."""
        contract, _held, cost = self.broker.positions[conid]
        self.told[conid] = quantity
        try:
            now = asyncio.get_running_loop().time()
        except RuntimeError:
            now = None
        self.reports.append((now, conid, quantity))
        self.trader._Trader__update_positions(Position(ACCOUNT, contract, quantity, cost))

    def report_all(self) -> None:
        for conid in list(self.broker.positions):
            self.report(conid)

    def no_size(self, conid: int) -> None:
        """The trader's row of this instrument states no size (what the cache serves before a
        connection's first positions sync)."""
        self.told[conid] = None

    def sizes_after(self, seconds: float, conid: int) -> None:
        """... and states it ``seconds`` of the loop's clock from now. No event tells the trader:
        the cache is replaced by the live rows, which is a state and not a message."""
        def stated():
            self.told[conid] = self.broker.positions[conid][1]
        asyncio.get_running_loop().call_later(seconds, stated)


    def unread(self) -> None:
        """A set-up is owed on the connection in force and the account's positions have not been
        read on it: the trader has no row at all, and takes the account for flat."""
        trader = self.trader
        trader._setup_owed, trader._setup_complete_ib, trader._positions_synced_ib = True, None, None
        self.told = {conid: 0 for conid in self.told}

    def unread_but_listed(self) -> None:
        """A set-up is owed on the connection in force and MMR's own positions read has not
        completed - but the connection's own list already holds the account's rows, with their
        sizes: ib_async's connect loads the positions before ``connectedEvent``, and that list
        is what the Trader's position read answers from meanwhile. The state of every connect
        and reconnect, between the connect and the set-up's own read."""
        trader = self.trader
        trader._setup_owed, trader._setup_complete_ib, trader._positions_synced_ib = True, None, None
        trader.client.ib.positions = lambda account=None: self.rows()

    def flag_after(self, seconds: float) -> None:
        """... and the set-up's own positions read completes ``seconds`` from now: the rows are
        what they were; the set-up is still owed."""
        trader = self.trader
        asyncio.get_running_loop().call_later(
            seconds, lambda: setattr(trader, '_positions_synced_ib', trader.client.ib))

    def read_after(self, seconds: float, *, completes_the_setup: bool = False) -> None:
        """... and the set-up's positions read is answered ``seconds`` of the loop's clock from
        now. The set-up itself is still owed afterwards, unless stated. No event is delivered:
        the tree before the rule has none, and the rule looks again by itself."""
        trader = self.trader

        def read():
            self.told = {conid: quantity for conid, (_contract, quantity, _cost) in self.broker.positions.items()}
            trader._positions_synced_ib = trader.client.ib
            if completes_the_setup:
                trader._setup_complete_ib = trader.client.ib
        asyncio.get_running_loop().call_later(seconds, read)


def send_times(broker) -> list:
    """The instant (the event loop's clock) at which each order reaches the broker from now on,
    in the order of ``broker.sent``."""
    times, accept = [], broker._accept

    def accepted(contract, order, record):
        times.append(round(asyncio.get_running_loop().time(), 6))
        return accept(contract, order, record)

    broker._accept = accepted
    return times


def sent_rows(broker, since: int = 0) -> list:
    """(type, side, quantity, owner) of every order that reached the broker from ``since``."""
    return [(s.order_type, s.action, s.quantity, s.owner) for s in broker.sent[since:]]
