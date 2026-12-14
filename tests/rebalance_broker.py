"""A small broker for the rebalancer's tests (not collected: no test_ prefix).

``rebalance_fakes.FakeGateway`` answers ``execution_evidence`` with whatever it was constructed with.
That is right for one hand-built case and cannot follow a sleeve through time: an order is submitted,
fills in pieces, is cancelled, and the evidence has to change with it. :class:`Broker` is that account -
orders, their execution receipts, the positions they add up to - and :class:`BrokerGateway` is a
``FakeGateway`` whose broker side answers from it. Everything on the sleeve's side (the proposals, the
journal, the calls it records, the trading calls it refuses) stays ``FakeGateway``'s - except that the
journal can be made the production one (:class:`StoredJournal`), for the one thing a fake journal
cannot show: that an execution is journaled once.

The evidence a :class:`Broker` reports is always complete and consistent, exactly as
``trader_service``'s ``execution_snapshot`` reports a healthy account: one observation per order with a
known cumulative fill, one receipt per execution with its cumulative quantity. Tests that need evidence
which settles nothing build it by hand.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
from dataclasses import dataclass, field
from typing import Mapping, Optional, Sequence

from rebalance_fakes import ACCOUNT, FakeGateway, evidence
from trader.rebalance.ports import TERMINAL_ORDER_STATUSES, Execution, ExecutionEvidence, OrderObservation, ProposalRecord

T0 = dt.datetime(2026, 9, 29, 14, 0, tzinfo=dt.timezone.utc)          # 10:00 New York, a Tuesday


@dataclass
class BrokerOrder:
    order_id: int
    proposal_id: int
    symbol: str
    action: str                     # 'BUY' | 'SELL'
    total: float
    status: str = 'PreSubmitted'    # what IB shows for a MARKET DAY order it is holding for the open
    receipts: list = field(default_factory=list)

    @property
    def filled(self) -> float:
        return float(sum(receipt.shares for receipt in self.receipts))

    @property
    def working(self) -> bool:
        return self.status not in TERMINAL_ORDER_STATUSES

    @property
    def remaining(self) -> float:
        """Shares that can still execute."""
        return self.total - self.filled if self.working else 0.0

    @property
    def sign(self) -> int:
        return 1 if self.action == 'BUY' else -1


class Broker:
    """The account: what was sent, what executed, what it holds."""

    def __init__(self, positions: Optional[Mapping[str, float]] = None, first_order_id: int = 901):
        self.orders: dict[int, BrokerOrder] = {}
        self.positions: dict[str, float] = {str(s): float(q) for s, q in (positions or {}).items()}
        self._next_order_id = first_order_id
        self._executions = 0
        # The day executions are stamped with. One day (T0) unless a test moves it: a sleeve that has
        # traded for months has receipts of several trade dates, and a batch's are of its own day.
        self.clock: dt.datetime = T0

    # -- the operator's approval reaches the broker --------------------------------------------
    def submit(self, proposal_id: int, symbol: str, action: str, quantity: float) -> BrokerOrder:
        order = BrokerOrder(order_id=self._next_order_id, proposal_id=proposal_id, symbol=symbol,
                            action=action, total=float(quantity))
        self._next_order_id += 1
        self.orders[order.order_id] = order
        return order

    # -- the market ----------------------------------------------------------------------------
    def fill(self, order_id: int, shares: float) -> Execution:
        order = self.orders[order_id]
        if not order.working or shares <= 0 or shares > order.remaining + 1e-9:
            raise ValueError(f'order {order_id} cannot fill {shares} (status {order.status}, '
                             f'{order.remaining} remaining)')
        self._executions += 1
        receipt = Execution(exec_id=f'0000e.{order_id}.{len(order.receipts) + 1:02d}', order_id=order_id,
                            shares=float(shares), cum_qty=order.filled + float(shares), price=100.0,
                            time=self.clock + dt.timedelta(minutes=self._executions), account=ACCOUNT,
                            perm_id=order_id * 10)
        order.receipts.append(receipt)
        order.status = 'Filled' if order.total - order.filled <= 1e-9 else 'Submitted'
        self.positions[order.symbol] = self.positions.get(order.symbol, 0.0) + order.sign * float(shares)
        return receipt

    def cancel(self, order_id: int) -> None:
        order = self.orders[order_id]
        if not order.working:
            raise ValueError(f'order {order_id} is already {order.status}')
        order.status = 'Cancelled'

    def trade_outside_the_sleeve(self, symbol: str, shares: float) -> None:
        """Someone else (a strategy, the operator) buys (+) or sells (-) in the same account."""
        self.positions[symbol] = self.positions.get(symbol, 0.0) + float(shares)

    # -- what the sleeve can ask ---------------------------------------------------------------
    def working_orders(self) -> list[BrokerOrder]:
        return [order for order in self.orders.values() if order.working]

    def executed(self, symbol: str) -> float:
        """Net shares the sleeve's own orders have executed in ``symbol`` (+ bought, - sold)."""
        return float(sum(order.sign * order.filled for order in self.orders.values() if order.symbol == symbol))

    def observation(self, order: BrokerOrder) -> OrderObservation:
        return OrderObservation(order_id=order.order_id, symbol=order.symbol, action=order.action,
                                status=order.status, filled=order.filled, fill_quantity_known=True, con_id=1,
                                identity_ambiguous=False, total_quantity=order.total)

    def evidence(self, order_ids: Sequence[int]) -> ExecutionEvidence:
        wanted = [self.orders[oid] for oid in sorted({int(o) for o in order_ids}) if int(oid) in self.orders]
        return evidence([self.observation(order) for order in wanted],
                        [receipt for order in wanted for receipt in order.receipts])


class BrokerGateway(FakeGateway):
    """``FakeGateway`` whose IB book and execution evidence are a :class:`Broker`'s, read fresh each time."""

    def __init__(self, broker: Broker, **kwargs):
        super().__init__(**kwargs)
        self.broker = broker

    def stock_positions(self) -> Mapping[str, float]:
        self.calls.append(('stock_positions', {}))
        if self.fail_positions:
            raise ConnectionError('trader_service unreachable')
        return {symbol: quantity for symbol, quantity in self.broker.positions.items() if quantity != 0}

    def execution_evidence(self, order_ids: Sequence[int]) -> ExecutionEvidence:
        self.calls.append(('execution_evidence', {'order_ids': list(order_ids)}))
        if self.fail_evidence:
            raise ConnectionError('trader_service RPC timed out')
        return self.broker.evidence(order_ids)


class StoredJournal:
    """Mixin for a ``FakeGateway``: the D13 journal is the PRODUCTION one.

    ``FakeGateway.record_fills`` drops a repeated ``exec_id`` itself, so "an execution is journaled
    once" asserted over it is a statement about the fake. With this mixin the journal is
    ``trader.rebalance.fills.SleeveFillsStore`` on a DuckDB file, wired the way ``SdkGateway`` wires it:
    the rows, their per-ticker sums and the idempotency are the store's. ``recorded`` and ``journal`` -
    what the tests read back - are views of the store for the one sleeve named here.
    """

    def __init__(self, *args, duckdb_path, sleeve: str = 's2p', **kwargs):
        from trader.rebalance.fills import SleeveFillsStore
        self.store = SleeveFillsStore(str(duckdb_path))
        self.sleeve = sleeve
        super().__init__(*args, **kwargs)

    @property
    def recorded(self) -> list:
        return self.store.list_fills(self.sleeve)

    @recorded.setter
    def recorded(self, rows) -> None:               # FakeGateway.__init__ starts it empty
        if rows:
            raise ValueError('a stored journal is filled through record_fills')

    @property
    def journal(self) -> dict:
        return {self.sleeve: self.store.holdings(self.sleeve)}

    @journal.setter
    def journal(self, seeded) -> None:              # FakeGateway(fills=...) seeds per-ticker SUMS; a store holds rows
        if seeded:
            raise ValueError('a stored journal is filled through record_fills, not seeded with sums')

    def sleeve_holdings(self, sleeve: str) -> Mapping[str, float]:
        self.calls.append(('sleeve_holdings', {'sleeve': sleeve}))
        return self.store.holdings(sleeve)

    def sleeve_fills(self, sleeve: str) -> Sequence:
        self.calls.append(('sleeve_fills', {'sleeve': sleeve}))
        return self.store.list_fills(sleeve)

    def _seed(self, row) -> None:                   # FakeGateway(rows=...): a stored journal holds them as rows
        self.store.record([row])

    def record_fills(self, fills: Sequence) -> int:
        self.calls.append(('record_fills', {'n': len(fills)}))
        return self.store.record(fills)

    def journals(self) -> dict:
        """Every row of the table, by the sleeve it is FILED under - whatever name that is. Read off the
        table itself in one go, not through the store's per-sleeve reads: which sleeve a row belongs to
        is then not the answer of the code under test."""
        from trader.rebalance.fills import TABLE
        from trader.rebalance.ports import Fill

        def _read(conn) -> list:
            if not self.store._exists(conn):
                return []
            return conn.execute(
                'SELECT sleeve, ticker, trade_date, quantity, price, commission, exec_id, order_id, proposal_id, '
                f'recorded_at FROM {TABLE} ORDER BY sleeve, trade_date, recorded_at, exec_id').fetchall()

        filed: dict = {}
        for row in self.store.db.execute_atomic(_read):
            filed.setdefault(str(row[0]), []).append(Fill(
                sleeve=str(row[0]), ticker=str(row[1]), trade_date=row[2], quantity=float(row[3]),
                price=None if row[4] is None else float(row[4]), commission=None if row[5] is None else float(row[5]),
                exec_id=str(row[6]), order_id=str(row[7]), proposal_id=int(row[8]), recorded_at=row[9]))
        return filed


class StoredJournalGateway(StoredJournal, FakeGateway):
    """``FakeGateway`` (evidence built by hand) over the production journal."""


class StoredJournalBrokerGateway(StoredJournal, BrokerGateway):
    """``BrokerGateway`` (evidence read off a :class:`Broker`) over the production journal."""


class Operator:
    """The human with ``mmr approve`` / ``mmr reject``.

    Deliberately NOT part of the gateway: the object the rebalancer is handed keeps raising on
    ``approve`` / ``reject`` / ``cancel`` (``FakeGateway.FORBIDDEN``), so a rebalancer that reached
    for one of them would still fail the test that ran it.
    """

    def __init__(self, gateway: BrokerGateway):
        self.gateway = gateway
        self.broker = gateway.broker

    def _replace(self, record: ProposalRecord, **changes) -> ProposalRecord:
        changed = dataclasses.replace(record, **changes)
        self.gateway.proposals[self.gateway.proposals.index(record)] = changed
        return changed

    def proposals(self, *statuses: str) -> list[ProposalRecord]:
        return [record for record in self.gateway.proposals if record.status in statuses]

    def approve(self, record: ProposalRecord) -> BrokerOrder:
        """What ``mmr approve`` leaves behind: the order is at the broker and the proposal is EXECUTED on
        the submission receipt - before anything has filled (trader/sdk.py)."""
        if record.status not in ('PENDING', 'APPROVED'):
            raise ValueError(f'proposal #{record.id} is {record.status}')
        order = self.broker.submit(record.id, record.symbol, record.action, float(record.quantity or 0))
        self._replace(record, status='EXECUTED', order_ids=(order.order_id,),
                      metadata={**record.metadata, 'submission_quantity': float(record.quantity or 0)})
        return order

    def approve_in_two(self, record: ProposalRecord, first: float) -> tuple[BrokerOrder, BrokerOrder]:
        """``mmr approve`` of a proposal the server sends as TWO broker orders: ``first`` shares and the
        rest. A position-crossing SELL goes out as a reduction and a remainder, and the SDK stores EVERY
        order id of the reply on the EXECUTED proposal (trader/sdk.py: ``order_ids.append(oid)`` for each
        trade), beside the one ``submission_quantity`` it sized - the whole quantity."""
        total = float(record.quantity or 0)
        if record.status not in ('PENDING', 'APPROVED'):
            raise ValueError(f'proposal #{record.id} is {record.status}')
        if not 0 < first < total:
            raise ValueError(f'proposal #{record.id}: {first} of {total} is not a split into two orders')
        orders = (self.broker.submit(record.id, record.symbol, record.action, float(first)),
                  self.broker.submit(record.id, record.symbol, record.action, total - float(first)))
        self._replace(record, status='EXECUTED', order_ids=tuple(order.order_id for order in orders),
                      metadata={**record.metadata, 'submission_quantity': total})
        return orders

    def claim(self, record: ProposalRecord) -> ProposalRecord:
        """An approval in flight: claimed (APPROVED), not yet at the broker."""
        return self._replace(record, status='APPROVED')

    def reject(self, record: ProposalRecord) -> ProposalRecord:
        return self._replace(record, status='REJECTED')
