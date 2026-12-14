"""The D13 ``sleeve_fills`` journal and the ``reconcile`` that fills it.

The proposal store records submissions, not fills, so a sleeve's holdings are
the per-ticker sums of ``sleeve_fills`` (in the MAIN DuckDB, ``duckdb_path``),
reconciled against IB. C01 owns writing the table; C02 reads it and creates it
in its tests from :data:`SLEEVE_FILLS_DDL`.

``reconcile`` matches IB's execution receipts — read through trader_service's
read-only ``execution_snapshot`` — to the broker order ids of the sleeve's
EXECUTED proposals and inserts each execution once (``exec_id`` is the primary
key). It refuses rather than guesses (D13): when the receipts cannot be read,
when IB's history replay or the open-orders refresh is incomplete, and when the
receipts do not cover what the broker says an order filled (an ``orderStatus``
seen before its ``execDetails``, or a fill outside IB's bounded history window).
Every EXECUTED order must be resolved AFFIRMATIVELY: a broker observation with
a known fill quantity that the receipts match exactly (zero included — a
cancelled DAY order), or receipts that account for the whole submitted
quantity. An order the tracker has never seen, or whose fill quantity it
cannot establish, is not "unfilled" — it is unknown, and the whole reconcile
refuses, because journaling nothing for a filled order makes the next plan buy
it again.

Reads never create the table: ``plan``, ``status`` and ``reconcile --dry-run``
leave a database without ``sleeve_fills`` exactly as they found it.
"""
from __future__ import annotations

import datetime as dt
import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Mapping, Optional, Sequence
from zoneinfo import ZoneInfo

import deal

from trader.rebalance.ports import Execution, ExecutionEvidence, Fill, Gateway, ProposalRecord
from trader.rebalance.targets import sleeve_group

# D13 schema. exec_id is the idempotency key: recording the same execution twice is a no-op.
SLEEVE_FILLS_DDL = """
CREATE TABLE IF NOT EXISTS sleeve_fills (
    sleeve      VARCHAR NOT NULL,
    ticker      VARCHAR NOT NULL,
    trade_date  DATE NOT NULL,
    quantity    DOUBLE NOT NULL,
    price       DOUBLE,
    commission  DOUBLE,
    exec_id     VARCHAR PRIMARY KEY,
    order_id    VARCHAR NOT NULL,
    proposal_id BIGINT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL
)
"""
TABLE = 'sleeve_fills'
_SESSION_TZ = ZoneInfo('America/New_York')
_EPS = 1e-9


class ExecutionMismatch(ValueError):
    """A broker observation contradicts the proposal it is matched to."""


class ExecutionsIncomplete(ValueError):
    """The receipts do not account for everything the broker says filled."""


# US equities trade 23 hours a day since 2026-12-06 and the trading day ends at
# 20:00 ET: an execution at or after it belongs to the NEXT trading day (the
# overnight session that opens Sunday 21:00 is Monday's). Four hours carry
# 20:00 over midnight; before 23x5 nothing traded between 20:00 and 04:00, so
# every earlier fill keeps the date it had.
_TRADE_DAY_ROLL = dt.timedelta(hours=4)


def trade_date_of(when: dt.datetime) -> dt.date:
    """The US TRADE date of an IB execution time (a naive value is UTC): the
    New York date, rolled to the next day from 20:00 and off a weekend onto
    Monday. Exchange holidays are not consulted - nothing fills on one."""
    if when.tzinfo is None:
        when = when.replace(tzinfo=dt.timezone.utc)
    day = (when.astimezone(_SESSION_TZ) + _TRADE_DAY_ROLL).date()
    while day.weekday() >= 5:
        day += dt.timedelta(days=1)
    return day


class SleeveFillsStore:
    """Read/write ``sleeve_fills`` through the project's atomic DuckDB wrapper.

    Construction and reads run no DDL: a missing table is an empty journal.
    Only :meth:`record` (the reconcile write path) creates the schema.
    """

    def __init__(self, duckdb_path: str):
        from trader.data.duckdb_store import DuckDBConnection
        self.duckdb_path = duckdb_path
        self.db = DuckDBConnection.get_instance(duckdb_path)

    @staticmethod
    def _exists(conn) -> bool:
        row = conn.execute('SELECT count(*) FROM duckdb_tables() WHERE table_name = ?', [TABLE]).fetchone()
        return bool(row and row[0])

    def exists(self) -> bool:
        return bool(self.db.execute_atomic(self._exists))

    def record(self, fills: Sequence[Fill]) -> int:
        """Insert fills whose exec_id is not yet journaled. Returns the number inserted.

        The schema is created here, in the same transaction as the first insert;
        an empty batch writes nothing and creates nothing.
        """
        if not fills:
            return 0

        def _insert(conn) -> int:
            conn.execute(SLEEVE_FILLS_DDL)
            inserted = 0
            for f in fills:
                exists = conn.execute(f'SELECT 1 FROM {TABLE} WHERE exec_id = ?', [f.exec_id]).fetchone()
                if exists:
                    continue
                conn.execute(
                    f'INSERT INTO {TABLE} (sleeve, ticker, trade_date, quantity, price, commission, '
                    'exec_id, order_id, proposal_id, recorded_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                    [f.sleeve, f.ticker, f.trade_date, float(f.quantity), f.price, f.commission,
                     f.exec_id, str(f.order_id), int(f.proposal_id), f.recorded_at])
                inserted += 1
            return inserted

        return int(self.db.execute_atomic(_insert))

    def holdings(self, sleeve: str) -> dict[str, float]:
        def _read(conn) -> list:
            if not self._exists(conn):
                return []
            return conn.execute(f'SELECT ticker, SUM(quantity) FROM {TABLE} WHERE sleeve = ? '
                                'GROUP BY ticker ORDER BY ticker', [sleeve]).fetchall()
        return {str(t): float(q) for t, q in self.db.execute_atomic(_read)}

    def list_fills(self, sleeve: str) -> list[Fill]:
        def _read(conn) -> list:
            if not self._exists(conn):
                return []
            return conn.execute(
                'SELECT sleeve, ticker, trade_date, quantity, price, commission, exec_id, order_id, proposal_id, '
                f'recorded_at FROM {TABLE} WHERE sleeve = ? ORDER BY trade_date, recorded_at, exec_id',
                [sleeve]).fetchall()
        return [Fill(sleeve=r[0], ticker=r[1], trade_date=r[2], quantity=float(r[3]),
                     price=None if r[4] is None else float(r[4]),
                     commission=None if r[5] is None else float(r[5]),
                     exec_id=str(r[6]), order_id=str(r[7]), proposal_id=int(r[8]), recorded_at=r[9])
                for r in self.db.execute_atomic(_read)]


class SplitHistoryStore:
    """Read ``corporate_splits`` in the HISTORY DuckDB (``history_duckdb_path``) - never written here.

    The table is kept by ``scripts/fetch_splits.py``. A history database that
    does not exist is an error, not an empty history, and is never created by
    asking: the planner refuses ``SPLITS_UNREADABLE``. So is a database
    without the table (the query raises).
    """

    def __init__(self, duckdb_path: str):
        from trader.data.duckdb_store import DuckDBConnection
        if not Path(duckdb_path).expanduser().is_file():
            raise FileNotFoundError(f'history database not found: {duckdb_path}')
        self.db = DuckDBConnection.get_instance(duckdb_path)

    def splits_for(self, tickers: Sequence[str]) -> dict[str, list[dict]]:
        """ticker (upper-cased) -> its rows as stored, in execution-date order."""
        names = sorted({str(ticker).upper() for ticker in tickers})
        if not names:
            return {}

        def _read(conn) -> list:
            return conn.execute(
                'SELECT ticker, execution_date, split_from, split_to FROM corporate_splits '
                'WHERE list_contains(?, upper(ticker)) ORDER BY ticker, execution_date', [names]).fetchall()
        found: dict[str, list[dict]] = {}
        for ticker, execution_date, split_from, split_to in self.db.execute_atomic(_read):
            found.setdefault(str(ticker).upper(), []).append({
                'ticker': ticker, 'execution_date': execution_date, 'split_from': split_from, 'split_to': split_to})
        return found


@dataclass(frozen=True)
class UnfilledOrder:
    proposal_id: int
    order_id: int
    broker_status: str        # the tracker's status for the order, or 'unknown' when it never saw it


@dataclass(frozen=True)
class WorkingOrder:
    """An order the broker still shows live: more executions can arrive after this reconcile."""
    proposal_id: int
    order_id: int
    broker_status: str
    filled: float
    total_quantity: float     # 0 when the broker did not report it


@dataclass(frozen=True)
class MatchResult:
    fills: Sequence[Fill]
    unfilled: Sequence[UnfilledOrder]                 # orders the broker positively reports with nothing filled
    proposals_without_order_ids: Sequence[int]
    warnings: Sequence[str] = field(default_factory=tuple)
    working: Sequence[WorkingOrder] = field(default_factory=tuple)   # non-terminal at the broker
    receipt_only_orders: Sequence[int] = field(default_factory=tuple)  # resolved by receipts alone (no observation)

    @property
    def unfilled_proposal_ids(self) -> list[int]:
        return sorted({u.proposal_id for u in self.unfilled})


@dataclass(frozen=True)
class ReconcileReport:
    sleeve: str
    matched: Sequence[Fill]                       # executions belonging to the sleeve's EXECUTED proposals
    inserted: int                                 # how many were new (0 on --dry-run)
    dry_run: bool
    unfilled_proposals: Sequence[int]             # EXECUTED proposals with no execution receipt yet
    proposals_without_order_ids: Sequence[int]    # EXECUTED proposals that carry no broker order id
    holdings: Mapping[str, float]                 # journal sums after the run (before, on --dry-run)
    ib_positions: Mapping[str, float]
    warnings: Sequence[str] = field(default_factory=tuple)
    unfilled: Sequence[UnfilledOrder] = field(default_factory=tuple)
    evidence_observed_at: str = ''
    replay_scope: str = ''
    working: Sequence[WorkingOrder] = field(default_factory=tuple)    # still live at the broker: run again later
    broker_snapshot_complete: bool = True                              # trader_service's own verdict, copied
    # The matched executions that were not among THIS sleeve's journal rows when the run read them
    # (before any insert): what a run that writes adds, and what a dry run would.
    unjournaled: Sequence[Fill] = field(default_factory=tuple)

    @property
    def matched_by_symbol(self) -> dict[str, float]:
        out: dict[str, float] = {}
        for f in self.matched:
            out[f.ticker] = out.get(f.ticker, 0.0) + f.quantity
        return out


def submitted_reduction(rec: ProposalRecord) -> Optional[tuple[tuple[int, ...], float]]:
    """The reduction ``approve`` recorded as SUBMITTED on this proposal: (its broker order ids, its quantity).

    A position-crossing order goes out as a reduction and an opening remainder.
    ``approve`` stores the server's reply as ``metadata['submission_outcome']``;
    its ``reduction`` says ``SUBMITTED`` with the order ids and the quantity that
    were placed. None unless that block is a mapping, says exactly that, lists
    one or more positive integer order ids and a finite positive quantity.
    Nothing is coerced: an id that is text, zero, negative or a bool, or a
    quantity that is text, a bool, zero or not finite, is a block nobody wrote.
    """
    outcome = rec.metadata.get('submission_outcome') if isinstance(rec.metadata, Mapping) else None
    reduction = outcome.get('reduction') if isinstance(outcome, Mapping) else None
    if not isinstance(reduction, Mapping) or reduction.get('status') != 'SUBMITTED':
        return None
    ids, quantity = reduction.get('order_ids'), reduction.get('quantity')
    if not isinstance(ids, (list, tuple)) or not ids:
        return None
    if not all(isinstance(oid, int) and not isinstance(oid, bool) and oid > 0 for oid in ids):
        return None
    if isinstance(quantity, bool) or not isinstance(quantity, (int, float)):
        return None
    if not math.isfinite(quantity) or quantity <= 0:
        return None
    return tuple(ids), float(quantity)


def executed_order_ids(records: Iterable[ProposalRecord]) -> tuple[dict[int, ProposalRecord], list[int]]:
    """Broker order id -> the proposal it was placed for, plus the EXECUTED proposals carrying no order id.

    EXECUTED proposals count (D13), with every order id they carry. So does the
    submitted reduction of a FAILED one (:func:`submitted_reduction`), with the
    reduction's order ids: the opening half of a position-crossing order was
    refused, the reduction was placed, and what it sold the sleeve no longer
    holds. An APPROVED-but-unconfirmed submission is not inventory, and a
    FAILED proposal that carries order ids and no such block is ignored, like
    every other status.
    """
    order_to_proposal: dict[int, ProposalRecord] = {}
    without_ids: list[int] = []
    for rec in records:
        if rec.status == 'FAILED':
            reduction = submitted_reduction(rec)
            if reduction is not None:
                for oid in reduction[0]:
                    order_to_proposal[oid] = rec
            continue
        if rec.status != 'EXECUTED':
            continue
        if not rec.order_ids:
            without_ids.append(rec.id)
            continue
        for oid in rec.order_ids:
            order_to_proposal[int(oid)] = rec
    return order_to_proposal, sorted(without_ids)


def submitted_quantity(rec: ProposalRecord, order_id: Optional[int] = None) -> Optional[float]:
    """The quantity approve sent to the broker for this proposal (recorded before transport), else the proposal's.

    For ``order_id`` an order of a FAILED proposal's submitted reduction, the
    REDUCTION's quantity: that order was sent for the reduction alone, never
    for the whole proposal.
    """
    if order_id is not None and rec.status == 'FAILED':
        reduction = submitted_reduction(rec)
        if reduction is not None and order_id in reduction[0]:
            return reduction[1]
    raw = rec.metadata.get('submission_quantity', rec.quantity) if rec.metadata else rec.quantity
    try:
        quantity = float(raw) if raw is not None else float('nan')
    except (TypeError, ValueError):
        return None
    return quantity if math.isfinite(quantity) and quantity > 0 else None


def match_executions(sleeve: str, records: Iterable[ProposalRecord], evidence: ExecutionEvidence,
                     now: Optional[dt.datetime] = None) -> MatchResult:
    """Pair IB execution receipts with the sleeve's EXECUTED proposals by broker order id.

    One journal row per receipt, dated by IB's execution time. Every EXECUTED
    order must be resolved affirmatively, or the whole match fails (D13):

    * an observation whose fill quantity the tracker knows, matched EXACTLY by
      the receipts (zero filled and no receipt = a positively unfilled order —
      a cancelled or still-working DAY order); or
    * no observation at all, but receipts that cover the whole submitted
      quantity (the order cannot have filled more than it asked for).

    Raises :class:`ExecutionMismatch` when an observation contradicts the
    proposal (symbol or side) and :class:`ExecutionsIncomplete` for everything
    the receipts do not settle: an order the tracker has never seen, a fill
    quantity it cannot establish (``Unknown``), receipts short of what the
    broker says filled (``orderStatus`` before ``execDetails``, or a fill
    outside IB's bounded history window), receipts EXCEEDING it, a gap in the
    receipt chain, an ambiguous identity, or a receipt without shares, time or
    cumulative quantity. Nothing is journaled for any order in that case.
    """
    now = now or dt.datetime.now(dt.timezone.utc)
    order_to_proposal, without_ids = executed_order_ids(records)
    fills: list[Fill] = []
    unfilled: list[UnfilledOrder] = []
    working: list[WorkingOrder] = []
    receipt_only: list[int] = []
    problems: list[str] = []
    warnings: list[str] = []
    for oid in sorted(order_to_proposal):
        rec = order_to_proposal[oid]
        tag = f'order {oid} (proposal #{rec.id})'
        observations = [o for o in evidence.orders if o.order_id == oid]
        receipts = sorted((e for e in evidence.executions if e.order_id == oid), key=lambda e: (e.cum_qty, e.exec_id))
        before = len(problems)
        for obs in observations:
            if obs.symbol and obs.symbol != rec.symbol.upper():
                raise ExecutionMismatch(f'broker order {oid} is {obs.symbol}, but proposal #{rec.id} is '
                                        f'{rec.symbol} — refusing to journal a mismatch')
            if obs.action and obs.action != rec.action.upper():
                raise ExecutionMismatch(f'broker order {oid} is a {obs.action} but proposal #{rec.id} is a {rec.action}')
            if obs.identity_ambiguous:
                problems.append(f'{tag}: broker identity is ambiguous')
        usable: list[tuple[Execution, dt.datetime]] = []      # receipts with shares, a time and a cumQty
        for e in receipts:
            when = e.time
            # NaN compares False against everything, so a `<= 0` guard alone let a NaN/inf receipt
            # through every comparison below and into the journal (2026-09-29, bug A).
            if not math.isfinite(e.shares) or e.shares <= 0:
                problems.append(f'{tag}: receipt {e.exec_id} reports {e.shares:g} shares')
            elif when is None:
                problems.append(f'{tag}: receipt {e.exec_id} carries no execution time')
            elif not math.isfinite(e.cum_qty) or e.cum_qty <= 0:
                problems.append(f'{tag}: receipt {e.exec_id} carries no cumulative quantity ({e.cum_qty:g} is not '
                                f'a positive finite number) — the chain cannot be checked')
            else:
                usable.append((e, when))
        covered = float(sum(e.shares for e, _ in usable))
        cum_max = max((e.cum_qty for e, _ in usable), default=0.0)
        if usable and abs(covered - cum_max) > _EPS:
            problems.append(f'{tag}: receipts cover {covered:g} of {cum_max:g} cumulative shares — an execution is missing')
        unknown = [o for o in observations if not o.fill_quantity_known]
        known = [o for o in observations if o.fill_quantity_known]
        not_finite = [o for o in known if not math.isfinite(o.filled)]
        if not_finite:
            # A "known" fill quantity that is NaN matches any receipt count, because both inequalities
            # below are False for NaN. D13 wants an EXACT match; a non-number is not one.
            problems.append(f'{tag}: the broker tracker reports a fill quantity that is not a finite number '
                            f'({", ".join(repr(o.filled) for o in not_finite)}); it is not evidence of anything')
        if unknown:
            statuses = ', '.join(sorted({o.status or 'Unknown' for o in unknown}))
            problems.append(f'{tag}: the broker tracker cannot establish the fill quantity (status {statuses}); '
                            f'it is not evidence of an unfilled order')
        elif not observations:
            submitted = submitted_quantity(rec, oid)
            if (usable and len(problems) == before and submitted is not None and abs(covered - submitted) <= _EPS):
                warnings.append(f'{tag}: no broker order observation; the receipts account for the whole submitted '
                                f'quantity {submitted:g}, symbol and side taken from the proposal')
                receipt_only.append(oid)
            else:
                shown = 'unknown' if submitted is None else f'{submitted:g}'
                problems.append(f'{tag}: unknown to the broker tracker (no order observation) and the receipts cover '
                                f'{covered:g} of the submitted {shown} — cannot establish whether it filled')
        else:
            broker_filled = max(o.filled for o in known)
            if broker_filled > covered + _EPS:
                problems.append(f'{tag}: broker reports {broker_filled:g} filled but the execution receipts cover '
                                f'{covered:g} (execDetails not yet replayed, or the fill lies outside IB\'s history window)')
            elif covered > broker_filled + _EPS:
                problems.append(f'{tag}: receipts cover {covered:g} but the broker reports only {broker_filled:g} '
                                f'filled — contradictory evidence')
            latest = max(known, key=lambda o: (o.filled, o.terminal))
            if not any(o.terminal for o in known):
                working.append(WorkingOrder(proposal_id=rec.id, order_id=oid, broker_status=latest.status or 'unknown',
                                            filled=broker_filled, total_quantity=latest.total_quantity))
            if not usable and broker_filled <= _EPS:
                unfilled.append(UnfilledOrder(proposal_id=rec.id, order_id=oid, broker_status=latest.status or 'unknown'))
        if len(problems) != before:
            continue
        for e, when in usable:
            signed = float(e.shares) if rec.action.upper() == 'BUY' else -float(e.shares)
            fills.append(Fill(sleeve=sleeve, ticker=rec.symbol.upper(), trade_date=trade_date_of(when),
                              quantity=signed, price=e.price, commission=None, exec_id=e.exec_id,
                              order_id=str(oid), proposal_id=rec.id, recorded_at=now))
    if problems:
        raise ExecutionsIncomplete('; '.join(problems))
    return MatchResult(fills=tuple(fills), unfilled=tuple(unfilled), proposals_without_order_ids=tuple(without_ids),
                       warnings=tuple(warnings), working=tuple(working), receipt_only_orders=tuple(receipt_only))


def reconcile_sleeve(sleeve: str, gateway: Gateway, *, dry_run: bool = False,
                     now: Optional[dt.datetime] = None) -> ReconcileReport:
    """Journal every IB execution of the sleeve's EXECUTED proposals exactly once — or refuse."""
    from trader.rebalance.plan import Refusal
    records = list(gateway.proposals_in_group(sleeve_group(sleeve)))
    order_to_proposal, _ = executed_order_ids(records)
    try:
        evidence = gateway.execution_evidence(sorted(order_to_proposal))
    except Exception as exc:
        raise Refusal('EXECUTIONS_UNREADABLE', f'cannot read broker executions: {exc}') from exc
    if order_to_proposal:
        if not evidence.receipts_available:
            raise Refusal('EXECUTIONS_UNREADABLE', 'trader_service could not read its execution receipts '
                                                   '(journal degraded); nothing journaled')
        if not evidence.history_complete:
            raise Refusal('EXECUTIONS_UNREADABLE', "IB's execution-history replay is incomplete; "
                                                   'receipts may be missing — nothing journaled')
        if not evidence.account_confirmed:
            raise Refusal('EXECUTIONS_UNREADABLE', 'the broker has not confirmed the trading account; '
                                                   'nothing journaled')
        if not evidence.orders_complete:
            raise Refusal('EXECUTIONS_UNREADABLE', "the broker's open-orders refresh did not complete (IB "
                                                   'disconnected or the request failed), so order statuses '
                                                   'may be stale; nothing journaled')
    try:
        ib_positions = dict(gateway.stock_positions())
    except Exception as exc:
        raise Refusal('IB_UNREADABLE', f'cannot read IB positions: {exc}') from exc
    try:
        match = match_executions(sleeve, records, evidence, now=now)
    except ExecutionMismatch as exc:
        raise Refusal('EXECUTION_MISMATCH', str(exc)) from exc
    except ExecutionsIncomplete as exc:
        raise Refusal('EXECUTIONS_INCOMPLETE', f'{exc}; run reconcile again once the receipts are in') from exc
    if order_to_proposal and not evidence.complete and not match.receipt_only_orders:
        # The runtime's own verdict covers reasons the per-order matching may not recognise
        # (an order it never tracked, an ambiguous identity, a future flag). Only an order the
        # receipts fully account for is allowed to explain an incomplete snapshot.
        raise Refusal('EXECUTIONS_INCOMPLETE', 'trader_service reports its execution snapshot incomplete for a '
                                               'reason the receipts do not explain; nothing journaled')
    # The journal's rows, read once and before anything is written: which matched executions the
    # sleeve's journal does not hold is a question about the journal as it was found.
    unjournaled = unjournaled_fills(match.fills, frozenset(row.exec_id for row in gateway.sleeve_fills(sleeve)))
    inserted = 0 if dry_run else gateway.record_fills(match.fills)
    holdings = dict(gateway.sleeve_holdings(sleeve))
    warnings: list[str] = list(match.warnings)
    if not dry_run and inserted != len(unjournaled):
        # The execution id is the table's key whatever the sleeve: an execution already filed under
        # another sleeve's name is skipped by the insert and is still not one of this sleeve's rows.
        still = unjournaled_fills(unjournaled, frozenset(row.exec_id for row in gateway.sleeve_fills(sleeve)))
        for ticker, quantity in missing_by_ticker(still):
            warnings.append(f'{ticker} {quantity:+g}: in the journal under another sleeve name; '
                            f'put right by hand')
    if order_to_proposal and not evidence.complete:
        warnings.append('trader_service flagged the execution snapshot incomplete; orders resolved by receipts '
                        'alone: ' + ', '.join(str(o) for o in match.receipt_only_orders))
    if match.working:
        warnings.append('still working at the broker (more executions can arrive): '
                        + ', '.join(f'order {w.order_id} (proposal #{w.proposal_id}, {w.broker_status}, '
                                    f'{w.filled:g}/{w.total_quantity:g} filled)' for w in match.working))
    for sym, qty in sorted(holdings.items()):
        ib_qty = float(ib_positions.get(sym, 0.0))
        if qty > ib_qty + _EPS:
            warnings.append(f'{sym}: journal holds {qty:g} but IB shows {ib_qty:g} — the sleeve is clamped to IB')
        if qty < -_EPS:
            warnings.append(f'{sym}: journal is net short {qty:g} — a long-only sleeve should never be')
    if match.proposals_without_order_ids:
        warnings.append(f'EXECUTED proposals without broker order ids (cannot be matched): '
                        f'{", ".join(f"#{i}" for i in match.proposals_without_order_ids)}')
    return ReconcileReport(sleeve=sleeve, matched=tuple(match.fills), inserted=inserted, dry_run=dry_run,
                           unfilled_proposals=tuple(match.unfilled_proposal_ids),
                           proposals_without_order_ids=tuple(match.proposals_without_order_ids),
                           holdings=holdings, ib_positions=ib_positions, warnings=tuple(warnings),
                           unfilled=tuple(match.unfilled), evidence_observed_at=evidence.observed_at,
                           replay_scope=evidence.replay_scope, working=tuple(match.working),
                           broker_snapshot_complete=bool(evidence.complete), unjournaled=tuple(unjournaled))


def _in_the_order_of(rows: Sequence[Fill], matched: Sequence[Fill]) -> bool:
    """Every row is one of ``matched`` (the same object) and they come in ``matched``'s order."""
    position = 0
    for row in rows:
        while position < len(matched) and matched[position] is not row:
            position += 1
        if position == len(matched):
            return False
        position += 1
    return True


@deal.ensure(lambda matched, journaled_exec_ids, result: _in_the_order_of(result, matched),
             message='every returned row is one of the matched rows, in the order they were matched')
@deal.ensure(lambda matched, journaled_exec_ids, result: all(f.exec_id not in journaled_exec_ids for f in result),
             message='no returned row is journaled')
@deal.ensure(lambda matched, journaled_exec_ids, result:
             len(result) == sum(1 for f in matched if f.exec_id not in journaled_exec_ids),
             message='every matched row the journal lacks is returned')
def unjournaled_fills(matched: Sequence[Fill], journaled_exec_ids: frozenset[str]) -> list[Fill]:
    """The matched executions ``reconcile`` would add: those whose execution id is not a journal row.

    ``journaled_exec_ids`` are the ids of THIS sleeve's rows. An execution is
    in the journal or it is not - no sum decides it: a purchase and a sale of
    one name that are both missing cancel in a sum and are two rows here, and
    a journal that holds more shares than the executions explain lacks no row.
    """
    return [f for f in matched if f.exec_id not in journaled_exec_ids]


@deal.ensure(lambda unjournaled, result: {ticker for ticker, _ in result} == {f.ticker for f in unjournaled},
             message='every ticker with a missing row is named, and no other')
@deal.ensure(lambda unjournaled, result: (len({(ticker, quantity < 0) for ticker, quantity in result}) == len(result)
                                          and result == sorted(result, key=lambda e: (e[0], e[1] < 0))),
             message='one figure per ticker and side, tickers in order, bought before sold')
@deal.ensure(lambda unjournaled, result: all(
                 quantity == sum(f.quantity for f in unjournaled
                                 if f.ticker == ticker and (f.quantity < 0) == (quantity < 0))
                 for ticker, quantity in result if math.isfinite(quantity)),
             message="a figure is the signed sum of that ticker's missing rows on that side")
def missing_by_ticker(unjournaled: Sequence[Fill]) -> list[tuple[str, float]]:
    """Per ticker and side, the signed shares of the rows the journal lacks.

    Positive: bought and not journaled - the sleeve reads as holding less than
    it does and would buy them again. Negative: sold and not journaled - still
    counted as held. The two sides of one ticker are never netted: each is a
    row ``reconcile`` would add.
    """
    sides: dict[tuple[str, bool], list[float]] = {}
    for f in unjournaled:
        sides.setdefault((f.ticker, f.quantity < 0), []).append(f.quantity)
    return [(ticker, sum(quantities)) for (ticker, _sold), quantities in sorted(sides.items())]


def check_journal_current(sleeve: str, gateway: Gateway, *, now: Optional[dt.datetime] = None) -> None:
    """Refuse when the ``sleeve_fills`` journal lacks an execution of the sleeve,
    or when an order of the sleeve has not finished at the broker.

    A sleeve's holdings are ``min(journal, IB)``. An EXECUTED proposal whose
    executions were never journaled is therefore shares the sleeve does not
    know it holds, and the next plan buys them again — the whole sleeve when
    ``reconcile`` has never been run. Found live on 2026-11-14: fifteen filled
    orders from the first rebalance, no journal at all, ``status`` reporting a
    market value of $0.00, and ``plan`` held off only by stale targets.

    The question is "would ``reconcile`` add a row now, or can it still?",
    answered read-only with the same matching: a successful match accounts for
    EVERY execution of the sleeve's EXECUTED proposals, so each of them must be
    a row of THIS sleeve's journal (``UNRECONCILED_EXECUTIONS`` when one is
    not: a purchase the journal lacks would be bought again, and a sale it
    lacks is still counted as held - sold again when the account holds other
    shares of the name), and it lists every order of theirs the broker has not
    reported finished (``ORDERS_WORKING``). The check is by execution id, not
    by sum: a journal that holds rows no matched execution explains is not
    refused here. EXECUTED means submitted: a MARKET DAY order
    approved after the close rests at IB until the open, the journal cannot
    hold a fill that has not happened, and a batch sized meanwhile asks for the
    same shares again — the whole first batch, with no warning. The journal is
    judged first: its remedy, ``reconcile``, comes first for an order that is
    part-filled, unjournaled and still working. A sleeve with no EXECUTED
    proposal carrying an order id has nothing that can be missing and is not
    checked at all. When the broker evidence cannot settle it (``reconcile``
    itself would refuse), the journal is not known to be current and that
    refuses too: ``JOURNAL_UNCONFIRMED``.
    """
    from trader.rebalance.plan import Refusal
    order_to_proposal, _ = executed_order_ids(gateway.proposals_in_group(sleeve_group(sleeve)))
    if not order_to_proposal:
        return
    try:
        report = reconcile_sleeve(sleeve, gateway, dry_run=True, now=now)
    except Refusal as exc:
        raise Refusal('JOURNAL_UNCONFIRMED',
                      f'cannot confirm the sleeve_fills journal is current for sleeve {sleeve} '
                      f'({exc.code}: {exc.message}); nothing planned. Resolve it with '
                      f'`python -m trader.rebalance reconcile --sleeve {sleeve}` first') from exc
    if report.unjournaled:
        missing = missing_by_ticker(report.unjournaled)
        shown = ', '.join(f'{ticker} {quantity:+g}' for ticker, quantity in missing[:12])
        more = len(missing) - 12
        ways = []
        if any(not quantity < 0 for _, quantity in missing):
            ways.append('+ is bought and not journaled: would be bought again')
        if any(quantity < 0 for _, quantity in missing):
            ways.append('- is sold and not journaled: still counted as held')
        raise Refusal('UNRECONCILED_EXECUTIONS',
                      f'broker executions of sleeve {sleeve} are not in the sleeve_fills journal for '
                      f'{len({ticker for ticker, _ in missing})} ticker(s): {shown}'
                      f'{f", and {more} more" if more > 0 else ""}. The sleeve would be read wrong '
                      f'({"; ".join(ways)}). Run '
                      f'`python -m trader.rebalance reconcile --sleeve {sleeve}` first')
    if report.working:
        # Each order as reconcile's own warning lists it. "Not reported finished" and nothing stronger:
        # an order whose known fill equals its total is listed here too, when the broker's Filled
        # status was never observed.
        orders = [f'order {w.order_id} (proposal #{w.proposal_id}, {w.broker_status}, '
                  f'{w.filled:g}/{w.total_quantity:g} filled)' for w in report.working]
        more = len(orders) - 12
        raise Refusal('ORDERS_WORKING',
                      f'the broker has not reported {len(orders)} order(s) of sleeve {sleeve} finished: '
                      f'{", ".join(orders[:12])}{f", and {more} more" if more > 0 else ""}. The sleeve\'s '
                      f'holdings are not final and a new batch would ask for the same shares again. Wait for '
                      f'the order(s) to finish, or cancel them (`mmr cancel <order_id>`), then run '
                      f'`python -m trader.rebalance reconcile --sleeve {sleeve}`. An order that `mmr orders` '
                      f'does not list cannot be cancelled, and no command releases it yet')

