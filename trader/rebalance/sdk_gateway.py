"""Production adapter: the ports implemented over :class:`trader.sdk.MMR`.

This is the ONLY module in the package that touches the SDK, and it uses just
these members: ``connect``/``close``,
``snapshot`` / ``snapshots_by_symbol`` (prices, read-only), ``_get_portfolio_state`` (NetLiquidation,
read-only), ``execution_snapshot`` (the IB book with its completeness flag,
IB execution receipts + order observations, all
read-only), ``propose`` (creates a PENDING proposal) and the proposal/group
stores for reads plus group creation. Sleeve fills live in the D13
``sleeve_fills`` table in the main DuckDB. Nothing here can approve, place,
cancel or close — see ``tests/test_rebalance_static.py``.

Broker executions are deliberately NOT read from the local event store: its
``ORDER_FILLED`` rows are cumulative fill deltas the order tracker derives from
``orderStatus`` messages (possibly without an execution id, stamped with the
observation time), not IB's execution receipts.
"""
from __future__ import annotations

import datetime as dt
import math
import sys
from typing import Any, Iterable, Mapping, Optional, Sequence

import deal

from trader.rebalance.ports import Execution, ExecutionEvidence, Fill, OrderObservation, ProposalRecord


class SdkGateway:
    """Read IB + the proposal store through the SDK; write only via ``propose`` and the journal."""

    def __init__(self, mmr: Any, *, connected: bool = False):
        self._mmr = mmr
        self._connected = connected

    @classmethod
    def connect(cls, config_file: str = '', timeout: int = 30) -> 'SdkGateway':
        from trader.sdk import MMR
        mmr = MMR(config_file=config_file, timeout=timeout)
        mmr.connect()
        return cls(mmr, connected=True)

    def close(self) -> None:
        if self._connected:
            self._mmr.close()
            self._connected = False

    def _configured_path(self, key: str) -> str:
        path = str(self._mmr._container.config().get(key, '') or '')
        if not path:
            raise ValueError(f'{key} not configured')
        return path

    def _duckdb_path(self) -> str:
        return self._configured_path('duckdb_path')

    def _history_duckdb_path(self) -> str:
        """Where ``corporate_splits`` lives (the history database, kept by ``scripts/fetch_splits.py``)."""
        return self._configured_path('history_duckdb_path')

    # -- ProposalReader ----------------------------------------------------
    def proposals_in_group(self, group: str) -> Sequence[ProposalRecord]:
        store = self._mmr._proposal_store()
        out: list[ProposalRecord] = []
        for p in store.query(status=None, limit=1_000_000):
            if (p.group or '') != group:
                continue
            out.append(ProposalRecord(
                id=int(p.id or 0), symbol=str(p.symbol).upper(), action=str(p.action).upper(),
                quantity=p.quantity, status=str(p.status), source=str(p.source or ''),
                group=str(p.group or ''), created_at=p.created_at, metadata=dict(p.metadata or {}),
                order_ids=tuple(int(o) for o in (p.order_ids or [])),
            ))
        return out

    # -- Broker ------------------------------------------------------------
    def _read_snapshot(self, order_ids: Optional[list[int]]) -> Mapping[str, Any]:
        """trader_service's read-only ``execution_snapshot`` - the one place the adapter asks for it."""
        snap = self._mmr.execution_snapshot(order_ids=order_ids)
        if not isinstance(snap, Mapping):
            raise ConnectionError(f'execution_snapshot returned {type(snap).__name__}, not a snapshot')
        return snap

    def stock_positions(self) -> Mapping[str, float]:
        """The account's COMPLETE stock book, symbol -> signed shares - or raise.

        Read from the trader's execution snapshot (no order ids), which says
        whether its position read was complete. A snapshot that does not say
        ``positions_complete: True`` - the key missing, False, or anything that
        is not the boolean - is not a book: IB disconnected, the account not
        confirmed, the positions request failed or timed out. ``MMR.positions``
        answered such a read from the trader's cache or as an empty frame, an
        empty frame is a flat book, and the whole journaled sleeve was planned
        again. A stock row whose size is not a finite number (None, NaN, an
        infinity, text) is not a book either: summed, it is a NaN the planner
        read as "IB shows none". Both raise, and the caller refuses
        ``IB_UNREADABLE``.

        Only stock rows of the snapshot's account count, summed per upper-cased
        symbol; a contract that does not say what it is counts as a stock. A
        COMPLETE read that lists no stock is an empty book.
        """
        snap = self._read_snapshot(None)
        if snap.get('positions_complete') is not True:
            raise ConnectionError('the IB position read is not complete (IB disconnected, the trading account not '
                                  'confirmed, or the positions request failed or timed out) - not a book')
        rows = snap.get('positions')
        if not isinstance(rows, (list, tuple)):
            raise ConnectionError(f'the IB position read carries {type(rows).__name__} where its rows should be '
                                  f'- not a book')
        account = str(snap.get('account') or '')
        out: dict[str, float] = {}
        for row in rows:
            if not isinstance(row, Mapping):
                raise ValueError(f'a position row is {type(row).__name__}, not a row - the IB book cannot be read')
            row_account = str(row.get('account') or '')
            if account and row_account and row_account != account:
                continue
            contract = row.get('contract')
            if contract is None:
                raise ValueError('a position row carries no contract - the IB book cannot be read')
            if str(contract.secType or 'STK') != 'STK':
                continue
            sym = str(contract.localSymbol or contract.symbol or '').upper()
            if not sym:
                raise ValueError('a stock position row does not name its symbol - the IB book cannot be read')
            size = row.get('position')
            if not _reads_as_a_number(size):
                raise ValueError(f'{sym}: IB reports a position size of {size!r}, which is not a finite number '
                                 f'- the IB book cannot be read')
            out[sym] = out.get(sym, 0.0) + float(size)
        return out

    def account_net_liquidation(self) -> Optional[float]:
        state = self._mmr._get_portfolio_state()
        if not state.net_liquidation_evaluable:
            return None
        value = float(state.net_liquidation)
        return value if math.isfinite(value) and value > 0 else None

    def execution_evidence(self, order_ids: Sequence[int]) -> ExecutionEvidence:
        """trader_service's read-only ``execution_snapshot`` scoped to the sleeve's broker order ids."""
        ids = sorted({int(o) for o in order_ids})
        if not ids:
            return ExecutionEvidence(account='', account_confirmed=True, receipts_available=True,
                                     history_complete=True, orders_complete=True, observed_at='',
                                     orders=(), executions=(), complete=True, replay_scope='nothing requested')
        return evidence_from_snapshot(self._read_snapshot(ids), ids)

    # -- FillsJournal -------------------------------------------------------
    def sleeve_holdings(self, sleeve: str) -> Mapping[str, float]:
        from trader.rebalance.fills import SleeveFillsStore
        return SleeveFillsStore(self._duckdb_path()).holdings(sleeve)

    def sleeve_fills(self, sleeve: str) -> Sequence[Fill]:
        from trader.rebalance.fills import SleeveFillsStore
        return SleeveFillsStore(self._duckdb_path()).list_fills(sleeve)

    def record_fills(self, fills: Sequence[Fill]) -> int:
        from trader.rebalance.fills import SleeveFillsStore
        return SleeveFillsStore(self._duckdb_path()).record(fills)

    # -- SplitHistory -------------------------------------------------------
    def splits_for(self, tickers: Sequence[str]) -> Mapping[str, Sequence[Mapping[str, Any]]]:
        """The recorded split rows of ``tickers`` from ``corporate_splits`` in the history database.

        Raises when there is no history database, no such table, or the query
        fails: the planner refuses ``SPLITS_UNREADABLE``, never "no splits".
        """
        from trader.rebalance.fills import SplitHistoryStore
        return SplitHistoryStore(self._history_duckdb_path()).splits_for(tickers)

    # -- Pricer ------------------------------------------------------------
    def price(self, ticker: str) -> Optional[float]:
        snap = self._mmr.snapshot(ticker, exchange=US_EXCHANGE, currency=US_CURRENCY)
        return price_from_snapshot(snap)

    def price_many(self, tickers: Sequence[str]) -> dict[str, Optional[float]]:
        """Every ticker's price from batched snapshots (``PRICE_BATCH`` names a
        request). Asked one at a time, a name with no bid/ask waits out the
        snapshot path by itself: `status` took twelve minutes on a 60-name
        sleeve with the venue closed. A batch that fails prices none of its
        names (None, with the reason logged) and the next batch is still asked.
        """
        names = list(tickers)
        out: dict[str, Optional[float]] = {name: None for name in names}
        for start in range(0, len(names), PRICE_BATCH):
            batch = names[start:start + PRICE_BATCH]
            try:
                snaps = self._mmr.snapshots_by_symbol(batch, exchange=US_EXCHANGE, currency=US_CURRENCY)
            except Exception as exc:  # noqa: BLE001 - "cannot price", reported per batch
                from trader.common.logging_helper import setup_logging
                setup_logging(module_name='rebalance').warning(
                    'rebalance: pricing %d names (%s..%s) failed: %s', len(batch), batch[0], batch[-1], exc)
                continue
            for name in batch:
                out[name] = price_from_snapshot(snaps.get(name))
        return out

    # -- Proposer ----------------------------------------------------------
    def ensure_group(self, group: str, description: str) -> None:
        gs = self._mmr._group_store()
        if gs.get_group(group) is None:
            gs.create_group(group, description=description)

    def propose(self, *, symbol: str, action: str, quantity: float, execution: Any,
                reasoning: str, source: str, group: str, metadata: Mapping[str, Any]) -> int:
        proposal_id, _leverage, _snap = self._mmr.propose(
            symbol=symbol, action=action, quantity=float(quantity), execution=execution,
            reasoning=reasoning, source=source, group=group, metadata=dict(metadata),
            exchange=US_EXCHANGE, currency=US_CURRENCY,
        )
        return int(proposal_id)


# The sleeve trades the US point-in-time universe only. A bare symbol is ambiguous at IB for
# many US names (EIX also lists on FWB in EUR, LEN is also Lenovo on EBS, SE also a CAD name on
# PURE, SYY also FWB/MEXI): unpinned, pricing refused the first live plan and an approved
# proposal would have failed at resolution. Pin every price and proposal to the US listing.
US_EXCHANGE = 'SMART'
US_CURRENCY = 'USD'
# Names per batched snapshot request. Each is a market-data line at IB for a
# few seconds (the account's limit is about a hundred, and the strategies hold
# some), and the whole batch has to answer inside one RPC timeout.
PRICE_BATCH = 30


def _num(value: Any) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return 0.0
    return number if math.isfinite(number) else 0.0


def _reads_as_a_number(value: Any) -> bool:
    """Whether ``value`` reads as a finite number - what :func:`_num` turns into 0.0 when it does not."""
    try:
        return math.isfinite(float(value))
    except (TypeError, ValueError):
        return False


def _price(value: Any) -> Optional[float]:
    number = _num(value)
    # ib_async's UNSET_DOUBLE (sys.float_info.max) is finite and positive: not a price.
    return number if 0 < number < sys.float_info.max else None


def _time(value: Any) -> Optional[dt.datetime]:
    """An IB execution time from its receipt. Naive values are UTC (ib_async's convention)."""
    if isinstance(value, dt.datetime):
        parsed = value
    elif isinstance(value, str) and value:
        try:
            parsed = dt.datetime.fromisoformat(value[:-1] + '+00:00' if value.endswith('Z') else value)
        except ValueError:
            return None
    else:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=dt.timezone.utc)


def evidence_from_snapshot(snap: Mapping[str, Any], order_ids: Iterable[int]) -> ExecutionEvidence:
    """Map the ``execution_snapshot`` RPC reply onto :class:`ExecutionEvidence`, scoped to ``order_ids``.

    Completeness flags — including the runtime's overall ``complete`` verdict —
    are copied, never inferred: a missing key reads as False. Receipts and
    observations for other order ids or another account are dropped.

    A fill quantity the row vouches for (``fillQuantityKnown``) and that does
    not read as a finite number - None, NaN, an infinity, text - is handed on
    as NaN, never as 0.0. ``_num`` used to turn it into "0 filled, known":
    positive evidence that nothing filled, which ``fills.match_executions``
    resolved as an unfilled order, and whose own refusal of a known quantity
    that is not a finite number could never fire through this adapter. The
    flag itself stays copied. A row that does not vouch keeps 0.0: it refuses
    on the flag, whatever its number.
    """
    wanted = {int(o) for o in order_ids}
    account = str(snap.get('account') or '')
    replay = snap.get('execution_replay') or {}
    orders: list[OrderObservation] = []
    for row in snap.get('orders') or []:
        if not isinstance(row, Mapping):
            continue
        oid = int(row.get('orderId') or 0)
        if oid not in wanted:
            continue
        row_account = str(row.get('account') or '')
        if account and row_account and row_account != account:
            continue
        known = bool(row.get('fillQuantityKnown', False))
        filled = row.get('filled')
        orders.append(OrderObservation(
            order_id=oid, symbol=str(row.get('symbol') or '').upper(), action=str(row.get('action') or '').upper(),
            status=str(row.get('status') or ''),
            filled=_num(filled) if not known or _reads_as_a_number(filled) else float('nan'),
            fill_quantity_known=known, con_id=int(row.get('conId') or 0),
            identity_ambiguous=bool(row.get('identityAmbiguous', False)),
            total_quantity=_num(row.get('totalQuantity'))))
    executions: list[Execution] = []
    for rec in snap.get('executions') or []:
        if not isinstance(rec, Mapping):
            continue
        oid = int(rec.get('orderId') or 0)
        exec_id = str(rec.get('execId') or '')
        if oid not in wanted or not exec_id:
            continue
        rec_account = str(rec.get('account') or '')
        if account and rec_account and rec_account != account:
            continue
        executions.append(Execution(
            exec_id=exec_id, order_id=oid, shares=_num(rec.get('shares')), cum_qty=_num(rec.get('cumQty')),
            price=_price(rec.get('price')), time=_time(rec.get('time')), account=rec_account,
            perm_id=int(rec.get('permId') or 0)))
    return ExecutionEvidence(
        account=account, account_confirmed=bool(snap.get('account_confirmed', False)),
        receipts_available=bool(snap.get('execution_receipts_available', False)),
        history_complete=bool(snap.get('executions_complete', False)),
        orders_complete=bool(snap.get('orders_complete', False)),
        observed_at=str(snap.get('observed_at') or ''),
        orders=tuple(orders), executions=tuple(sorted(executions, key=lambda e: (e.order_id, e.cum_qty, e.exec_id))),
        complete=bool(snap.get('complete', False)),
        replay_scope=str(replay.get('scope') or '') if isinstance(replay, Mapping) else '')


@deal.ensure(
    lambda _: _.result is None or (math.isfinite(_.result) and 0 < _.result < sys.float_info.max),
    message="a price is a finite number, and never ib_async's unset sentinel")
@deal.ensure(
    lambda _: _.result is None or _.result > 0,
    message='a price is never zero, negative or NaN')
@deal.ensure(
    lambda _: _.result is None or bool(_.snap),
    message='no snapshot, no price')
@deal.ensure(
    lambda _: (not _.snap or _price(_.snap.get('last')) is None
               or _.result == _price(_.snap.get('last'))),
    message='a last trade that is a price IS the price, whatever the quote and the close say')
@deal.ensure(
    lambda _: (not _.snap or _.result is not None
               or (_price(_.snap.get('last')) is None and _price(_.snap.get('close')) is None
                   and not 0 < (_price(_.snap.get('bid')) or 0.0) <= (_price(_.snap.get('ask')) or 0.0))),
    message='a snapshot that holds a price is never refused')
def price_from_snapshot(snap: Mapping[str, Any] | None) -> Optional[float]:
    """last, else bid/ask midpoint, else close — or None. Never a guess.

    A field is a price when :func:`_price` says so: a finite number above zero
    that is not ib_async's unset sentinel (``sys.float_info.max``). A field that
    holds the sentinel is no value, like -1, 0, NaN and a missing field: the
    next source in line is asked, and with none left the answer is None, which
    the planner refuses as ``UNPRICEABLE``. The contract says the same of the
    result, for every snapshot: None, or such a number.
    """
    if not snap:
        return None

    def _f(key: str) -> float:
        try:
            v = float(snap.get(key, float('nan')))
        except (TypeError, ValueError):
            return float('nan')
        # ib_async's UNSET_DOUBLE (sys.float_info.max) is finite and positive: not a price (as _price).
        return v if 0 < v < sys.float_info.max else float('nan')

    last, bid, ask, close = _f('last'), _f('bid'), _f('ask'), _f('close')
    if math.isfinite(last):
        return last
    if math.isfinite(bid) and math.isfinite(ask) and ask >= bid:
        mid = (bid + ask) / 2.0
        # Two real sides above half the largest double sum to infinity: the same midpoint, without the sum.
        return mid if math.isfinite(mid) else bid + (ask - bid) / 2.0
    if math.isfinite(close):
        return close
    return None
