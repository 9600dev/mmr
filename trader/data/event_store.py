from dataclasses import dataclass, field
from enum import Enum
from trader.data.currency_totals import fill_currency, ledger_by_currency, strategy_figures
from trader.data.duckdb_store import DuckDBConnection
# The pairing arithmetic is pure and lives in its own module, where it carries
# contracts and is mutation-tested. Re-exported here: this is where every
# caller has always imported it from.
from trader.data.fill_pairing import (  # noqa: F401
    fill_order_key,
    fill_price_or_none,
    pair_fills_long_only,
)
from trader.trading.price_units import QUOTED_IN_HUNDREDTHS
from typing import Any, Dict, List, Optional

import contextlib
import datetime as dt
import json
import logging
import os
import sqlite3


class EventType(str, Enum):
    SIGNAL = 'SIGNAL'
    ORDER_SUBMITTED = 'ORDER_SUBMITTED'
    ORDER_FILLED = 'ORDER_FILLED'
    ORDER_CANCELLED = 'ORDER_CANCELLED'
    ORDER_REJECTED = 'ORDER_REJECTED'
    RISK_GATE_REJECTED = 'RISK_GATE_REJECTED'
    # Operator/automatic release of a fail-closed block (2026-09-14). The
    # durable record lives where the act happened (SQLite reservation
    # settlement table, restore acknowledgment file); these mirror it into the
    # cross-service audit trail so `strategies signals`-style reads see it.
    RESERVATION_SETTLED = 'RESERVATION_SETTLED'
    RESTORE_MARKER_ACKNOWLEDGED = 'RESTORE_MARKER_ACKNOWLEDGED'


@dataclass
class TradingEvent:
    event_type: EventType
    timestamp: dt.datetime
    strategy_name: str
    conid: int = 0
    symbol: str = ''
    action: str = ''
    quantity: float = 0.0
    price: float = 0.0
    order_id: int = 0
    signal_probability: float = 0.0
    signal_risk: float = 0.0
    metadata: Dict[str, Any] = field(default_factory=dict)
    id: Optional[int] = None


class EventStore:
    _CREATE_TABLE = """
        CREATE TABLE IF NOT EXISTS trading_events (
            id INTEGER PRIMARY KEY,
            event_type VARCHAR NOT NULL,
            timestamp TIMESTAMP NOT NULL,
            strategy_name VARCHAR NOT NULL,
            conid INTEGER DEFAULT 0,
            symbol VARCHAR DEFAULT '',
            action VARCHAR DEFAULT '',
            quantity DOUBLE DEFAULT 0.0,
            price DOUBLE DEFAULT 0.0,
            order_id INTEGER DEFAULT 0,
            signal_probability DOUBLE DEFAULT 0.0,
            signal_risk DOUBLE DEFAULT 0.0,
            metadata VARCHAR DEFAULT '{}'
        )
    """

    _CREATE_SEQUENCE = """
        CREATE SEQUENCE IF NOT EXISTS trading_events_id_seq START 1
    """

    _INSERT = """
        INSERT INTO trading_events
        (id, event_type, timestamp, strategy_name, conid, symbol, action,
         quantity, price, order_id, signal_probability, signal_risk, metadata)
        VALUES (nextval('trading_events_id_seq'), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """

    def __init__(self, duckdb_path: str):
        self.duckdb_path = duckdb_path
        self.db = DuckDBConnection.get_instance(duckdb_path)
        self._ensure_table()

    def _ensure_table(self):
        def _init(conn):
            conn.execute(self._CREATE_TABLE)
            conn.execute(self._CREATE_SEQUENCE)
            conn.execute('CREATE TABLE IF NOT EXISTS trading_event_receipts '
                         '(identity VARCHAR PRIMARY KEY)')
        self.db.execute_atomic(_init)

    def append_once(self, event: TradingEvent, identity: str) -> bool:
        """Commit an event and its durable replay receipt in one transaction.

        The broker outbox may retry after a crash between this commit and its
        acknowledgement.  An in-memory terminal flag cannot close that gap.
        """
        def _append(conn):
            if conn.execute('SELECT 1 FROM trading_event_receipts WHERE identity=?',
                            [identity]).fetchone():
                return False
            conn.execute(self._INSERT, [
                event.event_type.value, event.timestamp, event.strategy_name,
                event.conid, event.symbol, event.action, event.quantity,
                event.price, event.order_id, event.signal_probability,
                event.signal_risk, json.dumps(event.metadata),
            ])
            conn.execute('INSERT INTO trading_event_receipts VALUES (?)', [identity])
            return True
        return self.db.execute_atomic(_append)

    def append(self, event: TradingEvent) -> None:
        self.db.execute(self._INSERT, [
            event.event_type.value,
            event.timestamp,
            event.strategy_name,
            event.conid,
            event.symbol,
            event.action,
            event.quantity,
            event.price,
            event.order_id,
            event.signal_probability,
            event.signal_risk,
            json.dumps(event.metadata),
        ])

    def _rows_to_events(self, rows: list) -> List[TradingEvent]:
        events = []
        for row in rows:
            events.append(TradingEvent(
                id=row[0],
                event_type=EventType(row[1]),
                timestamp=row[2],
                strategy_name=row[3],
                conid=row[4],
                symbol=row[5],
                action=row[6],
                quantity=row[7],
                price=row[8],
                order_id=row[9],
                signal_probability=row[10],
                signal_risk=row[11],
                metadata=json.loads(row[12]) if row[12] else {},
            ))
        return events

    def query_by_strategy(self, strategy_name: str, limit: int = 100) -> List[TradingEvent]:
        rows = self.db.execute(
            "SELECT * FROM trading_events WHERE strategy_name = ? ORDER BY timestamp DESC LIMIT ?",
            [strategy_name, limit],
            fetch='all',
        )
        return self._rows_to_events(rows or [])

    def query_by_conid(self, conid: int, limit: int = 100) -> List[TradingEvent]:
        rows = self.db.execute(
            "SELECT * FROM trading_events WHERE conid = ? ORDER BY timestamp DESC LIMIT ?",
            [conid, limit],
            fetch='all',
        )
        return self._rows_to_events(rows or [])

    def query_signals(self, limit: int = 100) -> List[TradingEvent]:
        rows = self.db.execute(
            "SELECT * FROM trading_events WHERE event_type = ? ORDER BY timestamp DESC LIMIT ?",
            [EventType.SIGNAL.value, limit],
            fetch='all',
        )
        return self._rows_to_events(rows or [])

    def query_all(self, limit: int = 100) -> List[TradingEvent]:
        rows = self.db.execute(
            "SELECT * FROM trading_events ORDER BY timestamp DESC LIMIT ?",
            [limit],
            fetch='all',
        )
        return self._rows_to_events(rows or [])

    def query_by_order_ids(self, order_ids: List[int],
                           since: Optional[dt.datetime] = None) -> List[TradingEvent]:
        """Order lifecycle events for ``order_ids`` (one query), oldest first.

        ``since`` bounds the read so an order id IB reuses after a paper-account
        reset can't attach a stranger's fills to an old proposal.
        """
        ids = sorted({int(o) for o in order_ids if o})
        if not ids:
            return []
        marks = ','.join('?' for _ in ids)
        sql = (f"SELECT * FROM trading_events WHERE order_id IN ({marks}) "
               "AND event_type IN ('ORDER_SUBMITTED','ORDER_FILLED','ORDER_CANCELLED','ORDER_REJECTED')")
        params: list = list(ids)
        if since is not None:
            sql += " AND timestamp >= ?"
            params.append(since)
        rows = self.db.execute(sql + " ORDER BY timestamp, id", params, fetch='all')
        return self._rows_to_events(rows or [])

    def query_since(self, since: dt.datetime, event_type: Optional[EventType] = None) -> List[TradingEvent]:
        if event_type:
            rows = self.db.execute(
                "SELECT * FROM trading_events WHERE timestamp >= ? AND event_type = ? ORDER BY timestamp DESC",
                [since, event_type.value],
                fetch='all',
            )
        else:
            rows = self.db.execute(
                "SELECT * FROM trading_events WHERE timestamp >= ? ORDER BY timestamp DESC",
                [since],
                fetch='all',
            )
        return self._rows_to_events(rows or [])

    def count_since(self, since: dt.datetime, event_type: Optional[EventType] = None,
                    strategy_name: Optional[str] = None) -> int:
        query = "SELECT COUNT(*) FROM trading_events WHERE timestamp >= ?"
        params: list = [since]
        if event_type:
            query += " AND event_type = ?"
            params.append(event_type.value)
        if strategy_name:
            query += " AND strategy_name = ?"
            params.append(strategy_name)
        row = self.db.execute(query, params, fetch='one')
        return row[0] if row else 0

    # Fill tags that are NOT strategy names (manual/CLI order paths). Kept in
    # the aggregation output but excluded from "per-strategy" views by the CLI.
    # orderRef values that do not name a strategy. 'global' is the default
    # algo_name of the direct `mmr buy` / `mmr sell` path — manual orders that
    # used to appear in `strategies pnl` as a strategy called "global".
    NON_STRATEGY_TAGS = ('', 'order', 'proposal', 'to_market', 'global', 'manual')

    def _execution_times(self) -> Dict[str, dt.datetime]:
        """When IB executed each fill, by ``ACCOUNT:execId``, on the clock of
        the ``timestamp`` column (local, without a zone).

        A fill's row is stamped when the trader heard of it. For one replayed
        after a fresh install or an outage that is the moment of the
        connection: every fill of a day carried the same second, and a trade of
        yesterday counted as realized today (2026-12-22). IB's own time is on
        the receipt in the order journal beside this database. For reports
        only: no journal, or one that cannot be read, answers nothing and the
        row's own time stands."""
        path = os.path.realpath(os.path.expanduser(self.duckdb_path)) + '.execution.sqlite3'
        if not os.path.exists(path):
            return {}
        times: Dict[str, dt.datetime] = {}
        try:
            with contextlib.closing(sqlite3.connect(path, timeout=2.0)) as conn:
                conn.execute('PRAGMA query_only=ON')
                receipts = conn.execute('SELECT identity, payload FROM broker_execution_receipts').fetchall()
            for identity, payload in receipts:
                stated = json.loads(payload).get('time')
                at = dt.datetime.fromisoformat(stated) if stated else None
                if at is not None and at.tzinfo is not None:
                    times[identity] = at.astimezone().replace(tzinfo=None)
        except (sqlite3.Error, ValueError, TypeError, AttributeError) as exc:
            logging.debug('execution times not read from the order journal: %s', exc)
        return times

    @staticmethod
    def _traded_at(recorded: dt.datetime, metadata: Any, times: Dict[str, dt.datetime]) -> dt.datetime:
        if not times or not isinstance(metadata, dict) or not metadata.get('execId'):
            return recorded
        account = str(metadata.get('broker_identity') or '').partition(':')[0]
        return times.get(f'{account}:{metadata["execId"]}', recorded)

    def realized_pnl_by_strategy(self, currency_of=None, magnifier_of=None) -> dict:
        """Aggregate ORDER_FILLED events into per-strategy realized PnL.

        Every figure is per (strategy, currency) and no rate is applied
        (2026-12, BUG-58): a strategy whose trades are all in one currency has
        the keys it always had and, when that currency is known, ``currency``;
        one that traded several has
        ``by_currency: {CCY: {the same keys}}``, ``mixed_currencies: True``
        and NO ``realized_total`` / ``realized_today`` (``None``) - 100 USD
        plus 100 AUD used to be reported as 200.0. A fill's currency is the
        one recorded with it (every fill from 2026-12 on); for older fills
        ``currency_of(conid)`` is asked - the catalogue's currency for that
        conId when it has exactly one, else ''. Fills nothing is known about,
        and an instrument recorded in two currencies, are ``unknown``, a
        currency of its own: with no resolver a ledger of old rows is one
        bucket per strategy, with exactly the keys it always had.

        A fill in London is recorded in pence. ``magnifier_of(conid)`` says how
        many units of the quote make one of the currency (100); it is asked for
        a fill in GBP, ZAR or ILS, and for one that recorded no currency, and
        every price of the answer is then in the currency.

        Requires fills tagged with the strategy name via orderRef (approve
        derives it from proposal.metadata['strategy']); fills recorded before
        tagging shipped carry 'proposal' and land under that key. Pairing
        exploits the auto-executor's long-only invariant — see
        ``pair_fills_long_only``.

        ``closed_trades`` / ``wins`` count EXIT ORDERS, not fill rows: the
        order tracker writes one ORDER_FILLED row per cumulative-fill delta,
        so an exit filled in three partials is three rows and one trade.

        Every figure is GROSS (``pnl_basis: 'gross'``): price x quantity and
        nothing else. ORDER_FILLED events carry no commission (the order
        tracker never reads IB's commission report), so there is nothing here
        to net off; ``commissions_included`` says so rather than leaving the
        numbers to be read as net.
        """
        rows = self.db.execute(
            "SELECT strategy_name, conid, action, quantity, price, timestamp, metadata, order_id "
            "FROM trading_events WHERE event_type = ? ORDER BY timestamp ASC, id ASC",
            [EventType.ORDER_FILLED.value],
            fetch='all',
        )
        # Fills annotated excluded (e.g. executed under a since-fixed bug)
        # must not pollute the live-vs-backtest ledger. Exclusion is
        # all-or-nothing per fill; annotate BOTH sides of a round trip or the
        # survivor shows up as an open lot / unmatched sell.
        kept, excluded = [], 0
        times = self._execution_times() if rows else {}
        recorded: Dict[Any, set] = {}
        magnifiers: Dict[Any, float] = {}

        def _in_the_currency(price: Optional[float], conid, currency: str) -> Optional[float]:
            if price is None or magnifier_of is None or currency not in ('', *QUOTED_IN_HUNDREDTHS):
                return price
            if conid not in magnifiers:
                magnifiers[conid] = magnifier_of(conid)
            return price / magnifiers[conid]

        for r in (rows or []):
            try:
                meta = json.loads(r[6]) if r[6] else {}
            except (TypeError, ValueError):
                meta = {}
            if not isinstance(meta, dict):
                meta = {}
            if meta.get('excluded'):
                excluded += 1
            else:
                # Replay can prove filled quantity without a price. Keep that
                # inventory movement in pairing, but never use a placeholder
                # or explicitly unproven price as its cost basis.
                kept.append((*r[:4], _in_the_currency(
                    fill_price_or_none(r[4], price_evaluable=meta.get('price_evaluable', True)),
                    r[1], str(meta.get('currency') or '')), self._traded_at(r[5], meta, times),
                    fill_order_key(meta, r[7])))
                recorded.setdefault(r[1], set()).add(str(meta.get('currency') or ''))
        closed, open_lots, unmatched = pair_fills_long_only(kept)

        currencies: Dict[Any, str] = {}

        def _currency(conid) -> str:
            if conid not in currencies:
                seen = frozenset(recorded.get(conid, ()))
                catalogue = None
                if currency_of is not None and not (seen - {''}):
                    try:
                        catalogue = currency_of(conid)
                    except Exception as exc:   # a report: a catalogue that cannot be read is `unknown`
                        logging.warning('strategies pnl: currency of conId %s not resolved: %s', conid, exc)
                currencies[conid] = fill_currency(seen, catalogue if isinstance(catalogue, str) else None)
            return currencies[conid]

        by_currency = ledger_by_currency(
            closed, open_lots, {row['conid']: _currency(row['conid']) for row in (*closed, *open_lots)},
            today=dt.date.today())
        strategies: Dict[str, dict] = {
            name: strategy_figures(buckets) for name, buckets in by_currency.items()}

        return {
            'strategies': strategies,
            'closed_trades': closed,
            'unmatched_sells': unmatched,
            'excluded_fills': excluded,
            'unevaluable_trades': sum(
                b['unevaluable_trades'] for b in strategies.values()),
            'pnl_basis': 'gross',
            'commissions_included': False,
        }

    def list_fills(self, strategy: Optional[str] = None,
                   limit: int = 100) -> List[TradingEvent]:
        """ORDER_FILLED events, newest first, with ids — the handles needed
        to annotate/exclude specific fills from the PnL ledger. ``timestamp``
        is IB's time of the execution where the journal has it."""
        query = ("SELECT id, event_type, timestamp, strategy_name, conid, symbol, "
                 "action, quantity, price, order_id, signal_probability, "
                 "signal_risk, metadata FROM trading_events WHERE event_type = ?")
        params: list = [EventType.ORDER_FILLED.value]
        if strategy:
            query += " AND strategy_name = ?"
            params.append(strategy)
        query += " ORDER BY timestamp DESC, id DESC LIMIT ?"
        params.append(limit)
        events = self._rows_to_events(self.db.execute(query, params, fetch='all') or [])
        times = self._execution_times() if events else {}
        for event in events:
            event.timestamp = self._traded_at(event.timestamp, event.metadata, times)
        return sorted(events, key=lambda event: (event.timestamp, event.id or 0), reverse=True)

    def set_fill_exclusion(self, event_ids: List[int], excluded: bool,
                           reason: str = '') -> int:
        """Annotate fills as excluded-from-ledger (or re-include them).

        The whole batch is ONE transaction, and a refused batch annotates
        nothing: every id is read and checked, and its merged metadata worked
        out, before anything is written. (It was one transaction per id:
        ``[buy_id, 424242, sell_id]`` raised on the unknown id with the BUY
        already excluded — the half-annotated round trip
        ``realized_pnl_by_strategy`` warns about, left by a call that reported
        failure, and which ids were annotated depended on their order.) The
        metadata merge keeps the discipline of ProposalStore.update_metadata:
        read, merge and write under one connection.

        The ids are taken as given. An id named twice ends with the one
        annotation and is counted twice, as it always was. Returns the number
        of ids annotated. Raises ValueError if any id is not an ORDER_FILLED
        event: silently annotating the wrong event type would hide the
        mistake this feature exists to make auditable.

        The transaction is one read and one write, whatever the size of the
        batch, so that it holds the store's file for about as long as a
        single id used to (some 10 ms; of the order of 0.1 s for 5,000 ids).
        The file is shared with trader_service, whose order tracker delivers
        every submission's audit row through it while the placement waits
        (``TradeExecutioner.AUDIT_TIMEOUT_S``): with a statement per id inside
        the transaction a batch of thousands held the file for seconds, and an
        exit placed in that moment waited for it. Only an id that is not a
        plain integer - nothing the command line or ``list_fills`` hands over
        - is still read with a statement of its own, so that the database
        compares it exactly as it always did.
        """
        ids = list(event_ids)
        if not ids:
            return 0        # nothing to annotate: the store is not opened, as before
        plain = all(type(event_id) is int and -2 ** 63 <= event_id < 2 ** 63 for event_id in ids)

        def _annotate(conn) -> int:
            found = None
            if plain:
                found = {row[0]: row for row in conn.execute(
                    "SELECT id, event_type, metadata FROM trading_events "
                    "WHERE id IN (SELECT unnest(?))", [ids]).fetchall()}
            merged: Dict[int, str] = {}
            for event_id in ids:
                row = (found.get(event_id) if found is not None else conn.execute(
                    "SELECT id, event_type, metadata FROM trading_events WHERE id = ?",
                    [event_id]).fetchone())
                if row is None:
                    raise ValueError(f'no trading event with id {event_id}')
                if row[1] != EventType.ORDER_FILLED.value:
                    raise ValueError(
                        f'event {event_id} is {row[1]!r}, not ORDER_FILLED — '
                        'only fills can be excluded from the PnL ledger')
                try:
                    meta = json.loads(row[2]) if row[2] else {}
                except (TypeError, ValueError):
                    meta = {}
                if excluded:
                    meta['excluded'] = True
                    meta['exclude_reason'] = reason
                else:
                    meta.pop('excluded', None)
                    meta.pop('exclude_reason', None)
                merged[row[0]] = json.dumps(meta)
            # Every id has passed: only now is anything written, in one statement.
            conn.execute(
                "UPDATE trading_events SET metadata = batch.metadata "
                "FROM (SELECT unnest(?) AS id, unnest(?) AS metadata) AS batch "
                "WHERE trading_events.id = batch.id",
                [list(merged), list(merged.values())])
            return len(ids)

        return self.db.execute_atomic(_annotate)
