"""Signal auto-execution — the strategy-side half of live trading (AUDIT_ROADMAP G6).

Bridges strategy signals to real orders. Until this existed, a Signal was
logged, written to the event store, published to the MessageBus 'signal'
topic — and nothing consumed it. ``auto_execute: true`` in
strategy_runtime.yaml was stored and displayed but never acted on.

Semantics deliberately mirror the backtester that validated the deployed
strategies (``trader/simulation/backtester.py``):

* **Long-only.** BUY opens a position, SELL closes the held quantity,
  SELL-when-flat is a no-op. No shorting, no pyramiding — one open position
  per (strategy, conid).
* **Time exits.** ``Signal.close_by_time`` / ``max_hold_bars`` are honored
  live: the runtime reports each new bar and the executor synthesizes a
  close when a condition triggers, comparing the *bar timestamp's*
  time-of-day (not wall clock) exactly like the backtester does.
* **Attribution.** The executor only ever closes quantity it opened itself
  (clamped to the live broker position). A manually-opened position in the
  same instrument is never touched.

Execution routes through the existing proposal pipeline (``sdk.MMR.propose``
→ ``approve``) rather than around it, so every auto-trade gets: position
sizing (confidence/ATR/liquidity-aware), FX-correct quantity conversion, the
proposal audit trail with CAS state transitions, and the server-side trading
filter + risk gate in ``place_expressive_order``.

Threading model: strategy signals arrive on the runtime's asyncio loop; all
execution work happens on a single daemon worker thread consuming a queue.
One worker means decisions are serialized — no per-key locking, and the
synchronous SDK (which uses ``asyncio.run`` internally and therefore must not
run on the event loop) gets a thread to itself. Queue items are plain
primitives; nothing mutable is shared across the boundary.

Safety rails, in the order they are checked:
  1. Global kill switch (``MMR_AUTO_EXECUTE_DISABLED=1``).
  2. Strategy must be RUNNING with ``auto_execute=True``.
  3. ``paper_only`` strategies refuse to trade in live mode.
  4. Per-(strategy, conid, bar) dedup — persisted, so a restart can't
     re-execute the same bar's signal.
  5. Per-(strategy, conid) cooldown between executions (default 300s).
  6. conId precision check: the strategy's conId must resolve exactly in the
     universe DB and round-trip back to the same conId via the symbol+hints
     the proposal pipeline will use — otherwise refuse loudly (stale conIds
     must never trade a different instrument).
  7. Everything the executioner already enforces server-side (trading
     filter, risk gate: position size, daily loss, open orders, signal rate).
"""
import datetime as dt
import os
import queue
import threading
from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Tuple

from trader.common.logging_helper import setup_logging
from trader.data.duckdb_store import DuckDBConnection
from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.objects import Action
from trader.trading.order_math import reducible_quantity
from trader.trading.protective_stop import protective_stop_plan

# Named logger routed to the strategy_service log (logging.yaml) so the
# OPENED/CLOSING/CLOSED/CLOSE FAILED audit lines land in the same file as the
# BUY/SELL signal lines — the trading monitor watches exactly one file. A
# plain `import logging` here would route through the ROOT logger into
# trader.log instead.
logging = setup_logging(module_name='auto_executor')


class AutoExecutionError(Exception):
    pass


# ---------------------------------------------------------------------------
# Pure decision logic — no I/O, fully unit-testable.
# ---------------------------------------------------------------------------

@dataclass
class SignalWork:
    """A signal, flattened to primitives for the worker queue."""
    strategy_name: str
    conid: int
    action: Action
    bar_ts: Any                       # pd.Timestamp of the bar that produced the signal
    # REQUIRED, deliberately: this is the stale-bar gate's denominator, and it
    # used to default to 0.0, which the gate read as "interval unknown" and
    # silently declined to run. A safety-critical input with a default that
    # disables the check is a trap for the next caller — the failure is at the
    # construction site, not in the gate, so it is removed here rather than
    # handled downstream. Every construction site passes keywords, so ordering
    # this before the defaulted fields breaks nothing.
    bar_size_seconds: float
    probability: float = 0.0
    risk: float = 0.0
    quantity: float = 0.0             # >0 = strategy-specified size (BUY only)
    trade_amount: float = 0.0         # >0 = fixed per-open $ notional (0 = auto-size)
    auto_execute: bool = False
    paper_only: bool = False
    state_running: bool = True
    close_by_time: Optional[dt.time] = None
    max_hold_bars: Optional[int] = None
    # Bounded pyramiding (validated 2026-07-22: the pyramid structure is the
    # statistically-real part of ORB's edge — see OPERATIONAL_STATE.md).
    # 0 = single-lot (default, historical behaviour); N = allow N adds after
    # the initial entry, so a stack tops out at N+1 fixed-size lots. Set per
    # strategy via ``pyramid_max_adds`` in strategy_runtime.yaml.
    pyramid_max_adds: int = 0
    # Strategy manifest primitives (see StrategyContext / check_manifest).
    # All None => no declared envelope => unchecked (backward-compatible).
    # These are enforced OPENS ONLY, in _process_signal's open branch, so a
    # declared envelope can never block a close, skip, or time-exit.
    manifest_allowed_conids: Optional[list] = None
    manifest_direction: Optional[str] = None
    manifest_max_opens_per_day: Optional[int] = None
    manifest_max_opens_per_hour: Optional[int] = None


def bar_age_seconds(bar_ts, now_utc: Optional[dt.datetime] = None) -> Optional[float]:
    """Seconds between a bar timestamp and now. Naive timestamps are UTC wall
    time (the runtime's frames are UTC; ``_naive`` strips tz without
    converting). None on anything unparseable — the gate then stays off
    rather than blocking trades on a formatting quirk."""
    if bar_ts is None:
        return None
    try:
        now_utc = now_utc or dt.datetime.now(dt.timezone.utc)
        ts = bar_ts
        if hasattr(ts, 'to_pydatetime'):
            ts = ts.to_pydatetime()
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=dt.timezone.utc)
        return (now_utc - ts).total_seconds()
    except Exception:
        return None


@dataclass
class BarWork:
    """A new-bar notification for time-exit evaluation."""
    strategy_name: str
    conid: int
    bar_ts: Any
    bars_held: int


@dataclass
class Directive:
    kind: str          # 'open' | 'close' | 'skip'
    reason: str
    quantity: Optional[float] = None


def decide_signal(
    work: SignalWork,
    *,
    kill_switch: bool,
    paper_trading: bool,
    held_qty: float,
    already_executed_bar: bool,
    cooldown_active: bool,
    bar_age_seconds: Optional[float] = None,
    stale_bar_multiple: float = 3.0,
    live_armed: bool = False,
    held_lots: int = 0,
) -> Directive:
    """Long-only decision matching backtester semantics (backtester.py:372-424).

    ``held_qty`` is the executor-attributed open quantity for this
    (strategy, conid) — NOT the raw broker position, so a manual position in
    the same instrument neither blocks a strategy entry nor gets closed by a
    strategy exit. The risk gate server-side still sees the whole book.
    """
    if kill_switch:
        return Directive('skip', 'kill switch (MMR_AUTO_EXECUTE_DISABLED) is set')
    if not work.auto_execute:
        # Disarming must not strand attributed positions — same principle as
        # the live double-arm ("closes are never gated"). A disarmed strategy
        # may still CLOSE what the executor opened for it; it may not open.
        if not (work.action == Action.SELL and held_qty > 0):
            return Directive('skip', 'auto_execute is false')
    if not work.state_running:
        return Directive('skip', 'strategy is not RUNNING')
    if work.paper_only and not paper_trading:
        return Directive('skip', 'paper_only strategy in live trading mode')
    if already_executed_bar:
        return Directive('skip', f'already executed for bar {work.bar_ts}')

    if work.action == Action.BUY:
        # Live double-arm (sibling-project's L2 analog): real-money auto-execution
        # needs BOTH the live trading mode AND an explicit, strict-'1' arming
        # knob — a single `--live` flag flip must never arm the whole book by
        # itself. Code default is DISARMED (`live_armed=False`); the un-armed
        # first live session records exactly what WOULD have traded via these
        # skip rows. OPENS ONLY — closes below are never gated, so disarming
        # with live positions open can't strand them unmanaged.
        if not paper_trading and not live_armed:
            return Directive(
                'skip',
                'live auto-execute not armed (set MMR_AUTO_EXECUTE_LIVE=1) — '
                'opens refused, closes unaffected')
        if held_qty > 0:
            # Bounded pyramiding: strategies with ``pyramid_max_adds > 0``
            # may add fixed-size lots until the stack holds 1 + max_adds.
            # Everything below (stale-bar, cooldown) applies to adds too.
            if work.pyramid_max_adds <= 0:
                return Directive('skip', 'already holding — no pyramiding')
            if held_lots > work.pyramid_max_adds:
                return Directive(
                    'skip',
                    f'pyramid stack full ({held_lots} lots, '
                    f'max_adds={work.pyramid_max_adds})')
        # Stale-bar sanity gate (OPENS ONLY — a stale exit still reduces
        # risk; refusing it would be worse than acting on it). A bar much
        # older than its interval means the feed stalled, the queue backed
        # up, or a reconnect flushed old data — opening at CURRENT market
        # off that bar is trading on garbage (the G3 outage class).
        # An undatable bar means the gate cannot answer its own question, and
        # every other gate input in this system refuses an open it cannot
        # evaluate (daily PnL, NetLiquidation, position value, and the leverage
        # check since 2026-07-26). This one used to be the exception and let
        # the open through on a bar of UNKNOWN age, which is the state it
        # exists to detect. Refusing is the benign direction here: this branch
        # is OPENS ONLY, so the worst case is no new positions, while existing
        # ones still exit and the broker-side stops are untouched.
        if bar_age_seconds is None:
            return Directive(
                'skip',
                'stale_bar: bar timestamp not datable — cannot verify bar '
                'freshness, refusing to open (fail-closed)')
        if (work.bar_size_seconds > 0
                and bar_age_seconds > stale_bar_multiple * work.bar_size_seconds):
            return Directive(
                'skip',
                f'stale_bar: bar age {bar_age_seconds:.0f}s > {stale_bar_multiple:g}x '
                f'bar_size ({work.bar_size_seconds:.0f}s) — refusing to open on stale data')
        if cooldown_active:
            return Directive('skip', 'cooldown active')
        reason = ('BUY while flat' if held_qty <= 0
                  else f'pyramid add (lot {held_lots + 1})')
        return Directive('open', reason,
                         quantity=work.quantity if work.quantity > 0 else None)

    if work.action == Action.SELL:
        if held_qty <= 0:
            return Directive('skip', 'SELL while flat — long-only, no-op')
        # Closes are never blocked by cooldown: being unable to exit is
        # strictly more dangerous than exiting twice (dedup prevents that).
        return Directive('close', 'SELL while holding', quantity=held_qty)

    return Directive('skip', f'unsupported action {work.action}')


def accept_empty_broker_read(
    first_empty_at: Optional[float],
    now: float,
    grace_seconds: float,
) -> bool:
    """May "the broker reports NO positions at all" be believed?

    Reconciliation marks every attributed position that is absent at the broker
    as CLOSED_EXTERNALLY and cancels its protective stop. That is right when a
    position really was closed while we were down. It is catastrophic when the
    broker read is merely EMPTY-because-early: real positions lose their
    attribution (so no strategy will ever close them) and lose their disaster
    stop (so nothing protects them), permanently — nothing re-attributes.

    That window is not theoretical. ``get_positions`` falls back to MMR's own
    portfolio cache when ``ib.positions()`` is empty, and both are empty for the
    first moments after trader_service connects — which is exactly when
    strategy_service starts pushing bars and the executor does its first-work
    reconcile.

    So an empty read is INCONCLUSIVE on first sight and is believed only if it
    is still empty ``grace_seconds`` later. A genuinely flat book converges
    (the second read agrees); a startup race does not (positions arrive). The
    grace period is bounded rather than unlimited because a stale attribution
    blocks new opens — refusing to ever reconcile would trade one silent
    failure for another.
    """
    if first_empty_at is None:
        return False
    try:
        elapsed = float(now) - float(first_empty_at)
    except (TypeError, ValueError):
        return False
    return elapsed >= float(grace_seconds)


def check_time_exit(
    bar_ts: Any,
    bars_held: int,
    close_by_time: Optional[dt.time],
    max_hold_bars: Optional[int],
) -> Optional[str]:
    """Return a trigger reason, or None. Mirrors backtester.py:469-515:
    time-of-day comes from the *bar timestamp*, so live and backtest agree on
    timezone semantics no matter what tz the feed stamps bars with."""
    if max_hold_bars is not None and bars_held >= max_hold_bars:
        return f'max_hold_bars={max_hold_bars}'
    if close_by_time is not None:
        t = bar_ts.time() if hasattr(bar_ts, 'time') else None
        if t is not None and t >= close_by_time:
            return f'close_by_time={close_by_time}'
    return None


def check_manifest(
    work: SignalWork,
    directive: Directive,
    opens_today: int,
    opens_hour: int,
) -> Optional[Directive]:
    """Manifest-envelope gate. **Pure** — turnover counts are passed in, no I/O.

    Returns ``None`` to allow the directive, or a ``Directive('refused', ...)``
    to refuse it. The caller invokes this ONLY for ``directive.kind == 'open'``
    (``_process_signal``'s open branch), so closes, skips, and the time-exit
    path never reach it — a declared envelope is structurally incapable of
    blocking an exit. Any manifest field left ``None`` is unchecked, so a
    strategy with no manifest is byte-identical to today.

    Rules (opens only):
      * **Universe** — the executor trades ``work.conid`` (the subscribed
        dispatch conId). If ``allowed_conids`` is declared and does not include
        it, the instrument is watched but not tradeable ⇒ refuse.
      * **Direction** — a ``'long'`` declaration on the long-only executor.
        Today an ``'open'`` directive is always a long (BUY) open —
        ``decide_signal`` has no short-open path — so this branch is
        unreachable now; it exists to catch a FUTURE short-path regression
        (an ``'open'`` synthesised from a SELL) under a ``'long'`` declaration.
      * **Turnover** — ``opens_today`` / ``opens_hour`` are the counts of PAST
        exposure-increasing orders (opens + pyramid adds, never closes) in the
        rolling windows; the cap binds when the count already reached the
        declared limit.
    """
    allowed = work.manifest_allowed_conids
    if allowed is not None and work.conid not in allowed:
        return Directive(
            'refused',
            f'manifest: conId {work.conid} not in allowed_conids {sorted(allowed)}')

    if (work.manifest_direction == 'long'
            and directive.kind == 'open' and work.action == Action.SELL):
        return Directive(
            'refused',
            'manifest: direction=long but this open is a short-open (SELL) — '
            'refusing (long-only invariant; a short path should never reach here)')

    if (work.manifest_max_opens_per_day is not None
            and opens_today >= work.manifest_max_opens_per_day):
        return Directive(
            'refused',
            f'manifest: max_opening_orders_per_day {work.manifest_max_opens_per_day} '
            f'reached ({opens_today} opens in last 24h)')

    if (work.manifest_max_opens_per_hour is not None
            and opens_hour >= work.manifest_max_opens_per_hour):
        return Directive(
            'refused',
            f'manifest: max_opening_orders_per_hour {work.manifest_max_opens_per_hour} '
            f'reached ({opens_hour} opens in last hour)')

    return None


# ---------------------------------------------------------------------------
# Persistent state — position attribution + per-bar execution dedup.
# ---------------------------------------------------------------------------

class AutoExecState:
    """DuckDB-backed state. Lives in the trading DB next to the event and
    proposal stores; all access via the locked short-lived-connection API."""

    def __init__(self, duckdb_path: str):
        self.db = DuckDBConnection(duckdb_path)
        self._ensure_tables()

    def _ensure_tables(self):
        def _create(conn):
            conn.execute("""
                CREATE TABLE IF NOT EXISTS auto_exec_positions (
                    strategy VARCHAR NOT NULL,
                    conid BIGINT NOT NULL,
                    quantity DOUBLE NOT NULL,
                    entry_bar_ts TIMESTAMP,
                    entry_time TIMESTAMP NOT NULL,
                    proposal_id BIGINT,
                    close_by_time VARCHAR,
                    max_hold_bars BIGINT,
                    status VARCHAR NOT NULL,          -- OPEN / CLOSED / CLOSED_EXTERNALLY / UNKNOWN
                    closed_reason VARCHAR,
                    close_proposal_id BIGINT,
                    updated TIMESTAMP NOT NULL
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS auto_exec_bar_log (
                    strategy VARCHAR NOT NULL,
                    conid BIGINT NOT NULL,
                    bar_ts TIMESTAMP NOT NULL,
                    action VARCHAR NOT NULL,
                    decision VARCHAR NOT NULL,
                    reason VARCHAR,
                    created TIMESTAMP NOT NULL
                )
            """)
            # Migration for pre-protective-stop databases.
            conn.execute("""
                ALTER TABLE auto_exec_positions
                ADD COLUMN IF NOT EXISTS protective_order_id BIGINT
            """)
            # Migration for pre-pyramiding databases (NULL = 1 lot).
            conn.execute("""
                ALTER TABLE auto_exec_positions
                ADD COLUMN IF NOT EXISTS lots BIGINT
            """)
        self.db.execute_atomic(_create)

    # -- dedup ---------------------------------------------------------------

    def executed_for_bar(self, strategy: str, conid: int, bar_ts) -> bool:
        row = self.db.execute(
            "SELECT 1 FROM auto_exec_bar_log WHERE strategy=? AND conid=? AND bar_ts=? "
            "AND decision IN ('open','close') LIMIT 1",
            [strategy, conid, _naive(bar_ts)], fetch='one')
        return row is not None

    def log_decision(self, strategy: str, conid: int, bar_ts, action: str,
                     decision: str, reason: str):
        self.db.execute(
            "INSERT INTO auto_exec_bar_log VALUES (?, ?, ?, ?, ?, ?, ?)",
            [strategy, conid, _naive(bar_ts), action, decision, reason, dt.datetime.now()])

    def count_opens_since(self, strategy: str, since: dt.datetime) -> int:
        """Count exposure-INCREASING orders for a strategy since ``since``.

        ``_execute_open`` logs ``decision='open'`` for BOTH a fresh open and a
        pyramid add (and NEVER for a close, skip, or refusal), so this counts
        exactly the manifest's turnover unit — opens + adds, never exits.
        Keyed on the ``created`` wall-clock column (not the bar timestamp), so
        the manifest's rolling window is a real elapsed-time window and is
        restart-safe (it persists across process restarts with the log)."""
        row = self.db.execute(
            "SELECT COUNT(*) FROM auto_exec_bar_log "
            "WHERE strategy=? AND decision='open' AND created >= ?",
            [strategy, since], fetch='one')
        return int(row[0]) if row else 0

    # -- position attribution --------------------------------------------------

    def open_position(self, strategy: str, conid: int) -> Optional[dict]:
        row = self.db.execute(
            "SELECT quantity, entry_bar_ts, close_by_time, max_hold_bars, proposal_id, "
            "protective_order_id, lots "
            "FROM auto_exec_positions WHERE strategy=? AND conid=? AND status='OPEN' LIMIT 1",
            [strategy, conid], fetch='one')
        if row is None:
            return None
        return {
            'quantity': row[0],
            'entry_bar_ts': row[1],
            'close_by_time': dt.time.fromisoformat(row[2]) if row[2] else None,
            'max_hold_bars': row[3],
            'proposal_id': row[4],
            'protective_order_id': row[5],
            'lots': int(row[6]) if row[6] else 1,  # pre-migration rows = 1 lot
        }

    def set_protective(self, strategy: str, conid: int, order_id: Optional[int]):
        self.db.execute(
            "UPDATE auto_exec_positions SET protective_order_id=?, updated=? "
            "WHERE strategy=? AND conid=? AND status='OPEN'",
            [order_id, dt.datetime.now(), strategy, conid])

    def record_open(self, strategy: str, conid: int, quantity: float, bar_ts,
                    proposal_id: Optional[int],
                    close_by_time: Optional[dt.time], max_hold_bars: Optional[int]):
        self.db.execute(
            "INSERT INTO auto_exec_positions "
            "(strategy, conid, quantity, entry_bar_ts, entry_time, proposal_id, "
            " close_by_time, max_hold_bars, status, closed_reason, close_proposal_id, "
            " updated, lots) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'OPEN', NULL, NULL, ?, 1)",
            [strategy, conid, quantity, _naive(bar_ts), dt.datetime.now(), proposal_id,
             close_by_time.isoformat() if close_by_time else None,
             max_hold_bars, dt.datetime.now()])

    def record_add(self, strategy: str, conid: int, quantity_delta: float, bar_ts,
                   proposal_id: Optional[int],
                   close_by_time: Optional[dt.time], max_hold_bars: Optional[int]):
        """Fold a pyramid add into the open row. Latest-BUY-wins for the
        time-exit rules and entry_bar_ts (bars_held restarts at the add) —
        the same semantics the backtester applies to stacked entries.
        ``proposal_id`` tracks the latest add; per-lot audit detail lives in
        the proposal store and event store."""
        self.db.execute(
            "UPDATE auto_exec_positions SET quantity = quantity + ?, "
            "lots = COALESCE(lots, 1) + 1, entry_bar_ts = ?, proposal_id = ?, "
            "close_by_time = ?, max_hold_bars = ?, updated = ? "
            "WHERE strategy=? AND conid=? AND status='OPEN'",
            [quantity_delta, _naive(bar_ts), proposal_id,
             close_by_time.isoformat() if close_by_time else None,
             max_hold_bars, dt.datetime.now(), strategy, conid])

    def record_close(self, strategy: str, conid: int, status: str, reason: str,
                     close_proposal_id: Optional[int] = None):
        self.db.execute(
            "UPDATE auto_exec_positions SET status=?, closed_reason=?, close_proposal_id=?, updated=? "
            "WHERE strategy=? AND conid=? AND status='OPEN'",
            [status, reason, close_proposal_id, dt.datetime.now(), strategy, conid])

    def all_open(self) -> list:
        rows = self.db.execute(
            "SELECT strategy, conid, quantity, entry_bar_ts, protective_order_id "
            "FROM auto_exec_positions WHERE status='OPEN'", fetch='all')
        return rows or []


def _naive(ts):
    """DuckDB TIMESTAMP is tz-naive; strip tzinfo consistently so dedup keys
    written and read compare equal regardless of the feed's tz stamping."""
    if ts is None:
        return None
    if hasattr(ts, 'tzinfo') and ts.tzinfo is not None:
        try:
            return ts.tz_localize(None)          # pandas Timestamp
        except AttributeError:
            return ts.replace(tzinfo=None)       # stdlib datetime
    return ts


# ---------------------------------------------------------------------------
# The executor.
# ---------------------------------------------------------------------------

class AutoExecutor:
    KILL_SWITCH_ENV = 'MMR_AUTO_EXECUTE_DISABLED'
    LIVE_ARM_ENV = 'MMR_AUTO_EXECUTE_LIVE'

    def __init__(
        self,
        duckdb_path: str,
        paper_trading: bool,
        event_store: Optional[EventStore] = None,
        cooldown_seconds: float = 300.0,
        sdk_factory=None,
    ):
        self.paper_trading = paper_trading
        self.cooldown_seconds = cooldown_seconds
        self.event_store = event_store
        self.state = AutoExecState(duckdb_path)
        # sdk_factory is injectable for tests; production default builds the
        # real SDK lazily ON THE WORKER THREAD (MMR.connect() calls
        # asyncio.run, which would blow up on the runtime's event loop).
        self._sdk_factory = sdk_factory or self._default_sdk_factory
        self._sdk = None
        self._queue: 'queue.Queue' = queue.Queue()
        self._last_exec: Dict[Tuple[str, int], float] = {}
        # (strategy, conid) -> the reason its stale-bar gate is inert.
        # Deduped so a persistent condition logs once, not once per bar.
        self._stale_gate_warned: Dict[Tuple[str, int], str] = {}
        # Loop-side read model: (strategy, conid) -> entry_bar_ts for open
        # auto positions, so the dispatch loop can compute bars_held from the
        # frame without queue round-trips. Guarded by _view_lock.
        self._open_view: Dict[Tuple[str, int], Any] = {}
        self._view_lock = threading.Lock()
        self._reconciled = False
        # When the broker first reported an empty book (see
        # accept_empty_broker_read). None = the last read had positions.
        self._first_empty_broker_read: Optional[float] = None
        self._worker = threading.Thread(target=self._run, name='auto-executor', daemon=True)
        self._started = False
        self._load_open_view()
        # Loud, greppable arming state at startup: a live session that sits
        # silent because the double-arm isn't set must say so once, up front —
        # not read as "no signals today".
        if not self.paper_trading and not self.live_armed:
            logging.warning(
                'auto-executor: LIVE trading mode but %s != 1 — auto-execution is '
                'DISARMED (opens will be refused and logged; closes unaffected)',
                self.LIVE_ARM_ENV)

    # -- lifecycle -------------------------------------------------------------

    def start(self):
        if not self._started:
            self._started = True
            self._worker.start()

    def stop(self):
        if self._started:
            self._queue.put(None)

    @staticmethod
    def _default_sdk_factory():
        from trader.sdk import MMR
        return MMR().connect()

    def _get_sdk(self):
        if self._sdk is None:
            self._sdk = self._sdk_factory()
        return self._sdk

    @property
    def kill_switch(self) -> bool:
        return os.environ.get(self.KILL_SWITCH_ENV, '') not in ('', '0', 'false', 'False')

    @property
    def stale_bar_multiple(self) -> float:
        """Bar-age multiple beyond which a BUY is refused (opens only).
        Env-tunable for coarse bar sizes; malformed values fall back to 3."""
        try:
            return float(os.environ.get('MMR_STALE_BAR_MULTIPLE', '') or 3.0)
        except ValueError:
            return 3.0

    @property
    def live_armed(self) -> bool:
        """Second arming knob for LIVE auto-execution. STRICT '1' — unlike
        the kill switch's loose truthy parsing, arming real money must not
        happen via 'true'/'yes'/typo (mirrors sibling-project's double-arm)."""
        return os.environ.get(self.LIVE_ARM_ENV, '') == '1'

    @property
    def empty_broker_grace_seconds(self) -> float:
        """How long an all-empty broker read must persist before reconcile
        believes it. Malformed values fall back to the default rather than to
        zero — zero would restore the startup-race bug this guards."""
        try:
            return float(os.environ.get('MMR_EMPTY_BROKER_GRACE_S', '') or 120.0)
        except ValueError:
            return 120.0

    @property
    def protective_stop_pct(self) -> float:
        """Disaster-stop distance (%) below entry for a broker-side GTC stop
        on every attributed open. This is NOT trade management — strategy
        exits fire long before it. It is the only protection that survives a
        dead feed / dead strategy_service while holding (the stale-bar gate
        only guards opens). Deliberately wide so it never competes with the
        strategy's own exits, which the backtester does not model. 0 (or
        malformed) disables."""
        try:
            return float(os.environ.get('MMR_PROTECTIVE_STOP_PCT', '') or 8.0)
        except ValueError:
            return 0.0

    # -- loop-side API (called from the runtime's event loop; never blocks) ----

    def submit_signal(self, work: SignalWork):
        self.start()
        self._queue.put(work)

    def submit_bar(self, strategy_name: str, conid: int, bar_ts, bars_held: int):
        self.start()
        self._queue.put(BarWork(strategy_name, conid, bar_ts, bars_held))

    def open_entry_bar(self, strategy_name: str, conid: int):
        """Entry bar_ts if this (strategy, conid) has an open auto position."""
        with self._view_lock:
            return self._open_view.get((strategy_name, conid))

    def open_count(self) -> int:
        """Number of executor-attributed OPEN positions (loop-side view).
        Used by the runtime pulse / runtime_status RPC."""
        with self._view_lock:
            return len(self._open_view)

    # -- worker ---------------------------------------------------------------

    def _run(self):
        while True:
            item = self._queue.get()
            if item is None:
                return
            try:
                self._reconcile_once()
                if isinstance(item, SignalWork):
                    self._process_signal(item)
                elif isinstance(item, BarWork):
                    self._process_bar(item)
            except Exception:
                logging.exception('auto-executor: error processing %s', item)

    def _load_open_view(self):
        view = {}
        for strategy, conid, _qty, entry_bar_ts, _protective in self.state.all_open():
            view[(strategy, int(conid))] = entry_bar_ts
        with self._view_lock:
            self._open_view = view

    def _reconcile_once(self):
        """First-work reconciliation: attributed OPEN positions that no longer
        exist at the broker were closed externally — mark them so a stale
        attribution can never trigger a spurious close order."""
        if self._reconciled:
            return
        open_rows = self.state.all_open()
        if not open_rows:
            self._reconciled = True
            return
        try:
            broker = self._broker_positions()
        except Exception as ex:
            logging.warning('auto-executor: reconcile skipped (broker unavailable: %s)', ex)
            return  # retry on next work item

        # An EMPTY read is not the same as "everything was closed". Believing
        # it wrongly strips attribution AND cancels the protective stop on
        # positions that are really there — permanently, since nothing
        # re-attributes. See accept_empty_broker_read.
        if not broker:
            now = dt.datetime.now().timestamp()
            if self._first_empty_broker_read is None:
                self._first_empty_broker_read = now
            if not accept_empty_broker_read(
                    self._first_empty_broker_read, now, self.empty_broker_grace_seconds):
                logging.warning(
                    'auto-executor: broker reports NO positions while %s attributed '
                    'position(s) are open — treating as an incomplete read and '
                    'retrying (portfolio feeds are empty for a moment after connect)',
                    len(open_rows))
                return  # retry on next work item
            logging.warning(
                'auto-executor: broker has reported no positions for %.0fs — '
                'accepting it and reconciling %s attributed position(s) as closed',
                now - self._first_empty_broker_read, len(open_rows))
        else:
            self._first_empty_broker_read = None

        for strategy, conid, qty, _entry, protective_id in open_rows:
            if broker.get(int(conid), 0.0) <= 0:
                logging.warning(
                    'auto-executor: %s conId %s attributed qty %s not at broker — '
                    'marking CLOSED_EXTERNALLY', strategy, conid, qty)
                self.state.record_close(strategy, int(conid), 'CLOSED_EXTERNALLY',
                                        'position absent at broker on reconcile')
                # If the protective stop is what closed it, cancelling is a
                # no-op; if the position was closed manually, this removes
                # the orphaned stop before it can fire into a short.
                self._cancel_protective(strategy, int(conid), protective_id,
                                        context='reconcile (position closed externally)')
        self._load_open_view()
        self._reconciled = True

    def _broker_positions(self) -> Dict[int, float]:
        df = self._get_sdk().positions()
        if df is None or df.empty:
            return {}
        return {int(r['conId']): float(r['position']) for _, r in df.iterrows()}

    def _resolve_exact(self, conid: int) -> dict:
        """conId → (symbol, exchange, currency, sec_type), refusing anything
        imprecise. The proposal pipeline keys on symbol+hints, so we also
        verify those hints resolve BACK to the same conId before trading."""
        sdk = self._get_sdk()
        defs = sdk.resolve(conid)
        if not defs:
            raise AutoExecutionError(
                f'conId {conid} not found in universe DB — refusing to trade a stale conId')
        d = defs[0]
        symbol = getattr(d, 'symbol', '') or ''
        exchange = (getattr(d, 'primaryExchange', '') or getattr(d, 'exchange', '') or '')
        currency = getattr(d, 'currency', '') or ''
        sec_type = getattr(d, 'secType', 'STK') or 'STK'
        back = sdk.resolve(symbol, sec_type=sec_type, exchange=exchange, currency=currency)
        back_ids = {int(getattr(b, 'conId', 0) or 0) for b in (back or [])}
        if conid not in back_ids:
            raise AutoExecutionError(
                f'precision check failed: {symbol} ({exchange}/{currency}) does not '
                f'round-trip to conId {conid} (got {sorted(back_ids)})')
        return {'symbol': symbol, 'exchange': exchange, 'currency': currency,
                'sec_type': sec_type}

    # -- signal processing ------------------------------------------------------

    def _now_utc(self) -> dt.datetime:
        """Wall clock, as a seam.

        The stale-bar gate compares a bar timestamp against now, so any test
        driving that path is time-dependent. Tests previously handled this by
        making the FIXTURE dynamic, which made the mutation score move without
        the code moving (~30 mutants flipping between identical runs), and then
        by stubbing out `bar_age_seconds` entirely, which cost ~26 points of
        coverage because the function's own mutants became unreachable.

        Overriding the clock is the version that costs nothing: the real
        `bar_age_seconds` still runs against a real bar timestamp, and only
        "now" is pinned.
        """
        return dt.datetime.now(dt.timezone.utc)

    def _warn_if_stale_gate_inert(self, work, age) -> None:
        """Say so when the stale-bar gate cannot evaluate.

        It needs a datable bar timestamp AND a known bar interval; without
        either it simply does not fire, and an open proceeds on a bar of
        unknown age. That is a deliberate choice (refusing every trade over a
        timestamp quirk is worse), but an unannounced one was indistinguishable
        from the gate working. Both conditions should be impossible in normal
        operation: `bar_ts` comes from the frame index and `bar_size` is parsed
        to an enum at load. So if either fires, something upstream is wrong and
        the operator needs to know.
        """
        reason = None
        if work.bar_size_seconds <= 0:
            reason = (f'bar interval unknown (bar_size_seconds='
                      f'{work.bar_size_seconds!r})')
        elif age is None:
            reason = f'bar timestamp not datable (bar_ts={work.bar_ts!r})'
        if reason is None:
            return
        key = (work.strategy_name, work.conid)
        if self._stale_gate_warned.get(key) == reason:
            return
        self._stale_gate_warned[key] = reason
        logging.warning(
            'auto-executor: STALE-BAR GATE INERT for %s conId %s — %s. Opens are '
            'NOT being checked for bar freshness on this instrument.',
            work.strategy_name, work.conid, reason)

    def _process_signal(self, work: SignalWork):
        key = (work.strategy_name, work.conid)
        pos = self.state.open_position(work.strategy_name, work.conid)
        held_qty = pos['quantity'] if pos else 0.0
        now = dt.datetime.now().timestamp()
        cooldown_active = (now - self._last_exec.get(key, 0.0)) < self.cooldown_seconds

        # The stale-bar gate needs BOTH a datable bar and a known bar interval.
        # Missing either makes it silently not run, which is the shape of bug
        # this system keeps finding: a safety check that declines rather than
        # refuses, and says nothing. Behaviour is unchanged (an open is still
        # allowed, deliberately — see bar_age_seconds), but it is no longer
        # silent. Logged once per (strategy, conid) so a persistent condition
        # does not drown the log at one line per bar.
        age = bar_age_seconds(work.bar_ts, self._now_utc())
        self._warn_if_stale_gate_inert(work, age)

        directive = decide_signal(
            work,
            kill_switch=self.kill_switch,
            paper_trading=self.paper_trading,
            held_qty=held_qty,
            already_executed_bar=self.state.executed_for_bar(
                work.strategy_name, work.conid, work.bar_ts),
            cooldown_active=cooldown_active,
            bar_age_seconds=age,
            stale_bar_multiple=self.stale_bar_multiple,
            live_armed=self.live_armed,
            held_lots=pos['lots'] if pos else 0,
        )

        if directive.kind == 'skip':
            logging.info('auto-executor: %s conId %s %s — skip: %s',
                         work.strategy_name, work.conid, work.action, directive.reason)
            self.state.log_decision(work.strategy_name, work.conid, work.bar_ts,
                                    str(work.action), 'skip', directive.reason)
            return

        try:
            if directive.kind == 'open':
                # Manifest envelope — OPENS ONLY. Checked here, inside the open
                # branch and BEFORE any propose, so the close/skip/time-exit
                # paths are structurally exempt (an envelope can never block an
                # exit). A refusal places no order.
                refusal = self._manifest_gate(work, directive)
                if refusal is not None:
                    # Direction refusals are a regression signal (an
                    # unexpected short path appeared) — loud ERROR. Universe /
                    # turnover refusals are ordinary policy — WARNING. Both
                    # write decision='refused' to the audit log and propose
                    # nothing (mirrors the deliberate-refusal path below).
                    log = (logging.error
                           if refusal.reason.startswith('manifest: direction')
                           else logging.warning)
                    log('auto-executor: %s conId %s %s — %s',
                        work.strategy_name, work.conid, work.action, refusal.reason)
                    self.state.log_decision(work.strategy_name, work.conid, work.bar_ts,
                                            str(work.action), 'refused', refusal.reason)
                    return
                self._execute_open(work, directive)
            elif directive.kind == 'close':
                self._execute_close(work.strategy_name, work.conid, work.bar_ts,
                                    float(directive.quantity or 0.0),
                                    reason='SELL signal')
        except AutoExecutionError as ex:
            # Deliberate refusal (stale conId, precision round-trip failure) —
            # no order was placed. Log the decision so the refusal is auditable.
            logging.error('auto-executor: refused %s conId %s: %s',
                          work.strategy_name, work.conid, ex)
            self.state.log_decision(work.strategy_name, work.conid, work.bar_ts,
                                    str(work.action), 'refused', str(ex))

    def _manifest_gate(self, work: SignalWork, directive: Directive) -> Optional[Directive]:
        """Run the pure ``check_manifest`` gate, supplying the rolling-window
        turnover counts it needs. Fast no-op (no DB read) when the strategy
        declared no manifest — this keeps the no-manifest path byte-identical.

        The per-day window is a ROLLING 24h (``now - 24h``), not a session/
        calendar day: it needs no session-boundary bookkeeping and survives a
        restart because the counts come straight from the persisted bar log."""
        if (work.manifest_allowed_conids is None
                and work.manifest_direction is None
                and work.manifest_max_opens_per_day is None
                and work.manifest_max_opens_per_hour is None):
            return None
        now = dt.datetime.now()
        opens_today = 0
        opens_hour = 0
        if work.manifest_max_opens_per_day is not None:
            opens_today = self.state.count_opens_since(
                work.strategy_name, now - dt.timedelta(hours=24))
        if work.manifest_max_opens_per_hour is not None:
            opens_hour = self.state.count_opens_since(
                work.strategy_name, now - dt.timedelta(hours=1))
        return check_manifest(work, directive, opens_today, opens_hour)

    def _execute_open(self, work: SignalWork, directive: Directive):
        ident = self._resolve_exact(work.conid)
        sdk = self._get_sdk()
        confidence = max(0.0, min(1.0, work.probability))
        logging.warning(
            'auto-executor: OPENING %s (conId %s) for %s — confidence %.2f%s',
            ident['symbol'], work.conid, work.strategy_name, confidence,
            f', qty {directive.quantity}' if directive.quantity else ' (auto-sized)')

        # A strategy-specified SHARE quantity wins; else a per-strategy fixed
        # dollar notional (trade_amount in strategy_runtime.yaml — matches the
        # backtester's live-semantics trade_notional); else the position sizer.
        # Closes never come through here, so this can never affect an exit.
        fixed_amount = (float(work.trade_amount)
                        if not directive.quantity and work.trade_amount
                        and work.trade_amount > 0 else None)
        proposal_id, _leverage, _snap = sdk.propose(
            symbol=ident['symbol'],
            action='BUY',
            quantity=directive.quantity,
            amount=fixed_amount,
            reasoning=f'auto-executed {work.strategy_name} BUY signal @ bar {work.bar_ts}',
            confidence=confidence,
            source=f'strategy:{work.strategy_name}',
            metadata={'auto_executed': True, 'strategy': work.strategy_name,
                      'conid': work.conid, 'bar_ts': str(work.bar_ts)},
            sec_type=ident['sec_type'],
            exchange=ident['exchange'],
            currency=ident['currency'],
        )
        result = sdk.approve(proposal_id)
        if not result.is_success():
            # Ambiguous timeouts leave the proposal APPROVED (not FAILED) —
            # surface loudly and record nothing as open: the morning reconcile
            # (or operator) resolves it against the broker.
            logging.error('auto-executor: OPEN failed for %s conId %s (proposal #%s): %s',
                          work.strategy_name, work.conid, proposal_id, result.error)
            self.state.log_decision(work.strategy_name, work.conid, work.bar_ts,
                                    'BUY', 'open_failed', str(result.error))
            self._append_event(EventType.ORDER_REJECTED, work.strategy_name, work.conid,
                              'BUY', 0.0, f'auto-execute open failed: {result.error}')
            return

        executed_qty = self._executed_quantity(sdk, proposal_id, result.obj or [])
        self.state.log_decision(work.strategy_name, work.conid, work.bar_ts,
                                'BUY', 'open', f'proposal #{proposal_id}')
        if executed_qty <= 0:
            # We placed an order but can't attribute a quantity — record as
            # UNKNOWN (not OPEN) so time-exits don't fire zero-quantity closes,
            # and shout: the operator/reconcile must resolve this against the
            # broker before the strategy trades this instrument again.
            logging.error(
                'auto-executor: OPENED %s for %s but could not determine executed '
                'quantity (proposal #%s, orders %s) — recorded status UNKNOWN, '
                'resolve manually', ident['symbol'], work.strategy_name,
                proposal_id, result.obj)
            self.state.record_open(
                work.strategy_name, work.conid, 0.0, work.bar_ts, proposal_id,
                work.close_by_time, work.max_hold_bars)
            self.state.record_close(work.strategy_name, work.conid, 'UNKNOWN',
                                    'executed quantity could not be attributed')
            self._last_exec[(work.strategy_name, work.conid)] = dt.datetime.now().timestamp()
            return
        prior = self.state.open_position(work.strategy_name, work.conid)
        if prior:
            # Pyramid add: fold into the open row (latest-BUY-wins for time
            # exits) and re-cover the WHOLE stack with a fresh protective —
            # the old stop's quantity no longer matches.
            self.state.record_add(
                work.strategy_name, work.conid, executed_qty, work.bar_ts,
                proposal_id, work.close_by_time, work.max_hold_bars)
            if prior.get('protective_order_id'):
                self._cancel_protective(
                    work.strategy_name, work.conid, prior['protective_order_id'],
                    context='pyramid add — re-covering full stack')
        else:
            self.state.record_open(
                work.strategy_name, work.conid, executed_qty, work.bar_ts, proposal_id,
                work.close_by_time, work.max_hold_bars)
        self._last_exec[(work.strategy_name, work.conid)] = dt.datetime.now().timestamp()
        self._load_open_view()
        logging.warning('auto-executor: %s %s x%s for %s (proposal #%s, orders %s)',
                        'ADDED' if prior else 'OPENED',
                        ident['symbol'], executed_qty, work.strategy_name, proposal_id,
                        result.obj)
        # Broker-side disaster stop. If the fill isn't visible in the
        # portfolio yet this is a no-op and the next bar's self-heal places it.
        self._ensure_protective(work.strategy_name, work.conid)

    def _execute_close(self, strategy_name: str, conid: int, bar_ts,
                       attributed_qty: float, reason: str):
        ident = self._resolve_exact(conid)
        sdk = self._get_sdk()
        # Cancel the protective stop BEFORE reading the broker position and
        # closing: if the stop fired in the meantime the cancel fails, the
        # broker read below then shows the position gone, and the close
        # degrades to CLOSED_EXTERNALLY instead of overselling into a short.
        pos = self.state.open_position(strategy_name, conid)
        tracked_id = pos.get('protective_order_id') if pos else None
        if tracked_id:
            self._cancel_protective(strategy_name, conid, tracked_id, context=reason)
        # Sweep OWN orphans: any other live SELL order carrying this strategy's
        # orderRef for this conid — e.g. a resize-re-created stop the tracking
        # never knew about. Without this, the close leaves that GTC stop live
        # against a flat position, where a later trigger fires into a SHORT
        # with no gate re-check (gates run at placement, not at trigger).
        # Ownership is the orderRef, so manual orders are never touched.
        for oid in self._own_live_protectives(sdk, strategy_name, conid):
            if tracked_id and int(oid) == int(tracked_id):
                continue
            logging.warning(
                'auto-executor: sweeping untracked protective %s for %s conId %s '
                'before close (external re-placement?)', oid, strategy_name, conid)
            self._cancel_protective(strategy_name, conid, oid,
                                    context=f'{reason} (orphan sweep)')
        broker_qty = self._broker_positions().get(conid, 0.0)
        # NOT min(): min(140.0, nan) is 140.0 and nan <= 0 is False, so an
        # unreadable broker quantity used to pass both the clamp and the guard
        # below and sell the full attributed size against an unknown position.
        qty = reducible_quantity(attributed_qty, broker_qty)
        if qty <= 0:
            logging.warning(
                'auto-executor: close requested for %s conId %s but broker holds %s — '
                'marking CLOSED_EXTERNALLY', strategy_name, conid, broker_qty)
            self.state.record_close(strategy_name, conid, 'CLOSED_EXTERNALLY',
                                    f'broker qty {broker_qty} at close time ({reason})')
            self._load_open_view()
            return

        logging.warning('auto-executor: CLOSING %s x%s for %s — %s',
                        ident['symbol'], qty, strategy_name, reason)
        proposal_id, _leverage, _snap = sdk.propose(
            symbol=ident['symbol'],
            action='SELL',
            quantity=qty,
            reasoning=f'auto-executed close for {strategy_name}: {reason}',
            confidence=1.0,
            source=f'strategy:{strategy_name}',
            metadata={'auto_executed': True, 'strategy': strategy_name,
                      'conid': conid, 'bar_ts': str(bar_ts), 'close_reason': reason},
            sec_type=ident['sec_type'],
            exchange=ident['exchange'],
            currency=ident['currency'],
        )
        result = sdk.approve(proposal_id)
        if not result.is_success():
            logging.error('auto-executor: CLOSE FAILED for %s conId %s (proposal #%s): %s '
                          '— position remains OPEN, will retry on next trigger',
                          strategy_name, conid, proposal_id, result.error)
            self.state.log_decision(strategy_name, conid, bar_ts,
                                    'SELL', 'close_failed', str(result.error))
            self._append_event(EventType.ORDER_REJECTED, strategy_name, conid,
                              'SELL', qty, f'auto-execute close failed: {result.error}')
            return

        self.state.log_decision(strategy_name, conid, bar_ts,
                                'SELL', 'close', f'proposal #{proposal_id} ({reason})')
        self.state.record_close(strategy_name, conid, 'CLOSED', reason, proposal_id)
        self._last_exec[(strategy_name, conid)] = dt.datetime.now().timestamp()
        self._load_open_view()
        logging.warning('auto-executor: CLOSED %s x%s for %s (proposal #%s)',
                        ident['symbol'], qty, strategy_name, proposal_id)

    def _process_bar(self, work: BarWork):
        pos = self.state.open_position(work.strategy_name, work.conid)
        if not pos:
            return
        # Self-heal the disaster stop: positions opened before the feature
        # shipped, whose placement failed, or whose TRACKED stop was cancelled
        # externally (resize re-creates; verify/adopt lives inside
        # _ensure_protective). Called unconditionally — the old caller-side
        # 'only when untracked' guard silently skipped the verify path, which
        # is exactly the state the live resize test left behind.
        self._ensure_protective(work.strategy_name, work.conid)
        trigger = check_time_exit(
            work.bar_ts, work.bars_held, pos['close_by_time'], pos['max_hold_bars'])
        if trigger is None:
            return
        # Dedup guards the double-fire: the close logs a decision for this
        # bar_ts, and executed_for_bar() blocks a second close on the same bar.
        if self.state.executed_for_bar(work.strategy_name, work.conid, work.bar_ts):
            return
        try:
            self._execute_close(work.strategy_name, work.conid, work.bar_ts,
                                float(pos['quantity']), reason=f'time exit: {trigger}')
        except AutoExecutionError as ex:
            logging.error('auto-executor: time-exit close refused for %s conId %s: %s',
                          work.strategy_name, work.conid, ex)
            self.state.log_decision(work.strategy_name, work.conid, work.bar_ts,
                                    'SELL', 'refused', str(ex))

    # -- protective stops -------------------------------------------------------

    def _ensure_protective(self, strategy: str, conid: int):
        """Place the disaster stop for an OPEN attributed position that lacks
        one. Called after every open and on every bar for held positions, so
        a failed placement (or a position predating this feature) self-heals
        on the next bar instead of staying naked. Never raises — a stop we
        couldn't place must not take down signal processing."""
        pct = self.protective_stop_pct
        if pct <= 0:
            return
        try:
            pos = self.state.open_position(strategy, conid)
            if not pos:
                return
            tracked = pos.get('protective_order_id')
            if tracked:
                # Trust, but verify: the tracked order can be CANCELLED out
                # from under us by an external re-placement — the live resize
                # test (2026-07-27) cancelled both stops and re-created
                # replacements, leaving tracking pointed at dead ids. A dead
                # tracked id with a live ref-stamped replacement is ADOPTED
                # (tracking repaired, no double placement); dead with no
                # replacement clears and falls through to normal placement.
                sdk = self._get_sdk()
                own = self._own_live_protectives(sdk, strategy, conid)
                if int(tracked) in own:
                    return                      # tracked and live — nothing to do
                if own:
                    self.state.set_protective(strategy, conid, own[0])
                    logging.warning(
                        'auto-executor: tracked protective %s for %s conId %s is '
                        'dead but a live ref-stamped stop %s exists — ADOPTED',
                        tracked, strategy, conid, own[0])
                    return
                logging.warning(
                    'auto-executor: tracked protective %s for %s conId %s is dead '
                    'and no replacement exists — re-placing', tracked, strategy, conid)
                self.state.set_protective(strategy, conid, None)
            sdk = self._get_sdk()
            df = sdk.positions()
            if df is None or df.empty:
                return
            mine = df[df['conId'] == conid]
            if mine.empty:
                return  # fill not visible at broker yet — retry next bar
            broker_qty = mine.iloc[0]['position']
            avg_cost = mine.iloc[0]['avgCost']
            plan = protective_stop_plan(
                attributed_qty=pos['quantity'], broker_qty=broker_qty,
                avg_cost=avg_cost, stop_pct=pct)
            if plan is None:
                logging.debug(
                    'auto-executor: no protective stop plan for %s conId %s '
                    '(attributed %s, broker %s, avg cost %s, pct %s)',
                    strategy, conid, pos['quantity'], broker_qty, avg_cost, pct)
                return
            qty, stop_price = plan.quantity, plan.stop_price
            ident = self._resolve_exact(conid)
            result = sdk.place_protective_order(
                symbol=ident['symbol'], action='SELL', quantity=qty,
                order_type='STP', aux_price=stop_price, tif='GTC',
                sec_type=ident['sec_type'], exchange=ident['exchange'],
                currency=ident['currency'], con_id=conid,
                order_ref=strategy,
            )
            if not result.is_success():
                logging.warning(
                    'auto-executor: protective stop placement failed for %s '
                    'conId %s (will retry next bar): %s', strategy, conid, result.error)
                return
            trade = result.obj
            order_id = int(getattr(getattr(trade, 'order', None), 'orderId', 0) or 0)
            if order_id <= 0:
                logging.warning(
                    'auto-executor: protective stop placed for %s conId %s but no '
                    'orderId returned — cannot track/cancel it later', strategy, conid)
                return
            self.state.set_protective(strategy, conid, order_id)
            logging.warning(
                'auto-executor: protective stop for %s conId %s — SELL %s STP %.2f '
                'GTC (order %s, %.1f%% below entry %.2f)',
                strategy, conid, qty, stop_price, order_id, pct, avg_cost)
        except Exception:
            logging.exception(
                'auto-executor: protective stop error for %s conId %s', strategy, conid)

    def _own_live_protectives(self, sdk, strategy: str, conid: int) -> list:
        """Order ids of LIVE protective orders this strategy owns for *conid*,
        recognized by orderRef — the executor's orders carry the strategy name
        by construction, so the ref is the ownership test that survives
        external re-placement. A manual stop (ref '' or anything else) is never
        touched. Empty list on any read failure."""
        try:
            df = sdk.trades()
            if df is None or len(df) == 0:
                return []
            out = []
            for _, r in df.iterrows():
                if (str(r.get('orderRef', '') or '') == strategy
                        and int(r.get('conId', 0) or 0) == int(conid)
                        and str(r.get('status', '')) in ('PreSubmitted', 'Submitted')
                        and str(r.get('action', '')) == 'SELL'):
                    out.append(int(r.get('orderId', 0) or 0))
            return [o for o in out if o]
        except Exception as ex:
            logging.warning('auto-executor: could not list own protectives for %s conId %s: %s',
                            strategy, conid, ex)
            return []

    def _cancel_protective(self, strategy: str, conid: int,
                           order_id, context: str):
        """Cancel a tracked protective stop; clear the tracking either way.
        A cancel failure usually means the order already filled or died —
        the close path re-reads the broker position afterwards, so acting on
        stale state is not possible."""
        if not order_id:
            return
        try:
            result = self._get_sdk().cancel(int(order_id))
            if result is not None and not result.is_success():
                logging.warning(
                    'auto-executor: cancel of protective order %s for %s conId %s '
                    'failed (%s): %s', order_id, strategy, conid, context, result.error)
            else:
                logging.info(
                    'auto-executor: cancelled protective order %s for %s conId %s (%s)',
                    order_id, strategy, conid, context)
        except Exception:
            logging.exception(
                'auto-executor: cancel of protective order %s for %s conId %s errored (%s)',
                order_id, strategy, conid, context)
        finally:
            try:
                self.state.set_protective(strategy, conid, None)
            except Exception:
                logging.exception('auto-executor: could not clear protective tracking')

    # -- helpers ----------------------------------------------------------------

    def _executed_quantity(self, sdk, proposal_id: int, order_ids: list) -> float:
        """Quantity we can attribute to this open.

        Auto-sized proposals persist an *amount*; the concrete quantity is
        computed inside approve() and lands only on the placed order. The
        order's totalQuantity is known the moment it is placed (no fill-wait),
        so we read it from the book via the order_ids approve returned. A
        partial fill would over-attribute, which is safe: every close clamps
        to the live broker position.
        """
        try:
            p = sdk._proposal_store().get(proposal_id)
            if p is not None and p.quantity:
                return float(p.quantity)
        except Exception:
            logging.exception('auto-executor: could not read proposal #%s', proposal_id)
        if order_ids:
            try:
                df = sdk.trades()
                if df is not None and not df.empty:
                    mine = df[df['orderId'].isin(list(order_ids))]
                    if not mine.empty:
                        return float(mine['totalQuantity'].sum())
            except Exception:
                logging.exception('auto-executor: trades lookup failed for orders %s', order_ids)
        return 0.0

    def _append_event(self, event_type: EventType, strategy: str, conid: int,
                      action: str, quantity: float, note: str):
        if self.event_store is None:
            return
        try:
            self.event_store.append(TradingEvent(
                event_type=event_type, timestamp=dt.datetime.now(),
                strategy_name=strategy, conid=conid, action=action,
                quantity=quantity, metadata={'note': note}))
        except Exception:
            logging.exception('auto-executor: event append failed')
