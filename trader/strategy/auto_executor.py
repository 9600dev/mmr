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
import contextlib
import datetime as dt
import functools
import hashlib
import json
import os
import math
import numbers
import re
import sqlite3
import sys
import time
import uuid
import queue
import threading
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Callable, Dict, Optional, Tuple, Union

import deal
import duckdb

from trader.common.logging_helper import setup_logging
from trader.data.db_backup import ACKNOWLEDGED_MARKER_PREFIX as _ACKNOWLEDGED_MARKER_PREFIX
from trader.data.db_backup import RESTORE_MARKER as _RESTORE_MARKER
from trader.data.duckdb_store import DuckDBConnection
from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.data.market_session import close_by_on, intraday_open_refusal, order_calendar, send_open_refusal
from trader.strategy.execution_intents import (
    AccountRecord, IntentStore, TERMINAL, merge_exit_scopes, timestamp_text)
# ManagementWork lives with the queue so admission can use isinstance; it is
# re-exported here because callers and tests import it from this module.
from trader.strategy.execution_queue import ExecutionWorkQueue, ManagementWork, OperatorWork
from trader.objects import Action
from trader.trading.emergency_quantity import OnDemand, emergency_inventory_as_reached, emergency_reduction_quantity
from trader.trading import executor_account
from trader.trading.order_math import reducible_quantity
from trader.trading.price_units import QUOTED_IN_HUNDREDTHS, usable_magnifier
from trader.trading.protective_stop import protective_stop_plan
from trader.trading.signal_codec import close_by_time_note
from trader.trading.signal_decision import RETIRED_SELL_REASON, decide, opening_rules, retired_deployments_sell
from trader.trading.order_identity import has_api_order_id
from trader.trading.order_reference import split_order_reference
# Which statuses mean an order is still working: ib_async's active statuses,
# its warning marker on a live order (`ValidationError`) included, stated once
# for every reader here (owner decision 74). `Disconnected` is not among them.
from trader.trading.order_status import ACTIVE as _WORKING_STATUSES
from trader.trading.submission_outcome import (
    DEFERRED, NEVER_APPROVED, NEVER_PROPOSED, NEVER_SENT, ORDER_IDS_RECORDED, PROPOSAL_MISSING, REJECTED, RETRYABLE,
    approval_reached, classify_submission, deferral_text, never_submitted_verdict, predates_process, trader_proof,
    RESUME, UNPROVEN,
    RELEASE_FILL_NOT_A_QUANTITY, RELEASE_FILL_NOT_STATED, RELEASE_NOT_A_STOP, RELEASE_OTHER_CLIENT,
    RELEASE_SNAPSHOT_INCOMPLETE, RELEASE_VIEW_INCOMPLETE, stop_release_refusal,
)

# Named logger routed to the strategy_service log (logging.yaml) so the
# OPENED/CLOSING/CLOSED/CLOSE FAILED audit lines land in the same file as the
# BUY/SELL signal lines — the trading monitor watches exactly one file. A
# plain `import logging` here would route through the ROOT logger into
# trader.log instead.
logging = setup_logging(module_name='auto_executor')


class AutoExecutionError(Exception):
    pass


class ExecutorAccountMismatch(AutoExecutionError):
    """The executor's holdings were written under another account than the
    one the trader states (owner decision 2, BUG-63): it does not act on them.
    An AutoExecutionError, so no handler turns it into an emergency exit."""


class OutsideRegularSession(AutoExecutionError):
    """An open refused because the order could not execute in the venue's
    regular session. A policy refusal like the manifest gate's, not a fault:
    logged at WARNING, where the other deliberate refusals are ERROR."""


class PositionReadGap(AutoExecutionError):
    """An entry refused because the position read behind it says it is
    incomplete, or lists a row with no readable size (owner decision 59).
    Refused on every bar while the gap lasts and SAID once per (strategy,
    conId) until an entry is judged on a read without it."""


# Management runs at 1 Hz (the runtime pulse) plus every idle worker wake, and
# every non-terminal intent used to cost one intent-scoped broker round-trip
# per cycle, forever. A non-terminal intent is now re-read on this schedule
# unless the (already fetched) global order snapshot shows its rows changed,
# which forces an immediate read; explicit events (a SELL for the key, a
# cancellation) bypass the schedule entirely.
RECONCILE_BACKOFF_SECONDS: tuple[float, ...] = (2.0, 5.0, 15.0, 60.0)
# IB can report Cancelled and then a late execution, so a CANCELLED intent is
# still reconciled for a while. Once it has sat unchanged this long under a
# complete snapshot it is settled for reconciliation purposes and never read
# again (its fills are already checkpointed; an operator can still list it).
TERMINAL_SETTLE_SECONDS = 300.0
# "Price the stop on the increment the instrument's catalogue row states":
# AutoExecutor._protective_plan's default, as distinct from None (the cent grid).
_CATALOGUE_TICK = object()
# A server DEFERRED verdict names foreign working orders that reserve the
# shares. The close stays pending and is retried on this schedule.
DEFERRED_RETRY_SECONDS: tuple[float, ...] = (5.0, 10.0, 20.0, 40.0, 60.0)
# An RPC thread hands operator acts to the worker and waits this long. The
# trader forwards these RPCs with a 60s client timeout; finish under it.
OPERATOR_WORK_TIMEOUT_SECONDS = 45.0
# After an emergency reduction was attempted, the durable close for the same
# holding waits this long for that attempt to be reconciled (its placed order
# found, or the trader's RETRYABLE proof) before it may submit itself.
EMERGENCY_HANDOFF_SECONDS = 120.0
_DEFERRED_ORDER_ID = re.compile(r'(\d+) \(owner ')
# An order with no API order id (typed into TWS or the mobile app) has no
# number to be named by: a DEFERRED verdict names it by IB's permanent id, in
# a form the pattern above does not match, so that a permId is never taken
# for an order number (TradeExecutioner._names_competing_order).
_DEFERRED_MANUAL_ORDER = re.compile(r'manual order \(permId (\d+); owner ')
# "Read the trader's client id from the snapshot of this pass"
# (AutoExecutor._foreign_reservation_covering).
_AS_THE_SNAPSHOT_STATES = object()
# What a DEFERRED verdict adds when an order it names is not this client's.
_NOT_OURS_TO_CANCEL = '; MMR never cancels an order it did not place: cancel it where it was placed'
# How the executor's own prediction of a DEFERRED verdict ends
# (AutoExecutor._foreign_reservation_covering). A deferral stored before
# deferrals recorded who made them is a predicted one exactly when its reason
# ends with these words; the trader's verdicts never do.
_PREDICTED_DEFERRAL_ENDING = '(predicted before cancelling own protection)'
_ENDED_STATUSES = frozenset({'Filled', 'Cancelled', 'ApiCancelled', 'Inactive'})
_CANCELLED_STATUSES = frozenset({'Cancelled', 'ApiCancelled', 'Inactive'})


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
    trade_amount: float = 0.0         # >0 = fixed per-open notional in the ACCOUNT's base currency (0 = auto-size)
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
    deployment_generation: str = ''
    # The deployment that computed the signal has been RETIRED (replaced by an
    # edit of its entry, removed from the file, refused by the loader). Read by
    # one branch of the decision: the SELL of a strategy that is not RUNNING
    # closes its holding unless this is set (owner decisions 36 and 22).
    deployment_retired: bool = False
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
    converting). Unparseable or nonfinite ages return None so opening
    freshness fails closed; finite negative ages retain timestamp semantics."""
    if bar_ts is None:
        return None
    try:
        now_utc = now_utc or dt.datetime.now(dt.timezone.utc)
        ts = bar_ts
        if hasattr(ts, 'to_pydatetime'):
            ts = ts.to_pydatetime()
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=dt.timezone.utc)
        age = (now_utc - ts).total_seconds()
        return age if math.isfinite(age) else None
    except Exception:
        return None


@dataclass
class BarWork:
    """A new-bar notification for time-exit evaluation."""
    strategy_name: str
    conid: int
    bar_ts: Any
    bars_held: int
    entry_bar_ts: Any = None
    observed_bar_timestamps: Optional[tuple[Any, ...]] = None
    observed_progress: Optional[tuple[str, int]] = None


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

    The decision itself is ``trader.trading.signal_decision.decide``, over
    plain values and under contract; this reads them off the work item. One
    answer is given first: the SELL of a RETIRED deployment that is not
    RUNNING keeps its skip (``signal_decision.retired_deployments_sell``).
    """
    # Every field of the work item is read here, and the bar and the action
    # are formatted, on every call - the inline decision touched none of it
    # once the kill switch had decided. For a SignalWork that cannot be told
    # apart; for an object that is not one, a missing field now raises first.
    action = 'BUY' if work.action == Action.BUY else 'SELL' if work.action == Action.SELL else ''
    if retired_deployments_sell(action, work.state_running, work.deployment_retired, kill_switch, held_qty):
        # Owner decision 22: a retired deployment's SELL keeps today's skip.
        return Directive('skip', RETIRED_SELL_REASON, None)
    kind, reason, quantity = decide(
        action=action,
        auto_execute=work.auto_execute,
        state_running=work.state_running,
        paper_only=work.paper_only,
        signal_quantity=work.quantity,
        pyramid_max_adds=work.pyramid_max_adds,
        bar_size_seconds=work.bar_size_seconds,
        kill_switch=kill_switch,
        paper_trading=paper_trading,
        held_qty=held_qty,
        already_executed_bar=already_executed_bar,
        cooldown_active=cooldown_active,
        bar_age_seconds=bar_age_seconds,
        stale_bar_multiple=stale_bar_multiple,
        live_armed=live_armed,
        held_lots=held_lots,
        bar_label=f'{work.bar_ts}',
        action_label=f'{work.action}',
    )
    return Directive(kind, reason, quantity)


def read_trader_identity(sdk) -> Optional[dict]:
    """What trader_service states about itself, read through the executor's
    own SDK (``MMR.trading_identity``: ``{account, paper_account, mode,
    boot_id}``), or None.

    None is "could not be read", and an open is refused on it: an SDK that
    has no such call, a call that raises, a trader that does not answer. This
    is the production reader and the default of ``AutoExecutor``'s
    ``trader_identity`` - the default IS the check, it does not switch one
    off. It is called on the executor's worker thread, for a BUY that would
    open and for nothing else (owner decision 14a).
    """
    reader = getattr(sdk, 'trading_identity', None)
    if not callable(reader):
        return None
    try:
        return reader()
    except Exception:
        return None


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


def accept_holding_absent(
    seconds_since_opening_fill: Optional[float],
    grace_seconds: float,
) -> bool:
    """May "the broker does not list this instrument" be believed for a
    holding whose opening fill this executor applied itself?

    The broker reports an EXECUTION before it reports the POSITION that
    execution creates. In between, a complete and otherwise correct position
    read does not list the instrument. Found live 2026-12-09 (paper, ASX): 3
    BHP bought, the fill applied, and 0.38 s later the management pass read
    fifteen holdings and no BHP, re-read to be sure, and marked its own new
    holding CLOSED_EXTERNALLY - shares at the broker with no stop and no time
    exit, attribution gone for good, and the next signal bought again.

    ``seconds_since_opening_fill`` is None for a holding with no recorded fill
    time (opened before fill times were recorded, or adopted): there is no fill
    of ours to race with, so the answer is what it always was. Otherwise
    absence is believed only once the fill is at least ``grace_seconds`` old.
    The wait is bounded on purpose - a stale attribution blocks new opens, so
    a holding that really was closed elsewhere must still be retired - and
    anything unreadable closes nothing.
    """
    if seconds_since_opening_fill is None:
        return True
    try:
        age, grace = float(seconds_since_opening_fill), float(grace_seconds)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(age) or not math.isfinite(grace):
        return False
    return age >= grace


@deal.safe
@deal.ensure(lambda _: (_.result is None) == (_.stated_complete is not False
                                              and all(math.isfinite(size) for size in _.rows.values())),
             message='a gap exactly when the read says it is incomplete or a row has no finite size')
def position_read_gap(rows: Dict[int, float], stated_complete: Optional[bool]) -> Optional[str]:
    """Why an ENTRY may not be judged on this position read, or None.

    The executor is long-only: before an entry it reads the account's
    positions and refuses a BUY over a short. That check reads the rows it was
    given. On a read that lists no row for the instrument because it is
    INCOMPLETE, the check passed, and over a short the executor could not see
    the trader placed the BUY as a cover of the size the entry's sizing gave
    (owner decision 59: "Refuse the open (recommended); closes unaffected").

    ``rows`` is conId -> size as read; ``stated_complete`` is what the read
    SAID about itself: True, False, or None for an adapter that states nothing
    (the legacy positions frame, which answers an empty frame for a flat
    account - read as it always was). A size that is not a finite number is a
    row that cannot be judged, whatever the read says of itself. Asked for an
    entry and for nothing else: no close reads it.
    """
    if not all(math.isfinite(size) for size in rows.values()):
        return 'a position row has no size that can be read'
    if stated_complete is False:
        return 'the position read is incomplete'
    return None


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


# What a rule field of an intent's payload can hold: the payload is stored as JSON.
_RuleValue = Union[None, bool, int, float, str, list, dict]


def _reads_as_a_time_without_a_timezone(text: str) -> bool:
    try:
        return dt.time.fromisoformat(text).tzinfo is None
    except ValueError:
        return False


@deal.safe
@deal.ensure(lambda _: _.result[0] is None or _.result[0] == ''
             or _reads_as_a_time_without_a_timezone(_.result[0]),
             message='what is kept is read back as no rule or as a time of day without a timezone')
@deal.ensure(lambda _: _.result[0] is None or (_.result[0] == _.text and _.result[1] is None),
             message='what is kept is the text as given, and it has no reason')
@deal.ensure(lambda _: (_.result[1] is None) == (_.text is None or _.result[0] is not None),
             message='a reason is given exactly when a rule was given and is not kept')
def kept_close_by_time(text: _RuleValue) -> Tuple[Optional[str], Optional[str]]:
    """The ``close_by_time`` to record with a holding, and why it is none when
    the intent carried one that cannot be kept.

    The holding's readers (``open_position``, ``ownership_snapshot``) parse
    the stored text with ``dt.time.fromisoformat`` and ``check_time_exit``
    compares it with a bar's time of day, which has no timezone. A text that
    is no time made the read raise, for every holding; a time that carries a
    timezone made every comparison raise. Empty text is read as no rule and
    is kept as it is.
    """
    if text is None:
        return None, None
    if not isinstance(text, str):
        return None, 'is not a time of day'
    if text == '':
        return '', None
    try:
        parsed = dt.time.fromisoformat(text)
    except ValueError:
        return None, 'is not a time of day'
    if parsed.tzinfo is not None:
        return None, 'carries a timezone'
    return text, None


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
# The environment switches in front of every unattended opening. Module-level
# and pure - they take the raw value, '' when the variable is unset - so the
# mutation run measures them (it does not mutate a ``@property``, which is
# what they were until 2026-12-10) and a test can read them as tables.
# ---------------------------------------------------------------------------

def kill_switch_enabled(raw: str) -> bool:
    """Is the operator's stop button ON? ``MMR_AUTO_EXECUTE_DISABLED``.

    ON for ANY value other than '', '0', 'false' and 'False' - loose on
    purpose: a stop button typed as ``=true``, ``=yes`` or with a stray space
    has still stopped the book."""
    return raw not in ('', '0', 'false', 'False')


def live_arm_enabled(raw: str) -> bool:
    """Is LIVE auto-execution armed? ``MMR_AUTO_EXECUTE_LIVE``.

    STRICT '1' - unlike the kill switch's loose parsing, arming real money
    must not happen via 'true' / 'yes' / a typo (mirrors sibling-project's
    double-arm)."""
    return raw == '1'


def parse_stale_bar_multiple(raw: str) -> float:
    """Bar-age multiple beyond which a BUY is refused (opens only).
    ``MMR_STALE_BAR_MULTIPLE``; invalid, nonfinite or nonpositive values fall
    back to 3."""
    try:
        value = float(raw or 3.0)
    except ValueError:
        return 3.0
    return value if math.isfinite(value) and value > 0 else 3.0


def _shown(value: Any) -> str:
    """A value a strategy (or an exception) supplied, for a log line and the
    decision log: escaped - no line break, no control or non-ASCII character
    reaches the text - and cut to 200 characters."""
    try:
        text = ascii(value)
    except Exception:
        text = f'<{type(value).__name__}, which cannot be shown>'
    return text[:200]


def unrecorded_entry_reason(work: SignalWork, exc: BaseException) -> str:
    """Why a BUY that an exception dropped before its record existed was not
    sent: the exception and, where an exit rule value cannot be written into
    an entry's record, the field and the value (BUG-318).

    The two exit rule fields are asked exactly what ``_execute_open`` and the
    intent journal ask of them (``isoformat()`` of a close-by time that is
    set; JSON for the holding period), so a field is named when it could not
    have been recorded, whichever exception came first.
    """
    at_fault = []
    try:
        if work.close_by_time:
            work.close_by_time.isoformat()
    except Exception:
        at_fault.append(('close_by_time', work.close_by_time))
    try:
        json.dumps(work.max_hold_bars)
    except Exception:
        at_fault.append(('max_hold_bars', work.max_hold_bars))
    reason = (f'entry failed before its record existed, no order was sent for it: '
              f'{type(exc).__name__}: {_shown(str(exc))}')
    for name, value in at_fault:
        reason += f"; {name}={_shown(value)} cannot be written into an entry's record"
    return reason


# ---------------------------------------------------------------------------
# Persistent state — position attribution + per-bar execution dedup.
# ---------------------------------------------------------------------------

class AutoExecState:
    """DuckDB-backed state. Lives in the trading DB next to the event and
    proposal stores; all access via the locked short-lived-connection API."""

    def __init__(self, duckdb_path: str):
        self.db = DuckDBConnection(duckdb_path)
        # OPEN intents whose exit rule could not be kept and has been said so:
        # apply_fill runs again for every later fill of the same order.
        self._unkept_rule_reported: set[str] = set()
        self._pass_reads: Optional[tuple[int, dict]] = None     # (thread, answers), inside one_pass
        self._writes = 0
        self._ensure_tables()

    # -- one read per management pass ------------------------------------------
    #
    # A pass asks for the same rows again and again: about eleven times for
    # each holding, every second, and the file is closed to every other
    # process while it is open here - the risk gate gives up on its order
    # history after 2 s and refuses the opening. Inside ``one_pass`` the
    # thread that entered it reads each of them once. These tables have one
    # writer, this object, and whatever it writes drops the answers kept: an
    # answer is never older than the last write (STRAT-2, review of 2026-12-22).

    @contextlib.contextmanager
    def one_pass(self):
        if self._pass_reads is not None:
            yield
            return
        self._pass_reads = (threading.get_ident(), {})
        try:
            yield
        finally:
            self._pass_reads = None

    def _in_pass(self) -> bool:
        reads = self._pass_reads
        return reads is not None and reads[0] == threading.get_ident()

    def _once(self, what: str, read: Callable[[], Any]) -> Any:
        """``read()``, or what it answered earlier in this pass."""
        reads = self._pass_reads
        if reads is None or reads[0] != threading.get_ident():
            return read()
        answers = reads[1]
        if what not in answers:
            writes, answer = self._writes, read()
            if writes != self._writes:
                return answer
            answers[what] = answer
        return answers[what]

    def _write(self, run: Callable[..., Any], *args, **kwargs) -> Any:
        """Every write to these tables: what a pass has read is dropped,
        whether the write succeeded or not."""
        try:
            return run(*args, **kwargs)
        finally:
            self._writes += 1
            reads = self._pass_reads
            if reads is not None:
                reads[1].clear()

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
            # Existing logs have no provable intent identity. Keep them
            # unkeyed; never infer an order from display text or a bar.
            conn.execute("ALTER TABLE auto_exec_bar_log ADD COLUMN IF NOT EXISTS intent_id VARCHAR")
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
            # A bar label can be reused and changes on pyramid adds. These
            # nullable fields identify the actual owned holding instead;
            # migrated rows intentionally have no invented creation proof.
            conn.execute("ALTER TABLE auto_exec_positions ADD COLUMN IF NOT EXISTS ownership_epoch VARCHAR")
            conn.execute("ALTER TABLE auto_exec_positions ADD COLUMN IF NOT EXISTS ownership_started_at DOUBLE")
            # The interval and session a holding's time exits are evaluated on,
            # for a holding whose OPEN intent does not record them (adopted, or
            # older than recorded policies). Written once, while its strategy
            # is loaded (record_exit_policy); NULL = nothing recorded here.
            conn.execute("ALTER TABLE auto_exec_positions ADD COLUMN IF NOT EXISTS exit_bar_size_seconds DOUBLE")
            conn.execute("ALTER TABLE auto_exec_positions ADD COLUMN IF NOT EXISTS exit_session_tz VARCHAR")
            conn.execute("CREATE TABLE IF NOT EXISTS auto_exec_fill_progress "
                         "(intent_id VARCHAR PRIMARY KEY, quantity DOUBLE NOT NULL)")
            # Cost follows the exact inventory deltas and holding lifetime.
            # NULL is unknown price evidence, never zero-cost inventory. Old
            # holdings have no invented history when this table is introduced.
            conn.execute("CREATE TABLE IF NOT EXISTS auto_exec_cost_events ("
                         "sequence BIGINT PRIMARY KEY, ownership_epoch VARCHAR NOT NULL, "
                         "intent_id VARCHAR NOT NULL, start_quantity DOUBLE NOT NULL, "
                         "end_quantity DOUBLE NOT NULL, attributed_delta DOUBLE NOT NULL, "
                         "cumulative_quote_notional DOUBLE, price_conflict BOOLEAN NOT NULL, "
                         "UNIQUE(intent_id, end_quantity))")
            conn.execute('CREATE INDEX IF NOT EXISTS auto_exec_cost_epoch '
                         'ON auto_exec_cost_events(ownership_epoch)')
            # The account these holdings were written under (owner decision 2,
            # BUG-63): at most one row. In the file, so a backup carries it.
            conn.execute('CREATE TABLE IF NOT EXISTS auto_exec_account '
                         '(account VARCHAR NOT NULL, bound_at TIMESTAMP NOT NULL, how VARCHAR NOT NULL)')
        self.db.execute_atomic(_create)

    # -- the account these holdings were written under -------------------------

    def account_marker(self) -> Optional[str]:
        """The account the holdings in this database belong to; None when it does not say."""
        row = self.db.execute('SELECT account FROM auto_exec_account LIMIT 1', fetch='one')
        return str(row[0]) if row else None

    def bind_account(self, account: str, how: str) -> None:
        """Record ``account`` as the one these holdings belong to (at most one row)."""
        def _bind(conn):
            conn.execute('DELETE FROM auto_exec_account')
            conn.execute('INSERT INTO auto_exec_account VALUES (?, ?, ?)',
                         [str(account), dt.datetime.now(), str(how)])
        self._write(self.db.execute_atomic, _bind)

    def outstanding(self) -> list[dict]:
        """The OPEN holdings, each with the ids of the intents whose fills opened it.

        ``opened_by`` is read from the holding's cost history (the intents
        that ADDED to this ownership epoch); a holding with no epoch, or one
        an operator attested, has none the trader's journal knows.
        """
        def _read(conn):
            rows = conn.execute(
                "SELECT strategy, conid, quantity, ownership_epoch FROM auto_exec_positions "
                "WHERE status='OPEN'").fetchall()
            holdings = []
            for strategy, conid, quantity, epoch in rows:
                opened_by = [] if epoch is None else [row[0] for row in conn.execute(
                    'SELECT DISTINCT intent_id FROM auto_exec_cost_events '
                    'WHERE ownership_epoch=? AND attributed_delta > 0', [epoch]).fetchall()]
                holdings.append(dict(strategy=strategy, conid=int(conid), quantity=float(quantity),
                                     opened_by=opened_by))
            return holdings
        return self.db.execute_atomic(_read)

    # -- dedup ---------------------------------------------------------------

    def executed_for_bar(self, strategy: str, conid: int, bar_ts) -> bool:
        row = self.db.execute(
            "SELECT 1 FROM auto_exec_bar_log WHERE strategy=? AND conid=? AND bar_ts=? "
            "AND decision IN ('open','close') LIMIT 1",
            [strategy, conid, _naive(bar_ts)], fetch='one')
        return row is not None

    def log_decision(self, strategy: str, conid: int, bar_ts, action: str,
                     decision: str, reason: str, *, intent_id: Optional[str] = None):
        self._write(
            self.db.execute,
            "INSERT INTO auto_exec_bar_log "
            "(strategy, conid, bar_ts, action, decision, reason, created, intent_id) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [strategy, conid, _naive(bar_ts), action, decision, reason,
             dt.datetime.now(), intent_id])

    def count_opens_since(self, strategy: str, since: dt.datetime, *,
                          submitted_intent_ids: Optional[set[str]] = None) -> int:
        """Count distinct opening attempts across durable logs and intents.

        A delayed acknowledgement can leave only its log inside the window;
        a lost reply can leave only a submitted intent. Their union counts
        both without charging one acknowledged order twice. Repeated logs
        for the same intent also count once. Legacy logs have no exact ID:
        retain each as a separate count until it expires, even if that can
        temporarily overcount an overlapping legacy intent. Never guess the
        identity from a reason string, symbol or bar timestamp.
        """
        rows = self.db.execute(
            "SELECT intent_id, COUNT(*) FROM auto_exec_bar_log "
            "WHERE strategy=? AND decision='open' AND created >= ? "
            "GROUP BY intent_id",
            [strategy, since], fetch='all')
        identified = set(submitted_intent_ids or ())
        legacy_count = 0
        for intent_id, count in rows:
            if intent_id is None:
                legacy_count += int(count)
            else:
                identified.add(intent_id)
        return legacy_count + len(identified)

    # -- position attribution --------------------------------------------------

    def open_position(self, strategy: str, conid: int) -> Optional[dict]:
        if not self._in_pass():
            return self.db.execute_atomic(
                lambda conn: next((self._holding(conn, row) for row in self._open_rows(
                    conn, ' AND strategy=? AND conid=? LIMIT 1', [strategy, conid])), None))
        found = self._once('holdings', self._every_open_position).get((strategy, int(conid)))
        if isinstance(found, Exception):
            raise found
        return None if found is None else dict(found)

    def _every_open_position(self) -> dict:
        """Every OPEN holding as ``open_position`` answers it, by (strategy,
        conid). A row that cannot be read is kept as its error, for whoever
        asks for that holding: it is not the others' failure."""
        def _read(conn):
            holdings: dict = {}
            for row in self._open_rows(conn):
                key = (row[9], int(row[10]))
                if key in holdings:
                    continue
                try:
                    holdings[key] = self._holding(conn, row)
                except Exception as exc:
                    holdings[key] = exc
            return holdings
        return self.db.execute_atomic(_read)

    @staticmethod
    def _open_rows(conn, which: str = '', params=()) -> list:
        return conn.execute(
            "SELECT quantity, entry_bar_ts, close_by_time, max_hold_bars, proposal_id, "
            "protective_order_id, lots, ownership_epoch, ownership_started_at, strategy, conid "
            f"FROM auto_exec_positions WHERE status='OPEN'{which}", list(params)).fetchall()

    @classmethod
    def _holding(cls, conn, row) -> dict:
        average, reason = cls._owned_average_cost(conn, row[7], float(row[0]))
        return {
            'quantity': row[0],
            'entry_bar_ts': row[1],
            'close_by_time': dt.time.fromisoformat(row[2]) if row[2] else None,
            'max_hold_bars': row[3],
            'proposal_id': row[4],
            'protective_order_id': row[5],
            'lots': int(row[6]) if row[6] else 1,  # pre-migration rows = 1 lot
            'ownership_epoch': row[7],
            'ownership_started_at': row[8],
            'avg_cost': average,
            'cost_evaluable': average is not None,
            'cost_unavailable_reason': reason,
        }

    @staticmethod
    def _owned_average_cost(conn, epoch, expected_quantity):
        """Replay this holding's weighted cost, retaining unpriced intervals.

        Reductions remove proportional cost. A later proven endpoint can
        therefore recover an earlier interval even after reductions. An
        unknown intermediate endpoint cannot be distributed across different
        fills by guessing a uniform price.
        """
        rows = conn.execute(
            'SELECT e.start_quantity, e.attributed_delta, e.cumulative_quote_notional, '
            'e.price_conflict, p.cumulative_quote_notional, p.price_conflict '
            'FROM auto_exec_cost_events e LEFT JOIN auto_exec_cost_events p '
            'ON p.intent_id=e.intent_id AND p.end_quantity=e.start_quantity '
            'AND p.attributed_delta>0 WHERE e.ownership_epoch=? ORDER BY e.sequence',
            [epoch]).fetchall()
        quantity, notional, evaluable = 0.0, 0.0, True
        for start, delta, end_notional, conflict, previous_notional, previous_conflict in rows:
            if delta > 0:
                if start == 0:
                    previous_notional, previous_conflict = 0.0, False
                increment = None
                if (not conflict and end_notional is not None
                        and previous_notional is not None and not previous_conflict):
                    increment = end_notional - previous_notional
                    if not math.isfinite(increment) or increment <= 0:
                        increment = None
                quantity += delta
                if increment is None:
                    evaluable = False
                else:
                    notional += increment
            else:
                remaining = quantity + delta
                if quantity <= 0 or remaining < 0:
                    return None, 'owned fills have no complete cost history'
                notional *= remaining / quantity
                quantity = remaining
                if quantity == 0:
                    notional, evaluable = 0.0, True
        if not rows or quantity != expected_quantity:
            return None, 'owned fills have no complete cost history'
        if not evaluable or not math.isfinite(notional) or notional <= 0 or quantity <= 0:
            return None, 'owned fill price is unavailable or contradictory'
        average = notional / quantity
        if not math.isfinite(average) or average <= 0:
            return None, 'owned fill cost is not evaluable'
        return average, None

    @staticmethod
    def _record_cost_evidence(conn, intent_id, cumulative, quote_notional):
        if quote_notional is None:
            return
        row = conn.execute(
            'SELECT cumulative_quote_notional, price_conflict FROM auto_exec_cost_events '
            'WHERE intent_id=? AND end_quantity=? AND attributed_delta>0',
            [intent_id, cumulative]).fetchone()
        if row is None or row[1]:
            return
        if row[0] is None:
            conn.execute('UPDATE auto_exec_cost_events SET cumulative_quote_notional=? '
                         'WHERE intent_id=? AND end_quantity=?',
                         [quote_notional, intent_id, cumulative])
        elif row[0] != quote_notional:
            # Conflicting prices at the same cumulative checkpoint have no
            # revision ordering proof. Do not silently revalue the holding.
            conn.execute('UPDATE auto_exec_cost_events SET price_conflict=TRUE '
                         'WHERE intent_id=? AND end_quantity=?', [intent_id, cumulative])

    def unpriced_open_intents(self, strategy=None, conid=None) -> set[str]:
        """Only a current cumulative endpoint can be recovered by a replay.

        Earlier missing endpoints and migrated holdings remain explicitly
        unknown; a present cumulative average cannot invent their fill split.
        """
        rows = self._once('unpriced', lambda: self.db.execute(
            'SELECT DISTINCT e.intent_id, p.strategy, p.conid FROM auto_exec_cost_events e '
            'JOIN auto_exec_positions p ON p.ownership_epoch=e.ownership_epoch '
            'JOIN auto_exec_fill_progress f ON f.intent_id=e.intent_id '
            "WHERE p.status='OPEN' AND e.attributed_delta>0 "
            'AND e.end_quantity=f.quantity AND e.cumulative_quote_notional IS NULL '
            'AND NOT e.price_conflict', fetch='all'))
        return {row[0] for row in rows if (strategy is None or row[1] == strategy)
                and (conid is None or int(row[2]) == int(conid))}

    def set_protective(self, strategy: str, conid: int, order_id: Optional[int]):
        if self._in_pass():
            holding = self.open_position(strategy, conid)
            if holding is not None and holding['protective_order_id'] == order_id:
                return      # recorded already: asked on every pass, of every holding
        self._write(
            self.db.execute,
            "UPDATE auto_exec_positions SET protective_order_id=?, updated=? "
            "WHERE strategy=? AND conid=? AND status='OPEN'",
            [order_id, dt.datetime.now(), strategy, conid])

    def record_open(self, strategy: str, conid: int, quantity: float, bar_ts,
                    proposal_id: Optional[int],
                    close_by_time: Optional[dt.time], max_hold_bars: Optional[int]):
        self._write(
            self.db.execute,
            "INSERT INTO auto_exec_positions "
            "(strategy, conid, quantity, entry_bar_ts, entry_time, proposal_id, "
            " close_by_time, max_hold_bars, status, closed_reason, close_proposal_id, "
            " updated, lots, ownership_epoch, ownership_started_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'OPEN', NULL, NULL, ?, 1, ?, ?)",
            [strategy, conid, quantity, _naive(bar_ts), dt.datetime.now(), proposal_id,
             close_by_time.isoformat() if close_by_time else None,
             max_hold_bars, dt.datetime.now(), uuid.uuid4().hex, time.time()])

    def adopt_legacy_ownership(self, strategy: str, conid: int, quantity: float,
                               avg_cost: float, attestation: str) -> dict:
        """Assign an ownership epoch and cost basis to a pre-epoch holding.

        Migration deliberately invents neither (see ``_ensure_tables``); this is
        the explicit, operator-attested act the execution contract calls for.
        Without it a holding attributed by the previous build can never be
        closed, emergency-closed or re-protected by the executor. The basis is
        recorded as one priced opening interval so the ordinary cost replay
        values the holding, with the attestation kept as that event's intent
        id: the audit shows the basis was declared, not observed.
        """
        if not math.isfinite(quantity) or quantity <= 0:
            raise ValueError('legacy adoption requires the attributed positive quantity')
        if not math.isfinite(avg_cost) or avg_cost <= 0:
            raise ValueError('legacy adoption requires a finite positive average cost')
        epoch = uuid.uuid4().hex
        started = time.time()

        def _adopt(conn):
            row = conn.execute(
                "SELECT quantity, ownership_epoch FROM auto_exec_positions "
                "WHERE strategy=? AND conid=? AND status='OPEN' LIMIT 1", [strategy, conid]).fetchone()
            if row is None:
                raise ValueError(f'{strategy}/{conid} has no attributed OPEN holding')
            if row[1] is not None:
                raise ValueError(f'{strategy}/{conid} already has ownership epoch {row[1]}')
            if float(row[0]) != quantity:
                raise ValueError(f'attributed quantity is {float(row[0]):g}, not {quantity:g}; '
                                 're-read the holding before attesting')
            conn.execute(
                "UPDATE auto_exec_positions SET ownership_epoch=?, ownership_started_at=?, updated=? "
                "WHERE strategy=? AND conid=? AND status='OPEN'",
                [epoch, started, dt.datetime.now(), strategy, conid])
            sequence = conn.execute(
                'SELECT COALESCE(MAX(sequence), 0) + 1 FROM auto_exec_cost_events').fetchone()[0]
            conn.execute('INSERT INTO auto_exec_cost_events VALUES (?, ?, ?, ?, ?, ?, ?, FALSE)',
                         [sequence, epoch, attestation, 0.0, quantity, quantity, avg_cost * quantity])
            return {'strategy': strategy, 'conid': conid, 'quantity': quantity, 'avg_cost': avg_cost,
                    'ownership_epoch': epoch, 'ownership_started_at': started}
        return self._write(self.db.execute_atomic, _adopt)

    def record_exit_policy(self, strategy: str, conid: int, ownership_epoch: Optional[str],
                           bar_size_seconds: float, session_tz: str) -> bool:
        """Write the interval and session of an OPEN holding's time exits into
        its row, ONCE (owner decision 58). True when this call wrote them.

        Never an overwrite: a row that carries either field is left as it is.
        Never another holding: the row must be the ownership epoch the caller
        saw (a holding closed and opened again since is not that holding).
        """
        seconds, zone = float(bar_size_seconds), str(session_tz or '')
        if not math.isfinite(seconds) or seconds <= 0 or not zone:
            raise ValueError(f'not an exit policy: interval {bar_size_seconds!r}, session {session_tz!r}')

        def _record(conn):
            row = conn.execute(
                "SELECT ownership_epoch, exit_bar_size_seconds, exit_session_tz FROM auto_exec_positions "
                "WHERE strategy=? AND conid=? AND status='OPEN' LIMIT 1", [strategy, conid]).fetchone()
            if row is None or row[0] != ownership_epoch or row[1] is not None or row[2] is not None:
                return False
            conn.execute(
                "UPDATE auto_exec_positions SET exit_bar_size_seconds=?, exit_session_tz=? "
                "WHERE strategy=? AND conid=? AND status='OPEN'", [seconds, zone, strategy, conid])
            return True
        return self._write(self.db.execute_atomic, _record)

    def record_add(self, strategy: str, conid: int, quantity_delta: float, bar_ts,
                   proposal_id: Optional[int],
                   close_by_time: Optional[dt.time], max_hold_bars: Optional[int]):
        """Fold a pyramid add into the open row. Latest-BUY-wins for the
        time-exit rules and entry_bar_ts (bars_held restarts at the add) —
        the same semantics the backtester applies to stacked entries.
        ``proposal_id`` tracks the latest add; per-lot audit detail lives in
        the proposal store and event store."""
        self._write(
            self.db.execute,
            "UPDATE auto_exec_positions SET quantity = quantity + ?, "
            "lots = COALESCE(lots, 1) + 1, entry_bar_ts = ?, proposal_id = ?, "
            "close_by_time = ?, max_hold_bars = ?, updated = ? "
            "WHERE strategy=? AND conid=? AND status='OPEN'",
            [quantity_delta, _naive(bar_ts), proposal_id,
             close_by_time.isoformat() if close_by_time else None,
             max_hold_bars, dt.datetime.now(), strategy, conid])

    def record_close(self, strategy: str, conid: int, status: str, reason: str,
                     close_proposal_id: Optional[int] = None):
        self._write(
            self.db.execute,
            "UPDATE auto_exec_positions SET status=?, closed_reason=?, close_proposal_id=?, updated=? "
            "WHERE strategy=? AND conid=? AND status='OPEN'",
            [status, reason, close_proposal_id, dt.datetime.now(), strategy, conid])

    def all_open(self) -> list:
        rows = self._once('open', lambda: self.db.execute(
            "SELECT strategy, conid, quantity, entry_bar_ts, protective_order_id "
            "FROM auto_exec_positions WHERE status='OPEN'", fetch='all'))
        return list(rows or [])

    def ownership_snapshot(self, intents: list[dict]) -> tuple[list[dict], dict[str, float]]:
        """Read owned inventory and its applied fill progress in one transaction.

        Intent acknowledgments live in a separate journal and may lag an
        inventory commit or describe only part of a broker replay. Emergency
        sizing needs the checkpoints committed with this exact inventory.
        Only intents for owners with an open position need checkpoint reads.
        """
        def _read(conn):
            rows = conn.execute(
                "SELECT strategy, conid, quantity, entry_bar_ts, protective_order_id, "
                "close_by_time, max_hold_bars, proposal_id, ownership_epoch, ownership_started_at, "
                "exit_bar_size_seconds, exit_session_tz "
                "FROM auto_exec_positions WHERE status='OPEN'").fetchall()
            positions = [dict(strategy=row[0], conid=int(row[1]), quantity=float(row[2]),
                              entry_bar_ts=row[3], protective_order_id=row[4],
                              close_by_time=dt.time.fromisoformat(row[5]) if row[5] else None,
                              max_hold_bars=row[6], proposal_id=row[7],
                              ownership_epoch=row[8], ownership_started_at=row[9],
                              bar_size_seconds=row[10], session_tz=row[11]) for row in rows]
            owners = {(row['strategy'], row['conid']) for row in positions}
            ids = [intent['intent_id'] for intent in intents
                   if (intent['strategy'], intent['conid']) in owners]
            checkpoints = {}
            if ids:
                markers = ','.join('?' for _ in ids)
                checkpoints = dict(conn.execute(
                    f'SELECT intent_id, quantity FROM auto_exec_fill_progress WHERE intent_id IN ({markers})',
                    ids).fetchall())
            return positions, checkpoints
        return self.db.execute_atomic(_read)

    def _bigint_or_none(self, value: Any) -> Tuple[Optional[int], Optional[str]]:
        """The ``max_hold_bars`` to record with a holding, and why it is none
        when the intent carried one the BIGINT column cannot take.

        The store's own conversion decides, so that what is kept is exactly
        what binding the value into the column stored before: 2.5 is 2, '5.7'
        is 6, True is 1. It is asked in a statement of its own, never inside
        the transaction that applies the fill - an error there aborts the
        transaction, and the fill with it.

        Only the store refusing THE VALUE means none. An error of the store
        itself (a lock that is not released, an I/O error) propagates and the
        fill is applied on a later pass: read as "cannot be kept", it would
        record a value that stores ('5', 2.5) as none for good.
        """
        if value is None:
            return None, None
        if type(value) is int and -(2 ** 63) <= value < 2 ** 63:
            return value, None
        unstorable = 'is not a whole number of bars the store accepts'
        ask = 'SELECT CAST(? AS BIGINT)'
        try:
            row = self.db.execute(ask, [value], fetch='one')
        except (duckdb.ConversionException, duckdb.OutOfRangeException):
            # The store's conversion and range errors: text that is no number,
            # a list, a mapping, NaN, a number outside 64 bits.
            return None, unstorable
        except duckdb.InvalidInputException:
            # The binder could not hand the Python value to the store at all
            # (an integer beyond 128 bits, text that cannot be encoded, a
            # nested list of mixed types). The exception type alone does not
            # say that the VALUE was at fault, so the same question is asked
            # with a value that stores: an answer means it was the value; an
            # error means the store cannot be asked now, and propagates.
            self.db.execute(ask, [1], fetch='one')
            return None, unstorable
        return (None if row is None or row[0] is None else int(row[0])), None

    def _say_rule_not_kept(self, intent: dict, dropped: list) -> None:
        """One ERROR per intent whose holding was recorded without a rule field."""
        if not dropped or intent['intent_id'] in self._unkept_rule_reported:
            return
        self._unkept_rule_reported.add(intent['intent_id'])
        logging.error(
            'auto-executor: %s conId %s intent %s: %s; the holding is recorded WITHOUT that time exit; '
            "its stop, the strategy's SELL and `mmr close` remain",
            intent['strategy'], intent['conid'], intent['intent_id'],
            ' and '.join(f'{name}={repr(value)[:200]} {why}' for name, value, why in dropped))

    def apply_fill(self, intent: dict, cumulative: float, *, cumulative_quote_notional=None):
        """Atomically apply only the unseen execution delta to owned inventory.

        The checkpoint and position update share a transaction. A crash before
        or after it can replay the same broker observation without duplicating
        attribution; requested quantity never enters this calculation.

        An OPEN's fill is applied whatever exit rule its intent carries: a
        rule field that cannot be kept is recorded as none, with one ERROR.
        """
        payload = intent['payload']
        try:
            quote_notional = (None if cumulative_quote_notional is None
                              else float(cumulative_quote_notional))
        except (TypeError, ValueError, OverflowError):
            quote_notional = None
        if quote_notional is not None and (not math.isfinite(quote_notional) or quote_notional <= 0):
            quote_notional = None
        reducing = intent['kind'] != 'OPEN'
        if reducing and (payload.get('attribution_unresolved')
                         or payload.get('ownership_epoch') is None):
            return 0.0  # do not consume evidence until its ownership is proven
        if reducing and not cumulative > 0:
            return 0.0  # a working stop, on every pass: nothing executed, nothing to apply or to price
        strategy, conid = intent['strategy'], intent['conid']
        close_by, hold, dropped = None, None, []
        if intent['kind'] == 'OPEN':
            # Decided before the transaction and never inside it: a value the
            # store refuses there aborts the transaction, and the broker then
            # holds shares that no holding records.
            close_by, why = kept_close_by_time(payload.get('close_by_time'))
            if why:
                dropped.append(('close_by_time', payload.get('close_by_time'), why))
            hold, why = self._bigint_or_none(payload.get('max_hold_bars'))
            if why:
                dropped.append(('max_hold_bars', payload.get('max_hold_bars'), why))
        def _apply(conn):
            checkpoint = conn.execute(
                'SELECT quantity FROM auto_exec_fill_progress WHERE intent_id=?',
                [intent['intent_id']]).fetchone()
            applied = float(checkpoint[0]) if checkpoint else 0.0
            delta = max(0.0, cumulative - applied)
            if delta <= 0:
                if not reducing and cumulative == applied:
                    self._record_cost_evidence(conn, intent['intent_id'], cumulative, quote_notional)
                return 0.0
            position = conn.execute(
                "SELECT quantity, ownership_epoch FROM auto_exec_positions "
                "WHERE strategy=? AND conid=? AND status='OPEN' LIMIT 1",
                [strategy, conid]).fetchone()
            now = dt.datetime.now()
            cost_epoch, cost_delta = None, 0.0
            if intent['kind'] == 'OPEN':
                bar = _naive(dt.datetime.fromisoformat(payload['bar_ts']))
                if position is None:
                    cost_epoch = uuid.uuid4().hex
                    conn.execute(
                        "INSERT INTO auto_exec_positions "
                        "(strategy,conid,quantity,entry_bar_ts,entry_time,proposal_id,close_by_time,"
                        "max_hold_bars,status,updated,lots,ownership_epoch,ownership_started_at) "
                        "VALUES (?,?,?,?,?,?,?,?,'OPEN',?,1,?,?)",
                        [strategy, conid, delta, bar, now, payload.get('proposal_id'),
                         close_by, hold, now,
                         cost_epoch, payload.get('intent_created_at')])
                else:
                    cost_epoch = position[1]
                    conn.execute(
                        "UPDATE auto_exec_positions SET quantity=quantity+?, "
                        "lots=COALESCE(lots,1)+?, entry_bar_ts=?, proposal_id=?, close_by_time=?, max_hold_bars=?, updated=? "
                        "WHERE strategy=? AND conid=? AND status='OPEN'",
                        [delta, 1 if applied == 0 else 0, bar, payload.get('proposal_id'),
                         close_by, hold, now, strategy, conid])
                cost_delta = delta
            elif position is not None and (not reducing or (
                    payload.get('ownership_epoch') is not None
                    and payload['ownership_epoch'] == position[1])):
                remaining = max(0.0, float(position[0]) - delta)
                cost_epoch = position[1]
                cost_delta = remaining - float(position[0])
                conn.execute(
                    "UPDATE auto_exec_positions SET quantity=?, status=?, closed_reason=?, close_proposal_id=?, updated=? "
                    "WHERE strategy=? AND conid=? AND status='OPEN'",
                    [remaining, 'CLOSED' if remaining == 0 else 'OPEN',
                     payload.get('reason', 'broker execution'), payload.get('proposal_id'), now, strategy, conid])
            if cost_epoch is not None and cost_delta:
                sequence = conn.execute(
                    'SELECT COALESCE(MAX(sequence), 0) + 1 FROM auto_exec_cost_events').fetchone()[0]
                conn.execute('INSERT INTO auto_exec_cost_events VALUES (?, ?, ?, ?, ?, ?, ?, FALSE)',
                             [sequence, cost_epoch, intent['intent_id'], applied, cumulative,
                              cost_delta, quote_notional if not reducing else None])
            conn.execute('INSERT INTO auto_exec_fill_progress VALUES (?, ?) '
                         'ON CONFLICT(intent_id) DO UPDATE SET quantity=excluded.quantity',
                         [intent['intent_id'], cumulative])
            if reducing and (position is None or
                    payload.get('ownership_epoch') is None or payload['ownership_epoch'] != position[1]):
                return 0.0  # this receipt belongs to an older holding, not the current row
            return delta
        applied_delta = self._write(self.db.execute_atomic, _apply)
        if applied_delta:
            self._say_rule_not_kept(intent, dropped)
        return applied_delta


def _multiplier_other_than_one(raw: Any) -> Optional[str]:
    """What a contract's ``multiplier`` field states when that is not 1; else None.

    A stock states none: IB leaves the field empty ('' - None reads the same).
    '1', '1.0' and 1 are the number one. Everything else is returned as the
    text that was stated - '100', '50', and also a value that is not a number
    at all, zero, a negative or NaN: a multiplier that is stated and cannot be
    read as one is not one.
    """
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    try:
        if float(text) == 1.0:
            return None
    except ValueError:
        pass
    return text


def _naive(ts):
    """Store UTC instants in DuckDB TIMESTAMP; naive feed times are UTC."""
    if ts is None:
        return None
    if hasattr(ts, 'tzinfo') and ts.tzinfo is not None:
        return ts.astimezone(dt.timezone.utc).replace(tzinfo=None)
    return ts


class _FilledCells:
    """The ``filled`` cell of each broker row matched to one intent.

    How many rows matched is known without reading a cell, and a cell is read
    when it is iterated. The emergency sizing asks in that order - is there a
    row, is its identity unambiguous, and only then what it filled - so a row
    with no ``filled`` cell fails at the point the inline loop failed on it.
    """
    __slots__ = ('_rows',)

    def __init__(self, rows):
        self._rows = rows

    def __len__(self):
        return len(self._rows)

    def __iter__(self):
        return (row['filled'] for row in self._rows)


# ---------------------------------------------------------------------------
# The executor.
# ---------------------------------------------------------------------------

def _reading_each_table_once(method):
    """The method, inside ``AutoExecState.one_pass``."""
    @functools.wraps(method)
    def in_one_pass(self, *args, **kwargs):
        with self.state.one_pass():
            return method(self, *args, **kwargs)
    return in_one_pass


class AutoExecutor:
    KILL_SWITCH_ENV = 'MMR_AUTO_EXECUTE_DISABLED'
    LIVE_ARM_ENV = 'MMR_AUTO_EXECUTE_LIVE'

    # What the trader last stated, as _opening_rules saw it: None before the
    # first read. Only what is SAID about a change depends on it - every open
    # reads the trader again and is decided on that answer.
    _trader_identity_seen: Optional[tuple] = None

    def __init__(
        self,
        duckdb_path: str,
        paper_trading: bool,
        event_store: Optional[EventStore] = None,
        cooldown_seconds: float = 300.0,
        sdk_factory=None,
        authority_check=None,
        trader_identity=read_trader_identity,
    ):
        self.paper_trading = paper_trading
        # Handed this executor's SDK; answers what the trader states about its
        # account and mode, or None. Read per OPEN (see _opening_rules).
        self._trader_identity = trader_identity
        self.cooldown_seconds = cooldown_seconds
        self.event_store = event_store
        self._duckdb_path = duckdb_path
        self.state = AutoExecState(duckdb_path)
        self.intents = IntentStore(duckdb_path)
        # The account the intents in the sidecar were written under (the
        # holdings' marker is AutoExecState's): see _note_trader_account.
        self.account_record = AccountRecord(self.intents.journal)
        self.authority_check = authority_check
        # No submission started by an EARLIER process can still be in flight;
        # an OPEN intent older than this instant with no broker evidence is a
        # candidate for the never-submitted proof (see _resolve_unsubmitted_open).
        self._started_at = time.time()
        self._management_queued = False
        self._snapshot_cache = None
        # Process-local bookkeeping. None of it is a safety input: losing it
        # on restart only means every intent is due for reconciliation again.
        self._reconcile_schedule: dict[str, dict] = {}   # intent_id -> due/step/fingerprint
        self._deferred_warned: dict[str, str] = {}       # intent_id -> last DEFERRED reason logged
        self._unresolved_open_warned: set[str] = set()   # OPEN intents already explained once
        self._env_warned: set = set()                    # keys of notices already emitted once
        self._proposal_store = None                      # lazily opened; same DuckDB as the SDK
        self._emergency_exits: dict[tuple[str, int], dict] = {}
        self._exit_overflow: dict[tuple[str, int], SignalWork] = {}
        self._bar_overflow: dict[tuple[str, int], BarWork] = {}
        # sdk_factory is injectable for tests; production default builds the
        # real SDK lazily ON THE WORKER THREAD (MMR.connect() calls
        # asyncio.run, which would blow up on the runtime's event loop).
        self._sdk_factory = sdk_factory or self._default_sdk_factory
        self._sdk = None
        self._queue = ExecutionWorkQueue()
        self._last_exec: Dict[Tuple[str, int], float] = {}
        # (strategy, conid) -> the reason its stale-bar gate is inert.
        # Deduped so a persistent condition logs once, not once per bar.
        self._stale_gate_warned: Dict[Tuple[str, int], str] = {}
        self._ownership_warnings: set[
            tuple[str, int, str] | tuple[str] | tuple[str, str, int, Optional[str]]
        ] = set()
        # Loop-side read model: (strategy, conid) -> entry_bar_ts for open
        # auto positions, so the dispatch loop can compute bars_held from the
        # frame without queue round-trips. Guarded by _view_lock.
        self._open_view: Dict[Tuple[str, int], Any] = {}
        self._managed_view: list[dict] = []
        # Exact committed OPEN identities awaiting view publication. This
        # records authority membership only; quantities still use the atomic
        # owned-inventory/checkpoint snapshot.
        self._unpublished_open_fills: set[str] = set()
        self._status_view: dict = {}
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
        if self._started:
            return
        with self._view_lock:
            if not self._started and not self._queue.closed:
                self._worker.start()
                self._started = True

    def stop(self):
        # Overflow work and the management request that drains it have to
        # land together, on the same side of shutdown.
        with self._view_lock:
            self._queue.close()

    def wait_stopped(self, timeout: float) -> bool:
        """Called after stop(), off the event loop, before reusing the journal."""
        if not self._started:
            return True
        self._worker.join(timeout)
        return not self._worker.is_alive()

    @staticmethod
    def _default_sdk_factory():
        from trader.sdk import MMR
        return MMR().connect()

    def _get_sdk(self):
        frozen = self._account_frozen()
        if frozen is not None:
            # Whatever a path catches, nothing is read or sent through the SDK
            # while the holdings belong to another account.
            raise ExecutorAccountMismatch(frozen['sentence'])
        if self._sdk is None:
            self._sdk = self._sdk_factory()
        return self._sdk

    # -- whose holdings these are (owner decision 2, BUG-63) --------------------

    # A frozen executor asks the trader again this often (to see it return to
    # the holdings' account), and says whose holdings they are this often.
    ACCOUNT_RECHECK_SECONDS = 30.0
    ACCOUNT_SAY_SECONDS = 1800.0

    def _account_frozen(self) -> Optional[dict]:
        """The latch: None, or what is known about the holdings' account while
        the trader states another. Readable from any thread."""
        gate = self.__dict__.get('_account_gate')
        return gate.get('frozen') if gate else None

    def _something_outstanding(self) -> bool:
        """An OPEN holding or an unfinished intent, by what this process last
        saw of its stores - no I/O, so it cannot fail with them."""
        try:
            with self._view_lock:
                if self._open_view:
                    return True
            return bool(self.intents.cached(active=True))
        except Exception:
            return False

    def _snapshot_read(self, method, **scope):
        """The ONE place the trader's execution snapshot is read. The account
        it states is compared with the stores' before anything is done with
        the answer (``_note_trader_account``)."""
        result = method(**scope)
        if isinstance(result, dict):
            self._note_trader_account(result.get('account'))
        return result

    def _account_facts(self) -> tuple:
        """(markers, outstanding, opened_under, items) of the two stores -
        the holdings in DuckDB and the intents in the sidecar. A store that
        cannot be read has the marker UNREADABLE; this never raises."""
        unreadable = executor_account.UNREADABLE
        try:
            marker = self.state.account_marker()
            holdings = self.state.outstanding()
        except Exception:
            marker, holdings = unreadable, []
        try:
            journal_marker = self.account_record.account_marker()
            unfinished = self.intents.all(active=True)
        except Exception:
            journal_marker, unfinished = unreadable, []
        opened_holdings = opened_intents = None
        items = ([f"{row['strategy']}/{row['conid']} {row['quantity']:g}" for row in holdings]
                 + [f"{row['kind']} intent {row['intent_id']} of {row['strategy']}/{row['conid']} ({row['status']})"
                    for row in unfinished])
        try:
            if marker is None and holdings:
                named = self.account_record.opened_under([oid for row in holdings for oid in row['opened_by']])
                if all(row['opened_by'] and all(oid in named for oid in row['opened_by']) for row in holdings):
                    opened_holdings = frozenset(named[oid] for row in holdings for oid in row['opened_by'])
            if journal_marker is None and unfinished:
                keys = [[row['intent_id'], row['payload'].get('broker_intent_id')] for row in unfinished]
                named = self.account_record.opened_under([key for pair in keys for key in pair])
                accounts = [next((named[key] for key in pair if key in named), None) for pair in keys]
                if all(account is not None for account in accounts):
                    opened_intents = frozenset(accounts)
        except Exception:
            journal_marker = unreadable
        return ((marker, journal_marker), (bool(holdings), bool(unfinished)),
                (opened_holdings, opened_intents), items)

    def _note_trader_account(self, stated) -> None:
        """Compare the account a snapshot states with the one the executor's
        stores were written under; bind, re-bind, or latch and raise.

        The verdict is kept per stated account: it is formed again only when
        the trader states another account (or while the executor is frozen,
        on each of its re-reads). It never raises a storage error - a store
        that cannot be read decides nothing, and the pass goes on as it did
        before markers existed.
        """
        gate = self._volatile('_account_gate', dict)
        gate['compared'] = gate.get('compared', 0) + 1
        if not executor_account.readable_account(stated):
            return
        frozen = gate.get('frozen')
        if frozen is None and gate.get('judged') == stated:
            return
        markers, outstanding, opened_under, items = self._account_facts()
        verdict = executor_account.account_verdict(stated, markers, outstanding, opened_under)
        if verdict == executor_account.UNREAD:
            if frozen is not None and not self._account_latch_ends(gate, frozen, stated):
                raise ExecutorAccountMismatch(frozen['sentence'])
            return
        # What the trader's journal names for the unmarked stores' outstanding
        # state, taken TOGETHER: one account for all of it, or nobody's.
        record = executor_account.journal_record(markers, outstanding, opened_under)
        owners = [executor_account.store_account(marker, held, record)
                  for marker, held in zip(markers, outstanding)]
        if verdict == executor_account.MISMATCH:
            other = next((owner for owner, held in zip(owners, outstanding)
                          if held and owner is not None and owner != stated), 'another account')
            try:
                # Bound from the trader's own record (never by guess): the
                # account the journal names for everything outstanding. Never
                # when that would leave the two stores naming different
                # accounts - such stores are frozen on both, with no release.
                if len({owner for owner in owners if owner is not None}) == 1:
                    for store, marker, owner in zip((self.state, self.account_record), markers, owners):
                        if marker is None and owner is not None:
                            store.bind_account(owner, 'journal')
            except Exception:
                logging.debug('auto-executor: the account marker could not be written', exc_info=True)
            sentence = (
                f"the executor's holdings and intents in this database were written under account {other} and "
                f'the trader is on account {stated}: the executor acts on none of them (no opens, no strategy '
                f'or time exits, no stop placed, repaired or cancelled, nothing retired) and leaves the orders '
                f'working at the broker alone. Outstanding: {"; ".join(items) or "nothing listed"}. It resumes '
                f'when the trader is on {other} again; `mmr close` acts on the positions of {stated}')
            first = frozen is None or (frozen['marker'], frozen['stated']) != (other, stated)
            gate.update(judged=stated, state='frozen', marker=other, stated=stated, asked_at=time.time(), frozen=dict(
                marker=other, stated=stated, holdings=list(items), sentence=sentence,
                # every account the outstanding state was found to belong to (see _account_latch_ends)
                owners=sorted({owner for owner, held in zip(owners, outstanding) if held and owner is not None}),
                said_at=None if first else frozen['said_at']))
            self._say_account_frozen()
            raise ExecutorAccountMismatch(sentence)
        state = 'bound'
        if verdict == executor_account.UNBOUND:
            state = 'unbound'
            if not gate.get('unbound_said'):
                gate['unbound_said'] = True
                logging.warning(
                    'auto-executor: these holdings and intents carry no account marker and the trader\'s order '
                    'journal does not name ONE account for all of them, so none is recorded and the executor '
                    'acts on them as it did before markers existed (the trader is on %s): %s',
                    stated, '; '.join(items))
        elif verdict in (executor_account.BIND, executor_account.REBIND):
            try:
                if verdict == executor_account.REBIND:
                    # Only the JOURNAL's own old account left records to settle: a journal
                    # already marked with the stated account keeps its settling window.
                    settled = 0
                    for intent in (self.intents.all() if markers[1] not in (None, stated) else ()):
                        if intent['status'] == 'CANCELLED' and not intent['payload'].get('reconciled_terminal'):
                            self.intents.update(intent, reconciled_terminal=True)
                            settled += 1
                    logging.warning(
                        'auto-executor: the executor\'s stores were written under account %s and hold nothing '
                        'outstanding; they are re-bound to %s, the account the trader is on (%d cancelled '
                        'intent(s) of the old account marked settled)',
                        ', '.join(sorted({m for m in markers if m and m != stated})), stated, settled)
                how = 'rebind' if verdict == executor_account.REBIND else 'bind'
                for store, marker in zip((self.state, self.account_record), markers):
                    if marker != stated:
                        store.bind_account(stated, how)
            except Exception:
                # Not written: nothing is decided, and it is asked again at the next read.
                logging.debug('auto-executor: the account marker could not be written', exc_info=True)
                if frozen is not None and not self._account_latch_ends(gate, frozen, stated):
                    raise ExecutorAccountMismatch(frozen['sentence'])
                return
        gate.update(judged=stated, state=state, marker=stated if state == 'bound' else None, stated=stated,
                    frozen=None)
        if frozen is not None:
            logging.warning('auto-executor: the trader is on account %s again (or nothing of account %s is '
                            'outstanding any more): the executor manages its holdings again',
                            stated, frozen['marker'])
            self._snapshot_cache = None
            self._reconciled = False

    def _account_latch_ends(self, gate: dict, frozen: dict, stated: str) -> bool:
        """The trader states the holdings' own account again while a store
        cannot be read or written: does the latch end? It does when that
        account is the ONLY one the outstanding state was found to belong to.

        Nothing is written while the executor is frozen, so what was read of
        the stores when it froze still stands, and a store that fails now
        cannot change whose the holdings are. Kept latched, a SELL on the
        holdings' own account was refused and dropped for as long as the
        journal was locked - the pass in which the tree before sent it
        through the journal-independent path. Nothing is recorded as judged:
        the stores are compared again at the next read that can.
        """
        if frozen.get('owners') != [stated]:
            return False
        gate.update(judged=None, state='unread', marker=None, stated=stated, frozen=None)
        logging.warning('auto-executor: the trader is on account %s again, the account the outstanding holdings '
                        'and intents were written under: the executor manages them again (a store could not be '
                        'read or written at this pass; the accounts are compared again when it can)', stated)
        self._snapshot_cache = None
        self._reconciled = False
        return True

    def _say_account_frozen(self) -> None:
        """One ERROR at detection and every ACCOUNT_SAY_SECONDS while it lasts."""
        frozen = self._account_frozen()
        if frozen is None:
            return
        now = time.time()
        if frozen.get('said_at') is not None and now - frozen['said_at'] < self.ACCOUNT_SAY_SECONDS:
            return
        frozen['said_at'] = now
        logging.error('auto-executor: NOT STARTED - %s', frozen['sentence'])

    def _account_refusal(self) -> Optional[str]:
        """None, or why this pass does nothing: the holdings belong to another account.

        Asked at the head of every worker entry point. With something
        outstanding it makes the pass's first snapshot read (cached for the
        pass), so a trader restarted on another account is seen before the
        pass does anything. While frozen it asks the trader again at most
        every ACCOUNT_RECHECK_SECONDS, past the latch. A trader that cannot be
        asked, and a marker that cannot be read, refuse nothing: the pass
        behaves as it did before markers existed.
        """
        gate = self._volatile('_account_gate', dict)
        try:
            if gate.get('frozen') is None:
                if not self._something_outstanding():
                    return None
                if not callable(getattr(self._get_sdk(), 'execution_snapshot', None)):
                    return None     # an adapter with no account-bearing snapshot: nothing to compare
                self._execution_snapshot()
            elif time.time() - gate.get('asked_at', -math.inf) >= self.ACCOUNT_RECHECK_SECONDS:
                gate['asked_at'] = time.time()
                if self._sdk is None:
                    self._sdk = self._sdk_factory()
                method = getattr(self._sdk, 'execution_snapshot', None)
                if callable(method):
                    self._snapshot_read(method, intent_id='', order_ids=None)
        except ExecutorAccountMismatch:
            pass
        except Exception:
            if gate.get('frozen') is None:
                return None
        frozen = gate.get('frozen')
        if frozen is None:
            return None
        self._say_account_frozen()
        return frozen['sentence']

    def _opening_rules(self) -> Tuple[str, str]:
        """('paper' | 'live' | 'unreadable', why): the rules ONE open is
        decided under, from what the trader states at this moment.

        OPENS ONLY (owner decision 14a): called for a BUY the executor's own
        decision would open, and once more just before its approval. No close,
        time exit, stop or operator close comes through here. Nothing is
        remembered between two opens - a trader restarted on another account
        is asked again by the next one - except what was last SAID.
        """
        # An executor that was not built by __init__ (tests build some with
        # __new__) has no reader of its own: it gets the production one.
        reader = self.__dict__.get('_trader_identity', read_trader_identity)
        # An SDK that cannot be BUILT raises here, as it always did a few
        # lines later for an open (the worker reports the error and goes on).
        sdk = self._get_sdk()
        try:
            identity = reader(sdk)
        except Exception:
            identity = None
        own_paper = self.paper_trading is True
        rules, why = opening_rules(own_paper, identity if isinstance(identity, dict) else None)
        if rules == 'unreadable':
            seen: tuple = ('unreadable',)
        else:
            assert isinstance(identity, dict)
            seen = (identity['account'], identity['paper_account'], identity['mode'], identity['boot_id'])
        previous = self._trader_identity_seen
        if seen != previous:
            self._trader_identity_seen = seen
            stated = ('nothing that can be read' if rules == 'unreadable'
                      else f'mode {seen[2]} on account {seen[0]} (boot {str(seen[3])[:8]})')
            disagrees = own_paper and rules == 'live' and (seen[2] != 'paper' or seen[1] is not True)
            if disagrees:
                logging.error(
                    "auto-executor: this executor's mode is paper and the trader states %s - "
                    'opens are decided under LIVE rules (%s=1 is required, paper_only '
                    'strategies do not open); closes unaffected', stated, self.LIVE_ARM_ENV)
            elif previous is not None or rules == 'unreadable':
                logging.warning(
                    'auto-executor: the trader now states %s%s - %s; closes unaffected',
                    stated, '' if previous is None else ' (it stated something else at the last open)',
                    'opens are refused until it can be read' if rules == 'unreadable'
                    else f'opens are decided under {rules} rules')
        return rules, why

    def _opening_still_permitted(self) -> bool:
        """The pre-approval re-check of an opening's arm, on the rules read at
        this moment: paper rules need nothing more, live rules need
        ``MMR_AUTO_EXECUTE_LIVE=1``, and an identity that cannot be read
        permits nothing. (It was ``paper_trading or live_armed`` on the
        executor's own flag.)"""
        rules, _why = self._opening_rules()
        return rules == 'paper' or (rules == 'live' and self.live_armed)

    @property
    def kill_switch(self) -> bool:
        return kill_switch_enabled(os.environ.get(self.KILL_SWITCH_ENV, ''))

    @property
    def stale_bar_multiple(self) -> float:
        """Bar-age multiple beyond which a BUY is refused (opens only).
        Env-tunable; invalid, nonfinite or nonpositive values fall back to 3."""
        return parse_stale_bar_multiple(os.environ.get('MMR_STALE_BAR_MULTIPLE', ''))

    @property
    def live_armed(self) -> bool:
        """Second arming knob for LIVE auto-execution. STRICT '1' — unlike
        the kill switch's loose truthy parsing, arming real money must not
        happen via 'true'/'yes'/typo (mirrors sibling-project's double-arm)."""
        return live_arm_enabled(os.environ.get(self.LIVE_ARM_ENV, ''))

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
    def position_report_grace_seconds(self) -> float:
        """How long after this executor applied an opening fill "the broker
        does not list the instrument" is not believed (see
        ``accept_holding_absent``). Malformed or negative values fall back to
        the default rather than to zero - zero restores the race."""
        try:
            value = float(os.environ.get('MMR_POSITION_REPORT_GRACE_S', '') or 60.0)
        except ValueError:
            return 60.0
        return value if math.isfinite(value) and value >= 0 else 60.0

    @property
    def protective_stop_pct(self) -> float:
        """Disaster-stop distance (%) below entry for a broker-side GTC stop
        on every attributed open. This is NOT trade management — strategy
        exits fire long before it. It is the only protection that survives a
        dead feed / dead strategy_service while holding (the stale-bar gate
        only guards opens). Deliberately wide so it never competes with the
        strategy's own exits, which the backtester does not model. 0 disables
        explicitly; a malformed, non-finite or negative value falls back to the
        documented default of 8 with one logged warning — it used to return 0,
        which silently switched every disaster stop off on a typo."""
        raw = os.environ.get('MMR_PROTECTIVE_STOP_PCT', '')
        if raw == '':
            return 8.0
        try:
            value = float(raw)
        except ValueError:
            value = float('nan')
        if math.isfinite(value) and value >= 0:
            return value
        self._warn_once(('env', 'MMR_PROTECTIVE_STOP_PCT', raw), logging.warning,
                        'auto-executor: MMR_PROTECTIVE_STOP_PCT=%r is not a finite non-negative number; '
                        'using the default 8%% (set it to 0 to disable disaster stops deliberately)', raw)
        return 8.0

    def _warn_once(self, key, log, message, *args):
        """Emit a deduplicated notice; the set is process-local by design."""
        warned = self._volatile('_env_warned', set)
        if key in warned:
            return
        warned.add(key)
        log(message, *args)

    def _volatile(self, name: str, factory: Callable[[], Any]) -> Any:
        """Process-local bookkeeping, created on first use.

        Several tests build a partially initialised executor and drive one
        method; these caches must not make that construction path fail.
        """
        value = getattr(self, name, None)
        if value is None:
            value = factory()
            setattr(self, name, value)
        return value

    # -- loop-side API (called from the runtime's event loop; never blocks) ----

    def submit_signal(self, work: SignalWork):
        if self.kill_switch:
            logging.info('auto-executor: signal suppressed by %s', self.KILL_SWITCH_ENV)
            return False
        self.start()
        refusal = self._queue.admit(work)
        if refusal is None:
            return True
        if refusal == ExecutionWorkQueue.CLOSED:
            logging.error('auto-executor: %s; signal was NOT admitted for %s/%s',
                          refusal, work.strategy_name, work.conid)
            return False
        if work.action == Action.SELL and self._account_frozen() is not None:
            # Nothing is kept for an executor that does not act on these
            # holdings: no overflow mailbox, no emergency exit.
            logging.error('auto-executor: %s; SELL was NOT admitted for %s/%s (the holdings belong to another '
                          'account)', refusal, work.strategy_name, work.conid)
            return False
        if work.action == Action.SELL:
            # Like ordinary queue admission, this is not yet a durable
            # receipt. The worker claims the intent before submitting it.
            # Never wait on a SQLite writer from the market-data loop.
            key = (work.strategy_name, work.conid)
            pending_open = self.intents.has_pending_open(*key)
            with self._view_lock:
                if self._queue.closed:
                    return False
                if key not in self._open_view and not pending_open:
                    return True  # flat SELL; cannot acquire executor inventory
                self._exit_overflow.setdefault(key, work)
                self._schedule_management_locked()
            logging.error('auto-executor: owned exit admitted to overflow mailbox for %s/%s',
                          work.strategy_name, work.conid)
            return True
        # Name the actual cause: a full opening queue and an exit already
        # queued for this key are different failures with different remedies.
        logging.error('auto-executor: %s; signal was NOT admitted for %s/%s',
                      refusal, work.strategy_name, work.conid)
        return False

    def submit_bar(self, strategy_name: str, conid: int, bar_ts, bars_held: int,
                   *, entry_bar_ts=None, observed_bar_timestamps=None):
        self.start()
        work = BarWork(strategy_name, conid, bar_ts, bars_held,
                       entry_bar_ts=entry_bar_ts, observed_bar_timestamps=observed_bar_timestamps)
        admitted = self._queue.put(work)
        if not admitted and not self._queue.closed:
            # Preserve every owned bar observation during prolonged overload.
            # A compact staged count survives coalescing without retaining old
            # frames or writing SQLite on the market-data event loop.
            for pos in self.managed_positions():
                if (pos['strategy_name'], pos['conid']) == (strategy_name, conid):
                    if not self._entry_matches(work.entry_bar_ts, pos):
                        return True  # obsolete timer; a later BUY owns a new policy
                    key = (strategy_name, conid)
                    with self._view_lock:
                        if self._queue.closed:
                            return False
                        previous = self._bar_overflow.get(key)
                        same_entry = (previous is not None and
                                      self._entry_text(previous.entry_bar_ts) == self._entry_text(entry_bar_ts))
                        if same_entry and previous is not None and previous.bar_ts > bar_ts:
                            return True  # the later completed-bar prefix already supersedes it
                        if entry_bar_ts is not None and observed_bar_timestamps is not None:
                            work.observed_progress = self.intents.preview_bar_progress(
                                strategy_name, conid, entry_bar_ts, observed_bar_timestamps,
                                staged_progress=previous.observed_progress if same_entry and previous else None)
                        self._bar_overflow[key] = work
                        self._schedule_management_locked()
                    return True
        return admitted

    def submit_management(self):
        self.start()
        with self._view_lock:
            self._schedule_management_locked()

    def _schedule_management_locked(self):
        if not self._management_queued:
            self._management_queued = self._queue.put(ManagementWork())

    def record_exit_policy(self, strategy_name: str, conid: int, ownership_epoch: Optional[str],
                           bar_size_seconds: float, session_tz: str) -> None:
        """Loop-safe: hand the worker the interval and session the runtime has
        just used for a holding that records none (owner decision 58).

        Nothing is written here and no work is queued: the next management
        pass (the service submits one every second) - on the worker, past the
        account gate - writes them into the holding's row, once
        (``_record_exit_policies``). From the next start of the service the
        record is what the holding's time exits are evaluated on when NO
        strategy is loaded under its name - where they were deferred; a
        strategy that is loaded is what they are evaluated on, as before,
        whatever was recorded. This process goes on reading the holding as it
        found it (``_load_open_view``).
        """
        if self._account_frozen() is not None:
            return          # another account's holdings: nothing of them is written
        key = (strategy_name, int(conid))
        with self._view_lock:
            if key + (ownership_epoch,) in self._volatile('_exit_policies_recorded_here', set):
                return      # this process has written it: the runtime asks every second until a restart
            self._volatile('_exit_policies_handed', dict)[key] = (ownership_epoch, bar_size_seconds, session_tz)

    def managed_positions(self) -> list[dict]:
        """Loop-safe management metadata for active and retired deployments."""
        if self._account_frozen() is not None:
            return []       # another account's holdings: nothing here is this executor's to manage
        with self._view_lock:
            return [dict(row) for row in self._managed_view]

    def status_metrics(self) -> dict:
        with self._view_lock:
            metrics = dict(self._status_view)
            # These remain truthful even when the durable view cannot refresh.
            metrics['emergency_exit_intents'] = len(self._emergency_exits)
            metrics['durability_degraded'] = bool(self._emergency_exits)
            metrics['overflow_exit_intents'] = len(self._exit_overflow)
            metrics['overflow_bar_items'] = len(self._bar_overflow)
            # Holdings whose stop is counted from a journal row the broker has
            # not reported on this connection (_say_stops_not_reported).
            metrics['stops_not_reported_by_broker'] = len(
                set(self._volatile('_stops_not_reported', set)) & set(self._open_view))
        metrics.update(self._queue.metrics())
        gate = self.__dict__.get('_account_gate') or {}
        frozen = gate.get('frozen')
        metrics['account'] = dict(
            state=gate.get('state', 'unread'), marker=gate.get('marker'), stated=gate.get('stated'),
            holdings=list(frozen['holdings']) if frozen else [])
        return metrics

    def open_entry_bar(self, strategy_name: str, conid: int):
        """Entry bar_ts if this (strategy, conid) has an open auto position."""
        if self._account_frozen() is not None:
            return None
        with self._view_lock:
            return self._open_view.get((strategy_name, conid))

    def open_count(self) -> int:
        """Number of executor-attributed OPEN positions (loop-side view).
        Used by the runtime pulse / runtime_status RPC."""
        if self._account_frozen() is not None:
            return 0
        with self._view_lock:
            return len(self._open_view)

    # -- worker ---------------------------------------------------------------

    def _run(self):
        while True:
            try:
                item = self._queue.get(timeout=1.0)
            except queue.Empty:
                item = ManagementWork()
            if item is None:
                return
            try:
                if isinstance(item, SignalWork):
                    try:
                        self._reconcile_once()
                    except Exception:
                        if item.action != Action.SELL:
                            raise
                        # _process_signal has a journal-independent reduction
                        # path. A failed startup reconcile must not prevent it
                        # from receiving the exit already admitted to the queue.
                        logging.exception('auto-executor: reconciliation unavailable; continuing owned exit')
                    self._process_signal(item)
                elif isinstance(item, BarWork):
                    self._process_bar(item)
                elif isinstance(item, OperatorWork):
                    item.run()  # its exception travels back to the waiting RPC thread
                elif isinstance(item, ManagementWork):
                    with self._view_lock:
                        self._management_queued = False
                    self.manage_positions()
            except Exception:
                logging.exception('auto-executor: error processing %s', item)

    def _run_on_worker(self, fn: Callable[[], Any], description: str,
                       timeout: float = OPERATOR_WORK_TIMEOUT_SECONDS) -> Any:
        """Execute an operator act on the worker thread and return its result.

        Worker-owned state must not be mutated from an RPC thread. Calls that
        already run on the worker execute inline. A partially constructed
        executor with no queue (test doubles) has no worker to race and also
        runs inline.
        """
        if threading.current_thread() is getattr(self, '_worker', None):
            return fn()
        work_queue = getattr(self, '_queue', None)
        if work_queue is None:
            return fn()
        work = OperatorWork(fn, description)
        self.start()
        refusal = work_queue.admit(work)
        if refusal is not None:
            raise AutoExecutionError(f'executor refused {description}: {refusal}')
        return work.wait(timeout)

    def adopt_legacy_holding(self, strategy: str, conid: int, avg_cost: Optional[float] = None) -> dict:
        """Operator-attested ownership for a holding attributed before epochs existed.

        Callable from any thread (the strategy_service RPC runs it off-loop);
        the work itself runs ON THE WORKER, because it corroborates against a
        fresh broker read (the snapshot cache), clears ownership warnings and
        adopts the holding's working protective — all worker-owned state.
        Requires a complete broker position read corroborating at least the
        attributed quantity; the cost basis comes from the operator or, failing
        that, the broker's average cost for the instrument. The holding's time
        exits, closes and protective repair resume on the next management
        cycle, which the adoption requests.
        """
        conid = int(conid)
        return self._run_on_worker(
            lambda: self._adopt_legacy_holding_on_worker(strategy, conid, avg_cost),
            f'legacy adoption of {strategy}/{conid}')

    def operator_close(self, strategy: str, conid: int, reason: str = '') -> dict:
        """An operator's close of a holding this executor attributes to ``strategy``.

        The operator's own `mmr close` cannot do it (found live 2026-11-16):
        the strategy's protective stop reserves the shares at the placement
        chokepoint, so the close is DEFERRED; cancelling the stop by hand
        loses a race with the executor, which re-places it within a second;
        and a SELL that does get through is not the strategy's, so the ledger
        keeps a phantom open lot. Routed here the close IS the strategy's own
        explicit exit: its stop is cancelled first, the order carries its
        name, and the holding is retired with it.

        It is an exit: the kill switch, the stale-bar gate, the cooldown and
        the strategy's state (RUNNING or not) do not apply. Callable from any
        thread; the work runs on the worker. Returns what happened so far
        (``status``: SUBMITTED / CLOSED / DEFERRED / PENDING) — a close that
        could not be sent yet stays a durable request and management retries
        it, like any other exit.
        """
        conid = int(conid)
        text = str(reason or '').strip()
        return self._run_on_worker(
            lambda: self._operator_close_on_worker(strategy, conid, text),
            f'operator close of {strategy}/{conid}')

    def _operator_close_on_worker(self, strategy: str, conid: int, reason: str) -> dict:
        self._snapshot_cache = None
        refusal = self._account_refusal()
        if refusal is not None:
            raise ExecutorAccountMismatch(refusal)
        already = self._recorded_stops_tied(strategy, conid)
        tied_before = None if already is None else frozenset(already)
        self._reconcile_intents(strategy, conid)
        # After a restore the holding's recorded stop can be on record without
        # being tied to it. The operator's full close does not wait for
        # `strategies adopt` in that state: it is sent (below), and the stop
        # it cancels on the way is the one the holding's row records.
        self._tie_restored_stop_for_operator_close(strategy, conid)
        # What a tie made on THIS request booked is said in the reply (the
        # replay just above ties a stop that ended cancelled, the line above
        # any other): ``quantity`` below is what is left of the holding AFTER
        # the recorded stop's fill was booked, and the caller listed the
        # holding before it. A full `mmr close` sizes its direct part from
        # this reply, not from that listing.
        booked = self._recorded_stop_tied_since(strategy, conid, tied_before)
        tied: dict[str, Any] = {}
        if booked is not None and booked['filled'] > 0:
            tied = dict(tied_stop=booked)
        position = self.state.open_position(strategy, conid)
        pending = self.intents.all(strategy=strategy, conid=conid, kind='OPEN', active=True)
        if position is None and not pending and booked is not None:
            # The recorded stop had already filled: tying it booked its fill
            # and the holding is closed. Nothing is left to sell.
            self._load_open_view()
            return dict(strategy=strategy, conid=int(conid), quantity=0.0, status='CLOSED', order_ids=[],
                        intent_id=None, emergency_pending=False,
                        detail=(f'the recorded protective stop {booked["order_id"]} had already ended '
                                f'({booked["status"]}, {booked["filled"]:g} filled); its fill is booked '
                                f'and nothing of {strategy}/{conid} is left to close'), **tied)
        if position is None and not pending:
            raise AutoExecutionError(
                f'{strategy}/{conid} has no attributed OPEN holding and no pending entry to close')
        held = float(position['quantity']) if position else 0.0
        logging.info('auto-executor: operator close requested for %s conId %s (%s attributed)%s',
                     strategy, conid, f'{held:g}', f' - {reason}' if reason else '')
        # Closes that had already FINISHED before this request are history,
        # not its outcome (the report below must not read their order ids).
        finished_before = frozenset(
            row['intent_id'] for row in self.intents.all(strategy=strategy, conid=conid, kind='CLOSE')
            if row['status'] in TERMINAL)
        self._execute_close(strategy, conid, self._now_utc(), held,
                            reason='operator close' + (f': {reason}' if reason else ''))
        self._remember_operator_close_of_restored_holding(strategy, conid)
        report = self._operator_close_report(strategy, conid, held, finished_before)
        report.update(tied)
        return report

    def _operator_close_report(self, strategy: str, conid: int, held: float,
                               finished_before: frozenset = frozenset()) -> dict:
        # This request's close: the one it created, or the pending one it
        # advanced. Ordered by last update, so the newest is last.
        mine = [row for row in self.intents.all(strategy=strategy, conid=conid, kind='CLOSE')
                if row['intent_id'] not in finished_before]
        latest = mine[-1] if mine else None
        payload = latest['payload'] if latest else {}
        order_ids = [int(oid) for oid in payload.get('order_ids', []) or []]
        with self._view_lock:
            emergency = (strategy, conid) in self._emergency_exits
        still_held = self.state.open_position(strategy, conid) is not None
        entering = bool(self.intents.all(strategy=strategy, conid=conid, kind='OPEN', active=True))
        finished = latest is not None and latest['status'] in TERMINAL
        if order_ids:
            status = 'SUBMITTED'
        elif finished and not still_held and not entering and not emergency:
            status = 'CLOSED'           # nothing left to sell (already flat at the broker)
        elif payload.get('deferred_at') is not None:
            status = 'DEFERRED'
        else:
            status = 'PENDING'          # includes a close waiting on an entry still being resolved
        detail = str(payload.get('deferred_reason') or payload.get('error') or '')
        if status == 'DEFERRED' and self._prediction_words(payload) is not None:
            # The stored reason reads as a verdict; it was the executor's own
            # prediction, and the trader was not asked (BUG-270).
            detail = f'{detail} - {self._prediction_words(payload)}'
        if status == 'PENDING' and not detail:
            detail = ('the close is a durable request and is retried every management pass; '
                      f'`mmr strategies intents --strategy {strategy}` shows what it waits for')
        report = dict(strategy=strategy, conid=int(conid), quantity=held, status=status,
                      order_ids=order_ids, intent_id=latest['intent_id'] if latest else None,
                      emergency_pending=emergency, detail=detail)
        # What the close is waiting for, in the sentence the strategy log was
        # given (BUG-168). A key of its own, present only while there is such
        # a wait: ``detail`` keeps the words it has always had.
        waits_for = (self._volatile('_close_wait_sentences', dict).get(latest['intent_id'])
                     if latest is not None and status == 'PENDING' else None)
        if waits_for:
            report['waits_for'] = waits_for
        return report

    # -- a restored holding whose recorded stop is not tied to it ---------------
    #
    # A snapshot copies the intent journal before the inventory. A stop placed
    # between the two copies restores as a holding whose row records the
    # stop's order id while the journal has never heard of it: the stop is
    # adopted from the broker's report with its attribution unresolved, and an
    # unresolved stop holds back the strategy's close and the stop's own
    # repair. The owner's answer (Q13, 2026-12-15): after a restore only, the
    # attested `strategies adopt` shows the recorded stop and ties it to the
    # holding - also one that already filled, so that its fill is booked -
    # and refuses when size or trigger do not fit; a full `mmr close` is sent
    # without it. Nothing here exists without a restore record beside the
    # database: outside a restore an unresolved stop keeps every refusal.

    def _restore_record_beside_database(self) -> bool:
        """A restore's marker, or its acknowledged record, beside this executor's database."""
        path = getattr(self, '_duckdb_path', None)
        if not isinstance(path, (str, os.PathLike)) or not os.fspath(path):
            return False
        try:
            names = os.listdir(os.path.dirname(os.path.abspath(os.fspath(path))))
        except OSError:
            return False
        return any(name == _RESTORE_MARKER
                   or (name.startswith(_ACKNOWLEDGED_MARKER_PREFIX) and name.endswith('.json'))
                   for name in names)

    def _restored_stop(self, strategy: str, conid: int, position: Optional[dict]) -> Optional[dict]:
        """The recorded stop of a restored holding that is not tied to it, or None.

        The holding has an owner (an ownership epoch), its row records a stop
        by order id, an active PROTECTIVE intent carrying that id has its
        attribution unresolved (and is bound to no other holding), and a
        restore record is beside the database. Reads nothing at the broker.
        """
        if position is None or position.get('ownership_epoch') is None:
            return None
        tracked = position.get('protective_order_id')
        if not tracked or int(tracked) <= 0:
            return None
        epoch = position['ownership_epoch']
        intents = [intent for intent in self.intents.all(strategy=strategy, conid=conid,
                                                         kind='PROTECTIVE', active=True)
                   if intent['payload'].get('attribution_unresolved')
                   and int(tracked) in [int(oid) for oid in intent['payload'].get('order_ids', []) or []]
                   and intent['payload'].get('ownership_epoch') in (None, epoch)]
        if not intents or not self._restore_record_beside_database():
            return None
        return dict(order_id=int(tracked), intents=intents, epoch=epoch,
                    started=position.get('ownership_started_at'))

    def _observe_recorded_stop(self, strategy: str, conid: int, order_id: int) -> dict:
        """What a COMPLETE broker read says of the stop a holding's row records.

        Raises ``AutoExecutionError`` naming what is missing: an incomplete
        read, an order that is not reported as this strategy's SELL stop for
        the instrument exactly once, an ambiguous identity, or a quantity
        that cannot be read.
        """
        snapshot = self._execution_snapshot()
        if not snapshot.get('complete', False):
            raise AutoExecutionError('broker order snapshot is incomplete; retry once the trader is connected')
        rows = [row for row in self._records(snapshot.get('orders', []))
                if int(row.get('orderId', 0) or 0) == int(order_id)
                and self._is_owned_protective(row, strategy, conid)]
        if len(rows) != 1:
            raise AutoExecutionError(
                f'the recorded protective order {order_id} is reported {len(rows)} time(s) as a {strategy} '
                f'SELL stop for conId {conid}; exactly one report is required')
        row = rows[0]
        if row.get('identityAmbiguous', False):
            raise AutoExecutionError(f'the identity of the recorded protective order {order_id} is ambiguous')
        statuses = {str(value) for value in (row.get('status'), row.get('brokerStatus'))
                    if isinstance(value, str) and value}
        working = bool(statuses) and statuses <= _WORKING_STATUSES
        ended = bool(statuses) and statuses <= _ENDED_STATUSES
        if not working and not ended:
            raise AutoExecutionError(
                f'the recorded protective order {order_id} is neither working nor ended at the broker '
                f'({sorted(statuses)})')
        try:
            quantity = float(row.get('totalQuantity'))
            filled = float(row.get('filled') or 0.0)
        except (TypeError, ValueError):
            raise AutoExecutionError(f'the size of the recorded protective order {order_id} cannot be read')
        if (not math.isfinite(quantity) or quantity <= 0 or not math.isfinite(filled) or filled < 0
                or row.get('fillQuantityKnown') is False):
            raise AutoExecutionError(f'the size of the recorded protective order {order_id} cannot be read')
        return dict(order_id=int(order_id), quantity=quantity, filled=filled, working=working,
                    cancelled=statuses <= _CANCELLED_STATUSES,
                    status='/'.join(sorted(statuses)))

    def _working_stop_trigger(self, order_id: int) -> Optional[float]:
        """The trigger price of a working order, from the trader's order book; None when unreadable."""
        reader = getattr(self._get_sdk(), 'working_order_trigger', None)
        if not callable(reader):
            return None
        try:
            trigger = float(reader(int(order_id)))
        except Exception as exc:
            logging.warning('auto-executor: the trigger of working order %s could not be read: %s', order_id, exc)
            return None
        return trigger if math.isfinite(trigger) and trigger > 0 else None

    def _tie_restored_stop(self, strategy: str, conid: int, restored: dict, attestation: str,
                           observed: dict) -> list[str]:
        """Bind the recorded stop's unresolved intents to the holding's EXISTING epoch.

        No epoch is assigned and the cost basis is not touched. The intents
        are then read again at once, so a stop that has ended has its fill
        booked (and the holding reduced or closed) before anything else runs.
        """
        tied: list[str] = []
        for intent in restored['intents']:
            binding: dict[str, Any] = {}
            if intent['payload'].get('ownership_epoch') is None:
                binding = dict(ownership_epoch=restored['epoch'], ownership_started_at=restored['started'])
            self.intents.update(intent, status='WORKING' if observed['working'] else 'UNKNOWN',
                                attribution_unresolved=False, adopted_by_attestation=attestation,
                                adopted_stop=dict(order_id=observed['order_id'], quantity=observed['quantity'],
                                                  filled=observed['filled'], status=observed['status'],
                                                  trigger=observed.get('trigger')),
                                **binding)
            self._ownership_warnings.discard((strategy, conid, intent['intent_id']))
            tied.append(intent['intent_id'])
        logging.warning(
            'auto-executor: TIED the recorded protective order %s (%s, %s of %s filled) to the restored holding '
            '%s/%s (ownership epoch %s unchanged; %s; intents %s); its fills are booked to the holding, and '
            'closes and protective repair may proceed',
            observed['order_id'], observed['status'], f'{observed["filled"]:g}', f'{observed["quantity"]:g}',
            strategy, conid, restored['epoch'], attestation, tied)
        self._snapshot_cache = None
        for intent in restored['intents']:
            self._reconcile_intent(intent)
        return tied

    def _tie_restored_stop_for_operator_close(self, strategy: str, conid: int) -> Optional[dict]:
        """An operator's full close of a restored holding does not wait for `adopt`.

        Returns what was tied, or None when the state is not this one (no
        restore record, no recorded stop, nothing unresolved, an entry still
        being resolved) or the stop cannot be observed - the close then stays
        the durable request it was.
        """
        try:
            if self.intents.all(strategy=strategy, conid=conid, kind='OPEN', active=True):
                return None     # an entry still being resolved has its own release (resolve-intent)
            restored = self._restored_stop(strategy, conid, self.state.open_position(strategy, conid))
            if restored is None:
                return None
            self._snapshot_cache = None
            observed = self._observe_recorded_stop(strategy, conid, restored['order_id'])
            stamp = dt.datetime.now(dt.timezone.utc).isoformat()
            self._tie_restored_stop(strategy, conid, restored, f'operator-close:{stamp}', observed)
            return observed
        except Exception as exc:
            logging.warning('auto-executor: operator close of %s/%s: the recorded protective order could not '
                            'be tied to the restored holding (%s); the close stays a durable request',
                            strategy, conid, exc)
            return None

    def _recorded_stops_tied(self, strategy: str, conid: int) -> Optional[dict[str, dict]]:
        """Every recorded stop a restore left untied that has been tied since,
        by intent id, as it was observed when it was tied (journal only).
        None when that cannot be read: a close never fails for what its reply
        would have said."""
        try:
            return {intent['intent_id']: intent['payload']['adopted_stop']
                    for intent in self.intents.all(strategy=strategy, conid=conid, kind='PROTECTIVE')
                    if isinstance(intent['payload'].get('adopted_stop'), dict)
                    and not intent['payload'].get('attribution_unresolved')}
        except Exception:
            logging.exception('auto-executor: the tied stops of %s/%s could not be read', strategy, conid)
            return None

    def _recorded_stop_tied_since(self, strategy: str, conid: int,
                                  tied_before: Optional[frozenset]) -> Optional[dict]:
        """The recorded stop that was tied after ``tied_before`` was read
        (the ids ``_recorded_stops_tied`` answered earlier on this request),
        as it was observed then; None when none was, or it cannot be said."""
        tied_now = self._recorded_stops_tied(strategy, conid)
        if tied_before is None or tied_now is None:
            return None
        try:
            for intent_id, stop in tied_now.items():
                if intent_id not in tied_before:
                    return dict(order_id=int(stop['order_id']), quantity=float(stop['quantity']),
                                filled=float(stop['filled']), status=str(stop['status']))
        except (KeyError, TypeError, ValueError):
            logging.exception('auto-executor: the tied stop of %s/%s could not be read', strategy, conid)
        return None

    def _remember_operator_close_of_restored_holding(self, strategy: str, conid: int) -> None:
        """The operator's full close stays the operator's until it is sent.

        When the recorded stop could not be tied at the instant of the request
        (an incomplete read, order rows not yet reported - the ordinary
        condition of a trader just restarted after a restore), the request is
        written on the waiting CLOSE intent, and every management pass tries
        the tie again (``_release_restored_stops``). Without this the close
        answered "retried every management pass" and no pass ever sent it.
        Written only in this state: an ordinary close's journal is unchanged.
        """
        try:
            if self._restored_stop(strategy, conid, self.state.open_position(strategy, conid)) is None:
                return
            for intent in self.intents.all(strategy=strategy, conid=conid, kind='CLOSE', active=True):
                if not intent['payload'].get('operator_close_requested'):
                    self.intents.update(intent, operator_close_requested=True)
        except Exception:
            logging.exception('auto-executor: operator close of %s/%s could not be recorded as waiting for '
                              'its recorded stop; a second close retries it', strategy, conid)

    def _operator_close_outstanding(self, strategy: str, conid: int) -> bool:
        """An operator's full close of this holding is still waiting to be sent
        (and no entry is still being resolved - that has its own release)."""
        if self.intents.all(strategy=strategy, conid=conid, kind='OPEN', active=True):
            return False
        return any(intent['payload'].get('operator_close_requested')
                   for intent in self.intents.all(strategy=strategy, conid=conid, kind='CLOSE', active=True))

    def _release_restored_stops(self, strategy=None, conid=None) -> None:
        """What releases a restored holding's recorded stop on a management pass.

        1. Protective repair does not wait behind a recorded stop that is
           gone. A stop that a COMPLETE read shows CANCELLED, with a fill
           quantity that is known (none, or a part), is tied to the holding:
           the ordinary replay books what it sold and calls it CANCELLED, and
           the holding gets a new stop for what is left on this pass - as it
           did when the restored journal knew the stop.
        2. An operator's full close that is still waiting (it was asked for
           while the stop could not be observed) has the tie tried again, so
           that it is sent on the first pass with a complete read; a stop that
           had filled is booked and the close finds nothing left to sell.

        A recorded stop that FILLED and that no operator's close is waiting
        on is not touched here: booking its fill is the attested adoption's.
        The strategy's own close releases nothing.
        """
        if not any(intent['payload'].get('attribution_unresolved')
                   for intent in self.intents.all(strategy=strategy, conid=conid, kind='PROTECTIVE', active=True)):
            return
        for owner, instrument, _qty, _entry, _tracked in self.state.all_open():
            if (strategy is not None and owner != strategy) or (conid is not None and int(instrument) != conid):
                continue
            try:
                restored = self._restored_stop(owner, int(instrument),
                                               self.state.open_position(owner, int(instrument)))
                if restored is None:
                    continue
                observed = self._observe_recorded_stop(owner, int(instrument), restored['order_id'])
                if observed['cancelled']:
                    reason = ('restored-stop-ended-unfilled' if observed['filled'] == 0
                              else 'restored-stop-cancelled-after-fill')
                elif self._operator_close_outstanding(owner, int(instrument)):
                    reason = 'operator-close'
                else:
                    continue
                stamp = dt.datetime.now(dt.timezone.utc).isoformat()
                self._tie_restored_stop(owner, int(instrument), restored, f'{reason}:{stamp}', observed)
            except AutoExecutionError:
                continue    # not observable on this read; nothing changes, and the next pass asks again
            except Exception:
                logging.exception('auto-executor: the recorded stop of restored holding %s/%s could not be '
                                  'judged; nothing was changed', owner, instrument)

    def _adopt_restored_stop_on_worker(self, strategy: str, conid: int, position: dict, restored: dict,
                                       avg_cost: Optional[float]) -> dict:
        """The attested adoption of a restored holding's recorded stop (no new epoch)."""
        epoch = position['ownership_epoch']
        if avg_cost is not None:
            raise AutoExecutionError(
                f'--avg-cost is refused for {strategy}/{conid}: the holding already has ownership epoch '
                f'{epoch} and its cost basis; this adoption only ties its recorded protective order '
                f'{restored["order_id"]} to it')
        self._snapshot_cache = None  # an attestation corroborates against a FRESH broker read
        broker, complete = self._position_snapshot()
        if not complete:
            raise AutoExecutionError('broker position snapshot is incomplete; retry once the trader is connected')
        observed = self._observe_recorded_stop(strategy, conid, restored['order_id'])
        attributed = float(position['quantity'])
        held = broker.get(conid, 0.0)
        # Shares the recorded stop has already sold were the holding's.
        if not math.isfinite(held) or held + observed['filled'] < attributed:
            raise AutoExecutionError(
                f'broker holds {held:g} of conId {conid} and the recorded protective order '
                f'{observed["order_id"]} has sold {observed["filled"]:g}, less than the {attributed:g} '
                f'attributed to {strategy}; reconcile before adopting')
        if abs(observed['quantity'] - attributed) > 1e-9:
            raise AutoExecutionError(
                f'the recorded protective order {observed["order_id"]} is for {observed["quantity"]:g}, not '
                f'the {attributed:g} attributed to {strategy}; its size does not fit the holding and it is '
                f'not tied')
        cost = position.get('avg_cost')
        if observed['working']:
            # A stop that is still working stays working after this: its
            # trigger has to be one this holding could have placed.
            trigger = self._working_stop_trigger(observed['order_id'])
            if trigger is None:
                raise AutoExecutionError(
                    f'the trigger of the recorded protective order {observed["order_id"]} cannot be read; '
                    f'it is not tied')
            if not isinstance(cost, (int, float)) or not math.isfinite(cost) or not trigger < cost:
                raise AutoExecutionError(
                    f'the recorded protective order {observed["order_id"]} triggers at {trigger:g}, which is '
                    f'not below the holding\'s cost {cost}; its trigger does not fit the holding and it is '
                    f'not tied')
            observed['trigger'] = trigger
        attestation = f'restore-adoption:{dt.datetime.now(dt.timezone.utc).isoformat()}'
        tied = self._tie_restored_stop(strategy, conid, restored, attestation, observed)
        self._snapshot_cache = None
        self._load_open_view()
        self.submit_management()
        return dict(strategy=strategy, conid=int(conid), quantity=attributed, avg_cost=cost,
                    ownership_epoch=epoch, ownership_started_at=position.get('ownership_started_at'),
                    restored_stop=True, adopted_protective_intents=tied, attestation=attestation,
                    adopted_stop=dict(order_id=observed['order_id'], quantity=observed['quantity'],
                                      filled=observed['filled'], status=observed['status'],
                                      trigger=observed.get('trigger')))

    def _adopt_legacy_holding_on_worker(self, strategy: str, conid: int, avg_cost: Optional[float]) -> dict:
        self._snapshot_cache = None
        refusal = self._account_refusal()
        if refusal is not None:
            raise ExecutorAccountMismatch(refusal)
        position = self.state.open_position(strategy, conid)
        if position is None:
            raise AutoExecutionError(f'{strategy}/{conid} has no attributed OPEN holding to adopt')
        if position.get('ownership_epoch') is not None:
            if self._restore_record_beside_database():
                # After a restore only: the holding has its owner, and what
                # the attestation can still settle is its recorded stop.
                self._snapshot_cache = None
                self._reconcile_intents(strategy, conid)
                position = self.state.open_position(strategy, conid)
                if position is None:
                    raise AutoExecutionError(f'{strategy}/{conid} has no attributed OPEN holding to adopt')
                restored = self._restored_stop(strategy, conid, position)
                if restored is not None:
                    return self._adopt_restored_stop_on_worker(strategy, conid, position, restored, avg_cost)
            raise AutoExecutionError(
                f'{strategy}/{conid} already has ownership epoch {position["ownership_epoch"]}')
        self._snapshot_cache = None  # an attestation corroborates against a FRESH broker read
        broker, complete = self._position_snapshot()
        if not complete:
            raise AutoExecutionError('broker position snapshot is incomplete; retry once the trader is connected')
        held = broker.get(conid, 0.0)
        attributed = float(position['quantity'])
        if not math.isfinite(held) or held < attributed:
            raise AutoExecutionError(
                f'broker holds {held:g} of conId {conid}, less than the {attributed:g} attributed to '
                f'{strategy}; reconcile before adopting')
        if avg_cost is None:
            # The cost basis is the PRICE the protective stop is planned from.
            # For a contract with a multiplier IB reports the average cost per
            # contract (price x multiplier): an option bought at 5.00 would be
            # adopted at 500 and its SELL stop planned at 460, above the
            # market. Only the operator can state the cost per unit.
            multiplier = self._stated_multiplier_other_than_one(conid)
            if multiplier is not None:
                raise AutoExecutionError(
                    f'{strategy}/{conid} has a contract multiplier of {multiplier}: the broker average cost '
                    f'is per contract (price x multiplier), not the price a protective stop is planned from; '
                    f'pass the cost per unit explicitly (--avg-cost)')
            # In London a fill, a stop and a quote are in pence, and the
            # broker's average cost is in pounds: adopted at 1.26, a holding
            # quoted at 126 had its stop sent at 1.16 pence, which never triggers.
            in_hundredths = self._quoted_in_hundredths(conid)
            if in_hundredths is not None:
                raise AutoExecutionError(
                    f'{strategy}/{conid} {in_hundredths}: the broker average cost is in whole currency and a '
                    f'protective stop is sent in the unit of the quote; pass the cost in that unit (--avg-cost)')
            avg_cost = self._broker_average_cost(conid)
            if avg_cost is None:
                raise AutoExecutionError('broker average cost is unavailable; pass the cost basis explicitly')
        basis = float(avg_cost)
        if not math.isfinite(basis) or basis <= 0:
            raise AutoExecutionError('average cost must be finite and positive')
        attestation = f'legacy-adoption:{dt.datetime.now(dt.timezone.utc).isoformat()}'
        adopted = self.state.adopt_legacy_ownership(strategy, conid, attributed, basis, attestation)
        logging.warning(
            'auto-executor: ADOPTED legacy holding %s/%s: %g @ %.4f (broker holds %g); ownership epoch %s '
            'assigned by operator attestation', strategy, conid, attributed, basis, held, adopted['ownership_epoch'])
        self._ownership_warnings.discard((strategy, conid, 'legacy holding'))
        # The attestation covers the holding's own disaster stop too: without
        # this the stop stayed attribution_unresolved forever (its broker claim
        # predates the adoption instant, which is the only origin the observed
        # adoption path accepts), and every close/repair path refused.
        protectives = self._adopt_attested_protectives(
            strategy, conid, position.get('protective_order_id'), adopted, attestation)
        if protectives:
            adopted['adopted_protective_intents'] = protectives
        self._snapshot_cache = None
        self.submit_management()
        return adopted

    def _adopt_attested_protectives(self, strategy: str, conid: int, tracked, adopted: dict,
                                    attestation: str) -> list[str]:
        """Bind the holding's recorded, working stop to the attested ownership.

        Only the stop whose identity the holding's row records (its
        ``protective_order_id``) and whose broker observation is a working
        SELL stop for this owner and conId belongs to the attested holding.
        Any other unresolved protective keeps its refusal.
        """
        if not tracked:
            return []
        try:
            self._snapshot_cache = None
            snapshot = self._execution_snapshot()
            rows = self._records(snapshot.get('orders', []))
        except Exception as exc:
            logging.warning('auto-executor: adopted %s/%s but its tracked protective %s could not be observed '
                            '(%s); that stop stays attribution-unresolved until reconciliation can see it',
                            strategy, conid, tracked, exc)
            return []
        observed = [row for row in rows
                    if int(row.get('orderId', 0) or 0) == int(tracked)
                    and self._is_owned_protective(row, strategy, conid, snapshot.get('client_id'))
                    and any(row.get(field) in _WORKING_STATUSES for field in ('status', 'brokerStatus'))]
        if not observed:
            logging.warning('auto-executor: adopted %s/%s but its tracked protective %s is not observed as a '
                            'working %s SELL stop; no protective attribution was changed', strategy, conid,
                            tracked, strategy)
            return []
        epoch, started = adopted['ownership_epoch'], adopted['ownership_started_at']
        resolved: list[str] = []
        for intent in self.intents.all(strategy=strategy, conid=conid, kind='PROTECTIVE', active=True):
            payload = intent['payload']
            if not payload.get('attribution_unresolved'):
                continue
            if int(tracked) not in [int(oid) for oid in payload.get('order_ids', [])]:
                continue  # a stop that is not the recorded identity keeps its refusal
            if payload.get('ownership_epoch') not in (None, epoch):
                continue  # bound to another holding; never re-attribute it here
            self.intents.update(intent, status='WORKING', attribution_unresolved=False,
                                ownership_epoch=epoch, ownership_started_at=started,
                                adopted_by_attestation=attestation)
            self._ownership_warnings.discard((strategy, conid, intent['intent_id']))
            resolved.append(intent['intent_id'])
        if resolved:
            logging.warning('auto-executor: attestation for %s/%s also adopts its working protective order %s '
                            '(intents %s); closes, emergency exits and protective repair may proceed',
                            strategy, conid, tracked, resolved)
        return resolved

    # -- operator surface (mmr strategies intents / resolve-intent) -------------

    def list_execution_intents(self, strategy: Optional[str] = None, conid: Optional[int] = None,
                               active_only: bool = True) -> list[dict]:
        """JSON-safe intent rows with a plain-language ``blocking`` explanation.

        Read-only, so it is safe from the RPC thread even when the worker is
        blocked on a broker call — which is exactly when an operator needs it.
        ``active_only`` keeps non-terminal intents plus terminal CLOSE intents
        whose exit request is still pending (they will mint a residual close).
        """
        rows = self.intents.all(strategy=strategy, conid=None if conid is None else int(conid))
        lock = getattr(self, '_view_lock', None)
        if lock is not None:
            with lock:
                emergency = set(self._volatile('_emergency_exits', dict))
        else:
            emergency = set(self._volatile('_emergency_exits', dict))
        listed = []
        for intent in rows:
            payload = intent['payload']
            pending_request = (intent['kind'] == 'CLOSE'
                               and bool(payload.get('exit_request_active') or payload.get('successor_exit')))
            if active_only and intent['status'] in TERMINAL and not pending_request:
                continue
            listed.append(self._intent_row(intent, emergency))
        return listed

    def _intent_row(self, intent: dict, emergency_keys: set) -> dict:
        payload = intent['payload']
        flags = {name: payload.get(name) for name in (
            'attribution_unresolved', 'never_submitted', 'operator_resolved', 'adopted',
            'adopted_by_attestation', 'emergency', 'exit_request_active', 'reconciled_terminal',
            'resume_approval', 'recovery_authority_unknown') if payload.get(name) is not None}
        return dict(
            intent_id=intent['intent_id'], kind=intent['kind'], status=intent['status'],
            strategy=intent['strategy'], conid=int(intent['conid']),
            created=self._iso(payload.get('intent_created_at')), updated=self._iso(intent.get('updated')),
            submitted_at=self._iso(payload.get('submitted_at')),
            order_ids=[int(oid) for oid in payload.get('order_ids', []) or []],
            proposal_id=payload.get('proposal_id'), quantity=payload.get('quantity'),
            cumulative_filled=payload.get('cumulative_filled'), bar_ts=payload.get('bar_ts'),
            reason=payload.get('reason'), error=payload.get('error'),
            deferred_reason=payload.get('deferred_reason'), deferred_at=self._iso(payload.get('deferred_at')),
            deferred_count=payload.get('deferred_count'), operator_reason=payload.get('operator_reason'),
            ownership_epoch=payload.get('ownership_epoch'), flags=flags,
            blocking=self._intent_blocking(intent, emergency_keys))

    @staticmethod
    def _iso(value) -> Optional[str]:
        if not isinstance(value, (int, float)) or isinstance(value, bool) or not math.isfinite(value):
            return None
        return dt.datetime.fromtimestamp(float(value), dt.timezone.utc).isoformat()

    @staticmethod
    def _intent_blocking(intent: dict, emergency_keys: set) -> str:
        payload, kind, status = intent['payload'], intent['kind'], intent['status']
        notes: list[str] = []
        if status in TERMINAL:
            if kind == 'CLOSE' and (payload.get('exit_request_active') or payload.get('successor_exit')):
                notes.append('exit request still pending; a residual close is minted once ownership reconciles')
        elif kind == 'OPEN':
            notes.append('blocks opens')
            if not payload.get('order_ids'):
                notes.append('blocks exits (no broker order evidence; exit sizing waits for it)')
        elif kind == 'CLOSE':
            if payload.get('deferred_at') and AutoExecutor._prediction_words(payload) is not None:
                notes.append(f"blocks opens; exit {AutoExecutor._prediction_words(payload)} "
                             f"({payload.get('deferred_reason')})")
            elif payload.get('deferred_at'):
                notes.append(f"blocks opens; exit DEFERRED by the trader and retried with backoff "
                             f"({payload.get('deferred_reason')})")
            elif (status in ('SUBMITTING', 'UNKNOWN', 'WORKING') and not payload.get('order_ids')
                  and (payload.get('proposal_id') or payload.get('emergency') or 'cumulative_filled' in payload)):
                # _advance_close's own condition for "wait for the trader's proof"
                notes.append('blocks opens; exit pending: its earlier submission has no broker order on record '
                             'and it is not retried until the trader proves nothing was sent or an operator '
                             'resolves it (`mmr strategies resolve-intent`)')
            else:
                notes.append('blocks opens; exit pending')
        elif kind == 'PROTECTIVE':
            if payload.get('attribution_unresolved'):
                notes.append('blocks exits and protective repair (attribution unresolved; '
                             '`mmr strategies adopt NAME CONID --attest` for a legacy holding)')
            elif status != 'WORKING':
                notes.append('blocks opens (protective placement not yet acknowledged)')
                ids = payload.get('order_ids') or []
                if not ids or not all(isinstance(oid, int) and not isinstance(oid, bool) and oid > 0
                                      for oid in ids):
                    notes.append('blocks exits and its own repair (no order number on record for it)')
        if (intent['strategy'], int(intent['conid'])) in emergency_keys:
            notes.append('emergency exit pending for this instrument')
        return '; '.join(notes) or 'none'

    def resolve_execution_intent(self, intent_id: str, reason: str,
                                 stop_filled: Optional[float] = None) -> dict:
        """Operator resolution of an intent with NO broker evidence — never automatic.

        Runs on the worker (it mutates the journal and the snapshot cache).
        Refused when the intent recorded order ids that are not proven
        terminal or when the intent-scoped snapshot still shows matching
        orders: resolving those would hide real exposure.

        One case is released although the snapshot shows a matching order
        (owner decision 1, BUG-62): a PROTECTIVE intent whose every matching
        row is known from the trader's journal alone - the broker has not
        reported the stop on the current connection. It needs ``stop_filled``,
        the shares of that stop that filled while nobody was listening (0 when
        it was cancelled unfilled); see ``_stop_release``.
        """
        reason = (reason or '').strip()
        if not reason:
            raise AutoExecutionError('operator resolution requires a non-empty reason')
        if stop_filled is None:     # not stated: the call it always was
            return self._run_on_worker(
                lambda: self._resolve_execution_intent_on_worker(str(intent_id), reason),
                f'operator resolution of intent {intent_id}')
        return self._run_on_worker(
            lambda: self._resolve_execution_intent_on_worker(str(intent_id), reason, stop_filled),
            f'operator resolution of intent {intent_id}')

    @staticmethod
    def _stated_fill(stop_filled) -> Optional[float]:
        """``stop_filled`` as a number, None when it was not stated. Anything
        that is not a number is NaN: stated, and not a quantity."""
        if stop_filled is None:
            return None
        if isinstance(stop_filled, bool):
            return math.nan
        try:
            return float(stop_filled)
        except (TypeError, ValueError, OverflowError):
            return math.nan

    def _stop_release(self, intent: dict, snapshot: dict, matched: list, stated: Optional[float]):
        """The operator's release of a stop the broker has not reported on
        this connection (owner decision 1): ``(refusal, bookable, base)``.

        ``refusal`` is None when ``stop_release_refusal`` accepts, else which
        of its rules refuses. ``bookable`` is how much of the strategy's
        holding the stated fill can be booked to: the holding's quantity when
        this stop belongs to the holding as it is now (the same ownership
        epoch, attribution not in doubt), otherwise nothing - a fill of a stop
        of an EARLIER holding is not this holding's to lose. ``base`` is what
        of that stop's fills the holding already carries (its checkpoint): the
        operator states what filled while nobody was listening, on top of it.
        """
        strategy, conid, payload = intent['strategy'], int(intent['conid']), intent['payload']
        position = self.state.open_position(strategy, conid)
        bookable = 0.0
        if (position is not None and not payload.get('attribution_unresolved')
                and payload.get('ownership_epoch') is not None
                and payload.get('ownership_epoch') == position.get('ownership_epoch')):
            bookable = float(position['quantity'])
        own_client = snapshot.get('trader_client_id')
        rows_own_client = (isinstance(own_client, int) and not isinstance(own_client, bool)
                           and all(row.get('clientId') == own_client for row in matched))
        marks = tuple(mark if isinstance(mark, bool) else None
                      for mark in (row.get('observedSinceReplay') for row in matched))
        refusal = stop_release_refusal(
            str(intent['kind']), snapshot.get('complete') is True, snapshot.get('broker_view_complete') is True,
            marks, rows_own_client, stated, bookable)
        _positions, checkpoints = self.state.ownership_snapshot([intent])
        return refusal, bookable, float(checkpoints.get(intent['intent_id'], 0.0) or 0.0)

    _STOP_RELEASE_WORDS = {
        RELEASE_SNAPSHOT_INCOMPLETE: "the trader's snapshot of this intent is incomplete",
        RELEASE_VIEW_INCOMPLETE: ("the trader's view of the broker is not complete for this connection (its "
                                  'replay of orders and executions is still owed, or could not read an order)'),
        RELEASE_OTHER_CLIENT: ("a matching row was placed under another API client id, whose orders this "
                               "connection's open-order read does not list"),
        RELEASE_FILL_NOT_STATED: ('state what became of the stop with --stop-filled QTY: the shares of that '
                                  'stop that filled while MMR was not listening (0 when it was cancelled '
                                  'unfilled; look the order up in TWS first)'),
        RELEASE_FILL_NOT_A_QUANTITY: '--stop-filled must be a number of shares, 0 or more',
    }

    def _resolve_execution_intent_on_worker(self, intent_id: str, reason: str,
                                            stop_filled: Optional[float] = None) -> dict:
        self._snapshot_cache = None
        refusal = self._account_refusal()
        if refusal is not None:
            raise ExecutorAccountMismatch(refusal)
        intent = self.intents.get(intent_id)
        if intent is None:
            raise AutoExecutionError(f'intent {intent_id} is unknown to this executor')
        if intent['status'] in TERMINAL:
            raise AutoExecutionError(f'intent {intent_id} is already {intent["status"]}')
        payload = intent['payload']
        stated = self._stated_fill(stop_filled)
        self._snapshot_cache = None
        try:
            snapshot = self._execution_snapshot(intent)
        except Exception as exc:
            raise AutoExecutionError(
                f'cannot resolve {intent_id}: the intent-scoped broker snapshot is unavailable ({exc})') from exc
        matched = self._matching_rows(intent, self._records(snapshot.get('orders', [])))
        released: list = []
        base = 0.0
        if matched:
            described = ', '.join(
                f"{int(row.get('orderId', 0) or 0)}:{row.get('status') or row.get('brokerStatus') or 'unknown'}"
                for row in matched)
            still_shows = (f'refusing to resolve {intent_id}: the broker snapshot still shows matching orders '
                           f'[{described}]; reconcile them (mmr orders / mmr reservations) instead of resolving')
            refusal, bookable, base = self._stop_release(intent, snapshot, matched, stated)
            released = sorted({int(row.get('orderId', 0) or 0) for row in matched})
            journal_only = all(row.get('observedSinceReplay') is False for row in matched)
            if (refusal == RELEASE_NOT_A_STOP or not journal_only or released[0] <= 0):
                # As it always was, in the same words: an OPEN or a CLOSE, a
                # row the broker has reported on this connection, a row that
                # does not say. (And a row with no order number: nothing the
                # executor could stop counting by number.)
                raise AutoExecutionError(still_shows)
            if refusal is not None:
                why = self._STOP_RELEASE_WORDS.get(refusal) or (
                    f'--stop-filled {stated:g} is more than the {bookable:g} share(s) of the holding of '
                    f"{intent['strategy']}/{intent['conid']} that a fill of this stop can be booked to")
                raise AutoExecutionError(
                    f'{still_shows}. Every one of them is known from the journal alone (the broker has not '
                    f'reported it on this connection), and a protective stop in that state can be released '
                    f'by this command - not this time: {why}. Nothing was changed')
        elif stated is not None:
            raise AutoExecutionError(
                f'refusing to resolve {intent_id}: --stop-filled was stated, and it is read only for a '
                f'protective stop that the trader still lists from its journal; the snapshot shows no order '
                f'of this intent, so the stated fill would be booked nowhere. Nothing was changed; resolve '
                f'it without --stop-filled if that is what is meant')
        ids = [int(oid) for oid in payload.get('order_ids', []) if int(oid) > 0]
        if ids and not snapshot.get('complete', False):
            raise AutoExecutionError(
                f'refusing to resolve {intent_id}: it recorded broker order ids {ids} and the snapshot is '
                f'incomplete, so their status cannot be checked')
        for oid in ids:
            if oid not in released and not self._order_is_terminal(oid):
                raise AutoExecutionError(
                    f'refusing to resolve {intent_id}: broker order {oid} is not proven terminal at IB')
        previous = intent['status']
        strategy, conid = intent['strategy'], int(intent['conid'])
        release: dict = {}
        if released:
            # The stated fill is booked to the holding FIRST, by the route
            # every observed fill of this intent takes; its price is not
            # known, so the proceeds are recorded as unknown. A holding it
            # sells out is closed there and nothing is sent for it.
            if stated:
                # What that route books is decided BEFORE anything is booked:
                # a refusal changes nothing. It books the stop's cumulative
                # fill less what the holding already carries of it, and in
                # floats (10 + 0.1) - 10 is not 0.1 - compared with what was
                # STATED after the booking, an accepted fill was answered as
                # a failure with the holding already cut, again at each retry.
                expected = (base + stated) - base
                if not expected > 0:
                    raise AutoExecutionError(
                        f'refusing to resolve {intent_id}: --stop-filled {stated!r} is too small to be booked '
                        f'on top of the {base:g} share(s) the holding of {strategy}/{conid} already carries of '
                        f'this stop. Nothing was changed; state 0 if the stop sold nothing more')
                booked = self.state.apply_fill(intent, base + stated, cumulative_quote_notional=None)
                self._load_open_view()
                if booked != expected:
                    # Not reachable with one executor per database: the
                    # holding and its record of this stop were read on this
                    # worker a moment ago. Said as it is, never as "unchanged".
                    raise AutoExecutionError(
                        f'cannot resolve {intent_id}: {stated:g} share(s) were stated as filled, {expected:g} '
                        f'were to be booked to the holding of {strategy}/{conid} and {booked:g} were booked - '
                        f'the holding or its record of this stop changed while the release ran. The intent is '
                        f'NOT resolved. Read the holding and `mmr strategies intents --strategy {strategy} '
                        f'--all` before stating a fill again: it is counted on top of what is booked')
            release = dict(operator_released_order_ids=released, operator_stated_fill=stated)
        self.intents.update(intent, status='RESOLVED', operator_resolved=True, operator_reason=reason,
                            operator_resolved_at=time.time(), **release)
        self._volatile('_reconcile_schedule', dict).pop(intent_id, None)
        if released:
            position = self.state.open_position(strategy, conid)
            tracked = position.get('protective_order_id') if position else None
            if tracked and int(tracked) in released:
                self.state.set_protective(strategy, conid, None)
            self._stops_not_reported = self._volatile('_stops_not_reported', set) - {(strategy, conid)}
            logging.warning('auto-executor: OPERATOR RELEASED protective stop order(s) %s of %s conId %s, which '
                            'the broker has not reported on this connection; stated as filled: %s share(s)%s',
                            ', '.join(str(oid) for oid in released), strategy, conid, f'{stated:g}',
                            '' if position else ' - no holding is left open by it, and nothing is sent')
        try:
            bar_ts = (dt.datetime.fromisoformat(payload['bar_ts']) if payload.get('bar_ts')
                      else dt.datetime.now(dt.timezone.utc))
            self.state.log_decision(strategy, conid, bar_ts, 'BUY' if intent['kind'] == 'OPEN' else 'SELL',
                                    'operator_resolved', f'{previous} -> RESOLVED by operator: {reason}',
                                    intent_id=intent_id)
        except Exception:
            logging.exception('auto-executor: operator resolution audit row failed for %s', intent_id)
        logging.warning('auto-executor: OPERATOR RESOLVED intent %s (%s %s/%s, was %s): %s',
                        intent_id, intent['kind'], strategy, conid, previous, reason)
        self._snapshot_cache = None
        self._load_open_view()
        self.submit_management()
        answer = dict(intent_id=intent_id, kind=intent['kind'], strategy=strategy, conid=conid,
                      status='RESOLVED', previous_status=previous, reason=reason)
        if released:
            answer.update(released_order_ids=released, stated_fill=stated)
        return answer

    def _released_order_ids(self, strategy: str, conid: int) -> set:
        """Order ids of this holding's stops that the operator released
        (``_resolve_execution_intent_on_worker``): the executor no longer
        counts them as the holding's protection, does not adopt them again and
        waits on no cancel of theirs. Of THIS strategy's intents on the
        instrument only - another strategy's holding of it keeps its own."""
        released: set = set()
        journal = getattr(self, 'intents', None)        # absent on a partially built executor: nothing released
        if journal is None:
            return released
        for intent in journal.all(strategy=strategy, conid=int(conid), kind='PROTECTIVE'):
            for oid in intent['payload'].get('operator_released_order_ids') or []:
                if isinstance(oid, int) and not isinstance(oid, bool):
                    released.add(oid)
        return released

    def _unreleased(self, rows: list, strategy: str, conid: int) -> list:
        """``rows`` without the orders the operator released for this holding."""
        released = self._released_order_ids(strategy, conid) if rows else set()
        return [row for row in rows if int(row.get('orderId', 0) or 0) not in released] if released else rows

    @staticmethod
    def _records(rows) -> list:
        return rows.to_dict('records') if hasattr(rows, 'to_dict') else list(rows or [])

    def _matching_rows(self, intent: dict, rows: list) -> list:
        ids = {int(oid) for oid in intent['payload'].get('order_ids', []) if int(oid) > 0}
        return [row for row in rows
                if self._matches_intent_order(row, self._broker_intent_id(intent), ids)
                and int(row.get('conId', 0) or 0) == int(intent['conid'])]

    def _position_rows(self) -> list:
        """The rows of the broker's own position read."""
        sdk = self._get_sdk()
        if callable(getattr(sdk, 'execution_snapshot', None)):
            raw = self._execution_snapshot().get('positions', [])
            return raw.to_dict('records') if hasattr(raw, 'to_dict') else raw
        frame = sdk.positions()
        return frame.to_dict('records') if frame is not None and not frame.empty else []

    def _broker_average_cost(self, conid: int) -> Optional[float]:
        for row in self._position_rows():
            if int(row.get('conId', 0) or 0) != conid:
                continue
            try:
                value = float(row.get('avgCost'))
            except (TypeError, ValueError):
                return None
            return value if math.isfinite(value) and value > 0 else None
        return None

    def _stated_multiplier_other_than_one(self, conid: int) -> Optional[str]:
        """The multiplier the holding's contract states, when it is not 1.

        Two places state it and either is enough: the contract of the broker's
        own position row (the trader's execution snapshot carries it) and the
        instrument's catalogue row(s). None when neither states one other than
        1 - a stock, and also an instrument about which nothing is stated
        (no contract on the row, no catalogue row, a lookup that fails): this
        asks whether the broker's average cost may stand in for a price, and a
        stock's adoption does not depend on a catalogue being readable.
        """
        for row in self._position_rows():
            if int(row.get('conId', 0) or 0) != conid:
                continue
            contract = row.get('contract')
            stated = _multiplier_other_than_one(
                contract.get('multiplier') if isinstance(contract, dict)
                else getattr(contract, 'multiplier', None))
            if stated is not None:
                return stated
        for definition in self._catalogue_rows(conid):
            stated = _multiplier_other_than_one(getattr(definition, 'multiplier', None))
            if stated is not None:
                return stated
        return None

    def _catalogue_rows(self, conid: int) -> list:
        try:
            return list(self._get_sdk().resolve(int(conid), sec_type='') or [])
        except Exception:
            return []

    def _quoted_in_hundredths(self, conid: int) -> Optional[str]:
        """What to say of a holding whose quote is not in whole currency (a share
        in London: pence), or is in a currency that has such shares and whose
        catalogue row does not say; None for every other."""
        currencies = {str((contract.get('currency') if isinstance(contract, dict)
                           else getattr(contract, 'currency', None)) or row.get('currency') or '').upper()
                      for row in self._position_rows() if int(row.get('conId', 0) or 0) == conid
                      for contract in (row.get('contract'),)}
        for definition in self._catalogue_rows(conid):
            stated = usable_magnifier(getattr(definition, 'priceMagnifier', None))
            if stated == 1:
                return None
            if stated is not None:
                return f'is quoted in 1/{stated} of a {getattr(definition, "currency", "") or "unit of its currency"}'
        unsaid = sorted(currencies & QUOTED_IN_HUNDREDTHS)
        return f'may be quoted in hundredths of a {unsaid[0]}, and no catalogue row says' if unsaid else None

    def _load_open_view(self):
        # Hydrate every intent kind before the restart read model becomes
        # available: a CLOSE/protective fill can commit before its journal ack.
        # Read-only here: these are the store's own entries, not copies.
        intents = self.intents.view()
        by_owner: dict[tuple, list] = {}
        for row in intents:
            by_owner.setdefault((row['strategy'], row['conid']), []).append(row)
        positions, checkpoints = self.state.ownership_snapshot(intents)
        view = {}
        managed = []
        with self._view_lock:
            recorded_here = set(self._volatile('_exit_policies_recorded_here', set))
        for position in positions:
            strategy, conid = position['strategy'], position['conid']
            entry_bar_ts = position['entry_bar_ts']
            view[(strategy, conid)] = entry_bar_ts
            owned_intents = by_owner.get((strategy, conid), [])
            history = [row for row in owned_intents if row['kind'] == 'OPEN']
            payload = history[-1]['payload'] if history else {}
            # The interval and session recorded with the holding itself
            # (record_exit_policy), for a holding whose OPEN intent states
            # none. Published under keys of their OWN: the runtime reads them
            # only where it would otherwise defer the holding's time exits -
            # with no strategy loaded under its name - and never in place of
            # what a loaded strategy declares. Those this process wrote are
            # read from its next start on: while it runs the holding stays
            # what it was found as - its policy the loaded strategy's, its
            # time exits deferred (and said so) when none is loaded, carried
            # by the retired deployment.
            written = {} if (strategy, conid, position.get('ownership_epoch')) in recorded_here else position
            managed.append(dict(strategy_name=strategy, conid=conid,
                                quantity=position['quantity'],
                                proposal_id=position['proposal_id'],
                                ownership_epoch=position['ownership_epoch'],
                                ownership_started_at=position['ownership_started_at'],
                                protective_order_id=position['protective_order_id'],
                                entry_bar=entry_bar_ts, entry_bar_ts=entry_bar_ts,
                                # None when the holding predates recorded exit
                                # policy (no OPEN intent payload). Defaulting
                                # here ran a daily strategy's max_hold_bars as
                                # minutes and close_by_time in UTC; the runtime
                                # now falls back to the loaded strategy or defers.
                                bar_size_seconds=payload.get('bar_size_seconds'),
                                session_tz=payload.get('session_tz'),
                                recorded_bar_size_seconds=written.get('bar_size_seconds'),
                                recorded_session_tz=written.get('session_tz'),
                                close_by_time=position['close_by_time'],
                                max_hold_bars=position['max_hold_bars'],
                                fill_checkpoints={row['intent_id']: checkpoints.get(row['intent_id'], 0.0)
                                                  for row in owned_intents}))
        with self._view_lock:
            self._open_view = view
            self._managed_view = managed
            self._unpublished_open_fills.clear()
        active = [row for row in intents if row['status'] not in TERMINAL]
        oldest = min((row['payload'].get('submitted_at', row['updated']) for row in active), default=time.time())
        metrics = dict(pending_intents=len(active), unknown_intents=sum(row['status'] in ('UNKNOWN', 'SUBMITTING') for row in active),
                       oldest_pending_seconds=max(0.0, time.time() - oldest),
                       managed_positions=len(managed),
                       unprotected_positions=sum(not row['protective_order_id'] for row in managed),
                       emergency_exit_intents=len(self._emergency_exits))
        with self._view_lock:
            self._status_view = metrics

    @_reading_each_table_once
    def manage_positions(self):
        """Reconcile pending executions, retry exits and repair every holding.

        This method requires neither an enabled strategy nor incoming ticks.
        Bar-count exits still use actual bar notifications, never a wall-clock
        approximation that could count weekends or feed outages as bars.
        """
        self._snapshot_cache = None
        if self._account_refusal() is not None:
            return
        self._claim_overflow_exits()
        self._retry_emergency_exits()
        self._reconciled = False
        self._reconcile_once()
        # Each holding is managed on its own: an exception while advancing ONE
        # instrument's close (a catalogue edit that makes its identity
        # unresolvable, a malformed stored payload) used to abort the pass, so
        # every other position's exit and stop repair stopped with it.
        for intent in self.intents.all(kind='CLOSE', active=True):
            self._isolated('advance close', intent, self._advance_close)
        # Broker completion is separate from fulfilling the retained exit
        # request. A smaller old order can fill while a newer due request or
        # an unresolved opening still leaves owned inventory to reduce.
        for intent in self.intents.all(kind='CLOSE', where=self._exit_still_wanted):
            self._isolated('finish close request', intent, self._finish_close_request)
        # An emergency SELL that was seen filled: the stop of the holding it
        # sold out. After every close has been advanced, and unable to stop
        # the repair of the other holdings' stops below.
        try:
            marked = self.intents.all(
                kind='CLOSE', where=lambda intent: intent['payload'].get('stop_after_fill') in ('due', 'part'))
        except Exception:
            logging.exception('auto-executor: the stops of filled emergency SELLs could not be looked up; '
                              'asked again at the next management pass')
            marked = []
        for intent in marked:
            self._isolated('stop after emergency fill', intent, self._stop_after_emergency_fill)
        for strategy, conid, _qty, _entry, _protective in self.state.all_open():
            try:
                self._ensure_protective(strategy, int(conid))
            except Exception:
                logging.exception('auto-executor: stop repair failed for %s/%s; other holdings continue',
                                  strategy, conid)
        self._record_exit_policies()
        self._load_open_view()

    def _record_exit_policies(self) -> None:
        """Write the exit policies the runtime handed over into their
        holdings' rows, once each (``record_exit_policy``).

        On the worker, at the end of a management pass that passed the account
        gate, after every close and stop of the pass. It only records: nothing
        in this pass is evaluated on it, and a write that fails is said and
        asked for again by the runtime's next hand-over.
        """
        with self._view_lock:
            handed = self._volatile('_exit_policies_handed', dict)
            pending = list(handed.items())
            handed.clear()
        if self._account_frozen() is not None:
            return
        failed = self._volatile('_exit_policy_failures_said', set)
        for (strategy, conid), (epoch, seconds, session_tz) in pending:
            try:
                if self.state.record_exit_policy(strategy, conid, epoch, seconds, session_tz):
                    with self._view_lock:
                        self._volatile('_exit_policies_recorded_here', set).add((strategy, conid, epoch))
                    logging.info(
                        'auto-executor: the exit policy of %s conId %s is recorded with the holding: %gs bars, '
                        'session %s (the interval and session of the strategy loaded under its name). From the '
                        'next start of the strategy service its time exits are evaluated on them when no '
                        'strategy is loaded under its name', strategy, conid, seconds, session_tz)
                failed.discard((strategy, conid))
            except Exception:
                if (strategy, conid) not in failed:     # the runtime hands it over again every second
                    failed.add((strategy, conid))
                    logging.warning('auto-executor: the exit policy of %s conId %s could not be recorded with the '
                                    'holding; it is asked for again while its strategy is loaded', strategy, conid,
                                    exc_info=True)

    def _isolated(self, what: str, intent: dict, step: Callable[[dict], Any]) -> None:
        try:
            if ((intent.get('strategy'), intent.get('conid'))
                    in self._volatile('_reconcile_failed_keys', set)):
                # An intent of this key could not be reconciled in this pass
                # (_reconcile_intents). The pass used to stop there: nothing is
                # advanced, finished or cancelled for the key here now either.
                return
            step(intent)
        except Exception:
            logging.exception('auto-executor: %s failed for %s/%s (intent %s); other holdings continue',
                              what, intent.get('strategy'), intent.get('conid'), intent.get('intent_id'))

    # Retry spacing after a clean refusal, per (kind, strategy, conid). A
    # refused close or stop is retried — that is the point — but it used to be
    # retried on EVERY management pass: a new intent, a new proposal and a
    # cancel/replace of the stop each second for as long as the cause lasted.
    RETRY_BACKOFF_S = (0.0, 5.0, 10.0, 20.0, 40.0, 60.0)   # first retry is immediate

    def _retry_blocked(self, kind: str, strategy: str, conid: int) -> bool:
        entry = self._volatile('_retry_backoff', dict).get((kind, strategy, int(conid)))
        return entry is not None and time.monotonic() < entry[1]

    def _retry_failed(self, kind: str, strategy: str, conid: int) -> None:
        table = self._volatile('_retry_backoff', dict)
        failures = table.get((kind, strategy, int(conid)), (0, 0.0))[0] + 1
        delay = self.RETRY_BACKOFF_S[min(failures, len(self.RETRY_BACKOFF_S)) - 1]
        table[(kind, strategy, int(conid))] = (failures, time.monotonic() + delay)

    def _retry_cleared(self, kind: str, strategy: str, conid: int) -> None:
        self._volatile('_retry_backoff', dict).pop((kind, strategy, int(conid)), None)

    def _claim_overflow_exits(self):
        if self._account_refusal() is not None:
            return
        with self._view_lock:
            pending = list(self._exit_overflow.items())
        for key, work in pending:
            if self.kill_switch:
                with self._view_lock:
                    if self._exit_overflow.get(key) is work:
                        self._exit_overflow.pop(key, None)
                continue
            reason = 'SELL signal (queue overload)'
            try:
                self._execute_close(work.strategy_name, work.conid, work.bar_ts, 0.0, reason)
            except ExecutorAccountMismatch:
                raise       # an account switch is not a storage failure: no emergency exit is filed
            except Exception:
                self._remember_emergency_exit(work.strategy_name, work.conid, work.bar_ts,
                                              f'{reason}; journal unavailable')
            with self._view_lock:
                if self._exit_overflow.get(key) is work:
                    self._exit_overflow.pop(key, None)
        with self._view_lock:
            pending_bars = list(self._bar_overflow.items())
        for key, bar_work in pending_bars:
            # Trusted retained policy remains independent of the signal kill
            # switch. Claim observed progress only on this execution worker.
            self._process_bar(bar_work)
            with self._view_lock:
                if self._bar_overflow.get(key) is bar_work:
                    self._bar_overflow.pop(key, None)

    def _reconcile_once(self):
        if self._reconciled:
            return
        if self._account_refusal() is not None:
            return
        self._reconcile_intents()
        open_rows = self.state.all_open()
        if not open_rows:
            self._reconciled = True
            return
        try:
            broker, complete = self._position_snapshot()
        except ExecutorAccountMismatch:
            raise
        except Exception as exc:
            logging.warning('auto-executor: reconciliation pending (broker unavailable: %s)', exc)
            return
        if not complete:
            return
        failed_keys = self._volatile('_reconcile_failed_keys', set)
        for strategy, conid, qty, _entry, protective_id in open_rows:
            if (strategy, int(conid)) in failed_keys:
                continue    # an intent of this key could not be reconciled in this pass: not retired on a read
            held = broker.get(int(conid), 0.0)
            if not math.isfinite(held):
                continue
            if held <= 0:
                # Pending entry fills may arrive after this position snapshot.
                if self.intents.all(strategy=strategy, conid=int(conid), kind='OPEN', active=True):
                    continue
                # ...and a fill that was APPLIED after it leaves no active
                # intent to say so. Absence is destructive (attribution is
                # stripped and nothing restores it), so it is only believed on
                # a read taken after the intents above were reconciled.
                if not self._confirmed_absent(int(conid)):
                    continue
                if not self._owned_stops_ended(strategy, int(conid), protective_id, _entry):
                    continue
                self.state.record_close(strategy, int(conid), 'CLOSED_EXTERNALLY',
                                        'complete broker snapshot confirms position absent')
        self._load_open_view()
        self._reconciled = True

    def _owned_stops_ended(self, strategy: str, conid: int, tracked, entry=None) -> bool:
        """May the holding be retired as closed externally? Only when every
        stop the executor owns for the pair has been cancelled and seen ended
        (owner decision 20; BUG-16).

        Called once the position is confirmed absent (_confirmed_absent: a
        fresh complete read, outside the fill grace) and nowhere earlier. The
        tracked stop is cancelled first, exactly as it always was. Then, on a
        COMPLETE order snapshot only: every working stop of the trader's
        snapshot that is the strategy's own (_own_live_protectives - not one
        another client placed under its name, not one the operator released)
        and every order of the pair's active PROTECTIVE intents. Each cancel
        is asked through _cancel_protective, the failed ones included, and the
        answer is True only when a complete snapshot then shows none of them
        working and no PROTECTIVE intent of the pair is still active.

        False keeps the holding OPEN - it is asked again at the next
        management pass - and says why once per holding and cause, at WARNING,
        with the orders and the operator's way out. Nothing but stops over a
        position the broker no longer reports is cancelled here: a resting
        close order of the holding is not touched.

        An account-wide order snapshot that is INCOMPLETE, or that cannot be
        read at all, is not a reason to
        wait: the decision says "waits for each cancel", and no cancel is
        outstanding then. The answer is what it was before the decision - the
        tracked stop's own cancel decides, no other stop is listed or asked
        from that read - and what could not be shown is said once at WARNING.
        A holding kept OPEN over nothing is not harmless: shares of the
        instrument that reach the account meanwhile (another strategy's entry,
        the operator's) are taken for its own - protected in its name, sold by
        its next SELL, and the other strategy's exit deferred behind that
        stop - and it is then never retired (review of 2026-12-15).
        """
        context = 'externally closed position'
        by_hand = ('`mmr orders` shows what is working in the strategy\'s name and `mmr cancel ORDER_ID` cancels '
                   'one; a stop the broker no longer reports is released with `mmr reservations settle INTENT '
                   'CLIENT_ID ORDER_ID --reason "..." --attest` and `mmr strategies resolve-intent INTENT '
                   f'--reason "..." --attest` (`mmr strategies intents --strategy {strategy} --conid {conid}` '
                   'lists the intents)')

        def waits(cause, sentence, way_out=by_hand):
            self._warn_once(('retirement-waits', strategy, int(conid), str(entry), cause), logging.warning,
                            'auto-executor: %s conId %s is absent from a complete broker position read and the '
                            'holding is NOT retired as closed externally: %s. The holding stays OPEN (the strategy '
                            'opens nothing new on the instrument meanwhile) and this is asked again on every '
                            'management pass. %s', strategy, conid, sentence, way_out)
            return False

        def unlisted(cause, sentence):
            self._warn_once(('retired-unlisted', strategy, int(conid), str(entry), cause), logging.warning,
                            'auto-executor: %s conId %s is absent from a complete broker position read and the '
                            "holding is retired as closed externally, while the trader's account-wide order "
                            'snapshot is incomplete (%s): %s. A stop in the strategy\'s name may still be working '
                            'with no position behind it - it sells short if it triggers. `mmr orders` shows what '
                            'is working in the strategy\'s name and `mmr cancel ORDER_ID` cancels one; `mmr status` '
                            "shows the trader's link to IB", strategy, conid, self._incomplete_read_words(), sentence)
            return True

        def order_list():
            try:
                return self._execution_snapshot()
            except Exception:       # a list that cannot be read at all is an incomplete one
                return {'complete': False}

        try:
            tracked_ended = self._cancel_protective(strategy, conid, tracked, context)
            snapshot = order_list()
            if not snapshot.get('complete', False):
                # No sentence of decision 20 covers an order list that cannot
                # be read: as before it, the tracked stop's cancel decides.
                if not tracked_ended:
                    return waits(('cancel', (int(tracked),) if tracked else ()), (
                        'the cancel of protective stop order(s) '
                        f"{tracked or 'of the holding'} is not confirmed, so a stop "
                        'may still be working with no position behind it'))
                return unlisted('order-read', (
                    'the other stops working in the strategy\'s name could not be listed and none of them was '
                    'asked to cancel (the stop the holding tracks'
                    + (f', {tracked}, was cancelled' if tracked else ': none') + ')'))
            own = self._own_live_protectives(self._get_sdk(), strategy, conid)
            for protective in self.intents.all(strategy=strategy, conid=conid, kind='PROTECTIVE', active=True):
                ids = protective['payload'].get('order_ids', [])
                if protective['payload'].get('attribution_unresolved') or not ids or not all(
                        isinstance(oid, int) and not isinstance(oid, bool) and oid > 0 for oid in ids):
                    # a lost acknowledgment, a legacy zero ID or unproven fill
                    # ownership: a stop may be working that has no number here
                    return waits(('stop-attempt', protective['intent_id']), (
                        f"the protective stop attempt {protective['intent_id']} ({protective['status']}, order(s) "
                        f"{', '.join(str(oid) for oid in ids) or 'none on record'}) "
                        + ('has fills whose ownership is not resolved' if ids else 'has no order number on record')
                        + ': a stop may be working at the broker with no position behind it'),
                        self._release_commands(strategy, conid, protective['intent_id']))
                for oid in ids:
                    if oid not in own:
                        own.append(oid)
            # Every cancel is asked, also when an earlier one is not confirmed;
            # the tracked stop was asked above and is not asked twice in a pass.
            unconfirmed = [int(tracked)] if tracked and not tracked_ended else []
            unconfirmed += [oid for oid in own if not (tracked and oid == int(tracked))
                            and not self._cancel_protective(strategy, conid, oid, context)]
            if unconfirmed or not tracked_ended:
                return waits(('cancel', tuple(unconfirmed)), (
                    'the cancel of protective stop order(s) '
                    f"{', '.join(str(oid) for oid in unconfirmed) or 'of the holding'} is not confirmed, so a stop "
                    'may still be working with no position behind it'))
            snapshot = order_list()
            if not snapshot.get('complete', False):
                # every cancel asked above is confirmed: nothing is waited for
                return unlisted('order-read-after-cancel', (
                    f"its protective stop order(s) {', '.join(str(oid) for oid in own) or 'none'} were cancelled "
                    'and each cancel confirmed, and it could not be shown afterwards that no other stop is left'))
            left = self._own_live_protectives(self._get_sdk(), strategy, conid)
            active = [intent['intent_id'] for intent in
                      self.intents.all(strategy=strategy, conid=conid, kind='PROTECTIVE', active=True)]
            if left or active:
                return waits(('left', tuple(left), tuple(active)), (
                    f"protective stop order(s) {', '.join(str(oid) for oid in left) or 'none'} are still working "
                    f"and stop attempt(s) {', '.join(active) or 'none'} are still unresolved after the cancels"))
            return True
        except Exception as exc:
            logging.warning('auto-executor: %s conId %s is not retired as closed externally yet (its stops could '
                            'not be read: %s)', strategy, conid, exc)
            return False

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
        defs = sdk.resolve(conid, sec_type='')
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

    def _held_contract(self, conid: int):
        """The contract of the broker's own record of a position under exactly
        ``conid``, or None.

        Only from a COMPLETE position read that lists a finite, non-zero
        position under that conId, and only where the trader's snapshot
        carries the record's contract (of that same conId). Anything else -
        an incomplete read, no such row, a zero or unreadable size, an SDK
        without the snapshot, a read that raises - is None: the caller then
        does what it did before there was a record to ask."""
        try:
            if not callable(getattr(self._get_sdk(), 'execution_snapshot', None)):
                return None
            snapshot = self._execution_snapshot()
            if not snapshot.get('positions_complete', False):
                return None
            raw = snapshot.get('positions')
            rows = raw.to_dict('records') if hasattr(raw, 'to_dict') else (raw or [])
            for row in rows:
                if int(row['conId']) != int(conid):
                    continue
                quantity = float(row['position'])
                contract = row.get('contract')
                if (math.isfinite(quantity) and quantity != 0
                        and int(getattr(contract, 'conId', 0) or 0) == int(conid)):
                    return contract
        except Exception:
            return None
        return None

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
        """Report why opening freshness cannot be verified, once per owner.

        The decision gate refuses opens until both a datable bar timestamp
        and a known interval are available. Exit authority is unaffected.
        """
        reason = None
        if not math.isfinite(work.bar_size_seconds) or work.bar_size_seconds <= 0:
            reason = (f'bar interval unknown (bar_size_seconds='
                      f'{work.bar_size_seconds!r})')
        elif age is None or not math.isfinite(age):
            reason = f'bar timestamp not datable (bar_ts={work.bar_ts!r})'
        if reason is None:
            return
        key = (work.strategy_name, work.conid)
        if self._stale_gate_warned.get(key) == reason:
            return
        self._stale_gate_warned[key] = reason
        logging.warning(
            'auto-executor: STALE-BAR INPUT UNAVAILABLE for %s conId %s — %s. '
            'Opens are refused until bar freshness can be verified.',
            work.strategy_name, work.conid, reason)

    def _process_signal(self, work: SignalWork):
        if self.kill_switch:
            # The human-owned signal contract makes the global switch apply
            # to SELL signals too. Storage degradation cannot override it;
            # independent pending/time-exit management has its own lifecycle.
            logging.info('auto-executor: signal suppressed by %s', self.KILL_SWITCH_ENV)
            return
        self._snapshot_cache = None
        refusal = self._account_refusal()
        if refusal is not None:
            self._say_signal_refused_for_account(work, refusal)
            return
        try:
            return self._process_signal_durable(work)
        except AutoExecutionError:
            raise
        except Exception as exc:
            if work.action != Action.SELL:
                self._say_entry_unrecorded(work, exc)
                raise  # Opens require readable execution state.
            self._remember_emergency_exit(work.strategy_name, work.conid, work.bar_ts,
                                          'SELL signal (local state unavailable)')
            self._retry_emergency_exits()

    def _say_signal_refused_for_account(self, work: SignalWork, refusal: str) -> None:
        """One 'refused' decision row for a signal - BUY and SELL alike - that
        reached an executor whose holdings belong to another account. A row
        that cannot be written is not an error of the signal."""
        action = 'BUY' if work.action == Action.BUY else 'SELL'
        logging.warning('auto-executor: %s conId %s %s refused: %s',
                        work.strategy_name, work.conid, action, refusal)
        try:
            self.state.log_decision(work.strategy_name, work.conid, work.bar_ts, action, 'refused', refusal)
        except Exception:
            logging.debug('auto-executor: the refused signal could not be recorded', exc_info=True)

    def _say_entry_unrecorded(self, work: SignalWork, exc: Exception) -> None:
        """One 'refused' decision row and one ERROR for a BUY that an
        exception dropped BEFORE its record existed (BUG-318).

        Nothing is decided here: the caller re-raises the same exception
        whatever happens in this method, and it is reached for no SELL. An
        entry whose intent exists gets no row - an order may be at the broker
        and the intent says what became of it; 'refused' would be false. The
        intent is known by the bar it carries. Any failure in here (the intent
        journal cannot be read, the decision log cannot be written) leaves the
        caller's traceback as the only record, as it was before.

        When the exception IS the decision log's store failing (a DuckDB
        IOException - for a file another process holds, raised only after
        execute_atomic's 55-110 s of retries), the line is said and the row
        is not attempted: it could not be written, and trying would wait that
        budget a second time on the one worker thread, in front of every exit
        queued behind this BUY. The journal's FILE is not asked then either:
        what holds one of the executor's files can hold the other, and a held
        journal is 5 s more in front of the same exits. Whether the entry's
        record exists is answered from what this process last saw of the
        journal, which costs no wait and is the whole journal as far as this
        entry goes - the worker reads all of it before any signal reaches
        this handler (_reconcile_once), and an intent claimed since was
        remembered when it was written. When the exception is the intent
        journal's own (a SQLite OperationalError - a held journal, after its
        5 s), the journal is not read again for the same reason, and nothing
        is said.
        """
        try:
            if work.action != Action.BUY:
                return
            if isinstance(exc, sqlite3.OperationalError):
                return
            store_failed = isinstance(exc, duckdb.IOException)
            bar = timestamp_text(work.bar_ts)
            if store_failed:
                key = (work.strategy_name, int(work.conid), 'OPEN')
                openings = [intent for intent in self.intents.cached()
                            if (intent['strategy'], int(intent['conid']), intent['kind']) == key]
            else:
                openings = self.intents.all(strategy=work.strategy_name, conid=work.conid, kind='OPEN')
            if any(intent['payload'].get('bar_ts') == bar for intent in openings):
                return
            reason = unrecorded_entry_reason(work, exc)
            logging.error('auto-executor: %s conId %s BUY %s', work.strategy_name, work.conid, reason)
            if store_failed:
                return
            self.state.log_decision(work.strategy_name, work.conid, work.bar_ts, 'BUY', 'refused', reason)
        except Exception:
            logging.debug('auto-executor: a dropped entry could not be recorded', exc_info=True)

    def _process_signal_durable(self, work: SignalWork):
        self._snapshot_cache = None
        key = (work.strategy_name, work.conid)
        self._reconcile_intents(*key)
        pos = self.state.open_position(work.strategy_name, work.conid)
        if pos is None:
            # Retire fulfilled requests before a new unrelated entry can
            # inherit them. Unknown openings keep their exit request alive.
            for closing in self.intents.all(strategy=key[0], conid=key[1], kind='CLOSE'):
                self._finish_close_request(closing)
        held_qty = pos['quantity'] if pos else 0.0
        if (work.action == Action.SELL and not self.kill_switch
                and self.intents.all(strategy=work.strategy_name, conid=work.conid, kind='OPEN', active=True)):
            self._execute_close(work.strategy_name, work.conid, work.bar_ts, held_qty,
                                reason='SELL signal (including pending entry)')
            return
        now = dt.datetime.now().timestamp()
        cooldown_active = ((now - self._last_exec.get(key, 0.0)) < self.cooldown_seconds
                           or self.intents.submitted_recently(*key, self.cooldown_seconds))

        # Missing timestamp/interval evidence refuses opens. Explain the
        # unavailable input once per owner instead of repeating every bar.
        age = bar_age_seconds(work.bar_ts, self._now_utc())
        self._warn_if_stale_gate_inert(work, age)

        already_executed_bar = self.state.executed_for_bar(
            work.strategy_name, work.conid, work.bar_ts)
        directive = decide_signal(
            work,
            kill_switch=self.kill_switch,
            paper_trading=self.paper_trading,
            held_qty=held_qty,
            already_executed_bar=already_executed_bar,
            cooldown_active=cooldown_active,
            bar_age_seconds=age,
            stale_bar_multiple=self.stale_bar_multiple,
            live_armed=self.live_armed,
            held_lots=pos['lots'] if pos else 0,
        )

        if directive.kind == 'open' and work.action == Action.BUY:
            # OPENS ONLY (owner decision 14a). The decision above was made on
            # this executor's own flag, as it always was; a BUY it would not
            # open has cost no call. For one it would, the trader is asked
            # which account and mode the order would be placed under: paper
            # rules need the trader to state paper on a paper account as well.
            # A SELL never comes through here.
            rules, why = self._opening_rules()
            if rules == 'unreadable':
                logging.info('auto-executor: %s conId %s %s — refused: %s',
                             work.strategy_name, work.conid, work.action, why)
                self.state.log_decision(work.strategy_name, work.conid, work.bar_ts,
                                        'BUY', 'refused', why)
                return
            if rules == 'live' and self.paper_trading:
                # Decided again under live rules: the arm is required and a
                # paper_only strategy does not open, in today's words.
                directive = decide_signal(
                    work,
                    kill_switch=self.kill_switch,
                    paper_trading=False,
                    held_qty=held_qty,
                    already_executed_bar=already_executed_bar,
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
                if work.deployment_generation and (self.authority_check is None or not
                        self.authority_check(work.strategy_name, work.deployment_generation)):
                    self.state.log_decision(work.strategy_name, work.conid, work.bar_ts,
                                            'BUY', 'refused', 'deployment authority revoked')
                    return
                unresolved = self.intents.all(strategy=work.strategy_name, conid=work.conid, active=True)
                pending_successor = any(
                    self._close_request_pending(intent, pos)
                    for intent in self.intents.all(strategy=key[0], conid=key[1], kind='CLOSE')
                    if intent['status'] in TERMINAL)
                with self._view_lock:
                    emergency_pending = key in self._emergency_exits
                if emergency_pending or pending_successor or any(intent['kind'] != 'PROTECTIVE' or intent['status'] != 'WORKING'
                                            for intent in unresolved):
                    self.state.log_decision(work.strategy_name, work.conid, work.bar_ts,
                                            'BUY', 'skip', 'unresolved execution intent reserves exposure')
                    return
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
            log = logging.warning if isinstance(ex, OutsideRegularSession) else logging.error
            if isinstance(ex, PositionReadGap):
                # Refused on every bar while the gap lasts (the row below);
                # said once, until _execute_open sees a read without it.
                self._warn_once(('position-read', work.strategy_name, work.conid), log,
                                'auto-executor: refused %s conId %s: %s (said once until a position read '
                                'without the gap)', work.strategy_name, work.conid, ex)
            else:
                log('auto-executor: refused %s conId %s: %s',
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
        now = time.time()
        submitted = [intent for intent in
                     self.intents.all(strategy=work.strategy_name, kind='OPEN')
                     if intent['status'] != 'REJECTED']
        opens_today = 0
        opens_hour = 0
        if work.manifest_max_opens_per_day is not None:
            since = now - 86400
            recent = {intent['intent_id'] for intent in submitted
                      if max(intent['payload'].get('submitted_at', 0.0),
                             intent['payload'].get('receipt_observed_at', 0.0)) >= since}
            opens_today = self.state.count_opens_since(
                work.strategy_name, dt.datetime.fromtimestamp(since),
                submitted_intent_ids=recent)
        if work.manifest_max_opens_per_hour is not None:
            since = now - 3600
            recent = {intent['intent_id'] for intent in submitted
                      if max(intent['payload'].get('submitted_at', 0.0),
                             intent['payload'].get('receipt_observed_at', 0.0)) >= since}
            opens_hour = self.state.count_opens_since(
                work.strategy_name, dt.datetime.fromtimestamp(since),
                submitted_intent_ids=recent)
        return check_manifest(work, directive, opens_today, opens_hour)

    def _execute_open(self, work: SignalWork, directive: Directive):
        position = self.state.open_position(work.strategy_name, work.conid)
        if position is not None and position.get('ownership_epoch') is None:
            raise AutoExecutionError(
                'cannot add exposure while strategy ownership requires reconciliation')
        # OPENS ONLY (owner decision 59). What the read below says about
        # itself is asked for: set by _position_snapshot, and None - "states
        # nothing", read as it always was - for a read that does not say.
        self._position_read_stated = None
        broker, _complete = self._position_snapshot()
        gap = position_read_gap(broker, self._position_read_stated)
        if gap is not None:
            raise PositionReadGap(f'{gap}: an automated entry is not sent on it')
        self._volatile('_env_warned', set).discard(('position-read', work.strategy_name, work.conid))
        observed = broker.get(work.conid)
        if observed is not None and observed < 0:
            raise AutoExecutionError('long-only automated entry cannot overlap an existing broker short position')
        ident = self._resolve_exact(work.conid)
        # OPENS ONLY. IB holds a market order sent outside the regular session
        # until the next one opens: an entry decided on the day's last bar, or
        # after a 13:00 early close, filled the next morning (or on Monday) on
        # a signal nobody would still act on. The stale-bar gate cannot see
        # this — the bar is fresh, it is the ORDER that would be stale. Judged
        # on the listing venue the conId just resolved to; a daily bar, a
        # round-the-clock instrument and an unmapped venue are outside the rule
        # (trader.data.market_session.intraday_open_refusal). Closes never
        # come through here.
        outside = intraday_open_refusal(work.bar_ts, work.bar_size_seconds,
                                        ident['exchange'], sec_type=ident['sec_type'])
        if outside is not None:
            raise OutsideRegularSession(outside)
        # ... and the instant the order is SENT (owner decision 45, BUG-20).
        # A bar is dispatched by the first tick AFTER it ends and the
        # stale-bar gate admits one up to three intervals old: a bar that
        # ended inside the session can be acted on after the bell. Second, so
        # that the bar-end rule's own refusal stays what it is; before any
        # intent or proposal exists. Opens only.
        late = send_open_refusal(self._now_utc(), work.bar_size_seconds,
                                 ident['exchange'], sec_type=ident['sec_type'])
        if late is not None:
            raise OutsideRegularSession(late)
        self._say_exit_rule_note(work)
        self._say_unreadable_probability(work, directive)
        payload = dict(bar_ts=timestamp_text(work.bar_ts), quantity=directive.quantity,
                       amount=work.trade_amount if not directive.quantity and work.trade_amount > 0 else None,
                       probability=max(0.0, min(1.0, work.probability)), risk=work.risk,
                       close_by_time=work.close_by_time.isoformat() if work.close_by_time else None,
                       max_hold_bars=work.max_hold_bars, bar_size_seconds=work.bar_size_seconds,
                       session_tz=str(getattr(work.bar_ts, 'tzinfo', None) or 'UTC'),
                       deployment_generation=work.deployment_generation, ident=ident)
        intent = self.intents.create(work.strategy_name, work.conid, 'OPEN', payload)
        # The durable reservation precedes even proposal creation. A crash in
        # propose/approve cannot make a restart mistake this instrument for flat.
        self._submit_intent(intent)
        self._ensure_protective(work.strategy_name, work.conid)

    def _say_exit_rule_note(self, work: SignalWork) -> None:
        """Say what the entry's record is about to lose of its ``close_by_time``.

        The record below writes the rule as ``value.isoformat() if value else
        None``: a value that is no time and is empty or zero becomes "no time
        rule", and a time of day that names a zone is written without it and
        read on the session clock. Neither is refused and neither is changed
        here; ``signal_codec.close_by_time_note`` words what happens, and it
        is logged once per strategy, instrument, level and value. A strategy
        run in its own process had this said by that process: what crosses
        from there is already none, or a time without a zone, and gets no
        second line. A report must not cost the entry, so nothing raised here
        leaves this method.
        """
        try:
            note = close_by_time_note(work.close_by_time, work.bar_ts)
            if note is None:
                return
            self._warn_once(('exit_rule_note', work.strategy_name, work.conid, note['level'], note['value']),
                            logging.error if note['level'] == 'ERROR' else logging.warning,
                            'auto-executor: %s conId %s: %s (once for this value)',
                            work.strategy_name, work.conid, note['text'])
        except Exception:
            pass

    def _say_unreadable_probability(self, work: SignalWork, directive: Directive) -> None:
        """One ERROR when an entry is about to be SIZED from a probability that
        is not a finite number.

        The record below clamps the probability with ``max(0.0, min(1.0, p))``,
        which gives 1.0 for a NaN and for +infinity and 0.0 for -infinity, and
        an entry that states neither a quantity nor a fixed amount is sized by
        the result. What size such an entry SHOULD get is the owner's
        (decision 176); this names the number and the confidence it is sized
        as, once per strategy, instrument and value, and changes neither. Only
        a strategy run in-process can hand over such a number: one cannot
        cross from a strategy's own process. Nothing raised here leaves this
        method; a probability that is no number at all fails in the clamp as
        it always did.
        """
        try:
            probability = work.probability
            if isinstance(probability, bool) or not isinstance(probability, (int, float)):
                return
            if math.isfinite(probability) or directive.quantity or work.trade_amount > 0:
                return
            self._warn_once(('unreadable_probability', work.strategy_name, work.conid, repr(probability)),
                            logging.error,
                            'auto-executor: %s conId %s: probability=%r is not a finite number: the entry states '
                            'no quantity and no fixed amount and is sized as confidence %s (once for this value)',
                            work.strategy_name, work.conid, probability, max(0.0, min(1.0, probability)))
        except Exception:
            pass

    def _submit_intent(self, intent):
        sdk = self._get_sdk()
        payload = intent['payload']
        action = 'BUY' if intent['kind'] == 'OPEN' else 'SELL'
        # How a failure is filed is decided by the pure, contracted
        # trader.trading.submission_outcome: an opening or a close.
        kind = 'OPEN' if action == 'BUY' else 'CLOSE'
        ident = payload['ident']
        # The close spacing this function arms for a close that failed before
        # approval (BUG-42, in the handler below) is the HOLDING's whose close
        # failed, as the count beside it is. A holding sold by the emergency
        # close never has an accepted SELL of its own to clear it, so the
        # failures stayed counted against the next holding of the strategy
        # and instrument: its first close that the trader refused cleanly was
        # retried ten seconds later (up to a minute), where it was retried at
        # the next pass. It ends where that holding is seen to be over:
        #  - a CLOSE of another holding comes through here, or
        #  - an OPEN for the pair comes through here and the holding the
        #    spacing was armed for is not open. This is where the NEXT holding
        #    begins. A close asked for before that holding's fill can be read
        #    never comes through here first: its request is taken up by
        #    _finish_close_request, which honours the spacing, and waited out
        #    the deadline of the holding before it (three seconds after a
        #    hand-over, up to a minute after a longer streak), where it went
        #    out at the pass that read the fill. An add to the holding the
        #    spacing was armed for clears nothing.
        # A holding that cannot be read is not taken for the one that was
        # spaced: an exit is not held back on a guess.
        spaced_for = self._volatile('_close_spacing_epoch', dict)
        spaced_key = (intent['strategy'], int(intent['conid']))
        if spaced_key in spaced_for:
            if kind == 'CLOSE':
                same_holding = spaced_for[spaced_key] == payload.get('ownership_epoch')
            else:
                try:
                    held = self.state.open_position(intent['strategy'], intent['conid'])
                    same_holding = held is not None and held.get('ownership_epoch') == spaced_for[spaced_key]
                except Exception:
                    same_holding = False
            if not same_holding:
                del spaced_for[spaced_key]
                self._retry_cleared('close', intent['strategy'], intent['conid'])
        self.intents.update(intent, status='SUBMITTING', submitted_at=time.time())
        if intent['status'] in TERMINAL:
            # The store holds this intent as finished and keeps it finished
            # (owner decision 64): the write above was not taken. Nothing is
            # proposed or approved under it. An order sent under an intent
            # whose status can no longer leave final would never be read
            # again - its fills would not reach the holding. One executor
            # never hands a finished intent in here (an opening comes straight
            # from `create`, a close is checked at the top of _advance_close),
            # so this is another writer on the journal; a close's durable
            # request gets a new intent at the next pass.
            logging.warning('auto-executor: %s intent %s for %s conId %s is %s in the journal - finished by another '
                            'writer after this pass read it - and stays finished: nothing is proposed or sent '
                            'under it%s', intent['kind'], intent['intent_id'], intent['strategy'], intent['conid'],
                            intent['status'],
                            '; the exit request is taken up under a new intent at the next pass'
                            if action == 'SELL' else '')
            return
        approve_started = False
        # The proposal this attempt has in hand, if any: None until one is read
        # from the intent or created. Bound here, before the `try`, so that the
        # name is defined for its handler whatever raised first.
        proposal_id = None
        # Did THIS attempt create a proposal? Only such a proposal is the
        # executor's to withdraw when the opening is abandoned before approval
        # (BUG-13): never a number read from the intent, whose proposal an
        # earlier attempt may have put to an approver.
        proposed_here = False
        try:
            proposal_id = payload.get('proposal_id')
            if proposal_id is not None and self._recorded_proposal_is_foreign(intent, proposal_id):
                # The number this intent recorded names a proposal that was
                # not created for it (BUG-82). That row is somebody else's and
                # is neither approved nor rejected. The request itself stands:
                # the number is dropped - kept for the record - and a proposal
                # is created for this intent now, in the same pass.
                foreign = list(payload.get('foreign_proposal_ids') or []) + [proposal_id]
                self.intents.update(intent, proposal_id=None, resume_approval=False, foreign_proposal_ids=foreign)
                # update() rebinds intent['payload']: the alias taken above
                # still holds the number and still says resume_approval.
                payload = intent['payload']
                proposal_id = None
            if proposal_id is None:
                proposal_id, _leverage, _snap = sdk.propose(
                    symbol=ident['symbol'], action=action, quantity=payload.get('quantity'),
                    amount=payload.get('amount'), confidence=payload.get('probability', 1.0),
                    reasoning=f"auto-executed {'open' if action == 'BUY' else 'close'} for {intent['strategy']}: {payload.get('reason', 'signal')}",
                    source=f"strategy:{intent['strategy']}",
                    metadata={'auto_executed': True, 'strategy': intent['strategy'],
                              'conid': intent['conid'], 'con_id': intent['conid'],
                              'risk_level': payload.get('risk', 0.0),
                              'bar_ts': payload['bar_ts'], 'close_reason': payload.get('reason'),
                              'client_intent_id': intent['intent_id']},
                    sec_type=ident['sec_type'], exchange=ident['exchange'], currency=ident['currency'])
                proposed_here = True
                if action == 'SELL':
                    # A proposal exists for this holding's close: the count of
                    # closes for which none could be created starts again.
                    self._retry_cleared(f"close-propose:{intent['payload'].get('ownership_epoch')}",
                                        intent['strategy'], intent['conid'])
                self.intents.update(intent, proposal_id=int(proposal_id))
            if action == 'BUY':
                generation = payload.get('deployment_generation', '')
                authority = not generation or (self.authority_check is not None and
                                               self.authority_check(intent['strategy'], generation))
                # The trader is asked again here, just before approval, only
                # when nothing local has already refused: what it states NOW
                # decides whether this opening needs the live arm (owner
                # decision 14a). Unreadable is a refusal. Opens only - a
                # close's action is SELL and never reaches this block.
                revoked = not authority or self.kill_switch or not self._opening_still_permitted()
                # The identity read above can block while a runtime retires.
                # Recheck the grant across that boundary before approving.
                if not revoked and generation and self.authority_check is not None:
                    authority = self.authority_check(intent['strategy'], generation)
                    revoked = not authority
                # ... and the instant is judged once more (owner decision 45,
                # BUG-20): the proposal's sizing since _execute_open judged it
                # can take seconds, and an opening sized across the bell would
                # be held by IB until the next session. Asked only when
                # nothing above has refused; ended exactly as a revoked
                # authority is. Opens only - see above.
                late = None if revoked else send_open_refusal(
                    self._now_utc(), payload.get('bar_size_seconds'), ident['exchange'], sec_type=ident['sec_type'])
                if revoked or late is not None:
                    stopped = 'opening authority revoked before approval' if late is None else f'not sent: {late}'
                    left: list[tuple[Optional[int], str]] = []
                    if proposed_here:
                        # The proposal first, the intent second. Left PENDING,
                        # the proposal just created stays approvable for its
                        # lifetime, and whoever approves it places a BUY under
                        # this intent's id that no holding will ever own
                        # (BUG-13; the owner's answer of 2026-12-15: withdraw
                        # it). A process that stops between the two writes
                        # leaves a SUBMITTING intent whose proposal is
                        # REJECTED: a restart resolves it.
                        left = self._withdraw_unapproved_proposals(intent, stopped)
                    reached = [(number, status) for number, status in left
                               if number is not None and status not in ('missing', 'unreadable')
                               and approval_reached(status)]
                    if reached:
                        # The withdrawal came too late: a proposal of this
                        # intent has been claimed for approval by somebody
                        # else, and its order may be on its way under this
                        # intent's id (owner decision 18: "an open stays
                        # unresolved while its proposal was claimed
                        # elsewhere"). Filed REJECTED the key would read as
                        # free and the fill would never be attributed. Filed
                        # UNKNOWN the order is adopted by its receipt when it
                        # appears, and the intent is retired on a later pass
                        # once the trader's journal shows its claim ended with
                        # nothing reserved (_resolve_unsubmitted_open).
                        claimed = ', '.join(f'proposal #{number} is {status}' for number, status in reached)
                        self.intents.update(
                            intent, status='UNKNOWN',
                            error=f'{stopped}, but {claimed}: claimed for '
                                  f'approval elsewhere, its order may be on its way')
                        logging.warning('auto-executor: %s conId %s BUY - opening stopped before approval, but %s '
                                        '(claimed for approval elsewhere): intent %s stays UNKNOWN and reserves the '
                                        'instrument until that order appears or the trader\'s journal shows the '
                                        'claim ended with nothing reserved',
                                        intent['strategy'], intent['conid'], claimed, intent['intent_id'])
                        return
                    self.intents.update(intent, status='REJECTED', error=stopped)
                    # Said and recorded like every other refused opening
                    # (BUG-328): until now this one left no log line and no
                    # row in the decisions `mmr strategies signals` shows.
                    self._say_opening_stopped_before_approval(
                        intent, proposal_id,
                        late if late is not None
                        else 'its deployment authority was withdrawn' if not authority
                        else f'the kill switch ({self.KILL_SWITCH_ENV}) was set' if self.kill_switch
                        else f'the live arm ({self.LIVE_ARM_ENV}) was removed')
                    return
            approve_started = True
            if payload.get('resume_approval'):
                result = sdk.approve(proposal_id, resume=True)
            else:
                result = sdk.approve(proposal_id)
            self._snapshot_cache = None
        except Exception as exc:
            error = str(exc)
            outcome = classify_submission(kind, approve_started, True, error, False, False)
            deferral = deferral_text(error) if outcome == DEFERRED else None
            if deferral is not None:
                # The trader refused before any cancellation or send (contract:
                # DEFERRED names the foreign orders and changes nothing).
                self._defer_close(intent, deferral)
                return
            if action == 'BUY' and not approve_started and proposed_here:
                # An opening that failed with its proposal already created
                # (the write of its number raised, or the authority check
                # did) is filed REJECTED below like one that was refused, and
                # leaves the same approvable proposal behind: withdraw it
                # first (BUG-13). Only a proposal this attempt created: when
                # propose itself raised there is nothing to withdraw, and a
                # store that could not be written is not asked again ahead of
                # the exits queued behind this opening. Never once approval
                # began: that proposal is the approver's.
                left = self._withdraw_unapproved_proposals(intent, f'opening failed before approval: {error}')
                reached = [(number, status) for number, status in left
                           if number is not None and status not in ('missing', 'unreadable')
                           and approval_reached(status)]
                if reached:
                    # The same as for the opening REFUSED between propose and
                    # approve (the BUY re-check above; owner decision 18: "an
                    # open stays unresolved while its proposal was claimed
                    # elsewhere"): the withdrawal came too late, an approver
                    # has claimed a proposal of this intent, and its order may
                    # be on its way under this intent's id. Filed REJECTED
                    # here, that order was never attributed - measured: the
                    # rival's approval bought 4, the strategy's SELL sold 4 of
                    # its 8, and 4 shares stayed at the broker with no holding
                    # and no stop. UNKNOWN: the order is adopted by its receipt
                    # when it appears, and the intent is retired once the
                    # trader's journal shows its claim ended with nothing
                    # reserved (_resolve_unsubmitted_open).
                    claimed = ', '.join(f'proposal #{number} is {status}' for number, status in reached)
                    self.intents.update(
                        intent, status='UNKNOWN',
                        error=f'opening failed before approval ({error}), but {claimed}: claimed for approval '
                              f'elsewhere, its order may be on its way')
                    logging.warning('auto-executor: %s conId %s BUY - opening failed before approval (%s), but %s '
                                    '(claimed for approval elsewhere): intent %s stays UNKNOWN and reserves the '
                                    'instrument until that order appears or the trader\'s journal shows the '
                                    'claim ended with nothing reserved',
                                    intent['strategy'], intent['conid'], error, claimed, intent['intent_id'],
                                    exc_info=True)
                    return
            # Even a connection error may occur after server receipt. The
            # absence of a reply is never proof that the broker did nothing:
            # UNKNOWN once approval began, REJECTED before it.
            self.intents.update(intent, status=outcome, error=error)
            logging.exception('auto-executor: submission UNKNOWN for %s%s', intent['intent_id'],
                              self._unconfirmed_close_without_stop(intent))
            if kind == 'CLOSE' and not approve_started:
                # A close that failed before approval began was filed REJECTED
                # above and nothing was sent: it is a failed close for the
                # retry spacing, like one the trader refused (BUG-42). Without
                # this every management pass made a new close intent,
                # cancelled the holding's stop, failed again and re-placed the
                # stop - once a second for as long as the cause lasted.
                strategy, conid = intent['strategy'], intent['conid']
                self._retry_failed('close', strategy, conid)
                # ... for this holding: the close of another one, or the opening
                # of the next, clears it (top).
                self._volatile('_close_spacing_epoch', dict)[(strategy, int(conid))] = (
                    intent['payload'].get('ownership_epoch'))
                if proposal_id is None:
                    # No proposal could even be created (the proposal store is
                    # locked or unreadable). Owner decision 47: "Back off, then
                    # emergency close after the first failed retry". Counted
                    # per holding (its ownership epoch), so the count ends
                    # with the holding; a proposal created for it clears it.
                    # Handed over ONCE, when the count reaches two, to the
                    # path that needs no proposal store - with the arguments
                    # _advance_close's own handler passes. Never with a
                    # proposal in hand (its number could not be written): that
                    # PENDING proposal stays approvable, and approved after an
                    # emergency close it would sell the shares again.
                    unproposed = f"close-propose:{intent['payload'].get('ownership_epoch')}"
                    self._retry_failed(unproposed, strategy, conid)
                    if self._volatile('_retry_backoff', dict)[(unproposed, strategy, int(conid))][0] == 2:
                        logging.error('auto-executor: CLOSE of %s conId %s - no proposal could be created, twice '
                                      '(%s): the exit is handed to the emergency close, which needs no proposal '
                                      'store', strategy, conid, error)
                        self._remember_emergency_exit(
                            strategy, conid, dt.datetime.fromisoformat(intent['payload']['bar_ts']),
                            intent['payload'].get('reason', 'pending exit'),
                            entry_bar_ts=intent['payload'].get('policy_entry_bar_ts'),
                            request_entry_bar_ts=intent['payload'].get('request_entry_bar_ts'),
                            explicit_exit_scope=intent['payload'].get('explicit_exit_scope'),
                            capture_explicit=False, parent_intent_id=intent['intent_id'])
                        self._retry_emergency_exits()
            return
        if not result.is_success():
            error = str(result.error)
            # approve() can state outright that nothing reached the broker (it
            # failed before placement, or the server refused and reserved no
            # order). Without that statement the wording alone decides, and it
            # only recognises 'reject' / 'refus' / 'risk gate': "post-trade
            # leverage exceeds limit", "is on the denylist", "No valid
            # quantity" or a failed symbol resolution were all filed UNKNOWN —
            # which reserves the key: no later open, and for a close no retry
            # and no stop (it was cancelled first). REJECTED lets the next
            # pass retry the exit and re-place protection.
            # (Read here, ahead of the deferral check and the reconciliation;
            # inline it was read after both. It is a plain attribute of the
            # reply, so when it is read changes nothing.)
            not_submitted = getattr(result, 'not_submitted', False) is True
            deferral = (deferral_text(error)
                        if classify_submission(kind, True, False, error, not_submitted, False) == DEFERRED
                        else None)
            if deferral is not None:
                # Both arrival forms land here: a bare 'DEFERRED: ...' result
                # and the server wrapper 'REJECTED: intent <id>: DEFERRED: ...'.
                # Neither is a refusal of the exit and neither is UNKNOWN: the
                # request stays pending and is retried with backoff.
                self._defer_close(intent, deferral)
                return
            self.intents.update(intent, status='UNKNOWN', error=error)
            # A terminal rejection/cancellation can race with a real partial
            # fill. Recover executions before treating the response as refusal.
            self._reconcile_intent(intent)
            recovered = bool(intent['payload'].get('order_ids'))
            outcome = classify_submission(kind, True, False, error, not_submitted, recovered)
            if recovered:
                # An order for the intent is at the broker: the intent keeps the
                # status reconciliation gave it (the classifier never answers
                # REJECTED for it either).
                return
            # An opening the trader deferred was, by contract, never sent: it
            # is a clean refusal too, not a reservation that blocks the key.
            self._file_failed_submission(intent, action, error, outcome == REJECTED)
            return
        obj = result.obj
        order_ids = obj.get('order_ids', []) if isinstance(obj, dict) else (obj or [])
        # Keep the receipt time with the durable submission receipt even if the
        # following DuckDB activity-log write fails. It still consumes
        # opening capacity after a delayed acknowledgement or restart.
        cleared: dict[str, Any] = {}
        if payload.get('deferred_at') is not None:
            cleared = dict(deferred_at=None, deferred_reason=None, deferred_retry_requested=False)
            if payload.get('deferred_ahead_of') is not None:
                cleared['deferred_ahead_of'] = None
            self._volatile('_deferred_warned', dict).pop(intent['intent_id'], None)
            logging.info('auto-executor: exit %s for %s/%s proceeds after %s deferral(s)',
                         intent['intent_id'], intent['strategy'], intent['conid'],
                         payload.get('deferred_count', 0))
        self.intents.update(intent, status='WORKING', order_ids=[int(oid) for oid in order_ids],
                            receipt_observed_at=time.time(), **cleared)
        if action == 'SELL':
            self._retry_cleared('close', intent['strategy'], intent['conid'])
        self.state.log_decision(intent['strategy'], intent['conid'],
                                dt.datetime.fromisoformat(payload['bar_ts']), action,
                                'open' if action == 'BUY' else 'close', f'proposal #{proposal_id}; awaiting fills',
                                intent_id=intent['intent_id'])
        # The audit lines the trading monitor and docs/MONITORING.md are
        # written around. They were lost when submission became intent-based:
        # for two months a real open or close left nothing in this log but the
        # signal that caused it.
        logging.info('auto-executor: %s %s conId %s (%s) - proposal #%s, order(s) %s; awaiting fills',
                     'OPENING' if action == 'BUY' else 'CLOSING', intent['strategy'], intent['conid'],
                     payload.get('reason') or 'signal', proposal_id,
                     ', '.join(str(int(oid)) for oid in order_ids) or 'none reported')
        # The working exits the trader cancelled to make room for this order
        # (BUG-225). A take-profit under the strategy's name is not one of the
        # executor's own stops, so the executor does not cancel it itself; the
        # trader does, for the close, and names it in the reply's warnings.
        # Until now only the trader's log said so. Report only.
        displaced = getattr(result, 'warnings', None)
        for line in (displaced if isinstance(displaced, (list, tuple)) else ()):
            logging.warning('auto-executor: a working exit was cancelled to make room for the order(s) of '
                            'proposal #%s (%s conId %s): %s',
                            proposal_id, intent['strategy'], intent['conid'], line)
        self._last_exec[(intent['strategy'], intent['conid'])] = time.time()
        if action == 'BUY':
            self.__dict__.get('_refusals_said', {}).pop((intent['strategy'], intent['conid']), None)
        self._reconcile_intent(intent)

    def _file_failed_submission(self, intent: dict, action: str, error: str, explicit_rejection: bool) -> None:
        """File a submission that was answered with a failure and left no broker order.

        ``explicit_rejection``: nothing was sent - a clean refusal. The intent
        is REJECTED, the refusal is an ORDER_REJECTED event, and a close arms
        its retry backoff (the durable exit request stays; the next attempt is
        a new intent). Otherwise the outcome is not known and the intent is
        UNKNOWN. Either way: one decision row and one ERROR line - INFO for an
        opening refused again for the reason it was last refused for.

        These are the statements _submit_intent has always filed a failed
        approval with. They live here so that the one other place that files a
        clean refusal - a close the trader's journal proves was never sent
        (_refile_unsent_close) - files it with the same statements and the two
        cannot drift.
        """
        payload = intent['payload']
        self.intents.update(intent, status='REJECTED' if explicit_rejection else 'UNKNOWN', error=error)
        self.state.log_decision(intent['strategy'], intent['conid'],
                                dt.datetime.fromisoformat(payload['bar_ts']), action,
                                'open_failed' if action == 'BUY' else 'close_failed', error)
        again = self._times_refused_for_this(intent, error) if action == 'BUY' and explicit_rejection else 1
        say = logging.error if again == 1 else logging.info
        say('auto-executor: %s for %s conId %s (%s): %s%s',
            'OPEN failed' if action == 'BUY' else 'CLOSE FAILED - position remains OPEN',
            intent['strategy'], intent['conid'],
            'refused, nothing sent' if explicit_rejection else 'outcome UNKNOWN', error,
            '' if again == 1 else f' (refused {again} times in a row for this; an ERROR once an hour)')
        if explicit_rejection:
            self._append_event(EventType.ORDER_REJECTED, intent['strategy'], intent['conid'],
                               action, payload.get('quantity') or 0.0, error)
            if action == 'SELL':
                self._retry_failed('close', intent['strategy'], intent['conid'])

    REFUSAL_SAID_AGAIN_S = 3600.0

    def _times_refused_for_this(self, intent: dict, error: str) -> int:
        """1 for a refusal to be said at ERROR; else how often in a row it came.

        A strategy asks again on every signal, on purpose: the block may be
        over by the next bar. While max_daily_loss refused every opening that
        was one ERROR a minute for each strategy, in the log where every other
        error has to be seen. The same reason is one whose words are the same
        with the figures and ids left out. Decides how loud a line is and
        nothing else."""
        reason = re.sub(r'\b(?:auto-)?[0-9a-f]{16,}\b|-?\d[\d.,]*', '#', str(error))
        said = self.__dict__.setdefault('_refusals_said', {})
        key, now = (intent['strategy'], intent['conid']), time.time()
        last, since, times = said.get(key, ('', 0.0, 0))
        if reason != last or not 0 <= now - since < self.REFUSAL_SAID_AGAIN_S:
            said[key] = (reason, now, 1)
            return 1
        said[key] = (reason, since, times + 1)
        return times + 1

    def _say_opening_stopped_before_approval(self, intent: dict, proposal_id, why: str) -> None:
        """One WARNING and one decision row for an opening stopped between its
        proposal and its approval (BUG-328). The intent is already filed
        REJECTED; this reports it and changes nothing about that filing, so a
        decision log that cannot be written is said and not raised."""
        logging.warning('auto-executor: %s conId %s BUY - opening stopped before approval: %s; '
                        'proposal #%s was not approved and nothing was sent',
                        intent['strategy'], intent['conid'], why, proposal_id)
        try:
            self.state.log_decision(intent['strategy'], intent['conid'],
                                    dt.datetime.fromisoformat(intent['payload']['bar_ts']), 'BUY', 'refused',
                                    f'opening stopped before approval: {why}')
        except Exception:
            logging.exception('auto-executor: the decision row of the opening stopped before approval '
                              '(%s conId %s, intent %s) could not be written',
                              intent['strategy'], intent['conid'], intent['intent_id'])

    def _unconfirmed_close_without_stop(self, intent: dict) -> str:
        """What the line of a CLOSE filed UNKNOWN adds when the holding's stop
        is already gone (BUG-168), or '' when it has nothing to add.

        A close cancels the holding's protective stop before it is proposed.
        When its approval then gets no answer the close is filed UNKNOWN and
        waits for the trader's proof that nothing was sent; the stop is not
        put back while it waits. The one ERROR at that moment said
        'submission UNKNOWN for auto-<id>' and nothing else: not which
        strategy or instrument, and not that the holding has no stop.

        Said only when it is true by the executor's own record: the intent is
        a CLOSE on file as UNKNOWN, and a protective stop of the SAME
        ownership epoch is on file as cancelled (the close is not submitted
        while one is still active). Text only: it reads the intent journal and
        never raises into the handler it is called from.
        """
        try:
            payload = intent['payload']
            epoch = payload.get('ownership_epoch')
            if intent['kind'] != 'CLOSE' or intent['status'] != 'UNKNOWN' or epoch is None:
                return ''
            stops = [int(oid)
                     for stop in self.intents.all(strategy=intent['strategy'], conid=intent['conid'], kind='PROTECTIVE')
                     if stop['status'] == 'CANCELLED' and stop['payload'].get('ownership_epoch') == epoch
                     for oid in stop['payload'].get('order_ids', [])]
            if not stops:
                return ''
            quantity = payload.get('quantity')
            size = f'{quantity:g}' if isinstance(quantity, (int, float)) and not isinstance(quantity, bool) else '?'
            return (f": the CLOSE of {size} for {intent['strategy']} conId {intent['conid']} is "
                    f"UNCONFIRMED and the holding's protective stop (order {max(stops)}) has been cancelled for it - "
                    f"the holding may have NO stop and NO exit working, and neither is sent again until the trader "
                    f"proves that nothing was sent or an operator resolves the intent. Look for the order at IB; "
                    f"`mmr strategies intents --strategy {intent['strategy']} --conid {intent['conid']}` shows the "
                    f"intent and, once IB shows no order for it, "
                    f"`mmr strategies resolve-intent {intent['intent_id']} --reason \"...\" --attest` releases it")
        except Exception:
            return ''

    def _withdraw_unapproved_proposals(self, intent: dict, reason: str) -> list[tuple[Optional[int], str]]:
        """Withdraw every proposal of ``intent`` that could still be approved.

        An opening that is refused after ``propose`` and before ``approve``
        leaves the proposal it created PENDING for its whole lifetime (24 h).
        Approved later by anyone - an operator, the dashboard, a loop reading
        `mmr proposals` - it becomes an order under this intent's id. The
        intent is REJECTED by then and reconciliation skips it, so the fill is
        never attributed: shares at the broker with no holding and no stop.
        The caller calls this only for an OPENING whose proposal its own
        attempt created and never put to an approver.

        Every PENDING proposal that carries this intent's ``client_intent_id``
        is moved PENDING -> REJECTED by compare-and-swap, with ``reason``. The
        rows are selected by IDENTITY, never by number: a number is not an
        identity, a proposal whose number was never recorded is found too, and
        no other intent's proposal - a close of the same strategy, an
        operator's - can match. ``MMR.reject`` is deliberately not used: on a
        row that has meanwhile become APPROVED it takes the stale-approval
        branch, beside an order that may be in flight.

        The cost the owner accepted (2026-12-15): if the account has gone
        short in the instrument by the time somebody approves the leftover,
        that BUY would have covered the short; withdrawn, it is refused, and
        the operator covers with an order of their own.

        Returns what is LEFT, as ``(proposal number, status)`` pairs; empty
        when no proposal of this intent can still become an order:

        * ``(number, status)`` with the status the store holds - a proposal
          of this intent that was not withdrawn and is neither REJECTED nor
          EXPIRED. It had reached approval when it was read (APPROVED,
          EXECUTED, FAILED), or the swap was lost and this is what it reads
          now;
        * ``(number, 'missing')`` - the number the intent recorded is carried
          by no proposal of this intent, or the row went away under the swap;
        * ``(recorded number or None, 'unreadable')`` - the store could not
          be read or written.

        A swap lost to REJECTED or EXPIRED leaves nothing. Anything left is
        said once, at ERROR. Nothing is raised and the intent is not touched:
        the caller files it exactly as it would have without this call.
        """
        intent_id = intent['intent_id']
        recorded = intent['payload'].get('proposal_id')
        left: list[tuple[Optional[int], str]] = []
        failure = ''
        try:
            store = self._approval_proposal_store()
            if store is None:
                raise LookupError('the proposal store is unavailable to this executor')
            found = [(int(row[0]), row[1]) for row in store.db.execute(
                "SELECT id, status FROM trade_proposals "
                "WHERE json_extract_string(metadata, '$.client_intent_id') = ? ORDER BY id",
                [intent_id], fetch='all') or []]
            for number, status in found:
                if status == 'PENDING':
                    if store.try_transition(number, 'PENDING', 'REJECTED', rejection_reason=reason):
                        continue
                    # The swap was lost: somebody moved the row first. What it
                    # became decides whether it can still turn into an order.
                    row = store.get(number)
                    status = 'missing' if row is None else row.status
                if status not in ('REJECTED', 'EXPIRED'):
                    left.append((number, status))
            if recorded is not None and all(int(recorded) != number for number, _status in found):
                left.append((int(recorded), 'missing'))
        except Exception as exc:
            failure = f' ({type(exc).__name__}: {exc})'
            left.append((recorded, 'unreadable'))
        if left:
            logging.error(
                'auto-executor: OPEN intent %s for %s conId %s was abandoned before approval (%s), but not every '
                'proposal created for it could be withdrawn: %s%s. Inspect with `mmr proposals show N`; reject only '
                'if still PENDING; if APPROVED an order may go out under this intent\'s id and will not be attributed',
                intent_id, intent['strategy'], intent['conid'], reason,
                ', '.join(f'#{number} {status}' if number is not None else f'number not recorded, {status}'
                          for number, status in left), failure)
        return left

    def _recorded_proposal_is_foreign(self, intent: dict, proposal_id) -> bool:
        """Does the proposal that carries this NUMBER belong to somebody else?

        An intent records the number of the proposal it created. Numbers come
        from a sequence in the trading database; the intent lives in the
        SQLite sidecar. When the proposal store is OLDER than the intent
        journal - one snapshot's own skew, a restore, a hand-copied file - the
        number names another proposal: an operator's, another strategy's.
        Approved by number, THAT order is placed and filed as this intent's.

        True only on a positive read: the row exists and the intent id it
        carries (``metadata.client_intent_id``) is not this intent's - another
        one, or none. No store, no row, metadata that is not a mapping, a read
        that fails: False. Unknown changes nothing; the caller then does
        exactly what it did before this check existed.
        """
        try:
            store = self._approval_proposal_store()
            row = None if store is None else store.get(int(proposal_id))
            if row is None or not isinstance(row.metadata, dict):
                return False
            owner = row.metadata.get('client_intent_id')
        except Exception:
            return False
        if owner == intent['intent_id']:
            return False
        logging.warning(
            'auto-executor: %s intent %s for %s conId %s recorded proposal #%s, but the proposal that carries '
            'that number now (%s, client_intent_id %r) was not created for it - as when the proposal store is '
            'older than the intent journal. It is neither approved nor rejected; the number is dropped and a '
            'proposal is created for this intent',
            intent['kind'], intent['intent_id'], intent['strategy'], intent['conid'], proposal_id,
            row.status, owner)
        return True

    @staticmethod
    def _deferral_text(message: str) -> Optional[str]:
        """The trader's DEFERRED verdict inside ``message``, or None.

        Recognised both bare (``DEFERRED: ...``) and behind the server's
        status wrapper (``REJECTED: intent <id>: DEFERRED: ...``). A message
        that declares UNKNOWN before any DEFERRED is a lost reply, not a
        deferral: the broker may have acted.
        """
        return deferral_text(message)

    def _defer_close(self, intent: dict, reason: str, predicted: bool = False,
                     figures: Optional[dict] = None) -> None:
        """Keep ONE pending close request across a trader DEFERRED verdict.

        The proposal the trader refused is terminal (the SDK moves it to
        FAILED), so the retry proposes afresh; the durable request and its
        exit authority are unchanged. Retries run on DEFERRED_RETRY_SECONDS
        and wait while the deferral still holds (_deferral_still_holds).

        ``predicted`` records whose verdict this is: the trader's (False -
        the two calls in _submit_intent) or the executor's own prediction of
        it, made before cancelling its own stop (True - _advance_close). The
        two are examined differently at a retry, and are SAID differently
        (BUG-270): a prediction is the executor's, made from ``figures`` (the
        position it read and the foreign order that covers it,
        _foreign_cover), and the trader was not asked.
        """
        payload = intent['payload']
        retired = list(payload.get('deferred_proposal_ids', []) or [])
        if payload.get('proposal_id') is not None:
            retired.append(payload['proposal_id'])
        count = int(payload.get('deferred_count', 0) or 0) + 1
        self.intents.update(intent, status='WAITING', proposal_id=None, resume_approval=False,
                            deferred_reason=reason, deferred_at=time.time(), deferred_count=count,
                            deferred_proposal_ids=retired, deferred_retry_requested=False,
                            deferred_predicted=bool(predicted),
                            deferred_figures=dict(figures) if predicted and isinstance(figures, dict) else None,
                            error=reason)
        try:
            self.state.log_decision(intent['strategy'], intent['conid'],
                                    dt.datetime.fromisoformat(payload['bar_ts']), 'SELL',
                                    'close_deferred', reason, intent_id=intent['intent_id'])
        except Exception:
            logging.exception('auto-executor: deferral audit row failed for %s', intent['intent_id'])
        warned = self._volatile('_deferred_warned', dict)
        if warned.get(intent['intent_id']) != reason:
            warned[intent['intent_id']] = reason
            # A prediction keeps the line's first words - landed tests count
            # the deferral WARNINGs by them - and is followed by whose
            # decision it was and the figures it was made on (BUG-270).
            said = self._prediction_words(dict(deferred_predicted=bool(predicted), deferred_figures=figures))
            logging.warning(
                'auto-executor: exit %s for %s/%s DEFERRED by the trader (attempt %d): %s — the close request '
                'stays pending and is retried with backoff (up to %gs); the named foreign orders must be '
                'cancelled or retired by their owner (`mmr orders`, `mmr cancel <id>`, `mmr reservations`) '
                'before this strategy exit can proceed. Protective repair continues meanwhile.%s',
                intent['intent_id'], intent['strategy'], intent['conid'], count, reason,
                DEFERRED_RETRY_SECONDS[-1],
                '' if said is None else (f' That verdict is the executor\'s OWN: {said}. Its own protective '
                                         'stop was not cancelled.'))

    def _deferral_due(self, intent: dict) -> bool:
        """Has the deferred close waited out its current backoff step?

        Or, for a close that is ahead of the deferral it left
        (_deferral_still_holds): has the order that deferral named stopped
        working?
        """
        payload = intent['payload']
        deferred_at = payload.get('deferred_at')
        if not isinstance(deferred_at, (int, float)) or isinstance(deferred_at, bool):
            return True
        step = min(max(int(payload.get('deferred_count', 1) or 1) - 1, 0), len(DEFERRED_RETRY_SECONDS) - 1)
        if time.time() - float(deferred_at) >= DEFERRED_RETRY_SECONDS[step]:
            return True
        # A close that was let out of a predicted deferral early, and deferred
        # by the trader, does not owe the trader's backoff once the order that
        # prediction named has stopped working: that is the moment it has
        # always left at (_deferral_still_holds, "ahead of").
        ahead_of = payload.get('deferred_ahead_of')
        return isinstance(ahead_of, dict) and not self._named_orders_working(intent, ahead_of.get('reason'))

    def _deferral_still_holds(self, intent: dict) -> bool:
        """Is what deferred this close still in the way?

        A verdict the TRADER issued waits for the foreign orders it named:
        while one of them is still observed working on this conId, retrying
        would cancel our own stop only to be deferred again, leaving the
        holding protected by the foreign order alone. If the verdict named no
        order ids the retry proceeds on schedule.

        A verdict the executor PREDICTED (_advance_close, before cancelling
        its own stop) was made from the account position it read then, and
        that read can trail a fill. Predicted inside that gap - the account
        still shown as 7 shares, all of them reserved by another strategy's
        stop, while it held 147 - the close went on waiting for as long as
        the order the prediction had named kept working: still WAITING
        thirty hours later, although the trader, asked, would have placed
        the exit (found by the lifecycle machine, 2026-12). So a prediction
        is made AGAIN at every due retry, from this pass's position read and
        order snapshot. While foreign working reductions still cover the
        whole position the close goes on waiting and nothing is re-armed
        (the caller returns before _defer_close: the deferral's clock, count
        and log line stay as they are). Once they do not, the close proceeds
        on its ordinary path and the trader decides. A read that is not
        complete says nothing either way: wait.

        "Cover" is said of the largest single foreign order, as the first
        prediction was. Between that and nothing lies a book the owner's
        answer does not speak of: no single foreign order covers the position
        and TOGETHER they still reserve all of it (the order the prediction
        named cut to 100 of 140, another strategy's stop for the other 40).
        The trader adds them up and would defer; put to it, the close came
        back as a deferral naming both orders, its own stop cancelled for the
        attempt, and an exit that used to leave when the order the prediction
        named went waited behind the other. There the close is examined as it
        always was, by the order its deferral names.

        A close let out while the order its prediction named still works is
        AHEAD OF the rule it was always examined by, and the trader - which
        counts capacity no order row shows - may still defer it. The deferral
        it left is kept (``deferred_ahead_of``: reason, clock, count), and
        while it is, the close leaves no later than that deferral would have
        let it: at the first pass that sees the order it named not working,
        whatever the trader's verdict names and whether or not that verdict's
        backoff has run (_deferral_due). Leaving that way it is that deferral
        again, so what follows counts and waits from where it would have. A
        release that cannot be recorded is not made.

        The prediction is about shares that can be sold, so it is made again
        only for a close that still has some: the strategy's holding is there
        and is the one this close is for, and the account is seen to hold the
        instrument. A request with nothing left to sell - its holding retired
        or replaced, its holding unreadable, the instrument absent from a
        complete read - is examined as it always was, by the order its reason
        names. (Against a position of zero ANY foreign working SELL "covers"
        it: made again there, the prediction would keep a request that sends
        nothing waiting behind orders it never named, and the strategy's next
        entry with it.)

        A deferral stored before its origin was recorded is the executor's
        own exactly when its reason ends with the words
        _foreign_reservation_covering closes its verdict with.
        """
        payload = intent['payload']
        ahead_of = payload.get('deferred_ahead_of')
        if isinstance(ahead_of, dict) and not self._named_orders_working(intent, ahead_of.get('reason')):
            # The order the released prediction named has stopped working: the
            # close leaves now, as it always did, and is again the deferral it
            # was - so whatever happens to it next (a new prediction, a verdict
            # of the trader) counts and waits from where it would have.
            try:
                self.intents.update(intent, deferred_reason=ahead_of.get('reason'), deferred_at=ahead_of.get('at'),
                                    deferred_count=ahead_of.get('count'), deferred_predicted=True,
                                    deferred_retry_requested=True, deferred_ahead_of=None,
                                    error=ahead_of.get('reason'))
            except Exception:
                logging.exception('auto-executor: exit %s leaves a deferral it was ahead of, unrecorded',
                                  intent['intent_id'])
            return False
        predicted = payload.get('deferred_predicted')
        if predicted is None:
            predicted = str(payload.get('deferred_reason') or '').endswith(_PREDICTED_DEFERRAL_ENDING)
        if predicted is True:
            strategy, conid = intent['strategy'], int(intent['conid'])
            try:
                position = self.state.open_position(strategy, conid)
                to_sell = self._close_entry_matches(intent, position) if position else False
            except Exception:
                to_sell = False  # its holding cannot be read here: examined as it always was
            if to_sell:
                try:
                    broker, complete = self._position_snapshot()
                    snapshot = self._execution_snapshot()
                except Exception:
                    return True  # cannot see the book; keep waiting rather than churn protection
                if not complete or not snapshot.get('complete', False):
                    return True
                held = broker.get(conid, 0.0)
                if held > 0:
                    rows = self._records(snapshot.get('orders'))
                    if self._foreign_reservation_covering(strategy, conid, held, rows,
                                                          snapshot.get('client_id')) is not None:
                        return True
                    if self._foreign_reductions_reserve_all(strategy, conid, held, rows, snapshot.get('client_id')):
                        # No single foreign order covers the position and
                        # together they still reserve all of it: the trader
                        # would defer. The owner's answer does not speak of
                        # this book, so the close is examined as it always
                        # was - by the order its deferral names (below), and
                        # one that was let out early before by the order that
                        # deferral named, which still works.
                        if isinstance(ahead_of, dict):
                            return True
                    elif isinstance(ahead_of, dict) or not self._named_orders_working(
                            intent, payload.get('deferred_reason')):
                        return False
                    else:
                        # Released while the order the prediction named still
                        # works: earlier than the rule by the named order
                        # would have. What that rule was waiting for is kept,
                        # so that nothing the trader answers to this release
                        # can make the close leave later than it would have.
                        try:
                            self.intents.update(intent, deferred_ahead_of=dict(
                                reason=payload.get('deferred_reason'), at=payload.get('deferred_at'),
                                count=payload.get('deferred_count')))
                        except Exception:
                            logging.exception('auto-executor: exit %s stays deferred: its release could not be '
                                              'recorded', intent['intent_id'])
                            return True
                        return False
        return self._named_orders_working(intent, payload.get('deferred_reason'))

    def _named_orders_working(self, intent: dict, reason: object) -> bool:
        """Is a foreign order that ``reason`` names still observed working on this conId?

        The rule every deferral was examined by before deferrals recorded who
        made them. No order id named: no. A book that cannot be read: yes
        (keep waiting rather than churn protection).

        A sentence the EXECUTOR predicted - it ends with the words every
        prediction of its own ends with - is read as that prediction was made
        (owner decision 12): it names an order by its number or, when the
        order has no API order id, by IB's permanent id (``manual order
        (permId <p>; owner <name>)``; a permId is never taken for an order
        number, nor a number for a permId), and the row it names is foreign
        as it was for that prediction (_foreign_for_prediction).

        A verdict of the TRADER is examined exactly as it always was: by the
        numbers it names, among the rows under another owner's name. The
        trader's snapshot goes on listing an order its client did not place
        after that order has ended, and only the trader, asked again, reads
        every client's open orders: such a close is asked for again on its
        backoff and is not made to wait on a row that may have outlived its
        order.
        """
        text = str(reason or '')
        own_prediction = text.endswith(_PREDICTED_DEFERRAL_ENDING)
        named = {int(match) for match in _DEFERRED_ORDER_ID.findall(text)}
        manual = ({int(match) for match in _DEFERRED_MANUAL_ORDER.findall(text)} - {0}) if own_prediction else set()
        if not named and not manual:
            return False
        try:
            snapshot = self._execution_snapshot()
            rows = self._records(snapshot.get('orders', []))
        except Exception:
            return True  # cannot see the book; keep waiting rather than churn protection
        trader_client_id = snapshot.get('client_id') if own_prediction else None
        return any((int(row.get('orderId', 0) or 0) in named
                    or (row.get('permId') in manual and not has_api_order_id(row.get('orderId'))))
                   and int(row.get('conId', 0) or 0) == int(intent['conid'])
                   and str(row.get('action', '')).upper() == 'SELL'
                   and self._foreign_for_prediction(row, intent['strategy'], intent['conid'], trader_client_id)
                   and any(row.get(field) in _WORKING_STATUSES for field in ('status', 'brokerStatus'))
                   and row.get('operatorReleased') is not True   # the operator settled it: it holds nothing
                   for row in rows)

    @staticmethod
    def _foreign_reductions_reserve_all(strategy: str, conid: int, held: float, rows: list,
                                        trader_client_id=None) -> bool:
        """Do the foreign working SELLs on this conId TOGETHER reserve ``held``?

        The trader adds foreign working reductions up (blocking OCA groups
        aside, which these rows do not show), so this is the most it can hold
        against a close from what the executor sees. A row whose size cannot
        be read may reserve anything: yes.
        """
        together = 0.0
        for row in rows:
            if (int(row.get('conId', 0) or 0) != int(conid) or str(row.get('action', '')).upper() != 'SELL'
                    or not AutoExecutor._foreign_for_prediction(row, strategy, conid, trader_client_id)
                    or not any(row.get(field) in _WORKING_STATUSES for field in ('status', 'brokerStatus'))
                    or row.get('operatorReleased') is True):   # the operator settled it: no reservation
                continue
            try:
                total = float(row.get('totalQuantity', 0) or 0)
                filled = float(row.get('filled', 0) or 0)
            except (TypeError, ValueError):
                return True
            if not (math.isfinite(total) and math.isfinite(filled)):
                return True
            together += max(0.0, total - filled)
        return held - together <= 0

    def _foreign_reservation_covering(self, strategy: str, conid: int, held: float, rows: list,
                                      trader_client_id=_AS_THE_SNAPSHOT_STATES) -> Optional[str]:
        """A DEFERRED verdict the trader is certain to return, predicted locally.

        The trader defers an exit when foreign working reductions reserve the
        whole position. Observing that here, BEFORE cancelling our own stop,
        keeps the holding under its own protection while the foreign order
        stands. Only the single largest foreign reduction is compared, which is
        a lower bound on the server's reserved capacity under any OCA grouping,
        so this can only predict deferrals the server would issue anyway.

        FOREIGN (owner decision 12: "the executor recognises a foreign order
        by client, not by owner name"; _foreign_for_prediction): a row under
        another owner's name, OR a STOP under the strategy's own name that
        shows the trader's client did not place it - another API client's, or
        one typed into TWS or the mobile app (_placed_elsewhere).
        ``trader_client_id`` is the client id the trader's snapshot states; a
        caller that does not pass it has the snapshot of this pass read for
        it. A snapshot that states none (an older trader_service) is read as
        before: by the owner name alone.

        The order is named as the trader names it in its own verdict
        (TradeExecutioner._names_competing_order): a numbered row as it always
        was, ``<orderId> (owner <name>)``, followed by `` placed by API client
        <n>`` for another API client's; one with no API order id as ``manual
        order (permId <p>; owner <name>)``.
        """
        if trader_client_id is _AS_THE_SNAPSHOT_STATES:
            try:
                trader_client_id = self._execution_snapshot().get('client_id')
            except Exception:
                trader_client_id = None  # nothing states it: read as before
        found = AutoExecutor._covering_foreign_row(strategy, conid, held, rows, trader_client_id)
        if found is None:
            return None
        row = found[1]
        elsewhere = _NOT_OURS_TO_CANCEL if AutoExecutor._placed_elsewhere(row, trader_client_id) else ''
        return (f"DEFERRED: SELL {held:g} not placed: all {held:g} held are reserved by working reductions "
                f"owned elsewhere [{AutoExecutor._names_foreign_row(row, trader_client_id)}]; that owner must retire "
                f"them (or cancel them explicitly) before this close{elsewhere} (predicted before cancelling own "
                f"protection)")

    @staticmethod
    def _foreign_for_prediction(row, strategy, conid, trader_client_id) -> bool:
        """Is this row of the trader's snapshot FOREIGN for the executor's own
        prediction of a DEFERRED verdict?

        Yes when it carries another owner's name (the rule there always was),
        and - owner decision 12 - when it carries the strategy's OWN name, is
        a SELL stop on the instrument and shows that the trader's client did
        not place it (_placed_elsewhere). That is the order the executor took
        for the holding's own stop while it told own from foreign by the name
        alone: a close asked for its cancel first, the trader never cancels
        an order its client did not place, and so no close ever left behind
        it. Predicting the deferral there withholds nothing that was sent.

        NOT foreign here, although it is not the strategy's either: an order
        under the strategy's name that the trader's client did not place and
        that is NOT a stop (a sell limit another client or TWS placed under
        that name). The executor never predicted behind such an order: the
        close goes to the trader, which defers it while that order works and
        - asked again on the backoff - places it once the order has ended,
        because the trader reads every client's open orders anew. A
        prediction is made again from the trader's snapshot, which goes on
        listing an order its client did not place after it has ended; made
        behind such an order it would keep a close waiting that is sent
        today. Until the snapshot retires those rows (D37, rule 6) that order
        is left to the trader's verdict.
        """
        if split_order_reference(row.get('orderRef'))[0] != strategy:
            return True
        return (AutoExecutor._placed_elsewhere(row, trader_client_id)
                and AutoExecutor._is_owned_protective(row, strategy, int(conid)))

    @staticmethod
    def _names_foreign_row(row, trader_client_id) -> str:
        """How a predicted DEFERRED sentence names the order that holds the
        shares: the words of TradeExecutioner._names_competing_order, from a
        row of the trader's snapshot. A row that does not show that the
        trader's client did not place it - and every row of a snapshot that
        states no client id - is named as it always was, by its number."""
        name = split_order_reference(row.get('orderRef'))[0] or 'operator'
        number = row.get('orderId')
        if not AutoExecutor._placed_elsewhere(row, trader_client_id):
            return f"{int(number or 0)} (owner {name})"
        if not has_api_order_id(number):
            return f"manual order (permId {row.get('permId', 0)}; owner {name})"
        return f"{number} (owner {name}) placed by API client {row.get('clientId')}"

    @staticmethod
    def _foreign_cover(strategy: str, conid: int, held: float, rows: list, trader_client_id=None) -> Optional[dict]:
        """The figures _foreign_reservation_covering predicts from, or None.

        ``held`` as it was read, and the single largest foreign working SELL
        that covers it: its order id, its owner and what it still reserves.
        """
        found = AutoExecutor._covering_foreign_row(strategy, conid, held, rows, trader_client_id)
        if found is None:
            return None
        largest, row = found
        owner = split_order_reference(row.get('orderRef'))[0] or 'operator'
        return dict(held=float(held), order_id=int(row.get('orderId', 0) or 0), owner=owner, reserves=float(largest))

    @staticmethod
    def _covering_foreign_row(strategy: str, conid: int, held: float, rows: list,
                              trader_client_id=None) -> Optional[tuple]:
        """The single largest foreign working SELL when it covers ``held``:
        (what it still reserves, its row); else None."""
        foreign = []
        for row in rows:
            if (int(row.get('conId', 0) or 0) != int(conid) or str(row.get('action', '')).upper() != 'SELL'
                    or not AutoExecutor._foreign_for_prediction(row, strategy, conid, trader_client_id)
                    or not any(row.get(field) in _WORKING_STATUSES for field in ('status', 'brokerStatus'))
                    or row.get('operatorReleased') is True):   # the operator settled it: no reservation
                continue
            try:
                total = float(row.get('totalQuantity', 0) or 0)
                filled = float(row.get('filled', 0) or 0)
            except (TypeError, ValueError):
                continue
            if not (math.isfinite(total) and math.isfinite(filled)):
                continue
            foreign.append((max(0.0, total - filled), row))
        if not foreign:
            return None
        largest, row = max(foreign, key=lambda item: item[0])
        if largest <= 0 or held - largest > 0:
            return None
        return largest, row

    @staticmethod
    def _prediction_words(payload: dict) -> Optional[str]:
        """What is said of a deferral the EXECUTOR predicted; None for a verdict of the trader (BUG-270).

        The executor decides not to send an exit when, by its own reading,
        another owner's working order reserves the whole position - and used
        to report that as "DEFERRED by the trader ... retried with backoff".
        The trader was never asked. A deferral stored before its origin was
        recorded is the executor's own exactly when its reason ends with the
        words _foreign_reservation_covering closes its verdict with.
        """
        predicted = payload.get('deferred_predicted')
        if predicted is None:
            predicted = str(payload.get('deferred_reason') or '').endswith(_PREDICTED_DEFERRAL_ENDING)
        if predicted is not True:
            return None
        figures, made_on = payload.get('deferred_figures'), ''
        if isinstance(figures, dict):
            try:
                made_on = (f" (held {float(figures['held']):g}; order #{int(figures['order_id'])} of "
                           f"{figures['owner']} reserves {float(figures['reserves']):g})")
            except (KeyError, TypeError, ValueError):
                made_on = ''
        return (f'not sent: the executor predicts the trader would defer{made_on} - the trader was not asked; '
                'examined again at the next retry')

    def _holding_durably_gone(self, strategy: str, conid: int) -> bool:
        """Durable inventory says flat and no opening can still add to it.

        A storage failure answers False: an unreadable holding is not a
        vanished one.
        """
        try:
            if self.state.open_position(strategy, conid) is not None:
                return False
            return not self.intents.all(strategy=strategy, conid=conid, kind='OPEN', active=True)
        except Exception:
            return False

    def _competing_reduction(self, intent: dict) -> Optional[str]:
        """Why this durable close must not submit a physical reduction yet.

        Two submitters for one holding is the failure this prevents: another
        active CLOSE for the key that already holds broker order ids or is in
        flight (a restored emergency attempt, a lost-reply submission), or an
        emergency ATTEMPT that has not been reconciled yet. The emergency wait
        is bounded by EMERGENCY_HANDOFF_SECONDS: the emergency path has that
        long to find its placed order or the trader's RETRYABLE proof, after
        which the server-side reservation ledger remains the arbiter (a still
        reserved quantity comes back DEFERRED, which is retried, not refused).
        A never-attempted mailbox entry owns nothing physical and does not
        hold the durable close back — waiting for it could deadlock when the
        emergency path cannot send at all.
        """
        strategy, conid = intent['strategy'], int(intent['conid'])
        try:
            # Last durable observations only: this runs on the exit path, which
            # must not depend on a journal read succeeding right now.
            closes = self.intents.cached(strategy=strategy, conid=conid, kind='CLOSE')
            for other in closes:
                if other['intent_id'] == intent['intent_id'] or other['status'] in TERMINAL:
                    continue
                if other['payload'].get('order_ids') or other['status'] in ('SUBMITTING', 'UNKNOWN', 'WORKING'):
                    return (f"close {other['intent_id']} ({other['status']}) already reserves this "
                            f"holding's reduction")
            with self._view_lock:
                emergency = self._emergency_exits.get((strategy, conid))
                if not (emergency and emergency.get('attempted')):
                    return None
                identity = emergency.get('intent_id')
                attempted_at = emergency.setdefault('attempted_at', time.time())
            if identity == intent['intent_id'] or any(item['intent_id'] == identity for item in closes):
                # The attempt has been restored as a durable CLOSE intent; the
                # journal (and the check above) governs it from here on.
                return None
            if (isinstance(attempted_at, (int, float)) and not isinstance(attempted_at, bool)
                    and time.time() - float(attempted_at) < EMERGENCY_HANDOFF_SECONDS):
                return f'emergency exit {identity} was attempted and awaits reconciliation'
        except Exception as exc:
            logging.warning('auto-executor: competing-reduction check unavailable for %s/%s: %s',
                            strategy, conid, exc)
        return None

    def _capture_exit_scope(self, strategy: str, conid: int) -> dict:
        """Capture authority once, when an explicit SELL is processed."""
        cached_position = False
        try:
            position = self.state.open_position(strategy, conid)
        except Exception:
            cached_position = True
            position = next((row for row in self.managed_positions()
                             if (row['strategy_name'], row['conid']) == (strategy, conid)), None)
        try:
            openings = self.intents.all(strategy=strategy, conid=conid, kind='OPEN')
        except Exception:
            openings = self.intents.cached(strategy=strategy, conid=conid, kind='OPEN')
        openings = [item for item in openings if item['status'] not in TERMINAL
                    or cached_position and item['intent_id'] in self._unpublished_open_fills]
        return dict(positions=([dict(entry_bar_ts=self._entry_text(position['entry_bar_ts']),
                                    proposal_id=position.get('proposal_id'))] if position else []),
                    openings={item['intent_id']: dict(entry_bar_ts=item['payload']['bar_ts'],
                                                      proposal_id=item['payload'].get('proposal_id'))
                              for item in openings})

    def _scope_matches_position(self, scope: dict, position) -> bool:
        if position is None:
            return False
        for captured in scope['positions']:
            if (self._entry_matches(captured['entry_bar_ts'], position)
                    and captured.get('proposal_id') == position.get('proposal_id')):
                return True
        for intent_id, captured in scope['openings'].items():
            proposal_id = captured.get('proposal_id')
            if proposal_id is None:
                opening = self.intents.last_known(intent_id)
                if (opening is not None and opening['kind'] == 'OPEN'
                        and self._entry_text(opening['payload']['bar_ts']) == captured['entry_bar_ts']):
                    proposal_id = opening['payload'].get('proposal_id')
            if (proposal_id is not None and proposal_id == position.get('proposal_id')
                    and self._entry_matches(captured['entry_bar_ts'], position)):
                return True
        return False

    def _scope_has_pending_openings(self, intent) -> bool:
        scope = intent['payload'].get('explicit_exit_scope')
        if scope is None:
            return bool(self.intents.all(strategy=intent['strategy'], conid=intent['conid'],
                                         kind='OPEN', active=True))
        known = {item['intent_id']: item for item in self.intents.all(
            strategy=intent['strategy'], conid=intent['conid'], kind='OPEN')}
        return any(intent_id not in known or known[intent_id]['status'] not in TERMINAL
                   for intent_id in scope['openings'])

    def _scope_accepts_opening(self, scope: dict, opening) -> bool:
        captured = scope['openings'].get(opening['intent_id'])
        if captured is not None:
            return self._entry_text(opening['payload']['bar_ts']) == captured['entry_bar_ts']
        proposal_id = opening['payload'].get('proposal_id')
        return proposal_id is not None and any(
            proposal_id == position.get('proposal_id')
            and self._entry_text(opening['payload']['bar_ts']) == position['entry_bar_ts']
            for position in scope['positions'])

    def _execute_close(self, strategy_name: str, conid: int, bar_ts,
                       attributed_qty: float, reason: str, *, entry_bar_ts=None, explicit=True):
        scope = self._capture_exit_scope(strategy_name, conid) if explicit and entry_bar_ts is None else None
        try:
            self._execute_close_durable(strategy_name, conid, bar_ts, attributed_qty, reason,
                                        entry_bar_ts=entry_bar_ts, exit_scope=scope)
        except AutoExecutionError:
            raise
        except Exception:
            logging.exception('auto-executor: durable exit journal unavailable; retaining emergency reduction')
            parents = [item for item in self.intents.cached(strategy=strategy_name, conid=conid,
                                                            kind='CLOSE', active=True)
                       if ((scope is not None and item['payload'].get('policy_entry_bar_ts') is None
                             and merge_exit_scopes(item['payload'].get('explicit_exit_scope'), scope)
                             == item['payload'].get('explicit_exit_scope'))
                            or (scope is None and (
                                item['payload'].get('policy_entry_bar_ts') == self._entry_text(entry_bar_ts)
                                or ((item['payload'].get('successor_exit') or {}).get('entry_bar_ts')
                                    == self._entry_text(entry_bar_ts)
                                    and (item['payload'].get('successor_exit') or {}).get('bar_ts')
                                    == timestamp_text(bar_ts)))))]
            parent = parents[0] if len(parents) == 1 else None
            retained_scope = merge_exit_scopes(parent['payload'].get('explicit_exit_scope') if parent else None, scope)
            self._remember_emergency_exit(strategy_name, conid, bar_ts, reason, entry_bar_ts=entry_bar_ts,
                                          explicit_exit_scope=retained_scope, capture_explicit=False,
                                          parent_intent_id=parent['intent_id'] if parent else None)
            self._retry_emergency_exits()

    def _execute_close_durable(self, strategy_name: str, conid: int, bar_ts,
                              attributed_qty: float, reason: str, *, entry_bar_ts=None, exit_scope=None):
        self._reconcile_intents(strategy_name, conid)
        position = self.state.open_position(strategy_name, conid)
        if entry_bar_ts is not None and not self._entry_matches(entry_bar_ts, position):
            return
        outstanding = self.intents.all(strategy=strategy_name, conid=conid, kind='CLOSE', active=True)
        if not outstanding:
            request_id = uuid.uuid4().hex
            intent = self.intents.create(strategy_name, conid, 'CLOSE',
                dict(bar_ts=timestamp_text(bar_ts), quantity=attributed_qty, reason=reason,
                     ident=self._resolve_exact(conid), policy_entry_bar_ts=self._entry_text(entry_bar_ts),
                     exit_request_active=True, exit_request_id=request_id,
                     explicit_exit_scope=exit_scope), status='WAITING')
            if intent['payload'].get('exit_request_id') == request_id:
                self._advance_close(intent)
                return
            # The claim can return an existing attempt created after the
            # read. It needs the same handoff as any other pending close.
            outstanding = [intent]
        if outstanding:
            if exit_scope is not None:
                self.intents.retain_exit_scope(outstanding[0], exit_scope)
            if entry_bar_ts is None and outstanding[0]['payload'].get('policy_entry_bar_ts') is not None:
                # An explicit SELL owns flattening authority independently of
                # a prior timer's obsolete entry epoch.
                self.intents.update(outstanding[0], policy_entry_bar_ts=None, reason=reason)
            if position is not None:
                request = dict(request_id=uuid.uuid4().hex, bar_ts=timestamp_text(bar_ts), reason=reason,
                               entry_bar_ts=self._entry_text(position['entry_bar_ts']),
                               policy_entry_bar_ts=self._entry_text(entry_bar_ts))
                self._retain_close_successor(outstanding[0], request)
            if exit_scope is not None and outstanding[0]['payload'].get('deferred_at') is not None:
                # A fresh explicit SELL retries a deferred close without waiting
                # out its backoff (a timer re-evaluation respects it); the
                # "foreign orders still working" check still applies.
                self.intents.update(outstanding[0], deferred_retry_requested=True)
            self._advance_close(outstanding[0])
            self._finish_close_request(outstanding[0])
            return

    def _retain_close_successor(self, intent, request):
        """Retain newer exit authority without changing a broker attempt."""
        self.intents.retain_exit_successor(intent, request)

    def _close_request_pending(self, intent, position):
        payload = intent['payload']
        successor = payload.get('successor_exit')
        active = payload.get('exit_request_active', intent['status'] in ('CANCELLED', 'REJECTED'))
        if not successor and not active:
            return False
        scope = payload.get('explicit_exit_scope')
        if scope is not None and (self._scope_matches_position(scope, position)
                                  or self._scope_has_pending_openings(intent)):
            return True
        if successor:
            return position is not None and self._entry_matches(successor['entry_bar_ts'], position)
        return bool(active and position is not None and self._close_entry_matches(intent, position))

    def _close_entry_matches(self, intent, position):
        scope = intent['payload'].get('explicit_exit_scope')
        if scope is not None:
            if self._scope_matches_position(scope, position):
                return True
            if intent['payload'].get('request_entry_bar_ts') is None:
                return position is None and self._scope_has_pending_openings(intent)
        return (self._entry_matches(intent['payload'].get('policy_entry_bar_ts'), position)
                and self._entry_matches(intent['payload'].get('request_entry_bar_ts'), position))

    @staticmethod
    def _exit_still_wanted(intent) -> bool:
        """A finished close attempt whose exit request is still to be met."""
        if intent['status'] not in TERMINAL:
            return False
        payload = intent['payload']
        return bool(payload.get('successor_exit')
                    or payload.get('exit_request_active', intent['status'] in ('CANCELLED', 'REJECTED')))

    def _finish_close_request(self, intent):
        """Move terminal attempts' still-valid demand to one residual close."""
        if not self._exit_still_wanted(intent):
            return
        payload = intent['payload']
        successor = payload.get('successor_exit')
        strategy, conid = intent['strategy'], intent['conid']
        position = self.state.open_position(strategy, conid)
        token = successor['request_id'] if successor else None
        if position is None:
            if self._scope_has_pending_openings(intent):
                return  # a later receipt can still add owned inventory
            self.intents.finish_exit_request(intent, token)
            return
        request = successor or dict(request_id=uuid.uuid4().hex, bar_ts=payload['bar_ts'],
                                    reason=payload.get('reason', 'pending exit'),
                                    entry_bar_ts=payload.get('request_entry_bar_ts'),
                                    policy_entry_bar_ts=payload.get('policy_entry_bar_ts'))
        scope = payload.get('explicit_exit_scope')
        scoped = scope is not None and self._scope_matches_position(scope, position)
        bound = (request['entry_bar_ts'] is not None or scope is None) and (
            self._entry_matches(request['entry_bar_ts'], position)
            and self._entry_matches(request.get('policy_entry_bar_ts'), position))
        if not scoped and not bound:
            if scope is not None and self._scope_has_pending_openings(intent):
                return
            self.intents.finish_exit_request(intent, token)
            return
        # Another request can already own the single executable close slot.
        # Leave this request durable until that attempt's outcome is known.
        if self.intents.all(strategy=strategy, conid=conid, kind='CLOSE', active=True):
            return
        # The previous attempt was refused: the request stays durable and is
        # re-attempted, but spaced out (protection is repaired in between).
        if self._retry_blocked('close', strategy, conid):
            return
        next_intent = self.intents.create(strategy, conid, 'CLOSE',
            dict(bar_ts=request['bar_ts'], quantity=position['quantity'], reason=request['reason'],
                 ident=self._resolve_exact(conid), policy_entry_bar_ts=request.get('policy_entry_bar_ts'),
                 request_entry_bar_ts=request['entry_bar_ts'], exit_request_active=True,
                 exit_request_id=request['request_id'], explicit_exit_scope=scope), status='WAITING')
        if next_intent['payload'].get('exit_request_id') != request['request_id']:
            return  # create returned a different already-active request
        self.intents.finish_exit_request(intent, token)
        self._advance_close(next_intent)

    # -- an exit that is waiting says so (BUG-168) ------------------------------
    #
    # A strategy's close can wait inside _advance_close for as long as an
    # operator takes to notice: behind an entry of its own with no broker
    # order, behind a stop attempt with no order number, with its stop
    # cancelled and the position unreadable, as a submission whose outcome is
    # unknown, or behind a trader read that stays incomplete. Each of those
    # was a bare ``return`` (measured: a SELL signal and four management
    # passes, no SELL at the broker and not one record at INFO or above).
    # Each now says so ONCE per close and cause - one log line - and keeps the
    # sentence for the answer of `mmr close`. It reports and nothing else: no
    # order, cancel, retry or resolution depends on anything kept here, and
    # nothing is written to the decision log (whose 'open' / 'close' rows the
    # per-bar dedup and the count of openings read).
    CLOSE_WAIT_REPEAT_S = 300.0             # a line that is repeated while it lasts is said this often
    CLOSE_WAIT_READ_AFTER_S = 60.0          # an incomplete read is an ordinary moment until it has lasted this long

    @staticmethod
    def _wait_now() -> float:
        return time.time()

    def _say_wait(self, key, cause: str, *, after_s: float = 0.0, repeat_s: Optional[float] = None) -> Optional[bool]:
        """Is the wait ``cause`` of ``key`` to be said at this pass?

        True: for the first time. False: again, ``repeat_s`` after it was
        last said. None: not now - it was said and is not due again, or it
        has not lasted ``after_s`` yet. A cause is said once however often
        the wait changes to another cause and back; ``after_s`` counts from
        the pass at which the wait became this cause.
        """
        waits = self._volatile('_waits_said', dict)
        now = self._wait_now()
        state: Optional[dict[str, Any]] = waits.get(key)
        if state is None:
            if len(waits) >= 256:
                waits.clear()       # bounded: at worst a line is said once more than it had to be
            state = {'cause': None, 'since': now, 'said': {}}
            waits[key] = state
        if state['cause'] != cause or now < state['since']:
            state['cause'], state['since'] = cause, now     # a clock that ran backwards starts the count again
        said: dict[str, float] = state['said']
        last = said.get(cause)
        if last is None:
            if now - state['since'] < after_s:
                return None
        elif repeat_s is None or 0 <= now - last < repeat_s:
            return None
        said[cause] = now
        return last is None

    def _close_waits(self, intent: dict, cause: str, sentence: str, *, log=None, after_s: float = 0.0,
                     repeat_s: Optional[float] = None) -> None:
        """Say that the close ``intent`` is not going out, and why. Report only.

        One line per close and cause (WARNING unless ``log`` says otherwise)
        and the sentence kept for `mmr close` (_operator_close_report). Never
        raises: what is said about a wait must not become a reason for the
        close to fail.
        """
        try:
            intent_id, strategy, conid = intent['intent_id'], intent['strategy'], intent['conid']
            sentences = self._volatile('_close_wait_sentences', dict)
            if len(sentences) >= 256 and intent_id not in sentences:
                sentences.clear()
            sentences[intent_id] = sentence
            first = self._say_wait(('close', intent_id), cause, after_s=after_s, repeat_s=repeat_s)
            if first is None:
                return
            (log or logging.warning)(
                'auto-executor: CLOSE %s for %s conId %s is WAITING and has NOT been sent%s: %s',
                intent_id, strategy, conid, '' if first else ' (still)', sentence)
        except Exception:
            try:
                logging.exception('auto-executor: a waiting close could not be reported: %s',
                                  intent.get('intent_id'))
            except Exception:
                pass

    def _close_wait_over(self, intent: dict) -> None:
        """The close left _advance_close's waits (sent, or finished): forget what was said."""
        self._volatile('_waits_said', dict).pop(('close', intent['intent_id']), None)
        self._volatile('_close_wait_sentences', dict).pop(intent['intent_id'], None)

    def _close_wait_said(self, intent: dict, cause: str) -> bool:
        state = self._volatile('_waits_said', dict).get(('close', intent['intent_id']))
        return bool(state and cause in state['said'])

    def _incomplete_read_words(self) -> str:
        """What the trader's last account-wide snapshot said about itself.

        Read from the snapshot this pass already holds - never a new request.
        """
        snapshot = (getattr(self, '_snapshot_cache', None) or {}).get(('', ()))
        if not isinstance(snapshot, dict):
            return 'the trader gave no completeness detail'
        flags = ', '.join(f'{name}={snapshot[name]!r}' for name in (
            'complete', 'orders_complete', 'executions_complete', 'positions_complete') if name in snapshot)
        return f'the trader last answered {flags}' if flags else 'the trader gave no completeness detail'

    @staticmethod
    def _release_commands(strategy: str, conid, intent_id: str) -> str:
        return (f'Inspect with `mmr strategies intents --strategy {strategy} --conid {conid}`; after confirming at '
                f'the broker (`mmr orders`, `mmr trades`) that no order carries the intent id {intent_id}, '
                f'release it with `mmr strategies resolve-intent {intent_id} --reason "..." --attest`')

    def _advance_close(self, intent):
        """Keep exit intent alive while cancelling conflicting executable work.

        No policy gate refuses this exit. Cancellation uncertainty leaves a
        durable pending reduction that management retries independently of the
        strategy, instead of submitting a second executable SELL. A trader
        DEFERRED verdict is a deferral, not a refusal: the same request is
        retried with backoff (a fresh explicit SELL marks it
        ``deferred_retry_requested`` and skips the wait) and only once the
        foreign orders it named are no longer observed working.
        """
        self._reconcile_intent(intent)
        if intent['status'] in TERMINAL or intent['payload'].get('order_ids'):
            self._close_wait_over(intent)
            return
        if intent['payload'].get('attribution_unresolved'):
            return
        if intent['payload'].get('deferred_at') is not None:
            due = bool(intent['payload'].get('deferred_retry_requested')) or self._deferral_due(intent)
            if not due or self._deferral_still_holds(intent):
                return
        competing = self._competing_reduction(intent)
        if competing is not None:
            # Another submitter already owns this holding's physical reduction
            # until its outcome is known. Waiting here, before any cancellation,
            # also leaves our own protection in place meanwhile.
            self._warn_once(('exclusive', intent['intent_id'], competing), logging.warning,
                            'auto-executor: durable close %s for %s/%s waits: %s',
                            intent['intent_id'], intent['strategy'], intent['conid'], competing)
            return
        if intent['status'] in ('SUBMITTING', 'UNKNOWN', 'WORKING') and (
                intent['payload'].get('proposal_id') or intent['payload'].get('emergency')
                or 'cumulative_filled' in intent['payload']):
            # Restored emergency receipts can retain permId/reference while
            # lacking a cancellation ID or proposal. Observed/attempted work
            # still needs exact no-send proof before another submission.
            # A native pre-proposal SUBMITTING claim has none of these facts.
            try:
                snapshot = self._execution_snapshot(intent)
            except Exception as exc:
                logging.warning('auto-executor: exit %s awaits retry proof: %s',
                                intent['intent_id'], exc)
                return
            # Resumed, re-filed, adopted or left - by the trader's journal, and
            # for a close an earlier process left by its proposal as well
            # (owner decisions 18 and 19). Judged here, before anything is
            # cancelled; the judgement itself sends and cancels nothing.
            verdict = self._resolve_unsubmitted_close(intent, snapshot)
            if verdict == 'settled':
                return
            if verdict != 'resume':
                proposal = intent['payload'].get('proposal_id')
                self._close_waits(intent, 'unknown-close', (
                    f"an earlier submission of this close ({intent['status']}"
                    + (f', proposal #{proposal}' if proposal else '')
                    + ') has no broker order on record and the trader has not proved that nothing was sent, so it '
                    'is not sent again until the trader proves that or an operator resolves it. No sale is on '
                    'record for this close, and the holding\'s protective stop is not put back while the close '
                    'is on file: the holding may have NO stop. '
                    + self._release_commands(intent['strategy'], intent['conid'], intent['intent_id'])))
                return
            if intent['payload'].get('proposal_id'):
                self.intents.update(intent, resume_approval=True)
        strategy, conid = intent['strategy'], intent['conid']
        try:
            if not self._close_entry_matches(intent, self.state.open_position(strategy, conid)):
                self.intents.update(intent, status='RESOLVED',
                                    never_submitted=self._unsubmitted_close(intent))
                return
            if 'ident' not in intent['payload']:
                self.intents.update(intent, ident=self._resolve_exact(conid))
            opens = self.intents.all(strategy=strategy, conid=conid, kind='OPEN', active=True)
            for opening in opens:
                if self._opening_is_broker_terminal(opening):
                    # Final quantity can remain unknown after bounded history
                    # replay even though IB proves the BUY has no live
                    # remainder. Retain that opening reservation, but allow
                    # reduction of the independently confirmed owned shares.
                    self._reconcile_intent(opening)
                    continue
                ids = opening['payload'].get('order_ids', [])
                if not ids:
                    # unresolved opening must be reconciled before exit size is final
                    self._close_waits(intent, f"behind-entry:{opening['intent_id']}", (
                        f"it waits behind this strategy's own entry {opening['intent_id']} "
                        f"({opening['status']}), which has no broker order on record: the size of the exit is not "
                        'final until that entry is resolved, and the shares already held stay unsold meanwhile. '
                        + self._release_commands(strategy, conid, opening['intent_id'])))
                    return
                if not all(self._cancel_order(oid) for oid in ids):
                    return
                self._reconcile_intent(opening)
            position = self.state.open_position(strategy, conid)
            if not position or not self._close_entry_matches(intent, position):
                self.intents.update(intent, status='RESOLVED',
                                    never_submitted=self._unsubmitted_close(intent))
                return
            broker, complete = self._position_snapshot()
            if not complete:
                if not self._close_wait_said(intent, 'stop-cancelled-position-unreadable'):
                    # (said already: this is that wait a pass later - its stop
                    # is cancelled and the position still cannot be read)
                    self._close_waits(intent, 'position-read', (
                        "the trader's position read has stayed incomplete for longer than "
                        f'{self.CLOSE_WAIT_READ_AFTER_S:g}s ({self._incomplete_read_words()}): the exit of this '
                        'holding and the repair of its stop wait for a complete read; the close is sent at the '
                        'first pass that has one. `mmr status` shows the trader\'s link to IB'),
                        after_s=self.CLOSE_WAIT_READ_AFTER_S)
                return
            broker_qty = broker.get(conid, 0.0)
            if not math.isfinite(broker_qty):
                return
            qty = reducible_quantity(position['quantity'], broker_qty)
            if not self._execution_snapshot().get('complete', False):
                # An incomplete order book defers this close exactly like the
                # incomplete position read above. Letting the protective lookup
                # raise here escalated a routine, still-WAITING close into the
                # emergency path: two independent submitters for one holding.
                self._close_waits(intent, 'order-read', (
                    "the trader's account-wide order snapshot has stayed incomplete for longer than "
                    f'{self.CLOSE_WAIT_READ_AFTER_S:g}s ({self._incomplete_read_words()}): the exit of this '
                    'holding and the repair of its stop wait for a complete read; the close is sent at the first '
                    'pass that has one. `mmr status` shows the trader\'s link to IB and its execution journal'),
                    after_s=self.CLOSE_WAIT_READ_AFTER_S)
                return
            # Learn a certain DEFERRED verdict BEFORE cancelling our own stop:
            # if foreign working reductions already reserve the whole position
            # the trader will defer this close, and cancelling first would
            # leave the holding protected only by the foreign order.
            rows = self._records(self._execution_snapshot().get('orders', []))
            predicted = self._foreign_reservation_covering(strategy, conid, broker_qty, rows)
            if predicted is not None:
                self._defer_close(intent, predicted, predicted=True,
                                  figures=self._foreign_cover(strategy, conid, broker_qty, rows))
                return
            own = self._own_live_protectives(self._get_sdk(), strategy, conid)
            for protective in self.intents.all(strategy=strategy, conid=conid, kind='PROTECTIVE', active=True):
                if protective['payload'].get('attribution_unresolved'):
                    return  # uncertainty is a reservation even without a cancellation ID
                ids = protective['payload'].get('order_ids', [])
                if not ids or not all(isinstance(oid, int) and not isinstance(oid, bool) and oid > 0
                                      for oid in ids):
                    # a lost acknowledgment or legacy zero ID cannot release protection
                    self._close_waits(intent, f"behind-stop-attempt:{protective['intent_id']}", (
                        f"it waits behind the protective stop attempt {protective['intent_id']} "
                        f"({protective['status']}), which has no order number on record: a stop may be working at "
                        'the broker that cannot be cancelled by number, so the close is not sent, and that '
                        'attempt also holds back the repair of the stop. '
                        + self._release_commands(strategy, conid, protective['intent_id'])))
                    return
                for oid in ids:
                    if oid not in own:
                        own.append(oid)
            tracked = position.get('protective_order_id')
            if tracked and int(tracked) not in own:
                own.append(int(tracked))
            if not all(self._cancel_protective(strategy, conid, oid, intent['payload']['reason']) for oid in own):
                return
            # Fills may race with cancellation. Refresh both ownership and
            # broker quantity after cancellation confirmation before sizing.
            self._reconcile_intents(strategy, conid)
            if self.intents.all(strategy=strategy, conid=conid, kind='PROTECTIVE', active=True):
                return  # new or still-uncertain protection must join the next cancellation cycle
            position = self.state.open_position(strategy, conid)
            broker, complete = self._position_snapshot()
            if not complete:
                self._close_waits(intent, 'stop-cancelled-position-unreadable', (
                    f"the holding's protective stop (order(s) {', '.join(str(oid) for oid in own) or 'none on record'}"
                    ') has been cancelled for this close and the account position cannot be read '
                    f'({self._incomplete_read_words()}): the holding has NO protective stop until the position '
                    'reads again; the close is sent at the first pass that reads it. `mmr status` shows the '
                    "trader's link to IB"))
                return
            if not position or not self._close_entry_matches(intent, position):
                self.intents.update(intent, status='RESOLVED',
                                    never_submitted=self._unsubmitted_close(intent))
                self._load_open_view()
                return
            broker_qty = broker.get(conid, 0.0)
            if not math.isfinite(broker_qty):
                return
            qty = reducible_quantity(position['quantity'], broker_qty)
            if qty <= 0 and not self._confirmed_absent(conid):
                return
            if qty <= 0:
                self.state.record_close(strategy, conid, 'CLOSED_EXTERNALLY',
                                        'complete broker snapshot confirms no reducible holding')
                self.intents.update(intent, status='RESOLVED',
                                    never_submitted=self._unsubmitted_close(intent))
                self._load_open_view()
                return
            epoch = position.get('ownership_epoch')
            if epoch is None:
                self._warn_ownership_pending(strategy, conid, 'legacy holding')
                return
            bound_epoch = intent['payload'].get('ownership_epoch')
            if bound_epoch is not None and bound_epoch != epoch:
                # A proven-unsent retry still has an immutable physical
                # identity. Its request can transfer to a new attempt.
                self.intents.update(intent, status='RESOLVED',
                                    never_submitted=self._unsubmitted_close(intent))
                return
            self.intents.update(intent, quantity=qty, ownership_epoch=epoch,
                                ownership_started_at=position.get('ownership_started_at'))
            self._close_wait_over(intent)
            self._submit_intent(intent)
        except ExecutorAccountMismatch:
            raise       # an account switch is not a storage failure: no emergency exit is filed
        except Exception as exc:
            logging.warning('auto-executor: exit %s remains pending: %s', intent['intent_id'], exc)
            self._remember_emergency_exit(strategy, conid, dt.datetime.fromisoformat(intent['payload']['bar_ts']),
                                          intent['payload'].get('reason', 'pending exit'),
                                          entry_bar_ts=intent['payload'].get('policy_entry_bar_ts'),
                                          request_entry_bar_ts=intent['payload'].get('request_entry_bar_ts'),
                                          explicit_exit_scope=intent['payload'].get('explicit_exit_scope'),
                                          capture_explicit=False, parent_intent_id=intent['intent_id'])
            self._retry_emergency_exits()

    @staticmethod
    def _emergency_identity(parent_intent_id=None, ownership_epoch=None) -> str:
        identity = f'emergency-{int(time.time() * 1000):x}-{uuid.uuid4().hex[:12]}'
        if parent_intent_id is not None:
            # Full digest, fixed size even for long server-side identifiers.
            # The resulting ID fits the RPC's 160-byte recovery-ID limit.
            identity += '-parent-' + hashlib.sha256(parent_intent_id.encode()).hexdigest()
        if ownership_epoch is not None:
            if (not isinstance(ownership_epoch, str) or len(ownership_epoch) != 32
                    or any(char not in '0123456789abcdef' for char in ownership_epoch)):
                raise AutoExecutionError('invalid emergency ownership epoch')
            identity += '-epoch-' + ownership_epoch
        return identity

    @staticmethod
    def _emergency_epoch(identity):
        if '-epoch-' not in identity:
            return None
        epoch = identity.rsplit('-epoch-', 1)[1]
        return epoch if len(epoch) == 32 and all(char in '0123456789abcdef' for char in epoch) else None

    def _remember_emergency_exit(self, strategy, conid, bar_ts, reason, *, entry_bar_ts=None,
                                 request_entry_bar_ts=None, explicit_exit_scope=None, capture_explicit=True,
                                 parent_intent_id=None):
        key = (strategy, conid)
        policy_entry = self._entry_text(entry_bar_ts)
        if capture_explicit and policy_entry is None and explicit_exit_scope is None:
            explicit_exit_scope = self._capture_exit_scope(strategy, conid)
        with self._view_lock:
            if key not in self._emergency_exits:
                self._emergency_exits[key] = dict(
                    intent_id=self._emergency_identity(parent_intent_id), parent_intent_id=parent_intent_id,
                    strategy=strategy, conid=conid, bar_ts=timestamp_text(bar_ts),
                    reason=reason, attempted=False, policy_entry_bar_ts=policy_entry,
                    request_entry_bar_ts=self._entry_text(request_entry_bar_ts),
                    explicit_exit_scope=merge_exit_scopes(None, explicit_exit_scope))
            else:
                previous = self._emergency_exits[key]
                previous['explicit_exit_scope'] = merge_exit_scopes(
                    previous.get('explicit_exit_scope'), explicit_exit_scope)
                old_policy = previous.get('policy_entry_bar_ts')
                owned = next((row for row in self._managed_view
                              if (row['strategy_name'], row['conid']) == key), None)
                binding = self._entry_text(request_entry_bar_ts) or policy_entry or (
                    self._entry_text(owned['entry_bar_ts']) if owned else None)
                retained = previous.get('successor_exit')
                newest = (retained['entry_bar_ts'] if retained else
                          previous.get('request_entry_bar_ts') or old_policy)
                # Exception retries of A cannot downgrade a retained B.
                if binding is not None and newest is not None and binding < newest:
                    return
                if not previous['attempted']:
                    if policy_entry is None or old_policy is not None:
                        previous.update(policy_entry_bar_ts=policy_entry, reason=reason,
                                        bar_ts=timestamp_text(bar_ts))
                    if previous.get('request_entry_bar_ts') is not None and binding is not None:
                        previous['request_entry_bar_ts'] = binding
                elif binding is not None:
                    policy = None if old_policy is None or policy_entry is None else policy_entry
                    if retained and retained.get('policy_entry_bar_ts') is None:
                        policy = None
                    if (not retained or retained['entry_bar_ts'] != binding
                            or retained.get('policy_entry_bar_ts') != policy):
                        previous['successor_exit'] = dict(
                            request_id=uuid.uuid4().hex, entry_bar_ts=binding,
                            policy_entry_bar_ts=policy, bar_ts=timestamp_text(bar_ts), reason=reason)
                    if policy_entry is None:
                        previous.update(policy_entry_bar_ts=None, reason=reason)
        logging.critical('auto-executor: emergency exit pending for %s/%s; local durability is degraded',
                         strategy, conid)

    def _emergency_facts(self, intent, rows, belongs, owned, checkpoints, scope) -> OnDemand:
        """One cached intent as the emergency sizing may ask about it.

        Each fact is the expression the inline loop evaluated, kept as it was
        and evaluated when - and only if - the sizing asks: a cell that cannot
        be read raises to the sizing at the point the loop would have raised,
        and a cell the loop never looked at is never looked at. ``matched`` is
        the broker rows of the intent, found once and shared by the two facts
        that are read from them.
        """
        facts = OnDemand(
            matched=lambda: [row for row in rows if belongs(row, self._broker_intent_id(intent),
                                                             intent['payload'].get('order_ids', []))],
            opening=lambda: intent['kind'] == 'OPEN',
            unsubmitted_close=lambda: bool(self._unsubmitted_close(intent)),
            ownership_proven=lambda: not (intent['payload'].get('attribution_unresolved')
                                          or intent['payload'].get('ownership_epoch') is None),
            current_holding=lambda: intent['payload']['ownership_epoch'] == owned.get('ownership_epoch'),
            terminal=lambda: intent['status'] in TERMINAL,
            unsent_waiting_close=lambda: (intent['kind'] == 'CLOSE' and intent['status'] == 'WAITING'
                                          and not intent['payload'].get('proposal_id')
                                          and not intent['payload'].get('order_ids')),
            fills=lambda: _FilledCells(facts.matched),
            ambiguous=lambda: any(row.get('identityAmbiguous', False) for row in facts.matched),
            checkpoint=lambda: checkpoints.get(intent['intent_id'], 0.0),
            covered=lambda: (intent['kind'] == 'OPEN' and scope is not None
                             and self._scope_accepts_opening(scope, intent)),
            entry=lambda: self._entry_text(intent['payload']['bar_ts']))
        return facts

    def _retry_emergency_exits(self):
        if self._account_refusal() is not None:
            return
        with self._view_lock:
            pending = list(self._emergency_exits.values())
            positions = [dict(row) for row in self._managed_view]
        for emergency in pending:
            try:
                prior = None
                strategy, conid = emergency['strategy'], emergency['conid']
                snapshot = self._execution_snapshot()
                if not snapshot.get('complete', False):
                    continue
                rows = snapshot.get('orders', [])
                if hasattr(rows, 'to_dict'):
                    rows = rows.to_dict('records')
                def belongs(row, intent_id, ids=()):
                    return (int(row.get('conId', 0) or 0) == conid
                            and self._matches_intent_order(row, intent_id, ids))
                placed = [row for row in rows if belongs(row, emergency['intent_id'], emergency.get('order_ids', []))]
                if placed:
                    try:
                        restored = self.intents.restore_exit(
                            emergency['intent_id'], strategy, conid,
                            dict(bar_ts=emergency['bar_ts'], reason=emergency['reason'],
                                 order_ids=[int(row['orderId']) for row in placed if int(row['orderId']) > 0],
                                 emergency=True, policy_entry_bar_ts=emergency.get('policy_entry_bar_ts'),
                                 request_entry_bar_ts=emergency.get('request_entry_bar_ts'),
                                 explicit_exit_scope=emergency.get('explicit_exit_scope'),
                                 ownership_epoch=emergency.get('ownership_epoch'),
                                 ownership_started_at=emergency.get('ownership_started_at'),
                                 attribution_unresolved=emergency.get('ownership_epoch') is None,
                                 exit_request_active=True))
                        if emergency.get('explicit_exit_scope') is not None:
                            self.intents.retain_exit_scope(restored, emergency['explicit_exit_scope'])
                        if emergency.get('successor_exit'):
                            self._retain_close_successor(restored, emergency['successor_exit'])
                        self._reconcile_intent(restored)
                        if restored['status'] in TERMINAL:
                            # The attempt is reconciled: release the mailbox
                            # BEFORE the residual close is minted, or the
                            # durable path would wait on an attempt that is
                            # already accounted for. The restored intent is
                            # durable, so a failure below is retried by the
                            # next management pass.
                            with self._view_lock:
                                self._emergency_exits.pop((strategy, conid), None)
                            self._finish_close_request(restored)
                        continue
                    except Exception:
                        # The broker order still exists even if neither local
                        # journal can acknowledge it. Never submit it again.
                        continue
                if emergency['attempted']:
                    lookup = getattr(self._get_sdk(), 'execution_snapshot', None)
                    if not callable(lookup):
                        continue
                    prior = self._snapshot_read(lookup, intent_id=emergency['intent_id'])
                    if not prior.get('retry_safe', False):
                        continue
                    successor = emergency.get('successor_exit')
                    if successor:
                        # RETRYABLE plus an empty scoped topology proves the
                        # old wire intent never sent an order. The successor
                        # can need a different quantity, so give it a new ID
                        # instead of changing the old request's fingerprint.
                        if prior.get('orders') is None or len(prior['orders']):
                            continue
                        replacement = dict(
                            intent_id=self._emergency_identity(emergency.get('parent_intent_id')),
                            parent_intent_id=emergency.get('parent_intent_id'),
                            strategy=strategy, conid=conid, attempted=False,
                            bar_ts=successor['bar_ts'], reason=successor['reason'],
                            policy_entry_bar_ts=successor.get('policy_entry_bar_ts'),
                            request_entry_bar_ts=successor['entry_bar_ts'],
                            explicit_exit_scope=merge_exit_scopes(None, emergency.get('explicit_exit_scope')))
                        with self._view_lock:
                            if self._emergency_exits.get((strategy, conid)) is emergency:
                                self._emergency_exits[(strategy, conid)] = replacement
                                pending.append(replacement)
                        continue
                owned = next((row for row in positions
                              if row['strategy_name'] == strategy and row['conid'] == conid), None)
                if owned is None:
                    # Unavailable ownership is not permission to sell manual
                    # inventory. A never-attempted request whose holding is
                    # durably gone (the durable close won, or it was closed
                    # externally) has nothing left to reduce and must not keep
                    # reserving the key against new opens.
                    if not emergency['attempted'] and self._holding_durably_gone(strategy, conid):
                        with self._view_lock:
                            if self._emergency_exits.get((strategy, conid)) is emergency:
                                self._emergency_exits.pop((strategy, conid), None)
                        logging.info('auto-executor: emergency exit for %s/%s released: holding is gone and '
                                     'no attempt was ever sent', strategy, conid)
                    continue
                scope = emergency.get('explicit_exit_scope')
                scoped = scope is not None and self._scope_matches_position(scope, owned)
                bound = (scope is None or emergency.get('request_entry_bar_ts') is not None) and (
                    self._entry_matches(emergency.get('policy_entry_bar_ts'), owned)
                    and self._entry_matches(emergency.get('request_entry_bar_ts'), owned))
                if not scoped and not bound:
                    if (scope is not None and self._scope_matches_position(
                            scope, self.state.open_position(strategy, conid))):
                        # Durable ownership still matches the captured SELL,
                        # but its published view has not caught up. Retain the
                        # request without sizing or sending from the stale view.
                        continue
                    expected = emergency.get('request_entry_bar_ts') or emergency.get('policy_entry_bar_ts')
                    if expected is not None and expected > self._entry_text(owned['entry_bar_ts']):
                        continue  # cached ownership has not caught up with the validated request
                    if not emergency['attempted']:
                        with self._view_lock:
                            self._emergency_exits.pop((strategy, conid), None)
                    continue
                # The size is decided by the pure, contracted
                # trader.trading.emergency_quantity from what memory holds
                # about each intent of this key. Of the intents nothing is
                # read here: the sizing is handed them one at a time, as it
                # reaches them, and reads each fact when it asks
                # (_emergency_facts) - as the loop that stood here did. A
                # payload it has no reason to look at cannot stop the exit,
                # and one it must look at stops it with the exception the
                # read raised.
                # One read IS earlier than it was: the request's two entry
                # cells are taken here, once, where the loop took them inside
                # itself for each receipt it counted. The request is a dict
                # this executor builds and .get cannot raise, so nothing that
                # can be observed has moved.
                quantity = float(owned['quantity'])
                checkpoints = owned.get('fill_checkpoints', {})
                sizing = emergency_inventory_as_reached(
                    quantity,
                    (self._emergency_facts(intent, rows, belongs, owned, checkpoints, scope)
                     for intent in self.intents.cached()
                     if (intent['strategy'], intent['conid']) == (strategy, conid)),
                    scope is not None,
                    emergency.get('request_entry_bar_ts') or emergency.get('policy_entry_bar_ts'))
                if sizing.refusal is not None:
                    raise AutoExecutionError(sizing.refusal)
                if sizing.superseded:
                    if not emergency['attempted']:
                        with self._view_lock:
                            self._emergency_exits.pop((strategy, conid), None)
                    continue
                broker, complete = self._position_snapshot()
                if not complete:
                    continue
                quantity = emergency_reduction_quantity(sizing.quantity, broker.get(conid, 0.0))
                if quantity <= 0:
                    continue
                epoch = owned.get('ownership_epoch')
                if epoch is None:
                    self._warn_ownership_pending(strategy, conid, 'legacy holding')
                    continue
                if emergency['attempted'] and emergency.get('ownership_epoch') != epoch:
                    # The scoped lookup above proved this attempt sent no
                    # order. A different holding needs a new physical ID,
                    # even when the retained explicit request still applies.
                    if prior is None or prior.get('orders') is None or len(prior['orders']):
                        continue
                    replacement = dict(emergency, attempted=False,
                                       intent_id=self._emergency_identity(emergency.get('parent_intent_id')))
                    replacement.pop('ownership_epoch', None)
                    replacement.pop('ownership_started_at', None)
                    with self._view_lock:
                        if self._emergency_exits.get((strategy, conid)) is emergency:
                            self._emergency_exits[(strategy, conid)] = replacement
                            pending.append(replacement)
                    continue
                endpoint = getattr(self._get_sdk(), 'emergency_close_position', None)
                if not callable(endpoint):
                    raise AutoExecutionError('SDK has no journal-independent reduce-only endpoint')
                if not emergency['attempted']:
                    emergency['intent_id'] = self._emergency_identity(emergency.get('parent_intent_id'), epoch)
                    emergency.update(ownership_epoch=epoch,
                                     ownership_started_at=owned.get('ownership_started_at'))
                emergency['attempted'] = True
                # The durable close for this key waits on this attempt until it
                # is reconciled, bounded by EMERGENCY_HANDOFF_SECONDS from here.
                emergency['attempted_at'] = time.time()
                result = endpoint(con_id=conid, quantity=quantity, strategy_name=strategy,
                                  client_intent_id=emergency['intent_id'])
                self._snapshot_cache = None
                if not result.is_success():
                    logging.error('auto-executor: emergency reduction remains pending: %s', result.error)
            except Exception:
                logging.exception('auto-executor: emergency reduction pending; no local durability claim')

    def _stop_after_emergency_fill(self, intent: dict) -> None:
        """An emergency SELL that sold its holding out cancels that holding's stop.

        The emergency SELL is sent while the executor cannot write its
        journal, at once and BESIDE the holding's working protective stop: a
        close cancels the stop first, and a stop cancelled for a SELL that
        then cannot be sent leaves the holding with neither. Nothing cancelled
        the stop afterwards either (measured: SELL 40 MKT and SELL 40 STP
        working for a holding of 40, the stop still working after the SELL had
        filled and the journal was back; triggered later it sells other shares
        of the instrument in the account, or opens a short). The owner's
        answer (2026-12-15): the SELL goes out as it does, and once it is seen
        filled the executor cancels that holding's stop and waits for the
        cancel.

        ``intent`` is the emergency SELL as restored in the journal, marked
        ``stop_after_fill='due'`` by the reconciliation that first saw it
        ended with a fill; an emergency SELL that ended before that mark
        existed is not looked at.

        - FILLED, and the holding it was sent for (the same ownership epoch)
          is no longer open: every protective order ON RECORD for that holding
          - the order numbers of the PROTECTIVE intents of that epoch, never
          an order found by its reference - that is still working is
          cancelled, and the cancel is awaited as a close awaits it
          (``_cancel_order``). Not confirmed, or refused: said, and asked
          again at the next management pass. A stop that has itself FILLED
          since the SELL was made has nothing to cancel, and that is an ERROR
          naming both quantities.
        - Ended with the holding still open (Cancelled after a part fill, or
          Filled for less than the holding): the stop is left as it is and one
          ERROR says so. A Filled SELL is looked at again when its holding is
          gone.

        Nothing here sends, sizes, delays or refuses an order, and a stop is
        cancelled only for a holding this journal records as sold out.
        """
        payload = intent['payload']
        mark = payload.get('stop_after_fill')
        if (mark not in ('due', 'part') or intent['kind'] != 'CLOSE' or not payload.get('emergency')
                or intent['status'] not in ('FILLED', 'CANCELLED')):
            return
        epoch = payload.get('ownership_epoch')
        if epoch is None or payload.get('attribution_unresolved'):
            return
        strategy, conid, identity = intent['strategy'], int(intent['conid']), intent['intent_id']
        sold = float(payload.get('cumulative_filled') or 0.0)
        orders = ', '.join(str(oid) for oid in payload.get('order_ids') or []) or 'not on record'
        position = self.state.open_position(strategy, conid)
        held = position is not None and position.get('ownership_epoch') == epoch
        stops = [stop for stop in self.intents.all(strategy=strategy, conid=conid, kind='PROTECTIVE')
                 if stop['payload'].get('ownership_epoch') == epoch]
        if intent['status'] != 'FILLED' or held:
            if held and mark == 'due':
                working = sorted({int(oid) for stop in stops if stop['status'] not in TERMINAL
                                  for oid in stop['payload'].get('order_ids') or []})
                self._warn_once(('stop-after-emergency', identity, 'part'), logging.error,
                                'auto-executor: the emergency SELL of %s conId %s (order(s) %s) ended %s having sold '
                                '%s, and the holding it was sent for still has %s: its protective stop (order(s) %s) '
                                'is NOT cancelled on account of that SELL and is left as it is - it may cover another '
                                'quantity than the holding does now. `mmr orders` shows what is working for the '
                                'instrument, `mmr strategies intents --strategy %s` what the executor has on file',
                                strategy, conid, orders, intent['status'], f'{sold:g}',
                                f"{float(position['quantity']):g}",
                                ', '.join(str(oid) for oid in working) or 'none on record as working', strategy)
            closing = 'part' if intent['status'] == 'FILLED' and held else 'left'
            if closing != mark:
                self.intents.update(intent, stop_after_fill=closing)
            return
        try:
            made = int(identity.split('-')[1], 16) / 1000.0 if identity.startswith('emergency-') else None
        except (ValueError, IndexError):
            made = None
        refused = self._volatile('_cancel_refused', dict)
        waiting, cancelled, filled = False, [], []
        for stop in stops:
            ids = stop['payload'].get('order_ids') or []
            was_working = stop['status'] not in TERMINAL
            if was_working:
                if (stop['payload'].get('attribution_unresolved') or not ids
                        or not all(isinstance(oid, int) and not isinstance(oid, bool) and oid > 0 for oid in ids)):
                    # No order number to cancel by, or fills whose owner is not
                    # proven: it is not cancelled by guess.
                    waiting = True
                    self._warn_once(('stop-after-emergency', identity, 'unidentified', stop['intent_id']),
                                    logging.error,
                                    'auto-executor: the emergency SELL of %s conId %s (order(s) %s) sold the holding '
                                    'out, and the protective stop attempt %s (%s) of that holding cannot be cancelled '
                                    'by number (%s): a stop may be working at the broker with no holding behind it. '
                                    '`mmr orders` shows it; `mmr cancel <id>` removes it',
                                    strategy, conid, orders, stop['intent_id'], stop['status'],
                                    'its fills are not attributed yet' if ids else 'no order number is on record')
                    continue
                unconfirmed = [oid for oid in ids if not self._cancel_order(oid)]
                if unconfirmed:
                    waiting = True
                    for oid in unconfirmed:
                        reason = refused.get(int(oid))
                        self._warn_once(('stop-after-emergency', identity, 'cancel', int(oid), reason),
                                        logging.warning if reason is None else logging.error,
                                        'auto-executor: the emergency SELL of %s conId %s (order(s) %s) sold the '
                                        'holding out; the cancel of its protective stop %s %s. Until the cancel is '
                                        'confirmed that stop is working with no holding behind it; it is asked again '
                                        'on every management pass',
                                        strategy, conid, orders, oid,
                                        'is not confirmed yet' if reason is None
                                        else f'was REFUSED by the trader: {reason}')
                    continue
                self._snapshot_cache = None     # a terminal-only probe can reveal a newer fill too
                self._reconcile_intent(stop)
                if stop['status'] not in ('FILLED', 'CANCELLED'):
                    waiting = True              # the terminal probe did not checkpoint its fills yet
                    continue
            ended = stop['payload'].get('terminal_observed_at')
            meanwhile = was_working or made is None or (
                isinstance(ended, (int, float)) and not isinstance(ended, bool) and ended >= made)
            stop_sold = float(stop['payload'].get('cumulative_filled') or 0.0)
            if stop['status'] == 'FILLED' and stop_sold > 0 and meanwhile:
                filled.append((ids, stop_sold))
            elif was_working:
                cancelled.append((ids, stop_sold))
        if waiting:
            return
        for ids, stop_sold in filled:
            self._warn_once(('stop-after-emergency', identity, 'stop-filled', tuple(ids)), logging.error,
                            'auto-executor: the emergency SELL of %s conId %s (order(s) %s) sold %s, and the '
                            "holding's protective stop (order(s) %s) has itself FILLED, selling %s: there is nothing "
                            'to cancel. Both were working for one holding; what the two sold beyond it came out of '
                            'other shares of this instrument in the account or opened a short. `mmr portfolio` shows '
                            'the position, `mmr strategies fills --strategy %s` the fills',
                            strategy, conid, orders, f'{sold:g}', ', '.join(str(oid) for oid in ids),
                            f'{stop_sold:g}', strategy)
        for ids, stop_sold in cancelled:
            logging.info("auto-executor: the emergency SELL of %s conId %s (order(s) %s) sold the holding out (%s): "
                         "the holding's protective stop (order(s) %s) is cancelled%s",
                         strategy, conid, orders, f'{sold:g}', ', '.join(str(oid) for oid in ids),
                         f' (it had sold {stop_sold:g} itself)' if stop_sold > 0 else '')
        self.intents.update(intent, stop_after_fill='done')

    def _confirmed_absent(self, conid: int) -> bool:
        """True only when a FRESH, complete broker read shows no long holding.

        The per-pass snapshot cache is filled early in a management pass (by
        protective adoption), before the intents are reconciled. A first fill
        that lands in between is applied from an intent-scoped read — the OPEN
        intent goes FILLED, the holding is recorded — while the cached global
        snapshot still shows the instrument flat. Judged on that cache the new
        position was marked CLOSED_EXTERNALLY: attribution stripped for good,
        its stop cancelled, the shares left at the broker unmanaged, and the
        next BUY doubled them (review 2026-11-14, reproduced against the real
        executor). The extra read happens only on this destructive branch.
        """
        self._snapshot_cache = None
        try:
            broker, complete = self._position_snapshot()
        except Exception as exc:
            logging.warning('auto-executor: absence of %s not confirmed (broker unavailable: %s)',
                            conid, exc)
            return False
        if not complete:
            return False
        held = broker.get(int(conid), 0.0)
        if not (math.isfinite(held) and held <= 0):
            return False
        # A fresh read is not enough: the broker reports an execution before
        # the position it creates, so right after one of our own opening fills
        # even a fresh, complete read does not list the instrument yet.
        age = self._seconds_since_opening_fill(int(conid))
        if not accept_holding_absent(age, self.position_report_grace_seconds):
            self._warn_once(('position-report-lag', int(conid)), logging.info,
                            'auto-executor: conId %s is not in the broker position read %.1fs after its '
                            'opening fill was applied; the position report trails the execution, so the '
                            'holding is kept (absence is believed after %.0fs)',
                            conid, age, self.position_report_grace_seconds)
            return False
        return True

    def _seconds_since_opening_fill(self, conid: int) -> Optional[float]:
        """Age of the newest opening fill this executor applied for the
        instrument (any strategy: the broker position is per instrument), or
        None when no fill time is recorded."""
        newest = None
        for intent in self.intents.all(conid=int(conid), kind='OPEN'):
            at = intent['payload'].get('last_fill_at')
            if isinstance(at, (int, float)) and not isinstance(at, bool) and math.isfinite(at):
                newest = at if newest is None else max(newest, at)
        return None if newest is None else time.time() - float(newest)

    def _execution_snapshot(self, intent=None):
        sdk = self._get_sdk()
        method = getattr(sdk, 'execution_snapshot', None)
        if callable(method):
            intent_id = self._broker_intent_id(intent) if intent is not None else ''
            ids = (sorted({int(oid) for oid in intent['payload'].get('order_ids', []) if int(oid) > 0})
                   if intent is not None else [])
            # Global completeness cannot establish that every physical leg
            # of this intent is present. The server adds its durable topology
            # to this query; cache only the same scope until the next work
            # cycle or broker mutation invalidates all observations.
            key = (intent_id, tuple(ids))
            if self._snapshot_cache is None:
                self._snapshot_cache = {}
            if key in self._snapshot_cache:
                return self._snapshot_cache[key]
            result = self._snapshot_read(method, intent_id=intent_id, order_ids=ids or None)
            if not isinstance(result, dict):
                raise AutoExecutionError('execution snapshot has no completeness metadata')
            self._snapshot_cache[key] = result
            return result
        # Compatibility for SDK adapters that expose the historical DataFrame
        # interface. Production uses the explicit completeness-bearing RPC.
        orders = sdk.trades()
        if orders is None:
            raise AutoExecutionError('broker orders snapshot unavailable')
        rows = orders.to_dict('records')
        complete = bool(orders.attrs.get('complete', True))
        if intent is not None:
            ids = {int(oid) for oid in intent['payload'].get('order_ids', []) if int(oid) > 0}
            matched = [row for row in rows if self._matches_intent_order(row, self._broker_intent_id(intent), ids)]
            observed = {int(row['orderId']) for row in matched if int(row['orderId']) > 0}
            complete = complete and ids <= observed
        return {'complete': complete, 'orders': rows}

    def _position_snapshot(self):
        sdk = self._get_sdk()
        if callable(getattr(sdk, 'execution_snapshot', None)):
            snapshot = self._execution_snapshot()
            raw = snapshot.get('positions', [])
            rows = raw.to_dict('records') if hasattr(raw, 'to_dict') else raw
            broker = {int(row['conId']): float(row['position']) for row in rows}
            complete = bool(snapshot.get('positions_complete', False))
            # What this read SAID of itself, for the one reader that asks
            # (_execute_open, decision 59): an absent key is incomplete.
            self._position_read_stated = complete
            return broker, complete and all(math.isfinite(qty) for qty in broker.values())
        frame = sdk.positions()
        broker = ({int(row['conId']): float(row['position']) for _, row in frame.iterrows()}
                  if frame is not None and not frame.empty else {})
        if frame is not None and 'complete' in frame.attrs:
            self._position_read_stated = bool(frame.attrs['complete'])
            return broker, bool(frame.attrs['complete']) and all(math.isfinite(qty) for qty in broker.values())
        # The legacy frame states nothing about completeness.
        self._position_read_stated = None
        if broker:
            self._first_empty_broker_read = None
            return broker, all(math.isfinite(qty) for qty in broker.values())
        now = time.time()
        if self._first_empty_broker_read is None:
            self._first_empty_broker_read = now
        return broker, accept_empty_broker_read(self._first_empty_broker_read, now,
                                               self.empty_broker_grace_seconds)

    @staticmethod
    def _broker_intent_id(intent):
        return intent['payload'].get('broker_intent_id') or intent['intent_id']

    @staticmethod
    def _observed_intent_id(row):
        # DataFrame adapters represent an absent string cell as NaN, which
        # is truthy. It is absence, not a different durable string identity.
        return next((value for value in
                          (row.get('clientIntentId'), row.get('client_intent_id'),
                           split_order_reference(row.get('brokerOrderRef'))[1],
                           split_order_reference(row.get('orderRef'))[1])
                          if isinstance(value, str) and value), '')

    @classmethod
    def _matches_intent_order(cls, row, intent_id, order_ids):
        reference = cls._observed_intent_id(row)
        # IB order IDs are scoped to a client and can recur in replay history.
        # An explicit durable reference always wins over a numeric fallback.
        return (reference == intent_id if reference else
                int(row.get('orderId', 0) or 0) in order_ids)

    def _reconcile_intent(self, intent):
        if intent['status'] in ('REJECTED', 'RESOLVED'):
            return
        if self._unsubmitted_close(intent):
            return  # a request has no physical execution until its first submission
        if (intent['kind'] != 'OPEN' and intent['payload'].get('ownership_epoch') is None
                and not intent['payload'].get('attribution_unresolved')):
            # A historical bar label or current broker balance cannot prove
            # which holding a late protective receipt belongs to.
            self.intents.update(intent, status='UNKNOWN', attribution_unresolved=True)
        if intent['payload'].get('attribution_unresolved'):
            # (A finished intent stays finished in the store - owner decision
            # 64 - so asking again on every pass would only rewrite its row.)
            if intent['status'] != 'UNKNOWN' and intent['status'] not in TERMINAL:
                self.intents.update(intent, status='UNKNOWN')
            self._warn_ownership_pending(intent['strategy'], intent['conid'], intent['intent_id'])
            return
        try:
            snapshot = self._execution_snapshot(intent)
        except ExecutorAccountMismatch:
            raise
        except Exception as exc:
            logging.warning('auto-executor: intent reconciliation deferred: %s', exc)
            return
        ids = set(intent['payload'].get('order_ids', []))
        rows = snapshot.get('orders', [])
        if hasattr(rows, 'to_dict'):
            rows = rows.to_dict('records')
        matched = [row for row in rows if self._matches_intent_order(row, self._broker_intent_id(intent), ids)
            and int(row.get('conId', 0) or 0) == intent['conid']
            and str(row.get('action', '')).upper() == ('BUY' if intent['kind'] == 'OPEN' else 'SELL')]
        if not matched:
            return
        # Order IDs become durable even if approve's reply was lost.
        # Completed-order history can omit the scoped numeric ID (zero) while
        # preserving permId/reference. It cannot erase an ID already proven
        # for this durable intent, or turn zero into a cancellation target.
        observed_ids = sorted({int(oid) for oid in ids if int(oid) > 0}
                              | {int(row['orderId']) for row in matched if int(row['orderId']) > 0})
        if observed_ids != intent['payload'].get('order_ids'):
            self.intents.update(intent, order_ids=observed_ids)
        if (not ids and observed_ids and intent['kind'] in ('OPEN', 'CLOSE')
                and not intent['payload'].get('receipt_observed_at')):
            # The intent had no broker order on file and no receipt from
            # approve: this read is where it first gains one (BUG-325).
            self._note_taken_over(intent, observed_ids)
        ambiguous = any(row.get('identityAmbiguous', False) for row in matched)
        cumulative = 0.0
        quote_notional = 0.0
        cost_evaluable = not ambiguous and snapshot.get('complete', False)
        for row in matched:
            if row.get('identityAmbiguous', False):
                continue  # aliases are not independent quantitative evidence
            value = row.get('filled')
            try:
                fill = float(value)
            except (TypeError, ValueError):
                return  # acceptance/totalQuantity is not an execution
            if not math.isfinite(fill) or fill < 0:
                return
            cumulative += fill
            if fill > 0:
                try:
                    price = float(row.get('avgFillPrice'))
                except (TypeError, ValueError, OverflowError):
                    price = 0.0
                if not math.isfinite(price) or not 0 < price < sys.float_info.max:
                    cost_evaluable = False
                else:
                    quote_notional += fill * price
        if not math.isfinite(quote_notional) or quote_notional <= 0:
            cost_evaluable = False
        statuses = {row.get('status') for row in matched}
        if ambiguous or not snapshot.get('complete', False) or any(row.get('fillQuantityKnown') is False for row in matched):
            # A known partial fill is attributable even when another physical
            # leg is absent from bounded replay. Missing topology is never
            # evidence that the opening reservation has finished.
            status = 'UNKNOWN'
        elif statuses <= {'Filled', 'Cancelled', 'ApiCancelled', 'Inactive'}:
            status = 'FILLED' if statuses == {'Filled'} else 'CANCELLED'
        else:
            status = 'WORKING'
        unchanged = (cumulative == intent['payload'].get('cumulative_filled')
                     and status == intent['status'])
        # Price can arrive after quantity/status, including after Filled.
        # The cost checkpoint is atomic with inventory and is independently
        # replayable without rewriting the intent's existing status.
        delta = self.state.apply_fill(
            intent, cumulative,
            cumulative_quote_notional=quote_notional if cost_evaluable else None)
        if delta and intent['kind'] == 'OPEN':
            self._unpublished_open_fills.add(intent['intent_id'])
        now = time.time()
        if not unchanged:
            stamp = dict(terminal_observed_at=now) if status in ('FILLED', 'CANCELLED') else {}
            if delta and intent['kind'] == 'OPEN':
                # When the holding last GREW. The broker's position report
                # trails its execution report, so "absent" is not believed
                # for a while after this (_confirmed_absent).
                stamp['last_fill_at'] = now
            mark = {}
            if (status in ('FILLED', 'CANCELLED') and cumulative > 0 and intent['kind'] == 'CLOSE'
                    and intent['payload'].get('emergency') and intent['payload'].get('stop_after_fill') is None):
                # An emergency SELL is sent beside its holding's working stop.
                # This is where it is first seen ended with a fill: recorded
                # with the status itself, for _stop_after_emergency_fill.
                mark = dict(stop_after_fill='due')
            self.intents.update(intent, status=status, cumulative_filled=cumulative, **stamp, **mark)
            self._log_terminal(intent, status, cumulative, quote_notional if cost_evaluable else None)
        elif status == 'CANCELLED' and not intent['payload'].get('reconciled_terminal'):
            # IB can report Cancelled and then a late fill, so a cancelled
            # intent keeps being read for a while. Unchanged under a complete
            # snapshot for TERMINAL_SETTLE_SECONDS, it is settled: its fills are
            # checkpointed and reconciliation stops spending a broker
            # round-trip on it every cycle for the rest of the process's life.
            observed_at = intent['payload'].get('terminal_observed_at')
            if not isinstance(observed_at, (int, float)) or isinstance(observed_at, bool):
                self.intents.update(intent, terminal_observed_at=now)
            elif now - float(observed_at) >= TERMINAL_SETTLE_SECONDS:
                self.intents.update(intent, reconciled_terminal=True)
        if delta:
            self._load_open_view()

    def _note_taken_over(self, intent, order_ids) -> None:
        """What a submission writes when its order is first found in the
        broker's record instead of in approve's reply (BUG-325).

        approve's reply was lost, or its result could not be recorded; the
        order is at the broker and reconciliation has just put its number on
        the intent. The ordinary receipt writes the per-bar row, the audit
        line and the cooldown clock; this path wrote none, so a BUY signal
        seconds after a close taken over this way opened the position again
        (measured: BUY 4, SELL 4, BUY 4).

        For a CLOSE: the cooldown clock. For an OPENING or a CLOSE: the
        OPENING / CLOSING line. NOT written, on purpose: a row of the per-bar
        log, for either. The per-bar rule stops every later signal of that
        bar, a SELL included.
          - The 'open' row would turn a same-bar SELL after a taken-over
            opening into a skip (the opening is already held by the cooldown
            and counted against the opening caps through its own intent).
          - The 'close' row would do the same to a second SELL on the bar of
            a taken-over close that the broker then ended Cancelled (unfilled
            or partly filled) with the holding still open. Without the row
            that signal places the replacement SELL at once; with it the SELL
            waited for the next management pass, and for the end of the
            close's retry backoff (up to 60 s) when one was running -
            measured, tests/test_c39_exits_reach_the_broker.py. The cooldown
            is read for a BUY only, so it holds the re-opening and no exit.
            What it does not hold - a BUY on the bar of the close once the
            cooldown is over, or with a cooldown of 0 - is the owner's to
            decide (tests/test_approve_exit_orders.py, the 'bar record'
            cases of the adopted close).

        Nothing here sends, cancels or delays an order, and nothing here can
        raise into the reconciliation it is called from: that runs on the
        path of an exit.
        """
        closing = intent['kind'] == 'CLOSE'
        payload = intent['payload']
        if closing:
            self._last_exec[(intent['strategy'], intent['conid'])] = time.time()
        proposal = payload.get('proposal_id')
        logging.info("auto-executor: %s %s conId %s (%s) - proposal %s, order(s) %s taken over from the "
                     "broker's record (approve's reply did not report them); awaiting fills",
                     'CLOSING' if closing else 'OPENING', intent['strategy'], intent['conid'],
                     payload.get('reason') or 'signal', f'#{proposal}' if proposal is not None else 'not on file',
                     ', '.join(str(int(oid)) for oid in order_ids))

    @staticmethod
    def _log_terminal(intent, status, filled, quote_notional) -> None:
        """One line when an intent's orders have finished at the broker: what
        was opened or closed, how much, at what average price. A protective
        stop that FILLS is the disaster stop firing and is a WARNING; one that
        is merely cancelled (every exit cancels it) says nothing."""
        if status not in ('FILLED', 'CANCELLED') or not filled > 0:
            return
        price = (f' at avg {quote_notional / filled:.4f}'
                 if quote_notional is not None and quote_notional > 0 else ' (price not yet reported)')
        part = '' if status == 'FILLED' else ' before the rest was cancelled'
        kind = intent['kind']
        if kind == 'PROTECTIVE':
            logging.warning('auto-executor: PROTECTIVE STOP FILLED for %s conId %s - sold %s%s%s',
                            intent['strategy'], intent['conid'], f'{filled:g}', price, part)
            return
        logging.info('auto-executor: %s %s conId %s - %s %s%s%s',
                     'OPENED' if kind == 'OPEN' else 'CLOSED', intent['strategy'], intent['conid'],
                     'bought' if kind == 'OPEN' else 'sold', f'{filled:g}', price, part)

    @staticmethod
    def _unsubmitted_close(intent):
        payload = intent['payload']
        # Native WAITING retirement can prove there was never a submission.
        # Missing metadata alone cannot reconstruct that fact for old history.
        return (intent['kind'] == 'CLOSE'
                and (intent['status'] == 'WAITING' or (
                    intent['status'] == 'RESOLVED' and payload.get('never_submitted') is True))
                and not payload.get('proposal_id') and not payload.get('order_ids')
                and not payload.get('submitted_at'))

    def _warn_ownership_pending(self, strategy, conid, identity):
        key = (strategy, conid, identity)
        if key in self._ownership_warnings:
            return
        self._ownership_warnings.add(key)
        logging.warning(
            'auto-executor: ownership proof unavailable for %s/%s (%s); automatic protection '
            'and exit coordination await reconciliation; existing working protection is retained',
            strategy, conid, identity)

    def _reconcile_intents(self, strategy=None, conid=None):
        """Reconcile every intent that can still change, on a bounded schedule.

        Live intents — WORKING orders, and UNKNOWN/SUBMITTING ones that hold
        broker order ids — are read every cycle: their intent-scoped snapshot
        carries completeness about legs the global snapshot cannot show, and
        `tests/test_emergency_fill_checkpoint.py` pins that a missing leg is
        reflected within one cycle. Settling intents — CANCELLED (kept for late
        fills), an unpriced FILLED opening (price recovery) and an
        UNKNOWN/SUBMITTING intent with no order evidence — are re-read on
        RECONCILE_BACKOFF_SECONDS unless the global snapshot already fetched
        this cycle shows their rows changed, which pulls them forward at once.
        That bounds a cycle to the live set plus one shared round-trip, instead
        of one round-trip per historical intent forever.
        """
        self._adopt_observed_protectives(strategy, conid)
        self._release_restored_stops(strategy, conid)
        # Terminal observations are replayed too: IB can report Cancelled and
        # then a late fill. Atomic checkpoints make both restart and late-fill
        # replay harmless, without deleting broker truth on cancellation.
        try:
            unpriced = self.state.unpriced_open_intents(strategy=strategy, conid=conid)
            self._ownership_warnings.discard(('cost-history-unavailable',))
        except Exception as exc:
            # Optional price recovery cannot block ordinary reconciliation
            # or journal-independent exits during an ownership-store outage.
            unpriced = set()
            key = ('cost-history-unavailable',)
            if key not in self._ownership_warnings:
                self._ownership_warnings.add(key)
                logging.warning('auto-executor: owned fill price recovery deferred: %s', exc)
        schedule = self._volatile('_reconcile_schedule', dict)
        now = time.time()
        observed: Optional[list] = None      # global rows, fetched at most once per call
        observed_failed = False
        # The pass over ALL intents (owner decision 8): one intent that cannot
        # be reconciled is reported and the next is read. A call for ONE key
        # raises, as it always did - what that means is its caller's decision.
        every_intent = strategy is None and conid is None
        failed_keys = self._volatile('_reconcile_failed_keys', set)
        if every_intent:
            failed_keys.clear()
        def can_change(intent) -> bool:
            if intent['status'] in ('REJECTED', 'RESOLVED'):
                return False
            if intent['status'] == 'FILLED':
                return intent['kind'] == 'OPEN' and intent['intent_id'] in unpriced
            # CANCELLED and settled: fills checkpointed, nothing left to observe
            return not (intent['status'] == 'CANCELLED' and intent['payload'].get('reconciled_terminal'))

        for intent in self.intents.all(strategy=strategy, conid=conid, where=can_change):
            # Only broker-terminal statuses settle. An UNKNOWN/SUBMITTING
            # intent is re-read every cycle even without order ids: a failed
            # scoped read must be retried as soon as the transport recovers.
            settling = intent['status'] in ('CANCELLED', 'FILLED')
            entry = schedule.get(intent['intent_id'])
            if settling and entry is not None and now < entry['due']:
                if observed is None and not observed_failed:
                    try:
                        observed = self._records(self._execution_snapshot().get('orders', []))
                    except Exception:
                        observed_failed = True
                if observed is None or self._observation_fingerprint(intent, observed) == entry['fingerprint']:
                    continue  # nothing new to see before the next scheduled read
            try:
                before = (intent['status'], intent['payload'].get('cumulative_filled'),
                          tuple(intent['payload'].get('order_ids', []) or []))
                self._reconcile_intent(intent)
                self._resolve_unsubmitted_open(intent)
                after = (intent['status'], intent['payload'].get('cumulative_filled'),
                         tuple(intent['payload'].get('order_ids', []) or []))
                step = 0 if (entry is None or before != after) else min(entry['step'] + 1,
                                                                        len(RECONCILE_BACKOFF_SECONDS) - 1)
                if observed is None and not observed_failed:
                    try:
                        observed = self._records(self._execution_snapshot().get('orders', []))
                    except Exception:
                        observed_failed = True
                schedule[intent['intent_id']] = dict(
                    due=now + RECONCILE_BACKOFF_SECONDS[step], step=step,
                    fingerprint=self._observation_fingerprint(intent, observed) if observed is not None else None)
            except ExecutorAccountMismatch:
                raise       # an account switch is not one intent's failure: the pass stops, as before
            except Exception as exc:
                if not every_intent:
                    raise
                # Its schedule entry is left as it was. The key is remembered
                # for this pass: not retired on a position read, and nothing
                # is advanced for it by management (_reconcile_once, _isolated).
                failed_keys.add((intent['strategy'], int(intent['conid'])))
                text = f'{type(exc).__name__}: {exc}'
                self._warn_once(('reconcile', intent['intent_id'], text), logging.error,
                                'auto-executor: intent %s of %s/%s cannot be reconciled (%s); its holding is left '
                                'as recorded and its key stays closed to entries; other holdings continue',
                                intent['intent_id'], intent['strategy'], intent['conid'], text)

    def _observation_fingerprint(self, intent: dict, rows: list) -> tuple:
        """What the global snapshot currently says about this intent's orders.

        Only a change in it can pull a backed-off intent forward. NaN cells
        from frame adapters are normalised so they compare equal to themselves.
        """
        def cell(value):
            # Absent and NaN both mean "not reported"; a plain string keeps
            # the row tuples mutually comparable for the sort.
            if value is None or (isinstance(value, float) and math.isnan(value)):
                return ''
            return str(value)
        return tuple(sorted(
            tuple(cell(row.get(field)) for field in (
                'orderId', 'permId', 'clientId', 'status', 'brokerStatus', 'filled',
                'fillQuantityKnown', 'identityAmbiguous', 'avgFillPrice', 'totalQuantity'))
            for row in self._matching_rows(intent, rows)))

    def _resolve_unsubmitted_open(self, intent: dict) -> None:
        """Retire an OPEN intent that PROVABLY never reached the broker.

        An OPEN intent can sit with no order ids forever - after a crash
        between SUBMITTING and the approve reply, or in the running process
        when approve's reply was lost or said nothing certain - and every BUY
        for the key is then skipped as reserved exposure while every exit of
        a pyramiding holding waits behind it. Two kinds of intent are judged
        (owner decisions 18 and 19):

        * one whose OWN submission call has returned without a broker order
          (UNKNOWN, created by this process): by the trader's journal alone.
          It is retired when the intent-scoped snapshot states that its claim
          ended with no reserved order (``never_sent``), the claim ended
          REJECTED, and no order is listed for it. A claim that ended
          RETRYABLE is not proof in the process that sent it (see
          ``trader_proof``: that reading is the owner's to decide). Anything
          less changes nothing and says nothing, as before. An intent of this
          process in any other status may still be in flight and is not
          judged;
        * one an EARLIER process left: by the proposal-store ladder, in
          order -
          no proposal recorded and none in the store carries this intent id
          -> nothing was ever proposed;
          its proposal is PENDING -> reject it ('never approved'), nothing
          was placed - unless that swap is lost, in which case the row is
          read again; REJECTED/EXPIRED -> never approved;
          approve was reached (APPROVED/EXECUTED/FAILED): adopt any order ids
          the proposal recorded, otherwise ask the trader as above;
          the recorded proposal is gone, or the row that carries its number
          was not created for this intent (that row is never rejected, its
          order ids are never adopted, its status is never evidence): ask
          the trader as above.
          Anything less stays unresolved and is explained once, naming the
          operator commands.
        """
        payload = intent['payload']
        if intent['kind'] != 'OPEN' or intent['status'] in TERMINAL or payload.get('order_ids'):
            return
        earlier = predates_process(getattr(self, '_started_at', None), payload.get('intent_created_at'))
        if not earlier and intent['status'] != 'UNKNOWN':
            return  # possibly still in flight in this process; keep the reservation
        strategy, conid, intent_id = intent['strategy'], intent['conid'], intent['intent_id']

        def resolve(proof: str) -> None:
            self.intents.update(intent, status='RESOLVED', never_submitted=True, never_submitted_proof=proof)
            self._volatile('_unresolved_open_warned', set).discard(intent_id)
            logging.warning('auto-executor: OPEN intent %s for %s/%s never reached the broker (%s); resolved so '
                            'the instrument is no longer reserved', intent_id, strategy, conid, proof)

        def unresolved(why: str) -> None:
            warned = self._volatile('_unresolved_open_warned', set)
            if intent_id in warned:
                return
            warned.add(intent_id)
            logging.warning(
                'auto-executor: OPEN intent %s for %s/%s has no broker order evidence and cannot be proven '
                'unsent (%s); it blocks new opens and exit sizing for this instrument until resolved. Inspect '
                'with `mmr strategies intents --strategy %s --conid %s`; after confirming at the broker '
                '(`mmr orders`, `mmr trades`) that no order carries this intent id, resolve it with '
                '`mmr strategies resolve-intent %s --reason "..." --attest`.',
                intent_id, strategy, conid, why, strategy, conid, intent_id)

        if not earlier:
            # This process's own submission call has returned and left no
            # broker order. The proposal store is not walked for it (its rows
            # may still be moving under an approver of this process's own
            # making); the trader's journal alone decides, and without its
            # proof nothing changes and nothing is said - as before.
            try:
                stated, claim_status, reserved, observed = self._traders_statement(intent)
                if stated is True and trader_proof('OPEN', True, claim_status, reserved, observed) == NEVER_SENT:
                    resolve(f'its submission returned without a broker order and the trader reports its intent '
                            f'claim {claim_status} with no reserved order')
            except Exception:
                pass  # proof that cannot be read is not proof
            return

        try:
            store = self._proposal_store_or_none()
            if store is None:
                unresolved('the proposal store is unavailable to this executor')
                return
            # The ladder itself - which facts retire the intent and which keep
            # it reserved - is the pure, contracted never_submitted_verdict.
            # This method reads the facts, in the order and as lazily as it
            # always did, and acts on the answers.
            proposal_id = payload.get('proposal_id')
            if proposal_id is None:
                found = store.db.execute(
                    "SELECT id, status FROM trade_proposals "
                    "WHERE json_extract_string(metadata, '$.client_intent_id') = ? ORDER BY id",
                    [intent_id], fetch='all') or []
                verdict = never_submitted_verdict(False, tuple(row[1] for row in found))
                if verdict == NEVER_PROPOSED:
                    resolve('no proposal was ever created for it')
                    return
                claimed_elsewhere = None
                if verdict == NEVER_APPROVED:
                    for pid, status in found:
                        if status == 'PENDING' and not store.try_transition(
                                int(pid), 'PENDING', 'REJECTED',
                                rejection_reason='never approved; resolved on restart'):
                            # The swap was lost (BUG-41): somebody moved the
                            # row between the read and the write. REJECTED or
                            # EXPIRED is still "never approved"; anything else
                            # has been claimed for approval.
                            row = store.get(int(pid))
                            if row is None or row.status not in ('REJECTED', 'EXPIRED'):
                                claimed_elsewhere = int(pid)
                                break
                    if claimed_elsewhere is None:
                        resolve(f'its proposal(s) {[int(row[0]) for row in found]} were never approved')
                        return
                # Approval was reached: the oldest proposal that reached it is
                # the intent's, and is judged exactly like a recorded one.
                proposal_id = (claimed_elsewhere if claimed_elsewhere is not None
                               else int(next(row[0] for row in found if approval_reached(row[1]))))
                self.intents.update(intent, proposal_id=proposal_id)
            # At most two reads of the recorded row: the second only after a
            # PENDING -> REJECTED swap that was lost.
            for _read in range(2):
                proposal = store.get(int(proposal_id))
                # A number is not an identity (BUG-82): the row that carries
                # the recorded number is the intent's only if it was created
                # for it. A row that was not is read no further - not its
                # status, not its order ids - and is never rejected.
                foreign = proposal is not None and not self._proposal_is_for(intent_id, proposal)
                statuses = tuple([] if proposal is None or foreign else [proposal.status])
                # Order ids are only read from a proposal that reached approval.
                recorded = ([int(oid) for oid in (proposal.order_ids or []) if int(oid) > 0]
                            if statuses and approval_reached(statuses[0]) else [])
                verdict = never_submitted_verdict(True, statuses, bool(recorded))
                if verdict != NEVER_APPROVED:
                    break
                status = statuses[0]
                if status != 'PENDING':
                    resolve(f'proposal #{proposal_id} is {status}; approval never happened')
                    return
                if store.try_transition(int(proposal_id), 'PENDING', 'REJECTED',
                                        rejection_reason='never approved; resolved on restart'):
                    resolve(f'proposal #{proposal_id} was still PENDING (never approved); rejected')
                    return
                # The swap was lost (BUG-41): the row is read again.
            else:
                unresolved(f'proposal #{proposal_id} could not be rejected and still reads PENDING')
                return
            if verdict == ORDER_IDS_RECORDED:
                # The reply was lost but the proposal kept the physical ids:
                # give them to the intent and let ordinary replay judge them.
                self.intents.update(intent, status='UNKNOWN', order_ids=recorded)
                self._reconcile_intent(intent)
                return
            described = (f'proposal #{proposal_id} is {statuses[0]}' if statuses
                         else f'proposal #{proposal_id} in the proposal store was not created for this intent'
                         if foreign else f'proposal #{proposal_id} is not in the proposal store')
            # Only the trader can answer now (ASK_TRADER): the intent-scoped
            # snapshot, the read _reconcile_intent just made, cached.
            stated, claim_status, _reserved, observed = self._traders_statement(intent)
            verdict = never_submitted_verdict(True, statuses, bool(recorded), True, stated, observed)
            if verdict == RETRYABLE:
                resolve(f'{described} and the trader reports its intent claim {claim_status or "ended"} with no '
                        f'reserved order')
                return
            if verdict == PROPOSAL_MISSING:
                unresolved(described)
                return
            unresolved(f'{described} and the trader cannot prove no order was reserved for it')
        except Exception as exc:
            unresolved(f'proof unavailable: {exc}')

    def _resolve_unsubmitted_close(self, intent: dict, snapshot: dict) -> str:
        """What is done with a CLOSE that was submitted and has no broker order.

        Asked by _advance_close on every pass, before anything is cancelled,
        with the intent-scoped ``snapshot`` it has just read. The answer is
        ``'resume'`` (go on: the recorded proposal is approved again, as
        before), ``'settled'`` (this call filed the attempt or gave it its
        order ids: nothing more on this pass) or ``'wait'`` (nothing is proven:
        the close is not sent again, as before). The judgement sends nothing
        and cancels nothing.

        Until owner decisions 18 and 19 the one thing read was the trader's
        ``retry_safe`` - its claim ended RETRYABLE with nothing reserved - and
        everything else waited for an operator: a close whose reply was lost
        while the trader refused it cleanly (its claim REJECTED, nothing
        reserved), and a close whose process stopped between propose and
        approve, had no SELL and - the stop is cancelled before a close is
        proposed - no stop, for good. The rules:

        1. ``retry_safe`` -> ``'resume'``, exactly as before. One state is
           taken out of it: a resume has been TRIED by this process and came
           back without an order, and it cannot be made - the recorded
           proposal is this intent's own and reads REJECTED, EXPIRED or FAILED
           with no order ids, or the store no longer has it, so ``approve``
           refuses it before any claim, on every pass - while the trader
           states that the claim ended RETRYABLE with no reserved order and
           lists no order for the intent. That attempt is filed as in rule 2.
        2. The trader states that the claim ended REJECTED with no reserved
           order, and lists no order for the intent -> the attempt is filed as
           the clean refusal it was (_refile_unsent_close): REJECTED, the close
           backoff armed. The durable exit request stays; the next attempt is
           a new intent and a new proposal. In the process that sent it and
           after a restart.
        3. For a close an EARLIER process left, and only for that one (a
           proposal of this process may still be moving), the proposal-store
           ladder of the OPEN (never_submitted_verdict), before the trader is
           believed: a proposal still PENDING is rejected by compare-and-swap
           and the attempt filed as in 2; REJECTED or EXPIRED, the same (but
           never beside an order the trader lists for the intent, or a claim
           of it that has not ended with nothing reserved: that waits); a
           lost swap is read again; a row that reached approval gives the
           intent the order ids it recorded (replay judges them) and otherwise
           leaves it to the trader's statement; so does a recorded number
           that the store no longer has, or that names a row which was not
           created for this intent - that row is never rejected, its order
           ids are never adopted, its status is never evidence.
        4. Anything else waits, as before.

        Judged: an UNKNOWN close (its own submission call has returned), and
        a SUBMITTING one an earlier process left, with a recorded proposal.
        Not judged, and answered by ``retry_safe`` alone as before: an
        emergency attempt or a restored receipt (no proposal, or fills on
        record), a WORKING intent, and a SUBMITTING one of this process.
        """
        payload = intent['payload']
        as_before = 'resume' if snapshot.get('retry_safe', False) else 'wait'
        number = payload.get('proposal_id')
        if (intent['kind'] != 'CLOSE' or not number or payload.get('emergency')
                or 'cumulative_filled' in payload or payload.get('order_ids')):
            return as_before
        earlier = predates_process(getattr(self, '_started_at', None), payload.get('intent_created_at'))
        if intent['status'] != 'UNKNOWN' and not (earlier and intent['status'] == 'SUBMITTING'):
            return as_before
        intent_id = intent['intent_id']
        try:
            stated, claim_status, reserved, observed = self._traders_statement(intent)
            proof = (trader_proof('CLOSE', not earlier, claim_status, reserved, observed)
                     if stated is True else UNPROVEN)
        except Exception:
            return as_before    # a statement that cannot be read is not one
        claim = f"the trader's journal shows its claim ended {claim_status} with no reserved order"

        def own_ids(row) -> list:
            return [int(oid) for oid in (row.order_ids or []) if int(oid) > 0]

        if as_before == 'resume':
            # Rule 1: resumed, as before. One state is taken out of it, and
            # only AFTER a resume has been tried and has come back without an
            # order (this process marked the close for resuming, and a
            # submission has run since): what this executor can read of the
            # proposal store never keeps back a resume nobody has tried.
            marked = self._volatile('_resume_marked', dict)
            tried = intent_id in marked and payload.get('submitted_at') != marked[intent_id]
            unresumable = ''
            if tried and proof == RESUME:
                try:
                    store = self._approval_proposal_store()
                    row = None if store is None else store.get(int(number))
                    if store is not None and row is None:
                        unresumable = f'proposal #{number} is no longer in the proposal store'
                    elif (row is not None and self._proposal_is_for(intent_id, row)
                          and row.status in ('REJECTED', 'EXPIRED', 'FAILED') and not own_ids(row)):
                        unresumable = f'proposal #{number} is {row.status}'
                except Exception:
                    unresumable = ''    # what cannot be read changes nothing: resumed as before
            if unresumable:
                # approve refuses that row before any claim, on every pass,
                # while the trader states that nothing was sent for the close.
                marked.pop(intent_id, None)
                self._refile_unsent_close(intent, f'{unresumable} and cannot be resumed; {claim}')
                return 'settled'
            if len(marked) >= 256 and intent_id not in marked:
                marked.clear()      # bounded: at worst one more resume is tried before a filing
            marked[intent_id] = payload.get('submitted_at')
            return 'resume'

        if earlier:
            # Rule 3: the ladder, for a close an earlier process left. The
            # store is read (and a PENDING row rejected) here; what follows
            # from it is done below, outside this guard.
            rung: tuple = ()
            try:
                # What the proposal store says never outweighs the trader: an
                # order it lists for the intent, or a claim in its journal
                # that has not ended REJECTED or RETRYABLE with no reserved
                # order (still open, or an order reserved; a count that cannot
                # be read is not zero). Beside either, nothing is filed on the
                # store's word and nothing is rejected.
                stated_claim = snapshot.get('intent_claim')
                contradicted = bool(self._matching_rows(intent, self._records(snapshot.get('orders', []))))
                if isinstance(stated_claim, dict):
                    counted = stated_claim.get('reserved_orders')
                    contradicted = contradicted or not (
                        stated_claim.get('status') in ('REJECTED', 'RETRYABLE')
                        and isinstance(counted, int) and not isinstance(counted, bool) and counted == 0)
                store = self._approval_proposal_store()
                # At most two reads of the recorded row: the second only after
                # a PENDING -> REJECTED swap that was lost.
                for _read in range(2 if store is not None else 0):
                    row = store.get(int(number))
                    foreign = row is not None and not self._proposal_is_for(intent_id, row)
                    statuses = tuple([] if row is None or foreign else [row.status])
                    recorded = own_ids(row) if statuses and approval_reached(statuses[0]) else []
                    verdict = never_submitted_verdict(True, statuses, bool(recorded))
                    if verdict == ORDER_IDS_RECORDED:
                        rung = ('adopt', recorded)
                    elif verdict == NEVER_APPROVED and contradicted:
                        rung = ('wait',)
                    elif verdict == NEVER_APPROVED and statuses[0] != 'PENDING':
                        rung = ('re-file', f'proposal #{number} is {statuses[0]}: approval never happened')
                    elif verdict == NEVER_APPROVED:
                        if not store.try_transition(int(number), 'PENDING', 'REJECTED',
                                                    rejection_reason='never approved; resolved on restart'):
                            # The swap was lost: somebody moved the row. It is
                            # read again; if it still reads PENDING it waits.
                            rung = ('wait',)
                            continue
                        rung = ('re-file', f'proposal #{number} was still PENDING (never approved) and has '
                                           f'been rejected')
                    else:
                        rung = ()       # it reached approval, is gone or is another intent's: the trader decides
                    break
            except Exception:
                rung = ()
                logging.warning('auto-executor: the proposal of close %s (#%s) could not be read; only the '
                                "trader's journal is asked about it", intent_id, number, exc_info=True)
            if rung and rung[0] == 'adopt':
                # The reply was lost but the proposal kept the physical ids:
                # give them to the intent; replay judges them.
                self.intents.update(intent, status='UNKNOWN', order_ids=rung[1])
                self._reconcile_intent(intent)
                return 'settled'
            if rung and rung[0] == 're-file':
                self._refile_unsent_close(intent, rung[1])
                return 'settled'
            if rung:
                return 'wait'
        if proof == NEVER_SENT:
            # Rule 2 - and the last rung of rule 3.
            self._refile_unsent_close(intent, claim)
            return 'settled'
        return 'wait'

    def _refile_unsent_close(self, intent: dict, proof: str) -> None:
        """File a CLOSE attempt that PROVABLY sent nothing as the clean refusal it was.

        ``proof`` says what proves it. Filed with the very statements
        _submit_intent files a refusal the trader gave in so many words
        (_file_failed_submission): REJECTED, the decision row, the
        ORDER_REJECTED event, 'CLOSE FAILED - position remains OPEN ...
        (refused, nothing sent)', and the close backoff armed. Nothing is sent
        and nothing is cancelled here. The durable exit request stays with the
        intent: _finish_close_request moves it to a new attempt - at once
        after a first refusal, then on the backoff - sized against the account
        then, and the holding's stop is repaired between attempts.
        """
        was = intent['payload'].get('error')
        self._file_failed_submission(
            intent, 'SELL',
            f'nothing was sent for this close: {proof}' + (f' (its submission had answered: {was})' if was else ''),
            True)
        self._close_wait_over(intent)

    def _traders_statement(self, intent: dict) -> tuple:
        """What the trader's journal states about ``intent``'s claim, as read
        from the intent-scoped snapshot: ``(never_sent, claim status, reserved
        orders, an order for the intent is listed)``.

        ``never_sent`` is the trader's own field (owner decision 18): its
        journal holds a claim for the intent that ended REJECTED or RETRYABLE
        with no reserved order. A trader that does not send the field is read
        as before it existed: its ``retry_safe``, which says the same of a
        RETRYABLE claim only. The statement is handed on as read - None when
        the snapshot carries neither.

        Only a statement can be contradicted: without one the snapshot's rows
        are not read (as before) and no order is reported.
        """
        snapshot = self._execution_snapshot(intent)
        stated = snapshot.get('never_sent')
        if stated is None:
            stated = snapshot.get('retry_safe')
            status, reserved = ('RETRYABLE', 0) if stated is True else (None, None)
        else:
            claim = snapshot.get('intent_claim')
            claim = claim if isinstance(claim, dict) else {}
            status, reserved = claim.get('status'), claim.get('reserved_orders')
            if not isinstance(status, str):
                status = None
            if not isinstance(reserved, int) or isinstance(reserved, bool):
                reserved = None
        observed = (bool(self._matching_rows(intent, self._records(snapshot.get('orders', []))))
                    if stated else False)
        return stated, status, reserved, observed

    @staticmethod
    def _proposal_is_for(intent_id: str, proposal) -> bool:
        """Was this proposal row created for the intent ``intent_id``?

        True only when the row's metadata carries exactly that
        ``client_intent_id``. Another id, none, or metadata that is not a
        mapping: it is not this intent's proposal.
        """
        metadata = getattr(proposal, 'metadata', None)
        return isinstance(metadata, dict) and metadata.get('client_intent_id') == intent_id

    def _proposal_store_or_none(self):
        """The proposal store on this executor's DuckDB (the SDK uses the same file)."""
        store = getattr(self, '_proposal_store', None)
        if store is not None:
            return store
        path = getattr(self, '_duckdb_path', None) or getattr(
            getattr(getattr(self, 'state', None), 'db', None), 'db_path', None)
        if not path:
            return None
        try:
            from trader.data.proposal_store import ProposalStore
            store = ProposalStore(path)
        except Exception as exc:
            self._warn_once(('proposal-store', path), logging.warning,
                            'auto-executor: proposal store unavailable at %s: %s', path, exc)
            return None
        self._proposal_store = store
        return store

    def _approval_proposal_store(self):
        """The proposal store ``approve`` reads and claims in, or None.

        The SDK's own store when the SDK exposes one that can be asked by
        identity (``db``) and moved by compare-and-swap (``try_transition``);
        otherwise this executor's handle on its own database. Deployed, both
        are the one DuckDB file. Where an SDK was handed another file, its
        store is the one ``approve`` reads, so that is the one asked. What an
        SDK exposes can also be a stand-in that only answers ``get``: that is
        not the proposal store, and the executor's own is used.
        """
        accessor = getattr(self._get_sdk(), '_proposal_store', None)
        try:
            store = accessor() if callable(accessor) else None
            if hasattr(store, 'try_transition') and hasattr(store, 'db'):
                return store
        except Exception:
            pass
        return self._proposal_store_or_none()

    def _adopt_observed_protectives(self, strategy=None, conid=None):
        positions = [row for row in self.state.all_open()
                     if (strategy is None or row[0] == strategy)
                     and (conid is None or int(row[1]) == conid)]
        if not positions:
            return
        try:
            snapshot = self._execution_snapshot()
        except ExecutorAccountMismatch:
            raise
        except Exception:
            return  # no inference from an unavailable snapshot
        orders = snapshot.get('orders', [])
        if hasattr(orders, 'to_dict'):
            orders = orders.to_dict('records')
        # Only these are compared below: the intents of the holdings asked
        # about, and an emergency exit by its own id.
        owners = {(row[0], int(row[1])) for row in positions}
        existing = self.intents.all(where=lambda row: (row['strategy'], row['conid']) in owners
                                    or row['intent_id'].startswith('emergency-'))
        for owner, instrument, _qty, entry, tracked in positions:
            position = self.state.open_position(owner, int(instrument))
            if position is None:
                continue
            for row in orders:
                ref_owner, _encoded_id = split_order_reference(row.get('orderRef'))
                recovered_id = self._observed_intent_id(row)
                if (not isinstance(recovered_id, str) or not recovered_id.startswith('emergency-')
                        or ref_owner != owner or row.get('action') != 'SELL'
                        or int(row.get('conId', 0) or 0) != int(instrument)):
                    continue
                try:
                    created_at = int(recovered_id.split('-')[1], 16) / 1000.0
                    entry_at = dt.datetime.fromisoformat(timestamp_text(entry)).timestamp()
                except (TypeError, ValueError, IndexError):
                    continue
                if created_at < entry_at or any(item['intent_id'] == recovered_id for item in existing):
                    continue
                payload: dict[str, Any] = dict(bar_ts=timestamp_text(entry), reason='recovered emergency exit', emergency=True,
                               quantity=float(row.get('totalQuantity', 0)), order_ids=[int(row['orderId'])],
                               exit_request_active=True, policy_entry_bar_ts=timestamp_text(entry),
                               request_entry_bar_ts=timestamp_text(entry))
                physical_epoch = self._emergency_epoch(recovered_id)
                same_holding = physical_epoch is not None and physical_epoch == position.get('ownership_epoch')
                payload.update(ownership_epoch=physical_epoch,
                               ownership_started_at=(position.get('ownership_started_at')
                                                     if same_holding else None),
                               attribution_unresolved=physical_epoch is None,
                               exit_request_active=same_holding)
                if '-parent-' in recovered_id:
                    digest = recovered_id.rsplit('-parent-', 1)[1].split('-epoch-', 1)[0]
                    parents = [item for item in existing
                               if (item['strategy'], item['conid'], item['kind']) == (owner, int(instrument), 'CLOSE')
                               and hashlib.sha256(item['intent_id'].encode()).hexdigest() == digest]
                    if len(parents) == 1:
                        prior = parents[0]['payload']
                        successor = prior.get('successor_exit') or {}
                        entry_requests = (prior.get('request_entry_bar_ts'),
                                          prior.get('policy_entry_bar_ts'), successor.get('entry_bar_ts'))
                        retained_request = (prior.get('explicit_exit_scope') is not None or any(
                            value is not None and self._entry_matches(value, position) for value in entry_requests))
                        payload.update(parent_intent_id=parents[0]['intent_id'],
                                       explicit_exit_scope=merge_exit_scopes(None, prior.get('explicit_exit_scope')),
                                       policy_entry_bar_ts=prior.get('policy_entry_bar_ts'),
                                       request_entry_bar_ts=prior.get('request_entry_bar_ts'),
                                       successor_exit=prior.get('successor_exit'),
                                       exit_request_active=same_holding or retained_request)
                    else:
                        # Broker execution still needs attribution, but a
                        # missing/ambiguous parent cannot authorize a retry.
                        payload.update(exit_request_active=False, recovery_authority_unknown=True)
                        logging.error('auto-executor: recovered emergency %s has no unique durable parent', recovered_id)
                restored = self.intents.restore_exit(recovered_id, owner, int(instrument), payload)
                existing.append(restored)
            # Only what the trader's client placed is the strategy's (owner
            # decision 12): another client's order under the strategy's name
            # is never adopted as the holding's protection.
            trader_client_id = snapshot.get('client_id')
            candidates = self._protective_rows(orders, owner, int(instrument), trader_client_id)
            candidates.extend(row for row in orders if tracked
                              and int(row.get('orderId', 0) or 0) == int(tracked)
                              and split_order_reference(row.get('orderRef'))[0] == owner and row.get('action') == 'SELL'
                              and int(row.get('conId', 0) or 0) == int(instrument)
                              and not self._placed_elsewhere(row, trader_client_id))
            candidates.extend(row for row in orders
                              if self._is_owned_protective(row, owner, int(instrument), trader_client_id)
                              and row.get('orderType')
                              and any(row.get(field) in ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive')
                                      for field in ('status', 'brokerStatus')))
            # A stop the operator released is not adopted again (decision 1).
            candidates = self._unreleased(candidates, owner, int(instrument))
            position = self.state.open_position(owner, int(instrument))
            if position is None:
                continue
            epoch = position.get('ownership_epoch')
            origin = position.get('ownership_started_at')
            seen = set()
            for row in candidates:
                oid = int(row['orderId'])
                broker_id = self._observed_intent_id(row)
                physical = (row.get('account'), row.get('clientId'), row.get('permId'), oid, broker_id)
                if physical in seen:
                    continue
                seen.add(physical)
                # A native adopted alias can share its numeric ID with a
                # different physical order. Aliasless legacy checkpoints
                # still pass through the original historical-hash guard.
                matches = [intent for intent in existing
                           if (intent['strategy'], intent['conid'], intent['kind'])
                           == (owner, int(instrument), 'PROTECTIVE')
                           and ((broker_id and self._broker_intent_id(intent) == broker_id)
                                or (oid > 0 and oid in intent['payload'].get('order_ids', [])
                                    and (not broker_id or intent['payload'].get('adopted'))
                                    and (not intent['payload'].get('adopted')
                                         or not intent['payload'].get('broker_intent_id')
                                         or self.intents.protective_identity(
                                             owner, int(instrument), row, intent['payload']['bar_ts'])
                                         == intent['intent_id'])))]
                if len(matches) > 1:
                    raise AutoExecutionError('protective identity matches multiple local intents')
                prior = matches[0] if matches else None
                if prior is not None and not prior['payload'].get('adopted'):
                    continue
                terminal = any(row.get(field) in ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive')
                               for field in ('status', 'brokerStatus'))
                created = row.get('brokerIntentCreatedAt')
                times_known = all(isinstance(value, (int, float)) and not isinstance(value, bool)
                                  and math.isfinite(value) and value > 0 for value in (origin, created))
                current_claim = bool(times_known and created >= origin)
                if prior is None and terminal and times_known and created < origin:
                    continue  # an older claim cannot acquire this holding's ownership
                saved = prior['payload'] if prior else {}
                bound_epoch = saved.get('ownership_epoch')
                bound_origin = saved.get('ownership_started_at')
                if bound_epoch is not None:
                    unresolved = bool(saved.get('attribution_unresolved'))
                    if unresolved and bound_epoch == epoch and current_claim:
                        unresolved = False
                elif prior is not None:
                    # Enrich old adopt-* identities only with both their exact
                    # historical physical hash and current-origin proof. A
                    # reused numeric order ID or bar label is insufficient.
                    proven_legacy = (epoch is not None and current_claim
                                     and self._entry_matches(saved['bar_ts'], position))
                    unresolved = not proven_legacy
                    if proven_legacy:
                        bound_epoch, bound_origin = epoch, origin
                else:
                    bound_epoch, bound_origin = epoch, origin
                    unresolved = epoch is None or not current_claim
                unresolved = unresolved or bool(row.get('identityAmbiguous', False))
                adopted = self.intents.adopt_protective(
                    owner, int(instrument), row, entry or self._now_utc(),
                    broker_intent_id=broker_id, ownership_epoch=bound_epoch,
                    ownership_started_at=bound_origin, attribution_unresolved=unresolved,
                    existing=prior)
                if prior is None:
                    existing.append(adopted)

    @staticmethod
    def _entry_text(value):
        if value is None:
            return None
        return timestamp_text(dt.datetime.fromisoformat(value) if isinstance(value, str) else value)

    @classmethod
    def _entry_matches(cls, expected, position) -> bool:
        return expected is None or (position is not None and
                                    cls._entry_text(expected) == cls._entry_text(position['entry_bar_ts']))

    def _bar_count(self, work: BarWork, *, durable: bool) -> int:
        if work.entry_bar_ts is None or work.observed_bar_timestamps is None:
            return work.bars_held  # compatible direct callers already supply a full count
        args = (work.strategy_name, work.conid, work.entry_bar_ts, work.observed_bar_timestamps)
        if durable:
            try:
                return self.intents.observe_bar_count(*args, staged_progress=work.observed_progress)
            except Exception:
                logging.exception('auto-executor: observed bar progress is volatile; journal unavailable')
        return self.intents.preview_bar_count(*args, remember=durable, staged_progress=work.observed_progress)

    def _process_bar(self, work: BarWork):
        self._snapshot_cache = None
        if self._account_refusal() is not None:
            return
        # Self-heal the disaster stop: positions opened before the feature
        # shipped, whose placement failed, or whose TRACKED stop was cancelled
        # externally (resize re-creates; verify/adopt lives inside
        # _ensure_protective). Called unconditionally — the old caller-side
        # 'only when untracked' guard silently skipped the verify path, which
        # is exactly the state the live resize test left behind.
        self._ensure_protective(work.strategy_name, work.conid)
        state_available = True
        try:
            # Protection repair may discover a later BUY fill. Its new entry
            # epoch and policy must win over work queued before reconciliation.
            pos = self.state.open_position(work.strategy_name, work.conid)
        except Exception:
            state_available = False
            pos = next((row for row in self.managed_positions()
                        if (row['strategy_name'], row['conid']) ==
                        (work.strategy_name, work.conid)), None)
        if not pos or not self._entry_matches(work.entry_bar_ts, pos):
            return
        trigger = check_time_exit(
            work.bar_ts, self._bar_count(work, durable=True),
            self._close_by_today(work.conid, pos['close_by_time'], work.bar_ts), pos['max_hold_bars'])
        if trigger is None:
            return
        if not state_available:
            self._remember_emergency_exit(work.strategy_name, work.conid, work.bar_ts,
                                          f'time exit: {trigger} (local state unavailable)',
                                          entry_bar_ts=work.entry_bar_ts, capture_explicit=False)
            self._retry_emergency_exits()
            return
        # Dedup guards the double-fire: the close logs a decision for this
        # bar_ts, and executed_for_bar() blocks a second close on the same bar.
        try:
            if self.state.executed_for_bar(work.strategy_name, work.conid, work.bar_ts):
                return
        except Exception:
            # The broker coordinator's intent identity and reduction
            # reservations also protect this degraded path against replay.
            self._remember_emergency_exit(work.strategy_name, work.conid, work.bar_ts,
                                          f'time exit: {trigger} (dedup storage unavailable)',
                                          entry_bar_ts=work.entry_bar_ts, capture_explicit=False)
            self._retry_emergency_exits()
            return
        try:
            self._execute_close(work.strategy_name, work.conid, work.bar_ts,
                                float(pos['quantity']), reason=f'time exit: {trigger}',
                                entry_bar_ts=work.entry_bar_ts, explicit=False)
        except AutoExecutionError as ex:
            logging.error('auto-executor: time-exit close refused for %s conId %s: %s',
                          work.strategy_name, work.conid, ex)
            self.state.log_decision(work.strategy_name, work.conid, work.bar_ts,
                                    'SELL', 'refused', str(ex))

    def _venue_calendar(self, conid: int) -> Optional[str]:
        """The session calendar of the venue ``conid`` is listed on, or None
        when it has none here (unmapped venue, round-the-clock instrument).
        Remembered per instrument; a lookup that fails raises and is not."""
        cache = self._volatile('_venue_calendars', dict)
        key = int(conid)
        if key not in cache:
            definitions = self._get_sdk().resolve(key, sec_type='')
            if not definitions:
                # No catalogue row (`portfolio` is emptied at every trader
                # start): the venue is the held record's, when the broker lists
                # the position (owner decision 46). Not remembered - a failed
                # lookup never was, and this must not outlive the row's return.
                held = self._held_contract(key)
                if held is None:
                    raise AutoExecutionError(f'conId {conid} not found in universe DB')
                return order_calendar(getattr(held, 'exchange', '') or '',
                                      getattr(held, 'primaryExchange', '') or '',
                                      getattr(held, 'secType', '') or '')
            definition = definitions[0]
            cache[key] = order_calendar(getattr(definition, 'exchange', '') or '',
                                        getattr(definition, 'primaryExchange', '') or '',
                                        getattr(definition, 'secType', '') or '')
        return cache[key]

    def _close_by_today(self, conid: int, close_by: Optional[dt.time], bar_ts: Any) -> Optional[dt.time]:
        """``close_by`` for the session ``bar_ts`` belongs to: earlier, by as
        much as the close is, on a day the venue closes early.

        A 15:45 flatten on a 13:00 close used to fire at 15:45 — in the
        post-market, where IB holds the order until the next session — so the
        position was carried over the close it was meant to avoid. Any failure
        to find out returns ``close_by`` unchanged: an exit is never held up
        (or dropped) by a calendar lookup.
        """
        if close_by is None:
            return None
        try:
            return close_by_on(close_by, self._venue_calendar(conid), bar_ts.date())
        except Exception as exc:
            self._warn_once(('close-by-calendar', int(conid)), logging.warning,
                            'auto-executor: early-close calendar unavailable for conId %s (%s); '
                            'time exits use the stored close_by_time unshifted', conid, exc)
            return close_by

    # -- protective stops -------------------------------------------------------

    def _ensure_protective(self, strategy: str, conid: int):
        if self.protective_stop_pct <= 0:
            return
        try:
            self._reconcile_intents(strategy, conid)
            pos = self.state.open_position(strategy, conid)
            if not pos or self._closes_blocking_protection(strategy, conid):
                return
            if self._retry_blocked('protective', strategy, conid):
                return
            snapshot = self._execution_snapshot()
            self._note_stop_repair_read(strategy, conid, pos, snapshot)
            if not snapshot.get('complete', False):
                return
            rows = snapshot.get('orders', [])
            if hasattr(rows, 'to_dict'):
                rows = rows.to_dict('records')
            own = self._unreleased(self._protective_rows(rows, strategy, conid, snapshot.get('client_id')),
                                   strategy, conid)
            self._say_stops_not_reported(strategy, conid, own)
            sdk = self._get_sdk()
            # Whether there is anything to cover, and how much: asked on every
            # pass, of the cent grid, with no catalogue lookup. The instrument's
            # own increment is read below, where a stop is about to be placed.
            plan = self._protective_plan(conid, pos, snapshot, tick=None)
            if plan is None:
                self._warn_cost_pending(strategy, conid, pos)
                if not own:
                    # A stop of this holding that is still working stays as it
                    # is; "the holding has no stop" would be false beside it.
                    self._warn_stop_unpriceable(strategy, conid, pos)
                else:
                    # ...and when it covers another quantity than the holding,
                    # that is said: without a plan it cannot be re-sized.
                    self._warn_stop_cannot_be_resized(strategy, conid, pos, own)
                    self._warn_stop_short_while_cost_pending(strategy, conid, pos, own)
                return
            # Pending cancel remains executable. Never remove a reservation
            # until a fresh complete broker observation confirms termination.
            coverage = sum(max(0.0, float(row.get('totalQuantity', 0)) -
                               float(row.get('filled', 0) or 0)) for row in own)
            if own and abs(coverage - plan.quantity) < 1e-9:
                self.state.set_protective(strategy, conid, int(own[0]['orderId']))
                return
            if own and self._stop_kept_beside_order_not_ours(strategy, conid, pos, own, coverage, plan.quantity,
                                                             rows, snapshot):
                # The trader cut this stop around orders MMR may not cancel:
                # while they leave no more free, the stop IS the plan.
                self.state.set_protective(strategy, conid, int(own[0]['orderId']))
                return
            for row in own:
                if not self._cancel_protective(strategy, conid, int(row['orderId']), 'resize protective to actual fills'):
                    return
            # Even an already-terminal probe can reveal a fill newer than
            # the scoped snapshots used above. Reconcile it before sizing
            # replacement protection; broker inventory can include manual
            # shares that are not ours to protect or sell.
            self._snapshot_cache = None
            self._reconcile_intents(strategy, conid)
            unresolved = self.intents.all(strategy=strategy, conid=conid, kind='PROTECTIVE', active=True)
            for prior in unresolved:
                if prior['payload'].get('attribution_unresolved'):
                    return
                ids = prior['payload'].get('order_ids')
                if not ids:
                    return  # placement reply lost; must recover its identity
                if not all(self._order_is_terminal(oid) for oid in ids):
                    return
                # Terminal status alone does not checkpoint its fills.
                # Keep the reservation until scoped replay applies them.
            if unresolved:
                # Terminal probes bypass the cache. Their newly observed
                # fills must also reach attribution before the final plan.
                self._snapshot_cache = None
                self._reconcile_intents(strategy, conid)
            pos = self.state.open_position(strategy, conid)
            if (not pos or self._closes_blocking_protection(strategy, conid)
                    or self.intents.all(strategy=strategy, conid=conid, kind='PROTECTIVE', active=True)):
                return
            snapshot = self._execution_snapshot()
            self._note_stop_repair_read(strategy, conid, pos, snapshot)
            if not snapshot.get('complete', False):
                return
            rows = snapshot.get('orders', [])
            if hasattr(rows, 'to_dict'):
                rows = rows.to_dict('records')
            if self._unreleased(self._protective_rows(rows, strategy, conid, snapshot.get('client_id')),
                                strategy, conid):
                return  # a replacement appeared while cancellation was in flight
            plan = self._protective_plan(conid, pos, snapshot, tick=None)
            if plan is None:
                self._warn_cost_pending(strategy, conid, pos)
                self._warn_stop_unpriceable(strategy, conid, pos)
                return
            if pos.get('ownership_epoch') is None:
                self._warn_ownership_pending(strategy, conid, 'legacy holding')
                return
            # Resolve BEFORE claiming the intent: a failure here used to leave a
            # SUBMITTING intent with no order id, which nothing could resolve.
            ident = self._resolve_exact(conid)
            # A stop is about to be placed: price it on the instrument's own
            # increment where the catalogue states one coarser than a cent
            # (the cent price is then one the exchange may not have, and IB
            # rejects the stop). Read here and nowhere earlier, so a pass that
            # places nothing costs no lookup; anything else keeps the cent plan.
            tick = self._stop_increment(conid)
            if tick is not None:
                plan = self._protective_plan(conid, pos, snapshot, tick=tick)
                if plan is None:
                    self._warn_cost_pending(strategy, conid, pos)
                    self._warn_stop_unpriceable(strategy, conid, pos, tick)
                    return
            intent = self.intents.create(strategy, conid, 'PROTECTIVE',
                                        dict(bar_ts=timestamp_text(pos['entry_bar_ts']), quantity=plan.quantity,
                                             stop_price=plan.stop_price, ownership_epoch=pos['ownership_epoch'],
                                             ownership_started_at=pos.get('ownership_started_at')), status='SUBMITTING')
            result = sdk.place_protective_order(
                symbol=ident['symbol'], action='SELL', quantity=plan.quantity,
                order_type='STP', aux_price=plan.stop_price, tif='GTC',
                **{key: ident[key] for key in ('sec_type', 'exchange', 'currency')},
                con_id=conid, order_ref=strategy, client_intent_id=intent['intent_id'])
            self._snapshot_cache = None
            if not result.is_success():
                error = str(result.error)
                # The trader states when nothing was sent (a DEFERRED stop, a
                # quantity that exceeds the live position, an order that does
                # not reduce it). Filed UNKNOWN with no order id, such an
                # intent blocked the stop's own repair, every close and every
                # open for the key until an operator resolved it by hand.
                rejected = classify_submission(
                    'PROTECTIVE', True, False, error,
                    getattr(result, 'not_submitted', False) is True, False) == REJECTED
                self.intents.update(intent, status='REJECTED' if rejected else 'UNKNOWN', error=error)
                if rejected:
                    self._retry_failed('protective', strategy, conid)
                    logging.warning('auto-executor: protective stop for %s/%s refused (%s); retrying with backoff',
                                    strategy, conid, error)
                return
            order_id = int(getattr(getattr(result.obj, 'order', None), 'orderId', 0) or 0)
            if not order_id:
                self.intents.update(intent, status='UNKNOWN', error='protective placement returned no order ID')
                return
            self.intents.update(intent, status='WORKING', order_ids=[order_id])
            self.state.set_protective(strategy, conid, order_id)
            self._retry_cleared('protective', strategy, conid)
            logging.info('auto-executor: protective stop placed for %s conId %s - SELL %s STP %s GTC (order %s)%s',
                         strategy, conid, f'{plan.quantity:g}', f'{plan.stop_price:g}', order_id,
                         '' if tick is None else f", priced on the instrument's minimum tick of {tick:g}")
        except Exception:
            logging.exception('auto-executor: protection repair deferred for %s conId %s', strategy, conid)

    def _closes_blocking_protection(self, strategy: str, conid: int) -> list:
        """Active closes that must hold protective repair back.

        A close the trader DEFERRED has sent nothing and is waiting on a
        foreign order; it must NOT stop repair, or the holding sits protected
        only by that foreign order for as long as the deferral lasts. Every
        other active close (about to submit, submitted, unknown) still does.
        """
        return [item for item in self.intents.all(strategy=strategy, conid=conid, kind='CLOSE', active=True)
                if not (item['status'] == 'WAITING' and item['payload'].get('deferred_at') is not None
                        and not item['payload'].get('order_ids') and not item['payload'].get('proposal_id'))]

    def _stop_increment(self, conid) -> Optional[float]:
        """The price increment a stop of ``conid`` is priced on, when the
        catalogue states one coarser than a cent; otherwise None (the cent grid).

        The number is ``minTick`` of the instrument's catalogue row: the
        SMALLEST increment of its price bands. Coarser than a cent, a cent
        price can be one the exchange does not have (an index future in 0.25, a
        Hong Kong stock in 0.1). A cent or finer is not used: the increment at
        the stop's own price can be coarser than it (the ASX schedule), and a
        cent is a multiple of every finer tick. No row, a value that is not a
        finite number above 0.01, a lookup that fails: None, never an
        exception - what a stop is priced on must not decide whether there is
        one. Nothing is remembered: the row is read each time a stop is about
        to be placed, so a row that appears or changes is seen at the next
        placement.
        """
        try:
            definitions = self._get_sdk().resolve(int(conid), sec_type='')
            stated = getattr(definitions[0], 'minTick', None) if definitions else None
            if isinstance(stated, bool) or not isinstance(stated, (numbers.Real, Decimal)):
                return None
            tick = float(stated)
        except Exception:
            return None
        return tick if math.isfinite(tick) and tick > 0.01 else None

    def _protective_plan(self, conid, position, snapshot, tick: Any = _CATALOGUE_TICK):
        """The stop for ``position``, or None. ``tick`` is the price increment
        it is priced on (None: the cent grid); left out, it is the one the
        instrument's catalogue row states (``_stop_increment``), read only
        once there is a position to plan for."""
        sdk = self._get_sdk()
        if callable(getattr(sdk, 'execution_snapshot', None)):
            if not snapshot.get('positions_complete', False) or snapshot.get('positions') is None:
                return None
            import pandas as pd
            frame = pd.DataFrame(snapshot['positions'])
        else:
            frame = sdk.positions()
            if frame is not None and not frame.attrs.get('complete', True):
                return None
        if frame is None or frame.empty:
            return None
        mine = frame[frame['conId'] == conid]
        if mine.empty:
            return None
        increment: Optional[float] = self._stop_increment(conid) if tick is _CATALOGUE_TICK else tick
        return protective_stop_plan(position['quantity'], mine.iloc[0]['position'],
                                    position.get('avg_cost'), self.protective_stop_pct, increment)

    def _warn_cost_pending(self, strategy, conid, position):
        if position.get('cost_evaluable', False):
            return
        key = ('cost', strategy, conid, position.get('ownership_epoch'))
        if key in self._ownership_warnings:
            return
        self._ownership_warnings.add(key)
        logging.warning(
            'auto-executor: owned fill price unavailable for %s conId %s; '
            'protective repair deferred for holding %s (%s)',
            strategy, conid, position.get('ownership_epoch'),
            position.get('cost_unavailable_reason', 'owned fill cost is unknown'))

    def _warn_stop_unpriceable(self, strategy, conid, position, tick=None):
        """Say, once per holding, that its disaster stop cannot be priced.

        ``protective_stop_plan`` answers None for every reason a stop must not
        be placed. All but one of them pass: the broker does not list the
        position yet, the owned fill has no price yet (``_warn_cost_pending``
        speaks for that one). The one that does not pass is that no cent price
        lies strictly between zero and the entry at the configured distance -
        ``MMR_PROTECTIVE_STOP_PCT`` of 100 or more, or an entry of about a
        cent. Such a holding has no broker-side stop for as long as it is held,
        and until 2026-12 nothing said so: the kernel's "the caller retries on
        the next bar and logs" was only half true.

        The plan is asked again with the attributed quantity standing in for
        the broker's. A None is then the price and nothing else, so a None
        that came from the position read stays as quiet as it was.

        ``tick`` is the price increment the stop was to be priced on, when
        that is not the cent (``_stop_increment``): the plan is asked on that
        grid, and the line says that no multiple of the increment fits.

        A report and nothing more: no order, cancellation, intent or holding
        is touched, and every pass still retries.
        """
        if not position.get('cost_evaluable', False):
            return  # the owned cost is what is missing; _warn_cost_pending has said so
        pct = self.protective_stop_pct
        quantity = position['quantity']
        if protective_stop_plan(quantity, quantity, position.get('avg_cost'), pct, tick) is not None:
            return
        if tick is not None:
            self._warn_once(
                ('unpriceable', strategy, conid, position.get('ownership_epoch'), pct, tick), logging.warning,
                'auto-executor: NO protective stop can be placed for %s conId %s: no multiple of the '
                "instrument's minimum tick %s lies strictly between 0 and the entry cost %s at a stop distance "
                'of %s%% (MMR_PROTECTIVE_STOP_PCT); the holding has no broker-side disaster stop',
                strategy, conid, f'{tick:g}', position.get('avg_cost'), pct)
            return
        self._warn_once(
            ('unpriceable', strategy, conid, position.get('ownership_epoch'), pct), logging.warning,
            'auto-executor: NO protective stop can be placed for %s conId %s: no stop price strictly '
            'between 0 and the entry cost %s exists at a stop distance of %s%% (MMR_PROTECTIVE_STOP_PCT); '
            'the holding has no broker-side disaster stop',
            strategy, conid, position.get('avg_cost'), pct)

    def _warn_stop_cannot_be_resized(self, strategy, conid, position, own):
        """Say, once, that a working stop no longer matches its holding and cannot follow it.

        The other half of ``_warn_stop_unpriceable``: no stop can be planned
        for the price, and a stop of the holding (``own``, its working
        protective rows) is still there - placed while one could be priced.
        The percentage changed across a restart, or a pyramid add moved the
        average to where no cent price fits. That stop is left exactly as it
        is: nothing could be placed in its stead, so it is neither cancelled
        nor re-sized (the owner's decision 60, 2026-12-13).

        While it covers the whole holding there is nothing to say. When it
        covers another quantity - 140 of a stack of 280 - the rest of the
        holding has no broker-side stop (or the stops would sell more than the
        holding), and until 2026-12 nothing said so. Now an ERROR does: how
        much of how much, why it cannot be re-sized, and which orders they are.
        "Held" is the quantity attributed to the holding.

        The two guards are ``_warn_stop_unpriceable``'s: an unknown cost is
        ``_warn_cost_pending``'s to report, and the plan is asked again with
        the attributed quantity standing in for the broker's, so a None that
        came from the position read stays as quiet as it was.

        Once per (holding, stop distance, covered, held) per process: a stop
        that part-fills, or a stack that grows again, is another fact and is
        said again. A report and nothing more: no order, cancellation, intent
        or holding is touched, and every pass still retries.
        """
        if not position.get('cost_evaluable', False):
            return  # the owned cost is what is missing; _warn_cost_pending has said so
        pct = self.protective_stop_pct
        held = position['quantity']
        if protective_stop_plan(held, held, position.get('avg_cost'), pct) is not None:
            return
        covered = sum(max(0.0, float(row.get('totalQuantity', 0)) -
                          float(row.get('filled', 0) or 0)) for row in own)
        if abs(covered - held) < 1e-9:
            return
        self._warn_once(
            ('stop-cannot-be-resized', strategy, conid, position.get('ownership_epoch'), pct, covered, held),
            logging.error,
            'auto-executor: the protective stop of %s conId %s covers %s of %s held and cannot be re-sized: '
            'no stop price strictly between 0 and the entry cost %s exists at a stop distance of %s%% '
            '(MMR_PROTECTIVE_STOP_PCT); working stop order(s) %s left as they are',
            strategy, conid, covered, held, position.get('avg_cost'), pct,
            ', '.join(str(row.get('orderId')) for row in own))

    # How long a stop kept below the plan beside orders the trader did not
    # place stays unasked. IB sends the trader no status for such an order, so
    # its row in the snapshot outlives the order: only the trader, asked to
    # place the whole stop, reads every client's open orders again and learns
    # that it has ended. Each asking costs one cancel and one placement of
    # the holding's stop, so it is spaced, not made on every pass.
    STOP_KEPT_REASK_S = 300.0

    @staticmethod
    def _placed_elsewhere(row, trader_client_id) -> bool:
        """Does this row of the trader's snapshot SHOW that the trader's
        client did not place the order? (Owner decision 12: "the executor
        recognises a foreign order by client, not by owner name".)

        Yes when the snapshot states the trader's client id and the row
        carries an API order id under ANOTHER client's id, or is a working
        order with no API order id (typed into TWS or the mobile app;
        ``order_identity``: such an order is nobody's API order, whatever
        client id it carries).

        No for everything that shows nothing: a snapshot that states no
        client id (an older trader_service - every row is then read by the
        rule there was, the owner name), a row whose client id or order id
        cannot be read, and an ENDED row with no API order id (IB reports a
        completed order without one, this client's own included).

        The one statement of it: which stop is the strategy's own
        (_is_owned_protective), which stop under the strategy's name is
        foreign for the deferral prediction (_foreign_for_prediction, asked by
        _covering_foreign_row, _foreign_reductions_reserve_all and
        _named_orders_working) and which orders keep a cut stop short
        (_orders_not_ours) all ask this.
        """
        if isinstance(trader_client_id, bool) or not isinstance(trader_client_id, int):
            return False
        number, client = row.get('orderId'), row.get('clientId')
        if isinstance(number, bool) or not isinstance(number, int):
            return False
        if has_api_order_id(number):
            return isinstance(client, int) and not isinstance(client, bool) and client != trader_client_id
        return any(row.get(field) in _WORKING_STATUSES for field in ('status', 'brokerStatus'))

    @staticmethod
    def _orders_not_ours(rows, conid, trader_client_id) -> list:
        """Every working SELL order on ``conid`` that the trader's client did
        NOT place and that still holds shares: what each holds, how it is
        named, and who it is.

        "Did not place" is said only of a row that shows it: it has no API
        order id (typed into TWS or the mobile app; ``order_identity``: such
        an order is nobody's API order, whatever client id it carries), or it
        carries another client's id. A row that does not state either, a row
        whose quantity cannot be read, and a snapshot that does not state the
        trader's client id, show nothing: such a row is left out, so what the
        list holds is never more than what those orders hold.
        """
        found = []
        for row in rows:
            if (int(row.get('conId', 0) or 0) != int(conid) or str(row.get('action', '')).upper() != 'SELL'
                    or not any(row.get(field) in _WORKING_STATUSES for field in ('status', 'brokerStatus'))):
                continue
            if not AutoExecutor._placed_elsewhere(row, trader_client_id):
                continue
            number, client = row.get('orderId'), row.get('clientId')
            try:
                remaining = max(0.0, float(row.get('totalQuantity', 0) or 0) - float(row.get('filled', 0) or 0))
            except (TypeError, ValueError):
                continue
            if not math.isfinite(remaining) or remaining <= 1e-9:
                continue
            named = (f'order {number} of API client {client}' if has_api_order_id(number)
                     else f'manual order (permId {row.get("permId")})')
            found.append(dict(holds=remaining, named=named,
                              identity=(client, number) if has_api_order_id(number) else ('permId', row.get('permId'))))
        return found

    @staticmethod
    def _account_position(snapshot, conid) -> Optional[float]:
        """What the account holds of ``conid`` by this snapshot - the reading
        ``_protective_plan`` clamps the stop to - or None when the snapshot
        does not say (positions not complete, no row, not a positive finite
        number)."""
        if snapshot.get('positions_complete', False) is not True or snapshot.get('positions') is None:
            return None
        listed = snapshot['positions']
        if hasattr(listed, 'to_dict'):
            listed = listed.to_dict('records')
        for row in listed:
            if int(row.get('conId', 0) or 0) == int(conid):
                try:
                    held = float(row.get('position'))
                except (TypeError, ValueError):
                    return None
                return held if math.isfinite(held) and held > 0 else None
        return None

    def _stop_kept_beside_order_not_ours(self, strategy, conid, position, own, coverage, planned, rows,
                                         snapshot) -> bool:
        """Is a working stop that covers LESS than the plan to be kept as it is?

        Yes while the trader, asked for the whole stop again, could not place
        more than the stop already covers: what the account holds, less what
        the working SELL orders its client did not place still hold, is no
        more than the coverage. Since owner decision 12 the trader places a
        protective stop only for the shares such orders leave free (the
        owner's answer of 2026-12-15: "the stop covers only the shares the
        manual order leaves free") and answers success. Cancelling that stop
        to place the planned quantity again would have the trader cut it
        again: one cancel, one all-clients read under the account order lock
        and one placement on every management pass, the holding with no stop
        between each cancel and its confirmation. So the cut stop IS the plan
        while those orders leave no more free.

        It is the ACCOUNT's position that is compared, as the trader does:
        orders not ours that sell other shares of the account (a manual
        holding beside the strategy's) are not in the stop's way, and a stop
        that is short for another reason - placed on a first partial fill,
        before an add - is re-planned as it always was. And every such order
        counts, not the largest alone: two orders typed into TWS hold what
        they hold together.

        Not for ever. IB tells the trader nothing about an order its client
        did not place, so the snapshot goes on listing one that has been
        cancelled or has filled; only the trader, asked to place, reads every
        client's open orders again (D37). So a kept stop is asked for again
        every ``STOP_KEPT_REASK_S``: the answer False, once the stop has been
        kept that long, sends the pass down the path it always took - cancel,
        place the plan - and the trader places the whole stop when the order
        has ended, or cuts it again when it has not (then it is kept again,
        for as long again).

        Said once per (holding, those orders) at ERROR: covered, held, what
        the account holds and what holds the rest. "Held" is what the stop is
        planned for - the attributed quantity, no more than the broker
        reports.

        Anything that cannot be read here answers False: the pass then does
        what it did before this rule existed. A stop that covers MORE than
        the plan is never kept by it.
        """
        try:
            shortfall = float(planned) - float(coverage)
            if not shortfall > 1e-9:
                return False
            others = self._orders_not_ours(rows, conid, snapshot.get('client_id'))
            at_broker = self._account_position(snapshot, conid)
            if not others or at_broker is None:
                return False
            elsewhere = sum(item['holds'] for item in others)
            if at_broker - elsewhere > float(coverage) + 1e-9:
                return False  # the trader, asked again, would place more than this stop covers
            kept = self._volatile('_stops_kept_short', dict)
            stop_ids = sorted(int(row['orderId']) for row in own)
            stamp, now = (position.get('ownership_epoch'), tuple(stop_ids)), time.monotonic()
            entry = kept.get((strategy, int(conid)))
            if entry is None or entry[0] != stamp:
                entry = kept[(strategy, int(conid))] = (stamp, now, False)
            if now - entry[1] >= self.STOP_KEPT_REASK_S:
                if not entry[2]:
                    kept[(strategy, int(conid))] = (stamp, entry[1], True)
                    logging.info(
                        'auto-executor: the protective stop of %s conId %s has been left at %s of %s held for %ss '
                        'beside working SELL order(s) the trader did not place; the trader is asked for the whole '
                        "stop again (it reads every client's open orders before it cuts or defers one)",
                        strategy, conid, f'{coverage:g}', f'{planned:g}', f'{now - entry[1]:.0f}')
                return False
            self._warn_once(
                ('stop-kept-beside-order-not-ours', strategy, int(conid), position.get('ownership_epoch'),
                 tuple(sorted(str(item['identity']) for item in others))),
                logging.error,
                'auto-executor: the protective stop of %s conId %s covers %s of %s held and is left at that size: '
                'the account holds %s and %s of them are held by working SELL order(s) that the trader did not '
                'place and MMR never cancels - %s (cancel them where they were placed); working stop order(s) %s '
                'left as they are, and the trader is asked for the whole stop again every %ss',
                strategy, conid, f'{coverage:g}', f'{planned:g}', f'{at_broker:g}', f'{elsewhere:g}',
                ', '.join(f'{item["named"]} for {item["holds"]:g}' for item in others),
                ', '.join(str(number) for number in stop_ids), f'{self.STOP_KEPT_REASK_S:g}')
            return True
        except Exception as ex:
            logging.debug('auto-executor: stop of %s conId %s beside an order not ours not assessed: %r',
                          strategy, conid, ex)
            return False

    # How long a stop repair that cannot go ahead stays quiet before it says
    # so. Stop repair runs in the very work item that applied a fill, and both
    # a fill's price and a complete read usually follow within moments.
    STOP_REPAIR_WAIT_REPORT_S = 60.0

    def _warn_stop_short_while_cost_pending(self, strategy, conid, position, own):
        """Say, once, that a working stop covers LESS than its holding because the holding has no cost yet.

        ``_warn_stop_cannot_be_resized`` for the other reason no stop can be
        planned: not "no cent price fits" but "the owned cost is unknown". A
        pyramid add's fill was reported without a price - 140 held with a stop
        for 140, an add of 140: 280 held, the stop still for 140. That stop is
        left exactly as it is (the owner's decision 60, 2026-12-13); until
        2026-12 the only line was ``_warn_cost_pending``'s "protective repair
        deferred", which does not say that half the stack has no broker-side
        stop.

        NOT at the first pass: stop repair runs in the work item that applied
        the fill, and a price usually follows its fill within moments. The
        ERROR is written once the same facts (holding, covered, held) have
        stood for ``STOP_REPAIR_WAIT_REPORT_S``, and then once per process.
        Other facts - a stack that grows again, a stop that trades - start
        their own wait and get their own line.

        Only a SHORTFALL: stops that cover the whole holding are nothing to
        say, and stops that cover more are the owner's to decide (decision
        160). "Held" is the quantity attributed to the holding.

        A report and nothing more: no order, cancellation, intent or holding
        is touched, every pass still retries, and nothing that goes wrong in
        here may end the pass - it runs inside stop repair.
        """
        try:
            if position.get('cost_evaluable', False):
                return  # the cost is known: ``_warn_stop_cannot_be_resized`` speaks for the price
            held = float(position['quantity'])
            covered = sum(max(0.0, float(row.get('totalQuantity', 0)) -
                              float(row.get('filled', 0) or 0)) for row in own)
            if not own or not covered < held - 1e-9:
                return
            facts = (strategy, int(conid), position.get('ownership_epoch'), covered, held)
            since = self._volatile('_stop_short_since', dict)
            now = time.monotonic()
            if now - since.setdefault(facts, now) < self.STOP_REPAIR_WAIT_REPORT_S:
                return
            self._warn_once(
                ('stop-short-cost-pending',) + facts, logging.error,
                'auto-executor: the protective stop of %s conId %s covers %s of %s held and cannot be re-sized '
                'yet: the owned fill price has been unavailable for more than %ss (%s), so no stop can be '
                'planned for the whole holding; working stop order(s) %s left as they are',
                strategy, conid, covered, held, f'{self.STOP_REPAIR_WAIT_REPORT_S:g}',
                position.get('cost_unavailable_reason', 'owned fill cost is unknown'),
                ', '.join(str(row.get('orderId')) for row in own))
        except Exception as ex:
            logging.debug('auto-executor: stop shortfall of %s conId %s not assessed: %r', strategy, conid, ex)

    def _note_stop_repair_read(self, strategy, conid, position, snapshot):
        """Say, once per wait, that a holding's stop repair is waiting for a complete read.

        Stop repair returns without a word while the trader's account-wide
        order snapshot is incomplete, and plans no stop while its position
        read is. On an ordinary day either lasts a moment. When the trader
        cannot complete its read at all it lasts for good, for every holding,
        and until 2026-12 strategy_service wrote nothing about it: no stop is
        placed or re-sized, and the log is quiet.

        Called with every read stop repair makes. An incomplete read starts
        the wait, a complete one ends it. Once stop repair has had no
        complete read for ``STOP_REPAIR_WAIT_REPORT_S``, one WARNING per
        holding names which read is incomplete and what the trader stated
        about it; a later wait is said again. A pass that returns before it
        reads (a close in flight, a retry backoff) neither ends the wait nor
        makes it longer than it is: the line says how long no complete read
        was had, which stays true.

        A report and nothing more: the caller returns exactly where it did,
        no order, cancellation, intent or holding is touched, and nothing
        that goes wrong in here may end the pass - it runs inside stop repair.
        """
        try:
            waits = self._volatile('_stop_repair_read_waits', dict)
            key = (strategy, int(conid))
            if not snapshot.get('complete', False):
                what = 'order snapshot'
            elif 'positions_complete' in snapshot and not snapshot['positions_complete']:
                what = 'position read'
            else:
                waits.pop(key, None)
                return
            now = time.monotonic()
            since = waits.setdefault(key, now)
            if now - since < self.STOP_REPAIR_WAIT_REPORT_S:
                return
            stated = ', '.join(f'{name}=False' for name in (
                'orders_complete', 'executions_complete', 'positions_complete', 'account_confirmed')
                if name in snapshot and not snapshot[name])
            self._warn_once(
                ('stop-repair-read-wait', strategy, int(conid), position.get('ownership_epoch'), since),
                logging.warning,
                'auto-executor: stop repair for %s conId %s has had no complete read from the trader for more '
                "than %ss: the trader's %s is incomplete (%s); no protective stop is placed or re-sized for "
                'holding %s until a read is complete',
                strategy, conid, f'{self.STOP_REPAIR_WAIT_REPORT_S:g}', what,
                stated or 'the trader names no part', position.get('ownership_epoch'))
        except Exception as ex:
            logging.debug('auto-executor: stop repair read of %s conId %s not assessed: %r', strategy, conid, ex)

    @staticmethod
    def _is_owned_protective(row, strategy, conid, trader_client_id=None):
        """Is this row a protective order of the strategy's OWN?

        It carries the strategy's name, is a SELL stop on the instrument, and
        does not show that the trader's client did not place it
        (_placed_elsewhere; owner decision 12). Another API client's stop
        under the strategy's name, or one typed into TWS, is not the
        strategy's protection: the trader never cancels it, so a close that
        waited for its cancel waited for ever (BUG-11, the executor's half).
        ``trader_client_id`` is the client id the trader's snapshot states;
        without one the owner name decides alone, as it always did.
        """
        return (split_order_reference(row.get('orderRef'))[0] == strategy
                and int(row.get('conId', 0) or 0) == conid
                and str(row.get('action', '')).upper() == 'SELL'
                and str(row.get('orderType', '')).upper() in ('STP', 'STP LMT', 'TRAIL', 'TRAIL LIMIT')
                and not AutoExecutor._placed_elsewhere(row, trader_client_id))

    @classmethod
    def _protective_rows(cls, rows, strategy, conid, trader_client_id=None):
        return [row for row in rows if cls._is_owned_protective(row, strategy, conid, trader_client_id)
                and str(row.get('status', '')) in _WORKING_STATUSES]

    def _own_live_protectives(self, sdk, strategy: str, conid: int) -> list:
        snapshot = self._execution_snapshot()
        if not snapshot.get('complete', False):
            raise AutoExecutionError('orders snapshot incomplete; protective cancellation remains pending')
        rows = snapshot.get('orders', [])
        if hasattr(rows, 'to_dict'):
            rows = rows.to_dict('records')
        return [int(row['orderId'])
                for row in self._unreleased(self._protective_rows(rows, strategy, conid, snapshot.get('client_id')),
                                            strategy, conid)]

    def _say_stops_not_reported(self, strategy: str, conid: int, own: list) -> None:
        """Report only: the holding's stop is counted from a row the broker
        has NOT reported on this connection (owner decision 1, BUG-62).

        After a restart the trader lists a stop from its journal alone when
        the broker no longer reports it - cancelled, expired or FILLED while
        the services were down. Nothing is automatic: the row goes on counting
        as the holding's stop, a close goes on waiting for its cancel, and a
        holding the broker no longer has is not retired, until the operator
        releases it. That is said once per (strategy, instrument, order) per
        process, at ERROR, with the two commands; ``status_metrics`` counts
        the holdings in that state. Nothing here can raise into the repair it
        is called from.
        """
        try:
            unreported = [row for row in own if row.get('observedSinceReplay') is False]
            key = (strategy, int(conid))
            holdings = self._volatile('_stops_not_reported', set)
            if not unreported:
                if key in holdings:
                    self._stops_not_reported = holdings - {key}
                return
            if key not in holdings:
                self._stops_not_reported = holdings | {key}     # replaced, never mutated: read off-thread
            for row in unreported:
                oid = int(row.get('orderId', 0) or 0)
                said = ('stop-not-reported', strategy, int(conid), oid)
                if said in self._volatile('_env_warned', set):
                    continue
                # Two ids, one per command. The trader's reservation is named
                # by the id the ORDER carries; the executor's intent has its
                # own, and for a stop it adopted (placed by another workflow)
                # that is not the order's - `resolve-intent` with the order's
                # answers "unknown to this executor".
                intent_id = self._observed_intent_id(row) or '<intent id>'
                journal = getattr(self, 'intents', None)    # absent on a partially built executor
                own_id = next(
                    (intent['intent_id'] for intent in (journal.all(
                        strategy=strategy, conid=int(conid), kind='PROTECTIVE', active=True) if journal is not None else [])
                     if self._matching_rows(intent, [row])), intent_id)
                self._warn_once(said, logging.error,
                                'auto-executor: %s conId %s: protective stop order %s (%s) is counted as the '
                                "holding's stop from the trader's journal alone - the broker has NOT reported it "
                                'on this connection. If it was cancelled, expired or FILLED while the services '
                                'were down, the holding has no working stop, its close waits for a cancel that '
                                'cannot be confirmed, and a holding the broker no longer has is not retired. '
                                'Nothing releases it automatically. Look the order up in TWS, then release it: '
                                '`mmr reservations settle %s %s %s --reason "..." --attest`, then `mmr strategies '
                                'resolve-intent %s --reason "..." --attest --stop-filled QTY` (QTY: the shares '
                                'of that stop that filled while MMR was not listening; 0 when it was cancelled '
                                'unfilled). `mmr strategies intents --strategy %s` lists the intent',
                                strategy, conid, oid, row.get('status') or 'status unknown',
                                intent_id, row.get('clientId', '<client id>'), oid, own_id, strategy)
        except Exception as ex:
            logging.debug('auto-executor: journal-only stop of %s conId %s not reported: %r', strategy, conid, ex)

    def _opening_is_broker_terminal(self, intent) -> bool:
        snapshot = self._execution_snapshot(intent)
        if not snapshot.get('complete', False):
            return False
        rows = snapshot.get('orders', [])
        if hasattr(rows, 'to_dict'):
            rows = rows.to_dict('records')
        matched = [row for row in rows
                   if self._matches_intent_order(row, intent['intent_id'], intent['payload'].get('order_ids', []))
                   and int(row.get('conId', 0) or 0) == intent['conid']
                   and str(row.get('action', '')).upper() == 'BUY']
        if any(row.get('identityAmbiguous', False) for row in matched):
            return False
        return bool(matched) and all(
            next((value for value in (row.get('brokerStatus'), row.get('status'))
                  if isinstance(value, str) and value), '') in
            ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive') for row in matched)

    def _order_is_terminal(self, order_id):
        sdk = self._get_sdk()
        method = getattr(sdk, 'execution_snapshot', None)
        explicit_snapshot = callable(method)
        snapshot = (self._snapshot_read(method, order_ids=[int(order_id)]) if explicit_snapshot
                    else self._execution_snapshot())
        if not snapshot.get('complete', False):
            return False
        rows = snapshot.get('orders', [])
        if hasattr(rows, 'to_dict'):
            rows = rows.to_dict('records')
        found = [row for row in rows if int(row.get('orderId', 0) or 0) == int(order_id)]
        if not found:
            # The production protocol must retain a known order's outcome;
            # absence from open orders cannot tell cancelled from filled.
            return not explicit_snapshot
        if any(row.get('identityAmbiguous', False) for row in found):
            return False
        return all(row.get('status') in ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive')
                   for row in found)

    # A cancel is a REQUEST: the order is PendingCancel until the broker
    # confirms, about 0.3 s later on a quiet day. Read once, immediately, the
    # order was still pending every time, so every exit logged "protective
    # cancellation remains pending" and closed on the NEXT management pass,
    # about 2 s after its bar (live, 2026-12-08: six time exits, six
    # warnings). The confirmation is now awaited here, briefly and by COUNT
    # (never by a clock a test or a suspended host can stall); still
    # unconfirmed after that, the caller is told False exactly as before and
    # the warning means a cancel that really is slow.
    CANCEL_CONFIRM_POLLS = 10
    CANCEL_CONFIRM_POLL_S = 0.1

    def _cancel_order(self, order_id):
        # A cancel the trader REFUSES is answered False at once, as it always
        # was; why it refused is kept (process-local, report only) for
        # whoever is waiting on this cancel - _cancel_protective (BUG-271).
        refused = self._volatile('_cancel_refused', dict)
        if self._order_is_terminal(order_id):
            refused.pop(int(order_id), None)
            return True
        result = self._get_sdk().cancel(int(order_id))
        self._snapshot_cache = None
        if result is not None and not result.is_success():
            if len(refused) >= 256:
                refused.clear()
            refused[int(order_id)] = str(getattr(result, 'error', None) or 'the trader gave no reason')
            return False
        refused.pop(int(order_id), None)
        polls = max(0, int(self.CANCEL_CONFIRM_POLLS))
        for attempt in range(polls + 1):
            if self._order_is_terminal(order_id):
                self._snapshot_cache = None     # what was read before the confirmation is stale
                return True
            if attempt < polls and self.CANCEL_CONFIRM_POLL_S > 0:
                time.sleep(self.CANCEL_CONFIRM_POLL_S)
        return False

    def _say_cancel_refused(self, strategy: str, conid: int, order_id, reason: str, context: str) -> None:
        """The trader REFUSED to cancel a holding's stop: say so, and what waits on it (BUG-271).

        A close cancels the holding's own stop before it is sent, and asks
        again on every management pass - once a second - for as long as the
        trader refuses. Each pass used to write "protective cancellation
        remains pending", which named no close and read as a cancel that is
        slow. A refusal is now one ERROR naming the stop, the trader's reason
        and the close that has NOT been sent, said again every
        CLOSE_WAIT_REPEAT_S while it lasts (and once more when the reason
        changes). Report only: the cancel is still asked on every pass.
        """
        asked = (f"the trader REFUSED to cancel the holding's protective stop {order_id} ({context}): {reason}. "
                 'The cancel is asked again on every management pass')
        by_hand = (f'`mmr orders` shows whether stop {order_id} still works at the broker; if it does not, the '
                   'holding has neither a stop nor an exit until this is resolved by hand')
        closes = [close for close in self.intents.all(strategy=strategy, conid=conid, kind='CLOSE', active=True)
                  if not close['payload'].get('order_ids')]
        if closes:
            self._close_waits(closes[-1], f'stop-cancel-refused:{order_id}:{reason}', (
                f'{asked}; the CLOSE is waiting on that cancel and goes out as soon as it is made. {by_hand}'),
                log=logging.error, repeat_s=self.CLOSE_WAIT_REPEAT_S)
            return
        first = self._say_wait(('stop-cancel', strategy, int(conid)), f'refused:{order_id}:{reason}',
                               repeat_s=self.CLOSE_WAIT_REPEAT_S)
        if first is not None:
            logging.error('auto-executor: %s conId %s: %s%s; what it was for has not been done. %s',
                          strategy, conid, asked, '' if first else ' (still)', by_hand)

    def _cancel_protective(self, strategy: str, conid: int, order_id, context: str):
        try:
            if any(intent['payload'].get('attribution_unresolved')
                   for intent in self.intents.all(strategy=strategy, conid=conid,
                                                  kind='PROTECTIVE', active=True)):
                return False  # retain working protection until its fill ownership is proven
            if not order_id:
                return True
            if not self._cancel_order(order_id):
                pending = 'auto-executor: protective cancellation remains pending: %s (%s)'
                reason = self._volatile('_cancel_refused', dict).get(int(order_id))
                if reason is None:
                    logging.warning(pending, order_id, context)     # asked, and not confirmed yet
                else:
                    try:
                        self._say_cancel_refused(strategy, conid, order_id, reason, context)
                    except Exception:
                        logging.warning(pending, order_id, context)
                return False
            self._snapshot_cache = None  # a terminal-only probe can reveal a newer fill too
            for intent in self.intents.all(strategy=strategy, conid=conid, kind='PROTECTIVE', active=True):
                if int(order_id) in intent['payload'].get('order_ids', []):
                    if intent['payload'].get('attribution_unresolved'):
                        return False
                    self._reconcile_intent(intent)
                    if intent['status'] not in ('FILLED', 'CANCELLED'):
                        return False  # terminal probe did not checkpoint the fill
            self.state.set_protective(strategy, conid, None)
            return True
        except Exception:
            logging.exception('auto-executor: protective cancellation uncertain: %s', order_id)
            return False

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
