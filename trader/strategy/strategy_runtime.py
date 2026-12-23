from ib_async import Contract
from ib_async.ib import IB
from ib_async.ticker import Ticker
from reactivex.observer import AutoDetachObserver
from trader.common.exceptions import TraderConnectionException, TraderException
from trader.common.helpers import dateify
from trader.common.logging_helper import get_callstack, log_method, LogLevels, setup_logging, TRACE
from trader.data.market_data import normalize_ticker
from trader.data.store import DateRange

from trader.data.data_access import SecurityDefinition, TickStorage
from trader.data.universe import UniverseAccessor
from trader.listeners.ib_history_worker import IBHistoryWorker, IBConnectivityError, IBNoDataError
from trader.messaging.clientserver import (
    MessageBusClient,
    MultithreadedTopicPubSub,
    RPCClient,
    RPCServer,
    TopicPubSub
)
from trader.objects import Action, BarSize, WhatToShow
from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.data.signal_log import SignalLog
from trader.strategy.auto_executor import AutoExecutor, read_trader_identity
from trader.strategy.parameters import session_bar_ts
from trader.strategy.signal_handoff import build_signal_work
from trader.trading.strategy import Signal, Strategy, StrategyConfig, StrategyContext, StrategyState
from trader.trading.strategy import not_loaded_warning, refused_entry_warning
from collections.abc import Mapping
from typing import Any, cast, Dict, List, Optional

import asyncio
import backoff
import datetime as dt
import importlib
import importlib.util
import inspect
import hashlib
import json
import math
import os
import pandas as pd
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from functools import wraps
import trader.messaging.strategy_service_api as bus
import yaml


logging = setup_logging(module_name='strategy_runtime')


error_table = {
    'trader.common.exceptions.TraderException': TraderException,
    'trader.common.exceptions.TraderConnectionException': TraderConnectionException
}


# A strategy whose load fails for a reason that may clear (the 60s isolated
# init deadline on a loaded host, a transient DB lock while hashing) is
# retried on the next reconcile ticks, then parked with a clear ERROR until
# its YAML entry or source changes. Unbounded retries would spawn a child
# process every 30s forever for a genuinely broken strategy.
_MAX_LOAD_ATTEMPTS = 3


class StrategyEntriesRefused(ValueError):
    """``config_loader`` APPLIED the file and refused some of its entries
    (owner decision 22). An entry is refused when it cannot be offered to the
    loader at all - no ``bar_size``, ``module`` or ``class_name``, a
    ``pyramid_max_adds`` or ``trade_amount`` that is not a number. By the time
    this is raised every other entry has been applied wherever the refused
    ones stand, and the deployment that was loaded under a refused entry's
    name has been retired: it opens nothing, and keeps its exits.

    It is a ``ValueError`` so that a caller which knows nothing of it still
    treats the file as not accepted. ``refused`` is {name: reason} in file
    order; ``applied`` counts the entries that were offered to the loader;
    ``refused_entry_warnings`` is one line per refused entry, as the reload
    RPC answers them (it knows this exception by that attribute)."""

    def __init__(self, refused: Dict[str, str], applied: int):
        self.refused: Dict[str, str] = dict(refused)
        self.applied = int(applied)
        self.refused_entry_warnings: List[str] = [
            refused_entry_warning(name, reason) for name, reason in self.refused.items()]
        super().__init__('{} of {} strategy entries refused and retired, the rest applied: {}'.format(
            len(self.refused), len(self.refused) + self.applied,
            '; '.join('{} ({})'.format(name, reason) for name, reason in self.refused.items())))


# Same shape for the history backfill: an instrument whose backfill failed is
# retried by the reconcile loop, at most this many attempts in total (the
# startup attempt included), then left alone with a clear ERROR.
_MAX_BACKFILL_ATTEMPTS = 3

# Callback work (queued + in flight) one strategy's worker may hold: one bar
# per conId the strategy is subscribed to NOW, never fewer than the floor. The
# floor is the slack for a burst — ticks released together after a stalled
# feed can complete several bars of ONE instrument back to back. There is no
# ceiling: a bar that finds the queue full stops the strategy for good, so a
# strategy on more instruments than a ceiling allows ends in ERROR in the first
# minute in which they all trade. A queued item owns a copy of its price frame,
# which is no larger than the frame this process keeps for that instrument.
_MIN_CALLBACK_PENDING = 8

# Contract defaults for the isolated callback worker (STRATEGY_EXECUTION_CONTRACT
# "Identity and supported deployment"): 60s init, 5s per callback, 32 MiB per
# serialized frame, no per-process memory limit.
DEFAULT_CALLBACK_TIMEOUT_S = 5.0
DEFAULT_STARTUP_TIMEOUT_S = 60.0
DEFAULT_MAX_FRAME_BYTES = 32 * 1024 * 1024


def worker_limits(
    callback_timeout_s: float = DEFAULT_CALLBACK_TIMEOUT_S,
    startup_timeout_s: float = DEFAULT_STARTUP_TIMEOUT_S,
    max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
    memory_limit_bytes: int = 0,
) -> dict:
    """Validate the callback-worker budgets ONCE, at service start, and return
    the ``StrategyCallbackWorker`` keyword arguments they map to.

    These reach the runtime as ``strategy_callback_timeout_s`` /
    ``strategy_startup_timeout_s`` / ``strategy_max_frame_bytes`` /
    ``strategy_memory_limit_bytes`` constructor parameters (Container-resolved
    from ``trader.yaml`` or the upper-cased env var). Validating here rather
    than per strategy means a typo refuses to START the service with one clear
    message instead of failing every strategy load with the same one.
    ``memory_limit_bytes == 0`` means OFF (the only portable default); a
    positive value is Linux-only and refused elsewhere rather than ignored.
    """
    for name, value in (('strategy_callback_timeout_s', callback_timeout_s),
                        ('strategy_startup_timeout_s', startup_timeout_s)):
        if isinstance(value, bool) or not isinstance(value, (int, float)) \
                or not math.isfinite(value) or value <= 0:
            raise ValueError(f'{name} must be a positive finite number of seconds, got {value!r}')
    if isinstance(max_frame_bytes, bool) or not isinstance(max_frame_bytes, int) or max_frame_bytes < 1:
        raise ValueError(f'strategy_max_frame_bytes must be a positive integer, got {max_frame_bytes!r}')
    if isinstance(memory_limit_bytes, bool) or not isinstance(memory_limit_bytes, int) or memory_limit_bytes < 0:
        raise ValueError(f'strategy_memory_limit_bytes must be 0 (off) or a positive integer, got {memory_limit_bytes!r}')
    if memory_limit_bytes and sys.platform != 'linux':
        raise ValueError('strategy_memory_limit_bytes requires Linux RLIMIT_AS; set it to 0 on this platform')
    return {
        'callback_timeout_s': float(callback_timeout_s),
        'startup_timeout_s': float(startup_timeout_s),
        'max_frame_bytes': int(max_frame_bytes),
        'memory_limit_bytes': int(memory_limit_bytes) or None,
    }


def _serialized_deployment(method):
    @wraps(method)
    def serialized(self, *args, **kwargs):
        if not hasattr(self, '_config_lock'):
            self._config_lock = threading.RLock()
        with self._config_lock:
            return method(self, *args, **kwargs)
    return serialized


def gauntlet_enforced(raw: str) -> bool:
    """Is the 'no hash, no live' arm gate ENFORCING? ``MMR_GAUNTLET_ENFORCE``.

    ``raw`` is the variable's value, '' when it is unset. OFF for exactly two
    values, '' and '0'. ON for EVERY other value: '1', and just as much 'true',
    'yes', '1 ' with its trailing space, 'false', ' 0' and a lone space.

    Loose on purpose, and loose in the direction that opens nothing: a switch
    somebody SET must never be read as off by a spelling rule. Until 2026-12-14
    only the exact string '1' enforced, so ``MMR_GAUNTLET_ENFORCE=true`` armed
    a strategy that had no PASS (owner decision 15, 13c: "a misspelt gauntlet
    switch counts as ON"). Nothing is stripped and nothing is lower-cased
    before the comparison - there is no third spelling of off to remember, and
    ' 0' or 'false' is not one.

    The same shape as ``auto_executor.kill_switch_enabled`` (a pure function of
    the raw value, so a test can read it as a table) and the opposite rule to
    ``auto_executor.live_arm_enabled``: that switch PERMITS real-money opens,
    so only one spelling may switch it on; this one REFUSES arming, so only one
    spelling, and silence, may switch it off.
    """
    return raw not in ('', '0')


# The names an AUTO-EXECUTING strategy may not have (BUG-254). Working orders
# are grouped by owner (``TradeExecutioner._owner_class``): an order labelled
# blank, 'global', 'proposal' or 'manual' is the operator's, and so is one
# labelled 'operator' - the name of the group itself; every other label is a
# group of its own. An order makes room for itself by cancelling working exits
# of its OWN group and no others, and a strategy's orders carry the strategy's
# name as their label. A strategy with one of these names would therefore
# trade as the operator: its exit could cancel the operator's stop, and the
# operator's close could cancel its stop. Exact names only - the owner class is
# the label as written, so 'Global' or 'globals' is a group of its own.
# tests/test_reserved_strategy_name.py holds this set to the executioner's.
OPERATOR_OWNER_NAMES = frozenset({'global', 'proposal', 'manual', 'operator'})


def named_like_the_operator(name) -> bool:
    """Is ``name`` one of the operator's order-owner labels?

    Asked by the two doors through which a strategy is armed: the loader
    (``StrategyRuntime.load_strategy``, which loads such a strategy DISARMED)
    and ``mmr strategies deploy --auto-execute`` (which refuses). Only ARMING
    is refused: the shipped template has a no-op strategy named ``global``
    that places no orders, and it loads as it always did. A name that is not
    text is not one of them (and is refused elsewhere).
    """
    return isinstance(name, str) and name in OPERATOR_OWNER_NAMES


def operator_name_reason(name) -> str:
    """Why a strategy named ``name`` is not armed - one text for both doors."""
    return (
        f"the name {name!r} is one of the operator's order-owner labels "
        f"({', '.join(sorted(OPERATOR_OWNER_NAMES))}): the orders of a strategy with this name would be "
        f"grouped with the operator's own, so each could cancel the other's working stops. Such a "
        f"strategy can run only without auto_execute; give it another name to arm it")


# The auto-executor is long-only by construction (decide_signal has no
# short-open path); only 'long' is an honourable declaration. 'short'/'both'
# describe an executor that does not exist, so declaring them is a config
# error that disarms the strategy rather than silently mis-describing it.
_VALID_MANIFEST_DIRECTIONS = ('long', 'short', 'both')


def _validate_manifest(
    manifest: Optional[Dict],
    subscription_conids: set,
    auto_execute: bool,
) -> tuple:
    """Parse + validate an optional strategy manifest block.

    Returns ``(fields, disarm_reason)``. ``fields`` is a dict of the four
    context primitives (all ``None`` when the manifest is absent or invalid).
    ``disarm_reason`` is ``None`` when the manifest is absent or fully valid,
    otherwise a human-readable reason string; the caller then loads the
    strategy DISARMED (auto_execute stripped) and stores no manifest fields.

    Validation is deliberately strict — a malformed envelope must never
    silently default to "unchecked". Disarm when:
      * ``allowed_conids`` is not a list of ints (structural — unconditional);
      * ``auto_execute`` is set AND any allowed conId is not in the
        subscription set (you declared a tradeable instrument you don't watch);
      * ``direction`` is not one of long/short/both/null;
      * ``direction`` is short/both (the executor is long-only);
      * ``max_opening_orders_per_day`` / ``_per_hour`` is not a positive int
        or null.
    """
    fields = {
        'manifest_allowed_conids': None,
        'manifest_direction': None,
        'manifest_max_opens_per_day': None,
        'manifest_max_opens_per_hour': None,
    }
    if manifest is None:
        return fields, None
    if not isinstance(manifest, dict):
        return fields, f'manifest must be a mapping, got {type(manifest).__name__}'

    allowed = manifest.get('allowed_conids', None)
    if allowed is not None:
        # bool is a subclass of int — reject it explicitly so `true` can't
        # masquerade as a conId.
        if (isinstance(allowed, bool) or not isinstance(allowed, list)
                or not all(isinstance(c, int) and not isinstance(c, bool)
                           for c in allowed)):
            return fields, f'allowed_conids must be a list of ints or null, got {allowed!r}'
        allowed_ints = [int(c) for c in allowed]
        if auto_execute:
            missing = [c for c in allowed_ints if c not in subscription_conids]
            if missing:
                return fields, (
                    f'allowed_conids {missing} are not in the subscription set '
                    f'{sorted(subscription_conids)} — a tradeable conId must also '
                    f'be subscribed')
        fields['manifest_allowed_conids'] = allowed_ints

    direction = manifest.get('direction', None)
    if direction is not None:
        if direction not in _VALID_MANIFEST_DIRECTIONS:
            return fields, (
                f"direction must be one of 'long'/'short'/'both'/null, got {direction!r}")
        if direction in ('short', 'both'):
            return fields, (
                f"direction={direction!r} but the auto-executor is long-only — "
                f"refusing to arm a strategy that declares a short/both envelope")
        fields['manifest_direction'] = direction

    for key, field_name in (('max_opening_orders_per_day', 'manifest_max_opens_per_day'),
                            ('max_opening_orders_per_hour', 'manifest_max_opens_per_hour')):
        value = manifest.get(key, None)
        if value is not None:
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                return fields, f'{key} must be a positive int or null, got {value!r}'
            fields[field_name] = int(value)

    return fields, None


def _whattoshow_for_contract(contract: Contract) -> WhatToShow:
    """Pick the right IB whatToShow for an instrument's secType.

    For OHLCV history:
      * STK / FUT / IND / OPT  -> TRADES (real prints, larger IB chunk caps,
        not throttled the way MIDPOINT is, and matches what humans see on
        a chart).
      * CASH (FX spot)         -> MIDPOINT (FX has no consolidated tape,
        so trade prints don't exist; MIDPOINT is the only sensible bar).
      * anything else / unset  -> TRADES (safe default; IB will surface a
        162 "no data" if it's the wrong choice and the caller can retry).

    Override at the call site only if the strategy genuinely needs
    quote-mid history (e.g. spread modeling).
    """
    sec_type = (contract.secType or '').upper()
    if sec_type == 'CASH':
        return WhatToShow.MIDPOINT
    return WhatToShow.TRADES


def _session_bar_ts(last_bar, params: Optional[dict],
                    default_tz: str = 'America/New_York'):
    """Convert a live (UTC) bar timestamp to the strategy's SESSION timezone
    for time-of-day comparisons (``close_by_time``).

    Live frames are UTC — without this conversion a 15:45 ET flatten fires at
    15:45 UTC = 11:45 ET, 4h15m early (happened live 2026-07-20 on the
    first-ever live time-exit). SESSION_TZ param wins (the ASX strategies set
    Australia/Sydney); default matches US history storage. Any failure falls
    back to the raw bar (the old behavior) rather than blocking exits.

    The conversion itself is ``parameters.session_bar_ts``, shared with the
    backtester. This docstring used to say the backtester did not need it
    because its frames were "session-tz-aware (US history ET-keyed, ASX
    Sydney-keyed)"; they are not — stored history is ET-indexed for every
    venue — so an ASX ``close_by_time`` was validated against New York wall
    time and deployed against Sydney's (audit 2026-11-14, B4.2).
    """
    return session_bar_ts(last_bar, params, default_tz=default_tz, naive_is_utc=True)


def _count_recent(index, now_utc: pd.Timestamp, seconds: int) -> int:
    """Rows of a DatetimeIndex within the trailing window. Naive indexes are
    treated as UTC (matching ``_strategy_frame``'s convention)."""
    if index is None or len(index) == 0:
        return 0
    try:
        cutoff = now_utc - pd.Timedelta(seconds=seconds)
        if getattr(index, 'tz', None) is None:
            cutoff = cutoff.tz_localize(None)
        return int((index >= cutoff).sum())
    except Exception:
        return 0


def _age_seconds(ts, now_utc: pd.Timestamp) -> Optional[int]:
    """Whole seconds between a bar timestamp and now (naive ts = UTC)."""
    try:
        t = pd.Timestamp(ts)
        t = t.tz_localize('UTC') if t.tz is None else t.tz_convert('UTC')
        return int((now_utc - t).total_seconds())
    except Exception:
        return None


def _last_trade_age(ticks, now_utc: pd.Timestamp) -> Optional[int]:
    """Seconds since this instrument was last seen to actually TRADE.

    ``bar_age_s`` cannot answer this, and reading it as if it could is the
    trap this exists to close. ``normalize_ticker`` falls back to the bid/ask
    MIDPOINT when there is no trade price, so a quote-only tick still carries a
    non-NaN close, still forms a bar in ``resample_ticks_to_bars`` (which drops
    only NaN-close bars), and still gets dispatched — resetting ``bar_age_s``
    to seconds. Observed 2026-07-26: WDS sat at 218,093s (correct — Friday's
    ASX close) until three out-of-hours quote ticks at 11:45 on a SUNDAY dropped
    it to 263s. Nothing had traded; the ASX was shut.

    The only field that distinguishes a trade is the cumulative day volume
    counter, so this reports the age of the last tick where it INCREASED. A
    decrease is the day-boundary reset, not a trade, and is ignored — the next
    increase after it counts. ``None`` means no trade is visible in the retained
    tick stream, which is the honest answer for a market that is closed.

    Why it matters beyond tidiness: a feed delivering quotes but no trades
    during a session is a real partial-outage mode, and ``bar_age_s`` reads
    perfectly healthy throughout it.
    """
    try:
        volume = ticks['volume']
    except Exception:
        return None
    try:
        if volume is None or len(volume) < 2:
            return None
        traded = volume.diff() > 0          # NaN diffs compare False
        if not bool(traded.any()):
            return None
        return _age_seconds(volume.index[traded][-1], now_utc)
    except Exception:
        return None


def build_runtime_status(
    now_utc: pd.Timestamp,
    strategies,
    streams: Dict[int, pd.DataFrame],
    last_dispatched_bar: Dict[tuple, pd.Timestamp],
    auto_exec_open: int,
    oos_bars: Optional[Dict[int, int]] = None,
    last_trade_ts: Optional[Dict[int, Any]] = None,
) -> dict:
    """Pure snapshot of pipeline health: strategy states, tick flow per conId,
    freshest dispatched-bar age per conId, last-trade age per conId, and open
    auto-exec positions.

    ``last_trade_ts`` is the per-conId scalar the ingest path maintains (the
    timestamp of the last tick where cumulative volume ROSE). When supplied it
    is THE source of ``trade_age_s``; the raw tick stream is only consulted
    when it is None (legacy callers). The runtime always supplies it, because
    ``streams`` is capped at 2,048 ticks once a bar buffer exists and a
    quote-heavy instrument can roll its last trade out of that window in
    minutes — which would read as "no trade seen" mid-session, the exact
    escalation condition the field exists to report.

    Consumed two ways: formatted by ``format_pulse`` into the periodic log
    line, and returned raw by the ``runtime_status`` RPC for `mmr verify` /
    healthchecks. Pure function of its inputs so tests can drive it with
    fabricated state.

    THE TWO AGE FIELDS MEASURE DIFFERENT THINGS — read them together:

    ``bar_age_s`` is the age of the last bar DISPATCHED to a strategy. It
    answers "is the dispatch pipeline moving", and a quote-only tick is enough
    to move it (see ``_last_trade_age``), so it is NOT a data-freshness metric.

    ``trade_age_s`` is the age of the last tick where cumulative volume rose,
    i.e. when the instrument last actually traded. Absent for a conId means no
    trade has been observed since the feed was subscribed — normal out of
    session, an ESCALATION during one.
    """
    states = {}
    running = 0
    for s in strategies:
        state = getattr(s, 'state', None)
        if state == StrategyState.RUNNING:
            running += 1
        ctx = getattr(s, '_context', None)
        states[getattr(s, 'name', None) or '?'] = {
            'state': getattr(state, 'value', None),
            'state_name': getattr(state, 'name', str(state)),
            'auto_execute': bool(getattr(ctx, 'auto_execute', False)) if ctx else False,
        }

    ticks_60s = {int(conid): _count_recent(getattr(df, 'index', None), now_utc, 60)
                 for conid, df in streams.items()}

    trade_age_s: Dict[int, int] = {}
    if last_trade_ts is not None:
        for conid, ts in last_trade_ts.items():
            age = _age_seconds(ts, now_utc)
            if age is not None:
                trade_age_s[int(conid)] = age
    else:
        for conid, df in streams.items():
            age = _last_trade_age(df, now_utc)
            if age is not None:
                trade_age_s[int(conid)] = age

    bar_age_s: Dict[int, int] = {}
    for key, ts in last_dispatched_bar.items():
        try:
            conid = int(key[0])
        except (TypeError, ValueError, IndexError):
            continue
        age = _age_seconds(ts, now_utc)
        if age is None:
            continue
        if conid not in bar_age_s or age < bar_age_s[conid]:
            bar_age_s[conid] = age

    return {
        'ts': str(now_utc),
        'strategies': states,
        'strategies_running': running,
        'strategies_total': len(states),
        'ticks_60s': ticks_60s,
        'bar_age_s': bar_age_s,
        'trade_age_s': trade_age_s,
        'oos_bars': {int(k): int(v) for k, v in (oos_bars or {}).items() if v},
        'auto_exec_open': int(auto_exec_open),
    }


#: How long an instrument nobody here follows may be silent before the pulse line leaves it out.
QUIET_AFTER_S = 900


def quiet_and_unfollowed(streams: Dict[int, pd.DataFrame], followed, now_utc: pd.Timestamp) -> list:
    """The instruments the pulse line leaves out: no strategy and no managed holding follows them, and
    their last tick is 15 minutes old. Every quote somebody asks for passes through the broadcast, so
    after a morning of quotes forty options stood in ``ticks_60s`` with a zero, and a zero there is
    the sign of a dead feed (2026-12-23). None is left out while NOTHING ticks: that IS the sign."""
    ages = {conid: _age_seconds(df.index[-1], now_utc) if len(df) else None for conid, df in list(streams.items())}
    if not any(age is not None and age <= QUIET_AFTER_S for age in ages.values()):
        return []
    return sorted(int(conid) for conid, age in ages.items() if conid not in followed and (age is None or age > QUIET_AFTER_S))


def format_pulse(status: dict) -> str:
    """One greppable INFO line per interval. ``ticks_60s=0`` for a subscribed
    conId during market hours is the escalate condition — a dead feed shows
    up as this line going to zero, not as an absence of errors.

    ``trade_age_s`` is printed next to ``bar_age_s`` deliberately: the pair is
    only readable together. A small ``bar_age_s`` beside a large or missing
    ``trade_age_s`` means bars are being manufactured from quotes, not trades —
    which looks identical to health if you read ``bar_age_s`` alone."""
    left_out = set(status.get('quiet_unfollowed') or ())
    ticks = ','.join(f'{k}:{v}' for k, v in sorted(status.get('ticks_60s', {}).items()) if k not in left_out)
    ages = ','.join(f'{k}:{v}' for k, v in sorted(status.get('bar_age_s', {}).items()))
    trades = ','.join(f'{k}:{v}' for k, v in sorted(status.get('trade_age_s', {}).items()))
    oos = ','.join(f'{k}:{v}' for k, v in sorted(status.get('oos_bars', {}).items()))
    # Entries of strategy_runtime.yaml the runtime refused (retired until the
    # file changes). Only when there are any: a healthy line is unchanged.
    refused = status.get('refused_entries') or {}
    return (
        'pulse strategies={running}/{total} ticks_60s=[{ticks}] '
        'bar_age_s=[{ages}] trade_age_s=[{trades}] oos_bars=[{oos}] '
        'auto_exec_open={open}'.format(
            running=status.get('strategies_running', 0),
            total=status.get('strategies_total', 0),
            ticks=ticks,
            ages=ages,
            trades=trades,
            oos=oos,
            open=status.get('auto_exec_open', 0),
        )
    ) + (' refused=[{}]'.format(','.join(sorted(str(name) for name in refused))) if refused else ''
         ) + _executor_account_pulse(status) + _danger_signs_pulse(status)


#: A queued item this old was waiting at the last pulse too. A pass of the
#: executor's thread takes seconds, so a younger age is ordinary and not said.
EXECUTOR_QUEUE_AGE_SAID_S = 30


def danger_signs(status: dict) -> Dict[str, Any]:
    """What ``runtime_status()`` counts that is not zero on a stack in trouble,
    by the word the pulse says it with. Empty for a healthy service, and for an
    older one that states none of it. `mmr verify` reads the same dict.

    They were computed at every call and printed nowhere: a holding with no
    broker-side stop, or an executor thread stuck on one item, left the pulse
    as it is on a good day (2026-12-22)."""
    signs: Dict[str, Any] = {}
    execution = status.get('execution') or {}
    # Frozen: the holdings are another account's and the counts are not
    # refreshed. `executor=frozen` is the word for that state.
    if (status.get('executor_account') or {}).get('state') != 'frozen':
        for word, key in (('unprotected', 'unprotected_positions'), ('unknown_intents', 'unknown_intents'),
                          ('emergency_exits', 'emergency_exit_intents'),
                          ('stops_not_reported', 'stops_not_reported_by_broker')):
            if execution.get(key):
                signs[word] = execution[key]
    age = int(execution.get('queue_oldest_seconds') or 0)
    if age >= EXECUTOR_QUEUE_AGE_SAID_S:
        signs['exec_queue_age'] = age
    failed = (status.get('history_backfill') or {}).get('failed') or []
    gave_up = sorted({row['conid'] for row in failed if row.get('gave_up')})
    if gave_up:
        signs['backfill_failed'] = gave_up
    if status.get('signal_audit_overflow'):
        signs['audit_overflow'] = status['signal_audit_overflow']
    return signs


def _danger_signs_pulse(status: dict) -> str:
    words = []
    for word, value in danger_signs(status).items():
        if word == 'exec_queue_age':
            value = f'{value}s'
        elif isinstance(value, list):
            value = '[{}]'.format(','.join(str(item) for item in value))
        words.append(f' {word}={value}')
    return ''.join(words)


def _executor_account_pulse(status: dict) -> str:
    """`` executor=frozen:<account>`` while the executor's holdings belong to
    another account than the trader's (owner decision 2); nothing otherwise."""
    block = status.get('executor_account')
    if not isinstance(block, dict) or block.get('state') != 'frozen':
        return ''
    return f" executor=frozen:{block.get('marker')}"


def _error_words(error: BaseException, otherwise: str = 'the error carried no message') -> str:
    """``Type: text`` for an error, and ``Type: <otherwise>`` for one with no text.

    A connection error is often raised bare. Written as ``'{}: {}'.format(name,
    ex or 'IB not connected')`` the fallback was never used - an exception is
    true whatever it holds - and the history backfill's ERROR ended in
    ``ConnectionError:`` and nothing (seen 2026-12-21, a minute after a socket
    drop)."""
    text = str(error).strip()
    return '{}: {}'.format(type(error).__name__, text or otherwise)


class StrategyRuntime():
    def __init__(
        self,
        ib_server_address: str,
        ib_server_port: int,
        strategy_runtime_ib_client_id: int,
        duckdb_path: str,
        universe_library: str,
        zmq_pubsub_server_address: str,
        zmq_pubsub_server_port: int,
        zmq_rpc_server_address: str,
        zmq_rpc_server_port: int,
        zmq_strategy_rpc_server_address: str,
        zmq_strategy_rpc_server_port: int,
        zmq_messagebus_server_address: str,
        zmq_messagebus_server_port: int,
        strategies_directory: str,
        strategy_config_file: str,
        history_duckdb_path: str = '',
        paper_trading: bool = False,
        simulation: bool = False,
        trading_mode: str = 'paper',
        strategy_isolate_callbacks: bool = True,
        strategy_callback_timeout_s: float = DEFAULT_CALLBACK_TIMEOUT_S,
        strategy_startup_timeout_s: float = DEFAULT_STARTUP_TIMEOUT_S,
        strategy_max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
        strategy_memory_limit_bytes: int = 0,
    ):
        # Callback-worker budgets (trader.yaml / STRATEGY_* env). Validated
        # here so a bad value refuses to start the service, not every strategy.
        self._worker_limits = worker_limits(
            callback_timeout_s=strategy_callback_timeout_s,
            startup_timeout_s=strategy_startup_timeout_s,
            max_frame_bytes=strategy_max_frame_bytes,
            memory_limit_bytes=strategy_memory_limit_bytes,
        )
        self.ib_server_address = ib_server_address
        self.ib_server_port = ib_server_port
        self.strategy_runtime_ib_client_id: int = strategy_runtime_ib_client_id
        self.duckdb_path = duckdb_path
        self.history_duckdb_path = history_duckdb_path or duckdb_path
        self.universe_library = universe_library
        self.simulation: bool = simulation
        self.paper_trading = paper_trading
        # trading_mode comes from trader.yaml (the same key the trader service
        # uses); paper_trading above predates it and is not Container-resolved.
        self.trading_mode = trading_mode
        self.zmq_pubsub_server_address = zmq_pubsub_server_address
        self.zmq_pubsub_server_port = zmq_pubsub_server_port
        self.zmq_rpc_server_address = zmq_rpc_server_address
        self.zmq_rpc_server_port = zmq_rpc_server_port
        self.zmq_strategy_rpc_server_address = zmq_strategy_rpc_server_address
        self.zmq_strategy_rpc_server_port = zmq_strategy_rpc_server_port
        self.zmq_messagebus_server_address = zmq_messagebus_server_address
        self.zmq_messagebus_server_port = zmq_messagebus_server_port

        self.strategies_directory = strategies_directory
        self.strategy_config_file = strategy_config_file
        self.startup_time: dt.datetime = dt.datetime.now()
        self.last_connect_time: dt.datetime

        self.zmq_strategy_rpc_server: RPCServer[bus.StrategyServiceApi]
        self.zmq_messagebus_client: MessageBusClient

        # todo: this is wrong as we'll have a whole bunch of different tickdata libraries for
        # different bartypes etc.
        self.storage: TickStorage

        self.universe_accessor: UniverseAccessor

        self.strategies: Dict[int, List[Strategy]] = {}
        # conIds we have asked trader_service to publish. Deliberately NOT
        # derived from `strategies` above: that is our routing table and
        # outlives everything, while this mirrors state inside ANOTHER process
        # and must be discarded when that process restarts.
        self._published_conids: set[int] = set()
        self._trader_boot_id: Optional[str] = None
        self.strategy_implementations: List[Strategy] = []
        self.streams: Dict[int, pd.DataFrame] = {}
        # Historical OHLCV bars per (conId, bar_size), loaded from the DB on
        # subscribe. These PRIME the live frame so bar-based strategies have
        # warmup + today's opening bars — the live tick stream alone only holds
        # ticks since subscription.
        self._hist_bars: Dict[tuple, pd.DataFrame] = {}
        # Last completed bar timestamp dispatched per (conId, strategy name), so
        # a strategy sees each bar once (not on every tick).
        self._last_dispatched_bar: Dict[tuple, pd.Timestamp] = {}
        # Bars refused by the session gate, per conId, plus a once-per-day log
        # guard. Exposed in the pulse so a wrong venue mapping shows up as a
        # rising count rather than as a strategy that quietly stopped trading.
        self._oos_bars: Dict[int, int] = {}
        self._oos_logged: set = set()
        # Last refused bar_ts per conId, so the counter counts DISTINCT bars.
        # The gate runs per tick, and a refused bar sits at the frame tail until
        # the next in-session bar completes — so without this, every arriving
        # tick re-counted the same bar (WDS read oos_bars=230 pre-open for ~a
        # dozen actual bars). Refused bars arrive monotonically (always the
        # frame tail), so remembering only the LAST one per conId is exact
        # distinct-counting with O(conIds) memory — a seen-set would grow by
        # one entry per out-of-session minute for the life of the process.
        self._oos_last: Dict[int, Any] = {}
        # Keep at most this many days of raw ticks per conid (bounds compute).
        self._tick_retention_days: int = 2
        self._deployment_lock = threading.RLock()
        self._config_lock = threading.RLock()
        self._deployment_generations: Dict[str, str] = {}
        self._runtime_retired = False
        self._retired_strategies: List[Strategy] = []
        self._contracts: Dict[int, Contract] = {}
        self._live_bar_buffers: Dict[tuple, Any] = {}
        self._frame_cache: Dict[tuple, Any] = {}
        # Production default: strategy code runs in spawned child processes.
        # ``strategy_isolate_callbacks: false`` is a debugging aid only.
        self._isolate_callbacks = bool(strategy_isolate_callbacks)
        self._callback_workers: Dict[str, Any] = {}
        # Last tick where cumulative day volume ROSE, per conId, plus the last
        # cumulative volume seen. Feeds ``trade_age_s`` independently of the
        # capped raw tick stream (see ``_note_trade``).
        self._last_trade_ts: Dict[int, Any] = {}
        self._last_cum_volume: Dict[int, float] = {}
        # Days of history each (conId, bar_size) frame was last primed with, and
        # strategies whose load is in progress (their declared lookback counts
        # before they are subscribed). See ``_declared_lookback_days``.
        self._hist_primed_days: Dict[tuple, int] = {}
        self._loading_strategies: Dict[str, Strategy] = {}
        # Bounded retry of failed strategy loads (see ``_note_load_failure``).
        self._load_failures: Dict[str, dict] = {}
        # Strategies whose DISABLE could not be saved and has not been saved
        # since: the instruction is in force in this process, decides what a
        # reload restores, and is written again by every reconcile pass until
        # it lands (see ``_retry_pending_disables``). In memory only: a restart
        # of the service forgets it.
        self._pending_disables: set[str] = set()
        # History backfill per (conId, bar_size). ``_backfill_pending``: the
        # first attempt has not finished. ``_backfill_failures``: an attempt
        # failed and the reconcile loop owns the bounded retry. ``_backfill_done``:
        # primed in this process. See ``get_historical_data`` and
        # ``_backfill_due`` (the dispatch hold).
        self._backfill_pending: set = set()
        self._backfill_failures: Dict[tuple, dict] = {}
        self._backfill_done: set = set()
        # ``_backfill_days``: the window (days) each instrument was last primed
        # with. ``_backfill_serving``: a backfill pass will run for whatever is
        # planned (set by ``_run_services``), so the reconcile pass may plan —
        # and hold — the instruments of a strategy loaded after startup.
        # ``_backfill_startup_done``: the startup pass has ended; later passes
        # are scheduled as background tasks.
        self._backfill_days: Dict[tuple, int] = {}
        self._backfill_serving = False
        self._backfill_startup_done = False
        # (conId, strategy name) -> (bar timestamp, close) of the bar last
        # dispatched, so a signal's audit row carries the price it acted on.
        self._dispatched_closes: Dict[tuple, tuple] = {}
        # Set for real in ``_run_services`` BEFORE the config load and the
        # history backfill: a reload RPC can arrive while the backfill is
        # still running, and ``_reconcile_sync`` reads it.
        self._config_mtime: float = 0.0
        self._history_pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix='strategy-history')
        self._history_jobs: Dict[tuple, Any] = {}
        self._history_retry_at: Dict[tuple, float] = {}
        self._history_versions: Dict[tuple, int] = {}
        self._managed_contexts: Dict[tuple, Strategy] = {}

        self.historical_data_client: IBHistoryWorker

    def create_strategy_exception(self, exception_type: type, message: str, inner: Optional[Exception]):
        # todo use reflection here to automatically populate trader runtime vars that we care about
        # given a particular exception type
        data = self.storage if hasattr(self, 'data') else None
        last_connect_time = self.last_connect_time if hasattr(self, 'last_connect_time') else dt.datetime.min

        exception = exception_type(
            message,
            data is not None,
            False,
            self.startup_time,
            last_connect_time,
            inner,
            get_callstack(10)
        )
        logging.exception(exception)
        return exception

    @backoff.on_exception(backoff.expo, ConnectionRefusedError, max_tries=10, max_time=120)
    def connect(self):
        """Synchronous setup: wire up dependencies that don't need the loop.

        Anything that binds ZMQ sockets or creates asyncio tasks is deferred
        to ``run()``, which is async. Calling ``asyncio.run(coro)`` from this
        method used to spin up a throwaway loop and orphan the server task —
        the socket was bound, no task ever ran, requests silently piled up.
        """
        # avoids circular import
        from trader.messaging.trader_service_api import TraderServiceApi
        try:
            self.storage = TickStorage(self.history_duckdb_path)
            self.universe_accessor = UniverseAccessor(self.duckdb_path, self.universe_library)
            self.event_store = EventStore(self.duckdb_path)
            self._log_signal(None)
            self.auto_executor = self._build_auto_executor()
            self.trader_client = RPCClient[TraderServiceApi](
                zmq_server_address=self.zmq_rpc_server_address,
                zmq_server_port=self.zmq_rpc_server_port,
                error_table=error_table
            )
            self.last_connect_time = dt.datetime.now()

            self.zmq_strategy_rpc_server = RPCServer[bus.StrategyServiceApi](
                instance=bus.StrategyServiceApi(self),
                zmq_rpc_server_address=self.zmq_strategy_rpc_server_address,
                zmq_rpc_server_port=self.zmq_strategy_rpc_server_port,
            )

            self.zmq_messagebus_client = MessageBusClient(
                zmq_address=self.zmq_messagebus_server_address,
                zmq_port=self.zmq_messagebus_server_port,
            )

        except Exception as ex:
            raise self.create_strategy_exception(
                TraderConnectionException,
                message='strategy_runtime.connect() exception', inner=ex
            )

    def _build_auto_executor(self) -> AutoExecutor:
        """The executor this service trades through (composition, no I/O beyond
        opening its state in the trading database).

        G6: bridges auto_execute strategy signals to orders via the proposal
        pipeline. Runs on its own worker thread; submitting work never blocks
        the tick feed.

        Two arguments decide what it may open. ``paper_trading`` is True for
        exactly the mode ``'paper'``: a live executor refuses every open until
        ``MMR_AUTO_EXECUTE_LIVE=1``, so any other spelling of the mode lands on
        the side that needs the second arm. ``authority_check`` is this
        runtime's own ``_opening_authorized``: a queued BUY is executed only
        under the deployment generation that is current when the executor
        reaches it.

        ``trader_identity`` is the production reader, named here so that what
        this service builds is seen to ask the trader: paper rules apply to
        an open only when trader_service states mode paper on a paper account
        as well (owner decision 14a). It is read on the executor's worker
        thread through the executor's own SDK, never through this runtime's
        RPC client.
        """
        return AutoExecutor(
            duckdb_path=self.duckdb_path,
            paper_trading=(self.trading_mode == 'paper'),
            event_store=self.event_store,
            authority_check=self._opening_authorized,
            trader_identity=read_trader_identity,
        )

    #: How long the save of an operator's DISABLE may wait for a database file
    #: another process holds (seconds). trader_service forwards
    #: ``disable_strategy`` with a 20-second limit and stopping the strategy's
    #: worker can take 3 of them, so the save gives up inside the rest and the
    #: call answers what is true - disabled in this process, not saved yet -
    #: instead of being answered for by the limit. What is not saved by then is
    #: written again by every reconcile pass (``_retry_pending_disables``).
    DISABLE_SAVE_BUDGET_S = 15.0

    @log_method
    def _persist_enabled(self, name: str, enabled: bool, single_attempt: bool = False) -> None:
        """Persist a strategy's enabled/disabled state so it survives a restart
        (otherwise a runtime disable is silently undone when the config reloads).

        RAISES when the write fails. What an instruction that was not saved
        means is the caller's to say: an enable that is lost is undone by a
        restart (the closed direction, a warning); a disable that is lost is a
        strategy that trades again after one, and must not be answered as done.
        This swallowed every failure at WARNING until 2026-12-11.

        ``single_attempt`` is for the reconcile pass, which writes once more a
        disable that could not be saved (``_retry_pending_disables``): the
        database is opened ONCE and nothing is waited for. The ordinary write
        goes through ``execute_atomic``, which waits out another process's hold
        on the file for 55-110 s before it raises. That is right for an
        ENABLE, which nothing writes again, and it is the usual reason the
        first write failed; in the pass that re-subscribes feeds it would be
        that long a wait per strategy, on every pass. So the one attempt takes
        the store's per-file lock only if it is free (another thread of this
        service may be inside that very wait), opens the file once, and writes
        in one transaction as the store itself does.

        The ordinary write of a DISABLE waits ``DISABLE_SAVE_BUDGET_S`` for a
        file another process holds, and no longer
        (``execute_atomic(..., max_wait_s=...)``). The operator is waiting for
        the answer, trader_service forwards the request with a 20-second
        limit, and a disable that was answered by that limit read 'timed out;
        outcome UNKNOWN' at the prompt for a strategy that had been stopped at
        once, while the store's wait went on for another minute. Inside the
        bound the write is the store's own, with its retries; past it the
        failure is raised (``DatabaseBusyError``) and the reconcile pass owns
        the write from there. An enable keeps the store's whole wait: nothing
        writes a lost enable again, so that wait is all that can land it.

        Not bounded, for a disable either: the store's per-file lock, which
        another thread of this service holds for the length of its own store
        call - its own 55-110 s when the file is held and it got there first.
        The time spent behind it counts against the bound, so such a disable
        makes one open when it gets the lock; the answer is the true one, but
        it can be later than the limit trader_service gives it.
        """
        from trader.data.duckdb_store import DuckDBConnection
        db = DuckDBConnection.get_instance(self.duckdb_path)

        def _w(conn):
            conn.execute(
                "CREATE TABLE IF NOT EXISTS strategy_state "
                "(name VARCHAR PRIMARY KEY, enabled BOOLEAN, updated_at TIMESTAMP)")
            conn.execute("DELETE FROM strategy_state WHERE name = ?", [name])
            conn.execute(
                "INSERT INTO strategy_state (name, enabled, updated_at) VALUES (?, ?, ?)",
                [name, bool(enabled), dt.datetime.now()])

        if not single_attempt:
            if enabled:
                db.execute_atomic(_w)
            else:
                db.execute_atomic(_w, max_wait_s=self.DISABLE_SAVE_BUDGET_S)
            return
        import duckdb
        if not db._lock.acquire(blocking=False):
            raise RuntimeError('the database is in use by another thread of this service')
        try:
            conn = duckdb.connect(db.db_path)
            try:
                conn.execute('BEGIN TRANSACTION')
                _w(conn)
                conn.execute('COMMIT')
            except BaseException:
                conn.execute('ROLLBACK')
                raise
            finally:
                conn.close()
        finally:
            db._lock.release()

    def _load_enabled(self, name: str):
        """Return the persisted enabled state for *name* (True/False), or None if
        it was never explicitly enabled/disabled."""
        try:
            from trader.data.duckdb_store import DuckDBConnection
            db = DuckDBConnection.get_instance(self.duckdb_path)

            def _r(conn):
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS strategy_state "
                    "(name VARCHAR PRIMARY KEY, enabled BOOLEAN, updated_at TIMESTAMP)")
                row = conn.execute(
                    "SELECT enabled FROM strategy_state WHERE name = ?", [name]).fetchone()
                return row[0] if row else None
            return db.execute_atomic(_r)
        except Exception as ex:
            logging.warning('could not read enabled-state for %s: %s', name, ex)
            return None

    def _retry_pending_disables(self) -> None:
        """Write, once more, every disable that could not be saved.

        The last step of every reconcile pass (the 30 s tick, and the pass a
        reload runs). A disable whose state write failed is in force in this
        process and is what a reload restores, but the store still says what it
        said before it, and a restart of the service would believe the store.
        So the write is made again until it lands; one WARNING says when it has.

        One attempt per strategy per pass, and nothing is waited for
        (``_persist_enabled(..., single_attempt=True)``): the pass that calls
        this is the one that re-subscribes feeds and restores the exit feeds of
        managed holdings, and the usual reason a write fails - another process
        holding the database - is one the ordinary write waits 55-110 s for.
        For the same reason it does not wait for an enable, a disable or a load
        that another thread is in the middle of: that instruction is later than
        the one remembered here, and the next pass looks again.

        The last instruction wins. ``enable_strategy`` drops the name, so does a
        disable that is saved, and the write here is made under the lock both
        hold. An ENABLE that could not be saved is never written again: it
        would come back RUNNING after a restart, which is more than a restart
        gives it today.

        Never raises.
        """
        pending = getattr(self, '_pending_disables', None)
        if not pending:
            return
        if not hasattr(self, '_config_lock'):
            self._config_lock = threading.RLock()
        if not self._config_lock.acquire(blocking=False):
            return
        try:
            for name in sorted(pending):
                try:
                    self._persist_enabled(name, False, single_attempt=True)
                except Exception as ex:
                    logging.debug('the disable of %s is still not saved (%s: %s); the next reconcile pass '
                                  'tries again', name, type(ex).__name__, ex)
                    continue
                pending.discard(name)
                logging.warning('the disable of %s, which could not be saved when it was asked for, is saved '
                                'now: it holds across a restart of the service', name)
        finally:
            self._config_lock.release()

    def _deployment_state(self) -> None:
        # Also supports runtimes constructed without the network setup.
        if not hasattr(self, '_deployment_lock'):
            self._deployment_lock = threading.RLock()
            self._deployment_generations = {}
            self._retired_strategies = []

    def _opening_authorized(self, name: str, generation: str) -> bool:
        self._deployment_state()
        with self._deployment_lock:
            if getattr(self, '_runtime_retired', False):
                return False
            strategy = self.get_strategy(name)
            return bool(generation and self._deployment_generations.get(name) == generation
                        and strategy is not None and strategy.state == StrategyState.RUNNING
                        and strategy.ctx.auto_execute)

    def _revoke_opening(self, strategy: Strategy) -> None:
        self._deployment_state()
        with self._deployment_lock:
            generation = getattr(strategy._context, 'deployment_generation', '')
            if self._deployment_generations.get(strategy.name) == generation:
                self._deployment_generations.pop(strategy.name, None)

    def _grant_generation(self, strategy: Strategy) -> None:
        self._deployment_state()
        with self._deployment_lock:
            generation = uuid.uuid4().hex
            strategy.ctx.deployment_generation = generation
            self._deployment_generations[strategy.ctx.name] = generation

    def _retire_strategy(self, strategy: Strategy) -> None:
        """Revoke openings immediately; retain its exit policy until flat."""
        self._revoke_opening(strategy)
        self._stop_callback_worker(strategy)
        strategy.ctx.auto_execute = False
        strategy.disable()
        self._retired_strategies.append(strategy)
        self.strategy_implementations.remove(strategy)
        for subscribers in self.strategies.values():
            if strategy in subscribers:
                subscribers.remove(strategy)

    @_serialized_deployment
    def enable_strategy(self, name: str, paper_only: bool = False) -> StrategyState:
        """Enable a strategy.

        ``paper_only`` is a load-time safety gate (see ``load_strategy``); it's
        ignored here. The param is retained for wire compatibility but has no
        effect — routing is determined by the trader_service's account, not
        per-strategy flags.
        """
        for implementation in self.strategy_implementations:
            if name == implementation.name:
                # Owner decision 49: a deployment whose entry asked to be armed
                # and that was loaded DISARMED for want of a gauntlet PASS is
                # examined again here. The loader asks the gate first; only on
                # a yes does it replace the deployment (armed, a new
                # generation). On a no nothing is retired, and what is enabled
                # below is the same disarmed deployment, as before.
                requested = getattr(implementation, '_deployment_config', None)
                if (getattr(implementation, '_disarmed_for', None) == 'gauntlet'
                        and isinstance(requested, dict) and requested.get('auto_execute')):
                    self.load_strategy(
                        name=requested['name'], bar_size_str=requested['bar_size'],
                        conids=requested.get('conids'), universe=requested.get('universe'),
                        historical_days_prior=requested.get('historical_days_prior', 0),
                        module=requested['module'], class_name=requested['class_name'],
                        description=requested.get('description', ''),
                        paper_only=requested.get('paper_only', False),
                        auto_execute=requested['auto_execute'],
                        params=requested.get('params'),
                        pyramid_max_adds=requested.get('pyramid_max_adds', 0),
                        trade_amount=requested.get('trade_amount', 0.0),
                        manifest=requested.get('manifest'), recheck_arming=True)
                    replacement = self.get_strategy(name)
                    if replacement is None:
                        # The gate said yes and the replacement load failed: the
                        # loader has retired the deployment and scheduled its
                        # retry, as for every edit that fails to load.
                        return StrategyState.ERROR
                    implementation = replacement
                if implementation.ctx.auto_execute:
                    filepath = getattr(implementation, '_source_path', '')
                    if not filepath or not self._gauntlet_allows_arming(
                            name, filepath, implementation.ctx.class_name or ''):
                        self._revoke_opening(implementation)
                        return StrategyState.ERROR
                state = implementation.enable()
                self._grant_generation(implementation)
                if getattr(self, '_isolate_callbacks', False):
                    try:
                        self._start_callback_worker(
                            implementation, getattr(implementation, '_deployment_config', None))
                        state = implementation.state
                    except Exception:
                        implementation.state = StrategyState.ERROR
                        self._revoke_opening(implementation)
                        logging.exception('strategy worker failed to enable %s', name)
                        return StrategyState.ERROR
                # The last instruction wins: a disable that is still waiting to
                # be saved (``_retry_pending_disables``) is no longer the
                # instruction, whether or not this enable is saved itself.
                getattr(self, '_pending_disables', set()).discard(name)
                try:
                    self._persist_enabled(name, True)
                except Exception as ex:
                    # An enable that was not saved is undone by a restart: the
                    # strategy comes back in the state stored before it, which
                    # never opens more than this enable allowed. Said, not raised
                    # - and not written again later: only a disable is.
                    logging.warning('could not persist enabled-state for %s: %s', name, ex)
                return state
        return StrategyState.ERROR

    @log_method
    @_serialized_deployment
    def disable_strategy(self, name: str) -> StrategyState:
        """Disable a strategy in this process, then save the instruction.

        The in-process steps come first and always happen: opening authority is
        revoked, the worker stopped, the strategy DISABLED. A disable whose
        state write then fails is NOT answered as done: the stored state still
        says what it said before, so the next start of the service would bring
        the strategy back RUNNING and authorized. That is raised
        (``RuntimeError``, a builtin type: it crosses the RPC's restricted
        unpickler as itself) with a text that leads with the state, because the
        CLI prints it after 'Disable failed:'. It used to be a WARNING and the
        answer DISABLED.

        The unsaved disable stays the instruction (``_pending_disables``): a
        reload of the entry or of its source restores DISABLED, not what the
        store says, and every reconcile pass writes it again until it lands
        (``_retry_pending_disables``). A later enable takes its place; a later
        disable that is saved settles it. What it does not survive is a restart
        of the service before it has been saved, and the text says so.

        The save made here waits for a database file another process holds
        for ``DISABLE_SAVE_BUDGET_S`` at most (see ``_persist_enabled``), so
        that this answer arrives inside the 20 seconds trader_service gives the
        call: a held database is answered with the same failure, sooner, and
        the passes that follow make the write. The two locks in front of the
        save are waited for as before - the deployment lock this call is
        serialized under and the store's per-file lock - so a disable asked
        while another thread of the service holds one of them for longer than
        that limit is still answered by the limit.
        """
        for implementation in self.strategy_implementations:
            if name == implementation.name:
                self._revoke_opening(implementation)
                self._stop_callback_worker(implementation)
                state = implementation.disable()
                try:
                    self._persist_enabled(name, False)
                except Exception as ex:
                    self.__dict__.setdefault('_pending_disables', set()).add(name)
                    message = (
                        f'{name} IS disabled in this process (no new entries); the disable was NOT saved '
                        f'({type(ex).__name__}: {ex}): the save is retried on every reconcile pass until it '
                        f'succeeds, and until then a reload of its entry or source keeps it disabled, but a '
                        f'service restart restores its previous state - to be certain before a restart, '
                        f'retry the disable, or set auto_execute: false / remove the entry in '
                        f'strategy_runtime.yaml')
                    logging.error('%s', message)
                    raise RuntimeError(message) from ex
                getattr(self, '_pending_disables', set()).discard(name)
                return state
        return StrategyState.ERROR

    @log_method
    def get_strategy(self, name: str) -> Optional[Strategy]:
        for strategy in self.strategy_implementations:
            if strategy.name == name:
                return strategy
        return None

    def __get_enabled_strategies(self, conid: int) -> List[Strategy]:
        if conid in self.strategies:
            return [strategy for strategy in self.strategies[conid]
                    if strategy.state == StrategyState.RUNNING or strategy.state == StrategyState.WAITING_HISTORICAL_DATA]
        return []

    @log_method
    def get_strategies(self) -> List[Strategy]:
        return self.strategy_implementations

    def runtime_status(self) -> dict:
        """Health snapshot for the pulse line, `mmr verify`, and healthchecks."""
        executor = getattr(self, 'auto_executor', None)
        auto_open = executor.open_count() if executor is not None else 0
        status = build_runtime_status(
            now_utc=pd.Timestamp.now(tz='UTC'),
            strategies=self.strategy_implementations,
            streams=self.streams,
            last_dispatched_bar=self._last_dispatched_bar,
            oos_bars=self._oos_bars,
            auto_exec_open=auto_open,
            last_trade_ts=getattr(self, '_last_trade_ts', None),
        )
        followed = {conid for conid, attached in list(getattr(self, 'strategies', {}).items()) if attached}
        followed |= {conid for _name, conid in list(getattr(self, '_managed_contexts', {}))}
        status['quiet_unfollowed'] = quiet_and_unfollowed(self.streams, followed, pd.Timestamp.now(tz='UTC'))
        if executor is not None and hasattr(executor, 'status_metrics'):
            status['execution'] = executor.status_metrics()
            # Whose holdings the executor's stores are: 'frozen' while the
            # trader is on another account (the pulse and `mmr verify` say so).
            account = status['execution'].get('account') if isinstance(status['execution'], dict) else None
            if isinstance(account, dict):
                status['executor_account'] = account
        status['deployments'] = {
            strategy.name: {
                'generation': strategy.ctx.deployment_generation,
                'effective_config_hash': strategy.ctx.effective_config_hash,
                'source_hash': strategy._source_hash,
            } for strategy in self.strategy_implementations
        }
        status['callback_workers'] = {
            name: {'pid': worker.pid, 'failed': worker.failed}
            # Snapshot: enable/disable mutate this dict from a worker thread.
            for name, worker in list(getattr(self, '_callback_workers', {}).items())
        }
        status['history_backfill'] = self._backfill_status()
        # Strategies that ARE disabled in this process while the instruction is
        # not in the store yet: a restart now would bring them back as they
        # were stored before (``_retry_pending_disables``).
        status['unsaved_disables'] = sorted(getattr(self, '_pending_disables', ()))
        # Entries of the applied strategy_runtime.yaml the runtime refused
        # ({name: reason}): each is retired until the file changes.
        status['refused_entries'] = dict(self.__dict__.get('_refused_entries') or {})
        # Instruments a loaded strategy declares and the catalogue has no row
        # for ({name: [conId as written]}): it receives no bars for them.
        status['unanswered_conids'] = self._unanswered_conids()
        status['event_loop_lag_seconds'] = getattr(self, '_event_loop_lag_seconds', 0.0)
        status['signal_audit_pending'] = len(getattr(self, '_signal_audit_tasks', ()))
        status['signal_audit_overflow'] = getattr(self, '_signal_audit_overflow', 0)
        return status

    def _log_pulse(self) -> None:
        """Periodic heartbeat. A healthy pipeline is otherwise SILENT at INFO
        between signals, so a dead feed (gateway hang, dropped subscription,
        pubsub break) is indistinguishable from a quiet market in the logs —
        the pulse makes liveness positively visible. Never raises: the
        reconcile loop must not die to a formatting error."""
        try:
            logging.info(format_pulse(self.runtime_status()))
        except Exception as ex:
            logging.warning('pulse failed: %s', ex)

    def _cap_tick_stream(self, conId: int) -> None:
        """Bound the raw tick buffer to the retention window so resampling stays
        cheap over a long session.

        Once a bar buffer exists for the conId the raw stream is ALSO capped at
        the last 2,048 ticks (completed bars live in the buffer; the raw ticks
        are only a health/sample view). Anything the pulse must know about a
        tick older than that (``trade_age_s``) is kept as a per-conId scalar
        by ``_note_trade``, not derived from this stream.
        """
        df = self.streams.get(conId)
        if df is None or df.empty:
            return
        try:
            cutoff = df.index[-1] - pd.Timedelta(days=self._tick_retention_days)
            if df.index[0] < cutoff:
                self.streams[conId] = df.loc[df.index >= cutoff]
            # Completed bars live in incremental buffers. Raw ticks are only
            # the recent health/sample view, not an ever-growing replay log.
            if any(key[0] == conId for key in getattr(self, '_live_bar_buffers', {})):
                self.streams[conId] = self.streams[conId].iloc[-2048:]
        except Exception:
            pass

    def _invalidate_history(self, conId: int, bar_size: BarSize) -> None:
        if hasattr(self, '_history_versions'):
            key = (conId, bar_size)
            self._history_versions[key] = self._history_versions.get(key, 0) + 1
            self._history_retry_at.pop(key, None)
        self._hist_bars.pop((conId, bar_size), None)
        self.__dict__.get('_hist_primed_at', {}).pop((conId, bar_size), None)
        getattr(self, '_frame_cache', {}).pop((conId, bar_size), None)
        self.__dict__.get('_judged_history', {}).pop((conId, bar_size), None)

    def _primed_days(self) -> Dict[tuple, int]:
        primed = getattr(self, '_hist_primed_days', None)
        if primed is None:
            primed = self._hist_primed_days = {}
        return primed

    def _declared_lookback_days(self, conId: int, bar_size: BarSize) -> int:
        """Maximum ``historical_days_prior`` declared by EVERY strategy configured
        for this (conId, bar_size), not just its current subscribers: loaded
        strategies naming the conId (subscription lags a load by up to one
        reconcile tick), a strategy mid-load, strategies being replaced (still
        receiving management bars), and persisted exit-policy contexts.

        Sizing from subscribers alone was the bug: a source edit retired the
        90-day strategy, the next tick re-primed the shared conId with the
        remaining 5-day subscriber's window, and the replacement was then
        subscribed to a frame too short for its indicators — NaN signals, no
        log. Over-priming is cheap; under-priming is silent.
        """
        candidates = list(self.strategies.get(conId, []))
        for group in (getattr(self, 'strategy_implementations', ()),
                      getattr(self, '_retired_strategies', ()),
                      list(getattr(self, '_loading_strategies', {}).values())):
            for s in group:
                declared = getattr(s, '_declared_conids', None)
                if declared is None:
                    declared = set(getattr(s, 'conids', None) or [])
                if conId in declared and s not in candidates:
                    candidates.append(s)
        candidates += [s for (name, cid), s in getattr(self, '_managed_contexts', {}).items() if cid == conId]
        return max((int(getattr(s, 'historical_days_prior', 0) or 0)
                    for s in candidates if getattr(s, 'bar_size', None) == bar_size), default=0)

    def _ensure_lookback(self, conId: int, strategy) -> None:
        """A new subscriber declaring MORE history than the shared frame was
        primed with invalidates that frame; the next tick re-primes it wider."""
        bar_size = getattr(strategy, 'bar_size', None)
        if bar_size is None:
            return
        key = (conId, bar_size)
        primed = self._primed_days().get(key)
        if primed is None or key not in getattr(self, '_hist_bars', {}):
            return
        declared = self._declared_lookback_days(conId, bar_size)
        if declared > primed:
            logging.info('strategy %s declares %d days of history for conId %s %s but the shared '
                         'frame was primed with %d — re-priming with the larger window',
                         getattr(strategy, 'name', '?'), declared, conId, bar_size, primed)
            self._invalidate_history(conId, bar_size)

    #: How old the history half of a shared frame may get before it is read
    #: again. It used to be read ONCE, while live bars are kept for
    #: ``_tick_retention_days``: a service up for longer than that served a
    #: frame with a hole between the day it started and the retained live bars
    #: (AUDIT_2026-11-14 B3.4) — invisible to a strategy that only reads today,
    #: silently wrong for any indicator spanning more than two days.
    HISTORY_SNAPSHOT_MAX_AGE_S = 6 * 3600.0
    HISTORY_SNAPSHOT_RETRY_S = 60.0

    def _refresh_history_snapshot_if_due(self, conId: int, bar_size: BarSize) -> None:
        """Re-read a primed history snapshot that has aged out. The current
        snapshot keeps being served until the new one is in place."""
        key = (conId, bar_size)
        primed_at = self.__dict__.get('_hist_primed_at', {}).get(key)
        now = time.monotonic()
        if primed_at is None or now - primed_at < self.HISTORY_SNAPSHOT_MAX_AGE_S:
            return
        retry_at = self.__dict__.setdefault('_hist_refresh_retry_at', {})
        if now < retry_at.get(key, 0.0):
            return
        retry_at[key] = now + self.HISTORY_SNAPSHOT_RETRY_S
        if hasattr(self, '_history_pool'):
            job = self._history_jobs.get(key)
            if job is None or job.done():
                self._history_jobs[key] = self._history_pool.submit(self._prime_hist_bars, conId, bar_size)
        else:
            self._prime_hist_bars(conId, bar_size)

    def _prime_hist_bars(self, conId: int, bar_size: BarSize) -> None:
        """Only successful reads populate the cache; failed reads are retryable.

        The window is the MAXIMUM declared lookback across every strategy
        configured for the conId (``_declared_lookback_days``); a re-prime
        that widens the window over the previous one is logged. A REFRESH of an
        existing snapshot never replaces bars with nothing: an empty read over
        a snapshot that has bars is kept out and logged.
        """
        from trader.data.duckdb_store import DuckDBDataStore
        from trader.data.market_data import normalize_historical
        key = (conId, bar_size)
        version = getattr(self, '_history_versions', {}).get(key, 0)
        try:
            ds = DuckDBDataStore(self.history_duckdb_path)
            end = dt.datetime.now(dt.timezone.utc)
            requested_days = self._declared_lookback_days(conId, bar_size)
            start = end - dt.timedelta(days=max(requested_days, self._tick_retention_days, 5) + 5)
            df = ds.read(str(conId), start=start, end=end, bar_size=str(bar_size))
            norm = pd.DataFrame()
            if df is not None and not df.empty:
                norm = normalize_historical(df).dropna(subset=['close'])
                norm.index = self._utc_index(norm.index)
                self._look_up_history_sessions(conId, bar_size, norm)
            if version == getattr(self, '_history_versions', {}).get(key, 0):
                current = self._hist_bars.get(key)
                self.__dict__.setdefault('_hist_primed_at', {})[key] = time.monotonic()
                if norm.empty and current is not None and not current.empty:
                    logging.warning('history refresh for conId %s %s read NO bars where the current snapshot has '
                                    '%d — keeping the current snapshot', conId, bar_size, len(current))
                    return
                self._hist_bars[key] = norm
                previous_days = self._primed_days().get(key)
                self._primed_days()[key] = requested_days
                if previous_days is not None and requested_days > previous_days:
                    logging.info('re-primed history for conId %s %s with a larger window: '
                                 '%d -> %d declared days (%d bars)',
                                 conId, bar_size, previous_days, requested_days, len(norm))
        except Exception as ex:
            if hasattr(self, '_history_retry_at'):
                self._history_retry_at[key] = time.monotonic() + 5
            logging.warning('could not prime hist bars for conId %s %s (will retry): %s', conId, bar_size, ex)

    @staticmethod
    def _utc_index(index):
        index = pd.DatetimeIndex(index)
        return index.tz_localize('UTC') if index.tz is None else index.tz_convert('UTC')

    def _look_up_history_sessions(self, conId, bar_size, hist) -> None:
        """Judge a history just read in the thread that read it: the days it
        spans are then known when the event loop is handed it (a hundred New
        York days took 2.8 s the first time and 0.1 ms after that). Never
        raises: what is not judged here is judged where the frame is built."""
        try:
            contract = getattr(self, '_contracts', {}).get(conId)
            if pd.Timedelta(BarSize.to_pandas_freq(bar_size)) < pd.Timedelta(days=1):
                self._history_in_session(conId, bar_size, hist)
            elif contract is not None and contract.secType not in ('CASH', 'CRYPTO'):
                from trader.data.market_session import calendar_name_for, session_intervals
                from trader.strategy.live_bars import DailySessionBuckets
                name = calendar_name_for(contract.exchange, contract.primaryExchange)
                if name is not None:
                    for label in DailySessionBuckets(name).historical_labels(hist.index):
                        session_intervals(name, label.date())
        except Exception as ex:
            logging.warning('could not judge the history of conId %s %s ahead of its first bar: %s: %s',
                            conId, bar_size, type(ex).__name__, ex)

    def _history_in_session(self, conId, bar_size, hist):
        """``(the history half without the bars outside the session, those
        bars' times)``. Each snapshot is judged once and the answer kept: its
        bars are over, and judging 64,000 of them again for every completed
        minute was nine tenths of what that minute cost the event loop. Only a
        mask is kept, not a second copy. ``None`` for the times = not judged
        here (daily bars, an instrument without a session, nothing left)."""
        contract = getattr(self, '_contracts', {}).get(conId)
        if (hist is None or hist.empty or contract is None or contract.secType in ('CASH', 'CRYPTO')
                or pd.Timedelta(BarSize.to_pandas_freq(bar_size)) >= pd.Timedelta(days=1)):
            return hist, None
        from trader.data.market_session import calendar_name_for, session_bar_mask, session_intervals
        name = calendar_name_for(contract.exchange, contract.primaryExchange)
        if name is None:
            return hist, None
        kept = self.__dict__.setdefault('_judged_history', {})
        judged = kept.get((conId, bar_size))
        if judged is None or judged[0] is not hist or judged[1] != name:
            index = self._utc_index(hist.index)
            keep = session_bar_mask(index, name)
            judged = (hist, name, keep, index[~keep].sort_values())
            # A day whose calendar could not be read keeps its bars for now:
            # it is asked again with the next bar, so nothing is kept of it.
            # (The day before and the day after count: a session can span two.)
            if all(session_intervals(name, day + dt.timedelta(days=offset)).evaluable
                   for day in set(index.date) for offset in (-1, 0, 1)):
                kept[(conId, bar_size)] = judged
        _, _, keep, refused = judged
        if not keep.any():
            return hist, None
        return (hist if keep.all() else hist.loc[keep]), refused

    def _filter_session_frame(self, conId, bar_size, frame, observed, judged_before=None, refused_before=()):
        """Drop the rows outside the session, retaining valid extended-hours and
        daily labels. ``judged_before``: intraday rows before this time have
        been judged already (``_history_in_session``), and ``refused_before``
        are the bars that were dropped then."""
        contract = getattr(self, '_contracts', {}).get(conId)
        if contract is None or frame.empty:
            return frame
        from trader.data.market_session import calendar_name_for, session_intervals
        name = calendar_name_for(contract.exchange, contract.primaryExchange)
        duration = pd.Timedelta(BarSize.to_pandas_freq(bar_size))
        if name is None or contract.secType in ('CASH', 'CRYPTO'):
            return frame.loc[frame.index + duration <= observed] if duration >= pd.Timedelta(days=1) else frame
        index = frame.index
        keep = pd.Series(False, index=index)
        if duration >= pd.Timedelta(days=1):
            # Daily bars carry session labels, not minute timestamps. UTC
            # midnight labels are already dates; local-midnight labels retain
            # their venue date after conversion.
            import pandas_market_calendars as mcal
            timezone = mcal.get_calendar(name).tz
            for stamp in index:
                day = (stamp.date() if stamp == stamp.normalize()
                       else stamp.tz_convert(timezone).date())
                lookup = session_intervals(name, day)
                keep.loc[stamp] = (not lookup.evaluable or
                                  (lookup.window is not None and lookup.window[1] <= observed))
        else:
            # The one rule for which intraday bars a strategy sees; the
            # backtester applies the same function under live semantics.
            from trader.data.market_session import session_bar_mask
            new = 0 if judged_before is None else index.searchsorted(judged_before)
            keep.iloc[:new] = True
            keep.iloc[new:] = session_bar_mask(index[new:], name)
        refused = frame.index[~keep.to_numpy()]
        if not len(refused):
            refused = refused_before
        if len(refused):
            self._note_out_of_session(conId, refused[-1])
        return frame.loc[keep.to_numpy()]

    def _live_buffer(self, conId: int, bar_size: BarSize):
        """The live half of the shared bars: one incremental buffer per
        subscription, begun - and the history half asked for - at the first
        tick, whether or not anybody is handed a frame yet."""
        from trader.strategy.live_bars import LiveBarBuffer, DailySessionBuckets
        key = (conId, bar_size)
        if not hasattr(self, '_live_bar_buffers'):
            self._live_bar_buffers = {}
            self._frame_cache = {}
        if key not in self._hist_bars:
            if hasattr(self, '_history_pool'):
                job = self._history_jobs.get(key)
                if (job is None or job.done()) and time.monotonic() >= self._history_retry_at.get(key, 0):
                    self._history_jobs[key] = self._history_pool.submit(self._prime_hist_bars, conId, bar_size)
            else:
                self._prime_hist_bars(conId, bar_size)
        else:
            self._refresh_history_snapshot_if_due(conId, bar_size)
        ticks = self.streams.get(conId)
        if key not in self._live_bar_buffers:
            freq = BarSize.to_pandas_freq(bar_size)
            daily = pd.Timedelta(freq) >= pd.Timedelta(days=1)
            daily_sessions = None
            contract = getattr(self, '_contracts', {}).get(conId)
            if daily and contract is not None and contract.secType not in ('CASH', 'CRYPTO'):
                from trader.data.market_session import calendar_name_for
                name = calendar_name_for(contract.exchange, contract.primaryExchange)
                if name:
                    daily_sessions = DailySessionBuckets(name)
            if ticks is not None and not ticks.empty:
                ticks = ticks.copy()
                ticks.index = self._utc_index(ticks.index)
            self._live_bar_buffers[key] = LiveBarBuffer(
                ticks, freq, self._tick_retention_days, daily_sessions=daily_sessions,
                feed_resumed=self._feed_gaps().resumed)
        return self._live_bar_buffers[key]

    def _strategy_frame(self, conId: int, bar_size: BarSize) -> Optional[pd.DataFrame]:
        """Shared completed bars: the history half and the live one."""
        key = (conId, bar_size)
        buffer = self._live_buffer(conId, bar_size)
        freq = BarSize.to_pandas_freq(bar_size)
        daily = pd.Timedelta(freq) >= pd.Timedelta(days=1)
        observed = buffer.last_tick if buffer.last_tick is not None else pd.Timestamp.now(tz='UTC')
        forming = observed.floor(freq)
        hist = self._hist_bars.get(key)
        revision = (id(hist), buffer.revision, observed.floor('min') if daily else forming)
        cached = self._frame_cache.get(key)
        if cached is not None and cached[0] == revision:
            return cached[1]
        live = buffer.completed
        if daily and buffer.current is not None:
            candidate = pd.DataFrame([buffer.current], index=pd.DatetimeIndex([buffer.bucket], name='date'))
            live = candidate if live.empty else pd.concat([live, candidate])
        hist, refused = self._history_in_session(conId, bar_size, hist)
        frames = [frame for frame in (hist, live) if frame is not None and not frame.empty]
        if not frames:
            return None
        combined = pd.concat(frames) if len(frames) > 1 else frames[0].copy()
        combined.index = self._utc_index(combined.index)
        if buffer.daily_sessions is not None:
            combined.index = buffer.daily_sessions.historical_labels(combined.index)
        combined = combined[~combined.index.duplicated(keep='last')].sort_index()
        if not daily:
            combined = combined.loc[combined.index < forming]
        elif getattr(self, '_contracts', {}).get(conId) is None:
            combined = combined.loc[combined.index + pd.Timedelta(freq) <= observed]
        judged = {}
        if refused is not None:
            judged = {'judged_before': forming if live.empty else self._utc_index(live.index)[0],
                      'refused_before': refused[:refused.searchsorted(forming)]}
        combined = self._filter_session_frame(conId, bar_size, combined, observed, **judged)
        self._frame_cache[key] = (revision, combined)
        return combined

    def _feed_gaps(self):
        from trader.strategy.live_bars import FeedGaps
        return self.__dict__.setdefault('_feed_gaps_seen', FeedGaps())

    def _bar_in_session(self, contract, bar_ts) -> bool:
        """Session gate for a dispatched bar. Never raises and never blocks on
        uncertainty — an error here would silently stop a strategy receiving
        bars, which is worse than the pollution it guards against."""
        try:
            from trader.data.market_session import in_session
            return in_session(
                bar_ts,
                exchange=getattr(contract, 'exchange', '') or '',
                primary_exchange=getattr(contract, 'primaryExchange', '') or '',
                sec_type=getattr(contract, 'secType', '') or '',
            )
        except Exception as ex:
            logging.warning('session gate errored for conId %s (%s) — dispatching anyway',
                            getattr(contract, 'conId', '?'), ex)
            return True

    def _note_out_of_session(self, conId: int, bar_ts) -> None:
        """Count DISTINCT suppressed bars; say so ONCE per (conId, UTC day).

        Silent suppression is the failure mode to avoid: if the venue mapping is
        wrong, a strategy simply stops seeing bars and nothing says why. The
        running count also rides along in the pulse.
        """
        if self._oos_last.get(conId) == bar_ts:
            return                       # same refused bar, another tick — counted already
        self._oos_last[conId] = bar_ts
        self._oos_bars[conId] = self._oos_bars.get(conId, 0) + 1
        try:
            day = pd.Timestamp(bar_ts).date()
        except Exception:
            day = None
        key = (conId, day)
        if key not in self._oos_logged:
            self._oos_logged.add(key)
            logging.info(
                'conId %s: bar %s is outside the exchange session (extended hours '
                'included) — not dispatching. Quote-only ticks form bars off the '
                'bid/ask midpoint; see AUDIT_ROADMAP G8.', conId, bar_ts)

    def on_ticker_next(self, ticker: Ticker):
        # Deliberately no per-tick logging: one line per tick per instrument
        # floods the service log all session for zero triage value. Tick-flow
        # visibility comes from the periodic pulse line (ticks_60s) instead.
        if not ticker.contract:
            return
        conId = ticker.contract.conId
        if not hasattr(self, '_contracts'):
            self._contracts = {}
        self._contracts[conId] = ticker.contract

        # populate the raw tick buffer, then bound it so resampling stays cheap
        normalized = normalize_ticker(ticker)
        previous_ticks = self.streams.get(conId)
        if previous_ticks is not None and not previous_ticks.empty:
            if normalized.index[-1] < previous_ticks.index[-1]:
                logging.warning('ignoring out-of-order ticker for conId %s at %s', conId, normalized.index[-1])
                return
        self._note_trade(conId, normalized)
        gaps = self._feed_gaps()
        gaps.note(conId, normalized.index[-1])
        after_gap = gaps.since(previous_ticks.index[-1] if previous_ticks is not None and len(previous_ticks) else None)
        for key, buffer in getattr(self, '_live_bar_buffers', {}).items():
            if key[0] == conId:
                buffer.append(normalized, after_gap=after_gap)
        if conId not in self.streams:
            self.streams[conId] = normalized
        else:
            self.streams[conId] = pd.concat([self.streams[conId], normalized], axis=0)
        self._cap_tick_stream(conId)

        # Persisted position policies survive replacement/removal and even a
        # service restart with no strategy left in the deployment YAML.
        managed_names = set()
        for (name, cid), context in list(getattr(self, '_managed_contexts', {}).items()):
            if cid != conId:
                continue
            managed_names.add(name)
            try:
                frame = self._strategy_frame(conId, context.bar_size)
                if frame is not None and not frame.empty:
                    self._dispatch_management_bar(context, conId, frame)
            except Exception:
                logging.exception('persisted exit-policy dispatch failed for %s conId %s', name, conId)

        # Execute the strategies attached to the conId. CRITICAL: each strategy
        # is isolated in its own try/except. Without this, one strategy raising
        # (e.g. a pandas IndexError on a short window) propagates all the way up
        # to the pubsub subscriber loop, which calls on_error and permanently
        # DETACHES this observer from the ticker subject — every subsequent tick
        # for ALL strategies is then silently dropped and open positions go
        # unmanaged. A single misbehaving strategy must not take down the feed.
        strategies = list(self.strategies.get(conId, []))
        strategies += self._retired_deployments_for(conId, strategies)
        for strategy in strategies:
            try:
                # Hand the strategy proper OHLCV bars (historical priming +
                # resampled live ticks), and only when a NEW completed bar has
                # formed — so bar-based strategies see each bar once, matching
                # the backtest, instead of the raw per-tick cumulative-volume
                # stream re-evaluated on every tick.
                if self._off_and_holding_nothing(strategy, conId, strategy.name in managed_names):
                    continue
                frame = self._strategy_frame(conId, strategy.bar_size)
                if frame is None or frame.empty:
                    continue
                last_bar = frame.index[-1]
                # Position management remains live through DISABLED/ERROR and
                # deployment removal. It has a separate dispatch watermark.
                if strategy.name not in managed_names:
                    self._dispatch_management_bar(strategy, conId, frame)
                if strategy.state not in (StrategyState.RUNNING, StrategyState.WAITING_HISTORICAL_DATA):
                    continue
                if (hasattr(self, '_history_pool') and (getattr(strategy, 'historical_days_prior', 0) or 0) > 0
                        and (conId, strategy.bar_size) not in self._hist_bars):
                    continue
                # The IB backfill for this instrument has not finished, or it
                # failed and a retry is still due: the frame can be missing the
                # part of today that preceded this process. Hold the bar
                # (watermark untouched; position management above already ran)
                # rather than hand a strategy a session that starts mid-way.
                declared_days = getattr(strategy, 'historical_days_prior', 0) or 0
                if declared_days > 0 and self._backfill_due(conId, strategy.bar_size, days=declared_days):
                    self._note_backfill_hold(strategy.name or '?', conId)
                    continue
                dkey = (conId, strategy.name)
                previous = self._last_dispatched_bar.get(dkey)
                if previous is not None and last_bar <= previous:
                    continue
                # Out-of-session bars are NOT market data (AUDIT_ROADMAP G8).
                # normalize_ticker falls back to the bid/ask midpoint, so an
                # out-of-hours quote forms a real-looking bar; three of them on
                # a Sunday were dispatched to orb_wds on 2026-07-26. Extended
                # hours ARE in-session — this is not an RTH filter; see
                # trader/data/market_session.py. Deliberately does NOT update
                # _last_dispatched_bar, so bar_age_s keeps telling the truth.
                if (pd.Timedelta(BarSize.to_pandas_freq(strategy.bar_size)) < pd.Timedelta(days=1)
                        and not self._bar_in_session(ticker.contract, last_bar)):
                    self._note_out_of_session(conId, last_bar)
                    continue
                worker = getattr(self, '_callback_workers', {}).get(strategy.name)
                if worker is None and getattr(self, '_isolate_callbacks', False):
                    # enable/redeploy registers the worker from a thread after
                    # the strategy is already RUNNING. A bar in that window is
                    # retried on the next tick (the watermark is not advanced).
                    # Failing the strategy here set ERROR and revoked its
                    # opening authority while the enable RPC reported success.
                    self._note_worker_pending(strategy.name or '?', conId)
                    continue
                self._last_dispatched_bar[dkey] = last_bar
                self._note_dispatched_close(dkey, last_bar, frame)
                # G6: evaluate time-based exits once per new bar, whether or
                # not the strategy emits a signal (mirrors the backtester's
                # per-bar exit_conditions check).
                if worker is not None:
                    getattr(self, '_worker_pending_logged', set()).discard(strategy.name)
                    generation = strategy.ctx.deployment_generation
                    # The bound is sized from the subscriptions as they are
                    # NOW: fixed at worker start, a universe that grew later
                    # (or was empty at start) overflowed it — CallbackQueueFull
                    # and a permanent ERROR for an ordinary bar.
                    worker.submit(conId, frame, last_bar, generation,
                                  lambda result, s=strategy: self._post_callback(self._callback_result, s, result),
                                  lambda error, s=strategy: self._post_callback(self._callback_error, s, error),
                                  max_pending=self._callback_pending_bound(strategy))
                    continue
                signal = strategy.on_prices(frame)
            except Exception as ex:
                logging.exception(
                    'strategy %s raised on_prices for conId %s; disabling it and '
                    'continuing the tick feed', getattr(strategy, 'name', '?'), conId)
                try:
                    strategy.state = StrategyState.ERROR
                    self._revoke_opening(strategy)
                except Exception:
                    pass
                continue

            self._handle_signal(strategy, conId, signal, last_bar)

    def _off_and_holding_nothing(self, strategy, conId: int, managed: bool) -> bool:
        """True when a frame would be handed to nobody: the strategy takes no
        bars and holds nothing here whose time exit is evaluated on them. Its
        live bars go on forming (they are there when it is switched on), and
        the bar that has just completed counts as managed, as it did when a
        frame was built to find that out. Daily bars are few and are built as
        before: the label of the last completed one is not the clock's."""
        if (strategy.state in (StrategyState.RUNNING, StrategyState.WAITING_HISTORICAL_DATA)
                or pd.Timedelta(BarSize.to_pandas_freq(strategy.bar_size)) >= pd.Timedelta(days=1)):
            return False
        try:
            if not managed and self.auto_executor.open_entry_bar(strategy.name or 'unknown', conId) is not None:
                return False
        except Exception:
            return False                    # said where the exit is checked
        buffer = self._live_buffer(conId, strategy.bar_size)
        if not managed and buffer.last_tick is not None:
            freq = BarSize.to_pandas_freq(strategy.bar_size)
            bars = self.__dict__.setdefault('_last_managed_bar', {})
            bars[(conId, strategy.name)] = buffer.last_tick.floor(freq) - pd.Timedelta(freq)
        return True

    def _retired_deployments_for(self, conId: int, loaded: List[Strategy]) -> List[Strategy]:
        """The retired deployments this tick's instrument belongs to, without
        those whose name a loaded subscriber of the instrument carries.

        This runs on the tick path OUTSIDE the per-strategy protection, so
        nothing a retired deployment looks like may raise here (BUG-307). The
        loader keeps ``conids: '2222'`` (quotes, no brackets) as the TEXT; the
        edit that repairs the entry retires that deployment and keeps it; and
        ``2222 in '2222'`` then raised TypeError on every tick of every
        instrument - which detaches this observer from the tick feed, for all
        strategies, until the service restarts.

        A retired deployment's conids are consulted when they are a list, a
        tuple, a set or a mapping, and answer as they always did. (A mapping
        is what ``conids: {2222, 3333}`` is in YAML: the loader subscribes the
        strategy to its keys, and its retired deployment carries the time exit
        of what it holds - matching it to nothing would withhold that exit.)
        Nothing declared matches nothing, silently, as before. Any other shape,
        and anything that raises, matches NO instrument and is said once per
        deployment at ERROR.
        """
        declaring: List[Strategy] = []
        for retired in list(getattr(self, '_retired_strategies', [])):
            try:
                conids = retired.conids
                if not conids:
                    continue
                if not isinstance(conids, (list, tuple, set, frozenset, Mapping)):
                    self._note_unreadable_retired(retired, f'it is a {type(conids).__name__}')
                elif conId in conids:
                    declaring.append(retired)
            except Exception as ex:
                self._note_unreadable_retired(retired, f'reading it raised {ex!r}')
        if not declaring:
            return declaring
        # As before: the loaded names are asked for only once a retired
        # deployment declares the instrument.
        loaded_names = {x.name for x in loaded}
        matched: List[Strategy] = []
        for retired in declaring:
            try:
                if retired.name not in loaded_names:
                    matched.append(retired)
            except Exception as ex:
                self._note_unreadable_retired(retired, f'its name could not be compared: {ex!r}')
        return matched

    def _note_unreadable_retired(self, retired, why: str) -> None:
        """One ERROR per retired deployment the tick path cannot match to an
        instrument. Never raises: it is called from the unprotected part of
        ``on_ticker_next``."""
        try:
            logged = self.__dict__.setdefault('_retired_unreadable_logged', {})
            if id(retired) in logged:
                return
            logged[id(retired)] = retired                # kept, so the id is not reused while it is noted
            try:
                shown = '%.120r' % (getattr(retired, 'conids', None),)
            except Exception:
                shown = '<cannot be shown>'
            logging.error(
                'the retired deployment of strategy %s has conids %s, which cannot be read as a list of '
                'instruments (%s): it is matched to no tick and is handed no bar. The tick feed goes on for '
                'every other deployment. (Said once for this retired deployment.)',
                getattr(retired, 'name', '?'), shown, why)
        except Exception:
            pass

    def _note_trade(self, conId: int, normalized: pd.DataFrame) -> None:
        """Remember the last tick where cumulative day volume ROSE, per conId.

        This is the scalar behind the pulse's ``trade_age_s``. It is kept here,
        on the ingest path, because the raw tick stream it used to be derived
        from is capped at 2,048 ticks once a bar buffer exists — on a
        quote-heavy instrument the last trade rolls out of that window in
        minutes and the pulse would then say "no trade seen" during a live
        session, which docs/MONITORING.md rightly treats as an escalation.
        Same rule as ``_last_trade_age``: an increase is a trade, a decrease is
        the day-boundary reset (not a trade, but it re-bases the counter), and
        a NaN volume is ignored.
        """
        if not hasattr(self, '_last_trade_ts'):
            self._last_trade_ts = {}
            self._last_cum_volume = {}
        try:
            volume = float(normalized['volume'].iloc[-1])
        except Exception:
            return
        if not math.isfinite(volume):
            return
        previous = self._last_cum_volume.get(conId)
        self._last_cum_volume[conId] = volume
        if previous is not None and volume > previous:
            self._last_trade_ts[conId] = normalized.index[-1]

    def _note_dropped_buy(self, strategy, result, reason: str) -> None:
        """Say so ONCE per (strategy, reason) when a worker's BUY is not acted on.

        A strategy in WAITING_HISTORICAL_DATA still receives bars and may emit
        BUYs; dropping them is correct but was silent, so an operator watching
        a roster that never trades had nothing to read.
        """
        logged = getattr(self, '_dropped_buy_logged', None)
        if logged is None:
            logged = self._dropped_buy_logged = set()
        key = (strategy.name, reason)
        if key in logged:
            return
        logged.add(key)
        logging.warning('dropping BUY from %s for conId %s at %s because %s (logged once per reason)',
                        strategy.name, result.conid, result.bar_ts, reason)

    def _note_worker_pending(self, name: str, conId: int) -> None:
        logged = getattr(self, '_worker_pending_logged', None)
        if logged is None:
            logged = self._worker_pending_logged = set()
        if name in logged:
            return
        logged.add(name)
        logging.warning('strategy %s is RUNNING but its callback worker is not registered yet; '
                        'deferring bars (first: conId %s) until it is', name, conId)

    def _handle_signal(self, strategy, conId, signal, last_bar):
        if not signal:
            return
        buffer = getattr(self, '_live_bar_buffers', {}).get((conId, getattr(strategy, 'bar_size', None)))
        if signal.action == Action.BUY and buffer is not None and buffer.carries_gap(last_bar):
            logging.warning('dropping BUY from %s for conId %s at %s: the whole feed was silent before this bar and '
                            'its volume includes what traded meanwhile; an exit on it is not affected',
                            strategy.name, conId, last_bar)
            return
        signal.source_name = strategy.name
        signal.conid = conId
        try:
            if signal.action == Action.BUY:
                logging.info('BUY signal from %s', strategy.name)
            elif signal.action == Action.SELL:
                logging.info('SELL signal from %s', strategy.name)

            # Persist signal to event store — with the symbol and the bar
            # close the strategy acted on (both were stored empty/0).
            event = TradingEvent(
                event_type=EventType.SIGNAL,
                timestamp=dt.datetime.now(),
                strategy_name=signal.source_name,
                conid=conId,
                symbol=self._symbol_for(conId),
                action=str(signal.action),
                price=self._signal_price(strategy, conId, last_bar),
                signal_probability=signal.probability,
                signal_risk=signal.risk,
            )
            if hasattr(self, '_loop'):
                self._queue_signal_audit(event)
            else:
                self.event_store.append(event)

            # Publish signal via MessageBus for cross-strategy use and subscribers
            self.zmq_messagebus_client.write('signal', signal)
        except Exception:
            # A failure persisting/publishing one signal must not kill the
            # feed or the other strategies either.
            logging.exception(
                'failed to record/publish signal from %s for conId %s',
                getattr(strategy, 'name', '?'), conId)

        try:
            self._submit_auto_execution(strategy, conId, signal, last_bar)
        except Exception:
            logging.exception('auto-execute submission failed for %s conId %s',
                              getattr(strategy, 'name', '?'), conId)

    def _note_dispatched_close(self, dkey: tuple, bar_ts, frame) -> None:
        """Remember the close of the bar just dispatched to (conId, strategy)."""
        try:
            close = float(frame['close'].iloc[-1])
        except Exception:
            return
        closes = self.__dict__.setdefault('_dispatched_closes', {})
        closes[dkey] = (bar_ts, close)

    def _signal_price(self, strategy, conId, last_bar) -> float:
        """Close of the bar a signal was computed on, for its audit row.

        ``last_bar`` is the bar's TIMESTAMP on both dispatch paths (in-process
        and callback worker); reading ``.close`` off it always gave 0.0. The
        close comes from what was recorded at dispatch, else from the shared
        frame at that timestamp; a bar ROW is still accepted. 0.0 = unknown.
        """
        close = None
        try:
            if hasattr(last_bar, 'get'):
                close = last_bar.get('close')
            else:
                close = getattr(last_bar, 'close', None)
            if close is None:
                recorded = getattr(self, '_dispatched_closes', {}).get(
                    (conId, getattr(strategy, 'name', None)))
                if recorded is not None and recorded[0] == last_bar:
                    close = recorded[1]
            if close is None:
                # A newer bar was dispatched before this signal came back.
                cached = getattr(self, '_frame_cache', {}).get(
                    (conId, getattr(strategy, 'bar_size', None)))
                if cached is not None and last_bar in cached[1].index:
                    close = cached[1]['close'].loc[last_bar]
            if close is None:
                return 0.0
            price = float(close)
        except Exception:
            return 0.0
        return price if math.isfinite(price) else 0.0

    def _symbol_for(self, conId) -> str:
        """Ticker symbol for a conId, from the contracts this runtime has seen."""
        try:
            symbol = getattr(self, '_conid_symbols', {}).get(int(conId))
        except (TypeError, ValueError):
            symbol = None
        if not symbol:
            contract = getattr(self, '_contracts', {}).get(conId)
            symbol = getattr(contract, 'symbol', None)
        return str(symbol) if symbol else ''

    def _callback_pending_bound(self, strategy) -> int:
        """Queued + in-flight callbacks ``strategy``'s worker may hold: one bar
        per conId it is subscribed to right now, never fewer than the floor."""
        # list(): subscribe() adds conIds from the reconcile thread.
        subscribed = sum(1 for subscribers in list(getattr(self, 'strategies', {}).values())
                         if strategy in subscribers)
        declared = len(getattr(strategy, 'conids', None) or ())
        return max(_MIN_CALLBACK_PENDING, subscribed, declared)

    def _queue_signal_audit(self, event):
        """A busy analytics store cannot stall bars or independent exits.

        Executed intents have their own durable journal. This bounded queue is
        the best-effort signal audit stream, including nonexecuted signals.
        Overflow is visible in health and logs, never an unbounded memory queue.
        """
        self._log_signal(event)
        if not hasattr(self, '_signal_audit_tasks'):
            self._signal_audit_tasks = set()
        if len(self._signal_audit_tasks) >= 256:
            self._signal_audit_overflow = getattr(self, '_signal_audit_overflow', 0) + 1
            logging.error('signal audit backlog full for %s conId %s', event.strategy_name, event.conid)
            return
        async def record():
            try:
                await asyncio.to_thread(self.event_store.append, event)
            except Exception:
                logging.exception('signal audit persistence failed for %s conId %s', event.strategy_name, event.conid)
        task = self._loop.create_task(record())
        self._signal_audit_tasks.add(task)
        task.add_done_callback(self._signal_audit_tasks.discard)

    _signal_log: Optional[SignalLog] = None
    _signal_log_worker: Optional[ThreadPoolExecutor] = None

    def _log_signal(self, event):
        """For `mmr triggers` (``trader/data/signal_log.py``). On a thread of its own: neither a slow disk nor a
        busy analytics store holds it up, and it holds up nothing. ``None`` only opens the file."""
        def write():
            try:
                if self._signal_log is None:
                    self._signal_log = SignalLog(self.duckdb_path)
                if event is not None:
                    self._signal_log.append(event)
            except Exception:
                logging.exception('a signal is not in the signal log, and no trigger on it fires: %s', event)
        if self._signal_log_worker is None:
            self._signal_log_worker = ThreadPoolExecutor(1, 'signal-log')
        self._signal_log_worker.submit(write)

    def _start_callback_worker(self, strategy, deployment_config=None):
        from trader.strategy.callback_worker import StrategyCallbackWorker
        self._stop_callback_worker(strategy)
        if not hasattr(self, '_callback_workers'):
            self._callback_workers = {}
        limits = getattr(self, '_worker_limits', None) or worker_limits()
        worker = StrategyCallbackWorker(
            source_path=strategy._source_path, source_hash=strategy._source_hash,
            class_name=strategy.ctx.class_name, context=strategy.ctx,
            initial_state=strategy.state,
            # Initial bound only: every submit re-sizes it from the live
            # subscription count (``_callback_pending_bound``). A universe
            # read here fixed it at the universe's size AT WORKER START.
            max_pending=self._callback_pending_bound(strategy),
            deployment_config=deployment_config,
            # A worker that dies with NO callback in flight (idle child exit,
            # OOM between bars) has no per-work error to report through; this
            # is how the runtime still learns of it and moves the strategy to
            # ERROR instead of leaving it RUNNING with opening authority.
            on_fatal=lambda error, s=strategy: self._post_callback(self._callback_error, s, error),
            **limits,
        )
        try:
            worker.start()
            metadata = worker.wait_ready()
        except Exception:
            worker.stop()
            raise
        strategy.ctx.params = metadata['effective_params']
        strategy.ctx.effective_config_hash = metadata['effective_config_hash']
        # Register before the state becomes dispatchable: the tick loop reads
        # both without a lock, and a RUNNING strategy with no worker is the
        # shape the dispatcher must otherwise defer around.
        self._callback_workers[strategy.name] = worker
        strategy.state = StrategyState(metadata['state'])

    def _stop_callback_worker(self, strategy):
        worker = getattr(self, '_callback_workers', {}).pop(strategy.name, None)
        if worker is not None:
            worker.stop()

    def _post_callback(self, callback, strategy, value):
        loop = getattr(self, '_loop', None)
        if loop is None or loop.is_closed():
            # No service loop (tests, or a runtime torn down mid-report): the
            # state change must still land rather than be lost.
            callback(strategy, value)
            return
        loop.call_soon_threadsafe(callback, strategy, value)

    def _callback_result(self, strategy, result):
        if result.signal is not None and result.signal.action == Action.BUY:
            if self._deployment_generations.get(strategy.name) != result.generation:
                self._note_dropped_buy(strategy, result, 'its deployment generation was superseded')
                return
            if strategy.state != StrategyState.RUNNING:
                self._note_dropped_buy(
                    strategy, result,
                    f'the strategy is {getattr(strategy.state, "name", strategy.state)}, not RUNNING')
                return
            logged = getattr(self, '_dropped_buy_logged', None)
            if logged:
                # A BUY got through: a later drop for this strategy is news again.
                for key in [k for k in logged if k[0] == strategy.name]:
                    logged.discard(key)
        self._handle_signal(strategy, result.conid, result.signal, result.bar_ts)

    def _callback_error(self, strategy, error):
        if (self.get_strategy(strategy.name) is not strategy
                or self._deployment_generations.get(strategy.name) != error.generation):
            return
        strategy.state = StrategyState.ERROR
        self._revoke_opening(strategy)
        logging.error('strategy worker %s failed: %s: %s', strategy.name,
                      error.error_type, error.message)

    def _submit_auto_execution(self, strategy: Strategy, conId: int, signal, last_bar) -> None:
        """Flatten the signal + strategy config to primitives and enqueue for
        the auto-executor worker. Guards are evaluated on the worker so the
        skip decision lands in the persistent decision log."""
        ctx = strategy._context
        try:
            bar_size = strategy.bar_size
        except Exception:
            # An interval that cannot even be read is an unknown interval.
            bar_size = None
        # The mapping itself is pure and lives in signal_handoff: every field
        # the executor's gates read is decided there, and nowhere else.
        #
        # It takes the state as a VALUE, so ``strategy.state`` is read here,
        # before the mapping reads the signal. The inline code this replaced
        # read it later - after the strategy's name, the signal's action, the
        # session conversion, the three numbers and the two arming flags. What
        # is handed over is the same. What differs is which failure is reported
        # when reading the state raises AND one of those does too: the state's,
        # where it used to be the other's. ``Strategy.state`` is a plain
        # attribute, assigned in ``Strategy.__init__`` and by this runtime, so
        # for a strategy the runtime holds the read cannot raise.
        #
        # ``retired``: a worker's result can arrive after its deployment was
        # retired (an edit of its entry, removal from the file, an entry the
        # loader refuses). Its strategy object is then DISABLED like one the
        # operator disabled, and only this runtime can tell the two apart. The
        # executor closes a holding on the SELL of a strategy that is not
        # RUNNING, and skips that of a retired deployment as it always did
        # (owner decisions 36 and 22). Identity, never equality: nothing a
        # strategy object defines is asked.
        retired = any(strategy is one for one in list(getattr(self, '_retired_strategies', ())))
        work = build_signal_work(signal, ctx, strategy.state, conId, last_bar,
                                 name=strategy.name, bar_size=bar_size, retired=retired)
        self.auto_executor.submit_signal(work)

    def _dispatch_management_bar(self, strategy, conId, frame):
        if not hasattr(self, '_last_managed_bar'):
            self._last_managed_bar = {}
        key = (conId, strategy.name)
        last_bar = frame.index[-1]
        previous = self._last_managed_bar.get(key)
        if previous is None or last_bar > previous:
            if self._check_time_exit(strategy, conId, frame, last_bar):
                self._last_managed_bar[key] = last_bar

    def _refresh_management_contexts(self):
        records = self.auto_executor.managed_positions()
        contexts = {}
        taken_from_loaded = []
        for record in records:
            name, conid = record['strategy_name'], record['conid']
            seconds = record.get('bar_size_seconds')
            session_tz = record.get('session_tz')
            unrecorded = seconds is None or session_tz is None
            if seconds is None or session_tz is None:
                # The holding predates recorded exit policy. Its rule can only
                # run with the deployed strategy's real interval and session:
                # a default (one minute, UTC) executes a REAL reduction at the
                # wrong time. Use the loaded strategy's context, else defer.
                loaded = self.get_strategy(name)
                if loaded is None:
                    # Nothing is loaded under its name: its time exits are
                    # deferred - unless an EARLIER process wrote the interval
                    # and session it used into the holding's own record while
                    # its strategy was loaded (owner decision 58). A strategy
                    # that IS loaded is never overridden by that record.
                    recorded = self._policy_recorded_with(record, name)
                    if not recorded:
                        if recorded is None:    # () = on record, and a load under its name is still being tried
                            self._note_policy_unknown(name, conid)
                        continue
                    unrecorded = False
                    seconds = recorded[0] if seconds is None else seconds
                    session_tz = recorded[1] if session_tz is None else session_tz
                if seconds is None:
                    seconds = pd.Timedelta(BarSize.to_pandas_freq(loaded.bar_size)).total_seconds()
                if session_tz is None:
                    session_tz = (loaded.ctx.params or {}).get('SESSION_TZ') or 'America/New_York'
            bar_size = next((size for size in BarSize if size <= BarSize.Days1
                             and pd.Timedelta(BarSize.to_pandas_freq(size)).total_seconds() == seconds), None)
            if bar_size is None:
                logging.error('cannot recover exit policy for %s conId %s: invalid interval %r', name, conid, seconds)
                continue
            entry = pd.Timestamp(record['entry_bar_ts'])
            entry = entry.tz_localize('UTC') if entry.tz is None else entry.tz_convert('UTC')
            days = int(max(1, (pd.Timestamp.now(tz='UTC') - entry).days + 2))
            context = Strategy()
            context.install(StrategyContext(
                name=name, bar_size=bar_size, conids=[conid], universe=None,
                historical_days_prior=days, paper_only=False,
                storage=self.storage, universe_accessor=self.universe_accessor, logger=logging,
                params={'SESSION_TZ': session_tz},
            ))
            context.disable()
            contexts[(name, conid)] = context
            if (unrecorded and record.get('recorded_bar_size_seconds') is None
                    and record.get('recorded_session_tz') is None):     # one on record is never written again
                taken_from_loaded.append((name, conid, record.get('ownership_epoch'), seconds, session_tz))
            if (name, conid) not in getattr(self, '_managed_contexts', {}):
                self._invalidate_history(conid, bar_size)
        self._managed_contexts = contexts
        # Last, after the contexts are in place: it only reports.
        self._note_policy_known(records)
        # And after that: the interval and session this pass USED for a holding
        # that records none are the loaded strategy's, and are handed to the
        # executor to be written into the holding's record once (owner decision
        # 58), on ITS worker. Only values a context was built on get here -
        # never a default, never an entry that did not load. A later START in
        # which the strategy does not load then finds them recorded.
        record_exit_policy = getattr(self.auto_executor, 'record_exit_policy', None)
        if callable(record_exit_policy):        # an executor double that records nothing has none
            for handed in taken_from_loaded:
                record_exit_policy(*handed)

    def _policy_recorded_with(self, record, name: str):
        """(interval in seconds, session zone) written into the holding's own
        record by an EARLIER process while its strategy was loaded (owner
        decision 58) - or None, and the caller defers as it always did - or
        (), and the caller waits without a word for a load that is still being
        tried.

        Read ONLY where a pass would otherwise leave the holding with no time
        exit at all: the caller has found no strategy loaded under its name,
        and
        * the start-up load of strategy_runtime.yaml has returned (until then
          no strategy is loaded for ANY holding and nobody knows which will
          be: the holding waits, as before, for what loads);
        * this process has retired no deployment of that name (one it retired
          carries the rule of a holding on an instrument it declared itself,
          on ITS interval and session, and the deferral is said - as before);
        * no load under that name is in progress or still to be retried (a
          load that failed is tried again by the next reconcile passes, three
          attempts in all: the holding waits for the strategy that may load
          on them, as before, and the record is read once they are spent).
        So what a strategy loaded in this process declares, or declared, is
        never replaced by the record: used beside a loaded strategy, a record
        made on five-minute bars sent a time exit twelve minutes later than a
        strategy since redeployed on one-minute bars does.
        """
        seconds, session_tz = record.get('recorded_bar_size_seconds'), record.get('recorded_session_tz')
        if seconds is None or session_tz is None:
            return None
        if self.__dict__.get('_configuration_loaded_once') is False:
            return None
        for retired in list(getattr(self, '_retired_strategies', [])):
            try:
                if retired.name == name:
                    return None
            except Exception:
                return None     # a retired deployment that cannot be asked its name: defer, as before
        if name in getattr(self, '_loading_strategies', {}) or name in self._load_retry_pending():
            return ()
        return seconds, session_tz

    def _note_policy_unknown(self, name: str, conid: int) -> None:
        """Say, once per deferral, that a holding's time exits are deferred.

        REPORT ONLY: the caller has already decided to defer, and defers
        whatever this says. Two things decide WHEN it is said:

        Not while a service start has not loaded strategy_runtime.yaml yet
        (``_configuration_loaded_once`` is False - put up by ``_run_services``
        before it starts the management loop, taken down when its start-up
        load has returned). Until then no strategy is loaded for ANY holding,
        and nobody knows which will be: the line used to be said at every
        start for holdings whose strategy loaded a moment later. Nothing is
        marked as said meanwhile, so the first pass after the load says what
        is then true. A runtime nobody started as a service has no start-up
        load to wait for and says it at once.

        Once per (strategy, conId) until a strategy of that name is loaded
        again (``_note_policy_known`` takes the mark back): a later deferral -
        the entry removed, or edited into something that does not load - is
        said again. The mark used to stay for the life of the process.
        """
        if self.__dict__.get('_configuration_loaded_once') is False:
            return
        logged = getattr(self, '_policy_unknown_logged', None)
        if logged is None:
            logged = self._policy_unknown_logged = set()
        if (name, conid) in logged:
            return
        logged.add((name, conid))
        logging.error('exit policy for %s conId %s has no recorded interval/session and the strategy is not '
                      'loaded; time exits are deferred (redeploy the strategy or close the holding manually)',
                      name, conid)

    def _note_policy_known(self, records) -> None:
        """Take back the 'deferral was said' mark of every (strategy, conId)
        whose strategy is loaded, and say once that the deferral has ended for
        a holding that is still there. REPORT ONLY: it reads the marks, the
        loaded strategies and the executor's records, and decides nothing."""
        logged = getattr(self, '_policy_unknown_logged', None)
        if not logged:
            return
        held = {(record['strategy_name'], record['conid']) for record in records}
        for name, conid in list(logged):
            if self.get_strategy(name) is None:
                continue
            logged.discard((name, conid))
            if (name, conid) in held:
                logging.warning('exit policy for %s conId %s: strategy %s is loaded; its time exits are no longer '
                                'deferred (they are evaluated on that strategy\'s interval and session)',
                                name, conid, name)

    def _check_time_exit(self, strategy: Strategy, conId: int, frame, last_bar) -> bool:
        """If this (strategy, conid) has an open auto position, report the new
        bar so the executor can evaluate close_by_time / max_hold_bars.
        The worker durably accumulates completed bars after this entry epoch;
        the retained frame is only an observation window, not a lifetime count.
        Return False when admission fails so the same bar can be retried."""
        try:
            name = strategy.name or 'unknown'
            entry_ts = self.auto_executor.open_entry_bar(name, conId)
            if entry_ts is None:
                return True
            idx = frame.index
            # Persisted naive entry timestamps represent UTC instants.
            idx = self._utc_index(idx)
            entry = pd.Timestamp(entry_ts)
            entry = entry.tz_localize('UTC') if entry.tz is None else entry.tz_convert('UTC')
            observed = tuple(idx[idx > entry].unique().sort_values().to_pydatetime())
            ctx = getattr(strategy, '_context', None)
            exit_bar = _session_bar_ts(last_bar, getattr(ctx, 'params', None) if ctx else None)
            return self.auto_executor.submit_bar(
                name, conId, exit_bar, len(observed),
                entry_bar_ts=entry, observed_bar_timestamps=observed,
            ) is not False
        except Exception:
            logging.exception('time-exit check failed for %s conId %s',
                              getattr(strategy, 'name', '?'), conId)
            return False

    def on_ticker_error(self, ex: Exception):
        logging.error('StrategyRuntime ticker stream error: %s', ex, exc_info=True)

    def on_ticker_completed(self):
        logging.debug('StrategyRuntime.on_completed')

    def subscribe(self, strategy: Strategy, contract: Contract) -> None:
        """Route ``contract``'s ticks to ``strategy``, asking trader_service to
        publish them if nobody has yet.

        The two facts are tracked SEPARATELY, and that separation is the fix
        for a live outage. "Which strategies want this conId" is our state and
        survives anything; "trader_service is publishing this conId" is THEIR
        state and dies with their process. This used to key the publish request
        off the strategies dict, so after a trader_service restart every conId
        was still in the dict, no request was re-sent, and the feed stayed dead
        until strategy_service happened to restart too. See
        ``_note_trader_boot`` for how the restart is detected.
        """
        # Every reconcile pass comes here for every strategy and instrument:
        # TRACE when there is nothing new to do.
        new = strategy not in self.strategies.get(contract.conId, []) or contract.conId not in self._published_conids
        logging.log(LogLevels.DEBUG if new else TRACE,
                    'strategy_runtime.subscribe() contract: %s strategy: %s', contract, strategy)
        subscribers = self.strategies.setdefault(contract.conId, [])
        if getattr(contract, 'symbol', None):
            # conId -> symbol for signal audit rows, whether or not the IB
            # backfill ever ran for this instrument.
            self.__dict__.setdefault('_conid_symbols', {})[int(contract.conId)] = str(contract.symbol)
        if strategy not in subscribers:
            subscribers.append(strategy)
            self._ensure_lookback(contract.conId, strategy)
        if contract.conId not in self._published_conids:
            self._look_up_sessions(contract)
            self.trader_client.rpc().publish_contract(contract=contract, delayed=False)
            self._published_conids.add(contract.conId)

    @staticmethod
    def _look_up_sessions(contract: Contract) -> None:
        """Know the venue's calendar and the sessions around now before the
        instrument's first tick can come: the first look at a calendar takes
        most of a second, and the tick path would make it on the event loop.
        Never raises: a feed does not depend on it, and what is not known here
        is asked for again with the bar that needs it."""
        try:
            from trader.data.market_session import calendar_name_for, session_intervals
            name = calendar_name_for(contract.exchange, contract.primaryExchange)
            if name is None or contract.secType in ('CASH', 'CRYPTO'):
                return
            today = dt.datetime.now(dt.timezone.utc).date()
            for offset in range(-2, 3):         # today and the days beside it, on UTC's date and the venue's
                session_intervals(name, today + dt.timedelta(days=offset))
        except Exception as ex:
            logging.warning('could not look up the sessions of %s ahead of its first tick: %s: %s',
                            contract, type(ex).__name__, ex)

    def _note_trader_boot(self) -> bool:
        """Detect a trader_service RESTART and forget what it was publishing.

        Returns True when a restart was observed, so the caller knows this
        cycle's subscribe() calls are re-establishing a dead feed rather than
        doing nothing.

        A restart is invisible from here without this check: the RPC socket
        reconnects transparently, every call keeps working, and only the ticks
        stop. `mmr verify`'s tick_flow check and a `ticks_60s=0` pulse were the
        only signals, and neither self-heals — the 2026-07-27 outage ran 30
        minutes with both services reporting healthy, every strategy blind, and
        only the broker-side disaster stops still protecting the book.

        Unreadable status is NOT treated as a restart. Re-publishing every
        conId on a transient RPC failure would hammer trader_service with
        duplicate subscriptions on exactly the cycles it is least able to
        serve them.
        """
        try:
            status = self.trader_client.rpc().get_status()
        except (TimeoutError, ConnectionError) as ex:
            logging.debug('could not read trader_service status this cycle: %s', ex)
            return False
        except Exception as ex:
            # Deliberately broad, against the usual "let real bugs propagate"
            # rule. This check is what REPAIRS a dead feed; if it raises, the
            # reconcile body dies and nothing re-subscribes, which is strictly
            # worse than the outage it exists to fix. Logged at WARNING so it
            # cannot rot silently.
            logging.warning('trader_service boot check failed: %s', ex)
            return False
        boot_id = (status or {}).get('boot_id')
        if not boot_id:
            return False   # older trader_service; nothing to compare against

        previous, self._trader_boot_id = self._trader_boot_id, boot_id
        if previous == boot_id:
            return False

        # `previous is None` counts as a mismatch, and that is the whole point.
        # Normally there is nothing to discard, because a fresh process has
        # published nothing. But the two facts are learned INDEPENDENTLY, so
        # they can disagree: subscriptions can be published to instance A while
        # the first status read only succeeds against instance B, if
        # trader_service restarts inside our startup window. Then we hold
        # publishes we cannot attribute to the live process. Treating that as
        # "first read, nothing to compare" left the feed dead — observed on the
        # very first live test of this fix, which is why it is not written that
        # way. Unattributable publishes are re-sent; the cost is a duplicate
        # subscription, the alternative is silence.
        stale = len(self._published_conids)
        if stale:
            if previous is None:
                # Not a restart of the trader: this process's FIRST reading of
                # its boot id, taken after it had already published. The line
                # used to read "boot unknown -> <id> — its subscriptions died
                # with it", which sends whoever reads it looking for a trader
                # restart that did not happen (2026-11-16, 47 s after a
                # strategy_service restart).
                logging.warning(
                    'first reading of the trader_service boot id (%s) came after %d subscription(s) had '
                    'been published; they cannot be attributed to this trader process and are re-sent',
                    boot_id, stale)
            else:
                logging.warning(
                    'trader_service boot %s -> %s — its market-data subscriptions '
                    'died with it; re-subscribing %d conId(s)',
                    previous, boot_id, stale)
            self._published_conids.clear()
            return True

        logging.info('trader_service boot id is %s', boot_id)
        return False

    def subscribe_universe(self, strategy: Strategy, universe_name: str) -> None:
        logging.log(TRACE, 'strategy_runtime.subscribe_universe() universe: %s strategy: %s', universe_name, strategy)
        universe = self.universe_accessor.get(universe_name)

        for security in universe.security_definitions:
            self.subscribe(strategy, SecurityDefinition.to_contract(security))

    def _gauntlet_allows_arming(self, name: str, filepath: str, class_name: str) -> bool:
        """'No hash, no live' arm gate for auto_execute strategies: the
        current source hash must hold a PASS gauntlet record.

        Default is warn-only (the strategy still arms) so the live roster
        doesn't silently disarm on a restart before gauntlet records exist
        in this host's DB. Set ``MMR_GAUNTLET_ENFORCE=1`` to refuse arming
        — the strategy then loads DISARMED (auto_execute off), which keeps
        the executor able to close attributed positions but never open new
        ones. Every value other than unset, empty and '0' enforces
        (``gauntlet_enforced``); one that is not exactly '1' is also named,
        once per process, in an ERROR that says it was read as ON.
        """
        from trader.data.backtest_store import compute_strategy_hash
        from trader.data.gauntlet_store import GauntletStore

        switch = os.environ.get('MMR_GAUNTLET_ENFORCE', '')
        enforce = gauntlet_enforced(switch)
        code_hash = compute_strategy_hash(filepath)
        problem = ''
        last_pass_hash = None
        if not code_hash:
            problem = f'source {filepath!r} could not be hashed'
        else:
            duckdb_path = getattr(self, 'duckdb_path', '') or ''
            if not duckdb_path:
                problem = 'gauntlet store unavailable (no duckdb_path)'
            else:
                try:
                    store = GauntletStore(duckdb_path)
                    if store.has_pass(code_hash, class_name):
                        self._warn_gauntlet_edge(name, store, code_hash, class_name)
                        return True
                    latest = store.latest_pass_for_class(class_name)
                    last_pass_hash = latest.code_hash if latest else None
                    problem = 'no PASS gauntlet record for current hash'
                except Exception as ex:
                    problem = f'gauntlet store error: {type(ex).__name__}: {ex}'

        hash_pair = (f'current={code_hash or "<unhashable>"} '
                     f'last_pass={last_pass_hash or "<none>"}')
        hint = f'run: mmr strategies gauntlet {filepath} --class {class_name}'
        if enforce:
            if switch != '1':
                # ON, by a value other than the documented '1': 'true', '1 ',
                # 'false', a lone space. It enforces exactly as '1' does. What it
                # gets on top is this line, once per process for a value: whoever
                # wrote 'false' and meant off reads here why arming was refused,
                # and whoever meant on reads the spelling that says so. It is
                # said where the reading of the switch decides something - a
                # strategy that has its PASS was armed above, whatever the
                # switch holds, and nothing is said about the switch there.
                said = self.__dict__.setdefault('_gauntlet_switch_said', set())
                if switch not in said:
                    said.add(switch)
                    logging.error(
                        "MMR_GAUNTLET_ENFORCE=%r is read as ON: gauntlet enforcement is off only "
                        "when the variable is missing, empty or exactly '0', and every other value "
                        "enforces. Write exactly '1' to enforce without this line, or '0' for "
                        "warn-only (said once per process)", switch)
            logging.error(
                'refusing to arm auto_execute strategy %s: %s (%s) — loading '
                'DISARMED; %s', name, problem, hash_pair, hint)
            return False
        # Say what the switch HOLDS. Only '' (unset or empty) and '0' reach this
        # line: every other value enforces and has returned above. '0' is named,
        # as every set value was before the others began to enforce - this line
        # used to call a set switch 'unset', sending whoever read it to look for
        # a variable that was set all along.
        why = ('MMR_GAUNTLET_ENFORCE unset' if switch == '' else
               f"MMR_GAUNTLET_ENFORCE={switch!r} is not the exact string '1', so enforcement is OFF")
        logging.warning(
            'auto_execute strategy %s has no gauntlet PASS: %s (%s) — arming '
            'anyway (%s); %s', name, problem, hash_pair, why, hint)
        return True

    @staticmethod
    def _warn_gauntlet_edge(name: str, store, code_hash: str, class_name: str) -> None:
        """Log (never gate) when the PASS that arms ``name`` has no credible
        statistical edge — S4/S5 are record-only, so a PASS can carry DSR
        0.09. Purely additive: any error here is logged and swallowed so it
        can never change the arming decision already made by ``has_pass``."""
        try:
            from trader.data.gauntlet_store import assess_statistical_edge
            rec = store.latest_pass_for_hash(code_hash, class_name)
            if rec is None:
                return
            edge = assess_statistical_edge(rec.checks)
            if edge['edge_credible'] is False:
                logging.warning(
                    'auto_execute strategy %s is armed on gauntlet PASS #%s with NO '
                    'statistically credible edge (edge_credible=false): %s',
                    name, rec.id, ' | '.join(edge['warnings']))
        except Exception as ex:                           # noqa: BLE001
            logging.warning('could not assess gauntlet edge for %s: %s', name, ex)

    @_serialized_deployment
    def load_strategy(
        self,
        name: str,
        bar_size_str: str,
        conids: Optional[List[int]],
        universe: Optional[str],
        historical_days_prior: int,
        module: str,
        class_name: str,
        description: str,
        paper_only: bool = False,
        auto_execute: bool = False,
        params: Optional[Dict] = None,
        pyramid_max_adds: int = 0,
        trade_amount: float = 0.0,
        manifest: Optional[Dict] = None,
        recheck_arming: bool = False,
    ) -> None:
        """Load, or replace, the deployment of one entry.

        ``recheck_arming`` (owner decision 49, 2026-12-13: "Only enable or
        reload; the reconcile never arms by itself"). A deployment that asked
        for ``auto_execute`` and was loaded DISARMED because its source had no
        gauntlet PASS stays as it is for as long as its entry and source do not
        change: the unchanged-fingerprint return below comes before the gate.
        With ``recheck_arming=True`` - sent by ``enable_strategy`` and by a
        reload RPC that carries the argument (the operator's reload), never by
        the reconcile pass and never by the reload a deploy / undeploy confirms
        itself with - the gate is asked FIRST for such a deployment. Only on a yes is it replaced, by the
        ordinary load path (retired, a new instance, a new generation, armed);
        on a no this call is what it was. A deployment disarmed for its
        MANIFEST, or because it is named like the operator, is not re-examined.
        """

        if not name or not class_name or not module or not bar_size_str:
            raise ValueError('invalid config. need name, bar_size, class_name and module specified')

        # paper_only gate: refuse to load strategies marked paper_only when the
        # trader_service is bound to a live account. Routing is service-level
        # (one trader_service → one IB account), so this is the only place it
        # makes sense to enforce the flag.
        if paper_only and not self.paper_trading:
            existing = self.get_strategy(name)
            if existing is not None:
                self._retire_strategy(existing)
            logging.error(
                'refusing to load strategy %s: paper_only=True but trader_service '
                'is running in LIVE mode', name,
            )
            return

        strategies_dir = os.path.realpath(os.path.expanduser(self.strategies_directory))

        def resolve_module_path(filename) -> str:
            # Reject absolute paths and path traversal. Strategy modules must
            # live under ``strategies_directory`` — otherwise a malicious YAML
            # could load any .py on disk.
            requested = os.path.expanduser(filename)
            if os.path.isabs(requested):
                # Allow absolute paths only if they resolve inside strategies_dir
                filepath = os.path.abspath(requested)
            else:
                filepath = os.path.abspath(os.path.join(strategies_dir, requested))
                # Also accept a project-root-relative path like "strategies/foo.py"
                if not os.path.exists(filepath):
                    filepath = os.path.abspath(requested)

            filepath = os.path.realpath(filepath)
            if not filepath.startswith(strategies_dir + os.sep) and filepath != strategies_dir:
                raise ValueError(
                    f'strategy module {filename!r} resolves outside strategies '
                    f'directory {strategies_dir!r}; refusing to load'
                )

            if not os.path.exists(filepath):
                raise FileNotFoundError(f'strategy module not found: {filepath}')
            return filepath

        def load_class_from_file(filepath, classname):
            # Namespace the module key by the strategy NAME (unique) rather
            # than the filename, so two strategies with the same basename
            # (e.g. strategies/a/ma.py and strategies/b/ma.py) don't clobber
            # each other in sys.modules and reloads evict the previous copy.
            module_name = f'_mmr_strategy_{name}'
            sys.modules.pop(module_name, None)

            spec = importlib.util.spec_from_file_location(module_name, filepath)
            if not spec or not spec.loader:
                return None
            module = importlib.util.module_from_spec(spec)
            sys.modules[module_name] = module
            try:
                # Read current bytes directly. A same-second edit with an
                # unchanged length must not resurrect stale .pyc code.
                with open(filepath, 'rb') as source:
                    exec(compile(source.read(), filepath, 'exec'), module.__dict__)
            except Exception:
                sys.modules.pop(module_name, None)
                raise
            return getattr(module, classname, None)

        fingerprint: Optional[str] = None
        try:
            filepath = resolve_module_path(module)
            parsed_bar_size = BarSize.parse_str(bar_size_str)
            if parsed_bar_size in (BarSize.Weeks1, BarSize.Months1):
                raise ValueError('unsupported live bar interval: weekly/monthly bars are backtest-only')
            with open(filepath, 'rb') as source:
                source_hash = hashlib.sha256(source.read()).hexdigest()
            requested_config = dict(
                name=name, bar_size=bar_size_str, conids=conids or [], universe=universe,
                historical_days_prior=historical_days_prior, module=filepath,
                class_name=class_name, description=description, paper_only=paper_only,
                auto_execute=auto_execute, params=params or {},
                pyramid_max_adds=pyramid_max_adds, trade_amount=trade_amount,
                manifest=manifest, source_hash=source_hash)
            fingerprint = hashlib.sha256(json.dumps(
                requested_config, sort_keys=True, allow_nan=False).encode()).hexdigest()
            existing = self.get_strategy(name)
            previous_state = existing.state if existing is not None else None
            # Decision 49: the gate is asked BEFORE anything is retired, and
            # only for a deployment that is disarmed for want of a PASS. Its
            # answer is the one the load below uses: the gate is not asked a
            # second time for the same load.
            rechecked: Optional[bool] = None
            if (recheck_arming and auto_execute and existing is not None
                    and getattr(existing, '_disarmed_for', None) == 'gauntlet'):
                rechecked = self._gauntlet_allows_arming(name, filepath, class_name)
            if existing is not None:
                if getattr(existing, '_requested_fingerprint', None) == fingerprint and not rechecked:
                    return
                # Do this BEFORE imports/validation. Failed replacement cannot
                # leave the superseded opening authority alive.
                self._retire_strategy(existing)
            # A strategy named like the operator is never armed (BUG-254): its
            # orders would be grouped with the operator's and each could cancel
            # the other's stops. Loaded DISARMED, as for a refused gauntlet:
            # it opens nothing and still closes and protects what it holds.
            # Before the gauntlet, which would otherwise say "arming anyway"
            # about a strategy that is not armed. `mmr strategies deploy`
            # refuses the same names; this is the authoritative check, because
            # the YAML can be edited by hand.
            if auto_execute and named_like_the_operator(name):
                logging.error(
                    'refusing to arm auto_execute strategy %r: %s — loading DISARMED '
                    '(auto_execute stripped; it opens nothing and still closes what it holds)',
                    name, operator_name_reason(name))
                auto_execute = False
            # Gauntlet arm gate ("no hash, no live"): auto_execute needs a
            # PASS gauntlet record for the exact current source hash. The
            # CLI enforces this at deploy/enable, but the YAML can be
            # hand-edited and reconcile re-reads it — this is the
            # authoritative check.
            # Why this deployment is disarmed although its entry asked to be
            # armed: 'gauntlet' (no PASS - what `recheck_arming` re-examines),
            # 'manifest', or None.
            disarmed_for: Optional[str] = None
            if auto_execute and not (rechecked if rechecked is not None else
                                     self._gauntlet_allows_arming(name, filepath, class_name)):
                auto_execute = False
                disarmed_for = 'gauntlet'

            # Strategy manifest — validate the declared trading envelope BEFORE
            # arming. Reuse the gauntlet-disarm pattern: a bad manifest loads
            # the strategy DISARMED (auto_execute stripped) with a loud ERROR,
            # rather than silently defaulting to "unchecked". The subscription
            # set is the explicit conids plus any universe expansion — an
            # allowed conId must be within it.
            subscription_conids = set(int(c) for c in (conids or []))
            if universe and getattr(self, 'universe_accessor', None) is not None:
                try:
                    _u = self.universe_accessor.get(universe)
                    subscription_conids |= {
                        int(d.conId) for d in _u.security_definitions}
                except Exception:
                    # Universe expansion failure leaves the subscription set as
                    # the explicit conids; the allowed-conids check errs toward
                    # disarming (safe) rather than passing an unverifiable set.
                    logging.warning(
                        'manifest: could not expand universe %r for %s — '
                        'validating allowed_conids against explicit conids only',
                        universe, name)
            manifest_fields, manifest_disarm = _validate_manifest(
                manifest, subscription_conids, auto_execute)
            if manifest_disarm is not None:
                logging.error(
                    'strategy %s has an invalid manifest: %s — loading DISARMED '
                    '(auto_execute stripped, manifest ignored)', name, manifest_disarm)
                auto_execute = False
                disarmed_for = 'manifest'
                manifest_fields = {
                    'manifest_allowed_conids': None,
                    'manifest_direction': None,
                    'manifest_max_opens_per_day': None,
                    'manifest_max_opens_per_hour': None,
                }

            isolated = getattr(self, '_isolate_callbacks', False)
            class_object = Strategy if isolated else load_class_from_file(filepath, class_name)
            if not class_object:
                raise ValueError(f'class {class_name!r} not found in {filepath}')

            if isolated or (inspect.isclass(class_object) and issubclass(class_object, Strategy) and class_object is not Strategy):
                logging.debug('found implementation of Strategy {}'.format(class_object))
                if not isolated and class_object.on_prices is Strategy.on_prices:
                    raise ValueError(
                        'unsupported live dispatch capability: implement on_prices; '
                        'on_bar/on_panel are backtest-only APIs')

                instance = class_object()
                context = StrategyContext(
                    name=name,
                    bar_size=BarSize.parse_str(bar_size_str),
                    conids=conids if conids else [],
                    universe=universe,
                    historical_days_prior=historical_days_prior if historical_days_prior else 0,
                    paper_only=paper_only,
                    storage=self.storage,
                    universe_accessor=self.universe_accessor,
                    logger=logging,
                    module=module,
                    class_name=class_name,
                    description=description,
                    auto_execute=auto_execute,
                    pyramid_max_adds=pyramid_max_adds,
                    trade_amount=trade_amount,
                    manifest_allowed_conids=manifest_fields['manifest_allowed_conids'],
                    manifest_direction=manifest_fields['manifest_direction'],
                    manifest_max_opens_per_day=manifest_fields['manifest_max_opens_per_day'],
                    manifest_max_opens_per_hour=manifest_fields['manifest_max_opens_per_hour'],
                    params={},
                )
                instance.install(context)
                from trader.strategy.parameters import apply_param_overrides
                if isolated:
                    context.params = dict(params or {})
                else:
                    apply_param_overrides(instance, params)
                instance._source_path = filepath
                instance._source_hash = source_hash
                instance._requested_fingerprint = fingerprint
                setattr(instance, '_disarmed_for', disarmed_for)
                instance._requested_params = dict(params or {})
                # The full subscription set (explicit conids + universe
                # expansion) and the in-progress registration both feed
                # ``_declared_lookback_days`` so this strategy's history window
                # counts from now, not from its first subscribe() a tick later.
                setattr(instance, '_declared_conids', set(subscription_conids))
                if hasattr(self, '_loading_strategies'):
                    self._loading_strategies[name] = instance
                # Give the strategy a reference to the runtime for subscriptions
                instance.strategy_runtime = self

                # Restore the persisted enabled/disabled state so a runtime
                # enable/disable survives a service restart. Unset (None) leaves
                # the strategy INSTALLED, as before.
                # A disable that could not be saved yet is still the operator's
                # last instruction: it is what this load restores, whatever the
                # store says - the store says what was true BEFORE it.
                if name in getattr(self, '_pending_disables', ()):
                    persisted = False
                else:
                    persisted = self._load_enabled(name)
                if persisted is True:
                    instance.enable()
                elif persisted is False:
                    instance.disable()
                elif previous_state == StrategyState.RUNNING:
                    instance.enable()

                self._grant_generation(instance)
                # Kept so a later enable_strategy starts the worker with the same
                # deployment config (and so the same effective_config_hash).
                setattr(instance, '_deployment_config', dict(requested_config))
                if isolated and instance.state != StrategyState.DISABLED:
                    self._start_callback_worker(instance, requested_config)
                else:
                    # Non-isolated, or isolated but DISABLED: a disabled strategy
                    # gets no worker process (disable_strategy already stops it;
                    # starting one at load cost ~140MB per disabled strategy —
                    # 8 idle workers, ~1.1GB, on the paper roster). enable starts it.
                    context.effective_config_hash = hashlib.sha256(json.dumps(
                        {**requested_config, 'params': context.params, 'auto_execute': auto_execute},
                        sort_keys=True, allow_nan=False).encode()).hexdigest()

                self.strategy_implementations.append(cast(Strategy, instance))
                getattr(self, '_load_failures', {}).pop(name, None)
                for conid in conids or []:
                    if hasattr(self, '_hist_bars'):
                        self._invalidate_history(conid, context.bar_size)

        except Exception as ex:
            worker = getattr(self, '_callback_workers', {}).pop(name, None)
            if worker is not None:
                worker.stop()
            existing = self.get_strategy(name)
            if existing is not None:
                self._retire_strategy(existing)
            # Load failures used to be swallowed at DEBUG; a config typo could
            # silently disable a strategy. Log at ERROR with the cause so the
            # operator sees it, and schedule a bounded retry.
            self._note_load_failure(name, class_name, fingerprint, ex)
        finally:
            getattr(self, '_loading_strategies', {}).pop(name, None)

    def _note_load_failure(self, name: str, class_name: str, fingerprint: Optional[str], ex) -> None:
        """Record a failed load and decide whether reconcile should retry it.

        ``_reconcile_sync`` only re-runs the loader when the YAML mtime or a
        LOADED strategy's source hash changes, so a strategy that failed to
        load (e.g. the isolated worker missed its 60s init deadline on a busy
        host) stayed absent until an operator touched a file. Attempts are
        counted per name and reset when the requested fingerprint changes.
        """
        failures: Dict[str, Dict[str, Any]] = getattr(self, '_load_failures', None) or {}
        self._load_failures = failures
        record: Dict[str, Any] = failures.get(name) or {}
        if not record or (fingerprint and record.get('fingerprint') and record['fingerprint'] != fingerprint):
            record = {'attempts': 0, 'fingerprint': None}
        record['attempts'] = int(record.get('attempts') or 0) + 1
        record['fingerprint'] = fingerprint or record.get('fingerprint')
        # A worker's failure states its own kind in its text already.
        said = str(ex).strip()
        record['error'] = _error_words(ex) if isinstance(ex, BaseException) and not said.startswith(type(ex).__name__) else said
        failures[name] = record
        if record['attempts'] >= _MAX_LOAD_ATTEMPTS:
            logging.error('failed to load strategy %s (%s) after %d attempts — giving up until its YAML '
                          'entry or source changes: %s', name, class_name, record['attempts'], ex)
        else:
            logging.error('failed to load strategy %s (%s): %s — will retry on the next reconcile '
                          '(attempt %d/%d)', name, class_name, ex, record['attempts'], _MAX_LOAD_ATTEMPTS)

    def _unanswered_conids(self) -> Dict[str, List[str]]:
        loaded = {strategy.name for strategy in list(self.strategy_implementations)}
        unanswered: Dict[str, List[str]] = {}
        for name, written in sorted(self.__dict__.get('_declared_conids_unanswered') or ()):
            if name in loaded:
                unanswered.setdefault(name, []).append(written)
        return unanswered

    def not_loaded_warnings(self) -> List[str]:
        """One line per configured strategy that is not running because its load
        failed, for the reply to a reload: only the service's log said why."""
        return [not_loaded_warning(name, str(record.get('error') or 'see the strategy service log'))
                for name, record in sorted((self.__dict__.get('_load_failures') or {}).items())]

    def _say_refused_entries(self, refusal: StrategyEntriesRefused, file_mtime: float) -> None:
        """Name the entries ``config_loader`` refused, at ERROR, once per
        (file timestamp, refusal set): the loader runs again for a source that
        changed or a load that is retried, and meets the same entries."""
        key = (file_mtime, tuple(sorted(refusal.refused.items())))
        if self.__dict__.get('_refused_entries_said') == key:
            return
        self._refused_entries_said = key
        for name, reason in refusal.refused.items():
            logging.error(
                'strategy_runtime.yaml: entry %s is REFUSED (%s). Its deployment is retired - no new '
                'entries; the exits of what it holds stay - and every other entry of the file was '
                'applied (%d). It is offered again when the file changes.', name, reason, refusal.applied)

    def _load_retry_pending(self) -> List[str]:
        return sorted(name for name, record in getattr(self, '_load_failures', {}).items()
                      if record.get('attempts', 0) < _MAX_LOAD_ATTEMPTS)

    @_serialized_deployment
    def config_loader(self, config_file: str, recheck_arming: bool = False):
        """Apply strategy_runtime.yaml entry by entry.

        ``recheck_arming`` is handed to every ``load_strategy`` (owner decision
        49): True only for a reload RPC that carries it (the operator's own
        reload). The reconcile pass, the service's start and the reload a deploy / undeploy
        confirms itself with call this without it, so none of them arms a
        strategy that was loaded disarmed for want of a gauntlet PASS."""
        config_file = os.path.expanduser(config_file)
        logging.debug('loading config file {}'.format(config_file))
        # safe_load refuses Python-object tags — YAML-injection hardening.
        with open(config_file, 'r') as conf_file:
            config = yaml.safe_load(conf_file)
        # A file that cannot be attributed entry by entry is refused WHOLE:
        # nothing retired, nothing applied. That includes one that is empty,
        # comment-only or has lost its `strategies` key - it used to be a
        # WARNING and accepted as "nothing to do" while every strategy went on
        # trading. `strategies: []` is how everything is retired.
        if not isinstance(config, dict) or 'strategies' not in config:
            raise ValueError(
                'strategy config {} has no strategies list (nothing was applied or retired; '
                '`strategies: []` retires every strategy)'.format(config_file))
        entries = config['strategies']
        if not isinstance(entries, list) or any(not isinstance(e, dict) for e in entries):
            raise ValueError('strategies must be a list of mappings')
        names = [e.get('name') for e in entries]
        if any(not isinstance(n, str) or not n for n in names) or len(set(names)) != len(names):
            raise ValueError('strategy names must be nonempty and unique')
        for strategy in list(self.strategy_implementations):
            if strategy.name not in names:
                self._retire_strategy(strategy)
        # A failed load of an entry that is gone is nobody's: it was "retried" on
        # every reconcile for as long as the service ran.
        for gone in set(self.__dict__.get('_load_failures') or {}) - set(names):
            del self._load_failures[gone]
        # From here the file is applied entry by entry (owner decision 22). An
        # entry that cannot be offered to the loader is a REFUSED ENTRY: the
        # deployment loaded under its name is retired (it opens nothing; its
        # exits stay) and the entries behind it are applied all the same. An
        # entry that fails INSIDE the loader is the loader's, as before
        # (retired, a bounded retry, parked).
        refused: Dict[str, str] = {}
        applied = 0
        for strategy_config in entries:
            try:
                if not strategy_config.get('bar_size'):
                    raise ValueError(f"strategy {strategy_config['name']} requires bar_size")
                self.load_strategy(
                    name=strategy_config['name'],
                    bar_size_str=strategy_config['bar_size'],
                    conids=strategy_config.get('conids'),
                    universe=strategy_config.get('universe'),
                    historical_days_prior=strategy_config.get('historical_days_prior', 1),
                    module=strategy_config.get('module', ''),
                    class_name=strategy_config.get('class_name', ''),
                    description=strategy_config.get('description', ''),
                    paper_only=strategy_config.get('paper_only', False),
                    auto_execute=strategy_config.get('auto_execute', False),
                    params=strategy_config.get('params', {}),
                    pyramid_max_adds=int(strategy_config.get('pyramid_max_adds', 0) or 0),
                    trade_amount=float(strategy_config.get('trade_amount', 0.0) or 0.0),
                    manifest=strategy_config.get('manifest'),
                    recheck_arming=recheck_arming,
                )
                applied += 1
            except (ValueError, TypeError, OverflowError) as ex:
                name = strategy_config['name']
                refused[name] = str(ex) or type(ex).__name__
                existing = self.get_strategy(name)
                if existing is not None:
                    self._retire_strategy(existing)
                # Not a load that is waiting for a retry: it is offered again
                # when the file changes.
                getattr(self, '_load_failures', {}).pop(name, None)
        self._refused_entries = dict(refused)
        if refused:
            raise StrategyEntriesRefused(refused, applied)

    async def _reconcile(self):
        """Re-check config and subscriptions. Safe to call repeatedly (idempotent).

        The body is synchronous (blocking RPC to trader_service for config
        reload + per-conId resolve + per-contract publish). We offload the
        whole thing to a thread so the event loop stays responsive — a
        portfolio universe with ~10 conIds used to stall the loop for
        ~1s every 30s, which surfaced as an asyncio "slow callback"
        warning and stalled live ticker dispatch.
        """
        await asyncio.to_thread(self._reconcile_sync)
        # A strategy loaded by this reconcile (a deploy / reload RPC lands here
        # too) had its instruments marked pending; start their backfill now
        # rather than at the next 30 s tick. First attempts only: the bounded
        # retry of recorded failures stays on the loop's own cadence, so a
        # burst of reload RPCs cannot spend its attempts. Before the startup
        # pass has ended that pass owns everything pending.
        if self.__dict__.get('_backfill_startup_done'):
            try:
                self._schedule_backfill_retry(first_attempts_only=True)
            except Exception as ex:
                logging.error('could not schedule the history backfill: {}'.format(ex))

    def _reconcile_sync(self):
        """Synchronous reconcile body. Called from ``_reconcile`` via
        ``asyncio.to_thread``; safe to call directly from non-async contexts.

        However the pass ends - through its last line or with an exception -
        the LAST thing it does is write the disables that are still waiting
        to be saved (``_retry_pending_disables``). Last, so that nothing the
        store does can stand in front of the feed maintenance below."""
        try:
            # 1. Check for config file changes. If the YAML is mid-write when we
            # try to parse it, keep the old mtime so we retry on the next tick
            # rather than accepting a partial load.
            try:
                current_mtime = os.path.getmtime(self.strategy_config_file)
            except OSError:
                current_mtime = self._config_mtime

            source_changed = False
            for strategy in self.strategy_implementations:
                path = getattr(strategy, '_source_path', None)
                if path:
                    try:
                        with open(path, 'rb') as source:
                            source_changed |= hashlib.sha256(source.read()).hexdigest() != getattr(strategy, '_source_hash', None)
                    except OSError:
                        source_changed = True
            retry_names = self._load_retry_pending()
            if current_mtime != self._config_mtime or source_changed or retry_names:
                if current_mtime != self._config_mtime or source_changed:
                    logging.info('strategy config changed, reloading')
                else:
                    logging.info('retrying failed strategy load(s): %s', ', '.join(retry_names))
                try:
                    self.config_loader(self.strategy_config_file)
                except StrategyEntriesRefused as ex:
                    # The file IS applied: the refused entries are retired and
                    # named, and offered again when the file changes.
                    self._say_refused_entries(ex, current_mtime)
                    self._config_mtime = current_mtime
                except Exception as ex:
                    logging.error(
                        'failed to reload strategy config (will retry next cycle): %s', ex,
                    )
                    # Don't advance _config_mtime — re-try on next reconcile.
                else:
                    self._config_mtime = current_mtime
                # After a refusal the pass GOES ON, as after a clean reload:
                # the feeds of the loaded strategies and the holdings' exit
                # feeds do not wait for the file to be repaired, and a trader
                # that restarted meanwhile publishes nothing until it is asked
                # again.

            # 1b. A strategy loaded after startup (just now, or by a deploy RPC's
            # own config load) gets the same history backfill as one loaded at
            # startup, and is held on each instrument until it finishes. Planned
            # BEFORE the subscription below, i.e. before its first possible bar.
            # Only while a service is running a pass: otherwise nothing would ever
            # release the hold.
            if self.__dict__.get('_backfill_serving'):
                try:
                    self._plan_late_backfills()
                except Exception:
                    logging.exception('could not plan the history backfill of late-loaded strategies')

            # 2. Re-subscribe all strategies (idempotent — only conIds trader_service
            # is not already publishing trigger publish_contract). Checked FIRST so
            # that if trader_service restarted, this cycle's subscribe() calls
            # actually re-establish the feed instead of no-opping against stale
            # bookkeeping.
            self._note_trader_boot()
            # Only swallow the well-known transient failures (trader_service bouncing,
            # RPC timeout, socket not-yet-connected). Any other exception is a real
            # bug and should propagate to the run() error handler so it gets logged
            # at ERROR rather than silently masked at DEBUG.
            try:
                for strategy in self.strategy_implementations:
                    if strategy.conids:
                        for conId in strategy.conids:
                            security_definitions = self.trader_client.rpc().resolve_symbol(conId)
                            self._say_declared_conid(strategy, conId, security_definitions, reconciling=True)
                            # Only the row whose conId is the one declared
                            # (owner decision 58): never whatever answered.
                            security_definitions = self._exact_definitions(security_definitions, conId)
                            if security_definitions:
                                self.subscribe(strategy, SecurityDefinition.to_contract(security_definitions[0]))

                    if strategy.universe:
                        self.subscribe_universe(strategy, strategy.universe)
            except (TimeoutError, ConnectionError) as ex:
                logging.debug('reconciliation RPC failed (trader_service may be restarting): %s', ex)
            finally:
                # Also when the re-subscription above raised something else
                # (it still leaves the pass): a holding's exit feed does not
                # depend on the strategies' own subscriptions. The branch that
                # returned after a refused configuration asked for it before
                # it returned; without that branch this is the one place.
                self._restore_exit_feeds()
        finally:
            self._retry_pending_disables()

    @staticmethod
    def _exact_definitions(rows, conid) -> list:
        """The rows of a resolver's answer whose conId IS ``conid``, and no
        others (owner decision 58, 2026-12-13: "... and a row that is not the
        conId asked").

        The reconcile pass and the service's start used to subscribe a
        strategy to the FIRST row of the answer without comparing its conId
        with the one declared: a quoted conId is looked up as a TICKER, so
        ``conids: ["4391"]`` subscribed the strategy to - and with
        ``auto_execute`` let it buy - the Tokyo listing whose ticker is 4391
        instead of AMD (BUG-22). They subscribe what this returns, wherever
        the row stands in the answer; an answer holding no such row is "no
        definition" to them, and ``_say_declared_conid`` says what answered.

        A ``conid`` that is not an integer matches no row: only an integer is
        a conId (a ``bool`` is not one, and ``True == 1``).

        NOT used by the history backfill, deliberately: a holding has an exit
        feed of its own (``_restore_exit_feeds``) but no history backfill of
        its own, so the bars that formed while the service was down reach a
        holding on the row that answered only through the fetch its strategy
        makes for it, and ``max_hold_bars`` counts them
        (tests/test_runtime_conid_exits.py, part 2). Nothing trades on that
        fetch: no bar of the row reaches the strategy's code."""
        if type(conid) is not int:
            return []
        return [row for row in rows or [] if getattr(row, 'conId', None) == conid]

    def _say_declared_conid(self, strategy, declared, definitions, reconciling: bool = False) -> None:
        """Say, in THIS service's log, what the resolver answered for a conId a
        strategy declares, when the answer is not the instrument that was
        declared. REPORT ONLY: it decides nothing, changes no subscription and
        no backfill, and never raises - it is called inside the pass that
        maintains every feed, the exit feeds of the holdings included. Called
        by the three places that resolve a configured conId: the reconcile
        pass (``reconciling``), the service's start and the history backfill.

        NOTHING ANSWERS. In a reconcile pass, ERROR once per (strategy,
        declared value), and WARNING once when a row answers again (a row lost
        after that is a new finding). The pass used to skip it without a word:
        the strategy keeps running on its other instruments and never receives
        a bar for that one, and the only trace was a WARNING in
        trader_service's log, in another file and without the strategy's name.
        The start and the backfill have always said theirs; they add one line
        when the value is not an integer, which theirs cannot show.

        ANOTHER INSTRUMENT ANSWERS, or the value is not an integer. The
        resolver decides what a value means by its type - a quoted conId is
        looked up as a TICKER - so the answer may hold no row whose conId is
        the one declared (``_exact_definitions``). ERROR once per (strategy,
        declared value, conId that answered) per process, whichever place
        sees it first. The strategy is NOT subscribed to such a row (owner
        decision 58): it is handed none of its bars. The history backfill
        still fetches it, as before - the bars of a downtime reach a holding
        on that row through that fetch alone - and the loader still loads
        the entry: refusing it, and the same rule in the backfill, wait for a
        holding's own history backfill.

        The spellings that read as "no conIds at all" (0, false, an empty text,
        an empty mapping) never get here: nothing is asked for them."""
        try:
            name = getattr(strategy, 'name', None) or 'unknown'
            integer = type(declared) is int              # a bool is not a conId
            if integer:
                written = repr(declared)
            elif isinstance(declared, str):
                written = '"{}" (a text, not an integer: a text is looked up as a ticker)'.format(declared)
            else:
                written = '{!r} (a {}, not an integer)'.format(declared, type(declared).__name__)
            key = (name, repr(declared))
            unanswered = self.__dict__.setdefault('_declared_conids_unanswered', set())
            misanswered = self.__dict__.setdefault('_declared_conids_misanswered', set())
            if not definitions:
                if reconciling:
                    if key not in unanswered:
                        unanswered.add(key)
                        logging.error(
                            'strategy %s declares conId %s and the local catalogue has no row for it: it receives '
                            'no bars for it, and keeps running on its other instruments (said once; a row that '
                            'answers later is said too)', name, written)
                elif not integer and key + (None,) not in misanswered:
                    misanswered.add(key + (None,))
                    logging.error('strategy %s declares conId %s and the resolver answered with nothing '
                                  '(said once)', name, written)
                return
            if self._exact_definitions(definitions, declared):
                if key in unanswered:
                    unanswered.discard(key)
                    logging.warning(
                        'strategy %s declares conId %s and the local catalogue answers for it again: it is '
                        'subscribed from this pass on', name, written)
                return
            row = definitions[0]
            answered = getattr(row, 'conId', None)
            if key + (repr(answered),) in misanswered:
                return
            misanswered.add(key + (repr(answered),))
            same_number = isinstance(declared, float) and answered == declared
            logging.error(
                'strategy %s declares conId %s and the resolver answered with (conId %s, %s, %s): %s. The '
                'strategy is NOT subscribed to that row and is handed none of its bars; the history backfill '
                'still fetches it, as before (said once)',
                name, written, answered, getattr(row, 'symbol', '?'),
                getattr(row, 'primaryExchange', '') or getattr(row, 'exchange', '') or '?',
                'the same number, but a conId is written as an integer' if same_number else 'not that instrument')
        except Exception:
            logging.exception('could not say what a declared conId was answered with (nothing else is affected)')

    def _restore_exit_feeds(self) -> None:
        """Ask trader_service to publish the conId of EVERY holding the executor
        attributes to a strategy - whether or not a managed context could be
        built for it, whether or not anything is loaded under its name - by the
        exact catalogue row or not at all.

        A holding's time exit is evaluated on the bars of its instrument, so it
        goes out only while that feed ticks. The feed used to be asked for the
        managed CONTEXTS alone, by the reconcile pass alone, and not at all
        after a configuration that could not be reloaded: a holding whose
        strategy is not loaded rode on whichever loaded strategy happened to
        subscribe its instrument, and after a trader restart on nothing.

        A conId the trader is already publishing for this process is not asked
        again. A failure is said ONCE per (conId, cause) and tried again at the
        next pass; it never stops the other holdings' feeds.

        Nothing is taken away: a managed context that exists is asked for as
        it always was, also in the moment before the executor's own view lists
        its holding (the contexts are rebuilt from that view every second)."""
        said = self.__dict__.setdefault('_exit_feed_failures', set())
        holdings: Dict[int, str] = {}                    # conId -> the strategy it is attributed to
        managed_positions = getattr(getattr(self, 'auto_executor', None), 'managed_positions', None)
        if managed_positions is not None:
            try:
                for record in list(managed_positions()):
                    holdings.setdefault(record['conid'], record['strategy_name'])
            except Exception as ex:
                cause = '{}: {}'.format(type(ex).__name__, ex)
                if (None, cause) not in said:
                    said.add((None, cause))
                    logging.error('could not read the attributed holdings to restore their exit feeds: %s '
                                  '(said once per cause; tried again at the next reconcile pass)', cause)
        for (name, conid) in list(getattr(self, '_managed_contexts', {})):
            holdings.setdefault(conid, name)
        for conid, name in holdings.items():
            if conid in self._published_conids:
                continue
            try:
                definitions = self.trader_client.rpc().resolve_symbol(conid)
                exact = [sd for sd in definitions or [] if sd.conId == conid]
                from_ib = not exact
                if from_ib:
                    # No catalogue row (`portfolio` is emptied at every trader
                    # start; an operator can remove one): a holding's feed does
                    # not wait for it. IB is asked about exactly this conId and
                    # only its own definition of it is published.
                    definitions = self.trader_client.rpc().resolve_contract(Contract(conId=conid))
                    exact = [sd for sd in definitions or [] if sd.conId == conid]
                if not exact:
                    raise ValueError(f'no exact contract for managed conId {conid}')
                contract = SecurityDefinition.to_contract(exact[0])
                self._look_up_sessions(contract)
                self.trader_client.rpc().publish_contract(contract=contract, delayed=False)
                self._published_conids.add(conid)
                if from_ib:
                    logging.info("exit feed for %s conId %s: the conId is in no universe; published from IB's "
                                 'own definition of it', name, conid)
            except Exception as ex:
                cause = '{}: {}'.format(type(ex).__name__, ex)
                if (conid, cause) not in said:
                    said.add((conid, cause))
                    logging.error('could not restore exit feed for %s conId %s: %s (said once per cause; '
                                  'tried again at every reconcile pass)', name, conid, cause)
                continue
            # Asked for: a later outage of this feed is a new one, said again.
            said.difference_update({entry for entry in said if entry[0] == conid})

    async def _reconnect_historical_client(self):
        """Disconnect and reconnect the IB historical data client."""
        logging.info('reconnecting historical data IB client')
        try:
            self.historical_data_client.shutdown()
        except Exception:
            pass
        await self.historical_data_client.connect_async()

    @staticmethod
    def _try_get_exchange_calendar(security: Optional[SecurityDefinition]):
        """Best-effort lookup of an exchange_calendars Calendar for a security.

        Tries primaryExchange first (e.g. NASDAQ, ARCA) then falls back to
        the IB exchange field (often SMART, which has no calendar). Returns
        None if neither resolves — callers should treat None as "no
        calendar, skip the missing-range optimization and pull the full
        window."
        """
        if not security:
            return None
        # One shared lookup (IB venue aliases included): ARCA / AMEX / ISLAND
        # listings and every Toronto / Tokyo / Hong Kong name used to come back
        # None here, so priming re-pulled their whole window on every start.
        from trader.data.session_guard import calendar_for
        return calendar_for(security)

    async def _fetch_history_with_resume(
        self,
        security: SecurityDefinition,
        bar_size: BarSize,
        historical_days: int,
        strategy_name: str,
    ):
        """Fetch historical bars only for the date ranges not already in DuckDB.

        Mirrors the cache-aware pattern in data_service: ask TickStorage
        which calendar days inside the requested window are missing, then
        pull *just those* from IB and write the result back. This turns a
        90-day backfill on every strategy_service restart into a no-op
        once the local store is warm.

        Errors:
          * IBNoDataError    -> swallowed (logged at warning); some IB
                                contracts genuinely have no history.
          * IBConnectivityError -> propagated; caller decides whether to
                                reconnect and retry.
          * a failed store     -> every range is still attempted, then
                                RuntimeError: bars fetched but not stored
                                leave the instrument unprimed, so the caller
                                records it for the bounded retry (it was
                                logged at WARNING and counted as primed).
        """
        contract = SecurityDefinition.to_contract(security)
        # conId -> symbol for signal audit rows (they were stored symbol='').
        self.__dict__.setdefault('_conid_symbols', {})[int(security.conId)] = str(security.symbol)
        what_to_show = _whattoshow_for_contract(contract)

        tick_data = self.storage.get_tickdata(bar_size=bar_size)
        tz = security.timeZoneId or 'US/Eastern'
        # dateify() with timezone= returns a tz-aware dt.datetime even
        # when given a naive datetime or a dt.date.
        window_start = dateify(
            dt.datetime.now() - dt.timedelta(days=historical_days),
            timezone=tz, make_sod=True,
        )
        window_end = dateify(dt.datetime.now(), timezone=tz, make_eod=True)

        cal = await asyncio.to_thread(self._try_get_exchange_calendar, security)
        if cal is not None:
            try:
                # Off the loop: the coverage query costs ~0.25 s per instrument
                # and the startup pass asks it for every one in a row — 26
                # instruments held the loop (RPC server, tick intake, pulse)
                # for 8.3 s on 2026-11-14.
                date_ranges = await asyncio.to_thread(
                    tick_data.missing, security, cal,
                    date_range=DateRange(start=window_start, end=window_end),
                )
            except Exception as ex:
                logging.warning(
                    'tick_data.missing() failed for %s strategy %s: %s — '
                    'falling back to full-window pull',
                    security.symbol, strategy_name, ex,
                )
                date_ranges = [DateRange(start=window_start, end=window_end)]
        else:
            # No calendar -> can't compute trading-day gaps. Pull the full
            # window. tick_data.write() upserts so we still won't double-store.
            date_ranges = [DateRange(start=window_start, end=window_end)]

        if not date_ranges:
            logging.debug(
                'history cache hit for %s (%s, %sd) — skipping IB fetch',
                security.symbol, strategy_name, historical_days,
            )
            return

        store_errors: List[str] = []
        for dr in date_ranges:
            # tick_data.missing() returns DateRanges whose start/end are
            # bare dt.date objects (from exchange_calendars sessions.date)
            # — despite DateRange being type-annotated dt.datetime. The
            # IB worker expects tz-aware datetimes (it reads .tzinfo on
            # the input), so promote here before the call.
            dr_start = dateify(dr.start, timezone=tz, make_sod=True)
            dr_end = dateify(dr.end, timezone=tz, make_eod=True)
            try:
                df = await self.historical_data_client.get_contract_history(
                    security=contract,
                    what_to_show=what_to_show,
                    bar_size=bar_size,
                    start_date=dr_start,
                    end_date=dr_end,
                    # `contract` is a plain Contract (no timeZoneId): without
                    # this a non-US daily bar is keyed at New York midnight.
                    tz_info=tz,
                )
            except IBNoDataError as ex:
                logging.warning(
                    'no historical data for %s (%s) %s..%s strategy %s: %s',
                    security.symbol, security.conId,
                    dr.start, dr.end, strategy_name, ex,
                )
                continue

            if df is not None and len(df) > 0:
                try:
                    await asyncio.to_thread(tick_data.write, security, df)
                    self._invalidate_history(security.conId, bar_size)
                    logging.debug(
                        'wrote %d bars for %s (%s) strategy %s',
                        len(df), security.symbol, security.conId, strategy_name,
                    )
                except Exception as ex:
                    logging.warning(
                        'tick_data.write() failed for %s strategy %s: %s',
                        security.symbol, strategy_name, ex,
                    )
                    store_errors.append(f'{type(ex).__name__}: {ex}')

        if store_errors:
            raise RuntimeError(
                f'{len(store_errors)} of {len(date_ranges)} fetched range(s) could not be stored: '
                f'{store_errors[0]}')

    # ---- history backfill ------------------------------------------------

    def _backfill_state(self) -> 'tuple[set[tuple], Dict[tuple, Dict[str, Any]], set[tuple]]':
        """``(pending, failures, done)`` keyed by (conId, bar_size); created on
        demand so a runtime built without ``__init__`` behaves the same."""
        state = self.__dict__
        return (state.setdefault('_backfill_pending', set()),
                state.setdefault('_backfill_failures', {}),
                state.setdefault('_backfill_done', set()))

    def _backfill_due(self, conId: int, bar_size, days: Optional[int] = None) -> bool:
        """True while history for (conId, bar_size) is still expected to arrive:
        its first backfill attempt has not finished, or an attempt failed and
        the bounded retry has attempts left.

        False once it succeeded, once the retries are exhausted (the hold must
        end: a permanently held strategy would stop trading over a history
        problem it may not even depend on), and for an instrument nobody
        planned a backfill for.

        ``days`` is the window the asking strategy declares. An instrument
        already primed in this process can be planned again, for a strategy
        deployed later that declares MORE history; a strategy whose own window
        was primed is not waiting for that and is not held.
        """
        key = (conId, bar_size)
        if key not in getattr(self, '_backfill_pending', ()):
            record = getattr(self, '_backfill_failures', {}).get(key)
            if record is None or record.get('attempts', 0) >= _MAX_BACKFILL_ATTEMPTS:
                return False
        return days is None or days > self.__dict__.get('_backfill_days', {}).get(key, 0)

    def _note_backfill_hold(self, name: str, conId: int) -> None:
        """Say so ONCE per strategy (a universe strategy holds hundreds of conIds)."""
        logged = self.__dict__.setdefault('_backfill_hold_logged', set())
        if name in logged:
            return
        logged.add(name)
        logging.info('holding bars for strategy %s (first: conId %s) until the history backfill of each '
                     'instrument finishes or its retries are exhausted', name, conId)

    def _backfill_status(self) -> dict:
        pending, failures, done = self._backfill_state()
        return {
            'primed': len(done),
            'pending': sorted(int(key[0]) for key in list(pending)),
            'failed': [{
                'conid': int(key[0]),
                'bar_size': str(key[1]),
                'symbol': str(record.get('symbol', '')),
                'strategy': str(record.get('strategy', '')),
                'attempts': int(record.get('attempts', 0)),
                'gave_up': int(record.get('attempts', 0)) >= _MAX_BACKFILL_ATTEMPTS,
                'error': str(record.get('error', ''))[:300],
            } for key, record in list(failures.items())],
        }

    def _backfill_targets(self, strategies: Optional[List[Strategy]] = None) -> List[tuple]:
        """``(strategy, conId, SecurityDefinition | None)`` for every instrument a
        loaded strategy (or each of ``strategies``) is configured for. An
        explicit conId is resolved at fetch time, inside that instrument's own
        error handling; a universe that cannot be read costs that strategy its
        backfill, not the others'.
        """
        targets: List[tuple] = []
        for strategy in list(self.strategy_implementations if strategies is None else strategies):
            for conId in strategy.conids or []:
                targets.append((strategy, conId, None))
            if strategy.universe:
                try:
                    # SecurityDefinitions directly: _fetch_history_with_resume
                    # needs primaryExchange / timeZoneId for the calendar
                    # lookup; a bare Contract(conId=...) would not do.
                    definitions = list(self.universe_accessor.get(strategy.universe).security_definitions)
                except Exception as ex:
                    logging.error('could not read universe %s for strategy %s; its history is not '
                                  'backfilled: %s', strategy.universe, strategy.name, ex)
                    continue
                targets.extend((strategy, sd.conId, sd) for sd in definitions)
        return targets

    def _mark_backfill_pending(self) -> None:
        """Hold every instrument the startup backfill will visit from its FIRST
        bar, not from whenever the backfill happens to reach it. Called before
        the first subscription."""
        pending, failures, done = self._backfill_state()
        strategies = list(self.strategy_implementations)
        for strategy, conId, _ in self._backfill_targets(strategies):
            key = (conId, strategy.bar_size)
            if key not in failures and key not in done:
                pending.add(key)
        for strategy in strategies:
            setattr(strategy, '_backfill_planned', True)

    def _plan_late_backfills(self) -> None:
        """Plan the backfill of every strategy loaded since the last planning —
        one deployed AFTER startup — so its instruments go pending -> fetch ->
        release exactly like a startup strategy's, with the same bounded retry.

        Such a strategy used to be subscribed and dispatched bars straight
        away, with whatever the store already held (audit 2026-11-14, B7).

        An instrument already primed in this process with at least the window
        the late strategy declares needs nothing (its live bars kept forming
        whoever was subscribed). One primed with LESS is fetched again with the
        wider window; ``_backfill_due(days=...)`` then holds only the
        strategies still waiting for it. An instrument with a recorded failure
        is left to the bounded retry that already owns it (if that gave up, it
        stays given up until the service restarts, as for any strategy).
        """
        late = [strategy for strategy in list(self.strategy_implementations)
                if not getattr(strategy, '_backfill_planned', False)]
        if not late:
            return
        pending, failures, done = self._backfill_state()
        primed = self.__dict__.setdefault('_backfill_days', {})
        planned: Dict[tuple, str] = {}
        for strategy, conId, _ in self._backfill_targets(late):
            key = (conId, strategy.bar_size)
            if key in failures:
                continue
            if key in done and primed.get(key, 0) >= (strategy.historical_days_prior or 1):
                continue
            done.discard(key)
            pending.add(key)
            planned.setdefault(key, strategy.name or '?')
        for strategy in late:
            setattr(strategy, '_backfill_planned', True)
        if planned:
            logging.info('planned the history backfill of %d instrument(s) for strategies loaded after '
                         'startup (%s); they are held until it finishes or its retries are exhausted',
                         len(planned), ', '.join(sorted(set(planned.values()))))

    def _record_backfill_failure(self, key: tuple, strategy_name: str, security, ex) -> Dict[str, Any]:
        """Count one failed backfill attempt for ``key`` (bookkeeping only)."""
        _, failures, _ = self._backfill_state()
        record: Dict[str, Any] = failures.get(key) or {'attempts': 0, 'symbol': '', 'strategy': ''}
        record['attempts'] = int(record.get('attempts') or 0) + 1
        record['strategy'] = strategy_name or record.get('strategy', '')
        record['symbol'] = str(getattr(security, 'symbol', '') or record.get('symbol', '') or '')
        record['error'] = _error_words(ex) if isinstance(ex, BaseException) else str(ex)
        failures[key] = record
        return record

    def _note_backfill_failure(self, key: tuple, strategy_name: str, security, ex) -> None:
        """Record one instrument's failed backfill attempt and say whether it
        will be retried."""
        record = self._record_backfill_failure(key, strategy_name, security, ex)
        attempts = int(record['attempts'])
        conId, bar_size = key
        if attempts >= _MAX_BACKFILL_ATTEMPTS:
            logging.error(
                'history backfill for %s (conId %s, %s) strategy %s failed after %d attempts — giving up '
                'until the service restarts; its strategies now receive bars WITHOUT that history: %s',
                record['symbol'] or '?', conId, bar_size, record['strategy'] or '?',
                record['attempts'], record['error'])
        else:
            logging.error(
                'history backfill for %s (conId %s, %s) strategy %s failed: %s — the other instruments '
                'continue; the reconcile loop will retry (attempt %d/%d)',
                record['symbol'] or '?', conId, bar_size, record['strategy'] or '?',
                record['error'], record['attempts'], _MAX_BACKFILL_ATTEMPTS)

    def _retryable_backfills(self) -> List[tuple]:
        _, failures, _ = self._backfill_state()
        return [key for key, record in list(failures.items())
                if record.get('attempts', 0) < _MAX_BACKFILL_ATTEMPTS]

    def _charge_backfill_attempt(self, keys, reason, what: str) -> None:
        """A failure of the PASS, not of one instrument (IB unreachable, the
        startup pass giving up, a crashed retry): one failed attempt for each
        of ``keys``, and ONE log line however many there are.

        Charging all of them is what keeps the hold bounded for every
        instrument alike. Charging only the instrument the pass stopped on let
        the others wait their turn — two reconcile ticks per instrument ahead
        of them — while their strategies stayed held.
        """
        keys = list(keys)
        if not keys:
            return
        records = [self._record_backfill_failure(key, '', None, reason) for key in keys]
        gave_up = sum(1 for record in records if record['attempts'] >= _MAX_BACKFILL_ATTEMPTS)
        conids = ', '.join(str(key[0]) for key in keys[:20]) + (', ...' if len(keys) > 20 else '')
        logging.error(
            'history backfill %s for %d instrument(s) (conIds %s): %s — %d given up until the service '
            'restarts (their strategies now receive bars WITHOUT that history), %d left to the '
            'reconcile loop (at most %d attempts each)',
            what, len(keys), conids, records[0]['error'], gave_up, len(keys) - gave_up,
            _MAX_BACKFILL_ATTEMPTS)

    def _abandon_pending_backfills(self, reason: str, what: str = 'did not finish at startup') -> None:
        """A pass ended with instruments it never primed (IB unreachable
        through every reconnect, an unexpected error). Hand them to the
        reconcile loop's bounded retry rather than leave them pending — and
        their strategies held — forever."""
        pending, _, _ = self._backfill_state()
        self._charge_backfill_attempt(sorted(pending, key=str),
                                      reason or 'the pass did not reach it', what)
        pending.clear()

    async def get_historical_data(self, retry_failed: bool = False) -> None:
        """Backfill history for every instrument the loaded strategies use.

        One instrument's failure is ITS failure: logged at ERROR with the
        symbol and strategy, recorded for a bounded retry by the reconcile loop
        (``_MAX_BACKFILL_ATTEMPTS`` attempts in total), and the pass moves on.
        It used to end the pass — the first instrument raising meant no later
        one was attempted, and nothing ever retried. ``IBConnectivityError`` /
        ``ConnectionError`` still propagate from the startup pass
        (``_run_services`` reconnects and re-runs it; an instrument already
        primed is not fetched again).

        ``retry_failed=True`` is the reconcile-loop pass: only instruments
        with a recorded failure and attempts left are fetched, and a
        connectivity error ends the pass instead of propagating — charged to
        every instrument still waiting, since IB was unreachable for all.
        """
        pending, failures, done = self._backfill_state()
        targets = await asyncio.to_thread(self._backfill_targets)
        # One shared frame per (conId, bar_size): fetch it once per pass, with
        # the widest window any strategy declares for it.
        widest: Dict[tuple, int] = {}
        for strategy, conId, _ in targets:
            key = (conId, strategy.bar_size)
            widest[key] = max(widest.get(key, 0), strategy.historical_days_prior or 1)
        if not retry_failed:
            pending.update(key for key in widest if key not in failures and key not in done)

        attempted: set = set()
        for strategy, conId, security in targets:
            key = (conId, strategy.bar_size)
            if key in attempted:
                continue
            record = failures.get(key)
            if retry_failed:
                if record is None or record.get('attempts', 0) >= _MAX_BACKFILL_ATTEMPTS:
                    continue
            elif record is not None or key in done:
                # Failed: the reconcile loop owns the retry (a re-run of this
                # pass must not burn its attempts). Done: primed already.
                continue
            attempted.add(key)
            name = strategy.name or 'unknown'
            try:
                if security is None:
                    security_definitions = await asyncio.to_thread(self.trader_client.rpc().resolve_symbol, conId)
                    self._say_declared_conid(strategy, conId, security_definitions)
                    if not security_definitions:
                        logging.error('could not find security definition for conId {} for strategy {}'
                                      .format(conId, getattr(strategy, 'name', None) or strategy))
                        pending.discard(key)
                        failures.pop(key, None)
                        continue
                    security = security_definitions[0]
                await self._fetch_history_with_resume(
                    security=security,
                    bar_size=strategy.bar_size,
                    historical_days=widest[key],
                    strategy_name=name,
                )
            except (IBConnectivityError, ConnectionError) as ex:
                if not retry_failed:
                    raise
                self._charge_backfill_attempt(self._retryable_backfills(), ex, 'retry could not reach IB')
                try:
                    await self._reconnect_historical_client()
                except Exception as reconnect_ex:
                    logging.error('reconnect failed: {}'.format(reconnect_ex))
                return
            except Exception as ex:
                pending.discard(key)
                self._note_backfill_failure(key, name, security, ex)
                continue
            pending.discard(key)
            done.add(key)
            self.__dict__.setdefault('_backfill_days', {})[key] = widest[key]
            if failures.pop(key, None) is not None:
                logging.info('history backfill for %s (conId %s, %s) strategy %s succeeded on retry',
                             getattr(security, 'symbol', '?'), conId, strategy.bar_size, name)

        if retry_failed:
            # A recorded failure no loaded strategy is configured for any more
            # has nothing left to prime — and must not hold anything.
            for key in [k for k, r in failures.items()
                        if k not in widest and r.get('attempts', 0) < _MAX_BACKFILL_ATTEMPTS]:
                failures.pop(key, None)
        logging.debug('finished get_historical_data()')

    def _schedule_backfill_retry(self, first_attempts_only: bool = False) -> None:
        """Start ONE background pass when a failed backfill still has attempts
        left, or an instrument planned after startup has not been fetched yet
        (``first_attempts_only``: only for the latter). A task, not an await:
        an IB history fetch can take minutes and must delay neither the next
        reconcile nor the pulse (a pulse missing for two intervals reads as a
        wedged service)."""
        pending, _, _ = self._backfill_state()
        if not pending and (first_attempts_only or not self._retryable_backfills()):
            return
        task = getattr(self, '_backfill_task', None)
        if task is not None and not task.done():
            return
        self._backfill_task = asyncio.get_running_loop().create_task(
            self._retry_backfills(retry_failed=not first_attempts_only))

    async def _retry_backfills(self, retry_failed: bool = True) -> None:
        """One background pass: the bounded retry of recorded failures, then
        the FIRST attempt for instruments planned after startup. In that order,
        so an instrument that fails its first attempt here is retried on a
        later tick, not in the same breath."""
        if retry_failed and self._retryable_backfills():
            try:
                await self.get_historical_data(retry_failed=True)
            except Exception as ex:
                # Whatever broke, the retry stays BOUNDED: charge the attempt.
                logging.exception('history backfill retry pass failed')
                self._charge_backfill_attempt(self._retryable_backfills(), ex, 'retry pass crashed')
        pending, _, _ = self._backfill_state()
        if not pending:
            return
        error = ''
        try:
            await self.get_historical_data()
        except (IBConnectivityError, ConnectionError) as ex:
            error = _error_words(ex, 'IB not connected')
            try:
                await self._reconnect_historical_client()
            except Exception as reconnect_ex:
                logging.error('reconnect failed: {}'.format(reconnect_ex))
        except Exception as ex:
            logging.exception('history backfill pass for late-loaded strategies failed')
            error = '{}: {}'.format(type(ex).__name__, ex)
        # As at startup: whatever this pass did not prime becomes a recorded
        # failure with one attempt used, never something pending for ever.
        self._abandon_pending_backfills(error, 'did not finish for strategies loaded after startup')

    async def _management_loop(self):
        """Broker reconciliation/protection must not depend on signal code."""
        expected = asyncio.get_running_loop().time()
        while True:
            now = asyncio.get_running_loop().time()
            self._event_loop_lag_seconds = max(0.0, now - expected)
            try:
                self.auto_executor.submit_management()
                self._refresh_management_contexts()
            except Exception:
                logging.exception('independent position management submission failed')
            expected = asyncio.get_running_loop().time() + 1.0
            await asyncio.sleep(1)

    async def run(self):
        try:
            await self._run_services()
        finally:
            # The worker rechecks authority after sizing a proposal. Revoke
            # before the first await so neither queued nor still-sizing buys
            # can use the retired runtime's grant. Exits remain available.
            self._deployment_state()
            with self._deployment_lock:
                self._runtime_retired = True
                self._deployment_generations.clear()
            self._backfill_serving = False
            self._backfill_startup_done = False
            executor = getattr(self, 'auto_executor', None)
            if executor is not None:
                await asyncio.to_thread(executor.stop)
            for task_name in ('_management_task', '_backfill_task'):
                task = getattr(self, task_name, None)
                if task is not None:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            # A broker call may already have crossed the approval boundary.
            # The supervisor can replace us as soon as run() returns. Never
            # let that replacement reconcile a still-writable old journal.
            if isinstance(executor, AutoExecutor):
                while not await asyncio.to_thread(executor.wait_stopped, 5.0):
                    logging.warning('strategy_runtime: waiting for retiring executor to finish before replacement')
            audit_tasks = list(getattr(self, '_signal_audit_tasks', ()))
            if audit_tasks:
                _, pending = await asyncio.wait(audit_tasks, timeout=2)
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
            workers = list(getattr(self, '_callback_workers', {}).values())
            self._callback_workers = {}
            for worker in workers:
                await asyncio.to_thread(worker.stop)
            pool = getattr(self, '_history_pool', None)
            if pool is not None:
                pool.shutdown(wait=False, cancel_futures=True)
            if self._signal_log_worker is not None:
                self._signal_log_worker.shutdown(wait=False)
                self._signal_log_worker = None
            subscription = getattr(self, 'subscription', None)
            if subscription is not None:
                subscription.dispose()
            subscriber = getattr(self, 'zmq_subscriber', None)
            if subscriber is not None:
                subscriber.subscriber_close()
            server = getattr(self, 'zmq_strategy_rpc_server', None)
            if server is not None:
                await server.aclose()
            client = getattr(self, 'trader_client', None)
            if client is not None:
                await asyncio.to_thread(client.close)
            bus_client = getattr(self, 'zmq_messagebus_client', None)
            if bus_client is not None:
                await bus_client.disconnect()
            history = getattr(self, 'historical_data_client', None)
            if history is not None:
                history.shutdown()

    def _subscribe_at_start(self) -> None:
        """The start's subscriptions, one call to the trader after another: run
        in a thread. An error leaves the start as it always did."""
        # todo: i'm not sure the runtime should automagically subscribe here.
        # it's probably up to the strategy how they want to secure data
        for strategy in list(self.strategy_implementations):
            if strategy.conids:
                for conId in strategy.conids:
                    security_definitions = self.trader_client.rpc().resolve_symbol(conId)
                    if strategy not in self.strategy_implementations:
                        break               # retired by a reload meanwhile, which subscribes what replaced it
                    self._say_declared_conid(strategy, conId, security_definitions)
                    # Only the row whose conId is the one declared (owner
                    # decision 58): never whatever answered. An answer that
                    # holds only OTHER rows is said above and is not
                    # subscribed, and the strategy carries on with its other
                    # instruments, as in a reconcile pass. It is NOT put in
                    # ERROR for it: that stays what the start does when
                    # NOTHING answers - a strategy in ERROR is handed no bars
                    # at all, so its own SELL of what it holds would stop
                    # where it goes out today.
                    exact_definitions = self._exact_definitions(security_definitions, conId)
                    if exact_definitions:
                        self.subscribe(strategy, SecurityDefinition.to_contract(exact_definitions[0]))
                    elif security_definitions:
                        pass
                    else:
                        logging.error('could not find security definition for conId {} for strategy {}. Disabling strategy.'
                                      .format(conId, getattr(strategy, 'name', None) or strategy))
                        strategy.on_error(
                            Exception('could not find security definition for conId {} for strategy {}. Disabling strategy.'
                                      .format(conId, getattr(strategy, 'name', None) or strategy))
                        )

            if strategy.universe and strategy in self.strategy_implementations:
                self.subscribe_universe(strategy, strategy.universe)

    async def _run_services(self):
        logging.info('starting strategy_runtime')
        logging.debug('StrategyRuntime.run()')
        self._loop = asyncio.get_running_loop()
        # The management loop's passes begin before strategy_runtime.yaml is
        # loaded below. Until that load has returned no strategy is loaded
        # for any holding, and "its strategy is not loaded; time exits are
        # deferred" is not yet known to be true of one: the line waits for
        # the load (``_note_policy_unknown``). Only the line - what a pass
        # defers and what it exits is the same.
        self._configuration_loaded_once = False
        self._management_task = asyncio.create_task(self._management_loop())

        # Async setup that used to happen inside connect() via asyncio.run():
        # we now do it here so the tasks land on the real service loop and
        # actually get a chance to run.
        await self.zmq_messagebus_client.connect()
        await self.zmq_strategy_rpc_server.serve()

        await self.trader_client.connect()

        self.zmq_subscriber = TopicPubSub[Ticker](
            self.zmq_pubsub_server_address,
            self.zmq_pubsub_server_port,
        )

        logging.debug('subscribing to tick stream')
        observable = await self.zmq_subscriber.subscriber('ticker')
        self.observer = AutoDetachObserver(
            on_next=self.on_ticker_next,
            on_error=self.on_ticker_error,
            on_completed=self.on_ticker_completed
        )
        self.subscription = observable.subscribe(self.observer)

        # Track config mtime for change detection. Read BEFORE the load and the
        # history backfill: the RPC server is already serving, so a reload /
        # deploy can run ``_reconcile_sync`` while the backfill is still in
        # progress (it raised AttributeError when this was set afterwards), and
        # an edit made during the backfill must still read as a change.
        try:
            self._config_mtime = os.path.getmtime(self.strategy_config_file)
        except OSError:
            self._config_mtime = 0.0

        logging.debug('loading {} config file'.format(self.strategy_config_file))
        # A file or an entry the runtime refuses does not end the service
        # (owner decision 22): what could be applied is, and the loop below
        # is entered. A file refused WHOLE is offered again by every pass.
        try:
            await asyncio.to_thread(self.config_loader, self.strategy_config_file)
        except StrategyEntriesRefused as ex:
            self._say_refused_entries(ex, self._config_mtime)
        except Exception as ex:
            logging.error('failed to load strategy config at start (will retry next cycle): %s', ex)
            self._config_mtime = 0.0
        # From here a holding whose strategy is not loaded is one whose
        # strategy did not load: the next management pass says so.
        self._configuration_loaded_once = True

        # Every holding the executor attributes to a strategy gets its own exit
        # feed NOW - before the strategies' subscriptions and before the
        # history backfill, which can take minutes - and not from the first
        # reconcile pass thirty seconds after that backfill returns. It reads
        # the executor's own list of holdings: no managed context is needed.
        #
        # In a thread, like everything from here to the backfill: each is one
        # call to the trader after another, up to ten seconds each when it
        # does not answer, and the loop keeps the time exits, the tick intake
        # and the RPC server going meanwhile.
        await asyncio.to_thread(self._restore_exit_feeds)

        # Before any tick can be dispatched: hold every instrument whose
        # history the backfill below is about to fetch. From here on a
        # reconcile may plan (and hold) the instruments of a strategy loaded
        # later: a pass will run for them.
        self._backfill_serving = True
        await asyncio.to_thread(self._mark_backfill_pending)

        logging.debug('subscribing to streams for all conids')
        await asyncio.to_thread(self._subscribe_at_start)

        logging.debug('starting connection to IB for historical data')

        self.historical_data_client = IBHistoryWorker(
            self.ib_server_address,
            self.ib_server_port,
            self.strategy_runtime_ib_client_id + 1,
        )
        max_retries = 5
        backfill_error = ''
        for attempt in range(1, max_retries + 1):
            try:
                if not self.historical_data_client.connected:
                    await self.historical_data_client.connect_async()
                await self.get_historical_data()
                backfill_error = ''
                break
            except IBConnectivityError as ex:
                backfill_error = _error_words(ex, 'IB not connected')
                if attempt == max_retries:
                    logging.error('historical data failed after {} attempts, giving up: {}'.format(max_retries, ex))
                    break
                wait = min(2 ** attempt, 30)
                logging.warning('IB connectivity error (attempt {}/{}), retrying in {}s: {}'.format(
                    attempt, max_retries, wait, ex))
                try:
                    await self._reconnect_historical_client()
                except Exception as reconnect_ex:
                    logging.error('reconnect failed: {}'.format(reconnect_ex))
                await asyncio.sleep(wait)
            except ConnectionError as ex:
                backfill_error = _error_words(ex, 'IB not connected')
                if attempt == max_retries:
                    logging.error('IB not connected after {} attempts, giving up'.format(max_retries))
                    break
                wait = min(2 ** attempt, 30)
                logging.warning('IB not connected (attempt {}/{}), retrying in {}s'.format(
                    attempt, max_retries, wait))
                await asyncio.sleep(wait)
            except Exception as ex:
                backfill_error = '{}: {}'.format(type(ex).__name__, ex)
                logging.error('unexpected error fetching historical data: {}'.format(ex))
                break

        # Anything the startup pass never primed goes to the reconcile loop's
        # bounded retry (it used to be dropped for the life of the process).
        self._abandon_pending_backfills(backfill_error)
        self._backfill_startup_done = True

        # Stay alive and periodically reconcile subscriptions
        logging.info('entering reconciliation loop (30s interval)')
        while True:
            await asyncio.sleep(30)
            try:
                await self._reconcile()
            except Exception as ex:
                logging.error('reconciliation error: {}'.format(ex))
            try:
                self._schedule_backfill_retry()
            except Exception as ex:
                logging.error('could not schedule the history backfill retry: {}'.format(ex))
            self._log_pulse()
