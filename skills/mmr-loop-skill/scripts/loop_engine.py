"""MMR Trading Loop Engine — autonomous trading state machine for LLMVM.

This module provides the TradingLoop class which registers hooks into the
LLMVM runtime to create a continuous MONITOR → ANALYZE → PROPOSE → DIGEST
trading cycle.

Requires the 'mmr' skill to be loaded first (provides MMRHelpers).
"""

import asyncio
import json
import math
import time
from datetime import datetime
from zoneinfo import ZoneInfo
from llmvm_lite.llm import User
from llmvm_lite.llmvm_runtime import HookResult


# ---------------------------------------------------------------------------
# Default configuration
# ---------------------------------------------------------------------------

DEFAULT_CONFIG = {
    # Timing
    "scan_interval_seconds": 120,       # seconds between cycles
    "monitor_interval_seconds": 180,    # seconds between position monitor checks

    # Scanning
    "scan_presets": ["momentum", "mean-reversion", "breakout", "volatile", "gap-down"],
    "scan_num": 10,                     # ideas per scan

    # Thresholds for triggering analysis
    "position_move_pct": 0.015,         # 1.5% move triggers deeper analysis
    "daily_pnl_alert_pct": 0.02,        # 2% daily portfolio loss triggers alert

    # Risk
    "risk_hhi_warning": 0.15,           # HHI above this triggers warning

    # Context management
    "compact_after_cycle": True,        # compact context after each DIGEST phase

    # Location for IB-path scanning (empty = use Massive/US default)
    "location": "",                     # e.g. "STK.AU.ASX" for ASX stocks
    "tickers": [],                      # explicit tickers for IB path scanning
    "exchange": "",                     # exchange hint for proposals
    "currency": "",                     # currency hint for proposals

    # Position monitor defaults
    "monitor_stop_pct": -1.5,           # default stop-loss % for tracked positions
    "monitor_add_pct": 2.0,             # default add-to-position % threshold
}


# ---------------------------------------------------------------------------
# Position monitor: what is a number, a current price, a record that can be
# evaluated
# ---------------------------------------------------------------------------

def _finite_number(value):
    """``value`` as a float when it is a finite number, else None.

    A number is what ``float()`` reads - an int, a float, numeric text - with
    one exception: a bool. ``float(True)`` is 1.0, and neither a quote whose
    ``last`` is ``true`` nor a record whose ``entry`` is ``True`` is a price of
    1.00. None, NaN, the infinities, text that is not a number and containers
    are not finite numbers.
    """
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _current_price(quote):
    """The price a position is judged on, from one snapshot row: the last
    trade, else the bid - each only when it is a finite number above zero.
    None when the row has neither.

    Never ``close``: in a snapshot that is the PREVIOUS session's close, for
    both quote sources (tests/test_snapshot_schema.py), so a position with no
    trade yet today used to be judged on yesterday's price. A zero and IB's
    "no quote" marker (-1) are not prices either.
    """
    for field in ("last", "bid"):
        price = _finite_number(quote.get(field))
        if price is not None and price > 0:
            return price
    return None


def _position_problem(pos):
    """Why a tracked record cannot be evaluated whatever its price is - or
    None when it can.

    Two things make the arithmetic meaningless: a side that is not exactly
    LONG or SHORT (anything else used to be read as a short) and an entry
    that is not a finite number above zero (0 divides by zero). The
    thresholds are not asked about here: they are read where the check
    compares the position's move with them (``_threshold``).

    This is asked at every check because nothing is asked before it:
    ``track_position`` stores what it is given (``"BUY"`` for a side, an entry
    of 0), and a record can be written straight into ``_state``.
    """
    if not isinstance(pos, dict):
        return "the record is not a dict"
    side = pos.get("side")
    if side not in ("LONG", "SHORT"):
        return f"side {side!r} is not LONG or SHORT"
    entry = _finite_number(pos.get("entry"))
    if entry is None or entry <= 0:
        return f"entry {pos.get('entry')!r} is not a finite number above 0"
    return None


def _threshold(value):
    """A stored threshold as what a position's move is compared with - or
    None when it is nothing a move can be compared with.

    A number is compared as the number it is, as it was before the monitor
    was repaired: its sign is not judged (``stop_pct`` 0, a break-even
    alert, keeps its alert), and neither is an infinity, a NaN or a bool -
    the comparison is defined for each. A target of ``float("inf")``, which
    ``track_position`` stores like any other float, is never reached (a
    position tracked with a stop only); a stop of ``float("-inf")`` never
    fires; a NaN is never crossed; ``True`` compares as 1; an integer too
    large for a float is compared as it stands. Whether such a threshold
    should be named instead is undecided
    (tests/test_loop_engine_judgement.py, "decision needed"), so the
    answer is the old check's.

    Text that spells a number is read as that number ("nan" and "inf" as
    what they spell); the old comparison raised on text. None, text that
    spells no number and a container are no thresholds: None.
    """
    try:
        return float(value)
    except OverflowError:
        return value
    except (TypeError, ValueError):
        return None


class TradingLoop:
    """Autonomous trading loop state machine.

    Usage in LLMVM:
        await load_skill("mmr-skill", "all")
        await load_skill("mmr-loop-skill", "all")
        await TradingLoop.start()
    """

    # Class-level state (persists across helpers blocks)
    config = dict(DEFAULT_CONFIG)
    _state = {
        "running": False,
        "cycle": 0,
        "phase": "IDLE",
        "preset_index": 0,
        "last_cycle_time": 0,
        "last_monitor_time": 0,
        "last_summary": "",
        "tracked_positions": {},  # symbol -> {"side": "LONG", "entry": 50.15, "qty": 100, "stop_pct": -1.5, "add_pct": 2.0}
    }

    @classmethod
    async def start(cls):
        """Start the trading loop by registering hooks."""
        if cls._state["running"]:
            print("Trading loop is already running.")
            return

        cls._state["running"] = True
        cls._state["cycle"] = 0
        cls._state["phase"] = "WAITING"
        cls._state["last_cycle_time"] = 0  # trigger immediately
        cls._state["last_monitor_time"] = 0
        cls._state["preset_index"] = 0

        # Single hook on both triggers. After an on_complete hook fires,
        # llmvm's hook_context.trigger stays as "on_complete" for subsequent
        # iterations (never reset to "pre_llm_call"). Register on both to
        # ensure the hook fires regardless.
        register_hook(
            "mmr_trading_loop",
            cls._loop_hook,
            "MMR trading loop — schedules cycles, sleeps between them",
            triggers={"pre_llm_call", "on_complete"},
        )

        print(f"Trading loop started. Scan interval: {cls.config['scan_interval_seconds']}s, "
              f"Monitor interval: {cls.config['monitor_interval_seconds']}s")
        print(f"Presets: {', '.join(cls.config['scan_presets'])}")
        if cls._state["tracked_positions"]:
            print(f"Monitoring {len(cls._state['tracked_positions'])} position(s): "
                  f"{', '.join(cls._state['tracked_positions'].keys())}")
        print("Say 'stop' to end the loop. Proposals require your approval.")

    @classmethod
    async def stop(cls):
        """Stop the trading loop and unregister hooks."""
        cls._state["running"] = False
        cls._state["phase"] = "STOPPED"
        try:
            unregister_hook("mmr_trading_loop")
        except Exception:
            pass
        print(f"Trading loop stopped after {cls._state['cycle']} cycles.")

    @classmethod
    async def status(cls):
        """Return current loop status."""
        return {
            "running": cls._state["running"],
            "cycle": cls._state["cycle"],
            "phase": cls._state["phase"],
            "next_preset": cls.config["scan_presets"][
                cls._state["preset_index"] % len(cls.config["scan_presets"])
            ] if cls.config["scan_presets"] else "none",
            "scan_interval": cls.config["scan_interval_seconds"],
            "monitor_interval": cls.config["monitor_interval_seconds"],
            "tracked_positions": len(cls._state["tracked_positions"]),
            "tracked_symbols": list(cls._state["tracked_positions"].keys()),
            "last_summary": cls._state["last_summary"],
        }

    @classmethod
    async def _loop_hook(cls, ctx):
        """Unified hook: if it's cycle time, inject the cycle prompt.
        The tracked positions are checked at the start of every cycle and,
        between cycles, whenever the monitor's interval is up.
        If nothing is due, actually sleep in the hook (no LLM turn wasted)."""
        if not cls._state["running"]:
            return HookResult()

        # If the user typed something (interrupt + new instruction), let the
        # LLM respond immediately instead of sleeping through it.
        if ctx.messages:
            last_msg = ctx.messages[-1]
            if isinstance(last_msg, User):
                msg_id = id(last_msg)
                if msg_id != cls._state.get("_last_user_msg_id"):
                    content = str(last_msg)
                    # Ignore messages injected by this hook
                    if not content.startswith("[Trading Loop]") and not content.startswith("[Position Monitor]"):
                        cls._state["_last_user_msg_id"] = msg_id
                        print(f"[loop] User instruction detected — giving LLM a turn")
                        return HookResult(continue_loop=True)

        now = time.time()
        cycle_elapsed = now - cls._state["last_cycle_time"]
        cycle_interval = cls.config["scan_interval_seconds"]

        monitor_elapsed = now - cls._state["last_monitor_time"]
        monitor_interval = cls.config["monitor_interval_seconds"]

        cycle_due = cycle_elapsed >= cycle_interval

        # The position check: at the start of every cycle, and between cycles
        # when the monitor's interval is up. Only a check that was MADE
        # restarts the monitor's clock. A due cycle used to restart it and
        # check nothing (its prompt asks for no quote of a tracked position),
        # so the check was made only after a whole monitor interval without a
        # cycle: with the shipped 120 s / 180 s, never. It is made before the
        # cycle is counted, so a hook cancelled here has not used the cycle up.
        monitor_message = None
        if cls._state["tracked_positions"] and (cycle_due or monitor_elapsed >= monitor_interval):
            cls._state["last_monitor_time"] = time.time()
            try:
                alerts = await cls._check_tracked_positions()
            except Exception as ex:
                # The check is written not to raise. If it does all the same,
                # the model must still be told that no stop was looked at: an
                # exception that leaves the hook injects nothing, on this pass
                # and on every later one.
                tracked = ", ".join(str(symbol) for symbol in cls._state["tracked_positions"])
                alerts = [
                    "MONITORING DEGRADED: the position check failed "
                    f"({type(ex).__name__}: {ex}) — stop-loss/target checks were "
                    f"SKIPPED for {tracked or 'every tracked position'} this cycle. "
                    "Verify prices manually."
                ]
            if alerts:
                alert_text = "\n".join(alerts)
                monitor_message = User(
                    f"[Position Monitor] {len(alerts)} alert(s) detected:\n\n"
                    f"{alert_text}\n\n"
                    f"Review these alerts and take action if needed. "
                    f"Use `await MMRHelpers.propose(...)` to create proposals. "
                    f"Be concise — save context."
                )

        # Priority 1: Full cycle is due
        if cycle_due:
            cls._state["cycle"] += 1
            cls._state["last_cycle_time"] = time.time()
            cycle_num = cls._state["cycle"]

            preset = cls.config["scan_presets"][
                cls._state["preset_index"] % len(cls.config["scan_presets"])
            ] if cls.config["scan_presets"] else "momentum"
            cls._state["preset_index"] += 1

            tracked = cls._state["tracked_positions"]
            tracked_str = f" | tracking {len(tracked)}: {', '.join(tracked.keys())}" if tracked else ""
            print(f"[loop] ▶ Cycle {cycle_num} starting — preset: {preset}{tracked_str}")

            prompt = cls._build_cycle_prompt(cycle_num, preset)

            # The cycle's prompt first, as it always was; what its position
            # check found, if anything, after it.
            return HookResult(
                inject=[User(prompt)] + ([monitor_message] if monitor_message else []),
                continue_loop=True,
            )

        # Priority 2: A position check between cycles found something
        if monitor_message:
            return HookResult(inject=[monitor_message], continue_loop=True)
        # No alerts — fall through to sleep

        # Not time for anything — actually sleep in the hook instead of
        # wasting an LLM turn with a "run this sleep code" prompt.
        next_cycle_in = cycle_interval - cycle_elapsed
        next_monitor_in = monitor_interval - monitor_elapsed if cls._state["tracked_positions"] else next_cycle_in
        next_event_in = min(next_cycle_in, next_monitor_in)
        sleep_time = min(next_event_in, 30)  # sleep up to 30s at a time

        # Build a status line with context
        cycle_num = cls._state["cycle"]
        next_preset = cls.config["scan_presets"][
            cls._state["preset_index"] % len(cls.config["scan_presets"])
        ] if cls.config["scan_presets"] else "momentum"
        last = cls._state.get("last_summary", "")
        parts = [f"[loop] ⏳ Cycle {cycle_num + 1} in {int(next_cycle_in)}s (preset: {next_preset})"]
        if last:
            parts.append(f"  Last: {last}")
        print("\n".join(parts))

        await asyncio.sleep(sleep_time)
        return HookResult(continue_loop=True)

    @classmethod
    def _build_cycle_prompt(cls, cycle_num, preset):
        """Build the instruction prompt for a cycle."""
        loc = cls.config.get("location", "")
        tickers = cls.config.get("tickers", [])
        exchange = cls.config.get("exchange", "")
        currency = cls.config.get("currency", "")
        move_threshold = cls.config.get("position_move_pct", 0.015)

        prompt = f"""[Trading Loop] Cycle {cycle_num} — {datetime.now().strftime('%H:%M:%S')}

Run the trading cycle. Follow these phases IN ORDER. Be concise — save context.

## PHASE 0: PRE-FLIGHT
```python
status = await MMRHelpers.status()
if status.get("error") or status.get("timed_out"):
    print("trader_service unreachable — skipping to DIGEST")
elif not status.get("data", {{}}).get("connected"):
    print("trader_service not connected — skipping to DIGEST")
elif status.get("data", {{}}).get("ib_upstream_connected") == False:
    print(f"IB Gateway not connected to IBKR: {{status['data'].get('ib_upstream_error', 'unknown')}}")
    print("Cannot resolve, snapshot, or trade — skipping to DIGEST")
else:
    print(f"Connected: {{status['data'].get('account', '?')}}")
```

If pre-flight fails, skip directly to PHASE 4 (DIGEST) with a note about the failure. Do NOT attempt portfolio, snapshot, or trading calls.

## PHASE 1: MONITOR
```python
snap = await MMRHelpers.portfolio_snapshot()
diff = await MMRHelpers.portfolio_diff()
hours = await MMRHelpers.market_hours()
print(json.dumps({{"pnl": snap["data"]["daily_pnl"], "positions": snap["data"]["position_count"], "top_mover": snap["data"]["movers"][0] if snap["data"]["movers"] else None, "warnings": snap["data"].get("warnings")}}, indent=2))  # null = not known yet, see warnings
print(f"Changes: {{len(diff['data']['changed'])}} moved, {{len(diff['data']['new'])}} new, {{len(diff['data']['removed'])}} removed, {{diff['data']['unchanged_count']}} flat")
print(hours)
```

Note: The current date/time is {datetime.now(ZoneInfo('America/New_York')).strftime('%a %Y-%m-%d %H:%M')} in New York and {datetime.now(ZoneInfo('Australia/Sydney')).strftime('%a %Y-%m-%d %H:%M')} in Sydney (host clock: {datetime.now().astimezone().strftime('%a %H:%M %Z')}). Sydney is ~14-16 hours AHEAD of New York (DST-dependent) — when it's Sunday evening in the US, it's Monday in Australia and ASX may be OPEN. Check the market_hours output for actual status.

If ALL positions are unchanged AND no relevant markets are open, skip to PHASE 4 (DIGEST) with "No action — markets closed."

If any position moved >{move_threshold:.1%}, note it for deeper analysis.

## PHASE 2: ANALYZE
Run these sequentially (DuckDB single-writer lock):
1. `await MMRHelpers.portfolio_risk()` — check warnings, HHI, group budgets
2. `await MMRHelpers.session_status()` — check remaining_positions capacity
3. `await MMRHelpers.proposals()` — the proposals already PENDING"""

        if loc and tickers:
            tickers_str = json.dumps(tickers)
            prompt += f"""
4. `await MMRHelpers.ideas("{preset}", location="{loc}", tickers={tickers_str}, num={cls.config['scan_num']})` — scan for ideas"""
        elif tickers:
            tickers_str = json.dumps(tickers)
            prompt += f"""
4. `await MMRHelpers.ideas("{preset}", tickers={tickers_str}, num={cls.config['scan_num']})` — scan for ideas"""
        else:
            prompt += f"""
4. `await MMRHelpers.ideas("{preset}", num={cls.config['scan_num']})` — scan for ideas"""

        prompt += f"""

Analyze results:
- Flag positions that moved significantly
- Note any risk warnings (concentration, group over-budget, correlated clusters)
- Identify actionable ideas from the scan (score > 6, not already held, no PENDING proposal for it on the same side)
- If remaining_positions = 0, do NOT propose new positions

## PHASE 3: PROPOSE
For each actionable idea, create a proposal **sequentially** (do NOT use asyncio.gather — DuckDB allows only one writer at a time):
```python
result = await MMRHelpers.propose(symbol, "BUY", confidence=X,
    reasoning="...", group="...", source="llm\""""

        if exchange:
            prompt += f',\n    exchange="{exchange}"'
        if currency:
            prompt += f',\n    currency="{currency}"'

        prompt += """)
# result["data"]["proposal_id"] and result["data"]["sizing_result"]["reasoning"]
# result["data"]["pending_duplicates"]: the same trade was already pending — say so in the DIGEST
```

Set confidence based on signal strength: scan score 8+/10 → 0.8, 6-8 → 0.6, <6 → skip.
Include the scan preset and key indicators in reasoning.
Tag with appropriate group if one exists.

Skip PROPOSE entirely if: no actionable ideas, at position limit, or risk warnings suggest reducing exposure.
"""

        prompt += f"""## PHASE 4: DIGEST
Write a ONE-LINE summary, then compact:
```python
_cycle = {cycle_num}
_preset = "{preset}"
summary = f"Cycle {{_cycle}} — [key finding]. [action taken or 'no action']. [risk status]."
TradingLoop._state["last_summary"] = summary
write_memory(f"trading_loop_cycle_{{_cycle}}", summary, summary,
    metadata={{"type": "cycle", "cycle": _cycle, "preset": _preset}})
print(summary)
await compact("drop-helpers-results")
```

CRITICAL: Do NOT emit long analysis text. Keep output minimal. The summary in memory is your record."""

        return prompt

    # -------------------------------------------------------------------
    # Position tracking
    # -------------------------------------------------------------------

    @classmethod
    async def track_position(cls, symbol, side, entry, qty, stop_pct=None, add_pct=None):
        """Add a position to the monitor watchlist.

        :param symbol: Ticker symbol (e.g. "AAPL")
        :param side: "LONG" or "SHORT"
        :param entry: Entry price
        :param qty: Position quantity
        :param stop_pct: Stop-loss threshold as negative % (default from config)
        :param add_pct: Add-to-position threshold as positive % (default from config)

        What is given is stored, whether or not it is one of the above: the
        side upper-cased, the numbers through ``float()`` / ``int()``.
        Nothing is checked, so an error raised here is Python's own, as it
        always was: ``int()`` does not read the text "100.0", a side that
        is not text has no ``upper()``, a symbol that is a list cannot be a
        key. A record the monitor cannot evaluate (a side that is not LONG
        or SHORT, such as "BUY"; an entry that is not a finite number above
        0) is not judged: every check names it in a MONITORING DEGRADED
        alert instead (``_position_problem``). A threshold is compared as
        it is stored - whatever its sign, an infinity and a NaN included
        (``_threshold``): ``add_pct`` of ``float("inf")`` is a target no
        move reaches, which leaves a position with a stop only, as it
        always did.

        A symbol that is not text (a conId, None) is stored as well. The
        check names such a position like any other it has no price for -
        but the two lines that PRINT the watchlist join its keys as text,
        so while it is tracked every cycle pass of the hook and
        ``TradingLoop.start()`` raise TypeError, as they always did: no
        cycle prompt is injected, and a block that calls ``start()`` ends
        at that call.

        Whether a position outside the above should be REFUSED here is
        undecided, and not an oversight: refusing means raising, and an
        exception ends the helpers block this call is written in - an order
        statement after it in that block is then not run
        (tests/test_loop_engine_exits.py, part 4).
        """
        if stop_pct is None:
            stop_pct = cls.config.get("monitor_stop_pct", -1.5)
        if add_pct is None:
            add_pct = cls.config.get("monitor_add_pct", 2.0)
        cls._state["tracked_positions"][symbol] = {
            "side": side.upper(),
            "entry": float(entry),
            "qty": int(qty),
            "stop_pct": float(stop_pct),
            "add_pct": float(add_pct),
        }
        print(f"[Position Monitor] Tracking {symbol} {side} {qty}@{entry} "
              f"(stop: {stop_pct}%, add: {add_pct}%)")

    @classmethod
    async def untrack_position(cls, symbol):
        """Remove a position from the monitor watchlist."""
        if symbol in cls._state["tracked_positions"]:
            del cls._state["tracked_positions"][symbol]
            print(f"[Position Monitor] Untracked {symbol}")
        else:
            print(f"[Position Monitor] {symbol} was not being tracked")

    @classmethod
    async def untrack_all(cls):
        """Clear all tracked positions."""
        count = len(cls._state["tracked_positions"])
        cls._state["tracked_positions"] = {}
        print(f"[Position Monitor] Cleared {count} tracked position(s)")

    @classmethod
    async def _check_tracked_positions(cls):
        """Check tracked positions against current prices, return alert strings.

        Uses batch snapshot for efficiency (~4s total vs ~4s per symbol).
        Only returns alerts when action thresholds are breached - or when a
        position could not be judged at all, which is said, by symbol, in a
        MONITORING DEGRADED alert. Whatever the snapshot helper answers (a
        timeout, text that is not JSON, rows that are not quotes) this
        returns: every tracked position is judged on its last trade, else its
        bid (``_current_price`` - never the previous close), or it is named.
        """
        alerts = []
        exchange = cls.config.get("exchange", "")
        currency = cls.config.get("currency", "")
        symbols = list(cls._state["tracked_positions"].keys())

        if not symbols:
            return alerts

        # Batch snapshot — one call for all tracked symbols
        try:
            result = await MMRHelpers.snapshots_batch(
                symbols, exchange=exchange, currency=currency,
            )
            snapshots = result.get("data", []) if isinstance(result, dict) else []
            # The CLI refuses the whole batch for ONE symbol it cannot resolve,
            # and the helper hands that refusal back ({"success": false}). A
            # timeout is not one: asked again per symbol, each would wait out
            # its own budget.
            refused = isinstance(result, dict) and result.get("success") is False
        except Exception:
            refused = True
        if refused:
            # Fall back to individual snapshots if batch fails
            snapshots = []
            for sym in symbols:
                try:
                    snap = await MMRHelpers.snapshot(sym, exchange=exchange, currency=currency)
                    if isinstance(snap, dict) and "data" in snap:
                        snapshots.append(snap["data"])
                except Exception:
                    pass

        # Only a LIST holds quotes, and only its dicts are rows: the helper
        # answers a timeout with data=None and unparseable output with
        # data=<text>, and neither may be iterated as if it were quotes.
        if not isinstance(snapshots, list):
            snapshots = []
        snapshots = [row for row in snapshots if isinstance(row, dict)]

        # Build symbol → price lookup
        price_map = {}
        for snap in snapshots:
            sym = snap.get("symbol", "")
            price = _current_price(snap)
            if isinstance(sym, str) and sym and price is not None:
                price_map[sym] = price

        stale_symbols = []
        unusable_records = []
        for symbol, pos in cls._state["tracked_positions"].items():
            problem = _position_problem(pos)
            if problem:
                # The record cannot be evaluated whatever the price is
                # (track_position stores what it is given, and a record can be
                # written into _state by hand). Say so instead of guessing a
                # side or dividing by a zero entry.
                unusable_records.append(f"{symbol} ({problem})")
                continue

            last_price = price_map.get(symbol)
            if last_price is None:
                # Do NOT silently skip: a missing price means we cannot evaluate
                # this position's stop-loss. During a data outage every symbol
                # lands here and monitoring goes blind with no signal — surface
                # it so the operator/LLM knows stop-loss alerting is degraded.
                stale_symbols.append(str(symbol))
                continue

            entry = _finite_number(pos["entry"])
            side = pos["side"]
            qty = pos.get("qty", "?")

            if side == "LONG":
                pnl_pct = ((last_price - entry) / entry) * 100
            else:  # SHORT
                pnl_pct = ((entry - last_price) / entry) * 100

            # The thresholds are compared as they stand, where they always
            # were: the stop, and the target only when the stop did not fire.
            # One that is no number at all used to raise here; the record is
            # named instead ("... is not a finite number" is said of None, of
            # text that spells no number, of a container - never of an
            # infinity or a NaN, which are numbers and are compared).
            stop = _threshold(pos.get("stop_pct"))
            add = _threshold(pos.get("add_pct"))

            # Check stop-loss threshold (stop_pct is negative, e.g. -1.5)
            if stop is None:
                unusable_records.append(
                    f"{symbol} (stop_pct {pos.get('stop_pct')!r} is not a finite number)")
            elif pnl_pct <= stop:
                alerts.append(
                    f"STOP-LOSS {symbol}: {side} {qty}@{entry:.2f}, "
                    f"now {last_price:.2f} ({pnl_pct:+.2f}%). "
                    f"Threshold: {pos['stop_pct']}%. Consider closing."
                )
            # Check take-profit / add threshold
            elif add is None:
                unusable_records.append(
                    f"{symbol} (add_pct {pos.get('add_pct')!r} is not a finite number)")
            elif pnl_pct >= add:
                alerts.append(
                    f"TARGET-HIT {symbol}: {side} {qty}@{entry:.2f}, "
                    f"now {last_price:.2f} ({pnl_pct:+.2f}%). "
                    f"Threshold: +{pos['add_pct']}%. Consider taking profit or adding."
                )

        if stale_symbols:
            alerts.append(
                "MONITORING DEGRADED: no current price for "
                f"{', '.join(stale_symbols)} — stop-loss/target checks were "
                "SKIPPED for these positions this cycle (data outage?). "
                "Verify prices manually."
            )

        if unusable_records:
            alerts.append(
                "MONITORING DEGRADED: cannot evaluate "
                f"{', '.join(unusable_records)} — stop-loss/target checks were "
                "SKIPPED for these positions this cycle. Untrack them and "
                "track them again with valid values (track_position)."
            )

        return alerts


# ---------------------------------------------------------------------------
# Convenience functions (available in helpers blocks)
# ---------------------------------------------------------------------------

async def start_trading_loop(**overrides):
    """Start the trading loop with optional config overrides.

    Example:
        await start_trading_loop(scan_interval_seconds=300, location="STK.AU.ASX")
    """
    for k, v in overrides.items():
        if k in TradingLoop.config:
            TradingLoop.config[k] = v
    await TradingLoop.start()


async def stop_trading_loop():
    """Stop the trading loop."""
    await TradingLoop.stop()


async def trading_loop_status():
    """Get current loop status."""
    return await TradingLoop.status()


async def track_position(symbol, side, entry, qty, stop_pct=None, add_pct=None):
    """Add a position to the monitor watchlist.

    Example:
        await track_position("AAPL", "LONG", 185.50, 100, stop_pct=-2.0, add_pct=3.0)
    """
    await TradingLoop.track_position(symbol, side, entry, qty, stop_pct, add_pct)


async def untrack_position(symbol):
    """Remove a position from the monitor watchlist."""
    await TradingLoop.untrack_position(symbol)


async def untrack_all():
    """Clear all tracked positions."""
    await TradingLoop.untrack_all()
