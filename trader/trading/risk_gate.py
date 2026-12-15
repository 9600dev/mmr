from dataclasses import asdict, dataclass, fields, replace
from pathlib import Path
from trader.common.logging_helper import setup_logging
from trader.data.event_store import EventStore, EventType
# The limits, their coercion and the decision itself live in gate_decision: a
# module with no I/O in its import chain, so they can carry contracts and be
# checked symbolically. They are re-exported here because this is where every
# caller has always imported them from.
from trader.trading.gate_decision import (
    HISTORY_UNREADABLE,
    GateInputs,
    GateLimits,
    RiskGateResult,
    TurnoverHistory,
    UnreadableHistory,
    coerce_limit,
    gate_decision,
    history_is_unreadable,
    is_forex,
    turnover_caps,
)
from trader.trading.order_math import order_notional
from trader.trading.strategy import Signal
from typing import Any, Callable, Dict, Optional, Tuple, TYPE_CHECKING, Union

import asyncio
import concurrent.futures
import datetime as dt
import math
import os
import yaml

if TYPE_CHECKING:
    from trader.trading.trading_filter import ReloadingTradingFilter, TradingFilter


logging = setup_logging(module_name='risk_gate')


@dataclass
class RiskLimits(GateLimits):
    # The fields are GateLimits'; this adds the loader, which reads a file.

    @staticmethod
    def load(path: Optional[str] = None) -> 'RiskLimits':
        """Load limits from the ``risk_limits`` mapping in trader.yaml.

        A missing file or missing section means "use defaults". A malformed
        section, an unknown key, or a malformed value is an operator error —
        but this runs at ``connect()`` while live positions are held, and
        supervise's 5-rapid-deaths circuit breaker would tear the whole stack
        down if we raised here. So log an ERROR naming the offending key and
        fall back to the safe default for it rather than crash-looping: coming
        up under default limits beats not coming up at all.
        """
        if path:
            filepath = Path(path)
        elif os.getenv('TRADER_CONFIG'):
            filepath = Path(str(os.getenv('TRADER_CONFIG')))
        else:
            from trader.container import default_config_path
            filepath = Path(default_config_path())
        if not filepath.exists():
            return RiskLimits()
        try:
            with open(filepath) as f:
                data = yaml.safe_load(f) or {}
        except Exception as ex:
            logging.error(
                '%s: could not read risk_limits — using default limits: %s', filepath, ex)
            return RiskLimits()
        section = data.get('risk_limits')
        if section is None:
            return RiskLimits()
        if not isinstance(section, dict):
            logging.error(
                '%s: risk_limits must be a mapping, got %s — using default limits',
                filepath, type(section).__name__)
            return RiskLimits()
        known = {f.name: f.default for f in fields(RiskLimits)}
        kwargs = {}
        for key, value in section.items():
            if key not in known:
                logging.error(
                    '%s: unknown risk_limits key %r (ignored; using defaults for it); '
                    'known keys: %s', filepath, key, sorted(known))
                continue
            try:
                kwargs[key] = coerce_limit(key, value)
            except (TypeError, ValueError) as ex:
                logging.error(
                    '%s: risk_limits.%s has malformed value %r (%s) — using default %r',
                    filepath, key, value, ex, known[key])
        # **kwargs is dynamically built from validated RiskLimits fields; ty can't track the dict-value types through the unpack.
        return RiskLimits(**kwargs)  # ty: ignore[invalid-argument-type]


def _margin_number(margin_impact: dict, key: str) -> float:
    """A whatIf margin field as a float, NaN when it is absent or unset.

    ib_async reports IB's "unset" as ``None`` (and the raw wire value is
    1.797e308); ``math.isfinite(None)`` raised TypeError, so an open was still
    refused but as an anonymous crash with no tri-state record.
    """
    value = margin_impact.get(key)
    if value is None:
        return float('nan')
    try:
        number = float(value)
    except (TypeError, ValueError):
        return float('nan')
    return number if math.isfinite(number) and abs(number) < 1e300 else float('nan')


def _limit_values(limits: Any) -> Optional[Dict[str, Any]]:
    """The limits as plain values by name, or None when ``limits`` is not the
    dataclass (a stand-in)."""
    try:
        return asdict(limits)
    except TypeError:
        return None


#: Every key ``gate_status`` can state (``Trader.status()`` holds its one-second
#: cache to them).
GATE_STATUS_KEYS = ('risk_limits_changed', 'trading_filter')


def gate_status(gate: Any) -> Dict[str, Any]:
    """What ``Trader.status()`` says about the policy this gate has in force
    that is not what its configuration states. ``{}`` when there is nothing
    to say, for no gate and for a stand-in. Total: status is polled by every
    client, and this is information.

    ``risk_limits_changed``: the limits changed on the running service
    (``RiskGate.limits_changed_while_running``), for as long as they differ
    from the configuration's.

    ``trading_filter``: ``{'attached': bool, 'openings_judged_without': n}``
    when the gate has no trading-filter object - ``check_instrument`` then
    approves every instrument, so the deny / allow lists are not applied - or
    has judged an opening without one since it was built."""
    stated: Dict[str, Any] = {}
    if not isinstance(gate, RiskGate):
        return stated
    try:
        changed = gate.limits_changed_while_running()
        if changed:
            stated['risk_limits_changed'] = changed
        judged = int(getattr(gate, 'openings_without_filter', 0) or 0)
        if not gate.trading_filter or judged:
            stated['trading_filter'] = {'attached': bool(gate.trading_filter), 'openings_judged_without': judged}
    except Exception as ex:     # noqa: BLE001 - a report never breaks status()
        logging.debug('gate_status: the gate could not be read: %s', ex)
    return stated


def note_opening_without_filter(gate: Any) -> None:
    """Called by the two order paths for an OPENING, right after
    ``check_instrument`` approved its instrument. When the gate has no
    trading-filter object that approval was given without the deny / allow
    lists, and it is counted (``gate_status`` states the count; `mmr verify`
    and `mmr status` show it). A REPORT: the opening is judged exactly as
    before (whether such a gate should refuse it is owner decision 195).
    Never called for an exit, and total - a stand-in gate, or anything that
    goes wrong here, changes nothing for the order.

    It logs nothing. The first such opening of a start was to be said at
    ERROR; that line is handed back: landed tests of opening flows run on a
    gate with no filter and require that no ERROR is logged
    (tests/test_auto_executor.py::
    test_native_full_stop_fill_clarification_finishes_without_replacement)."""
    try:
        if not isinstance(gate, RiskGate) or gate.trading_filter:
            return
        gate.openings_without_filter = int(getattr(gate, 'openings_without_filter', 0) or 0) + 1
    except Exception as ex:     # noqa: BLE001 - see the docstring
        logging.debug('note_opening_without_filter: %s', ex)


@dataclass(frozen=True)
class RiskInputs:
    """Snapshot of the account state the risk gate evaluates against.

    Each per-field ``*_evaluable`` flag distinguishes "read succeeded and the
    value is genuinely this (possibly 0.0)" from "could not read" — the gate
    refuses exposure-increasing orders on the latter rather than silently
    no-op'ing the check against a default.
    """
    open_order_count: int = 0
    daily_pnl: float = 0.0
    daily_pnl_evaluable: bool = False
    portfolio_value: float = 0.0
    portfolio_value_evaluable: bool = False


@dataclass(frozen=True)
class OrderHistory:
    """What was read of the event store's order history FOR ONE ORDER, by
    ``RiskGate.evaluate_off_loop``, to be handed to ``RiskGate.evaluate``.

    ``None`` = that history was not asked for (the decision never got as far
    as needing it); ``HISTORY_UNREADABLE`` = asked for, and the read failed or
    missed its deadline. Built for one evaluation and dropped with it: no
    order is ever judged on what was read for another.
    """
    recent_order_count: Union[int, UnreadableHistory, None] = None
    turnover: Union[TurnoverHistory, UnreadableHistory, None] = None
    # The same read as ``recent_order_count``, without the owner filter: what
    # the account ceiling (``max_opening_orders_per_hour``) is judged on.
    recent_account_order_count: Union[int, UnreadableHistory, None] = None


class RiskGate:
    #: How long one read of the order history may take when it is made off the
    #: event loop (``evaluate_off_loop``), counted from the moment the order
    #: asks for it. Owner decision 16a: "history reads under a 2 s deadline (an
    #: open refused if missed)". A constant, not a setting.
    HISTORY_READ_DEADLINE_S = 2.0

    def __init__(self, limits: RiskLimits, event_store: EventStore):
        self.limits = limits
        # The limits this gate was BUILT with - for the service, what its
        # trader.yaml gave (connect() builds the gate on RiskLimits.load) - as
        # plain values, so that a limit changed on the running gate
        # (set_risk_limits writes into `limits`) can be told from the
        # configuration's. A report only: nothing on an order path reads it.
        # None for limits that are not the dataclass.
        self.configured_limits: Optional[Dict[str, Any]] = _limit_values(limits)
        self.event_store = event_store
        # The live service installs a ReloadingTradingFilter (re-reads the YAML
        # when it changes); both expose is_allowed().
        self.trading_filter: Optional[Union['TradingFilter', 'ReloadingTradingFilter']] = None
        # How many openings this gate has judged with no filter object
        # (note_opening_without_filter). A report: nothing reads it to decide.
        self.openings_without_filter: int = 0
        # ONE worker thread for the history reads of evaluate_off_loop, on
        # purpose. While another process holds the trading database a read
        # stays in the store's retry for 55-110 s; with a thread per read every
        # opening order of that time would leave one behind. With one worker
        # the stuck read occupies it, the next order's read waits its turn and
        # misses its own deadline - refused - and nothing piles up. (No thread
        # is started until the first read is handed over.)
        self._history_worker = concurrent.futures.ThreadPoolExecutor(
            max_workers=1, thread_name_prefix='risk-gate-history')
        # Done when the worker is out of the last read it was given (or that
        # read was given up on before it was handed over). Not a result: only
        # "the worker is free for the next read".
        self._history_worker_free: Optional[concurrent.futures.Future] = None

    def limits_changed_while_running(self) -> Dict[str, Dict[str, Any]]:
        """``{limit: {'configured', 'running'}}`` for every limit whose value
        in force is not the one this gate was built with - empty when the
        running limits are the configuration's. A limit set back to its
        configured value is no longer listed."""
        configured = getattr(self, 'configured_limits', None)
        running = _limit_values(self.limits)
        if configured is None or running is None:
            return {}
        return {
            key: {'configured': configured.get(key), 'running': value}
            for key, value in running.items()
            if key not in configured or configured[key] != value
        }

    def evaluate(
        self,
        signal: Signal,
        open_order_count: int = 0,
        daily_pnl: float = 0.0,
        portfolio_value: float = 0.0,
        position_value: float = 0.0,
        daily_pnl_evaluable: bool = True,
        portfolio_value_evaluable: bool = True,
        position_value_evaluable: bool = True,
        sec_type: str = '',
        aggregate_position_value: Optional[float] = None,
        history: Optional[OrderHistory] = None,
    ) -> RiskGateResult:
        """Evaluate risk limits for an exposure-increasing order.

        Only ever called for non-exit-class orders — exit-class orders (those
        that reduce the live broker position) are exempt at the call sites and
        must never reach here. A critical input that could not be read
        (``*_evaluable`` False) REFUSES the order naming the missing datum:
        opening exposure blind to daily loss or concentration is exactly the
        state the gate exists to prevent.

        The decision is ``gate_decision``; this method gathers what it needs.
        The two event-store reads stay LAZY, as they always were: the last
        hour's submissions are read only once the account checks pass, and the
        day's turnover only when a cap is on and applies. ``gate_decision``
        refuses on a history it was not given, and that refusal is the request
        to read it.

        ``history`` is what ``evaluate_off_loop`` already read FOR THIS ORDER
        in the gate's worker thread. With it the event store is not touched
        here: a history it does not hold was not read and refuses as such, and
        one that could not be read (``HISTORY_UNREADABLE``) refuses with the
        check that needed it as ``unevaluable:order-history``. Without it
        (every caller but that one) the reads are made here, on the calling
        thread, and a read that FAILS raises out of this method as it always
        did (tests/test_gate_decision_characterization.py holds that).
        """
        inputs = GateInputs(
            open_order_count=open_order_count,
            daily_pnl=daily_pnl,
            daily_pnl_evaluable=daily_pnl_evaluable,
            portfolio_value=portfolio_value,
            portfolio_value_evaluable=portfolio_value_evaluable,
            position_value=position_value,
            position_value_evaluable=position_value_evaluable,
            sec_type=sec_type,
            aggregate_position_value=aggregate_position_value,
            recent_order_count=None,
            turnover=None,
        )
        result = gate_decision(self.limits, inputs)
        if 'order_rate' in result.checks:
            # Every account check passed and the decision stopped at the order
            # rate for want of the count. ONE read answers both counts: the
            # owner's (max_signals_per_hour) and the account's
            # (max_opening_orders_per_hour, judged only while it is on).
            if history is None:
                by_owner, by_account = self._recent_order_count(signal)
            else:
                by_owner, by_account = history.recent_order_count, history.recent_account_order_count
            inputs = replace(inputs, recent_order_count=by_owner, recent_account_order_count=by_account)
            result = gate_decision(self.limits, inputs)
        if 'daily_turnover' in result.checks:
            # ... and at the turnover cap for want of the day's history.
            inputs = replace(inputs, turnover=(
                self._turnover_history(signal) if history is None else history.turnover))
            result = gate_decision(self.limits, inputs)
        if result.approved:
            account_cap, strategy_cap = turnover_caps(self.limits)
            # "The caps are on" is the NEGATION of "both are off", not "one is
            # positive": the two differ for a NaN cap, which is on (it reads
            # the day and binds nothing) and for which this line was logged.
            if not (account_cap <= 0 and strategy_cap <= 0) and is_forex(sec_type):
                logging.debug('daily turnover cap does not apply to a CASH order')
            logging.debug(f'risk gate approved signal from {signal.source_name}')
        return result

    async def evaluate_off_loop(
        self,
        signal: Signal,
        open_order_count: int = 0,
        daily_pnl: float = 0.0,
        portfolio_value: float = 0.0,
        position_value: float = 0.0,
        daily_pnl_evaluable: bool = True,
        portfolio_value_evaluable: bool = True,
        position_value_evaluable: bool = True,
        sec_type: str = '',
        aggregate_position_value: Optional[float] = None,
    ) -> RiskGateResult:
        """``evaluate`` for a caller on an event loop: the order paths.

        The same decision on the same inputs; what differs is WHERE the order
        history is read and for how long (owner decision 16a, BUG-68). The two
        reads are DuckDB queries, and while another process holds the trading
        database the store retries for 55-110 s. Made on trader_service's
        event loop, inside the account order lock, that stopped everything: no
        exit placed, no fill processed, no pulse written.

        1. Each read is made in the gate's one worker thread and awaited for
           at most ``HISTORY_READ_DEADLINE_S``. The reads stay lazy: the
           hour's submissions only once the account checks pass, the day's
           turnover only when a cap is on and applies.
        2. A read that fails, or is not back in time, does not approve: it is
           ``HISTORY_UNREADABLE`` and the decision answers not approved, with
           the check that needed it (``order_rate`` or ``daily_turnover``) as
           ``unevaluable:order-history``. "No history" is never "no limit".
        3. Every read is made for THIS order and dropped with it. Nothing an
           earlier order read is kept, however long an outage lasts: the
           orders submitted since are what the limits are about.
        4. An exit never comes here (the call sites route it away first), so
           it waits for none of this.

        The verdict is ``evaluate``'s own, asked once with what was read.
        """
        inputs = GateInputs(
            open_order_count=open_order_count,
            daily_pnl=daily_pnl,
            daily_pnl_evaluable=daily_pnl_evaluable,
            portfolio_value=portfolio_value,
            portfolio_value_evaluable=portfolio_value_evaluable,
            position_value=position_value,
            position_value_evaluable=position_value_evaluable,
            sec_type=sec_type,
            aggregate_position_value=aggregate_position_value,
            recent_order_count=None,
            turnover=None,
        )
        history = OrderHistory()
        # What the decision asks for, in evaluate's own order and by its own
        # test: a refusal recorded at a check that needs a history is the
        # request to read it.
        asked = gate_decision(self.limits, inputs)
        if 'order_rate' in asked.checks:
            counts = await self._read_off_loop(
                'the last hour\'s order submissions', self._recent_order_count, signal)
            # One read, two counts: the owner's and the account's. A read that
            # could not be made answers neither.
            by_owner, by_account = (counts, counts) if history_is_unreadable(counts) else counts
            history = replace(
                history, recent_order_count=by_owner, recent_account_order_count=by_account)
            asked = gate_decision(self.limits, replace(
                inputs, recent_order_count=by_owner, recent_account_order_count=by_account))
        if 'daily_turnover' in asked.checks:
            history = replace(history, turnover=await self._read_off_loop(
                'today\'s opening submissions', self._turnover_history, signal))
        return self.evaluate(
            signal=signal,
            open_order_count=open_order_count,
            daily_pnl=daily_pnl,
            portfolio_value=portfolio_value,
            position_value=position_value,
            daily_pnl_evaluable=daily_pnl_evaluable,
            portfolio_value_evaluable=portfolio_value_evaluable,
            position_value_evaluable=position_value_evaluable,
            sec_type=sec_type,
            aggregate_position_value=aggregate_position_value,
            history=history,
        )

    async def _read_off_loop(self, what: str, read: Callable[[Signal], Any], signal: Signal) -> Any:
        """``read(signal)`` in the gate's worker thread: its answer, or
        ``HISTORY_UNREADABLE`` when it failed or ``HISTORY_READ_DEADLINE_S``
        passed first - counted from now, the time spent waiting for the worker
        included.

        The worker takes one read at a time. A read that was given up on is
        still in it (a thread cannot be interrupted in DuckDB's retry): the
        next read waits for the worker HERE, on the event loop, inside its own
        deadline, and is handed over only when the worker is free. So a read
        that is given up on before it was handed over is never made, the
        worker's queue never holds more than the read it is in, and what a
        read returns after its order gave up on it goes nowhere.
        """
        loop = asyncio.get_running_loop()
        give_up_at = loop.time() + self.HISTORY_READ_DEADLINE_S
        ahead, free = self._history_worker_free, concurrent.futures.Future()
        self._history_worker_free = free
        handed_over = False

        def in_the_worker() -> Any:
            try:
                return read(signal)
            finally:
                free.set_result(None)

        try:
            if ahead is not None and not ahead.done():
                # shield: giving up on the wait must not cancel `ahead`, which
                # the reads behind this one are told about as well.
                await asyncio.wait_for(
                    asyncio.shield(asyncio.wrap_future(ahead)), give_up_at - loop.time())
            job = loop.run_in_executor(self._history_worker, in_the_worker)
            handed_over = True
            # shield: a read that is given up on stays the worker's until the
            # thread is out of it, and whatever it then raises is retrieved.
            return await asyncio.wait_for(asyncio.shield(job), give_up_at - loop.time())
        except Exception as ex:      # noqa: BLE001 - however the read failed, it was not read
            late = isinstance(ex, TimeoutError) and (not handed_over or not job.done())
            logging.warning(
                'order history: %s could not be read%s - an opening order is refused without it '
                '(exits are not judged on it and are unaffected); the read is made again for the '
                'next order',
                what,
                f' within {self.HISTORY_READ_DEADLINE_S:g} s' if late else f' ({type(ex).__name__}: {ex})')
            return HISTORY_UNREADABLE
        finally:
            if not handed_over:
                # Never made. The worker is free for the read after this one
                # when the read ahead is out of it - not before.
                if ahead is None or ahead.done():
                    free.set_result(None)
                else:
                    ahead.add_done_callback(lambda _done: free.set_result(None))

    def _turnover_history(self, signal: Signal) -> TurnoverHistory:
        """The day's opening notional, narrowed to the order's source: what
        the turnover check is handed. Reads the event store."""
        spent, spent_by_strategy, unvaluable, legacy = self._daily_open_notional()
        if legacy:
            logging.warning(
                "daily turnover: %d of today's opening submissions predate "
                "order-notional recording, so today's turnover (>= $%s) is a LOWER "
                "BOUND. Proceeding on it; this clears at the day boundary.",
                legacy, f'{spent:,.0f}')
        if unvaluable:
            # A day holding a submission this build could not value is
            # refused on that count alone: the decision reads neither owner
            # field then. So the signal is not asked who it is, as it never
            # was on this path — whatever it would answer.
            return TurnoverHistory(
                source_name='', spent=spent, spent_by_source=0.0, unvaluable=unvaluable)
        return TurnoverHistory(
            source_name=signal.source_name,
            spent=spent,
            spent_by_source=spent_by_strategy.get(signal.source_name, 0.0),
            unvaluable=unvaluable)

    def _recent_order_count(self, signal: Signal) -> Tuple[int, int]:
        """Opening submissions of the last hour as ``(by_owner, account)``:
        those stamped with the signal's source, and all of them whatever
        their stamp. ONE read of the event store for both: the account's
        count is the owner's without the owner filter (exit-class submissions
        are in neither)."""
        one_hour_ago = dt.datetime.now() - dt.timedelta(hours=1)
        recent = self.event_store.query_since(
            since=one_hour_ago, event_type=EventType.ORDER_SUBMITTED)
        opening = [e for e in recent if not (e.metadata or {}).get('exit_class')]
        return (sum(1 for e in opening if e.strategy_name == signal.source_name),
                len(opening))

    def _daily_open_notional(self) -> Tuple[float, Dict[str, float], int, int]:
        """Today's opening notional as
        ``(total, per_strategy, unvaluable_count, legacy_count)``.

        The two counts are separate on purpose: ``unvaluable`` is a LIVE
        failure of this build to value an order it placed, ``legacy`` is
        history from before notionals were recorded at all. Only the first is
        worth refusing over.

        Read from the event store, so it survives a restart. In-memory counters
        would reset on every crash, and supervise() restarts the service
        automatically — a crash loop would hand back a fresh budget each time.

        Exit-class submissions are excluded by their stamp, so a session's own
        closes and protective stops never consume the opening budget.
        """
        start_of_day = dt.datetime.combine(dt.date.today(), dt.time.min)
        events = self.event_store.query_since(
            since=start_of_day, event_type=EventType.ORDER_SUBMITTED)
        # Fills carry a real avgFillPrice, so they can value a submission whose
        # own record could not be valued — a market order placed on a symbol
        # with no cached price, for instance. Most submissions that matter do
        # fill, so this shrinks the unvaluable set to orders that never traded.
        fill_price: Dict[int, float] = {}
        for f in self.event_store.query_since(
                since=start_of_day, event_type=EventType.ORDER_FILLED):
            try:
                price = float(f.price)
            except (TypeError, ValueError):
                continue
            if math.isfinite(price) and price > 0 and f.order_id:
                fill_price.setdefault(int(f.order_id), price)
        total = 0.0
        per_strategy: Dict[str, float] = {}
        unvaluable = 0
        legacy = 0
        for e in events:
            meta = e.metadata or {}
            if meta.get('exit_class'):
                continue
            notional = None
            raw = meta.get('notional')
            if meta.get('notional_evaluable') and raw is not None:
                # metadata is JSON off disk, so `raw` can be any shape. A gate
                # that raises while reading history refuses nothing and breaks
                # every open, so every conversion here is guarded.
                try:
                    candidate = float(raw)
                except (TypeError, ValueError):
                    candidate = None
                if candidate is not None and math.isfinite(candidate) and candidate >= 0:
                    notional = candidate
            if notional is None:
                # Fall back to the event's own price column, then to the price
                # this order actually filled at. order_notional rejects
                # ib_async's unset sentinel, which is what a MARKET order's
                # recorded price column actually holds.
                value, ok = order_notional(
                    (e.price, fill_price.get(int(e.order_id or 0))), e.quantity)
                notional = value if ok else None
            if notional is None:
                # 'notional_evaluable' absent entirely means this row predates
                # notional recording: old history, not a live failure. The
                # distinction is the difference between "enable the cap" and
                # "no opens for the rest of today" — see gate_decision.
                if 'notional_evaluable' in meta:
                    unvaluable += 1
                else:
                    legacy += 1
                continue
            total += notional
            per_strategy[e.strategy_name] = per_strategy.get(e.strategy_name, 0.0) + notional
        return (total, per_strategy, unvaluable, legacy)

    def check_instrument(
        self,
        symbol: str,
        exchange: str = '',
        sec_type: str = '',
        primary_exchange: str = '',
        opening: bool = False,
    ) -> RiskGateResult:
        """Check if an instrument is allowed by trading filters.

        ``opening=True`` (an order that opens exposure) asks one thing first:
        can every configured rule READ the field it judges? A contract that
        leaves blank the symbol, the security type or the listing venue while
        a rule of that kind is configured is refused, with the reason
        ``trading_filter.unreadable_identity`` gives - ``is_allowed`` would
        pass that rule over, and IB trades the instrument the conId names
        (BUG-27). Without it (the default: every exit-path observation, the
        scanners' callers) nothing is asked beyond ``is_allowed``, as before.

        NOT IN FORCE ON THE ORDER PATHS YET: no caller passes ``opening=True``.
        The opening checks of ``Trader._place_expressive_order`` and
        ``TradeExecutioner.place_order`` still make the four-field call, so a
        contract that leaves a field blank passes the rule that reads it there
        exactly as before (the strict xfail in
        tests/invariants/test_trading_filter_properties.py is still expected
        to fail).
        """
        if not self.trading_filter:
            return RiskGateResult(approved=True)
        if opening:
            unreadable = self.trading_filter.unreadable(
                symbol, exchange, sec_type, primary_exchange=primary_exchange)
            if unreadable:
                return RiskGateResult(approved=False, reason=f'trading filter: {unreadable}')
        allowed, reason = self.trading_filter.is_allowed(
            symbol, exchange, sec_type, primary_exchange=primary_exchange)
        if not allowed:
            return RiskGateResult(approved=False, reason=f'trading filter: {reason}')
        return RiskGateResult(approved=True)

    def check_leverage(
        self,
        margin_impact: dict,
        net_liquidation: float,
    ) -> RiskGateResult:
        """Check an order's margin impact against the leverage limits — and
        REFUSE when the inputs cannot be read, exactly like ``evaluate``.

        FLIPPED TO FAIL-CLOSED 2026-07-26 (operator decision). This was the one
        gate that still approved on missing data: an absent ``initMarginAfter``,
        an unreadable ``NetLiquidation`` or an empty ``margin_impact`` skipped
        the checks and returned a bare approval. The old rationale (the
        concentration check backstops NetLiquidation; whatIfOrder has never
        failed in production; the limit sits ~33x from binding) is preserved in
        git history — the counterargument that won is consistency: every OTHER
        critical input refuses opens when unreadable, and a gate that quietly
        stops checking is the audit-trail failure the tri-state records were
        built to prevent.

        Only ever called for exposure-increasing orders — exits are routed away
        before the margin section and can never be refused here. Expect brief
        open-refusals right after connect while IB's account feeds warm up,
        matching the documented behaviour of the other gates.
        """
        checks: Dict[str, str] = {}
        init_margin_after = _margin_number(margin_impact, 'initMarginAfter')
        equity_after = _margin_number(margin_impact, 'equityWithLoanAfter')

        if not math.isfinite(net_liquidation) or net_liquidation <= 0:
            checks['leverage'] = 'unevaluable:net-liq'
            checks['margin_cushion'] = 'unevaluable:net-liq'
            return RiskGateResult(
                approved=False,
                reason='NetLiquidation could not be read (or is not positive) — '
                       'refusing to open new exposure without the leverage check '
                       '(fail-closed; exits are exempt)',
                checks=checks,
            )

        if not math.isfinite(init_margin_after) or init_margin_after <= 0:
            checks['leverage'] = 'unevaluable:margin-data'
            checks['margin_cushion'] = 'unevaluable:margin-data'
            return RiskGateResult(
                approved=False,
                reason='margin impact carried no initMarginAfter — refusing to '
                       'open new exposure without the leverage check '
                       '(fail-closed; exits are exempt)',
                checks=checks,
            )

        post_leverage = init_margin_after / net_liquidation
        if post_leverage > self.limits.max_leverage:
            checks['leverage'] = 'fail'
            return RiskGateResult(
                approved=False,
                reason=f'post-trade leverage {post_leverage:.2f}x exceeds limit {self.limits.max_leverage:.2f}x',
                checks=checks,
            )
        checks['leverage'] = 'pass'

        if not math.isfinite(equity_after) or equity_after <= 0:
            checks['margin_cushion'] = 'unevaluable:equity-data'
            return RiskGateResult(
                approved=False,
                reason='margin impact carried no equityWithLoanAfter — refusing '
                       'to open new exposure without the margin-cushion check '
                       '(fail-closed; exits are exempt)',
                checks=checks,
            )

        cushion = (equity_after - init_margin_after) / net_liquidation
        if cushion < self.limits.min_margin_cushion:
            checks['margin_cushion'] = 'fail'
            return RiskGateResult(
                approved=False,
                reason=f'margin cushion {cushion:.2%} below minimum {self.limits.min_margin_cushion:.2%}',
                checks=checks,
            )
        checks['margin_cushion'] = 'pass'

        return RiskGateResult(approved=True, checks=checks)
