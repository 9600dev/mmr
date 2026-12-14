from dataclasses import dataclass, fields, replace
from pathlib import Path
from trader.common.logging_helper import setup_logging
from trader.data.event_store import EventStore, EventType
# The limits, their coercion and the decision itself live in gate_decision: a
# module with no I/O in its import chain, so they can carry contracts and be
# checked symbolically. They are re-exported here because this is where every
# caller has always imported them from.
from trader.trading.gate_decision import (
    GateInputs,
    GateLimits,
    RiskGateResult,
    TurnoverHistory,
    coerce_limit,
    gate_decision,
    is_forex,
    turnover_caps,
)
from trader.trading.order_math import order_notional
from trader.trading.strategy import Signal
from typing import Dict, Optional, Tuple, TYPE_CHECKING, Union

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


class RiskGate:
    def __init__(self, limits: RiskLimits, event_store: EventStore):
        self.limits = limits
        self.event_store = event_store
        # The live service installs a ReloadingTradingFilter (re-reads the YAML
        # when it changes); both expose is_allowed().
        self.trading_filter: Optional[Union['TradingFilter', 'ReloadingTradingFilter']] = None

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
            # rate for want of the count.
            inputs = replace(inputs, recent_order_count=self._recent_order_count(signal))
            result = gate_decision(self.limits, inputs)
        if 'daily_turnover' in result.checks:
            # ... and at the turnover cap for want of the day's history.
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
                history = TurnoverHistory(
                    source_name='', spent=spent, spent_by_source=0.0, unvaluable=unvaluable)
            else:
                history = TurnoverHistory(
                    source_name=signal.source_name,
                    spent=spent,
                    spent_by_source=spent_by_strategy.get(signal.source_name, 0.0),
                    unvaluable=unvaluable)
            inputs = replace(inputs, turnover=history)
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

    def _recent_order_count(self, signal: Signal) -> int:
        """Opening submissions stamped with the signal's source in the last hour."""
        one_hour_ago = dt.datetime.now() - dt.timedelta(hours=1)
        recent = self.event_store.query_since(
            since=one_hour_ago, event_type=EventType.ORDER_SUBMITTED)
        return sum(
            1 for e in recent
            if e.strategy_name == signal.source_name
            and not (e.metadata or {}).get('exit_class'))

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
