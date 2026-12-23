from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import IntEnum
from logging import Logger
from trader.data.data_access import TickStorage
from trader.data.universe import UniverseAccessor
from trader.objects import Action, BarSize
from typing import Any, Dict, List, Optional

import datetime as dt
import pandas as pd


@dataclass
class Signal():
    source_name: str
    action: Action
    probability: float
    risk: float
    conid: int = 0
    quantity: float = 0.0
    date_time: dt.datetime = field(default_factory=dt.datetime.now)
    metadata: Dict[str, Any] = field(default_factory=dict)
    # Time-based exit conditions — only honored in the backtester today
    # (live-runtime treats them as None). A BUY signal with either field
    # set causes the backtester to synthesize a SELL once the condition
    # triggers: N bars elapsed since entry, or the current bar's time-
    # of-day reaches ``close_by_time``. Both are optional; passing both
    # means "whichever triggers first wins." Enables day-trading
    # strategies (open-range breakout, VWAP reversion) to express their
    # "flatten by 15:45 ET" / "bail if stagnant after 20 minutes" rules
    # without every strategy re-implementing the same time-check logic.
    max_hold_bars: Optional[int] = None
    close_by_time: Optional[dt.time] = None


class StrategyState(IntEnum):
    NOT_INSTALLED = 0
    INSTALLED = 1
    WAITING_HISTORICAL_DATA = 2
    RUNNING = 3
    DISABLED = 4
    ERROR = 5


@dataclass
class StrategyContext:
    name: str
    bar_size: BarSize
    conids: List[int]
    universe: Optional[str]
    historical_days_prior: int
    paper_only: bool
    storage: TickStorage
    universe_accessor: UniverseAccessor
    logger: Logger
    module: Optional[str] = None
    class_name: Optional[str] = None
    runs_when_crontab: Optional[str] = None
    description: Optional[str] = None
    auto_execute: bool = False
    # Bounded pyramiding for the auto-executor: 0 = single-lot; N = up to N
    # fixed-size adds after the initial entry (stack tops out at N+1 lots).
    pyramid_max_adds: int = 0
    # Fixed per-open dollar notional for the auto-executor (0 = auto-size via
    # the position sizer). Matches the backtester's live-semantics
    # `trade_notional` — the knob that makes a high-priced instrument tradeable
    # when auto-sizing lands below one share (CAT at ~$1,250 vs a $646
    # auto-sized amount refuses on whole-share conversion, correctly, forever).
    trade_amount: float = 0.0
    # Strategy manifest — an optional, declared trading envelope validated at
    # load time and enforced (opens only) by the auto-executor. All None =>
    # unchecked, i.e. byte-identical to pre-manifest behaviour. Parsed and
    # validated in ``StrategyRuntime.load_strategy``; a bad manifest disarms
    # the strategy (auto_execute stripped) and leaves these None.
    #   * manifest_allowed_conids: trade-universe whitelist. None => the
    #     subscription set (today's behaviour). A conId not in this set is
    #     watched but never opened.
    #   * manifest_direction: 'long' (the only honourable value on the
    #     long-only executor) or None. short/both are rejected at load.
    #   * manifest_max_opens_per_day / _hour: rolling-window turnover caps on
    #     exposure-INCREASING orders (opens + pyramid adds, never closes).
    manifest_allowed_conids: Optional[List[int]] = None
    manifest_direction: Optional[str] = None
    manifest_max_opens_per_day: Optional[int] = None
    manifest_max_opens_per_hour: Optional[int] = None
    params: Dict[str, Any] = field(default_factory=dict)
    # Runtime authority token. Rotated on enable/replacement and revoked on
    # disable/removal; queued signals cannot retain superseded authority.
    deployment_generation: str = ''
    effective_config_hash: str = ''


class Strategy(ABC):
    def __init__(self):
        self._context: Optional[StrategyContext] = None
        self.state: StrategyState = StrategyState.NOT_INSTALLED
        self._pending_params: Dict[str, Any] = {}
        self._source_path: str = ''
        self._source_hash: str = ''
        self._requested_fingerprint: str = ''
        self._requested_params: Dict[str, Any] = {}
        self.strategy_runtime: Any = None

    @property
    def ctx(self) -> StrategyContext:
        if not self._context:
            raise RuntimeError("Strategy not installed")
        return self._context

    # Backward-compatible property accessors that delegate to context
    @property
    def name(self) -> Optional[str]:
        return self._context.name if self._context else None

    @name.setter
    def name(self, value):
        if self._context:
            self._context.name = value

    @property
    def bar_size(self) -> BarSize:
        return self._context.bar_size if self._context else BarSize.Mins1

    @bar_size.setter
    def bar_size(self, value):
        if self._context:
            self._context.bar_size = value

    @property
    def conids(self) -> Optional[List[int]]:
        return self._context.conids if self._context else None

    @conids.setter
    def conids(self, value):
        if self._context:
            self._context.conids = value

    @property
    def universe(self) -> Optional[str]:
        return self._context.universe if self._context else None

    @property
    def module(self) -> Optional[str]:
        return self._context.module if self._context else None

    @module.setter
    def module(self, value):
        if self._context:
            self._context.module = value

    @property
    def class_name(self) -> Optional[str]:
        return self._context.class_name if self._context else None

    @class_name.setter
    def class_name(self, value):
        if self._context:
            self._context.class_name = value

    @property
    def historical_days_prior(self) -> Optional[int]:
        return self._context.historical_days_prior if self._context else None

    @property
    def runs_when_crontab(self) -> Optional[str]:
        return self._context.runs_when_crontab if self._context else None

    @property
    def description(self) -> Optional[str]:
        return self._context.description if self._context else None

    @property
    def paper_only(self) -> bool:
        return self._context.paper_only if self._context else False

    @property
    def params(self) -> Dict[str, Any]:
        return self._context.params if self._context else {}

    @property
    def storage(self) -> Optional[TickStorage]:
        return self._context.storage if self._context else None

    @property
    def logging(self) -> Optional[Logger]:
        return self._context.logger if self._context else None

    def install(self, context: StrategyContext) -> bool:
        if self._pending_params:
            context.params.update(self._pending_params)
            self._pending_params.clear()
        self._context = context
        self.state = StrategyState.INSTALLED
        return True

    def enable(self) -> StrategyState:
        self.state = StrategyState.RUNNING
        return self.state

    def disable(self) -> StrategyState:
        self.state = StrategyState.DISABLED
        return self.state

    def on_prices(self, prices: pd.DataFrame) -> Optional[Signal]:
        """Per-bar signal generation, legacy API.

        Receives the accumulated OHLCV slice up through the current bar.
        Easy to write, but recomputes indicators every bar — O(N²) total
        over a backtest. Fine for pandas ``.rolling()``; too slow for
        vectorbt-backed indicators. For vectorbt / numba strategies, override
        ``precompute()`` + ``on_bar()`` instead.

        Subclasses must implement at least one of ``on_prices`` (legacy) or
        ``on_bar`` (fast path). The default here returns None so strategies
        that only implement ``on_bar`` don't get AttributeError when the
        backtester falls back.
        """
        return None

    # ------------------------------------------------------------------
    # Precompute hook — opt-in O(N) execution path for the backtester.
    # ------------------------------------------------------------------
    #
    # Strategies that use vectorbt / numba indicators should override
    # ``precompute`` and ``on_bar`` instead of ``on_prices``:
    #
    #     def precompute(self, prices):
    #         macd = vbt.MACD.run(prices['close'])
    #         return {'hist': macd.hist}
    #
    #     def on_bar(self, prices, state, index):
    #         if index < 26 or pd.isna(state['hist'].iloc[index]): return None
    #         h, h_prev = state['hist'].iloc[index], state['hist'].iloc[index-1]
    #         if h > 0 and h_prev <= 0:
    #             return Signal(source_name=self.name, action=Action.BUY, probability=0.6, risk=0.4)
    #         return None
    #
    # The backtester calls ``precompute(full_prices)`` ONCE per conid before
    # iterating, so indicator work is amortized over N bars instead of
    # repeated on each of N bars. For live trading the runtime still uses
    # ``on_prices`` — ``on_bar`` is backtest-only today, but the API is
    # symmetric enough that a future live dispatcher can adopt it too.

    def precompute(self, prices: pd.DataFrame) -> Dict[str, Any]:
        """Optional: called once with the FULL OHLCV history before the
        backtester begins iterating bars. Return a dict of precomputed
        indicator arrays (or any state) that ``on_bar`` can consume.

        **Lookahead contract**: every value you store must be aligned 1:1
        with ``prices`` such that index ``i`` depends only on bars
        ``[0..i]`` (inclusive). Rolling/EWM/vectorbt indicators satisfy
        this by construction; ``shift(-1)`` or centered rollings do not.

        Default: returns ``{}``. Strategies that don't need precompute
        can ignore this hook.
        """
        return {}

    def on_bar(
        self,
        prices: pd.DataFrame,
        state: Dict[str, Any],
        index: int,
    ) -> Optional[Signal]:
        """Per-bar hook, fast path.

        ``prices`` is the FULL OHLCV DataFrame (the same object for every
        call — the backtester passes it through by reference, no slicing).
        ``state`` is whatever ``precompute`` returned. ``index`` is the
        0-based position of the current bar.

        Only read ``prices.iloc[:index+1]`` and ``state[key][:index+1]`` —
        reading past ``index`` is lookahead bias.

        Default implementation falls back to ``on_prices(prices.iloc[:index+1])``
        so strategies written against the legacy API keep working.
        """
        return self.on_prices(prices.iloc[:index + 1])

    # ---------------------------------------------------------------
    # CROSS-SECTIONAL (panel) API — a different question from the above.
    #
    # `on_prices`/`on_bar` ask "is THIS instrument going up", one name at a
    # time. That shape is what capped the 2026-07 research at 20-44 trades per
    # ten-month walk-forward, which cannot detect any edge small enough to
    # still exist in liquid names.
    #
    # `on_panel` asks "which of these names is cheap RELATIVE to the others",
    # sees the whole cross-section at once, and returns target WEIGHTS rather
    # than a Signal. It is answered with every name in every period instead of
    # a selected subset.
    # ---------------------------------------------------------------

    def precompute_panel(self, panel: pd.DataFrame) -> Dict[str, Any]:
        """Optional: called ONCE with the full panel before iteration.

        ``panel`` is wide with a two-level column index — level 0 is the field
        (``open``/``high``/``low``/``close``/``volume``), level 1 the conid —
        so ``panel['close']`` is a (time x instrument) frame and a whole
        cross-sectional indicator is one vectorised expression.

        Same lookahead contract as `precompute`: anything returned must be
        aligned 1:1 with ``panel`` such that position i depends only on rows
        [0..i]. Rolling and shifting satisfy that; ``shift(-1)``, centered
        windows and full-series normalisation do not.
        """
        return {}

    def on_panel(
        self,
        panel: pd.DataFrame,
        state: Dict[str, Any],
        index: int,
    ) -> Optional[Dict[int, float]]:
        """Target portfolio weights for this period, keyed by conid.

        Return ``None`` to leave the book unchanged — which is NOT the same as
        returning an empty dict. Empty means "hold nothing" and will liquidate;
        None means "no instruction this period". A signal that is undefined
        during its warm-up must return None, or it will flatten the book on
        every bar until its window fills.

        Weights are fractions of equity: +0.02 is 2% long, -0.02 is 2% short.
        A conid omitted from the dict is left alone rather than closed, so a
        strategy that only expresses a view on part of the universe does not
        implicitly liquidate the rest.

        Only read ``panel.iloc[:index+1]`` and ``state[k][:index+1]``.
        """
        return None

    def on_error(self, error: Exception) -> None:
        self.state = StrategyState.ERROR


class StrategyConfig():
    def __init__(
        self,
        name: str,
        state: StrategyState,
        bar_size: Optional[BarSize] = None,
        conids: Optional[List[int]] = None,
        universe: Optional[str] = None,
        module: Optional[str] = None,
        class_name: Optional[str] = None,
        historical_days_prior: Optional[int] = None,
        runs_when_crontab: Optional[str] = None,
        description: Optional[str] = None,
        paper_only: bool = False,
        auto_execute: bool = False,
        params: Optional[Dict[str, Any]] = None,
        deployment_generation: str = '',
        effective_config_hash: str = '',
        source_hash: str = '',
        requested_params: Optional[Dict[str, Any]] = None,
    ):
        self.name = name
        self.bar_size = bar_size
        self.conids = conids
        self.universe = universe
        self.module = module
        self.class_name = class_name
        self.historical_days_prior = historical_days_prior
        self.runs_when_crontab = runs_when_crontab
        self.description = description
        self.state = state
        self.paper_only = paper_only
        self.auto_execute = auto_execute
        self.params = params or {}
        self.deployment_generation = deployment_generation
        self.effective_config_hash = effective_config_hash
        self.source_hash = source_hash
        self.requested_params = requested_params or {}

    @staticmethod
    def from_strategy(strategy: Strategy) -> 'StrategyConfig':
        return StrategyConfig(
            name=strategy.name if strategy.name is not None else 'not_set',
            bar_size=strategy.bar_size,
            conids=strategy.conids,
            universe=strategy.universe,
            module=strategy.module,
            class_name=strategy.class_name,
            historical_days_prior=strategy.historical_days_prior,
            runs_when_crontab=strategy.runs_when_crontab,
            description=strategy.description,
            state=strategy.state,
            paper_only=strategy.paper_only,
            auto_execute=strategy._context.auto_execute if strategy._context else False,
            params=strategy.params,
            deployment_generation=strategy.ctx.deployment_generation,
            effective_config_hash=strategy.ctx.effective_config_hash,
            source_hash=strategy._source_hash,
            requested_params=strategy._requested_params,
        )


# What `reload_strategies` answers, in ``SuccessFail.warnings``, for an entry of
# strategy_runtime.yaml that the runtime REFUSED while it applied the rest of
# the file (owner decision 22). One line per entry, written and read here and
# nowhere else: the name is JSON-quoted so that any name reads back exactly.
_REFUSED_ENTRY = 'strategy_runtime.yaml entry refused, its deployment retired, every other entry applied - '


# And for one that was accepted and whose strategy could not be loaded: its file
# raised, or has nothing the live service can call.
_NOT_LOADED = 'strategy_runtime.yaml entry accepted, its strategy did not load - '


def refused_entry_warning(name: str, reason: str) -> str:
    import json
    return '{}{}: {}'.format(_REFUSED_ENTRY, json.dumps(str(name)), reason)


def not_loaded_warning(name: str, reason: str) -> str:
    import json
    return '{}{}: {}'.format(_NOT_LOADED, json.dumps(str(name)), reason)


def not_loaded_in(warnings: Optional[List[Any]]) -> Dict[str, str]:
    """The strategies a reload's warnings say did not load: {name: reason}."""
    return refused_entries_in([_REFUSED_ENTRY + line[len(_NOT_LOADED):] for line in warnings or []
                               if isinstance(line, str) and line.startswith(_NOT_LOADED)])


def refused_entries_in(warnings: Optional[List[Any]]) -> Dict[str, str]:
    """The refused entries a reload's warnings name: {name: reason}. A line
    that is not one of ``refused_entry_warning``'s is not an entry."""
    import json
    refused: Dict[str, str] = {}
    for line in warnings or []:
        if not isinstance(line, str) or not line.startswith(_REFUSED_ENTRY):
            continue
        try:
            name, end = json.JSONDecoder().raw_decode(line[len(_REFUSED_ENTRY):])
        except ValueError:
            continue
        rest = line[len(_REFUSED_ENTRY) + end:]
        if isinstance(name, str) and rest.startswith(': '):
            refused[name] = rest[2:]
    return refused
