"""Position sizing — portfolio-aware sizing with hard limits and risk appetite.

The full ``PositionSizer.compute`` pipeline reads config + portfolio/liquidity
state and threads a human-readable reasoning string through many branches, so
it is not a clean target for a single contract. Instead the genuinely pure,
referentially-transparent sub-steps are factored into module-level helpers
(``_confidence_scale``, ``_volatility_multiplier``, ``compute_atr``) that carry
``deal`` contracts and are symbolically checked by CrossHair. Each encodes a
"result stays inside its documented band" invariant (confidence scale in
[min_scale, 1], volatility multiplier in [vol_scale_min, vol_scale_max], ATR
non-negative), which is exactly the "result >= 0 / result <= active cap" shape
the sizing safety story depends on.
"""

import math
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import List, Optional

import deal
import yaml


_DEFAULT_CONFIG_NAME = 'position_sizing.yaml'

RISK_MULTIPLIERS = {
    'conservative': 0.5,
    'moderate': 1.0,
    'aggressive': 1.5,
}


@deal.safe
@deal.pre(lambda min_confidence_scale, confidence: 0.0 <= min_confidence_scale <= 1.0)
@deal.ensure(lambda _: _.min_confidence_scale - 1e-9 <= _.result <= 1.0 + 1e-9)
def _confidence_scale(min_confidence_scale: float, confidence: float) -> float:
    """Linear confidence→scale map used by the sizer (step 2).

    ``confidence`` is clamped to [0, 1], then scaled so scale=min at
    confidence 0 and scale=1 at confidence 1. Result is bounded to
    [min_confidence_scale, 1] — the documented band — so it can only shrink,
    never inflate, the base size.
    """
    confidence = max(0.0, min(1.0, confidence))
    return min_confidence_scale + (1.0 - min_confidence_scale) * confidence


@deal.safe
@deal.pre(lambda reference_atr_pct, atr_pct, vol_scale_min, vol_scale_max: reference_atr_pct > 0 and atr_pct > 0 and 0 < vol_scale_min <= vol_scale_max)  # noqa: E501
@deal.ensure(lambda _: _.vol_scale_min - 1e-9 <= _.result <= _.vol_scale_max + 1e-9)
def _volatility_multiplier(reference_atr_pct: float, atr_pct: float,
                           vol_scale_min: float, vol_scale_max: float) -> float:
    """Inverse-ATR volatility multiplier (sizer step 2b).

    Higher ATR% → smaller multiplier. The raw ratio is clamped to
    [vol_scale_min, vol_scale_max], so the result never escapes that band —
    a volatile stock is always sized down, a stable one up, within the caps.
    """
    floor = reference_atr_pct * 0.25
    vol_multiplier = reference_atr_pct / max(atr_pct, floor)
    return max(vol_scale_min, min(vol_scale_max, vol_multiplier))


@dataclass
class VolatilityInfo:
    """ATR-based volatility snapshot for a symbol."""
    atr: float = 0.0        # 14-period ATR in dollars
    price: float = 0.0

    @property
    def atr_pct(self) -> float:
        """ATR as a percentage of price."""
        return self.atr / self.price if self.price > 0 and self.atr > 0 else 0.0


@deal.pre(lambda highs, lows, closes, period=14: period >= 1)
@deal.ensure(lambda _: _.result is None or _.result >= 0.0)
def compute_atr(highs: List[float], lows: List[float], closes: List[float],
                period: int = 14) -> Optional[float]:
    """Compute Average True Range (ATR) from OHLC data.

    TR = max(H-L, |H-prevC|, |L-prevC|), then SMA over period.
    Returns None if insufficient data. Precondition: period >= 1 (the SMA
    divides by it). Postcondition: None, or a non-negative ATR (it is a mean
    of non-negative true ranges).
    """
    n = len(highs)
    if len(lows) != n or len(closes) != n:
        return None

    # Drop bars with a missing/non-finite H, L or C. A single NaN (e.g. an
    # injected null-day marker for a holiday) — or a ±inf price — otherwise
    # propagates through subtraction/max()/sum() (inf - inf = NaN) and makes the
    # whole ATR NaN, which silently disabled volatility-aware sizing for any
    # symbol whose history had even one gap bar. Non-finite is non-finite: drop
    # it. (This keeps the postcondition — a non-negative ATR — universally true.)
    def _bad(x) -> bool:
        return x is None or (isinstance(x, float) and not math.isfinite(x))

    triples = [(h, l, c) for h, l, c in zip(highs, lows, closes)
               if not (_bad(h) or _bad(l) or _bad(c))]
    if len(triples) < period + 1:
        return None

    true_ranges = []
    for i in range(1, len(triples)):
        h, l, _ = triples[i]
        prev_c = triples[i - 1][2]
        hl = h - l
        hc = abs(h - prev_c)
        lc = abs(l - prev_c)
        true_ranges.append(max(hl, hc, lc))

    if len(true_ranges) < period:
        return None

    # SMA of last `period` true ranges
    return sum(true_ranges[-period:]) / period


def _default_path() -> Path:
    from trader.container import ensure_config_dir
    return ensure_config_dir() / _DEFAULT_CONFIG_NAME


@dataclass
class PositionSizingConfig:
    """Hard limits + appetite knobs. Loaded from YAML, editable via CLI."""

    # Hard limits (cannot be overridden)
    min_position_usd: float = 500.0
    max_position_usd: float = 25_000.0
    max_position_pct: float = 0.10        # max 10% of net liq in one position
    max_total_exposure_pct: float = 0.80  # max 80% of net liq deployed
    max_positions: int = 20

    # Risk appetite (adjustable per session via CLI)
    base_position_usd: float = 5000.0     # default position size at confidence=1.0
    base_position_pct: float = 0.0        # % of net liq as base (0 = use fixed base_position_usd)
    risk_level: str = 'moderate'          # conservative / moderate / aggressive
    daily_loss_limit_usd: float = 2000.0  # stop proposing after this daily loss

    # Confidence scaling
    min_confidence_scale: float = 0.3     # at confidence=0.0, size = base * 0.3

    # Volatility adjustment
    volatility_adjustment: bool = True
    reference_atr_pct: float = 0.02      # 2% ATR = "normal" → multiplier 1.0
    vol_scale_min: float = 0.25          # volatile stock still gets ≥25% of base
    vol_scale_max: float = 2.0           # stable stock gets up to 2x base

    # Liquidity constraints
    max_adv_pct: float = 0.02            # max 2% of avg daily volume (exit within a day)
    spread_penalty_threshold: float = 0.005  # start penalizing above 0.5% spread
    spread_penalty_factor: float = 0.5   # at threshold, reduce size by up to 50%

    @staticmethod
    def load(path: Optional[str] = None) -> 'PositionSizingConfig':
        """Load from YAML file. Returns default if file doesn't exist."""
        filepath = Path(path) if path else _default_path()
        if not filepath.exists():
            return PositionSizingConfig()
        try:
            with open(filepath) as f:
                data = yaml.safe_load(f) or {}
            return PositionSizingConfig(
                min_position_usd=float(data.get('min_position_usd', 500.0)),
                max_position_usd=float(data.get('max_position_usd', 25_000.0)),
                max_position_pct=float(data.get('max_position_pct', 0.10)),
                max_total_exposure_pct=float(data.get('max_total_exposure_pct', 0.80)),
                max_positions=int(data.get('max_positions', 20)),
                base_position_usd=float(data.get('base_position_usd', 5000.0)),
                base_position_pct=float(data.get('base_position_pct', 0.0)),
                risk_level=str(data.get('risk_level', 'moderate')),
                daily_loss_limit_usd=float(data.get('daily_loss_limit_usd', 2000.0)),
                min_confidence_scale=float(data.get('min_confidence_scale', 0.3)),
                volatility_adjustment=bool(data.get('volatility_adjustment', True)),
                reference_atr_pct=float(data.get('reference_atr_pct', 0.02)),
                vol_scale_min=float(data.get('vol_scale_min', 0.25)),
                vol_scale_max=float(data.get('vol_scale_max', 2.0)),
                max_adv_pct=float(data.get('max_adv_pct', 0.02)),
                spread_penalty_threshold=float(data.get('spread_penalty_threshold', 0.005)),
                spread_penalty_factor=float(data.get('spread_penalty_factor', 0.5)),
            )
        except Exception as ex:
            # A config that EXISTS but won't parse is an operator error. Silently
            # falling back to built-in defaults would size positions against
            # limits the operator never chose (e.g. a much larger base size).
            raise ValueError(
                f'failed to parse position sizing config {filepath}: {ex}') from ex

    def save(self, path: Optional[str] = None) -> None:
        """Save to YAML file."""
        filepath = Path(path) if path else _default_path()
        filepath.parent.mkdir(parents=True, exist_ok=True)
        content = (
            '# Position Sizing — hard limits and risk appetite.\n'
            '# Edit this file or use the `session` CLI command.\n\n'
        )
        content += yaml.dump(self.to_dict(), default_flow_style=False, sort_keys=False)
        with open(filepath, 'w') as f:
            f.write(content)

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class PortfolioState:
    """Snapshot of current portfolio for sizing decisions.

    ``net_liquidation_evaluable`` disambiguates the two very different situations
    that both arrive as ``net_liquidation == 0.0``, and which the sizer previously
    could not tell apart:

      * **False (default) — "I could not read it."** ``propose`` is documented to
        work with trader_service down, and ``_get_portfolio_state`` returns a bare
        ``PortfolioState()`` when the account RPC fails. Falling back to a flat
        ``base_position_usd`` is the INTENDED behaviour there, so percentage caps
        computed against an unknown account are meaningless rather than violated.
      * **True — "I read it, and it is this."** Now a zero or negative value means
        a genuinely worthless account, which must not trade at all.

    Mirrors the ``*_evaluable`` tri-state that ``RiskInputs`` already uses in the
    risk gate. Default False so every existing caller keeps its current
    behaviour — the flag only ever ADDS a refusal, for the one case a caller
    explicitly asserts it measured.
    """
    net_liquidation: float = 0.0
    net_liquidation_evaluable: bool = False
    gross_position_value: float = 0.0
    available_funds: float = 0.0
    daily_pnl: float = 0.0
    # The same day added in the instruments' own currencies, when daily_pnl was
    # converted from them; None when nothing was. Read by MMR.propose alone.
    daily_pnl_unconverted: Optional[float] = None
    position_count: int = 0
    pending_proposal_value: float = 0.0   # sum of PENDING proposal amounts
    rpc_errors: List[str] = field(default_factory=list)

    @property
    def current_exposure_pct(self) -> float:
        if self.net_liquidation <= 0:
            return 0.0
        return self.gross_position_value / self.net_liquidation

    @property
    def remaining_capacity_usd(self) -> float:
        if self.net_liquidation <= 0:
            return 0.0
        max_exposure = self.net_liquidation * 0.80  # uses default; overridden by sizer
        return max(0.0, max_exposure - self.gross_position_value - self.pending_proposal_value)


@dataclass
class LiquidityInfo:
    """Market microstructure snapshot for liquidity-aware sizing."""
    avg_daily_volume: float = 0.0      # shares/day (e.g. 20-day ADV)
    bid: float = 0.0
    ask: float = 0.0
    last: float = 0.0
    bid_size: float = 0.0              # top-of-book bid size (shares)
    ask_size: float = 0.0              # top-of-book ask size (shares)

    @property
    def spread(self) -> float:
        """Absolute bid-ask spread in dollars."""
        if self.bid > 0 and self.ask > 0 and self.ask >= self.bid:
            return self.ask - self.bid
        return 0.0

    @property
    def spread_pct(self) -> float:
        """Spread as a fraction of mid price."""
        mid = self.mid_price
        if mid > 0:
            return self.spread / mid
        return 0.0

    @property
    def mid_price(self) -> float:
        if self.bid > 0 and self.ask > 0:
            return (self.bid + self.ask) / 2
        return self.last or 0.0

    @property
    def has_data(self) -> bool:
        """True if we have enough data for liquidity checks."""
        return self.avg_daily_volume > 0 or (self.bid > 0 and self.ask > 0)


@dataclass
class SizingResult:
    """Output of the sizer — includes the amount and the reasoning."""
    amount_usd: float
    quantity: int = 0                     # filled in if price is known
    reasoning: str = ''                   # human/LLM-readable explanation
    warnings: list[str] = field(default_factory=list)
    capped_by: str = ''                   # which limit capped it, if any


QUOTED_APART = 0.0005            # of the price: ten times and more what the two sides of a liquid pair are apart


def discount_own_quotes(
    bid: float, ask: float, last: float,
    own_limits: list,
    tolerance: float = 0.005,
    quoted_only: bool = False,
    sizes: tuple = (0.0, 0.0),
) -> tuple:
    """Drop a top-of-book side that is just our own resting limit order.

    On IB paper (and thin books) our own working BUY LMT can BE the best bid:
    a resting BUY 10 on F made the snapshot report bid=10 against an NBBO of
    12.39, and sizing then applied a 19% spread penalty to a liquid name.

    ``own_limits`` is ``[(action, limit_price), ...]`` for our working orders,
    or ``[(action, limit_price, what is left of it), ...]``,
    on this contract. A side is discarded (set to 0 = unknown, which disables
    the spread penalty rather than inventing a spread) when it equals one of
    our limits and sits more than ``tolerance`` away from ``last``.

    ``quoted_only``: a currency pair or a spot metal has no last trade, and its
    two sides are a few hundredths of a percent apart. There a side is held
    against the other one, and is ours when it is ``QUOTED_APART`` away or more:
    with 2,000 AUD.USD for sale at 0.6580 IB paper said 0.64897 to 0.6580 of a
    market that was at 0.64897 to 0.64899 (2026-12-29).

    ``sizes``: how much is bid and asked there. Where that is no more than our own
    orders at that price nobody else stands there, and ``QUOTED_APART`` from the last
    trade is enough: with 3 1OZ for sale at 3543 IB paper asked 3543 for 3, of a gold
    future that traded at 3528.25 with an ask of 3528.50 (2026-12-30): 0.42% away.

    Returns ``(bid, ask, notes)``.
    """
    notes: list = []

    def _ours_at(px: float, side: str) -> Optional[float]:
        """What is left of our orders at that price (0 where it is not stated); None where there is none."""
        left = None
        for action, lmt, *rest in own_limits or []:
            try:
                lmt_f = float(lmt)
            except (TypeError, ValueError):
                continue
            if str(action).upper() == side and lmt_f > 0 and abs(lmt_f - px) <= 1e-9 + 1e-6 * px:
                left = (left or 0.0) + (float(rest[0]) if rest else 0.0)
        return left

    def is_ours(px: float, side: str, other: float, size: float) -> bool:
        left = _ours_at(px, side) if px > 0 else None
        if left is None:
            return False
        if last > 0:
            alone = 0 < size <= left
            return abs(px - last) / last > tolerance or (alone and abs(px - last) / last >= QUOTED_APART)
        return quoted_only and other > 0 and abs(px - other) / other >= QUOTED_APART

    own_bid = is_ours(bid, 'BUY', ask, sizes[0])
    own_ask = is_ours(ask, 'SELL', bid, sizes[1])
    if own_bid:
        notes.append(f'bid {bid:g} is our own resting BUY limit — ignored for spread')
        bid = 0.0
    if own_ask:
        notes.append(f'ask {ask:g} is our own resting SELL limit — ignored for spread')
        ask = 0.0
    return bid, ask, notes


class PositionSizer:
    """Stateless sizing algorithm. Takes config + state -> SizingResult."""

    def __init__(self, config: PositionSizingConfig,
                 gate_daily_loss_limit: Optional[float] = None):
        """``gate_daily_loss_limit`` is the risk gate's ``max_daily_loss``.

        The gate is what actually blocks orders, so a sizing limit looser than
        it never fires (sizing said $2000 while orders stopped at $1000). When
        given, sizing enforces the STRICTER of the two; ``None`` keeps the
        sizing-only behaviour.
        """
        self.config = config
        self.gate_daily_loss_limit = gate_daily_loss_limit

    @property
    def effective_daily_loss_limit(self) -> float:
        """The daily-loss limit actually in force: min(sizing, risk gate)."""
        cfg_limit = float(self.config.daily_loss_limit_usd)
        gate = self.gate_daily_loss_limit
        if gate is not None and gate > 0 and gate < cfg_limit:
            return float(gate)
        return cfg_limit

    def daily_loss_limit_source(self) -> str:
        """Which config the effective daily-loss limit comes from."""
        gate = self.gate_daily_loss_limit
        if gate is not None and gate > 0 and gate < float(self.config.daily_loss_limit_usd):
            return 'risk_gate.max_daily_loss'
        return 'position_sizing.daily_loss_limit_usd'

    def compute(
        self,
        confidence: float = 0.0,
        portfolio_state: Optional[PortfolioState] = None,
        price: float = 0.0,
        liquidity: Optional[LiquidityInfo] = None,
        volatility: Optional[VolatilityInfo] = None,
    ) -> SizingResult:
        """Compute position size.

        1. Start with base_position_usd * risk_multiplier
        2. Scale by confidence (min_confidence_scale -> 1.0)
        2b. Apply volatility adjustment (ATR-inverse scaling)
        3. Clamp to [min_position_usd, max_position_usd]
        4. Check portfolio constraints (max_position_pct, max_total_exposure_pct, max_positions)
        5. Check daily loss limit
        6. Apply liquidity constraints (ADV cap, spread penalty)
        7. Return result with reasoning
        """
        cfg = self.config
        state = portfolio_state or PortfolioState()
        warnings: list[str] = []
        capped_by = ''

        # A MEASURED account value of <= 0 means there is nothing to trade
        # against, so every percentage cap is genuinely zero and any amount would
        # breach it. Refuse rather than emit a number.
        #
        # Deliberately gated on net_liquidation_evaluable: an UNREADABLE value
        # (the flag's default) must keep falling back to the flat base size,
        # because that is the documented offline-`propose` path. An earlier
        # attempt at this refused on the value alone and broke 45 tests by
        # collapsing that fallback — the flag is what makes the two cases
        # distinguishable at all.
        if state.net_liquidation_evaluable and state.net_liquidation <= 0:
            warnings.append(
                f'NetLiquidation was read as {state.net_liquidation:,.2f} — an account '
                'with no value cannot support a position; every percentage cap is zero.'
            )
            return SizingResult(
                amount_usd=0.0, quantity=0,
                reasoning='no size: measured NetLiquidation is not positive',
                warnings=warnings, capped_by='net-liq-not-positive',
            )

        # 1. Base * risk multiplier
        risk_mult = RISK_MULTIPLIERS.get(cfg.risk_level, 1.0)
        if cfg.base_position_pct > 0 and state.net_liquidation > 0:
            base = state.net_liquidation * cfg.base_position_pct
        else:
            base = cfg.base_position_usd
        raw = base * risk_mult

        # 2. Scale by confidence. NaN must not size: min(1.0, nan) is 1.0, so
        # an unreadable confidence was sized as FULL confidence.
        if not math.isfinite(confidence):
            confidence = 0.0
        confidence = max(0.0, min(1.0, confidence))
        scale = _confidence_scale(cfg.min_confidence_scale, confidence)
        sized = raw * scale

        if cfg.base_position_pct > 0 and state.net_liquidation > 0:
            parts = [f'base ${base:,.0f} ({cfg.base_position_pct:.1%} of ${state.net_liquidation:,.0f})']
        else:
            parts = [f'base ${base:,.0f}']
        if risk_mult != 1.0:
            parts.append(f'risk {cfg.risk_level} ({risk_mult}x)')
        parts.append(f'confidence {confidence:.1f} (scale {scale:.2f})')

        # 2b. Volatility adjustment — inverse ATR scaling
        vol = volatility
        if cfg.volatility_adjustment and vol and vol.atr_pct > 0:
            # Higher ATR% → smaller multiplier (more volatile = fewer shares).
            # Pure, contracted: result is clamped to [vol_scale_min, vol_scale_max].
            vol_multiplier = _volatility_multiplier(
                cfg.reference_atr_pct, vol.atr_pct, cfg.vol_scale_min, cfg.vol_scale_max)
            sized *= vol_multiplier
            parts.append(f'vol ATR {vol.atr_pct:.2%} (mult {vol_multiplier:.2f}x)')
        elif cfg.volatility_adjustment and (vol is None or vol.atr_pct == 0):
            parts.append('no volatility data')

        parts.append(f'= ${sized:,.0f}')

        # 3. Clamp to hard limits
        if sized < cfg.min_position_usd:
            sized = cfg.min_position_usd
            capped_by = 'min_position_usd'
            parts.append(f'clamped to min ${cfg.min_position_usd:,.0f}')
        elif sized > cfg.max_position_usd:
            sized = cfg.max_position_usd
            capped_by = 'max_position_usd'
            parts.append(f'clamped to max ${cfg.max_position_usd:,.0f}')

        # 4. Portfolio constraints (only if we have portfolio data)
        if state.net_liquidation > 0:
            # Max % of net liq per position
            max_by_pct = state.net_liquidation * cfg.max_position_pct
            if sized > max_by_pct:
                sized = max_by_pct
                capped_by = 'max_position_pct'
                parts.append(f'capped by {cfg.max_position_pct:.0%} of net liq (${max_by_pct:,.0f})')

            # Max total exposure
            current_total = state.gross_position_value + state.pending_proposal_value
            max_total = state.net_liquidation * cfg.max_total_exposure_pct
            remaining = max(0.0, max_total - current_total)
            if sized > remaining:
                sized = max(0.0, remaining)
                capped_by = 'max_total_exposure_pct'
                parts.append(f'capped by exposure limit (${remaining:,.0f} remaining)')

            exposure_pct = state.current_exposure_pct
            if exposure_pct >= cfg.max_total_exposure_pct * 0.9:
                warnings.append(
                    f'Exposure at {exposure_pct:.0%} '
                    f'(limit {cfg.max_total_exposure_pct:.0%})'
                )

        # Max positions
        if state.position_count >= cfg.max_positions:
            sized = 0.0
            capped_by = 'max_positions'
            warnings.append(
                f'At position limit ({state.position_count}/{cfg.max_positions})'
            )

        # 5. Daily loss limit (the stricter of sizing's and the risk gate's)
        loss_limit = self.effective_daily_loss_limit
        if state.daily_pnl < 0 and abs(state.daily_pnl) >= loss_limit:
            sized = 0.0
            capped_by = 'daily_loss_limit'
            warnings.append(
                f'Daily loss ${abs(state.daily_pnl):,.0f} '
                f'exceeds limit ${loss_limit:,.0f}'
            )
        elif state.daily_pnl < 0 and abs(state.daily_pnl) >= loss_limit * 0.8:
            warnings.append(
                f'Daily loss ${abs(state.daily_pnl):,.0f} '
                f'approaching limit ${loss_limit:,.0f}'
            )

        # 6. Liquidity constraints
        liq = liquidity
        # Use liquidity mid/last as effective price if price not explicitly provided
        effective_price = price
        if effective_price <= 0 and liq and liq.mid_price > 0:
            effective_price = liq.mid_price

        if liq and liq.has_data and sized > 0:
            # ADV cap — don't take more than max_adv_pct of average daily volume
            if liq.avg_daily_volume > 0 and effective_price > 0:
                max_shares_by_adv = liq.avg_daily_volume * cfg.max_adv_pct
                max_by_adv = max_shares_by_adv * effective_price
                if sized > max_by_adv:
                    sized = max_by_adv
                    capped_by = 'adv_liquidity'
                    parts.append(
                        f'capped by {cfg.max_adv_pct:.1%} of ADV '
                        f'({liq.avg_daily_volume:,.0f} shares, '
                        f'max {max_shares_by_adv:,.0f} shares = ${max_by_adv:,.0f})'
                    )
                elif liq.avg_daily_volume > 0 and effective_price > 0:
                    position_shares = sized / effective_price
                    adv_pct = position_shares / liq.avg_daily_volume
                    if adv_pct > cfg.max_adv_pct * 0.5:
                        warnings.append(
                            f'Position is {adv_pct:.1%} of ADV '
                            f'(limit {cfg.max_adv_pct:.1%})'
                        )

            # Spread penalty — wide spreads = illiquidity, reduce size proportionally.
            # threshold <= 0 disables the penalty (a zero threshold has no
            # meaningful ratio and would divide by zero below).
            if cfg.spread_penalty_threshold > 0 and liq.spread_pct > cfg.spread_penalty_threshold:
                # Linear penalty: at threshold spread = full penalty factor reduction
                # spread_ratio of 1.0 = at threshold, 2.0 = 2x threshold, etc.
                spread_ratio = liq.spread_pct / cfg.spread_penalty_threshold
                # Penalty scales from 0 at threshold to spread_penalty_factor at 2x threshold+
                penalty = min(cfg.spread_penalty_factor, cfg.spread_penalty_factor * (spread_ratio - 1.0))
                reduction = 1.0 - penalty
                before = sized
                # A penalty factor > 1 can make the reduction negative; a
                # negative size would escape the min-size refusal below.
                sized = max(0.0, sized * reduction)
                if capped_by == '':
                    capped_by = 'spread_penalty'
                parts.append(
                    f'spread penalty {penalty:.0%} '
                    f'(spread {liq.spread_pct:.2%}, threshold {cfg.spread_penalty_threshold:.2%})'
                )
                warnings.append(
                    f'Wide spread: {liq.spread_pct:.2%} '
                    f'(${liq.spread:.2f}, bid {liq.bid:.2f} / ask {liq.ask:.2f})'
                )

            # Book depth warning — if sized shares > top-of-book, you'll walk the book
            if effective_price > 0 and sized > 0:
                sized_shares = sized / effective_price
                book_size = liq.bid_size if liq.bid_size > 0 else liq.ask_size
                if book_size > 0 and sized_shares > book_size:
                    warnings.append(
                        f'Order ({sized_shares:,.0f} shares) exceeds '
                        f'top-of-book depth ({book_size:,.0f} shares) — expect slippage'
                    )

        # Ensure minimum if still positive
        if 0 < sized < cfg.min_position_usd:
            sized = 0.0
            capped_by = 'below_minimum_after_constraints'
            warnings.append(
                f'Sized amount below minimum ${cfg.min_position_usd:,.0f} after constraints'
            )

        # Compute quantity if price known (use effective_price which may come from liquidity)
        quantity = 0
        qty_price = effective_price if effective_price > 0 else price
        if qty_price > 0 and sized > 0:
            quantity = int(sized / qty_price)
            if quantity == 0 and sized >= cfg.min_position_usd:
                warnings.append(f'Price ${qty_price:,.2f} too high for sized amount ${sized:,.0f}')

        reasoning = '; '.join(parts)

        return SizingResult(
            amount_usd=round(sized, 2),
            quantity=quantity,
            reasoning=reasoning,
            warnings=warnings,
            capped_by=capped_by,
        )

    def session_summary(self, portfolio_state: Optional[PortfolioState] = None) -> dict:
        """Returns a dict suitable for LLM consumption."""
        cfg = self.config
        state = portfolio_state or PortfolioState()

        # Compute recommended sizes at different confidence levels
        high = self.compute(confidence=0.9, portfolio_state=state)
        medium = self.compute(confidence=0.5, portfolio_state=state)
        low = self.compute(confidence=0.2, portfolio_state=state)

        # Capacity
        remaining_usd = 0.0
        remaining_positions = cfg.max_positions - state.position_count
        if state.net_liquidation > 0:
            current_total = state.gross_position_value + state.pending_proposal_value
            max_total = state.net_liquidation * cfg.max_total_exposure_pct
            remaining_usd = max(0.0, max_total - current_total)

        # Collect all warnings
        all_warnings = list(set(high.warnings + medium.warnings + low.warnings))
        gate = self.gate_daily_loss_limit
        if gate is not None and gate > 0 and abs(gate - float(cfg.daily_loss_limit_usd)) > 1e-9:
            all_warnings.append(
                f'Daily loss limits disagree: position_sizing ${cfg.daily_loss_limit_usd:,.0f} '
                f'vs risk gate ${gate:,.0f} — enforcing ${self.effective_daily_loss_limit:,.0f}'
            )

        # Surface RPC fetch failures loudly. When get_account_values or
        # ib.portfolio() raise, _get_portfolio_state returns zeros — without
        # this warning the output would look identical to a genuinely empty
        # account, which silently mis-sizes every downstream proposal.
        if state.rpc_errors:
            all_warnings.append(
                "Portfolio snapshot is incomplete — one or more RPC calls "
                "to trader_service failed. The zeros below are NOT a real "
                "account state; they reflect missing data. Failed sources: "
                + "; ".join(state.rpc_errors)
            )

        # Cross-check: gross_position_value comes from IB's accountSummary
        # (one RPC), position_count comes from ib.portfolio() (a different
        # subscription). If the account summary says there's meaningful
        # position value but enumeration returns zero positions, the
        # portfolio subscription didn't fire — typically a stale clientId
        # from a prior crash, or a race with ib_async's auto-subscribe.
        # Flag it loudly so the user doesn't chase ghost "Exposure 99%"
        # warnings when the real problem is a disconnected feed.
        if (
            state.gross_position_value > 1000.0
            and state.position_count == 0
            and state.net_liquidation > 0
        ):
            all_warnings.append(
                f"Portfolio feed inconsistency: IB reports "
                f"${state.gross_position_value:,.0f} in positions but MMR sees 0 "
                f"(ib.portfolio() returned empty). This is almost always a "
                f"stale-clientId / subscription race on trader_service startup. "
                f"Fix: restart trader_service, wait ~90s for IB Gateway to "
                f"release the clientId, then retry. Exposure % below is not "
                f"trustworthy until resolved."
            )

        # Effective base: pct-derived if active, otherwise fixed
        if cfg.base_position_pct > 0 and state.net_liquidation > 0:
            effective_base = state.net_liquidation * cfg.base_position_pct
        else:
            effective_base = cfg.base_position_usd

        summary = {
            'config': {
                'min_position_usd': cfg.min_position_usd,
                'max_position_usd': cfg.max_position_usd,
                'max_position_pct': cfg.max_position_pct,
                'max_total_exposure_pct': cfg.max_total_exposure_pct,
                'max_positions': cfg.max_positions,
                'base_position_usd': cfg.base_position_usd,
                'base_position_pct': cfg.base_position_pct,
                'effective_base_usd': effective_base,
                'risk_level': cfg.risk_level,
                'daily_loss_limit_usd': cfg.daily_loss_limit_usd,
                'min_confidence_scale': cfg.min_confidence_scale,
                'volatility_adjustment': cfg.volatility_adjustment,
                'reference_atr_pct': cfg.reference_atr_pct,
                'vol_scale_min': cfg.vol_scale_min,
                'vol_scale_max': cfg.vol_scale_max,
                'max_adv_pct': cfg.max_adv_pct,
                'spread_penalty_threshold': cfg.spread_penalty_threshold,
                'spread_penalty_factor': cfg.spread_penalty_factor,
            },
            'portfolio': {
                'net_liquidation': state.net_liquidation,
                'gross_position_value': state.gross_position_value,
                'available_funds': state.available_funds,
                'daily_pnl': state.daily_pnl,
                'position_count': state.position_count,
                'pending_proposal_value': state.pending_proposal_value,
                'exposure_pct': round(state.current_exposure_pct, 4),
                'rpc_errors': list(state.rpc_errors),
            },
            'capacity': {
                'remaining_usd': round(remaining_usd, 2),
                'remaining_positions': max(0, remaining_positions),
            },
            'recommended_sizes': {
                'high_confidence': {
                    'amount_usd': high.amount_usd,
                    'reasoning': high.reasoning,
                    'capped_by': high.capped_by,
                },
                'medium_confidence': {
                    'amount_usd': medium.amount_usd,
                    'reasoning': medium.reasoning,
                    'capped_by': medium.capped_by,
                },
                'low_confidence': {
                    'amount_usd': low.amount_usd,
                    'reasoning': low.reasoning,
                    'capped_by': low.capped_by,
                },
            },
            'warnings': all_warnings,
        }
        if self.gate_daily_loss_limit is not None:
            summary['config'].update({
                'risk_gate_max_daily_loss': self.gate_daily_loss_limit,
                'effective_daily_loss_limit_usd': self.effective_daily_loss_limit,
                'daily_loss_limit_source': self.daily_loss_limit_source(),
            })
        return summary
