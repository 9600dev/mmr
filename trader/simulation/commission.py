"""What a broker charges for one order, for the backtester.

A charge per share with no minimum is not what an account pays: at 0.005 a
share a 1,900 order of a 32.00 stock costs 0.29, and IBKR charges 1.00 (USD)
or 6.00 (AUD) for it. On a small fixed notional per trade that difference is
larger than most of the edges measured here.
"""

from dataclasses import dataclass
from typing import Dict

import math


@dataclass(frozen=True)
class CommissionRule:
    """The charge for ONE order: a rate, at least ``minimum``, and never more
    than ``max_pct`` of the trade's value (0 = no such cap)."""

    per_share: float = 0.0      # money per share
    pct: float = 0.0            # fraction of the trade's value
    minimum: float = 0.0        # money per order
    max_pct: float = 0.0        # fraction of the trade's value; wins over `minimum`
    source: str = ''            # where the figures come from; part of the run's stamp

    def charge(self, quantity: float, price: float) -> float:
        value = quantity * price
        fee = max(quantity * self.per_share + value * self.pct, self.minimum)
        return min(fee, value * self.max_pct) if self.max_pct else fee

    def __str__(self) -> str:
        rate = f'{self.pct * 100:g}% of value' if self.pct else f'{self.per_share:g}/share'
        text = f'{rate} min {self.minimum:g}/order'
        if self.max_pct:
            text += f' max {self.max_pct * 100:g}% of value'
        return f'{text} ({self.source})' if self.source else text


# IBKR's public price list, "Commissions Stocks", FIXED pricing, read on
# 2026-12-22 for the regions these currencies trade in:
#   https://www.interactivebrokers.com/en/pricing/commissions-stocks.php
#       USD 0.005 per share, minimum USD 1.00 per order, maximum 1% of trade value
#       CAD 0.01 per share, minimum CAD 1.00 per order, maximum 0.5% of trade value
#   https://www.interactivebrokers.com/en/pricing/commissions-stocks-asia-pacific.php
#       AUD 0.08% of trade value, minimum AUD 6.00 per order
#       HKD 0.08% of trade value, minimum HKD 18.00 per order
#       SGD 0.08% of trade value, minimum SGD 2.50 per order
# (The pages refuse an automated read; the figures are those the search index
# shows from them. The paper account's own ASX orders were charged AUD 6.00.)
# When the maximum per order is below the minimum, the maximum is charged.
# Taxes and third-party charges - Hong Kong's stamp duty, GST, the US
# regulatory fees on a sale - are NOT in these figures.
IBKR_FIXED_STOCK: Dict[str, CommissionRule] = {
    'USD': CommissionRule(per_share=0.005, minimum=1.0, max_pct=0.01, source='IBKR fixed, USD'),
    'CAD': CommissionRule(per_share=0.01, minimum=1.0, max_pct=0.005, source='IBKR fixed, CAD'),
    'AUD': CommissionRule(pct=0.0008, minimum=6.0, source='IBKR fixed, AUD'),
    'HKD': CommissionRule(pct=0.0008, minimum=18.0, source='IBKR fixed, HKD'),
    'SGD': CommissionRule(pct=0.0008, minimum=2.5, source='IBKR fixed, SGD'),
}


def parse_commission(text: str) -> CommissionRule:
    """``RATE[:MINIMUM[:CAP%]]``, RATE per share (``0.005``) or a percentage of
    the trade's value (``0.08%``): ``0.005:1:1%`` is IBKR's US rule and
    ``0.005`` what every run was charged before 2026-12-22."""
    def number(part: str, *, percent: bool) -> float:
        body = part.strip()
        if body.endswith('%') != percent:
            raise ValueError
        value = float(body[:-1]) / 100.0 if percent else float(body)
        if not math.isfinite(value) or value < 0:
            raise ValueError
        return value

    parts = str(text).split(':')
    try:
        if len(parts) > 3:
            raise ValueError
        is_pct = parts[0].strip().endswith('%')
        rate = number(parts[0], percent=is_pct)
        return CommissionRule(
            per_share=0.0 if is_pct else rate, pct=rate if is_pct else 0.0,
            minimum=number(parts[1], percent=False) if len(parts) > 1 else 0.0,
            max_pct=number(parts[2], percent=True) if len(parts) > 2 else 0.0,
            source='--commission')
    except ValueError:
        raise ValueError(
            f'commission {text!r} is not RATE[:MINIMUM[:CAP%]], e.g. 0.005:1:1% '
            f'(per share) or 0.08%:6 (percent of the trade value)') from None
