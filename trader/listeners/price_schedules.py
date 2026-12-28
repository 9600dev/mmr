"""IBKR's price steps of an instrument on its route, asked once a day and kept (``trader/trading/price_steps.py``: what they mean).

Asked when an opening is proposed that states prices, and after IBKR has refused one. Nothing that closes a position asks, no
order waits for it, and what is not answered is no answer: IBKR says what it thinks of the price, as it did before.
"""
from __future__ import annotations

import time
from typing import Any, Dict, Tuple

from ib_async import Contract

from trader.common.ib_compat import market_rule, num_or_none
from trader.listeners.ibreactive import answered_within, contract_details_within
from trader.trading.price_steps import usable
from trader.trading.price_units import usable_magnifier

KEPT_S = 86_400.0                                            # an exchange changes them now and then, over a weekend
WAIT_S = 3.0


class PriceSchedules:
    def __init__(self) -> None:
        self._known: Dict[Tuple[int, str], Tuple[float, dict]] = {}

    async def of(self, ib: Any, contract: Contract) -> dict:
        """``{'steps': [[from, step], ...], 'magnifier': n}``, or ``{'why'}`` they are not known. Never raises."""
        route = (int(contract.conId or 0), str(contract.exchange or '').upper())
        asked = self._known.get(route)
        if asked is not None and time.monotonic() - asked[0] < KEPT_S:
            return asked[1]
        try:
            details = (await contract_details_within(ib, contract, WAIT_S) or [None])[0]
            if details is None:
                return {'why': f'IBKR knows no conId {route[0]} on {route[1] or "no exchange"}'}
            rules = dict(zip(str(details.validExchanges or '').upper().split(','), str(details.marketRuleIds or '').split(',')))
            if not rules.get(route[1], '').strip().isdigit():
                return {'why': f'IBKR names no price schedule of it for {route[1] or "no exchange"}'}
            rule = await answered_within(market_rule(ib, int(rules[route[1]])), WAIT_S, f'price schedule {rules[route[1]]}')
            steps = [[num_or_none(row.lowEdge), num_or_none(row.increment)] for row in rule or ()]
            if any(None in row for row in steps) or not usable(tuple((start or 0.0, step or 0.0) for start, step in steps)):
                return {'why': 'IBKR gave no usable price schedule'}
        except Exception as ex:                              # noqa: BLE001 - whatever it is, the schedule is not known
            return {'why': f'{type(ex).__name__}: {ex}'[:300]}
        said = {'steps': steps, 'magnifier': usable_magnifier(getattr(details, 'priceMagnifier', None)) or 1}
        self._known[route] = (time.monotonic(), said)
        return said
