"""IB's last prices of currencies against the dollar, for openings in a currency the account states no rate for
(the rule and the reasons: ``pair_rate``).

One of the trader's, on its event loop. ``ask`` goes to IB, before an order takes the account order lock and
never under it; ``beside`` reads what has been told and waits for nothing.
"""

import asyncio
import datetime as dt
import logging
from typing import Any, Awaitable, Callable, Dict, Iterable, Mapping, NamedTuple, Optional, Tuple

from ib_async.contract import Contract

from trader.trading.pair_rate import base_per_dollar, dollar_pair, DOLLAR, rate_to_base, usable


class PairPrice(NamedTuple):
    pair: str               # 'USD.JPY'
    price: float
    day: dt.date            # that the price is of
    asked: float            # when, by the clock

    @property
    def dollar_first(self) -> bool:
        return self.pair.startswith(DOLLAR)

    def __str__(self) -> str:
        return f"IB's price of {self.pair}, {self.price:g} of {self.day:%Y-%m-%d}"


class PairPrices:
    #: How long an opening waits for a price, before it asks for its quote.
    WAIT_S = 4.0
    #: A price is asked for again when the last answer is older than this.
    AGAIN_S = 900.0

    def __init__(self, read: Callable[[Contract, float], Awaitable[Tuple[float, dt.date]]], clock: Callable[[], float]) -> None:
        self._read = read
        self._clock = clock                     # seconds of the epoch
        self._told: Dict[str, PairPrice] = {}

    @staticmethod
    def legs(rates: Mapping[str, float], base: str, currency: str) -> Tuple[str, ...]:
        """Whose prices against the dollar a value in ``currency`` is made of: its own, and that of the account's
        currency where the account states no rate for the dollar."""
        return tuple(each for each in dict.fromkeys((currency,) if DOLLAR in rates else (currency, base)) if dollar_pair(each) is not None)

    @classmethod
    def pairs(cls, rates: Mapping[str, float], base: str, currency: str) -> Tuple[str, ...]:
        """The names of those pairs, as IDEALPRO lists them."""
        return tuple('.'.join(dollar_pair(each) or ()) for each in cls.legs(rates, base, currency))

    def named(self, rates: Mapping[str, float], base: str, currency: str) -> str:
        """Those prices in words, as far as they have been told."""
        return ' and '.join(str(self._told[each]) for each in self.legs(rates, base, currency) if each in self._told)

    def is_recent(self, currency: str) -> bool:
        """Has a price of it been told that is still used?"""
        told = self._told.get(currency)
        return told is not None and usable(told.price, (self._today() - told.day).days)

    def _today(self) -> dt.date:
        return dt.datetime.fromtimestamp(self._clock(), dt.timezone.utc).date()

    def beside(self, rates: Mapping[str, float], base: str, currency: str) -> Dict[str, float]:
        """The account's own rates, and what is known of ``currency`` and of the dollar where it states none."""
        today, more = self._today(), {}
        per_dollar = rates.get(DOLLAR)
        own = self._told.get(base)
        if per_dollar is None and own is not None:
            per_dollar = base_per_dollar(own.price, own.dollar_first, (today - own.day).days)
        if per_dollar is not None:
            more[DOLLAR] = per_dollar
            told = self._told.get(currency)
            rate = None if told is None else rate_to_base(per_dollar, told.price, told.dollar_first, (today - told.day).days)
            if rate is not None:
                more[currency] = rate
        return {**more, **rates}

    def to_ask(self, rates: Mapping[str, float], base: str, currency: str) -> Tuple[str, ...]:
        """Whose price against the dollar an opening in ``currency`` needs and has not been told of late: nobody's
        where the account states the rate, and its own currency's too where the account states none for the dollar."""
        if not base or currency in rates:
            return ()
        now = self._clock()
        return tuple(each for each in self.legs(rates, base, currency)
                     if not (each in self._told and 0 <= now - self._told[each].asked < self.AGAIN_S))

    async def ask(self, currencies: Iterable[str]) -> None:
        """Never raises: without a price the opening has no value, and is refused for that as it always was."""
        await asyncio.gather(*(self._ask_for(each) for each in currencies))

    async def _ask_for(self, currency: str) -> None:
        halves = dollar_pair(currency)
        if halves is None:
            return
        pair = '.'.join(halves)
        try:
            price, day = await self._read(Contract(secType='CASH', symbol=halves[0], currency=halves[1], exchange='IDEALPRO'), self.WAIT_S)
            told = self._told[currency] = PairPrice(pair, float(price), day, self._clock())
            logging.debug('told: %s', told)
        except Exception as ex:                 # noqa: BLE001 - see the docstring of `ask`
            before: Any = self._told.get(currency)
            logging.warning('IB gave no price of %s (%s: %s)%s', pair, type(ex).__name__, ex, f': {before} is used while it is recent' if before else '')
