"""What trader_service answers when it is asked ``get_opening_quote`` - for the fake
servers of this suite.

Not a test file.

``MMR.approve`` turns a proposal's AMOUNT into shares, for an entry that does not
reduce a position, only on a quote the SERVER calls usable for an opening, and
``MMR.to_market`` asks the same question before it cancels an order whose market
replacement would open (owner decision 7 of 2026-12-13, "openings only"; BUG-64).
Both ask one RPC, ``get_opening_quote(contract)``, and read the prices from its
answer. A fake RPC surface that stands where trader_service does therefore has to
answer it, from the quote it holds for the instrument.

``opening_quote_answer(quote)`` is that answer, and it is not written here: it is
what the production reader, ``Trader.opening_quote``, says of ``quote`` - the same
dict, the same verdict, the same sentences - on a Trader that holds nothing but
this quote (no setting: the default bound; ``lost_at``: the instant market data
was last lost, None for "no loss on record"). So a quote a fake stamps "received
just now, live" (``tests/quote_support.py``) is usable here exactly when the
server would call it usable, and a fake cannot drift from the rule.

``opening_quote_unreadable(failure)`` is the answer for a quote that could not be
read at all.
"""
from __future__ import annotations

from types import SimpleNamespace
from typing import Any, Optional

from trader.trading.trading_runtime import Trader


def _answer_of(reading, lost_at: Optional[float] = None) -> dict:
    """Run ``Trader.opening_quote`` to its answer. Its one await is the read of the
    quote, which ``reading`` answers at once, so the coroutine is stepped by hand:
    no event loop is needed, and none is disturbed when the caller has one."""
    trader = object.__new__(Trader)
    trader.client = SimpleNamespace(get_snapshot=reading, _md_lost_at=lost_at)
    stepped = trader.opening_quote(SimpleNamespace(conId=0, symbol='', secType='STK'))
    try:
        stepped.send(None)
    except StopIteration as done:
        return done.value
    stepped.close()
    raise RuntimeError('Trader.opening_quote waited for something other than its one read of the quote')


def opening_quote_answer(quote: Any, *, lost_at: Optional[float] = None) -> dict:
    """``get_opening_quote``'s answer for a server whose quote of the instrument is ``quote``."""
    async def reading(contract):
        return quote

    return _answer_of(reading, lost_at)


def opening_quote_unreadable(failure: BaseException) -> dict:
    """``get_opening_quote``'s answer for a server whose read of the quote raises ``failure``."""
    async def reading(contract):
        raise failure

    return _answer_of(reading)
