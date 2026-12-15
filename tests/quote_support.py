"""A quote a test hands to an order path says when it was received and of what type.

Not a test file. It imports nothing from ``trader``.

WHY. An order that opens exposure and takes its size or its value from a quote
is to be refused unless that quote is usable: IBKR reported it as live data, no
halt is reported, its last tick arrived within a bound (60 s by default) and
after any market-data loss on record - and a quote that does not say when it
was received is not usable ("unknown age refuses": the owner's decision 7 of
2026-12-13, BUG-64). Every Ticker IBKR fills says both things: ib_async stamps
a Ticker with the arrival time of each packet that touches it and writes the
market-data type IBKR reports for the request. The quote-shaped stand-ins of
this suite (``SimpleNamespace(bid=..., ask=..., last=...)``, a ``MagicMock``, a
Ticker built by hand) said neither, so to a rule that asks they are all quotes
of unknown age.

WHAT. One statement, and two ways to make it each time a quote is read:

``live_now(quote)``
    the statement: the quote's receive time becomes this instant and its
    market-data type LIVE. For a quote that is built, or handed over, at the
    moment it is read - the ``return`` of a fixture's own snapshot function.

``read_live(quote)``
    for a quote that is built once and read later - a fixture attribute, a
    module-level constant: an async callable to put where
    ``client.get_snapshot`` is (alone, or as an ``AsyncMock``'s
    ``side_effect``), which stamps the quote at EACH read. A quote stamped
    when its module is imported would be past any bound of seconds before
    the suite's second minute.

``live_at_each_read(AsyncMock(return_value=quote))``
    the same for an ``AsyncMock`` whose tests go on handing it quotes through
    ``return_value``: each read answers whichever quote stands there at that
    read, stamped. The mock keeps its accounting and its protocol.

A test that MEANS a quote that is old, delayed, frozen, halted, undated, or
older than a recorded loss says so in its own lines and does not send it
through these: a read stamped here always answers "received just now, live".
A halt a quote states itself is left as stated.

THE CLOCK is ``time.time()``, asked at each stamp. It is the real clock, on
purpose - the tests that fill a Ticker through ib_async's own wire
(``tests/snapshot_path_harness.py``) get their stamps from the wrapper's
clock, and a rule that reads both kinds of quote reads them against one - and
it is the clock a test MOVES when it moves time: a test that pins
``time.time`` or reads every clock a day later (``LaterClocks``) moves the
quote's stamp with it. "Just now" is then now as that test has it, which is
what a rule that asks ``time.time()`` for the age will compare it with.
(``datetime.now()`` reads the machine's clock whatever a test has done to
``time``; a stamp taken from it is a day old, or in the future, in such a
test.)
"""
from __future__ import annotations

import datetime as dt
import math
import time
from typing import Any, Awaitable, Callable, TypeVar
from unittest import mock

from ib_async.ticker import MarketDataType, Ticker

Quote = TypeVar('Quote')

#: What IBKR calls data streamed in real time (``Ticker.marketDataType``, IBKR's type 1).
LIVE = MarketDataType.LIVE


def live_now(quote: Quote) -> Quote:
    """State on ``quote`` what a Ticker says once a packet of a live
    subscription has just touched it, and return it (the same object).

    * ``time``: this instant, UTC and timezone-aware, as ib_async's wrapper
      writes it (``timestamp``, its float twin, on a real Ticker as well);
    * ``marketDataType``: LIVE.

    Prices are not touched, and neither is a halt the quote states. A
    stand-in that states NO halt gets the value a Ticker has until IBKR
    reports one (NaN), in both of a Ticker's halt fields. Two kinds need it:
    every attribute of a ``Mock`` that nobody set is another Mock, which
    reads as the number 1 - a general halt; and a quote-shaped object with no
    halt field at all (a ``SimpleNamespace`` of prices) is, to the server's
    reader of a quote (``ib_compat.quote_facts``), an object whose halt
    status cannot be read - which that reader answers as a halt, never as
    "no halt". Every Ticker has both fields.

    A STAMP NEVER CHANGES WHAT A READ ANSWERS. A quote that takes no new
    attribute - a class with ``__slots__``, a namedtuple, a frozen dataclass,
    ``None`` - is handed back as it is: unstamped, a quote of unknown age, as
    it was before this module existed. The stamp must not raise instead: an
    exception that leaves the place where ``client.get_snapshot`` is reads, to
    an order path, as "there is no market data", and an exit given as an
    amount would then be refused in a test that handed it a price.
    """
    received = dt.datetime.fromtimestamp(time.time(), dt.timezone.utc)
    target: Any = quote
    try:
        target.time = received
        if isinstance(target, Ticker):
            target.timestamp = received.timestamp()
        target.marketDataType = LIVE
        for halt in ('halted', 'delayedHalted'):
            # A Mock "has" every attribute; what it STATES is what somebody set.
            stated = (halt in vars(target) if isinstance(target, mock.NonCallableMock)
                      else hasattr(target, halt))
            if not stated:
                setattr(target, halt, math.nan)
    except (AttributeError, TypeError):
        pass                                     # it cannot be written on: answered as it is
    return quote


def read_live(quote: Quote) -> Callable[..., Awaitable[Quote]]:
    """``client.get_snapshot`` for a quote that was built before it is read:
    every call answers ``quote`` - the same object - stamped at that call."""
    async def get_snapshot(*args: Any, **kwargs: Any) -> Quote:
        return live_now(quote)
    return get_snapshot


def live_at_each_read(snapshot: mock.AsyncMock) -> mock.AsyncMock:
    """Make ``snapshot`` - an ``AsyncMock`` standing where
    ``client.get_snapshot`` is - answer, at every read, the quote that stands
    in its ``return_value`` AT THAT READ, stamped by ``live_now``. Returns it.

    For the fixtures whose tests hand their own quote over with
    ``trader.client.get_snapshot.return_value = quote``: that keeps working,
    and the quote handed over is stamped like the fixture's own. So do
    ``await_count`` and the ``assert_awaited...`` family. ``None`` - a test's
    "there is no quote object" - is answered as it is, and so is a quote
    that takes no new attribute (see ``live_now``): unstamped, never an error.

    A test that sets ``side_effect`` on the mock has taken the read over:
    what is answered from then on is that test's to stamp, or not.
    """
    def read(*args: Any, **kwargs: Any) -> Any:
        quote = snapshot.return_value
        return quote if quote is None else live_now(quote)

    snapshot.side_effect = read
    return snapshot
