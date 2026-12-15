"""What makes a quote usable for an OPENING - pure, so it can be verified.

THE HARM (BUG-64)
    A quote that sizes or values an opening has no age, no type and no halt as far as the
    order paths can tell: a stream that has been silent for an hour, a quote that predates a
    loss of market data (IB 10197), delayed or frozen data, and the last price of a halted
    instrument are all "the price".

THE RULE (owner decision 7, 2026-12-13: "Fresh live quote: live-type, not halted, a tick within
a configurable bound (default 60 s), not older than a recorded data loss; unknown age refuses;
openings only")
    ``opening_quote_gap`` answers ``None`` - usable - or one sentence naming the FIRST clause
    that fails, in this order:

      1. the quote states no receive time, or one that is not an instant (NaN, an infinity);
      2. its receive time is more than ``CLOCK_SLACK_S`` ahead of the judging clock (an age
         that cannot be believed is not known);
      3. it was received more than ``max_age_s`` before the judging instant;
      4. a data loss is on record and the quote was received at or before it;
      5. its market-data type is not LIVE (1): FROZEN (2), DELAYED (3), DELAYED_FROZEN (4) -
         and no type reported at all;
      6. a halt is reported: the halt status is a number greater than 0. None, NaN, 0 and -1
         ("status unavailable") are no halt. (The adapter, ``ib_compat.quote_facts``, turns
         a halt field that is not a number at all into +infinity, which fails here.)

    A usable quote therefore is: received within the bound, after any recorded loss, reported
    LIVE, no halt.

WHAT THE AGE MEASURES
    ``received_at`` is the process clock at the last packet for the quote's Ticker. For a
    STREAM that bounds how long the feed has been silent. A one-time snapshot is stamped when
    it is answered, whatever the age of the last trade inside it: for an instrument with no
    stream clause 3 cannot fail, and the type and halt clauses are all that speak.

WHO ASKS. It is the rule alone; ``Trader._opening_quote_gap`` holds it over a Ticker, and the
server's order paths ask that where an OPENING part takes its size or its value from a quote
that was read. It is for OPENINGS only: an exit is never asked.

THE WORDS
    Callers file a failed reply by its words (``submission_outcome``: 'unknown', 'refus',
    'reject', 'timeout', ...). No sentence here carries one.

Nothing here does I/O or imports ib_async. The contracts are ``deal.pre`` / ``deal.ensure`` /
``deal.raises`` with ``deal.safe``, never ``deal.has()`` or ``deal.pure``: those replace the
process's sockets and streams around every call, and this runs inside trader_service at order
time.
"""

import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional, Union

import deal

LIVE = 1                    # IBKR's market-data type for real-time data
CLOCK_SLACK_S = 2.0         # how far ahead of the judging clock a receive time may be
DEFAULT_MAX_AGE_S = 60.0    # opening_quote_max_age_s when nothing states it
MIN_MAX_AGE_S = 1.0
MAX_MAX_AGE_S = 86400.0
SETTING = 'opening_quote_max_age_s'

_TYPE_WORDS = {2: 'frozen data', 3: 'delayed data', 4: 'delayed frozen data'}


@dataclass(frozen=True)
class QuoteFacts:
    """What a quote says about itself, as numbers: when it was received (epoch seconds),
    IBKR's market-data type, and the halt status of that type. ``None`` = not stated."""
    received_at: Optional[float]
    market_data_type: Optional[int]
    halted: Optional[float]


def _is_instant(value: Optional[float]) -> bool:
    return (value is not None and not isinstance(value, bool) and isinstance(value, (int, float))
            and math.isfinite(value))


def _no_halt(halted: Optional[float]) -> bool:
    """None, NaN, 0 and -1 (and every number that is not above 0) report no halt."""
    return halted is None or math.isnan(halted) or halted <= 0


def _clock_time(instant: float) -> str:
    """``instant`` as a UTC time of day, or the number itself when it is no date."""
    try:
        return datetime.fromtimestamp(instant, timezone.utc).strftime('%H:%M:%S UTC')
    except (OverflowError, OSError, ValueError, TypeError):
        return f'{instant!r} (epoch seconds)'


@deal.safe
@deal.pre(lambda facts, now, max_age_s, lost_at=None: math.isfinite(now),
          message='the judging instant is a finite number of epoch seconds')
@deal.pre(lambda facts, now, max_age_s, lost_at=None: max_age_s > 0,
          message='the bound is a positive number of seconds')
@deal.ensure(lambda _: _.result is not None or _is_instant(_.facts.received_at),
             message='a usable quote states when it was received')
@deal.ensure(lambda _: _.result is not None or -CLOCK_SLACK_S <= _.now - _.facts.received_at <= _.max_age_s,
             message='a usable quote was received within the bound, and not ahead of the clock')
@deal.ensure(lambda _: _.result is not None or _.lost_at is None or _.facts.received_at > _.lost_at,
             message='a usable quote was received after any recorded loss of market data')
@deal.ensure(lambda _: _.result is not None or _.facts.market_data_type == LIVE,
             message='a usable quote is reported LIVE')
@deal.ensure(lambda _: _.result is not None or _.facts.halted is None or math.isnan(_.facts.halted)
             or _.facts.halted <= 0,
             message='a usable quote reports no halt')
@deal.ensure(lambda _: _.result is None or len(_.result) > 0,
             message='a string result is not empty')
def opening_quote_gap(facts: QuoteFacts, now: float, max_age_s: float,
                      lost_at: Optional[float] = None) -> Optional[str]:
    """``None`` when ``facts`` describe a quote an opening may be sized or valued on at
    ``now``; otherwise one sentence naming the first clause that fails (module docstring)."""
    received_at = facts.received_at
    if received_at is None or not _is_instant(received_at):
        return 'the quote does not say when it was received, so its age cannot be read'
    age = now - received_at
    if age < -CLOCK_SLACK_S:
        return (f'the quote is stamped {-age:.0f}s ahead of the clock it is judged by, '
                'so its age cannot be read')
    if not age <= max_age_s:
        return (f'the last tick arrived {age:.0f}s ago; an opening needs one within '
                f'{max_age_s:g}s ({SETTING})')
    if lost_at is not None and not received_at > lost_at:
        return f'no tick has arrived since market data was lost at {_clock_time(lost_at)}'
    kind = facts.market_data_type
    if kind is None:
        return 'IBKR has reported no market-data type for this quote, so it is not known to be live'
    if kind != LIVE:
        return f'IBKR reports this quote as {_TYPE_WORDS.get(kind, f"market-data type {kind}")}, not live'
    if not _no_halt(facts.halted):
        return f'the instrument is halted (IBKR halt status {facts.halted:g})'
    return None


@deal.raises(ValueError)
@deal.ensure(lambda _: math.isfinite(_.result) and MIN_MAX_AGE_S <= _.result <= MAX_MAX_AGE_S,
             message='a usable bound is a finite number of seconds from 1 to 86400')
@deal.ensure(lambda _: not isinstance(_.raw, (bool, str)) and _.result == _.raw,
             message='a usable bound is the number that was written: a boolean is none and text is not coerced')
def max_age_seconds(raw: Union[bool, int, float, str, None]) -> float:
    """``opening_quote_max_age_s`` as a number of seconds: a finite number in 1..86400 that is
    not a boolean. Anything else raises ``ValueError`` naming the setting and the value.
    Numeric text is not coerced; there is no value that means "off"."""
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise ValueError(f'{SETTING} must be a number of seconds from 1 to 86400, got {raw!r}')
    # Compared before it is converted: float() raises for a whole number no float can hold.
    if not MIN_MAX_AGE_S <= raw <= MAX_MAX_AGE_S:
        raise ValueError(f'{SETTING} must be a number of seconds from 1 to 86400, got {raw!r}')
    return float(raw)
