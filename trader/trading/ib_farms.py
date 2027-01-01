"""Which IB data farms the gateway says are broken, and for how long.

IB Gateway reaches IBKR through several "farms" - market data (``usfarm``,
``afarm``), historical data (``ushmds``, ``apachmds``) and security
definitions (``secdefil``) - and reports each one's state through the error
callback: 2103 / 2105 / 2157 broken, 2104 / 2106 / 2158 OK, 2107 / 2108
inactive-but-available, 2119 connecting. One farm hiccuping is routine and is
NOT a lost connection, which is why none of these codes touches
``ib_upstream_connected``. 2119 "is connecting" is neither: a broken farm
that says it stays broken until it says OK.

But they were tracked and shown nowhere, and they are the FIRST signal there
is when the gateway loses IBKR - and, while its own network is cut, the only
one. Measured on the paper gateway (10.53.1b):

* 2026-12-09, the gateway's internet cut for five minutes and the API link
  left up: every farm was reported broken within a minute; the gateway kept
  answering the liveness probe (``reqCurrentTime`` is answered locally); and
  1100 "connectivity lost" arrived 40 seconds AFTER the network came back,
  followed by 1102. For those five minutes ``status`` read connected,
  upstream connected, answering.
* 2026-12-10, the gateway logged out of IBKR with its network up: every farm
  was reported broken, and the 1100 followed 64 seconds later - and was never
  answered, because the gateway sat behind a login dialog for 1 h 45 min.

So: the names of the broken farms are part of ``status`` and the pulse, and
every CLASS of farm being broken at once, for a while, is said once at ERROR.
That is still not ``ib_upstream_connected = False`` - only IB's own 1100 is.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Mapping, Optional, Tuple

MARKET_DATA, HISTORICAL_DATA, SECURITY_DEFINITIONS = 2103, 2105, 2157

BROKEN = (MARKET_DATA, HISTORICAL_DATA, SECURITY_DEFINITIONS)
# "OK" and "inactive but should be available upon demand" both end a broken
# spell. 2119 "is connecting" does not: it is what a farm says between broken
# and OK (seen after every 1100), and a farm that never gets further is not up.
#
# The OK codes (2104 / 2106 / 2107 / 2158) are NOT on IBAIORx's error stream:
# they arrive through its ``farm_ok_listeners``. Found live 2026-12-09, the
# first time anything read this state: with only the error stream, a farm once
# reported broken stayed broken for the life of the connection.
ENDS = {2104: MARKET_DATA, 2108: MARKET_DATA,
        2106: HISTORICAL_DATA, 2107: HISTORICAL_DATA,
        2158: SECURITY_DEFINITIONS}

# Every class broken for this long is worth one ERROR. Single farms flap for a
# few seconds at a time (2026-12-09: apachmds broken and OK 6 ms apart).
ALL_CLASSES_DOWN_ALERT_S = 60.0


# IB's "inactive" messages (2107 / 2108) carry no colon: the farm follows this
# phrase, and its name may itself hold a period (``usfarm.nj``).
_ON_DEMAND = 'upon demand.'


def farm_name(message: str) -> str:
    """The farm a message is about; '' when it names none.

    ``usfarm`` from ``Market data farm connection is broken:usfarm``, and
    ``ushmds`` from ``HMDS data farm connection is inactive but should be
    available upon demand.ushmds``. The second form was read as naming no
    farm until 2026-12-11, and a message that names none speaks for its whole
    class: one real "inactive" message cleared every broken farm of its class.
    """
    text = str(message or '')
    if ':' in text:
        return text.rsplit(':', 1)[1].strip()
    if _ON_DEMAND in text:
        return text.rsplit(_ON_DEMAND, 1)[1].strip()
    return ''


class FarmStatus:
    """The farms currently reported broken on ONE gateway connection."""

    def __init__(self) -> None:
        self._down: Dict[Tuple[int, str], float] = {}
        self._messages: Dict[Tuple[int, str], str] = {}
        self._alerted = False

    def note(self, code: int, message: str, now: float) -> bool:
        """Record one farm message. True when ``code`` was a farm code."""
        name = farm_name(message)
        if code in BROKEN:
            self._down.setdefault((code, name), now)
            self._messages[(code, name)] = str(message or '')
            return True
        if code in ENDS:
            kind = ENDS[code]
            # A message that names no farm speaks for its whole class.
            for key in [key for key in self._down if key[0] == kind and (not name or key[1] == name)]:
                del self._down[key]
                self._messages.pop(key, None)
            return True
        return False

    def reset(self) -> None:
        """A new gateway connection: it states its farms' states again."""
        self._down.clear()
        self._messages.clear()
        self._alerted = False

    def by_code(self) -> Dict[int, str]:
        """``{broken code: IB's message}`` for each class with a broken farm
        (the message of the farm that broke first)."""
        out: Dict[int, str] = {}
        for key in sorted(self._down, key=lambda key: self._down[key], reverse=True):
            out[key[0]] = self._messages.get(key, '')
        return out

    def down(self) -> List[str]:
        """Names of the farms reported broken, sorted (a farm that was not
        named is shown by its code)."""
        return sorted({name or f'code {code}' for code, name in self._down})

    def every_class_down_for(self, now: float) -> Optional[float]:
        """Seconds since ALL three classes have had a broken farm at the same
        time; None when some class has none."""
        since = []
        for kind in BROKEN:
            starts = [start for (code, _), start in self._down.items() if code == kind]
            if not starts:
                return None
            since.append(min(starts))
        return max(0.0, now - max(since))

    def alert(self, now: float) -> Optional[str]:
        """``'lost'`` the first time every class has been down for
        ``ALL_CLASSES_DOWN_ALERT_S``, ``'back'`` the first time after that
        when it no longer is, else None. One of each per spell."""
        outage = self.every_class_down_for(now)
        if outage is not None and outage >= ALL_CLASSES_DOWN_ALERT_S:
            if not self._alerted:
                self._alerted = True
                return 'lost'
            return None
        if outage is None and self._alerted:
            self._alerted = False
            return 'back'
        return None


class StreamsOwed:
    """Whether the market data streams of ONE gateway connection have to be asked for anew: after an outage, once.

    "Connectivity ... has been restored - data maintained" (1102) holds for the trades and not for the quotes. Measured on the
    paper gateway on 2026-12-30: it lost IBKR for two minutes at 06:47, and at 09:50 every stream that had been open told of new
    trades and of the bid and the ask of 06:46. CAT stood at 585.31 to 586.70 and was traded at 574.75. The gateway has ONE
    line to IBKR for an instrument, whoever reads it: a new request beside the old one, on a connection of its own, was given
    no quote either. When the old request was cancelled, the next one had bid and ask within a second, also when it was made in
    the same breath; two names that were left as they were still had none.
    """
    QUIET_S = 10.0                              # after the last word on it: the farms come back one after the other, for a minute

    def __init__(self) -> None:
        self._lost: set = set()                 # the market data farms that were broken; '' is all of them
        self._back = False

    def note(self, code: int, message: str) -> bool:
        """True: (re)start the wait of ``QUIET_S``, at the end of which the streams are asked for."""
        if code == 1101:                        # data lost: the connection is made anew, and every stream with it
            self.asked()
        elif code == 1100 or code == MARKET_DATA:
            self._lost.add('' if code == 1100 else farm_name(message))
        elif code == 1102 or code == 2104:      # not 2108: nobody needs what is inactive
            self._back = self._back or bool(self._lost) and (code == 1102 or '' in self._lost or farm_name(message) in self._lost)
        else:
            return False
        return self._back

    def asked(self) -> None:
        self._lost, self._back = set(), False


Told = Optional[Tuple[Optional[float], ...]]     # bid, ask and their sizes; or the last trade and the day's volume. None: nothing of it


@dataclass
class _Seen:
    quote: Told                                 # the last one that was told, also while there is none
    trade: Told
    gone: bool                                  # no quote at the last look
    still: int = 0                              # looks at which there was a new trade and no new quote, one after the other
    asked: int = 0                              # times it was asked for since the quote moved
    not_before: float = 0.0


class QuotesGone:
    """Which streams of ONE gateway connection tell of trades and not of bid and ask any more, looked at with every pulse.

    To ask once (``StreamsOwed``) was not enough: on 2026-12-31 nineteen streams were asked for anew ten seconds after the 1102,
    and an hour later nine of them had told of trades alone. Cancelled and asked for again they had bid and ask within a second. After
    a cut that was made on purpose, an hour later, no stream had lost its quote: it does not follow from the outage which ones do.
    A stream that trades has both, so what is wrong shows without knowing why: a new trade, seen at two looks that found no
    quote; or new trades at ``STILL`` looks in a row, each of them beyond a quote that stays the same with its sizes. That it
    stays the same is no sign: after the close LEN had 65 quotes in 90 minutes and 188 trades, all of them inside, and on its
    first evening this asked 180 times for streams that were well. What is asked for in vain waits twice as long each time."""
    STILL = 4
    PAUSE_S, LONGEST_PAUSE_S = 60.0, 1800.0

    def __init__(self) -> None:
        self._seen: Dict[int, _Seen] = {}

    def look(self, now: float, streams: Mapping[int, Tuple[Told, Told]]) -> Dict[int, int]:
        """Those to be asked for now, each with how many times in a row that makes."""
        self._seen = {key: seen for key, seen in self._seen.items() if key in streams}
        due: Dict[int, int] = {}
        for key, (quote, trade) in streams.items():
            seen = self._seen.get(key)
            if seen is None:
                self._seen[key] = _Seen(quote, trade, quote is None)
                continue
            traded = trade is not None and seen.trade is not None and trade != seen.trade
            if quote is not None and quote != seen.quote:
                seen.quote, seen.still, seen.asked, seen.not_before = quote, 0, 0, 0.0
            elif (quote is None) is not seen.gone:
                seen.still = 0
            elif traded and (quote is None or self._beyond(quote, trade)):
                seen.still += 1
            elif traded:
                seen.still = 0
            seen.gone, seen.trade = quote is None, trade or seen.trade
            if seen.still >= (1 if seen.gone else self.STILL) and now >= seen.not_before:
                seen.asked += 1
                seen.not_before = now + min(self.PAUSE_S * 2 ** seen.asked, self.LONGEST_PAUSE_S)
                self._begins(seen)
                due[key] = seen.asked
        return due

    @staticmethod
    def _beyond(quote: Tuple[Optional[float], ...], trade: Told) -> bool:
        """Was it traded under the bid or over the ask, by more than the two are apart (or a thousandth, where there is one of them)?"""
        bid, ask, last = quote[0], quote[1], trade[0] if trade is not None else None
        if last is None:
            return False
        room = ask - bid if bid is not None and ask is not None else abs(last) / 1000
        return bid is not None and last < bid - room or ask is not None and last > ask + room

    def all_asked(self) -> None:
        """Every stream begins anew: what it told before says nothing about it."""
        for seen in self._seen.values():
            self._begins(seen)

    @staticmethod
    def _begins(seen: _Seen) -> None:
        seen.still, seen.gone = 0, False
