"""When each market trades, from a moment on: whether it does now and until when, and its next two sessions, in its own time and
in the time of this machine. Breaks, short days, holidays and what trades before and after the regular hours are in it.

For the prompt of a called LLM and `mmr market-hours --sessions`. Of the calendars that decide which bars a strategy sees
(``trader.data.market_session``), with the closing auctions beside them; no order is judged by this. What a calendar does not know
is a session that an exchange cancelled this morning, and the hours of one instrument: of that ``of_instrument`` reads what IBKR
says (`mmr market-hours SYMBOL`). On a short day the futures of one exchange close at different minutes (24 December 2026:
MES 12:15, ZC 12:05, and the calendar has 12:00 for both), so theirs are "about".
"""

from __future__ import annotations

import datetime as dt
import math
from collections import Counter
from functools import lru_cache
from typing import Any, Dict, List, NamedTuple, Optional, Tuple
from zoneinfo import ZoneInfo

class Market(NamedTuple):
    name: str
    calendar: str
    zone: str
    auction: Tuple[int, int] = (0, 0)                        # minutes of the closing auction: at the end of the calendar's hours, and after them
    about: int = 0                                           # minutes by which some of its products close later than others on a short day
    after: float = 0                                         # minutes after the calendar's close in which orders still match, at the closing price


MARKETS: Tuple[Market, ...] = (
    Market('New York (NYSE, NASDAQ, ARCA)', 'NYSE', 'America/New_York'), Market('Toronto (TSE)', 'TSX', 'America/Toronto'),
    Market('Sydney (ASX)', 'ASX', 'Australia/Sydney', (10, 1), after=11.5),
    Market('Tokyo (TSEJ)', 'XTKS', 'Asia/Tokyo', (5, 0)), Market('Hong Kong (SEHK)', 'HKEX', 'Asia/Hong_Kong', (0, 10)), Market('London (LSE)', 'LSE', 'Europe/London', (0, 5)),
    Market('Frankfurt (IBIS)', 'XFRA', 'Europe/Berlin', (0, 5)), Market('Paris (SBF)', 'XPAR', 'Europe/Paris', (0, 5)),
    Market('futures on US indices (ES, MES, NQ)', 'CME_Equity', 'America/Chicago', about=30), Market('gold and silver futures (GC, SI)', 'CMEGlobex_GC', 'America/Chicago', about=30),
    Market('oil futures (CL)', 'CMEGlobex_CL', 'America/Chicago', about=30), Market('grain futures (ZC, ZW, ZS)', 'CME_Agriculture', 'America/Chicago', about=30))
AHEAD = 14                                                   # days that are looked at: Tokyo is closed for six at the new year


class Session(NamedTuple):
    day: dt.date
    before: dt.datetime                                      # all of them in UTC; the same as ``opens`` where nothing trades before it
    opens: dt.datetime
    closes: dt.datetime
    after: dt.datetime
    pause: Optional[Tuple[dt.datetime, dt.datetime]]
    overnight: Optional[Tuple[dt.datetime, dt.datetime]]


@lru_cache(maxsize=64)
def _sessions(calendar: str, first: dt.date) -> Tuple[Session, ...]:
    """Those of two weeks from ``first`` on. A failure is not kept."""
    from trader.data import market_session
    schedule = market_session._calendar(calendar).schedule(start_date=first.isoformat(), end_date=(first + dt.timedelta(AHEAD + 3)).isoformat(), market_times='all')      # type: ignore[attr-defined]
    found = []
    for day, row in schedule.iterrows():
        at = {name: stamps[0].to_pydatetime() for name in ('pre', 'market_open', 'break_start', 'break_end', 'market_close', 'post') if (stamps := market_session._utc_stamps(row, schedule.columns, (name,)))}
        opens, closes = at['market_open'], at['market_close']
        pause = (at['break_start'], at['break_end']) if 'break_start' in at and 'break_end' in at and opens < at['break_start'] < at['break_end'] < closes else None
        overnight = market_session.overnight_window(day.date()).window if calendar == 'NYSE' else None
        found.append(Session(day.date(), at.get('pre', opens), opens, closes, at.get('post', closes), pause, (overnight[0].to_pydatetime(), overnight[1].to_pydatetime()) if overnight else None))
    return tuple(found)


def _state(sessions: Tuple[Session, ...], now: dt.datetime, market: Market, usual: dt.time) -> Tuple[str, Optional[dt.datetime]]:
    """What it is doing, and until when."""
    within, beyond, later, about = (dt.timedelta(minutes=each) for each in (*market.auction, market.after, market.about))
    for each in sessions:
        if each.pause and each.pause[0] <= now < each.pause[1]:
            return 'paused', each.pause[1]
        if each.opens <= now < each.closes - within:
            return 'open', each.pause[0] if each.pause and now < each.pause[0] else each.closes - within
        if each.closes - within <= now < each.closes + beyond:
            return 'closing auction', each.closes + beyond
        if each.closes + beyond <= now < each.closes + later:
            return 'closing price', each.closes + later
        if each.closes <= now < each.closes + about and each.closes.astimezone(ZoneInfo(market.zone)).time() < usual:
            return 'closing', each.closes + about
        if each.before <= now < each.opens:
            return 'before hours', each.opens
        if each.closes <= now < each.after:
            return 'after hours', each.after
        if each.overnight and each.overnight[0] <= now < each.overnight[1]:
            return 'overnight', each.overnight[1]
    return 'closed', min((start for each in sessions for start in (each.before, *(each.overnight or ())[:1]) if start > now), default=None)


def windows(now: dt.datetime, here: Optional[dt.tzinfo] = None, number: int = 2) -> List[Dict[str, Any]]:
    """One mapping for each of ``MARKETS``. ``here``: the zone of this machine if it is not stated. A calendar that cannot be read has an ``error``."""
    if now.tzinfo is None:
        raise ValueError('a moment without its zone is none')
    now = now.astimezone(dt.timezone.utc)
    told: List[Dict[str, Any]] = []
    for market in MARKETS:
        name, calendar, zone, auction, about = market[:5]
        there, (within, beyond) = ZoneInfo(zone), (dt.timedelta(minutes=each) for each in auction)

        def at(moment: dt.datetime, day: Optional[dt.date] = None, where: Optional[dt.tzinfo] = there) -> str:
            local = moment.astimezone(where)
            return local.strftime('%H:%M' if local.date() == day else '%a %H:%M')
        try:
            sessions = _sessions(calendar, now.astimezone(there).date() - dt.timedelta(3))
            usual = Counter(each.closes.astimezone(there).time() for each in sessions).most_common(1)[0][0]
            state, until = _state(sessions, now, market, usual)
            coming = [each for each in sessions if max(each.after, each.closes + max(beyond, dt.timedelta(minutes=market.after))) > now or (state == 'closing' and each.closes <= now < each.closes + dt.timedelta(minutes=about))][:number]
            listed = []
            for each in coming:
                ends, short = each.closes - within, each.closes.astimezone(there).time() < usual
                listed.append({
                    'day': f'{each.day:%a %Y-%m-%d}', 'hours': f'{at(each.opens, each.day)}-{at(ends, each.opens.astimezone(there).date())}', 'here': f'{at(each.opens, None, here)}-{at(ends, each.opens.astimezone(here).date(), here)}',
                    **({'pause': f'{at(each.pause[0], each.day)}-{at(each.pause[1], each.day)}'} if each.pause else {}), **({'closing_auction_until': at(each.closes + beyond, each.day)} if any(auction) else {}),
                    **({'before_and_after': f'{at(each.before, each.day)}-{at(each.after, each.day)}'} if each.before < each.opens or each.after > each.closes else {}),
                    **({'closing_price_until': at(each.closes + dt.timedelta(minutes=market.after), each.day)} if market.after else {}), **({'short': True} if short else {}),
                    **({'some_close_until': at(each.closes + dt.timedelta(minutes=about), each.day)} if short and about else {})})
            days = {each.day for each in sessions}
            first, last = now.astimezone(there).date(), coming[-1].day if coming else now.astimezone(there).date()
            none = [day for day in (first + dt.timedelta(number) for number in range((last - first).days + 1)) if day.weekday() < 5 and day not in days]
            told.append({'market': name, 'there': f'{now.astimezone(there):%a %H:%M}', 'now': state, **({'until': at(until, now.astimezone(there).date()), 'minutes_left': math.ceil((until - now).total_seconds() / 60)} if until else {}),
                         **({'about': True} if about and state == 'open' and listed[0].get('short') and until == coming[0].closes else {}),
                         'sessions': listed, **({'no_session': [f'{day:%a %Y-%m-%d}' for day in none]} if none else {})})
        except Exception as ex:                              # noqa: BLE001 - the others are told all the same
            told.append({'market': name, 'error': f'its hours could not be read ({type(ex).__name__})'})
    return told


_NOW = {'open': 'OPEN until {until}', 'paused': 'in its break until {until}', 'closing auction': 'in its closing auction until {until}, no continuous trading', 'closing price': 'closed but for orders at the closing price until {until}',
        'closing': 'OPEN OR CLOSED, by product: the last of them close by {until}, ask `market-hours SYMBOL`', 'before hours': 'before its regular hours, which begin {until}',
        'after hours': 'after its regular hours, trading until {until}', 'overnight': 'overnight trading (limit orders only) until {until}', 'closed': 'closed until {until}'}


def in_words(told: Dict[str, Any]) -> str:
    """One line for one market."""
    if 'error' in told:
        return f'{told["market"]}: {told["error"]}'

    def session(each: Dict[str, Any]) -> str:
        more = [f'{words} {each[name]}' for name, words in (('pause', 'break'), ('closing_auction_until', 'then an auction until'), ('closing_price_until', 'at the closing price until'), ('some_close_until', 'by product, the last of them at the latest'), ('before_and_after', 'extended hours')) if name in each]
        more = ['a SHORT day'] * ('short' in each) + more
        return f'{each["day"]} {each["hours"]}' + (f' ({", ".join(more)})' if more else '') + f' = {each["here"]} here'
    left = told.get('minutes_left', 0)
    return (f'{told["market"]}: {_NOW[told["now"]].format(until="about " * ("about" in told) + told.get("until", "it is known when"))}' + (f' ({left} minute{"s" * (left != 1)})' if 0 < left < 120 else f' ({left / 60:.0f} hours)' if left else '')
            + f', it is {told["there"]} there. Regular hours: ' + ('; '.join(map(session, told['sessions'])) or 'none in two weeks')
            + (f'. No session on {", ".join(told["no_session"])}' if told.get('no_session') else ''))


FUTURES = 'of any future, and of any share whose hours matter to the minute: `market-hours SYMBOL`, with --sectype FUT --expiration 2027-03 for a future, has the hours that IBKR states for it'
CURRENCIES = 'currency pairs (IDEALPRO): Sunday 17:15 to Friday 17:00 New York time, with a pause of 15 minutes every day at 17:00; not on Christmas and New Year\'s Day. Cryptocurrencies (--sectype CRYPTO): on holidays too; the weekend: `market-hours BTC --sectype CRYPTO`'


def moment(now: dt.datetime, here: Optional[dt.tzinfo] = None) -> str:
    """``Wednesday 2026-12-23 19:28 MST (UTC-07:00), which is 02:28 UTC``."""
    local = now.astimezone(here)
    offset = local.strftime('%z')
    return f'{local:%A %Y-%m-%d %H:%M} {local:%Z} (UTC{offset[:3]}:{offset[3:5]}), {local.astimezone(dt.timezone.utc):%H:%M} UTC'


# ── one instrument, as IBKR states it ────────────────────────────────────────

def _stretches(stated: str, there: dt.tzinfo) -> Tuple[List[Tuple[dt.datetime, dt.datetime]], List[str]]:
    """``20261223:1700-20261224:1215;20261225:CLOSED``: when it trades, and the days on which it does not. ``ValueError`` for anything else."""
    trades, closed = [], []
    for part in filter(None, str(stated or '').split(';')):
        if part.endswith(':CLOSED'):
            closed.append(dt.datetime.strptime(part[:8], '%Y%m%d'))
            continue
        begins, ends = (dt.datetime.strptime(each, '%Y%m%d:%H%M').replace(tzinfo=there).astimezone(dt.timezone.utc) for each in part.split('-'))
        if not begins < ends:
            raise ValueError(f'{part!r} is no time')
        trades.append((begins, ends))
    # Of Bitcoin IBKR states Saturday as closed and, beside it, that it trades from Friday 16:01 to Saturday 16:00.
    noons = [(day, day.replace(hour=12, tzinfo=there).astimezone(dt.timezone.utc)) for day in closed]
    return sorted(trades), [f'{day:%a %Y-%m-%d}' for day, noon in noons if not any(begins <= noon < ends for begins, ends in trades)]


def zone_of(name: Any) -> dt.tzinfo:
    try:
        return ZoneInfo(str(name or ''))
    except Exception:                                        # noqa: BLE001 - whatever ZoneInfo makes of a name that is none
        raise ValueError(f'IBKR states its hours in a time zone that is not known here ({name!r})') from None


def _merged(times: List[Tuple[dt.datetime, dt.datetime]]) -> List[Tuple[dt.datetime, dt.datetime]]:
    """What follows without a pause is one."""
    one: List[Tuple[dt.datetime, dt.datetime]] = []
    for begins, ends in sorted(times):
        if one and begins <= one[-1][1]:
            one[-1] = (one[-1][0], max(ends, one[-1][1]))
        else:
            one.append((begins, ends))
    return one


# Which orders work outside the regular hours: of shares measured often; of a future once, for gold on COMEX (2026-12-23: a market order was filled at 21:17 and
# its stop at 21:31). Exchanges differ, and IBKR holds the stops of some back.
OUTSIDE = {'STK': 'trading outside its regular hours: a market order and a stop wait for them',
           **dict.fromkeys(('FUT', 'CASH', 'CMDTY', 'CRYPTO'), 'trading outside its regular hours: a limit order works; a market order and a stop did for gold futures, and another exchange may hold them back')}
NO_STOPS = 'a limit order by `propose SYMBOL BUY --sectype CRYPTO --exchange PAXOS --limit PRICE --tif IOC` (the broker did not take one for the day), and no stop'


def of_instrument(trading: str, regular: str, zone: str, now: dt.datetime, here: Optional[dt.tzinfo] = None, number: int = 4, sec_type: str = 'STK') -> Dict[str, Any]:
    """``tradingHours`` and ``liquidHours`` of IBKR's contract details, from ``now`` on. ``ValueError`` if they cannot be read. When it trades is one thing
    and which orders work then another: that is said for the type, as far as it is known."""
    there = zone_of(zone)
    if not trading:
        raise ValueError('IBKR states no hours for it')
    now = now.astimezone(dt.timezone.utc)

    def span(each: Tuple[dt.datetime, dt.datetime]) -> str:
        begins, ends, from_here, to_here = (moment.astimezone(where) for where in (there, here) for moment in each)
        return f'{begins:%a %m-%d %H:%M}-{ends:%H:%M}' * (begins.date() == ends.date()) + f'{begins:%a %m-%d %H:%M}-{ends:%a %H:%M}' * (begins.date() != ends.date()) + f' = {from_here:%a %H:%M}-{to_here:%a %H:%M} here'
    (all_of_it, closed), (liquid, _closed) = _stretches(trading, there), _stretches(regular, there)
    all_of_it, liquid = _merged(all_of_it), _merged(liquid)
    current = next((each for each in all_of_it if each[0] <= now < each[1]), None)
    within = any(each[0] <= now < each[1] for each in liquid)
    # Until its state changes: from trading into its regular hours is a change, and out of them.
    until = min((moment for each in [*all_of_it, *(liquid if current else [])] for moment in each if moment > now), default=None)
    return {'now': ('regular hours' if within else OUTSIDE.get(sec_type, OUTSIDE['STK'])) if current else 'closed', 'there': f'{now.astimezone(there):%a %H:%M} ({zone})',
            **({'until': f'{until.astimezone(there):%a %H:%M}', 'minutes_left': math.ceil((until - now).total_seconds() / 60)} if until else {}),
            **({'all_trading_until': f'{current[1].astimezone(there):%a %H:%M}'} if current and until != current[1] else {}),
            **({'orders': NO_STOPS} if sec_type == 'CRYPTO' else {}), 'regular_hours': [span(each) for each in liquid if each[1] > now][:number], 'all_hours': [span(each) for each in all_of_it if each[1] > now][:number], **({'closed_on': closed} if closed else {})}
