"""Are the bars already stored on the basis the source serves today?

A vendor's (and IB's) price history is split-adjusted AS OF THE DAY IT IS
ASKED. The store is filled incrementally: each run fetches the sessions it does
not have and leaves the rest alone. A split that executes between two runs
therefore leaves every bar fetched before it on the old basis and every bar
fetched after it on the new one, with a split-sized jump where the two fetches
meet - on no particular date, recorded nowhere. Six daily series had one on
2026-12-09 (SNDK, APH, MNST, CRWD, CTVA, ZIP) and each was repaired by hand.
``mmr data audit`` finds such a jump afterwards when it is larger than 25%;
this module stops it being written.

The junction is the one moment the evidence is cheap. A fetch asks for a few
sessions it already has on either side of the ones it is missing
(``overlap_days``: for daily bars the same single request), and the stored
closes of those sessions are compared with the source's:

    equal                  the stored history is on the source's basis
    one constant ratio     it is on another basis (REBASED): a split, or
                           anything else that rescales a whole history
    neither                the two disagree bar by bar (a revised close, bars
                           from another source); not a basis question

Measured 2026-12-09 on 30 US daily series over a year (7,499 stored days
against TwelveData): every close equal except two days in two series (0.035%
and 0.45%), dividend payers included - the sources here adjust for splits and
nothing else. So a constant ratio away from 1 over the whole overlap is not a
coincidence.

On REBASED nothing from that fetch is written. For daily-or-slower bars the
whole stored range is fetched again and replaces what is stored, after
checking that no stored bar would be left behind on the old basis. For
intraday bars the fetch is refused with the command that repairs it: a
year of 1-minute bars is fetched in pieces, a piece can fail
(``IncompleteHistoryError``; the forced download then writes nothing), and a
partial rebuild only moves the seam. Either way the store
never holds the junction, and a repair that fails is retried by the next run
because the same sessions are still missing.

Not covered: the strategy runtime's own priming writes (IB, intraday, the
strategy's look-back window) do not pass through here.
"""

from __future__ import annotations

import datetime as dt
import math
from dataclasses import dataclass
from typing import Callable, List, NamedTuple, Optional, Sequence, Tuple

import deal
import pandas as pd

SAME = 'same'
REBASED = 'rebased'
DIFFERENT = 'different'
UNKNOWN = 'unknown'

# In logs. The largest disagreement between a stored and a re-fetched close
# that was still the same bar on the same basis, measured on 395,383 stored
# days (pit_adjustment), was 0.00096; this is twice that.
TOLERANCE = 0.002
# A constant ratio closer to 1 than this is not called a rebase. The smallest
# event that rescales a history is a small stock dividend (1% = 0.00995).
REBASE_MINIMUM = 0.005
# Fewer agreeing bars than this cannot tell a rebase from two odd days.
MIN_BARS = 3

OVERLAP_DAYS = 10            # calendar days; daily bars and slower
INTRADAY_OVERLAP_DAYS = 4    # covers a long weekend


class BasisVerdict(NamedTuple):
    basis: str                  # SAME / REBASED / DIFFERENT / UNKNOWN
    ratio: Optional[float]      # stored / source, REBASED only
    compared: int               # usable pairs


def _usable(stored: float, source: float) -> bool:
    if not (math.isfinite(stored) and math.isfinite(source) and stored > 0 and source > 0):
        return False
    quotient = stored / source           # can underflow to 0 or overflow to inf
    return math.isfinite(quotient) and quotient > 0


def _is_a_verdict(result: BasisVerdict) -> bool:
    if result.basis not in (SAME, REBASED, DIFFERENT, UNKNOWN) or result.compared < 0:
        return False
    if result.basis != REBASED:
        return result.ratio is None
    # exp() then log() of the middle value loses a few units in the last place
    return (result.ratio is not None and result.compared >= MIN_BARS
            and abs(math.log(result.ratio)) >= REBASE_MINIMUM * (1 - 1e-9))


@deal.safe
@deal.pre(lambda stored, source: len(stored) == len(source), message='one stored close per source close')
@deal.post(_is_a_verdict)
def basis_verdict(stored: Sequence[float], source: Sequence[float]) -> BasisVerdict:
    """Compare stored closes with the source's closes for the SAME bars.

    One bar in five may disagree with the rest (a close the vendor revised)
    without changing the answer; with fewer than five bars none may.
    """
    logs = sorted(math.log(s / v) for s, v in zip(stored, source) if _usable(s, v))
    count = len(logs)
    if count == 0:
        return BasisVerdict(UNKNOWN, None, 0)
    needed = count - count // 5
    if sum(1 for value in logs if abs(value) <= TOLERANCE) >= needed:
        return BasisVerdict(SAME, None, count)
    if count < MIN_BARS:
        return BasisVerdict(UNKNOWN, None, count)
    middle = logs[count // 2] if count % 2 else (logs[count // 2 - 1] + logs[count // 2]) / 2.0
    agreeing = sum(1 for value in logs if abs(value - middle) <= TOLERANCE)
    if abs(middle) >= REBASE_MINIMUM and agreeing >= needed:
        return BasisVerdict(REBASED, math.exp(middle), count)
    return BasisVerdict(DIFFERENT, None, count)


class IncompleteHistoryError(Exception):
    """A source answered for some parts of a window and could not be read for
    others. ``frame`` holds the bars of the parts it answered for. Where the
    rest is asked for again (a refresh) they can be written and the failure
    reported; a REPLACEMENT of stored bars writes none of them, because bars
    of the parts that failed would stay on another basis among them."""

    def __init__(self, message: str, frame: pd.DataFrame):
        super().__init__(message)
        self.frame = frame


class AdjustmentSeam(Exception):
    """The stored history is on another basis than the source's and this fetch
    could not put it right. Nothing was written."""


@dataclass(frozen=True)
class ConsistentFetch:
    frame: pd.DataFrame          # the rows to write
    verdict: BasisVerdict
    rebuilt: bool = False        # ``frame`` is the whole stored range, re-fetched
    note: str = ''               # one line worth showing; '' when there is none


def _utc(index: pd.Index) -> Optional[pd.DatetimeIndex]:
    if not isinstance(index, pd.DatetimeIndex) or index.tz is None:
        return None
    return index.tz_convert('UTC')


def _closes(frame: Optional[pd.DataFrame]) -> Optional[pd.Series]:
    """Non-null closes keyed by UTC instant, or None for a frame that cannot
    be compared (no close column, no timezone)."""
    if frame is None or len(frame) == 0 or 'close' not in frame.columns:
        return pd.Series(dtype='float64', index=pd.DatetimeIndex([], tz='UTC'))
    index = _utc(frame.index)
    if index is None:
        return None
    closes = pd.Series(pd.to_numeric(frame['close'], errors='coerce').to_numpy(), index=index).dropna()
    return closes[~closes.index.duplicated(keep='last')]


def _verdict(stored: pd.Series, source: pd.Series) -> BasisVerdict:
    common = stored.index.intersection(source.index)
    return basis_verdict([float(x) for x in stored.loc[common]], [float(x) for x in source.loc[common]])


def fetch_consistent(
    *,
    fetch: Callable[[dt.datetime, dt.datetime], pd.DataFrame],
    read_stored: Callable[[dt.datetime, dt.datetime], pd.DataFrame],
    stored_span: Callable[[], Optional[Tuple[dt.datetime, dt.datetime]]],
    start: dt.datetime,
    end: dt.datetime,
    now: dt.datetime,
    intraday: bool,
    label: str,
    repair_command: str = '',
) -> ConsistentFetch:
    """Fetch ``[start, end]`` from a source, checked against the stored bars
    beside it (module docstring).

    ``fetch(start, end)`` returns the source's bars; ``read_stored(start,
    end)`` returns what the store holds and ``stored_span()`` the instants of
    its first and last bars. All instants are timezone-aware. What comes back
    is what the caller should write; ``AdjustmentSeam`` means write nothing.
    An error from ``fetch`` propagates unchanged.
    """
    if start.tzinfo is None or end.tzinfo is None or now.tzinfo is None:
        raise ValueError('fetch_consistent needs timezone-aware instants')
    overlap = dt.timedelta(days=INTRADAY_OVERLAP_DAYS if intraday else OVERLAP_DAYS)
    wide_end_limit = max(end, min(end + overlap, now))
    stamp_start, stamp_end = pd.Timestamp(start), pd.Timestamp(end)
    stored = _closes(read_stored(start - overlap, wide_end_limit))
    if stored is not None:
        # Only the bars BESIDE the window are evidence. What is stored inside
        # it is replaced by this write (a forced re-download, a window fetched
        # whole for want of a calendar), whatever basis it was on.
        stored = stored[(stored.index < stamp_start) | (stored.index > stamp_end)]
    if stored is None or len(stored) == 0:
        # Nothing stored beside the window: no junction to examine.
        return ConsistentFetch(fetch(start, end), BasisVerdict(UNKNOWN, None, 0))

    wide_start = start - overlap if bool((stored.index < stamp_start).any()) else start
    wide_end = wide_end_limit if bool((stored.index > stamp_end).any()) else end
    fetched = fetch(wide_start, wide_end)
    if fetched is None or len(fetched) == 0:
        return ConsistentFetch(pd.DataFrame() if fetched is None else fetched, BasisVerdict(UNKNOWN, None, 0))
    source = _closes(fetched)
    index = _utc(fetched.index)
    if source is None or index is None:
        # A frame with no timezone cannot be lined up with the store. The
        # caller asked for [start, end]; the overlap rows are not for writing
        # and cannot be told apart here, so fetch exactly the window.
        return ConsistentFetch(fetch(start, end) if (wide_start, wide_end) != (start, end) else fetched,
                               BasisVerdict(UNKNOWN, None, 0))
    wanted = fetched.loc[(index >= stamp_start) & (index <= stamp_end)]
    verdict = _verdict(stored, source)

    if verdict.basis in (SAME, UNKNOWN):
        return ConsistentFetch(wanted, verdict)
    if verdict.basis == DIFFERENT:
        return ConsistentFetch(wanted, verdict, note=(
            f'{label}: {verdict.compared} stored bars beside this window differ from the source, '
            f'not by one ratio (a revised close, or bars from another source)'))

    ratio = float(verdict.ratio or 1.0)
    found = (f'{label}: the stored history is on another basis than the source '
             f'(stored / source = {ratio:.6g} on {verdict.compared} bars beside this window)')
    span = stored_span()
    if intraday:
        days = (now - span[0]).days + 2 if span is not None else None
        command = (repair_command.replace('{days}', str(days)) if repair_command and days is not None
                   else 'the history command for this source with --force, over the whole stored range')
        raise AdjustmentSeam(f'{found}. Nothing written. Re-download the stored range: {command}')

    if span is None:
        # Rebuilding from the overlap would leave everything outside it on
        # the old basis and move the seam where nothing looks for it.
        raise AdjustmentSeam(f'{found}; the store could not say where its history starts and ends. '
                             f'Nothing written.')
    # The WHOLE stored range, not the window and its overlap: a gap in the
    # middle of a history has old-basis bars on both sides, as far as they go.
    # A day of margin each way: a daily bar is keyed at the venue's midnight.
    first, last = span
    whole_start = min(wide_start, first - dt.timedelta(days=1))
    whole_end = max(wide_end, min(last + dt.timedelta(days=1), max(now, wide_end)))
    whole = fetch(whole_start, whole_end)
    whole_closes = _closes(whole)
    whole_index = _utc(whole.index) if whole is not None and len(whole) else None
    everything = _closes(read_stored(whole_start, whole_end))
    if whole_closes is None or whole_index is None or len(whole_closes) == 0 or everything is None:
        raise AdjustmentSeam(f'{found}; the source returned nothing usable for the stored range '
                             f'from {whole_start.date()}. Nothing written.')
    left_behind = _left_on_the_old_basis(everything, whole_closes)
    if len(left_behind):
        raise AdjustmentSeam(
            f'{found}; {len(left_behind)} stored bar(s) the source no longer returns would stay on '
            f'the old basis (first {left_behind[0]}, last {left_behind[-1]}). '
            f'Nothing written.')
    return ConsistentFetch(whole, verdict, rebuilt=True, note=(
        f'{found}: re-downloaded the whole stored range, {len(whole)} bars from '
        f'{min(whole_index.to_pydatetime()).date()}'))


def _left_on_the_old_basis(stored: pd.Series, source: pd.Series) -> List[dt.date]:
    """Stored bars the re-fetched series does not contain AND that sit in a
    stretch on another basis: they would keep their old values inside a
    history rewritten around them.

    A bar the source lacks is judged by the nearest stored bar the source DOES
    have (the one before it, else the one after): bars are written in runs, so
    it is on its neighbour's basis. A neighbour that equals the source means
    the orphan is on the current basis and may stay (MNST 2026-08-10, a day
    TwelveData does not return, stored at 45.7 beside 45.2 and 45.5).
    """
    common = stored.index.intersection(source.index)
    orphans = list(pd.DatetimeIndex(stored.index.difference(source.index)).to_pydatetime())
    if not orphans or len(common) == 0:
        return [key.date() for key in orphans]
    on_basis = pd.Series(
        [abs(math.log(float(stored.loc[key]) / float(source.loc[key]))) <= TOLERANCE
         if _usable(float(stored.loc[key]), float(source.loc[key])) else False
         for key in common], index=common).sort_index()
    left: List[dt.date] = []
    for key in orphans:
        earlier = on_basis.loc[:key]
        later = on_basis.loc[key:]
        neighbour = earlier.iloc[-1] if len(earlier) else later.iloc[0]
        if not bool(neighbour):
            left.append(key.date())
    return left


def store_readers(tick_data, contract):
    """``(read_stored, stored_span)`` for ``fetch_consistent`` over one
    series of a ``TickData`` store."""
    from trader.data.store import DateRange

    def aware(instant: dt.datetime) -> dt.datetime:
        return instant if instant.tzinfo is not None else instant.replace(tzinfo=dt.timezone.utc)

    def read_stored(start: dt.datetime, end: dt.datetime) -> pd.DataFrame:
        return tick_data.read(contract, date_range=DateRange(start=start, end=end))

    def stored_span() -> Optional[Tuple[dt.datetime, dt.datetime]]:
        try:
            first, last = tick_data.date_summary(contract)
        except Exception:
            return None
        # date_summary answers 1970-01-01 for a series it cannot find.
        if first is None or last is None or first.year <= 1970:
            return None
        return aware(first), aware(last)

    return read_stored, stored_span


def is_intraday(bar_size) -> bool:
    """Bars that are instants inside a session, as opposed to session labels
    (a day, a week, a month)."""
    from trader.objects import BarSize
    return bar_size not in (BarSize.Days1, BarSize.Weeks1, BarSize.Months1)
