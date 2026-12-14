"""A journaled fill counted in TODAY's shares (decision 44, BUG-19).

The ``sleeve_fills`` journal holds executions as they were executed: 25 AAPL
bought is the row ``+25`` for ever. IB's position is in today's shares. After
a 2-for-1 split the account shows 50, ``min(25, 50)`` said the sleeve held 25
of them, and the next plan bought 25 more - $7,500 against a $5,000 target.

Each row is therefore counted as ``quantity x K``, where K is the product of
the ratios (``split_to / split_from``) of the recorded splits of its ticker
executed strictly AFTER the row's trade date and on or before ``through`` - the
rule the fundamentals use for a filing's share count
(:func:`trader.data.share_basis.split_factor_after`). A split executed ON a
fill's trade date is not applied to that fill: sleeve orders are
regular-session orders and fill after the split took effect.

The count is EXACT. ``quantity * (split_to / split_from)`` in binary floating
point is not: 7 / 5 is 1.4 minus a hair, 45 x 1.4 is 62.99999999999999, and
the planner floors a holding to whole shares - 62 of the 63 the account
shows, and the 63rd bought again. Each fill a split applies to is therefore
counted as a rational number - the quantity and the two halves of each ratio
read as the decimals they are stored as (1.15 is 23 / 20) - and the ticker's
sum is converted to a float once, correctly rounded: a count that is a whole
number of shares is that number, and none is ever below its own whole shares.

The journal itself is never rewritten, and this module reads nothing: both
functions are pure, take the journal's rows and the recorded split rows as
they are stored, and never raise - a refusal that raised could not be one.

One difference from ``share_basis.split_events``, on purpose: that function
DROPS a split row it cannot read without a word. Here such a row of a
journaled ticker is a refusal (:func:`unusable_split`): a split nobody could
apply is exactly the split that makes the sleeve buy itself again.
"""
from __future__ import annotations

import datetime as dt
import math
from decimal import Decimal
from fractions import Fraction
from typing import Any, Iterable, Mapping, Optional, Sequence

import deal

from trader.data.share_basis import split_factor_after
from trader.rebalance.ports import Fill

# What a split ratio, and the product of the ratios applied to one fill, can be. A real split is
# between 1-for-several-thousand and a few-hundred-for-1; a product outside a millionth .. a million
# is a record that is wrong (a vendor's unit slip, a ticker that changed hands twice), and the bound
# is also what keeps every counted quantity a finite number.
MIN_FACTOR = 1e-6
MAX_FACTOR = 1e6

SplitRows = Mapping[str, Sequence[Mapping[str, Any]]]      # ticker -> its recorded split rows, as stored


def _key(ticker: Any) -> str:
    return str(ticker).strip().upper()


def _day(value: Any) -> Optional[dt.date]:
    """An execution date as stored: a date, a timestamp, or ISO text - else None."""
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    if isinstance(value, str):
        try:
            return dt.date.fromisoformat(value[:10])
        except ValueError:
            return None
    return None


def _number(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _ratio(record: Mapping[str, Any]) -> Optional[float]:
    """``split_to / split_from`` when it is a positive finite number, else None."""
    split_to, split_from = _number(record.get('split_to')), _number(record.get('split_from'))
    if split_to is None or split_from is None or split_from == 0:
        return None
    ratio = split_to / split_from
    return ratio if math.isfinite(ratio) and ratio > 0 else None


def _exact(number: float) -> Fraction:
    """A stored number as the decimal it is written as: 1.15 is 23 / 20, not the double nearest to it."""
    return Fraction(Decimal(repr(float(number))))


def _exact_ratio(record: Mapping[str, Any]) -> Optional[Fraction]:
    """``split_to / split_from`` as a rational, for a row :func:`_ratio` has a ratio for - else None."""
    split_to, split_from = _number(record.get('split_to')), _number(record.get('split_from'))
    if _ratio(record) is None or split_to is None or split_from is None:
        return None
    return _exact(split_to) / _exact(split_from)


def _label(record: Mapping[str, Any]) -> str:
    """"2-for-1", "1-for-10": the split as it is recorded."""
    return f'{_number(record.get("split_to")):g}-for-{_number(record.get("split_from")):g}'


def _recorded(splits: SplitRows) -> dict[str, list[Any]]:
    """The split rows by upper-cased ticker - the way the journal's tickers are compared."""
    by_ticker: dict[str, list[Any]] = {}
    for ticker, records in splits.items():
        by_ticker.setdefault(_key(ticker), []).extend(records)
    return by_ticker


Event = tuple[dt.date, float, str, Fraction]      # execution date, ratio, label, the ratio as a rational


def _applicable(records: Sequence[Any]) -> list[Event]:
    """(execution date, ratio, label, exact ratio) of every row that IS a split, in date order.

    Only called on rows :func:`unusable_split` has passed; a row it would have
    refused is left out here, never guessed at.
    """
    events: list[Event] = []
    for record in records:
        if not isinstance(record, Mapping):
            continue
        ratio, day, exact = _ratio(record), _day(record.get('execution_date')), _exact_ratio(record)
        if ratio is None or ratio == 1.0 or day is None or exact is None:
            continue
        events.append((day, ratio, _label(record), exact))
    events.sort(key=lambda event: event[0])
    return events


def _factor(events: Sequence[Event], trade_date: dt.date, through: dt.date) -> float:
    return split_factor_after([(day, ratio) for day, ratio, _, _ in events], trade_date, through)


def _exact_factor(events: Sequence[Event], trade_date: dt.date, through: dt.date) -> Fraction:
    """K as a rational: the product of the ratios of the splits ``split_factor_after`` applies.

    Which splits those are is asked of that function, one split at a time (a
    stand-in ratio of 2: applied, the answer is 2), so the date rule - strictly
    after the trade date, on or before ``through`` - stays in one place.
    """
    factor = Fraction(1)
    for day, _, _, exact in events:
        if split_factor_after([(day, 2.0)], trade_date, through) == 2.0:
            factor *= exact
    return factor


def _as_float(exact: Fraction) -> float:
    """The nearest float (``float(Fraction)`` rounds correctly); past the largest, the infinity of its sign."""
    try:
        return float(exact)
    except OverflowError:
        return float('inf') if exact > 0 else float('-inf')


def _grouped(rows: Sequence[Fill]) -> dict[str, list[Fill]]:
    """The journal's rows by ticker (as stored), tickers in order, each ticker's rows in the order given."""
    grouped: dict[str, list[Fill]] = {}
    for row in rows:
        grouped.setdefault(str(row.ticker), []).append(row)
    return dict(sorted(grouped.items()))


@deal.safe
@deal.ensure(lambda _: _.result is None or bool(_.result), message='a refusal says what it refuses')
@deal.ensure(lambda _: _.result is None or bool(_.rows), message='an empty journal has no split to refuse')
def unusable_split(rows: Sequence[Fill], splits: SplitRows, through: dt.date) -> Optional[str]:
    """The sentence for the first recorded split of a journaled ticker that cannot be applied, else None.

    Cannot be applied: a row that is not a row; ``split_from`` or ``split_to``
    missing; a ratio that is not a positive finite number; no execution date;
    a ratio outside ``MIN_FACTOR .. MAX_FACTOR``; or, for a fill of the
    journal, a product of the ratios that apply to it outside that bound. A
    ratio of exactly 1 is no split and is skipped, whatever else the row says.
    Splits of tickers the journal does not hold are not looked at.
    """
    recorded = _recorded(splits)
    for ticker, fills in _grouped(rows).items():
        records = recorded.get(_key(ticker), [])
        for record in records:
            if not isinstance(record, Mapping):
                return f'{ticker}: a recorded split is {record!r}, not a row, and cannot be applied'
            day = _day(record.get('execution_date'))
            dated = f'of {day}' if day is not None else 'with no execution date'
            ratio = _ratio(record)
            if ratio is None:
                return (f'{ticker}: the split recorded {dated} cannot be applied: split_to '
                        f'{record.get("split_to")!r} for split_from {record.get("split_from")!r} is not a ratio '
                        f'(a positive finite number)')
            if ratio == 1.0:
                continue
            if day is None:
                return (f'{ticker}: the {_label(record)} split recorded with no execution date cannot be applied: '
                        f'nothing says which fills it came after')
            if not MIN_FACTOR <= ratio <= MAX_FACTOR:
                return (f'{ticker}: the {_label(record)} split recorded {dated} cannot be applied: a ratio of '
                        f'{ratio:g} is outside {MIN_FACTOR:g} .. {MAX_FACTOR:g}')
        events = _applicable(records)
        for row in fills:
            factor = _factor(events, row.trade_date, through)
            if not MIN_FACTOR <= factor <= MAX_FACTOR:
                return (f'{ticker}: the splits recorded after the fill of {row.trade_date} and through {through} '
                        f'multiply to {factor:g}, outside {MIN_FACTOR:g} .. {MAX_FACTOR:g}, and cannot be applied')
    return None


def _plain_sums(rows: Sequence[Fill]) -> dict[str, float]:
    """The journal's per-ticker sums as they were before splits were read: the rows, in order."""
    return {ticker: _sum(row.quantity for row in fills) for ticker, fills in _grouped(rows).items()}


def _sum(quantities: Iterable[float]) -> float:
    total = 0.0
    for quantity in quantities:
        total += quantity
    return total


def _untouched(rows: Sequence[Fill], splits: SplitRows, through: dt.date) -> set[str]:
    """The tickers none of whose rows a recorded split applies to."""
    recorded = _recorded(splits)
    return {ticker for ticker, fills in _grouped(rows).items()
            if all(_exact_factor(_applicable(recorded.get(_key(ticker), [])), row.trade_date, through) == 1
                   for row in fills)}


def _signs_kept(rows: Sequence[Fill], quantities: Mapping[str, float]) -> bool:
    for ticker, fills in _grouped(rows).items():
        if all(row.quantity >= 0 for row in fills) and not quantities[ticker] >= 0:
            return False
        if all(row.quantity <= 0 for row in fills) and not quantities[ticker] <= 0:
            return False
    return True


@deal.safe
@deal.pre(lambda rows, splits, through: all(math.isfinite(row.quantity) for row in rows),
          message='every journal quantity is a finite number')
@deal.pre(lambda rows, splits, through: unusable_split(rows, splits, through) is None,
          message='every recorded split of a journaled ticker can be applied')
@deal.ensure(lambda _: set(_.result[0]) == {str(row.ticker) for row in _.rows},
             message='every journaled ticker has a quantity, and no other name has one')
@deal.ensure(lambda _: all(_.result[0][ticker] == plain for ticker, plain in _plain_sums(_.rows).items()
                           if ticker in _untouched(_.rows, _.splits, _.through)),
             message='a ticker with no split in the window sums as it did, bit for bit')
@deal.ensure(lambda _: _signs_kept(_.rows, _.result[0]),
             message='a split never turns shares bought into shares sold, nor the other way round')
@deal.ensure(lambda _: (all(math.isfinite(quantity) for quantity in _.result[0].values())
                        or not math.isfinite(math.fsum(abs(row.quantity) for row in _.rows) * MAX_FACTOR)),
             message='every quantity is a finite number (for a journal whose own total, scaled, is one)')
@deal.ensure(lambda _: all(any(warning.startswith(f'{ticker}: ') for ticker in _.result[0])
                           for warning in _.result[1]),
             message='a warning names the ticker it is about')
def split_adjusted_holdings(rows: Sequence[Fill], splits: SplitRows,
                            through: dt.date) -> tuple[dict[str, float], list[str]]:
    """(per-ticker quantity in today's shares, one warning per ticker a split changed).

    ``quantity x K`` summed over the ticker's rows, K the product of the
    ratios of the ticker's recorded splits executed strictly after the row's
    trade date and on or before ``through``. A ticker no split applies to (K
    is 1 for every row) is the plain sum of its rows in the order given, bit
    for bit. Any other ticker is summed in exact rational arithmetic and
    converted once: 45 shares after a 7-for-5 split are 63.0, not the
    62.99999999999999 that ``45 * (7 / 5)`` is and that floors to 62.
    """
    recorded = _recorded(splits)
    quantities: dict[str, float] = {}
    warnings: list[str] = []
    for ticker, fills in _grouped(rows).items():
        events = _applicable(recorded.get(_key(ticker), []))
        plain = 0.0
        exact, changed = Fraction(0), False
        applied: list[Event] = []
        for row in fills:
            factor = _exact_factor(events, row.trade_date, through)
            plain += row.quantity
            exact += _exact(row.quantity) * factor
            changed = changed or factor != 1
        for event in events:
            if event[0] <= through and any(row.trade_date < event[0] for row in fills):
                applied.append(event)
        counted = _as_float(exact) if changed else plain
        quantities[ticker] = counted
        if counted != plain:
            named = ' and '.join(f'the {label} split of {day}' for day, _, label, _ in applied)
            warnings.append(f'{ticker}: {plain:g} journaled shares count as {counted:g} after {named}')
    return quantities, warnings


@deal.safe
@deal.ensure(lambda _: all(ticker in {str(row.ticker) for row in _.rows} for ticker, _day in _.result),
             message='only splits of journaled tickers are listed')
def split_dates(rows: Sequence[Fill], splits: SplitRows) -> list[tuple[str, dt.date]]:
    """(ticker, execution date) of every recorded split of a journaled ticker, by ticker then date.

    What the planner needs to refuse a split that is AT HAND: executed within
    one session of the plan's date, when nothing establishes whether IB's
    position and the quote are on the old basis or the new one. Asked after
    :func:`unusable_split` has passed the rows; a row that is not a split
    (a ratio of exactly 1) is not listed.
    """
    recorded = _recorded(splits)
    return [(ticker, event[0]) for ticker in _grouped(rows) for event in
            _applicable(recorded.get(_key(ticker), []))]
