"""Totals are stated per currency: the `portfolio` header and `strategies pnl`.

An amount in US dollars and an amount in Australian dollars do not add up to
an amount of anything. Until 2026-12 two reports added them all the same: a
USD long, an AUD long and a USD short in profit printed ``Daily P&L: + 80.00
Unrealized: + 1,500.00   Positions: $ 0.00`` (USD plus AUD, and a long value
plus a short one, under a dollar sign), and a strategy with a +100 USD and a
+100 AUD round trip reported ``realized_total: 200.0`` (BUG-58; the owner's
decision 51 of 2026-12-13).

Everything here is pure: no I/O, no clock, no state between calls. It is
report code. Nothing on the order path imports it, and no order, cancel, gate
or sizing reads a figure it produces. The contracts are there for the
property tests (``tests/test_currency_totals_properties.py``).

WHAT THE CONTRACTS SAY
    * every row is counted in exactly one currency;
    * no figure of one line contains a row of another currency: a line is
      what the rows of its own currency give, alone;
    * a side with no position is ``None``, never ``0.0``;
    * no rate is applied anywhere. A currency that is not known is
      ``unknown``, a currency of its own: it is never added to another.

WHAT THEY DO NOT SAY
    Whether a figure is right in the first place: the daily and unrealized
    PnL are IB's per position, the market values are IB's, and a fill's
    currency is what was recorded with it or what the catalogue says of its
    conId. A value that is not a number (NaN) adds nothing, as it always did
    in the header.
"""
from __future__ import annotations

import datetime as dt
from typing import Dict, FrozenSet, List, Mapping, NamedTuple, Optional, Sequence, TypedDict

import deal

UNKNOWN = 'unknown'


class BookRow(NamedTuple):
    """One position of the book, as the header needs it."""
    currency: str
    daily: float
    unrealized: float
    market_value: float


class CurrencyLine(NamedTuple):
    """The totals of the positions held in one currency.

    ``long_value`` is the market value of the long positions (the sum of the
    positive market values) and ``short_value`` that of the short positions
    (the sum of the negative ones, so it is negative). A side with no position
    is ``None``. ``positions`` is the number of rows the line was made from.
    """
    currency: str
    daily: float
    unrealized: float
    long_value: Optional[float]
    short_value: Optional[float]
    positions: int


class ClosedTrade(TypedDict):
    """What the ledger reads of one of ``pair_fills_long_only``'s closed trades."""
    strategy: str
    conid: int
    pnl: Optional[float]
    closed_at: Optional[dt.datetime]


class OpenLot(TypedDict):
    """One of ``pair_fills_long_only``'s open lots."""
    strategy: str
    conid: int
    quantity: float
    entry_price: Optional[float]


def currency_code(value: object) -> str:
    """A currency as a bucket's name: the code in upper case, or ``unknown``."""
    if isinstance(value, str):
        code = value.strip().upper()
        if code and code != UNKNOWN.upper():
            return code
    return UNKNOWN


def _number(value: float) -> float:
    """NaN adds nothing (the header never counted it); any other value is itself."""
    return value if value == value else 0.0


def _line_of(currency: str, rows: Sequence[BookRow]) -> CurrencyLine:
    """The totals of ``rows``, all of them taken as one currency's, in row order."""
    daily = unrealized = 0.0
    long_value: Optional[float] = None
    short_value: Optional[float] = None
    for row in rows:
        daily += _number(row.daily)
        unrealized += _number(row.unrealized)
        value = _number(row.market_value)
        if value > 0:
            long_value = value if long_value is None else long_value + value
        elif value < 0:
            short_value = value if short_value is None else short_value + value
    return CurrencyLine(currency, daily, unrealized, long_value, short_value, len(rows))


def _same(a: Optional[float], b: Optional[float]) -> bool:
    if a is None or b is None:
        return a is None and b is None
    return a == b or (a != a and b != b)


def _same_line(a: CurrencyLine, b: CurrencyLine) -> bool:
    return (a.currency == b.currency and a.positions == b.positions
            and _same(a.daily, b.daily) and _same(a.unrealized, b.unrealized)
            and _same(a.long_value, b.long_value) and _same(a.short_value, b.short_value))


def _every_row_is_in_one_line(rows: Sequence[BookRow], result: List[CurrencyLine]) -> bool:
    codes = [currency_code(row.currency) for row in rows]
    names = [line.currency for line in result]
    return (len(names) == len(set(names)) and set(names) == set(codes)
            and all(line.positions == codes.count(line.currency) for line in result)
            and sum(line.positions for line in result) == len(rows))


def _each_line_is_its_own_rows(rows: Sequence[BookRow], result: List[CurrencyLine]) -> bool:
    return all(_same_line(line, _line_of(line.currency, [
        row for row in rows if currency_code(row.currency) == line.currency])) for line in result)


def _an_absent_side_is_none(rows: Sequence[BookRow], result: List[CurrencyLine]) -> bool:
    for line in result:
        values = [row.market_value for row in rows if currency_code(row.currency) == line.currency]
        if (line.long_value is None) != (not any(value > 0 for value in values)):
            return False
        if (line.short_value is None) != (not any(value < 0 for value in values)):
            return False
    return True


@deal.safe
@deal.ensure(lambda _: _every_row_is_in_one_line(_.rows, _.result),
             message='every row is counted in exactly one currency')
@deal.ensure(lambda _: _each_line_is_its_own_rows(_.rows, _.result),
             message='no figure of one line contains a row of another currency')
@deal.ensure(lambda _: _an_absent_side_is_none(_.rows, _.result),
             message='a side with no position is None, never 0.0')
def book_totals(rows: Sequence[BookRow]) -> List[CurrencyLine]:
    """The header's totals: one line per currency of the book.

    Lines are in the order of their currency code, ``unknown`` last. Within a
    line the rows are added in the order given, so a book in one currency
    gives the sums the header always printed.
    """
    by_currency: Dict[str, List[BookRow]] = {}
    for row in rows:
        by_currency.setdefault(currency_code(row.currency), []).append(row)
    return [_line_of(currency, by_currency[currency])
            for currency in sorted(by_currency, key=lambda code: (code == UNKNOWN, code))]


@deal.safe
@deal.ensure(lambda _: _.result == UNKNOWN or _.result in {currency_code(c) for c in _.recorded}
             or _.result == currency_code(_.catalogue),
             message='a currency is one that was recorded, the catalogue\'s, or unknown')
@deal.ensure(lambda _: _.result == UNKNOWN
             or len({currency_code(c) for c in _.recorded} - {UNKNOWN}) <= 1,
             message='fills recorded in two currencies are unknown')
def fill_currency(recorded: FrozenSet[str], catalogue: Optional[str]) -> str:
    """The currency of one instrument's fills in the ledger.

    ``recorded``: the currencies written with its fill events (every fill
    records one from 2026-12). ``catalogue``: what the catalogue says of the
    conId when it says exactly one thing, else ``None`` / ``''``.

    What was recorded with the fill wins; older fills take the catalogue's;
    fills recorded in two currencies, and fills nothing is known about, are
    ``unknown``.
    """
    codes = {currency_code(value) for value in recorded} - {UNKNOWN}
    if len(codes) == 1:
        (only,) = codes
        return only
    if codes:
        return UNKNOWN
    return currency_code(catalogue)


def _new_bucket() -> dict:
    return {'realized_total': 0.0, 'realized_today': 0.0,
            'closed_trades': 0, 'wins': 0, 'open_lots': [],
            'unevaluable_trades': 0, 'unevaluable_trades_today': 0}


def _same_bucket(a: dict, b: dict) -> bool:
    money = ('realized_total', 'realized_today')
    return (a.keys() == b.keys() and all(_same(a[key], b[key]) for key in money)
            and all(a[key] == b[key] for key in a if key not in money))


def _every_trade_and_lot_is_in_one_bucket(closed_trades: Sequence[ClosedTrade],
                                          open_lots: Sequence[OpenLot],
                                          result: Dict[str, Dict[str, dict]]) -> bool:
    buckets = [bucket for by_currency in result.values() for bucket in by_currency.values()]
    return (sum(bucket['closed_trades'] for bucket in buckets) == len(closed_trades)
            and sum(len(bucket['open_lots']) for bucket in buckets) == len(open_lots))


def _each_bucket_is_its_own_trades(closed_trades: Sequence[ClosedTrade], open_lots: Sequence[OpenLot],
                                   currency_of: Mapping[int, str], today: dt.date,
                                   result: Dict[str, Dict[str, dict]]) -> bool:
    for strategy, by_currency in result.items():
        for currency, bucket in by_currency.items():
            trades = [t for t in closed_trades if t['strategy'] == strategy
                      and currency_code(currency_of.get(t['conid'])) == currency]
            lots = [lot for lot in open_lots if lot['strategy'] == strategy
                    and currency_code(currency_of.get(lot['conid'])) == currency]
            alone = _buckets(trades, lots, {row['conid']: currency for row in (*trades, *lots)}, today)
            if set(alone) != {strategy} or set(alone[strategy]) != {currency}:
                return False
            if not _same_bucket(alone[strategy][currency], bucket):
                return False
    return True


def _buckets(closed_trades: Sequence[ClosedTrade], open_lots: Sequence[OpenLot],
             currency_of: Mapping[int, str], today: dt.date) -> Dict[str, Dict[str, dict]]:
    result: Dict[str, Dict[str, dict]] = {}

    def bucket(strategy: str, conid: int) -> dict:
        return result.setdefault(strategy, {}).setdefault(
            currency_code(currency_of.get(conid)), _new_bucket())

    for trade in closed_trades:
        b = bucket(trade['strategy'], trade['conid'])
        b['closed_trades'] += 1
        closed_at = trade['closed_at']
        # An instant is told by its type (a `dt.datetime`, which a pandas
        # Timestamp is too); anything else - None, a bare date, text - closed
        # on no day that can be read, as it always did.
        closed_today = bool(isinstance(closed_at, dt.datetime) and closed_at.date() == today)
        if trade['pnl'] is None:
            b['realized_total'] = None
            b['wins'] = None
            b['unevaluable_trades'] += 1
            if closed_today:
                b['realized_today'] = None
                b['unevaluable_trades_today'] += 1
        else:
            if b['realized_total'] is not None:
                b['realized_total'] += trade['pnl']
            if trade['pnl'] > 0 and b['wins'] is not None:
                b['wins'] += 1
            if closed_today and b['realized_today'] is not None:
                b['realized_today'] += trade['pnl']
    for lot in open_lots:
        bucket(lot['strategy'], lot['conid'])['open_lots'].append(
            {'conid': lot['conid'], 'quantity': lot['quantity'],
             'entry_price': lot['entry_price']})
    return result


@deal.safe
@deal.ensure(lambda _: _every_trade_and_lot_is_in_one_bucket(_.closed_trades, _.open_lots, _.result),
             message='every closed trade and every open lot is counted in exactly one currency')
@deal.ensure(lambda _: _each_bucket_is_its_own_trades(
                 _.closed_trades, _.open_lots, _.currency_of, _.today, _.result),
             message='no figure of one currency contains a trade of another')
def ledger_by_currency(closed_trades: Sequence[ClosedTrade], open_lots: Sequence[OpenLot],
                       currency_of: Mapping[int, str], *,
                       today: dt.date) -> Dict[str, Dict[str, dict]]:
    """The ledger's figures per (strategy, currency): ``{strategy: {currency: bucket}}``.

    ``closed_trades`` / ``open_lots`` are ``pair_fills_long_only``'s, in its
    order; ``currency_of`` is conId -> currency (a conId it does not hold,
    and anything that is not a code, is ``unknown``); ``today`` is the day
    ``realized_today`` counts (the clock is the caller's).

    A bucket holds the keys the ledger always had - ``realized_total``,
    ``realized_today``, ``closed_trades``, ``wins``, ``open_lots``,
    ``unevaluable_trades``, ``unevaluable_trades_today`` - made from that
    currency's trades alone, in the order given: a strategy that traded one
    currency has the figures it always had. No rate is applied.
    """
    return _buckets(closed_trades, open_lots, currency_of, today)


def strategy_figures(by_currency: Dict[str, dict]) -> dict:
    """One strategy's entry in the ledger document, from its per-currency buckets.

    One currency: the bucket's keys as they always were, and ``currency``
    when it is known - a strategy whose fills say nothing of their currency
    (``unknown``) has exactly the keys it always had, so a ledger of old rows
    that nothing resolves reads as it always did.
    Several: ``by_currency`` and ``mixed_currencies: True``; the counts are
    added (a trade is a trade in any currency), every open lot is listed, and
    ``realized_total`` / ``realized_today`` are withheld (``None``) - never a
    sum of two currencies.
    """
    if len(by_currency) == 1:
        (currency, bucket), = by_currency.items()
        return dict(bucket) if currency == UNKNOWN else {**bucket, 'currency': currency}
    buckets = [by_currency[currency] for currency in sorted(by_currency)]
    wins = [bucket['wins'] for bucket in buckets]
    return {
        'realized_total': None, 'realized_today': None,
        'closed_trades': sum(bucket['closed_trades'] for bucket in buckets),
        'wins': None if any(win is None for win in wins) else sum(wins),
        'open_lots': [lot for bucket in buckets for lot in bucket['open_lots']],
        'unevaluable_trades': sum(bucket['unevaluable_trades'] for bucket in buckets),
        'unevaluable_trades_today': sum(bucket['unevaluable_trades_today'] for bucket in buckets),
        'by_currency': {currency: by_currency[currency] for currency in sorted(by_currency)},
        'mixed_currencies': True,
    }
