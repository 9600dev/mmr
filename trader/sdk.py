"""MMR SDK — programmatic access to the trader_service.

Usage::

    from trader.sdk import MMR

    with MMR() as mmr:
        print(mmr.portfolio())
        mmr.buy("AMD", market=True, quantity=10)
"""

from __future__ import annotations

from ib_async.contract import Contract
from ib_async.objects import PortfolioItem, Position
from ib_async.order import Order, Trade
from ib_async.ticker import Ticker
from trader.common.ib_compat import account_money, new_market_order, not_live, num, num_or_none, reported
from trader.common.reactivex import SuccessFail
from trader.data.data_access import PortfolioSummary, SecurityDefinition
from trader.data.listing_guard import vendor_ticker
from trader.data.position_records import extract_contract, position_frame
from trader.messaging.clientserver import consume, RPCClient, TopicPubSub, pack, unpack
from trader.trading.base_currency import to_base
from trader.trading.close_order import (close_order, close_source, finite_size, may_close_from_positions_report,
                                        unreadable_size_refusal)
from trader.trading.not_permitted import in_words, Refused, refused_for_want_of_permission
from trader.trading.pair_prices import PairPrices
from trader.trading.price_steps import between, Between
from trader.trading.price_units import may_be_magnified, money_multiplier, usable_magnifier
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterable, List, Optional, Tuple, Union

if TYPE_CHECKING:
    from trader.messaging.data_service_api import DataServiceApi
    from trader.messaging.trader_service_api import TraderServiceApi

import asyncio
import dataclasses
import json
import datetime as dt
import logging
import math
import os
import re
import pandas as pd
import threading
import time
import uuid
import zmq
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)


def figure_in_full(value: Any) -> str:
    """A size or a price with every digit it has, its sign, and no exponent:
    100.0 -> '100', 7.5 -> '7.5', 12345.67 -> '12345.67', 1234567.0 ->
    '1234567', -2.5 -> '-2.5', 1e22 -> '10000000000000000000000'.

    What a command shows of an order is the figure the order carries. ``:g``
    wrote six significant digits (12345.67 -> '12345.7', 1234567 ->
    '1.23457e+06'), ``:.0f`` and ``int()`` wrote whole numbers (2.5 -> '2',
    7.5 -> 7): the operator was asked about, and told, a number that was not
    the one sent. Read back as a number, the text is the number.

    It NEVER raises - in `close` and `resize-positions` it runs before the
    order is sent. What is not a finite number is written as ``:g`` wrote it
    ('nan', 'inf'); what is not a number at all is written '?' (the old
    formats raised on it), so the text never holds anything but digits, a
    sign, a point and those words.
    """
    try:
        from decimal import Decimal
        number = float(value)
        if not math.isfinite(number):
            return f'{number:g}'
        text = format(Decimal(repr(number)), 'f')
        text = text.rstrip('0').rstrip('.') if '.' in text else text
        return '0' if text == '-0' else text
    except Exception:        # not a number: never fail the command for a figure
        return '?'


def tick_is_for(tick: Any, con_id: int) -> bool:
    """Is this published tick the instrument a subscriber asked for?

    Every instrument's ticks are published on ONE topic, so a subscriber sees
    all of them: `mmr listen F` printed GOOGL, XLK and every other stream the
    services had open, and F somewhere among them (found live 2026-11-16).
    A tick that carries a different conId is not it. One that carries no
    contract at all cannot be told apart and is passed on, as is everything
    when the subscriber's own conId is unknown (0).
    """
    if not con_id:
        return True
    carried = getattr(getattr(tick, 'contract', None), 'conId', None)
    if not carried:
        return True
    try:
        return int(carried) == int(con_id)
    except (TypeError, ValueError):
        return True


class Subscription:
    """Handle returned by :meth:`MMR.subscribe_ticks`.  Call :meth:`stop` to unsubscribe."""

    def __init__(self):
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=5)

    def is_active(self) -> bool:
        return self._thread is not None and self._thread.is_alive()


def resize_bound_refusal(max_bound: Any, min_bound: Any) -> Optional[str]:
    """Why these bounds cannot size a resize, or None when they can.

    A bound is a portfolio value in the account's base currency: a number at
    or above zero (0 keeps its meaning - trim everything; an infinite maximum
    is "no bound"). A NEGATIVE bound made the scale factor negative: with a
    small one (-1) every target rounded to zero and the plan, once confirmed,
    sold every unprotected position, exactly as a bound of 0 does; with a
    large one every target lay on the other side of zero. A bound that is not
    a number (NaN, text) compared false against the total and planned
    nothing, or ended in a TypeError. Both are refused here, by the command
    line and by the plan functions, before anything is read.
    """
    for name, bound in (('--max-bound', max_bound), ('--min-bound', min_bound)):
        if bound is None:
            continue
        try:
            value = float('nan') if isinstance(bound, (str, bytes)) else float(bound)
        except (TypeError, ValueError, OverflowError):
            value = float('nan')
        if math.isnan(value) or value < 0:
            return (f'{name} must be an amount of zero or more (a portfolio value in the '
                    f'account\'s base currency); got {bound!r}. Nothing was read or planned.')
    return None


def compute_resize_deltas(
    positions: list[dict],
    max_bound: Optional[float],
    min_bound: Optional[float],
) -> tuple[float, list[dict]]:
    """Compute proportional resize plan from portfolio positions.

    Returns (scale_factor, adjustments). Raises ``ValueError`` for a bound
    that is negative or not a number (``resize_bound_refusal``).

    Each adjustment: {symbol, conId, account, current_qty, target_qty, delta_qty,
                      action, current_value, target_value, mkt_price}

    Rounding: the target quantity is truncated TOWARD ZERO, deliberately.
    * Trim (``max_bound``): every target is at or below the proportional one,
      so the resized book is never worth more than the bound.
    * Grow (``min_bound``): never buys more than the proportional target, so
      the book can land short of the bound by less than one share per
      position. A grow adds exposure; overshooting is the wrong side to err
      on, and would breach ``max_bound`` when both are given.
    A grow never REDUCES a holding: a fractional quantity whose truncated
    target falls below it (1.5 shares x 1.2 -> 1) is left alone.
    """
    refusal = resize_bound_refusal(max_bound, min_bound)
    if refusal:
        raise ValueError(refusal)

    # Prefer a base-currency-normalised value when the caller supplied one
    # (compute_resize_plan sets 'marketValueBase'); fall back to raw marketValue
    # for the single-currency case and existing pure-function callers/tests.
    def _val(p):
        return p.get('marketValueBase', p.get('marketValue', 0)) or 0

    total_value = sum(abs(_val(p)) for p in positions)

    if total_value == 0:
        return 1.0, []

    scale_factor = 1.0
    if max_bound is not None and total_value > max_bound:
        scale_factor = max_bound / total_value
    elif min_bound is not None and total_value < min_bound:
        scale_factor = min_bound / total_value

    if scale_factor == 1.0:
        return 1.0, []

    adjustments = []
    for p in positions:
        current_qty = p.get('position', 0)
        if current_qty == 0:
            continue

        mkt_price = p.get('mktPrice', 0) or 0
        current_value = p.get('marketValue', 0) or 0

        target_qty = int(current_qty * scale_factor)
        delta_qty = target_qty - current_qty

        if delta_qty == 0:
            continue
        if scale_factor > 1.0 and abs(target_qty) < abs(current_qty):
            # Truncating to a whole number put the target BELOW a fractional
            # holding: the "grow" would sell part of it (or all of it, when
            # the target truncates to 0). Growing never reduces; hold.
            continue

        # For long positions: selling reduces, buying increases
        # For short positions: buying reduces (covers), selling increases
        if current_qty > 0:
            action = 'BUY' if delta_qty > 0 else 'SELL'
        else:
            action = 'SELL' if delta_qty < 0 else 'BUY'

        target_value = target_qty * mkt_price if mkt_price else current_value * scale_factor

        adjustments.append({
            'symbol': p.get('symbol', ''),
            'conId': p.get('conId', 0),
            'account': p.get('account', '') or '',
            'current_qty': current_qty,
            'target_qty': target_qty,
            'delta_qty': delta_qty,
            'action': action,
            'current_value': current_value,
            'target_value': target_value,
            'mkt_price': mkt_price,
        })

    return scale_factor, adjustments



def _held_count(portfolio_df) -> int:
    """How many rows of the portfolio summary are positions: all but those of
    size zero. A name that was closed stays listed at zero for as long as
    trader_service runs, and is not one. A size that cannot be read may be a
    position and is counted."""
    if portfolio_df.empty or 'position' not in portfolio_df.columns:
        return len(portfolio_df)
    return int((portfolio_df['position'] != 0).sum())


def _net_liquidation_unreadable(text: Any) -> str:
    """The sentence for a NetLiquidation row ``ib_compat.account_money`` reads
    as no number: what the row held, and that it is not the account's value.

    The server reads the row with ``account_money`` and treats ``None`` as
    "could not be read"; the SDK's views read the same text with ``float()``,
    which believes IBKR's "no value" markers ('2147483647' is an account worth
    2.1 billion). Every view that reads the row now says this instead of
    showing a figure computed against it. Never raises.
    """
    try:
        shown = repr(text)
    except Exception:
        shown = '<unprintable>'
    if len(shown) > 40:
        shown = shown[:37] + '...'
    return ('NetLiquidation could not be read: the account row carries no number '
            f'(it holds {shown} - one of IBKR\'s "no value" markers, or text that is not a number)')


def _gate_daily_loss_limit() -> Optional[float]:
    """The risk gate's ``max_daily_loss`` from trader.yaml, or None if unreadable.

    Passed to PositionSizer so sizing never advertises a looser daily-loss
    limit than the gate that actually blocks orders.
    """
    try:
        from trader.trading.risk_gate import RiskLimits
        return float(RiskLimits.load().max_daily_loss)
    except Exception as ex:  # sizing must not fail because the gate config is odd
        logger.warning('could not read risk_limits.max_daily_loss: %s', ex)
        return None


# Security types whose symbol is an UNDERLYING: a lookup by symbol alone asks
# IB for a whole chain of contracts (MMR.resolve).
_CHAIN_SEC_TYPES = frozenset({'OPT', 'FOP'})

# An order that lacks one of its two halves, said for whoever typed the command
# and for whoever called the method.
NO_PRICE_STATED = ('Specify market=True or provide a limit_price '
                   '(on the command line: --market, or --limit PRICE)')
NO_SIZE_STATED = ("Specify amount (a value in the account's base currency) or quantity "
                  '(on the command line: --quantity N, or --amount N)')


def _vendor_does_not_know_the_symbol(error: BaseException) -> bool:
    """Is this TwelveData's answer for a symbol it has no instrument for?

    Its client raises the vendor's JSON as the error's text: code 404 and
    "**symbol** or **figi** parameter is missing or invalid". Both have to be
    there: a 404 about anything else, and any other error that mentions a
    symbol, is not this.
    """
    text = str(error)
    return '404' in text and 'symbol' in text and 'missing or invalid' in text


def _contract_units(contract) -> Optional[float]:
    """Units of the quoted thing one unit of ``contract`` is, for DISPLAY.

    The stated multiplier when it is a finite positive number; 1 for an
    instrument that states none and is not a derivative; None for a derivative
    whose multiplier cannot be read (its value is then not shown, never
    guessed).
    """
    stated = str(getattr(contract, 'multiplier', '') or '').strip()
    if stated:
        try:
            units = float(stated)
        except ValueError:
            units = float('nan')
        return units if math.isfinite(units) and units > 0 else None
    derivative = str(getattr(contract, 'secType', '') or '').upper() in ('OPT', 'FOP', 'FUT', 'WAR')
    return None if derivative else 1.0


_CURRENCIES = frozenset('AUD CAD CHF CNH CZK DKK EUR GBP HKD HUF ILS JPY KRW MXN NOK NZD PLN SEK SGD THB TRY USD ZAR'.split())
_METALS = frozenset(('XAU', 'XAG', 'XPT', 'XPD'))


def rows_named(frame: pd.DataFrame, symbol: Any) -> pd.DataFrame:
    """The positions called ``symbol``. IB calls a currency pair ``AUD.USD``, and AUDUSD and AUD/USD are the same."""
    exact = frame[frame['symbol'] == symbol]
    if not exact.empty or 'secType' not in frame.columns:
        return exact
    plain = str(symbol or '').upper().replace('/', '').replace('.', '')
    return frame[(frame['secType'] == 'CASH') & (frame['symbol'].astype(str).str.replace('.', '', regex=False) == plain)]


def pair_in_words(symbol: Any) -> str:
    """What to add to a pair that was named without its type (`glance EURUSD` is about a share of that name); '' for anything else."""
    text = str(symbol or '').upper().replace('/', '')
    first, second = text[:3], text[3:]
    if second not in _CURRENCIES or first == second or first not in _CURRENCIES | _METALS:
        return ''
    return f'{text} is {"a metal" if first in _METALS else "a currency pair"}: add --sectype {"CMDTY" if first in _METALS else "CASH"}'


#: what others call a market, in a ticker (Yahoo: ``7203.T``) or by itself, and what IB does. Said to who used the other name; nothing is looked up under it.
_MARKETS_ELSEWHERE = {
    'TSEJ': ('T', 'TYO', 'JPX', 'TOKYO', 'TKS'), 'SEHK': ('HK', 'HKG', 'HKEX', 'HKSE'), 'ASX': ('AX', 'SYD'), 'LSE': ('L', 'LON'), 'TSE': ('TO', 'TSX', 'TOR'),
    'IBIS': ('DE', 'XETRA', 'ETR', 'GER'), 'SBF': ('PA', 'PAR', 'EPA'), 'AEB': ('AS', 'AMS'), 'BVME': ('MI', 'MIL'), 'BM': ('MC', 'BME'), 'EBS': ('SW', 'SWX', 'VTX')}


_MARKET_NAMES = {'TSEJ': 'Tokyo', 'SEHK': 'Hong Kong', 'ASX': 'Sydney', 'LSE': 'London', 'TSE': 'Toronto', 'IBIS': 'Xetra', 'SBF': 'Paris', 'AEB': 'Amsterdam', 'BVME': 'Milan', 'BM': 'Madrid', 'EBS': 'Zurich'}


def market_in_words(symbol: Any, exchange: Any = '') -> str:
    """How IB names the instrument that was asked for by the name another vendor has for it (`7203.T`, `7203 --exchange TYO`); '' where that is not the matter."""
    text, asked = str(symbol or '').strip().upper(), str(exchange or '').strip().upper()
    ticker, _, suffix = text.rpartition('.')
    theirs = asked or (suffix if ticker else '')
    if asked in _MARKETS_ELSEWHERE and ticker and suffix in _MARKETS_ELSEWHERE[asked]:
        theirs = suffix                                      # 7203.T --exchange TSEJ: the exchange is right, the ticker is not
    market = next((ours for ours, names in _MARKETS_ELSEWHERE.items() if theirs in names), '')
    if asked == 'TSE' and text.isdigit():
        market = 'TSEJ'                                      # Tokyo's tickers are numbers; TSE is Toronto
    if not market:
        return ''
    named = ticker if ticker and (not asked or suffix in _MARKETS_ELSEWHERE[market]) else text             # 7203.T --exchange TYO says it twice
    named = named.lstrip('0') if market == 'SEHK' else named
    return f'if {_MARKET_NAMES[market]} is meant: {named} --exchange {market}' + (' (TSE is Toronto)' if asked == 'TSE' else '')


def _dashed(day: Any) -> str:
    """IB's ``20270319`` and ``202703`` as ``2027-03-19`` and ``2027-03``; anything else as it is."""
    text = str(day or '').strip()
    if text.isdigit() and len(text) in (6, 8):
        return '-'.join(filter(None, (text[:4], text[4:6], text[6:])))
    return text


def _terms_of(stated: Callable[..., Any]) -> Dict[str, Any]:
    """The terms of an option (expiration, strike, right) or of a future (its last trade date), as IB
    states them of a conId, to be put on the order's own contract. All of them or none: an order
    whose contract states half of its terms names nothing more than its conId does. ``stated`` is
    asked by the name of a contract's field."""
    kind = str(stated('secType', '') or '').upper()
    expiry, strike, right = (stated(name, default) for name, default in (
        ('lastTradeDateOrContractMonth', ''), ('strike', 0.0), ('right', '')))
    if not isinstance(expiry, str) or not expiry:
        return {}
    if kind == 'FUT':
        return {'lastTradeDateOrContractMonth': expiry}
    if kind in _CHAIN_SEC_TYPES and isinstance(right, str) and right and isinstance(strike, (int, float)) \
            and not isinstance(strike, bool) and strike > 0:
        return {'lastTradeDateOrContractMonth': expiry, 'strike': float(strike), 'right': right}
    return {}


def _option_contract_words(contract) -> Optional[str]:
    """``F 2026-12-31 12.5 C`` for an option contract as IB reports it, ``MES 2027-03-19``
    for a future, else None."""
    kind = str(getattr(contract, 'secType', '') or '').upper()
    if kind not in (*_CHAIN_SEC_TYPES, 'FUT'):
        return None
    expiry = _dashed(getattr(contract, 'lastTradeDateOrContractMonth', ''))
    if kind == 'FUT':
        return f'{getattr(contract, "symbol", "")} {expiry}' if expiry else None
    strike = num_or_none(getattr(contract, 'strike', None))
    strike_text = f'{strike:g}' if strike and math.isfinite(strike) and strike > 0 else '?'
    right = str(getattr(contract, 'right', '') or '').strip().upper()[:1] or '?'
    return f'{getattr(contract, "symbol", "")} {expiry or "?"} {strike_text} {right}'


def label_session_currency(summary: dict, base_currency: str,
                           pnl_currencies: Optional[List[str]]) -> dict:
    """State the currency of a ``session_summary`` dict, in place.

    The sizer's amounts are account-base-currency amounts: its limits are
    compared against NetLiquidation and a proposal's ``amount`` is converted
    from the instrument currency to base before shares are computed. The keys
    were named ``*_usd`` when the account was assumed to be USD and consumers
    read them, so they keep their names; the currency is stated next to them
    (``base_currency``, ``currency`` in each block with amounts, and
    ``currency_note``). None means it was not read — never a guessed 'USD'.

    ``portfolio.daily_pnl`` is a base-currency figure only when every
    position's daily PnL could be converted; otherwise it is their sum as IB
    reports them, each in its instrument's currency. It gets its own label:
    ``daily_pnl_currency`` is the single currency, 'MIXED' when positions span
    several (``daily_pnl_currencies`` lists them), None when there is nothing
    to sum or the portfolio was not read.
    """
    base = base_currency or None
    summary['base_currency'] = base
    for section in ('config', 'portfolio', 'capacity'):
        if isinstance(summary.get(section), dict):
            summary[section]['currency'] = base
    for size in (summary.get('recommended_sizes') or {}).values():
        if isinstance(size, dict):
            size['currency'] = base

    portfolio = summary.get('portfolio')
    if isinstance(portfolio, dict):
        currencies = list(pnl_currencies or [])
        portfolio['daily_pnl_currencies'] = currencies
        portfolio['daily_pnl_currency'] = (
            None if not currencies else currencies[0] if len(currencies) == 1 else 'MIXED')

    unit = (f'the account base currency ({base})' if base else
            'the account base currency, which was not read (trader_service unavailable '
            'or no NetLiquidation currency) and is not necessarily USD')
    summary['currency_note'] = (
        f"Amounts are in {unit}, including every key with the historical '_usd' suffix "
        '(config limits, capacity.remaining_usd, recommended_sizes.*.amount_usd).')
    if pnl_currencies and pnl_currencies != [base]:
        summary['currency_note'] += (
            " portfolio.daily_pnl is the exception: it adds each position's daily PnL in that "
            "instrument's currency without conversion (see portfolio.daily_pnl_currency).")
    return summary


# How long a caller of ``pending_proposal_details`` may go on using what a pinned
# conId was found to be. Any change of the proposal's row ends it at once.
REVIEW_CHECK_TTL_S = 60.0


def check_was_not_made(con_id_check: Any) -> bool:
    """A proposal's ``con_id_check`` that holds no answer at all: the catalogue,
    or IB for an option, did not reply (``'not checked: conId N is in no local
    universe'`` IS an answer)."""
    said = str(con_id_check or '')
    return said.startswith('not checked') and 'could not be asked' in said


_PLACEHOLDER_AUTHORS = {'na', 'n/a', 'n.a.', 'none', 'null', 'unknown', 'nan', '-'}


def _clean_author(author: Any) -> str:
    """News feeds send 'Na'/'Unknown' for a missing byline; report that as ''."""
    s = str(author or '').strip()
    return '' if s.lower() in _PLACEHOLDER_AUTHORS else s


def price_magnifier(definition: Any) -> int:
    """How many units of an instrument's quote make one of its currency: 1, or 100
    for shares IB quotes, trades and fills in pence, cents and agorot (measured on
    paper 2026-12-23: VOD quoted and filled at 126.45, held at 1.2644 GBP) and for
    futures on grain, livestock and softs. 1 when nothing usable is stated, and for
    an instrument that is never quoted that way, whatever its row says.
    """
    if not may_be_magnified(getattr(definition, 'secType', ''), getattr(definition, 'currency', '')):
        return 1
    return usable_magnifier(getattr(definition, 'priceMagnifier', None)) or 1


def with_a_word_on_the_book(q: dict) -> dict:
    """A quote with ``quote_note`` where its bid or its ask is more than a tenth from the last trade.

    Without a subscription for Toronto IB sends the quotes of one small venue there and calls them live: SHOP had a bid of
    167.88 and no ask on 2026-12-30 while it traded at 255.94, and RY 7,371 shares of volume. A market order meets such a
    price, and a size or a value is taken from it."""
    last = num_or_none(q.get('last'))
    if last is None or not last > 0:
        return q
    away = [f'the {side} of {figure_in_full(q[side])} is {abs(price / last - 1):.0%} {"below" if price < last else "above"} the last trade'
            for side, price in ((side, num_or_none(q.get(side))) for side in ('bid', 'ask')) if price is not None and price > 0 and round(abs(price / last - 1), 6) > .1]
    return q if not away else {**q, 'quote_note': ' and '.join(away) + ': a thin book, or the quote of one small venue only (IB sends no more where '
                                                 'this account has no subscription for the market). An order at the market can fill there: state a limit'}


def normalize_ib_quote(q: dict) -> dict:
    """Common snapshot schema for IB quotes (see MMR.snapshot).

    IB reports "no data" as -1 (and 0) prices with 0 sizes — e.g. a closed
    ASX name came back bid=-1/ask=-1 (2026-11-05). Those become NaN (null in
    JSON). ``close`` is IB's previous-session close; it is also exposed as
    ``previous_close`` with derived ``change``/``change_pct`` so IB and
    twelvedata snapshots share field meanings.
    """
    import math as _m

    def _num(v):
        try:
            f = float(v)
        except (TypeError, ValueError):
            return float('nan')
        return f if _m.isfinite(f) else float('nan')

    for price_key, size_key in (('bid', 'bidSize'), ('ask', 'askSize'), ('last', 'lastSize'),
                                ('open', None), ('high', None), ('low', None), ('close', None)):
        if price_key not in q:
            continue
        p = _num(q.get(price_key))
        if not (p > 0):
            q[price_key] = float('nan')
            if size_key and size_key in q:
                q[size_key] = float('nan')
        else:
            q[price_key] = p
    if 'volume' in q:
        v = _num(q.get('volume'))
        # An open and no high: it has traded today, and the volume of 0 beside them is IB's word for one that it
        # does not have now. KO and a share up 96% read 0 on the evening of 2026-12-24.
        cleared = v == 0 and _num(q.get('open')) > 0 and 'high' in q and _m.isnan(_num(q['high'])) and _m.isnan(_num(q.get('low')))
        q['volume'] = v if v >= 0 and not cleared else float('nan')
    prev = q.get('close', float('nan'))
    last = q.get('last', float('nan'))
    q['previous_close'] = prev
    if isinstance(prev, float) and isinstance(last, float) and prev > 0 and last > 0:
        q['change'] = round(last - prev, 6)
        q['change_pct'] = round((last - prev) / prev * 100.0, 5)
    else:
        q.setdefault('change', float('nan'))
        q.setdefault('change_pct', float('nan'))
    q['source'] = 'ib'
    return q


def _utc_now() -> dt.datetime:
    """The wall clock, as one seam (session-dependent reads are tested against
    fixed instants)."""
    return dt.datetime.now(dt.timezone.utc)


_VENUE_CLOSED_NOTE = 'venue session closed: quote not requested'

# What a proposal for an option, a future or a currency pair says when it
# states no size and its own quote gave none (the owner, 2026-12-15): it is
# stored unsized and nothing is sent for it. `propose` cannot tell an opening
# from an exit whose position it could not read, so the sentence names both.
UNSIZED_NON_STOCK_ADVICE = (
    "no size was found for this proposal on the instrument's own quote, and nothing is sent for it. "
    'State a quantity or an amount; to exit a holding, state a quantity or use `mmr close`.')


def _stock_venue_closed(contract: Any, now: dt.datetime) -> bool:
    """True only when ``contract`` is a stock whose venue is KNOWN to be
    outside its trading session at ``now`` (extended hours are in session).

    For deciding whether a live quote is worth asking for: outside the session
    IB sends no bid/ask, and the snapshot path waits out its partial-wait for
    them. Anything this cannot establish is False — "ask as before":

    * not a stock. Options and futures keep hours the stock calendar does not
      describe (index options trade overnight), FX and crypto never close;
    * a listing venue (``primaryExchange``) with no calendar, even when the
      route is SMART — SMART must not stand in for a venue that is named;
    * no listing venue and a route with no calendar;
    * no listing venue and route SMART for a non-USD contract. SMART is a
      routing destination; ``market_session`` reads it as the US session,
      which is believed only for USD. An order loaded from IB after a restart
      carries exactly this shape (the openOrder message has no
      primaryExchange), so without the currency test an ASX order would be
      judged on New York's clock. Residual: a USD-denominated line listed
      outside the US, routed SMART and loaded that way, is judged on the US
      session;
    * a calendar that cannot be read (``in_session`` fails open) or any error.
    """
    try:
        if str(getattr(contract, 'secType', '') or '').strip().upper() != 'STK':
            return False
        from trader.data import market_session
        primary = str(getattr(contract, 'primaryExchange', '') or '').strip().upper()
        route = str(getattr(contract, 'exchange', '') or '').strip().upper()
        if primary:
            venue = primary
        elif route == 'SMART':
            if str(getattr(contract, 'currency', '') or '').strip().upper() != 'USD':
                return False
            venue = route
        else:
            venue = route
        calendar = market_session.calendar_name_for(venue)
        if calendar is None:
            return False
        if market_session.in_session(now, venue, '', 'STK'):
            return False
        # US stocks also trade 21:00-03:55 New York since 23x5, and quote then
        # (`orders` showed no quote for a working order at 21:16 while
        # `snapshot` had one). Closed only when that session is known to be
        # shut too.
        return market_session.in_overnight_session(now, calendar) is False
    except Exception as ex:
        logger.debug('venue session unknown for %s: %s', getattr(contract, 'symbol', '?'), ex)
        return False


def account_trading_mode(account: Any) -> Optional[str]:
    """``'paper'`` or ``'live'`` for an IB account id; None for anything else.

    The rule is the one a trader_service pins itself with:
    ``Trader._assert_account_pinned`` refuses to start a paper-mode service on
    an account that does not start with "D" (DU... / DF...) and a live-mode
    service on one that does. So the account a RUNNING service reports says
    which mode that service is in - whatever this process's own configuration
    says (tests/test_repl_mode_prompt.py holds the two rules together).
    """
    if not isinstance(account, str) or not account:
        return None
    return 'paper' if account.startswith('D') else 'live'


def _server_notes(result) -> list:
    """The ``notes`` a reply carries, as a list of the lines that are text;
    empty when it carries none (or something that is no list)."""
    notes = getattr(result, 'notes', None)
    if not isinstance(notes, (list, tuple)):
        return []
    return [note for note in notes if isinstance(note, str)]


def _cut_of(result) -> list:
    """What a placement's reply says about an exit that was SENT SMALLER
    than it was asked for (BUG-206): the server's ``cut`` field, a list of
    records - ``quantity`` (asked), ``quantity_sent``, ``line`` (the
    sentence, naming the orders that hold the rest), ``held_by``.

    A REPORT: it never decides what a caller answers. Anything that is
    not a list of records reads as naming nothing, and nothing here
    raises."""
    cuts = getattr(result, 'cut', None)
    if not isinstance(cuts, (list, tuple)):
        return []
    return [cut for cut in cuts if isinstance(cut, dict)]


def names_instrument(typed: Any, symbol: Any, local_symbol: Any, sec_type: Any, currency: Any) -> bool:
    """Does the text a caller ``typed`` name the instrument whose own symbol
    is ``symbol`` (and whose ``localSymbol`` is ``local_symbol``)?

    The typed text, stripped and compared without regard to case, equals the
    instrument's symbol or its local symbol; for a currency pair (``CASH``)
    also ``<symbol><currency>``, ``<symbol>.<currency>`` and
    ``<symbol>/<currency>`` - IB names the pair EUR.USD by its base, EUR.
    Nothing fuzzier: no prefix, no cut, no punctuation dropped, and a pair
    spelling names no stock.
    """
    text = str(typed or '').strip().upper()
    own = str(symbol or '').strip().upper()
    local = str(local_symbol or '').strip().upper()
    if not text:
        return False
    if (own and text == own) or (local and text == local):
        return True
    quote = str(currency or '').strip().upper()
    if str(sec_type or '').strip().upper() == 'CASH' and own and quote:
        return text in (f'{own}{quote}', f'{own}.{quote}', f'{own}/{quote}')
    return False


class MMR:
    """Synchronous Python SDK for the MMR trader_service.

    Parameters
    ----------
    config_file : str
        Path to trader.yaml.  Defaults to ``~/.config/mmr/trader.yaml``.
    rpc_address : str, optional
        Override ZMQ RPC server address (e.g. ``tcp://127.0.0.1``).
    rpc_port : int, optional
        Override ZMQ RPC server port (e.g. ``42001``).
    pubsub_address : str, optional
        Override ZMQ PubSub server address.
    pubsub_port : int, optional
        Override ZMQ PubSub server port.
    timeout : int
        RPC timeout in seconds.
    """

    def __init__(
        self,
        config_file: str = '',
        rpc_address: Optional[str] = None,
        rpc_port: Optional[int] = None,
        pubsub_address: Optional[str] = None,
        pubsub_port: Optional[int] = None,
        timeout: int = 30,
    ):
        from trader.container import Container

        self._container = Container(config_file) if config_file else Container.instance()
        cfg = self._container.config()

        self._rpc_address = rpc_address or cfg['zmq_rpc_server_address']
        self._rpc_port = rpc_port or cfg['zmq_rpc_server_port']
        self._pubsub_address = pubsub_address or cfg['zmq_pubsub_server_address']
        self._pubsub_port = pubsub_port or cfg['zmq_pubsub_server_port']
        self._data_rpc_address = cfg.get('zmq_data_rpc_server_address', 'tcp://127.0.0.1')
        self._data_rpc_port = cfg.get('zmq_data_rpc_server_port', 42003)
        self._timeout = timeout

        self._client: Optional[RPCClient[TraderServiceApi]] = None
        self._data_client: Optional[RPCClient[DataServiceApi]] = None
        self._massive_rest_client = None
        self._twelvedata_rest_client = None
        self._subscriptions: List[Subscription] = []

        # position_map: row_number -> symbol string (set by portfolio/positions)
        self._position_map: Dict[int, str] = {}
        # contract_map: symbol -> Contract object (set by portfolio, used by close_position)
        self._contract_map: Dict[str, Contract] = {}
        # The same cache keyed by conId — the only key that names ONE listing.
        # The symbol-keyed map above is last-writer-wins when two positions
        # share a ticker (a stock and its ADR, an ASX name and an unrelated US
        # one), and an exit must not be built from it in that case.
        self._contract_by_conid: Dict[int, Contract] = {}
        self._ambiguous_symbols: set = set()

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    def connect(self, probe: bool = False) -> 'MMR':
        """Connect to trader_service.  Returns *self* for chaining.

        ``probe=True`` (the one-shot CLI) verifies a live peer within
        ``MMR_CONNECT_PROBE_S`` (default 2s) and raises ConnectionError if
        there is none. Long-lived callers (auto-executor, dashboard) keep the
        lazy default so an RPC issued during a brief service restart can still
        complete once the server is back.
        """
        self._client = RPCClient(
            zmq_server_address=self._rpc_address,
            zmq_server_port=self._rpc_port,
            timeout=self._timeout,
        )
        asyncio.run(self._client.connect())
        # ZMQ connects lazily, so the line above "succeeds" with no server.
        # Probe for a live peer so a down stack fails in ~2s with a clear
        # reason, instead of every RPC waiting out its full timeout.
        wait_ready = getattr(self._client, 'wait_ready', None)
        if probe and callable(wait_ready) and not wait_ready(float(os.environ.get('MMR_CONNECT_PROBE_S', '2.0'))):
            addr = f'{self._rpc_address}:{self._rpc_port}'
            self._client.close()
            self._client = None
            self._connect_error = (
                f'trader_service is not reachable at {addr} (no response within the connect probe). '
                f'Is the stack up? Check `docker ps`, then `./docker.sh -u` and `mmr verify`.')
            raise ConnectionError(self._connect_error)
        self._connect_error = None
        return self

    def _connect_data_service(self) -> None:
        """Connect to data_service RPC. Called lazily on first data request."""
        if self._data_client is None:
            self._data_client = RPCClient(
                zmq_server_address=self._data_rpc_address,
                zmq_server_port=self._data_rpc_port,
                timeout=120,
            )
            asyncio.run(self._data_client.connect())

    @property
    def _data_rpc(self) -> RPCClient[DataServiceApi]:
        self._connect_data_service()
        if self._data_client is None or not self._data_client.is_setup:
            raise ConnectionError("Not connected to data_service.")
        return self._data_client

    def close(self) -> None:
        """Disconnect and clean up resources."""
        for sub in self._subscriptions:
            sub.stop()
        self._subscriptions.clear()
        if self._client:
            self._client.close()
            self._client = None
        if self._data_client:
            self._data_client.close()
            self._data_client = None

    def __enter__(self) -> 'MMR':
        return self.connect()

    def __exit__(self, *exc) -> None:
        self.close()

    @property
    def _rpc(self) -> RPCClient[TraderServiceApi]:
        if self._client is None or not self._client.is_setup:
            raise ConnectionError(getattr(self, '_connect_error', None)
                                  or "Not connected. Call .connect() first.")
        return self._client

    # ------------------------------------------------------------------
    # Symbol resolution (internal helper)
    # ------------------------------------------------------------------

    def resolve(
        self,
        symbol: Union[str, int],
        sec_type: str = 'STK',
        exchange: str = '',
        universe: str = '',
        currency: str = '',
    ) -> List[SecurityDefinition]:
        """Resolve a symbol string or conId to SecurityDefinition(s) via trader_service.

        Lookup order:
          1. Local universe DB (``Trader.resolve_symbol``). If the caller passed
             ``exchange``/``universe``, they filter the DB query.
          2. For integer conIds: return empty if step 1 missed — no IB fallback,
             conIds must be exact.
          3. For string symbols: IB discovery via ``resolve_contract``. We ship
             a Contract populated with whatever hints the caller gave (empty
             exchange/currency included) and let IB's ``reqContractDetails``
             return every matching listing. Previous behaviour defaulted empty
             hints to ``exchange='SMART', currency='USD'`` — that silently
             picked wrong ADRs for ASX/SEHK/TSE primary listings, which is the
             "close enough lookup" CLAUDE.md explicitly forbids.

        Returns every surviving candidate after collapsing venue duplicates
        (same conId, same currency — IB reports each stock on every venue it
        trades, e.g. AAPL on NASDAQ/BATS/ARCA/ISLAND, which all share one
        conId). Cross-exchange dual-listings (BHP on ASX vs NYSE) have
        *different* conIds so they survive and come back as real ambiguity
        the caller has to resolve.

        A digits-only STRING is a ticker (Tokyo and Hong Kong tickers are
        numbers) and an ``int`` is a conId; a programmatic caller states which
        by the type it passes. Human input cannot: see ``numeric_symbol_guard``.
        """
        self._refuse_numeric_symbol_that_is_a_conid(symbol, exchange, universe)
        result = consume(
            self._rpc.rpc(return_type=list[SecurityDefinition]).resolve_symbol(
                symbol, exchange, universe, sec_type
            )
        )
        if result:
            return result

        # No IB fallback for integer conIds — must be exact.
        if type(symbol) is int:
            return []

        # An option is not named by its underlying. Asked for `F` as an OPT,
        # IB answers with every contract of the chain: on the paper gateway
        # (2026-12-21) the request ran into the 30 s RPC timeout, held
        # trader_service's event loop for 1.0 to 1.3 s each time, and `propose`
        # then stored a proposal it had not resolved. A person who types that
        # is refused at once, with what does name a contract
        # (``chain_lookup_guard``, switched on by the CLI dispatcher like
        # ``numeric_symbol_guard``). A programmatic caller is not: discovery of
        # an option by its symbol is how a caller that then narrows the answer
        # itself asks, and the catalogue's multiplier check runs on that
        # answer. A contract that is in a local universe was answered above; a
        # conId is exact and never comes here.
        if (getattr(self, 'chain_lookup_guard', False)
                and str(sec_type or '').strip().upper() in _CHAIN_SEC_TYPES):
            raise ValueError(
                f'{symbol!r} as {str(sec_type).strip().upper()} names a whole chain, not a contract: '
                f'an option is named by its expiration, strike and right, or by its conId. '
                f'`mmr options expirations {symbol}` lists the expirations and '
                f'`mmr propose {symbol} BUY --expiration YYYY-MM-DD --strike STRIKE --right C '
                f'--quantity CONTRACTS --limit PRICE` proposes one contract (SELL and P for the other two)')
        if (getattr(self, 'chain_lookup_guard', False)
                and str(sec_type or '').strip().upper() in ('WAR', 'IOPT')):
            # AAPL as WAR: 10,483 rows, the 30 s timeout, and the loop held (2026-12-23).
            raise ValueError(f'{symbol!r} as {str(sec_type).strip().upper()} names every warrant on it, thousands '
                             f'for a large stock: a warrant is named by its conId')

        if sec_type == 'CASH':
            # Forex is always IDEALPRO; parse EURUSD-style into base + quote.
            pair = str(symbol).replace('/', '').replace('C:', '').upper()
            base = pair[:3] if len(pair) == 6 else pair
            quote_ccy = pair[3:] if len(pair) == 6 else 'USD'
            contract = Contract(symbol=base, secType='CASH', exchange='IDEALPRO', currency=quote_ccy)
        else:
            # Ship whatever hints the caller gave — empty strings included.
            # reqContractDetails interprets an unset exchange as "any" and
            # returns the full candidate list.
            contract = Contract(
                symbol=str(symbol),
                exchange=exchange,
                secType=sec_type or 'STK',
                currency=currency,
            )

        candidates = consume(
            self._rpc.rpc(return_type=list[SecurityDefinition]).resolve_contract(contract)
        )
        return self._dedupe_venue_duplicates(candidates)

    #: Set by an interface whose symbols are untyped text (the CLI). There a
    #: digits-only symbol cannot say whether it is a ticker or a conId, so
    #: ``resolve()`` refuses one that is ALSO a locally known conId. Off for
    #: programmatic callers, who state the reading by passing ``str`` or ``int``.
    numeric_symbol_guard: bool = False
    # Human input only (the CLI dispatcher sets it): refuse a lookup of an
    # option by its underlying's symbol alone, which asks IB for the chain.
    chain_lookup_guard: bool = False

    def _refuse_numeric_symbol_that_is_a_conid(self, symbol, exchange: str, universe: str) -> None:
        """Refuse a digits-only ticker that is also a locally known conId.

        Every CLI symbol arrives as a string, so `mmr resolve 4391` asked for
        the TICKER 4391 and answered with Logizard on the Tokyo exchange, and
        `mmr propose 4391 BUY` pinned that listing — while 4391 is AMD's conId,
        which is what someone pasting a number from `portfolio` means. Neither
        reading is safe to pick: the conId rule ("an integer conId must never
        become a ticker lookup") covers ints handed to ``resolve_symbol``, and
        this is its counterpart for text. An explicit exchange (or universe)
        states the ticker reading and is honoured.
        """
        if not getattr(self, 'numeric_symbol_guard', False):
            return
        if type(symbol) is not str or exchange or universe:
            return
        text = symbol.strip()
        if not text.isdigit() or int(text) <= 0:
            return
        known = consume(
            self._rpc.rpc(return_type=list[SecurityDefinition]).resolve_symbol(int(text), '', '', ''))
        named = [definition for definition in (known or [])
                 if getattr(definition, 'conId', None) == int(text)]
        if not named:
            return
        instrument = named[0]
        venue = getattr(instrument, 'primaryExchange', '') or getattr(instrument, 'exchange', '')
        raise ValueError(
            f'{text!r} is ambiguous: it is the conId of {instrument.symbol} ({venue}) and could also be '
            f'a ticker. A digits-only symbol is read as a TICKER; nothing was resolved. For '
            f'{instrument.symbol} use its symbol; for the ticker {text} name its venue with --exchange '
            f'(e.g. --exchange TSEJ).')

    def discover_listings(
        self,
        symbol: str,
        sec_type: str = 'STK',
        exchange: str = '',
        currency: str = '',
    ) -> List[SecurityDefinition]:
        """Every listing IB knows for ``symbol`` under the given hints — the
        discovery half of ``resolve()`` WITHOUT the local-universe shortcut.

        ``resolve()`` returns a local match as soon as one exists, which is
        right for trading a name you already track and wrong for asking "which
        listings are there": a foreign listing sitting in some universe hides
        the US one. One row per listing (venue copies collapsed).
        """
        candidates = consume(
            self._rpc.rpc(return_type=list[SecurityDefinition]).resolve_contract(
                Contract(symbol=str(symbol), exchange=exchange,
                         secType=sec_type or 'STK', currency=currency)))
        return self._dedupe_venue_duplicates(candidates or [])

    @staticmethod
    def _dedupe_venue_duplicates(
        candidates: List[SecurityDefinition],
    ) -> List[SecurityDefinition]:
        """Collapse venue duplicates while preserving dual-listings.

        IB's ``reqContractDetails`` returns one row per exchange the
        instrument trades on — so a US stock comes back as NASDAQ + BATS +
        ARCA + ISLAND + …, all with the same ``conId``. We want one row
        per *listing*, not per venue. Keying on ``(conId, secType, currency)`` does
        the right thing: venue duplicates share a conId so they collapse;
        the ADR on a different currency has a different conId anyway so it
        survives as real ambiguity.

        Preference within a duplicate group: keep the row whose
        ``exchange`` matches its own ``primaryExchange`` (i.e. the "home"
        listing rather than a venue-routed copy). Falls back to first-seen
        order when no row has that match (rare). A future states no primary
        exchange: its home is the first venue of its ``validExchanges``. IB
        lists ES on CME and on QBALGO, its route for algorithms, in either
        order (2026-12-23).
        """
        def at_home(row) -> bool:
            if row.secType in ('FUT', 'CONTFUT') and not row.primaryExchange:
                return row.exchange == str(getattr(row, 'validExchanges', '') or '').split(',')[0].strip()
            return row.exchange == row.primaryExchange

        if not candidates:
            return candidates
        SecurityDefinition.validate_multiplier_consistency(candidates)
        by_key: Dict[tuple, SecurityDefinition] = {}
        for c in candidates:
            key = (c.conId, c.secType, c.currency)
            existing = by_key.get(key)
            if existing is None:
                by_key[key] = c
                continue
            if at_home(c) and not at_home(existing):
                by_key[key] = c
        return list(by_key.values())

    @staticmethod
    def _how_the_first_is_named(matching: list) -> str:
        """The options that name the first candidate and no other; '' where there are none (two lines of one venue, a pair, the months of
        a future). An LLM that was told "or by its conId" asked for `glance 107113386`, which is a ticker, eight times in ten minutes."""
        def options(definition) -> tuple:
            return tuple(str(getattr(definition, name, '') or '').strip().upper() for name in ('primaryExchange', 'currency'))
        first = options(matching[0])
        if not all(first) or first[0] == 'SMART' or str(getattr(matching[0], 'secType', '')).upper() != 'STK' or [options(each) for each in matching].count(first) != 1:
            return ''
        return f'. `--exchange {first[0]} --currency {first[1]}` names the first of them'

    @staticmethod
    def _listing_text(definition) -> str:
        """One candidate of an ambiguity refusal: ``SYMBOL on VENUE in CCY (SECTYPE) [conId N]``.

        The venue is the LISTING venue where the row names one, else its route
        (a holding is stored routed SMART; 'on SMART' tells no two listings
        apart). A field the row does not state reads '?'. Only words: a row
        that got as far as being a candidate is described whatever it lacks.
        """
        def stated(*names: str) -> str:
            for name in names:
                value = str(getattr(definition, name, '') or '').strip()
                if value:
                    return value
            return '?'
        name = stated('symbol')
        if stated('secType').upper() == 'FUT' and stated('contractMonth', 'lastTradeDateOrContractMonth') != '?':
            # Five MES were five identical lines, and nothing said which was which.
            # DAX has three with one last trade date, for 25, 5 and 1 euro a point.
            name = (f"{name} {_dashed(stated('contractMonth'))} (last trade {_dashed(stated('lastTradeDateOrContractMonth'))}, "
                    f"multiplier {stated('multiplier')})")
        return (f"{name} on {stated('primaryExchange', 'exchange')} in {stated('currency')} "
                f"({stated('secType')}) [conId {definition.conId}]")

    def future_contract(self, symbol: str, expiration: str, exchange: str = '',
                        currency: str = '', multiplier: str = '') -> SecurityDefinition:
        """The ONE future of ``symbol`` with this expiration, or ValueError.

        ``2027-03`` is the contract month, as the exchange names it; ``2027-03-19``
        the last trade date. They are not the same thing: February crude stops
        trading in January. Asked of IB, never of a universe: a month nobody
        stored is not another month.
        """
        text = str(expiration or '').strip()
        digits = text.replace('-', '')
        if not digits.isdigit() or len(digits) not in (6, 8) or text not in (digits, _dashed(digits)):
            raise ValueError(f'a future is named by its month, YYYY-MM, or its last trade date, YYYY-MM-DD; got {expiration!r}')
        field = 'contractMonth' if len(digits) == 6 else 'lastTradeDateOrContractMonth'
        found = self._dedupe_venue_duplicates(consume(
            self._rpc.rpc(return_type=list[SecurityDefinition]).resolve_contract(
                Contract(symbol=str(symbol).upper(), secType='FUT', exchange=exchange, currency=currency))) or [])
        futures = [row for row in found if str(row.secType).upper() == 'FUT' and type(row.conId) is int and row.conId > 0]
        matching = [row for row in futures if str(getattr(row, field, '') or '') == digits
                    and (not multiplier or str(row.multiplier or '') == str(multiplier))]
        if len(matching) == 1:
            return matching[0]
        rows = matching or futures
        listed = '; '.join(self._listing_text(row) for row in rows[:12]) + (f'; and {len(rows) - 12} more' if len(rows) > 12 else '')
        if matching:
            raise ValueError(f'{symbol} {text} names {len(matching)} futures: {listed}. '
                             'Add the last trade date, --multiplier or --exchange')
        raise ValueError(f'IB lists no future {symbol} {text}{f" with multiplier {multiplier}" if multiplier else ""}' + (f'. It lists: {listed}' if rows else ' and none of that name at all'))

    def _resolve_contract(self, symbol: Union[str, int], sec_type: str = 'STK',
                          exchange: str = '', currency: str = '') -> Contract:
        """Resolve *symbol* to a single Contract, raising on ambiguity.

        Exchange/currency hints are requirements. Multiple distinct conIds
        require explicit disambiguation; venue copies of one conId collapse.
        """
        definitions = self.resolve(symbol, sec_type=sec_type, exchange=exchange, currency=currency)
        if not definitions and type(symbol) is int and symbol > 0:
            # An integer conId that is not in a local universe. resolve() stops
            # there by design (an int must never become a ticker lookup), but
            # `propose` pins conIds it found by IB discovery — so approving a
            # proposal for any symbol outside the universes failed with "Could
            # not resolve symbol: <conId>", and re-proposing failed the same
            # way. Asking IB for that EXACT conId is not a fuzzy lookup: the
            # `matches` filter below still requires conId equality, so anything
            # else IB might return is discarded.
            definitions = consume(
                self._rpc.rpc(return_type=list[SecurityDefinition]).resolve_contract(
                    Contract(conId=int(symbol))))
        if not definitions:
            whole = (f'. A currency pair is named whole: {str(symbol).upper()}{currency.upper()}'
                     if str(sec_type).upper() == 'CASH' and currency and len(str(symbol)) == 3
                     else f'. {pair_in_words(symbol)}' if str(sec_type or 'STK').upper() == 'STK' and pair_in_words(symbol)
                     else f' ({market_in_words(symbol, exchange)})' if market_in_words(symbol, exchange)
                     else '. A number is read as a ticker and not as a conId: name the symbol, with --exchange and --currency where it has several listings'
                     if isinstance(symbol, str) and symbol.isdigit() and len(symbol) > 5 and not exchange else '')          # no ticker has six digits
            raise ValueError(f"Could not resolve symbol: {symbol}{whole}")

        def matches(definition):
            con_id = getattr(definition, 'conId', None)
            if type(con_id) is not int or con_id <= 0:
                return False
            if isinstance(symbol, int) and con_id != symbol:
                return False
            if sec_type and str(getattr(definition, 'secType', '')).upper() != sec_type.upper():
                return False
            venues = {str(getattr(definition, name, '') or '').upper()
                      for name in ('exchange', 'primaryExchange')}
            return ((not exchange or exchange.upper() in venues)
                    and (not currency or str(getattr(definition, 'currency', '')).upper() == currency.upper()))

        matching = [definition for definition in definitions if matches(definition)]
        if not matching and isinstance(symbol, str) and (exchange or currency):
            direct = consume(self._rpc.rpc(return_type=list[SecurityDefinition]).resolve_contract(
                Contract(symbol=symbol, exchange=exchange, secType=sec_type, currency=currency)))
            matching = [definition for definition in (direct or []) if matches(definition)]
        matching = self._dedupe_venue_duplicates(matching)
        if not matching:
            raise ValueError(f'No exact contract for {symbol!r} with sec_type={sec_type!r}, '
                             f'exchange={exchange!r}, currency={currency!r}')
        if len(matching) != 1:
            # Each candidate is described BEFORE the word 'conIds', and the
            # command after the list names no ticker: every number after that
            # word is read as a candidate conId (the spec does, and so may any
            # reader of the old text), and tickers and venues contain digits
            # ('4391' is a Tokyo ticker, 'IBIS2' a venue). The sentence from
            # 'Ambiguous contract' to the end of the list is as it always was.
            raise ValueError(f'{symbol!r} is more than one listing - '
                             + '; '.join(self._listing_text(definition) for definition in matching)
                             + self._how_the_first_is_named(matching)
                             + f'. Ambiguous contract {symbol!r}: conIds '
                             f'{[definition.conId for definition in matching]}; '
                             'name one listing with --exchange / --currency, or by its conId '
                             '(for a position: `mmr close --conid N`)'
                             + ('; a future is named by its month: --expiration YYYY-MM'
                                if str(sec_type).upper() == 'FUT' else ''))
        sec = matching[0]
        self.last_resolved = sec    # for what the screen says of it; no order reads it

        # SMART is a capability of this exact listing, not a universal venue.
        # Some Hong Kong listings accept only SEHK and reject SMART outright.
        sec_exchange = sec.exchange or ''
        sec_primary = getattr(sec, 'primaryExchange', '') or ''
        valid_exchanges = {venue.strip().upper()
                           for venue in str(getattr(sec, 'validExchanges', '') or '').split(',')}
        us_smart = {'SMART', 'NYSE', 'NASDAQ', 'AMEX', 'ARCA', 'BATS', 'IEX', 'ISLAND'}
        if (getattr(sec, 'secType', '') or sec_type or '').upper() == 'CASH':
            # Forex is ALWAYS direct-routed on IDEALPRO — SMART cannot route
            # CASH at all. The stock rule below rewrote it to exchange=SMART/
            # primaryExchange=IDEALPRO, and IB answered error 200 ("No
            # security definition") and cancelled the order — observed live
            # 2026-07-27 on approve of an EUR.USD proposal, while the direct
            # `buy EUR --sectype CASH` path (which builds Forex on IDEALPRO
            # explicitly) worked. One rule, stated in CLAUDE.md all along:
            # forex pairs are constructed on IDEALPRO by the caller.
            order_exchange = 'IDEALPRO'
            primary_exchange = ''
        elif sec_exchange.upper() in us_smart:
            order_exchange = sec_exchange
            primary_exchange = sec_primary
        elif 'SMART' in valid_exchanges:
            order_exchange = 'SMART'
            primary_exchange = sec_primary or sec_exchange
        else:
            order_exchange = sec_exchange or sec_primary
            primary_exchange = sec_primary

        resolved = Contract(
            conId=sec.conId,
            symbol=sec.symbol,
            secType=sec.secType,
            exchange=order_exchange,
            primaryExchange=primary_exchange,
            currency=sec.currency,
            # Propagate the contract multiplier (OPT/FUT: e.g. '100') so notional
            # sizing in approve() and the executioner divide by price × multiplier
            # rather than the bare premium. Stocks/forex report '' → default.
            multiplier=str(getattr(sec, 'multiplier', '') or ''),
        )
        # An option carries the terms IB states for this conId, so that the
        # order's own contract says WHICH option it is (the order listing read
        # `F ? ? ?` for an order placed by conId alone, 2026-12-22). They are
        # IB's definition of the pinned conId, never a caller's text; other
        # instruments are built as they always were.
        for name, value in _terms_of(lambda name, default='': getattr(sec, name, default)).items():
            setattr(resolved, name, value)
        return resolved

    def _price_magnifier_of(self, contract) -> int:
        """``price_magnifier`` of the listing with this contract's conId, from the
        catalogue or else from IB, asked once; 1 when neither can say it (a size is
        then too small and a value too high, never the reverse)."""
        con_id = getattr(contract, 'conId', 0)
        if type(con_id) is not int or con_id <= 0 or not may_be_magnified(
                getattr(contract, 'secType', ''), getattr(contract, 'currency', '')):
            return 1
        known = self.__dict__.setdefault('_price_magnifiers', {})
        if con_id not in known:
            try:
                rows = [row for row in self.resolve(con_id, sec_type='') if row.conId == con_id]
                if not any(usable_magnifier(getattr(row, 'priceMagnifier', None)) for row in rows):
                    rows = [row for row in consume(self._rpc.rpc(
                        return_type=list[SecurityDefinition]).resolve_contract(Contract(conId=con_id)))
                        if row.conId == con_id]
                if not usable_magnifier(getattr(rows[0], 'priceMagnifier', None)):
                    raise ValueError('IB states no unit for it')
                known[con_id] = price_magnifier(rows[0])
                self.__dict__.setdefault('_price_units_unknown', set()).discard(con_id)
            except Exception as ex:
                self.__dict__.setdefault('_price_units_unknown', set()).add(con_id)
                logger.warning('the unit in which conId %s is quoted could not be read (%s: %s); its price is '
                               'read as whole currency', con_id, type(ex).__name__, ex)
                return 1
        return known[con_id]

    # ------------------------------------------------------------------
    # Portfolio & Positions
    # ------------------------------------------------------------------

    @staticmethod
    def _to_contract(contract) -> Contract:
        """Build a Contract from a Contract object or dict (msgpack-deserialized)."""
        us = {'SMART', 'NYSE', 'NASDAQ', 'AMEX', 'ARCA', 'BATS', 'IEX', 'ISLAND'}
        if isinstance(contract, dict):
            exchange = contract.get('exchange', '') or ''
            primary = contract.get('primaryExchange', '') or ''
            valid = {venue.strip().upper() for venue in str(contract.get('validExchanges', '')).split(',')}
            if exchange.upper() not in us and 'SMART' in valid:
                primary = primary or exchange
                exchange = 'SMART'
            return Contract(
                conId=contract.get('conId', 0),
                symbol=contract.get('symbol', ''),
                secType=contract.get('secType', 'STK'),
                exchange=exchange,
                primaryExchange=primary,
                currency=contract.get('currency', ''),
                multiplier=str(contract.get('multiplier', '') or ''),
                **_terms_of(contract.get),
            )
        # Contract object (or any object with matching attributes)
        exchange = getattr(contract, 'exchange', '') or ''
        primary = getattr(contract, 'primaryExchange', '') or ''
        valid = {venue.strip().upper() for venue in str(getattr(contract, 'validExchanges', '')).split(',')}
        if exchange.upper() not in us and 'SMART' in valid:
            primary = primary or exchange
            exchange = 'SMART'
        return Contract(
            conId=contract.conId,
            symbol=contract.symbol,
            secType=getattr(contract, 'secType', 'STK') or 'STK',
            exchange=exchange,
            primaryExchange=primary,
            currency=getattr(contract, 'currency', ''),
            multiplier=str(getattr(contract, 'multiplier', '') or ''),
            **_terms_of(lambda name, default='': getattr(contract, name, default)),
        )

    _extract_contract = staticmethod(extract_contract)

    def portfolio(self) -> pd.DataFrame:
        """Portfolio with P&L (matches the old ``portfolio`` CLI command).

        The last two columns say what kind of holding a row is: ``secType``
        and ``multiplier``, the contract's own text ('' for a stock, '100'
        for an equity option). For a contract with a multiplier IB reports
        ``avgCost`` per CONTRACT and ``mktPrice`` per UNIT, so the two are
        not in one unit and no return can be read off them (BUG-405: the
        command line prints "n/a" for such a row)."""
        summaries = self._rpc.rpc(
            return_type=list[PortfolioSummary]
        ).get_portfolio_summary()

        rows = []
        seen_conids: Dict[str, set] = {}
        for p in summaries:
            # PortfolioSummary is a NamedTuple; msgpack may deserialize as a plain list
            if isinstance(p, (list, tuple)) and not hasattr(p, 'account'):
                contract, position, mkt_price, mkt_value, avg_cost, unrealized, realized, account, daily = p
            else:
                contract, position, mkt_price, mkt_value = p.contract, p.position, p.marketPrice, p.marketValue
                avg_cost, unrealized, realized, account, daily = p.averageCost, p.unrealizedPNL, p.realizedPNL, p.account, p.dailyPNL

            con = self._extract_contract(contract)
            symbol = con['symbol']
            rows.append({
                'account': account,
                'conId': con['conId'],
                'symbol': symbol,
                'position': position,
                'mktPrice': mkt_price,
                'avgCost': avg_cost,
                'marketValue': mkt_value,
                'currency': con.get('currency', ''),
                'unrealizedPNL': unrealized,
                'realizedPNL': realized,
                'dailyPNL': daily,
                'secType': con.get('secType', ''),
                'multiplier': con.get('multiplier', ''),
            })

            # Cache the raw contract for close_position (avoids re-resolution
            # which fails for international stocks not in the local universe).
            cached = self._to_contract(contract)
            self._contract_map[symbol] = cached
            _conid = int(getattr(cached, 'conId', 0) or 0)
            if _conid > 0:
                # setdefault: SDK objects built without __init__ (tests, tools)
                # must not lose the portfolio over a missing cache attribute.
                self.__dict__.setdefault('_contract_by_conid', {})[_conid] = cached
                seen_conids.setdefault(symbol, set()).add(_conid)

        self._ambiguous_symbols = {sym for sym, ids in seen_conids.items() if len(ids) > 1}
        df = pd.DataFrame(rows)
        if not df.empty:
            df = df.sort_values(by='dailyPNL', ascending=False).reset_index(drop=True)
            # Update position map for close-by-number
            self._position_map = {
                i + 1: row['symbol'] for i, row in df.iterrows()
            }
        return df

    def unconfirmed_portfolio_rows(self, portfolio: pd.DataFrame) -> List[bool]:
        """For each row of a ``portfolio()`` frame, in its order: True when the
        server's positions read does NOT report that row (BUG-295).

        The portfolio summary is answered from trader_service's memory when
        IB's portfolio list is empty, and that memory never removes an entry
        and has no account filter: a row can be shares sold while MMR was not
        listening, or another account's. The positions read
        (``get_positions``: the trading account's rows, and empty once the
        connection has synced and the account is flat) is what the server
        judges an order against. A row is reported when that read carries
        its account and conId with a size other than zero.

        A REPORT, never a filter: no row is dropped here or anywhere (owner
        decision 11 keeps the remembered rows for exits), and a mark says
        what the positions read reported, not that the row is wrong - it can
        itself be behind for a moment after a fill.

        This is the RAW read. ``positions()`` rewrites the row numbers of the
        interactive prompt (``_position_map``); this leaves them alone, so
        ``close N`` goes on meaning row N of the table that was shown.
        Raises what the read raises: positions that cannot be read mark
        nothing, and the caller says so.
        """
        reported = set()
        for p in self._rpc.rpc(return_type=list[Position]).get_positions():
            # Position is a NamedTuple; msgpack may deserialize as a plain list
            if isinstance(p, (list, tuple)) and not hasattr(p, 'account'):
                account, contract, position = p[0], p[1], p[2]
            else:
                account, contract, position = p.account, p.contract, p.position
            if num(position) == 0:
                continue        # a row that says "none held" confirms no holding
            reported.add((str(account), str(self._extract_contract(contract)['conId'])))
        return [(str(account), str(con_id)) not in reported
                for account, con_id in zip(portfolio['account'], portfolio['conId'])]

    def link_to_ib(self) -> Tuple[str, bool]:
        """``(why trader_service does not hear from IB, is all that it heard of its orders written down?)``: the first is ''
        while it does. Raises when trader_service itself does not answer."""
        stated = consume(self._rpc.rpc(return_type=dict, timeout=5.0).get_status())
        for name, words in (('ib_connected', 'trader_service is not connected to the gateway'), ('ib_upstream_connected', 'the gateway is not connected to IBKR'),
                            ('ib_setup_complete', 'trader_service is still starting'), ('ib_answering', 'IB does not answer')):
            if stated.get(name) is False:
                return words, False
        return '', stated.get('order_log_complete') is True

    def _approval_required(self) -> bool:
        """Whether the running trader_service gates opens behind an approved
        proposal. Asked of the service (its effective value, env overrides
        included); if that cannot be read, the local config; and if neither
        can be read, True — the answer that leaves a working order in place."""
        try:
            status = consume(self._rpc.rpc(return_type=dict).get_status())
            if isinstance(status, dict) and isinstance(status.get('require_proposal_approval'), bool):
                return status['require_proposal_approval']
        except Exception as ex:
            logging.debug('approval policy not readable from trader_service: %s', ex)
        try:
            configured = self._container.config().get('require_proposal_approval', False)
        except Exception:
            return True
        return configured if isinstance(configured, bool) else True

    def _another_clients_order(self, order_id: int, entries: list) -> Optional[tuple]:
        """``(placed by, this trader's client id)`` when the NEWEST of the
        book's ``entries`` under ``order_id`` is positively another API
        client's order; None otherwise.

        The trader is asked which client it is only when the entries under
        the number were placed by MORE THAN ONE client - the one state in
        which the order read and the order a cancel reaches can differ. A
        number nobody shares costs no request and is judged exactly as
        before; a lone order of another client still ends at the server's
        cancel, which names its owner.

        The answer is the SERVICE's (``execution_snapshot`` reports
        ``client_id``), never this process's own configuration: a CLI can be
        pointed at a service configured differently. A service that does not
        say is not taken for a "no": the order read may be ours, and it may
        be an exit, so it is left to the server's cancel as it always was.
        """
        placers = {getattr(getattr(entry, 'order', None), 'clientId', None) for entry in entries}
        if len(placers) < 2:
            return None
        placed_by = getattr(getattr(entries[0], 'order', None), 'clientId', None)
        try:
            reported = self.execution_snapshot(order_ids=[int(order_id)])
            own = reported.get('client_id') if isinstance(reported, dict) else None
        except Exception as ex:
            own = None
            logging.debug('trader client id not readable from trader_service: %s', ex)
        if not isinstance(own, int) or isinstance(own, bool):
            logging.warning(
                'to-market %s: orders of more than one API client share this number and the trader did '
                'not report its client id; whose order was read is left to the cancel', order_id)
            return None
        if not isinstance(placed_by, int) or isinstance(placed_by, bool) or placed_by == own:
            return None
        return placed_by, own

    def _entry_reduces_position(self, con_id: Any, action: str) -> bool:
        """True only when the broker position for ``con_id`` is positively known
        to be on the other side of ``action`` (a SELL against a long, a BUY
        against a short). Unknown, unreachable or flat all answer False."""
        try:
            target = int(con_id or 0)
            if target <= 0:
                return False
            held = 0.0
            for position in self._rpc.rpc(return_type=list[Position]).get_positions():
                contract = getattr(position, 'contract', None)
                if int(getattr(contract, 'conId', 0) or 0) == target:
                    held += float(getattr(position, 'position', 0.0) or 0.0)
        except Exception:
            return False
        import math
        if not math.isfinite(held) or held == 0:
            return False
        return held > 0 if str(action).upper() == 'SELL' else held < 0

    def _held_quantity(self, con_id: Any) -> Optional[float]:
        """The signed broker position for ``con_id`` - three answers, where
        ``_entry_reduces_position`` has two: a number when the positions read
        ANSWERED (0.0 for flat), and None when the position is not known - no
        usable conId, a read that failed, a row of this instrument whose size
        is missing or is not a finite number.

        For a caller that must tell "positively does not reduce" from "not
        known": an entry whose position is not known may be a close, and is
        handled as it was before any rule about openings existed."""
        import math
        try:
            target = int(con_id or 0)
            if target <= 0:
                return None
            held = 0.0
            for position in self._rpc.rpc(return_type=list[Position]).get_positions():
                contract = getattr(position, 'contract', None)
                if int(getattr(contract, 'conId', 0) or 0) != target:
                    continue
                size = num_or_none(getattr(position, 'position', None))
                if size is None or not math.isfinite(size):
                    return None
                held += size
        except Exception:
            return None
        return held if math.isfinite(held) else None

    def order_fees(self, order_ids: List[int]) -> dict:
        """What IBKR charged for these orders of the trader: ``{order id: {'quantity', 'fees': {currency: amount}, 'con_id'}}``.
        One that is not in it was not filled, or IBKR has not said yet. The currency is the one it was charged in."""
        return {int(number): said for number, said in (consume(self._rpc.rpc(return_type=dict).get_order_fees([int(each) for each in order_ids])) or {}).items()}

    def fee_preview(self, contract: Any, action: str, quantity: float) -> dict:
        """What IBKR says that ONE market order like this costs: ``{'fee', 'currency'}``, or ``{'why'}`` it is not known. A preview:
        nothing is placed. For what is shown beside a proposal; no order waits for it."""
        try:
            order = new_market_order(action=str(action).upper(), totalQuantity=float(quantity), tif='DAY', account=self.account())
            said = consume(self._rpc.rpc(return_type=dict).check_order_margin(contract, order)) or {}
        except Exception as ex:
            return {'why': f'{type(ex).__name__}: {ex}'[:300]}
        fee, currency = num_or_none(said.get('commission')), said.get('commissionCurrency')
        return {'fee': fee, 'currency': currency} if fee is not None and currency else {'why': 'IBKR stated none'}

    def fee_preview_of(self, proposal_id: int) -> dict:
        """The same for a proposal: of its entry, and its exit costs about as much again."""
        proposal = self._proposal_store().get(proposal_id)
        con_id = (proposal.metadata or {}).get('con_id') if proposal is not None else None
        if not con_id or not proposal.quantity:
            return {'why': 'the proposal states no quantity' if con_id else 'which instrument it is for is not known by its number'}
        kind, exchange = proposal.sec_type or 'STK', proposal.exchange or ''
        if not exchange and kind not in ('STK', 'CASH'):     # the trader knows where a share and a pair are sent; a future names its exchange, or IB refuses the preview (321)
            try:
                found = consume(self._rpc.rpc(return_type=list[SecurityDefinition]).resolve_contract(Contract(conId=int(con_id)))) or []
                exchange = next((str(row.exchange) for row in found if row.conId == int(con_id) and row.exchange), '')
            except Exception as ex:
                return {'why': f'{type(ex).__name__}: {ex}'[:300]}
        return self.fee_preview(Contract(conId=int(con_id), secType=kind, symbol=proposal.symbol, currency=proposal.currency or '', exchange=exchange), proposal.action, proposal.quantity)

    def prices_between_steps(self, contract: Any, prices: Iterable[Any]) -> Optional[Dict[float, Between]]:
        """Those of ``prices`` that the instrument does not have, by IBKR's schedule of its steps, each with its neighbours. None:
        the schedule is not known (no service, no answer), and IBKR says what it thinks of the price, as it always did."""
        stated = [price for price in map(num_or_none, prices) if price is not None]
        if not stated:
            return {}
        try:
            said = consume(self._rpc.rpc(return_type=dict).get_price_steps(self._to_contract(contract))) or {}
            steps, magnifier = tuple((float(start), float(step)) for start, step in said['steps']), int(said['magnifier'])
        except Exception:                                    # nothing is held against a price that nobody can judge here
            return None
        return {price: found for price in stated if (found := between(steps, price, magnifier)) is not None}

    @staticmethod
    def step_words(symbol: str, wrong: Dict[float, Between]) -> str:
        return '; '.join(f'IB refuses {figure_in_full(price)} for {symbol}: its prices go in steps of {figure_in_full(found.step)} there, and the nearest are '
                         f'{figure_in_full(found.below)} and {figure_in_full(found.above)}' for price, found in wrong.items())

    def _note_prices_between_steps(self, proposal_id: int, contract: Any, spec: Any) -> None:
        """Which prices of this OPENING its exchange does not have, kept with the proposal: ``approve`` refuses it by that and has
        nothing to ask, least of all for what closes a position. ``prices_ib_refuses`` is None where nobody could say."""
        stated = [price for price in (spec.limit_price if spec.order_type == 'LIMIT' else None, spec.take_profit_price, spec.stop_loss_price) if price]
        wrong = self.prices_ib_refuses = self.prices_between_steps(contract, stated)
        if wrong:
            self._proposal_store().update_metadata(proposal_id, {'prices_between_steps': [[price, *found] for price, found in wrong.items()]})

    def _an_opening_at_no_price(self, contract: Any, proposal: Any) -> str:
        """Why IBKR would refuse this OPENING: a limit, a target or a stop that is on no price step, as ``propose`` has noted. '' where
        nothing is noted (and nothing is asked then), and for what closes, or may close, a position: that is IBKR's to judge."""
        try:
            noted = {float(price): Between(float(below), float(above), float(step)) for price, below, above, step in (proposal.metadata or {}).get('prices_between_steps') or ()}
        except (TypeError, ValueError):
            return ''
        if not noted:
            return ''
        held = self._held_quantity(getattr(contract, 'conId', 0))
        if held is None or (held > 0 if str(proposal.action).upper() == 'SELL' else held < 0):
            return ''
        return self.step_words(getattr(contract, 'symbol', '') or proposal.symbol, noted)

    def _opening_quote_for(self, contract: Any) -> dict:
        """The trader's answer to "may an OPENING be sized or valued on this
        instrument's quote" (``get_opening_quote``; owner decision 7): its
        clock, its recorded loss of market data, its setting - never this
        process's. Returned as ``{'usable', 'reason', 'last', 'ask', 'bid',
        ...}``. An answer that is not that shape, or that does not say
        ``usable`` with the boolean True, is not usable. A call that FAILS
        raises: nothing has been sent, and the caller files it as it files
        any failure before placement."""
        answer = consume(self._rpc.rpc(return_type=dict).get_opening_quote(contract))
        if not isinstance(answer, dict):
            return {'usable': False, 'reason': 'the trader service gave no answer about the quote'}
        if answer.get('usable') is not True:
            reason = str(answer.get('reason') or '').strip() or 'the trader service did not say why'
            return {**answer, 'usable': False, 'reason': reason}
        return answer

    @staticmethod
    def _reference_price(snap: Optional[dict]) -> Optional[float]:
        """A current price from a snapshot dict: last, else the bid/ask mid.

        ``None`` when the snapshot carries neither (closed market, no
        subscription) — callers must treat that as unknown, never as zero.

        The rule is ``proposal.market_entry_reference``, the one the server
        applies to its own snapshot when it places a MARKET entry with exit
        legs: one function, so the two doors cannot judge one quote
        differently.
        """
        from trader.trading.proposal import market_entry_reference

        if not snap:
            return None
        return market_entry_reference(snap.get('last'), snap.get('bid'), snap.get('ask'))

    def _fx_rates(self) -> dict:
        """Per-currency multipliers to the account's base currency (base → 1.0).

        A failed read is unavailable input, never an implicit rate of one.
        """
        try:
            return consume(self._rpc.rpc(return_type=dict).get_fx_rates()) or {}
        except Exception as ex:
            raise ValueError(f'could not fetch account FX rates: {ex}') from ex

    def opening_rate(self, currency: str, contract: Any = None, action: str = '') -> dict:
        """What the trader values an OPENING in ``currency`` at: ``{'rate', 'of_the_account', 'price', 'why'}``. For an
        order on ``contract`` only while the trader itself knows that it opens."""
        return consume(self._rpc.rpc(return_type=dict).get_opening_rate(currency, contract, action)) or {}

    def _rates_of_an_opening(self, contract: Any, action: str) -> dict:
        """``_fx_rates``, and for an entry that opens in a currency the account states no rate for, the trader's
        (``get_opening_rate``: IB's last price of the pair). Without one either, the currency stays without a rate.
        A currency pair has the account's or none."""
        rates, currency = self._fx_rates(), getattr(contract, 'currency', '')
        if currency and currency not in rates and str(getattr(contract, 'secType', '') or '').strip().upper() != 'CASH':
            try:
                rate = self.opening_rate(currency, contract, str(action).strip().upper()).get('rate')
                if isinstance(rate, (int, float)) and math.isfinite(rate) and rate > 0:
                    return {**rates, currency: float(rate)}
            except Exception as ex:
                logging.debug('no rate of %s for an opening: %s: %s', currency, type(ex).__name__, ex)
        return rates

    @staticmethod
    def _to_base(value: float, currency: str, fx_rates: dict) -> float:
        """Convert a local-currency amount to base using fx_rates.

        Unknown currency, missing rate or nonfinite input refuses valuation.
        The rule is ``trader.trading.base_currency.to_base`` (contracted,
        CrossHair-checked, mutation-tested); this is its SDK entry point.
        """
        return to_base(value, currency, fx_rates)

    def positions(self) -> pd.DataFrame:
        """Raw positions (no P&L)."""
        pos_list = self._rpc.rpc(
            return_type=list[Position]
        ).get_positions()

        df = self.position_frame(pos_list)
        if not df.empty:
            self._position_map = {i + 1: row['symbol'] for i, row in df.iterrows()}
        return df

    def pairs_held(self) -> pd.DataFrame:
        """The currency pairs that are held, as rows of ``positions()``: also those that IBKR's list leaves out and the trader knows by
        its own fills. A trader_service of before 2026-12-30 says none. Raises what the read raises."""
        try:
            return self.position_frame(consume(self._rpc.rpc(return_type=list[Position]).get_pairs_held()) or [])
        except AttributeError as ex:
            if 'get_pairs_held' not in str(ex):
                raise
            return self.position_frame([])

    def positions_with_pairs(self) -> pd.DataFrame:
        """``positions()`` with every pair of ``pairs_held()``, for a person. Where the pairs cannot be read a WARNING says so."""
        df = self.positions()
        try:
            pairs = self.pairs_held()
        except Exception as ex:
            logging.warning('a currency pair that is held may be missing from this list: the trader could not say which are (%s: %s)',
                            type(ex).__name__, ex)
            return df
        if pairs.empty:
            return df
        rest = df if df.empty else df[~df['conId'].isin(pairs['conId'])]
        df = pairs if rest.empty else pd.concat([rest, pairs]).sort_values(by='currency', kind='stable').reset_index(drop=True)
        self._position_map = dict(enumerate(df['symbol'], 1))
        return df

    position_frame = staticmethod(position_frame)

    # ------------------------------------------------------------------
    # Order Book
    # ------------------------------------------------------------------

    def _working_trades(self) -> list[Trade]:
        """The service applies account, identity, disconnect and ownership rules.

        Older services have only newest-first histories. Deduplicate those by
        client and permanent ID until the service is upgraded. Only the current
        service knows which orders were released during reconnect.
        """
        try:
            rows = self._rpc.rpc(return_type=list[Trade]).get_working_trades()
        except AttributeError as ex:
            if 'get_working_trades' not in str(ex):
                raise
        else:
            if isinstance(rows, (list, tuple)):
                return list(rows)
        return [t for t in self._latest_trades() if t.orderStatus.status not in self._ENDED_ORDER_STATUSES]

    def _latest_trades(self) -> list[Trade]:
        """Newest update for each IB identity, including ended trades.

        Each history is newest-first and can contain multiple API clients
        or multiple manual orders with orderId zero.
        """
        from trader.trading.order_identity import order_identity
        history = self._rpc.rpc(return_type=dict[int, list[Trade]]).get_trades()
        latest: dict[tuple, Trade] = {}
        for number, updates in history.items():
            if not updates:
                raise ValueError(f'Incomplete trade history for order {number}')
            for t in updates:
                order = getattr(t, 'order', None)
                key = order_identity(getattr(order, 'clientId', None), getattr(order, 'orderId', None),
                                     getattr(order, 'permId', None))
                latest.setdefault(key or ('number', number), t)
        return list(latest.values())

    @staticmethod
    def _working_limits(trades, symbol, con_id=None, what_is_left: bool = False) -> list:
        """``(action, limit)`` of each, and with ``what_is_left`` how much of it is still working. A symbol alone is used only
        when it identifies one contract."""
        matches = [t for t in trades if t.contract.symbol == symbol]
        if con_id:
            matches = [t for t in matches if getattr(t.contract, 'conId', None) == con_id]
        elif len({getattr(t.contract, 'conId', None) for t in matches}) > 1:
            return []
        limits = []
        for t in matches:
            price = num(getattr(t.order, 'lmtPrice', None), 0.0)
            if price and price < 1e300:
                left = num(getattr(getattr(t, 'orderStatus', None), 'remaining', None), 0.0) or num(getattr(t.order, 'totalQuantity', None), 0.0)
                limits.append((t.order.action, price, left) if what_is_left else (t.order.action, price))
        return limits

    def _strip_own_quotes(self, quotes: list, *, working=None) -> list:
        """Null a bid/ask that is merely our own resting limit order.

        IB paper reports our own working LMT as the market's best bid/ask
        (a BUY LMT 1.00 on F showed bid=1.0 against a 12.55 market). Applied
        to normalized IB quotes in place; a changed side becomes NaN and the
        quote gets ``quote_notes``. One working-order RPC per batch;
        if it fails the quotes are returned untouched (and say so in the log).
        """
        if not quotes:
            return quotes
        try:
            if working is None:
                working = self._working_trades()
        except Exception as ex:
            logger.warning('own-order quote check skipped: %s', ex)
            return quotes
        from trader.trading.position_sizing import discount_own_quotes

        def _num(v):
            try:
                f = float(v)
            except (TypeError, ValueError):
                return 0.0
            return f if math.isfinite(f) else 0.0

        for q in quotes:
            own = self._working_limits(working, q.get('symbol'), q.get('conId'), what_is_left=True)
            if not own:
                continue
            quoted_only = any(getattr(t.contract, 'secType', '') in ('CASH', 'CMDTY') and q.get('conId') and t.contract.conId == q['conId'] for t in working)
            bid, ask, notes = discount_own_quotes(_num(q.get('bid')), _num(q.get('ask')),
                                                  _num(q.get('last')), own, sizes=(_num(q.get('bidSize')), _num(q.get('askSize'))),
                                                  **({'quoted_only': True} if quoted_only else {}))
            if notes:
                if bid == 0.0:
                    q['bid'], q['bidSize'] = float('nan'), float('nan')
                if ask == 0.0:
                    q['ask'], q['askSize'] = float('nan'), float('nan')
                q['quote_notes'] = notes
        return quotes

    def _without_own_orders(self, contract: Contract, quote: dict) -> dict:
        """A quote of a pair without a side that is our own order. Asked where the two sides are apart: they are not, in a market."""
        from trader.trading.position_sizing import QUOTED_APART
        bid, ask = num_or_none(quote.get('bid')), num_or_none(quote.get('ask'))
        if bid and ask and bid > 0 and ask < bid * (1 + QUOTED_APART):
            return quote
        told, = self._strip_own_quotes([{**quote, 'symbol': contract.symbol, 'conId': contract.conId}])
        return {name: value for name, value in told.items() if name in quote or name == 'quote_notes'}

    def _own_working_limits(self, symbol: str, con_id=None) -> list:
        return self._working_limits(self._working_trades(), symbol, con_id)

    # The command line's rule for the status a LISTING of orders shows, and
    # for IB's words beside it: a callable ``trade -> (status, notes)`` the CLI
    # dispatcher sets (mmr_cli._listed_order_status). None, the default for a
    # programmatic caller, lists ib_async's own status word, as always. The
    # rule is handed in rather than imported: nothing in this module, which
    # places orders, reads the status a reply or a listing shows
    # (tests/test_order_status_reported.py holds that).
    listed_order_status = None

    def orders(self) -> pd.DataFrame:
        """Open orders with full detail (symbol, name, prices, account %).

        ``status`` is ib_async's word for the order unless the caller set
        ``listed_order_status`` (the command line does): then it is that
        rule's, and ``status_notes`` carries what IB is saying about the order
        now beyond its status (a list, or None).

        ``bid`` / ``ask`` / ``last`` are a live quote, requested only for
        instruments that can have one: a stock whose venue is known to be
        outside its session (extended hours count as in session) is not asked
        for, and its row says so in ``quote_notes``. Unknown venues and
        non-stocks are asked as always.
        """
        working = self._working_trades()
        if not working:
            return pd.DataFrame()

        # Get net liquidation for account % calculation. The row is read as
        # the server reads it (``account_money``): one of IBKR's "no value"
        # markers ('2147483647') is no balance, and a share of it is no
        # percentage - ``acctPct`` is then left empty, as it is when the
        # account call fails.
        net_liq = 0.0
        base_currency = ''
        fx_rates = None
        try:
            acct_vals = consume(self._rpc.rpc(return_type=dict).get_account_values())
            base_currency = acct_vals.get('NetLiquidation', {}).get('currency', '')
            _net_liq_text = acct_vals.get('NetLiquidation', {}).get('value', 0)
            _net_liq = account_money(_net_liq_text)
            if _net_liq is None:
                logger.warning('orders: %s; no account percentage is shown',
                               _net_liquidation_unreadable(_net_liq_text))
            else:
                net_liq = _net_liq
        except Exception:
            pass

        # No quote for an order-only replay. A contract without a conId
        # cannot safely share a quote with another listing of its symbol.
        snap_cache = {}
        contract_cache = {}
        by_symbol = {}
        for trade in working:
            con = trade.contract
            cid = getattr(con, 'conId', 0)
            by_symbol.setdefault(con.symbol, set()).add(cid)
            if cid and con.symbol:
                contract_cache.setdefault(cid, con)

        # Batch snapshot for bid/ask context — single RPC instead of N.
        #
        # Only for instruments that can have a quote. Outside its venue's
        # session a stock gets no bid/ask from IB, and the snapshot path waits
        # out its partial-wait (4 s) for them: the listing took ~5 s off-hours
        # for market context it could not show. Those rows are not asked for
        # (so they carry no ``last`` either) and say so in ``quote_notes``;
        # everything in session (extended hours included) or of unknown venue
        # is asked as before.
        order_contracts = []
        venue_closed: set = set()
        now = _utc_now()
        for cid, con in contract_cache.items():
            if _stock_venue_closed(con, now):
                venue_closed.add(cid)
                continue
            order_contracts.append(self._to_contract(con))

        if order_contracts:
            try:
                # Live quotes (was hard-coded delayed=True: 15-minute-old
                # bid/ask beside a working order).
                batch_snaps = consume(
                    self._rpc.rpc(return_type=list[dict]).get_snapshots_batch(
                        order_contracts, False, True    # the bid, the ask and the last are shown, no more
                    )
                )
                requested = set(contract_cache) - venue_closed
                for row in batch_snaps or []:
                    if not isinstance(row, dict):
                        continue
                    named = row.get('symbol')
                    try:
                        cid = int(row.get('conId') or 0)
                    except (TypeError, ValueError, OverflowError):
                        continue
                    if not cid:
                        candidates = by_symbol.get(named, set())
                        if len(candidates) != 1:
                            continue
                        cid, = candidates
                    if cid not in requested or (named and named != contract_cache[cid].symbol):
                        continue
                    snap_cache[cid] = normalize_ib_quote(dict(row, conId=cid))
                self._strip_own_quotes(list(snap_cache.values()), working=working)
            except Exception as ex:
                logger.warning('orders: quote lookup failed: %s', ex)

        rows = []
        for t in working:
            o = t.order
            cid = getattr(t.contract, 'conId', 0)
            snap = snap_cache.get(cid, {})
            bid = snap.get('bid')
            ask = snap.get('ask')
            last = snap.get('last')
            # Estimate order value from the best available price.
            # ib_async 3 holds an order's numbers as Decimal | None (unset is
            # None; 2.x used the 1.797e308 sentinel). Floats from here on: the
            # value is divided by a float net liquidation and the frame is
            # rendered as JSON.
            _lmt = num_or_none(o.lmtPrice)
            _aux = num_or_none(o.auxPrice)
            _lmt = _lmt if _lmt and _lmt < 1e300 else 0
            _aux = _aux if _aux and _aux < 1e300 else 0
            _trail_pct = num_or_none(getattr(o, 'trailingPercent', None))
            _trail_pct = _trail_pct if _trail_pct and 0 < _trail_pct < 1e300 else 0
            _trail_stop = num_or_none(getattr(o, 'trailStopPrice', None))
            _trail_stop = _trail_stop if _trail_stop and 0 < _trail_stop < 1e300 else 0
            _qty = num(o.totalQuantity, 0.0)
            # A trailing stop is valued at the stop IB holds it at, when it
            # says one: its auxPrice is the trail AMOUNT and its lmtPrice a
            # figure nobody set.
            _is_trail = str(o.orderType or '').upper().startswith('TRAIL')
            if _is_trail:
                price = _trail_stop or 0
            else:
                # Only a trailing order has a trail: IB also reports a "trail
                # stop price" on a plain limit order (1.01 beside a limit of
                # 0.01, 2026-12-22), which is nothing the order was given.
                _trail_pct = _trail_stop = 0
                price = _lmt or _aux or 0
            # One unit of the order is `multiplier` units of what the price is
            # quoted in: 100 for a US option, whose row was valued at the bare
            # premium ($0.01 for a contract that costs $1). A derivative whose
            # multiplier cannot be read is not valued.
            _sec_type = str(getattr(t.contract, 'secType', '') or '').upper()
            _units, _magnifier = _contract_units(t.contract), 1
            if _units:
                _magnifier = self._price_magnifier_of(t.contract)
                _units = money_multiplier(_units, _magnifier)
            order_value = price * _qty * _units if price and _units else None
            currency = getattr(t.contract, 'currency', '')
            acct_pct = None
            if order_value and net_liq > 0 and currency and base_currency:
                try:
                    if currency == base_currency:
                        base_value = order_value
                    else:
                        if fx_rates is None:
                            fx_rates = {}
                            fx_rates = self._fx_rates()
                        base_value = to_base(order_value, currency, fx_rates)
                    acct_pct = base_value / net_liq * 100
                except (ValueError, TypeError, OverflowError):
                    pass  # Missing FX makes just the percentage unavailable.
            # What the row SHOWS for the status: the caller's rule when one
            # is set, ib_async's own word otherwise (``listed_order_status``).
            shown_status, status_notes = t.orderStatus.status, None
            status_of = getattr(self, 'listed_order_status', None)
            if status_of is not None:
                try:
                    shown_status, status_notes = status_of(t)
                except Exception:
                    shown_status, status_notes = t.orderStatus.status, None

            rows.append({
                'orderId': o.orderId,
                'clientId': getattr(o, 'clientId', None),
                'permId': getattr(o, 'permId', None),
                'conId': cid,
                'currency': currency,
                'baseCurrency': base_currency,
                'symbol': t.contract.symbol,
                # What kind of instrument the order is in, and for an option
                # WHICH contract of the chain (`F 2026-12-31 12.5 C`): a row
                # for one read `BUY F x1`, like an order for a share.
                'secType': _sec_type or None,
                'contract': _option_contract_words(t.contract),
                'name': '',
                'action': o.action,
                'orderType': o.orderType,
                'quantity': _qty,
                'lmtPrice': _lmt or None,
                'auxPrice': _aux or None,
                # Of an instrument whose price is quoted in hundredths of its currency (pence, cents); None of the others.
                'price_magnifier': _magnifier if _magnifier != 1 else None,
                'price_unit_unknown': cid in self.__dict__.get('_price_units_unknown', ()) or None,
                # A trailing stop: its trail (a percent; an AMOUNT is in
                # auxPrice) and the stop price IB is holding it at now. The
                # row said neither, so `mmr orders` listed one as
                # "TRAIL (MARKET)" (found 2026-12-21).
                'trailingPercent': _trail_pct or None,
                'trailStopPrice': _trail_stop or None,
                'orderValue': round(order_value, 2) if order_value else None,
                'acctPct': round(acct_pct, 1) if acct_pct else None,
                'status': shown_status,
                # What IB is saying about the order now beyond its status
                # (a list, or None): only with ``listed_order_status``.
                'status_notes': status_notes or None,
                # None until TWS reports a status in ib_async 3; 0.0 is what
                # 2.x showed for an order that has not filled.
                'filled': reported(t.orderStatus.filled),
                'remaining': reported(t.orderStatus.remaining),
                'avgFillPrice': reported(t.orderStatus.avgFillPrice) or None,
                'tif': o.tif,
                'parentId': o.parentId if o.parentId else None,
                'bid': bid,
                'ask': ask,
                'last': last,
                # Why a row has no quote when none was asked for (a failed
                # snapshot leaves bid/ask/last empty too, and is not this).
                'quote_notes': ([_VENUE_CLOSED_NOTE] if cid in venue_closed
                                else (snap.get('quote_notes') or None)),
            })

        df = pd.DataFrame(rows)
        if not df.empty:
            df = df.sort_values(by='orderId', ascending=True)
        return df

    def trades(self, with_prices: bool = False) -> pd.DataFrame:
        """Current and ended trades, one row per broker order identity.

        ``with_prices``: also which contract an option is, a stop's trigger (``auxPrice``), a trail in percent and
        the average fill price, for `mmr trades`. Never by default: the strategy executor reads this
        frame, and a price in it becomes the cost of a holding.
        """
        rows = []
        for t in self._latest_trades():
            rows.append({
                'conId': t.contract.conId,
                'symbol': t.contract.symbol,
                'orderId': t.order.orderId,
                'clientId': getattr(t.order, 'clientId', None),
                'permId': getattr(t.order, 'permId', None),
                'orderRef': str(getattr(t.order, 'orderRef', '') or ''),
                'action': t.order.action,
                'status': t.orderStatus.status,
                # As reported: an invalid value (NaN, negative) is passed on
                # for the reader to refuse, never tidied into a zero.
                'filled': reported(t.orderStatus.filled),
                'orderType': t.order.orderType,
                # None for an order with no limit price (a market or stop
                # order). ib_async 2 showed its 1.797e308 unset sentinel here.
                'lmtPrice': num_or_none(t.order.lmtPrice),
                'totalQuantity': num(t.order.totalQuantity, 0.0),
            })
            if with_prices:
                rows[-1]['contract'] = _option_contract_words(t.contract)
                rows[-1]['auxPrice'] = num_or_none(getattr(t.order, 'auxPrice', None))
                rows[-1]['trailingPercent'] = num_or_none(getattr(t.order, 'trailingPercent', None))
                rows[-1]['avgFillPrice'] = num_or_none(getattr(t.orderStatus, 'avgFillPrice', None))

        df = pd.DataFrame(rows)
        if not df.empty:
            df = df.sort_values(by='orderId', ascending=True)
        return df

    def working_order_trigger(self, order_id: int) -> Optional[float]:
        """The trigger (auxPrice) of a WORKING order in the trader's book.

        None when the book has no working order of that id or the order has
        no trigger. Read by the executor's attested adoption of a restored
        holding's recorded stop, which refuses a stop whose trigger does not
        fit the holding (the execution snapshot's rows carry no trigger).
        """
        trades_raw: dict[int, list[Trade]] = self._rpc.rpc(
            return_type=dict[int, list[Trade]]
        ).get_trades()
        for trade_list in (trades_raw or {}).values():
            if not trade_list:
                continue
            trade = trade_list[0]
            if int(getattr(trade.order, 'orderId', 0) or 0) != int(order_id):
                continue
            if trade.orderStatus.status in ('Cancelled', 'Filled', 'Inactive', 'ApiCancelled'):
                continue
            trigger = num_or_none(trade.order.auxPrice)
            if trigger is not None and math.isfinite(trigger) and trigger > 0:
                return float(trigger)
        return None

    # ------------------------------------------------------------------
    # Trading
    # ------------------------------------------------------------------

    @staticmethod
    def _cached_contract_matches(contract, sec_type: str, exchange: str,
                                 currency: str, con_id: Optional[int] = None) -> bool:
        if contract is None or (con_id is not None and contract.conId != con_id):
            return False
        venues = {str(getattr(contract, name, '') or '').upper()
                  for name in ('exchange', 'primaryExchange')}
        return ((not sec_type or str(getattr(contract, 'secType', '')).upper() == sec_type.upper())
                and (not exchange or exchange.upper() in venues)
                and (not currency or str(getattr(contract, 'currency', '')).upper() == currency.upper()))

    def _place_order(
        self,
        symbol: Union[str, int],
        action: str,
        amount: Optional[float] = None,
        quantity: Optional[float] = None,
        limit_price: Optional[float] = None,
        market: bool = False,
        stop_loss_percentage: float = 0.0,
        debug: bool = False,
        sec_type: str = 'STK',
        exchange: str = '',
        currency: str = '',
        approver_key: Optional[str] = None,
        client_intent_id: str = '',
        allow_overnight: bool = False,
    ) -> SuccessFail:
        if not market and limit_price is None:
            raise ValueError(NO_PRICE_STATED)
        if amount is None and quantity is None:
            raise ValueError(NO_SIZE_STATED)

        # `debug` is retired (the owner's decision 57 of 2026-12-13). On the
        # server it used to move a limit order's price away from the market;
        # the server now ignores it. `buy` / `sell` keep the parameter in its
        # positional slot so that a caller's positional arguments mean what
        # they meant, and a caller that sets it is told here, in its own
        # process (the server says the same in its log).
        if debug:
            logging.warning(
                'debug is retired and ignored: the order is built at the price asked for')

        # Use cached contract from portfolio if available (international stocks).
        contract = self._contract_map.get(symbol) if isinstance(symbol, str) else None
        if not self._cached_contract_matches(contract, sec_type, exchange, currency):
            contract = self._resolve_contract(symbol, sec_type=sec_type,
                                              exchange=exchange, currency=currency)

        # Out-of-band approver key for the server-side notional tier. Same
        # resolution as approve(): explicit arg wins, else the MMR_APPROVER_KEY
        # process env; an above-threshold direct OPEN is refused server-side
        # without it (exits and below-threshold opens never need it).
        resolved_approver_key = (
            approver_key if approver_key is not None
            else os.environ.get('MMR_APPROVER_KEY')) or ''

        intent_id = client_intent_id or f'direct:{uuid.uuid4().hex}'
        try:
            result = consume(
                self._rpc.rpc(return_type=SuccessFail[Trade]).place_order_simple(
                    contract=contract,
                    action=action,
                    equity_amount=amount,
                    quantity=quantity,
                    limit_price=limit_price,
                    market_order=market,
                    stop_loss_percentage=stop_loss_percentage,
                    debug=debug,
                    approver_key=resolved_approver_key,
                    client_intent_id=intent_id,
                    allow_overnight=bool(allow_overnight),
                )
            )
        except Exception as ex:
            result = SuccessFail.fail(
                error=f'UNKNOWN: direct order intent {intent_id}: {ex}; reconcile before retrying',
                exception=ex)
        result.client_intent_id = intent_id
        if market and result.is_success():
            # The server's own notes are kept (which reading a request that
            # contradicts itself got - the owner's decision 6 of 2026-12-13:
            # until then this line replaced them) and the note about a market
            # order sent outside the session is added to them.
            result.notes = [*_server_notes(result), *self._market_order_notes(contract)]
        return self._direct_order_outcome(result, intent_id)

    @staticmethod
    def _direct_order_outcome(result: SuccessFail, intent_id: Optional[str] = None) -> SuccessFail:
        """What a ``place_order_simple`` reply MEANS, for every caller of that RPC.

        A position-crossing order is placed as two halves. When the opening
        half was refused, or its fate is unknown, the server still answers
        with a SUCCESS object - the reduction half WAS placed - and says what
        became of the other half only in ``execution_outcome`` and in an
        ``error`` that starts with ``PARTIAL:``. Read as it stands, that reply
        tells the caller the whole order went out. It is a failure that names
        the reduction's order ids (``obj``) and what the reduction displaced
        (``warnings``); any other reply is returned as it came.

        ``intent_id`` is the order's intent id as its caller knows it.

        ``buy_option`` / ``sell_option`` returned the reply unread, so selling
        5 contracts against 3 held was reported as success while only 3 were
        sold (BUG-73).
        """
        outcome = getattr(result, 'execution_outcome', None)
        if isinstance(outcome, dict) and outcome['opening']['status'] != 'SUBMITTED':
            partial = SuccessFail.fail(error=result.error)
            partial.obj = outcome
            partial.client_intent_id = intent_id
            # The reduction half WAS placed, and placing it may have cancelled
            # working exits (a sell limit beside a trailing stop replaces the
            # stop). The server says so in `warnings`; a new failure object
            # used to drop them, so the caller never learned the stop was gone
            # (found live 2026-12-08).
            partial.warnings = list(getattr(result, 'warnings', None) or [])
            # ... and it may have gone out smaller than the part that closes,
            # behind other working orders (BUG-206): handed on the same way.
            # Read through the module's function, never through the name
            # `MMR`: this is a staticmethod, and a caller's world may have
            # put something else under that name.
            cuts = _cut_of(result)
            if cuts:
                partial.cut = cuts
            # ... and the notes of the reply: the reduction half was PLACED,
            # and for a request that contradicts itself the server says which
            # reading it was placed with (decision 6). A new failure object
            # dropped them too.
            notes = _server_notes(result)
            if notes:
                partial.notes = notes
            return partial
        return result

    @staticmethod
    def _cut_of(result) -> list:
        """The reply's ``cut`` records (the module's ``_cut_of``)."""
        return _cut_of(result)

    @staticmethod
    def _order_instant() -> dt.datetime:
        """The instant an order is judged against a session, as a seam."""
        return dt.datetime.now(dt.timezone.utc)

    @classmethod
    def _market_order_notes(cls, contract, closes: Optional[tuple] = None) -> list:
        """What an operator should know about a MARKET order just sent: outside
        the venue's regular session IB holds it for the next open (measured
        2026-12-08: sent 21:15 ET, held until 09:30), which is not what
        "close it" usually means. ``closes``: ``(action, quantity)`` of a
        ``close``, which takes no ``--limit`` itself: the command that trades
        before that is named. Information only; never raises."""
        try:
            from trader.data import market_session
            note = market_session.market_order_hold(
                cls._order_instant(), getattr(contract, 'exchange', '') or '',
                getattr(contract, 'primaryExchange', '') or '', getattr(contract, 'secType', '') or '')
            if note and closes and getattr(contract, 'secType', '') == 'STK':
                action, quantity = closes
                note = note.replace('state `--limit PRICE` in place of `--market`', (
                    f'`mmr {action.lower()} {contract.symbol} --quantity {figure_in_full(quantity)} --limit PRICE'
                    + (f' --currency {contract.currency}' if contract.currency else '') + '` does, and takes the place of this order'))
        except Exception:
            return []
        return [note] if note else []

    def buy(
        self,
        symbol: Union[str, int],
        amount: Optional[float] = None,
        quantity: Optional[float] = None,
        limit_price: Optional[float] = None,
        market: bool = False,
        stop_loss_percentage: float = 0.0,
        debug: bool = False,
        sec_type: str = 'STK',
        exchange: str = '',
        currency: str = '',
        approver_key: Optional[str] = None,
        client_intent_id: str = '',
        allow_overnight: bool = False,
    ) -> SuccessFail:
        """Place a buy order. ``allow_overnight`` lets an OPENING limit order
        trade in the US overnight session (refused there otherwise)."""
        return self._place_order(
            symbol, 'BUY', amount, quantity, limit_price, market,
            stop_loss_percentage, debug, sec_type=sec_type,
            exchange=exchange, currency=currency, approver_key=approver_key,
            client_intent_id=client_intent_id, allow_overnight=allow_overnight,
        )

    def sell(
        self,
        symbol: Union[str, int],
        amount: Optional[float] = None,
        quantity: Optional[float] = None,
        limit_price: Optional[float] = None,
        market: bool = False,
        stop_loss_percentage: float = 0.0,
        debug: bool = False,
        sec_type: str = 'STK',
        exchange: str = '',
        currency: str = '',
        approver_key: Optional[str] = None,
        client_intent_id: str = '',
        allow_overnight: bool = False,
    ) -> SuccessFail:
        """Place a sell order. ``allow_overnight`` lets an OPENING limit order
        trade in the US overnight session (refused there otherwise)."""
        return self._place_order(
            symbol, 'SELL', amount, quantity, limit_price, market,
            stop_loss_percentage, debug, sec_type=sec_type,
            exchange=exchange, currency=currency, approver_key=approver_key,
            client_intent_id=client_intent_id, allow_overnight=allow_overnight,
        )

    def cancel(self, order_id: int) -> SuccessFail:
        """Cancel a single order by ID."""
        return self._rpc.rpc(return_type=SuccessFail[Trade]).cancel_order(order_id)

    def cancel_all(self) -> SuccessFail:
        """Cancel all open orders."""
        return self._rpc.rpc(return_type=SuccessFail[list[int]]).cancel_all()

    # How long `to_market` waits for the broker to confirm the cancel of the
    # order it replaces, and the statuses that mean the order has ended.
    TO_MARKET_CANCEL_WAIT_S = 5.0
    _ENDED_ORDER_STATUSES = frozenset({'Cancelled', 'ApiCancelled', 'Inactive', 'Filled'})

    def to_market(self, order_id: int) -> SuccessFail:
        """Cancel an open limit order and re-place as market, preserving stop-loss children.

        Of the order's attached legs ONLY a stop (STP / STP LMT) is kept: it
        is placed again with the market order, at its price. A take-profit or
        a trailing stop is cancelled with the order and is not carried over.
        The reply is the placement's own: its ``warnings`` name the working
        exits the replacement cancelled, and a failure that still placed its
        closing part holds that part's order ids in ``obj``.

        An order that has already ended (Cancelled, ApiCancelled, Inactive or
        Filled when this call first reads it) is not converted, whatever the
        conversion would do to the position: nothing is cancelled, nothing is
        placed, and the answer names `mmr close`.

        Nor is an order another API client placed: the book lists orders by
        their bare number, and when the newest order under this number is
        positively another client's, nothing is cancelled or placed and the
        answer names that client (``_another_clients_order``).

        Nor is an order whose market replacement would OPEN, while the server
        says the instrument's quote is not one an opening may be valued on
        (owner decision 7): the server would refuse the replacement after the
        cancel, so it is asked first (``get_opening_quote``) and nothing is
        cancelled. Asked only when the position was read and the order does
        not reduce it; an order that reduces a position, or whose position
        could not be read, is converted as before. So is an order on a
        currency pair: its replacement is a pair given as a quantity, which
        the server does not value on a quote."""
        trades_raw: dict[int, list[Trade]] = self._rpc.rpc(
            return_type=dict[int, list[Trade]]
        ).get_trades()

        if not trades_raw or order_id not in trades_raw:
            return SuccessFail.fail(error=f'Order #{order_id} not found')

        trade = trades_raw[order_id][0]
        contract = trade.contract
        order = trade.order
        action = order.action

        if order.orderType == 'MKT':
            return SuccessFail.fail(error=f'Order #{order_id} is already a market order')

        # An order that has already ENDED is not converted - whatever the
        # conversion would have done to the position (BUG-32; the owner's
        # decision of 2026-12-13: "refuse both"). The book keeps every order
        # it has seen, so `to-market N` can name an order that was cancelled
        # an hour ago. For such an order the server's cancel answers success
        # (ib_async returns the Trade of a finished order), the wait below saw
        # the ended status at once, and what the order had left unfilled went
        # out at market: a cancelled SELL 50 came back as a live market SELL
        # 50 - and, being its owner's order, displaced that owner's working
        # stop on the way. There is no order left to convert, also when the
        # re-issue would have reduced a position: `mmr close` is the command
        # that exits now.
        #
        # Asked HERE, of this call's first look at the book, before anything
        # else is read and before any cancel is requested. An order that ends
        # by itself AFTER this read - before the cancel arrives - cannot be
        # told from one the cancel ended, and is replaced for what it left, as
        # it always was.
        status = str(getattr(getattr(trade, 'orderStatus', None), 'status', '') or '')
        if status in self._ENDED_ORDER_STATUSES:
            import shlex
            # The command it names can be typed as it is written and closes
            # THIS instrument: the symbol quoted where it has to be (IB writes
            # a class share as 'BRK B'), and the conId beside it - a position
            # in an option is listed under the option's own name, so `close
            # AMD` alone would look for the stock.
            symbol = shlex.quote(str(getattr(contract, 'symbol', '') or '') or 'SYMBOL')
            try:
                con_id = int(getattr(contract, 'conId', 0) or 0)
            except (TypeError, ValueError):
                con_id = 0
            exit_now = f'`mmr close {symbol} --conid {con_id}`' if con_id > 0 else f'`mmr close {symbol}`'
            nothing_left = ('it has no unfilled quantity, so there is nothing to convert to market'
                            if status == 'Filled' else 'there is no order left to convert to market')
            return SuccessFail.never_sent(error=(
                f'Order #{order_id} has already ended (status {status}): {nothing_left}. '
                f'Nothing was cancelled or placed. {exit_now} is the command that exits a '
                f'position now.'))
        elif (theirs := self._another_clients_order(order_id, trades_raw[order_id])) is not None:
            # WHOSE order was read? The second question asked of the first
            # look, before anything is cancelled (BUG-231). The book keeps
            # every order under its BARE number, newest first, and another
            # API client's order can carry the number of one of ours.
            # Instrument, side and size are taken from the newest entry. When
            # that entry is another client's, the server's cancel declines
            # today and nothing is placed; a cancel that reaches OUR order
            # behind it (the owner's decision 12) would cancel our order and
            # then send THEIR instrument and side at market - measured with
            # only the cancel repaired: `to-market 12` cancelled our BUY 30 of
            # one instrument and placed a market SELL 30 of the other
            # client's. An order this trader did not place is not converted,
            # and nothing is cancelled for it.
            placed_by, own_client_id = theirs
            return SuccessFail.never_sent(error=(
                f'Order #{order_id} was NOT converted: the order this trader session lists under '
                f'number {order_id} ({action} {num(order.totalQuantity, 0.0):g} '
                f'{getattr(contract, "symbol", "") or "?"}) was placed by API client {placed_by}, not by '
                f'MMR (API client {own_client_id}), and MMR converts only an order it placed. Nothing '
                f'was cancelled or placed. The order book is keyed by the bare order number, so an MMR '
                f'order numbered {order_id} cannot be reached behind it; `mmr orders` shows what is '
                f'working.'))

        def _remaining(tr) -> float:
            # Replace only the UNFILLED portion. totalQuantity is the original
            # order size; using it double-counts anything already filled and
            # oversizes the resulting position.
            st = getattr(tr, 'orderStatus', None)
            total = num(tr.order.totalQuantity, 0.0)
            try:
                rem = getattr(st, 'remaining', None)
                rem = float(rem) if rem is not None else None
            except (TypeError, ValueError):
                rem = None
            try:
                filled = float(getattr(st, 'filled', 0.0) or 0.0)
            except (TypeError, ValueError):
                filled = 0.0
            # Unpopulated status (fresh/unacked order): treat as fully unfilled.
            if (rem is None or rem == 0.0) and filled == 0.0:
                return total
            if rem is not None and rem > 0.0:
                return rem
            return total - filled

        remaining = _remaining(trade)
        if remaining <= 0:
            return SuccessFail.fail(
                error=f'Order #{order_id} has no unfilled quantity to convert to market')

        # Find stop-loss child (parentId == this order)
        stop_price = None
        for tid, tlist in trades_raw.items():
            child = tlist[0]
            if child.order.parentId == order_id and child.order.orderType in ('STP', 'STP LMT'):
                # A float: it goes into an ExecutionSpec, which crosses RPC
                # and is stored with the proposal.
                stop_price = num_or_none(child.order.auxPrice)
                break

        # Will the replacement be PLACEABLE? Decide before cancelling anything.
        # With require_proposal_approval on, an order that opens exposure needs
        # an approved proposal matching it exactly, and a market replacement
        # never matches the original limit proposal — so the cancel went
        # through and the replacement was refused: the order was simply gone
        # (and its bracket children with it). A reduction of a held position is
        # exit-class and is not gated.
        if not self._entry_reduces_position(getattr(contract, 'conId', 0), action):
            if self._approval_required():
                return SuccessFail.never_sent(error=(
                    f'Order #{order_id} was NOT cancelled: it opens exposure and '
                    f'require_proposal_approval is on, so a market replacement would be '
                    f'refused. Cancel it and re-propose at market instead '
                    f'(`mmr cancel {order_id}`, then `mmr propose ... --market`).'))
            # ... and a market order that opens is VALUED on the instrument's
            # quote: on one the server does not call usable (owner decision
            # 7) it refuses the replacement - after the cancel, so the
            # resting limit would simply be gone (the hazard of 2026-12-08 in
            # another place). Asked here, of the server, before anything is
            # cancelled. Asked only when the position is KNOWN and the
            # replacement does not reduce it (flat, or held on the order's own
            # side): an order whose position could not be read may be an
            # exit, and is converted as it always was - the server judges
            # what it classifies as opening.
            #
            # NOT asked of a currency pair. The replacement is a pair given
            # as a QUANTITY, and that is the one opening the server does not
            # value on a quote (`Trader._currency_pair_by_quantity_is_not_
            # judged`: no gate values a pair, and the same order with no
            # quote at all is placed): it would place the replacement, so
            # "has no quote it can be valued on" would be false and a
            # conversion that works would be withheld. With the approver
            # tier on the server does value it; this process cannot read
            # that setting, and that state is left exactly as it was.
            is_pair = str(getattr(contract, 'secType', '') or '').upper() == 'CASH'
            held = None if is_pair else self._held_quantity(getattr(contract, 'conId', 0))
            if held is not None and not (held > 0 if str(action).upper() == 'SELL' else held < 0):
                try:
                    quote = self._opening_quote_for(contract)
                except Exception as ex:
                    quote = {'usable': False, 'reason': (
                        f'the trader service could not be asked ({type(ex).__name__}: {ex})')}
                if not quote['usable']:
                    return SuccessFail.never_sent(error=(
                        f'Order #{order_id} was NOT cancelled: its market replacement would open and '
                        f'{getattr(contract, "symbol", "") or "the instrument"} has no quote it can be '
                        f'valued on - {quote["reason"]}.'))

        # Cancel parent (IB auto-cancels bracket children) and REQUIRE the cancel
        # to be accepted before placing the market order — otherwise a cancel that
        # is rejected because the limit just filled would leave both orders live
        # and double the position.
        cancel_result = self.cancel(order_id)
        if not getattr(cancel_result, 'is_success', lambda: True)():
            return SuccessFail.fail(
                error=(f'Order #{order_id}: cancel not confirmed '
                       f'({getattr(cancel_result, "error", "?")}); not placing market '
                       f'order to avoid double execution'))

        # The cancel above was only REQUESTED: the order stays `PendingCancel`
        # until the broker confirms (about 0.3 s on a quiet day). Wait for the
        # order to END before placing anything. Two reasons, both found live
        # (2026-12-08, `to-market` of a resting sell limit):
        #   * the server still counts a pending-cancel order as a working
        #     reduction, so the replacement was DEFERRED behind the very order
        #     it replaces — the limit was gone and nothing was placed;
        #   * a cancel that loses the race to a fill would otherwise leave the
        #     fill AND the market order (the double execution the comment above
        #     is about).
        # The same read picks up any fill that landed during cancellation.
        import time
        final_status = ''
        deadline = time.monotonic() + self.TO_MARKET_CANCEL_WAIT_S
        while True:
            try:
                trades_after = self._rpc.rpc(
                    return_type=dict[int, list[Trade]]
                ).get_trades()
            except Exception as ex:
                return SuccessFail.fail(error=(
                    f'Order #{order_id}: cancel requested, but its outcome could not be read '
                    f'({type(ex).__name__}: {ex}); no market order placed. Check `mmr orders`.'))
            current = (trades_after or {}).get(order_id)
            if current:
                final_status = str(getattr(getattr(current[0], 'orderStatus', None), 'status', '') or '')
                remaining = _remaining(current[0])
                if final_status == 'Filled':
                    remaining = 0.0
            if final_status in self._ENDED_ORDER_STATUSES:
                break
            if time.monotonic() >= deadline:
                return SuccessFail.fail(error=(
                    f'Order #{order_id}: cancel requested but not confirmed by the broker within '
                    f'{self.TO_MARKET_CANCEL_WAIT_S:g}s (status {final_status or "unknown"}); no market '
                    f'order placed, to avoid executing twice. Check `mmr orders`, then `mmr close` or retry.'))
            time.sleep(0.2)
        if remaining <= 0:
            return SuccessFail.fail(
                error=f'Order #{order_id} filled during cancellation; nothing left to convert')

        # Build execution spec and re-place the remaining quantity as market
        from trader.trading.proposal import ExecutionSpec
        if stop_price:
            spec = ExecutionSpec(order_type='MARKET', exit_type='STOP_LOSS', stop_loss_price=stop_price)
        else:
            spec = ExecutionSpec(order_type='MARKET')

        # The replacement belongs to whoever owned the order it replaces. It
        # used to be stamped 'to_market', which is its own owner class at the
        # placement chokepoint: the operator's own protective stop on the same
        # position was then "owned elsewhere" and the replacement was DEFERRED
        # behind it instead of displacing it as a `sell --market` would.
        from trader.trading.order_reference import split_order_reference
        owner = split_order_reference(str(getattr(order, 'orderRef', '') or ''))[0] or 'global'
        return consume(
            self._rpc.rpc(return_type=SuccessFail[list[Trade]]).place_expressive_order(
                contract=contract,
                action=action,
                quantity=remaining,
                execution_spec=spec.to_dict(),
                algo_name=owner,
            )
        )

    # ------------------------------------------------------------------
    # Trade Proposals
    # ------------------------------------------------------------------

    def _proposal_store(self):
        """Lazy-init ProposalStore from config duckdb_path."""
        if not hasattr(self, '_prop_store'):
            cfg = self._container.config()
            duckdb_path = cfg.get('duckdb_path', '')
            if not duckdb_path:
                raise ValueError("duckdb_path not configured")
            from trader.data.proposal_store import ProposalStore
            self._prop_store = ProposalStore(duckdb_path)
        return self._prop_store

    def _proposal_ttl(self):
        """PENDING-proposal TTL from trader.yaml ``proposal_ttl_hours`` (default 24h; <=0 disables)."""
        from trader.data.proposal_expiry import proposal_ttl, proposal_ttl_from_config
        container = getattr(self, '_container', None)
        if container is None:
            return proposal_ttl(None)  # no config: the (safe) default, never "disabled"
        return proposal_ttl_from_config(container.config() or {})

    def expire_stale_proposals(self, older_than_hours: Optional[float] = None,
                               dry_run: bool = False) -> dict:
        """Expire PENDING proposals older than the TTL (or ``older_than_hours``).

        Returns ``{'ttl', 'expired': [...], 'stale_approved': [...], 'dry_run'}``;
        each entry is ``{id, symbol, action, created}``. Stale APPROVED rows are
        reported only — they may have a live order at the broker.
        """
        from trader.data.proposal_expiry import describe_ttl, proposal_ttl
        ttl = proposal_ttl(older_than_hours) if older_than_hours is not None else self._proposal_ttl()
        store = self._proposal_store()

        def _row(p):
            return {'id': p.id, 'symbol': p.symbol, 'action': p.action,
                    'created': str(p.created_at), 'status': p.status}
        expired = store.expire_stale(ttl, dry_run=dry_run)
        return {'ttl': describe_ttl(ttl), 'dry_run': dry_run,
                'expired': [_row(p) for p in expired],
                'stale_approved': [_row(p) for p in store.stale_approved(ttl)]}

    def _get_portfolio_state(self):
        """Build a PortfolioState snapshot. Gracefully degrades if trader_service unavailable.

        Per-source failures are recorded on ``state.rpc_errors`` and logged rather
        than silently swallowed — callers (e.g. ``session_status``) surface them so
        consumers can distinguish "account is empty" from "the RPC call failed".
        """
        return self._portfolio_state_with_currencies()[0]

    def _portfolio_state_with_currencies(self, *, reporting: bool = False) -> tuple:
        """``(state, base_currency, pnl_currencies)`` — the state plus what
        currency its numbers are in.

        ``base_currency`` is the currency IB reports NetLiquidation in ('' when
        the account values could not be read or carry none): the unit of
        net_liquidation, gross_position_value and available_funds.
        ``pnl_currencies`` is the sorted set of currencies summed into
        ``state.daily_pnl``: the base currency alone when every position's PnL
        was converted to it (IB reports each in its instrument's currency),
        those of the instruments when that could not be done, or None when the
        portfolio could not be read.
        """
        from trader.trading.position_sizing import PortfolioState
        state = PortfolioState()
        base_currency = ''
        pnl_currencies: Optional[List[str]] = None
        try:
            acct_vals = consume(self._rpc.rpc(return_type=dict).get_account_values())
            if acct_vals:
                base_currency = str((acct_vals.get('NetLiquidation') or {}).get('currency', '') or '')
                state.net_liquidation = float(acct_vals.get('NetLiquidation', {}).get('value', 0))
                state.gross_position_value = float(acct_vals.get('GrossPositionValue', {}).get('value', 0))
                state.available_funds = float(acct_vals.get('AvailableFunds', {}).get('value', 0))
                # We successfully READ the account value, so percentage caps are
                # meaningful and a non-positive value means a genuinely worthless
                # account. Left False on the exception path below, where the
                # sizer must keep its flat-base offline fallback instead.
                state.net_liquidation_evaluable = True
        except Exception as e:
            logger.warning('get_account_values RPC failed: %s', e)
            state.rpc_errors.append(f'account_values: {type(e).__name__}: {e}')

        try:
            portfolio_df = self.portfolio()
            pnl_currencies = []
            if portfolio_df is not None and not portfolio_df.empty:
                state.position_count = _held_count(portfolio_df)
                if 'currency' in portfolio_df.columns:
                    pnl_currencies = sorted({str(c or '') or 'UNKNOWN'
                                             for c in portfolio_df['currency']})
                else:
                    pnl_currencies = ['UNKNOWN']
                if 'dailyPNL' in portfolio_df.columns:
                    col = portfolio_df['dailyPNL']
                    # .sum() skips NaN, so a position whose PnL subscription is
                    # missing counts as 0 and the daily-loss circuit breaker
                    # under-fires. Surface the gap so daily_pnl isn't trusted as
                    # a hard floor when incomplete.
                    nan_count = int(col.isna().sum())
                    state.daily_pnl = float(col.sum())
                    if nan_count:
                        state.rpc_errors.append(
                            f'daily_pnl incomplete: {nan_count} position(s) missing PnL '
                            f'(subscription gap) — daily-loss limit may under-count')
                    if base_currency and 'currency' in portfolio_df.columns:
                        # The limit it is compared with is in the account's currency.
                        try:
                            earned = [(float(pnl), str(ccy or '')) for pnl, ccy in zip(col, portfolio_df['currency'])
                                      if pnl == pnl and pnl != 0]
                            if any(ccy != base_currency for _, ccy in earned):
                                rates = self._fx_rates()
                                state.daily_pnl_unconverted = state.daily_pnl
                                state.daily_pnl = float(sum(self._to_base(pnl, ccy, rates) for pnl, ccy in earned))
                            pnl_currencies = [base_currency]
                        except Exception as e:
                            state.daily_pnl_unconverted = None
                            state.rpc_errors.append(
                                f'daily_pnl is not converted to {base_currency} ({e}) — the daily-loss '
                                f'limit is compared with the plain sum')
        except Exception as e:
            logger.warning('portfolio() RPC failed: %s', e)
            state.rpc_errors.append(f'portfolio: {type(e).__name__}: {e}')

        try:
            # Reports can ask the connected service for the scalar alone.
            # Proposal creation still reads the store it is about to write.
            value = None
            if reporting:
                try:
                    value = self._rpc.rpc(return_type=float).get_pending_proposal_value()
                except AttributeError:
                    pass  # compatibility with older service adapters
                except (ConnectionError, TimeoutError) as e:
                    # No service to ask: the store beside this process has them.
                    logger.info('pending proposals are read from the local store: %s', e)
            if type(value) in (int, float):
                state.pending_proposal_value = float(value)
            else:
                # Never use the default 50-row listing limit for exposure.
                pending = self._proposal_store().query(status='PENDING', limit=None)
                state.pending_proposal_value = sum(
                    p.amount for p in pending if p.amount is not None and p.amount == p.amount
                )
        except Exception as e:
            logger.warning('proposal_store query failed: %s', e)
            state.rpc_errors.append(f'proposal_store: {type(e).__name__}: {e}')

        return state, base_currency, pnl_currencies

    def session_status(self) -> dict:
        """Return position sizing config, portfolio state, capacity, and recommended sizes.

        Amounts are in the ACCOUNT BASE CURRENCY, including every key with the
        historical ``_usd`` suffix; the result says which currency that is
        (``base_currency``, and ``currency`` in each block that carries
        amounts). ``portfolio.daily_pnl`` is labelled separately: it is the
        plain sum when a rate is missing — see ``label_session_currency``.
        """
        from trader.trading.position_sizing import PositionSizingConfig, PositionSizer
        config = PositionSizingConfig.load()
        state, base_currency, pnl_currencies = self._portfolio_state_with_currencies(reporting=True)
        summary = PositionSizer(config, _gate_daily_loss_limit()).session_summary(state)
        refused = self.refused_for_want_of_permission()
        return {**label_session_currency(summary, base_currency, pnl_currencies), **({'not_permitted': [in_words(each) for each in refused]} if refused else {})}

    def refused_for_want_of_permission(self, days: int = 60) -> List[Refused]:
        """What IB did not let this account open of late (``trader.trading.not_permitted``). Of the stored proposals; empty where they cannot be read."""
        try:
            since = dt.datetime.now() - dt.timedelta(days=days)
            return refused_for_want_of_permission(each for each in self._proposal_store().query(limit=500) if each.created_at is None or each.created_at >= since)
        except Exception as ex:                 # noqa: BLE001 - a report, and no order waits for it
            logging.debug('what IB refused of late could not be read: %s: %s', type(ex).__name__, ex)
            return []

    def reconcile(self) -> dict:
        """Report-only broker-truth reconciliation. Requires trader_service.

        Returns a divergence report comparing recent proposals + current
        positions against live IB open-orders / executions / positions. Places
        or cancels nothing.
        """
        return consume(self._rpc.rpc(return_type=dict).reconcile_with_broker())

    def risk_report(self, history_cache=None, *, portfolio_df=None) -> dict:
        """Generate a portfolio risk report. Requires trader_service for portfolio data.

        ``history_cache``: optional ``portfolio_risk.CorrelationHistoryCache``
        shared across calls by long-lived callers (the web dashboard) so the
        daily-close history behind correlation clustering is not re-read from
        DuckDB on every call. Default None reads fresh, as before.

        Raises ``ValueError`` naming NetLiquidation when the account row
        carries no number (one of IBKR's "no value" markers included): every
        percentage in the report is a share of that value.
        """
        from trader.trading.portfolio_risk import PortfolioRiskAnalyzer
        cfg = self._container.config()
        duckdb_path = cfg.get('duckdb_path', '')
        history_duckdb_path = cfg.get('history_duckdb_path', '') or duckdb_path

        if portfolio_df is None:
            portfolio_df = self.portfolio()
        positions = portfolio_df.to_dict('records') if portfolio_df is not None and not portfolio_df.empty else []

        # Convert each position's marketValue to the account base currency before
        # the analyzer compares it against NetLiquidation (base). The analyzer is
        # currency-agnostic — it just needs every value in the same currency — so
        # we normalise here. Preserves sign (shorts stay negative).
        fx_rates = self._fx_rates()
        for p in positions:
            p['marketValue'] = self._to_base(
                float(p.get('marketValue', 0) or 0), p.get('currency', ''), fx_rates)

        # Let RPC failures propagate — silently defaulting net_liq to 0 makes
        # every exposure %/HHI/group-budget number wrong without signaling why.
        acct_vals = consume(self._rpc.rpc(return_type=dict).get_account_values())
        net_liq = 0.0
        if acct_vals:
            # Read as the server reads it. A row that carries no number - one
            # of IBKR's "no value" markers included, which float() believed as
            # an account worth 2,147,483,647 - is not a balance of anything:
            # every weight, the HHI and each group's share would be computed
            # against it and nothing would look concentrated.
            _net_liq_text = acct_vals.get('NetLiquidation', {}).get('value', 0)
            _net_liq = account_money(_net_liq_text)
            if _net_liq is None:
                raise ValueError(
                    f'{_net_liquidation_unreadable(_net_liq_text)}; the report\'s '
                    f'percentages cannot be computed without the account\'s value')
            net_liq = _net_liq

        analyzer = PortfolioRiskAnalyzer(duckdb_path, history_duckdb_path,
                                         history_cache=history_cache)
        gs, no_groups = None, ''
        try:
            gs = self._group_store(report=True)
        except Exception as ex:
            no_groups = f'{type(ex).__name__}: {ex}'

        # A currency pair is no position at IBKR: only the balances have it.
        cash, no_cash = None, ''
        try:
            cash = self.account_cash()
        except Exception as ex:
            no_cash = f'{type(ex).__name__}: {ex}'

        report = analyzer.analyze(positions, net_liq, group_store=gs, groups_unavailable=no_groups, cash=cash, cash_unavailable=no_cash)
        out = report.to_dict()
        # Values in the report are account-base-currency (positions are FX-
        # converted before analysis); say which currency that is.
        out['currency'] = str(((acct_vals or {}).get('NetLiquidation', {}) or {}).get('currency', '') or '')
        return out

    def _account_day(self) -> Optional[dict]:
        """The day of the whole account as trader_service states it; None where it does not, or does not answer."""
        told = (self.link_status() or {}).get('account_day')
        return dict(told) if isinstance(told, dict) else None

    def portfolio_snapshot(self, *, portfolio_df=None) -> dict:
        """Compact portfolio snapshot for LLM loop monitoring.

        Returns a small JSON object with just the key metrics an LLM needs
        to decide whether to dig deeper: total value, daily P&L, position count,
        and the top movers (biggest daily % changes). Requires trader_service.

        ``net_liquidation`` and ``exposure_pct`` are None, with the reason in
        ``warnings``, when the account's NetLiquidation row carries no number
        (one of IBKR's "no value" markers: ``ib_compat.account_money``).
        ``daily_pnl`` is None while a position's day P&L has not been reported
        (after a reconnect: until its subscription answers), ``total_value``
        and ``exposure_pct`` while a position is not valued - ``warnings``
        names the positions, and their own figures in ``movers`` are None.

        ``daily_pnl`` is the day of what is HELD: a position that was closed
        today is not in it. ``account_day`` is the whole account's (see
        ``status``), and None while it is not known.
        """
        import math

        if portfolio_df is None:
            portfolio_df = self.portfolio()
        if portfolio_df is None:
            raise ValueError('Portfolio is unavailable')

        def reported(value) -> Optional[float]:
            number = float('nan') if value is None else float(value)
            return number if math.isfinite(number) else None

        acct_vals = consume(self._rpc.rpc(return_type=dict).get_account_values())
        nl = (acct_vals or {}).get('NetLiquidation', {}) or {}
        # Read as the server reads it: None when the row carries no number
        # (one of IBKR's "no value" markers, text that is not a number). No
        # row at all is an unknown balance, including a cash-only account.
        net_liq: Optional[float] = account_money(nl.get('value'))
        base_ccy = str(nl.get('currency', '') or '')

        # Positions are valued in their own currency (USD stocks in a CAD
        # account); totals and exposure must be in the account base currency
        # or they are meaningless (2026-11-05: exposure 13.7% vs the true
        # 19.2%). Missing FX makes the totals unavailable, never "rate 1".
        warnings: list = []
        if net_liq is None:
            warnings.append(f'{_net_liquidation_unreadable(nl.get("value", 0))}; '
                            f'net_liquidation and exposure_pct omitted')
        try:
            fx = self._fx_rates() if not portfolio_df.empty else {}
        except Exception as ex:
            fx = {}
            warnings.append(f'FX rates unavailable ({ex}); base-currency totals omitted')

        total_value: Optional[float] = 0.0
        daily_pnl: Optional[float] = 0.0
        no_value: List[str] = []            # positions IB has not valued yet
        no_pnl: List[str] = []              # positions whose day P&L has not been reported
        closed_no_pnl: List[str] = []       # rows of size zero (closed names) without one
        movers: List[Dict[str, Any]] = []
        for _, row in portfolio_df.iterrows():
            symbol = str(row.get('symbol', '') or '?')
            closed = row.get('position') == 0
            mv = 0.0 if closed else reported(row.get('marketValue'))
            dp = reported(row.get('dailyPNL'))
            ccy = str(row.get('currency', '') or '')
            if mv is None:
                no_value.append(symbol)
            if dp is None:
                (closed_no_pnl if closed else no_pnl).append(symbol)
            if total_value is not None and daily_pnl is not None:
                try:
                    total_value += abs(self._to_base(mv or 0.0, ccy, fx))
                    daily_pnl += self._to_base(dp or 0.0, ccy, fx)
                except ValueError as ex:
                    warnings.append(f'{row.get("symbol", "?")}: {ex}; base-currency totals omitted')
                    total_value = daily_pnl = None

            # Daily % move relative to the PRIOR value (value - today's P&L);
            # dividing by today's value overstated losses (ONDS -16.5% vs -14.1%).
            # Of a closed name the prior value is not known: from its row of
            # size zero any loss reads -100%.
            change_pct: Optional[float] = None
            if mv is not None and dp is not None and not closed:
                prior = abs(mv - dp)
                change_pct = round((dp / prior) if prior > 0 else 0.0, 4)
            movers.append({
                'symbol': row.get('symbol', ''),
                'change_pct': change_pct,
                'daily_pnl': round(dp, 2) if dp is not None else None,
                'value': round(abs(mv), 2) if mv is not None else None,
                'currency': ccy,
            })

        def named(symbols: List[str]) -> str:
            return ', '.join(symbols[:10]) + (f' and {len(symbols) - 10} more' if len(symbols) > 10 else '')

        if no_value:
            total_value = None
            warnings.append(f'{len(no_value)} position(s) not valued yet ({named(no_value)}); '
                            f'total_value and exposure_pct omitted')
        if no_pnl:
            daily_pnl = None
            warnings.append(f'{len(no_pnl)} position(s) with no day P&L reported yet ({named(no_pnl)}); '
                            f'daily_pnl omitted')
        if closed_no_pnl:
            warnings.append(f'{len(closed_no_pnl)} closed name(s) with no day P&L reported '
                            f'({named(closed_no_pnl)}); not in daily_pnl')

        # Sort by absolute change — biggest movers first, the unknown last
        movers.sort(key=lambda m: -1.0 if m['change_pct'] is None else abs(m['change_pct']), reverse=True)

        exposure_pct = ((total_value / net_liq)
                        if (total_value is not None and net_liq is not None and net_liq > 0) else None)

        out = {
            'currency': base_ccy,
            'total_value': round(total_value, 2) if total_value is not None else None,
            'net_liquidation': round(net_liq, 2) if net_liq is not None else None,
            'daily_pnl': round(daily_pnl, 2) if daily_pnl is not None else None,
            'account_day': self._account_day(),
            'position_count': _held_count(portfolio_df),
            'exposure_pct': round(exposure_pct, 4) if exposure_pct is not None else None,
            'movers': movers[:10],  # top 10 by absolute change; value/daily_pnl in each row's currency
            # Every other command states percent: -0.0274 beside them read as three hundredths of one.
            'pct_unit': 'fractions: -0.0274 is -2.74%',
            'timestamp': dt.datetime.now().astimezone().isoformat(timespec='seconds'),
        }
        if warnings:
            out['warnings'] = sorted(set(warnings))
        return out

    def portfolio_diff(self) -> dict:
        """Compare the current portfolio with each position's stored baseline.

        Returns {changed, new, removed, unchanged_count, prev_timestamp,
        timestamp}. First call returns all positions as 'new' (no baseline
        exists). A position is 'changed' when its value is more than 0.5% from
        its baseline or its quantity differs.

        A position is an instrument of an account (its conId, not its ticker:
        two listings can share one); a row of size zero - a name that was
        closed - is none. The baseline belongs to the account trader_service
        is on: another account's, or one written before baselines named theirs,
        is not compared with, and everything is new.

        The baseline is per position and advances ONLY when that position is
        reported (as new or changed): an unchanged position keeps the value it
        was last reported at, so a move that arrives in steps smaller than the
        threshold accumulates and is reported once it crosses it. ``prev_value``
        is therefore the last reported value, and each changed entry carries
        ``baseline_timestamp`` (when that was); ``prev_timestamp`` remains the
        time of the previous call. A value IB has not reported yet is None and
        is listed as a change without moving the baseline.
        """
        import math
        from trader.data.duckdb_store import DuckDBObjectStore

        portfolio_df = self.portfolio()
        cfg = self._container.config()
        duckdb_path = cfg.get('duckdb_path', '')

        account = self.account()

        def rounded(value) -> Optional[float]:
            number = float('nan') if value is None else float(value)
            return round(number, 2) if math.isfinite(number) else None

        # Build current snapshot as 'account/conId' -> {symbol, conId, value, daily_pnl, position}
        current = {}
        if portfolio_df is not None and not portfolio_df.empty:
            for _, row in portfolio_df.iterrows():
                pos = float(row.get('position', 0) or 0)
                if pos == 0:
                    continue
                value = rounded(row.get('marketValue'))
                con_id = int(row.get('conId') or 0)
                current[f"{row.get('account', '')}/{con_id}"] = {
                    'symbol': str(row.get('symbol', '') or ''),
                    'conId': con_id,
                    'value': abs(value) if value is not None else None,
                    'daily_pnl': rounded(row.get('dailyPNL')),
                    'position': pos,
                }

        # Load previous snapshot
        prev = {}
        prev_ts = None
        if duckdb_path:
            try:
                obj_store = DuckDBObjectStore(duckdb_path)
                stored = obj_store.read('_portfolio_snapshot')
                if stored and isinstance(stored, dict) and stored.get('account') == account:
                    prev = stored.get('positions', {})
                    prev_ts = stored.get('timestamp')
            except Exception:
                pass

        # Compute diff, and the baseline the NEXT call compares against.
        #
        # A position's baseline advances only when that position was REPORTED (new
        # or changed). It used to be overwritten with the current snapshot on
        # every call, so each call compared with the one before it and a
        # position sliding 0.4% per monitoring cycle was "unchanged" for ever
        # (100.00 -> 81.84 over 50 cycles, nothing reported). Per position, not
        # per snapshot: in a real book something moves on most calls, and
        # re-baselining everything then would hide the quiet drifter again.
        now = dt.datetime.now().astimezone().isoformat(timespec='seconds')      # with its zone: a container has another one than its reader, or none
        new = []
        removed = []
        changed = []
        unchanged_count = 0
        baseline: Dict[str, dict] = {}

        def _public(record: dict) -> dict:
            return {k: v for k, v in record.items() if k != 'baseline_timestamp'}

        for key in sorted({*current, *prev}, key=lambda k: ((current.get(k) or prev[k])['symbol'], k)):
            cur = current.get(key)
            prv = prev.get(key)

            if cur and not prv:
                new.append(dict(cur))
                baseline[key] = {**cur, 'baseline_timestamp': now}
            elif prv and not cur:
                removed.append(_public(prv))
            elif cur and prv:
                # Value moved more than 0.5% from the baseline. A value that
                # appears where the baseline had none is a change, not "0%" -
                # and so is one that is not known now.
                known = cur['value'] is not None
                if not known:
                    pct_change = math.inf
                elif prv['value']:
                    pct_change = abs(cur['value'] - prv['value']) / prv['value']
                else:
                    pct_change = math.inf if cur['value'] > 0 or prv['value'] is None else 0.0
                measured_from = prv['baseline_timestamp']
                if pct_change > 0.005 or cur['position'] != prv['position']:
                    changed.append({
                        'symbol': cur['symbol'],
                        'conId': cur['conId'],
                        'value': cur['value'],
                        'prev_value': prv['value'],
                        'value_change': (round(cur['value'] - prv['value'], 2)
                                         if known and prv['value'] is not None else None),
                        'daily_pnl': cur['daily_pnl'],
                        'position': cur['position'],
                        'prev_position': prv['position'],
                        # prev_value is the last REPORTED value, which can be
                        # older than the previous call (prev_timestamp).
                        'baseline_timestamp': measured_from,
                    })
                    baseline[key] = ({**cur, 'baseline_timestamp': now} if known
                                     else {**prv, 'position': cur['position']})
                else:
                    unchanged_count += 1
                    # Not reported, so not re-baselined: value and position
                    # stay where they were. daily_pnl is not compared; keep
                    # it current so a later 'removed' entry shows the latest.
                    baseline[key] = {**prv, 'daily_pnl': cur['daily_pnl']}

        # Store the baseline for the next diff
        if duckdb_path:
            try:
                obj_store = DuckDBObjectStore(duckdb_path)
                obj_store.write('_portfolio_snapshot', {
                    'account': account,
                    'positions': baseline,
                    'timestamp': now,
                })
            except Exception:
                pass

        # Sort changed by absolute value change
        changed.sort(key=lambda c: math.inf if c['value_change'] is None else abs(c['value_change']), reverse=True)

        return {
            'changed': changed,
            'new': new,
            'removed': removed,
            'unchanged_count': unchanged_count,
            'prev_timestamp': prev_ts,
            'timestamp': now,
        }

    def _group_store(self, *, report=False):
        """Lazy-init PositionGroupStore from config duckdb_path."""
        if not hasattr(self, '_grp_store'):
            cfg = self._container.config()
            duckdb_path = cfg.get('duckdb_path', '')
            if not duckdb_path:
                raise ValueError("duckdb_path not configured")
            from trader.data.position_groups import PositionGroupStore
            if report:
                return PositionGroupStore(duckdb_path, report=True)
            self._grp_store = PositionGroupStore(duckdb_path)
        return self._grp_store

    def propose(
        self,
        symbol: str,
        action: str,
        quantity: Optional[float] = None,
        amount: Optional[float] = None,
        execution=None,
        reasoning: str = '',
        confidence: float = 0.0,
        thesis: str = '',
        source: str = 'manual',
        metadata: Optional[dict] = None,
        sec_type: str = 'STK',
        exchange: str = '',
        currency: str = '',
        group: str = '',
        *,
        own_quote: bool = False,
        whole_shares: bool = False,
    ) -> tuple[int, Optional[dict], Optional[dict]]:
        """Create a trade proposal. Returns (proposal_id, leverage_info, snapshot_info). No trader_service needed.

        ``whole_shares``: refuse a quantity that opens with a fraction of a
        share, which IB would refuse at approval. Set by the typed command.

        ``own_quote``: the quote recorded with the proposal, and the price its
        leverage estimate uses, is the PINNED contract's own (asked by its
        conId) and not the quote of the stock that carries the symbol. Set by
        ``propose_option``, whose contract is one option; every other caller
        gets the quote it always got (which price a non-stock proposal records
        is otherwise not decided: BUG-99).
        """
        from trader.trading.proposal import ExecutionSpec, TradeProposal
        spec = execution if isinstance(execution, ExecutionSpec) else ExecutionSpec()
        validation_errors = spec.validate()
        if validation_errors:
            raise ValueError(f'Invalid execution spec: {"; ".join(validation_errors)}')

        # Of this proposal, for what the screen says of it; no order reads them.
        self.currency_without_a_rate, self.pairs_that_price_it, self.held_at_the_proposal, self.no_quote_at_the_proposal = '', (), None, ''
        self.prices_ib_refuses: Optional[Dict[float, Between]] = None
        self.approve_will_refuse: List[str] = []
        # Refuse a malformed proposal at the door rather than at approval
        # (2026-11-05: `propose F BUY --quantity -5` and an unresolvable symbol
        # were both stored PENDING; only approve refused them).
        import math as _math
        # Normalise ONCE and store the normalised value. The check used to be
        # case-insensitive while the stored (and later transmitted) action was
        # raw, so an SDK caller's 'buy' passed here and reached the server,
        # whose `'SELL' if action == 'BUY' else 'BUY'` then built the stop and
        # take-profit children as BUYs — adding to the position they protect.
        action = str(action).strip().upper()
        if action not in ('BUY', 'SELL'):
            raise ValueError(f'action must be BUY or SELL, got {action!r}')
        for _name, _value in (('quantity', quantity), ('amount', amount)):
            if _value is None:
                continue
            if (isinstance(_value, bool) or not isinstance(_value, (int, float))
                    or not _math.isfinite(_value) or _value <= 0):
                raise ValueError(f'{_name} must be a finite positive number, got {_value!r}')
        if not str(symbol or '').strip():
            raise ValueError('symbol is required')

        # propose writes its own keys (the pinned conId, the sizing result)
        # into a COPY: the dict it was handed belongs to the caller and is
        # never modified. Written in place, one dict reused for 'AMD' and then
        # 'NVDA' carried AMD's pin into the second call, which skipped
        # resolution for it - the NVDA proposal was shown as NVDA and approval
        # placed AMD. (Shallow: only top-level keys are set below.)
        metadata = dict(metadata) if metadata is not None else {}

        # The symbol the ROW holds is the instrument's own - the catalogue's
        # or IB's - whenever one is resolved here (owner decision 24): typed
        # `EURUSD`, a pair is stored as `EUR`, which is what the server's
        # match compares with the contract that is sent (stored as typed, the
        # opening was refused at approval for its spelling). `symbol`, the
        # text the caller typed, is NOT reassigned: sizing, quotes and the
        # group registration below ask with it and its hints exactly as
        # before.
        stored_symbol = symbol

        # Resolve the contract now when trader_service is reachable: a symbol
        # that doesn't exist (or is ambiguous) is refused here, and a resolved
        # conId is pinned so approval trades exactly what was reviewed.
        if not (metadata.get('con_id') or metadata.get('conId')):
            try:
                self._rpc  # raises ConnectionError when not connected
            except ConnectionError:
                metadata['unresolved_at_propose'] = True
            else:
                try:
                    _contract = self._resolve_contract(
                        symbol, sec_type=sec_type, exchange=exchange, currency=currency)
                except ValueError as ex:
                    raise ValueError(f'cannot propose {symbol!r}: {ex}') from ex
                except Exception as ex:   # transport trouble: don't block, but say so
                    logging.warning('propose: could not resolve %s (%s); deferring to approval', symbol, ex)
                    metadata['unresolved_at_propose'] = True
                else:
                    if int(getattr(_contract, 'conId', 0) or 0) > 0:
                        metadata['con_id'] = int(_contract.conId)
                        _own = getattr(_contract, 'symbol', '')
                        if isinstance(_own, str) and _own.strip():
                            stored_symbol = _own.strip()
        if stored_symbol != symbol:
            # What the caller typed is kept beside the symbol the row holds.
            metadata['symbol_as_typed'] = symbol

        # Auto-size when neither quantity nor amount is provided
        _cached_snap = None  # reused below to avoid duplicate snapshot RPC
        # The quote that sized an OPENING that is not a stock: the proposed
        # instrument's own (decision 41). It is the one stored with the
        # proposal, as a stock's sizing quote is; it is NOT handed to the
        # exit-leg judgement below, which asks as it always did (which price
        # judges a non-stock entry's legs is BUG-99's other half and is not
        # decided: judged against its own price, an exit the SDK cannot see is
        # refused at propose - tests/test_exits_propose_cannot_see.py).
        _own_sizing_snap = None
        # Two sizing rules for an option, a future or a pair with no size (the
        # owner, 2026-12-15: "Exits keep today's size"). A blank type is not a
        # statement that the instrument is something else, and keeps the
        # stock's statements.
        #   * the position read shows a holding on the other side: the
        #     statements below run as they do for a stock - the quote asked by
        #     symbol, bars under that quote's conId - so the proposal gets
        #     exactly the size it always got. Sized on its own quote, the wide
        #     spread of nearly every option halves the amount and the minimum
        #     makes it zero: SELL with no size against 500 long options sent
        #     SELL 12 and would send nothing.
        #   * anything else - an opening, or an exit this read cannot show
        #     (it failed, it is behind the broker, there is no pin): its own
        #     quote and no bars. With no size it is stored unsized, nothing
        #     is sent, and the proposal says what to state (below).
        _own_quote = False
        _sizing_said: Optional[dict] = None
        if quantity is None and amount is None:
            _own_quote = (
                str(sec_type or '').strip().upper() not in ('', 'STK')
                and not self._entry_reduces_position(
                    metadata.get('con_id') or metadata.get('conId'), action))
            try:
                from trader.trading.position_sizing import (
                    LiquidityInfo, PositionSizingConfig, PositionSizer,
                    VolatilityInfo, compute_atr,
                )
                config = PositionSizingConfig.load()
                state = self._get_portfolio_state()
                sizer = PositionSizer(config, _gate_daily_loss_limit())

                # An exit never loses its size to the conversion of the day's
                # loss: where only the converted figure reaches the limit, an
                # entry that is not positively an opening is sized on the plain sum.
                _plain = state.daily_pnl_unconverted
                if _plain is not None and -state.daily_pnl >= sizer.effective_daily_loss_limit > -_plain:
                    _held = self._held_quantity(metadata.get('con_id') or metadata.get('conId'))
                    if _held is None or (_held > 0 if action == 'SELL' else _held < 0):
                        state.daily_pnl = _plain

                # Build liquidity info from snapshot (gracefully degrades)
                liq = None
                vol_info = None
                try:
                    if _own_quote:
                        # Its own quote, by the conId the proposal pins - the
                        # caller's or the one resolved above. `snapshot(symbol)`
                        # resolves a STOCK: an AAPL call was sized on the
                        # spread of AAPL the share, and on that share's volume
                        # and volatility. No pin (trader_service unreachable,
                        # a pin that is not a conId): no quote, and the sizer
                        # runs without liquidity as it does for any proposal
                        # whose quote cannot be had.
                        _pin = metadata.get('con_id') or metadata.get('conId')
                        if type(_pin) is int and _pin > 0:
                            _own_sizing_snap = self.snapshot(
                                _pin, exchange=exchange, currency=currency, sec_type=sec_type)
                        snap = _own_sizing_snap
                    else:
                        _cached_snap = self.snapshot(symbol, exchange=exchange, currency=currency)
                        snap = _cached_snap
                    if snap:
                        _bid = snap.get('bid', 0) or 0
                        _ask = snap.get('ask', 0) or 0
                        _last = snap.get('last', 0) or 0
                        _bid_sz = snap.get('bidSize', 0) or 0
                        _ask_sz = snap.get('askSize', 0) or 0
                        # NaN guard
                        if isinstance(_bid, float) and math.isnan(_bid): _bid = 0
                        if isinstance(_ask, float) and math.isnan(_ask): _ask = 0
                        if isinstance(_last, float) and math.isnan(_last): _last = 0
                        if isinstance(_bid_sz, float) and math.isnan(_bid_sz): _bid_sz = 0
                        if isinstance(_ask_sz, float) and math.isnan(_ask_sz): _ask_sz = 0
                        _own_quote_notes: list = []
                        try:
                            from trader.trading.position_sizing import discount_own_quotes
                            _bid, _ask, _own_quote_notes = discount_own_quotes(
                                float(_bid), float(_ask), float(_last),
                                self._own_working_limits(symbol, snap.get('conId') or metadata.get('con_id')
                                                         or metadata.get('conId')))
                            for _n in _own_quote_notes:
                                logger.info('sizing %s: %s', symbol, _n)
                        except Exception as _ex:
                            logger.debug('own-quote check skipped for %s: %s', symbol, _ex)
                        # The sizer reads a price as money (its cap by volume).
                        _in_one = snap.get('price_magnifier') or 1
                        liq = LiquidityInfo(
                            bid=_bid / _in_one, ask=_ask / _in_one, last=_last / _in_one,
                            bid_size=_bid_sz, ask_size=_ask_sz,
                        )
                        # Try to get ADV + ATR from local historical data.
                        # Not for a proposal sized on its own quote: it is
                        # sized with NO bars - not the symbol's, not those of
                        # the stock that shares it, and not its own either
                        # (decision 41: "the sizing result says no volatility
                        # data was used"; its own daily bars would scale the
                        # amount UP for a quiet series, and IB quote bars
                        # store volume 0).
                        try:
                            import datetime as _dt
                            from trader.data.duckdb_store import DuckDBDataStore
                            cfg = self._container.config()
                            # OHLCV lives in the history DB and is keyed by
                            # conId-string, not ticker. Reading the trading DB by
                            # ticker returned nothing, so ADV/ATR were always
                            # unset and the volatility + liquidity adjustments were
                            # silently inert.
                            hist_path = cfg.get('history_duckdb_path', '') or cfg.get('duckdb_path', '')
                            _conid = (_cached_snap or {}).get('conId') if _cached_snap else None
                            read_key = str(_conid) if _conid else symbol
                            if hist_path and not _own_quote:
                                ds = DuckDBDataStore(hist_path)
                                start = _dt.datetime.now() - _dt.timedelta(days=60)
                                hist = ds.read(read_key, start=start, bar_size='1 day')
                                if hist is not None and not hist.empty:
                                    # Use last 20 bars for ADV
                                    recent = hist.tail(20)
                                    if 'volume' in recent.columns:
                                        liq.avg_daily_volume = float(recent['volume'].mean())
                                    # Compute ATR for volatility-aware sizing
                                    if all(c in hist.columns for c in ('high', 'low', 'close')):
                                        atr_val = compute_atr(
                                            hist['high'].tolist(),
                                            hist['low'].tolist(),
                                            hist['close'].tolist(),
                                        )
                                        if atr_val is not None:
                                            last_price = _last or _bid or _ask or float(hist['close'].iloc[-1])
                                            vol_info = VolatilityInfo(atr=atr_val, price=last_price)
                        except Exception:
                            pass
                except Exception:
                    pass

                result = sizer.compute(
                    confidence=confidence, portfolio_state=state,
                    liquidity=liq, volatility=vol_info,
                )
                if result.amount_usd > 0:
                    amount = result.amount_usd
                    metadata['auto_sized'] = True
                    metadata['sizing_result'] = {
                        'amount': result.amount_usd,
                        'reasoning': result.reasoning,
                        'capped_by': result.capped_by,
                        'warnings': result.warnings,
                        # Whether an ATR reached the sizer. Never for a
                        # proposal sized on its own quote (no bars are read).
                        'volatility_used': vol_info is not None,
                    }
                else:
                    # The sizer blocked/zeroed the trade (e.g. at the position
                    # cap or daily-loss limit). Surface WHY rather than emitting
                    # a mysteriously unsized proposal with the reason discarded.
                    metadata['sizing_blocked'] = True
                    metadata['sizing_result'] = {
                        'amount': result.amount_usd,
                        'reasoning': result.reasoning,
                        'capped_by': result.capped_by,
                        'warnings': result.warnings,
                        'volatility_used': vol_info is not None,
                    }
                    _sizing_said = metadata['sizing_result']
            except Exception:
                pass  # Fall through — proposal will have no size, same as before
            if _own_quote and amount is None:
                # Its own quote gave no size (or the sizer could not run): the
                # proposal is stored unsized, approval sends nothing, and the
                # proposal says what to state. It may be an exit this process
                # could not see as one - hence `close`.
                metadata['sizing_result'] = dict(_sizing_said or {}, advice=UNSIZED_NON_STOCK_ADVICE)

        # Exit-leg geometry: a stop on the wrong side of the entry (or an
        # inverted bracket) is refused here rather than stored for approval.
        # Only for entries that OPEN exposure: an entry that reduces a held
        # position has its legs dropped server-side, and a closing proposal
        # must not be refused over legs that will never be placed. When the
        # position cannot be read the entry is treated as opening — refusing a
        # proposal costs a re-propose, storing a stop that fires on fill does not.
        if spec.exit_type != 'NONE' and not self._entry_reduces_position(
                metadata.get('con_id') or metadata.get('conId'), action):
            _reference = None
            if spec.order_type == 'MARKET':
                # A MARKET entry has no price of its own; judge its legs against
                # the current quote when there is one (the snapshot is reused
                # below, so this costs nothing extra). No quote = no judgement.
                # With ``own_quote`` it is no share, and none is asked for by its
                # symbol. Its own quote is read when it is stored (below), and
                # what that says of the legs is a note: an order that closes
                # what this read of the positions does not show is neither
                # refused for them nor made to wait (BUG-99).
                try:
                    if _cached_snap is None and not own_quote:
                        _cached_snap = self.snapshot(symbol, exchange=exchange, currency=currency)
                    _reference = self._reference_price(_cached_snap)
                except Exception as ex:
                    logging.debug('propose: no reference quote for %s exit check: %s', symbol, ex)
            geometry_errors = spec.validate(action=str(action).upper(), reference_price=_reference)
            if geometry_errors:
                raise ValueError(f'Invalid execution spec: {"; ".join(geometry_errors)}')

        # IB refuses a fraction of a share from an API (error 10243), and said so
        # only at approval. An order the SDK sees as a reduction is left alone.
        if (whole_shares and sec_type == 'STK' and quantity is not None and float(quantity) % 1
                and not self._entry_reduces_position(metadata.get('con_id') or metadata.get('conId'), action)):
            raise ValueError(f'{quantity:g} is not a whole number of shares, and IB takes no fraction of one from a '
                             f'program (its error 10243). State a whole number, or an amount: it is rounded down')

        proposal = TradeProposal(
            symbol=stored_symbol,
            action=action,
            quantity=quantity,
            amount=amount,
            execution=spec,
            reasoning=reasoning,
            confidence=confidence,
            thesis=thesis,
            source=source,
            metadata=metadata or {},
            sec_type=sec_type,
            exchange=exchange,
            currency=currency,
            group=group,
        )
        proposal_id = self._proposal_store().add(proposal)

        # Register group membership if specified
        if group:
            try:
                gs = self._group_store()
                if gs.get_group(group) is None:
                    # The group doesn't exist, so tagging it silently disables
                    # the budget tracking the user asked for. Surface it on the
                    # proposal instead of no-op'ing.
                    msg = (f"group {group!r} does not exist — budget tracking NOT "
                           f"applied; create it with `mmr group create {group}`")
                    logging.warning('propose: %s', msg)
                    try:
                        self._proposal_store().update_metadata(
                            proposal_id, {'group_warning': msg})
                    except Exception:
                        pass
                else:
                    # Uppercase to match how the portfolio-risk group-budget
                    # analyzer keys symbols — otherwise 'amd' vs 'AMD' silently
                    # excludes the position from its group's budget tracking.
                    gs.add_member(group, symbol.upper())
            except Exception as ex:
                logging.warning('propose: group membership registration failed '
                                'for %s/%s: %s', group, symbol, ex)

        # Attempt to capture snapshot + leverage estimate (requires trader_service, gracefully degrades)
        # Reuse snapshot from sizing if available to avoid a duplicate RPC call.
        leverage_info = None
        snapshot_info = None
        try:
            # Capture bid/ask/last at proposal time — reuse cached snapshot from sizing
            # (for a proposal sized on its own quote, that quote).
            snap = _own_sizing_snap if _own_sizing_snap is not None else _cached_snap
            # An entry that reduces a held position asks for no quote: the
            # record is all it would serve, and the request stood in front of
            # every close (an executor's included) for as long as the venue
            # took to answer - up to the partial wait when it is dark. Flat,
            # same side and unreadable all answer False, so an entry the SDK
            # cannot see as a reduction asks exactly as it did.
            opens = snap is None and not self._entry_reduces_position(
                metadata.get('con_id') or metadata.get('conId'), action)
            if opens:
                _pinned = metadata.get('con_id') or metadata.get('conId')
                try:
                    if own_quote and type(_pinned) is int and _pinned > 0:
                        snap = self.snapshot(_pinned, exchange=exchange, currency=currency, sec_type=sec_type)
                    else:
                        snap = self.snapshot(symbol, exchange=exchange, currency=currency)
                except Exception as ex:         # noqa: BLE001 - a market without live data: the rest is read all the same, and this is said
                    self.no_quote_at_the_proposal = ' '.join(str(ex).split()) or type(ex).__name__
            if snap:
                snapshot_info = {
                    'bid': snap.get('bid'),
                    'ask': snap.get('ask'),
                    'last': snap.get('last'),
                    'time': str(snap.get('time', '')),
                }
                self._proposal_store().update_metadata(proposal_id, {'snapshot': snapshot_info})
                if own_quote and opens and spec.order_type == 'MARKET' and spec.exit_type != 'NONE':
                    self.approve_will_refuse = spec.validate(action=str(action).upper(), reference_price=self._reference_price(snap))

            _pin = metadata.get('con_id') or metadata.get('conId')
            if _pin and (spec.order_type == 'LIMIT' or spec.exit_type != 'NONE') and (opens or snap is not None and not self._entry_reduces_position(_pin, action)):
                self._note_prices_between_steps(proposal_id, self._resolve_contract(_pin, sec_type=sec_type, exchange=exchange, currency=currency), spec)

            acct_vals = consume(self._rpc.rpc(return_type=dict).get_account_values())
            if acct_vals:
                # Read as the server reads it: None when the row carries no
                # number (one of IBKR's "no value" markers). There is then no
                # account value to estimate against, and no estimate is made
                # or stored - what happens when the account call fails.
                net_liq = account_money(acct_vals.get('NetLiquidation', {}).get('value', 0))
                gross_pos = float(acct_vals.get('GrossPositionValue', {}).get('value', 0))
                buying_power = float(acct_vals.get('BuyingPower', {}).get('value', 0))

                # Estimate order value using snapshot price if no limit
                snap_price = snap.get('last') or snap.get('ask') or 0 if snap else 0
                price = spec.limit_price or snap_price
                if quantity is not None:
                    from trader.trading.executioner import TradeExecutioner
                    from trader.trading.order_math import order_notional
                    valuation_contract = self._resolve_contract(
                        metadata.get('con_id', metadata.get('conId', symbol)),
                        sec_type=sec_type, exchange=exchange, currency=currency)
                    local_value, evaluable = order_notional(
                        (price,), quantity, money_multiplier(
                            TradeExecutioner._multiplier(valuation_contract),
                            self._price_magnifier_of(valuation_contract)))
                    rates = self._fx_rates() if evaluable or opens else {valuation_contract.currency: 1.0}         # an exit asks for no more than it did
                    if valuation_contract.currency not in rates:
                        self.currency_without_a_rate = valuation_contract.currency
                        self.pairs_that_price_it = PairPrices.pairs(rates, str(acct_vals.get('NetLiquidation', {}).get('currency', '') or ''), valuation_contract.currency)
                    if not evaluable:
                        raise ValueError('proposal leverage notional is unavailable')
                    order_value = self._to_base(local_value, valuation_contract.currency, rates)
                else:
                    order_value = amount or 0  # Amount is explicitly account-base currency.

                if (net_liq is not None and net_liq > 0
                        and all(math.isfinite(value) for value in (net_liq, gross_pos, order_value))):
                    current_leverage = gross_pos / net_liq
                    estimated_leverage = (gross_pos + order_value) / net_liq
                    leverage_info = {
                        'current_leverage': round(current_leverage, 2),
                        'estimated_leverage': round(estimated_leverage, 2),
                        'net_liquidation': net_liq,
                        'buying_power': buying_power,
                        'uses_margin': estimated_leverage > 1.0,
                        'currency': str(acct_vals.get('NetLiquidation', {}).get('currency', '') or ''),
                    }
                    self._proposal_store().update_metadata(proposal_id, {'leverage_estimate': leverage_info})
        except Exception:
            pass  # No trader_service connection, skip enrichment

        return proposal_id, leverage_info, snapshot_info

    def _proposal_fill_outcomes(self, props: list) -> dict:
        """``{proposal_id: fill_outcome dict}`` for EXECUTED proposals.

        One event-store read for the whole batch. EXECUTED only means the
        orders were submitted; this says whether they actually filled. An
        unreadable event store yields no entries (callers show 'unknown')
        rather than failing the listing.
        """
        executed = [p for p in props if p.status == 'EXECUTED' and p.order_ids]
        if not executed:
            return {}
        try:
            from trader.data.event_store import EventStore
            from trader.trading.proposal_outcome import events_for_proposal, fill_outcome
            cfg = self._container.config()
            store = EventStore(cfg.get('duckdb_path', ''))
            created = [p.created_at for p in executed if p.created_at]
            # A day of slack absorbs naive-timestamp zone differences between
            # the two tables; still excludes order-id reuse from older resets.
            since = (min(created) - dt.timedelta(days=1)) if created else None
            events = store.query_by_order_ids(
                [o for p in executed for o in p.order_ids], since=since)
        except Exception as ex:
            logger.warning('proposal fill outcome unavailable: %s', ex)
            return {}
        out = {}
        for p in executed:
            # The per-proposal bounds (its own creation less a day; the next
            # submission under the same order number), by the one rule
            # reconcile reads the same journal through. The intent id is the
            # one approve sent its orders under.
            intent_id = str((p.metadata or {}).get('client_intent_id') or f'proposal:{p.id}')
            mine = events_for_proposal(events, p.order_ids, p.created_at, intent_id)
            qty = p.quantity if (p.quantity is not None and p.quantity == p.quantity) else None
            # The proposal's action names the entry side: bracket / stop legs
            # trade the other side and are not fills of the proposal.
            out[p.id] = fill_outcome(mine, p.order_ids, qty, action=p.action)
        return out

    def pending_duplicates(self, proposal_id: int) -> List[dict]:
        """The OTHER proposals still open for approval that trade the same
        instrument on the same side as ``proposal_id``, oldest first.

        The same instrument is the same pinned conId - two listings can share
        a ticker - or, when either proposal has no pin, the same symbol and
        security type. A report: ``propose`` does not ask it and refuses
        nothing because of it.
        """
        store = self._proposal_store()
        pending = store.query(status='PENDING', limit=None)
        this = next((p for p in pending if p.id == proposal_id), None)
        if this is None:
            return []
        expired = {p.id for p in store.expire_stale(self._proposal_ttl(), dry_run=True)}

        def same_instrument(other) -> bool:
            pins = [(p.metadata or {}).get('con_id') for p in (this, other)]
            if all(pins):
                return str(pins[0]) == str(pins[1])
            return (this.symbol, this.sec_type) == (other.symbol, other.sec_type)

        return [{'proposal_id': p.id, 'action': p.action, 'symbol': p.symbol, 'quantity': p.quantity,
                 'amount': p.amount, 'created_at': str(p.created_at or ''), 'source': p.source}
                for p in reversed(pending)
                if p.id not in expired and p.id != this.id and p.action == this.action and same_instrument(p)]

    def opens_beyond_holding(self, proposal_id: int) -> Optional[dict]:
        """What of a proposal is no exit: ``{'held', 'opens'}`` for a SELL of
        more than is held (or of something not held at all), and for a BUY of
        more than the short it covers. ``opens`` is the part beyond the
        position, None when the proposal states no quantity.

        None: every part of it reduces, it is an ordinary purchase, or the
        position is not known. A report for the one who reviews it: approval
        judges the opening part by itself, and nothing is refused here.
        """
        proposal = self._proposal_store().get(proposal_id)
        if proposal is None:
            return None
        pinned = proposal.metadata or {}
        held = self.held_at_the_proposal = self._held_quantity(pinned.get('con_id') or pinned.get('conId'))
        if held is None:
            return None
        selling = str(proposal.action or '').upper() == 'SELL'
        quantity = proposal.quantity
        if held == 0 or (held < 0) == selling:
            # Nothing on the other side to reduce: a purchase is the ordinary
            # case, a sale is a short.
            return {'held': held, 'opens': quantity} if selling else None
        beyond = (quantity or 0) - abs(held)
        return {'held': held, 'opens': beyond} if beyond > 0 else None

    def proposals(self, status: Optional[str] = None, limit: int = 50) -> pd.DataFrame:
        """List proposals. No trader_service needed.

        Stale PENDING rows are expired first, so a listing never offers a
        proposal that approve would refuse.
        """
        try:
            self._proposal_store().expire_stale(self._proposal_ttl())
        except Exception as ex:
            logging.warning('proposal expiry sweep failed: %s', ex)
        props = self._proposal_store().query(status=status, limit=limit)
        if not props:
            return pd.DataFrame()

        outcomes = self._proposal_fill_outcomes(props)
        rows = []
        for p in props:
            # Build concise size column: "100 sh" or "$5,000"
            kind = str(p.sec_type or '').strip().upper()
            is_option = kind in _CHAIN_SEC_TYPES
            if p.quantity is not None and p.quantity == p.quantity:  # not NaN
                size = figure_in_full(p.quantity) + (
                    ' ct' if is_option or kind == 'FUT' else '' if kind in ('CASH', 'CRYPTO') else ' sh')
            elif p.amount is not None and p.amount == p.amount:
                size = f'{figure_in_full(p.amount)} (base ccy)'      # never a '$': the account may be in any currency
            else:
                size = '-'

            # Build concise order description: "MKT" or "LMT @165"
            order = 'MKT' if p.execution.order_type == 'MARKET' else f'LMT @{figure_in_full(p.execution.limit_price)}'

            # Compact exit type
            exit_abbrev = {'NONE': '-', 'BRACKET': 'BKT', 'TRAILING_STOP': 'TSL', 'STOP_LOSS': 'SL'}
            exit_label = exit_abbrev.get(p.execution.exit_type, p.execution.exit_type[:3])

            # Compact timestamp — full detail in `proposals show N`
            created = p.created_at.strftime('%m/%d %H:%M') if p.created_at else ''

            row = {
                'id': p.id,
                'symbol': p.symbol,
                'action': p.action,
                'size': size,
                'order': order,
                'exit': exit_label,
                'conf': f'{p.confidence:.0%}' if p.confidence else '-',
                'created': created,
                'reasoning': p.reasoning or '',
            }
            if is_option:
                # Which contract of the chain, as the proposal STATES it (the
                # listing checks nothing: `proposals show N` asks IB).
                row['contract'] = self.stated_option(p) or 'not stated'
            elif kind == 'FUT':
                row['contract'] = self.stated_future(p) or 'month not stated'
            # Always present so the JSON schema doesn't depend on the filter.
            row['status'] = p.status
            # EXECUTED = submitted. `outcome` says whether it actually filled
            # (filled / partially_filled / cancelled_unfilled / rejected /
            # working / unknown); None for proposals that never executed.
            if p.status == 'EXECUTED':
                row['outcome'] = outcomes.get(p.id, {}).get('outcome', 'unknown')
            else:
                row['outcome'] = None
            # Include leverage warning if available
            leverage = p.metadata.get('leverage_estimate')
            if leverage and leverage.get('uses_margin'):
                row['margin'] = f"{leverage['estimated_leverage']:.1f}x"
            rows.append(row)
        if any('contract' in row for row in rows):
            for row in rows:
                row.setdefault('contract', '')
        return pd.DataFrame(rows)

    def proposal_detail(self, proposal_id: int) -> Optional[dict]:
        """Get full proposal detail as dict. No trader_service needed."""
        p = self._proposal_store().get(proposal_id)
        return self._detail_of(p, self._pin_review(p)) if p else None

    def pending_proposal_details(self, checks: Dict[int, tuple]) -> Dict[int, Any]:
        """``{id: proposal_detail}`` of every PENDING proposal, for a page that is
        drawn again every few seconds. One read of the store.

        ``checks`` is the caller's memory of what each pinned conId was found
        to be, so that the catalogue - and IB, for an option - is not asked
        about an unchanged proposal at every drawing. An entry is used only
        for a row equal in EVERY field to the one it was made for, for at most
        ``REVIEW_CHECK_TTL_S``; a check that could not be made is not kept.
        Everything else in a detail comes from the row as just read. A
        proposal that cannot be described holds the exception instead.
        """
        details: Dict[int, Any] = {}
        kept: Dict[int, tuple] = {}
        for p in self._proposal_store().query(status='PENDING', limit=None):
            if p.id is None:
                continue
            try:
                row, until, review = checks.get(p.id, ('', 0.0, {}))
                if row != repr(p) or time.monotonic() >= until:
                    review, until = self._pin_review(p), time.monotonic() + REVIEW_CHECK_TTL_S
                if not check_was_not_made(review['con_id_check']):
                    kept[p.id] = (repr(p), until, review)
                details[p.id] = self._detail_of(p, review)
            except Exception as ex:
                details[p.id] = ex
        checks.clear()
        checks.update(kept)
        return details

    def _pin_review(self, p) -> dict:
        """What the conId approval is pinned to IS, asked now and never read from
        the metadata: ``con_id``, ``con_id_check`` and, for an option, ``contract``."""
        review: Dict[str, Any] = {}
        review['con_id'], review['con_id_check'] = self._pinned_conid_review(p)
        # An option: the pin is checked against IB's own answer for the
        # expiration, strike and right the proposal states (no universe holds
        # an option, so the catalogue check above can only say "not checked"),
        # and the contract IB confirmed is shown in words.
        option_review = self._option_pin_review(p)
        if option_review is not None:
            review['con_id_check'], review['contract'] = option_review
        future_review = self._future_pin_review(p)
        if future_review is not None:
            review['con_id_check'], review['contract'] = future_review
        return review

    def _detail_of(self, p, review: dict) -> dict:
        detail = {
            'id': p.id,
            'symbol': p.symbol,
            'action': p.action,
            'quantity': p.quantity,
            'amount': p.amount,
            # `currency` is the instrument's. An amount is a notional in the
            # ACCOUNT's base currency, sized through its FX rate (audit B5.13).
            'amount_currency': 'account base currency',
            'currency': getattr(p, 'currency', None),
            # As it was stated (`--exchange`), None where it was not: of two listings in one currency nothing else here says which was meant.
            'exchange': getattr(p, 'exchange', None) or None,
            'sec_type': p.sec_type,
            'order_type': p.execution.order_type,
            'limit_price': p.execution.limit_price,
            'exit_type': p.execution.exit_type,
            'take_profit_price': p.execution.take_profit_price,
            'stop_loss_price': p.execution.stop_loss_price,
            'trailing_stop_percent': p.execution.trailing_stop_percent,
            'trailing_stop_amount': p.execution.trailing_stop_amount,
            'tif': p.execution.tif,
            'outside_rth': p.execution.outside_rth,
            'good_till_date': p.execution.good_till_date,
            'allow_overnight': p.execution.allow_overnight,
            'reasoning': p.reasoning,
            'confidence': p.confidence,
            'thesis': p.thesis,
            'source': p.source,
            'metadata': p.metadata,
            'status': p.status,
            'created_at': p.created_at,
            'updated_at': p.updated_at,
            'order_ids': p.order_ids,
            'rejection_reason': p.rejection_reason,
            'group': p.group,
        }
        # The conId approval is pinned to, and what that conId was found to be
        # (``_pin_review``).
        detail.update(review)
        if p.status == 'EXECUTED':
            detail['fill'] = self._proposal_fill_outcomes([p]).get(
                p.id, {'outcome': 'unknown', 'filled_quantity': None,
                       'avg_fill_price': None, 'exit_filled_quantity': None,
                       'exit_avg_fill_price': None, 'orders': {}})

        # Include snapshot from metadata if present
        snapshot = p.metadata.get('snapshot')
        if snapshot:
            detail['snapshot_bid'] = snapshot.get('bid')
            detail['snapshot_ask'] = snapshot.get('ask')
            detail['snapshot_last'] = snapshot.get('last')
            detail['snapshot_time'] = snapshot.get('time')

        # Include leverage estimate from metadata if present
        leverage = p.metadata.get('leverage_estimate')
        if leverage:
            detail['leverage_current'] = leverage.get('current_leverage')
            detail['leverage_estimated'] = leverage.get('estimated_leverage')
            detail['uses_margin'] = leverage.get('uses_margin', False)

        # ---- Phase 2 trusted/untrusted surface split ----------------------
        # The flat keys above stay for back-compat. These sub-dicts group the
        # SAME data by trust so an approver (human or fresh-context agent) can
        # visually separate server-recomputed facts from proposer-supplied
        # text. TRUSTED = re-resolved/re-priced/re-sized at approval time
        # (approve() re-resolves the contract, re-prices, re-sizes) — the only
        # fields the approval DECISION keys on. UNTRUSTED = proposer-controlled:
        # reasoning, thesis, source, and the ENTIRE metadata dict (metadata is
        # passed straight from the caller; even metadata['snapshot'] /
        # 'leverage_estimate' / 'sizing_result' are only conditionally written
        # and must not be acted on as instruction). The FRESH portfolio-risk
        # report and whatIf leverage the approver should consult are recomputed
        # at approval, not stored here.
        # EVERY ExecutionSpec field is listed (here and in the flat keys
        # above): approve sends the whole spec, so a field missing from this
        # block is sent without having been shown. allow_overnight - whether
        # an opening limit may trade in the thin overnight session - was that
        # field; tests/test_propose_review_surface.py holds the block to
        # dataclasses.fields(ExecutionSpec), so the next one cannot be
        # forgotten. The pinned conId lives in metadata, which is
        # proposer-supplied (see `untrusted` below) and which any writer of
        # the store can merge into while the row is PENDING: it is shown here
        # WITH `con_id_check`, what the local catalogue says that conId is at
        # the moment this block is built (owner decision 24). A conId alone
        # would be a number nobody checked whenever propose could not check
        # it, or the key arrived later.
        detail['trusted'] = {
            'symbol': p.symbol,
            'con_id': detail['con_id'],
            'con_id_check': detail['con_id_check'],
            **({'contract': detail['contract']} if 'contract' in detail else {}),
            'action': p.action,
            'quantity': p.quantity,
            'amount': p.amount,
            'amount_currency': 'account base currency',
            'sec_type': p.sec_type,
            'exchange': getattr(p, 'exchange', None),
            'currency': getattr(p, 'currency', None),
            'order_type': p.execution.order_type,
            'limit_price': p.execution.limit_price,
            'exit_type': p.execution.exit_type,
            'take_profit_price': p.execution.take_profit_price,
            'stop_loss_price': p.execution.stop_loss_price,
            'trailing_stop_percent': p.execution.trailing_stop_percent,
            'trailing_stop_amount': p.execution.trailing_stop_amount,
            'tif': p.execution.tif,
            'outside_rth': p.execution.outside_rth,
            'good_till_date': p.execution.good_till_date,
            'allow_overnight': p.execution.allow_overnight,
            'group': p.group,
            'status': p.status,
        }
        detail['untrusted'] = {
            'reasoning': p.reasoning,
            'thesis': p.thesis,
            'source': p.source,
            'metadata': p.metadata,
        }

        return detail

    def _pinned_conid_review(self, proposal) -> tuple:
        """``(con_id, con_id_check)`` for the review block of ``proposal``.

        ``con_id`` is the pin as stored - the value approval reads - or None.
        ``con_id_check`` is computed here, from the local catalogue, and never
        read from a flag in the metadata (a flag is proposer-supplied text):

          * ``'names <stored symbol>'`` - the catalogue resolves that conId to
            exactly one instrument, and the stored symbol names it;
          * ``'DIFFERS: conId <n> is <symbol> <secType> <currency>'`` - it
            resolves to another instrument;
          * ``'not checked: ...'`` - the conId is in no local universe, or the
            catalogue could not be asked (no trader_service);
          * ``'not an integer'`` - the pin is not a conId at all (approval
            looks such a pin up as a TICKER);
          * None - there is no pin.
        """
        metadata = proposal.metadata if isinstance(proposal.metadata, dict) else {}
        pin = metadata.get('con_id', metadata.get('conId'))
        if pin is None:
            return None, None
        if type(pin) is not int or pin <= 0:
            return pin, 'not an integer'
        try:
            rows = consume(self._rpc.rpc(return_type=list[SecurityDefinition]).resolve_symbol(pin, '', '', ''))
            listings = self._dedupe_venue_duplicates(
                [row for row in (rows or []) if getattr(row, 'conId', None) == pin])
        except Exception as ex:
            return pin, f'not checked: the local catalogue could not be asked what conId {pin} is ({ex})'
        if not listings:
            return pin, f'not checked: conId {pin} is in no local universe'
        named = [row for row in listings if names_instrument(
            proposal.symbol, getattr(row, 'symbol', ''), getattr(row, 'localSymbol', ''),
            getattr(row, 'secType', ''), getattr(row, 'currency', ''))]
        if len(listings) == 1 and named:
            return pin, f'names {proposal.symbol}'
        other = next((row for row in listings if row not in named), listings[0])
        return pin, (f"DIFFERS: conId {pin} is {getattr(other, 'symbol', '')} "
                     f"{getattr(other, 'secType', '')} {getattr(other, 'currency', '')}")

    # ------------------------------------------------------------------
    # One option contract: named by its terms, pinned by its conId
    # ------------------------------------------------------------------

    @staticmethod
    def option_terms(expiration: Any, strike: Any, right: Any) -> tuple:
        """``(expiration 'YYYY-MM-DD', strike float, right 'C' | 'P')`` or ValueError.

        The three things that name one contract of a chain. An expiration is a
        calendar date written YYYY-MM-DD; a strike is a finite positive
        number; a right is C / CALL or P / PUT in any case.
        """
        text = str(expiration or '').strip()
        try:
            day = dt.datetime.strptime(text, '%Y-%m-%d').date()
        except ValueError:
            raise ValueError(f'an option expiration is a date written YYYY-MM-DD, got {expiration!r}') from None
        if (isinstance(strike, bool) or not isinstance(strike, (int, float))
                or not math.isfinite(strike) or strike <= 0):
            raise ValueError(f'an option strike is a finite positive number, got {strike!r}')
        side = {'C': 'C', 'CALL': 'C', 'P': 'P', 'PUT': 'P'}.get(str(right or '').strip().upper())
        if side is None:
            raise ValueError(f'an option right is C (call) or P (put), got {right!r}')
        return day.isoformat(), float(strike), side

    @staticmethod
    def option_words(symbol: str, expiration: str, strike: float, right: str) -> str:
        """``F 2026-12-24 12.5 C`` - the terms as every message here writes them."""
        return f'{symbol} {expiration} {strike:g} {right}'

    @classmethod
    def stated_option(cls, proposal) -> Optional[str]:
        """The contract of the chain a proposal STATES, in words. None for a proposal that
        is no option, or whose terms are missing or unusable: nothing is checked here."""
        if str(proposal.sec_type or '').strip().upper() not in _CHAIN_SEC_TYPES:
            return None
        try:
            terms = proposal.metadata['option']
            return cls.option_words(proposal.symbol, *cls.option_terms(
                terms.get('expiration'), terms.get('strike'), terms.get('right')))
        except Exception:
            return None

    @staticmethod
    def stated_future(proposal) -> Optional[str]:
        """``MET 2027-01`` for a proposal of a future that STATES its month, else None: nothing is checked here."""
        stated = proposal.metadata.get('future') if isinstance(proposal.metadata, dict) else None
        month = _dashed(stated.get('month')) if isinstance(stated, dict) else ''
        return f'{proposal.symbol} {month}' if month and str(proposal.sec_type or '').strip().upper() == 'FUT' else None

    def _option_definitions(self, symbol: str, expiration: str, strike: float, right: str,
                            currency: str = 'USD', trading_class: str = '',
                            sec_type: str = 'OPT') -> List[SecurityDefinition]:
        """IB's definitions of the option with exactly these terms, one per conId."""
        asked = Contract(
            symbol=str(symbol), secType=sec_type, exchange='SMART', currency=currency or 'USD',
            lastTradeDateOrContractMonth=expiration.replace('-', ''), strike=strike, right=right,
            tradingClass=trading_class or '')
        found = consume(self._rpc.rpc(return_type=list[SecurityDefinition]).resolve_contract(asked)) or []
        options = [row for row in found
                   if type(getattr(row, 'conId', None)) is int and row.conId > 0
                   and str(getattr(row, 'secType', '')).upper() == sec_type.upper()]
        return self._dedupe_venue_duplicates(options)

    def option_contract(self, symbol: str, expiration: str, strike: float, right: str,
                        currency: str = 'USD', trading_class: str = '') -> SecurityDefinition:
        """IB's definition of ONE option contract, or ValueError.

        Exactly one conId has to answer to the terms. None is "no such
        contract"; several (an adjusted series beside the standard one) is
        refused naming each, with its trading class and multiplier, so that
        the caller names the class: nothing is picked.
        """
        expiration, strike, right = self.option_terms(expiration, strike, right)
        words = self.option_words(symbol, expiration, strike, right)
        found = self._option_definitions(symbol, expiration, strike, right, currency, trading_class)
        if not found:
            from trader.tools.chain import ALL_END_THE_SESSION_BEFORE
            raise ValueError(f'IB knows no option {words} in {currency or "USD"}'
                             + (f' of trading class {trading_class}' if trading_class else '')
                             + f': `mmr options expirations {symbol}` lists the expirations'
                             + (', and IB names these by their last trading day, the session before' if symbol.upper() in ALL_END_THE_SESSION_BEFORE else ''))
        if len(found) != 1:
            listed = '; '.join(
                f'conId {row.conId} (trading class {getattr(row, "tradingClass", "") or "?"}, '
                f'multiplier {getattr(row, "multiplier", "") or "?"})' for row in found)
            raise ValueError(f'{words} is more than one contract at IB - {listed}. '
                             f'Name one by its trading class (--trading-class)')
        return found[0]

    def propose_option(
        self,
        symbol: str,
        action: str,
        expiration: str,
        strike: float,
        right: str,
        quantity: float,
        execution=None,
        reasoning: str = '',
        confidence: float = 0.0,
        thesis: str = '',
        source: str = 'manual',
        metadata: Optional[dict] = None,
        currency: str = 'USD',
        trading_class: str = '',
        group: str = '',
    ) -> tuple[int, Optional[dict], Optional[dict]]:
        """Propose an order in ONE option contract. Returns what ``propose`` returns.

        The way to open (or close) an option while ``require_proposal_approval``
        is on: ``buy_option`` / ``sell_option`` are direct orders. The contract
        is resolved at IB NOW - trader_service has to be reachable - and its
        conId is pinned, so approval trades the contract that was reviewed;
        ``proposal_detail`` asks IB again and shows whether the pin is the
        option these terms name.

        Narrow on purpose:
          * ``quantity`` is a whole number of CONTRACTS and has to be stated:
            an option is not sized from an amount or by the position sizer
            (its own quote sizes nearly every option to nothing), and one
            contract is ``multiplier`` units of the underlying;
          * no exit legs: a bracket or stop on an option entry would be
            judged against the stock's price (BUG-99). Exit with a proposal
            of the other side, or ``mmr close``.
        """
        from trader.trading.proposal import ExecutionSpec
        spec = execution if isinstance(execution, ExecutionSpec) else ExecutionSpec()
        if spec.exit_type != 'NONE':
            raise ValueError(
                f'an option proposal carries no exit legs (got {spec.exit_type}): its stop or target would be '
                f'judged against the price of the stock, not of the option. Propose the entry alone')
        if (isinstance(quantity, bool) or not isinstance(quantity, (int, float))
                or not math.isfinite(quantity) or quantity <= 0 or float(quantity) != math.floor(quantity)):
            raise ValueError(f'an option proposal states a whole number of contracts, got {quantity!r}')
        expiration, strike, right = self.option_terms(expiration, strike, right)
        symbol = str(symbol or '').strip().upper()
        if not symbol:
            raise ValueError('symbol is required')
        try:
            self._rpc
        except ConnectionError as ex:
            raise ValueError(
                f'an option proposal needs trader_service: the contract is resolved at IB when it is proposed '
                f'({ex})') from ex
        definition = self.option_contract(symbol, expiration, strike, right, currency, trading_class)
        stated = dict(metadata) if metadata is not None else {}
        # The pin and the terms are this method's: a caller's own keys of
        # those names do not replace what IB has just answered.
        stated['con_id'] = int(definition.conId)
        stated['option'] = {
            'expiration': expiration, 'strike': strike, 'right': right,
            'multiplier': str(getattr(definition, 'multiplier', '') or ''),
            'trading_class': str(getattr(definition, 'tradingClass', '') or ''),
        }
        return self.propose(
            symbol=str(getattr(definition, 'symbol', '') or symbol), action=action, quantity=float(quantity),
            execution=spec, reasoning=reasoning, confidence=confidence, thesis=thesis, source=source,
            metadata=stated, sec_type='OPT', exchange='',
            currency=str(getattr(definition, 'currency', '') or currency or 'USD'), group=group,
            own_quote=True)

    def _future_pin_review(self, proposal) -> Optional[tuple]:
        """``(con_id_check, contract)`` for the proposal of a FUTURE whose pinned conId IB could be
        asked for, else None. A name is not a contract: MES has five, and a reviewer was shown
        `MES · conId N`. The words are IB's of the conId approval trades, never the proposal's."""
        metadata = proposal.metadata if isinstance(proposal.metadata, dict) else {}
        pin = metadata.get('con_id', metadata.get('conId'))
        if str(getattr(proposal, 'sec_type', '') or '').strip().upper() != 'FUT' or type(pin) is not int or pin <= 0:
            return None
        try:
            found = consume(self._rpc.rpc(return_type=list[SecurityDefinition]).resolve_contract(Contract(conId=pin))) or []
        except Exception as ex:
            logger.warning('proposal #%s: IB could not be asked what conId %s is: %s', proposal.id, pin, ex)
            return None
        row = next((row for row in found if row.conId == pin), None)
        if row is None:
            return f'DIFFERS: IB knows no contract with conId {pin}', None
        if str(row.secType).upper() != 'FUT' or str(row.symbol).upper() != str(proposal.symbol).upper():
            return f'DIFFERS: conId {pin} is {self._listing_text(row)}', None
        month, stated = _dashed(row.contractMonth), self.stated_future(proposal)
        if stated is not None and stated != f'{proposal.symbol} {month}':
            return f'DIFFERS: the proposal states {stated} and conId {pin} is {self._listing_text(row)}', None
        return (f'names {proposal.symbol} {month}',
                f'{proposal.symbol} {month} (last trade {_dashed(row.lastTradeDateOrContractMonth)}), '
                f'{row.multiplier or "?"} per contract, {row.currency}')

    def _option_pin_review(self, proposal) -> Optional[tuple]:
        """``(con_id_check, contract)`` for an OPTION proposal, else None.

        The proposal's metadata states an expiration, a strike and a right;
        metadata is proposer-supplied text, so nothing is believed from it.
        IB is asked which contract those terms name, and the answer is
        compared with the pin approval will trade:

          * ``'names F 2026-12-24 12.5 C'`` and ``contract`` in words (with
            IB's multiplier and currency) - IB names exactly the pinned conId;
          * ``'DIFFERS: ...'``, ``contract`` None - IB names another conId,
            several, or none;
          * ``'not checked: ...'``, ``contract`` None - IB could not be asked,
            or the proposal states no usable terms or pin.
        """
        if str(getattr(proposal, 'sec_type', '') or '').strip().upper() not in _CHAIN_SEC_TYPES:
            return None
        metadata = proposal.metadata if isinstance(proposal.metadata, dict) else {}
        pin = metadata.get('con_id', metadata.get('conId'))
        terms = metadata.get('option')
        if pin is None:
            return None, None
        if type(pin) is not int or pin <= 0:
            return 'not an integer', None
        if not isinstance(terms, dict):
            return (f'not checked: the proposal states no expiration, strike and right for conId {pin}', None)
        try:
            expiration, strike, right = self.option_terms(
                terms.get('expiration'), terms.get('strike'), terms.get('right'))
        except ValueError as ex:
            return f'not checked: {ex}', None
        sec_type = str(proposal.sec_type).strip().upper()
        currency = str(getattr(proposal, 'currency', '') or 'USD')
        words = self.option_words(proposal.symbol, expiration, strike, right)
        trading_class = str(terms.get('trading_class') or '') if isinstance(terms.get('trading_class'), str) else ''
        try:
            found = self._option_definitions(
                proposal.symbol, expiration, strike, right, currency, trading_class, sec_type)
        except Exception as ex:
            return f'not checked: IB could not be asked which contract {words} is ({ex})', None
        if not found:
            return f'DIFFERS: IB knows no option {words} in {currency}; the pinned conId {pin} is not it', None
        con_ids = [row.conId for row in found]
        if con_ids != [pin]:
            return (f'DIFFERS: {words} is conId {con_ids[0] if len(con_ids) == 1 else con_ids} at IB, '
                    f'not the pinned {pin}'), None
        multiplier = str(getattr(found[0], 'multiplier', '') or '').strip()
        kind = 'call' if right == 'C' else 'put'
        contract = (f'{words} ({kind}), '
                    + (f'{multiplier} per contract' if multiplier else 'multiplier not stated by IB')
                    + f', {str(getattr(found[0], "currency", "") or currency)}')
        return f'names {words}', contract

    def reject(self, proposal_id: int, reason: str = '') -> bool:
        """Reject a proposal. No trader_service needed for PENDING rows.

        A stale APPROVED row (a claimed approval that never reached a terminal
        state — e.g. #74, APPROVED since 2026-07-27) can be retired too, but
        only with NO broker evidence: no recorded order ids, nothing under its
        intent in the trader's journal and no working IB order whose orderRef
        names this proposal. That check needs trader_service; without it, or
        with evidence, this refuses (raises ValueError) — reconcile against the
        broker first.
        """
        store = self._proposal_store()
        p = store.get(proposal_id)
        if not p:
            return False
        if p.status == 'APPROVED':
            if p.order_ids:
                raise ValueError(f'proposal #{proposal_id} is APPROVED with broker order ids '
                                 f'{p.order_ids} — reconcile (`mmr orders`, `mmr reconcile`) instead')
            # The intent this proposal was (or would have been) submitted under.
            # approve() uses metadata['client_intent_id'] when a strategy set
            # one; looking only for 'proposal:<id>' missed every executor
            # proposal, and as a substring it also matched proposal:123 for #12.
            from trader.trading.order_reference import split_order_reference
            intent_id = str(p.metadata.get('client_intent_id') or f'proposal:{proposal_id}')
            try:
                # The server's durable view first: its journal survives a
                # restart, the in-memory book below does not.
                snapshot = self.execution_snapshot(intent_id=intent_id)
            except Exception as ex:
                raise ValueError(f'proposal #{proposal_id} is APPROVED; cannot verify there is no '
                                 f'broker order without trader_service ({ex})') from ex
            if isinstance(snapshot, dict):
                known = [int(o.get('orderId', 0) or 0) for o in (snapshot.get('orders') or [])
                         if isinstance(o, dict)]
                fills = snapshot.get('executions') or []
                # With no order on record for the intent the trader lists every
                # execution in its journal, whoever it belongs to. They are this
                # proposal's only when the trader reserved an order for it.
                if not known and not (snapshot.get('intent_claim') or {}).get('reserved_orders'):
                    if snapshot.get('journal_healthy') is False:
                        raise ValueError(f'proposal #{proposal_id} is APPROVED; cannot verify there is no broker '
                                         "order: the trader's order journal is not healthy (`mmr status`)")
                    if snapshot.get('journal_healthy') is True:
                        fills = []
                if known or fills:
                    raise ValueError(
                        f'proposal #{proposal_id} has broker evidence under intent {intent_id!r} '
                        f'(orders {known}, {len(fills)} execution(s)) — it was submitted; '
                        f'reconcile it (`mmr orders`, `mmr reconcile`) instead of failing it')
            try:
                trades = consume(self._rpc.rpc(return_type=dict[int, list[Trade]]).get_trades()) or {}
            except Exception as ex:
                raise ValueError(f'proposal #{proposal_id} is APPROVED; cannot verify there is no '
                                 f'working broker order without trader_service ({ex})') from ex
            for trade_list in trades.values():
                for t in trade_list or []:
                    ref = str(getattr(getattr(t, 'order', None), 'orderRef', '') or '')
                    status = str(getattr(getattr(t, 'orderStatus', None), 'status', '') or '')
                    try:
                        order_intent = split_order_reference(ref)[1]
                    except Exception:
                        order_intent = ''
                    # A FILLED order is the strongest evidence there is, not
                    # the absence of it: a timed-out approve that filled could
                    # be marked FAILED.
                    if (order_intent == intent_id or ref == intent_id) and status not in (
                            'Cancelled', 'ApiCancelled', 'Inactive'):
                        kind = 'FILLED' if status == 'Filled' else 'working'
                        raise ValueError(f'proposal #{proposal_id} has a {kind} broker order '
                                         f'{t.order.orderId} ({status}) — cancel or reconcile it first')
            why = reason or 'operator: stale APPROVED claim with no broker evidence'
            return store.try_transition(proposal_id, 'APPROVED', 'FAILED', rejection_reason=why)
        # Atomic CAS so a concurrent approve/reject race resolves cleanly instead
        # of raising on a same-status no-op.
        return store.try_transition(
            proposal_id, 'PENDING', 'REJECTED', rejection_reason=reason)

    @staticmethod
    def _lost_final_transition(store, proposal_id: int, order_ids, wanted: str) -> None:
        """approve's last compare-and-swap found the row no longer APPROVED.

        The order(s) are at the broker; the proposal ledger does not show
        them. Reads the row once and says so at ERROR - it used to be silent.
        Writes nothing (a terminal row is immutable).

        A REPORT, and nothing but: what approve answers is decided by its
        caller exactly as it was before this line existed. So the read is
        guarded. Raised from here, a store that cannot be read at this moment
        would reach approve's own handler and turn its reply into an UNKNOWN
        failure - a different answer, on account of a log line.

        So is the list of order ids (BUG-344). It was built as an argument of
        the log call: a reduction whose ``order_ids`` was ``None`` raised
        there and the trader's PARTIAL answer became that same UNKNOWN. What
        is not a list or a tuple is printed as it is."""
        try:
            row = store.get(proposal_id)
            status = row.status if row is not None else 'missing'
        except Exception as ex:
            status = f'unreadable ({type(ex).__name__}: {ex})'
        try:
            ids = list(order_ids) if isinstance(order_ids, (list, tuple)) else repr(order_ids)
        except Exception as ex:
            ids = f'unreadable ({type(ex).__name__})'
        logger.error(
            'proposal #%s: order(s) %s were submitted, but the proposal is %s, not APPROVED, and could not be '
            'marked %s - another writer changed the row while the order was in flight. The proposal ledger '
            'does not show these orders: reconcile them against the broker (`mmr orders`, `mmr reconcile`)',
            proposal_id, ids, status, wanted)

    @staticmethod
    def _recorded_request(store, proposal_id: int) -> Optional[dict]:
        """The request the first attempt of this approval recorded, for a
        repeat to send again (BUG-345); None when there is none.

        The record is a protection for the repeat and never a condition of
        it: a store that cannot be read at this moment is said at ERROR and
        answers None, and the repeat is then built from the proposal as it
        always was. Raised from here it would withhold a repeated close that
        is sent today."""
        try:
            record = store.submission_request(proposal_id)
            return record if isinstance(record, dict) else None
        except Exception as ex:
            logger.error(
                'proposal #%s: the record of the request its approval sent could not be read (%s: %s) - the '
                'repeat is built from the proposal as a first attempt is', proposal_id, type(ex).__name__, ex)
            return None

    @staticmethod
    def _record_request(store, proposal_id: int, request: dict, first_attempt: bool) -> None:
        """Record what this approval is about to send, once (BUG-345).

        Guarded for the same reason as the read: a record that cannot be
        written is said at ERROR and the request leaves as it always did. A
        repeat then finds no record and is built from the proposal."""
        try:
            store.record_submission_request(proposal_id, request, first_attempt=first_attempt)
        except Exception as ex:
            logger.error(
                'proposal #%s: the request its approval sends could not be recorded (%s: %s) - a repeat of this '
                'approval will be built from the proposal as it reads then', proposal_id, type(ex).__name__, ex)

    def approve(self, proposal_id: int, approver_key: Optional[str] = None,
                resume: bool = False) -> SuccessFail:
        """Approve and execute a proposal. REQUIRES trader_service.

        ``approver_key`` is the out-of-band secret for the server-side notional
        tier (Phase 2). It is forwarded to ``place_expressive_order`` and only
        matters when the trader_service has a non-zero
        ``approver_required_above_usd`` AND the server-recomputed order notional
        exceeds it. When None, it falls back to the ``MMR_APPROVER_KEY`` env var
        (the canonical source), then to '' (feature-off / below-threshold path).
        The auto-executor never sets it and stays below threshold, so it is
        unaffected."""
        from trader.trading.proposal import ProposalStatus

        store = self._proposal_store()
        proposal = store.get(proposal_id)
        if not proposal:
            return SuccessFail.fail(error=f'Proposal #{proposal_id} not found')
        resuming = proposal.status == 'APPROVED' and resume
        if proposal.status != 'PENDING' and not resuming:
            return SuccessFail.fail(error=f'Proposal #{proposal_id} is {proposal.status}, not PENDING')

        # Expiry: a PENDING proposal past proposal_ttl_hours carries stale
        # prices/sizing. Expire it (CAS, so a racing approver is unaffected)
        # and refuse; the server re-checks the same rule before opening.
        from trader.data.proposal_expiry import describe_ttl, is_expired
        _ttl = self._proposal_ttl()
        if not resuming and is_expired(proposal.created_at, dt.datetime.now(), _ttl):
            store.expire_stale(_ttl)
            # A proposal with no creation time is expired by that rule too (it
            # cannot be shown to be fresh), and it has no time to print: the
            # sentence below raised a TypeError out of approve, after the row
            # had been expired (BUG-347). It gets the same refusal, in the
            # words of the store's own sweep.
            aged = (f'created {proposal.created_at:%Y-%m-%d %H:%M}, '
                    f'older than proposal_ttl_hours ({describe_ttl(_ttl)})'
                    if proposal.created_at else
                    f'PENDING with no created_at (proposal_ttl_hours {describe_ttl(_ttl)})')
            return SuccessFail.fail(
                error=f'Proposal #{proposal_id} expired: {aged}. Re-propose with current prices.')

        # Atomically claim the proposal. This is a compare-and-swap on the DB row
        # (UPDATE ... WHERE status='PENDING'), so if a second process — the LLM
        # loop and a human, or two `approve --all` shells — races us, exactly one
        # wins and the loser aborts here instead of placing a duplicate live order.
        if not resuming and not store.try_transition(proposal_id, 'PENDING', 'APPROVED'):
            return SuccessFail.fail(
                error=f'Proposal #{proposal_id} was already claimed by another approver')

        # A REPEAT of an approval sends the request the first attempt sent
        # (BUG-345). Four things in a request come from the proposal's
        # free-form metadata - the conId, the owner label, the order's
        # identity and, for an amount-sized proposal, the size - and any
        # writer of the store can merge into that while the row is APPROVED.
        # Rebuilt from a changed identity, the repeat of BUY 40 whose reply was
        # lost is a SECOND BUY 40 under another intent id; rebuilt with another
        # owner label or size it is "another payload", which the trader refuses
        # and which was then filed FAILED / never sent beside the first order.
        # So the first attempt records what it sends in a column of its own,
        # which update_metadata cannot reach (further down, just before
        # transport), and a repeat reads that record here and not the metadata
        # for those four (the size of a proposal that states a quantity stays
        # that reviewed quantity). With no record - the claimer never reached
        # transport, it claimed before the record existed, or the record
        # cannot be read at this moment - the repeat is built as before: an
        # exit is never withheld for want of one.
        recorded = self._recorded_request(store, proposal_id) if resuming else None

        placement_started = False
        receipt_obj = None
        outcome = None
        order_ids = []
        # The working exits the trader says this placement cancelled; taken as
        # soon as its reply arrives, beside the receipt, for whichever reply is
        # built from here on (BUG-343).
        replaced: list = []
        # ... and what it says about an exit that went out smaller than asked
        # (BUG-206), taken the same way and for the same replies.
        cuts: list = []
        try:
            contract = self._resolve_contract(
                recorded['con_id'] if recorded is not None
                else proposal.metadata.get('con_id', proposal.metadata.get('conId', proposal.symbol)),
                sec_type=proposal.sec_type,
                exchange=proposal.exchange, currency=proposal.currency,
            )

            # Determine quantity. The size is the REVIEWED one: the quantity
            # column, or the whole-share sizing of the reviewed amount below.
            # metadata['submission_quantity'] is this function's own record of
            # what an attempt sent (written just before transport, further
            # down), and it lives in the untrusted metadata blob: propose
            # stores caller metadata verbatim and update_metadata merges any
            # key into a PENDING row, so read first it sent 5000 for a
            # proposal reviewed as 1. It is read back in the one case where it
            # says something the columns do not: the RESUME of an amount-sized
            # proposal, which must repeat the quantity the earlier attempt
            # sized and not size the amount again at another price - and since
            # BUG-345 only when that attempt left no record of its request (a
            # claim made by a build that kept none). With a record, the
            # quantity such a repeat sends is the one recorded. A proposal
            # that states a quantity sends that reviewed quantity, on a first
            # attempt and on a repeat alike, as before.
            qty = proposal.quantity
            if qty is None and recorded is not None:
                qty = recorded['quantity']
            elif qty is None and resuming:
                qty = proposal.metadata.get('submission_quantity')
            if qty is None and proposal.amount is not None:
                import math
                # WHOSE quote the amount becomes shares on (owner decision 7,
                # "openings only"; BUG-64). Three answers about the entry:
                #
                # * it positively does NOT reduce a position - the positions
                #   read answered: flat, or held on the entry's own side. It
                #   is an opening, and it is sized only on a quote the SERVER
                #   calls usable (its clock, its recorded loss of market
                #   data, its setting), read and judged in ONE call, the
                #   prices taken from the quote that was judged. Otherwise
                #   nothing is sent and the proposal ends as an amount that
                #   cannot be sized ends: FAILED, never sent, with the reason.
                #   A limit BUY sized here is read against no quote by the
                #   server, so nothing behind this line would stop it;
                # * it REDUCES a position (the broker position is on the other
                #   side), or
                # * the position is NOT KNOWN (the read failed, or a row has
                #   no usable size) - it may be a close:
                #   the lines below, exactly as they were - the same
                #   ``get_snapshot`` call, sized on the quote as it is. The
                #   server judges whatever part it then classifies as opening.
                held = self._held_quantity(getattr(contract, 'conId', 0))
                reduces = held is not None and (
                    held > 0 if str(proposal.action).upper() == 'SELL' else held < 0)
                if held is not None and not reduces:
                    quote = self._opening_quote_for(contract)
                    if not quote['usable']:
                        store.update_status(proposal_id, 'FAILED')
                        return SuccessFail.never_sent(error=(
                            f'Proposal #{proposal_id}: {getattr(contract, "symbol", "") or proposal.symbol} '
                            f'has no quote an opening can be sized on - {quote["reason"]}. '
                            f'Re-propose when it trades.'))
                    snap = {'last': quote.get('last'), 'ask': quote.get('ask'), 'bid': quote.get('bid')}
                else:
                    ticker = consume(
                        self._rpc.rpc(return_type=Ticker).get_snapshot(contract, False)
                    )
                    snap = {
                        'last': getattr(ticker, 'last', float('nan')),
                        'ask': getattr(ticker, 'ask', float('nan')),
                        'bid': getattr(ticker, 'bid', float('nan')),
                    }
                # Pick the first valid (non-NaN, positive) price
                price = None
                for key in ('last', 'ask', 'bid'):
                    val = snap.get(key)
                    if val and isinstance(val, (int, float)) and not math.isnan(val) and val > 0:
                        price = val
                        break
                if not price:
                    store.update_status(proposal_id, 'FAILED')
                    return SuccessFail.never_sent(error='Could not determine price for quantity calculation')
                # Convert the instrument price to the account BASE currency before
                # dividing, so `amount` (a base-currency notional target) yields
                # the correct quantity for a foreign instrument. Without this, a
                # base amount was divided by a foreign price directly — e.g. an
                # AUD-priced ASX name sized as if the price were in the base
                # currency, over/under-sizing by the FX factor. Missing FX
                # refuses sizing; it is never an implicit rate of one.
                _cur = getattr(contract, 'currency', '') or proposal.currency or ''
                # (An opening in a currency the account holds none of: IB's last price of the pair is its rate.)
                _price_base = self._to_base(price, _cur, self._rates_of_an_opening(contract, proposal.action)
                                            if held is not None and not reduces else self._fx_rates())
                # Contract multiplier (OPT/FUT: e.g. 100) scales notional per
                # contract — an option at $5 premium with multiplier 100 costs
                # $500/contract, not $5. Without this, `amount` was divided by the
                # bare premium and over-sized by the multiplier (100x). Stocks/forex
                # report no multiplier → default 1.
                from trader.trading.executioner import TradeExecutioner
                # ... over the price magnifier: 126.45 for a share in London is
                # pence, and `amount` was divided by it as if it were pounds.
                _mult = money_multiplier(TradeExecutioner._multiplier(contract), self._price_magnifier_of(contract))
                from trader.trading.order_math import whole_shares_for_notional
                try:
                    qty = whole_shares_for_notional(
                        proposal.amount, _price_base if _price_base > 0 else price,
                        _mult)
                except ValueError as ex:
                    store.try_transition(proposal_id, 'APPROVED', 'FAILED')
                    return SuccessFail.never_sent(
                        error=(
                            f'Proposal #{proposal_id}: amount {proposal.amount} at '
                            f'price {price} yields no valid whole-share quantity ({ex})'
                        ),
                        exception=ex,
                    )

            if qty is None or qty <= 0:
                store.update_status(proposal_id, 'FAILED')
                # An option, future or pair that propose could not size on its
                # own quote: the reply says what to state instead. The marker
                # is the proposal's; the words are this module's (metadata is
                # free-form text and is never repeated into a reply).
                _said = (proposal.metadata or {}).get('sizing_result')
                _advised = isinstance(_said, dict) and bool(_said.get('advice'))
                return SuccessFail.never_sent(
                    error='No valid quantity or amount specified'
                          + (f': {UNSIZED_NON_STOCK_ADVICE}' if _advised else ''))

            # A bracket whose stop is on no price step is refused leg by leg: the entry stays behind and nobody knows what became
            # of it (2026-12-28). A repeat sends what the first attempt sent.
            if not resuming and (refused := self._an_opening_at_no_price(contract, proposal)):
                store.update_status(proposal_id, 'FAILED')
                return SuccessFail.never_sent(error=f'Proposal #{proposal_id}: nothing was sent. {refused}. Propose again with prices on a step.')

            # The order-placement RPC is the one call where a client-side
            # timeout is genuinely ambiguous: the request may already be
            # executing on trader_service. We must NOT mark such a proposal
            # FAILED (terminal, immutable) — that would tell the operator the
            # trade never happened while a live order fills. Only a *clean*
            # failure (explicit reject, or a send that never left the client)
            # is safe to record as FAILED.
            # Strategy-originated proposals (auto-executor sets
            # metadata['strategy']) tag the order with the strategy name —
            # it flows through orderRef into ORDER_FILLED.strategy_name, so
            # fills are attributable per strategy (`mmr strategies pnl`,
            # live-vs-backtest comparison). Manual proposals stay 'proposal'.
            algo_name = (recorded['algo_name'] if recorded is not None
                         else str(proposal.metadata.get('strategy') or 'proposal'))
            intent_id = (recorded['client_intent_id'] if recorded is not None
                         else str(proposal.metadata.get('client_intent_id') or f'proposal:{proposal_id}'))
            resolved_approver_key = (
                approver_key if approver_key is not None
                else os.environ.get('MMR_APPROVER_KEY')) or ''
            # Persist the exact sized payload before transport. An ambiguous
            # retry must not re-size an amount at a different market price.
            store.update_metadata(proposal_id, {'submission_quantity': float(qty),
                                                 'con_id': int(contract.conId)})
            # ... and the request itself, once, where no metadata merge can
            # change it: what a repeat of this approval will send (BUG-345).
            # The metadata keys above stay what they were - the rebalancer
            # reads the quantity that was sent from them.
            if recorded is None:
                self._record_request(store, proposal_id, {
                    'con_id': int(contract.conId), 'quantity': float(qty),
                    'algo_name': algo_name, 'client_intent_id': intent_id}, first_attempt=not resuming)
            placement_started = True
            try:
                result = consume(
                    self._rpc.rpc(return_type=SuccessFail[list[Trade]]).place_expressive_order(
                        contract=contract,
                        action=proposal.action,
                        quantity=float(qty),
                        execution_spec=proposal.execution.to_dict(),
                        algo_name=algo_name,
                        approver_key=resolved_approver_key,
                        client_intent_id=intent_id,
                        proposal_id=proposal_id,
                    )
                )
            except TimeoutError as ex:
                # Ambiguous: order may be live. Leave the proposal APPROVED so a
                # reconciliation pass / the operator can resolve it against the
                # broker, and surface the uncertainty loudly.
                return SuccessFail.fail(
                    error=(
                        f'Proposal #{proposal_id}: order submission timed out — status UNKNOWN. '
                        f'The order may be live on the broker. Left APPROVED (not FAILED); '
                        f'reconcile with `mmr orders` / `mmr portfolio` before re-approving. ({ex})'
                    ),
                    exception=ex,
                )
            except Exception as ex:
                # A transport exception alone does not prove that a request
                # was never received. Keep the durable claim for reconciliation.
                return SuccessFail.fail(error=f'UNKNOWN: proposal #{proposal_id}: {ex}', exception=ex)

            # Keep observed receipt evidence available if later bookkeeping
            # fails. Neither IDs nor submitted quantities establish a fill.
            receipt_obj = result.obj
            outcome = getattr(result, 'execution_outcome', None)
            # Naming them is a REPORT: it may not decide what approve answers
            # (BUG-344). The field is taken only when it is a list or a tuple
            # of lines. Copied with list() where the success reply is built -
            # after the row had been marked EXECUTED, inside this block - a
            # field holding the number 5 raised, and a placed and recorded
            # order was answered "UNKNOWN: could not record the submission
            # result". Anything else names nothing, and is said once.
            named = getattr(result, 'warnings', None)
            if isinstance(named, (list, tuple)):
                replaced = list(named)
            elif named:
                logger.warning(
                    'proposal #%s: the reply to its placement names the working exits it replaced as %r, which '
                    'is not a list - read as naming none. What approve answers does not depend on it; look at '
                    '`mmr orders` for a protective order that is no longer working',
                    proposal_id, named)
            cuts = self._cut_of(result)
            if result.is_success():
                if result.obj:
                    for t in result.obj:
                        oid = getattr(t, 'orderId', None) or getattr(getattr(t, 'order', None), 'orderId', None)
                        if oid:
                            order_ids.append(oid)
                # Terminal proposal metadata is immutable. Save the actual
                # split outcome while APPROVED, then commit the terminal state.
                if isinstance(outcome, dict):
                    store.update_metadata(proposal_id, {'submission_outcome': outcome})
                if not store.try_transition(proposal_id, 'APPROVED', 'EXECUTED', order_ids=order_ids):
                    # The order is at the broker and the row is no longer
                    # APPROVED: another writer retired the claim while the
                    # order was in flight (a reject that found no evidence
                    # yet). The ledger does not show the order and a terminal
                    # row cannot be rewritten. That is SAID, at ERROR; it was
                    # silent.
                    #
                    # The REPLY below is the one this case always got - success
                    # with the order ids - and that is deliberate (BUG-36 A,
                    # a decision for the owner). Answered UNKNOWN instead, as
                    # the execution contract words it, an AutoExecutor close
                    # leaves _submit_intent through the return that adopts an
                    # order by its receipt, which records neither the bar nor
                    # the cooldown: a BUY signal seconds after such a close,
                    # or on its bar, then opened again where it is refused
                    # today (tests/test_approve_exit_orders.py, last section).
                    self._lost_final_transition(store, proposal_id, order_ids, 'EXECUTED')
                reply = SuccessFail.success(obj=order_ids)
                if isinstance(outcome, dict):
                    reply.execution_outcome = outcome
                # The working exits this placement cancelled to stay within
                # the position (an approved close beside a protective stop
                # replaces the stop). The server names them in `warnings`;
                # this new success object used to drop them, so the caller
                # never learned the stop was gone.
                reply.warnings = list(replaced)
                # An exit that went out smaller than asked, behind other
                # working orders: its own field, not `warnings` (BUG-206).
                if cuts:
                    reply.cut = cuts
                return reply
            else:
                # The trader's own statements are read BEFORE any word of the
                # refusal (BUG-180): the status it filed for the request
                # (``journal_status``).
                #
                # * Filed UNKNOWN: an order may be working. The proposal
                #   stays APPROVED and the reply is the trader's - never
                #   "never sent" against it, however the text is worded.
                # * Filed PARTIAL with the closing part's receipt: FAILED
                #   with that order's ids, below, whatever the refusal of the
                #   opening part says (it used to stay APPROVED, with no ids,
                #   when that refusal held the word).
                #
                # Any other reply is read by its words, exactly as before -
                # one that states no status (a trader that sets none), a
                # refusal raised in UNKNOWN / DEFERRED words on this path,
                # and also a refusal the trader MARKS "nothing was sent"
                # whose words hold UNKNOWN: (it stays APPROVED; decision
                # needed: BUG-180 part (c), the marked refusal -
                # tests/test_executor_raised_refusal_filing.py pins that
                # proposal APPROVED).
                filed = getattr(result, 'journal_status', None)
                partly_placed = isinstance(result.obj, dict) and 'reduction' in result.obj
                if filed == 'UNKNOWN' or ('UNKNOWN:' in str(result.error)
                                          and not (filed == 'PARTIAL' and partly_placed)):
                    return result
                if partly_placed:
                    # A refused opening half does not erase the already
                    # submitted reduction or misrepresent its fill status.
                    store.update_metadata(proposal_id, {'submission_outcome': result.obj})
                    reduction_ids = result.obj['reduction'].get('order_ids', [])
                    if not store.try_transition(proposal_id, 'APPROVED', 'FAILED', order_ids=reduction_ids):
                        # The same loss: the reduction is at the broker and
                        # the row does not record it. The reply already says
                        # PARTIAL and carries the reduction's order ids.
                        self._lost_final_transition(store, proposal_id, reduction_ids,
                                                    'FAILED with the reduction recorded')
                    return result
                store.try_transition(proposal_id, 'APPROVED', 'FAILED', rejection_reason=str(result.error or '').partition('\nstartup_time: ')[0][:1000])
                # The server answered, without UNKNOWN and without a reduction
                # receipt: a clean refusal that reserved no broker order.
                return SuccessFail.never_sent(error=result.error, exception=result.exception)

        except Exception as ex:
            if placement_started:
                # A receipt-processing or persistence failure cannot prove that
                # no order was submitted. Do not turn an uncertain submission
                # into FAILED, even if a later status write would succeed.
                reply = SuccessFail.fail(
                    error=(f'UNKNOWN: proposal #{proposal_id}: could not record the '
                           f'submission result; reconcile broker orders before retrying. ({ex})'),
                    exception=ex,
                )
                if isinstance(receipt_obj, dict) and 'reduction' in receipt_obj:
                    reply.obj = receipt_obj
                elif order_ids:
                    reply.obj = list(order_ids)
                if isinstance(outcome, dict):
                    reply.execution_outcome = outcome
                # The order is at the broker, and so is what its placement
                # cancelled: an approved SELL 40 beside a stop for 100 took
                # the stop away, and this reply - a new object, like the
                # success reply above - named the order and not the stop
                # (BUG-343). How the reply is classified does not change.
                reply.warnings = list(replaced)
                if cuts:
                    reply.cut = cuts
                return reply
            # Pre-order failures (contract resolution, price snapshot, quantity):
            # no order was placed, so FAILED is the correct terminal state.
            store.try_transition(proposal_id, 'APPROVED', 'FAILED')
            return SuccessFail.never_sent(error=str(ex))

    # ------------------------------------------------------------------
    # Protective orders for existing positions
    # ------------------------------------------------------------------

    def execution_snapshot(self, intent_id: str = '', order_ids: Optional[list[int]] = None,
                           client_intent_id: str = '') -> dict:
        return consume(self._rpc.rpc(return_type=dict).execution_snapshot(
            intent_id=intent_id or client_intent_id, order_ids=order_ids))

    def emergency_close_position(self, con_id: int, quantity: float,
                                 strategy_name: str, client_intent_id: str) -> SuccessFail:
        """Submit a broker-clamped reduction without reading the proposal store."""
        return consume(self._rpc.rpc(return_type=SuccessFail).emergency_close_position(
            con_id=con_id, quantity=quantity, strategy_name=strategy_name,
            client_intent_id=client_intent_id))

    def place_protective_order(
        self,
        symbol: Union[str, int],
        action: str,
        quantity: float,
        order_type: str,
        aux_price: float = 0.0,
        limit_price: float = 0.0,
        trailing_percent: float = 0.0,
        tif: str = 'GTC',
        sec_type: str = 'STK',
        exchange: str = '',
        currency: str = '',
        con_id: Optional[int] = None,
        order_ref: str = '',
        client_intent_id: str = '',
        oca_group: str = '',
    ) -> SuccessFail:
        """Place a standalone protective order (STP / TRAIL / LMT) for an existing
        position. Resolves the contract (preferring a cached one from the last
        portfolio() call, else exchange/currency-hinted resolution) and submits
        via the trader_service. order_type: 'STP', 'TRAIL', or 'LMT'.
        ``order_ref`` stamps orderRef for fill attribution. ``oca_group``: see
        ``place_protective_pair``."""
        order_type = (order_type or '').upper()
        if order_type not in ('STP', 'TRAIL', 'LMT'):
            return SuccessFail.never_sent(error=f"order_type must be STP/TRAIL/LMT, got {order_type!r}")
        if quantity is None or quantity <= 0:
            return SuccessFail.never_sent(error='quantity must be positive')

        contract = self._contract_map.get(symbol)
        if not self._cached_contract_matches(contract, sec_type, exchange, currency, con_id):
            try:
                contract = self._resolve_contract(
                    con_id or symbol, sec_type=sec_type, exchange=exchange, currency=currency)
            except Exception as ex:
                return SuccessFail.never_sent(error=f"Could not resolve symbol {symbol}: {ex}")

        intent_id = client_intent_id or f'protective:{uuid.uuid4().hex}'
        try:
            result = consume(
                self._rpc.rpc(return_type=SuccessFail[Trade]).place_standalone_order(
                    contract=contract,
                    action=action.upper(),
                    quantity=quantity,
                    order_type=order_type,
                    aux_price=aux_price,
                    limit_price=limit_price,
                    trailing_percent=trailing_percent,
                    tif=tif,
                    order_ref=order_ref,
                    client_intent_id=intent_id,
                    **({'oca_group': oca_group} if oca_group else {}),
                )
            )
        except Exception as ex:
            result = SuccessFail.fail(error=f'UNKNOWN: protective intent {intent_id}: {ex}', exception=ex)
        result.client_intent_id = intent_id
        return result

    def place_protective_pair(self, symbol: Union[str, int], action: str, quantity: float, take_profit: float, stop: float = 0.0,
                              trailing_percent: float = 0.0, **more: Any) -> Tuple[SuccessFail, Optional[SuccessFail]]:
        """A stop (or a trailing one) and a target for the same shares: what one of them fills, IB takes off the other.

        The stop goes first, and by itself: from its placement on the position is protected, whatever becomes of the target. That
        one is for as many shares as the stop went out for, and it is not asked for when the stop was not placed (then the
        second answer is None). A target that fails leaves the stop as it is."""
        group = f'mmr-{uuid.uuid4().hex[:12]}'
        first = self.place_protective_order(symbol=symbol, action=action, quantity=quantity, order_type='TRAIL' if trailing_percent else 'STP',
                                            aux_price=0.0 if trailing_percent else stop, trailing_percent=trailing_percent, oca_group=group, **more)
        if not first.is_success():
            return first, None
        sent = num_or_none(getattr(getattr(first.obj, 'order', None), 'totalQuantity', None))
        return first, self.place_protective_order(symbol=symbol, action=action, quantity=sent if sent and 0 < sent <= quantity else quantity,
                                                  order_type='LMT', limit_price=take_profit, oca_group=group, **more)

    # ------------------------------------------------------------------
    # Position closing
    # ------------------------------------------------------------------

    @staticmethod
    def _ambiguous_position_error(symbol: str, rows: pd.DataFrame, verb: str = 'close') -> str:
        listings = ', '.join(
            f"conId {int(r['conId'])} ({r.get('currency', '') or '?'}, {figure_in_full(float(r['position']))})"
            for _, r in rows.iterrows())
        return (f'{symbol} names more than one open position: {listings}. '
                + (f'Pass the conId (`mmr close {symbol} --conid <id>`).' if verb == 'close' else f'Pass the conId (`mmr protect {symbol} --conid <id>`).'))

    @staticmethod
    def _close_rows(frame, symbol, con_id):
        """Match an explicit listing only by its contract ID, even on a partial read."""
        if frame.empty:
            return frame
        if con_id is not None:
            if 'conId' not in frame:
                return frame.iloc[:0]
            return frame[pd.to_numeric(frame['conId'], errors='coerce') == int(con_id)]
        return rows_named(frame, symbol)

    def close_position(self, symbol: str, quantity: Optional[float] = None,
                       con_id: Optional[int] = None,
                       skip_risk_gate: bool = False,
                       _pos_size: Optional[float] = None,
                       _from_positions_report: bool = False) -> SuccessFail:
        """Close (or reduce) a position.

        If *quantity* is None, sells the entire position at market.
        Uses the cached contract from the last portfolio() call when available,
        avoiding re-resolution (which fails for international stocks not in the
        local universe).
        If *skip_risk_gate* is True, bypasses risk gate checks (used by close-all).
        If *_pos_size* is provided, skip the portfolio lookup (caller already has it).

        The side and the clamp come from a position size that is a finite,
        non-zero number, and from nothing else (``close_order``). A size that
        is not one (NaN is what the server reports for a position IB has not
        sized) used to read as a short - `pos_size > 0` is False - and the
        clamp let every quantity through, so `close --quantity 5` on such a
        row sent BUY 5 and the server placed it beside the long (BUG-24).

        Which size is believed (the owner's decision 11, ``close_source``):
        the portfolio row's, when it is a finite number other than zero - the
        positions read is then not asked, whatever it would say. Otherwise -
        the row has no size, or reads zero: the last mark of a position
        closed earlier stays in the server's cache and hid a position IB
        reports (BUG-23) - the positions read's size for the same instrument,
        when that is one, and the close is the order a row of that size would
        have produced, a full close handed to the strategy executor that
        holds it included; ``notes`` says which read the size came from.
        When neither read states a size nothing is sent, and the reply says
        what each read answered.

        One order was sent from the positions read before that decision, and
        it is sent as it was: a stated quantity against a reported short,
        where the row has no size (not: reads zero). That BUY goes to the
        broker whole, with no strategy service asked who holds the
        instrument - against a size of NaN no quantity was "the whole
        position", and a cover of all of the short would otherwise be cut
        down by what a strategy is said to hold. *_from_positions_report* is
        how `mmr close`, which makes the two reads itself, says that the
        *_pos_size* it hands over was read in that state.

        A close whose order is not answered (the RPC raises) is a failure
        that starts ``UNKNOWN:`` - the order may be working - as for buy and
        sell. It used to leave here as the exception.

        A close may only REDUCE (the owner's decision 25, BUG-03): the order
        is sent ``reduce_only``, and the server - which reads the position
        again under its order lock - places what reduces the position it
        finds there and nothing else, whatever ``require_proposal_approval``
        says. All of it placed: the reply as it always was. Part placed (the
        position had shrunk): success, with a note that leads ``notes`` and
        the size that went out in ``quantity_sent`` - which is also set for a
        close sent smaller behind other working orders (``cut``, BUG-206).
        Nothing placed (the position is gone, on the other side, or the
        server could not read it): a failure with ``not_submitted``. A
        trader_service that does not know the argument is answered for in the
        same way - nothing was sent - and is never asked again without it.
        ``sell`` / ``buy`` send no such argument and keep their meaning.
        """
        if _pos_size is not None:
            pos_size = _pos_size
        else:
            portfolio_df = self.portfolio()
            match = self._close_rows(portfolio_df, symbol, con_id)
            from_report = match.empty
            if from_report:
                # A new fill can appear in positions before the portfolio
                # publishes even its first mark. Preserve the REPL's row IDs.
                original = getattr(self, '_position_map', {})
                try:
                    match = self._close_rows(self.positions(), symbol, con_id)
                    if match.empty:
                        match = self._close_rows(self.pairs_held(), symbol, con_id)
                except Exception as ex:
                    return SuccessFail.never_sent(
                        error=f"close {symbol}: the positions report could not be read ({ex}). Nothing was sent.")
                finally:
                    self._position_map = original
            if match.empty:
                return SuccessFail.never_sent(error=f"No position for {con_id or symbol}")
            if 'conId' in match.columns and match['conId'].nunique() > 1:
                return SuccessFail.never_sent(error=self._ambiguous_position_error(symbol, match))
            if from_report:
                # Never re-resolve a new position on a ticker alone.
                cid = finite_size(match.iloc[0].get('conId'))
                if not cid or cid <= 0 or not cid.is_integer():
                    return SuccessFail.never_sent(error=f"No reliable conId for {symbol}. Nothing was sent.")
                con_id = int(cid)
                if 'position' not in match or match['conId'].isna().any():
                    return SuccessFail.never_sent(error=f"Incomplete positions for {symbol}. Nothing was sent.")
                sizes: list[float] = []
                for value in match['position']:
                    size = finite_size(value)
                    if size is None:
                        return SuccessFail.never_sent(
                            error=f"No finite non-zero position for {con_id}. Nothing was sent.")
                    sizes.append(size)
                pos_size = finite_size(sum(sizes))
                if not pos_size:
                    return SuccessFail.never_sent(
                        error=f"No finite non-zero position for {con_id}. Nothing was sent.")
            else:
                pos_size = match.iloc[0].get('position')
                if isinstance(pos_size, float):
                    pos_size = float(pos_size)
                if con_id is None and 'conId' in match.columns and match.iloc[0].get('conId'):
                    con_id = int(match.iloc[0]['conId'])

        # ONE believed size (decision 11). A row that states a size - a finite
        # number other than zero - is believed as it always was and nothing
        # more is read. A row with no size, or one that reads zero, says
        # nothing: the positions read is asked for the same instrument.
        held = finite_size(pos_size)
        size_note = ''
        # The one order that was already sent from the positions read: a
        # stated quantity against a reported short, beside a row with no size.
        cover_as_it_was_sent = False
        if held is not None and held != 0:
            # (`mmr close` made the two reads itself and says so.)
            cover_as_it_was_sent = bool(_from_positions_report) and may_close_from_positions_report(held, quantity)
        else:
            reported = self._position_size_from_positions(symbol, con_id)
            believed, _ = close_source(held, reported)
            if believed is None:
                if held is None:
                    said = unreadable_size_refusal(symbol, pos_size, reported, None)
                else:
                    second = ('the positions report reads zero as well' if reported is not None
                              else 'the positions report states no finite size for it')
                    said = (f'Position for {symbol} is zero: the portfolio summary reads zero; {second}. '
                            f'Nothing was sent.')
                return SuccessFail.never_sent(error=said)
            cover_as_it_was_sent = held is None and may_close_from_positions_report(believed, quantity)
            size_note = (f'{symbol}: the portfolio row '
                         f'{"reads zero" if held is not None else f"states no size ({pos_size!r})"}; '
                         f'side and size are taken from the positions read, which reports {believed:g}')
            pos_size = believed

        plan = close_order(pos_size, quantity)
        if plan.refusal:
            return SuccessFail.never_sent(error=f'close {symbol}: {plan.refusal}. Nothing was sent.')
        close_qty, action = plan.quantity, plan.action
        # Clamped (by close_order): closing more than we hold would flip the
        # position into an equal-and-opposite one at market instead of
        # flattening it.
        if quantity is not None and abs(quantity) > abs(pos_size):
            logging.warning(
                'close_position(%s): requested %s exceeds position %s; clamping to '
                'position size to avoid a flip', symbol, abs(quantity), abs(pos_size))

        # The contract must be the one for THIS position. The cache used to be
        # read by symbol alone and con_id was never compared, so with two
        # positions sharing a ticker (BHP on ASX and its ADR) every close —
        # `close BHP --conid <ASX>`, each row of close-all — sold whichever
        # listing was cached last, while the other stayed open with its stops
        # already cancelled. Prefer the conId-keyed cache (works for all
        # exchanges without re-resolution); a bare symbol is only trusted when
        # exactly one position carries it.
        if con_id is not None:
            contract = getattr(self, '_contract_by_conid', {}).get(int(con_id))
            if contract is None:
                try:
                    # Of whatever type: the number is exact, and a pair or a future is no share.
                    contract = self._resolve_contract(int(con_id), sec_type='')
                except ValueError:
                    return SuccessFail.never_sent(
                        error=f"Could not resolve conId {con_id} for {symbol}")
            if int(getattr(contract, 'conId', 0) or 0) != int(con_id):
                return SuccessFail.never_sent(
                    error=(f'refusing to close {symbol}: resolved contract conId '
                           f'{getattr(contract, "conId", None)} is not the position conId {con_id}'))
        else:
            if symbol in getattr(self, '_ambiguous_symbols', ()):
                return SuccessFail.never_sent(
                    error=(f'{symbol} names more than one open position; pass con_id to '
                           f'close a specific listing'))
            contract = self._contract_map.get(symbol)
            if contract is None:
                try:
                    contract = self._resolve_contract(symbol)
                except ValueError:
                    return SuccessFail.never_sent(error=f"Could not resolve symbol: {symbol}")

        # A holding a strategy's executor attributes to itself is closed
        # THROUGH that executor. Sent directly, the close is DEFERRED behind
        # the strategy's protective stop (which reserves the shares), a stop
        # cancelled by hand is re-placed within a second, and a SELL that did
        # get through is not the strategy's — its ledger keeps a phantom open
        # lot (AUDIT B5.11 / B5.12, found live 2026-11-16). Only a FULL close
        # is routed: which lot a partial close means is not ours to guess.
        #
        # Not for the one BUY that was already sent from the positions read
        # beside a row with no size: it was sent whole, with no executor
        # asked (the docstring), and is sent so.
        strategy_closes: list = []
        if close_qty >= abs(pos_size) and not cover_as_it_was_sent:
            closed = self._close_strategy_holdings(symbol, int(getattr(contract, 'conId', 0) or 0))
            if isinstance(closed, SuccessFail):
                return closed
            strategy_closes, attributed = closed
            close_qty = max(0.0, close_qty - attributed)
            if strategy_closes and close_qty <= 0:
                handed = SuccessFail.success(obj=None)
                handed.strategy_closes = strategy_closes
                if size_note:
                    handed.notes = [size_note]
                return handed
        try:
            result = consume(
                self._rpc.rpc(return_type=SuccessFail[Trade]).place_order_simple(
                    contract=contract,
                    action=action,
                    equity_amount=None,
                    quantity=close_qty,
                    limit_price=None,
                    market_order=True,
                    stop_loss_percentage=0.0,
                    debug=False,
                    skip_risk_gate=skip_risk_gate,
                    # A close may only reduce (the owner's decision 25): the
                    # server places what reduces the position it reads under
                    # its order lock and sends no opening part, in every
                    # configuration. `buy` / `sell` do not send this.
                    reduce_only=True,
                )
            )
        except Exception as ex:
            if self._service_does_not_know_reduce_only(ex):
                # A trader_service older than this client: the call failed
                # when its arguments were bound, the handler was never
                # entered, nothing was sent. Said as that - not as the
                # UNKNOWN below, which would leave every `mmr close` behind
                # "the order MAY have been placed" between a pull on the host
                # and the restart of the service - and NOT sent again without
                # the argument: that is the close which may open.
                import shlex
                name, size = shlex.quote(str(symbol)), f'{close_qty:g}'
                by_hand = (f'`mmr sell {name} --quantity {size} --market`' if action == 'SELL'
                           else f'`mmr buy {name} --quantity {size} --market`')
                unknown_argument = SuccessFail.never_sent(error=(
                    f'close {symbol}: this trader_service does not know reduce-only close; restart it '
                    f'on the current code, or use {by_hand}. Nothing was sent.'), exception=ex)
                if strategy_closes:
                    setattr(unknown_argument, 'strategy_closes', strategy_closes)
                return unknown_argument
            # Not answered is not "failed": the request may be with the server,
            # which places what it received whether or not this client is
            # still listening. ONE attempt, and the caller is told what the
            # transport said. (It left here as the exception: the first close
            # of `close-all-positions` that was not answered ended the
            # liquidation with every stop already cancelled - BUG-76.)
            return SuccessFail.fail(
                error=(f'UNKNOWN: close {action} {close_qty:g} {symbol}: {ex}; the order MAY have been '
                       f'placed - check `mmr orders` before closing again'),
                exception=ex)
        self._reduce_only_close_outcome(result, symbol, close_qty, listed=pos_size)
        # How many shares went out, when the reply says it was fewer than the
        # close asked for (BUG-239): the caller printed the size ASKED as
        # "submitted". A report: the verdict and the order are what they were.
        sent = self._close_quantity_sent(result)
        if sent is not None:
            setattr(result, 'quantity_sent', sent)
        if strategy_closes:
            result.strategy_closes = strategy_closes
        if result.is_success():
            only_part = getattr(result, 'close_only_reduces', None)
            result.notes = ([only_part] if isinstance(only_part, str) and only_part else []) \
                + ([size_note] if size_note else []) \
                + self._market_order_notes(contract, (action, close_qty))
        return result

    # What trader_service answers a direct order with when no share of it
    # reduces the position it read: the handler's early refusal under
    # require_proposal_approval, and the refusal at the split under the order
    # lock (in every configuration, for a request that may not open). The
    # server keeps its words; `close` says what they mean for a close.
    _NO_SHARE_REDUCES = ('Direct order rejected: require_proposal_approval is true',
                         'no share of this order reduces the position held now')
    # ... and the two sentences of the first that are advice for a NEW trade.
    # They are right for a `buy` / `sell` and wrong for a close of something
    # that is not held: the command line leaves them out there (BUG-238).
    _ADVICE_FOR_A_NEW_TRADE = ('New trades must go through propose → approve (see `mmr propose` and `mmr approve`). '
                               'Orders that reduce an existing position (closes, resize trims) are exempt '
                               'automatically.')

    @staticmethod
    def _service_does_not_know_reduce_only(ex: BaseException) -> bool:
        """Is ``ex`` a trader_service refusing the ``reduce_only`` argument
        itself - one that runs code older than this client? Exactly that
        error, which is raised when the call's arguments are bound, before
        the handler is entered: any other failure of the call keeps meaning
        that the order may have been placed."""
        return isinstance(ex, TypeError) and "unexpected keyword argument 'reduce_only'" in str(ex)

    @classmethod
    def _reduce_only_close_outcome(cls, result: SuccessFail, symbol: str, requested: float,
                                   listed: Optional[float] = None) -> None:
        """What the server's reply to a reduce-only close MEANS (decision 25),
        written onto the reply itself. ``listed`` is the size of the position
        as the close's caller read it.

        All of it placed: the reply as it came. Part of it placed - the
        position was smaller than the close when the server read it under its
        order lock - is a success, as it was, that now says so:
        ``close_only_reduces`` holds the sentence and it leads ``notes``.
        Nothing placed because no share reduced the position the server read
        (it is flat, on the other side, or could not be read) is a failure
        that states that nothing was sent (``not_submitted``), in a close's
        own words, followed by the server's; ``nothing_to_close`` holds the
        sentence the command line prints for it (BUG-238). Any other reply -
        a deferral, an unknown outcome, a structural refusal - is left as it
        came.
        """
        if result.is_success():
            outcome = getattr(result, 'execution_outcome', None)
            if isinstance(outcome, dict) and isinstance(outcome.get('opening'), dict) \
                    and outcome['opening'].get('status') == 'REJECTED':
                try:
                    placed = f"{float(outcome['reduction']['quantity']):g}"
                except Exception:
                    placed = 'part'
                setattr(result, 'close_only_reduces', (
                    f'{placed} of {requested:g} were still held and are being closed; '
                    f'the rest was not sent: close only reduces'))
            return
        said = str(result.error or '')
        if any(sentence in said for sentence in cls._NO_SHARE_REDUCES):
            not_held = f'{symbol} is no longer held (or the trader could not read the position): nothing was sent.'
            result.error = f'{not_held} The trader answered: {said}'
            result.not_submitted = True
            # The same in a CLOSE's own terms, for the command line (BUG-238).
            # The door's refusal ends with its advice for a new trade - "New
            # trades must go through propose -> approve" - and an operator who
            # wanted to close and follows it approves a SELL of shares the
            # account does not hold: a short. This sentence says what was
            # listed and is not confirmed, where to compare, and what an order
            # for it would be; the trader's reason follows without that
            # advice. ``error`` above keeps the trader's words whole.
            was_listed = figure_in_full(abs(listed)) if isinstance(listed, (int, float)) else 'shares'
            reason = said.replace(f' {cls._ADVICE_FOR_A_NEW_TRADE}', '')
            setattr(result, 'nothing_to_close', (
                f"{not_held} The {was_listed} that were listed are not confirmed by the trader's own read of "
                f"the position (compare `mmr positions`); with nothing held, an order for them would open the "
                f"other side - it is not a trade to put through a proposal. The trader answered: {reason}"))

    @classmethod
    def _close_quantity_sent(cls, result: SuccessFail) -> Optional[float]:
        """The size a close's order went out for, when the server's reply
        says that it is SMALLER than the size asked; None for every other
        reply (BUG-239).

        Two things make it smaller. The position had shrunk when the server
        read it under its order lock: the reply's ``execution_outcome`` names
        the reducing part that was placed (the rest was not sent - a close
        only reduces). Or other working orders already hold part of the
        position: the reply's ``cut`` names the size sent (BUG-206). Both at
        once: the cut is what went out.

        A REPORT. It is read off a reply that placed an order and decides
        nothing; a figure that cannot be read (not a number, not finite,
        below zero) names no size, and nothing here raises.
        """
        import math
        try:
            if not result.is_success():
                return None
            cuts = cls._cut_of(result)
            if cuts:
                sent = float(sum(float(cut['quantity_sent']) for cut in cuts))
            else:
                outcome = getattr(result, 'execution_outcome', None)
                if not (isinstance(outcome, dict) and isinstance(outcome.get('opening'), dict)
                        and outcome['opening'].get('status') == 'REJECTED'):
                    return None
                sent = float(outcome['reduction']['quantity'])
            return sent if math.isfinite(sent) and sent >= 0 else None
        except Exception:
            return None

    def _position_size_from_positions(self, symbol: str, con_id: Optional[int]) -> Optional[float]:
        """The signed size the positions read reports for one holding, or None.

        For a close whose own size is unreadable. By conId when it is known,
        else by ticker - and a ticker two listings share names neither. The
        rows of the instrument are summed, which is how the server reads the
        same report when it classifies the order (``Trader._signed_position``).
        None when the read failed, lists no such row, or the size it states
        is not a finite number: this never raises, and it leaves the numbered
        rows `close N` reads as they were.
        """
        rows = getattr(self, '_position_map', {})
        try:
            frame = self.positions()
            if frame.empty or 'position' not in frame.columns:
                return None
            match = self._close_rows(frame, symbol, con_id)
            if 'conId' in match.columns and match['conId'].nunique() > 1:
                return None
            if match.empty:
                return None
            return finite_size(sum(float(size) for size in match['position']))
        except Exception as ex:
            logging.warning('close %s: the positions report could not be read (%s: %s)',
                            symbol, type(ex).__name__, ex)
            return None
        finally:
            self._position_map = rows

    def _close_strategy_holdings(self, symbol: str, con_id: int):
        """Hand every strategy holding of ``con_id`` to its executor.

        Returns ``(reports, attributed quantity)``, or a failed ``SuccessFail``
        when an executor refused or its answer was lost (nothing more is sent:
        the operator must see that before anything else is tried). Such a
        failure carries the reports of the executors that had answered before
        it as ``strategy_closes``: their closing orders are at the broker. When the
        strategy service cannot be asked the answer is ``([], 0.0)`` and the
        direct close proceeds as it always did — the placement chokepoint
        still defers it if a strategy's stop reserves the shares.
        """
        if con_id <= 0:
            return [], 0.0
        try:
            holders = [h for h in self.strategy_holdings(con_id) if abs(float(h.get('quantity') or 0.0)) > 0]
        except Exception as ex:
            logging.warning('close %s: could not ask strategy_service who holds conId %s (%s); '
                            'closing directly', symbol, con_id, ex)
            return [], 0.0
        reports, attributed = [], 0.0
        for holder in holders:
            name = str(holder['strategy'])
            try:
                reply = self.close_strategy_holding(name, con_id, reason='mmr close')
            except Exception as ex:
                if not reports:
                    raise
                lost = SuccessFail.fail(error=(
                    f'UNKNOWN: {symbol}: {float(holder["quantity"]):g} are held by strategy {name} and its '
                    f'executor did not answer ({ex}); that holding MAY have been closed - check `mmr orders` '
                    f'before closing again'), exception=ex)
                setattr(lost, 'strategy_closes', reports)
                return lost
            if not reply.is_success():
                refused = SuccessFail.fail(error=(
                    f'{symbol}: {float(holder["quantity"]):g} are held by strategy {name} and its executor '
                    f'did not take the close: {reply.error}'))
                if reports:
                    setattr(refused, 'strategy_closes', reports)
                return refused
            reports.append(reply.obj)
            attributed += self._quantity_the_executor_took(holder, reply.obj)
        return reports, attributed

    @staticmethod
    def _quantity_the_executor_took(holder: dict, report) -> float:
        """How much of the position the executor's close answers for.

        The holding's listed quantity - except after a restore, when the
        executor tied the holding's recorded stop on this request and booked
        what that stop had ALREADY sold (``tied_stop`` in its reply, with a
        fill). Those shares left the account before this close and are not in
        the position being closed; the reply's ``quantity`` is what is left of
        the holding. Subtracting the listing instead cut the direct part of a
        full close by the stop's fill and left that many shares held.
        """
        listed = abs(float(holder['quantity']))
        tied = report.get('tied_stop') if isinstance(report, dict) else None
        if not isinstance(tied, dict):
            return listed
        try:
            booked, left = float(tied.get('filled')), abs(float(report.get('quantity')))
        except (TypeError, ValueError):
            return listed
        if not (math.isfinite(booked) and booked > 0 and math.isfinite(left) and left <= listed):
            return listed
        return left

    # ------------------------------------------------------------------
    # Portfolio Resizing
    # ------------------------------------------------------------------

    def _account_base_currency(self) -> Optional[str]:
        """The account's base currency - the currency of its NetLiquidation
        row - or None when it cannot be read. A label for amounts that are
        already in base; nothing is converted with it and nothing here
        raises."""
        try:
            values = consume(self._rpc.rpc(return_type=dict).get_account_values()) or {}
            currency = (values.get('NetLiquidation') or {}).get('currency')
            return str(currency) if currency and isinstance(currency, str) else None
        except Exception:
            return None

    def compute_resize_plan(
        self,
        max_bound: Optional[float] = None,
        min_bound: Optional[float] = None,
    ) -> dict:
        """Compute a resize plan for the portfolio.

        Returns a dict with scale_factor, current_total, target_total,
        and adjustments (each with associated_orders info).

        Raises ``ValueError`` for a bound that is negative or not a number,
        before the portfolio is read (``resize_bound_refusal``).
        """
        refusal = resize_bound_refusal(max_bound, min_bound)
        if refusal:
            raise ValueError(refusal)
        portfolio_df = self.portfolio()
        if portfolio_df.empty:
            return {'scale_factor': 1.0, 'current_total': 0, 'target_total': 0, 'adjustments': []}

        positions = portfolio_df.to_dict('records')

        # Normalise each position's marketValue (reported in the instrument's own
        # currency) to the account base currency before summing against the
        # user-supplied bounds (which are in base). Without this, an AUD/USD
        # position in a CAD account is scaled by the wrong total and the plan
        # over/under-shoots the bound by the FX factor.
        fx_rates = self._fx_rates()
        for p in positions:
            p['marketValueBase'] = self._to_base(
                float(p.get('marketValue', 0) or 0), p.get('currency', ''), fx_rates)
        total_value = sum(abs(p.get('marketValueBase', 0) or 0) for p in positions)

        scale_factor, adjustments = compute_resize_deltas(positions, max_bound, min_bound)

        # Which currency each amount of the plan is in. The totals and the
        # bound are in the account's BASE currency; a row's values are in its
        # instrument's own. The plan printed both with a `$` (AUDIT_ROADMAP
        # K2): on an account whose base is not USD they are two currencies,
        # and the rows do not sum to the total above them. Stated, never
        # guessed: None where it could not be read.
        base_currency = self._account_base_currency()
        currency_of = {p.get('conId'): (str(p.get('currency')) if p.get('currency') else None) for p in positions}
        for adj in adjustments:
            adj['currency'] = currency_of.get(adj.get('conId'))

        if scale_factor == 1.0:
            return {
                'scale_factor': 1.0,
                'current_total': total_value,
                'target_total': total_value,
                'base_currency': base_currency,
                'adjustments': [],
            }

        target_total = total_value * scale_factor

        # Find associated protective orders for each position
        trades_raw: dict = {}
        try:
            trades_raw = self._rpc.rpc(
                return_type=dict[int, list[Trade]]
            ).get_trades()
        except Exception:
            pass

        if trades_raw:
            _terminal = {'Cancelled', 'Filled', 'Inactive', 'ApiCancelled'}
            trades_raw = {
                tid: tl for tid, tl in trades_raw.items()
                if tl[0].orderStatus.status not in _terminal
            }

        for adj in adjustments:
            associated = []
            if trades_raw:
                con_id = adj['conId']
                pos_direction = 'LONG' if adj['current_qty'] > 0 else 'SHORT'
                for tid, tl in trades_raw.items():
                    t = tl[0]
                    t_con_id = t.contract.conId if hasattr(t.contract, 'conId') else (t.contract.get('conId') if isinstance(t.contract, dict) else 0)
                    if t_con_id != con_id:
                        continue
                    o = t.order
                    order_type = o.orderType or ''
                    order_action = o.action or ''

                    # Protective orders are opposite direction to position
                    is_protective = (
                        (pos_direction == 'LONG' and order_action == 'SELL') or
                        (pos_direction == 'SHORT' and order_action == 'BUY')
                    )
                    is_stop_type = order_type in ('STP', 'STP LMT', 'TRAIL')
                    is_tp = order_type == 'LMT' and (o.parentId or 0) > 0

                    if is_protective and (is_stop_type or is_tp):
                        # Unset is None in ib_async 3 (the 1.797e308 sentinel in
                        # 2.x); both read 0 here.
                        aux = num(getattr(o, 'auxPrice', None), 0.0)
                        lmt = num(getattr(o, 'lmtPrice', None), 0.0)
                        aux = aux if aux < 1e300 else 0.0
                        lmt = lmt if lmt < 1e300 else 0.0
                        trail_pct = num(getattr(o, 'trailingPercent', None), 0.0)

                        associated.append({
                            'orderId': o.orderId,
                            'orderType': order_type,
                            'action': order_action,
                            'quantity': num(o.totalQuantity, 0.0),
                            'auxPrice': float(aux),
                            'lmtPrice': float(lmt),
                            'trailingPercent': float(trail_pct),
                            'tif': o.tif or 'GTC',
                            # Attribution travels with the order. The live
                            # resize test (2026-07-27) proved re-created stops
                            # came back with orderRef='' — a fired stop's fill
                            # then lands in the ledger as 'manual' instead of
                            # its strategy, and the auto-executor's own-order
                            # sweep can no longer recognize it.
                            'orderRef': str(getattr(o, 'orderRef', '') or ''),
                        })

            adj['associated_orders'] = associated
            self._mark_resize_deferral(adj, trades_raw)

        plan = {
            'scale_factor': scale_factor,
            'current_total': total_value,
            'target_total': target_total,
            'base_currency': base_currency,
            'adjustments': adjustments,
        }
        self._mark_unconfirmed_resize_rows(plan, positions)
        return plan

    def _mark_unconfirmed_resize_rows(self, plan: dict, positions: list) -> None:
        """Say which rows of the plan's total the positions read does not
        report (BUG-295): ``broker_confirmed`` on each adjustment (None when
        the positions could not be read), and on the plan ``positions_read``
        and ``unconfirmed_rows`` - every row with a size that counts toward
        ``current_total`` and that the read does not list for its account.

        The plan's rows are the portfolio summary's. When IB's own portfolio
        list is empty the server answers that from a memory that never
        forgets a row and has no account filter, so the total can include a
        position sold while MMR was not listening, or another account's
        (tests/test_stale_portfolio_row_at_the_broker.py, family 3) - and the
        trims of the real holdings are worked out against it. REPORT ONLY:
        no row is left out, the total, the targets and the orders are
        unchanged. Whether such rows should count is the owner's (decision
        166). The mark says what the positions read reported; it can itself
        be a moment behind after a fill.

        The read is the RAW one: ``MMR.positions()`` rewrites the row numbers
        the interactive ``close N`` uses. Never raises.
        """
        for adj in plan['adjustments']:
            adj['broker_confirmed'] = None
        plan['positions_read'], plan['unconfirmed_rows'] = False, []
        try:
            reported_rows = self._rpc.rpc(return_type=list[Position]).get_positions()
            confirmed = set()
            for p in reported_rows or []:
                if isinstance(p, (list, tuple)) and not hasattr(p, 'account'):
                    account, contract, size = p[0], p[1], p[2]
                else:
                    account, contract, size = p.account, p.contract, p.position
                if num(size) != 0:                      # a size that cannot be read is still a report
                    confirmed.add((int(self._extract_contract(contract)['conId']), str(account or '')))
        except Exception as ex:
            logging.warning('resize plan: the positions could not be read, so no row of the plan was '
                            'checked against them: %s', ex)
            plan['positions_read'] = False
            return
        plan['positions_read'] = True

        def is_confirmed(row: dict) -> bool:
            try:
                return (int(row['conId']), str(row['account'] or '')) in confirmed
            except (KeyError, TypeError, ValueError):
                return False

        for adj in plan['adjustments']:
            adj['broker_confirmed'] = is_confirmed(adj)
        for row in positions:
            if (row.get('position', 0) or 0) != 0 and not is_confirmed(row):
                plan['unconfirmed_rows'].append({
                    'symbol': row.get('symbol', ''),
                    'conId': row.get('conId', 0),
                    'account': row.get('account', '') or '',
                    'position': row.get('position'),
                    'value': row.get('marketValueBase', row.get('marketValue')),
                })

    @staticmethod
    def _mark_resize_deferral(adj: dict, trades_raw: dict) -> None:
        """Say, on the plan row, whether the server will leave the position
        alone (BUG-275): ``will_defer``, ``defer_reason``, ``blocking_orders``
        and ``blocking_order_ids``. REPORT ONLY - the row stays in the plan
        and is handed to the server exactly as before, which decides against
        the broker (``Trader._resize_position``).

        The two rules are the server's own:

        * only a target strictly inside the position, on its own side of
          zero, is a trim (``trader.trading.resize_plan``): a grow is
          deferred by rule;
        * a trim is deferred, with nothing changed, when ANY order is working
          on the side it would trade, in the row's account, for that
          instrument - a stop, and a plain resting limit as well.

        It is a statement about the working orders the service listed when
        the plan was made. Nothing is marked deferred that this read does not
        show to be: an order on the other side, a finished one and another
        account's are not counted, because "nothing will change" beside a
        trim that then goes out is the worse mistake. ``trades_raw`` is the
        service's order book WITHOUT its finished orders (the caller has
        taken them out). Never raises.
        """
        adj['will_defer'], adj['defer_reason'] = False, ''
        adj['blocking_orders'], adj['blocking_order_ids'] = [], []
        try:
            from trader.trading import resize_plan as resize_rule
            ruled = resize_rule.resize_plan(adj['current_qty'], adj['target_qty'])
            if ruled.verdict != resize_rule.TRIM:
                adj['will_defer'] = True
                adj['defer_reason'] = (
                    'a grow is an opening, and a resize only trims; nothing will change '
                    '(use a reviewed proposal to grow)'
                    if ruled.reason == resize_rule.REASON_GROWTH else
                    f'the server will not send it ({ruled.reason}); nothing will change')
                return
            account = str(adj.get('account') or '')
            blocking = []
            for entries in (trades_raw or {}).values():
                trade = entries[0]
                contract, order = trade.contract, trade.order
                con_id = contract.get('conId') if isinstance(contract, dict) else getattr(contract, 'conId', 0)
                if (con_id != adj['conId'] or str(order.action or '') != ruled.action
                        or (account and str(getattr(order, 'account', '') or '') != account)):
                    continue
                aux = num(getattr(order, 'auxPrice', None), 0.0)
                limit = num(getattr(order, 'lmtPrice', None), 0.0)
                blocking.append({
                    'orderId': order.orderId,
                    'orderType': str(order.orderType or ''),
                    'action': str(order.action or ''),
                    'quantity': num(order.totalQuantity, 0.0),
                    'auxPrice': float(aux if aux < 1e300 else 0.0),
                    'lmtPrice': float(limit if limit < 1e300 else 0.0),
                    'trailingPercent': float(num(getattr(order, 'trailingPercent', None), 0.0)),
                    'tif': order.tif or 'GTC',
                })
            if blocking:
                ids = [entry['orderId'] for entry in blocking]
                named = ', '.join(f'#{order_id}' for order_id in ids)
                adj['will_defer'] = True
                adj['blocking_orders'], adj['blocking_order_ids'] = blocking, ids
                adj['defer_reason'] = (
                    f"order {named} protects this position; nothing will change" if len(ids) == 1 else
                    f"orders {named} protect this position; nothing will change")
        except Exception as ex:
            logging.debug('resize plan: could not say whether %s will be deferred: %s', adj.get('symbol'), ex)

    def _live_position_qty(self, con_id: int) -> float:
        """Current signed broker position quantity for *con_id* (0 if flat/unknown)."""
        if not con_id:
            return 0.0
        try:
            pos_list = self._rpc.rpc(return_type=list[Position]).get_positions()
        except Exception:
            return 0.0
        for p in pos_list or []:
            if isinstance(p, (list, tuple)) and not hasattr(p, 'account'):
                contract, position = p[1], p[2]
            else:
                contract, position = p.contract, p.position
            con = self._extract_contract(contract)
            if con.get('conId') == con_id:
                return num(position, 0.0)
        return 0.0

    def _await_grown_position(self, con_id: int, target_abs_qty: float,
                              timeout: float = 20.0, interval: float = 1.0) -> bool:
        """Poll the broker until the position magnitude reaches *target_abs_qty*.

        A resize GROW delta is submitted as a market order that
        ``place_order_simple`` resolves on submission, not fill. The re-created
        protective must cover the grown quantity, but ``place_standalone_order``
        refuses a quantity exceeding the live held position — so we must wait
        for the fill to actually land before cancelling the old (smaller)
        protective. Returns True once the position reflects the grown quantity,
        False if the fill hasn't landed within the timeout (e.g. outside RTH the
        market order may not fill for hours).
        """
        import time
        deadline = time.monotonic() + timeout
        while True:
            if abs(self._live_position_qty(con_id)) >= target_abs_qty:
                return True
            if time.monotonic() >= deadline:
                return False
            time.sleep(interval)

    def execute_resize_plan(self, plan: dict) -> dict:
        """Submit each resize to the server's broker-aware coordinator.

        The response acknowledges submission, never execution. Unsupported
        protective handoffs are deferred without an uncoordinated client-side
        cancel/place fallback; a timeout keeps the same intent for recovery.
        """
        import uuid
        results = {'successes': [], 'failures': [], 'warnings': []}
        for adj in plan.get('adjustments', []):
            symbol = adj['symbol']
            intent = adj.setdefault('client_intent_id', f'resize:{uuid.uuid4().hex}')
            try:
                con_id = adj.get('conId')
                contract = self._contract_map.get(symbol)
                if contract is None or (con_id and contract.conId != con_id):
                    contract = self._resolve_contract(con_id or symbol)
                result = consume(self._rpc.rpc(return_type=SuccessFail).resize_position(
                    contract=contract, target_quantity=adj['target_qty'],
                    client_intent_id=intent))
                if not isinstance(result, SuccessFail):
                    raise RuntimeError('server does not support coordinated resize')
                if not result.is_success():
                    results['failures'].append(f'{symbol}: {result.error}')
                    continue
                outcome = result.obj
                if not isinstance(outcome, dict) or outcome.get('status') not in {'SUBMITTED', 'UNCHANGED'}:
                    raise RuntimeError('invalid coordinated resize acknowledgement')
                adj['order_ids'] = outcome.get('order_ids', [])
                results['successes'].append(
                    f"{symbol}: {outcome['status']} target {adj['target_qty']} (intent {intent})")
                if outcome['status'] == 'SUBMITTED':
                    results['warnings'].append(f'{symbol}: execution pending; reconcile intent {intent}')
                # Working exits the trim's placement cancelled to make room
                # for itself, as the server names them (BUG-276).
                cancelled = getattr(result, 'warnings', None)
                for line in cancelled if isinstance(cancelled, (list, tuple)) else []:
                    results['warnings'].append(f'{symbol}: {line}')
            except Exception as ex:
                results['failures'].append(
                    f'{symbol}: UNKNOWN or unsupported resize ({ex}); reconcile intent {intent}')
        return results

    # ------------------------------------------------------------------
    # Market Data
    # ------------------------------------------------------------------

    def snapshot(self, symbol: Union[str, int], delayed: bool = False,
                 exchange: str = '', currency: str = '',
                 source: str = 'ib', sec_type: str = 'STK') -> dict:
        """Get a price snapshot for *symbol*.

        Parameters
        ----------
        source : str
            'ib' (default) routes via trader_service / IB. 'twelvedata'
            uses TD's REST ``/quote`` endpoint — fast and IB-free, but
            ``bid``/``ask`` come back as ``NaN`` (TD's REST quote doesn't
            expose level-1 quote sides; subscribe to the WebSocket via
            ``watch --source twelvedata`` for streaming bid/ask).
        sec_type : str
            The security type the instrument is resolved under on the IB
            path ('STK' by default: the call every caller made before the
            keyword existed). The vendor path quotes stocks and ignores it.
        """
        if source == 'twelvedata':
            if str(sec_type or 'STK').upper() != 'STK':      # `SPX` of the vendor is a share of 5 cents
                raise ValueError(f'twelvedata snapshots are of shares, not of {sec_type}: use --source ib')
            if exchange or currency:
                # TD's /quote resolves a bare ticker to its own choice of
                # listing: `snapshot BHP --exchange ASX` silently returned the
                # NYSE ADR in USD (2026-11-05). Refuse rather than mislead.
                raise ValueError('twelvedata snapshots cannot honour --exchange/--currency '
                                 '(it picks its own listing); use --source ib')
            # IB's 'BRK B' (what `portfolio` shows) is 'BRK.B' at the vendor.
            td_symbol = vendor_ticker(str(symbol).upper())
            if td_symbol.isdigit():
                raise ValueError(f'twelvedata quotes US-listed tickers and {td_symbol} is not one. A Tokyo or Hong '
                                 f'Kong ticker needs --source ib with --exchange; a conId is not a ticker: '
                                 f'name the symbol')
            try:
                payload = self._twelvedata_client.quote(symbol=td_symbol).as_json()
            except Exception as ex:
                if _vendor_does_not_know_the_symbol(ex):
                    # The vendor's own words for this are a JSON document about
                    # a "**symbol** or **figi** parameter" (2026-12-21): said
                    # here as what it means. Every other vendor error (the key,
                    # the rate limit, the network) is raised as it came.
                    if pair_in_words(td_symbol):
                        raise ValueError(f'twelvedata does not know the symbol {td_symbol!r}. {pair_in_words(td_symbol)}, or ask `mmr forex snapshot {td_symbol}`') from ex
                    raise ValueError(
                        f'twelvedata does not know the symbol {td_symbol!r} (its answer: 404, symbol missing or '
                        f'invalid). It quotes US-listed tickers: for another listing use --source ib with '
                        f'--exchange / --currency, and `mmr resolve {td_symbol}` says what IB knows it as') from ex
                raise
            def _f(k):
                v = payload.get(k)
                if v in (None, ''):
                    return float('nan')
                try:
                    return float(v)
                except (TypeError, ValueError):
                    return float('nan')
            return {
                'symbol': payload.get('symbol', td_symbol),
                'conId': '',
                'time': payload.get('datetime'),
                'bid': float('nan'),
                'bidSize': float('nan'),
                'ask': float('nan'),
                'askSize': float('nan'),
                'last': _f('close'),
                'lastSize': float('nan'),
                'open': _f('open'),
                'high': _f('high'),
                'low': _f('low'),
                # `close` is the PREVIOUS session close for every source (IB's
                # ticker.close semantics). TD's own `close` is the latest
                # price, which is reported as `last`.
                'close': _f('previous_close'),
                'volume': _f('volume'),
                'previous_close': _f('previous_close'),
                'change': _f('change'),
                'change_pct': _f('percent_change'),
                'halted': float('nan'),
                'exchange': payload.get('exchange', ''),
                'currency': payload.get('currency', ''),
                'name': payload.get('name', ''),
                'source': 'twelvedata',
            }
        contract = self._resolve_contract(symbol, sec_type=sec_type, exchange=exchange, currency=currency)
        ticker = consume(
            self._rpc.rpc(return_type=Ticker).get_snapshot(contract, delayed)
        )

        # Handle deserialized ticker — contract may be dict/list after msgpack round-trip
        sym = ''
        con_id = ''
        tc = getattr(ticker, 'contract', None)
        if tc:
            if isinstance(tc, dict):
                sym = tc.get('symbol', '')
                con_id = tc.get('conId', '')
            elif hasattr(tc, 'symbol'):
                sym = tc.symbol
                con_id = tc.conId

        magnifier = price_magnifier(getattr(self, 'last_resolved', None))
        return with_a_word_on_the_book(self._strip_own_quotes([normalize_ib_quote({
            'source': 'ib',
            'symbol': sym,
            'conId': con_id,
            # Only where it is not 1: the figures below are then in hundredths
            # of the currency (pence in London), not in the currency.
            **({'price_magnifier': magnifier} if magnifier != 1 else {}),
            'time': getattr(ticker, 'time', None),
            'bid': getattr(ticker, 'bid', float('nan')),
            'bidSize': getattr(ticker, 'bidSize', float('nan')),
            'ask': getattr(ticker, 'ask', float('nan')),
            'askSize': getattr(ticker, 'askSize', float('nan')),
            'last': getattr(ticker, 'last', float('nan')),
            'lastSize': getattr(ticker, 'lastSize', float('nan')),
            'open': getattr(ticker, 'open', float('nan')),
            'high': getattr(ticker, 'high', float('nan')),
            'low': getattr(ticker, 'low', float('nan')),
            'close': getattr(ticker, 'close', float('nan')),
            'volume': getattr(ticker, 'volume', float('nan')),
            'halted': getattr(ticker, 'halted', float('nan')),
            'exchange': getattr(contract, 'primaryExchange', '') or getattr(contract, 'exchange', ''),
            'currency': getattr(contract, 'currency', ''),
            **not_live(ticker),              # nothing where it is live
        })])[0])

    def recent(self, symbol: Union[str, int], seconds: float, bar_size: str = '', ticks: bool = False, quotes: bool = False,
               exchange: str = '', currency: str = '', sec_type: str = 'STK') -> dict:
        """The last ``seconds`` of an instrument from IB: bars of a size that fits, or with ``ticks`` every trade and with
        ``quotes`` every bid and ask. A summary, and the rows as lists under ``columns`` (``trader.data.recent``)."""
        from trader.data import recent
        contract = self._resolve_contract(symbol, sec_type=sec_type, exchange=exchange, currency=currency)
        of = recent.asked(seconds, contract.secType or sec_type, bar_size, ticks, quotes)
        nothing = (f'there is nothing of {contract.symbol} in that time: the market was closed'
                   + (', nothing was traded, or this account has no live data for it: then what IB has ends fifteen minutes ago. Ask for a longer time, like --last 1h' if seconds <= 1800
                      else ', or nothing was traded. Ask for a longer time'))
        try:
            answer = consume(self._rpc.rpc(return_type=dict).get_recent(contract, seconds, of.what, of.bar_size, of.duration))
        except Exception as ex:
            if 'query returned no data' in str(ex):          # the last ten minutes of ASML in Amsterdam, 2026-12-28: "no data", and an hour of it was there
                raise ValueError(f'{nothing} ({ex})') from ex
            raise
        if not answer['rows']:
            raise ValueError(nothing)
        said = recent.told(answer['rows'], of, answer['at'], seconds, answer['whole'])
        unit, in_words = self._unit_of(contract)
        notes = [*in_words, *answer['said'], *said.get('notes', [])]
        columns, rows = said.pop('columns'), said.pop('rows')        # the notes stand before them: what is cut short is cut at its end
        return {**self._names(contract), **unit, **said, **({'notes': notes} if notes else {}), 'columns': columns, 'rows': rows}

    @staticmethod
    def _names(contract: Contract) -> dict:
        return {'symbol': contract.symbol, 'conId': contract.conId, 'secType': contract.secType, 'exchange': contract.primaryExchange or contract.exchange, 'currency': contract.currency}

    def _unit_of(self, contract: Contract) -> Tuple[dict, List[str]]:
        """What an answer says of the unit of its prices, where it is not the currency or not known; and in words."""
        magnifier = self._price_magnifier_of(contract)
        if contract.conId in self.__dict__.get('_price_units_unknown', ()):
            return {'price_unit_unknown': True}, [f'whether these prices are in {contract.currency} or in hundredths of it is not known']
        return ({}, []) if magnifier == 1 else ({'price_magnifier': magnifier}, [f'these prices are in {"hundredths" if magnifier == 100 else f"parts of 1/{magnifier}"} of {contract.currency}'])

    def trading_hours(self, symbol: Union[str, int], exchange: str = '', currency: str = '', sec_type: str = 'STK') -> dict:
        """When an instrument trades, as IBKR states it now for this one: its holidays and short days are in it."""
        from trader.data import trading_windows
        contract = self._resolve_contract(symbol, sec_type=sec_type, exchange=exchange, currency=currency)
        rows = consume(self._rpc.rpc(return_type=list[SecurityDefinition]).resolve_contract(Contract(conId=contract.conId)))     # not of the catalogue: that has the days on which it was written
        stated = next((row for row in rows if row.conId == contract.conId), None)
        if stated is None:
            raise ValueError(f'IBKR did not answer for {contract.symbol} (conId {contract.conId})')
        return {**self._names(contract), **trading_windows.of_instrument(stated.tradingHours, stated.liquidHours, stated.timeZoneId, dt.datetime.now().astimezone(), sec_type=contract.secType)}

    def glance(self, symbols: List[Union[str, int]], exchange: str = '', currency: str = '', sec_type: str = 'STK') -> List[dict]:
        """Each instrument at a glance (``trader.data.glance``), all of them at once. One that cannot be told has an ``error``."""
        from trader.data import glance
        from trader.listeners.ib_informational import refusal_in_words

        def why(ex: Any) -> str:
            return refusal_in_words(ex) or str(ex) or type(ex).__name__

        told: List[dict] = [{} for _ in symbols]
        contracts: Dict[int, Contract] = {}
        for number, symbol in enumerate(symbols):            # one after the other: a resolution that fails names its own
            try:
                contracts[number] = self._resolve_contract(symbol, sec_type=sec_type, exchange=exchange, currency=currency)
            except Exception as ex:                          # noqa: BLE001 - the others are told all the same
                told[number] = {'symbol': str(symbol), 'error': why(ex)}
        read = consume(self._rpc.rpc(return_type=list[dict]).get_glance(list(contracts.values()))) if contracts else []
        if any(num_or_none(of['quote'].get('bid')) and num_or_none(of['quote'].get('ask')) for of in read):
            quotes = self._strip_own_quotes([{**of['quote'], 'symbol': contract.symbol, 'conId': contract.conId} for contract, of in zip(contracts.values(), read)])
            for of, quote in zip(read, quotes):
                of['quote'] = quote if of['quote'] else {}
        for (number, contract), of in zip(contracts.items(), read):
            stated, in_words = self._unit_of(contract)
            try:                                             # how large a contract is, or that it is not known; and then not what a day of them is worth
                size = float(contract.multiplier) if contract.multiplier else 0.0 if contract.secType in ('FUT', 'OPT', 'FOP', 'WAR') else 1.0
            except (TypeError, ValueError):
                size = 0.0
            money = size / stated.get('price_magnifier', 1) if 'price_unit_unknown' not in stated and 0 < size < math.inf else None
            try:
                said = glance.told(of['minutes'], of['days'], of['quote'], of['at'], money, tuple(of['hours']) if of['hours'] else None)
            except ValueError as ex:
                told[number] = {'symbol': str(contract.symbol), 'conId': contract.conId, 'error': '; '.join([str(ex), *map(why, of['wrong'])])}
                continue
            notes = [*in_words, *said.pop('notes', []), *([f'the quote is {of["quote"]["market_data"]}: 15 minutes or more behind'] if of['quote'].get('market_data') else []),
                     *(['a contract is traded little until it is the nearest one: its volume of weeks and months says little'] if contract.secType == 'FUT' else []),
                     *([] if of['quote'] else ['there is no quote of it now']), *(of['quote'].get('quote_notes') or []), *dict.fromkeys(map(why, of['wrong']))]
            told[number] = {**self._names(contract), **stated, **said, **({'notes': notes} if notes else {})}
        return told

    def snapshot_batch(self, symbols: list[str], exchange: str = '',
                       currency: str = '', source: str = 'ib',
                       delayed: bool = False, failed: Optional[list] = None) -> list[dict]:
        """Get price snapshots for multiple *symbols* in one batch. A name that IB
        gave no quote for is in no row: with ``failed``, a list, it is put there,
        with IB's reason (``wrong``).

        Parameters
        ----------
        source : str
            'ib' (default) routes via trader_service. 'twelvedata' uses
            TD's ``/quote`` endpoint with comma-joined symbols (chunked at
            120/call, the upper bound on most TD plans). Same bid/ask
            limitation as :meth:`snapshot` — REST quote doesn't expose
            level-1 sides.
        """
        if source == 'twelvedata':
            if exchange or currency:
                raise ValueError('twelvedata snapshots cannot honour --exchange/--currency '
                                 '(it picks its own listing); use --source ib')
            results: list[dict] = []
            chunk_size = 120
            # IB's 'BRK B' is 'BRK.B' at the vendor. Every symbol is spelled
            # before the first request, so one that cannot be is refused
            # without half a batch having been asked for.
            asked = [vendor_ticker(s.upper()) for s in symbols]
            for i in range(0, len(symbols), chunk_size):
                chunk = symbols[i:i + chunk_size]
                asked_chunk = asked[i:i + chunk_size]
                joined = ','.join(asked_chunk)
                raw = self._twelvedata_client.quote(symbol=joined).as_json()
                # TD returns either a single dict (one symbol) or
                # {SYMBOL: {...}} keyed by uppercase ticker (multiple).
                if isinstance(raw, dict) and 'symbol' in raw and len(chunk) == 1:
                    payload_map = {raw.get('symbol', asked_chunk[0]): raw}
                else:
                    payload_map = raw if isinstance(raw, dict) else {}
                for sym, asked_sym in zip(chunk, asked_chunk):
                    payload = payload_map.get(asked_sym) or payload_map.get(sym) or {}
                    if not payload:
                        results.append({'symbol': sym.upper(), 'last': float('nan')})
                        continue
                    def _f(k, p=payload):
                        v = p.get(k)
                        if v in (None, ''):
                            return float('nan')
                        try:
                            return float(v)
                        except (TypeError, ValueError):
                            return float('nan')
                    results.append({
                        'symbol': payload.get('symbol', sym.upper()),
                        'time': payload.get('datetime'),
                        'bid': float('nan'),
                        'ask': float('nan'),
                        'last': _f('close'),
                        'open': _f('open'),
                        'high': _f('high'),
                        'low': _f('low'),
                        'close': _f('previous_close'),   # previous session close, as for IB
                        'volume': _f('volume'),
                        'previous_close': _f('previous_close'),
                        'change': _f('change'),
                        'change_pct': _f('percent_change'),
                        'exchange': payload.get('exchange', ''),
                        'currency': payload.get('currency', ''),
                        'source': 'twelvedata',
                    })
            return results

        contracts = []
        for sym in symbols:
            contract = self._resolve_contract(sym, exchange=exchange, currency=currency)
            contracts.append(contract)
        # Live quotes unless asked otherwise — this was hard-coded delayed=True,
        # silently serving 15-minute-old prices from `snapshot-batch`.
        rows = consume(
            self._rpc.rpc(return_type=list[dict]).get_snapshots_batch(contracts, delayed, **({} if failed is None else {'why': True}))
        ) or []
        if failed is not None:
            failed += [row for row in rows if 'wrong' in row]
            rows = [row for row in rows if 'wrong' not in row]
        return [*map(with_a_word_on_the_book, self._strip_own_quotes([normalize_ib_quote(dict(r)) for r in rows]))]

    def snapshots_by_symbol(self, symbols: list[str], exchange: str = '',
                            currency: str = '', delayed: bool = False) -> Dict[str, Optional[dict]]:
        """IB snapshots for many symbols in ONE batch, keyed by the symbol as
        asked. A symbol that cannot be resolved, or that IB does not answer
        for, maps to None - one bad name never costs the others their quote
        (``snapshot_batch`` raises for the whole list, and leaves a failed
        symbol out of rows that carry IB's spelling, not the caller's).

        This is what a caller pricing a list wants: asked one at a time, each
        symbol with no bid/ask (a closed venue) waits out the snapshot path's
        partial wait by itself - twelve minutes for a 60-name sleeve.
        """
        resolved: list = []
        out: Dict[str, Optional[dict]] = {}
        for sym in symbols:
            out[sym] = None
            try:
                resolved.append((sym, self._resolve_contract(sym, exchange=exchange, currency=currency)))
            except Exception as ex:
                logger.warning('snapshot: %s could not be resolved: %s', sym, ex)
        if not resolved:
            return out
        rows = consume(
            self._rpc.rpc(return_type=list[dict]).get_snapshots_batch([c for _, c in resolved], delayed)
        ) or []
        by_conid: Dict[int, dict] = {}
        for row in self._strip_own_quotes([normalize_ib_quote(dict(r)) for r in rows]):
            try:
                by_conid[int(row.get('conId') or 0)] = row
            except (TypeError, ValueError):
                continue
        for sym, contract in resolved:
            out[sym] = by_conid.get(int(getattr(contract, 'conId', 0) or 0)) if getattr(contract, 'conId', 0) else None
        return out

    def depth(self, symbol: Union[str, int], num_rows: int = 5,
              exchange: str = '', currency: str = '',
              is_smart_depth: bool = False) -> dict:
        """Get Level 2 market depth (order book) for *symbol*."""
        contract = self._resolve_contract(symbol, exchange=exchange, currency=currency)
        return consume(
            self._rpc.rpc(return_type=dict).get_market_depth(contract, num_rows, is_smart_depth)
        )

    def subscribe_ticks(
        self,
        symbol: Union[str, int],
        callback: Callable[[Any], None],
        topic: str = 'ticker',
        delayed: bool = False,
        exchange: str = '',
        currency: str = '',
        sec_type: str = 'STK',
    ) -> Subscription:
        """Subscribe to live tick data for *symbol*.

        *callback* fires on a background thread each time a tick arrives.
        Call ``subscription.stop()`` to unsubscribe: the service then ends the
        instrument's stream unless something else needs it. A process that is
        killed instead is noticed by the service within two minutes.
        """
        contract = self._resolve_contract(symbol, exchange=exchange, currency=currency,
                                          **({'sec_type': sec_type} if sec_type != 'STK' else {}))
        # Tell trader_service to publish ticks for this contract, for as long
        # as this subscription renews its request.
        viewer = uuid.uuid4().hex
        renew_every: Optional[float] = None
        try:
            renew_every = float(consume(self._rpc.rpc(return_type=float).view_contract(contract, delayed, viewer))) / 3
        except AttributeError as ex:
            if 'view_contract' not in str(ex):
                raise
            # A trader_service from before 2026-12-23: its streams stay open.
            self._rpc.rpc().publish_contract(contract, delayed)

        sub = Subscription()
        wanted = int(getattr(contract, 'conId', 0) or 0)

        def _renew() -> None:
            # Also what opens the stream again after a restart of the service.
            try:
                consume(self._rpc.rpc(return_type=float, timeout=2.0).view_contract(contract, delayed, viewer))
            except Exception as ex:
                logging.debug('the stream of %s could not be renewed: %s', wanted, ex)

        def _release() -> None:
            try:
                consume(self._rpc.rpc(return_type=bool, timeout=2.0).release_view(wanted, viewer))
            except Exception as ex:
                logging.debug('the stream of %s could not be released, it ends by itself: %s', wanted, ex)

        def _listener():
            ctx = zmq.Context()
            socket = ctx.socket(zmq.SUB)
            socket.connect(f'{self._pubsub_address}:{self._pubsub_port}')
            socket.setsockopt_string(zmq.SUBSCRIBE, topic)
            socket.setsockopt(zmq.RCVTIMEO, 1000)  # 1s poll

            renewed_at = time.monotonic()
            try:
                while not sub._stop_event.is_set():
                    if renew_every is not None and time.monotonic() - renewed_at >= renew_every:
                        renewed_at = time.monotonic()
                        _renew()
                    try:
                        frames = socket.recv_multipart()
                        if len(frames) >= 2:
                            obj = unpack(frames[1])
                            if tick_is_for(obj, wanted):
                                callback(obj)
                    except zmq.Again:
                        continue
                    except zmq.ZMQError:
                        break
            finally:
                socket.close()
                ctx.term()
                if renew_every is not None:
                    _release()

        sub._thread = threading.Thread(target=_listener, daemon=True)
        sub._thread.start()
        self._subscriptions.append(sub)
        return sub

    # ------------------------------------------------------------------
    # Strategies
    # ------------------------------------------------------------------

    def strategies(self) -> pd.DataFrame:
        """List configured strategies."""
        from trader.trading.strategy import StrategyConfig
        result: SuccessFail = consume(
            self._rpc.rpc(return_type=SuccessFail[list[StrategyConfig]]).get_strategies()
        )
        if result.is_success() and result.obj:
            from trader.trading.strategy import StrategyState
            rows = []
            for s in result.obj:
                # str() of an IntEnum is its number on py3.11+ ('3'); consumers
                # (dashboard, LLM loop) need the name — the dashboard marked
                # every strategy disabled because '3' != 'RUNNING'.
                try:
                    state_code = int(s.state)
                    state_name = StrategyState(state_code).name
                except (TypeError, ValueError):
                    state_code, state_name = None, str(s.state)
                row = {
                    'name': s.name,
                    'state': state_name,
                    'state_code': state_code,
                    'bar_size': str(s.bar_size),
                    'conids': s.conids or [],
                    'hist_days_prior': s.historical_days_prior,
                    'auto_execute': getattr(s, 'auto_execute', False),
                }
                params = getattr(s, 'params', None)
                if params:
                    row['params'] = params
                rows.append(row)
            return pd.DataFrame(rows)
        if not result.is_success() and result.error:
            # It read as "no strategies are loaded" while the service was down.
            raise ConnectionError(str(result.error))
        return pd.DataFrame()

    def enable_strategy(self, name: str, *, timeout: float = 125.0) -> SuccessFail:
        """Enable a strategy by name."""
        return consume(self._rpc.rpc(timeout=timeout).enable_strategy(name))

    def disable_strategy(self, name: str) -> SuccessFail:
        """Disable a strategy by name."""
        return consume(self._rpc.rpc().disable_strategy(name))

    def reload_strategies(self, *, timeout: float = 125.0, recheck_arming: bool = False) -> SuccessFail:
        """Reload strategies from YAML config and re-subscribe to instruments.

        ``recheck_arming=True`` (owner decision 49) also asks the runtime to
        re-examine every strategy that was loaded DISARMED for want of a
        gauntlet PASS: one whose PASS now exists is loaded again, armed. It is
        the operator's reload only; without it this call is the reload it
        always was (a deploy / undeploy confirms itself with that one) and the
        keyword is not sent at all. A service that does not know the keyword
        answers a TypeError before it reloads anything.
        """
        if recheck_arming is True:
            return consume(self._rpc.rpc(timeout=timeout).reload_strategies(recheck_arming=True))
        return consume(self._rpc.rpc(timeout=timeout).reload_strategies())

    def adopt_legacy_holding(self, strategy: str, conid: int,
                             avg_cost: Optional[float] = None) -> SuccessFail:
        """Attest that a holding attributed before ownership epochs belongs to *strategy*.

        Forwarded by trader_service to strategy_service like enable/disable/
        reload. Assigns the epoch and cost basis the executor needs to close,
        emergency-close and re-protect the holding; the broker position must
        corroborate the attributed quantity.
        """
        return consume(self._rpc.rpc(return_type=SuccessFail[dict]).adopt_legacy_holding(
            strategy, int(conid), avg_cost))

    # -- operator reconciliation tools (2026-09-14) ---------------------------
    # The execution contract replaced "refuse" with "defer" for exits whose
    # capacity is uncertain (unconfirmed sends, never-submitted intents, a
    # restore marker). Every deferral needs a HUMAN path out, or a stuck state
    # becomes a naked position with an actionable-sounding log line and no
    # action. None of these is ever invoked automatically; the settle/resolve/
    # acknowledge calls record an audit event naming the reason.

    def list_execution_intents(self, strategy: Optional[str] = None,
                               conid: Optional[int] = None,
                               active_only: bool = True) -> list[dict]:
        """Executor intents from the strategy_service SQLite journal.

        Forwarded by trader_service to strategy_service like adopt. Each row
        says what it is (kind/status), what it blocks (opens, exits) and why.
        """
        rows = self._rpc.rpc(return_type=list[dict]).list_execution_intents(
            strategy, None if conid is None else int(conid), bool(active_only))
        return list(rows or [])

    def strategy_holdings(self, conid: Optional[int] = None) -> list[dict]:
        """Holdings the strategy executor attributes to a strategy:
        ``[{strategy, conid, quantity, protective_order_id}]``. Raises when
        strategy_service cannot be asked — that is not "nobody holds it"."""
        rows = self._rpc.rpc(return_type=list[dict]).list_strategy_holdings(
            None if conid is None else int(conid))
        return list(rows or [])

    def close_strategy_holding(self, strategy: str, conid: int, reason: str = '') -> SuccessFail:
        """Close a strategy's holding THROUGH its executor: the strategy's
        protective stop is cancelled first, the order is attributed to the
        strategy and the holding is retired with it. ``obj`` is the executor's
        report (``status``: SUBMITTED / CLOSED / DEFERRED / PENDING)."""
        return consume(self._rpc.rpc(return_type=SuccessFail[dict]).close_strategy_holding(
            str(strategy), int(conid), str(reason or '')))

    def resolve_execution_intent(self, intent_id: str, reason: str,
                                 stop_filled: Optional[float] = None) -> SuccessFail:
        """Operator resolution of an intent that has NO broker evidence.

        Refused server-side when the intent has order ids with a live status or
        the intent-scoped broker snapshot shows matching orders — resolving
        those would hide real exposure. Never automatic.

        ``stop_filled`` releases a PROTECTIVE intent whose order the trader
        lists from its journal alone (the broker has not reported it on the
        current connection): the shares of that stop that filled while MMR was
        not listening, 0 when it was cancelled unfilled. The fill is booked to
        the strategy's holding first. Sent only when stated.
        """
        if stop_filled is None:
            return consume(self._rpc.rpc(return_type=SuccessFail[dict]).resolve_execution_intent(
                str(intent_id), str(reason)))
        return consume(self._rpc.rpc(return_type=SuccessFail[dict]).resolve_execution_intent(
            str(intent_id), str(reason), float(stop_filled)))

    def list_order_reservations(self, account: Optional[str] = None,
                                include_settled: bool = False) -> list[dict]:
        """Server-side physical order reservations (the capacity ledger that
        makes a second executable exit impossible). ``blocking`` rows are the
        ones currently deferring reductions on their instrument."""
        rows = self._rpc.rpc(return_type=list[dict]).list_order_reservations(
            account, bool(include_settled))
        return list(rows or [])

    def settle_order_reservation(self, intent_id: str, client_id: int,
                                 order_id: int, reason: str) -> dict:
        """Operator settlement of a reservation with no matching broker
        observation. Refused server-side if a live observation matches."""
        return self._rpc.rpc(return_type=dict).settle_order_reservation(
            str(intent_id), int(client_id), int(order_id), str(reason))

    def restore_marker_status(self) -> dict:
        """Whether a restore-time BROKER_RECONCILIATION_REQUIRED marker is
        refusing opens, and what it records."""
        return self._rpc.rpc(return_type=dict).restore_marker_status()

    def acknowledge_restore_marker(self, reason: str) -> dict:
        """Acknowledge the restore marker after reviewing broker truth. This
        is the deliberate human act the backup contract requires before the
        stack may open new exposure again."""
        return self._rpc.rpc(return_type=dict).acknowledge_restore_marker(str(reason))

    def check_ib_upstream(self) -> Optional[str]:
        """Check if IB Gateway has upstream connectivity. Returns error string or None if OK."""
        try:
            svc_status = consume(self._rpc.rpc(return_type=dict).get_status())
            if not svc_status.get('ib_upstream_connected', True):
                return svc_status.get('ib_upstream_error', 'IB Gateway is not connected to IBKR servers')
        except Exception:
            pass
        return None

    # ------------------------------------------------------------------
    # Historical Data (via data_service RPC)
    # ------------------------------------------------------------------

    def pull_massive(
        self,
        symbols: Optional[List[str]] = None,
        universe: Optional[str] = None,
        bar_size: str = '1 day',
        prev_days: int = 30,
        force: bool = False,
    ) -> dict:
        """Download historical data from Massive.com via the data_service."""
        return consume(
            self._data_rpc.rpc(return_type=dict).pull_massive(
                symbols=symbols, universe=universe, bar_size=bar_size, prev_days=prev_days,
                force=force,
            )
        )

    def pull_twelvedata(
        self,
        symbols: Optional[List[str]] = None,
        universe: Optional[str] = None,
        bar_size: str = '1 day',
        prev_days: int = 30,
        force: bool = False,
    ) -> dict:
        """Download historical data from TwelveData via the data_service."""
        return consume(
            self._data_rpc.rpc(return_type=dict).pull_twelvedata(
                symbols=symbols, universe=universe, bar_size=bar_size, prev_days=prev_days,
                force=force,
            )
        )

    def pull_ib(
        self,
        symbols: Optional[List[str]] = None,
        universe: Optional[str] = None,
        bar_size: str = '1 min',
        prev_days: int = 5,
        ib_client_id: int = 10,
        force: bool = False,
    ) -> dict:
        """Download historical data from IB via the data_service."""
        return consume(
            self._data_rpc.rpc(return_type=dict).pull_ib(
                symbols=symbols, universe=universe, bar_size=bar_size,
                prev_days=prev_days, ib_client_id=ib_client_id, force=force,
            )
        )

    def data_service_status(self) -> dict:
        """Check data_service status (running jobs, etc.)."""
        return consume(self._data_rpc.rpc(return_type=dict).status())

    def history_list(self, symbol: Optional[str] = None, bar_size: Optional[str] = None) -> pd.DataFrame:
        """List downloaded history in DuckDB, grouped by symbol and bar_size.

        Returns a DataFrame with columns: symbol, name, bar_size, start, end, rows.
        Resolves conIds to ticker names via local universes (no service needed).
        """
        from trader.data.duckdb_store import DuckDBDataStore
        from trader.data.universe import UniverseAccessor

        cfg = self._container.config()
        db_path = cfg.get('duckdb_path', '')
        # Bars live in the HISTORY database; the universe catalogue in the main
        # one. Reading tick_data from duckdb_path listed whatever happened to
        # be in the main DB (usually nothing) whenever the two are split.
        store = DuckDBDataStore(cfg.get('history_duckdb_path', '') or db_path)

        # Build the query with optional filters
        conditions = []
        params: list = []
        if symbol:
            # Could be a ticker name or conId — we'll filter after resolving
            pass
        if bar_size:
            conditions.append("bar_size = ?")
            params.append(bar_size)

        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""

        def _query(conn):
            result = conn.execute(f"""
                SELECT symbol, bar_size, MIN(date) as start, MAX(date) as end, COUNT(*) as rows
                FROM {store.TABLE_NAME}
                {where}
                GROUP BY symbol, bar_size
                ORDER BY symbol, bar_size
            """, params or None)
            return result.fetchdf()

        df = store._db.execute_atomic(_query)
        if df.empty:
            return pd.DataFrame(columns=['symbol', 'name', 'bar_size', 'start', 'end', 'rows'])

        # Build a conId → ticker name mapping from universes
        universe_lib = cfg.get('universe_library', 'Universes')
        accessor = UniverseAccessor(db_path, universe_lib)
        conid_map: Dict[str, str] = {}
        try:
            for u in accessor.get_all():
                for d in u.security_definitions:
                    conid_map[str(d.conId)] = d.symbol
        except Exception:
            pass

        df['name'] = df['symbol'].map(lambda s: conid_map.get(s, ''))

        # If filtering by ticker name, apply now
        if symbol:
            # Try matching by conId string or by resolved name
            mask = (df['symbol'] == symbol) | (df['name'].str.upper() == symbol.upper())
            df = df[mask]

        # Reorder columns
        df = df[['symbol', 'name', 'bar_size', 'start', 'end', 'rows']]
        return df.reset_index(drop=True)

    # ------------------------------------------------------------------
    # Account / Status
    # ------------------------------------------------------------------

    def account(self) -> str:
        """Return the IB account ID."""
        return consume(self._rpc.rpc(return_type=str).get_ib_account())

    def account_cash(self) -> dict:
        """Per-currency cash balances for the configured account.

        Returns ``{account, base_currency, currencies: {CUR: {cash,
        exchange_rate, base_value}}, total_base_value}``. Scoped to the
        configured ``ib_account`` — a multi-account login won't leak another
        account's cash.
        """
        return consume(self._rpc.rpc(return_type=dict).get_account_cash_by_currency())

    def get_risk_limits(self) -> dict:
        """Get current risk gate limits from trader_service."""
        return consume(self._rpc.rpc(return_type=dict).get_risk_limits())

    def set_risk_limits(self, **kwargs) -> dict:
        """Update risk gate limits on trader_service. Returns updated limits."""
        return consume(self._rpc.rpc(return_type=dict).set_risk_limits(**kwargs))

    # ------------------------------------------------------------------
    # Trading filters (local YAML, no RPC needed)
    # ------------------------------------------------------------------

    def get_filters(self) -> dict:
        """Load current trading filters from YAML config."""
        from trader.trading.trading_filter import TradingFilter
        return TradingFilter.load().to_dict()

    def set_filters(self, **kwargs) -> dict:
        """Update specific filter fields and save."""
        from trader.trading.trading_filter import TradingFilter
        tf = TradingFilter.load()
        for key, value in kwargs.items():
            if hasattr(tf, key):
                setattr(tf, key, value)
        tf.save()
        return tf.to_dict()

    def add_to_filter_list(self, list_name: str, symbols: list[str]) -> dict:
        """Add symbols to a named list (denylist, allowlist, etc.)."""
        from trader.trading.trading_filter import TradingFilter
        tf = TradingFilter.load()
        current = getattr(tf, list_name, [])
        for sym in symbols:
            s = sym.upper()
            if s not in current:
                current.append(s)
        setattr(tf, list_name, current)
        tf.save()
        return tf.to_dict()

    def remove_from_filter_list(self, list_name: str, symbols: list[str]) -> dict:
        """Remove symbols from a named list."""
        from trader.trading.trading_filter import TradingFilter
        tf = TradingFilter.load()
        current = getattr(tf, list_name, [])
        upper_syms = {s.upper() for s in symbols}
        setattr(tf, list_name, [s for s in current if s.upper() not in upper_syms])
        tf.save()
        return tf.to_dict()

    def reset_filters(self) -> dict:
        """Reset all filters to defaults."""
        from trader.trading.trading_filter import TradingFilter
        tf = TradingFilter.default()
        tf.save()
        return tf.to_dict()

    def get_service_status(self) -> Dict:
        """Raw ``get_status`` RPC — connectivity flags only, none of the
        account-value aggregation ``status()`` does. Cheap enough for
        healthchecks and `mmr verify`."""
        return self._rpc.rpc(return_type=dict).get_status()

    def ping_ib(self) -> Dict:
        """Live IB socket round-trip via trader_service (reqCurrentTime).
        The honest liveness probe: ``get_status()``'s flags can freeze true
        on a half-open socket (AUDIT_ROADMAP G3), a real request/response
        cannot. Returns ``{'ok': bool, 'ib_server_time'|'error': ...}``."""
        return self._rpc.rpc(return_type=dict).ping_ib()

    def trading_mode(self, timeout: float = 2.0) -> Optional[str]:
        """The mode of the trader_service this client talks to.

        ``'paper'`` or ``'live'``, from the account that service is pinned to
        (see :func:`account_trading_mode`); None when the service cannot be
        asked within ``timeout`` seconds. It is the SERVICE that decides,
        never this process's ``trading_mode`` setting: a CLI configured for
        paper can be pointed at a live service, and its prompt must say live.
        """
        try:
            account = consume(self._rpc.rpc(return_type=str, timeout=timeout).get_ib_account())
        except Exception:
            return None
        return account_trading_mode(account)

    def trading_identity(self, timeout: float = 2.0) -> Optional[dict]:
        """What the trader_service this client talks to states about itself:
        ``{account, paper_account, mode, boot_id}`` (``get_trading_identity``),
        or None when it cannot be asked within ``timeout`` seconds - no reply,
        or a service that predates the call. One request, nothing added: the
        strategy executor reads it before each opening and decides nothing on
        an answer it does not get.
        """
        try:
            answer = consume(self._rpc.rpc(return_type=dict, timeout=timeout).get_trading_identity())
        except Exception:
            return None
        return answer if isinstance(answer, dict) else None

    def link_status(self, timeout: float = 2.0) -> Optional[dict]:
        """What the trader_service says about its own link to IB, in one call.

        The service's status dict as it sends it (``ib_connected``,
        ``ib_upstream_connected``, ``ib_upstream_error``, ``ib_upstream_down_s``,
        ``ib_answering``, ``ib_silent_s``, ``ib_farms_down``,
        ``gateway_recovery`` ...), or None when the service
        cannot be asked within ``timeout`` seconds. Unlike :meth:`status` it
        makes one request and adds nothing: it is what the REPL prompt reads.
        """
        try:
            answer = consume(self._rpc.rpc(return_type=dict, timeout=timeout).get_status())
        except Exception:
            return None
        return answer if isinstance(answer, dict) else None

    def status(self) -> dict:
        """Check connectivity to trader_service via ZMQ RPC with diagnostics.

        Returns raw structured values — no Rich markup, no pre-formatted
        currency strings. The CLI's status command formats these for
        human display; programmatic consumers (and `--json` output)
        get clean numbers.

        Schema:
            connected: bool
            account: str (account number) — only when connected
            ib_upstream_connected: bool
            ib_upstream_error: str (only when ib_upstream_connected is False)
            ib_upstream_down_s: float - seconds since IB reported its IBKR
                connection lost (1100) on the connected socket with no
                "restored" since; absent when no 1100 stands
            gateway_recovery: dict - the gateway's IBKR session as the
                trader's connection shows it, and what the gateway-side
                watchdog will do about a lost one: {state: ok | down |
                partial | lost, held_s, need_s, why, statement: written | off
                | unwritable: ..., hold: bool, unanswered_s, prospect: str,
                watchdog?: {at, gateway, policy, reason, interval, checks,
                verdict, age_s}, last_restart?: {at, cause, gateway, age_s}}.
                Absent when the service does not assess it
                (gateway_lost_after_s: 0, or an older trader_service)
            account_values: dict[str, dict] — for each of NetLiquidation,
                TotalCashValue, AvailableFunds, BuyingPower:
                    {value: float, currency: str}
                (omitted when account values aren\'t streaming; NetLiquidation
                alone is omitted when its row carries no number - one of
                IBKR\'s "no value" markers, read as the server reads it)
            account_values_warning: str (only when values can\'t be fetched,
                or the NetLiquidation row carries no number)
            leverage: float (gross_position / net_liquidation), nullable;
                absent when NetLiquidation carries no number
            margin_used: dict {init_margin: float, net_liq: float, currency: str}, nullable;
                absent when NetLiquidation carries no number
            cushion: float, nullable
            positions: int (count of non-zero positions)
            pnl: dict {daily, unrealized, realized, total} as floats, each the
                sum over positions of a figure IB reports in the INSTRUMENT\'s
                currency — NOT converted, and not NetLiquidation\'s currency
                unless every position happens to be in it. The block says
                what it is: ``currency`` is the single currency, \'MIXED\' when
                positions span several (then ``note`` explains and the four
                sums add unlike amounts), None with no positions;
                ``currencies`` lists them; ``mixed_currencies`` is the bool;
                ``by_currency`` holds the same four figures per currency.
                For a base-currency daily figure use ``portfolio_snapshot``.
            open_orders: int
            unsettled_reservations: int | None - the reservation rows that
                hold exit capacity now, as the trader pulse counts them; None
                while the service has not counted them (after a start, until
                the journal's rows are first read whole). Absent from an
                older trader_service
            daily_loss_refuses_openings: {daily_pnl, max_daily_loss} - only
                while the daily-loss check refuses every opening: the ACCOUNT's
                figure it reads, which ``pnl`` is not
            daily_figure: {ibkr, judged} - only while the check judges another
                figure than IB's, because a currency was traded
            account_day: {judged, ibkr, realized, unrealized} in the account's
                currency - the day of the whole ACCOUNT: what the daily-loss
                check goes by, what IBKR says, and what that is made of.
                ``pnl`` lacks every position that was closed today. Absent
                until IBKR has told it, and from an older trader_service
            streaming: int (count of contracts being streamed)
            pending_proposals: int
        """
        try:
            acct = consume(self._rpc.rpc(return_type=str).get_ib_account())
        except Exception:
            return {'connected': False}

        result: dict = {'connected': True, 'account': acct}
        svc_status = {}

        try:
            svc_status = consume(self._rpc.rpc(return_type=dict).get_status())
            result['ib_upstream_connected'] = svc_status.get('ib_upstream_connected', True)
            if not result['ib_upstream_connected']:
                result['ib_upstream_error'] = svc_status.get('ib_upstream_error', 'unknown')
            # Whether IB answered the trader's last live request. The two
            # flags above stay true on a dead link to the gateway.
            if 'ib_answering' in svc_status:
                result['ib_answering'] = svc_status['ib_answering']
                if svc_status['ib_answering'] is False:
                    result['ib_silent_s'] = svc_status.get('ib_silent_s')
                    result['ib_answering_error'] = svc_status.get('ib_answering_error', '')
            # Data farms the gateway reports broken. With every farm listed
            # the gateway has probably lost IBKR, and nothing above shows it.
            if svc_status.get('ib_farms_down'):
                result['ib_farms_down'] = list(svc_status['ib_farms_down'])
            # The gateway logged out of IBKR with its API port up (2026-12-10):
            # what the trader's connection shows, what it has stated for the
            # gateway's watchdog, and what that watchdog will do.
            if isinstance(svc_status.get('gateway_recovery'), dict):
                result['gateway_recovery'] = dict(svc_status['gateway_recovery'])
            if svc_status.get('ib_upstream_down_s') is not None:
                result['ib_upstream_down_s'] = svc_status['ib_upstream_down_s']
            # The reservations that hold exit capacity now (the pulse's
            # figure). The service states it and this copy left it out, so
            # the documents' "in the pulse and in `status`" was true of the
            # service's status only (AUDIT_ROADMAP K5). None is the service's
            # own "not counted yet" and is passed on as it is.
            if 'unsettled_reservations' in svc_status:
                result['unsettled_reservations'] = svc_status['unsettled_reservations']
            if isinstance(svc_status.get('daily_loss_refuses_openings'), dict):
                result['daily_loss_refuses_openings'] = svc_status['daily_loss_refuses_openings']
            for told in ('daily_figure', 'account_day'):
                if isinstance(svc_status.get(told), dict):
                    result[told] = svc_status[told]
        except Exception:
            pass

        try:
            acct_vals = consume(
                self._rpc.rpc(return_type=dict).get_account_values()
            )
            if acct_vals and 'NetLiquidation' in acct_vals:
                # Raw structured account values (value + currency separated).
                # Lets consumers do math; CLI formats for display.
                # The NetLiquidation row is read as the server reads it
                # (``account_money``): None when it carries no number. One of
                # IBKR's "no value" markers ('2147483647') was shown as the
                # account's value, with a leverage and a margin figure
                # computed against it. Such a row is not shown, neither is
                # anything computed from it, and the warning below says so.
                net_liq_entry = acct_vals.get('NetLiquidation')
                net_liq: Optional[float] = (
                    account_money(net_liq_entry['value']) if net_liq_entry else None)
                account_values: dict[str, dict] = {}
                for key in ('NetLiquidation', 'TotalCashValue', 'AvailableFunds', 'BuyingPower'):
                    entry = acct_vals.get(key)
                    if entry:
                        if key == 'NetLiquidation':
                            if net_liq is None:
                                continue
                            value = net_liq
                        else:
                            value = float(entry['value'])
                        account_values[key] = {
                            'value': value,
                            'currency': entry['currency'],
                        }
                if account_values:
                    result['account_values'] = account_values

                # Leverage / margin info
                gross_pos_entry = acct_vals.get('GrossPositionValue')
                init_margin_entry = acct_vals.get('InitMarginReq')
                cushion_entry = acct_vals.get('Cushion')

                if net_liq_entry and gross_pos_entry:
                    gross_pos = float(gross_pos_entry['value'])
                    if net_liq is not None and net_liq > 0:
                        result['leverage'] = round(gross_pos / net_liq, 4)

                if init_margin_entry and net_liq_entry:
                    init_margin = float(init_margin_entry['value'])
                    if net_liq is not None:
                        result['margin_used'] = {
                            'init_margin': init_margin,
                            'net_liq': net_liq,
                            'currency': init_margin_entry.get('currency', net_liq_entry.get('currency', '')),
                        }

                if cushion_entry:
                    try:
                        result['cushion'] = float(cushion_entry['value'])
                    except (TypeError, ValueError):
                        result['cushion'] = None

                if net_liq_entry and net_liq is None:
                    unreadable = (
                        f'{_net_liquidation_unreadable(net_liq_entry["value"])}; it is not '
                        f'shown, and the figures computed from it are left out')
                    result['account_values_warning'] = unreadable
                    logger.warning('status: %s', unreadable)
            else:
                # acct_vals is empty / missing NetLiquidation. This is the
                # classic IB-Gateway-demo-account symptom (DUM* accounts don't
                # stream account values), or the gateway hasn't authenticated
                # yet. Surface it instead of silently producing a status with
                # no balance fields.
                hint = (
                    f"No account values streaming for {acct} "
                    "(IB Gateway demo account / not yet authenticated / "
                    "real account login required). "
                    "VNC into ib-gateway at vnc://localhost:5901 and re-enter "
                    "your real IBKR paper or live credentials, then update "
                    "ib_paper_account in trader.yaml."
                )
                result['account_values_warning'] = hint
                logger.warning(hint)
        except Exception as exc:
            # Don't swallow silently — emit at debug so production logs aren't
            # spammed but devs can `--debug` to see the underlying failure.
            logger.debug("status(): get_account_values RPC failed", exc_info=exc)
            result['account_values_warning'] = (
                f"Failed to fetch account values: {type(exc).__name__}: {exc}"
            )

        try:
            summaries = consume(
                self._rpc.rpc(return_type=list[PortfolioSummary]).get_portfolio_summary()
            )
            positions = []
            for p in (summaries or []):
                if isinstance(p, (list, tuple)) and not hasattr(p, 'account'):
                    contract, position, _, _, _, unrealized, realized, _, daily = p
                else:
                    contract, position, unrealized, realized, daily = (
                        p.contract, p.position, p.unrealizedPNL, p.realizedPNL, p.dailyPNL
                    )
                if abs(position) > 0:
                    currency = (contract.get('currency') if isinstance(contract, dict)
                                else getattr(contract, 'currency', ''))
                    positions.append((unrealized, realized, daily,
                                      str(currency or '') or 'UNKNOWN'))

            result['positions'] = len(positions)

            # Raw P&L floats. NaN-guard so json serializers don\'t emit
            # non-conformant `NaN` (which the agent saw as "[red]-$nan[/red]"
            # bleed-through under the old Rich-formatted path).
            def _safe(val):
                try:
                    val = float(val)
                except (TypeError, ValueError):
                    return None
                return None if val != val else val  # NaN check

            unrealized = sum(_safe(u) or 0.0 for u, _, _, _ in positions)
            realized = sum(_safe(r) or 0.0 for _, r, _, _ in positions)
            daily = sum(_safe(d) or 0.0 for _, _, d, _ in positions)

            # IB reports each position's PnL in the INSTRUMENT's currency, so
            # the sums above add USD to AUD in a multi-currency book. The keys
            # and their values stay as they were (consumers read them); the
            # block now says what currency they are in, or that they mix.
            by_currency: Dict[str, Dict[str, float]] = {}
            for u, r, d, ccy in positions:
                bucket = by_currency.setdefault(
                    ccy, {'daily': 0.0, 'unrealized': 0.0, 'realized': 0.0, 'total': 0.0})
                bucket['daily'] += _safe(d) or 0.0
                bucket['unrealized'] += _safe(u) or 0.0
                bucket['realized'] += _safe(r) or 0.0
                bucket['total'] = bucket['unrealized'] + bucket['realized']
            currencies = sorted(by_currency)
            mixed = len(currencies) > 1

            pnl: Dict[str, Any] = {
                'daily': daily,
                'unrealized': unrealized,
                'realized': realized,
                'total': unrealized + realized,
                'currency': 'MIXED' if mixed else (currencies[0] if currencies else None),
                'currencies': currencies,
                'mixed_currencies': mixed,
                'by_currency': by_currency,
            }
            if mixed:
                pnl['note'] = (
                    'daily / unrealized / realized / total add amounts in different '
                    f'currencies ({", ".join(currencies)}) and are not converted; read '
                    'by_currency, or portfolio-snapshot for a base-currency daily figure')
            result['pnl'] = pnl
        except Exception:
            result['positions'] = None

        try:
            result['open_orders'] = (svc_status['open_orders'] if 'open_orders' in svc_status
                                     else len(self._working_trades()))
        except Exception:
            result['open_orders'] = None

        try:
            pubs = consume(
                self._rpc.rpc(return_type=list[int]).get_published_contracts()
            )
            result['streaming'] = len(pubs or [])
        except Exception:
            pass

        try:
            try:
                count = self._rpc.rpc(return_type=int).get_pending_proposal_count()
            except AttributeError:
                count = None  # legacy service
            if type(count) is not int:
                count = self._proposal_store().count_pending()
            result['pending_proposals'] = count if type(count) is int else None
        except Exception:
            result['pending_proposals'] = None

        return result

    # ------------------------------------------------------------------
    # Financial Statements (via Massive.com REST API)
    # ------------------------------------------------------------------

    @property
    def _massive_client(self):
        """Lazy-init Massive.com REST client."""
        if self._massive_rest_client is None:
            from massive import RESTClient
            cfg = self._container.config()
            api_key = cfg.get('massive_api_key', '')
            if not api_key:
                raise ValueError("massive_api_key not configured in trader.yaml")
            self._massive_rest_client = RESTClient(api_key=api_key)
        return self._massive_rest_client

    @property
    def _twelvedata_client(self):
        """Lazy-init TwelveData REST client.

        Reads the api key from the Container config. The Container already
        applies the TWELVEDATA_API_KEY env-var fallback when it loads the
        config — we deliberately don't re-read the env var here, so the DI
        contract stays one-way (all config flows through Container).
        """
        if self._twelvedata_rest_client is None:
            from twelvedata import TDClient
            cfg = self._container.config()
            api_key = cfg.get('twelvedata_api_key', '')
            if not api_key:
                raise ValueError(
                    "twelvedata_api_key not configured (set in trader.yaml "
                    "or the TWELVEDATA_API_KEY env var)"
                )
            self._twelvedata_rest_client = TDClient(apikey=api_key)
        return self._twelvedata_rest_client

    @staticmethod
    def _flatten_td_dict(d: Any, prefix: str = '', sep: str = '.') -> Dict[str, Any]:
        """Flatten a TwelveData nested dict response to single-level columns.

        TwelveData fundamentals (balance_sheet / income_statement / cash_flow
        / statistics) return deeply-nested structures like
        ``{"operating_activities": {"net_income": ..., "depreciation": ...}}``.
        To render them as a clean one-row-per-period DataFrame, we dot-join
        nested keys: ``operating_activities.net_income``. The passthrough
        preserves all fields without inventing a cross-provider schema.
        """
        flat: Dict[str, Any] = {}
        for k, v in d.items():
            full_key = f'{prefix}{sep}{k}' if prefix else k
            if isinstance(v, dict):
                flat.update(MMR._flatten_td_dict(v, full_key, sep))
            else:
                flat[full_key] = v
        return flat

    def _td_fundamentals_to_df(self, payload: Union[Dict[str, Any], List[Any], None], list_key: str) -> pd.DataFrame:
        """Convert a TwelveData fundamentals payload into a DataFrame.

        Each entry in the ``<list_key>`` array (e.g. "balance_sheet") becomes
        one row; nested group dicts are flattened with dot-notation column
        names. Newest period first.

        Accepts both shapes the twelvedata client has returned from
        ``.as_json()``: the documented envelope ``{"meta": ..., "<list_key>":
        [...]}`` and (current library) the bare list of period entries.
        The bare list used to fall through to an empty frame, so
        ``financials balance AAPL`` printed "No data" against a 200 response.
        """
        if not payload:
            return pd.DataFrame()
        if isinstance(payload, list):
            entries = payload
        elif isinstance(payload, dict) and list_key in payload:
            entries = payload.get(list_key) or []
        else:
            return pd.DataFrame()
        rows = [self._flatten_td_dict(entry) for entry in entries if isinstance(entry, dict)]
        if not rows:
            return pd.DataFrame()
        df = pd.DataFrame(rows)
        df = df.dropna(axis=1, how='all')
        if 'fiscal_date' in df.columns:
            df = df.sort_values('fiscal_date', ascending=False).reset_index(drop=True)
        return df

    def _financials_to_df(self, results, limit: int = 0) -> pd.DataFrame:
        """Convert an iterator of financial dataclass objects to a DataFrame.

        Massive's financials endpoints return each period TWICE as
        byte-identical rows (checked 2026-09-14: AAPL quarterly balance
        sheets, every field equal), so `limit=4` used to yield two periods
        rendered as "Q3 2026 | Q3 2026 | Q2 2026 | Q2 2026". Duplicates are
        dropped as they stream so `limit` counts DISTINCT rows.
        """
        rows = []
        seen: set = set()
        for item in results:
            row = dataclasses.asdict(item)
            key = json.dumps(row, sort_keys=True, default=str)
            if key in seen:
                continue
            seen.add(key)
            rows.append(row)
            if limit and len(rows) >= limit:
                break
        if not rows:
            return pd.DataFrame()
        df = pd.DataFrame(rows)
        # Drop columns that are all None
        df = df.dropna(axis=1, how='all')
        # Sort by period descending if available
        if 'period_end' in df.columns:
            df = df.sort_values('period_end', ascending=False).reset_index(drop=True)
        return df

    # Shape note: Massive and TwelveData return fundamentally different JSON
    # shapes. We pass through each source's native schema rather than merging
    # into a synthetic common schema — over-normalising always loses fields
    # at the margins. Callers inspect df.columns to see what's available.
    def balance_sheet(
        self,
        symbol: str,
        limit: int = 4,
        timeframe: str = 'quarterly',
        source: str = 'massive',
    ) -> pd.DataFrame:
        """Get balance sheet data.

        Parameters
        ----------
        symbol : str
            Stock ticker (e.g. "AAPL").
        limit : int
            Number of periods to return (default 4).
        timeframe : str
            "quarterly" or "annual" (default "quarterly").
        source : str
            "massive" (default) or "twelvedata". TwelveData requires a
            Pro-tier or above api key for fundamentals.
        """
        if source == 'twelvedata':
            period = 'annual' if timeframe == 'annual' else 'quarterly'
            payload = self._twelvedata_client.get_balance_sheet(
                symbol=symbol, period=period,
            ).as_json()
            df = self._td_fundamentals_to_df(payload, 'balance_sheet')
            return df.head(limit) if limit and not df.empty else df
        results = self._massive_client.list_financials_balance_sheets(
            tickers=symbol, timeframe=timeframe, limit=limit,
            # Server default is period_end ASCENDING, so limit=4 without a
            # sort returned AAPL's 2010 quarters (seen live 2026-09-14).
            sort='period_end.desc',
        )
        return self._financials_to_df(results, limit=limit)

    def income_statement(
        self,
        symbol: str,
        limit: int = 4,
        timeframe: str = 'quarterly',
        source: str = 'massive',
    ) -> pd.DataFrame:
        """Get income statement data. See balance_sheet for args."""
        if source == 'twelvedata':
            period = 'annual' if timeframe == 'annual' else 'quarterly'
            payload = self._twelvedata_client.get_income_statement(
                symbol=symbol, period=period,
            ).as_json()
            df = self._td_fundamentals_to_df(payload, 'income_statement')
            return df.head(limit) if limit and not df.empty else df
        results = self._massive_client.list_financials_income_statements(
            tickers=symbol, timeframe=timeframe, limit=limit,
            # Server default is period_end ASCENDING, so limit=4 without a
            # sort returned AAPL's 2010 quarters (seen live 2026-09-14).
            sort='period_end.desc',
        )
        return self._financials_to_df(results, limit=limit)

    def cash_flow(
        self,
        symbol: str,
        limit: int = 4,
        timeframe: str = 'quarterly',
        source: str = 'massive',
    ) -> pd.DataFrame:
        """Get cash flow statement data. See balance_sheet for args."""
        if source == 'twelvedata':
            period = 'annual' if timeframe == 'annual' else 'quarterly'
            payload = self._twelvedata_client.get_cash_flow(
                symbol=symbol, period=period,
            ).as_json()
            df = self._td_fundamentals_to_df(payload, 'cash_flow')
            return df.head(limit) if limit and not df.empty else df
        results = self._massive_client.list_financials_cash_flow_statements(
            tickers=symbol, timeframe=timeframe, limit=limit,
            # Server default is period_end ASCENDING, so limit=4 without a
            # sort returned AAPL's 2010 quarters (seen live 2026-09-14).
            sort='period_end.desc',
        )
        return self._financials_to_df(results, limit=limit)

    def ratios(self, symbol: str, source: str = 'massive') -> pd.DataFrame:
        """Get financial ratios / key statistics.

        Massive returns Polygon-style ratios (PE, D/E, ROE, ...). TwelveData
        returns a wider set (valuation_metrics + financials.income_statement
        + financials.balance_sheet + technicals) flattened to a single row.
        """
        if source == 'twelvedata':
            from trader.tools.idea_scanner import twelvedata_statistics
            payload = self._twelvedata_client.get_statistics(symbol=symbol).as_json()
            # as_json() hands over the statistics sections themselves, not
            # the REST answer that wraps them: either shape is read.
            stats = twelvedata_statistics(payload)
            if not stats:
                return pd.DataFrame()
            flat = self._flatten_td_dict(stats)
            # Carry through top-level meta if present so the row identifies itself.
            for meta_key in ('symbol', 'name', 'exchange', 'currency'):
                if meta_key in (payload or {}):
                    flat.setdefault(meta_key, payload[meta_key])
            return pd.DataFrame([flat])
        results = self._massive_client.list_financials_ratios(
            ticker=symbol, limit=1,
        )
        return self._financials_to_df(results, limit=1)

    def filing_sections(
        self,
        symbol: str,
        section: str = 'business',
        limit: int = 1,
    ) -> List[dict]:
        """Get 10-K filing sections from Massive.com.

        Parameters
        ----------
        symbol : str
            Stock ticker (e.g. "AAPL").
        section : str
            Section name: "business" or "risk_factors" (default "business").
        limit : int
            Number of filings to return (default 1, i.e. most recent).

        Returns
        -------
        List[dict]
            Each dict has: ticker, cik, filing_date, period_end, section,
            text, filing_url.
        """
        params = {
            'ticker': symbol,
            'section': section,
            'limit': limit,
        }
        # The endpoint is versioned `vX`, not `v1` — `v1` is a 404 on both
        # api.massive.com and api.polygon.io (checked 2026-09-14). Kept as a
        # raw GET because the host venv's massive 2.2.0 predates the
        # `list_stocks_filings_10k_sections` wrapper that 2.8.0 ships.
        # Default server sort is period_end.desc, so limit=1 is the newest.
        resp = self._massive_client._get(
            '/stocks/filings/10-K/vX/sections',
            params=params,
            result_key='results',
            raw=False,
        )
        if isinstance(resp, list):
            return resp
        return list(resp) if resp else []

    # ------------------------------------------------------------------
    # Options — Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_massive_option_ticker(ticker: str) -> dict:
        """Parse a Massive option ticker like ``O:AAPL260320C00250000`` into components.

        Returns dict with keys: symbol, expiration, right, strike.
        """
        # Read from its end, where the widths are fixed: the root of an adjusted option ends in a digit (ENLV1).
        found = re.fullmatch(r'(?:O:)?([A-Z.]+)(\d?)(\d{2})(\d{2})(\d{2})([CP])(\d{8})', ticker.strip().upper())
        if not found:
            raise ValueError(f'Cannot parse option ticker: {ticker}')
        root, adjusted, year, month, day, right, strike = found.groups()
        return {
            'symbol': root,
            'expiration': f'20{year}-{month}-{day}',
            'right': right,
            'strike': int(strike) / 1000.0,
            **({'trading_class': root + adjusted} if adjusted else {}),
        }

    @staticmethod
    def _build_massive_option_ticker(symbol: str, expiration: str, strike: float, right: str) -> str:
        """Build a Massive option ticker from components.

        Parameters
        ----------
        symbol : str
            Underlying symbol (e.g. "AAPL").
        expiration : str
            Expiration date as YYYY-MM-DD.
        strike : float
            Strike price.
        right : str
            "C" for call, "P" for put.

        Returns
        -------
        str
            Ticker like ``O:AAPL260320C00250000``.
        """
        from datetime import datetime
        dt_obj = datetime.strptime(expiration, '%Y-%m-%d')
        date_str = dt_obj.strftime('%y%m%d')
        strike_int = round(strike * 1000)       # int(32.3 * 1000) is 32299
        return f'O:{symbol}{date_str}{right.upper()}{strike_int:08d}'

    def _resolve_option_contract(
        self,
        symbol: str,
        expiration: str,
        strike: float,
        right: str,
    ) -> Contract:
        """Build a partial option Contract and resolve it via IB to get the conId.

        Parameters
        ----------
        symbol : str
            Underlying symbol.
        expiration : str
            Expiration as YYYY-MM-DD.
        strike : float
            Strike price.
        right : str
            "C" for call, "P" for put.

        Returns
        -------
        Contract
            Fully resolved IB Contract with conId.
        """
        # A refusal names the option as the caller named it.
        named = f'{symbol} {expiration} {strike} {right}'
        # A contract month is a wildcard at IB. Never send it as an expiry.
        expiration, strike, right = self.option_terms(expiration, strike, right)
        # IB wants lastTradeDateOrContractMonth as YYYYMMDD
        last_trade_date = expiration.replace('-', '')

        partial = Contract(
            symbol=symbol,
            secType='OPT',
            exchange='SMART',
            currency='USD',
            lastTradeDateOrContractMonth=last_trade_date,
            strike=strike,
            right=right.upper(),
            multiplier='100',
        )

        defs: List[SecurityDefinition] = consume(
            self._rpc.rpc(return_type=list[SecurityDefinition]).resolve_contract(partial)
        )
        if not defs:
            raise ValueError(
                f'Could not resolve option contract: {named}'
            )
        matches = self._dedupe_venue_duplicates(defs)
        if len(matches) != 1:
            classes = sorted({str(getattr(row, 'tradingClass', '') or '?') for row in matches})
            raise ValueError(f'Ambiguous option {named}: '
                             f'IB returned multiple contracts. Nothing was sent.'
                             + (f' They are of the trading classes {", ".join(classes)}: `propose` takes one with --trading-class' if len(classes) > 1 else ''))
        d = matches[0]
        if (type(d.conId) is not int or d.conId <= 0 or d.secType != 'OPT'
                or d.symbol.upper() != symbol.upper() or d.currency != 'USD'):
            raise ValueError(f'IB returned a different contract for {named}')
        return Contract(
            conId=d.conId,
            symbol=d.symbol,
            secType=d.secType,
            exchange=d.exchange,
            primaryExchange=getattr(d, 'primaryExchange', ''),
            currency=d.currency,
            lastTradeDateOrContractMonth=last_trade_date,
            strike=strike,
            right=right.upper(),
            multiplier='100',
        )

    # ------------------------------------------------------------------
    # Options — Data (Massive API, no trader_service needed)
    # ------------------------------------------------------------------

    def options_expirations(self, symbol: str) -> List[str]:
        """Get available expiration dates for a symbol's options.

        Parameters
        ----------
        symbol : str
            Underlying symbol (e.g. "AAPL").

        Returns
        -------
        List[str]
            Sorted list of expiration dates as YYYY-MM-DD strings.
        """
        from trader.tools.chain import get_option_dates
        cfg = self._container.config()
        api_key = cfg.get('massive_api_key', '')
        return get_option_dates(symbol, api_key=api_key)

    #: The most quotes a chain asks of IB: each is a market-data line, of a hundred, while it is waited for.
    IB_CHAIN_MOST = 40

    #: the classes whose name is not that of their underlying, by which an option ticker calls them
    _NAMED_BY_ITS_CLASS = {'SPXW': 'SPX', 'NDXP': 'NDX', 'RUTW': 'RUT', 'DJXW': 'DJX', 'VIXW': 'VIX', 'BRKB': 'BRK B', 'BFB': 'BF B'}

    def options_chain(
        self,
        symbol: str,
        expiration: Optional[str] = None,
        contract_type: Optional[str] = None,
        strike_min: Optional[float] = None,
        strike_max: Optional[float] = None,
    ) -> pd.DataFrame:
        """The options chain of Massive.com or, where the plan has no option quotes, of IB.

        The columns are the same; IB's answer has no open interest, implied
        volatility or greeks (None). ``attrs['source']`` is then ``'ib'`` and
        ``attrs['note']`` says so. The refusal of the plan stands where IB has
        nothing for the question either: it is how the skill tells the plan.
        """
        try:
            return self._options_chain_of_massive(symbol, expiration, contract_type, strike_min, strike_max)
        except Exception as refused:
            if not self._plan_has_no_options(refused):
                raise
            asked = str(expiration or '')
            if not expiration:
                from trader.tools.chain import nearest_open
                dates = self.options_expirations(symbol)
                if not dates:
                    raise
                expiration = nearest_open(symbol, dates)
            try:
                chain = self._options_chain_of_ib(symbol, expiration, contract_type, strike_min, strike_max)
            except ValueError:
                raise
            except Exception as ex:
                logger.warning('options chain: IB could not be asked either: %s', ex)
                raise refused
            if chain.empty:
                if asked and not chain.attrs.get('listed'):
                    self.refuse_a_day_without_options(symbol, asked)
                if chain.attrs.get('listed'):
                    refused.add_note(chain.attrs['listed'])
                raise
            return chain

    def refuse_a_day_without_options(self, symbol: str, expiration: str, *, of_an_order: bool = False) -> None:
        """``-e 2027-01-14`` was answered with the refusal of the plan; nothing expires on that day. Says so, with the days nearest to it.
        An option of VIX has two days: a chain is asked for by the one on which it expires, and an order names the session before (IB does)."""
        from trader.tools.chain import ALL_END_THE_SESSION_BEFORE, session_before
        try:
            day = dt.date.fromisoformat(expiration)
            listed = [dt.date.fromisoformat(each) for each in self.options_expirations(symbol)]
            last_days = {dt.date.fromisoformat(session_before(each.isoformat())): each for each in listed} if symbol.upper() in ALL_END_THE_SESSION_BEFORE else {}
        except Exception:                                    # no day, or no vendor: whoever asks has a refusal of its own
            return
        if last_days and of_an_order:
            if day in last_days:
                return                                       # the day is right, and it is the strike that is not there
            if day in listed:
                raise ValueError(f'IB names the options of {symbol.upper()} that expire on {day} by their last trading day: -e {next(last for last, each in last_days.items() if each == day)}')
            listed = list(last_days)
        elif day in last_days and day not in listed:
            raise ValueError(f'{day} is the last trading day of the options of {symbol.upper()} that expire on {last_days[day]}: a chain is asked for by that day, -e {last_days[day]}')
        if listed and day not in listed:
            near = sorted(sorted(listed, key=lambda each: abs((each - day).days))[:4])
            raise ValueError(f'{symbol.upper()} has no options that {"trade for the last time" if last_days and of_an_order else "expire"} on {day}: the nearest days are {", ".join(map(str, near))} (all of them: options expirations {symbol.upper()})')

    @staticmethod
    def _strikes_there_are(who: str, symbol: str, expiration: str, strikes: List[float]) -> str:
        """Of a day whose contracts are none that was asked for (by strike or type)."""
        return (f'{who} lists {len(strikes)} contracts of {symbol} {expiration}, with strikes from {figure_in_full(min(strikes))} to '
                f'{figure_in_full(max(strikes))}: none is what was asked for')

    @staticmethod
    def _plan_has_no_options(refused: BaseException) -> bool:
        return type(refused).__name__ == 'BadResponse' and 'NOT_AUTHORIZED' in str(refused)

    def _options_chain_of_ib(self, symbol: str, expiration: str, contract_type: Optional[str] = None,
                             strike_min: Optional[float] = None, strike_max: Optional[float] = None, trading_class: str = '') -> pd.DataFrame:
        """Every listed contract of one expiration (one lookup), then a quote of each: at most
        ``IB_CHAIN_MOST``, the ones nearest to the price of the underlying. ``trading_class``: of this class alone (SPX and SPXW can
        have two contracts of one strike and one expiration)."""
        from trader.tools.chain import ALL_END_THE_SESSION_BEFORE, END_THE_SESSION_BEFORE, session_before
        symbol, last_day = symbol.upper(), str(expiration).replace('-', '')
        if symbol in self._NAMED_BY_ITS_CLASS:
            symbol, trading_class = self._NAMED_BY_ITS_CLASS[symbol], trading_class or symbol
        # IB calls some classes by the session before. SPX, NDX, RUT and DJX have one once a month, beside the class of every day.
        monthly = symbol in END_THE_SESSION_BEFORE and symbol not in ALL_END_THE_SESSION_BEFORE and 14 <= int(last_day[-2:]) <= 21 and trading_class in ('', symbol)
        earlier = session_before(_dashed(last_day)).replace('-', '') if symbol in ALL_END_THE_SESSION_BEFORE or monthly else ''
        questions = ([dict(lastTradeDateOrContractMonth=last_day)] if symbol not in ALL_END_THE_SESSION_BEFORE else []) + (
            [dict(lastTradeDateOrContractMonth=earlier, **({'tradingClass': symbol} if monthly else {}))] if earlier else [])

        def class_of(row: SecurityDefinition) -> str:
            return str(getattr(row, 'tradingClass', '') or symbol)
        listed = [row for question in questions for row in self._dedupe_venue_duplicates(consume(
            self._rpc.rpc(return_type=list[SecurityDefinition]).resolve_contract(Contract(symbol=symbol, secType='OPT', exchange='SMART', currency='USD', **question))) or [])
            if row.secType == 'OPT' and str(row.symbol).upper() == symbol and str(row.lastTradeDateOrContractMonth) == (earlier if class_of(row) in END_THE_SESSION_BEFORE else last_day)]
        kinds = {'C': 'call', 'P': 'put'}
        wanted = {row.conId: row for row in listed
                  if row.right in kinds
                  and (not trading_class or class_of(row) == trading_class)
                  and (not contract_type or kinds[row.right] == contract_type.lower())
                  and (strike_min is None or row.strike >= strike_min) and (strike_max is None or row.strike <= strike_max)}
        if not wanted:
            none = pd.DataFrame()
            if listed:
                none.attrs['listed'] = self._strikes_there_are('IB', symbol, expiration, [row.strike for row in listed])
            return none
        note = 'quotes of IB: no open interest, implied volatility or greeks'
        if ends_before := sorted({class_of(row) for row in wanted.values()} & END_THE_SESSION_BEFORE):
            note += (f'; {" and ".join(ends_before)} of {expiration}: trades for the last time on {_dashed(earlier)}, '
                     f'the day by which an order names it at IB (' + (f'`propose` with --expiration {_dashed(earlier)} --trading-class {symbol}' if monthly else f'-e {_dashed(earlier)}') + ')')
        if len(wanted) > self.IB_CHAIN_MOST:
            try:
                try:
                    quote = self.snapshot(symbol, currency='USD', source='ib')
                except ValueError as ex:
                    if 'Could not resolve' not in str(ex):
                        raise
                    quote = self.snapshot(symbol, currency='USD', source='ib', sec_type='IND')     # SPX is an index
                price = next(float(quote[name]) for name in ('last', 'close') if float(quote.get(name) or 0) > 0)
            except Exception as ex:
                raise ValueError(f'{symbol} {expiration} has {len(wanted)} contracts and IB is asked for {self.IB_CHAIN_MOST} at '
                                 f'most; the price of {symbol} to choose by is not known{f" ({ex})" if str(ex) else ""}: narrow it with --type, '
                                 '--strike-min and --strike-max') from ex
            note = f'the {self.IB_CHAIN_MOST} of {len(wanted)} contracts nearest to {price:g}; ' + note
            wanted = dict(sorted(wanted.items(), key=lambda item: abs(item[1].strike - price))[:self.IB_CHAIN_MOST])
        quotes = {int(row['conId']): normalize_ib_quote(dict(row)) for row in consume(
            self._rpc.rpc(return_type=list[dict]).get_snapshots_batch([Contract(
                conId=row.conId, symbol=row.symbol, secType='OPT', exchange='SMART', currency=row.currency,
                multiplier=str(row.multiplier or ''), lastTradeDateOrContractMonth=str(row.lastTradeDateOrContractMonth), strike=row.strike, right=row.right)
                for row in wanted.values()], False)) or []}

        def known(quote: dict, name: str) -> Optional[float]:
            value = num_or_none(quote.get(name))
            return value if value is not None and math.isfinite(value) else None
        rows = []
        for con_id, row in wanted.items():
            quote = quotes.get(con_id, {})
            bid, ask = known(quote, 'bid'), known(quote, 'ask')
            mid = (bid + ask) / 2.0 if bid is not None and ask is not None else None
            rows.append({
                'ticker': self._build_massive_option_ticker(class_of(row).replace(' ', ''), expiration, row.strike, row.right),
                'trading_class': class_of(row), 'last_trading_day': _dashed(row.lastTradeDateOrContractMonth),
                'type': kinds[row.right], 'strike': row.strike, 'expiration': expiration, 'bid': bid, 'ask': ask, 'mid': mid,
                'last': known(quote, 'last'), 'volume': known(quote, 'volume'),
                **dict.fromkeys(('open_interest', 'iv', 'delta', 'gamma', 'theta', 'vega')),
                'break_even': None if mid is None else row.strike + (mid if row.right == 'C' else -mid),
                'underlying_price': None, 'conId': con_id,
            })
        # IB refuses the first quotes of the options of a session now and then (10197, for one second on 2026-12-28), and the batch leaves
        # them out: strikes without a price and without a word.
        if silent := sum(all(row[name] is None for name in ('bid', 'ask', 'last')) for row in rows):
            note += f'; IB gave no price for {silent} of these {len(rows)} just now: ask again (its reason is in the log of trader_service)'
        chain = pd.DataFrame(rows).sort_values(by=['type', 'strike']).reset_index(drop=True)
        chain.attrs.update(source='ib', note=note)
        return chain

    def _options_chain_of_massive(
        self,
        symbol: str,
        expiration: Optional[str] = None,
        contract_type: Optional[str] = None,
        strike_min: Optional[float] = None,
        strike_max: Optional[float] = None,
    ) -> pd.DataFrame:
        """Get options chain snapshot from Massive.com.

        Parameters
        ----------
        symbol : str
            Underlying symbol (e.g. "AAPL").
        expiration : str, optional
            Filter to specific expiration (YYYY-MM-DD). If None, uses the nearest that can still be traded.
        contract_type : str, optional
            Filter to "call" or "put".
        strike_min : float, optional
            Minimum strike price.
        strike_max : float, optional
            Maximum strike price.

        Returns
        -------
        pd.DataFrame
            Chain with columns: ticker, type, strike, expiration, bid, ask, mid,
            last, volume, open_interest, iv, delta, gamma, theta, vega,
            break_even, underlying_price.
        """
        import datetime as dt_mod
        cfg = self._container.config()
        api_key = cfg.get('massive_api_key', '')
        if not api_key:
            raise ValueError("massive_api_key not configured in trader.yaml")

        if not expiration:
            from trader.tools.chain import get_option_dates, nearest_open
            dates = get_option_dates(symbol, api_key=api_key)
            if not dates:
                return pd.DataFrame()
            expiration = nearest_open(symbol, dates)

        from massive import RESTClient
        client = RESTClient(api_key=api_key)

        rows = []
        strikes: List[float] = []
        for snap in client.list_snapshot_options_chain(
            underlying_asset=symbol,
            params={'expiration_date': expiration},
        ):
            details = snap.details
            if not details or not details.strike_price:
                continue
            strikes.append(details.strike_price)

            ct = (details.contract_type or '').lower()
            if contract_type and ct != contract_type.lower():
                continue

            strike = details.strike_price
            if strike_min is not None and strike < strike_min:
                continue
            if strike_max is not None and strike > strike_max:
                continue

            bid = ask = last = volume = 0.0
            if snap.last_quote:
                bid = snap.last_quote.bid or 0.0
                ask = snap.last_quote.ask or 0.0
            if snap.last_trade:
                last = getattr(snap.last_trade, 'price', 0.0) or 0.0
            if snap.day:
                volume = getattr(snap.day, 'volume', 0.0) or 0.0

            mid = (bid + ask) / 2.0 if (bid and ask) else 0.0

            greeks = snap.greeks
            delta = gamma = theta = vega = 0.0
            if greeks:
                delta = greeks.delta or 0.0
                gamma = greeks.gamma or 0.0
                theta = greeks.theta or 0.0
                vega = greeks.vega or 0.0

            underlying_price = 0.0
            if snap.underlying_asset:
                underlying_price = snap.underlying_asset.price or 0.0

            rows.append({
                'ticker': details.ticker or '',
                'type': ct,
                'strike': strike,
                'expiration': details.expiration_date or expiration,
                'bid': bid,
                'ask': ask,
                'mid': mid,
                'last': last,
                'volume': volume,
                'open_interest': snap.open_interest or 0.0,
                'iv': (snap.implied_volatility or 0.0) * 100.0,  # as percentage
                'delta': delta,
                'gamma': gamma,
                'theta': theta,
                'vega': vega,
                'break_even': snap.break_even_price or 0.0,
                'underlying_price': underlying_price,
            })

        df = pd.DataFrame(rows)
        if not df.empty:
            df = df.sort_values(by=['type', 'strike']).reset_index(drop=True)
        elif strikes:
            df.attrs['listed'] = self._strikes_there_are('Massive.com', symbol.upper(), expiration, strikes)
        return df

    def options_snapshot(self, option_ticker: str) -> dict:
        """Get detailed snapshot for a single option contract.

        Parameters
        ----------
        option_ticker : str
            Massive option ticker (e.g. ``O:AAPL260320C00250000``).

        Returns
        -------
        dict
            Snapshot details including greeks, quote, underlying price.
        """
        cfg = self._container.config()
        api_key = cfg.get('massive_api_key', '')
        if not api_key:
            raise ValueError("massive_api_key not configured in trader.yaml")

        parsed = self._parse_massive_option_ticker(option_ticker)
        # The Massive API wants the ticker without the O: prefix
        ticker_clean = option_ticker
        if ticker_clean.startswith('O:'):
            ticker_clean = ticker_clean[2:]

        from massive import RESTClient
        client = RESTClient(api_key=api_key)
        try:
            snap = client.get_snapshot_option(
                underlying_asset=parsed['symbol'],
                option_contract=ticker_clean,
            )
        except Exception as refused:
            # The plan has no option quotes, and IB has this one.
            if not self._plan_has_no_options(refused):
                raise
            try:
                of_ib = self._options_chain_of_ib(parsed['symbol'], parsed['expiration'], {'C': 'call', 'P': 'put'}.get(parsed['right']),
                                                  parsed['strike'], parsed['strike'], parsed.get('trading_class') or parsed['symbol'])
            except Exception as ex:
                logger.warning('option snapshot: IB could not be asked either: %s', ex)
                raise refused
            if of_ib.empty:
                raise
            row = of_ib.iloc[0].to_dict()
            return {'source': 'ib', 'ticker': option_ticker, **parsed,
                    **{name: row[name] for name in ('conId', 'bid', 'ask', 'mid', 'last', 'volume', 'break_even')}}

        result = {
            'ticker': option_ticker,
            'symbol': parsed['symbol'],
            'expiration': parsed['expiration'],
            'strike': parsed['strike'],
            'right': parsed['right'],
            'break_even': snap.break_even_price or 0.0,
            'implied_volatility': f'{(snap.implied_volatility or 0.0) * 100.0:.2f}%',
            'open_interest': snap.open_interest or 0.0,
        }

        if snap.last_quote:
            result['bid'] = snap.last_quote.bid or 0.0
            result['ask'] = snap.last_quote.ask or 0.0
            result['mid'] = ((snap.last_quote.bid or 0.0) + (snap.last_quote.ask or 0.0)) / 2.0

        if snap.last_trade:
            result['last'] = getattr(snap.last_trade, 'price', 0.0) or 0.0

        if snap.greeks:
            result['delta'] = snap.greeks.delta or 0.0
            result['gamma'] = snap.greeks.gamma or 0.0
            result['theta'] = snap.greeks.theta or 0.0
            result['vega'] = snap.greeks.vega or 0.0

        if snap.underlying_asset:
            result['underlying_price'] = snap.underlying_asset.price or 0.0

        if snap.day:
            result['volume'] = getattr(snap.day, 'volume', 0.0) or 0.0

        return result

    def options_implied(
        self,
        symbol: str,
        expiration: str,
        risk_free_rate: float = 0.05,
    ) -> Dict:
        """Get implied probability distribution for an options expiration.

        Parameters
        ----------
        symbol : str
            Underlying symbol.
        expiration : str
            Expiration date as YYYY-MM-DD.
        risk_free_rate : float
            Risk-free rate (default 0.05).

        Returns
        -------
        dict
            Keys: x (strikes), market_implied (probabilities), constant (probabilities).
        """
        from trader.tools.chain import implied_constant
        cfg = self._container.config()
        api_key = cfg.get('massive_api_key', '')
        return implied_constant(symbol, expiration, risk_free_rate, api_key=api_key)

    # ------------------------------------------------------------------
    # Options — Trading (IB via trader_service)
    # ------------------------------------------------------------------

    def _place_option_order(self, contract: Contract, action: str, quantity: float,
                            limit_price: Optional[float], market: bool) -> SuccessFail:
        """Send an option order and say what its reply means.

        The request is the one ``buy_option`` / ``sell_option`` always made:
        the same RPC with the same eight keyword arguments and nothing else -
        no client intent id, no approver key, no overnight permission. What
        changed is the reading of the answer (BUG-73): it is read as a stock
        order's is (``_direct_order_outcome``), and a call that RAISES is a
        failed result that says UNKNOWN. The request may be with the server by
        then, and the server places what it received whether or not this
        client is still listening - so "failed" would be the sentence that
        makes a caller send the order a second time. There is no intent id to
        name: the client has none for this call.
        """
        try:
            result = consume(
                self._rpc.rpc(return_type=SuccessFail[Trade]).place_order_simple(
                    contract=contract,
                    action=action,
                    equity_amount=None,
                    quantity=quantity,
                    limit_price=limit_price,
                    market_order=market,
                    stop_loss_percentage=0.0,
                    debug=False,
                )
            )
        except Exception as ex:
            return SuccessFail.fail(
                error=(f'UNKNOWN: option order {action} {quantity} {contract.symbol} '
                       f'{contract.lastTradeDateOrContractMonth} {contract.strike}{contract.right} '
                       f'(conId {contract.conId}): {ex}; it MAY have been placed - '
                       f'check `mmr orders` before retrying'),
                exception=ex)
        # The intent id is the server's own (the client sent none): a PARTIAL
        # answer keeps the handle the server journaled both halves under.
        return self._direct_order_outcome(result, getattr(result, 'client_intent_id', None))

    def buy_option(
        self,
        symbol: str,
        expiration: str,
        strike: float,
        right: str,
        quantity: float,
        limit_price: Optional[float] = None,
        market: bool = False,
    ) -> SuccessFail:
        """Place a buy order for an option contract.

        Parameters
        ----------
        symbol : str
            Underlying symbol (e.g. "AAPL").
        expiration : str
            Expiration date as YYYY-MM-DD.
        strike : float
            Strike price.
        right : str
            "C" for call, "P" for put.
        quantity : float
            Number of contracts.
        limit_price : float, optional
            Limit price per contract. Required if market=False.
        market : bool
            True for market order.

        Returns
        -------
        SuccessFail
            A success only when the whole order was placed. A purchase that
            crosses a written position and whose opening half was refused, or
            is unknown, is a failure: ``error`` starts with ``PARTIAL:``,
            ``obj`` names the reduction that WAS placed and ``warnings`` the
            exits it displaced. A reply that never arrives is a failure whose
            ``error`` starts with ``UNKNOWN:`` - the order may be working.
        """
        if not market and limit_price is None:
            raise ValueError(NO_PRICE_STATED)

        contract = self._resolve_option_contract(symbol, expiration, strike, right)

        return self._place_option_order(contract, 'BUY', quantity, limit_price, market)

    def sell_option(
        self,
        symbol: str,
        expiration: str,
        strike: float,
        right: str,
        quantity: float,
        limit_price: Optional[float] = None,
        market: bool = False,
    ) -> SuccessFail:
        """Place a sell order for an option contract.

        Parameters
        ----------
        symbol : str
            Underlying symbol (e.g. "AAPL").
        expiration : str
            Expiration date as YYYY-MM-DD.
        strike : float
            Strike price.
        right : str
            "C" for call, "P" for put.
        quantity : float
            Number of contracts.
        limit_price : float, optional
            Limit price per contract. Required if market=False.
        market : bool
            True for market order.

        Returns
        -------
        SuccessFail
            A success only when the whole order was placed. A sale that
            crosses a long position and whose opening half was refused, or is
            unknown, is a failure: ``error`` starts with ``PARTIAL:``, ``obj``
            names the reduction that WAS placed and ``warnings`` the exits it
            displaced. A reply that never arrives is a failure whose ``error``
            starts with ``UNKNOWN:`` - the order may be working.
        """
        if not market and limit_price is None:
            raise ValueError(NO_PRICE_STATED)

        contract = self._resolve_option_contract(symbol, expiration, strike, right)

        return self._place_option_order(contract, 'SELL', quantity, limit_price, market)

    # ------------------------------------------------------------------
    # Forex
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_forex_pair(pair: str) -> tuple[str, str]:
        """Parse 'EURUSD', 'EUR/USD', or 'C:EURUSD' into ('EUR', 'USD')."""
        pair = pair.replace('/', '').replace('C:', '').upper()
        if len(pair) == 6:
            return pair[:3], pair[3:]
        return pair, 'USD'

    def _forex_pair_contract(self, base: str, quote_ccy: str) -> Contract:
        """The CASH contract of exactly ``base``.``quote_ccy``, or ``ValueError``.

        For the IB branches of ``forex_snapshot`` / ``forex_quote``, which
        label their answer ``base/quote_ccy``. No order path calls it.

        What trader_service's CATALOGUE is asked is what those two functions
        always asked it: the base currency alone, through ``resolve()`` - its
        numeric-symbol guard, the rows stored under the base, and IB's base.USD
        when there are none. The defect (BUG-95) was never the question; it was
        that the answer was quoted whatever pair it was. The question is kept
        on purpose. The service remembers every catalogue answer until it
        writes a universe itself (BUG-96), and orders and a strategy executor's
        exact lookup read what it remembers - so a quote that put a NEW
        question to the catalogue (the six-letter text, the conId six digits
        spell) changed what a later exit resolved to once another process had
        edited the catalogue. Do not replace the call below by a lookup of the
        pair's own text.

        What changed is what is done with the answer. The pair is taken from it
        when it holds that pair - a CASH row whose symbol is ``base`` and whose
        currency is ``quote_ccy``, compared whole - and is otherwise asked of
        IB directly (contract details: nothing the service remembers). A row of
        another pair, of another symbol or of another security type is never
        returned, and two different contracts for one pair are refused.
        """
        def the_pair(definitions) -> List[int]:
            return sorted({definition.conId for definition in (definitions or [])
                           if type(definition.conId) is int and definition.conId > 0
                           and definition.secType == 'CASH' and definition.symbol == base
                           and definition.currency == quote_ccy})

        con_ids = the_pair(self.resolve(base, sec_type='CASH'))
        if not con_ids:
            con_ids = the_pair(consume(
                self._rpc.rpc(return_type=list[SecurityDefinition]).resolve_contract(
                    Contract(symbol=base, secType='CASH', exchange='IDEALPRO', currency=quote_ccy))))
        if not con_ids:
            raise ValueError(f'Could not resolve symbol: {base}{quote_ccy}')
        if len(con_ids) != 1:
            raise ValueError(f'No quote for {base}/{quote_ccy}: more than one contract is listed for '
                             f'that pair (conIds {con_ids})')
        # Forex is always direct-routed on IDEALPRO (see _resolve_contract).
        return Contract(conId=con_ids[0], symbol=base, secType='CASH', exchange='IDEALPRO', currency=quote_ccy)

    def forex_snapshot(self, pair: str, source: str = 'ib') -> dict:
        """Get a snapshot for a forex pair.

        Parameters
        ----------
        pair : str
            Currency pair (e.g. 'EURUSD', 'EUR/USD', 'C:EURUSD').
        source : str
            'ib' (default) uses Interactive Brokers via trader_service.
            'massive' uses Massive.com REST API (requires forex plan).
            'twelvedata' uses TwelveData REST /quote (no bid/ask — TD's
            quote endpoint reports OHLC + last + change only; bid/ask are
            on the WebSocket feed, not REST).

        On the IB source the quote is fetched for exactly the pair the answer
        is labelled with - a CASH contract whose (symbol, currency) is (base,
        quote) - or a ``ValueError`` is raised and nothing is quoted: a pair
        IDEALPRO does not list in that orientation (GBPEUR) is 'Could not
        resolve symbol', never another pair's quote. The pair comes from the
        catalogue's rows for its base currency when one of them is that pair,
        and from IB's contract details otherwise (``_forex_pair_contract``).
        """
        if source == 'twelvedata':
            base, quote_ccy = self._parse_forex_pair(pair)
            td_symbol = f'{base}/{quote_ccy}'
            payload = self._twelvedata_client.quote(symbol=td_symbol).as_json()
            def _f(k):
                v = payload.get(k)
                if v in (None, ''):
                    return None
                try:
                    return float(v)
                except (TypeError, ValueError):
                    return None
            return {
                'pair': td_symbol,
                'open': _f('open'),
                'high': _f('high'),
                'low': _f('low'),
                'close': _f('close'),
                'last': _f('close'),
                'volume': _f('volume'),
                'previous_close': _f('previous_close'),
                'change': _f('change'),
                'change_pct': _f('percent_change'),
                'timestamp': payload.get('timestamp'),
                'datetime': payload.get('datetime'),
                'is_market_open': payload.get('is_market_open'),
            }
        if source == 'massive':
            ticker = pair.upper()
            if not ticker.startswith('C:'):
                ticker = f'C:{ticker}'
            snap = self._massive_client.get_snapshot_ticker(market_type='forex', ticker=ticker)
            result = {'ticker': ticker}
            if snap.day:
                result['open'] = getattr(snap.day, 'open', None)
                result['high'] = getattr(snap.day, 'high', None)
                result['low'] = getattr(snap.day, 'low', None)
                result['close'] = getattr(snap.day, 'close', None)
                result['volume'] = getattr(snap.day, 'volume', None)
                result['vwap'] = getattr(snap.day, 'vwap', None)
            if snap.last_quote:
                result['bid'] = getattr(snap.last_quote, 'bid', None) or getattr(snap.last_quote, 'P', None)
                result['ask'] = getattr(snap.last_quote, 'ask', None) or getattr(snap.last_quote, 'P', None)
            if snap.todays_change is not None:
                result['change'] = snap.todays_change
            if snap.todays_change_percent is not None:
                result['change_pct'] = snap.todays_change_percent
            return result
        else:
            # IB source. The quote is the labelled PAIR's, or there is none. It
            # used to be whatever the base currency alone resolved to - the
            # pair of that base the catalogue holds, else its USD pair - so
            # `forex snapshot EURGBP` came back with the EUR.USD quote under
            # the label EUR/GBP and `USDJPY` asked for USD.USD and failed
            # (BUG-95).
            base, quote_ccy = self._parse_forex_pair(pair)
            contract = self._forex_pair_contract(base, quote_ccy)
            ticker_data: Ticker = consume(
                self._rpc.rpc(return_type=Ticker).get_snapshot(contract, False)
            )
            return self._without_own_orders(contract, {
                'pair': f'{base}/{quote_ccy}',
                'bid': ticker_data.bid,
                'bidSize': ticker_data.bidSize,
                'ask': ticker_data.ask,
                'askSize': ticker_data.askSize,
                'last': ticker_data.last,
                'open': ticker_data.open,
                'high': ticker_data.high,
                'low': ticker_data.low,
                'close': ticker_data.close,
                'time': ticker_data.time,
            })

    def forex_quote(self, from_currency: str, to_currency: str, source: str = 'ib') -> dict:
        """Get the last forex quote for a currency pair.

        Parameters
        ----------
        from_currency : str
            Base currency (e.g. 'EUR').
        to_currency : str
            Quote currency (e.g. 'USD').
        source : str
            'ib' (default), 'massive', or 'twelvedata'. The TD path uses
            the ``/exchange_rate`` endpoint and returns ``{pair, last,
            timestamp}`` — bid/ask are not exposed on this REST endpoint.

        On the IB source the quote is that of exactly ``from_currency`` against
        ``to_currency`` (see ``forex_snapshot``), or a ``ValueError`` is raised
        and nothing is quoted.
        """
        if source == 'twelvedata':
            td_symbol = f'{from_currency.upper()}/{to_currency.upper()}'
            payload = self._twelvedata_client.exchange_rate(symbol=td_symbol).as_json()
            rate = payload.get('rate')
            try:
                rate = float(rate) if rate is not None else None
            except (TypeError, ValueError):
                rate = None
            return {
                'pair': td_symbol,
                'last': rate,
                'timestamp': payload.get('timestamp'),
            }
        if source == 'massive':
            result = self._massive_client.get_last_forex_quote(from_currency, to_currency)
            out = {'symbol': result.symbol}
            if result.last:
                out['bid'] = result.last.bid
                out['ask'] = result.last.ask
                out['exchange'] = result.last.exchange
                out['timestamp'] = result.last.timestamp
            return out
        else:
            # IB source — use snapshot on CASH contract: the contract of the
            # pair the answer is labelled with, exactly as in forex_snapshot
            # (BUG-95: the quote currency was dropped, so EUR/GBP was answered
            # with EUR.USD).
            base, quote_ccy = from_currency.upper(), to_currency.upper()
            contract = self._forex_pair_contract(base, quote_ccy)
            ticker_data: Ticker = consume(
                self._rpc.rpc(return_type=Ticker).get_snapshot(contract, False)
            )
            return self._without_own_orders(contract, {
                'pair': f'{base}/{quote_ccy}',
                'bid': ticker_data.bid,
                'ask': ticker_data.ask,
                'last': ticker_data.last,
                'time': ticker_data.time,
            })

    def forex_snapshot_all(self, tickers: Optional[List[str]] = None) -> pd.DataFrame:
        """Get snapshots for all forex pairs (Massive.com only)."""
        ticker_arg = None
        if tickers:
            ticker_arg = [t if t.startswith('C:') else f'C:{t}' for t in tickers]
        snaps = self._massive_client.get_snapshot_all(market_type='forex', tickers=ticker_arg)
        rows = []
        for snap in snaps:
            row = {'ticker': snap.ticker or ''}
            if snap.day:
                row['open'] = getattr(snap.day, 'open', None)
                row['high'] = getattr(snap.day, 'high', None)
                row['low'] = getattr(snap.day, 'low', None)
                row['close'] = getattr(snap.day, 'close', None)
                row['volume'] = getattr(snap.day, 'volume', None)
            if snap.todays_change is not None:
                row['change'] = snap.todays_change
            if snap.todays_change_percent is not None:
                row['change_pct'] = snap.todays_change_percent
            rows.append(row)
        df = pd.DataFrame(rows)
        if not df.empty and 'change_pct' in df.columns:
            df = df.sort_values('change_pct', ascending=False).reset_index(drop=True)
        return df

    def forex_movers(self, direction: str = 'gainers') -> pd.DataFrame:
        """Get top forex movers (Massive.com only)."""
        snaps = self._massive_client.get_snapshot_direction(
            market_type='forex', direction=direction,
        )
        rows = []
        for snap in snaps:
            row = {'ticker': snap.ticker or ''}
            if snap.day:
                row['close'] = getattr(snap.day, 'close', None)
                row['volume'] = getattr(snap.day, 'volume', None)
            if snap.todays_change is not None:
                row['change'] = snap.todays_change
            if snap.todays_change_percent is not None:
                row['change_pct'] = snap.todays_change_percent
            rows.append(row)
        return pd.DataFrame(rows)

    def movers(
        self,
        market: str = 'stocks',
        direction: str = 'gainers',
        source: str = 'massive',
    ) -> pd.DataFrame:
        """Get top movers.

        Parameters
        ----------
        market : str
            'stocks' or 'crypto': neither vendor has movers of anything else. Forex has
            its own command (see ``forex_movers``).
        direction : str
            'gainers' or 'losers'.
        source : str
            'massive' (default) or 'twelvedata'. TwelveData only provides
            gainers/losers for a restricted set of markets (stocks).
        """
        if source == 'twelvedata':
            payload = self._twelvedata_client.get_market_movers(
                market=market, direction=direction, outputsize=50,
            ).as_json()
            # TD returns a list of {symbol, name, exchange, last, high, low,
            # volume, change, percent_change, ...}. Re-map to our schema so
            # downstream callers don't have to branch.
            entries = payload if isinstance(payload, list) else payload.get('values', [])
            entries, note = self._overnight_movers_as_they_are_now(entries, direction)
            rows = []
            for e in entries:
                rows.append({
                    'ticker': e.get('symbol', ''),
                    'name': e.get('name', ''),
                    'exchange': e.get('exchange', ''),
                    'close': e.get('last'),
                    'volume': e.get('volume'),
                    'change': e.get('change'),
                    'change_pct': e.get('percent_change'),
                })
            df = pd.DataFrame(rows)
            if not df.empty and 'change_pct' in df.columns:
                df = df.sort_values(
                    'change_pct',
                    ascending=(direction == 'losers'),
                ).reset_index(drop=True)
            if note:
                df.attrs['note'] = note
            return df

        from trader.tools.idea_scanner import traded_before_the_open
        snaps = self._massive_client.get_snapshot_direction(
            market_type=market, direction=direction,
        )
        rows = []
        for snap in snaps:
            row = {'ticker': snap.ticker or ''}
            if snap.day:
                row['close'] = getattr(snap.day, 'close', None)
                row['volume'] = getattr(snap.day, 'volume', None)
            before_open = traded_before_the_open(snap)
            if before_open:                     # the day's bar is all zeros until 09:30
                row['close'], row['volume'] = before_open
            if snap.todays_change is not None:
                row['change'] = snap.todays_change
            if snap.todays_change_percent is not None:
                row['change_pct'] = snap.todays_change_percent
            rows.append(row)
        return pd.DataFrame(rows)

    def _overnight_movers_as_they_are_now(self, entries: list[dict], direction: str) -> tuple[list[dict], str]:
        """TwelveData's movers with the names it lists by their last trade of
        the night put at what they are now, and a line on the ones left out.

        Its list keeps a name at its last trade on the overnight venue for the
        whole day after (2026-12-30, 12:10 in New York: 28 of the 50 gainers;
        SEED at +96% by a trade of 02:37 had fallen by 14%). The quote of a name
        is the market's own, so a trade there that is later than the night's one
        replaces it, and a name that no longer moves that way is taken out. In
        the night the quote is the older one and the row stands.
        """
        def of_the_night(e: dict) -> bool:
            return e.get('mic_code') == 'OCEA' or str(e.get('exchange')).upper() == 'BLUE OCEAN'

        if not any(map(of_the_night, entries)):
            return entries, ''
        latest: dict = {}                       # a name can be there twice, once for each venue
        for e in entries:
            if str(e.get('datetime')) > str(latest.get(e.get('symbol'), {}).get('datetime', '')):
                latest[e.get('symbol')] = e
        entries = list(latest.values())
        night = [e for e in entries if of_the_night(e)]
        if not night:
            return entries, ''
        why = 'the vendor has no quote of them'
        try:
            answer = self._twelvedata_client.quote(symbol=','.join(str(e.get('symbol')) for e in night)).as_json()
        except Exception as ex:
            answer, why = {}, f'their quotes could not be read ({type(ex).__name__})'
        quotes: dict[Any, Any] = {} if not isinstance(answer, dict) else {answer['symbol']: answer} if 'symbol' in answer else answer

        def as_it_is_now(e: dict) -> Optional[dict]:
            quote = quotes.get(e.get('symbol')) or {}
            try:
                traded = dt.datetime.fromtimestamp(float(quote['last_quote_at']), ZoneInfo('America/New_York'))
                if traded.replace(tzinfo=None) <= dt.datetime.fromisoformat(e['datetime']):
                    return e
                return {**e, 'exchange': quote['exchange'], 'last': float(quote['close']), 'volume': int(float(quote['volume'])),
                        'change': float(quote['change']), 'percent_change': float(quote['percent_change'])}
            except (KeyError, TypeError, ValueError):
                return None

        now = {e.get('symbol'): as_it_is_now(e) for e in night}
        unknown = [str(symbol) for symbol, e in now.items() if e is None]
        kept = [e for e in (now.get(e.get('symbol'), e) for e in entries)
                if e is not None and (float(e.get('percent_change') or 0) < 0 if direction == 'losers'
                                      else float(e.get('percent_change') or 0) > 0)]
        return kept, (f'Left out: {", ".join(unknown)}. The vendor lists them by a trade of the night, and {why}.'
                      if unknown else '')

    def movers_detail(
        self,
        market: str = 'stocks',
        direction: str = 'gainers',
        num: int = 20,
        source: str = 'massive',
    ) -> list[dict]:
        """Get movers enriched with company name, ratios, and (Massive only) news.

        Parameters
        ----------
        source : str
            'massive' (default) — full enrichment via Massive snapshots,
            ticker details, ratios, and news.
            'twelvedata' — composes :meth:`movers` (TD) + :meth:`ratios`
            (TD) per ticker. Skips news (TD has no news endpoint) and
            description (not exposed on the TD movers payload). Each
            ratios call costs ~100 TD credits, so this scales linearly
            in your plan's credit budget.
        """
        from concurrent.futures import ThreadPoolExecutor, as_completed

        if source == 'twelvedata':
            df = self.movers(market=market, direction=direction, source='twelvedata')
            if df.empty:
                return []
            rows = df.head(num).to_dict('records')

            def fetch_td_ratios(t):
                try:
                    rdf = self.ratios(symbol=t, source='twelvedata')
                    if rdf.empty:
                        return (t, {})
                    r = rdf.iloc[0]
                    out: dict = {}
                    field_map = [
                        ('valuations_metrics.trailing_pe', 'pe'),
                        ('valuations_metrics.forward_pe', 'fwd_pe'),
                        ('financials.income_statement.diluted_eps_ttm', 'eps'),
                        ('dividends_and_splits.forward_dividend_yield', 'div_yield'),
                        ('valuations_metrics.market_capitalization', 'market_cap'),
                    ]
                    for col, label in field_map:
                        if col in r.index:
                            v = r[col]
                            if v is not None and v == v:  # not NaN
                                try:
                                    out[label] = round(float(v), 4)
                                except (TypeError, ValueError):
                                    pass
                    return (t, out)
                except Exception:
                    return (t, {})

            ratios_map: dict = {}
            with ThreadPoolExecutor(max_workers=5) as pool:
                futures = {pool.submit(fetch_td_ratios, m['ticker']): m['ticker']
                           for m in rows if m.get('ticker')}
                for fut in as_completed(futures):
                    t, data = fut.result()
                    ratios_map[t] = data

            results: list[dict] = []
            for m in rows:
                t = m.get('ticker', '')
                results.append({
                    'ticker': t,
                    'open': None,  # TD movers payload has last/high/low but not open
                    'close': m.get('close'),
                    'volume': m.get('volume'),
                    'change': m.get('change'),
                    'change_pct': m.get('change_pct'),
                    'details': {
                        'name': m.get('name', ''),
                        'exchange': m.get('exchange', ''),
                        'description': '',
                    },
                    'ratios': ratios_map.get(t, {}),
                    'news': {},  # TD has no news endpoint
                })
            return results

        from trader.tools.idea_scanner import traded_before_the_open
        snaps = self._massive_client.get_snapshot_direction(
            market_type=market, direction=direction,
        )

        # Build base data from snapshots
        movers = []
        for snap in snaps[:num]:
            ticker = snap.ticker or ''
            if not ticker:
                continue
            row = {
                'ticker': ticker,
                'open': getattr(snap.day, 'open', None) if snap.day else None,
                'close': getattr(snap.day, 'close', None) if snap.day else None,
                'volume': getattr(snap.day, 'volume', None) if snap.day else None,
                'change': snap.todays_change,
                'change_pct': snap.todays_change_percent,
            }
            before_open = traded_before_the_open(snap)
            if before_open:                     # nothing has opened yet: no `open`
                row['open'], (row['close'], row['volume']) = None, before_open
            movers.append(row)

        if not movers:
            return []

        tickers = [m['ticker'] for m in movers]

        # Parallel fetch: ticker details, ratios, news
        details_map = {}
        ratios_map = {}
        news_map = {}

        def fetch_details(t):
            try:
                d = self._massive_client.get_ticker_details(t)
                return (t, {'name': d.name, 'market_cap': d.market_cap, 'description': d.description})
            except Exception:
                return (t, {})

        def fetch_ratios(t):
            try:
                results = list(self._massive_client.list_financials_ratios(ticker=t, limit=1))
                if not results:
                    return (t, {})
                r = results[0]
                data = {}
                for attr, label in [
                    ('price_to_earnings', 'pe'), ('debt_to_equity', 'de'),
                    ('return_on_equity', 'roe'), ('earnings_per_share', 'eps'),
                    ('dividend_yield', 'div_yield'),
                ]:
                    val = getattr(r, attr, None)
                    if val is not None:
                        data[label] = round(float(val), 2)
                return (t, data)
            except Exception:
                return (t, {})

        def fetch_news(t):
            try:
                articles = list(self._massive_client.list_ticker_news(ticker=t, limit=1))
                if not articles:
                    return (t, {})
                a = articles[0]
                sentiment = ''
                if a.insights:
                    sentiments = [i.sentiment for i in a.insights if i.sentiment]
                    sentiment = ', '.join(sentiments)
                return (t, {'headline': a.title, 'sentiment': sentiment})
            except Exception:
                return (t, {})

        with ThreadPoolExecutor(max_workers=10) as pool:
            futures = []
            for t in tickers:
                futures.append(pool.submit(fetch_details, t))
                futures.append(pool.submit(fetch_ratios, t))
                futures.append(pool.submit(fetch_news, t))

            for future in as_completed(futures):
                ticker, data = future.result()
                fn = future._args[0] if hasattr(future, '_args') else ''
                # Determine which map to update based on keys
                if 'name' in data:
                    details_map[ticker] = data
                elif 'headline' in data:
                    news_map[ticker] = data
                elif data and 'name' not in data and 'headline' not in data:
                    ratios_map[ticker] = data

        # Merge into results
        for m in movers:
            t = m['ticker']
            m['details'] = details_map.get(t, {})
            m['ratios'] = ratios_map.get(t, {})
            m['news'] = news_map.get(t, {})

        return movers

    def scan_ideas(
        self,
        preset: str = 'momentum',
        source: str = 'movers',
        tickers: Optional[List[str]] = None,
        universe: Optional[str] = None,
        top_n: int = 15,
        min_price: Optional[float] = None,
        max_price: Optional[float] = None,
        min_volume: Optional[int] = None,
        min_change_pct: Optional[float] = None,
        max_change_pct: Optional[float] = None,
        fundamentals: bool = False,
        news: bool = False,
        names: bool = False,
        location: Optional[str] = None,
        data_source: str = 'massive',
        etp_mode: str = 'leveraged',
    ) -> pd.DataFrame:
        """Scan for trading ideas using preset-based scoring.

        Parameters
        ----------
        preset : str
            Scoring preset (momentum, gap-up, gap-down, mean-reversion, breakout, volatile).
        source : str
            'movers' (default), 'tickers', or 'universe'.
        tickers : list of str, optional
            Explicit ticker list (when source='tickers').
        universe : str, optional
            Universe name to scan (when source='universe').
        top_n : int
            Max results to return.
        min_price, max_price, min_volume, min_change_pct, max_change_pct
            Override preset filter defaults.
        fundamentals : bool
            If True, enrich results with financial ratios (PE, D/E, ROE, etc.).
        news : bool
            If True, enrich results with latest news headline and sentiment.
        location : str, optional
            IB market location code (e.g. STK.AU.ASX, STK.CA). When set, uses
            IB scanner API instead of Massive.com (for international markets).
        etp_mode : str
            'leveraged' (default): drop leveraged/inverse ETPs (UVXY, SQQQ ...);
            'all': drop every ETF/ETN/ETP; 'none': keep them. Uses the data
            source's instrument metadata (TwelveData ETF list / Massive type /
            IB stockType) with a curated ticker list as a safety net. What was
            excluded and why is in ``df.attrs['etp_filter']``.

        A universe is scanned as the instruments it holds: a member that is not
        listed where the scan looks is left out and named, with the reason, in
        ``df.attrs['incomplete']``. When none is left ``IdeaScannerError`` says so.
        """
        from trader.tools.instrument_filters import ETP_MODES
        if etp_mode not in ETP_MODES:
            raise ValueError(f'etp_mode must be one of {ETP_MODES}, got {etp_mode!r}')
        # Build custom filter overrides
        custom_filters = {}
        if min_price is not None:
            custom_filters['min_price'] = min_price
        if max_price is not None:
            custom_filters['max_price'] = max_price
        if min_volume is not None:
            custom_filters['min_volume'] = min_volume
        if min_change_pct is not None:
            custom_filters['min_change_pct'] = min_change_pct
        if max_change_pct is not None:
            custom_filters['max_change_pct'] = max_change_pct

        # IB path: use IBIdeaScanner for international markets
        if location:
            from trader.tools.idea_scanner import (
                IBIdeaScanner, IdeaScannerError, refuse_if_none_left, universe_tickers_at)

            # Resolve universe to symbol list for IB path
            ib_universe_symbols = None
            left_out: List[Dict[str, str]] = []
            if source == 'universe' and universe:
                from trader.data.universe import UniverseAccessor
                cfg = self._container.config()
                accessor = UniverseAccessor(
                    cfg.get('duckdb_path', ''),
                    cfg.get('universe_library', 'Universes'),
                )
                u = accessor.get(universe)
                if u.security_definitions:
                    ib_universe_symbols, left_out = universe_tickers_at(
                        u.security_definitions, location)
                    refuse_if_none_left(universe, ib_universe_symbols, left_out)
                else:
                    raise IdeaScannerError(f'universe {universe!r} has no members: nothing to scan')

            scanner = IBIdeaScanner(self._rpc)
            return self._with_incomplete(left_out, scanner, scanner.scan(
                preset=preset,
                location=location,
                top_n=top_n,
                custom_filters=custom_filters or None,
                fundamentals=fundamentals,
                news=news,
                tickers=tickers if source == 'tickers' else None,
                universe_symbols=ib_universe_symbols,
                etp_mode=etp_mode,
            ))

        # Resolve universe to symbol list (shared by both US data sources)
        universe_symbols = None
        left_out = []
        if source == 'universe' and universe:
            from trader.data.universe import UniverseAccessor
            cfg = self._container.config()
            accessor = UniverseAccessor(
                cfg.get('duckdb_path', ''),
                cfg.get('universe_library', 'Universes'),
            )
            from trader.tools.idea_scanner import (
                IdeaScannerError, refuse_if_none_left, universe_tickers_for_vendor)
            u = accessor.get(universe)
            if u.security_definitions:
                universe_symbols, left_out = universe_tickers_for_vendor(
                    u.security_definitions, data_source)
                refuse_if_none_left(universe, universe_symbols, left_out)
            else:
                raise IdeaScannerError(f'universe {universe!r} has no members: nothing to scan')

        # TwelveData path: US markets via TwelveData
        if data_source == 'twelvedata':
            from trader.tools.idea_scanner import TwelveDataIdeaScanner
            scanner = TwelveDataIdeaScanner(self._twelvedata_client)
            return self._with_incomplete(left_out, scanner, scanner.scan(
                preset=preset,
                source=source,
                tickers=tickers,
                universe_symbols=universe_symbols,
                top_n=top_n,
                custom_filters=custom_filters or None,
                fundamentals=fundamentals,
                news=news,  # silently a no-op — TD client has no news endpoint
                names=names,
                etp_mode=etp_mode,
            ))

        # Massive path (default): US markets
        from trader.tools.idea_scanner import IdeaScanner
        scanner = IdeaScanner(self._massive_client)
        return self._with_incomplete(left_out, scanner, scanner.scan(
            preset=preset,
            source=source,
            tickers=tickers,
            universe_symbols=universe_symbols,
            top_n=top_n,
            custom_filters=custom_filters or None,
            fundamentals=fundamentals,
            news=news,
            names=names,
            etp_mode=etp_mode,
        ))

    @staticmethod
    def _with_incomplete(left_out: List[Dict[str, str]], scanner, df: pd.DataFrame) -> pd.DataFrame:
        """Attach what a scan could not look at in full (``{'ticker', 'reason'}``
        each): the members it was not given, and what the scanner says itself."""
        rows = left_out + scanner.incomplete
        if rows:
            df.attrs['incomplete'] = rows
        # How many names were looked at and what took how many of them out.
        df.attrs['looked_at'] = {'names': getattr(scanner, 'looked_at', 0),
                                 'removed': dict(getattr(scanner, 'removed', {})),
                                 **({'delayed': scanner.delayed} if getattr(scanner, 'delayed', None) else {})}
        if getattr(scanner, 'session', None):
            df.attrs['looked_at']['session'] = scanner.session
        if getattr(scanner, 'scanned_for', None):
            df.attrs['looked_at']['scanned_for'] = scanner.scanned_for
        return df

    #: rows asked for beyond the number wanted, to replace the ones a scan leaves out
    _SCAN_SPARE_ROWS = 10

    def scan(
        self,
        scan_code: str = 'TOP_PERC_GAIN',
        instrument: str = 'STK',
        location_code: str = 'STK.US.MAJOR',
        num_rows: int = 20,
        above_price: float = 0.0,
        above_volume: int = 0,
        market_cap_above: float = 0.0,
        include_all: bool = False,
    ) -> pd.DataFrame:
        """Run an IB market scanner, enriched with last / change_pct / volume.

        Rights, warrants and units (IB ``stockType`` RIGHT/WARRANT/UNIT, or
        secType WAR/IOPT — see :mod:`trader.tools.instrument_filters`) are
        excluded unless ``include_all``. Prices come from ONE
        ``get_snapshots_batch`` call for the surviving rows; a value IB did
        not provide is NaN (null in JSON), never 0.

        Returns a DataFrame whose ``attrs`` carry ``excluded`` (list of
        {symbol, conId, stockType, reason}), ``unclassified`` (rows with no
        stockType, kept) and ``warnings`` (e.g. enrichment failure).
        """
        # Check location against trading filters
        from trader.tools.idea_scanner import location_refused, locations_in_words, scanned_as
        from trader.trading.trading_filter import TradingFilter
        tf = TradingFilter.load()
        if not tf.is_empty():
            if reason := location_refused(tf, location_code):
                raise ValueError(f'Trading filter blocked location {location_code}: {reason}')
        at_the_scanner, kind = scanned_as(location_code, instrument)
        try:
            results = consume(
                self._rpc.rpc(return_type=list[dict]).scanner_data(
                    scan_code=scan_code,
                    instrument=kind,
                    location_code=at_the_scanner,
                    # Rights, warrants and units are taken out below: `--num 5`
                    # answered with 2 rows on a day when three led the list. IB
                    # gives 50 rows at most.
                    num_rows=num_rows if include_all else max(num_rows, min(50, num_rows + self._SCAN_SPARE_ROWS)),
                    above_price=above_price,
                    above_volume=above_volume,
                    market_cap_above=market_cap_above,
                )
            )
        except RuntimeError as refused:
            if 'IB refused the market scan' in str(refused) and locations_in_words(location_code):
                raise RuntimeError(f'{refused}. {locations_in_words(location_code)}') from refused
            raise
        if not results:
            return pd.DataFrame()
        return self._enrich_scan_rows(list(results), include_all=include_all, limit=num_rows)

    def _enrich_scan_rows(self, results: list, include_all: bool = False,
                          limit: Optional[int] = None) -> pd.DataFrame:
        """Classify, filter and price-enrich raw ``scanner_data`` rows (see
        :meth:`scan`). Split out so it is testable without the RPC layer.

        ``limit``: stop at that many kept rows; what stands below is neither
        priced nor reported as excluded."""
        import math as _m

        from ib_async import Contract as _Contract

        from trader.tools.idea_scanner import data_route, why_no_quote
        from trader.tools.instrument_filters import (is_unclassified,
                                                     scan_exclusion_reason)

        kept: list = []
        excluded: list = []
        for row in results:
            if limit is not None and len(kept) >= limit:
                break
            row = dict(row)
            reason = None if include_all else scan_exclusion_reason(row)
            if reason:
                excluded.append({'symbol': row.get('symbol'), 'conId': row.get('conId'),
                                 'stockType': row.get('stockType'), 'reason': reason})
            else:
                kept.append(row)

        warnings: list = [f'IB says of this scan: {row["ib_says"]}' for row in results if row.get('ib_says')]
        quotes: dict = {}
        if kept:
            contracts = []
            for row in kept:
                exch = row.get('exchange') or ''
                listing = '' if exch == 'SMART' else exch
                contracts.append(_Contract(
                    conId=int(row['conId']), symbol=row.get('symbol', ''),
                    secType=row.get('secType') or 'STK',
                    exchange=data_route(row.get('validExchanges'), listing),
                    primaryExchange=listing,
                    currency=row.get('currency', '')))
            try:
                snaps = consume(
                    # Live where the account has it, delayed elsewhere: this is looked at and nothing is bought with it.
                    self._rpc.rpc(return_type=list[dict]).get_snapshots_batch(contracts, True)
                ) or []
            except Exception as ex:
                snaps = []
                warnings.append(f'price enrichment failed ({type(ex).__name__}: {ex}) - '
                                f'last/change_pct/volume are null')
            for s in snaps:
                try:
                    quotes[int(s.get('conId'))] = normalize_ib_quote(dict(s))
                except (TypeError, ValueError):
                    continue
            old = [str(c.symbol) for c in contracts if quotes.get(c.conId, {}).get('market_data')]
            if old:
                warnings.append(f'{"all" if len(old) == len(contracts) else len(old)} of these prices are delayed by 15 minutes or more: this account has no live data for them')
            idle = [c for c in contracts if c.conId in quotes and not any(quotes[c.conId].get(name, 0) > 0 for name in ('last', 'bid', 'ask', 'open', 'high', 'volume'))]
            if idle:
                warnings.append(f'IB has no price and no volume of today for {"any" if len(idle) == len(contracts) else len(idle)} of these: '
                                'is their market open? (`market-hours --sessions`)')
            missing = [c for c in contracts if c.conId not in quotes]
            if missing and not any('enrichment failed' in each for each in warnings):
                why = why_no_quote(self._rpc, missing[0], True)
                warnings.append(f'no snapshot for {len(missing)} row(s): '
                                f'{", ".join(str(c.symbol) for c in missing)}'
                                + (f' - of {missing[0].symbol}: {why}' if why else ''))

        def _val(q, key):
            if not q:
                return float('nan')
            v = q.get(key)
            try:
                f = float(v)
            except (TypeError, ValueError):
                return float('nan')
            return f if _m.isfinite(f) else float('nan')

        out = []
        for row in kept:
            q = quotes.get(int(row['conId']))
            out.append({
                'rank': row.get('rank'),
                'symbol': row.get('symbol'),
                'last': _val(q, 'last'),
                'change_pct': _val(q, 'change_pct'),
                'volume': _val(q, 'volume'),
                'stockType': row.get('stockType'),
                'secType': row.get('secType'),
                'exchange': row.get('exchange'),
                'currency': row.get('currency'),
                'conId': row.get('conId'),
            })
        df = pd.DataFrame(out, columns=['rank', 'symbol', 'last', 'change_pct', 'volume',
                                        'stockType', 'secType', 'exchange', 'currency',
                                        'conId'])
        df.attrs['excluded'] = excluded
        df.attrs['unclassified'] = sum(1 for r in kept if is_unclassified(r))
        df.attrs['warnings'] = warnings
        df.attrs['include_all'] = include_all
        return df

    def forex_convert(
        self,
        from_currency: str,
        to_currency: str,
        amount: float,
        source: str = 'massive',
    ) -> dict:
        """Convert an amount between currencies.

        Parameters
        ----------
        source : str
            'massive' (default) uses Massive.com's real-time conversion
            (returns bid/ask alongside the converted amount).
            'twelvedata' uses TD's ``/currency_conversion`` endpoint
            (returns rate + converted amount; no bid/ask).
        """
        if source == 'twelvedata':
            td_symbol = f'{from_currency.upper()}/{to_currency.upper()}'
            payload = self._twelvedata_client.currency_conversion(
                symbol=td_symbol, amount=amount,
            ).as_json()
            try:
                rate = float(payload['rate']) if payload.get('rate') is not None else None
            except (TypeError, ValueError):
                rate = None
            try:
                converted = float(payload['amount']) if payload.get('amount') is not None else None
            except (TypeError, ValueError):
                converted = None
            return {
                'from': from_currency.upper(),
                'to': to_currency.upper(),
                'amount': float(amount),
                'converted': converted,
                'rate': rate,
                'timestamp': payload.get('timestamp'),
            }

        result = self._massive_client.get_real_time_currency_conversion(
            from_currency, to_currency, amount=amount,
        )
        out = {
            'from': result.from_,
            'to': result.to,
            'amount': result.initial_amount,
            'converted': result.converted,
        }
        if result.last:
            out['bid'] = result.last.bid
            out['ask'] = result.last.ask
        return out

    # ------------------------------------------------------------------
    # News (Massive.com REST API)
    # ------------------------------------------------------------------

    def news(
        self,
        ticker: Optional[str] = None,
        limit: int = 10,
        source: str = 'polygon',
    ) -> pd.DataFrame:
        """Get news articles, optionally filtered by ticker.

        Parameters
        ----------
        ticker : str, optional
            Stock ticker to filter (e.g. "AAPL"). None for general news.
        limit : int
            Max articles to return (default 10).
        source : str
            "polygon" (default) or "benzinga".
        """
        ticker = vendor_ticker(ticker) if ticker else ticker          # IB's `BRK B` is `BRK.B` here
        rows = []
        if source == 'benzinga':
            articles = self._massive_client.list_benzinga_news(
                tickers=ticker, limit=limit,
            )
            for a in articles:
                rows.append({
                    'published': a.published or '',
                    'title': a.title or '',
                    'tickers': ', '.join(a.tickers) if a.tickers else '',
                    'author': _clean_author(a.author),
                    'url': a.url or '',
                    'teaser': a.teaser or '',
                })
                if len(rows) >= limit:
                    break
        else:
            articles = self._massive_client.list_ticker_news(
                ticker=ticker, limit=limit,
            )
            for a in articles:
                sentiment = ''
                if a.insights:
                    sentiments = [i.sentiment for i in a.insights if i.sentiment]
                    sentiment = ', '.join(sentiments)
                rows.append({
                    'published': (a.published_utc or '')[:19],
                    'title': a.title or '',
                    'tickers': ', '.join(a.tickers) if a.tickers else '',
                    'sentiment': sentiment,
                    'author': _clean_author(a.author),
                    'url': a.article_url or '',
                })
                if len(rows) >= limit:
                    break
        return pd.DataFrame(rows)

    def is_vendor_ticker(self, ticker: str) -> bool:
        """False when Massive answers that it lists no such ticker. Any other
        failure is raised: it says nothing about the ticker."""
        from massive.exceptions import BadResponse
        try:
            self._massive_client.get_ticker_details(ticker)
        except BadResponse as ex:
            if 'NOT_FOUND' in str(ex):
                return False
            raise
        return True

    def news_detail(
        self,
        ticker: Optional[str] = None,
        limit: int = 5,
        source: str = 'polygon',
    ) -> List[dict]:
        """Get news articles with full descriptions/teasers.

        Parameters
        ----------
        ticker : str, optional
            Stock ticker to filter.
        limit : int
            Max articles (default 5).
        source : str
            "polygon" or "benzinga".
        """
        results = []
        if source == 'benzinga':
            articles = self._massive_client.list_benzinga_news(
                tickers=ticker, limit=limit,
            )
            for a in articles:
                results.append({
                    'title': a.title or '',
                    'published': a.published or '',
                    'author': _clean_author(a.author),
                    'tickers': a.tickers or [],
                    'tags': a.tags or [],
                    'url': a.url or '',
                    'teaser': a.teaser or '',
                })
                if len(results) >= limit:
                    break
        else:
            articles = self._massive_client.list_ticker_news(
                ticker=ticker, limit=limit,
            )
            for a in articles:
                insights = []
                if a.insights:
                    for i in a.insights:
                        insights.append({
                            'ticker': i.ticker,
                            'sentiment': i.sentiment,
                            'reasoning': i.sentiment_reasoning,
                        })
                results.append({
                    'title': a.title or '',
                    'published': (a.published_utc or '')[:19],
                    'author': _clean_author(a.author),
                    'tickers': a.tickers or [],
                    'description': a.description or '',
                    'insights': insights,
                    'url': a.article_url or '',
                })
                if len(results) >= limit:
                    break
        return results

    # ------------------------------------------------------------------
    # Market hours (local-only, no service needed)
    # ------------------------------------------------------------------

    from trader.data.market_hours_timeline import (
        MARKET_CALENDARS as _MARKET_CALENDARS,
        MARKET_SESSION_CALENDARS as _MARKET_SESSION_CALENDARS,
    )

    def market_hours(self, now: Optional[Any] = None) -> List[Dict]:
        """Return open/close status for major exchanges. No RPC needed.

        ``status`` is the REGULAR session (what `verify`'s tick-flow check
        keys on). ``session`` says which part of the day it is where that is
        modelled - ``regular``, ``extended`` (pre/post-market), ``overnight``
        (US stocks trade 21:00-03:55 New York since 2026-12-06, limit orders
        only) or ``closed`` - and is '' where it is not.

        Asked for the present (``now`` None), the answer is read from a
        timeline kept on disk when there is a usable one
        (``trader.data.market_hours_timeline``): the calendars took a second
        to build for every command. A stated ``now`` is always computed
        directly, as is any instant the timeline does not answer.
        """
        if now is None:
            from trader.data import market_hours_timeline as timeline_cache
            asked_at = dt.datetime.now(dt.timezone.utc)
            try:
                kept = timeline_cache.load()
                if kept is not None and timeline_cache.usable(
                        kept, asked_at, self._MARKET_CALENDARS, self._MARKET_SESSION_CALENDARS):
                    rows = timeline_cache.rows_at(kept, asked_at, self._MARKET_CALENDARS)
                    if rows is not None:
                        return rows
                else:
                    timeline_cache.save(self._market_hours_timeline(asked_at))
            except Exception as ex:          # the cache is an optimisation: never the command's error
                logger.warning('market_hours: timeline cache not used (%s: %s)', type(ex).__name__, ex)
            now = asked_at
        return self._market_hours_direct(now)

    def _market_hours_timeline(self, start) -> dict:
        """The timeline from ``start`` (``market_hours_timeline.build``), every
        stretch of it labelled by ``_market_hours_row``."""
        import exchange_calendars as xcals
        from trader.data import market_hours_timeline as timeline_cache
        return timeline_cache.build(start, self._MARKET_CALENDARS, self._MARKET_SESSION_CALENDARS,
                                    xcals.get_calendar, self._market_hours_row)

    def _market_hours_direct(self, now: Any) -> List[Dict]:
        """The answer at ``now``, computed from the calendars."""
        asked = pd.Timestamp(now)
        if not isinstance(asked, pd.Timestamp) or asked.tz is None:     # NaT, or an instant with no zone
            raise ValueError('market_hours needs a timezone-aware instant')
        return [self._market_hours_row(cal_code, name, region, asked)
                for cal_code, name, region in self._MARKET_CALENDARS]

    def _market_hours_row(self, cal_code: str, name: str, region: str, now: Any) -> Dict:
        """One exchange's row at ``now``: the one place the rule is written."""
        import exchange_calendars as xcals
        from trader.data import market_hours_timeline as timeline_cache
        from trader.data import market_session

        now = pd.Timestamp(now).tz_convert('UTC')
        if not isinstance(now, pd.Timestamp) or now != now:     # NaT: not an instant
            raise ValueError('market_hours needs an instant')
        cal = xcals.get_calendar(cal_code)
        minute = now.floor('min')
        if not isinstance(minute, pd.Timestamp):
            raise ValueError('market_hours needs a valid minute')
        is_open = cal.is_open_on_minute(minute)
        status = 'OPEN' if is_open else 'CLOSED'

        if is_open:
            session = cal.minute_to_session(minute)
            pause = cal.session_break_start(session)
            next_event_time = pause if pd.notna(pause) and pause > now else cal.session_close(session)
            next_event = 'closes'
        else:
            next_event = 'opens'
            # Includes resumption after lunch and the first session after
            # long holidays. The calendar itself sets the search horizon.
            next_event_time = cal.next_minute(minute) if minute < cal.last_minute else None

        relative = timeline_cache.relative_text(
            next_event_time.to_pydatetime() if isinstance(next_event_time, pd.Timestamp) else None, now.to_pydatetime())

        try:
            phase = market_session.session_phase(now, self._MARKET_SESSION_CALENDARS.get(name)) or ''
        except Exception:
            phase = ''

        return {
            'exchange': name,
            'region': region,
            'status': status,
            'session': phase,
            'next_event': next_event,
            'next_event_time': str(next_event_time)[:19] if next_event_time else '',
            'relative': relative,
        }
