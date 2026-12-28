"""The boundary between ib_async's data model and MMR's.

ib_async 3 reads quantities, prices and money values on orders, executions,
positions, portfolio items and bars as ``Decimal | None`` (2.x: ``float``),
and writes ``None`` where 2.x wrote a sentinel (``UNSET_DOUBLE``, ``nan``,
``0.0``). MMR's kernel -- ``order_math``, the risk gate, sizing, the bar
store -- is float, contracted and property-tested as float, and stays float.
So the conversion happens HERE, at the point a value is read off an ib_async
object, and nowhere else:

    num(x)            float, ``nan`` when x is unset
    num(x, 0.0)       float, with the default 2.x had for that field
    num_or_none(x)    float, or None when x is unset
    reported(x)       a broker-reported quantity: None -> 0.0, all else verbatim
    is_unset(x)       None, NaN, or one of IBKR's unset sentinels
    account_money(x)  the TEXT of a monetary account row: float, or None
                      when the row carries no number (NetLiquidation is
                      read with it; the FX-rate rows are not, yet)

Three rules these exist to keep:

* ``Decimal`` and ``float`` do not mix in arithmetic (``TypeError``), and a
  ``Decimal`` is not an ``int | float`` for ``isinstance``. A value that goes
  into MMR arithmetic or over RPC as a number is a float.
* Unset is ``None`` now and ``None`` is falsy, where 2.x's ``UNSET_DOUBLE``
  was a truthy 1.797e308. Never write ``if order.lmtPrice:`` to mean "has a
  price": read it with ``num_or_none`` and compare.
* A number written BACK onto an ``Order`` after construction is coerced the
  way ``Order.__init__`` coerces it (``set_order_number``): the encoder sends
  ``str(order.totalQuantity)``, and ``str`` of a float is not IBKR's form.

Market data is unchanged in kind: ``Ticker`` prices and sizes are floats. Their
UNSET value is configurable, and MMR keeps 2.x's ``nan`` (``IB_DEFAULTS``,
``new_ib``, ``new_ticker``) so every ``math.isnan`` / pandas consumer of a
ticker keeps its meaning. ib_async's own default is ``None``.
"""

from datetime import datetime
from decimal import Decimal
from typing import Any, Iterator, Optional

import contextlib
import copy
import dataclasses
import math
import sys

import deal
from ib_async import IB, AccountValue, Contract, IBDefaults, Order, Ticker
from ib_async.order import orderDecimal

from trader.common.orders_first import orders_first
from trader.trading.quote_usability import QuoteFacts


# IBKR's "no value" sentinels. ib_async 3 strips them from what it RECEIVES,
# but MMR also reads objects built by hand (tests, stored journals, a peer
# still holding a 2.x-shaped value), so the readers below refuse them too.
UNSET_DOUBLE = sys.float_info.max
UNSET_INTEGER = 2 ** 31 - 1

_NAN = float('nan')


def _as_float(value: Any) -> Optional[float]:
    """``value`` as a float, or None when it holds no number at all: ``None``,
    a bool, something unparseable, or IBKR's unset sentinel."""
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, ArithmeticError):
        return None
    return None if number == UNSET_DOUBLE else number


def is_unset(value: Any) -> bool:
    """True when ``value`` carries no usable number: ``None``, NaN, an IBKR
    unset sentinel, or something that is not a number at all."""
    number = _as_float(value)
    return number is None or math.isnan(number)


def num(value: Any, default: float = _NAN) -> float:
    """``value`` as a float; ``default`` when there is NO value.

    "No value" is ``None`` (ib_async 3's unset), IBKR's unset sentinel
    (ib_async 2's), or something that is not a number. ``default`` is what
    ib_async 2 held in that field before it was set: ``0.0`` for an
    ``OrderStatus`` quantity, ``nan`` (the default here) where there was none.

    NaN and infinity are VALUES and are returned as they are. They are what a
    corrupt or invalid report looks like, and the caller's own finiteness
    check must see them: turning a NaN fill quantity into the default ``0.0``
    would read as "nothing filled".
    """
    number = _as_float(value)
    return default if number is None else number


def reported(value: Any, default: float = 0.0) -> float:
    """A quantity or price a broker REPORT carries (``OrderStatus.filled`` /
    ``remaining`` / ``avgFillPrice``), as ib_async 2 held it.

    ib_async 3 leaves these ``None`` until TWS reports a status; 2.x started
    them at ``0.0``. Only that case gets ``default``. Everything else is
    ``float(value)`` verbatim — NaN, infinity and the unset sentinel included
    — because the readers of these fields decide for themselves whether a
    reported number can be believed, and an unbelievable one must reach them
    (it means UNKNOWN, never zero). Raises ``TypeError`` / ``ValueError`` for
    something that is not a number, as ``float()`` does.
    """
    return default if value is None else float(value)


def num_or_none(value: Any) -> Optional[float]:
    """``value`` as a float, or ``None`` when it is unset or NaN (see
    ``is_unset``). Infinity is returned: it is not an absence."""
    number = _as_float(value)
    return None if number is None or math.isnan(number) else number


def plain(value: Any) -> Any:
    """``value`` with a ``Decimal`` turned into a float; anything else as is.

    For fields copied into a dict or dataclass that crosses RPC, is stored, or
    is rendered as JSON: a ``Decimal`` there is refused by ``json.dumps``,
    arrives at a 2.x-shaped consumer as a type it cannot add to a float, and
    prints ``100`` where every reader expects ``100.0``. ``None`` stays
    ``None`` -- use ``num`` where a default is wanted.
    """
    if isinstance(value, Decimal):
        return float(value) if value.is_finite() else _NAN
    return value


# ---------------------------------------------------------------------------
# Account money: the NetLiquidation row and the FX-rate rows.
# ---------------------------------------------------------------------------

# The magnitude from which a monetary account row is not believed. It is the
# bound ``risk_gate._margin_number`` applies to the what-if margin fields: far
# above any balance or exchange rate, and below IBKR's unset double (1.797e308)
# and its negative however they are written. The library's list of sentinel
# strings names three spellings of the first and none of the second.
ACCOUNT_MONEY_BOUND = 1e300

# The row ib_async's typed reader is asked about. ``tag`` decides whether the
# library reads the row as money at all: NetLiquidation is on its monetary
# list, as ExchangeRate and $LEDGER-ExchangeRate are (pinned against the
# library in tests/test_ib_compat.py). ``value`` is replaced per call; the
# reader looks at no other field.
_MONEY_ROW = AccountValue(account='', tag='NetLiquidation', value='', currency='', modelCode='')


def account_money(text: Any) -> Optional[float]:
    """The number a monetary account row carries, or ``None`` when it carries
    none. For ``AccountValue.value`` of the NetLiquidation row and of the
    ``ExchangeRate`` / ``$LEDGER-ExchangeRate`` rows, which IB sends as TEXT.

    Read with it: the NetLiquidation row (``Trader.gather_risk_inputs``) and
    the exchange-rate rows (``Trader.fx_rates_to_base``, which keeps a row
    only when this answers a number above zero). For a rate row that was the
    owner's decision, because dropping an unset sentinel there refuses an
    exit sized from an AMOUNT that used to go out and places orders that used
    to be refused (tests/test_account_rows_exchange_rate.py).

    ``None`` means "could not be read", and a caller must treat it as that: an
    account worth an unknown amount, a currency with no rate. It is answered
    for a row that is empty or not a number, for NaN and both infinities, for
    one of IBKR's unset sentinels as it is spelled in this field, for a
    magnitude of 1e300 or more (``ACCOUNT_MONEY_BOUND``), and for text only
    ONE of the two parsers below reads. That last class includes text whose
    exponent no ``Decimal`` can hold, which ``float()`` reads as a zero. Any
    other zero, and every negative number, IS a number; what they mean is the
    caller's to judge.

    The sentinels are ib_async's own list, not a copy of it: the text is put to
    the library's typed reader, ``AccountValue.decimalValue``, which exists
    because IBKR has shipped an unset sentinel as NetLiquidation ("a fake
    1.8e308 / 2.1B NetLiquidation", its docstring). ``float()`` reads each of
    them as a balance: 2147483647 (the unset integer), 9223372036854775807 and
    -9223372036854775808 (the unset long and the most negative one),
    1.7976931348623157E308 (the unset double).

    The match is by EXACT SPELLING, as the library's is. ``'2147483647'`` is
    the sentinel; ``' 2147483647'``, ``'+2147483647'``, ``'2147483647.0'`` and
    ``'2147483647.00'`` are read as the number 2147483647, and so is every
    neighbour (``'2147483646'``). Only the unset double is refused however it
    is written, by the bound.

    The library decides WHETHER the text is a number; the number itself is
    ``float()``'s, the reader these rows had before. So the answer is always
    ``None`` or exactly what ``float()`` made of the same text: nothing is
    read that was not read before. The two do not agree on what a number is,
    in either direction, and text only one of them reads is no number here:

    * Only the library reads it. Its ``Decimal`` drops every underscore and
      strips the control characters 0x1c-0x1f, so it reads ``'1_'``, ``'_1'``,
      ``'1__0'``, ``'1e_5'`` and ``'\\x1c12.5'`` as numbers; ``float()``
      refuses each of them, and so does this.
    * Only ``float()`` reads it. A ``Decimal`` cannot hold an exponent beyond
      ``decimal.MAX_EMAX`` (999999999999999999) or below ``decimal.MIN_ETINY``
      (-1999999999999999997), so the library answers None for
      ``'0e1000000000000000000'``, ``'-0e+99999999999999999999'`` and
      ``'-6E-78049024703215312753'``, and so does this. To ``float()`` such
      text is only ever a zero (or, upwards and with digits that are not
      zero, an infinity - no number in any case). So what is refused here
      that ``float()`` read is a balance of exactly zero written with an
      exponent of nineteen digits or more, and a NetLiquidation of zero
      refuses an opening order as one that could not be read does.

    A value that is not text is read through its ``str()``: a float or a
    ``Decimal`` as the number it prints, ``None`` and a bool as no number
    (``'None'`` and ``'True'`` spell none). Never raises, whatever it is
    handed: the readers of account rows sit on the order path, where an
    exception out of this would be an exception out of them
    (``Trader.fx_rates_to_base`` is read for the audit record of every order,
    an exit's included), so an object whose ``__str__`` raises is "no number"
    too.
    """
    try:
        spelling = str(text)
        if dataclasses.replace(_MONEY_ROW, value=spelling).decimalValue is None:
            return None
        number = float(spelling)
    except Exception:
        return None
    # One comparison for "an infinity, or 1e300 and beyond". NaN does not get
    # here (the library answers None for it), and would be refused if it did.
    return number if abs(number) < ACCOUNT_MONEY_BOUND else None


# ---------------------------------------------------------------------------
# Requests MMR gives up on.
# ---------------------------------------------------------------------------

def forget_unanswered(ib: Any, name: str) -> bool:
    """Tell ib_async to stop expecting the answer to a fixed-key request
    (``positions``, ``openOrders``, ``currentTime``, ``completedOrders``) that
    MMR stopped waiting for.

    ib_async 3 remembers a request its caller abandoned (a timeout, a
    cancellation) and, for the next 60 seconds, treats the NEXT answer for
    that key as the abandoned request's and discards it. That is right when
    the answer was merely late. When it never comes — the gateway dropped the
    request — the answer to the following request is thrown away instead, that
    request times out in turn, and is abandoned in turn: with requests less
    than a minute apart (the 30 s liveness ping, the executor's snapshot) the
    key never answers again until the connection is rebuilt. One lost reply
    becomes "IB is not answering", permanently.

    These are snapshot requests, and a late answer to an earlier identical
    request is a valid (slightly older) answer to the current one — which is
    how ib_async 2 attributed them and how MMR's bounds were validated. So a
    request MMR abandons is withdrawn. Returns False (and says so once per
    call) if the registry could not be reached: an ib_async change here must
    be visible, not a silent return to the behaviour above.
    """
    try:
        from ib_async._requests import SingletonKey
        ib.wrapper.requests.withdraw(SingletonKey(name))
        return True
    except Exception as ex:
        import logging
        logging.getLogger('ib_compat').warning(
            'could not withdraw the abandoned %r request from ib_async (%s: %s); its late or '
            'missing answer may be attributed to the next request', name, type(ex).__name__, ex)
        return False


def market_rule(ib: Any, number: int) -> Any:
    """``ib.reqMarketRuleAsync`` without its own limit of a second (for ``answered_within``, which waits and withdraws nothing).
    After it ib_async counts the request as given up, and a trader that has given one up on a connection believes no list of all
    clients' orders any more (``Trader._no_request_given_up``)."""
    from ib_async._requests import CompositeKey
    return ib._startSingletonRequest(CompositeKey('marketRule', (number,)), lambda: ib.client.reqMarketRule(number))


# What ib_async's connect calls the start-up requests MMR asks again itself
# (``IB._startupRequests`` names each by what it fetches, and
# ``IB.requestTimeoutEvent`` reports one it gave up on under that name), and
# the fixed key each is registered under: the names ``single_flight`` and the
# execution replay withdraw their own requests by.
STARTUP_REQUEST_KEYS = {'positions': 'positions', 'open orders': 'openOrders', 'completed orders': 'completedOrders'}


def forget_unanswered_startup_request(ib: Any, name: Any) -> bool:
    """Withdraw a start-up request ib_async's own connect gave up on.

    ib_async's connect asks the gateway for the positions and the open and
    completed orders, gives each its timeout, logs the one that got no answer
    and connects anyway - and then goes on expecting that answer as it does
    for any abandoned request (see ``forget_unanswered``). The next request of
    that kind is the one ``setup_subscriptions`` makes straight after the
    connect: answered by the gateway, discarded by ib_async, timed out after
    MMR's own bound. MMR withdrew the requests IT gives up on and not these.

    ``name`` is what ib_async reported as timed out. Anything that is not one
    of the three start-up requests above is left alone (returns False), and so
    is a request another caller is still waiting on: one that shared the
    start-up request keeps it, with its own bound, and withdraws it itself if
    it gives up (withdrawing it here would end that caller's wait with a
    cancellation). A start-up request that WAS answered is never reported, so
    it is never withdrawn. Never raises: it is called from inside ib_async's
    connect.
    """
    try:
        key = STARTUP_REQUEST_KEYS.get(name) if isinstance(name, str) else None
        if key is None:
            return False
        from ib_async._requests import SingletonKey
        if SingletonKey(key) in ib.wrapper.requests:
            return False
    except Exception as ex:
        import logging
        logging.getLogger('ib_compat').warning(
            'could not tell whether the start-up %r request ib_async gave up on is still awaited (%s: %s); it is '
            'not withdrawn, and its late or missing answer may be attributed to the next request',
            name, type(ex).__name__, ex)
        return False
    return forget_unanswered(ib, key)


@contextlib.contextmanager
def withdrawing_unanswered_startup_requests(ib: Any) -> Iterator[None]:
    """For the block that runs ib_async's connect on ``ib``: every start-up
    request that connect gives up on is withdrawn at the moment ib_async says
    so (``forget_unanswered_startup_request``).

    That moment is inside the connect, before ``connectedEvent``: nothing of
    MMR's set-up has asked yet, so the withdrawal cannot reach a request
    set-up made. It is not left until the connect has returned because the
    synchronous ``IB.connect`` runs the event loop: the first step of a
    ``connectedEvent`` listener - set-up as far as the replay's
    completed-orders request - runs before it returns, and a withdrawal made
    then would take set-up's own request with it. The listener is removed
    when the block ends, however it ends; a request that times out later is
    its caller's to withdraw.

    If the event cannot be listened to (an ib_async change), that is said
    once and the connect goes ahead as it did before this existed.
    """
    def given_up_on(request: Any) -> None:
        forget_unanswered_startup_request(ib, getattr(request, 'name', None))

    try:
        event = ib.requestTimeoutEvent
        event.connect(given_up_on)
    except Exception as ex:
        import logging
        logging.getLogger('ib_compat').warning(
            'could not listen for the start-up requests ib_async gives up on (%s: %s); one that goes unanswered '
            'is not withdrawn, and the answer to the next request of its kind may be discarded',
            type(ex).__name__, ex)
        event = None
    try:
        yield
    finally:
        if event is not None:
            with contextlib.suppress(Exception):
                event.disconnect(given_up_on)


# ---------------------------------------------------------------------------
# Market data: keep NaN as the unset value of a Ticker field.
# ---------------------------------------------------------------------------

# ib_async 3 defaults ``IBDefaults.unset`` to None; 2.x used NaN. Every Ticker
# reader in MMR (normalize_ticker, snapshot rendering, the sizing path) was
# written against NaN. emptyPrice / emptySize / timezone are ib_async's own
# defaults (-1, 0, UTC), unchanged from 2.x.
IB_DEFAULTS: IBDefaults = IBDefaults(unset=_NAN)


def new_ib() -> IB:
    """An ``IB`` whose tickers are unset-as-NaN, like every Ticker MMR builds, and whose orders do not wait behind requests for market data."""
    return orders_first(IB(defaults=IB_DEFAULTS))


def new_ticker(contract: Optional[Contract] = None, **fields: Any) -> Ticker:
    """A ``Ticker`` built by MMR (vendor streams, synthetic snapshots).

    Unset numeric fields are NaN, the same as a ticker ib_async fills on a
    ``new_ib()`` connection, so a consumer cannot tell the two apart.

    ``fields`` are assigned AFTER construction. ib_async resets every numeric
    field to the ``unset`` value in ``Ticker.__post_init__`` whenever that
    value is not None, so ``Ticker(defaults=IB_DEFAULTS, bid=87.05)`` comes
    back with ``bid`` NaN: values handed to the constructor are lost.
    """
    ticker = Ticker(contract=contract, defaults=IB_DEFAULTS)
    for name, value in fields.items():
        setattr(ticker, name, value)
    return ticker


# IBKR's market-data types whose halt status ib_async writes to `delayedHalted`
# (tick 90), not to `halted` (tick 49): DELAYED and DELAYED_FROZEN.
_DELAYED_TYPES = (3, 4)


def _received_at(ticker: Any) -> Optional[float]:
    """``ticker.time`` as epoch seconds, or None when it is not an AWARE
    datetime. A naive one is not read: ``.timestamp()`` would take it for
    local time, hours off for a UTC stamp."""
    try:
        stamp = ticker.time
        if not isinstance(stamp, datetime) or stamp.utcoffset() is None:
            return None
        return float(stamp.timestamp())
    except Exception:       # noqa: BLE001 - a time that cannot be read is no time
        return None


def _market_data_type(ticker: Any) -> Optional[int]:
    try:
        kind = ticker.marketDataType
        if isinstance(kind, bool) or not isinstance(kind, int):
            return None
        return int(kind)
    except Exception:       # noqa: BLE001 - a type that cannot be read is no type
        return None


def not_live(ticker: Any) -> dict:
    """``{'market_data': 'delayed', 'traded_at': epoch seconds or None}`` of a quote that is not live, else nothing.
    A price of fifteen minutes ago moves like any other: only its type says what it is."""
    kind = {2: 'frozen', 3: 'delayed', 4: 'delayed frozen'}.get(_market_data_type(ticker) or 0)
    if kind is None:
        return {}
    for name in ('delayedLastTimestamp', 'lastTimestamp'):
        moment = getattr(ticker, name, None)
        try:
            seconds = float(moment.timestamp() if hasattr(moment, 'timestamp') else moment or 0)
        except (TypeError, ValueError):
            continue
        if seconds > 0:
            return {'market_data': kind, 'traded_at': seconds}
    return {'market_data': kind, 'traded_at': None}


def _halt_status(ticker: Any, kind: Optional[int]) -> Optional[float]:
    """The halt status of the quote's OWN type: None when none is reported
    (unset, NaN), the number when there is one, +infinity for a value that is
    no number at all - which the rule reads as a halt, never as "no halt"."""
    try:
        raw = ticker.delayedHalted if kind in _DELAYED_TYPES else ticker.halted
        if raw is None:
            return None
        if isinstance(raw, bool):
            return math.inf
        try:
            float(raw)
        except (TypeError, ValueError, ArithmeticError):
            return math.inf
        return num_or_none(raw)
    except Exception:       # noqa: BLE001 - a halt field that cannot be read is not "no halt"
        return math.inf


def quote_facts(ticker: Any) -> QuoteFacts:
    """What a Ticker says about itself, for ``quote_usability.opening_quote_gap``:
    when its last packet arrived, IBKR's market-data type, and the halt status
    of that type. TOTAL: whatever ``ticker`` is, this returns - a field that
    cannot be read is "not stated" (the time, the type) or a halt (the halt),
    each of which the rule refuses an opening on."""
    kind = _market_data_type(ticker)
    return QuoteFacts(received_at=_received_at(ticker), market_data_type=kind,
                      halted=_halt_status(ticker, kind))


# ---------------------------------------------------------------------------
# Orders.
# ---------------------------------------------------------------------------

# The time in force MMR gives an order that names none. Under ib_async 2 an
# empty `tif` went to TWS as an empty field and TWS applied the account's
# order preset, DAY (answering 10349 "Order TIF was set to DAY based on order
# preset"). The protobuf protocol ib_async 3 speaks leaves an empty field off
# the wire and TWS REJECTS the order: 10052 "Invalid time in force:Empty"
# (found live 2026-12-08: `mmr sell`, and every other order built without a
# TIF). So the default is stated, with the value the preset used to supply.
DEFAULT_TIF = 'DAY'


def ensure_tif(order: Order) -> bool:
    """Give ``order`` the default time in force if it has none. Returns
    True when it had to (see ``DEFAULT_TIF``)."""
    if str(getattr(order, 'tif', '') or '').strip():
        return False
    order.tif = DEFAULT_TIF
    return True


def set_order_number(order: Order, field: str, value: Any) -> None:
    """Assign a quantity or price to an existing ``Order``.

    ``Order.__init__`` coerces its Decimal fields; plain attribute assignment
    does not. ``order.totalQuantity = 33.333333333333336`` would go out on the
    wire as exactly that string. This applies the constructor's coercion (a
    float through its printed form; NaN, infinity and the unset sentinel to
    ``None``).
    """
    setattr(order, field, orderDecimal(field, value))


# ib_async 3's MarketOrder / LimitOrder / StopOrder / StopLimitOrder are
# functions that VALIDATE and raise OrderTypeError (a non-finite quantity, an
# action outside its list, a field the type sets itself). In 2.x they were
# plain Order subclasses that accepted anything. MMR's refusal of a malformed
# order is a decision with a name and a place: order_structure.
# structural_rejection, at the placement chokepoint, contracted and mutation-
# tested, applied to every order including exits. These builders keep that the
# only place: they construct the same plain Order 2.x did and judge nothing. A
# quantity or price that is not a finite number becomes None on the Order
# (ib_async's coercion) and is refused at the chokepoint by name.
#
# Named new_* (not market_order / limit_order): `market_order` is a boolean
# parameter name on the order path, and a builder of that name is shadowed by
# it -- `market_order(...)` then calls True.

def new_order(**fields: Any) -> Order:
    """A plain ``Order`` from MMR's float quantities and prices.

    ``Order.__init__`` coerces its Decimal fields from float / int / str, so
    this is the constructor; it exists so the call sites say that the numbers
    they pass are floats on purpose (the fields are annotated ``Decimal``).
    """
    return Order(**fields)


def new_market_order(action: str, totalQuantity: Any, **fields: Any) -> Order:
    return Order(orderType='MKT', action=action, totalQuantity=totalQuantity, **fields)


def new_limit_order(action: str, totalQuantity: Any, lmtPrice: Any, **fields: Any) -> Order:
    return Order(orderType='LMT', action=action, totalQuantity=totalQuantity,
                 lmtPrice=lmtPrice, **fields)


def new_stop_order(action: str, totalQuantity: Any, stopPrice: Any, **fields: Any) -> Order:
    return Order(orderType='STP', action=action, totalQuantity=totalQuantity,
                 auxPrice=stopPrice, **fields)


def new_stop_limit_order(action: str, totalQuantity: Any, lmtPrice: Any, stopPrice: Any,
                     **fields: Any) -> Order:
    return Order(orderType='STP LMT', action=action, totalQuantity=totalQuantity,
                 lmtPrice=lmtPrice, auxPrice=stopPrice, **fields)


# ---------------------------------------------------------------------------
# Handing an order to ib_async.
# ---------------------------------------------------------------------------

class OrderNotSent(ConnectionError):
    """ib_async refused to send an order because its socket was not connected:
    nothing left this process for that hand-over (``place_order_checked``).

    A ``ConnectionError`` still, for every reader that only asks whether the
    link failed. Its text is ib_async's own (``Not connected``), and nothing
    may take the proof from that text: a plain ``ConnectionError`` carries the
    same words and proves nothing.
    """


def _refused_before_the_send(ib: Any, order: Any) -> bool:
    """Do the client and the session say that the ``ConnectionError``
    ``IB.placeOrder`` has just raised came from BEFORE anything was sent?

    Two facts, and both are needed. The client reports not connected: its
    send (``Client.sendProto``) checks exactly that, first, and raises before
    the frame is queued - as does the id allocation that precedes it for an
    order with no id. And the session holds no Trade under the order's key:
    ``IB.placeOrder`` records the Trade only after the client's send has
    returned, so a Trade under that key means the raise came from something
    later than the send, or that this id has been handed over before and is at
    the gateway.

    The second fact is the session's, and a session forgets: ib_async wipes
    its Trades when the teardown of a closed socket completes (inside the
    teardown's own event handlers they are still on record). So what is
    proved is that nothing was written for THIS hand-over. That is "the order
    was not sent" for an order whose id is handed over once - which is every
    order the placement chokepoint places: each order object is given an id
    of its own when it is reserved, and none is handed over twice.

    Whatever cannot be read is no proof: False.
    """
    try:
        if ib.client.isConnected() is not False:
            return False
        wrapper = ib.wrapper
        key = wrapper.orderKey(wrapper.clientId, order.orderId, order.permId)
        return wrapper.trades.get(key) is None
    except Exception:
        return False


def place_order_checked(ib: Any, contract: Any, order: Any, place: Any) -> Any:
    """Hand ``order`` to ib_async and return the Trade made for it.

    ``place`` is the hand-over itself: ``ib.placeOrder``, bound, passed in by
    its one holder (``IBAIORx.subscribe_place_order``). It is an argument, not
    looked up here, so that this module holds no way of its own to the broker:
    the call that sends an order stays in the one place the suite pins it to
    (tests/test_single_broker_path.py).

    Every failure of the hand-over leaves as it was raised, except one, which
    is a proof and is told apart by TYPE: ``IB.placeOrder`` raised ib_async's
    own ``ConnectionError`` while the client reports not connected and the
    session recorded no Trade under the order's key. ib_async 3.1 checks the
    socket in ``Client.sendProto`` before the frame is queued, and records the
    Trade only after ``client.placeOrder`` has returned (both pinned against
    the library in tests/test_ib_async3_port.py), so in that state no frame
    was written by this hand-over: ``OrderNotSent``.

    Anything else says nothing about what reached the gateway and is re-raised
    unchanged, to be filed as it always was (the outcome is not known): a
    ``ConnectionError`` while the client reports connected or cannot say, one
    raised with a Trade on record, any other exception - and a SUBCLASS of
    ``ConnectionError`` (a reset, a broken pipe). The library raises the plain
    type before it sends; an operating-system error is raised by a write, and
    a write is not "before the frame was queued".
    """
    try:
        return place(contract, order)
    except ConnectionError as refused:
        if type(refused) is ConnectionError and _refused_before_the_send(ib, order):
            raise OrderNotSent(str(refused)) from refused
        raise


# ---------------------------------------------------------------------------
# Routing.
# ---------------------------------------------------------------------------

# Listing venues IBKR routes through SMART for US stocks. A broker inventory
# record names one of these in ``exchange`` and nothing in ``primaryExchange``.
US_LISTING_VENUES = frozenset({
    'NYSE', 'NASDAQ', 'AMEX', 'ARCA', 'BATS', 'IEX', 'ISLAND', 'NYSEARCA',
    'NYSENAT', 'PSX', 'BEX', 'CHX', 'PINK', 'OTCLNKECN',
})


def listing_lookup(contract: Any) -> Contract:
    """The contract to ask IB's contract details about for a broker
    inventory record: its conId and nothing else.

    A details request answers for the exchange it names. Asked with a
    position / portfolio contract as IB reports it under ib_async 3 (the
    listing exchange in ``exchange``), IB returns the DIRECT listing —
    ``exchange='NYSE', primaryExchange='NYSE'`` — where the ib_async 2 shape
    (``exchange=''``) returned the routable one, ``exchange='SMART',
    primaryExchange='NYSE'``. A definition stored from the former sends that
    instrument's market data, history and orders to one exchange instead of
    through SMART, for as long as it sits in a universe. The conId alone
    names the instrument exactly and gets the SMART definition, for US and
    non-US listings alike (measured against Gateway 10.53, 2026-12-08: AIG
    and BHP.AX both answer ``SMART`` / listing).
    """
    con_id = int(getattr(contract, 'conId', 0) or 0)
    if con_id <= 0:
        raise ValueError(f'cannot look up a listing without a conId: {contract!r}')
    return Contract(conId=con_id)


def is_inventory_listing_route(contract: Any) -> bool:
    """True for a US stock whose ROUTE is its listing exchange: ``exchange``
    names a US listing venue and ``primaryExchange`` is empty or the same.

    An order placed on that shape goes to the listing exchange DIRECTLY: no
    SMART routing, no overnight venue (NYSE itself does not trade overnight;
    NYSE-listed names do, through SMART), IBKR's direct-routing fee, and a
    precautionary-settings refusal (10311) unless the account bypasses it.
    Two things produce it, and neither is a caller choosing a venue:

    * a broker inventory record. ``ib.positions()`` has always reported
      ``exchange=<listing>, primaryExchange=''``; ``ib.portfolio()`` reported
      ``exchange='', primaryExchange=<listing>`` under ib_async 2 and reports
      the positions shape under 3 (measured against Gateway 10.53,
      2026-12-08);
    * a stored universe row for the "home" listing. Contract details asked
      for with the listing exchange answer ``exchange=<listing>,
      primaryExchange=<listing>``, and the SDK's resolver prefers that row.
      Found live 2026-12-08: ``mmr sell AIG`` went out as NYSE / NYSE.

    MMR has no feature that routes a US stock to one exchange on purpose
    (``--exchange`` is a resolution hint), so both are routed through SMART
    with the listing named in ``primaryExchange``. A contract whose two
    fields name DIFFERENT venues is left alone: that is not this shape.
    """
    exchange = str(getattr(contract, 'exchange', '') or '').strip().upper()
    primary = str(getattr(contract, 'primaryExchange', '') or '').strip().upper()
    sec_type = str(getattr(contract, 'secType', '') or '').strip().upper()
    return (bool(exchange) and primary in ('', exchange) and sec_type in ('STK', 'ETF')
            and exchange in US_LISTING_VENUES)


def whole_market_route(contract: Any) -> Any:
    """``contract``, or a copy routed through SMART when its route is a US
    stock's listing exchange: what market DATA is asked for with, as orders and
    snapshots are.

    A stream or a history asked for on the listing exchange holds that
    exchange's trades and quotes alone. Measured on 2026-12-22 in session, the
    same hour both ways: CAT on NYSE 15,266 shares against 99,555 through
    SMART, PLTR on NASDAQ 133,115 against 750,237; 11 and 15 of 61 one-minute
    closes were the same. A catalogue row for the home listing has this shape,
    so the strategies watched a sixth of the market they were tested on.
    The conId is kept; any other contract is returned as it is."""
    if not is_inventory_listing_route(contract):
        return contract
    routed = copy.copy(contract)
    routed.primaryExchange = str(contract.exchange).strip()
    routed.exchange = 'SMART'
    return routed


@deal.pre(lambda primary, currency: bool(primary.strip()))
@deal.ensure(lambda primary, currency, result: result in ('SMART', primary.strip().upper()))
@deal.ensure(lambda primary, currency, result:
             result == 'SMART' or not (primary.strip().upper() in US_LISTING_VENUES or currency == 'USD'))
@deal.safe
def blank_exchange_route(primary: str, currency: Optional[str]) -> str:
    """The exchange an order goes to when a stock or an option contract
    names NO exchange and ``primary`` as its listing: ``'SMART'`` when the
    listing is a US listing venue or the instrument is in US dollars,
    otherwise the listing exchange (upper-cased, blanks around it dropped).

    One rule for every server path (owner decision 77, 2026-12-13). Until
    then the placement chokepoint and ``Trader.routable_contract`` each had
    their own - SMART for eight US venues or USD and otherwise the listing,
    against SMART whatever the listing - and named two venues for one
    contract in 48 of 276 cells (BUG-161). US listings route through SMART;
    elsewhere SMART is a per-listing capability (some SEHK names refuse it),
    and the listing exchange is always a valid direct route.

    The currency is compared as it is written: ``'usd'`` in lower case, a
    blank and ``None`` are not US dollars, as they were not at the
    chokepoint. The listing is read whatever its case.

    Not for a contract that names an exchange, for one with no listing, or
    for any other security type: the callers decide those, as before.
    """
    listing = primary.strip().upper()
    if listing in US_LISTING_VENUES or currency == 'USD':
        return 'SMART'
    return listing
