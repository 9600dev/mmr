# the fundamentals of asyncio: https://www.integralist.co.uk/posts/python-asyncio/

from trader.listeners import ib_informational
from ib_async import util as ib_util
from ib_async.client import Client
from ib_async.contract import Contract, ContractDescription, ContractDetails
from ib_async.ib import IB
from ib_async.objects import Fill, PnLSingle, PortfolioItem, Position, RealTimeBarList
from ib_async.order import Order, Trade
from ib_async.streams import MarketDataStream
from ib_async.ticker import Ticker
from reactivex import operators as ops
from reactivex.abc import DisposableBase, ObserverBase
from reactivex.observable import Observable
from reactivex.observer import AutoDetachObserver, Observer
from reactivex.subject import Subject
from trader.common.ib_compat import (
    forget_unanswered, new_ib, not_live, num, num_or_none, place_order_checked, withdrawing_unanswered_startup_requests,
)
from trader.common.listener_helpers import Helpers
from trader.common.logging_helper import setup_logging
from trader.common.orders_first import asked_for, MANY, ORDER, OrdersFirst
from trader.common.reactivex import EventSubject
from trader.listeners.history_requests import HistoryRequests
from trader.listeners.ib_history_worker import IBHistoryWorker
from trader.objects import BarSize, TickList, WhatToShow
from trader.trading import price_unit_registry
from collections import deque
from typing import Any, Callable, cast, Deque, Dict, Iterable, Iterator, List, Optional, Set, Tuple, TypeVar, Union

from decimal import Decimal

import asyncio
import contextlib
import backoff
import copy
import re
import typing
import types
import datetime
import datetime as dt
import pandas as pd
import time
import reactivex as rx


logging = setup_logging(module_name="ibreactivex")
_INFO, _WARNING = 20, 30  # stdlib logging.WARNING (`logging` here is this module's Logger)
DELAYED_TICKS = frozenset((66, 67, 68, 75))      # IB's numbers of a delayed bid, ask, last and close, which ib_async writes where the live ones stand

# The three waits of a quote request (``IBAIORx.__get_single_mrkt_data``), in
# seconds. An order that uses a quote asks for it BEFORE it takes the account
# order lock (`Trader._quote_read_before_the_lock`), but for the opening part of
# one that is found out under the lock: there these bound how long it is held.
#
# PARTIAL_WAIT: how long to wait for bid, ask AND last before accepting
# whatever has arrived. 4s is empirically tuned: cold-subscribe to ASX symbols
# takes ~1.5-2.5s for bid/ask to arrive (vs ~500ms for US during open hours).
# Once an ib_async ticker is warm the bid/ask is already populated and we hit
# the fast path with zero wait. 4s gives headroom for the cold case without
# making snapshot latency painful for human use.
PARTIAL_WAIT = 4.0
# EXTRAS_GRACE: once bid/ask/last are in, how long the price server is given
# for previous close + volume. They ride a different tick batch than last
# (cold probe 2026-11-06: last at 0.4s, close/volume at 3.0s); returning
# without them blanked change_pct/volume in a cold `mmr scan`. Warm tickers
# already have them, so the grace costs nothing there.
EXTRAS_GRACE = 2.0
# How long a stream that is asked for in place of a snapshot is given to say something
# newer than its first bid and ask, which can be the ones of the stream before it. The
# true ones came 18 ms after those for a future, 32 and 75 ms for two currency pairs and
# 550 ms for spot gold (paper, 2026-12-30).
TRUE_WITHIN = 0.8
# HARD_WAIT: how long a request that has produced nothing at all is waited on
# before it is given up as a TimeoutError (the default ``wait_timeout``).
HARD_WAIT = 15.0

TAny = TypeVar('TAny')
TKey = TypeVar('TKey')
TValue = TypeVar('TValue')
Any = TypeVar('Any')


class IBAIORxError():
    def __init__(self, reqId: int, errorCode: int, errorString: str, contract: Contract):
        self.reqId = reqId
        self.errorCode = errorCode
        self.errorString = errorString
        self.contract = contract

    def __str__(self):
        return 'reqId: {}, errorCode: {}, errorString: {}, contract: {}'.format(
            self.reqId,
            self.errorCode,
            self.errorString,
            self.contract
        )


# Every eventkit Event name on ib_async.IB that trader_runtime may have
# registered handlers for before reconnect. We snapshot+restore across
# ``IB()`` replacement in connect() so a reconnect doesn't silently drop
# the portfolio-update pipeline. If new IB events get used by callers,
# add them here.
_PRESERVED_IB_EVENTS = (
    'connectedEvent', 'disconnectedEvent',
    'updateEvent', 'pendingTickersEvent', 'barUpdateEvent',
    'newOrderEvent', 'orderModifyEvent', 'cancelOrderEvent', 'openOrderEvent',
    'orderStatusEvent', 'execDetailsEvent', 'commissionReportEvent',
    'updatePortfolioEvent', 'positionEvent', 'accountValueEvent',
    'accountSummaryEvent', 'pnlEvent', 'pnlSingleEvent',
    'tickNewsEvent', 'newsBulletinEvent',
    'scannerDataEvent', 'wshMetaEvent', 'wshEvent',
    'errorEvent',
)


_REQUEST_LOCKS: Dict[tuple, asyncio.Lock] = {}


async def single_flight(ib, key: str, call, timeout: float = 10.0):
    """Run one fixed-key ib_async request at a time, bounded.

    ``reqOpenOrdersAsync`` and ``reqAllOpenOrdersAsync`` share the request key
    ``openOrders``; ``reqPositionsAsync`` uses ``positions``. Two of these
    awaits ran unbounded while holding the account-wide order lock (protected
    resize), so an executor snapshot RPC landing inside the round trip wedged
    every later placement. Under ib_async 2 a second request also replaced
    the first caller's future and stranded it; ib_async 3 gives each caller
    its own, but refuses a caller whose arguments differ from the request in
    flight (the two open-order requests), so one at a time still holds.

    The bound has a second half under ib_async 3. A request this gives up on
    is WITHDRAWN (``ib_compat.forget_unanswered``): otherwise ib_async keeps
    expecting its answer for a minute and discards the answer to the next
    request instead, which then times out here too, and so on for as long as
    requests are less than a minute apart.

    ``call`` is a zero-argument callable returning the awaitable. Locks are
    per (IB instance, event loop, key): a fresh IB() after a reconnect, or a
    different loop in tests, never waits on a stale one.
    """
    loop = asyncio.get_running_loop()
    lock_key = (id(ib), id(loop), key)
    lock = _REQUEST_LOCKS.get(lock_key)
    if lock is None:
        if len(_REQUEST_LOCKS) > 256:          # reconnects create new IB objects
            _REQUEST_LOCKS.clear()
        lock = _REQUEST_LOCKS[lock_key] = asyncio.Lock()
    async with lock:
        try:
            return await asyncio.wait_for(call(), timeout)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            forget_unanswered(ib, key)
            raise


#: Seconds a lookup IB does not answer is waited for (``answered_within``). Just
#: under the 30 s an SDK caller waits (``MMR.timeout``): an exit can be waiting
#: for a contract, and an answer that reached it before still does. Without a
#: limit the handler outlived its caller, and 64 of them held every request slot
#: of trader_service until the socket next closed.
LOOKUP_TIMEOUT_S = 29.9


async def answered_within(request, timeout: float, what: str):
    """The answer to one ib_async lookup, or a ``TimeoutError`` that says what
    IB did not answer. For the requests ib_async gives no limit: contract
    details, a market scan, the news providers, the scan codes.

    The caller stops waiting; the request is left as it is, neither cancelled
    nor withdrawn, until IB answers it or the socket closes. That is unlike
    ``single_flight``, and on purpose. A fixed-key request has to be withdrawn
    or the next one loses its answer; these have a number of their own (the
    last two are answered alike for everyone who asks), so a late answer
    completes only the request it belongs to. And ib_async COUNTS a request
    that is cancelled or withdrawn: ``Trader._no_request_given_up`` reads that
    count and, once it is not zero, stops releasing other clients' ended orders
    for the rest of the connection - an exit would be deferred behind one
    because a symbol lookup went unanswered.
    """
    try:
        return await asyncio.wait_for(asyncio.shield(request), timeout)
    except asyncio.TimeoutError:
        raise asyncio.TimeoutError(
            f'IB did not answer the request for {what} within {timeout:g}s') from None


async def contract_details_within(ib, contract: Contract, timeout: float = LOOKUP_TIMEOUT_S):
    """``reqContractDetailsAsync``, bounded and named in its timeout."""
    asked = f'conId {contract.conId}' if contract.conId else f'{contract.symbol} {contract.secType}'
    details = await answered_within(ib.reqContractDetailsAsync(contract), timeout, f'contract details of {asked}')
    price_unit_registry.remember(details)
    return details


class EventLayoutError(RuntimeError):
    """An eventkit ``Event`` whose listener storage this module cannot read."""


def _event_slots(event) -> list:
    """``(obj, weakref, func)`` for every listener registered on ``event``.

    TWO distributions install a top-level ``eventkit`` package and they store
    listeners differently:

    * ``aeventkit`` (the fork ib_async depends on): ``event._slots`` is a
      ``Slots`` object whose ``.slots`` is a list of ``Slot(obj, weakref, func)``
      dataclasses;
    * ``eventkit`` 1.x (the original): ``event._slots`` is a plain list of
      ``[obj, weakref, func]`` lists.

    Both were installed side by side until 2026-11-14 (MMR listed ``eventkit``
    itself, ib_async pulled ``aeventkit``), each overwriting the other's files,
    so which layout a given environment had was decided by install ORDER. This
    module only read the first layout and swallowed the AttributeError on the
    second — every reconnect then restored zero handlers and the service ran
    on, connected and deaf: no ticks, no order status, no error callbacks.
    Found when a rebuilt test environment landed on the other layout.

    So: read either layout, and RAISE on anything else. A reconnect that
    cannot carry its handlers across must fail where it is visible.
    """
    slots = getattr(event, '_slots', None)
    if slots is None:
        raise EventLayoutError(
            f'eventkit event {getattr(event, "name", lambda: "?")()!r} has no _slots attribute')
    inner = getattr(slots, 'slots', slots)
    out = []
    try:
        for slot in inner:
            if hasattr(slot, 'func'):
                out.append((getattr(slot, 'obj', None), getattr(slot, 'weakref', None), slot.func))
            else:
                obj, ref, func = slot
                out.append((obj, ref, func))
    except (TypeError, ValueError) as ex:
        raise EventLayoutError(
            f'unrecognised eventkit slot layout ({type(slots).__name__}): {ex}') from ex
    return out


def _snapshot_event_handlers(ib):
    """Return a dict[event_name -> list[handler]] snapshot of every
    handler currently attached to ``ib``'s known events.

    An eventkit slot holds ``(obj, weakref, func)``:
      - ``obj``: usually ``None``; populated when registering a plain
        function with an explicit owner reference (rare).
      - ``weakref``: a ``weakref.ref`` to the bound-method owner; this
        is what gets set when you do ``event += instance.method`` —
        the common case for our code.
      - ``func``: the unbound function (``method.__func__``).

    Previously this helper only checked ``obj`` (always ``None``
    for bound-method registrations), fell through to ``handler = func``
    (the unbound function), and re-registered THAT on the fresh IB
    instance. When events fired, eventkit called the unbound function
    with the ticker as ``self``, which silently no-op'd because the
    "self" was a ``Set[Ticker]`` with no ``on_next`` attribute.
    Symptom: ``pendingTickersEvent`` fired with real data but no
    ``EventSubject`` downstream ever saw a tick — so ``mmr snapshot``,
    strategy bars, and anything else built on the reactive layer
    silently stopped working after a reconnect.

    Raises ``EventLayoutError`` if the listener storage cannot be read
    (see ``_event_slots``) — never returns a silently empty snapshot.
    """
    snapshot = {}
    for name in _PRESERVED_IB_EVENTS:
        event = getattr(ib, name, None)
        if event is None:
            continue
        captured = []
        for _obj, weak, func in _event_slots(event):
            if func is None:
                continue
            # Prefer the weakref (bound-method case). Fall back to
            # ``obj`` (explicit-owner plain function), then to the
            # bare ``func`` if neither resolves to a live object.
            bound_to = None
            if weak is not None:
                try:
                    bound_to = weak()  # dereference weakref
                except Exception:
                    bound_to = None
            if bound_to is None:
                bound_to = _obj
            if bound_to is not None:
                # Rebind the slot's function to its owner directly.
                # ``getattr(bound_to, func.__name__)`` failed for every
                # name-mangled private handler (``self.__handle_error`` is
                # stored as ``_IBAIORx__handle_error`` but its __name__ is
                # ``__handle_error``) and fell back to the UNBOUND
                # function: after each reconnect errorEvent held an extra
                # unbound slot that raised TypeError (logged by eventkit)
                # on every IB error, next to the re-added bound handler.
                try:
                    candidate = getattr(bound_to, func.__name__)
                except Exception:
                    candidate = None
                if candidate is not None and getattr(candidate, '__func__', candidate) is func:
                    handler = candidate
                elif isinstance(func, types.FunctionType):
                    handler = types.MethodType(func, bound_to)
                else:
                    handler = func
            else:
                handler = func
            captured.append(handler)
        snapshot[name] = captured
    return snapshot


def _restore_event_handlers(ib, snapshot):
    """Re-attach handlers captured by ``_snapshot_event_handlers`` to a
    fresh IB instance, de-duping against what the IB() constructor already
    wired up (errorEvent, updateEvent, etc. have internal listeners).

    A handler that cannot be re-attached raises: a partially wired IB
    instance looks connected and drops whatever that handler carried.
    """
    for name, handlers in snapshot.items():
        event = getattr(ib, name, None)
        if event is None:
            continue
        existing_funcs = {func for _obj, _weak, func in _event_slots(event) if func is not None}
        for handler in handlers:
            # For bound methods, `__func__` is the unbound function
            # that ends up in the slot. Dedupe on that.
            fn = getattr(handler, '__func__', handler)
            if fn in existing_funcs:
                continue
            event += handler
            existing_funcs.add(fn)


class _OfOneRequest(List[Callable[[], None]]):
    """What ends the subscriptions of one request for a quote, and what IB said of that request."""

    delayed_comes = False
    ticker: Optional[Ticker] = None      # its own; None where the stream of the instrument answers


class IBAIORx():
    def __init__(
        self,
        ib_server_address: str,
        ib_server_port: int,
        ib_client_id: int,
        ib_account: str = '',
        read_only: bool = False
    ):
        self.ib_server_address = ib_server_address
        self.ib_server_port = ib_server_port
        self.ib_client_id = ib_client_id
        self.ib_account = ib_account
        self.read_only = read_only

        self.ib = new_ib()
        ib_informational.install(self.ib)
        ib_informational.quiet_handled_errors(self.ib)

        def mapper(tickers: Set[Ticker]) -> Observable[Ticker]:
            # warning: for whatever reason, we can get either a Set of tickers or a single ticker.
            # if this raises an exception, all hell brakes loose - we get multiple Tasks
            # that sit around pending, and all sorts...
            if isinstance(tickers, Set):
                # ib_async emits ONE set object and clears it in place when the
                # next packet arrives; iterate a copy so nothing downstream can
                # be handed a set that is being emptied.
                return rx.from_iterable(tuple(tickers))
            elif isinstance(tickers, Ticker):
                return rx.of(tickers)
            else:
                raise ValueError(tickers)

        self.market_data_subject: Subject[Ticker] = Subject[Ticker]()
        self.historical_data_subject: Subject[pd.DataFrame] = Subject[pd.DataFrame]()
        self.bars_data_subject = EventSubject[RealTimeBarList](eventkit_event=self.ib.barUpdateEvent)
        self.positions_subject = EventSubject[List[Position]](eventkit_event=self.ib.positionEvent)
        self.portfolio_subject = EventSubject[PortfolioItem](eventkit_event=self.ib.updatePortfolioEvent)
        self.pnl_subject = EventSubject[PnLSingle](eventkit_event=self.ib.pnlSingleEvent)
        self.trades_subject = EventSubject[Trade](eventkit_event=self.ib.orderStatusEvent)
        self._contracts_source = EventSubject[Set[Ticker]](eventkit_event=self.ib.pendingTickersEvent)
        self.error_subject = Subject[IBAIORxError]()
        self.error_disposables: Dict[int, DisposableBase] = {}

        self.contracts_subject: Observable[Ticker] = self._contracts_source.pipe(
            ops.flat_map(mapper)
        )

        self.contracts_cache: Dict[Contract, Observable] = {}
        self.bars_cache: Dict[Contract, Observable[RealTimeBarList]] = {}
        self.historical_subscribers: Dict[Contract, int] = {}
        self.history_worker: Optional[IBHistoryWorker] = None
        self.pnl_cache: Dict[int, bool] = {}
        self._shutdown: bool = True

        # Competing-session (error 10197) auto-recovery. IB revokes market data
        # when the same login opens another session (TWS/mobile/web); the
        # existing reqMktData subscriptions go silent and NOTHING re-requests
        # them — contracts_cache still holds the dead observables, so
        # subscribe_contract() skips. Observed 2026-07-27: a mobile-app login at
        # 08:53 killed every feed for 22 minutes mid-session; a single fresh
        # reqMktData recovered instantly once the session was released. The
        # retry loop below re-issues reqMktData for every cached contract while
        # data is lost. See _md_retry_action for the tri-state decision.
        self._md_lost_at: Optional[float] = None
        # Contracts with a STREAMING market-data request (snapshot=False),
        # recorded where the request is made, once it has returned (a request
        # the library refused made no stream). What the 10197 recovery loop
        # re-requests — see _resubscribe_market_data. Never cleared at a
        # reconnect: an entry is a stream requested on this connection or an
        # earlier one.
        self._streaming_contracts: Dict[int, Contract] = {}
        # Number of transient readers sharing a stream they opened (of the
        # shortable shares, and of an index: _ended_with_its_last_reader). A
        # persistent subscription takes ownership by removing this entry.
        self._shortable_readers: Dict[int, int] = {}
        #: Instruments of which this process has ended a stream: what is asked for once of them can be old (``get_snapshot``).
        self._stream_was_here: Set[int] = set()
        # Number of quote requests waiting for a tick of an instrument. A quote
        # for an instrument that is streaming is answered from the stream and
        # asks IB for nothing: end_stream leaves such a stream alone.
        self._quote_waits: Dict[int, int] = {}
        # What IB has said it has no live prices of for this login, by conId: a `glance` asks for delayed ones at once.
        self._no_live_prices: typing.Set[int] = set()
        # The keys of the streams above that were MADE as delayed (a request
        # that went out inside the delayed bracket: type 3, the request, type
        # 1). Written and discarded where the record above is. A recovery pass
        # re-creates the stream that was working, so it asks for a delayed
        # one inside the bracket again; without this it had only the contract
        # to go by and asked for it live-only (BUG-149). A request that was
        # answered from an existing stream and sent nothing made no stream
        # and changes nothing here.
        self._streaming_delayed: Set[int] = set()
        # Those that have told of prices that were not live, since they were made (``stream_of``).
        self._streams_not_live: Set[int] = set()
        # Called with (code, message) for every "farm connection is OK"
        # message, which error_subject deliberately does not carry.
        self.farm_ok_listeners: List[Callable[[int, str], None]] = []
        self._md_last_tick_at: float = 0.0
        # When each instrument last ticked, by hash(contract) - kept ONLY
        # while a loss is on record (see _note_market_data), read once by the
        # RECOVERED line and dropped with the loss. It decides nothing.
        self._md_ticked_at: Dict[int, float] = {}
        self._md_retry_task: Optional[asyncio.Task] = None
        self._md_retry_interval: float = 60.0
        # Registered on the initial IB() here and preserved across the IB()
        # replacement in connect() via _PRESERVED_IB_EVENTS (pendingTickersEvent).
        self.ib.pendingTickersEvent += self._note_market_data

        # try binding helper methods to things we care about
        Contract.to_df = Helpers.to_df  # type: ignore

    def __enter__(self):
        return self.connect()

    def __exit__(self, *args):
        asyncio.run(self.shutdown())

    def _note_market_data(self, tickers) -> None:
        """Liveness timestamp for the 10197 retry loop. Runs on every pending-
        tickers batch — with no loss on record keep it to one attribute write.

        While a loss IS on record it also notes which instruments the batch
        is for, so that the RECOVERED line can say which streams have ticked
        since the loss (it used to count every registered stream as live
        without having looked). That record is a report's input only: when
        the outage ends is still decided by the one timestamp above."""
        now = self._md_last_tick_at = time.time()
        for ticker in tickers:                               # its word can be `live` again in the same packet: the ticks say what they are
            if (getattr(ticker, 'marketDataType', None) in (2, 3, 4) or any(tick.tickType in DELAYED_TICKS for tick in getattr(ticker, 'ticks', ()))) and self.of_a_stream(ticker):
                self._streams_not_live.add(hash(ticker.contract))           # its prices may be of then, whatever it says it is later
        if self._md_lost_at is None:
            return
        try:
            for ticker in tickers:
                try:
                    if self.of_a_stream(ticker):
                        self._md_ticked_at[hash(ticker.contract)] = now
                except Exception:
                    continue        # not identifiable (no conId): it cannot be matched to a stream either
        except Exception:
            pass                    # never let the note fail the tick path

    #: how many streams that have not ticked the RECOVERED line names
    MD_RECOVERED_NAMES_AT_MOST = 10

    def _md_streams_ticked_since_loss(self) -> str:
        """``'K of N streams have ticked since the loss'``, and when K < N the
        ones that have not, by symbol and conId (the first
        ``MD_RECOVERED_NAMES_AT_MOST``; two listings can share a symbol).

        The streams are the ones the line has always counted: the IB
        library's live tickers, or the cached contracts when those cannot be
        read. "Since the loss" is later than the loss mark, which every 10197
        moves: a tick between two 10197s of one burst is not one. Never
        raises - it is said on the way out of an outage, and the loop that
        says it must go on."""
        try:
            contracts = [getattr(ticker, 'contract', None) for ticker in self.ib.tickers()]
        except Exception:
            contracts = list(self.contracts_cache)
        lost_at = self._md_lost_at
        seen: Set[int] = set()
        total = ticked = 0
        silent: List[str] = []
        for contract in contracts:
            try:
                key: Optional[int] = hash(contract) if contract is not None else None
            except Exception:
                key = None          # an unqualified contract: never noted as ticking, see _note_market_data
            if key is not None:
                if key in seen:
                    continue        # one instrument, one stream
                seen.add(key)
            total += 1
            at = self._md_ticked_at.get(key) if key is not None else None
            if at is not None and lost_at is not None and at > lost_at:
                ticked += 1
            else:
                silent.append('%s (conId %s)' % (getattr(contract, 'symbol', '') or '?',
                                                 getattr(contract, 'conId', '?')))
        said = '%d of %d streams have ticked since the loss' % (ticked, total)
        if silent:
            named = silent[:self.MD_RECOVERED_NAMES_AT_MOST]
            said += '; not yet: ' + ', '.join(named)
            if len(silent) > len(named):
                said += ' and %d more' % (len(silent) - len(named))
        return said

    def _md_retry_action(self) -> str:
        """'idle' (no loss recorded) | 'clear' (ticks flowed after the loss —
        recovered) | 'resubscribe' (still dark). Pure read of the two
        timestamps so it is trivially testable."""
        if self._md_lost_at is None:
            return 'idle'
        if self._md_last_tick_at > self._md_lost_at:
            return 'clear'
        return 'resubscribe'

    def _resubscribe_market_data(self, only: Optional[List[Contract]] = None) -> int:
        """Re-issue reqMktData for every active streaming subscription (or for ``only`` these).

        The subscription set comes from ``ib.tickers()`` — ib_async keeps one
        Ticker per requested contract for the life of the session, so it knows
        every live subscription REGARDLESS of which wrapper created it. The
        first live 10197 trial (2026-07-27 11:18) proved why that matters:
        this method originally read ``contracts_cache``, which only
        ``subscribe_contract`` populates — the trader service's ticker
        publisher subscribes through a different path, the cache was EMPTY,
        and the loop faithfully re-requested zero subscriptions once a minute.
        Detection worked; recovery re-armed nothing.

        Every downstream pipeline resumes with no cache invalidation anywhere:
        they are fed by ``pendingTickersEvent`` and filter on the contract, not
        on a Ticker object. (ib_async 3 ends a Ticker with its last stream and
        the next request gets a NEW one; nothing here keeps the old object.)

        Only STREAMS are re-requested, and the previous request is cancelled
        first. The cancel is not optional: 10197 leaves the stream registered,
        and ib_async 3 answers a second ``reqMktData`` for a live stream with
        the existing Ticker and sends NOTHING to IB, so a re-request without it
        re-arms no feed. Under ib_async 2 the opposite hazard applied (each
        pass sent a new request and the old one could never be cancelled:
        after one competing-session episode every symbol ever scanned became a
        permanent stream against IB's ~100-line allowance). ``ib.tickers()``
        (live streams only, in ib_async 3) remains the fallback when nothing
        recorded a stream, which is the 2026-07-27 lesson above."""
        contracts = list(self._streaming_contracts.values()) if only is None else only
        if not contracts and only is None:
            try:
                contracts = [t.contract for t in self.ib.tickers() if t.contract is not None]
            except Exception:
                contracts = []
        if not contracts and only is None:
            contracts = list(self.contracts_cache.keys())
        for c in contracts:
            self._cancel_stream_quietly(c)
            # A stream that was made as DELAYED is asked for again the way it
            # was made: inside the delayed bracket (market-data type 3, the
            # request, back to 1), stated after the cancel and immediately
            # before the request. Asked for with a bare request it went out
            # live-only - type 1 is where every delayed request leaves the
            # connection - which on a venue with no live subscription is no
            # data, and which a reconnect, remembering how each stream was
            # asked for, never does (BUG-149). Every other stream - one made
            # live, one this pass has no record of - is requested as before.
            delayed = self._made_as_delayed(c)
            try:
                self._ask_for(delayed)
                try:
                    self._contracts_source.call_event_subscriber_sync(
                        lambda c=c: self.ib.reqMktData(
                            contract=c, genericTickList='',
                            snapshot=False, regulatorySnapshot=False),
                        asend_result=False)
                    self._note_stream_made(hash(c))
                finally:
                    if delayed:
                        self._live_again(at_once=True)      # the bracket's close: back to live
            except Exception as ex:
                logging.warning('the stream of %s could not be asked for again: %s',
                                getattr(c, 'symbol', c), ex)
        return len(contracts)

    def renew_streams(self) -> int:
        """Every stream cancelled and asked for again, behind whatever an order asks for (``Trader._ask_for_the_streams_anew``)."""
        with asked_for(MANY):
            return self._resubscribe_market_data()

    def what_streams_tell(self) -> Dict[int, Tuple[Optional[Tuple[Optional[float], ...]], Optional[Tuple[Optional[float], ...]]]]:
        """Of every stream that has bid and ask (an index has none): both with their sizes, and the last trade with the day's volume
        (``ib_farms.QuotesGone``). Not of one that somebody opened for a moment, or waits for a quote of."""
        def told(*values: Any) -> Optional[Tuple[Optional[float], ...]]:
            numbers = tuple(num_or_none(value) for value in values)
            return None if numbers[0] is None and numbers[1] is None else numbers
        out = {}
        for key, contract in list(self._streaming_contracts.items()):
            ticker = None if contract.secType == 'IND' or key in self._shortable_readers or self._quote_waits.get(key) else self.ib.ticker(contract)
            if ticker is not None:
                out[key] = (told(ticker.bid, ticker.ask, ticker.bidSize, ticker.askSize), told(ticker.last, ticker.volume))
        return out

    def renew_some_streams(self, keys: Iterable[int]) -> List[str]:
        """Those cancelled and asked for again, as in ``renew_streams``. Their symbols."""
        some = [self._streaming_contracts[key] for key in keys if key in self._streaming_contracts]
        with asked_for(MANY):
            self._resubscribe_market_data(some)
        held = {item.contract.conId: item.contract.symbol for item in self.ib.portfolio()}      # a stream was often asked for by its number alone
        return [contract.symbol or held.get(contract.conId) or str(contract.conId) for contract in some]

    # IB looks at the market-data type when it SERVES a request, not when the request arrives: 0.3 s later for one,
    # 0.8 s for the last of three (paper gateway, 2026-12-23). The type was put back to live in the same breath, so
    # every request for delayed data was one for live data: 354, "not subscribed", for whatever it was asked for.
    # For a quote that is asked for once the type is held; a stream keeps the bracket it always had (3, the request, 1),
    # which the owner's specification states (tests/invariants/test_ticker_publication_machine.py).
    DELAYED_HELD_S = 3.0

    def _ask_for(self, delayed: bool, once: bool = False) -> None:
        """Before a request: delayed data are accepted for it, or - while they still are, for one before it - live again.
        A live request that finds the connection as it was left sends nothing, as always; nor does the next of a batch of quotes
        (``once``) that are all asked for at the same moment: half of what a scan sent said that again. A live request takes the type from delayed
        quotes that IB has not served yet, on purpose - an order can wait for it - and those are then refused as not subscribed (354)."""
        was_held = self._delayed_no_longer_held()
        if delayed:
            if once:
                connection, now, said = getattr(self.ib.client, '_startTime', None), ib_util.getLoop().time(), self.__dict__.get('_delayed_said')
                if was_held and said is not None and said[0] == connection and now - said[1] < 0.5:
                    return
                self._delayed_said = (connection, now)
            logging.debug('reqMarketDataType(3)')
            self._live_said = None
            self.ib.reqMarketDataType(3)
        elif was_held:
            self.ib.reqMarketDataType(1)

    def _live_for_many(self) -> bool:
        """Whether IB was told less than two seconds ago that quotes are to be live, on this connection, and nothing else since: what a
        batch asks for stands behind that. A quote that is asked for alone - an order's is - says it for itself."""
        said = self.__dict__.get('_live_said')
        return said is not None and said[0] == getattr(self.ib.client, '_startTime', None) and ib_util.getLoop().time() - said[1] < 2.0

    def _asked_delayed(self) -> Deque[int]:
        """The numbers of the last requests for delayed data."""
        return self.__dict__.setdefault('_asked_for_delayed', deque(maxlen=200))

    def _delayed_no_longer_held(self) -> bool:
        held, self._delayed_held = self.__dict__.get('_delayed_held'), None
        if held is not None:
            held.cancel()
        return held is not None

    def _live_again(self, at_once: bool = False) -> None:
        """After a request for delayed data: when IB has served it, or ``at_once``."""
        if at_once:
            self.ib.reqMarketDataType(1)
            logging.debug('reqMarketDataType(1)')
            return
        connection = getattr(self.ib.client, '_startTime', None)
        client = self.ib.client
        sent = client.mark() if isinstance(client, OrdersFirst) else None
        try:
            loop: Optional[asyncio.AbstractEventLoop] = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        def live() -> None:
            self._delayed_held = None
            if loop is not None and isinstance(client, OrdersFirst) and sent is not None and getattr(client, '_startTime', None) == connection:
                ago = client.sent_ago(sent)                 # it may have stood behind hundreds of others: IB has it only from then on
                if ago is None or ago < self.DELAYED_HELD_S:
                    self._delayed_held = loop.call_later(0.25 if ago is None else self.DELAYED_HELD_S - ago + 0.01, live)
                    return
            try:
                if getattr(self.ib.client, '_startTime', None) == connection:       # another one was given its type when it was made
                    self.ib.reqMarketDataType(1)
                    logging.debug('reqMarketDataType(1)')
            except Exception as ex:                         # noqa: BLE001 - no connection: the next one sets its own type
                logging.debug('the market-data type was not put back: %s', ex)
        if loop is None:                                    # nothing to wait in
            live()
        else:
            self._delayed_held = loop.call_later(self.DELAYED_HELD_S, live)

    def _made_as_delayed(self, contract: Contract) -> bool:
        """Whether the recorded stream of ``contract`` was made as delayed.
        False for anything there is no record of, and for a contract that has
        no key (unqualified): never raises."""
        try:
            return hash(contract) in self._streaming_delayed
        except Exception:
            return False

    def _note_stream(self, stream_key: int, contract: Contract, delayed: bool, made: bool) -> None:
        """Record a STREAM request that has returned, for the 10197 recovery
        pass: the contract always (as before), and - when the request really
        went out (``made``) - whether the stream was made as delayed. ib_async
        answers a request for an instrument that already has a stream with
        that stream and sends nothing: the stream at IB is still the one that
        was made first, the way it was made."""
        self._streaming_contracts[stream_key] = contract
        if made:
            self._note_stream_made(stream_key)
            if delayed:
                self._streaming_delayed.add(stream_key)
            else:
                self._streaming_delayed.discard(stream_key)

    def _note_stream_made(self, stream_key: int) -> None:
        """When a stream request went out, by the event loop's clock, which is
        also what a quote's wait is timed by. Off the loop nothing is known."""
        self._streams_not_live.discard(stream_key)
        made_at = self.__dict__.setdefault('_stream_made_at', {})
        try:
            made_at[stream_key] = asyncio.get_running_loop().time()
        except RuntimeError:
            made_at.pop(stream_key, None)

    def _cancel_stream_quietly(self, contract: Contract) -> None:
        """Cancel the contract's current streaming request, if it has one.
        (ib.cancelMktData logs an ERROR when there is none; ask first.)

        A failure here is a WARNING, never a debug line: when the cancel does
        not happen the re-request that follows is deduplicated onto the dark
        stream and the recovery loop re-arms nothing, minute after minute."""
        try:
            if self._has_market_data_stream(contract):
                self.__dict__.setdefault('_stream_was_here', set()).add(hash(contract))
                self.ib.cancelMktData(contract)
        except Exception as ex:
            logging.warning('could not cancel the previous stream for %s: %s',
                            getattr(contract, 'symbol', contract), ex)

    def end_stream(self, contract: Contract) -> bool:
        """End the instrument's stream, which nobody needs any more, and take
        it off the list the 10197 recovery asks IB for again.

        False, with nothing done, while somebody inside this process reads it:
        a quote request waiting for its next tick, or a short-lived reader that
        ends the stream itself. Ask again later."""
        key = hash(contract)
        if self._quote_waits.get(key) or key in self._shortable_readers:
            return False
        self._streaming_contracts.pop(key, None)
        self._streaming_delayed.discard(key)
        self._cancel_stream_quietly(contract)
        return True

    def _stream_has_settled(self, contract: Contract) -> bool:
        """Has the instrument's stream run for longer than a quote is waited for?

        Then what it does not show is not on its way: a quiet name has no last
        trade all night, and every quote of it waited out the four seconds for
        one, although a request beside a live stream sends nothing (4.1 s each
        time, 2026-12-22, and `mmr orders` as much). False
        for a stream whose start is not known: it is waited for as before."""
        try:
            made_at = self.__dict__.get('_stream_made_at', {}).get(hash(contract))
            return made_at is not None and asyncio.get_running_loop().time() - made_at >= PARTIAL_WAIT + EXTRAS_GRACE
        except (TypeError, ValueError, RuntimeError):
            return False                    # an unqualified contract has no hash

    def _had_a_stream(self, contract: Contract) -> bool:
        """Has this process ended a stream of the instrument?"""
        try:
            return hash(contract) in self.__dict__.get('_stream_was_here', ())
        except (TypeError, ValueError):
            return False                    # an unqualified contract has no hash

    def _live_ticker(self, contract: Contract):
        """``(ticker, has_stream)``: the instrument's live Ticker, and whether
        a streaming reqMktData feeds it. ``(None, False)`` when there is none
        — or when it cannot be asked: an unqualified contract (no conId) is
        not hashable, and a lookup must never be what fails a quote request
        that would have qualified it."""
        try:
            ticker = self.ib.ticker(contract)
            return ticker, ticker is not None and self._has_market_data_stream(contract)
        except Exception as ex:
            logging.debug('no live ticker lookup for %s: %s', getattr(contract, 'symbol', contract), ex)
            return None, False

    def stream_of(self, contract: Contract) -> Optional[Ticker]:
        """The Ticker of the instrument's stream, if that has told of nothing but live prices; None when it has none. Nothing is asked of IB."""
        ticker, streams = self._live_ticker(contract)
        return ticker if streams and hash(contract) not in self._streams_not_live else None

    def _has_market_data_stream(self, contract: Contract) -> bool:
        """True when a streaming reqMktData for the instrument is live on
        this connection (a snapshot, tick-by-tick or depth stream is not one)."""
        return any(isinstance(stream, MarketDataStream)
                   for stream in self.ib.streams(contract).values())

    async def _market_data_retry_loop(self):
        while not self._shutdown:
            await asyncio.sleep(self._md_retry_interval)
            action = self._md_retry_action()
            if action == 'clear':
                # "RECOVERED" is what ended the outage (a tick of anything
                # after the loss), not a statement about every stream: the
                # line says how many have ticked since and names the rest.
                # The words 'market data RECOVERED' are what monitors match.
                logging.warning(
                    'market data RECOVERED after competing-session loss (10197) - %s',
                    self._md_streams_ticked_since_loss())
                self._md_lost_at = None
                self._md_ticked_at.clear()
            elif action == 'resubscribe':
                n = self._resubscribe_market_data()
                logging.warning(
                    'market data still dark after 10197 (competing live session — '
                    'TWS/mobile/web logged in with this username?) — re-requested '
                    '%d subscriptions; will retry every %.0fs until ticks flow',
                    n, self._md_retry_interval)

    def _ensure_md_retry_task(self) -> None:
        """Started lazily from the error handler (which always runs inside the
        IB event loop) so no caller has to remember to wire it."""
        if self._md_retry_task is None or self._md_retry_task.done():
            try:
                self._md_retry_task = asyncio.ensure_future(self._market_data_retry_loop())
            except RuntimeError:
                # No running loop (sync/test context) — the next handled error
                # inside the loop will start it.
                pass

    async def __handle_error(self, reqId, errorCode, errorString, contract):
        # Severity comes from ONE table (ib_informational.ib_log_level); this
        # handler is the single place an IB errorEvent message is logged by
        # MMR (ib_async's own raw line is muted via quiet_handled_errors).
        level = ib_informational.ib_log_level(errorCode, errorString)
        if errorCode == ib_informational.DELAYED_DATA_COMES and reqId in self._asked_delayed():
            level = _INFO                   # what was asked for, and no failure: a scan of Tokyo was fifty lines of ERROR

        if errorCode in ib_informational.FARM_OK_CODES:
            # "farm connection is OK" chatter: logged at DEBUG, never forwarded
            # to error_subject (it is not an error to any caller). It IS the
            # only message that ends a farm's broken spell, so whoever tracks
            # farm state hears it through farm_ok_listeners - found live
            # 2026-12-09: without it a farm once reported broken stayed
            # "broken" for the life of the connection.
            logging.log(level, 'ibrx farm status: reqId: %s errorCode: %s errorString: %s',
                        reqId, errorCode, errorString)
            for listener in list(getattr(self, 'farm_ok_listeners', ())):
                try:
                    listener(errorCode, errorString)
                except Exception as ex:
                    logging.warning('farm status listener failed on %s: %s', errorCode, ex)
            return

        if errorCode == 10197:
            # Competing live session took the market-data entitlement. Mark the
            # loss and make sure the recovery loop is running; it re-requests
            # every subscription until ticks flow again.
            #
            # IB sends one 10197 PER SUBSCRIPTION (2026-11-06: ~30 ERROR lines
            # in 30 ms, and again on every resubscribe pass). The first of an
            # outage stays ERROR (that is the alert); the per-contract repeats
            # while the outage is ongoing drop to WARNING. "Ongoing" = a loss is
            # recorded and no tick has flowed since; the retry loop's
            # RECOVERED line closes the outage.
            ongoing = (self._md_lost_at is not None
                       and self._md_last_tick_at <= self._md_lost_at)
            if ongoing and level > _WARNING:
                level = _WARNING
            self._md_lost_at = time.time()
            self._ensure_md_retry_task()

        if errorCode in ib_informational.FARM_STATUS_CODES:
            # G2: transient farm-status codes (farm disconnected / connecting)
            # during the nightly gateway restart are status, not errors — at
            # ERROR they false-match every `grep -i error` health scan. They
            # still flow to error_subject below, which is what drives the
            # upstream-connectivity tracking.
            logging.log(level, 'ibrx farm status: reqId: %s errorCode: %s errorString: %s',
                        reqId, errorCode, errorString)
        else:
            logging.log(level, 'ibrx reqId: %s errorCode: %s errorString: %s contract: %s',
                        reqId, errorCode, errorString, contract)
        self.error_subject.on_next(IBAIORxError(reqId, errorCode, errorString, contract))

    @backoff.on_exception(backoff.expo, Exception, max_tries=5, max_time=60)
    def connect(self) -> 'IBAIORx':
        def __handle_socket_closed(msg):
            # Says what was seen and names no cause: a socket closes during a
            # connect because the gateway is restarting, because the handshake
            # was never answered (ib_async closes it after its own timeout),
            # or because IB refused the client id - and only IB can say the
            # last (326, logged in IB's words by __handle_error). It used to
            # say "clientId already in use" for all of them. It does not
            # raise: eventkit swallowed the exception and logged a traceback,
            # and the connect fails - and is retried - on ib_async's own
            # exception either way.
            logging.error('the IB socket closed during connect, msg: {!r}, ib_client_id: {}'.format(
                msg, self.ib_client_id))

        if self.ib.isConnected():
            return self

        # Force-disconnect any stale IB connection before retrying.
        # This releases the client ID in the Gateway so the new
        # connection can claim it.
        try:
            self.ib.disconnect()
        except Exception:
            pass

        # Preserve externally-registered event handlers across the IB()
        # replacement below. Callers (trader_runtime) subscribe to
        # ``connectedEvent`` / ``disconnectedEvent`` / ``updatePortfolioEvent``
        # etc. **before** calling connect(). If we drop them on the floor by
        # creating a fresh IB(), the whole portfolio subscription chain
        # silently dies (symptom: ``ib.portfolio()`` returns 49 items but
        # MMR's Portfolio cache stays at 0 because updatePortfolio events
        # fire on the new instance with no listeners).
        self.pnl_cache.clear()
        self._shortable_readers.clear()
        self._no_live_prices.clear()
        preserved = _snapshot_event_handlers(self.ib)

        # Create a fresh IB instance to avoid stale socket state
        self.ib = new_ib()
        ib_informational.install(self.ib)
        ib_informational.quiet_handled_errors(self.ib)
        _restore_event_handlers(self.ib, preserved)

        self._shutdown = False

        if self.__handle_error not in self.ib.errorEvent:
            self.ib.errorEvent += self.__handle_error

        net_client = cast(Client, self.ib.client)
        net_client.conn.disconnected += __handle_socket_closed

        logging.debug('ibreactive.connect ib_server_address: {}, ib_server_port: {}, ib_client_id: {} ib_account: {}'.format(
            self.ib_server_address, self.ib_server_port, self.ib_client_id, self.ib_account
        ))

        # A start-up request ib_async's connect gives up on is withdrawn, so
        # that setup's own request of that kind keeps its reply (ib_compat).
        with withdrawing_unanswered_startup_requests(self.ib):
            self.ib.connect(
                host=self.ib_server_address,
                port=self.ib_server_port,
                clientId=self.ib_client_id,
                timeout=10,
                readonly=self.read_only,
                account=self.ib_account,
            )

        net_client.conn.disconnected -= __handle_socket_closed

        # NOTE: ib_async's ``connectAsync`` (which the sync ``connect``
        # calls through) already fires ``reqPositionsAsync`` and
        # ``reqAccountUpdatesAsync`` with a 4s timeout each. An earlier
        # attempt to "force" a second explicit ``reqAccountUpdates(account)``
        # here deadlocked because that method is synchronous-blocking
        # (``_run(reqAccountUpdatesAsync(...))`` re-enters the loop). Do
        # NOT add an explicit call here — if positions are empty after
        # connect, the initial request timed out on a busy Gateway; fix
        # is to restart trader_service so the next connect retries
        # cleanly. ``session_summary`` emits a loud warning when the feed
        # is in the "accountSummary populated / portfolio empty" state.

        # todo: check to see if we need to pass through 'ib_account' here.
        self.history_worker = IBHistoryWorker(
            self.ib_server_address,
            self.ib_server_port,
            self.ib_client_id + 1,
        )

        return self

    async def connect_async(self) -> 'IBAIORx':
        """Async connect for use within a running event loop (e.g., reconnection).

        Unlike the sync connect(), this uses ib.connectAsync() so it can be
        awaited from an already-running asyncio loop without triggering
        RuntimeError: This event loop is already running.
        """
        if self.ib.isConnected():
            return self

        # Force-disconnect stale connection and create fresh IB instance.
        # Preserve externally-registered event handlers — see long note in
        # sync connect() above. Dropping them here gave the "ib.portfolio()
        # has items but MMR cache is empty" bug.
        try:
            self.ib.disconnect()
        except Exception:
            pass
        self.pnl_cache.clear()
        self._shortable_readers.clear()
        self._no_live_prices.clear()
        preserved = _snapshot_event_handlers(self.ib)
        self.ib = new_ib()
        ib_informational.install(self.ib)
        ib_informational.quiet_handled_errors(self.ib)
        _restore_event_handlers(self.ib, preserved)

        self._shutdown = False

        if self.__handle_error not in self.ib.errorEvent:
            self.ib.errorEvent += self.__handle_error

        logging.debug(
            'ibreactive.connect_async ib_server_address: %s, ib_server_port: %s, '
            'ib_client_id: %s, ib_account: %s',
            self.ib_server_address, self.ib_server_port,
            self.ib_client_id, self.ib_account,
        )

        # As in the sync connect(): a start-up request ib_async gives up on is
        # withdrawn, so that setup's own request keeps its reply.
        with withdrawing_unanswered_startup_requests(self.ib):
            await self.ib.connectAsync(
                host=self.ib_server_address,
                port=self.ib_server_port,
                clientId=self.ib_client_id,
                timeout=10,
                readonly=self.read_only,
                account=self.ib_account,
            )

        # See long note in sync connect() — do NOT add an explicit
        # reqAccountUpdates here. It's synchronous-blocking and deadlocks
        # post-connect. connectAsync already fires reqPositionsAsync +
        # reqAccountUpdatesAsync with a timeout.

        if not self.history_worker:
            self.history_worker = IBHistoryWorker(
                self.ib_server_address,
                self.ib_server_port,
                self.ib_client_id + 1,
            )

        return self

    async def shutdown(self):
        if self._shutdown:
            logging.debug('ibaiorx is already shutdown')
            return

        logging.debug('ibaiorx.shutdown(), disconnecting clients and disposing reactivex subscriptions')

        if self.history_worker:
            self.history_worker.shutdown()

        self.market_data_subject.dispose()
        self.historical_data_subject.dispose()
        self.bars_data_subject.dispose()
        self.positions_subject.dispose()
        self.portfolio_subject.dispose()
        self.trades_subject.dispose()
        self._contracts_source.dispose()
        self.error_subject.dispose()

        for reqId, disposable in self.error_disposables.items():
            disposable.dispose()

        self.ib.disconnect()
        self._shutdown = True

    def is_connected(self):
        return self.ib.isConnected()

    def _filter_contract(self, contract: Contract, data) -> bool:
        if data.contract:
            return data.contract.conId == contract.conId
        else:
            logging.debug('_filter_contract failed, as there is no contract object')
            return False

    # one shot, rather than hot observable like the other subscribe_ functions
    # hence, we return disposable, and we hook it up before calling the placeOrder sync method
    async def subscribe_place_order(
        self,
        contract: Contract,
        order: Order,
    ) -> Observable[Trade]:
        # This API returns a submission receipt. Lifecycle updates are consumed
        # once by OrderLifecycleTracker, rather than leaving a symbol-filtered
        # hot subscription behind for every order ever placed.
        #
        # The hand-over goes through place_order_checked, which turns ONE of
        # its failures into OrderNotSent: the library refused the send on a
        # socket that reports not connected, and recorded no Trade - nothing
        # left this process for this order. That, like every other failure of
        # the hand-over, is left to propagate; the placement chokepoint tells
        # it apart by its type. One IB object is read for the call and for
        # the check (a reconnect replaces self.ib).
        ib = self.ib
        trade_result = self.trades_subject.call_event_subscriber_sync(
            lambda: place_order_checked(ib, contract, order, ib.placeOrder))

        if trade_result:
            return rx.of(cast(Trade, trade_result))
        else:
            logging.error('subscribe_place_order, trade_result was None')
            return rx.throw(Exception('subscribe_place_order, trade_result was None'))

    def subscribe_contract_direct(
        self,
        contract: Contract,
        tick_list: List[TickList] = [],
        one_time_snapshot: bool = False,
        delayed: bool = False,
    ) -> Observable[IBAIORxError]:
        generic_tick_list = ''.join(str(int(x)) for x in tick_list)

        self._ask_for(delayed, one_time_snapshot)              # 1 = live, 2 = frozen, 3 = delayed, 4 = delayed frozen

        # reqMktData immediately returns with an empty ticker
        # and starts the subscription

        reqId = self.ib.client._reqIdSeq
        # The key is taken BEFORE the request, where it always was: an
        # unqualified contract (no conId) has no hash and is refused here,
        # with nothing requested. The record is written once the request has
        # RETURNED: one the library refuses (ConnectionError 'Not connected'
        # on a closed socket) made no stream, and the 10197 recovery pass asks
        # IB for everything on this list - written first, a refused request
        # stayed on it for good (BUG-103).
        stream_key = None if one_time_snapshot else hash(contract)
        self._contracts_source.call_event_subscriber_sync(
            lambda: self.ib.reqMktData(
                contract=contract,
                genericTickList=generic_tick_list,
                snapshot=one_time_snapshot,
                regulatorySnapshot=False,
            ),
            asend_result=False
        )
        reqId = self._sent_req_id(reqId)
        if stream_key is not None:
            self._note_stream(stream_key, contract, delayed, made=reqId >= 0)
            self._shortable_readers.pop(stream_key, None)

        if delayed:
            self._asked_delayed().append(reqId)
            self._live_again(at_once=not one_time_snapshot)

        def filter_reqid(error: IBAIORxError):
            return error.reqId == reqId

        err = self.error_subject.pipe(
            ops.filter(filter_reqid)
        )

        return err

    def of_a_stream(self, ticker: Any) -> bool:
        """Whether this is the instrument's stream, and not one quote that was asked for once: such a one has a Ticker of its own, which IB fills
        for eleven seconds, with delayed prices too, and only who asked for it may take those for its price."""
        try:
            return self.ib.ticker(ticker.contract) is ticker         # asked for every tick: `_live_ticker` goes through all subscriptions
        except Exception:                                            # no contract, or one without a conId: ib_async has no stream for it
            return False

    def _sent_req_id(self, peeked: int) -> int:
        """The request id a market-data call just used, or -2 when it sent
        nothing.

        The id is read off the client's counter BEFORE the call. ib_async 3
        answers a request for an instrument that already has a live stream
        with that stream's Ticker and sends nothing, so the counter does not
        move and ``peeked`` belongs to whichever unrelated request comes next:
        filtering errors on it would hand this caller somebody else's error.
        -2 matches no IB message (-1 is IB's own "no request" id).
        """
        return peeked if self.ib.client._reqIdSeq > peeked else -2

    def __subscribe_contract(
        self,
        contract: Contract,
        tick_list: List[TickList] = [],
        one_time_snapshot: bool = False,
        delayed: bool = False,
        release_into: Optional[List[Callable[[], None]]] = None,
    ) -> Observable[Ticker]:
        """The relay a caller listens to for ``contract``'s ticks, and - for a
        caller that hands in ``release_into`` - the callable that ends what
        this call subscribed on the shared streams (appended to that list).

        Two subscriptions are made here on streams every request shares: the
        relay's, on the tick stream, and - when a request really went out -
        an error filter's, on the error stream, kept in ``error_disposables``
        under the request's id. Neither is reachable from anywhere else: the
        relay is local to this call and the filter is keyed by this request.
        A caller whose request ENDS (a quote) releases both; one that keeps
        the relay for the life of the connection (``subscribe_contract``)
        hands in nothing and nothing is ever released, as before.

        The release is handed back through a list and not as a second return
        value because the return value is the relay, and tests replace this
        function with one that returns a relay alone.
        """
        generic_tick_list = ''.join(str(int(x)) for x in tick_list)

        self._ask_for(delayed, one_time_snapshot)              # 1 = live, 2 = frozen, 3 = delayed, 4 = delayed frozen

        # reqMktData immediately returns with an empty ticker
        # and starts the subscription
        reqId = self.ib.client._reqIdSeq
        # Key before the request, record after it has returned: see
        # subscribe_contract_direct. A one-time snapshot is no stream and has
        # no key (its contract may be unqualified, which has no hash).
        stream_key = None if one_time_snapshot else hash(contract)
        result = self._contracts_source.call_event_subscriber_sync(
            lambda: self.ib.reqMktData(
                contract=contract,
                genericTickList=generic_tick_list,
                snapshot=one_time_snapshot,
                regulatorySnapshot=False,
            ),
            asend_result=False
        )
        reqId = self._sent_req_id(reqId)
        if stream_key is not None:
            self._note_stream(stream_key, contract, delayed, made=reqId >= 0)
            if release_into is None:
                self._shortable_readers.pop(stream_key, None)

        if delayed:
            self._asked_delayed().append(reqId)
            self._live_again(at_once=not one_time_snapshot)

        # A quote that is asked for once has a Ticker of its own, and so has another one for the same instrument at that moment: of
        # live prices and of delayed ones. The stream of the instrument answers both.
        own = result if one_time_snapshot and reqId >= 0 and isinstance(result, Ticker) else None
        if isinstance(release_into, _OfOneRequest):
            release_into.ticker = own

        def filter_contract(ticker):
            return self._filter_contract(contract, ticker) and (ticker is own or self.of_a_stream(ticker))

        contract_filter: Observable[Ticker] = self.contracts_subject.pipe(
            ops.filter(filter_contract)
        )

        xs: Subject = Subject()
        relay_subscription = contract_filter.subscribe(xs)

        # error handling, which will listen to the error source, and pipe
        # any errors through to the subscriber
        def handle_error(error: IBAIORxError):
            if delayed and error.errorCode == ib_informational.DELAYED_DATA_COMES:
                # Delayed data were asked for, and this says that they come: the price is behind it.
                if isinstance(release_into, _OfOneRequest):
                    release_into.delayed_comes = True
                return
            logging.error('__subscribe_snapshot() had error: {}'.format(error))
            xs.on_error(Exception(error))

        def handle_exception(exception: Exception):
            logging.error('__subscribe_snapshot() threw {}'.format(exception))
            xs.on_error(exception)

        error_observer = AutoDetachObserver(on_next=handle_error, on_error=handle_exception)

        def filter_reqid(error: IBAIORxError):
            return error.reqId == reqId

        err = self.error_subject.pipe(
            ops.filter(filter_reqid)
        )

        error_subscription: Optional[DisposableBase] = None
        if reqId >= 0:
            error_subscription = err.subscribe(error_observer)
            self.error_disposables[reqId] = error_subscription

        if release_into is not None:
            released = False

            def release() -> None:
                # Ends the two subscriptions made above and forgets the kept
                # one. It writes nothing to IB: whether a market-data request
                # is cancelled is the caller's decision and is made elsewhere.
                # Each step is guarded so that one failing does not skip the
                # others; a second call does nothing.
                nonlocal released
                if released:
                    return
                released = True
                try:
                    relay_subscription.dispose()
                except Exception as ex:
                    logging.debug('quote relay release failed: %s', ex)
                if error_subscription is not None:
                    try:
                        error_subscription.dispose()
                    except Exception as ex:
                        logging.debug('quote error-filter release failed: %s', ex)
                    self.error_disposables.pop(reqId, None)

            release_into.append(release)
        return xs

    def subscribe_contract(
        self,
        contract: Contract,
        tick_list: List[TickList] = [],
        one_time_snapshot: bool = False,
        delayed: bool = False,
    ) -> Observable[Ticker]:
        if contract not in self.contracts_cache:
            self.contracts_cache[contract] = self.__subscribe_contract(contract, tick_list, one_time_snapshot, delayed)
        return self.contracts_cache[contract]

    def unsubscribe_contract(self, contract: Contract):
        raise ValueError('not implemented')

    async def subscribe_positions(self) -> Observable[List[Position]]:
        await self.positions_subject.call_event_subscriber(
            single_flight(self.ib, 'positions', self.ib.reqPositionsAsync, 30.0))

        def get_positions() -> Iterator[List[Position]]:
            yield self.ib.positions(account=self.ib_account)

        # deferred observable, primed with the latest portfolio items
        deferred = rx.defer(lambda _: rx.from_iterable(get_positions()))
        return deferred.pipe(
            ops.concat(self.positions_subject)
        )

    async def subscribe_portfolio(self) -> Observable[PortfolioItem]:
        # def reqAccountUpdates(self, account: str = '') is called at startup
        # so we don't need to call any particular self.ib.req* method
        def get_portfolio_items() -> Iterator[PortfolioItem]:
            portfolio_items = self.ib.portfolio(account=self.ib_account)
            for item in portfolio_items:
                yield item

        # deferred observable, primed with the latest portfolio items
        deferred = rx.defer(lambda _: rx.from_iterable(get_portfolio_items()))
        return deferred.pipe(
            ops.concat(self.portfolio_subject)
        )

    async def subscribe_single_pnl(self, contract: Contract) -> Observable[PnLSingle]:
        logging.debug('subscribe_single_pnl({})'.format(contract))

        # if not already subscribed
        if contract.conId not in self.pnl_cache:
            self.pnl_subject.call_event_subscriber_sync(
                lambda: self.ib.reqPnLSingle(
                    account=self.ib_account,
                    modelCode='',
                    conId=contract.conId
                ),
                asend_result=True
            )

            self.pnl_cache[contract.conId] = True

        filter: Observable[PnLSingle] = self.pnl_subject.pipe(
            ops.filter(lambda pnl: pnl.conId == contract.conId)  # type: ignore
        )
        return filter

    async def subscribe_contract_history(
        self,
        contract: Contract,
        start_date: dt.datetime,
        what_to_show: WhatToShow,
        refresh_interval: int = 60,
    ) -> Observable[pd.DataFrame]:
        async def __update(
            subject: Subject,
            contract: Contract,
            start_date: dt.datetime,
            end_date: dt.datetime
        ):
            if subject.is_disposed:
                return

            data = await self.get_contract_history(
                contract=contract,
                start_date=start_date,
                end_date=end_date,
                what_to_show=what_to_show,
            )

            subject.on_next(data)

            start_date = end_date
            end_date = end_date + dt.timedelta(minutes=1)
            loop = asyncio.get_running_loop()
            loop.call_later(
                refresh_interval,
                asyncio.create_task,
                __update(subject, contract, start_date, end_date)
            )

        subject = Subject[pd.DataFrame]()

        end_date = dt.datetime.now(dt.timezone.utc).astimezone(start_date.tzinfo)

        loop = asyncio.get_running_loop()
        loop.call_later(1, asyncio.create_task, __update(subject, contract, start_date, end_date))
        return subject

    async def cancel_single_pnl(self, contract: Contract):
        logging.debug('cancel_single_pnl({})'.format(contract))
        if contract.conId in self.pnl_cache:
            self.ib.cancelPnLSingle(account=self.ib_account, modelCode='', conId=contract.conId)
            del self.pnl_cache[contract.conId]

    async def get_open_orders(self) -> List[Order]:
        return await single_flight(self.ib, 'openOrders', self.ib.reqAllOpenOrdersAsync, 15.0)

    async def get_completed_orders(self) -> List[Trade]:
        return await self.ib.reqCompletedOrdersAsync(apiOnly=True)

    #: Seconds ``get_executions`` waits for IB's list of executions: the limit
    #: the start-up replay gives the same request
    #: (``execution_replay.replay_execution_history``). Not the 15 s of
    #: ``get_open_orders``: the reconciliation makes the two reads one after
    #: the other and the command line gives the whole call 30 s, so with both
    #: unanswered 15 + 15 s would still end in a client timeout and no report.
    EXECUTIONS_TIMEOUT_S = 5.0

    async def get_executions(self) -> List[Fill]:
        """IB's executions, or a ``TimeoutError`` that says what was not
        answered once ``EXECUTIONS_TIMEOUT_S`` have passed.

        This was a bare wait on ib_async's request. Its one caller is the
        report-only reconciliation (``Trader.reconcile_with_broker``: ``mmr
        reconcile`` and the one-shot eight seconds after every start); with a
        gateway that never answered, the one-shot never ended or logged, and
        every ``mmr reconcile`` waited until the command line gave up, each
        leaving its handler - and the RPC request slot the handler holds -
        behind until the socket next closed (BUG-438).

        Nothing has to be withdrawn from ib_async, unlike the fixed-key
        requests of ``single_flight``: this request goes out under a number
        of its own, so a late answer to it can only be taken for itself.
        """
        timeout = self.EXECUTIONS_TIMEOUT_S
        try:
            return await asyncio.wait_for(self.ib.reqExecutionsAsync(), timeout)
        except asyncio.TimeoutError:
            # asyncio's own has no text: a log line or a report built from it
            # would say nothing after the colon.
            raise asyncio.TimeoutError(
                f'IB did not answer the request for executions within {timeout:g}s') from None

    async def __get_single_mrkt_data(
        self,
        contract: Contract,
        tick_list: List[TickList] = [],
        snapshot: bool = False,
        delayed: bool = False,
        wait_timeout: float = HARD_WAIT,
        quote_only: bool = False,
        one_of_many: bool = False,
        in_place_of_one: bool = False,
    ) -> Ticker:
        """``in_place_of_one``: a stream that is asked for where a snapshot would be answered with old prices. What it says first can be those."""
        # A spot FX snapshot, and one of spot metal, can have a two-sided market
        # and previous close but no last trade or volume. Waiting for those costs 4 + 2 seconds
        # on every such read. Keep the ordinary waits for other instruments
        # and for requests with extra ticks.
        cash = (snapshot or in_place_of_one) and not tick_list and getattr(contract, 'secType', '') in ('CASH', 'CMDTY')
        # Nobody bids for an index, and it has no volume.
        index = not tick_list and getattr(contract, 'secType', '') == 'IND'
        import math
        def _populated(x):
            if x is None:
                return False
            try:
                return not math.isnan(float(x))
            except (TypeError, ValueError):
                return True

        def _complete(ticker):
            if index:
                return _populated(ticker.last)
            if not (_populated(ticker.bid) and _populated(ticker.ask)):
                return False
            if cash:
                try:
                    return 0 < float(ticker.bid) <= float(ticker.ask) < math.inf
                except (TypeError, ValueError, OverflowError):
                    return False
            return _populated(ticker.last)

        # The instrument's live streaming Ticker, if it has one. ib_async 3
        # answers ANY further reqMktData for such an instrument — a snapshot
        # included — with this object and sends nothing to IB, so it is the
        # only source there is; and a cancel issued on this path would end the
        # live stream itself (see the timeout branch below).
        existing, had_stream = self._live_ticker(contract)
        a_quotes_own = in_place_of_one and self._is_a_quotes_own(contract)
        if not tick_list and existing is not None and _complete(existing) and not a_quotes_own:
            return existing

        # Explicitly force live market data mode (type 1) before every
        # snapshot request. We've observed sessions get stuck in a state
        # where reqMktData silently delivers no ticks — a stale
        # market-data-type setting from a prior delayed/frozen request
        # on the same connection appears to be the cause. Calling
        # reqMarketDataType(1) every time is idempotent. It is not cheap for a
        # whole batch: it was half of what a scan sent (``_live_for_many``).
        if not delayed:
            try:
                if self._delayed_no_longer_held() or not (one_of_many and self._live_for_many()):
                    self._live_said = (getattr(self.ib.client, '_startTime', None), ib_util.getLoop().time())
                    self.ib.reqMarketDataType(1)
            except Exception:
                pass

        # Two-phase completion semantics:
        #   - ``_first_event`` fires on the FIRST ticker update from IB
        #     (proves data is flowing — used as the hard timeout signal).
        #   - ``_complete_event`` fires when the ticker has bid, ask AND
        #     last populated (a two-sided market for spot FX).
        #
        # Why not return on the first event? IB fires ``pendingTickersEvent``
        # multiple times as ticks arrive from different servers — the
        # price-server tick (last/OHLC) usually arrives ~100ms before the
        # quote-server tick (bid/ask). The first event often has only
        # ``last`` set; bid/ask are NaN. Returning immediately gives the
        # caller a half-populated ticker.
        #
        # Strategy: wait up to ``PARTIAL_WAIT`` for full data. If timing
        # out partial, accept whatever we have (some symbols never get
        # bid/ask because the venue isn't quoting one — e.g. PLTR
        # off-hours where IB returns bid/ask=-1 sentinel).
        import math
        # PARTIAL_WAIT and EXTRAS_GRACE are module constants (top of file).

        _first_event: asyncio.Event = asyncio.Event()
        _complete_event: asyncio.Event = asyncio.Event()
        _extras_event: asyncio.Event = asyncio.Event()
        _true_event: asyncio.Event = asyncio.Event()
        populated_ticker: Optional[Ticker] = None
        thrown_exception: Optional[Exception] = None
        first_pair: Optional[tuple] = None

        def on_next(ticker: Ticker):
            nonlocal populated_ticker, first_pair
            populated_ticker = ticker
            _first_event.set()
            if in_place_of_one and _populated(ticker.bid) and _populated(ticker.ask):
                first_pair = first_pair or (ticker.bid, ticker.ask)
                # The day's volume comes with the true prices and never with the old ones.
                if (ticker.bid, ticker.ask) != first_pair or not cash and _populated(ticker.volume):
                    _true_event.set()
            if _complete(ticker):
                _complete_event.set()
            if _populated(ticker.close) and (cash or index or _populated(ticker.volume)):
                _extras_event.set()

        def on_error(ex: Exception):
            nonlocal thrown_exception
            thrown_exception = ex
            _first_event.set()
            _complete_event.set()
            _extras_event.set()
            _true_event.set()

        def on_completed():
            logging.debug('get_snapshot() aclose')

        # What this request subscribes is ended when the request ends, however
        # it ends: answered, answered in part, refused by IB, given up on, or
        # cancelled as a task. The caller's own subscription to the relay was
        # always disposed on the two ways out that return or time out; the
        # relay's subscription to the shared tick stream and the request's
        # error filter were not, on any of them, so every quote that had to
        # be asked for left one listener on every later tick and one on every
        # later IB message for the life of the connection (BUG-106). Nothing
        # is written to IB here: which market-data request is cancelled, and
        # when, is decided below and in the callers exactly as before.
        releases = _OfOneRequest()
        subscription: Optional[DisposableBase] = None
        try:
            waited_on: Optional[int] = hash(contract)
        except (TypeError, ValueError):
            waited_on = None                # an unqualified contract has no stream to share
        waits: Dict[int, int] = self.__dict__.setdefault('_quote_waits', {})
        if waited_on is not None:
            waits[waited_on] = waits.get(waited_on, 0) + 1
        try:
            # Subscribe to the raw stream — no ``take(1)``. Ticker fires
            # multiple events as price/quote/volume ticks arrive; we want
            # to see all of them until we have a complete picture or
            # PARTIAL_WAIT expires.
            observable: Observable[Ticker] = self.__subscribe_contract(
                contract=contract,
                tick_list=tick_list,
                one_time_snapshot=snapshot,
                delayed=delayed,
                release_into=releases,
            )
            xs: Observable[Ticker] = observable

            observer = AutoDetachObserver[Ticker](on_next=on_next, on_error=on_error, on_completed=on_completed)
            subscription = xs.subscribe(observer)

            # IB says when a quote has all that there is for it (tickSnapshotEnd):
            # at once when that is everything, after eleven seconds when something
            # may still come. A quote that has its bid, ask and last (-1 is IB's word
            # that there is none, and no price) then does not
            # wait for a close and a volume that never come, as an ounce of gold
            # did for two seconds (paper, 2026-12-24). It spares that wait and no
            # other: one without its prices goes on, for an order can be sized on
            # what a stream brings meanwhile. And where the instrument has a stream
            # by 0.1 s after the end - the 0.1 s that every quote takes at its end,
            # listened to here - nothing is cut short: the stream's price, and its
            # word of a halt, are the later ones. A connection that ends says
            # nothing of a quote.
            own, client = releases.ticker, self.ib.client
            settled = False

            def ended(*_: Any) -> None:
                if client.isConnected():                     # the socket: the connection ends every quote too, and still calls itself ready then
                    asyncio.get_running_loop().call_later(0.1, that_is_all)

            def that_is_all() -> None:
                nonlocal settled
                if (_complete_event.is_set() and not _extras_event.is_set() and self._live_ticker(contract)[0] is None
                        and all(0 < num(price, 0.0) < math.inf for price in (own.bid, own.ask, own.last))):
                    settled = True
                    _extras_event.set()
            if own is not None:
                own.updateEvent.done_event += ended
                releases.append(lambda: own.updateEvent.done_event.disconnect(ended))

            # A live stream that is only partly filled (after hours: a last and no
            # quote) may not tick again inside the wait. Its current state is
            # still IB's answer; without this seed the request above — which sent
            # nothing — would time out beside a ticker that has data.
            if had_stream and not a_quotes_own:
                _true_event.set()                            # one that has run for others: its prices are those of the market
            if had_stream and existing is not None and any(
                    _populated(x) for x in (existing.last, existing.bid, existing.ask, existing.close)):
                on_next(existing)
                if self._stream_has_settled(contract):
                    _complete_event.set()
                    _extras_event.set()

            # Two-phase wait:
            #   Phase 1 — wait up to PARTIAL_WAIT for bid+ask+last all populated
            #             (the realistic "snapshot is usable" state).
            #   Phase 2 — if PARTIAL_WAIT expires, fall back to "any data at all"
            #             up to the hard ``wait_timeout``. Some symbols never
            #             quote bid/ask in this venue (IB returns -1 or NaN);
            #             returning partial data is better than timing out.
            #   Phase 3 — if even the first event never arrives, raise so the
            #             caller sees a clear error instead of a silent hang.
            try:
                await asyncio.wait_for(_complete_event.wait(), timeout=PARTIAL_WAIT)
            except asyncio.TimeoutError:
                # Didn't get the full bid/ask/last triple in time; accept
                # whatever we have if at least one tick arrived.
                remaining = max(0.5, wait_timeout - PARTIAL_WAIT)
                try:
                    await asyncio.wait_for(_first_event.wait(), timeout=remaining)
                except asyncio.TimeoutError:
                    subscription.dispose()
                    # Cancel only a STREAM this call opened. A snapshot ends by
                    # itself, and when the instrument already had a stream this
                    # call sent nothing: cancelMktData(contract) would end the
                    # live feed strategies are reading.
                    if not snapshot and not had_stream:
                        try:
                            self._cancel_stream_quietly(contract)
                        except Exception:
                            pass
                    sym = getattr(contract, 'symbol', '?')
                    cid = getattr(contract, 'conId', '?')
                    raise TimeoutError(
                        f'No market data received for {sym} (conId={cid}) within {wait_timeout}s. '
                        f'Check: (1) IB market-data subscription enabled for this exchange, '
                        f'(2) symbol qualifies on the chosen exchange, '
                        f'(3) the market is open; of one that is closed there may be delayed data (`--delayed`, delayed=True).'
                    )
            # Both paths (full quote, or partial after PARTIAL_WAIT): a bounded
            # extra wait for close + volume. Under a concurrent batch (a 19-row
            # `mmr scan`) IB delivers them ~3.5s+ after the request — right at
            # the PARTIAL_WAIT edge — so the partial path needs it most.
            if not _extras_event.is_set() and not (quote_only and _complete_event.is_set()):
                try:
                    await asyncio.wait_for(_extras_event.wait(), timeout=EXTRAS_GRACE)
                except asyncio.TimeoutError:
                    pass  # no prior close / volume for this name — return as is
            if in_place_of_one and first_pair is not None and not _true_event.is_set():
                try:
                    await asyncio.wait_for(_true_event.wait(), timeout=TRUE_WITHIN)
                except asyncio.TimeoutError:
                    pass                    # nothing has changed since: that is the market
            observer.on_completed()
            subscription.dispose()
            if not settled:
                await asyncio.sleep(0.1)
            if thrown_exception is not None:
                ex = cast(Exception, thrown_exception)
                raise ex
            answer = cast(Ticker, populated_ticker)
            # IB's word on the type of a quote can be later than its prices; where it has said to THIS request that delayed ones come, that much is known.
            if releases.delayed_comes and answer.marketDataType is None and answer is releases.ticker:
                answer.marketDataType = 3
            return answer
        finally:
            if subscription is not None:
                try:
                    subscription.dispose()
                except Exception as dispose_ex:
                    logging.debug('quote subscription release failed: %s', dispose_ex)
            for release in releases:
                release()
            if waited_on is not None:
                waits[waited_on] -= 1
                if not waits[waited_on]:
                    del waits[waited_on]

    async def get_shortable_shares(
        self,
        contract: Contract,
        delayed: bool = False,
    ) -> float:
        # Shortable shares ride generic tick 236, which only a STREAMING
        # request can carry. ib_async 3 allows one streaming request per
        # instrument: when one is already live this call is answered with its
        # Ticker and sends nothing, so the figure is whatever that stream
        # carries (NaN unless it asked for 236). When this call opens the
        # stream it also closes it; it used to stay open for the life of the
        # connection, one market-data line per symbol ever asked about.
        with self._ended_with_its_last_reader(contract):
            result = await self.__get_single_mrkt_data(
                contract,
                tick_list=[TickList.Shortable],
                snapshot=False,
                delayed=delayed,
            )
            return num(result.shortableShares)

    def _is_a_quotes_own(self, contract: Contract) -> bool:
        """Is the stream one that a quote has opened for itself, a moment ago?"""
        try:
            return hash(contract) in self._shortable_readers
        except (TypeError, ValueError):
            return False

    @contextlib.contextmanager
    def _ended_with_its_last_reader(self, contract: Contract) -> Iterator[None]:
        """What is asked within may open the instrument's stream, for want of another way to get an answer. The last one of those who
        ask so ends it, unless there was a stream before, or somebody has subscribed to it since: then it is theirs."""
        _, had_stream = self._live_ticker(contract)
        try:
            key = hash(contract)
        except (TypeError, ValueError):
            key = None
        temporary = key is not None and (not had_stream or key in self._shortable_readers)
        if temporary:
            self._shortable_readers[key] = self._shortable_readers.get(key, 0) + 1
        try:
            yield
        finally:
            if temporary and key in self._shortable_readers:
                self._shortable_readers[key] -= 1
                if not self._shortable_readers[key]:
                    del self._shortable_readers[key]
                    self._streaming_contracts.pop(key, None)
                    self._streaming_delayed.discard(key)
                    self._cancel_stream_quietly(contract)

    async def get_snapshot(
        self,
        contract: Contract,
        delayed: bool = False,
        quote_only: bool = False,
        one_of_many: bool = False,
    ) -> Ticker:
        """``quote_only``: a complete bid, ask and last is the answer. The close and the
        volume come up to three seconds later, and not every caller shows them.
        ``one_of_many``: that it is to be live need not be said again for it (``_live_for_many``).

        An index is asked for as a stream, for as long as its first prices take: asked for once, IB sends the time of a trade (0) and no price,
        ever, and its stream has the last value and the close within 0.2 s (SPX, paper, 2026-12-29; `snapshot VIX` answered with nothing but
        nulls, and the chain of an index had no price to be cut around).

        **So is an instrument of which a stream was ended here.** What is asked for once of it is answered by the gateway with the bid and
        the ask that the stream had last: for some twenty seconds, and where an own order stood in the instrument that day for good, while the last
        price goes on (measured on 2026-12-30 on shares, futures, currency pairs and spot gold, from connections of their own too; a gold desk was
        told 3541.00 to 3541.25 at 13:00, the quote of 12:10, of a market at 3531). Nothing in such an answer says so: it has the time of the moment.
        A new stream says the old pair once more and the true one 20 to 100 ms later, with the last price and the volume (``in_place_of_one``)."""
        if getattr(contract, 'secType', '') == 'IND' and getattr(contract, 'conId', 0):
            with self._ended_with_its_last_reader(contract):
                return await self.__get_single_mrkt_data(contract=contract, snapshot=False, delayed=delayed, quote_only=quote_only, one_of_many=one_of_many)
        if not delayed and self._had_a_stream(contract):
            with self._ended_with_its_last_reader(contract):
                told = await self.__get_single_mrkt_data(contract=contract, snapshot=False, quote_only=quote_only, one_of_many=one_of_many, in_place_of_one=True)
                return copy.copy(told)                       # as it is now: with its last stream a Ticker ends
        return await self.__get_single_mrkt_data(
            contract=contract,
            snapshot=True,
            delayed=delayed,
            quote_only=quote_only,
            one_of_many=one_of_many,
        )

    # A depth request, once its first rows are in: how long without an update
    # ends the wait for a book that has not filled (a thin book), and the most
    # that is waited for a side that stays short while updates keep coming.
    DEPTH_QUIET_S = 0.5
    DEPTH_SETTLE_S = 2.0

    async def get_market_depth(
        self,
        contract: Contract,
        num_rows: int = 5,
        is_smart_depth: bool = False,
    ) -> dict:
        """Request Level 2 market depth (order book) for *contract*.

        Returns dict with bids, asks, and top-of-book quote data.
        Raises TimeoutError if no depth data arrives within 5 seconds.

        IB sends a book one row per message, and ib_async hands the rows over
        in whatever batches the socket read them in, so the first update can
        hold any part of the book (seen on the paper gateway 2026-12-21 for
        ``--rows 5``: 4 bids and no asks, and 5 bids and no asks).  After the
        first data the answer is therefore held until BOTH sides hold
        ``num_rows`` rows.  A thin book may never do so: it is answered as it
        stands once no update has come for ``DEPTH_QUIET_S``, and in any case
        ``DEPTH_SETTLE_S`` after the first data.
        """
        # IB's reqMktDepth does not support SMART routing (error 10092).
        # If the contract uses SMART with a primaryExchange, swap to the
        # real exchange for the depth request.
        depth_contract = contract
        if getattr(contract, 'exchange', '') == 'SMART' and getattr(contract, 'primaryExchange', ''):
            depth_contract = Contract(
                conId=contract.conId,
                symbol=contract.symbol,
                secType=contract.secType,
                exchange=contract.primaryExchange,
                currency=contract.currency,
            )

        from logging import ERROR as _ERROR   # `logging` is this module's logger, not the library
        said: list = []

        def _note_refusal(reqId, errorCode, errorString, *_rest):
            if reqId == request_id and ib_informational.ib_log_level(errorCode, errorString) >= _ERROR:
                said.append(f'{" ".join(str(errorString).split())} (error {errorCode})')
        ticker = self.ib.reqMktDepth(depth_contract, numRows=num_rows, isSmartDepth=is_smart_depth)
        # The number of the subscription itself: a second request for one book is the first one's, and takes no number.
        request_id = getattr(self.ib.wrapper.subscriptions.find_market_data_for_contract(depth_contract, 'mktDepth'), 'reqId', None)

        # Event-driven wait: use asyncio.Event + ticker.updateEvent callback
        # instead of polling.  The callback fires on the event loop whenever
        # ib_async pushes a depth update, so we wake up immediately rather
        # than burning 200ms sleep cycles.
        _updated = asyncio.Event()

        def _on_depth_update(ticker):
            if ticker.domBids or ticker.domAsks:
                _updated.set()

        def _both_sides_full() -> bool:
            return len(ticker.domBids) >= num_rows and len(ticker.domAsks) >= num_rows

        ticker.updateEvent += _on_depth_update
        self.ib.errorEvent += _note_refusal                  # it was sent in this pass of the loop: no answer can have come yet

        try:
            try:
                await asyncio.wait_for(_updated.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                self.ib.cancelMktDepth(depth_contract, isSmartDepth=is_smart_depth)
                raise TimeoutError(
                    f'No market depth data received for {contract.symbol} within 5s'
                    + (f': {"; ".join(dict.fromkeys(said))}' if said else '. Its market may be closed (`market-hours --sessions`), or the account without a '
                                                                  'Level 2 market data subscription for this exchange.')
                )

            # The first update is a part of the book, not the book.
            loop = asyncio.get_running_loop()
            settle_by = loop.time() + self.DEPTH_SETTLE_S
            while not _both_sides_full():
                _updated.clear()
                remaining = settle_by - loop.time()
                if remaining <= 0:
                    break
                try:
                    await asyncio.wait_for(
                        _updated.wait(), timeout=min(self.DEPTH_QUIET_S, remaining))
                except asyncio.TimeoutError:
                    break   # quiet, or the bound: the book is answered as it stands
        finally:
            ticker.updateEvent -= _on_depth_update
            self.ib.errorEvent -= _note_refusal

        # Capture data before cancelling
        bids = [
            {'price': d.price, 'size': d.size, 'marketMaker': d.marketMaker}
            for d in ticker.domBids
        ]
        asks = [
            {'price': d.price, 'size': d.size, 'marketMaker': d.marketMaker}
            for d in ticker.domAsks
        ]

        self.ib.cancelMktDepth(depth_contract, isSmartDepth=is_smart_depth)

        sym = ''
        con_id = ''
        if contract:
            sym = getattr(contract, 'symbol', '')
            con_id = getattr(contract, 'conId', '')

        return {
            'symbol': sym,
            'conId': con_id,
            'bids': bids,
            'asks': asks,
            'last': getattr(ticker, 'last', float('nan')),
            'bid': getattr(ticker, 'bid', float('nan')),
            'ask': getattr(ticker, 'ask', float('nan')),
            'close': getattr(ticker, 'close', float('nan')),
            'time': getattr(ticker, 'time', None),
        }

    def get_contract_details(self, contract: Contract) -> List[ContractDetails]:
        result = self.ib.reqContractDetails(contract)
        if not result:
            return []
        else:
            return cast(List[ContractDetails], result)

    async def get_contract_details_async(self, contract: Contract) -> List[ContractDetails]:
        result = await contract_details_within(self.ib, contract)
        if not result:
            return []
        else:
            return cast(List[ContractDetails], result)

    async def get_matching_symbols(self, symbol: str) -> List[ContractDescription]:
        result = await self.ib.reqMatchingSymbolsAsync(symbol)
        if not result: return []
        else: return result

    async def __get_contract_description_helper(
        self,
        symbol: str,
        secType: str,
        primaryExchange: str,
        currency: str,
    ) -> Optional[ContractDescription]:
        contract_desc: List[ContractDescription] = await self.get_matching_symbols(symbol)
        f: List[ContractDescription] = []
        if len(contract_desc) == 1 and contract_desc[0].contract:
            return contract_desc[0]
        elif len(contract_desc) > 0:
            if secType:
                f = f + [
                    desc
                    for desc in contract_desc
                    if desc.contract and desc.contract.secType == secType
                ]
            if currency:
                f = f + [
                    desc
                    for desc in contract_desc
                    if desc.contract and desc.contract.currency == currency
                ]
            if len(f) > 0:
                return f[0]
            else:
                return None
        else:
            logging.info("get_contract_description_helper {} returned nothing".format(symbol))
            return None

    async def get_contract_description(
        self,
        symbols: Union[str, List[str]],
        secType: str = 'STK',
        primaryExchange: str = 'SMART',
        currency: str = 'USD'
    ) -> Union[Optional[ContractDescription], List[ContractDescription]]:
        """
        Args:
            secType (str): the security type
            * 'STK' = Stock (or ETF)
            * 'OPT' = Option
            * 'FUT' = Future
            * 'IND' = Index
            * 'FOP' = Futures option
            * 'CASH' = Forex pair
            * 'CFD' = CFD
            * 'BAG' = Combo
            * 'WAR' = Warrant
            * 'BOND'= Bond
            * 'CMDTY'= Commodity
            * 'NEWS' = News
            * 'FUND'= Mutual fund
        """
        if type(symbols) is list:
            result = [
                await self.__get_contract_description_helper(symbol, secType, primaryExchange, currency)
                for symbol in symbols
            ]
            return [r for r in result if r]
        else:
            return await self.__get_contract_description_helper(str(symbols), secType, primaryExchange, currency)

    # todo this sucks
    async def get_conid(
        self,
        symbols: Union[str, List[str]],
        secType: str = 'STK',
        primaryExchange: str = 'SMART',
        currency: str = 'USD',
    ) -> Union[Optional[Contract], List[Contract]]:
        """
        Args:
            secType (str): the security type
            * 'STK' = Stock (or ETF)
            * 'OPT' = Option
            * 'FUT' = Future
            * 'IND' = Index
            * 'FOP' = Futures option
            * 'CASH' = Forex pair
            * 'CFD' = CFD
            * 'BAG' = Combo
            * 'WAR' = Warrant
            * 'BOND'= Bond
            * 'CMDTY'= Commodity
            * 'NEWS' = News
            * 'FUND'= Mutual fund
        """
        if type(symbols) is list:
            result = [
                await self.__get_contract_description_helper(symbol, secType, primaryExchange, currency)
                for symbol in symbols
            ]
            if result: return [r.contract for r in result if r and r.contract]
            else: return None
        else:
            single_result = await self.__get_contract_description_helper(str(symbols), secType, primaryExchange, currency)
            if single_result and single_result.contract: return single_result.contract
            else: return None

    async def get_contract_history(
        self,
        contract: Contract,
        start_date: dt.datetime,
        end_date: dt.datetime = dt.datetime.now(),
        bar_size: BarSize = BarSize.Mins1,
        what_to_show: WhatToShow = WhatToShow.MIDPOINT,
    ) -> pd.DataFrame:
        if self.history_worker and not self.history_worker.connected:
            self.history_worker.connect()

        return await self.history_worker.get_contract_history(  # type: ignore
            security=contract,
            what_to_show=what_to_show,
            bar_size=bar_size,
            start_date=start_date,
            end_date=end_date,
            filter_between_dates=True
        )

    @staticmethod
    def _quote_row(contract: Contract, ticker: Ticker) -> dict:
        return {
            'symbol': contract.symbol, 'conId': contract.conId,
            'exchange': contract.primaryExchange or contract.exchange,
            'currency': contract.currency,
            'bid': ticker.bid, 'ask': ticker.ask, 'last': ticker.last,
            'bidSize': ticker.bidSize, 'askSize': ticker.askSize,        # by them an own order is known (``discount_own_quotes``)
            'open': ticker.open, 'high': ticker.high, 'low': ticker.low,
            'close': ticker.close, 'volume': ticker.volume, **not_live(ticker),
        }

    async def get_snapshots_batch(self, contracts: list[Contract], delayed: bool = False,
                                  quote_only: bool = False, why: bool = False) -> list[dict]:
        """Get snapshots for many contracts in parallel.

        Previously this was sequential — at ``get_snapshot``'s ~4s
        cold-cache wait, a 53-symbol ASX scan took 200+ s and blew past
        the RPC client's 30 s timeout. ``asyncio.gather`` fires all the
        IB ``reqMktData`` calls concurrently; each ticker streams its
        first events independently, so total wall-clock is roughly
        max(individual_waits) ≈ 4-5 s for 50+ symbols.

        Failures don't abort the batch — symbols that fail get omitted
        from the result (logged at WARNING). Matches the prior contract.
        With ``why`` such a symbol has a row of its own, with ``wrong`` and no
        price: what a person who asked for it is told.
        """
        more = {name: True for name, wanted in (('quote_only', quote_only), ('one_of_many', len(contracts) > 1)) if wanted}

        async def _one(contract: Contract):
            try:
                return self._quote_row(contract, await self.get_snapshot(contract, delayed=delayed, **more))
            except Exception as ex:
                # 10197 = competing live session (TWS open). Surface once,
                # don't dump the full Contract repr on every failure.
                msg = str(ex)
                if 'errorCode: 10197' in msg or 'competing live session' in msg:
                    logging.warning(
                        'Snapshot %s blocked — market data locked by another '
                        'IB session (TWS / another API client). Close it or '
                        'use delayed data.', contract.symbol,
                    )
                else:
                    logging.warning(f'Snapshot failed for {contract.symbol}: {ex}')
                return {'symbol': contract.symbol, 'conId': contract.conId, 'exchange': contract.primaryExchange or contract.exchange,
                        'currency': contract.currency, 'wrong': ib_informational.refusal_in_words(ex) or msg or type(ex).__name__} if why else None

        with asked_for(MANY if len(contracts) > 1 else None):
            gathered = await asyncio.gather(*(_one(c) for c in contracts), return_exceptions=False)
        return [r for r in gathered if r is not None]

    def _history(self) -> HistoryRequests:
        """Where history is asked for on this connection: no request of it is ever given up on in ib_async's books."""
        requests: Optional[HistoryRequests] = self.__dict__.get('_history_requests')
        if requests is None or requests.ib is not self.ib:
            requests = self._history_requests = HistoryRequests(self.ib)
        return requests

    async def get_history_bars(self, contract: Contract, duration: str = '60 D', bar_size: str = '1 day') -> list[dict]:
        """Get recent history bars for indicator computation: of one name after the other of a scan."""
        with asked_for(MANY):
            bars = (await self._history().bars(contract, duration, bar_size, 'TRADES', True, LOOKUP_TIMEOUT_S, dates=1)).rows
        # ib_async 3 reads bar prices and volume as Decimal | None. These rows
        # cross RPC and feed pandas indicator maths: floats, NaN when absent.
        return [{'date': str(b.date), 'open': num(b.open), 'high': num(b.high),
                 'low': num(b.low), 'close': num(b.close), 'volume': num(b.volume)}
                for b in (bars or [])]

    async def last_daily_price(self, contract: Contract, within: float) -> Tuple[float, dt.date]:
        """The last price of an instrument that is quoted and not traded (a currency pair), and the day that it is of: the
        middle of bid and ask at the end of the newest daily bar, which is now while the pair is quoted. For an opening
        that waits for it (``trader.trading.pair_rate``); raises when there is none, in IB's words where it said any."""
        with asked_for(ORDER):
            answer = await self._history().bars(contract, '5 D', '1 day', 'MIDPOINT', False, within)
        for bar in reversed(answer.rows):
            price = num_or_none(bar.close)
            if price is not None and price > 0:
                return price, bar.date.date() if isinstance(bar.date, dt.datetime) else bar.date
        raise LookupError('; '.join(f'{text} (IB {code})' for code, text in answer.said) or 'no price in the last five days')

    RECENT_WITHIN_S = 25.0                                   # all of an answer: the caller waits 30
    TICKS_AT_ONCE, TICK_PAGES = 1000, 5                      # IB gives a thousand at a time

    async def get_recent(self, contract: Contract, seconds: float, what: str = 'TRADES', bar_size: str = '', duration: str = '') -> dict:
        """The last ``seconds`` of an instrument, extended hours included (a bar of a day is its regular session): bars, or with no ``bar_size`` every tick.
        ``{'rows', 'at', 'whole', 'said'}``: the rows as ``trader.data.recent.told`` takes them (which leaves out what is older), when that was, whether they
        reach back that far (five thousand ticks at most), and what IB said beside them. A refusal without a row is raised in IB's words."""
        from trader.data import recent
        loop = asyncio.get_running_loop()
        until, now, whole = loop.time() + self.RECENT_WITHIN_S, time.time(), True
        said: List[str] = []
        rows: list = []
        if bar_size:
            answer = await self._history().bars(contract, duration, bar_size, what, bar_size == '1 day' and recent.regular_days(contract.secType, contract.currency), self.RECENT_WITHIN_S)
            rows, refused, now = [recent.bar_row(bar) for bar in answer.rows], answer.said, answer.at          # they are of when they came, also if that was for somebody before
            if rows and answer.again:
                said.append(f'asked of IB {answer.age:.0f} seconds ago: it answers the same question once in fifteen seconds')
        else:
            end, whole, refused = int(now) + 1, False, []    # the second that a page is asked for up to is not in it
            for _page in range(self.TICK_PAGES):
                try:
                    answer = await self._history().ticks(contract, end, self.TICKS_AT_ONCE, what, max(0.0, until - loop.time()))
                except Exception as ex:                      # noqa: BLE001 - what came before it is told, and that it is not all
                    if not rows:
                        raise
                    said.append(str(ex))
                    break
                refused += answer.said
                page = [recent.tick_row(tick, what) for tick in answer.rows]
                # Its first second is there whole (measured), so nothing is asked for twice; and nothing is told twice if it were.
                rows = page + [row for row in rows if not page or row[0] > page[-1][0]]
                whole = page[0][0] < recent.begins(rows, now, seconds) if page else not answer.said
                if whole or not page:
                    break
                end = min(int(page[0][0]), end - 1)          # a page can end where a session begins, with much before it
            start = recent.begins(rows, now, seconds)
            rows = [row for row in rows if row[0] >= start]
        if not rows and refused:
            code, text = refused[0]
            raise RuntimeError(f'IB has nothing of it (error {code}): {text}')
        return {'rows': rows, 'at': now, 'whole': whole, 'said': [*said, *(f'{text} (IB {code})' for code, text in refused)]}

    async def get_glance(self, contracts: list[Contract]) -> list[dict]:
        """What `mmr glance` is made of, for all of them at once: ``{'minutes', 'days', 'quote', 'hours', 'at', 'wrong'}`` each. A quote is
        waited for ``QUOTE_WITHIN_S`` and the rest as long as ``get_recent`` waits; what did not come is in ``wrong``."""
        from trader.data import glance, recent

        async def one(contract: Contract) -> dict:
            wrong: List[str] = []
            came: List[float] = []

            async def or_none(request, nothing):
                try:
                    return await request
                except Exception as ex:                      # noqa: BLE001 - what there is is told, and what there is not
                    wrong.append(str(ex) or type(ex).__name__)
                    return nothing

            async def bars(of: tuple) -> list:
                answer = await self.get_recent(contract, 60.0, recent.asked(60, contract.secType).what, *of)
                wrong.extend(answer['said'])
                if of == glance.MINUTES or not came:
                    came[:] = [answer['at']]                 # of the minutes, whatever is waited for beside them: whether the newest of them was over
                return answer['rows']

            async def asked() -> dict:
                # Live prices, and delayed ones where those are not subscribed to: while delayed ones are asked for everybody's requests stand in one queue.
                for delayed in (True,) if contract.conId in self._no_live_prices else (False, True):
                    try:
                        return self._quote_row(contract, await self.get_snapshot(contract, delayed=delayed, one_of_many=True))       # glances come one after the other
                    except Exception as ex:                  # noqa: BLE001 - there is no quote then, and the bars are told
                        if not delayed and re.search(r'errorCode: (354|10089|10090|10186)\b', str(ex)):
                            self._no_live_prices.add(contract.conId)
                            continue
                        logging.debug('glance: no quote of %s: %s', contract.symbol, ex)
                        return {}
                return {}

            async def quote() -> dict:                       # where nothing is quoted IB is waited for six seconds: that goes on without us
                asking = asyncio.ensure_future(asked())
                await asyncio.wait({asking}, timeout=glance.QUOTE_WITHIN_S)
                if asking.done():
                    return asking.result()
                asking.add_done_callback(lambda ended: ended.cancelled() or ended.exception())
                return {}

            async def hours() -> Optional[tuple]:
                details = await contract_details_within(self.ib, contract, 10.0)
                stated = next((each for each in details or [] if each.contract is not None and each.contract.conId == contract.conId), None)
                return None if stated is None else (stated.liquidHours if recent.regular_days(contract.secType, contract.currency) else stated.tradingHours, stated.timeZoneId, stated.liquidHours)
            minutes, days, quoted, stated = await asyncio.gather(or_none(bars(glance.MINUTES), []), or_none(bars(glance.DAYS), []), or_none(quote(), {}), or_none(hours(), None))
            return {'minutes': minutes, 'days': days, 'quote': quoted, 'hours': stated, 'at': came[0] if came else time.time(), 'wrong': wrong}
        with asked_for(MANY if len(contracts) > 1 else None):
            # Those of live prices first: one word for each kind, and none of them is asked for in the midst of the others.
            in_turn = sorted(range(len(contracts)), key=lambda number: contracts[number].conId in self._no_live_prices)
            told = dict(zip(in_turn, await asyncio.gather(*(one(contracts[number]) for number in in_turn))))
        return [told[number] for number in range(len(contracts))]

    # get_fundamental_data is gone: IBKR no longer serves fundamental data
    # through the TWS API and ib_async 3 removed reqFundamentalData.

    async def get_news_headlines(self, conId: int, provider_codes: str = '',
                                 total_results: int = 5) -> list[dict]:
        """Get historical news headlines for a contract."""
        from datetime import datetime, timedelta
        if not provider_codes:
            providers = await answered_within(
                self.ib.reqNewsProvidersAsync(), LOOKUP_TIMEOUT_S, 'the news providers')
            if providers:
                provider_codes = '+'.join(p.code for p in providers[:5])
            else:
                provider_codes = 'BZ+FLY'
        end = datetime.now()
        start = end - timedelta(days=7)
        items = await self.ib.reqHistoricalNewsAsync(
            conId, provider_codes, start, end, total_results,
        )
        results = []
        if items:
            for item in (items if isinstance(items, list) else [items]):
                results.append({
                    'time': str(getattr(item, 'time', '')),
                    'provider': getattr(item, 'providerCode', ''),
                    'articleId': getattr(item, 'articleId', ''),
                    'headline': getattr(item, 'headline', ''),
                })
        return results

    async def scanner_data(
        self,
        scan_code: str = 'TOP_PERC_GAIN',
        instrument: str = 'STK',
        location_code: str = 'STK.US.MAJOR',
        num_rows: int = 20,
        above_price: float = 0.0,
        above_volume: int = 0,
        market_cap_above: float = 0.0,
    ) -> list[dict]:
        from ib_async import ScannerSubscription
        sub = ScannerSubscription(
            numberOfRows=num_rows,
            instrument=instrument,
            locationCode=location_code,
            scanCode=scan_code,
        )
        # ib_async 3 types the price filters Decimal | None (None = no filter).
        if above_price > 0:
            sub.abovePrice = Decimal(str(above_price))
        if above_volume > 0:
            sub.aboveVolume = above_volume
        if market_cap_above > 0:
            sub.marketCapAbove = Decimal(str(market_cap_above))

        # IB answers a scan it will not serve with an ERROR for the request -
        # 162 "Market Scanner is not configured for one of the chosen
        # locations" for STK.AU.ASX on the paper gateway, 2026-12-21 - and
        # ib_async ends the request with the rows it has: none. The caller was
        # handed an empty list, `mmr scan` printed nothing and exited 0, and
        # the only trace was an ERROR line in the trader log. The error of
        # THIS request (its id is read off the client's counter before the
        # call, which sends at once) is kept and raised with IB's words.
        # Informational messages about the request (162 "API scanner
        # subscription cancelled", 365) are not refusals.
        from logging import ERROR as _ERROR   # `logging` is this module's logger, not the library
        request_id = None
        refusals: list = []

        def _note_refusal(reqId, errorCode, errorString, *_rest):
            try:
                if reqId == request_id and ib_informational.ib_log_level(errorCode, errorString) >= _ERROR:
                    refusals.append((errorCode, ' '.join(str(errorString).split())))
            except Exception:
                pass

        async def _scan():
            nonlocal request_id
            request_id = self.ib.client._reqIdSeq
            return await self.ib.reqScannerDataAsync(sub, [], [])

        # The scan and the details of its rows share one limit.
        deadline = asyncio.get_running_loop().time() + LOOKUP_TIMEOUT_S
        self.ib.errorEvent += _note_refusal
        try:
            results = await answered_within(_scan(), LOOKUP_TIMEOUT_S,
                                            f'the market scan {scan_code} of {location_code}')
        finally:
            self.ib.errorEvent -= _note_refusal
        scans = list(results or [])
        if refusals and not scans:
            code, text = refusals[0]
            raise RuntimeError(
                f'IB refused the market scan (error {code}): {text} '
                f'[location {location_code}, scan {scan_code}, instrument {instrument}]')

        # IB's scanner message carries only conId/symbol/secType/localSymbol/
        # tradingClass/marketName (see ib_async decoder.scannerData) — NOT
        # ContractDetails.stockType, which is the authoritative instrument
        # class ('COMMON', 'ETF', 'RIGHT', 'UNIT', 'PREFERRED', 'ADR', ...).
        # A right such as 'NMZ RT' (stockType RIGHT) is secType STK like any
        # common share, so callers that must tell them apart need stockType.
        # One concurrent reqContractDetails per row; a failed lookup yields
        # stockType None (unknown), never a guess.
        async def _details(c: Contract):
            try:
                cds = await contract_details_within(
                    self.ib, Contract(conId=c.conId), max(0.0, deadline - asyncio.get_running_loop().time()))
            except Exception as ex:
                logging.warning('scanner: contract details failed for %s (conId %s): %s',
                                c.symbol, c.conId, ex)
                return None
            return cds[0] if cds else None

        with asked_for(MANY):
            details = await asyncio.gather(
                *(_details(s.contractDetails.contract) for s in scans))

        rows = []
        for scan, det in zip(scans, details):
            cd = scan.contractDetails
            c = cd.contract
            rows.append({
                'rank': scan.rank + 1,
                'symbol': c.symbol,
                'secType': c.secType,
                'exchange': c.primaryExchange or c.exchange,
                'currency': c.currency,
                'conId': c.conId,
                'localSymbol': c.localSymbol,
                'tradingClass': c.tradingClass,
                'stockType': (det.stockType or None) if det is not None else None,
                'longName': (det.longName or None) if det is not None else None,
                # The routes this listing accepts: a Hong Kong one has no SMART.
                'validExchanges': (det.validExchanges or None) if det is not None else None,
            })
        if refusals:
            # 492 comes WITH rows: of a market without a subscription the scan is "not precise" (Tokyo, 2026-12-24). It stood in the log only.
            rows[0]['ib_says'] = '; '.join(dict.fromkeys(f'{text} (error {code})' for code, text in refusals))
        return rows

    async def scanner_parameters_xml(self) -> str:
        """Fetch the XML document from IB describing every scan code,
        instrument type, location code, and filter this account is
        authorised to use. This is the authoritative source — if your
        ``STK.AU.ASX`` gives error 162, that code isn't in this document
        (either wrong name or missing subscription).

        Returns the raw XML string. Use ``scanner_locations()`` for a
        parsed summary.
        """
        result = await answered_within(
            self.ib.reqScannerParametersAsync(), LOOKUP_TIMEOUT_S, 'the scanner parameters')
        return result or ''

    async def scanner_locations(self) -> list[dict]:
        """Parsed subset of scanner_parameters_xml(): every location code
        this account can run scans against, with its display name. Use
        to sanity-check a location code before it returns error 162.

        Each entry: ``{'code': 'STK.ASX', 'name': 'Australia (ASX)',
        'instrument_types': ['STK']}``."""
        from xml.etree import ElementTree as ET
        xml = await self.scanner_parameters_xml()
        if not xml:
            return []
        try:
            root = ET.fromstring(xml)
        except ET.ParseError:
            return []
        out: list[dict] = []
        for loc in root.iter('Location'):
            code = (loc.findtext('locationCode') or '').strip()
            name = (loc.findtext('displayName') or '').strip()
            inst = [e.text or '' for e in loc.findall('instruments/instrument')]
            if code:
                out.append({'code': code, 'name': name, 'instrument_types': inst})
        return out

    def sleep(self, seconds: float):
        self.ib.sleep(seconds)

    def run(self, *args):
        self.ib.run(*args)

    def client(self):
        return self.ib
