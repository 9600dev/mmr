"""Live prices for the triggers: one listener for every instrument, on trader_service's ticker broadcast.

``MMR.subscribe_ticks`` opens a thread and a socket per instrument, and each reads every tick of
all of them. Here one thread reads the broadcast once and hands on the instruments that are wanted.
The streams are asked for as a VIEWER (``view_contract``): trader_service ends them by itself
90 s after this process is gone, and never ends one that a strategy or a holding needs.
"""

from __future__ import annotations

import logging
import math
import threading
import time
import uuid
from typing import Any, Callable, Dict, Optional, Set, Tuple

import zmq
from ib_async.contract import Contract

from trader.common.ib_compat import not_live
from trader.messaging.clientserver import consume, unpack
from trader.trading.position_sizing import QUOTED_APART

#: What names a contract, and is kept with a trigger for the next start of the service.
CONTRACT_FIELDS = ('conId', 'symbol', 'secType', 'exchange', 'primaryExchange', 'currency', 'multiplier',
                   'lastTradeDateOrContractMonth')


ENDS_WITHIN_S = 120.0                # trader_service ends a stream 90 to 120 s after its viewer was last heard of


def contract_record(contract: Any) -> Dict[str, Any]:
    return {name: getattr(contract, name) for name in CONTRACT_FIELDS if getattr(contract, name, None)}


def name_of(contract: Any) -> str:
    """The symbol; a currency pair by both its halves, as it is typed."""
    symbol = str(getattr(contract, 'symbol', '') or '')
    return symbol + str(getattr(contract, 'currency', '') or '') if getattr(contract, 'secType', '') == 'CASH' else symbol


def _positive(value: Any) -> Optional[float]:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) and number > 0 else None


ODD_LOT = 25_000                                             # about what the interbank market takes of a currency at least


def _without_odd_lots(ticker: Any, bid: float, ask: float) -> Tuple[Optional[float], Optional[float]]:
    """The two sides of a pair that are far apart, without one that is an order too small for the interbank market. IB paper shows an own
    order like that as the best price: with 2,000 AUD.USD for sale at 0.6580 the middle was 0.6535, and the market at 0.6490
    (2026-12-29). The other side is the price then: in a market it is within a few hundredths of a percent of the middle."""
    small_bid, small_ask = (0 < (_positive(getattr(ticker, name, None)) or 0) < ODD_LOT for name in ('bidSize', 'askSize'))
    return (None if small_bid else bid), (None if small_ask else ask)


def price_of(ticker: Any) -> Optional[Dict[str, Any]]:
    """``{'price', 'bid', 'ask', 'symbol'}`` of a published tick, and ``data`` and ``traded_at`` when it is not live: the last trade; for a
    currency pair and for spot metal, which have none, the middle of bid and ask. None without it: a lone bid is no price."""
    contract = getattr(ticker, 'contract', None)
    bid, ask, last = (_positive(getattr(ticker, name, None)) for name in ('bid', 'ask', 'last'))
    if getattr(contract, 'secType', '') == 'CASH' and bid and ask and ask - bid >= QUOTED_APART * bid:
        bid, ask = _without_odd_lots(ticker, bid, ask)
        price = (bid + ask) / 2 if bid and ask else bid or ask
    else:
        price = ((bid + ask) / 2 if bid and ask and bid <= ask else None) if getattr(contract, 'secType', '') in ('CASH', 'CMDTY') else last
    if price is None:
        return None
    old = not_live(ticker)
    return {'price': price, 'bid': bid, 'ask': ask, 'symbol': name_of(contract), **({'data': old['market_data'], 'traded_at': old['traded_at'] or 'not known'} if old else {})}


class PriceFeed:
    """``on_price(conid, quote)`` is called on the listener's thread. The other methods block; one thread calls them."""

    def __init__(self, mmr: Any, address: str, on_price: Callable[[int, Dict[str, Any]], None]):
        self.mmr, self.address, self.on_price = mmr, address, on_price
        self.viewer = uuid.uuid4().hex
        self.wanted: Dict[int, Contract] = {}
        self.quotes: Dict[int, Dict[str, Any]] = {}          # conId -> its last price, with ``at``
        self.ending: Dict[int, float] = {}                   # conId -> until when a stream may go on whose end nobody confirmed
        self.unanswered: Set[int] = set()                    # conIds of which the last renewal does not say whether their stream goes on
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def _view(self, contract: Contract) -> None:
        consume(self.mmr._rpc.rpc(return_type=float, timeout=5.0).view_contract(contract, False, self.viewer))

    def want(self, contract: Contract) -> None:
        """Ask for the stream; raises what the service says of the contract. Until it has answered the stream may be there."""
        conid = int(contract.conId)
        self.ending = {**self.ending, conid: time.monotonic() + ENDS_WITHIN_S}
        self._view(contract)
        self.wanted = {**self.wanted, conid: contract}
        self.ending = {number: until for number, until in self.ending.items() if number != conid}
        self._listens()

    def open(self) -> Set[int]:
        """The streams there are of ours, those that are ending included."""
        return set(self.wanted) | {conid for conid, until in self.ending.items() if time.monotonic() < until}

    def _listens(self) -> None:
        if self._thread is None or not self._thread.is_alive():
            self._thread = threading.Thread(target=self._listen, name='trigger-prices', daemon=True)
            self._thread.start()

    def release(self, conid: int) -> None:
        self.ending = {number: until for number, until in self.ending.items() if time.monotonic() < until} | {conid: time.monotonic() + ENDS_WITHIN_S}
        self.wanted = {number: contract for number, contract in self.wanted.items() if number != conid}
        self.quotes.pop(conid, None)
        try:
            consume(self.mmr._rpc.rpc(return_type=bool, timeout=5.0).release_view(conid, self.viewer))
            self.ending.pop(conid, None)
        except Exception as ex:
            logging.debug('the stream of %s was not released, it ends by itself: %s', conid, ex)

    def renew(self) -> Dict[int, str]:
        """Say that every stream is still wanted, which also opens it again after a restart of trader_service.
        ``{conId: what went wrong}``. A service that does not answer is not asked for the next one, and it is said of all that were not asked."""
        failed: Dict[int, str] = {}
        self.unanswered = set()
        if self.wanted:
            self._listens()
        for number, (conid, contract) in enumerate(self.wanted.items()):
            try:
                self._view(contract)
            except (ConnectionError, TimeoutError) as ex:
                self.unanswered = set(list(self.wanted)[number:])
                return {**failed, conid: f'{type(ex).__name__}: {ex}', **{each: 'not asked for again, for trader_service did not answer' for each in list(self.wanted)[number + 1:]}}
            except Exception as ex:
                failed[conid] = f'{type(ex).__name__}: {ex}'
        return failed

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=3)

    def _listen(self) -> None:
        context = zmq.Context()
        socket = context.socket(zmq.SUB)
        socket.connect(self.address)
        socket.setsockopt_string(zmq.SUBSCRIBE, 'ticker')
        socket.setsockopt(zmq.RCVTIMEO, 500)
        said = -math.inf
        try:
            while not self._stop.is_set():
                try:
                    frames = socket.recv_multipart()
                except zmq.Again:
                    continue
                try:
                    ticker = unpack(frames[1]) if len(frames) > 1 else None
                    conid = int(getattr(getattr(ticker, 'contract', None), 'conId', 0) or 0)
                    quote = price_of(ticker) if conid in self.wanted else None
                    if quote is not None:
                        self.quotes[conid] = quote = {**quote, 'at': time.time()}
                        self.on_price(conid, quote)
                except Exception as ex:
                    if time.monotonic() - said > 60:
                        said = time.monotonic()
                        logging.warning('triggers: a published tick could not be read (%s: %s); said once a minute', type(ex).__name__, ex)
        finally:
            socket.close(0)
            context.term()
