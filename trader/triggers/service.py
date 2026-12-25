"""trigger_service: watches what the registered triggers ask for and answers those who wait for them.

A side service. It places no order, no trading service waits for it, and it never opens the trading
database, which one process at a time can hold: prices come from trader_service's broadcast,
holdings from the portfolio every 15 seconds, signals and orders from two files that a reader does
not lock (``trader/data/signal_log.py`` and the order journal). When it is down no trigger fires
and nothing else changes; what the two files gained meanwhile is read when it is back. Each source
has a thread and a connection of its own: one that hangs does not hold up another.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import datetime as dt
import fnmatch
import functools
import hashlib
import json
import logging
import math
import os
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Awaitable, Callable, Deque, Dict, List, NamedTuple, Optional, Set, Tuple

from ib_async.contract import Contract

from trader.data.signal_log import LOST, path_of
from trader.messaging.clientserver import RPCServer
from trader.messaging.trigger_service_api import TriggerServiceApi
from trader.triggers import clock, conditions
from trader.triggers.book import Trigger, TriggerBook, named
from trader.triggers.conditions import ORDER, ORDER_ENDS, POSITION, PRICE, SIGNAL, TIME
from trader.trading.price_units import may_be_magnified
from trader.triggers.feed import PriceFeed, contract_record, name_of

DEFAULT_PORT = 42007
MAX_STREAMS = 30                     # IB gives about 100 market-data lines, and strategies and holdings need theirs
EVENTS_AT_ONCE = 100                 # of each log, in one transaction: nobody else gets a turn meanwhile
PRICES_AT_ONCE, PRICES_IN_A_ROW = 20_000, 100      # that wait for this loop: IB sends four a second of each instrument at most; and that it looks at before others get a turn
CURRENCIES = frozenset('USD EUR GBP JPY AUD CAD CHF NZD SEK NOK DKK HKD SGD CNH MXN ZAR PLN HUF CZK ILS TRY KRW INR AED SAR'.split())
NOT_THERE_S = 600.0                  # what the catalogue does not know is not asked of it again for so long
MAX_WAIT_S = 25.0                    # of one request; the command asks again
# A runner says that it is there every ten seconds. Its LLM can do nothing more when it could not say so for 45, and
# a command that was under way then ends within 120: after 180 nothing of it is left, and another may take over.
RUNNER_HOLDS_S = 180.0
_SOURCES = {SIGNAL: 'signals', ORDER: 'orders'}
_EVENTS = {'SIGNAL': SIGNAL, 'ORDER_FILLED': 'filled', 'ORDER_CANCELLED': 'cancelled', 'ORDER_REJECTED': 'rejected'}
_ORDER_ROW = """SELECT rowid, payload, (SELECT json_extract(receipt.payload, '$.time') FROM broker_execution_receipts AS receipt WHERE json_valid(event.payload) AND json_valid(receipt.payload) AND receipt.identity =
                    substr(json_extract(event.payload, '$.metadata.broker_identity'), 1, instr(json_extract(event.payload, '$.metadata.broker_identity'), ':'))
                    || json_extract(event.payload, '$.metadata.execId')) FROM broker_event_outbox AS event WHERE"""
# The same for one number, and the client whose order it is: the broker's own number (`account:perm:...`) does not say it, what is known of the order does.
_OF_A_NUMBER = _ORDER_ROW.replace(' FROM broker_event_outbox AS event WHERE', """, (SELECT json_extract(known.snapshot, '$.clientId') FROM broker_order_progress AS known
                    WHERE json_valid(known.snapshot) AND known.identity = json_extract(event.payload, '$.metadata.broker_identity')) FROM broker_event_outbox AS event WHERE"""
                                  ) + " json_valid(payload) AND json_extract(payload, '$.order_id') = ? ORDER BY rowid"
_LOGS = {SIGNAL: ('SELECT id, payload FROM signals WHERE id > ? ORDER BY id LIMIT ?', 'SELECT MAX(id) FROM signals'),
         ORDER: (f'{_ORDER_ROW} rowid > ? ORDER BY rowid LIMIT ?', 'SELECT MAX(rowid) FROM broker_event_outbox')}


def recorded_event(payload: str, executed: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """The event of a row of a log; None for one that no trigger is about. Its time is the wall clock
    of this machine, when it was heard of; ``executed``, of a fill, is the broker's: after a time without IB the two are
    far apart. A row ORDER_FILLED is one EXECUTION: the order is filled when nothing of it is left."""
    row = json.loads(payload)
    kind = _EVENTS.get(row['event_type'])
    if kind is None:
        return None
    at, conid, more = dt.datetime.fromisoformat(row['timestamp']).timestamp(), int(row.get('conid') or 0), row.get('metadata')
    more = more if isinstance(more, dict) else {}
    event = {'kind': kind, 'at': at, 'strategy': str(row.get('strategy_name') or '').split('|')[0], 'symbol': row.get('symbol') or '', 'conid': conid,
             'action': str(row.get('action') or '').replace('Action.', ''), 'price': row.get('price') or None, 'currency': more.get('currency')}
    if kind == SIGNAL:
        event['probability'] = row.get('signal_probability')
    else:
        left = more.get('remaining')
        event.update(order_id=row.get('order_id'), quantity=row.get('quantity'), filled_in_all=more.get('cumulative_filled'), left=left)
        if executed:
            event['at'] = min(at, dt.datetime.fromisoformat(executed).timestamp())
        elif kind == 'filled':
            event['at_is'] = 'when it was heard of: the broker\'s time is not known'
        if kind == 'filled' and not (left == 0 or (left is None and more.get('status') == 'Filled')):
            event['kind'] = 'partly_filled'
        if more.get('broker_identity'):                      # of this order and no other; it has the number of the account in it
            event['_order'] = hashlib.sha256(str(more['broker_identity']).encode()).hexdigest()[:16]
    return event


def _client_of(row: Dict[str, Any], known: Any) -> str:
    """Whose order a row is about: the client in the broker's name of it (``account:day:client:number``) or in the one under which it was sent, or what is ``known`` of it."""
    if known is not None:
        return str(known)
    more = row.get('metadata') if isinstance(row.get('metadata'), dict) else {}
    parts = str(more.get('broker_identity') or more.get('submission_identity') or '').split(':')
    return parts[2] if parts[0] == 'submission' and len(parts) > 2 or len(parts) == 4 else ''


def _ended(rows: List[Tuple[Any, ...]], leaf: conditions.Leaf, pairs: Dict[int, str], up_to: float = math.inf) -> Tuple[List[Tuple[int, Dict[str, Any]]], bool]:
    """How the orders ended that a leaf with a number is about, as the journal knew it at that moment: the row and what it says of each; and whether that is all of them. A number is
    given again to another client and in another year. The row that says that one was sent has not the broker's name of it, which its later rows have: one goes on while a client
    sent more of an instrument and side than are named, or one after the last had ended."""
    ends: Dict[Tuple[Any, Any], Optional[Tuple[int, Dict[str, Any]]]] = {}
    sent: Dict[Any, List[int]] = {}
    for number, payload, executed, client in rows:
        row = json.loads(payload)
        if dt.datetime.fromisoformat(row['timestamp']).timestamp() > up_to:
            continue
        conid, action, strategy = int(row.get('conid') or 0), str(row.get('action') or '').replace('Action.', '').upper(), str(row.get('strategy_name') or '').split('|')[0]
        if (leaf.symbol and leaf.symbol.upper() not in (str(row.get('symbol') or '').upper(), pairs.get(conid, '').upper()) or leaf.action and leaf.action != action
                or leaf.strategy and not fnmatch.fnmatchcase(strategy, leaf.strategy)):
            continue
        what, event = (conid, action, _client_of(row, client)), recorded_event(payload, executed)
        if event is None:
            sent.setdefault(what, []).append(number)
            continue
        end = ends.setdefault((what, event.get('_order')), None)
        if event['kind'] in ORDER_ENDS and (end is None or end[1]['kind'] != 'filled'):         # one that was filled after all was not cancelled: a later row says it
            ends[what, event.get('_order')] = number, event
    over = [end for end in ends.values() if end]
    return over, len(over) == len(ends) > 0 and all(
        len(numbers) <= len(named := [end for (of, _name), end in ends.items() if of == what and end]) and numbers[-1] < max(end[0] for end in named) for what, numbers in sent.items())


def day_result_pct(row: Dict[str, Any]) -> Optional[float]:
    """A holding's result of the day in percent of what it was worth before it. None when IB states none."""
    try:
        result, value = float(row['dailyPNL']), float(row['marketValue'])
        before = abs(value - result)
        return result / before * 100 if before > 0 and abs(result) < 1e300 else None
    except (TypeError, ValueError, KeyError):
        return None


def described(contract: Any, quoted_in: str) -> Dict[str, Any]:
    """Which instrument it is, and what a price of it means."""
    said = {'symbol': name_of(contract), 'conId': int(contract.conId), 'quoted_in': quoted_in, **{word: getattr(contract, name, None) for word, name in (
        ('type', 'secType'), ('currency', 'currency'), ('multiplier', 'multiplier'), ('strike', 'strike'), ('right', 'right'),
        ('last_trade', 'lastTradeDateOrContractMonth'))}, 'exchange': getattr(contract, 'primaryExchange', '') or getattr(contract, 'exchange', '')}
    return {name: value for name, value in said.items() if value}


def in_the_unit_of_its_quotes(mark: float, what: Dict[str, Any]) -> Dict[str, Any]:
    """A holding is valued in whole currency, and quotes, limits and stops can be in pence: what is told is what an order would say."""
    unit, slash, currency = str(what.get('quoted_in', 'not known')).partition(' ')
    if slash and unit.startswith('1/'):
        return {'market_price': round(mark * float(unit[2:]), 6)}
    return {} if what.get('quoted_in', 'not known') != 'not known' else {'market_price_is_in': f'whole {what.get("currency") or "currency"}, and quotes may not be'}


def instrument_of(listing: Dict[str, Any]) -> Dict[str, Any]:
    return described(Contract(**listing['contract']), listing['quoted_in'])


class _Rows(NamedTuple):
    rows: List[Tuple[float, str, int, Optional[Dict[str, Any]], str]]    # as ``TriggerBook.rows`` takes them, in the order of the log
    has_more: bool
    read_to: Optional[float]                                             # up to when the log had all there was


class TriggerService:

    TROUBLE_AFTER_S = 10.0

    def __init__(self, duckdb_path: str, zmq_pubsub_server_address: str = 'tcp://127.0.0.1', zmq_pubsub_server_port: int = 42002,
                 zmq_strategy_rpc_server_address: str = 'tcp://127.0.0.1', zmq_trigger_rpc_server_port: int = DEFAULT_PORT):
        self.duckdb_path = duckdb_path
        self.pubsub = f'{zmq_pubsub_server_address}:{zmq_pubsub_server_port}'
        # On the address of the strategy service: the two are reached from the same places.
        self.address, self.port = zmq_strategy_rpc_server_address, zmq_trigger_rpc_server_port
        self.clock: Callable[[], float] = time.time
        self.workers = {source: ThreadPoolExecutor(1, f'trigger-{source}') for source in ('logs', 'prices', 'sdk')}
        self.book: TriggerBook
        self.feed: Any = None
        self.mmr: Any = None
        self.logs = {SIGNAL: path_of(duckdb_path), ORDER: os.path.realpath(os.path.expanduser(duckdb_path)) + '.execution.sqlite3'}
        self.opened: Dict[str, sqlite3.Connection] = {}
        self.trouble: Dict[str, str] = {}                            # what cannot be watched just now, by source
        self.failing_since: Dict[str, float] = {}
        self.read_to: Dict[str, float] = {}                          # kind -> when all there was of it had been read
        self.trader_at: Optional[float] = None                       # when trader_service last said that it hears from IB
        self.orders_at: Optional[float] = None                       # and that all it had heard of its orders is written down
        self.prices: Deque[Tuple[int, Dict[str, Any]]] = collections.deque()             # that the loop has not looked at yet
        self.prices_lock = threading.Lock()
        self.instruments: Dict[int, Dict[str, Any]] = {}             # as the catalogue has them
        self.opened_at = 0.0
        self.lit_at: Dict[int, float] = {}                           # conId -> up to when it is known that its price was to be seen
        self.not_there: Dict[int, float] = {}                        # conId -> not asked of the catalogue again before
        self.pairs: Dict[int, str] = {}                              # conId -> the whole name of a currency pair, of which the logs have one half
        self.away: Set[str] = {PRICE, POSITION}                      # kinds that nobody can look at just now: until trader_service has said that it hears from IB
        self.has_read_logs = False                                   # once: what they have from the time that this was not running comes before the moments of a clock

    # ── start and loop ───────────────────────────────────────────────────────

    async def open(self, mmr: Any = None, feed: Any = None) -> None:
        from trader.sdk import MMR
        self.loop = asyncio.get_running_loop()
        self.something, self.registering = asyncio.Event(), asyncio.Lock()
        self.book = TriggerBook(os.path.join(os.path.dirname(os.path.expanduser(self.duckdb_path)), 'triggers.sqlite'))

        def connected() -> Any:
            sdk = MMR(timeout=10).connect()                          # it runs a loop of its own: not on this thread
            # What a person types at `mmr` is typed here: the same questions are asked of it.
            sdk.numeric_symbol_guard = sdk.chain_lookup_guard = True
            return sdk
        self.mmr = mmr or await self._on('sdk', connected)           # it need not answer yet: each question asks again
        self.book.away, self.book.fate, self.opened_at = self.away, self._fate, self.clock()
        for each in self.book.active():
            self.pairs.update({conid: pair for pair, conid in each.spec.get('pairs', {}).items()})
            self.pairs.update({listing['conId']: name for listing in each.spec['listings'].values() for name in [instrument_of(listing)['symbol']] if listing['contract'].get('secType') == 'CASH'})
        self.feed = feed or PriceFeed(await self._on('prices', connected), self.pubsub, self._price)

    async def run(self) -> None:
        await self.open()
        server = RPCServer(instance=TriggerServiceApi(self), zmq_rpc_server_address=self.address, zmq_rpc_server_port=self.port)
        await server.serve()
        logging.info('trigger_service answers on %s:%s; %s trigger(s) are active', self.address, self.port, len(self.book.active()))
        await self._try('trader_service', 5.0, self.ask_trader)          # what a price did while this was not running is not known: that comes before what the logs have
        try:
            await asyncio.gather(self._every(0.5, 'logs', self.read_logs),
                                 self._every(5.0, 'trader_service', self.ask_trader),
                                 self._every(1.0, 'time', self.pass_time), self._every(15.0, 'holdings', self.read_holdings), self._every(30.0, 'prices', self.keep_streams))
        finally:
            server.close()
            self.feed.stop()
            self.book.close()

    async def _every(self, seconds: float, what: str, step: Callable[[], Awaitable[Any]]) -> None:
        """Again and again. A source that fails is trouble once it has failed for ten seconds."""
        while True:
            await self._try(what, seconds, step)
            await asyncio.sleep(seconds)

    async def _try(self, what: str, seconds: float, step: Callable[[], Awaitable[Any]]) -> None:
        try:
            await step()
            self.failing_since.pop(what, None)
            if self.trouble.pop(what, None):
                logging.info('triggers: %s can be read again', what)
        except Exception as ex:
            since = self.failing_since.setdefault(what, self.loop.time())
            if self.loop.time() - since >= self.TROUBLE_AFTER_S or seconds >= self.TROUBLE_AFTER_S:
                if what not in self.trouble:
                    logging.warning('triggers: %s cannot be read (%s: %s); triggers on it wait', what, type(ex).__name__, ex)
                self.trouble[what] = f'{type(ex).__name__}: {ex}'

    async def _on(self, source: str, call: Callable, *args: Any, **kwargs: Any) -> Any:
        return await self.loop.run_in_executor(self.workers[source], functools.partial(call, *args, **kwargs))

    def _asked(self, *kinds: str) -> List[Trigger]:
        return [each for each in self.book.active() if not each.kinds.isdisjoint(kinds)]

    def _fired(self, names: List[str]) -> None:
        if names:
            logging.info('triggers: fired: %s', ', '.join(names))
            self.something.set()

    # ── the sources ──────────────────────────────────────────────────────────

    def _price(self, conid: int, quote: Dict[str, Any]) -> None:
        """From the listener's thread. All of them wait in one row, in the order in which they came: what one instrument does before
        or after another is what a condition can be about."""
        with self.prices_lock:
            nobody_comes = not self.prices
            self.prices.append((conid, quote))
            self._bounded()
        if nobody_comes:
            self.loop.call_soon_threadsafe(self._look_at_prices)

    def _bounded(self) -> None:
        """A selection would make up a move or a sequence that there was not. Of minutes of prices the oldest is given up, and that is said."""
        while len(self.prices) > PRICES_AT_ONCE:
            self.prices.popleft()
            self.away.add(PRICE)
            self.trouble['prices that were not looked at'] = 'they came faster than they could be: a level that was reached for a moment may have been missed'

    def _look_at_prices(self) -> None:
        with self.prices_lock:
            turns = [self.prices.popleft() for _ in range(min(PRICES_IN_A_ROW, len(self.prices)))]
        for number, (conid, quote) in enumerate(turns):
            try:
                self.price(conid, quote)
                self.trouble.pop('what is found', None)
            except Exception as ex:                 # it is looked at again, and those after it: a level that was reached is not forgotten
                if 'what is found' not in self.trouble:
                    logging.warning('triggers: what a price means cannot be written down (%s: %s)', type(ex).__name__, ex)
                self.trouble['what is found'] = f'{type(ex).__name__}: {ex}'
                with self.prices_lock:
                    self.prices.extendleft(reversed(turns[number:]))
                    self._bounded()
                self.loop.call_later(1.0, self._look_at_prices)
                return
        if self.prices:                                      # the others of this loop get their turn in between
            self.loop.call_soon(self._look_at_prices)

    def price(self, conid: int, quote: Dict[str, Any]) -> None:
        listing = next((each for trigger in self._asked(PRICE) for each in trigger.spec['listings'].values() if each['conId'] == conid), None)
        if listing is not None:
            if conid in self.book.dark:     # it was there all the time, or it is again
                self._is_lit(conid, quote['at'], self.TROUBLE_AFTER_S)
            self.lit_at[conid] = max(self.lit_at.get(conid, -math.inf), quote['at'])
            self._fired(self.book.level(quote['at'], conid, PRICE, quote['price'], {
                'kind': PRICE, 'conid': conid, **quote, 'instrument': instrument_of(listing)}, now=self.clock()))

    async def ask_trader(self) -> None:
        """Does it hear from IB? While it does not, no order ends and no price moves for anybody here to see: that
        nothing came then says nothing."""
        if not self._asked(ORDER, PRICE, POSITION):
            return
        began = self.clock()
        try:
            stated, all_written = await self._on('sdk', self.mmr.link_to_ib)
            if stated:
                raise ConnectionError(stated)
        except Exception:
            self.away |= {PRICE, POSITION}
            raise
        first, self.trader_at = self.trader_at is None, began
        for kind in [each for each in self.away if not self._in_trouble(each)]:
            self.book.missed(kind, began, at_least=1.0 if first else 0.0)        # a trigger that was set just now has missed nothing by our not having asked yet
            self.away.discard(kind)
        if all_written:                     # what it had heard of its orders by then is in the log
            self.orders_at = began

    def _in_trouble(self, kind: str) -> bool:
        """(A price that cannot be had is no trouble of the others: ``keep_streams``.)"""
        return kind == POSITION and any(what in self.trouble for what in ('holdings', 'the day of a holding'))

    async def _prices_first(self) -> bool:
        """What waits is looked at before anything that is judged by it: a time that passes, a signal "while" a price is under a level."""
        for _ in range(PRICES_AT_ONCE // PRICES_IN_A_ROW):
            if not self.prices or 'what is found' in self.trouble:
                break
            self._look_at_prices()
            await asyncio.sleep(0)
        return not self.prices

    async def pass_time(self) -> None:
        if not self.has_read_logs or not await self._prices_first():
            return
        now = self.clock()
        self.away |= {kind for kind in (PRICE, POSITION) if self._in_trouble(kind)}
        if self.trader_at is not None and PRICE not in self.away:
            self.read_to[PRICE] = min(now, self.trader_at)
        self._fired(self.book.tick(now, self.read_to))
        self.something.set()                # a batch may have become ready

    def _log(self, kind: str) -> sqlite3.Connection:
        if kind not in self.opened:
            if not os.path.exists(self.logs[kind]):
                raise FileNotFoundError(f'{self.logs[kind]} is not there: has {"strategy_service" if kind == SIGNAL else "trader_service"} started?')
            self.opened[kind] = sqlite3.connect(self.logs[kind], timeout=0.5, check_same_thread=False, isolation_level=None)
            self.opened[kind].execute('PRAGMA query_only = ON')
        return self.opened[kind]

    def _rows_after(self, kind: str, number: int) -> List[Tuple[Any, ...]]:
        try:
            return [tuple(row) for row in self._log(kind).execute(_LOGS[kind][0], [number, EVENTS_AT_ONCE])]
        except sqlite3.Error:
            self.opened.pop(kind).close()
            raise

    def _newest(self, kind: str) -> int:
        try:
            return int(self._log(kind).execute(_LOGS[kind][1]).fetchone()[0] or 0)
        except FileNotFoundError:
            return 0                        # nothing was ever written; what is written later counts
        except sqlite3.OperationalError as ex:
            self.opened.pop(kind).close()
            if 'no such table' in str(ex):  # the file is a moment old
                return 0
            raise

    def _not_over(self, leaves: List[conditions.Leaf], pairs: Dict[int, str], newest: int) -> List[str]:
        """``ValueError`` where all that the log has under the number of an order has ended: it does not come again, and "not filled yet" would
        be untrue. Where one goes on, which has ended is only said."""
        notes = []
        for leaf in leaves:
            if leaf.order_id is None:
                continue
            try:
                over, all_of_them = _ended([row for row in self._log(ORDER).execute(_OF_A_NUMBER, [leaf.order_id]) if row[0] <= newest], leaf, pairs)
            except FileNotFoundError:                        # no order was ever written down
                continue
            except (ValueError, KeyError, TypeError, AttributeError) as ex:
                notes.append(f'what the journal says of order {leaf.order_id} cannot be read ({ex})')
                continue
            if over:
                event = max(over)[1]
                says = f'was {event["kind"]} at {dt.datetime.fromtimestamp(event["at"]):%H:%M:%S on %d %b %Y} ({event["action"]} {event["symbol"]})'
                if all_of_them:
                    raise ValueError(f'order {leaf.order_id} is over: it {says}. Nothing more comes of it. If you mean another one: state its symbol, or leave the number out')
                notes.append(f'another order {leaf.order_id} {says}: if you mean that one, nothing more comes of it')
        return notes

    def _fate(self, trigger: Trigger, leaves: List[conditions.Leaf], at: float) -> List[Dict[str, Any]]:
        """What had become by then of the orders that a silence is about, by their numbers, where all of them had ended: a cancelled order is not filled any more. The
        journal is asked when it is to be told, as it is when a trigger is set: nothing is kept of it, and what is not certain has not ended."""
        if not leaves or any(leaf.kind != ORDER or leaf.order_id is None for leaf in leaves):
            return []
        fates: Dict[int, Dict[str, Any]] = {}
        try:
            with contextlib.closing(sqlite3.connect(self.logs[ORDER], timeout=0.5)) as log:
                log.execute('PRAGMA query_only = ON')
                for leaf in leaves:
                    over, all_of_them = _ended(log.execute(_OF_A_NUMBER, [leaf.order_id]).fetchall(), leaf, self.pairs, at)
                    since = {row: event for row, event in over if row > trigger.since.get(ORDER, 0)}         # what had ended when it was set was not what was meant
                    if not all_of_them or not since:
                        return []
                    fates.update({row: {'order_id': leaf.order_id, 'action': event['action'], 'symbol': event['symbol'], 'was': event['kind'], 'at': event['at']} for row, event in since.items()})
        except (sqlite3.Error, ValueError, KeyError, TypeError, AttributeError) as ex:         # a row that cannot be read may be of this order
            logging.warning('triggers: what became of the orders of %s is not known (%s): it goes on being watched', trigger.name, ex)
            return []
        return [fates[row] for row in sorted(fates)]

    def _complete(self) -> float:
        """Up to when the strategy service says that the log of signals has all of them."""
        row = self._log(SIGNAL).execute('SELECT up_to FROM complete').fetchone()
        return float(row[0]) if row else 0.0

    async def read_logs(self) -> None:
        """All that is new in both logs. The book puts it in the order in which it happened once it has all: after a restart there are hours
        of each. Only then is it known what did not happen, and only up to where a log is complete: the strategy service says it of the
        signals, trader_service of what becomes of orders."""
        try:
            unread = {''}
            while unread:
                logs: Dict[str, _Rows] = {}
                for kind, what in _SOURCES.items():
                    await self._try(what, 0.5, functools.partial(self._read_log, kind, logs))
                unread = {kind for kind, log in logs.items() if log.has_more}
                failed = {kind for kind in _SOURCES if kind not in logs and self._asked(kind)}
                if any(log.rows for log in logs.values()) and not await self._prices_first():
                    return                          # what cannot be written down now is read again
                if any(log.rows for log in logs.values()) or self.book.unread != unread | failed:
                    self._fired(self.book.rows([row for log in logs.values() for row in log.rows], {kind: log.rows[-1][2] for kind, log in logs.items() if log.rows}, unread | failed, self.clock()))
                await asyncio.sleep(0)              # whoever waits for an answer, or says that it is there, gets a turn
            self.read_to.update({kind: log.read_to for kind, log in logs.items() if log.read_to is not None})
        finally:
            self.has_read_logs = True

    async def _read_log(self, kind: str, logs: Dict[str, _Rows]) -> None:
        asking = self._asked(kind)
        if not asking:
            return
        began = self.clock()
        complete = await self._on('logs', self._complete) if kind == SIGNAL else self.orders_at
        after = max(self.book.place(kind) or 0, min(trigger.since.get(kind, 0) for trigger in asking))
        rows = await self._on('logs', self._rows_after, kind, after)
        if not rows and after > (newest := await self._on('logs', self._newest, kind)):
            logging.warning('triggers: the log of %ss ends at %s and was read to %s: another one was put in its place, and is read from its end', kind, newest, after)
            self.book.set_place(kind, newest)
            for trigger in asking:
                trigger.since[kind] = min(trigger.since.get(kind, 0), newest)
        read, at = [], -math.inf
        for number, *row in rows:
            event = self._parsed(kind, number, *row)
            at = event['at'] if event and 'at' in event else at           # when it was, and not when it was heard of
            read.append((at, kind, number, event, self.pairs.get(event['conid'], '') if event and 'conid' in event else ''))
        logs[kind] = _Rows(read, len(rows) == EVENTS_AT_ONCE, None if complete is None else min(began, complete))
        if kind == SIGNAL and began - (complete or 0.0) > 30:
            raise ConnectionError(f'strategy_service has said nothing since {dt.datetime.fromtimestamp(complete or 0.0):%d %b %H:%M:%S}: signals are known up to then')

    @staticmethod
    def _parsed(kind: str, number: int, payload: str, executed: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """The event of a row, ``{'lost': how many}``, or None: one that no trigger is about, or that cannot be read, which does not stand in the way of those after it."""
        try:
            if kind == SIGNAL and (said := json.loads(payload)).get('event_type') == LOST:
                logging.warning('triggers: %s signal(s) could not be written down by strategy_service', said['count'])
                return {'lost': int(said['count'])}
            return recorded_event(payload, executed)
        except (ValueError, KeyError, TypeError, AttributeError) as ex:
            logging.warning('triggers: row %s of the log of %ss cannot be read (%s: %s)', number, kind, type(ex).__name__, ex)
            return None

    async def read_holdings(self) -> Dict[Tuple[int, str], float]:
        """``{(conId, symbol): the day's result in percent}``."""
        days: Dict[Tuple[int, str], float] = {}
        if not self._asked(POSITION):
            return days
        def held() -> list:
            # What trader_service remembers can be sold already, or another account's: what the positions read does not report is left out.
            frame = self.mmr.portfolio()
            return [] if frame is None or frame.empty else [
                row for row, unconfirmed in zip(frame.to_dict('records'), self.mmr.unconfirmed_portfolio_rows(frame)) if not unconfirmed]
        began, rows, unknown = self.clock(), await self._on('sdk', held), []
        for row in rows:
            result = day_result_pct(row)
            if not row.get('position'):
                continue
            if result is None or result != result:
                unknown.append(str(row['symbol']))
                continue
            conid, symbol = int(row['conId']), str(row['symbol']) + (str(row.get('currency') or '') if row.get('secType') == 'CASH' else '')
            days[conid, symbol] = result
            self._fired(self.book.level(self.clock(), conid, POSITION, result, {
                'kind': POSITION, 'conid': conid, 'symbol': symbol, 'position': row['position'], 'day_pct': round(result, 2),
                'day_result': row['dailyPNL'], 'market_price': row.get('mktPrice'), 'currency': row.get('currency'), 'instrument': {
                    'symbol': symbol, 'conId': conid, 'type': row.get('secType') or 'not known', 'currency': row.get('currency'), 'quoted_in': 'not known'}}))
        if unknown:
            self.trouble['the day of a holding'] = f'IB states no result of the day for {", ".join(unknown[:20])}'
        else:
            self.trouble.pop('the day of a holding', None)
            self.book.held({conid for conid, _symbol in days}, began)
            if self.trader_at is not None and POSITION not in self.away:      # without IB no holding is where it was, and an empty answer says nothing
                self.read_to[POSITION] = min(began, self.trader_at)
        return days

    def _contracts(self) -> Dict[int, Contract]:
        return {listing['conId']: Contract(**listing['contract']) for each in self._asked(PRICE) for listing in each.spec['listings'].values()}

    async def keep_streams(self) -> None:
        """The streams that the triggers need are open, and no others. One that cannot be had holds up what is about its instrument and nothing else."""
        async with self.registering:
            await self._release_the_rest()
            needed, began = self._contracts(), self.clock()
            try:
                failed = dict(await self._on('prices', self.feed.renew))
            except Exception as ex:
                failed = {conid: f'{type(ex).__name__}: {ex}' for conid in needed}
            for conid in set(needed) - set(self.feed.wanted) - set(failed):
                try:
                    await self._on('prices', self.feed.want, needed[conid])
                except Exception as ex:
                    failed[conid] = f'{type(ex).__name__}: {ex}'
            for conid in needed:
                if conid not in failed:
                    if conid in self.book.dark:
                        self._is_lit(conid, self.clock())
                    self.lit_at[conid] = max(self.lit_at.get(conid, -math.inf), began)
                elif self.lit_at.get(conid, -math.inf) < began:
                    self.book.dark.add(conid)
        if failed:
            raise ConnectionError('; '.join(f'{needed[conid].symbol if conid in needed else conid}: {why}' for conid, why in failed.items()))

    def _is_lit(self, conid: int, at: float, at_least: float = 0.0) -> None:
        """Its price is to be seen again. For how long it was not is written down: a renewal that fails while the prices go on coming says nothing."""
        since = self.lit_at.get(conid, self.opened_at)
        self.book.lit(conid, since if at - since > at_least else None, at)

    async def _release_the_rest(self) -> None:
        needed = set(self._contracts())
        for conid in (set(self.feed.wanted) | set(self.lit_at) | self.book.dark) - needed:
            self.lit_at.pop(conid, None)
            self.book.dark.discard(conid)
            if conid in self.feed.wanted:
                await self._on('prices', self.feed.release, conid)

    # ── registering ──────────────────────────────────────────────────────────

    @staticmethod
    def _counts_from(trigger: Any, leaf: conditions.Leaf, now: float) -> Optional[float]:
        """The price that a move counts from now; None if it will count from the next one. Of the last ten minutes the highest may be over: it is dropped when
        the next price comes, and that may be later."""
        if not leaf.within:
            return trigger.watched.get(str(leaf.index))
        return next((price for at, price in trigger.windows.get(str(leaf.index), ()) if at >= now - leaf.within), None)

    async def register(self, agent: str, name: str, spec: dict) -> dict:
        """Register a trigger. What it watches is resolved and looked at first: a ticker that means two
        listings is refused here, and the answer says where each price stands now."""
        agent, name = named(agent, 'an agent'), named(name, "a trigger's name")
        tree = conditions.parse(spec.get('when'))
        leaves, notes = conditions.leaves(tree), []
        async with self.registering:
            listings, found = {}, {}
            for leaf in leaves:
                if leaf.kind == PRICE:                       # what is named alike is one instrument, and asked for once: both ways of a move
                    if (alike := (leaf.subject, leaf.listing)) not in found:
                        found[alike] = await self._on('sdk', self._listing, leaf)
                    listings[str(leaf.index)] = found[alike]
            conditions.check_instruments(tree, {int(index): listing['conId'] for index, listing in listings.items()})
            watched = {listing['conId']: Contract(**listing['contract']) for listing in listings.values()}
            if watched:
                await self._release_the_rest()
                self._has_room_for(set(watched) | set(self._contracts()))
            pairs = await self._on('sdk', self._pairs_named, leaves)
            while True:
                since = {kind: await self._on('logs', self._newest, kind) for kind in (SIGNAL, ORDER) if any(leaf.kind == kind for leaf in leaves)}
                ended = await self._on('logs', self._not_over, leaves, {conid: pair for pair, conid in pairs.items()}, since[ORDER]) if ORDER in since else []
                if all((self.book.place(kind) or 0) <= newest for kind, newest in since.items()):
                    break                           # and nobody read on for another trigger meanwhile: this one would never see those rows
            notes += ended
            trigger = self.book.add(agent, name, {**spec, 'listings': listings, 'pairs': pairs}, self.clock(), since)
            for conid, contract in watched.items():
                if conid not in self.feed.wanted:
                    try:
                        await self._on('prices', self.feed.want, contract)
                        self.lit_at[conid] = max(self.lit_at.get(conid, -math.inf), self.clock())
                    except Exception as ex:
                        self.book.dark.add(conid)
                        notes.append(f'the price of {name_of(contract)} cannot be streamed ({ex}): it is asked for again every 30 s')
        if self.away & trigger.kinds:                        # nobody had asked for a price yet: ask now, and not in five seconds
            with contextlib.suppress(Exception):
                await self.ask_trader()
        notes += await self._where_it_stands(trigger)
        patterns = [leaf.subject for leaf in leaves if leaf.kind == SIGNAL]
        if patterns:
            notes += await self._on('sdk', self._strategies_named, patterns)
        return {'trigger': trigger.name, 'agent': trigger.agent, 'expires_at': trigger.expires_at, 'when_busy': trigger.spec['when_busy'],
                'cooldown_s': trigger.spec['cooldown_s'], 'notes': notes}

    def _has_room_for(self, needed: Set[int]) -> None:
        """What is open counts until it has ended: a stream whose release was not confirmed runs for up to two minutes more."""
        streams = needed | self.feed.open()
        if len(streams) > MAX_STREAMS:
            raise ValueError(f'{len(streams)} prices would be watched, and {MAX_STREAMS} is the most: IB\'s market-data lines are for strategies and '
                             'holdings first. Remove a trigger, or watch signals or holdings'
                             + ('. Some of them are ending: try again in two minutes' if len(needed) <= MAX_STREAMS else ''))

    def _listing(self, leaf: conditions.Leaf) -> Dict[str, Any]:
        hints = dict(leaf.listing)
        kind, month = hints.pop('sectype', '').upper(), hints.pop('expiration', '')
        symbol, exchange, currency = leaf.subject.upper(), hints.get('exchange', ''), hints.get('currency', '')
        multiplier = hints.pop('multiplier', '')
        if kind == 'CASH':
            return self._pair(symbol.replace('/', '') if len(symbol) > 3 else symbol + (currency or 'USD'), currency)
        asked: Any = symbol
        if month:
            asked, kind = self.mmr.future_contract(symbol, month, exchange=exchange, currency=currency, multiplier=multiplier).conId, 'FUT'
        try:
            contract = self.mmr._resolve_contract(asked, sec_type=kind or 'STK', exchange=exchange, currency=currency)
        except ValueError as ex:
            if kind or 'not resolve' not in str(ex):
                raise
            raise ValueError(f'{ex}. It was looked for as a share: a pair says "sectype": "CASH", an index "IND", a future "FUT" and its "expiration", like "2027-03"'
                             ' (--sectype and --expiration for a --price)') from ex
        return {'conId': contract.conId, 'contract': contract_record(contract), 'quoted_in': self._quoted_in(contract)}

    def _pair(self, pair: str, currency: str) -> Dict[str, Any]:
        """Asked by its whole name: of its first half alone the dollar knows nothing (USDJPY)."""
        if len(pair) != 6:
            raise ValueError(f'a currency pair is six letters, like EURUSD, and not {pair!r}')
        if currency not in ('', pair[3:]):
            raise ValueError(f'the currency of {pair} is {pair[3:]}, its second half, and not {currency}: leave it out')
        try:
            contract = self.mmr._resolve_contract(pair, sec_type='CASH', currency=pair[3:])
        except ValueError as ex:
            raise ValueError(f'{ex}. IB lists a pair one way round: is it {pair[3:]}{pair[:3]}?') from ex
        if name_of(contract) != pair:
            raise ValueError(f'{pair} was asked for, and {name_of(contract)} answered')
        self.pairs[int(contract.conId)] = pair
        return {'conId': contract.conId, 'contract': contract_record(contract), 'quoted_in': self._quoted_in(contract)}

    def _pairs_named(self, leaves: List[conditions.Leaf]) -> Dict[str, int]:
        """The logs have `EUR` for EURGBP, and its conId. What is named like a pair and IB lists as one is told apart by that."""
        named_: Dict[str, int] = {}
        for leaf in leaves:
            pair = leaf.names_an_instrument.upper().replace('/', '')
            if leaf.kind != PRICE and len(pair) == 6 and {pair[:3], pair[3:]} <= CURRENCIES:
                named_[pair] = self._pair(pair, '')['conId']
        return named_

    def _quoted_in(self, contract: Any) -> str:
        """``USD``; ``1/100 GBP`` where IB quotes in pence; ``not known`` where it may and nobody could say."""
        magnifier = self.mmr._price_magnifier_of(contract)
        if magnifier != 1:
            return f'1/{magnifier:g} {contract.currency}'
        asked = may_be_magnified(getattr(contract, 'secType', ''), getattr(contract, 'currency', ''))
        return 'not known' if asked and contract.conId not in getattr(self.mmr, '_price_magnifiers', {}) else contract.currency

    def _strategies_named(self, patterns: List[str]) -> List[str]:
        try:
            frame = self.mmr.strategies()
            running = [] if frame.empty else [str(row['name']) for row in frame.to_dict('records') if row.get('state') == 'RUNNING']
        except Exception as ex:
            return [f'the strategies could not be listed ({ex})']
        silent = [pattern for pattern in patterns if not any(fnmatch.fnmatchcase(name, pattern) for name in running)]
        return [f'no running strategy is called {pattern!r}: there is no signal of it until one runs' for pattern in silent]

    async def _where_it_stands(self, trigger: Trigger) -> List[str]:
        """The first price of each instrument, waited for a few seconds, and what is true of it already."""
        prices = [leaf for leaf in trigger.leaves if leaf.kind == PRICE and not leaf.strictly]          # what ends one that stays is the same price once more
        stays = {begins: within for begins, within in trigger.ends.values()}
        until = self.loop.time() + 5.0
        while any(str(leaf.index) not in trigger.watched for leaf in prices) and self.loop.time() < until:
            await asyncio.sleep(0.1)
        notes, against = await self._which_are_there(trigger), conditions.stand_against(trigger.tree)
        for leaf in prices:
            listing = trigger.spec['listings'][str(leaf.index)]
            value, instrument = trigger.watched.get(str(leaf.index)), instrument_of(listing)
            what = f'{instrument["symbol"]} ({", ".join(str(part) for part in (instrument.get("exchange"), instrument["quoted_in"]) if part)})'
            data = self.feed.quotes.get(listing['conId'], {}).get('data')
            if value is None:
                notes.append(f'{what}: no price has come yet (is its market open, and has the account its data?)')
            elif leaf.index in trigger.states:
                notes.append(f'{what} is at {conditions.figure(value)}: {conditions.leaf_in_words(leaf)} is {"so" if conditions.is_there(leaf, value) else "not so"} now')
            elif conditions.is_there(leaf, value) and leaf.index not in against:
                notes.append(f'{what} is at {conditions.figure(value)}, {leaf.test} {conditions.figure(leaf.level)} already: '
                             + (f'the {stays[leaf.index]:g} s begin when it comes back there' if leaf.index in stays else 'it fires when it comes back there'))
            else:
                notes.append(f'{what} is at {conditions.figure(value)}')
            if leaf.test in conditions.MOVES and leaf.level < 0.05:
                notes.append(f'{conditions.figure(leaf.level)} is {conditions.figure(leaf.level)} percent, less than many a tick: half a percent is 0.5')
            if data:
                notes.append(f'{what}: IB sends {data} data, the account has no live data for it')
        for leaf in trigger.leaves:
            if leaf.kind == TIME:
                comes = trigger.watched.get(f'next:{leaf.index}')
                hours = clock.in_words(clock.read(leaf.subject), comes or 0)
                notes.append(f'{leaf.subject} is next {dt.datetime.fromtimestamp(comes or 0).astimezone().isoformat(timespec="seconds" if (comes or 0) % 60 else "minutes")}'
                             + (f' ({hours})' if hours else '') + (': after it expires' if (comes or 0) >= trigger.expires_at else ''))
                notes += clock.outside(clock.read(leaf.subject), comes or 0, min(trigger.expires_at, self.clock() + 14 * 86400))
        return list(dict.fromkeys(notes))

    async def _which_are_there(self, trigger: Trigger) -> List[str]:
        """The holdings that a trigger asks for and that have come to its level already: they are not told of."""
        leaves = [leaf for leaf in trigger.leaves if leaf.kind == POSITION and leaf.index not in trigger.states]
        if not leaves:
            return []
        try:
            days = await self.read_holdings()
        except Exception as ex:
            return [f'the holdings cannot be read ({type(ex).__name__}: {ex}): they are asked for again every 15 s']
        notes = []
        for leaf in leaves:
            asked = {symbol: day for (_conid, symbol), day in days.items() if leaf.subject == 'any' or symbol.upper() == leaf.subject.upper()}
            if not asked:
                notes.append(f'there is no holding of {leaf.subject}' if leaf.subject != 'any' else 'there is no holding with a result of the day')
            there = [f'{symbol} {day:+.1f}%' for symbol, day in asked.items() if conditions.is_there(leaf, day)]
            if there:
                notes.append(f'{", ".join(there)}: {"loses" if leaf.test == "loses_pct" else "gains"} {conditions.figure(leaf.level)}% already: fires when it comes back there')
        return notes

    async def unregister(self, agent: str, name: str) -> dict:
        trigger, untold = self.book.remove(agent, name)
        return {'trigger': trigger.name, 'agent': trigger.agent, 'fired': trigger.fired, 'signals_not_told': untold}

    # ── the inbox ────────────────────────────────────────────────────────────

    def _reads(self, agent: str, reader: str, comes: bool = False) -> str:
        """The agent, of whom ``reader`` is the one that takes the calls; ``ValueError`` when that is another."""
        agent, now = named(agent, 'an agent'), self.clock()
        self.book.reads(agent, reader, now + (RUNNER_HOLDS_S if reader.startswith('run:') else 0.0), now, comes)
        return agent

    async def hold(self, agent: str, reader: str, comes: bool = False) -> bool:
        """A runner comes, or is still there."""
        self._reads(agent, reader, comes)
        return True

    async def leave(self, agent: str, reader: str) -> bool:
        """It has ended, and nothing of it is left."""
        agent = self._reads(agent, reader)
        self.book.reads(agent, reader, self.clock(), self.clock(), comes=False)
        return True

    async def reads(self, agent: str, reader: str) -> bool:
        """Is it still this one that takes the calls? Asked before a call is handed on that took a while to prepare."""
        return self.book.reader(named(agent, 'an agent')) == reader

    async def begin(self, agent: str, call: int, reader: str) -> bool:
        """The runner that takes the calls will act on this one. False: that was done twice already."""
        return self.book.begin(self._reads(agent, reader), int(call), reader, self.clock())

    async def finish(self, agent: str, call: int, reader: str, outcome: str = '') -> bool:
        """The agent is done with this call."""
        self.book.done(self._reads(agent, reader), int(call), str(outcome or ''), self.clock())
        return True

    async def wait(self, agent: str, reader: str, done: Optional[int] = None, outcome: str = '', timeout_s: float = 0.0, new: bool = True) -> dict:
        """The next call of the agent, waited for at most ``timeout_s`` (25). ``done``: the call it is done with.
        ``new`` False: only one that was given before and is not done."""
        agent = self._reads(agent, reader, comes=not reader.startswith('run:'))
        if done is not None:
            self.book.done(agent, int(done), str(outcome or ''), self.clock())
        until = self.loop.time() + min(max(0.0, float(timeout_s)), MAX_WAIT_S)
        while True:
            self.something.clear()
            call, why = self.book.take(agent, self.clock(), reader, new) if self.book.reader(agent) == reader else (None, None)
            if call is not None:
                await self._name_instruments(call)              # meanwhile another reader may have come, and has been given it as well
            watching, waiting = [each.name for each in self.book.active(agent)], self.book.waiting(agent)
            answer = {'call': None, 'watching': watching, 'still_waiting': waiting, 'trouble': dict(self.trouble)}
            if self.book.reader(agent) != reader:
                return {**answer, 'why': f'another reader took the calls of {agent}: this one ends', 'replaced': True}
            if call is not None:
                return {**answer, **call}
            left = until - self.loop.time()
            if left <= 0 or not (watching or waiting):
                return {**answer, 'why': why, 'expired': self.book.expired_lately(agent, self.clock()), 'last_prices': self._last_prices(agent)}
            try:
                await asyncio.wait_for(self.something.wait(), min(left, 0.5))
            except asyncio.TimeoutError:
                pass

    def _last_prices(self, agent: str) -> List[Dict[str, Any]]:
        """Whether the prices of an agent's triggers are still coming, for one that is told of nothing."""
        now, conids = self.clock(), {listing['conId']: listing for each in self.book.active(agent) for listing in each.spec['listings'].values()}
        return [{'symbol': instrument_of(listing)['symbol'], 'price': quote.get('price'), 'seconds_ago': round(now - quote['at'], 1) if quote else None}
                for conid, listing in conids.items() for quote in (self.feed.quotes.get(conid, {}),)]

    async def _name_instruments(self, call: Dict[str, Any]) -> None:
        """The logs have a symbol and a conId, and `F` is a share and its options. What each is comes from the
        catalogue, now that somebody reads it, each asked for once; what it does not answer within a few seconds stays a conId."""
        def known(conid: int) -> Dict[str, Any]:
            rows = [row for row in self.mmr.resolve(conid, sec_type='') if row.conId == conid]
            return described(rows[0], self._quoted_in(rows[0])) if rows else {}
        events = [event for signal in call['signals'] for found in signal['found'] for event in found['events'] if event.get('conid')]
        until = self.loop.time() + 5.0
        for event in events:
            conid = event['conid']
            if event.get('instrument', {}).get('quoted_in', 'not known') != 'not known':
                continue
            if conid not in self.instruments and self.loop.time() >= self.not_there.get(conid, -math.inf) and self.loop.time() < until:
                self.not_there[conid] = self.loop.time() + NOT_THERE_S
                try:
                    found = await asyncio.wait_for(self._on('sdk', known, conid), until - self.loop.time())
                    if found:
                        self.instruments[conid] = found
                except Exception as ex:
                    self.not_there[conid] = self.loop.time() + 30.0
                    logging.info('triggers: what conId %s is could not be asked (%s: %s)', conid, type(ex).__name__, ex)
            if len(self.not_there) > 2000:                   # months of options
                self.not_there.clear(), self.instruments.clear()
            event['instrument'] = what = self.instruments.get(conid) or event.get('instrument') or {'conId': conid, 'type': 'not known', 'quoted_in': 'not known'}
            if event['kind'] == POSITION and event.get('market_price') is not None:
                event.update(in_the_unit_of_its_quotes(event['market_price'], what))

    async def listed(self, agent: Optional[str] = None, everything: bool = False) -> dict:
        agent = None if agent is None else named(agent, 'an agent')
        now, rows = self.clock(), self.book.listed(agent, everything)
        active = {(each.agent, each.name): each for each in self.book.active(agent)}
        for row in rows:
            trigger = active.get((row['agent'], row['name'])) if row['state'] == 'active' else None
            if trigger is None:
                continue
            row['prices'] = []
            row['times'] = [{'time': leaf.subject, 'next_at': trigger.watched.get(f'next:{leaf.index}')} for leaf in trigger.leaves if leaf.kind == TIME]
            for leaf in trigger.leaves:
                if leaf.kind != PRICE or leaf.strictly:      # that ends one that stays: the same price once more
                    continue
                listing = trigger.spec['listings'][str(leaf.index)]
                quote = self.feed.quotes.get(listing['conId'], {})
                row['prices'].append({'instrument': instrument_of(listing), 'price': quote.get('price'), 'data': quote.get('data', 'live') if quote else None,
                                      'seconds_ago': round(now - quote['at'], 1) if quote else None,
                                      **({'moves_from': self._counts_from(trigger, leaf, now), 'counts': leaf.test.removesuffix('_pct')} if leaf.test in conditions.MOVES else {})})
        agents = sorted({row['agent'] for row in rows} | ({agent} if agent else set()))
        return {'triggers': rows, 'trouble': dict(self.trouble),
                'agents': {each: {**self.book.limits(each), 'waiting': self.book.waiting(each)} for each in agents}}

    async def calls(self, agent: Optional[str] = None, limit: int = 20) -> list:
        return self.book.calls(None if agent is None else named(agent, 'an agent'), max(1, min(int(limit), 500)))

    async def limit(self, agent: str, max_per_day: Optional[int] = None, min_gap_s: Optional[float] = None) -> dict:
        return self.book.limits(agent, max_per_day, min_gap_s)
