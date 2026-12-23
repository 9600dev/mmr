"""trigger_service: watches what the registered triggers ask for and answers those who wait for them.

A side service. It places no order and no trading service waits for it: prices come from
trader_service's broadcast, signals and orders from the event log (read within a second of its
changing, and only while a trigger asks for them), holdings from the portfolio every 15 seconds.
When it is down no trigger fires and nothing else changes; what the event log gained meanwhile is
read when it is back. Each source has a thread and a connection of its own: one that hangs does
not hold up another.
"""

from __future__ import annotations

import asyncio
import collections
import fnmatch
import functools
import json
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Awaitable, Callable, Deque, Dict, List, Optional, Tuple

from ib_async.contract import Contract

from trader.messaging.clientserver import RPCServer
from trader.messaging.trigger_service_api import TriggerServiceApi
from trader.triggers import conditions
from trader.triggers.book import Trigger, TriggerBook, named
from trader.triggers.conditions import ORDER, POSITION, PRICE, SIGNAL
from trader.triggers.feed import PriceFeed, contract_record, name_of

DEFAULT_PORT = 42007
MAX_STREAMS = 30                     # IB gives about 100 market-data lines, and strategies and holdings need theirs
EVENTS_AT_ONCE = 500
PRICES_AT_ONCE = 200                 # of one instrument that wait for this loop; beyond, the oldest are not looked at
MAX_WAIT_S = 25.0                    # of one request; the command asks again
RUNNER_HOLDS_S = 60.0                # the most a runner can say it is still there without saying it again
_EVENTS = {'SIGNAL': SIGNAL, 'ORDER_FILLED': 'filled', 'ORDER_CANCELLED': 'cancelled', 'ORDER_REJECTED': 'rejected'}


def recorded_event(row: Tuple) -> Tuple[float, int, Dict[str, Any]]:
    """``(when, conId, event)`` of a row of the event log. Its time is the wall clock of this machine. A row
    ORDER_FILLED is one EXECUTION: the order is filled when nothing of it is left."""
    _number, kind, at, owner, conid, symbol, action, quantity, price, order_id, probability, metadata = row
    try:
        said = json.loads(metadata) if metadata else None
    except ValueError:
        said = None
    more = said if isinstance(said, dict) else {}
    event = {'kind': _EVENTS[kind], 'strategy': str(owner or '').split('|')[0], 'symbol': symbol or '', 'conid': conid,
             'action': str(action or '').replace('Action.', ''), 'price': price or None, 'currency': more.get('currency')}
    if event['kind'] == SIGNAL:
        event['probability'] = probability
    else:
        left = more.get('remaining')
        event.update(order_id=order_id, quantity=quantity, filled_in_all=more.get('cumulative_filled'), left=left, status=more.get('status'))
        if event['kind'] == 'filled' and not (left == 0 or (left is None and more.get('status') == 'Filled')):
            event['kind'] = 'partly_filled'
    return at.timestamp(), int(conid or 0), event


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


def instrument_of(listing: Dict[str, Any]) -> Dict[str, Any]:
    return described(Contract(**listing['contract']), listing['quoted_in'])


class TriggerService:

    TROUBLE_AFTER_S = 10.0

    def __init__(self, duckdb_path: str, zmq_pubsub_server_address: str = 'tcp://127.0.0.1', zmq_pubsub_server_port: int = 42002,
                 zmq_strategy_rpc_server_address: str = 'tcp://127.0.0.1', zmq_trigger_rpc_server_port: int = DEFAULT_PORT):
        self.duckdb_path = duckdb_path
        self.pubsub = f'{zmq_pubsub_server_address}:{zmq_pubsub_server_port}'
        # On the address of the strategy service: the two are reached from the same places.
        self.address, self.port = zmq_strategy_rpc_server_address, zmq_trigger_rpc_server_port
        self.clock: Callable[[], float] = time.time
        self.workers = {source: ThreadPoolExecutor(1, f'trigger-{source}') for source in ('log', 'prices', 'sdk')}
        self.book: TriggerBook
        self.feed: Any = None
        self.mmr: Any = None
        self.log: Any = None                                         # reads the trading database, and never writes it
        self.trouble: Dict[str, str] = {}                            # what cannot be watched just now, by source
        self.log_state: Any = None                                   # of the event log's file, when it was last read to its end
        self.log_read_at: Optional[float] = None                     # ... and when that was
        self.readers: Dict[str, Tuple[str, float]] = {}              # agent -> who takes its calls, and until when nobody else may
        self.prices: Dict[int, Deque[Dict[str, Any]]] = {}           # that wait for the loop
        self.instruments: Dict[int, Dict[str, Any]] = {}             # as the catalogue has them

    # ── start and loop ───────────────────────────────────────────────────────

    async def open(self, mmr: Any = None, feed: Any = None, log: Any = None) -> None:
        from trader.data.duckdb_store import DuckDBConnection
        from trader.sdk import MMR
        self.loop = asyncio.get_running_loop()
        self.something, self.registering = asyncio.Event(), asyncio.Lock()
        self.book = TriggerBook(os.path.join(os.path.dirname(self.duckdb_path), 'triggers.sqlite'))

        def connected() -> Any:
            sdk = MMR(timeout=10).connect()                          # it runs a loop of its own: not on this thread
            # What a person types at `mmr` is typed here: the same questions are asked of it.
            sdk.numeric_symbol_guard = sdk.chain_lookup_guard = True
            return sdk
        self.mmr = mmr or await self._on('sdk', connected)           # it need not answer yet: each question asks again
        self.log = log or DuckDBConnection.get_instance(self.duckdb_path)
        self.feed = feed or PriceFeed(await self._on('prices', connected), self.pubsub, self._price)

    async def run(self) -> None:
        await self.open()
        server = RPCServer(instance=TriggerServiceApi(self), zmq_rpc_server_address=self.address, zmq_rpc_server_port=self.port)
        await server.serve()
        logging.info('trigger_service answers on %s:%s; %s trigger(s) are active', self.address, self.port, len(self.book.active()))
        try:
            await asyncio.gather(self._every(1.0, 'the event log', self.read_events), self._every(1.0, 'time', self.pass_time),
                                 self._every(15.0, 'holdings', self.read_holdings), self._every(30.0, 'prices', self.keep_streams))
        finally:
            server.close()
            self.feed.stop()
            self.book.close()

    async def _every(self, seconds: float, what: str, step: Callable[[], Awaitable[None]]) -> None:
        """Again and again. A source that fails is trouble once it has failed for ten seconds: a database
        that is busy for one is read a second later, and nothing is lost."""
        failing_since: Optional[float] = None
        while True:
            try:
                await step()
                failing_since = None
                if self.trouble.pop(what, None):
                    logging.info('triggers: %s can be read again', what)
            except Exception as ex:
                failing_since = failing_since if failing_since is not None else self.loop.time()
                if self.loop.time() - failing_since >= self.TROUBLE_AFTER_S or seconds >= self.TROUBLE_AFTER_S:
                    if what not in self.trouble:
                        logging.warning('triggers: %s cannot be read (%s: %s); triggers on it wait', what, type(ex).__name__, ex)
                    self.trouble[what] = f'{type(ex).__name__}: {ex}'
            await asyncio.sleep(seconds)

    async def _on(self, source: str, call: Callable, *args: Any, **kwargs: Any) -> Any:
        return await self.loop.run_in_executor(self.workers[source], functools.partial(call, *args, **kwargs))

    def _asked(self, *kinds: str) -> List[Trigger]:
        return [each for each in self.book.active() if any(leaf.kind in kinds for leaf in each.leaves)]

    def _fired(self, names: List[str]) -> None:
        if names:
            logging.info('triggers: fired: %s', ', '.join(names))
            self.something.set()

    # ── the sources ──────────────────────────────────────────────────────────

    def _price(self, conid: int, quote: Dict[str, Any]) -> None:
        """From the listener's thread. At most ``PRICES_AT_ONCE`` of an instrument wait, whatever the market does."""
        waiting = self.prices.setdefault(conid, collections.deque(maxlen=PRICES_AT_ONCE))
        waiting.append(quote)
        if len(waiting) == 1:
            self.loop.call_soon_threadsafe(self._look_at_prices, conid)

    def _look_at_prices(self, conid: int) -> None:
        waiting = self.prices[conid]
        while waiting:
            quote = waiting[0]
            self.price(conid, quote)
            waiting.popleft()

    def price(self, conid: int, quote: Dict[str, Any]) -> None:
        listing = next((each for trigger in self._asked(PRICE) for each in trigger.spec['listings'].values() if each['conId'] == conid), None)
        if listing is not None:
            self._fired(self.book.level(self.clock(), conid, PRICE, quote['price'], {
                'kind': PRICE, 'conid': conid, **quote, 'instrument': instrument_of(listing)}))

    async def pass_time(self) -> None:
        self._fired(self.book.tick(self.clock(), self.log_read_at))
        self.something.set()                # a batch may have become ready

    async def read_events(self) -> None:
        """Only when the file has changed: while it is read, a writer - an exit's audit row, before the exit is
        sent - finds it locked and comes back 50 to 100 ms later. A read takes 20 ms."""
        asking = self._asked(SIGNAL, ORDER)
        if not asking:
            return
        began, state = self.clock(), self._log_state()
        if state is None or state != self.log_state:
            after = max(self.book.place('event log') or 0, min(trigger.since for trigger in asking))
            rows = await self._on('log', self._events_after, after)
            for row in rows:
                at, conid, event = recorded_event(row)
                self._fired(self.book.event(min(at, self.clock()), self.clock(), conid, event, place=row[0]))
            if len(rows) >= EVENTS_AT_ONCE:
                return                      # there is more, and until it is read nobody knows what did not happen
            self.log_state = state          # what was written since is another state of the file
        self.log_read_at = began

    def _log_state(self) -> Optional[Tuple]:
        """What the file system says of the event log; None when it says nothing."""
        states = []
        for path in (self.duckdb_path, f'{self.duckdb_path}.wal'):
            try:
                state = os.stat(path)
                states.append((state.st_mtime_ns, state.st_size, state.st_ino))
            except OSError:
                states.append(None)
        return tuple(states) if any(states) else None

    def _events_after(self, number: int) -> list:
        return self.log.read_report(
            'SELECT id, event_type, timestamp, strategy_name, conid, symbol, action, quantity, price, order_id, signal_probability, metadata '
            f'FROM trading_events WHERE id > ? AND event_type IN ({",".join("?" * len(_EVENTS))}) ORDER BY id LIMIT {EVENTS_AT_ONCE}',
            [number, *_EVENTS], max_wait_s=0.5)

    def _newest_event(self) -> int:
        return int(self.log.read_report('SELECT COALESCE(MAX(id), 0) FROM trading_events', max_wait_s=3.0)[0][0])

    async def read_holdings(self) -> None:
        if not self._asked(POSITION):
            return
        frame = await self._on('sdk', self.mmr.portfolio)
        for row in ([] if frame is None or frame.empty else frame.to_dict('records')):
            result = day_result_pct(row)
            if result is None or result != result or not row.get('position'):
                continue
            conid, said = int(row['conId']), {
                'kind': POSITION, 'conid': int(row['conId']), 'symbol': row['symbol'], 'position': row['position'], 'day_pct': round(result, 2),
                'day_result': row['dailyPNL'], 'market_price': row.get('mktPrice'), 'currency': row.get('currency'), 'instrument': {
                    name: value for name, value in {'symbol': row['symbol'], 'conId': int(row['conId']), 'type': row.get('secType'),
                                                    'currency': row.get('currency'), 'multiplier': row.get('multiplier')}.items() if value}}
            self._fired(self.book.level(self.clock(), conid, POSITION, result, said))

    def _contracts(self) -> Dict[int, Contract]:
        return {listing['conId']: Contract(**listing['contract']) for each in self._asked(PRICE) for listing in each.spec['listings'].values()}

    async def keep_streams(self) -> None:
        """The streams that the triggers need are open, and no others."""
        needed = self._contracts()
        for conid in set(self.feed.wanted) - set(needed):
            await self._on('prices', self.feed.release, conid)
        failed = await self._on('prices', self.feed.renew)
        for conid in set(needed) - set(self.feed.wanted):
            try:
                await self._on('prices', self.feed.want, needed[conid])
            except Exception as ex:
                failed[conid] = f'{type(ex).__name__}: {ex}'
        if failed:
            raise ConnectionError('; '.join(f'{needed[conid].symbol if conid in needed else conid}: {why}' for conid, why in failed.items()))

    # ── registering ──────────────────────────────────────────────────────────

    async def register(self, agent: str, name: str, spec: dict) -> dict:
        """Register a trigger. What it watches is resolved and looked at first: a ticker that means two
        listings is refused here, and the answer says where each price stands now."""
        named(agent, 'an agent'), named(name, "a trigger's name")
        leaves = conditions.leaves(conditions.parse(spec.get('when')))
        async with self.registering:
            listings = {str(leaf.index): await self._on('sdk', self._listing, leaf) for leaf in leaves if leaf.kind == PRICE}
            streams = {listing['conId'] for listing in listings.values()} | set(self._contracts())
            if len(streams) > MAX_STREAMS:
                raise ValueError(f'the active triggers would watch {len(streams)} prices, and {MAX_STREAMS} is the most: IB\'s market-data '
                                 'lines are for strategies and holdings first. Remove a trigger, or watch signals or holdings')
            since = await self._on('log', self._newest_event) if any(leaf.kind in (SIGNAL, ORDER) for leaf in leaves) else 0
            trigger = self.book.add(agent, name, {**spec, 'listings': listings}, self.clock(), since)
            self.log_state = None               # the next look at the log is a read
        notes = []
        for listing in {listing['conId']: listing for listing in listings.values()}.values():
            contract = Contract(**listing['contract'])
            if contract.conId not in self.feed.wanted:
                try:
                    await self._on('prices', self.feed.want, contract)
                except Exception as ex:
                    notes.append(f'the price of {name_of(contract)} cannot be streamed ({ex}): it is asked for again every 30 s')
        notes += await self._where_it_stands(trigger)
        patterns = [leaf.subject for leaf in leaves if leaf.kind == SIGNAL]
        if patterns:
            notes += await self._on('sdk', self._strategies_named, patterns)
        return {'trigger': trigger.name, 'agent': trigger.agent, 'expires_at': trigger.expires_at, 'when_busy': trigger.spec['when_busy'],
                'cooldown_s': trigger.spec['cooldown_s'], 'notes': notes}

    def _listing(self, leaf: conditions.Leaf) -> Dict[str, Any]:
        hints = dict(leaf.listing)
        kind, month = hints.pop('sec_type', '').upper(), hints.pop('expiration', '')
        symbol, exchange, currency = leaf.subject.upper(), hints.get('exchange', ''), hints.get('currency', '')
        if kind == 'CASH' and len(symbol) == 6 and not currency:
            symbol, currency = symbol[:3], symbol[3:]
        asked: Any = symbol
        if month:
            asked, kind = self.mmr.future_contract(symbol, month, exchange=exchange, currency=currency).conId, 'FUT'
        contract = self.mmr._resolve_contract(asked, sec_type=kind or 'STK', exchange=exchange, currency=currency)
        return {'conId': contract.conId, 'contract': contract_record(contract), 'quoted_in': self._quoted_in(contract)}

    def _quoted_in(self, contract: Any) -> str:
        """``USD``; ``1/100 GBP`` where IB quotes in pence."""
        magnifier = self.mmr._price_magnifier_of(contract)
        return contract.currency if magnifier == 1 else f'1/{magnifier:g} {contract.currency}'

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
        prices = [leaf for leaf in trigger.leaves if leaf.kind == PRICE]
        until = self.loop.time() + 5.0
        while any(str(leaf.index) not in trigger.watched for leaf in prices) and self.loop.time() < until:
            await asyncio.sleep(0.1)
        notes = []
        for leaf in prices:
            listing = trigger.spec['listings'][str(leaf.index)]
            value, instrument = trigger.watched.get(str(leaf.index)), instrument_of(listing)
            what = f'{instrument["symbol"]} ({", ".join(str(part) for part in (instrument.get("exchange"), instrument["quoted_in"]) if part)})'
            data = self.feed.quotes.get(listing['conId'], {}).get('data')
            if value is None:
                notes.append(f'{what}: no price has come yet (is its market open, and has the account its data?)')
            elif conditions.is_there(leaf, value):
                notes.append(f'{what} is at {value:g}, {leaf.test} {leaf.level:g} already: it fires when it comes back there')
            else:
                notes.append(f'{what} is at {value:g}')
            if data:
                notes.append(f'{what}: IB sends {data} data, the account has no live data for it')
        return list(dict.fromkeys(notes))

    async def unregister(self, agent: str, name: str) -> dict:
        trigger, untold = self.book.remove(agent, name)
        return {'trigger': trigger.name, 'agent': trigger.agent, 'fired': trigger.fired, 'signals_not_told': untold}

    # ── the inbox ────────────────────────────────────────────────────────────

    def _reads(self, agent: str, reader: str, holds_s: float) -> None:
        """One reader takes the calls of an agent, or two would act on the same one. A newer ``wait`` takes the
        place of an older one; a runner that says it is there is displaced by nobody."""
        holder, until = self.readers.get(agent, ('', 0.0))
        if holder.startswith('run:') and holder != reader and self.clock() < until:
            raise ValueError(f'`mmr triggers run` takes the calls of {agent}: end it first, or use a name of your own (--as)')
        self.readers[agent] = (reader, self.clock() + holds_s)

    async def hold(self, agent: str, reader: str, seconds: float) -> bool:
        """A runner is there for so much longer; 0: it ends."""
        agent = named(agent, 'an agent')
        self._reads(agent, reader, min(max(float(seconds), 0.0), RUNNER_HOLDS_S))
        return True

    async def begin(self, agent: str, call: int, reader: str) -> bool:
        """The runner that holds the agent will act on this call. False: somebody may have acted on it before."""
        agent = named(agent, 'an agent')
        self._reads(agent, reader, RUNNER_HOLDS_S)
        return self.book.begin(agent, int(call), reader, self.clock())

    async def finish(self, agent: str, call: int, outcome: str = '') -> bool:
        """The agent is done with this call."""
        self.book.done(agent, int(call), str(outcome or ''), self.clock())
        return True

    async def wait(self, agent: str, done: Optional[int] = None, outcome: str = '', timeout_s: float = 0.0, reader: str = '') -> dict:
        """The next call of the agent, waited for at most ``timeout_s`` (25). ``done``: the call it is done with."""
        agent, runs = named(agent, 'an agent'), reader.startswith('run:')
        self._reads(agent, reader, RUNNER_HOLDS_S)
        if done is not None:
            self.book.done(agent, int(done), str(outcome or ''), self.clock())
        until = self.loop.time() + min(max(0.0, float(timeout_s)), MAX_WAIT_S)
        while True:
            self.something.clear()
            nothing = {'call': None, 'watching': [], 'still_waiting': 0, 'trouble': dict(self.trouble), 'expired': []}
            if self.readers.get(agent, (reader, 0.0))[0] != reader:
                return {**nothing, 'why': f'another reader took the calls of {agent}: this one ends', 'replaced': True}
            call, why = self.book.take(agent, self.clock(), starts=not runs)
            watching, waiting = [each.name for each in self.book.active(agent)], self.book.waiting(agent)
            if call is not None:
                await self._name_instruments(call)
                return {**call, 'still_waiting': waiting, 'watching': watching, 'trouble': dict(self.trouble)}
            left = until - self.loop.time()
            if left <= 0 or (not watching and not waiting):
                return {**nothing, 'why': why, 'still_waiting': waiting, 'watching': watching, 'expired': self.book.expired_lately(agent, self.clock())}
            try:
                await asyncio.wait_for(self.something.wait(), min(left, 0.5))
            except asyncio.TimeoutError:
                pass

    async def _name_instruments(self, call: Dict[str, Any]) -> None:
        """The event log has a symbol and a conId, and `F` is a share and its options. What each is comes from the
        catalogue, now that somebody reads it; what it does not answer within a few seconds stays a conId."""
        def known(conid: int) -> Dict[str, Any]:
            rows = self.mmr.resolve(conid)
            return described(rows[0], self._quoted_in(rows[0])) if rows else {}
        events = [event for signal in call['signals'] for found in signal['found'] for event in found['events'] if event.get('conid')]
        until = self.loop.time() + 5.0
        for event in events:
            conid = event['conid']
            if 'instrument' not in event and conid not in self.instruments and self.loop.time() < until:
                try:
                    found = await asyncio.wait_for(self._on('sdk', known, conid), until - self.loop.time())
                    if found:
                        self.instruments[conid] = found
                except Exception as ex:
                    logging.info('triggers: what conId %s is could not be asked (%s: %s)', conid, type(ex).__name__, ex)
            event.setdefault('instrument', self.instruments.get(conid, {'conId': conid}))

    async def listed(self, agent: Optional[str] = None, everything: bool = False) -> dict:
        now, rows = self.clock(), self.book.listed(agent, everything)
        active = {(each.agent, each.name): each for each in self.book.active(agent)}
        for row in rows:
            trigger = active.get((row['agent'], row['name'])) if row['state'] == 'active' else None
            if trigger is None:
                continue
            row['prices'] = []
            for leaf in trigger.leaves:
                if leaf.kind != PRICE:
                    continue
                listing = trigger.spec['listings'][str(leaf.index)]
                quote = self.feed.quotes.get(listing['conId'], {})
                row['prices'].append({'instrument': instrument_of(listing), 'price': quote.get('price'), 'data': quote.get('data', 'live') if quote else None,
                                      'seconds_ago': round(now - quote['at'], 1) if quote else None,
                                      **({'moves_from': trigger.watched.get(str(leaf.index))} if leaf.test == 'moves_pct' else {})})
        agents = sorted({row['agent'] for row in rows} | ({agent} if agent else set()))
        return {'triggers': rows, 'trouble': dict(self.trouble),
                'agents': {each: {**self.book.limits(each), 'waiting': self.book.waiting(each)} for each in agents}}

    async def calls(self, agent: Optional[str] = None, limit: int = 20) -> list:
        return self.book.calls(agent, max(1, min(int(limit), 500)))

    async def limit(self, agent: str, max_per_day: Optional[int] = None, min_gap_s: Optional[float] = None) -> dict:
        return self.book.limits(agent, max_per_day, min_gap_s)
