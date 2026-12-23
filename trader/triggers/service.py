"""trigger_service: watches what the registered triggers ask for and answers those who wait for them.

A side service. It places no order and no trading service waits for it: prices come from
trader_service's broadcast, signals and orders from the event log (read once a second, and only
while a trigger asks for them), holdings from the portfolio every 15 seconds. When it is down no
trigger fires and nothing else changes; what the event log gained meanwhile is read when it is back.
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

from ib_async.contract import Contract

from trader.messaging.clientserver import RPCHandler, RPCServer, rpcmethod
from trader.triggers import conditions
from trader.triggers.book import Refused, Trigger, TriggerBook
from trader.triggers.conditions import ORDER, ORDER_EVENTS, POSITION, PRICE, SIGNAL
from trader.triggers.feed import PriceFeed, contract_record, name_of

DEFAULT_PORT = 42007
MAX_WAIT_S = 25.0                    # of one request; the command asks again
_EVENTS = {'SIGNAL': SIGNAL, 'ORDER_FILLED': 'filled', 'ORDER_CANCELLED': 'cancelled', 'ORDER_REJECTED': 'rejected'}


def recorded_event(row: Tuple) -> Tuple[float, int, Dict[str, Any]]:
    """``(when, conId, event)`` of a row of the event log. Its time is the wall clock of this machine."""
    _number, kind, at, owner, conid, symbol, action, quantity, price, order_id, probability = row
    event = {'kind': _EVENTS[kind], 'strategy': str(owner or '').split('|')[0], 'symbol': symbol, 'conid': conid,
             'action': str(action or '').replace('Action.', ''), 'price': price or None}
    event.update({'probability': probability} if event['kind'] == SIGNAL else {'quantity': quantity, 'order_id': order_id})
    return at.timestamp(), int(conid or 0), event


def day_result_pct(row: Dict[str, Any]) -> Optional[float]:
    """A holding's result of the day in percent of what it was worth before it. None when IB states none."""
    try:
        result, value = float(row['dailyPNL']), float(row['marketValue'])
        before = abs(value - result)
        return result / before * 100 if before > 0 and abs(result) < 1e300 else None
    except (TypeError, ValueError, KeyError):
        return None


class TriggerService(RPCHandler):

    def __init__(self, duckdb_path: str, zmq_pubsub_server_address: str = 'tcp://127.0.0.1', zmq_pubsub_server_port: int = 42002,
                 zmq_strategy_rpc_server_address: str = 'tcp://127.0.0.1', zmq_trigger_rpc_server_port: int = DEFAULT_PORT):
        self.duckdb_path = duckdb_path
        self.pubsub = f'{zmq_pubsub_server_address}:{zmq_pubsub_server_port}'
        # On the address of the strategy service: the two are reached from the same places.
        self.address, self.port = zmq_strategy_rpc_server_address, zmq_trigger_rpc_server_port
        self.clock: Callable[[], float] = time.time
        self.workers = ThreadPoolExecutor(1, 'trigger-reads')        # one at a time: the SDK is no place for two
        self.book: TriggerBook
        self.feed: Any = None
        self.mmr: Any = None
        self.events: Any = None
        self.trouble: Dict[str, str] = {}                            # what cannot be watched just now, by source

    TROUBLE_AFTER_S = 10.0

    # ── start and loop ───────────────────────────────────────────────────────

    async def open(self, mmr: Any = None, feed: Any = None, events: Any = None) -> None:
        from trader.data.event_store import EventStore
        from trader.sdk import MMR
        self.loop = asyncio.get_running_loop()
        self.something = asyncio.Event()
        self.book = TriggerBook(os.path.join(os.path.dirname(self.duckdb_path), 'triggers.sqlite'))
        self.mmr = mmr or await self._read(lambda: MMR(timeout=10).connect())        # it runs a loop of its own
        self.events = events or await self._read(EventStore, self.duckdb_path)
        self.feed = feed or PriceFeed(self.mmr, self.pubsub, self._price)

    async def run(self) -> None:
        await self.open()
        server = RPCServer(self, self.address, self.port)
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

    async def _read(self, call: Callable, *args: Any) -> Any:
        return await self.loop.run_in_executor(self.workers, call, *args)

    def _asked(self, *kinds: str) -> List[Trigger]:
        return [each for each in self.book.active() if any(leaf.kind in kinds for leaf in each.leaves)]

    def _fired(self, names: List[str]) -> None:
        if names:
            logging.info('triggers: fired: %s', ', '.join(names))
        self.something.set()

    # ── the sources ──────────────────────────────────────────────────────────

    def _price(self, conid: int, quote: Dict[str, Any]) -> None:
        self.loop.call_soon_threadsafe(self.price, conid, quote)

    def price(self, conid: int, quote: Dict[str, Any]) -> None:
        fired = self.book.level(self.clock(), conid, PRICE, {'price': quote['price']}, {'kind': PRICE, 'conid': conid, **quote})
        if fired:
            self._fired(fired)

    async def pass_time(self) -> None:
        self._fired(self.book.tick(self.clock()))

    async def read_events(self) -> None:
        if not self._asked(SIGNAL, ORDER):
            return
        for row in await self._read(self._events_after, self.book.place('event log') or 0):
            at, conid, event = recorded_event(row)
            now = self.clock()
            self._fired(self.book.event(at if now - 7 * 86400 < at <= now else now, conid, event))
            self.book.set_place('event log', row[0])

    def _events_after(self, number: int) -> list:
        return self.events.db.read_report(
            'SELECT id, event_type, timestamp, strategy_name, conid, symbol, action, quantity, price, order_id, signal_probability '
            f'FROM trading_events WHERE id > ? AND event_type IN ({",".join("?" * len(_EVENTS))}) ORDER BY id LIMIT 500',
            [number, *_EVENTS])

    async def read_holdings(self) -> None:
        if not self._asked(POSITION):
            return
        frame = await self._read(self.mmr.portfolio)
        for row in ([] if frame is None or frame.empty else frame.to_dict('records')):
            result = day_result_pct(row)
            if result is None or not row.get('position'):
                continue
            said = {'kind': POSITION, 'conid': int(row['conId']), 'symbol': row['symbol'], 'position': row['position'],
                    'day_pct': round(result, 2), 'day_result': row['dailyPNL'], 'market_price': row.get('mktPrice'), 'currency': row.get('currency')}
            self._fired(self.book.level(self.clock(), said['conid'], POSITION, {'day_pct': result}, said))

    def _contracts(self) -> Dict[int, Contract]:
        return {listing['conId']: Contract(**listing) for each in self._asked(PRICE) for listing in each.spec['listings'].values()}

    async def keep_streams(self) -> None:
        """The streams that the triggers need are open, and no others."""
        needed = self._contracts()
        for conid in set(self.feed.wanted) - set(needed):
            await self._read(self.feed.release, conid)
        failed = await self._read(self.feed.renew)
        for conid in set(needed) - set(self.feed.wanted):
            try:
                await self._read(self.feed.want, needed[conid])
            except Exception as ex:
                failed[conid] = f'{type(ex).__name__}: {ex}'
        if failed:
            raise ConnectionError('; '.join(f'{needed[conid].symbol if conid in needed else conid}: {why}' for conid, why in failed.items()))

    # ── what the command line asks ───────────────────────────────────────────

    @rpcmethod
    async def add(self, agent: str, name: str, spec: dict) -> dict:
        """Register a trigger. What it watches is resolved and looked at first: a ticker that means two
        listings is refused here, and the answer says where each price stands now."""
        try:
            tree = conditions.parse(spec.get('when'))
            leaves = conditions.leaves(tree)
            contracts: Dict[int, Contract] = {}
            for leaf in leaves:
                if leaf.kind == PRICE:
                    contracts[leaf.index] = await self._read(self._listing, leaf)
            if any(leaf.kind in (SIGNAL, ORDER) for leaf in leaves) and not self._asked(SIGNAL, ORDER):
                self.book.set_place('event log', await self._read(self._newest_event))        # from now on, not from the first one ever
            spec = {**spec, 'listings': {str(index): contract_record(contract) for index, contract in contracts.items()}}
            trigger = self.book.add(agent, name, spec, self.clock())
        except ValueError as ex:
            raise ValueError(str(ex)) from None
        notes = []
        for contract in {contract.conId: contract for contract in contracts.values()}.values():
            if contract.conId not in self.feed.wanted:
                try:
                    await self._read(self.feed.want, contract)
                except Exception as ex:
                    notes.append(f'the price of {contract.symbol} cannot be streamed ({ex}): it is asked for again every 30 s')
        notes += await self._where_it_stands(trigger, contracts)
        if any(leaf.kind == SIGNAL for leaf in leaves):
            notes += await self._read(self._strategies_named, [leaf.subject for leaf in leaves if leaf.kind == SIGNAL])
        return {'trigger': trigger.name, 'agent': trigger.agent, 'expires_at': trigger.expires_at, 'when_busy': trigger.spec['when_busy'],
                'notes': notes}

    def _listing(self, leaf: conditions.Leaf) -> Contract:
        hints = dict(leaf.listing)
        kind, month = hints.pop('sec_type', 'STK').upper(), hints.pop('expiration', '')
        symbol, exchange, currency = leaf.subject.upper(), hints.get('exchange', ''), hints.get('currency', '')
        if kind == 'CASH' and len(symbol) == 6 and not currency:
            symbol, currency = symbol[:3], symbol[3:]
        if month:
            symbol, kind = self.mmr.future_contract(symbol, month, exchange=exchange, currency=currency).conId, 'FUT'
        return self.mmr._resolve_contract(symbol, sec_type=kind, exchange=exchange, currency=currency)

    def _newest_event(self) -> int:
        return int(self.events.db.read_report('SELECT COALESCE(MAX(id), 0) FROM trading_events')[0][0])

    def _strategies_named(self, patterns: List[str]) -> List[str]:
        import fnmatch
        try:
            frame = self.mmr.strategies()
            running = [] if frame.empty else [str(row['name']) for row in frame.to_dict('records') if row.get('state') == 'RUNNING']
        except Exception as ex:
            return [f'the strategies could not be listed ({ex})']
        silent = [pattern for pattern in patterns if not any(fnmatch.fnmatchcase(name, pattern) for name in running)]
        return [f'no running strategy is called {pattern!r}: there is no signal of it until one runs' for pattern in silent]

    async def _where_it_stands(self, trigger: Trigger, contracts: Dict[int, Contract]) -> List[str]:
        """The first price of each instrument, waited for a few seconds, and what is true of it already."""
        prices = [leaf for leaf in trigger.leaves if leaf.kind == PRICE]
        until = self.loop.time() + 5.0
        while any(str(leaf.index) not in trigger.watched for leaf in prices) and self.loop.time() < until:
            await asyncio.sleep(0.1)
        notes = []
        for leaf in prices:
            value, symbol = trigger.watched.get(str(leaf.index)), name_of(contracts[leaf.index])
            if value is None:
                notes.append(f'{symbol}: no price has come yet (is its market open, and has the account its data?)')
            elif conditions.is_there(leaf, value):
                notes.append(f'{symbol} is at {value:g}, {leaf.test} {leaf.level:g} already: it fires when it comes back there')
            else:
                notes.append(f'{symbol} is at {value:g}')
        return list(dict.fromkeys(notes))

    @rpcmethod
    async def remove(self, agent: str, name: str) -> dict:
        try:
            trigger = self.book.remove(agent, name)
        except Refused as ex:
            raise ValueError(str(ex)) from None
        return {'trigger': trigger.name, 'agent': trigger.agent, 'fired': trigger.fired}

    @rpcmethod
    async def finish(self, agent: str, call: int, outcome: str = '') -> bool:
        """The agent is done with this call."""
        try:
            self.book.done(agent, int(call), str(outcome or ''), self.clock())
        except Refused as ex:
            raise ValueError(str(ex)) from None
        return True

    @rpcmethod
    async def wait(self, agent: str, done: Optional[int] = None, outcome: str = '', timeout_s: float = 0.0) -> dict:
        """The next call of the agent, waited for at most ``timeout_s`` (25). ``done``: the call it is done with."""
        if done is not None:
            await self.finish(agent, done, outcome)
        until = self.loop.time() + min(max(0.0, float(timeout_s)), MAX_WAIT_S)
        while True:
            self.something.clear()
            call, why = self.book.take(agent, self.clock())
            watching, waiting = self.book.active(agent), self.book.waiting(agent)
            if call is not None:
                return {**call, 'still_waiting': waiting, 'watching': [each.name for each in watching]}
            left = until - self.loop.time()
            if left <= 0 or (not watching and not waiting):
                return {'call': None, 'why': why, 'still_waiting': waiting, 'watching': [each.name for each in watching],
                        'trouble': dict(self.trouble)}
            try:
                await asyncio.wait_for(self.something.wait(), min(left, 0.5))
            except asyncio.TimeoutError:
                pass

    @rpcmethod
    async def listed(self, agent: Optional[str] = None, everything: bool = False) -> dict:
        now, rows = self.clock(), self.book.listed(agent, everything)
        for row in rows:
            trigger = next((each for each in self.book.active(row['agent']) if each.name == row['name']), None)
            if trigger is None or row['state'] != 'active':
                continue
            row['prices'] = [{'symbol': name_of(Contract(**listing)), 'price': trigger.watched.get(index),
                              'seconds_ago': round(now - self.feed.last_seen[listing['conId']], 1) if listing['conId'] in self.feed.last_seen else None}
                             for index, listing in trigger.spec['listings'].items()]
        agents = sorted({row['agent'] for row in rows} | ({agent} if agent else set()))
        return {'triggers': rows, 'trouble': dict(self.trouble),
                'agents': {each: {**self.book.limits(each), 'waiting': self.book.waiting(each)} for each in agents}}

    @rpcmethod
    async def calls(self, agent: Optional[str] = None, limit: int = 20) -> list:
        return self.book.calls(agent, max(1, min(int(limit), 500)))

    @rpcmethod
    async def limit(self, agent: str, max_per_day: Optional[int] = None, min_gap_s: Optional[float] = None) -> dict:
        try:
            return self.book.limits(agent, max_per_day, min_gap_s)
        except Refused as ex:
            raise ValueError(str(ex)) from None
