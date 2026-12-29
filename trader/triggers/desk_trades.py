"""What called LLMs trade: held to a limit before it is sent, and written down with what was expected and what came of it.

THE LIMIT (``risk_budget``) is asked by the gate, which every command of a called LLM goes through, before an `approve`
is started. It is no part of the trader: a person's order, a strategy's and every exit are what they were. What
reduces a position is never asked. What opens one needs a stop, the chance that is given it and what would show it
wrong; and where something that the limit rests on cannot be read, nothing is opened.

A CURRENCY PAIR is no position at IBKR. Whether an order in one closes something is known from the trades that
are written down here, and from nowhere else.

THE LEDGER (``agents/trades.jsonl``) has a line for every such trade, written before the order is sent: a runner that is
gone in between leaves it behind, and what became of it is asked of MMR (`proposals show`), not remembered.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import math
import os
import re
import shlex
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, NamedTuple, Optional, Tuple

from trader.triggers import gate, private, risk_budget
from trader.triggers.conditions import figure

Ask = Callable[[List[str]], Any]             # a command of ``mmr``, and what it answered in JSON

ASKED_FOR_S, WAITED_FOR_S = 40.0, 20.0
SEEN_AFTER_S = 120.0                         # a fill is in IBKR's list of positions by then, and an order in that of the working ones
FEW = 30                                     # closed trades under which their record says nothing
_NOT_SENT = ('PENDING', 'REJECTED', 'EXPIRED', 'FAILED')
_OPTIONS = ('OPT', 'FOP', 'WAR')
_EPS = 1e-9


def ask(words: List[str]) -> Any:
    try:
        said = subprocess.run([sys.executable, '-m', 'trader.cli_front', '--json', *words], capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=ASKED_FOR_S)
    except subprocess.TimeoutExpired:
        return {'success': False, 'message': f'no answer within {ASKED_FOR_S:g} s'}
    for text in (said.stdout, said.stderr):
        with contextlib.suppress(ValueError):
            return json.loads(text)
    return {'success': False, 'message': (said.stderr or said.stdout).strip()[-200:] or 'no answer'}


def _number(value: Any) -> Optional[float]:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) else None


def _data(answer: Any, kind: type, what: str) -> Any:
    said = answer.get('data') if isinstance(answer, dict) else None
    if not isinstance(said, kind) or answer.get('success') is False:
        why = str(answer.get('message') or answer.get('error') or '')[:200] if isinstance(answer, dict) else ''
        raise ValueError(f'{what} cannot be read' + (f' ({why})' if why else ''))
    return said


# ── the ledger ───────────────────────────────────────────────────────────────

class Ledger:
    def __init__(self, path: Path):
        self.path = path

    def lines(self) -> List[Dict[str, Any]]:
        lines = []
        with contextlib.suppress(FileNotFoundError):
            for text in self.path.read_text(errors='replace').splitlines():
                with contextlib.suppress(ValueError):        # one that was cut off in its writing
                    line = json.loads(text)
                    if isinstance(line, dict):
                        lines.append(line)
        return lines

    def write(self, **line: Any) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        with open(self.path, 'a') as file:
            file.write('\n' * bool(file.tell()) + json.dumps({'epoch': round(time.time(), 1), **line}))
            file.flush()
            os.fsync(file.fileno())

    @contextlib.contextmanager
    def held(self) -> Iterator[bool]:
        """Two desks do not both take what is left of the one limit. False: another one had it for too long, and nothing may be
        opened; what closes goes on."""
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        with open(self.path.with_suffix('.lock'), 'w') as file:
            until, mine = time.monotonic() + WAITED_FOR_S, False
            while not mine and time.monotonic() < until:
                try:
                    fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    mine = True
                except OSError:
                    time.sleep(0.1)
            yield mine

    def of(self, kind: str) -> List[Dict[str, Any]]:
        return [line for line in self.lines() if line.get('kind') == kind]

    def trades(self) -> List[Dict[str, Any]]:
        """The oldest first; of a proposal that was sent twice, the last time."""
        return sorted({line['proposal']: line for line in self.of('trade')}.values(), key=lambda line: line['epoch'])

    def ended(self) -> Dict[int, Dict[str, Any]]:
        begun = {line['proposal']: line['epoch'] for line in self.trades()}
        return {line['proposal']: line for line in self.of('result') if line['epoch'] >= begun.get(line['proposal'], 0)}

    def running(self) -> List[Dict[str, Any]]:
        ended = self.ended()
        return [line for line in self.trades() if line['proposal'] not in ended]


# ── what the account has ─────────────────────────────────────────────────────

class Book(NamedTuple):
    worth: float
    currency: str
    rates: Dict[str, float]
    positions: List[Dict[str, Any]]
    orders: List[Dict[str, Any]]
    position_most: float                     # what a share or a future may be worth, by the rules for sizes and by the risk gate


def read_book(ask: Ask) -> Book:
    names = ('session', 'account', 'portfolio', 'orders', 'risk')
    with ThreadPoolExecutor(len(names)) as workers:
        said = dict(zip(names, workers.map(lambda name: ask([name]), names)))
    session, account = _data(said['session'], dict, 'what the account is worth'), _data(said['account'], dict, 'the cash of the account')
    now, config = session.get('portfolio') or {}, session.get('config') or {}
    worth = _number(now.get('net_liquidation'))
    if worth is None or worth <= 0:
        raise ValueError('what the account is worth cannot be read')
    cash = account.get('cash') if isinstance(account.get('cash'), dict) else {}
    rates = {name: rate for name, each in (cash.get('currencies') or {}).items() if (rate := _number((each or {}).get('exchange_rate'))) and rate > 0}
    currency = str(now.get('currency') or session.get('base_currency') or cash.get('base_currency') or '')
    if currency:
        rates[currency] = 1.0
    # The gate of the trader asks for its own again, whatever is read here: what cannot be read is left to it.
    limits = said['risk'].get('data') if isinstance(said['risk'], dict) else None
    gate = next((_number(row.get('value')) for row in (limits if isinstance(limits, list) else []) if isinstance(row, dict) and row.get('limit') == 'max_position_size_pct'), None)
    share = min((each for each in (_number(config.get('max_position_pct')), gate) if each is not None), default=None)
    most = _number(config.get('max_position_usd'))
    return Book(worth, currency, rates, _data(said['portfolio'], list, 'the positions'), _data(said['orders'], list, 'the working orders'),
                min((each for each in (None if share is None else worth * share, most) if each is not None), default=worth))


def rate_of(currency: str, book: Book, ask: Ask) -> float:
    """What one of it is worth in the currency of the account: as the account states it, or by its pair with the dollar."""
    from trader.trading import pair_rate
    if currency in book.rates:
        return book.rates[currency]
    pair, dollar = pair_rate.dollar_pair(currency), book.rates.get('USD')
    if pair and dollar:
        said = _data(ask(['forex', 'snapshot', ''.join(pair), '--source', 'ib']), dict, f'the price of {"".join(pair)}')
        bid, offer = _number(said.get('bid')), _number(said.get('ask'))
        rate = pair_rate.rate_to_base(dollar, (bid + offer) / 2, pair[0] == 'USD', 0) if bid and offer else None
        if rate:
            return rate
    raise ValueError(f'what {currency or "its currency"} is worth in {book.currency or "the currency of the account"} is not known')


class Asked(NamedTuple):
    """What a proposal, or the words of one, would do."""
    symbol: str
    kind: str
    exchange: str
    currency: str
    con_id: Optional[int]
    sells: bool
    quantity: Optional[float]
    limit: Optional[float]
    stop: Optional[float]
    target: Optional[float]
    trail_pct: Optional[float]
    trail: Optional[float]
    month: str = ''
    multiplier: Optional[float] = None

    @property
    def pair(self) -> str:
        return self.symbol.replace('.', '').replace('/', '') if len(self.symbol) >= 6 else self.symbol + self.currency


def of_a_proposal(said: Dict[str, Any]) -> Asked:
    metadata = said.get('metadata') or {}
    future, option = metadata.get('future') or {}, metadata.get('option') or {}
    last, size = str(future.get('last_trade') or ''), future.get('multiplier') or option.get('multiplier')
    con_id = said.get('con_id') or metadata.get('con_id')
    symbol, kind, currency = str(said.get('symbol') or '').upper(), str(said.get('sec_type') or 'STK').upper(), str(said.get('currency') or '').upper()
    if kind == 'CASH':                                       # `propose AUDUSD` is kept as AUD, and its other half only where it was stated beside it
        typed = str(metadata.get('symbol_as_typed') or '').upper().replace('.', '').replace('/', '')
        symbol, currency = next(((name[:3], name[3:]) for name in (typed, symbol + currency, symbol) if len(name) == 6), (symbol, currency or 'USD'))
    return Asked(symbol, kind, str(said.get('exchange') or ''), currency, int(con_id) if con_id else None,
                 str(said.get('action')).upper() == 'SELL', _number(said.get('quantity')), _number(said.get('limit_price')), _number(said.get('stop_loss_price')), _number(said.get('take_profit_price')),
                 _number(said.get('trailing_stop_percent')), _number(said.get('trailing_stop_amount')),
                 f'{last[:4]}-{last[4:6]}-{last[6:]}' if len(last) == 8 else str(option.get('expiration') or ''), float(size) if size and re.fullmatch(r'\d+(\.\d+)?', str(size)) else None)


def of_the_words(args: Any) -> Asked:
    """Of `propose`, as the parser of ``mmr`` reads it."""
    symbol, kind, currency = str(args.symbol).upper(), str(args.sectype or 'STK').upper(), str(args.currency or '').upper()
    if args.expiration:
        kind = 'OPT' if args.strike or args.right else 'FUT'
    if kind == 'CASH' and len(symbol) == 6:
        symbol, currency = symbol[:3], symbol[3:]
    target, stop = args.bracket or (None, args.stop_loss)
    return Asked(symbol, kind, str(args.exchange or '').upper(), currency, None, str(args.action).upper() == 'SELL', args.quantity, args.limit, stop, target,
                 args.trailing_stop_pct, args.trailing_stop_amt, str(args.expiration or ''), float(args.multiplier) if re.fullmatch(r'\d+(\.\d+)?', str(args.multiplier or '')) else None)


class Priced(NamedTuple):
    entry: float
    stop: Optional[float]
    point: float                             # what a move of 1 in the price of one is worth, in the currency of the account
    rate: float
    currency: str


def _contract_size(asked: Asked, con_id: Any, ask: Ask) -> float:
    """Of the future that the price is of: there are gold contracts of 100, of 10 and of one ounce."""
    words = ['resolve', asked.symbol, '--sectype', 'FUT', *(part for flag, value in (('--expiration', asked.month), ('--exchange', asked.exchange), ('--currency', asked.currency)) if value for part in (flag, value))]
    sizes = {str(row.get('multiplier') or '') for row in _data(ask(words), list, f'which contract {asked.symbol} is') if isinstance(row, dict) and row.get('conId') == con_id}
    if len(sizes) != 1 or not re.fullmatch(r'\d+(\.\d+)?', size := sizes.pop()) or not float(size):
        raise ValueError(f'how large one contract of {asked.symbol} is, is not known: state --expiration, and --multiplier where there are several')
    return float(size)


def priced(asked: Asked, book: Book, ask: Ask) -> Priced:
    """At what it opens, where it stops and what a move is worth. ``ValueError`` where that cannot be read."""
    if asked.kind == 'CASH':
        quote, currency, size = _data(ask(['forex', 'snapshot', asked.pair, '--source', 'ib']), dict, f'the price of {asked.pair}'), asked.pair[3:], 1.0
    elif asked.kind in _OPTIONS:
        if asked.limit is None:
            raise ValueError('an option is opened with --limit: what is paid for it is what it can lose')
        quote, currency, size = {}, asked.currency or 'USD', asked.multiplier or 100.0
    else:
        words = ['snapshot', asked.symbol, '--source', 'ib', *(part for flag, value in (('--currency', asked.currency), ('--exchange', asked.exchange), ('--expiration', asked.month)) if value for part in (flag, value)),
                 *(['--sectype', asked.kind] if asked.kind != 'STK' else [])]
        quote = _data(ask(words), dict, f'the price of {asked.symbol}')
        currency = str(quote.get('currency') or asked.currency)
        if asked.con_id and quote.get('conId') not in (None, asked.con_id):
            raise ValueError(f'the price that answers for {asked.symbol} is of another listing (conId {quote.get("conId")}, and the proposal is for {asked.con_id}): state --exchange and --currency in the proposal')
        size = (asked.multiplier or (_contract_size(asked, quote.get('conId'), ask) if asked.kind == 'FUT' else 1.0)) / (_number(quote.get('price_magnifier')) or 1.0)
    entry = asked.limit if asked.limit is not None else _number(quote.get('bid' if asked.sells else 'ask'))
    if not entry or entry <= 0:
        raise ValueError(f'at what {asked.symbol} would be opened is not known: state --limit')
    away = asked.trail if asked.trail is not None else entry * asked.trail_pct / 100 if asked.trail_pct is not None else None
    stop = asked.stop if asked.stop is not None else None if away is None else max(0.0, entry + away if asked.sells else entry - away)
    rate = rate_of(currency, book, ask)
    return Priced(entry, None if asked.kind in _OPTIONS and not asked.sells else stop, size * rate, rate, currency)


# ── how a trade stands ───────────────────────────────────────────────────────

class Standing(NamedTuple):
    held: float                              # what is open of it
    waits: float                             # what of its entry can still fill
    loss: float                              # what both can still lose, from the entry to the stop
    value: float
    no_stop: bool = False
    entry: Optional[float] = None            # at what it was filled
    exits: Tuple[Tuple[float, Optional[float]], ...] = ()                # quantity and price
    orders: Tuple[Tuple[int, float, float], ...] = ()                    # the filled ones: number, quantity, and which part of it is this trade's
    by_orders: float = 0.0                   # how much of that was closed by other orders than its own stop and target
    over: str = ''                           # why nothing more is to come of it
    unknown: bool = False                    # it was sent, and nobody knows what came of it


def _same(line: Dict[str, Any], trade: Dict[str, Any]) -> bool:
    return (line.get('desk'), line.get('con_id')) == (trade['desk'], trade['con_id'])


class _Closing(NamedTuple):
    size: float
    price: Optional[float]
    orders: Tuple[Tuple[int, float], ...]    # number and quantity
    of: float                                # all that they closed: this trade's part of it is ``size``


def _filled(said: Dict[str, Any]) -> Tuple[Tuple[int, float], ...]:
    """The orders of a proposal of which something was filled."""
    return tuple((int(number), size) for number, each in ((said.get('fill') or {}).get('orders') or {}).items() if (size := _number((each or {}).get('filled_quantity'))))


def _closings(ledger: Ledger, trade: Dict[str, Any], ask: Ask) -> List[_Closing]:
    """What closed trades of this desk in this instrument and is not used up by an older one: ``standings`` ends those first."""
    fills = {line['order_id']: line for line in ledger.of('fill')}
    closed: List[Tuple[float, _Closing]] = []
    for line in ledger.of('close'):
        if line.get('proposal') and _same(line, trade) and line.get('action') != trade['action']:
            said = _data(ask(['proposals', 'show', str(line['proposal'])]), dict, f'proposal {line["proposal"]}')
            fill = said.get('fill') or {}
            if size := _number(fill.get('filled_quantity')):
                closed.append((line['epoch'], _Closing(size, _number(fill.get('avg_fill_price')), _filled(said), size)))
        elif (fill := fills.get(line.get('order_id'))) and fill['quantity'] and _same({**fill, 'desk': line.get('desk')}, trade) and fill.get('action') != trade['action']:
            closed.append((line['epoch'], _Closing(fill['quantity'], fill.get('price'), ((line['order_id'], fill['quantity']),), fill['quantity'])))
    used = sum(end.get('by_orders') or 0.0 for end in ledger.ended().values() if _same(end, trade) and end.get('action') == trade['action'])
    mine = []
    for _, each in sorted(closed, key=lambda one: one[0]):
        gone = min(each.size, used)
        used -= gone
        if each.size - gone > _EPS:
            mine.append(each._replace(size=each.size - gone))
    return mine


def standing(trade: Dict[str, Any], book: Book, ledger: Ledger, ask: Ask) -> Standing:
    said = _data(ask(['proposals', 'show', str(trade['proposal'])]), dict, f'proposal {trade["proposal"]}')
    sells, young, status = trade['action'] == 'SELL', time.time() - trade['epoch'] < SEEN_AFTER_S, said.get('status')
    if status in _NOT_SENT:
        return Standing(0.0, 0.0, 0.0, 0.0, over='' if status == 'PENDING' else 'not filled')
    fill = said.get('fill') or {}
    filled, left = _number(fill.get('filled_quantity')), _number(fill.get('exit_filled_quantity')) or 0.0
    if status != 'EXECUTED' or filled is None or fill.get('outcome') == 'unknown':     # sent, and nobody knows yet what came of it: all of it can have been filled
        return Standing(0.0, trade['quantity'], trade['loss'], trade['value'], unknown=True)
    exits = [(left, _number(fill.get('exit_avg_fill_price')))] if left else []
    rest, by_orders, orders = max(0.0, filled - left), 0.0, [(number, size, 1.0) for number, size in _filled(said)]
    for each in _closings(ledger, trade, ask) if rest > _EPS else ():
        size = min(each.size, rest)
        rest, by_orders = rest - size, by_orders + size
        exits.append((size, each.price))
        orders.extend((number, quantity, size / each.of) for number, quantity in each.orders)
        if rest <= _EPS:
            break
    rest, over = (rest, '') if rest > _EPS else (0.0, 'closed' if filled else '')
    if trade['sec_type'] != 'CASH' and rest and not young:   # by whatever hand it was closed: what is not there cannot be lost
        there = sum(_number(row.get('position')) or 0.0 for row in book.positions if row.get('conId') == trade['con_id'])
        rest = min(rest, max(0.0, -there if sells else there))
        settled = {line['order_id'] for line in ledger.of('fill')}
        waited_for = any(line.get('order_id') and line['order_id'] not in settled and line.get('desk') == trade['desk'] and trade['epoch'] <= line['epoch'] > time.time() - 86400 for line in ledger.of('close'))
        over = '' if rest or waited_for else 'by another hand'
    working = [row for row in book.orders if row.get('conId') == trade['con_id'] and _number(row.get('remaining')) != 0]
    waits = sum(_number(row.get('remaining')) or 0.0 for row in working if row.get('orderId') in (said.get('order_ids') or []) and row.get('action') == trade['action'])
    if not waits and not filled:
        if fill.get('outcome') in ('cancelled_unfilled', 'rejected') or not young:
            return Standing(0.0, 0.0, 0.0, 0.0, over='not filled')
        waits = trade['quantity']
    stops = [(_number(row.get('trailStopPrice')) or _number(row.get('auxPrice')), _number(row.get('remaining')) or 0.0) for row in working
             if row.get('action') != trade['action'] and str(row.get('orderType')).startswith(('STP', 'TRAIL'))]
    placed = [(price, size) for price, size in stops if price]
    entry, option = _number(fill.get('avg_fill_price')) or trade['entry'], trade['sec_type'] in _OPTIONS
    bare = rest > _EPS and not option and sum(size for _, size in placed) + _EPS < rest and trade['stop'] is not None
    stop = None if option or not placed else max(price for price, _ in placed) if sells else min(price for price, _ in placed)
    loss = risk_budget.loss_at_stop(waits, trade['entry'], trade['stop'], sells, trade['point'])
    if rest:
        loss += trade['loss'] if bare else risk_budget.loss_at_stop(rest, entry, stop, sells, trade['point'])
    return Standing(rest, waits, loss, (rest + waits) * entry * trade['point'], bare, _number(fill.get('avg_fill_price')), tuple(exits), tuple(orders), by_orders, '' if waits else over)


def standings(ledger: Ledger, book: Book, ask: Ask) -> List[Tuple[Dict[str, Any], Standing]]:
    """The trades that are open or can still fill, the oldest first. One that is over is written down as that before the next one is looked at."""
    with contextlib.suppress(ValueError):
        settle(ledger, ask)
    open_ = []
    for trade in ledger.running():
        stands = standing(trade, book, ledger, ask)
        if stands.over:
            _end(ledger, trade, stands, book, ask)
        elif stands.held or stands.waits:
            open_.append((trade, stands))
    return open_


def settle(ledger: Ledger, ask: Ask) -> None:
    """At what closing orders were filled: IBKR tells it of today's orders only, so it is asked after every call."""
    known = {line['order_id'] for line in ledger.of('fill')}
    open_ = {line['order_id'] for line in ledger.of('close') if line.get('order_id') and time.time() - line['epoch'] < 86400} - known
    if open_:
        for row in _data(ask(['trades']), list, 'the trades of today'):
            # One that ended is written down whatever it filled: a stop that was replaced has sold nothing, or a part, and is waited for no more.
            if row.get('orderId') in open_ and (row.get('status') == 'Filled' and _number(row.get('filled')) or row.get('status') in ('Cancelled', 'ApiCancelled', 'Inactive')):
                size = _number(row.get('filled')) or 0.0
                ledger.write(kind='fill', order_id=row['orderId'], con_id=row.get('conId'), action=row.get('action'), quantity=size, price=_number(row.get('avgFillPrice')) if size else None)


# ── the limit ────────────────────────────────────────────────────────────────

def _money(value: float, currency: str) -> str:
    return f'{value:,.2f} {currency}'


class Judged(NamedTuple):
    words: List[str]
    refused: str = ''
    line: Optional[Dict[str, Any]] = None    # for the ledger, before it is sent


class Budget:
    """The limit for one agent in one call. ``directory``: that of the call, where the runner has left it (``leave``)."""

    def __init__(self, agent: str, ledger: Path, a_trade_pct: float, all_trades_pct: float, ask: Ask = ask):
        self.agent, self.ledger, self.a_trade_pct, self.all_trades_pct, self.ask = agent, Ledger(ledger), a_trade_pct, all_trades_pct, ask

    def leave(self, directory: Path) -> None:
        (directory / gate.LIMIT).write_text(json.dumps({'ledger': str(self.ledger.path), 'a_trade_pct': self.a_trade_pct, 'all_trades_pct': self.all_trades_pct}))

    @staticmethod
    def of(directory: Path, agent: str) -> 'Budget':
        """One that cannot be read is an error, and then nothing is run."""
        said = json.loads((directory / gate.LIMIT).read_text())
        return Budget(agent, Path(said['ledger']), float(said['a_trade_pct']), float(said['all_trades_pct']))

    # What is asked, and what is written down afterwards. Everything else a called LLM may do goes through as it did.
    ASKED = frozenset([('propose', None), ('approve', None), ('buy', None), ('sell', None), ('options', 'buy'), ('options', 'sell')])
    CLOSES = frozenset([('close', None), ('close-all-positions', None), ('protect', None), ('buy', None), ('sell', None), ('options', 'buy'), ('options', 'sell')])

    def judge(self, said: Tuple[str, Optional[str]], args: Any, words: List[str]) -> Judged:
        try:
            if said == ('propose', None):
                return self._proposal(args, words)
            if said == ('approve', None):
                return self._approval(args, words)
            return self._direct(said, args, words)
        except ValueError as ex:
            return Judged(words, f'nothing is opened while {ex}. What closes a position is not asked: `close`, `cancel` and `protect` work')

    def _proposal(self, args: Any, words: List[str]) -> Judged:
        words = [*words, '--source', f'desk:{self.agent}']   # whose it is; the last one that is stated is the one that counts
        asked = of_the_words(args)
        if (asked.stop, asked.trail, asked.trail_pct) == (None, None, None) and asked.kind not in _OPTIONS:
            return Judged(words)                             # one that closes has none; one that opens is refused for it at `approve`
        if why := _not_said(args.confidence, args.thesis, args.reasoning):
            return Judged(words, why)
        if args.quantity is None and args.amount is None and asked.kind not in _OPTIONS:
            book = read_book(self.ask)
            price = priced(asked, book, self.ask)
            left, value, why = self._left(book, asked.kind)
            if why:
                return Judged(words, why)
            lot = 1000.0 if asked.kind == 'CASH' else 1.0
            if price.stop is not None and (price.stop - price.entry) * (1 if asked.sells else -1) <= 0:
                return Judged(words, f'the stop {figure(price.stop)} is on the side of a gain: {"above" if asked.sells else "below"} the entry at {figure(price.entry)} is where it belongs')
            most = risk_budget.largest_quantity(min(left, book.worth * self.a_trade_pct / 100), value, price.entry, price.stop, asked.sells, price.point, lot)
            if not most:
                one = risk_budget.loss_at_stop(lot, price.entry, price.stop, asked.sells, price.point)
                return Judged(words, f'not even {figure(lot)} of it fits: at the stop that loses {_money(one, book.currency)} and is worth {_money(lot * price.entry * price.point, book.currency)}; '
                                     f'a trade may lose {_money(min(left, book.worth * self.a_trade_pct / 100), book.currency)} now and be worth {_money(value, book.currency)}. Choose something smaller, or leave it')
            words = [*words, '--quantity', figure(most)]
        elif why := self._stated_too_large(asked, args):
            return Judged(words, why)
        return Judged([*words, '--preview-fee'])

    def _left(self, book: Book, kind: str) -> Tuple[float, float, str]:
        """What a new trade may still lose, what it may be worth, and why there can be none."""
        trades = standings(self.ledger, book, self.ask)
        if bare := [trade for trade, stands in trades if stands.no_stop]:
            return 0.0, 0.0, f'{bare[0]["contract"]} of desk {bare[0]["desk"]} (proposal {bare[0]["proposal"]}) has no stop that works for all of it: nothing is opened until it has one or is closed'
        left = book.worth * self.all_trades_pct / 100 - sum(stands.loss for _, stands in trades)
        value = book.worth * risk_budget.PAIRS_VALUE_PCT / 100 - sum(stands.value for trade, stands in trades if trade['sec_type'] == 'CASH') if kind == 'CASH' else book.position_most
        return max(0.0, left), max(0.0, value), ''

    def _measured(self, asked: Asked, size: float, price: Priced, book: Book, instead: str, nothing: str) -> Tuple[float, float, str]:
        """What it loses at its stop, what it is worth, and why that is too much: with what fits, and what to do then."""
        loss, value = risk_budget.loss_at_stop(size, price.entry, price.stop, asked.sells, price.point), size * price.entry * price.point
        left, value_most, why = self._left(book, asked.kind)
        most, tolerated = book.worth * self.a_trade_pct / 100, 1.02                    # the rate and the worth of the account have moved since it was sized
        if why or loss <= min(most, left) * tolerated and value <= value_most * tolerated:
            return loss, value, why
        fits = 0.0 if not price.stop and asked.sells else risk_budget.largest_quantity(
            min(most, left), value_most, price.entry, price.stop, asked.sells, price.point, 1000.0 if asked.kind == 'CASH' else 1.0)
        loses = 'without a stop there is no end to what it can lose' if loss == math.inf else f'it would lose {_money(loss, book.currency)} at its stop' if price.stop is not None else f'without a stop it can lose all of it, {_money(loss, book.currency)}'
        limit = f'a trade may lose {_money(most, book.currency)} ({self.a_trade_pct:g}% of the account)' if most <= left else \
            f'{_money(left, book.currency)} are left of the {self.all_trades_pct:g}% that all open trades of called LLMs may lose together'
        if loss <= min(most, left) * tolerated:              # then it is its size
            loses, limit = f'it is worth {_money(value, book.currency)}', f'{_money(value_most, book.currency)} are left for currency pairs ({risk_budget.PAIRS_VALUE_PCT:g}% of the account)' if asked.kind == 'CASH' else \
                f'one position may be worth {_money(value_most, book.currency)}'
        return loss, value, f'{loses}, and {limit}. ' + (f'At most {figure(fits)} fit: {instead}' if fits else f'Nothing of it fits now{nothing}')

    def _stated_too_large(self, asked: Asked, args: Any) -> str:
        """Of an opening whose size is stated: what `approve` would say of it, before it is stored. Three desks of 2026-12-29 were each
        refused their first size there, and needed three steps more. What cannot be read here is left to `approve`, and so is what may
        close something, whatever currency was stated for it; of a pair and of an option that is not known before."""
        if asked.kind == 'CASH' or asked.kind in _OPTIONS:
            return ''
        with contextlib.suppress(ValueError):
            book = read_book(self.ask)
            if any((row.get('symbol'), row.get('secType')) == (asked.symbol, asked.kind) and (_number(row.get('position')) or 0.0) * (1 if asked.sells else -1) > 0 for row in book.positions):
                return ''
            price = priced(asked, book, self.ask)
            size = args.quantity if args.quantity is not None else args.amount / (price.entry * price.point)
            return self._measured(asked, size, price, book, 'nothing is stored, propose that', ', and nothing is stored')[2] if size and size > 0 else ''
        return ''

    def _approval(self, args: Any, words: List[str]) -> Judged:
        if getattr(args, 'all', False) or args.proposal_id is None:
            return Judged(words, 'a called LLM approves one proposal at a time: `approve ID`')
        said = _data(self.ask(['proposals', 'show', str(args.proposal_id)]), dict, f'proposal {args.proposal_id}')
        asked = of_a_proposal(said)
        size = asked.quantity
        # A pair that is closed is known from the ledger alone: no other answer that is missing keeps it open.
        book = None if asked.kind == 'CASH' else read_book(self.ask)
        closes = self._open_of_a_pair(asked) if book is None else self._open_of(asked, book)
        line = {'desk': self.agent, 'proposal': int(args.proposal_id), 'con_id': asked.con_id, 'action': 'SELL' if asked.sells else 'BUY'}
        if size is not None and 0 < size <= closes + _EPS:
            return Judged(words, line={'kind': 'close', **line, 'quantity': size})
        if closes > _EPS:
            return Judged(words, f'{figure(closes)} of {asked.pair if asked.kind == "CASH" else asked.symbol} are open, and this is for {figure(size) if size else "another size"}: '
                                 f'propose {figure(closes)} to close them, and what goes the other way by itself')
        book = book or read_book(self.ask)
        if said.get('status') not in ('PENDING', None):
            return Judged(words)                             # nothing is sent for it, or what was sent is asked for again: it is in the ledger
        if why := _not_said(said.get('confidence'), said.get('thesis'), said.get('reasoning')):
            return Judged(words, f'{why}. Reject this one and propose it anew')
        if asked.con_id is None:
            return Judged(words, 'which instrument it is for is not known by its number: nothing could tell afterwards what became of it. State --exchange and --currency, and propose it anew')
        price = priced(asked, book, self.ask)
        if size is None:
            amount = _number(said.get('amount'))
            if not amount:
                return Judged(words, 'it states no size: propose it anew with --quantity, or without one and with a stop, and it is sized')
            size = amount / (price.entry * price.point)
        loss, value, why = self._measured(asked, size, price, book, 'reject this one and propose that', ': reject it')
        if why:
            return Judged(words, why)
        contract = f'{asked.pair}' if asked.kind == 'CASH' else ' '.join(filter(None, [asked.symbol, asked.month, asked.kind if asked.kind != 'STK' else '']))
        return Judged(words, line={
            'kind': 'trade', **line, 'symbol': asked.symbol, 'contract': contract, 'sec_type': asked.kind, 'currency': price.currency, 'quantity': size, 'entry': price.entry, 'stop': price.stop,
            'target': asked.target, 'point': price.point, 'rate': price.rate, 'dollar': book.rates.get('USD') or price.rate, 'loss': loss, 'value': value, 'worth': book.worth, 'base': book.currency,
            'confidence': _number(said.get('confidence')), 'reasoning': str(said.get('reasoning') or '')[:1000], 'thesis': str(said.get('thesis') or '')[:1000]})

    def _open_of(self, asked: Asked, book: Book) -> float:
        """How much of the other side is there: an order up to that size closes."""
        there = sum(_number(row.get('position')) or 0.0 for row in book.positions
                    if (row.get('conId') == asked.con_id if asked.con_id else (row.get('symbol'), row.get('currency'), row.get('secType')) == (asked.symbol, asked.currency, asked.kind)))
        return max(0.0, there if asked.sells else -there)

    def _open_of_a_pair(self, asked: Asked) -> float:
        """The same of a pair, by the trades of this desk. Where it cannot be read what is left of one, it is all of it: what closes is let through."""
        held = 0.0
        for trade in self.ledger.running():
            if (trade['desk'], trade['con_id'], trade['sec_type']) == (self.agent, asked.con_id, 'CASH') and trade['action'] == ('BUY' if asked.sells else 'SELL'):
                try:
                    nothing = Book(1.0, '', {}, [], [], 1.0)
                    stands = standing(trade, nothing, self.ledger, self.ask)
                    if stands.over:
                        _end(self.ledger, trade, stands, nothing, self.ask)
                    held += trade['quantity'] if stands.unknown else stands.held
                except Exception:                            # noqa: BLE001
                    held += trade['quantity']
        return held

    def _direct(self, said: Tuple[str, Optional[str]], args: Any, words: List[str]) -> Judged:
        """An order without a proposal has no stop, and nothing of it is written down: it may close and not open."""
        sells, option = said[-1] == 'sell' or said[0] == 'sell', said[0] == 'options'
        symbol, size = str(args.symbol).upper(), _number(getattr(args, 'quantity', None))
        kind = 'OPT' if option else 'FUT' if getattr(args, 'expiration', None) else str(getattr(args, 'sectype', None) or 'STK').upper()
        # A future and an option are held under a longer name: 1OZG7.
        rows = [row for row in read_book(self.ask).positions if str(row.get('secType')) == kind and (_number(row.get('position')) or 0.0) * (1 if sells else -1) > 0
                and (str(row.get('symbol')).upper() == symbol or kind in ('FUT', *_OPTIONS) and str(row.get('symbol')).upper().startswith(symbol))]
        if size and any(size <= abs(row['position']) + _EPS for row in rows):
            return Judged(words)
        return Judged(words, f'a called LLM opens with `propose` and `approve`, with a stop: `{" ".join(filter(None, said))}` is for what is held, and up to its size. '
                             '`close SYMBOL --yes` or `close --conid N --yes` closes; of a currency pair, propose the other side of the same size')

    def after(self, said: Tuple[str, Optional[str]], answer: str) -> None:
        """The order numbers of what closed something, or will: at what it was filled is asked later (``settle``). A stop that was moved is
        one of these. It was not (2026-12-29): the trade that it ended was closed "by another hand", and its result in no record."""
        if said in self.CLOSES:
            with contextlib.suppress(ValueError):
                for number in _order_ids(json.loads(answer)):
                    self.ledger.write(kind='close', desk=self.agent, order_id=number)

    def over(self, text: str) -> None:
        """A call has ended: what the session wrote of its trades is kept, and at what the closing orders were filled."""
        review(self.ledger, self.agent, text)
        with self.ledger.held():
            settle(self.ledger, self.ask)

    def facts(self) -> Dict[str, Any]:
        with self.ledger.held():
            return self.in_words(read_book(self.ask))

    def in_words(self, book: Book) -> Dict[str, Any]:
        """For the LLM that is called: what is left, what it has open, what it has to look back on, and how it did."""
        left, _, why = self._left(book, 'STK')
        done = results(self.ledger, self.agent, book, self.ask)
        ended = [each for each in done if each['ended']]
        reviewed = {line['proposal'] for line in self.ledger.of('review')}
        return {'one_trade_may_lose': _money(min(book.worth * self.a_trade_pct / 100, left), book.currency),
                'all_open_trades_of_called_llms_may_lose': f'{_money(book.worth * self.all_trades_pct / 100, book.currency)} together, {_money(left, book.currency)} of it are left',
                **({'nothing_is_opened': why} if why else {}),
                'open': [in_words(each) for each in done if not each['ended']] or 'none', 'your_record': record(done)['says'],
                **({'to_look_back_on': [in_words(each) for each in ended if each['proposal'] not in reviewed][-5:]} if any(each['proposal'] not in reviewed for each in ended) else {})}


def _not_said(confidence: Any, thesis: Any, reasoning: Any) -> str:
    chance = _number(confidence)
    missing = [*(['--confidence, the chance from 0.01 to 0.99 that it ends with a gain after costs'] if not chance or not 0 < chance < 1 else []),
               *(['--thesis, what would show that it is wrong'] if not str(thesis or '').strip() else []), *(['--reasoning, why now and by which figures'] if not str(reasoning or '').strip() else [])]
    return f'what opens a position states {" and ".join(missing)}' if missing else ''


def _order_ids(answer: Any) -> List[int]:
    if isinstance(answer, list):
        return [number for each in answer for number in _order_ids(each)]
    if not isinstance(answer, dict):
        return []
    own = answer.get('order_id')
    return ([own] if isinstance(own, int) and not isinstance(own, bool) and own > 0 else []) + [number for each in answer.values() if isinstance(each, (dict, list)) for number in _order_ids(each)]


# ── what came of them ────────────────────────────────────────────────────────

def _costs(trade: Dict[str, Any], quantity: float, price: float) -> float:
    """Of one order, about, in the account's currency: the figures that an LLM is told as well (``briefing``)."""
    from trader.simulation.commission import IBKR_FIXED_STOCK
    rule = IBKR_FIXED_STOCK.get(trade['currency'])
    if trade['sec_type'] == 'STK' and rule:
        return rule.charge(quantity, price) * trade['rate']
    return {'FUT': 0.85 * quantity, 'OPT': 0.65 * quantity, 'FOP': 0.65 * quantity}.get(trade['sec_type'], 2.0) * trade['dollar']


def results(ledger: Ledger, desk: Optional[str], book: Book, ask: Ask) -> List[Dict[str, Any]]:
    """Every trade that was filled or can still be, the oldest first."""
    open_ = {trade['proposal']: stands for trade, stands in standings(ledger, book, ask)}
    _put_right(ledger, book, ask)
    ended, reviews, said = ledger.ended(), {line['proposal']: line['words'] for line in ledger.of('review')}, []
    for trade in ledger.trades():
        number = trade['proposal']
        end, stands = ended.get(number), open_.get(number)
        if desk is not None and trade['desk'] != desk or end is None and stands is None or end is not None and end['outcome'] == 'not filled':
            continue
        said.append({**trade, 'ended': end is not None, **({**{name: end[name] for name in ('exit', 'result', 'r', 'outcome')}, 'filled_at': end.get('entry'), 'costs': end.get('costs'), 'costs_known': bool(end.get('costs_known'))} if end else {}),
                     **({'held': stands.held, 'waits': stands.waits, 'can_still_lose': round(stands.loss, 2), 'filled_at': stands.entry, 'so_far': _so_far(trade, stands, book)} if stands else {}), **({'review': reviews[number]} if number in reviews else {})})
    return said


def _so_far(trade: Dict[str, Any], stands: Standing, book: Book) -> Optional[str]:
    """What the broker says that it has made: where the position is this trade and nothing else, and never of a pair, which has no position there."""
    rows = [row for row in book.positions if row.get('conId') == trade['con_id'] and _number(row.get('position'))]
    if len(rows) != 1 or rows[0]['position'] != stands.held * (1 if trade['action'] == 'BUY' else -1) or _number(rows[0].get('unrealizedPNL')) is None:
        return None
    return f'{rows[0]["unrealizedPNL"]:+,.2f} {rows[0].get("currency") or trade["currency"]}'


def _charged(orders: Any, book: Book, ask: Ask) -> Optional[float]:
    """What IBKR charged for them, in the currency of the account; None: it has not said it of all of them, or it cannot be read."""
    try:
        said = {row.get('order_id'): row for row in _data(ask(['fees', *(str(number) for number, _, _ in orders)]), list, 'what was charged')}
        rows = [(said.get(number) or {}, size, part) for number, size, part in orders]
        if not rows or any((_number(row.get('quantity')) or 0.0) + _EPS < size or not row.get('fees') for row, size, _ in rows):
            return None
        return sum(fee * rate_of(currency, book, ask) * part for row, _, part in rows for currency, fee in row['fees'].items())
    except Exception:                                        # noqa: BLE001 - it is asked again with the next look at the results
        return None


def _put_right(ledger: Ledger, book: Book, ask: Ask) -> None:
    """A trade ends a moment before IBKR says what it cost: then its result is about, until it has."""
    trades = {trade['proposal']: trade for trade in ledger.trades()}
    for number, end in ledger.ended().items():
        if end.get('gross') is not None and not end.get('costs_known') and time.time() - end['epoch'] < 7 * 86400 and (costs := _charged(end.get('orders') or [], book, ask)) is not None:
            ledger.write(**{**{name: value for name, value in end.items() if name != 'epoch'}, **_net(end['gross'], costs, end['planned']), 'costs_known': True, 'epoch': end['epoch']})


def _net(gross: float, costs: float, planned: float) -> Dict[str, Any]:
    return {'costs': round(costs, 2), 'result': round(gross - costs, 2), 'r': round((gross - costs) / planned, 2) if planned else None, 'outcome': 'gain' if gross > costs else 'loss'}


def _end(ledger: Ledger, trade: Dict[str, Any], stands: Standing, book: Book, ask: Ask) -> None:
    line: Dict[str, Any] = {'kind': 'result', 'proposal': trade['proposal'], 'desk': trade['desk'], 'con_id': trade['con_id'], 'action': trade['action'], 'by_orders': stands.by_orders,
                            'entry': stands.entry, 'exit': None, 'result': None, 'r': None, 'outcome': 'not filled'}
    if stands.over != 'not filled':
        size = sum(quantity for quantity, _ in stands.exits)
        line['outcome'] = 'not known: it was closed by another hand' if stands.over != 'closed' else 'not known: at what price is not known'
        if stands.over == 'closed' and stands.entry is not None and size and all(price is not None for _, price in stands.exits):
            leaves = sum(quantity * (price or 0.0) for quantity, price in stands.exits) / size
            gain = (stands.entry - leaves if trade['action'] == 'SELL' else leaves - stands.entry) * size * trade['point']
            costs, planned = _charged(stands.orders, book, ask), trade['loss'] * size / trade['quantity']
            known = costs is not None
            if costs is None:
                costs = _costs(trade, size, stands.entry) + sum(_costs(trade, quantity, price or 0.0) for quantity, price in stands.exits)
            line.update({'exit': leaves, 'gross': gain, 'planned': planned, 'orders': [list(each) for each in stands.orders], 'costs_known': known, **_net(gain, costs, planned)})
    ledger.write(**line)


def in_words(each: Dict[str, Any]) -> str:
    words = [f'#{each["proposal"]} {each["action"]} {figure(each["quantity"])} {each["contract"]} at {figure(each.get("filled_at") or each["entry"])}', f'stop {figure(each["stop"])}' if each.get('stop') is not None else 'no stop',
             *([f'target {figure(each["target"])}'] if each.get('target') is not None else []), f'chance given {each["confidence"]:.0%}', f'wrong if: {re.sub("^ *wrong( if)?:? *", "", each["thesis"], flags=re.IGNORECASE)}']
    if not each['ended'] and each.get('waits'):
        words.append(f'{figure(each["held"])} of {figure(each["quantity"])} filled so far, the rest waits' if each.get('held') else 'NOT FILLED YET')
    if not each['ended'] and each.get('so_far'):
        words.append(f'so far {each["so_far"]} before what it costs to close')
    if each['ended']:
        words.append(f'closed at {figure(each["exit"])}, {each["result"]:+,.2f} {each["base"]} after {"" if each.get("costs_known") else "about "}its costs' + (f' ({each["r"]:+.2f} of what it risked)' if each['r'] is not None else '') if each['result'] is not None else f'result {each["outcome"]}')
    return ', '.join(words)


def record(trades: List[Dict[str, Any]]) -> Dict[str, Any]:
    """How the chances that were given compare with what came."""
    done = [each for each in trades if each['ended'] and each['result'] is not None]
    if not done:
        return {'closed': 0, 'says': 'no trade has ended yet'}
    won, given = sum(each['result'] > 0 for each in done), sum(each['confidence'] for each in done) / len(done)
    risked = [each['r'] for each in done if each['r'] is not None]
    groups = []
    for low, high in ((0.0, 0.5), (0.5, 0.6), (0.6, 0.7), (0.7, 1.0)):
        some = [each for each in done if low <= each['confidence'] < high]
        if some:
            groups.append({'given': f'{low:.0%} to {high:.0%}', 'trades': len(some), 'won': sum(each['result'] > 0 for each in some)})
    base = done[-1]['base']
    said = {'closed': len(done), 'won': won, 'won_pct': round(won / len(done) * 100, 1), 'chance_given_pct': round(given * 100, 1), 'result': round(sum(each['result'] for each in done), 2), 'currency': base,
            'mean_r': round(sum(risked) / len(risked), 2) if risked else None, 'brier': round(sum((each['confidence'] - (each['result'] > 0)) ** 2 for each in done) / len(done), 3), 'by_chance_given': groups}
    said['says'] = (f'{len(done)} closed, {won} with a gain ({won / len(done):.0%}, and {given:.0%} was the chance given), {said["result"]:+,.2f} {base} after their costs'
                    + (f' (of {about} about what IBKR charges, which it has not said)' if (about := sum(not each.get('costs_known') for each in done)) else '')
                    + (f', {said["mean_r"]:+.2f} of what was risked on average' if risked else '') + (f'. Under {FEW} trades that says nothing yet' if len(done) < FEW else ''))
    return said


_REVIEW = re.compile(r'^[*#\s-]*REVIEW\s*:?\s*#?(\d+)\s*[:.-]?\s*(.+)$', re.IGNORECASE)


def reviews_of(text: str) -> List[Tuple[int, str]]:
    return [(int(found[1]), private.without(found[2].strip(' *'))[:600]) for line in text.splitlines() if (found := _REVIEW.match(line.strip()))]


def review(ledger: Ledger, desk: str, text: str) -> int:
    """What a session wrote of trades of its own that have ended."""
    own, there = {line['proposal'] for line in ledger.of('trade') if line['desk'] == desk}, {line['proposal'] for line in ledger.of('review')}
    kept = [(number, words) for number, words in reviews_of(text) if number in own - there]
    for number, words in kept:
        ledger.write(kind='review', proposal=number, desk=desk, words=words)
    return len(kept)
