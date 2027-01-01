"""``mmr triggers``: what an LLM, or a person, types to be told when something happens.

``add`` registers, ``wait`` blocks until there is something and prints it. What a trigger attaches
are ``mmr`` commands that only read (``snapshot {symbol}``, ``portfolio-snapshot``): they are run
when the signal is handed over, so that a decision is made on what is true then.
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import json
import math
import os
import re
import shlex
import signal
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from trader.triggers import account, briefing, clock, desk_trades, private, risk_budget
from trader.triggers.book import named
from trader.triggers.conditions import figure, seconds

EXAMPLES = '''Examples:
  triggers add breakout --price "AAPL above 200" --currency USD --expires 6h --ask "Does the breakout hold? Buy or leave it."
  triggers add band --price "AAPL above 200" --price "AAPL below 180" --currency USD --expires 1d      # either
  triggers add holds --price "AAPL above 200 for 5m" --currency USD --expires 6h      # it gets there and stays for five minutes
  triggers add drop --price "SPY falls 0.5% within 10m" --currency USD --expires 5d --repeat   # from its highest in ten minutes
  triggers add ends --order any --expires 5d --repeat                    # an order ended: filled, cancelled, rejected
  triggers add pain --position "any loses 5%" --expires 5d --repeat --cooldown 1h
  triggers add orb --signal "orb_*" --attach "snapshot {symbol}" --attach portfolio-snapshot --expires 1d --repeat
  triggers add both --expires 1d --when '{"then": [{"signal": "orb_*", "action": "BUY"}, {"order": "filled"}], "within": "10m"}'
  triggers add flat --at "close-10m NYSE" --expires 5d --repeat --ask "Close everything."      # on every trading day, short ones included
  triggers add stuck --expires 1h --when '{"no": {"order": "filled", "order_id": 1934}, "for": "10m"}'   # order 1934 is still not filled
  triggers add dip --expires 1d --when '{"on": {"price": "GLD", "below": 330}, "while": {"price": "SPY", "above": 700}}'
  triggers wait --timeout 10m               # blocks until something fires, prints it and ends
  triggers wait --done 5 --outcome "bought 10" --timeout 10m
  triggers list                             # what is being watched, and how each one stands

Joins of --when: any, all, then (in order), count (times), after ... unless (something that does NOT follow);
all of these but any need a "within", and join things about one instrument unless "same_symbol" is false
("same_order": true: about one order). A count with "distinct": "strategy" is of different strategies.
"all" is of things that HAPPEN: "GLD goes below 330 and SPY goes above 700, within an hour". What only has to
be so at that moment is "on" ... "while". "no" ... "for" is a time in which something did not happen.
There is no trigger on volume or on news: use --at "every 30m NYSE" and --attach "news AAPL".

While you are busy with a call, --when-busy says what becomes of the next signals of a trigger:
  latest   only the newest is kept (what a price does if nothing is stated)
  batch    batch[:SECONDS[:MAX]]: given together (batch:2:20 is what everything else does)
  queue    queue[:MAX]: each a call of its own, in order
  drop     not kept
A call is given again until it is named with --done.'''

NO_TIME = 'a duration like 90s, 10m, 2h or 1d'


def _duration(text: str) -> float:
    try:
        return seconds(text)
    except ValueError as ex:
        raise argparse.ArgumentTypeError(str(ex))


def _percent(text: str) -> float:
    try:
        number = float(str(text).strip().removesuffix('%'))
    except ValueError:
        number = math.nan
    if not 0 < number <= 5:
        raise argparse.ArgumentTypeError(f'a percentage of the account above 0 and up to 5, like 0.25, not {text!r}')
    return number


def _minutes(text: str) -> float:
    if not 10 <= (time_s := _duration(text)) <= 3600:
        raise argparse.ArgumentTypeError(f'from 10s to 1h, not {text!r}')
    return time_s


def _three(text: str, what: str, tests: Dict[str, str], subject: str) -> Dict[str, Any]:
    parts = str(text).rsplit(None, 2)
    test = tests.get(parts[1].lower()) if len(parts) == 3 else None
    in_percent = test is not None and test.endswith('_pct')
    try:
        figure = parts[2].removesuffix('%') if test and parts[2].endswith('%') == in_percent else ''
        # 1,250.5 is a number; what 1,5 is depends on who writes it.
        number = float(figure.replace(',', '')) if re.fullmatch(r'\d+(\.\d+)?|\.\d+|\d{1,3}(,\d{3})+(\.\d+)?', figure) else math.nan
    except ValueError:
        number = math.nan
    if not math.isfinite(number):
        raise argparse.ArgumentTypeError(f'{what} is like ' + ' or '.join(
            f'"{subject} {word} {"5%" if tests[word].endswith("_pct") else "200"}"' for word in tests) + f'. Got {text!r}')
    return {'subject': parts[0], 'test': test, 'number': number}


def _price(text: str) -> Dict[str, Any]:
    what, joined, within = str(text).partition(' within ')
    what, stays, how_long = (what, '', '') if joined else what.partition(' for ')
    read = _three(what, 'a price', {'above': 'above', 'below': 'below', 'moves': 'moves_pct', 'falls': 'falls_pct', 'rises': 'rises_pct'}, 'AAPL')
    return {'price': read['subject'], read['test']: read['number'], **({'within': within.strip()} if joined else {'for': how_long.strip()} if stays else {})}


def _position(text: str) -> Dict[str, Any]:
    read = _three(text, 'a holding', {'loses': 'loses_pct', 'gains': 'gains_pct'}, 'any')
    return {'position': read['subject'], read['test']: read['number']}


def _order(text: str) -> Dict[str, Any]:
    event, _, which = str(text).strip().partition(' ')
    which = which.strip()
    if re.fullmatch(r'#[1-9]\d*', which):
        return {'order': event, 'order_id': int(which[1:])}
    if which.startswith('#'):
        raise argparse.ArgumentTypeError(f'{which} is no order: `orders` shows their numbers, like #1934')
    return {'order': event, **({'symbol': which} if which else {})}


def _at(text: str) -> Dict[str, Any]:
    try:
        clock.read(text)
    except ValueError as ex:
        raise argparse.ArgumentTypeError(str(ex))
    return {'time': text}


def _usd(text: str) -> float:
    try:
        amount = float(text)
    except ValueError:
        amount = math.nan
    if not math.isfinite(amount) or amount <= 0:
        raise argparse.ArgumentTypeError(f'an amount of USD above 0, not {text!r}')
    return amount


def _document(text: str) -> Any:
    try:
        if text.startswith('@'):
            with open(text[1:]) as file:
                text = file.read()
        return json.loads(text)
    except (OSError, ValueError) as ex:
        raise argparse.ArgumentTypeError(f'--when is a condition in JSON, or @FILE that holds one ({ex})')


def add_parser(sub: Any, formatter: Any) -> None:
    parser = sub.add_parser('triggers', help='Be told when something happens: prices, signals, orders, holdings',
                            epilog=EXAMPLES, formatter_class=formatter)
    actions = parser.add_subparsers(dest='trigger_action')

    def action(name: str, words: str) -> Any:
        made = actions.add_parser(name, help=words, epilog=EXAMPLES if name in ('add', 'wait') else None, formatter_class=formatter)
        made.add_argument('--as', dest='agent', default=None if name in ('list', 'results', 'calls') else 'default',
                          help='Whose triggers: a name of your own' + (' (everybody\'s if none is stated)' if name in ('list', 'results', 'calls') else ' (default: default)'))
        return made

    listed = action('list', 'The active triggers and how each one stands')
    listed.add_argument('--all', action='store_true', help='Those that fired, expired or were removed as well')
    add = action('add', 'Register a trigger')
    add.add_argument('name', help='A name to find it by')
    add.add_argument('--when', type=_document, action='append', help='The condition in JSON, or @FILE')
    add.add_argument('--price', dest='when', type=_price, action='append', help='"AAPL above 200", "AAPL below 180", "AAPL above 200 for 5m" (and not under it again in that time), "AAPL moves 3%%", "AAPL falls 1%% within 10m" (from its highest in that time; "moves" either way), "AAPL rises 2%%" (from its lowest since then)')
    add.add_argument('--signal', dest='when', type=lambda text: {'signal': text}, action='append', help='A strategy, a pattern like orb_*, or any')
    add.add_argument('--order', dest='when', type=_order, action='append', help='filled, cancelled, rejected, any of the three, or partly_filled; with a symbol: "filled AAPL"; or of one order: "filled #1934"')
    add.add_argument('--at', dest='when', type=_at, action='append', help='"close-10m NYSE", "open+5m ASX", "15:50 NYSE", "08:00 Europe/London", "every 30m NYSE", or a date and time with its zone')
    add.add_argument('--position', dest='when', type=_position, action='append', help='"any loses 5%%", "AAPL gains 10%%", on the day')
    for flag, words in (('--currency', 'Which listing the --price of a ticker means: USD, GBP, ...'), ('--exchange', 'The same, by its exchange'),
                        ('--sectype', 'What it is, when it is no stock: FUT, CASH, IND, ...')):
        add.add_argument(flag, default='', help=words)
    add.add_argument('-e', '--expiration', default='', help='A future by its month: YYYY-MM')
    add.add_argument('--multiplier', default='', help='And by its size, where there are two of one month: 5000 or 1000 ounces of silver')
    add.add_argument('--expires', type=_duration, required=True, help=f'How long it watches: {NO_TIME}')
    add.add_argument('--ask', default='', help='The question to be asked when it fires')
    add.add_argument('--note', default='', help='What you want to be reminded of: why you set it')
    add.add_argument('--attach', action='append', default=[], help='A reading mmr command to run then, like "snapshot {symbol} --currency {currency}"; also {exchange}, {sectype}, {expiration}, {multiplier} of what fired. Repeatable')
    add.add_argument('--repeat', action='store_true', help='Keep watching after it fired (it fires once otherwise)')
    add.add_argument('--cooldown', type=_duration, default=None, help=f'With --repeat: how long it stays silent after it fired, {NO_TIME}')
    add.add_argument('--priority', type=int, default=0, help='Higher ones come first when several are ready')
    add.add_argument('--when-busy', default='', help='latest, batch[:SECONDS[:MAX]], queue[:MAX] or drop')
    remove = action('remove', 'Stop watching')
    remove.add_argument('name', help='The trigger')
    wait = action('wait', 'Block until something fires, print it and end')
    wait.add_argument('--timeout', type=_duration, default=300.0, help=f'How long to wait at most: {NO_TIME} (default 5m)')
    wait.add_argument('--done', type=int, default=None, help='The number of the call you are done with')
    wait.add_argument('--outcome', default='', help='With --done: what you decided, for the record')
    calls = action('calls', 'What was handed over, and what came of it')
    calls.add_argument('--limit', type=int, default=20, help='How many (default 20)')
    run = action('run', 'Call an LLM for every signal, when no session is waiting')
    run.add_argument('--with', dest='harness', default='claude', help='claude or codex, each with mmr as its only tool; or a command that reads the prompt on standard input')
    run.add_argument('--unconfined', action='store_true', help='With such a command: its `mmr` is held to the same list, but MMR cannot keep it from anything else it can do on this machine')
    run.add_argument('--model', default='', help='The model of claude or codex; theirs if nothing is stated')
    run.add_argument('--time', type=_minutes, default=600.0, help=f'How long one call may take: {NO_TIME} (default 10m)')
    run.add_argument('--max-usd', type=_usd, default=2.0, help='What one call may cost (default 2). claude keeps to it. Codex does not say what it cost: each call counts as this much, whatever it was')
    run.add_argument('--max-usd-per-day', type=_usd, default=20.0, help='And all calls in 24 hours (default 20): a call that may not fit waits')
    run.add_argument('--risk-per-trade', type=_percent, default=risk_budget.A_TRADE_PCT, help='What a trade that it opens may lose at its stop, in percent of the account (default %(default)s)')
    run.add_argument('--risk-all-trades', type=_percent, default=risk_budget.ALL_TRADES_PCT, help='And all open trades of called LLMs together, those of other agents too (default %(default)s)')
    results = action('results', 'What the called LLMs traded: what each was expected to do, what came of it, and how good the chances were that they gave')
    results.add_argument('--limit', type=int, default=20, help='How many trades to show, the newest (default 20); the record is of all')
    prompt = action('prompt', 'Show what an LLM that is called now would be told, and call none')
    for each in (run, prompt):
        each.add_argument('--without-account', action='store_true', help='Do not tell it how the account stands (positions, cash, orders, limits). It can still ask `mmr`')
    limit = action('limit', 'How often you are called at most')
    limit.add_argument('--max-per-day', type=int, default=None, help='Calls in 24 hours (200 if nothing is stated)')
    limit.add_argument('--min-gap', type=_duration, default=None, help=f'Between two calls: {NO_TIME}')


# ── the service ──────────────────────────────────────────────────────────────

class TriggerClient:
    """The commands' side of trigger_service. A service that restarts under a ``wait`` is asked again."""

    def __init__(self, config: Dict[str, Any]):
        from trader.triggers.service import DEFAULT_PORT
        # The port is asked of the environment too: a trader.yaml from before the service does not name it.
        self.address = str(config.get('zmq_strategy_rpc_server_address') or 'tcp://127.0.0.1')
        self.port = int(os.environ.get('ZMQ_TRIGGER_RPC_SERVER_PORT') or config.get('zmq_trigger_rpc_server_port') or DEFAULT_PORT)
        self.client: Any = None
        self.answered = False
        self.reader = f'wait:{uuid.uuid4().hex}'

    def ask(self, method: str, *args: Any, timeout: float = 30.0) -> Any:
        from trader.messaging.clientserver import RPCClient, consume
        if self.client is None:
            client: Any = RPCClient(self.address, self.port, timeout=40)
            asyncio.run(client.connect())
            if not client.wait_ready(2.0):
                client.close()
                raise ConnectionError(f'trigger_service does not answer at {self.address}:{self.port}. It is started with the stack '
                                      f'(`./run.sh restart` after an update); `mmr logs` has what it said')
            self.client = client
        answer = consume(getattr(self.client.rpc(timeout=timeout), method)(*args))
        self.answered = True
        return answer

    def close(self) -> None:
        if self.client is not None:
            self.client.close()
            self.client = None


# ── words ────────────────────────────────────────────────────────────────────

def _when(at: Optional[float]) -> Optional[str]:
    return None if at is None else dt.datetime.fromtimestamp(at).astimezone().isoformat(timespec='seconds')


def dated(value: Any) -> Any:
    """The same document with its moments (``at``, ``..._at``) as ISO text."""
    if isinstance(value, dict):
        return {key: _when(each) if isinstance(each, (int, float)) and (key == 'at' or str(key).endswith('_at')) else dated(each)
                for key, each in value.items()}
    return [dated(each) for each in value] if isinstance(value, list) else value


def _old(event: Dict[str, Any]) -> str:
    """Of a price that is not live."""
    traded = event.get('traded_at', 'not known')
    return '' if not event.get('data') else f', {event["data"]} data' + (', how old is not known' if traded == 'not known' else f' of {traded if isinstance(traded, str) else _when(traded)}')


def _which(symbol: Any, what: Dict[str, Any], conid: Any) -> str:
    """A share and an option on it have one symbol, and so have two months of a future."""
    kind = what.get('type', 'not known')
    if kind in ('STK', 'CASH'):
        return str(symbol)
    more = [part for part in (what.get('last_trade'), figure(what['strike']) if what.get('strike') else None, what.get('right')) if part]
    return ' '.join(str(part) for part in (symbol, *more, '' if kind == 'not known' else kind, '' if more or not conid or kind in ('IND', 'CMDTY') else f'(conId {conid})') if part)


def in_words(event: Dict[str, Any], then: bool = False) -> str:
    """``then``: it was some time before all that was asked for had happened."""
    kind, symbol, price, what = event.get('kind'), event.get('symbol') or event.get('conid'), event.get('price'), event.get('instrument') or {}
    symbol = _which(_named_by(event) or symbol, what, event.get('conid'))
    quoted = what.get('quoted_in', 'not known')
    unit = '' if quoted == 'not known' or what.get('type') == 'CASH' else f' (in {quoted})' if '/' in quoted else f' {quoted}'
    if kind == 'price':
        was = f' (was {figure(event["was"])})' if event.get('was') is not None else ''
        return f'{symbol} {"got to" if then else "is at"} {figure(price)}{unit}{f" at {_when(event["at"])}" if then else ""}{was}{_old(event)}'
    if kind == 'time':
        return f'it is time, {event["time"]}' + (f' ({event["says"]})' if event.get('says') else '') + (f' (it came {event["missed"]} times more while nobody was here)' if event.get('missed') else '')
    if kind == 'start':
        return f'no {event.get("of", "such thing")} since {_when(event["at"])} ({event["since"]})' + ('; ' + ', '.join(f'order {each["order_id"]} ({each["action"]} {each["symbol"]}) was {each["was"]} at {each["at"] if isinstance(each["at"], str) else _when(each["at"])}' for each in event['fate'])
                                                                                          + ': nothing more comes of it' if event.get('fate') else '')
    if kind == 'position':
        return f'{symbol} is {"down" if event["day_pct"] < 0 else "up"} {figure(abs(event["day_pct"]))}% on the day'
    at = f' at {figure(price)}{unit}' if price else ''
    if kind == 'signal':
        return f'{event.get("strategy")}: {event.get("action")} signal on {symbol}{at}'
    left = f', {figure(event["left"])} left' if event.get('left') else ''
    return f'order {event.get("order_id")} {str(kind).replace("_", " ")}: {event.get("action")} {figure(event.get("quantity") or 0)} {symbol}{at}{left} ({event.get("strategy")})'


def _found_in_words(found: Dict[str, Any]) -> List[str]:
    """What happened, and what did not: with two silences asked for, which one it was."""
    begun = [event['at'] for event in found['events'] if event.get('kind') == 'start']
    whole = found.get('at') if isinstance(found.get('at'), (int, float)) else -math.inf
    left, last = found.get('of', 0) - len(found['events']), max((event['at'] for event in found['events'] if isinstance(event.get('at'), (int, float))), default=0.0)

    def before(event: Dict[str, Any]) -> str:
        """Of one that is a minute older than the newest: a signal of half an hour ago is worth less than the one that came now."""
        age = last - event['at'] if isinstance(event.get('at'), (int, float)) and event.get('kind') not in ('time', 'start') else 0.0
        return '' if age < 60 else f', {age / 60:.0f} min before the last of these' if age < 7200 else f', {age / 3600:.1f} hours before the last of these'
    return ([f'{left} earlier ones that are not shown'] if left > 0 else []) + [in_words(event, isinstance(event.get('at'), (int, float)) and event['at'] < whole - 0.001) + _while(event) + before(event) for event in found['events']] + [
        f'no {each["of"]} from then to {_when(each["to_at"])}' for each in found.get('absent', []) if each['from_at'] not in begun]


def _while(event: Dict[str, Any]) -> str:
    said = [f'{each["is"]} was {"so" if each["so"] else "not so"} (since {_when(each["since_at"])}; the number at that moment is not known)' if 'so' in each else
            f'{_which(each["of"], each.get("instrument") or {"type": "STK"}, (each.get("instrument") or {}).get("conId"))} at ' + (f'{figure(each["day_pct"])}%' if 'day_pct' in each else f'{figure(each["price"])}{_old(each)}') + f' ({_when(each["at"])})' for each in event.get('while', [])]
    return f' while {" and ".join(said)}' if said else ''


def document_in_words(node: Any, whose: bool = False) -> str:
    """A condition, short: ``AAPL above 200``, ``signal orb_*, then (order filled or order cancelled) within 10m``. ``whose``:
    also that a join is about one instrument, which nobody had to say."""
    if not isinstance(node, dict):
        return str(node)

    def inner(part: Any) -> str:
        words = document_in_words(part, whose)
        return f'({words})' if isinstance(part, dict) and not part.keys().isdisjoint(('any', 'all', 'then', 'count', 'after', 'no', 'on')) else words
    within = f' within {node["within"]}{"s" if isinstance(node.get("within"), (int, float)) else ""}' if 'within' in node else ''
    if within and not node.keys().isdisjoint(('all', 'then', 'count', 'after')):
        within += ', each of another strategy' if 'distinct' in node else ''
        within += ', of one order' if node.get('same_order') else ', of one instrument' if whose and node.get('same_symbol', True) else ''
    for how, word in (('any', ' or '), ('all', ' and '), ('then', ', then ')):
        if how in node:
            words = word.join(map(inner, node[how]))
            return words + (f', all{within}' if within and ' within ' in words else within)
    if 'no' in node:
        return f'no {inner(node["no"])} for {node.get("for")}{"s" if isinstance(node.get("for"), (int, float)) else ""}'
    if 'on' in node:
        return f'{inner(node["on"])} while {inner(node["while"])}'
    if 'count' in node:
        return f'{node["times"]} times {inner(node["count"])}{within}'
    if 'after' in node:
        return f'{inner(node["after"])} and no {inner(node["unless"])}{within}'
    kind = next((each for each in ('price', 'signal', 'order', 'position', 'time') if each in node), next(iter(node)))
    node = {**node, 'for': f'{node["for"]}s'} if isinstance(node.get('for'), (int, float)) else node
    rest = ' '.join(f'#{value}' if key == 'order_id' else f'{key.replace("_pct", "")} {value if isinstance(value, int) else figure(value)}{"%" if key.endswith("_pct") else ""}' if isinstance(value, (int, float)) else f'for {value}' if key == 'for' else str(value)
                    for key, value in node.items() if key not in (kind, 'within')) + within
    return ' '.join(part for part in ({'price': '', 'position': 'holding', 'time': 'it is'}.get(kind, kind), str(node[kind]), rest) if part)


# ── what is attached ─────────────────────────────────────────────────────────

MAX_ATTACHED, ATTACHED_CHARS, ATTACHED_SECONDS = 10, 20_000, 40
# Each asks a service or a vendor, ends by itself and changes nothing, not even that a proposal has expired (which
# `proposals` writes down) or a table that is not there yet (which every command on the trading database makes).
ATTACHABLE = frozenset([(name, None) for name in ('snapshot', 'recent', 'glance', 'portfolio-snapshot', 'portfolio', 'positions', 'orders', 'trades', 'account', 'market-hours',
                                                  'resolve', 'news', 'scan', 'movers')] + [(name, action) for name, actions in {
    'options': ('expirations', 'chain', 'snapshot', 'implied'), 'forex': ('snapshot', 'quote', 'convert', 'movers'),
    'financials': ('balance', 'income', 'cashflow', 'ratios', 'filing')}.items() for action in actions])


def _named_by(event: Dict[str, Any]) -> Optional[str]:
    """Its symbol as it is typed. A pair is named whole or not at all: `forex snapshot EUR` is EUR/USD, whatever fired."""
    what = event.get('instrument') or {}
    if what.get('type') != 'CASH':
        return event.get('symbol')
    return next((name for name in (what.get('symbol'), event.get('symbol')) if name and len(name) == 6), None)


def attached_words(command: str, event: Dict[str, Any]) -> List[str]:
    """The command for what fired. ``ValueError`` where a value it needs is not known. An option that asks for the month or the size of an instrument that has
    none is left out: one trigger can wait for a future and for a pair ("tour_*"), and has one command for both."""
    what, month = event.get('instrument') or {}, str((event.get('instrument') or {}).get('last_trade') or '')
    values = {'symbol': _named_by(event), 'currency': what.get('currency'), 'exchange': what.get('exchange'), 'sectype': what.get('type'),
              'expiration': f'{month[:4]}-{month[4:6]}-{month[6:]}' if len(month) == 8 else month, 'multiplier': what.get('multiplier')}
    words = shlex.split(command) or ['']
    for name, value in values.items():
        if value in (None, '', 'not known') and name in ('expiration', 'multiplier') and words[0] != 'options' and what.get('type') in ('STK', 'CASH', 'IND', 'CMDTY', 'CRYPTO'):
            options = ('--expiration', '-e') if name == 'expiration' else ('--multiplier',)
            of_none = [i for i, word in enumerate(words) if word == f'{{{name}}}' and i and words[i - 1] in options]
            words = [word for i, word in enumerate(words) if i not in of_none and i + 1 not in of_none and word != f'--{name}={{{name}}}']
        if value in (None, '', 'not known') and any(f'{{{name}}}' in word for word in words):
            raise ValueError(f'the {name} of what fired is not known')
        words = [word.replace(f'{{{name}}}', str(value)) for word in words]
    if left := sorted({each for word in words for each in re.findall(r'\{\w*\}', word)}):
        raise ValueError(f'{", ".join(left)} is nothing that an event has; there are ' + ', '.join(f'{{{name}}}' for name in values))
    return words


def _names(args: Any, symbol: str) -> bool:
    return any(str(each).upper() == symbol.upper() for value in vars(args).values() for each in (value if isinstance(value, list) else [value]))


def is_of_another(answer: Any, symbol: str, con_id: Any) -> Optional[str]:
    """Why this answer to a command that names ``symbol`` is not about ``con_id``; None if it is, or does not say. What a command states can be right and
    still mean another listing: without a currency, BHP is the one that the local catalogue has."""
    said = answer.get('data') if isinstance(answer, dict) else None
    rows = [row for row in (said if isinstance(said, list) else [said]) if isinstance(row, dict)]
    numbers = [(row.get('instrument') if isinstance(row.get('instrument'), dict) else row).get('conId') for row in rows if row is said or str(row.get('symbol')).upper() == symbol.upper()]
    others = [each for each in numbers if type(each) is int and each > 0 and each != con_id]
    return f'{symbol} is conId {con_id} here, and this command answers for conId {others[0]}: state --currency {{currency}} or --exchange {{exchange}}' if others and type(con_id) is int else None


def names_what_fired(args: Any, event: Dict[str, Any]) -> None:
    """``args``: the command as the parser read it. ``ValueError`` where a command that names the symbol of what fired could mean another instrument: the share of an
    option, New York's BHP for Sydney's. What the command states is compared, not whether it states something."""
    what, symbol = event.get('instrument') or {}, str(_named_by(event) or '')
    if not _names(args, symbol):
        return
    if getattr(args, 'source', None) in ('twelvedata', 'massive') and args.command != 'forex' and what.get('type') != 'STK':
        raise ValueError(f'{symbol} is {what.get("type", "not known")} here, and {args.source} quotes shares: leave --source out, or state --source ib')
    kind, stated = what.get('type', 'not known'), {name: str(getattr(args, name, None) or '').upper() for name in ('sectype', 'currency', 'exchange', 'expiration')}
    here = f'{symbol} is {kind} in {what.get("currency", "a currency that is not known")} here (conId {event.get("conid")})'
    if kind in ('not known', 'OPT', 'FOP', 'WAR', 'BAG'):
        raise ValueError(f'{here}, and no command finds it by its symbol')
    if stated['expiration'] and stated['sectype'] in ('', 'STK') and args.command != 'options':
        stated['sectype'] = 'FUT'                            # a month names a future, whatever else has this symbol
    if args.command != 'forex' and (stated['sectype'] or 'STK') != kind:
        raise ValueError(f'{here}, and the command means {"a stock" if stated["sectype"] in ("", "STK") else stated["sectype"]}: state --sectype {{sectype}}' + (' and --expiration {expiration}' if kind == 'FUT' else ''))
    if kind == 'FUT' and stated['expiration'].replace('-', '') != str(what.get('last_trade')):
        raise ValueError(f'{here}, of {what.get("last_trade")}: state --expiration {{expiration}}')
    if (size := str(getattr(args, 'multiplier', '') or '')) and size != str(what.get('multiplier')):
        raise ValueError(f'{here}, of the size {what.get("multiplier")}: state --multiplier {{multiplier}}')
    if stated['exchange'] not in ('', 'SMART', str(what.get('exchange')).upper()) or (kind != 'CASH' and (stated['currency'] or ('USD' if not stated['exchange'] else what.get('currency'))) != what.get('currency')):
        raise ValueError(f'{here}, and the command may mean another listing: state --currency {{currency}}')


def only_reads(words: List[str]) -> Any:
    """What the parser makes of it; ``ValueError`` unless this is a command of ``mmr`` that may be attached."""
    from trader.triggers import gate
    line = gate.read(words) if words and not words[0].startswith('-') else None
    if line is None or (line.command, line.action) not in ATTACHABLE or line.capability != 'READ':
        raise ValueError(f'--attach runs a command that only asks and ends, like "snapshot {{symbol}}" or "portfolio-snapshot"; '
                         f'not {shlex.join(words)[:200]!r}. There are: ' + ', '.join(sorted(' '.join(filter(None, each)) for each in ATTACHABLE)))
    return line.args


def answer_to(words: List[str], most: int = ATTACHED_CHARS, about: Sequence[Tuple[str, Any]] = ()) -> Any:
    """What a command of ``mmr`` answers in JSON, without the number of an account or a name (``private``). ``about``: the symbols that it names
    and the conIds that they have to be of."""
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:        # what it prints is not held in memory
        try:
            subprocess.run([sys.executable, '-m', 'trader.cli_front', '--json', *words], stdout=out, stderr=err, timeout=ATTACHED_SECONDS, stdin=subprocess.DEVNULL)
        except subprocess.TimeoutExpired:
            return {'error': f'no answer within {ATTACHED_SECONDS} s'}
        said = out if out.seek(0, os.SEEK_END) else err
        if (size := said.seek(0, os.SEEK_END)) > private.MOST:
            return {'error': f'an answer of {size} bytes is not given on: ask for less of it'}
        said.seek(0)
        text = private.answer(said.read().decode(errors='replace').strip())           # and only then cut: half a key is known no more
    try:
        answer = json.loads(text)
    except ValueError:
        answer = {'text': text}
    if wrong := next((why for symbol, con_id in about if (why := is_of_another(answer, symbol, con_id))), None):
        return {'error': wrong}
    return answer if len(text) <= most else {'cut': f'the first {most} of {len(text)} characters', 'text': text[:most]}


def attached(signals: List[Dict[str, Any]]) -> Dict[str, Any]:
    """``{command: what it answered}``, all run at once."""
    lines: Dict[str, List[str]] = {}
    read: Dict[str, Any] = {}
    about: Dict[str, List[Tuple[str, Any]]] = {}             # the instruments that a command names by their symbol
    answers: Dict[str, Any] = {}
    for signal_ in signals:
        events = [event for found in signal_['found'] for event in found['events']]
        for command in signal_['attach']:
            for event in (events if '{' in command else events[-1:]):
                if len(lines) > MAX_ATTACHED:
                    break
                # Judged here and not in the workers: the parser is asked with the screen turned away, which is the whole process's.
                try:
                    words = attached_words(command, event)
                    line = shlex.join(words)
                    if line not in read:
                        read[line] = only_reads(words)
                    written_out = {word.upper() for word in shlex.split(command)}
                    for each in events:                      # a symbol that is written out means each that has it, whatever this one is about
                        if not (each.get('symbol') or each.get('conid') or each.get('instrument')):
                            continue                         # a time or a silence is about no instrument: nothing that the command could be mistaken for
                        if each is event or str(_named_by(each)).upper() in written_out:
                            names_what_fired(read[line], each)
                            if _names(read[line], str(_named_by(each) or '')):
                                about.setdefault(line, []).append((str(_named_by(each)), each.get('conid')))
                    lines.setdefault(line, words)
                except ValueError as ex:
                    answers[command] = {'error': str(ex)}

    chosen = dict(list(lines.items())[:MAX_ATTACHED])
    with ThreadPoolExecutor(MAX_ATTACHED) as workers:
        answers.update(zip(chosen, workers.map(lambda line: answer_to(chosen[line], about=about.get(line, ())), chosen)))
    if len(lines) > len(chosen):
        answers['not run'] = {'error': f'there are more commands: at most {MAX_ATTACHED} are run for a call'}
    return answers


# ── the command ──────────────────────────────────────────────────────────────

def wait_for_call(client: TriggerClient, agent: str, timeout: float, done: Optional[int], outcome: str, new: bool = True) -> Dict[str, Any]:
    """The next call, or the last answer that there is none. A service that stops answering while it is waited
    for (a restart of the stack) is asked again for a minute; one that never answered is an error at once."""
    until, lost_since = time.monotonic() + timeout, None
    while True:
        try:
            answer = client.ask('wait', agent, client.reader, done, outcome, max(0.0, min(20.0, until - time.monotonic())), new)
        except (ConnectionError, TimeoutError):
            lost_since = lost_since or time.monotonic()
            if not client.answered or time.monotonic() - lost_since > 60:
                raise
            client.close()
            time.sleep(1.0)
            continue
        done, lost_since = None, None
        if answer['call'] is not None or answer.get('replaced') or time.monotonic() >= until or (not answer['watching'] and not answer['still_waiting']):
            return answer


def handle(args: argparse.Namespace, config: Dict[str, Any], say: Callable[..., None]) -> int:
    """The exit status. ``say(document, title, lines)`` prints: the document for a program, the lines for a person."""
    action, agent = args.trigger_action or 'list', getattr(args, 'agent', None)
    client = TriggerClient(config)
    try:
        if action in ('wait', 'run', 'limit') and os.environ.get('MMR_TRIGGER_CALL'):
            raise ValueError('you are being called by `mmr triggers run` just now: decide, act and end; it calls again when something fires')
        if action == 'add':
            if not args.when:
                raise ValueError('state what to wait for: --price, --signal, --order, --position, --at, or --when with a condition in JSON')
            hints = {'currency': args.currency, 'exchange': args.exchange, 'sectype': args.sectype, 'expiration': args.expiration, 'multiplier': args.multiplier}
            prices = [document for document in args.when if isinstance(document, dict) and 'price' in document]
            if (stated := [f'--{name}' for name, value in hints.items() if value]) and not prices:
                raise ValueError(f'{", ".join(stated)}: that says what a --price means, and there is none' + (
                    '. Inside --when each price states its own, like {"price": "NQ", "sectype": "FUT", "expiration": "2027-03", "currency": "USD", "above": 28000}'
                    if '"price"' in json.dumps(args.when) else ''))
            for document in prices:
                if differs := [name for name, value in hints.items() if value and str(document.get(name, value)).upper() != str(value).upper()]:
                    raise ValueError(f'--{differs[0]} is {hints[differs[0]]}, and the price of {document["price"]} says {document[differs[0]]}: which is it?')
                document.update({name: value for name, value in hints.items() if value and name not in document})
            for name in ('ask', 'note'):
                private.written(f'--{name}', getattr(args, name) or '')
            for command in args.attach:
                only_reads(attached_words(command, {'symbol': 'AAPL', 'instrument': {'type': 'STK', 'currency': 'USD', 'exchange': 'NASDAQ', 'last_trade': '20270319', 'multiplier': '1'}}))
            answer = client.ask('register', agent, args.name, {
                'when': args.when[0] if len(args.when) == 1 else {'any': args.when}, 'expires_s': args.expires, 'ask': args.ask, 'note': args.note,
                'attach': args.attach, 'repeat': args.repeat, 'cooldown_s': args.cooldown, 'priority': args.priority, 'when_busy': args.when_busy,
                'role': (os.environ.get('MMR_ROLE') or 'operator').strip().lower(), 'only_reduces': bool(os.environ.get('MMR_TRIGGER_ONLY_REDUCES'))})
            asked = f' --as {agent}' if agent != 'default' else ''
            answer['next'] = f'mmr triggers wait{asked} --timeout 10m'
            answer['fires_when'] = document_in_words(args.when[0] if len(args.when) == 1 else {'any': args.when}, whose=True)       # so that whoever set it can see what was understood
            say(dated(answer), f'Trigger {args.name}', [f'{args.name} watches until {_when(answer["expires_at"])}', f'  fires when: {answer["fires_when"]}', *map('  {}'.format, answer['notes']),
                                                        f'  to be told: {answer["next"]}'])
        elif action == 'remove':
            answer = client.ask('unregister', agent, args.name)
            say(answer, f'Trigger {args.name}', [f'{args.name} is no longer watched (it fired {answer["fired"]} times)'
                                                      + (f'; {answer["signals_not_told"]} of its signals had not been told' if answer['signals_not_told'] else '')])
        elif action == 'limit':
            answer = client.ask('limit', agent, args.max_per_day, args.min_gap)
            say(answer, f'Limits of {agent}', [f'{agent}: at most {answer["max_per_day"]} calls in 24 hours, {answer["min_gap_s"]:g} s or more between two'])
        elif action == 'calls':
            answer = dated(client.ask('calls', agent, args.limit))
            say(answer, f'Calls of {agent}' if agent else 'Calls', [
                f'#{call["call"]}  {call["given_at"]}  ' + (f'({call["agent"]})  ' if agent is None and call['agent'] != 'default' else '') + f'{", ".join(signal["trigger"] for signal in call["signals"])}  '
                f'{call["outcome"] or ("done" if call["done_at"] else "not done")}' for call in answer] or ['No call yet'])
        elif action == 'wait':                               # an LLM reads this as well
            _wait(args, agent, client, lambda document, title, lines: say(private.stripped(document), title, [private.without(line) for line in lines]))
        elif action == 'prompt':
            words = _prompt(args, named(agent, 'an agent'))
            say({'prompt': words, 'characters': len(words)}, 'What an LLM is told', words.splitlines())
        elif action == 'results':
            _results(args, say)
        elif action == 'run':
            return _run(args, agent, client, TriggerClient(config))
        else:
            _list(args, agent, client, say)
    finally:
        client.close()
    return 0


def _in_full(answer: Dict[str, Any], agent: str) -> Dict[str, Any]:
    """A call as it is handed over: in words, with what is attached read now."""
    for each in answer['signals']:
        each['what'] = [words for found in each['found'] for words in _found_in_words(found)]
        if re.search(r'"(all|then|count|after|no|on|for)":', json.dumps(each['when'])):                      # what was found is not all that was asked: it was the third time, or in an order
            each['condition'] = document_in_words(each['when'])
        gaps = [gap for found in each['found'] for gap in found.pop('not_known', [])]
        if gaps:
            what = {'state': '{} was so', 'price': 'the price of {} got there', 'position': 'the holding {} got there', 'signal': 'a signal of {} came', 'order': 'an order was {}'}
            each['not_known'] = [f'whether {what[gap["leaf"]].format(gap["of"])} ' + (f'between {_when(gap["from_at"])} and {_when(gap["to_at"])}' if gap['to_at'] - gap['from_at'] >= 1.0 else f'at {_when(gap["from_at"])}')
                                 + ': nobody could see it then' for gap in gaps]
    if answer.get('expired'):
        answer['expired'] = [{**{key: value for key, value in each.items() if key != 'when'}, 'condition': document_in_words(each['when'])} for each in answer['expired']]
    asked = f' --as {agent}' if agent != 'default' else ''
    data = {**answer, 'attached': attached(answer['signals']), 'next': f'mmr triggers wait{asked} --done {answer["call"]}'}
    return dated(data) | {'now': _when(time.time())}


class _Desk:
    """The service, for the runner. While it is there it says so every ten seconds, on a connection of its own:
    nobody else is given the agent's calls then. A gate that is open is told as well, and shuts itself when it
    was not for ``gate.SHUTS_AFTER_S``: long before the service lets another runner in."""

    BEAT_S = 10.0

    def __init__(self, agent: str, client: TriggerClient, beats: TriggerClient, with_account: bool = True, budget: Optional[desk_trades.Budget] = None):
        self.budget = budget
        self.agent, self.client, self.beats, self.with_account = agent, client, beats, with_account
        client.reader = client.reader.replace('wait:', 'run:')
        self.lost, self.gate = '', None
        self.ended = threading.Event()
        self.beating = threading.Thread(target=self._beat, name='trigger-runner', daemon=True)

    def __enter__(self) -> '_Desk':
        self.client.ask('hold', self.agent, self.client.reader, True)
        self.beating.start()
        return self

    def __exit__(self, *_: Any) -> None:
        self.ended.set()
        self.beating.join(timeout=5)
        try:
            self.client.ask('leave', self.agent, self.client.reader, timeout=2.0)
        except (ConnectionError, TimeoutError, ValueError):
            pass                                             # it runs out by itself

    def _beat(self) -> None:
        while not self.ended.wait(self.BEAT_S):
            try:
                self.beats.ask('hold', self.agent, self.client.reader, timeout=5.0)
                open_now = self.gate
                if open_now is not None:
                    open_now.still()
            except (ConnectionError, TimeoutError):
                self.beats.close()                           # asked again on a new connection
            except ValueError as ex:
                self.lost = str(ex)                          # for good: another one has been there
                break
        self.beats.close()

    def next_call(self, new: bool) -> Dict[str, Any]:
        return wait_for_call(self.client, self.agent, 60.0 if new else 0.0, None, '', new)

    def out_of_reach(self) -> str:
        status = desk_trades.ask(['status'])
        status = status.get('data', status) if isinstance(status, dict) else {}
        if not isinstance(status, dict):
            return ''
        if status.get('connected') is False:
            return 'trader_service does not answer'
        # IBKR's own word for it comes a minute after the farms, or only when the network is back (2026-12-09): one of each kind broken is as much.
        broken = [str(name) for name in status.get('ib_farms_down') or ()]
        kinds = {'definitions' if 'secdef' in name else 'history' if 'hmds' in name else 'prices' for name in broken}
        return 'MMR is cut off from IBKR' if status.get('ib_upstream_connected') is False or len(kinds) == 3 else ''

    def in_full(self, call: Dict[str, Any]) -> Dict[str, Any]:
        with ThreadPoolExecutor(2) as beside:
            stands = beside.submit(_account) if self.with_account else None
            trades = beside.submit(_told, self.budget) if self.budget else None
            full = _in_full(call, self.agent)
            return {**full, 'account': stands.result() if stands else {'not_told': 'the person whose account it is does not want it told: ask `mmr` for what you need'},
                    **({'your_trades': trades.result()} if trades else {})}

    def begin(self, call: int) -> bool:
        return self.client.ask('begin', self.agent, call, self.client.reader)

    def finish(self, call: int, outcome: str) -> None:
        self.client.ask('finish', self.agent, call, self.client.reader, outcome)


def _run(args: argparse.Namespace, agent: str, client: TriggerClient, beats: TriggerClient) -> int:
    from trader.triggers import runner
    if args.max_usd > args.max_usd_per_day:
        raise ValueError(f'a call may cost {args.max_usd:g} USD and a day {args.max_usd_per_day:g}: no call would ever be made')
    agent = named(agent, 'an agent')
    # One place for an agent, whoever starts the runner and with what: what a day has cost is written there.
    directory = _agents() / agent
    if args.risk_per_trade > args.risk_all_trades:
        raise ValueError(f'a trade may lose {args.risk_per_trade:g}% and all together {args.risk_all_trades:g}%: no trade could ever lose that much')
    budget = desk_trades.Budget(agent, _agents() / LEDGER, args.risk_per_trade, args.risk_all_trades)
    harness = runner.harness_of(args.harness, args.unconfined)
    if args.model and not harness.confined:
        raise ValueError('--model is for claude and codex: state the model of your own command in the command')

    def say(text: str) -> None:
        print(f'{dt.datetime.now():%H:%M:%S} {text}', flush=True)

    def end(*_: Any) -> None:
        raise KeyboardInterrupt
    before = signal.signal(signal.SIGTERM, end)              # a harness is not left behind
    try:
        briefing.instructions()                              # what cannot be given is said now, not at the first call
        with _Desk(agent, client, beats, not args.without_account, budget) as desk:
            say(f'{args.harness} is called for the triggers of {agent}; Ctrl-C ends it. What it does is kept in {directory}'
                + ('' if harness.confined else '. It is NOT confined to `mmr`'))
            return runner.run(agent, harness, {'model': args.model, 'time_s': args.time, 'max_usd': args.max_usd, 'max_usd_per_day': args.max_usd_per_day, 'budget': budget},
                              directory, desk, say)
    finally:
        signal.signal(signal.SIGTERM, before)


LEDGER = 'trades.jsonl'                      # of all agents, because the limit is


def _agents() -> Path:
    return Path('~/.local/share/mmr/agents').expanduser()


def _told(budget: desk_trades.Budget) -> Dict[str, Any]:
    try:
        return budget.facts()
    except Exception as ex:                                  # noqa: BLE001 - a call is not lost for it: the gate asks for itself
        return {'not_read': f'{ex}'[:300] or type(ex).__name__}


def _results(args: argparse.Namespace, say: Callable[..., None]) -> None:
    ledger = desk_trades.Ledger(_agents() / LEDGER)
    trades: List[Dict[str, Any]] = []
    if ledger.trades():
        with ledger.held():
            trades = desk_trades.results(ledger, args.agent, desk_trades.read_book(desk_trades.ask), desk_trades.ask)
    how = desk_trades.record(trades)
    lines = [('' if args.agent else f'{each["desk"]}: ') + desk_trades.in_words(each) + (f'\n    review: {each["review"]}' if each.get('review') else '') for each in trades[-max(1, args.limit):]]
    by = [f'  given {each["given"]}: {each["won"]} of {each["trades"]} ended with a gain' for each in how.get('by_chance_given', [])]
    say({'trades': trades[-max(1, args.limit):], 'record': how}, 'Trades of called LLMs', [*(lines or ['No trade yet']), how['says'], *by])


def _account() -> Dict[str, Any]:
    return account.facts(lambda words: answer_to(words, 5_000_000))                 # it is made short by its rows, and not cut in the middle of one


def _prompt(args: argparse.Namespace, agent: str) -> str:
    now = {'now': _when(time.time()), 'signals': 'what fired stands here, with its `ask` and what is attached'}
    return briefing.prompt(agent, {**now, **({} if args.without_account else {'account': _account()})}, [], owner=briefing.instructions())


def _wait(args: argparse.Namespace, agent: str, client: TriggerClient, say: Callable[..., None]) -> None:
    answer = wait_for_call(client, agent, args.timeout, args.done, args.outcome)
    if answer['call'] is None:
        why = answer.get('why') or ('nothing fired' if answer['watching'] or answer['still_waiting'] else 'nothing is watched: every trigger has fired, expired or been removed')
        more = [f'  {each["trigger"]} ended {_when(each["expired_at"])}: {each["why"]}' if each.get('why') else f'  {each["trigger"]} expired {_when(each["expired_at"])} and had never fired'
                for each in answer.get('expired', [])]
        more += [f'  {what} cannot be read just now: {said}' for what, said in answer.get('trouble', {}).items()]
        more += [f'  the last price of {each["symbol"]} came {each["seconds_ago"] / 60:.0f} min ago' if each['seconds_ago'] is not None else f'  no price of {each["symbol"]} has come'
                 for each in answer.get('last_prices', []) if each['seconds_ago'] is None or each['seconds_ago'] > 120]
        say(dated({**answer, 'why': why}), 'No call', [why, *more])
        return
    data = _in_full(answer, agent)
    try:
        for each in data['signals']:
            for name in ('ask', 'note'):
                private.written(f'the {name} of {each["trigger"]}', each.get(name) or '')
    except ValueError as ex:
        raise ValueError(f'call {answer["call"]} is not told: {ex}. It is given again until it is closed: `mmr triggers wait --as {agent} --done {answer["call"]}`, '
                         f'and set the trigger anew in other words') from None
    if not client.ask('reads', agent, client.reader):        # what is attached took a while, and a newer `wait` has the call now
        why = f'another reader took the calls of {agent} while this one was reading what is attached: this one ends'
        say({'call': None, 'replaced': True, 'why': why}, 'No call', [why])
        return
    signals = data['signals']
    lines = [f'Call {answer["call"]}' + (' (given before, and not done: whoever had it may have acted)' if answer['again'] else '')]
    for signal in signals:
        lines += [f'  {signal["trigger"]}: {"; ".join(signal["what"])}' + (f'  [{signal["merged"]} signals since {signal["first_at"]}'
                                                                              + (f', {signal["not_shown"]} not shown' if signal['not_shown'] else '') + ']' if signal['merged'] > 1 else '')]
        lines += [f'    {name}: {signal[name]}' for name in ('condition', 'not_known', 'ask', 'note') if signal.get(name)]
    lines += [f'  dropped while you were busy: {each["signals"]} of {each["trigger"]}' for each in answer.get('dropped', [])]
    lines += [f'  ran out {each["expired_at"]}, ' + (f'having fired {each["fired"]} times' if each['fired'] else 'without having fired') + f': {each["trigger"]} ({each["condition"]})' for each in data.get('expired', [])]
    lines += [f'  $ mmr {command}\n{json.dumps(result, indent=2)[:4000]}' for command, result in data['attached'].items()]
    lines += [f'  {answer["still_waiting"]} more wait' if answer['still_waiting'] else '', f'  when you are done: {data["next"]}']
    say(data, f'Call {answer["call"]}', [line for line in lines if line])


def _stands(price: Dict[str, Any]) -> str:
    symbol, unit = price['instrument'].get('symbol'), price['instrument'].get('quoted_in', '')
    unit = f'(in {unit})' if '/' in unit else unit
    if price['price'] is None:
        return f'{symbol}: no price yet'
    seconds_ago = price['seconds_ago']
    return f'{symbol} at {figure(price["price"])} {unit}' + (f' ({price["data"]})' if price['data'] != 'live' else '') + (
        f', {seconds_ago / 60:.0f} min ago' if seconds_ago >= 60 else '') + (f', {price.get("counts", "moves")} from {figure(price["moves_from"])}' if price.get('moves_from') is not None else '')


def _list(args: argparse.Namespace, agent: Optional[str], client: TriggerClient, say: Callable[..., None]) -> None:
    answer = client.ask('listed', agent, getattr(args, 'all', False))
    lines = []
    for each in answer['triggers']:
        stands = ', '.join(_stands(price) for price in each.get('prices', []))
        lines.append(f'{each["name"]}' + (f' ({each["agent"]})' if each['agent'] != 'default' else '') + f': {document_in_words(each["when"])}')
        lines.append('    ' + '; '.join(part for part in (
            each['state'] if each['state'] != 'active' else stands, *(f'{time_["time"]} is next {_when(time_["next_at"])}' for time_ in each.get('times', [])), f'fired {each["fired"]} times' if each['fired'] else '',
            f'{each["dropped"]} dropped' if each['dropped'] else '', f'until {_when(each["expires_at"])}' if each['state'] == 'active' else '') if part))
    lines += [f'{name}: {limits["waiting"]} signal(s) wait for `mmr triggers wait`' for name, limits in answer['agents'].items() if limits['waiting']]
    lines += [f'{what} cannot be read just now: {said}' for what, said in answer['trouble'].items()]
    say(dated(answer), 'Triggers', lines or ['Nothing is watched. An example: `mmr triggers add NAME --price "F above 15" --expires 1d`'])
