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
import os
import re
import shlex
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from trader.triggers.conditions import seconds

EXAMPLES = '''Examples:
  triggers add breakout --price "AAPL above 200" --currency USD --expires 6h --ask "Does the breakout hold? Buy or leave it."
  triggers add band --price "AAPL above 200" --price "AAPL below 180" --currency USD --expires 1d      # either
  triggers add fills --order any --expires 5d --repeat                                  # filled, cancelled, rejected
  triggers add pain --position "any loses 5%" --expires 5d --repeat --cooldown 1h
  triggers add orb --signal "orb_*" --attach "snapshot {symbol}" --attach portfolio-snapshot --expires 1d --repeat
  triggers add both --expires 1d --when '{"then": [{"signal": "orb_*", "action": "BUY"}, {"order": "filled"}], "within": "10m"}'
  triggers wait --timeout 10m               # blocks until something fires, prints it and ends
  triggers wait --done 5 --outcome "bought 10" --timeout 10m
  triggers                                  # what is being watched, and how each one stands

Joins of --when: any, all, then (in order), count (times), after ... unless (something that does NOT follow);
all but any need a "within", and join things about one instrument unless "same_symbol" is false.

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


def _three(text: str, what: str, tests: Dict[str, str], subject: str) -> Dict[str, Any]:
    parts = str(text).rsplit(None, 2)
    test = tests.get(parts[1].lower()) if len(parts) == 3 else None
    try:
        number = float(parts[2].rstrip('%').replace(',', '')) if test else 0.0
    except ValueError:
        test = None
    if not test:
        raise argparse.ArgumentTypeError(f'{what} is like "{subject} {next(iter(tests))} 5"; one of {", ".join(tests)}. Got {text!r}')
    return {'subject': parts[0], 'test': test, 'number': number}


def _price(text: str) -> Dict[str, Any]:
    read = _three(text, 'a price', {'above': 'above', 'below': 'below', 'moves': 'moves_pct'}, 'AAPL')
    return {'price': read['subject'], read['test']: read['number']}


def _position(text: str) -> Dict[str, Any]:
    read = _three(text, 'a holding', {'loses': 'loses_pct', 'gains': 'gains_pct'}, 'any')
    return {'position': read['subject'], read['test']: read['number']}


def _order(text: str) -> Dict[str, Any]:
    event, _, symbol = str(text).strip().partition(' ')
    return {'order': event, **({'symbol': symbol.strip()} if symbol.strip() else {})}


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
        made.add_argument('--as', dest='agent', default='default', help='Whose triggers: a name of your own (default: default)')
        return made

    listed = action('list', 'The active triggers and how each one stands')
    listed.add_argument('--all', action='store_true', help='Those that fired, expired or were removed as well')
    add = action('add', 'Register a trigger')
    add.add_argument('name', help='A name to find it by')
    add.add_argument('--when', type=_document, action='append', help='The condition in JSON, or @FILE')
    add.add_argument('--price', dest='when', type=_price, action='append', help='"AAPL above 200", "AAPL below 180", "AAPL moves 3%%"')
    add.add_argument('--signal', dest='when', type=lambda text: {'signal': text}, action='append', help='A strategy, a pattern like orb_*, or any')
    add.add_argument('--order', dest='when', type=_order, action='append', help='filled, cancelled, rejected or any; with a symbol: "filled AAPL"')
    add.add_argument('--position', dest='when', type=_position, action='append', help='"any loses 5%%", "AAPL gains 10%%", on the day')
    for flag, words in (('--currency', 'Which listing the --price of a ticker means: USD, GBP, ...'), ('--exchange', 'The same, by its exchange'),
                        ('--sectype', 'What it is, when it is no stock: FUT, CASH, IND, ...')):
        add.add_argument(flag, default='', help=words)
    add.add_argument('-e', '--expiration', default='', help='A future by its month: YYYY-MM')
    add.add_argument('--expires', type=_duration, required=True, help=f'How long it watches: {NO_TIME}')
    add.add_argument('--ask', default='', help='The question to be asked when it fires')
    add.add_argument('--note', default='', help='What you want to be reminded of: why you set it')
    add.add_argument('--attach', action='append', default=[], help='A reading mmr command to run then; {symbol} is the one that fired. Repeatable')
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
    run.add_argument('--with', dest='harness', default='claude', help='claude, codex, or a command that reads the prompt on standard input')
    run.add_argument('--model', default='', help='The model of claude or codex; theirs if nothing is stated')
    run.add_argument('--time', type=_duration, default=600.0, help=f'How long one call may take: {NO_TIME} (default 10m)')
    run.add_argument('--max-usd', type=float, default=2.0, help='What one call may cost, where the harness counts it (default 2)')
    run.add_argument('--max-usd-per-day', type=float, default=20.0, help='And all calls in 24 hours (default 20)')
    run.add_argument('--dir', default='', help='Where it runs and keeps runs.jsonl (default ~/.local/share/mmr/agents/NAME)')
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


def in_words(event: Dict[str, Any]) -> str:
    kind, symbol, price = event.get('kind'), event.get('symbol') or event.get('conid'), event.get('price')
    if kind == 'price':
        return f'{symbol} is at {price:g} (was {event["was"]:g})'
    if kind == 'position':
        return f'{symbol} is {"down" if event["day_pct"] < 0 else "up"} {abs(event["day_pct"]):g}% on the day'
    at = f' at {price:g}' if price else ''
    if kind == 'signal':
        return f'{event.get("strategy")}: {event.get("action")} signal on {symbol}{at}'
    return f'order {event.get("order_id")} {kind}: {event.get("action")} {event.get("quantity") or 0:g} {symbol}{at} ({event.get("strategy")})'


def document_in_words(node: Any) -> str:
    """A condition, short: ``AAPL above 200``, ``orb_* signal then order filled within 10m``."""
    if not isinstance(node, dict):
        return str(node)
    within = f' within {node["within"]}{"s" if isinstance(node.get("within"), (int, float)) else ""}' if 'within' in node else ''
    for how, word in (('any', ' or '), ('all', ' and '), ('then', ', then ')):
        if how in node:
            return word.join(map(document_in_words, node[how])) + within
    if 'count' in node:
        return f'{node["times"]} times {document_in_words(node["count"])}{within}'
    if 'after' in node:
        return f'{document_in_words(node["after"])} and no {document_in_words(node["unless"])}{within}'
    kind = next(iter(node))
    rest = ' '.join(f'{key.replace("_pct", "")} {value:g}{"%" if key.endswith("_pct") else ""}' if isinstance(value, (int, float)) else str(value)
                    for key, value in node.items() if key != kind)
    return ' '.join(part for part in ({'price': '', 'position': 'holding'}.get(kind, kind), str(node[kind]), rest) if part)


# ── what is attached ─────────────────────────────────────────────────────────

MAX_ATTACHED, ATTACHED_CHARS, ATTACHED_SECONDS = 10, 20_000, 40


def attached_words(command: str, symbol: Any, conid: Any) -> List[str]:
    return [word.replace('{symbol}', str(symbol or '')).replace('{conid}', str(conid or '')) for word in shlex.split(command)]


def only_reads(words: List[str], capability: Callable[[List[str]], Optional[str]]) -> None:
    """``ValueError`` unless this is a command of ``mmr`` that reads and ends."""
    if not words:
        raise ValueError('--attach names no command')
    if words[0] in ('watch', 'w', 'listen', 'stream', 'triggers', 'help', 'exit') or capability(words) != 'READ':
        raise ValueError(f'--attach runs a command that only reads and ends, like "snapshot {{symbol}}" or "portfolio-snapshot"; '
                         f'not {shlex.join(words)!r}')


def attached(signals: List[Dict[str, Any]], capability: Callable[[List[str]], Optional[str]]) -> Dict[str, Any]:
    """``{command: what it answered}``, all run at once."""
    lines: Dict[str, List[str]] = {}
    for signal in signals:
        events = [event for found in signal['found'] for event in found['events']]
        for command in signal['attach']:
            for event in (events if '{' in command else events[-1:]):
                words = attached_words(command, event.get('symbol'), event.get('conid'))
                lines.setdefault(shlex.join(words), words)

    def refused(words: List[str]) -> Optional[str]:
        try:
            only_reads(words, capability)
            return None
        except ValueError as ex:
            return str(ex)

    def run(words: List[str]) -> Any:
        try:
            answer = subprocess.run([sys.executable, '-m', 'trader.cli_front', '--json', *words], capture_output=True, text=True,
                                    timeout=ATTACHED_SECONDS, stdin=subprocess.DEVNULL)
            text = answer.stdout.strip() or answer.stderr.strip()
            if len(text) > ATTACHED_CHARS:
                return {'cut': f'the first {ATTACHED_CHARS} of {len(text)} characters', 'text': text[:ATTACHED_CHARS]}
            return json.loads(text)
        except subprocess.TimeoutExpired:
            return {'error': f'no answer within {ATTACHED_SECONDS} s'}
        except ValueError:
            return {'text': text}

    chosen = dict(list(lines.items())[:MAX_ATTACHED])
    # Asked here and not in the workers: the parser is asked with the screen turned away, which is the whole process's.
    answers: Dict[str, Any] = {line: {'error': why} for line, words in chosen.items() for why in (refused(words),) if why}
    left = {line: words for line, words in chosen.items() if line not in answers}
    with ThreadPoolExecutor(MAX_ATTACHED) as workers:
        answers.update(zip(left, workers.map(run, left.values())))
    if len(lines) > len(chosen):
        answers['not run'] = {'error': f'{len(lines) - len(chosen)} more commands: at most {MAX_ATTACHED} are run for a call'}
    return answers


# ── the command ──────────────────────────────────────────────────────────────

def wait_for_call(client: TriggerClient, agent: str, timeout: float, done: Optional[int], outcome: str) -> Dict[str, Any]:
    """The next call, or the last answer that there is none. A service that stops answering while it is waited
    for (a restart of the stack) is asked again for a minute; one that never answered is an error at once."""
    until, lost_since = time.monotonic() + timeout, None
    while True:
        try:
            answer = client.ask('wait', agent, done, outcome, max(0.0, min(20.0, until - time.monotonic())))
        except (ConnectionError, TimeoutError):
            lost_since = lost_since or time.monotonic()
            if not client.answered or time.monotonic() - lost_since > 60:
                raise
            client.close()
            time.sleep(1.0)
            continue
        done, lost_since = None, None
        if answer['call'] is not None or time.monotonic() >= until or (not answer['watching'] and not answer['still_waiting']):
            return answer


def handle(args: argparse.Namespace, config: Dict[str, Any], say: Callable[..., None],
           capability: Callable[[List[str]], Optional[str]]) -> int:
    """The exit status. ``say(document, title, lines)`` prints: the document for a program, the lines for a person."""
    action, agent = args.trigger_action or 'list', getattr(args, 'agent', 'default')
    client = TriggerClient(config)
    try:
        if action == 'add':
            if not args.when:
                raise ValueError('state what to wait for: --price, --signal, --order, --position, or --when with a condition in JSON')
            hints = {'currency': args.currency, 'exchange': args.exchange, 'sec_type': args.sectype, 'expiration': args.expiration}
            for document in args.when:
                if isinstance(document, dict) and 'price' in document:
                    document.update({name: value for name, value in hints.items() if value and name not in document})
            for command in args.attach:
                only_reads(attached_words(command, 'AAPL', 1), capability)
            answer = client.ask('add', agent, args.name, {
                'when': args.when[0] if len(args.when) == 1 else {'any': args.when}, 'expires_s': args.expires, 'ask': args.ask, 'note': args.note,
                'attach': args.attach, 'repeat': args.repeat, 'cooldown_s': args.cooldown, 'priority': args.priority, 'when_busy': args.when_busy})
            asked = f' --as {agent}' if agent != 'default' else ''
            answer['next'] = f'mmr triggers wait{asked} --timeout 10m'
            say(dated(answer), f'Trigger {args.name}', [f'{args.name} watches until {_when(answer["expires_at"])}', *map('  {}'.format, answer['notes']),
                                                        f'  to be told: {answer["next"]}'])
        elif action == 'remove':
            answer = client.ask('remove', agent, args.name)
            say(answer, f'Trigger {args.name}', [f'{args.name} is no longer watched (it fired {answer["fired"]} times)'])
        elif action == 'limit':
            answer = client.ask('limit', agent, args.max_per_day, args.min_gap)
            say(answer, f'Limits of {agent}', [f'{agent}: at most {answer["max_per_day"]} calls in 24 hours, {answer["min_gap_s"]:g} s or more between two'])
        elif action == 'calls':
            answer = dated(client.ask('calls', agent, args.limit))
            say(answer, f'Calls of {agent}', [
                f'#{call["call"]}  {call["given_at"]}  {", ".join(signal["trigger"] for signal in call["signals"])}  '
                f'{call["outcome"] or ("done" if call["done_at"] else "not done")}' for call in answer] or ['No call yet'])
        elif action == 'wait':
            _wait(args, agent, client, say, capability)
        elif action == 'run':
            return _run(args, agent, client, capability)
        else:
            _list(args, agent, client, say)
    finally:
        client.close()
    return 0


def _in_full(answer: Dict[str, Any], agent: str, capability: Callable[[List[str]], Optional[str]]) -> Dict[str, Any]:
    """A call as it is handed over: in words, with what is attached read now."""
    for signal in answer['signals']:
        signal['what'] = [in_words(event) for found in signal['found'] for event in found['events']]
    asked = f' --as {agent}' if agent != 'default' else ''
    data = {**answer, 'attached': attached(answer['signals'], capability), 'next': f'mmr triggers wait{asked} --done {answer["call"]}'}
    return dated(data) | {'now': _when(time.time())}


def _run(args: argparse.Namespace, agent: str, client: TriggerClient, capability: Callable) -> int:
    from trader.triggers import runner
    if args.max_usd <= 0 or args.max_usd_per_day <= 0:
        raise ValueError('what a call and a day may cost are amounts above 0')
    directory = Path(args.dir or f'~/.local/share/mmr/agents/{re.sub(r"[^A-Za-z0-9._-]", "_", agent)}').expanduser()
    harness = runner.harness_of(args.harness)

    def next_call(done: Optional[int], outcome: str) -> Dict[str, Any]:
        answer = wait_for_call(client, agent, 60.0, done, outcome)
        return answer if answer['call'] is None else _in_full(answer, agent, capability)

    def say(text: str) -> None:
        print(f'{dt.datetime.now():%H:%M:%S} {text}', flush=True)
    say(f'{args.harness} is called for the triggers of {agent}; Ctrl-C ends it. What it did: {directory / "runs.jsonl"}')
    return runner.run(agent, harness, {'model': args.model, 'time_s': args.time, 'max_usd': args.max_usd, 'max_usd_per_day': args.max_usd_per_day},
                      directory, next_call, lambda call, outcome: client.ask('finish', agent, call, outcome), say)


def _wait(args: argparse.Namespace, agent: str, client: TriggerClient, say: Callable[..., None], capability: Callable) -> None:
    answer = wait_for_call(client, agent, args.timeout, args.done, args.outcome)
    if answer['call'] is None:
        why = answer.get('why') or ('nothing fired' if answer['watching'] or answer['still_waiting'] else 'nothing is watched: every trigger has fired, expired or been removed')
        trouble = [f'  {what} cannot be read just now: {said}' for what, said in answer.get('trouble', {}).items()]
        say({**answer, 'why': why}, 'No call', [why, *trouble])
        return
    data = _in_full(answer, agent, capability)
    signals = data['signals']
    lines = [f'Call {answer["call"]}' + (' (given before, and not done)' if answer['again'] else '')]
    for signal in signals:
        lines += [f'  {signal["trigger"]}: {"; ".join(signal["what"])}' + (f'  [{signal["merged"]} signals since {signal["first_at"]}]' if signal['merged'] > 1 else '')]
        lines += [f'    {name}: {signal[name]}' for name in ('ask', 'note') if signal[name]]
    lines += [f'  dropped while you were busy: {each["signals"]} of {each["trigger"]}' for each in answer.get('dropped', [])]
    lines += [f'  $ mmr {command}\n{json.dumps(result, indent=2)[:4000]}' for command, result in data['attached'].items()]
    lines += [f'  {answer["still_waiting"]} more wait' if answer['still_waiting'] else '', f'  when you are done: {data["next"]}']
    say(data, f'Call {answer["call"]}', [line for line in lines if line])


def _list(args: argparse.Namespace, agent: str, client: TriggerClient, say: Callable[..., None]) -> None:
    answer = client.ask('listed', None if agent == 'default' else agent, getattr(args, 'all', False))
    lines = []
    for each in answer['triggers']:
        stands = ', '.join(f'{price["symbol"]} at {price["price"]:g}' if price['price'] is not None else f'{price["symbol"]}: no price yet'
                           for price in each.get('prices', []))
        lines.append(f'{each["name"]}' + (f' ({each["agent"]})' if each['agent'] != 'default' else '') + f': {document_in_words(each["when"])}')
        lines.append('    ' + '; '.join(part for part in (
            each['state'] if each['state'] != 'active' else stands, f'fired {each["fired"]} times' if each['fired'] else '',
            f'{each["dropped"]} dropped' if each['dropped'] else '', f'until {_when(each["expires_at"])}' if each['state'] == 'active' else '') if part))
    lines += [f'{name}: {limits["waiting"]} signal(s) wait for `mmr triggers wait`' for name, limits in answer['agents'].items() if limits['waiting']]
    lines += [f'{what} cannot be read just now: {said}' for what, said in answer['trouble'].items()]
    say(dated(answer), 'Triggers', lines or ['Nothing is watched. `mmr triggers add --help` shows how'])
