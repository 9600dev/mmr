"""The one tool of an LLM that ``mmr triggers run`` calls: ``mmr``, through a gate.

A tool server on standard input and output (the Model Context Protocol, as much of it as one
tool needs). The harness gets no shell, so what is refused here cannot be done:

* only the commands of ``refusal`` are run - reading, trading, the agent's own triggers - and
  each still passes ``mmr``'s own checks: the role (``MMR_ROLE``), the risk gate, approvals;
* every command is written down BEFORE it is run and again with what came of it, so that a call
  that was cut off can be told from one that did nothing (``actions.jsonl`` of the call's directory);
* when the call is over, or its runner is gone, the gate is shut: a process that outlived it can
  do nothing more.
"""

from __future__ import annotations

import contextlib
import fcntl
import io
import json
import os
import shlex
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional

SECONDS, CHARS = 120, 30_000

TOOL = {
    'name': 'mmr',
    'description': 'Run one command of `mmr`, the command line of the trading platform, and get its answer in JSON. No shell: no pipes, no '
                   'variables, one command a call. `--help` after a command explains it.',
    'inputSchema': {'type': 'object', 'additionalProperties': False, 'required': ['command'], 'properties': {'command': {
        'type': 'string', 'description': 'What follows `mmr`, e.g. "orders" or "snapshot F --source ib --currency USD"'}}},
}

# What the role table calls reading and trading ...
_CAPABILITIES = frozenset({'READ', 'PROPOSE', 'APPROVE', 'RETIRE', 'REDUCE'})
# ... and of the rest what an LLM that trades needs. Not here, and so refused: what changes a limit, a filter or the
# roster of strategies, settles a reservation, repairs data, or runs a file (a backtest runs the strategy it is given).
_AND = frozenset({('buy', None), ('sell', None), ('options', 'buy'), ('options', 'sell'), ('to-market', None), ('resize-positions', None),
                  ('triggers', 'add'), ('triggers', 'remove'), ('universe', 'add'), ('universe', 'create'), ('group', 'create'), ('group', 'add'),
                  ('group', 'remove'), ('group', 'set')})
# Reads that do not end by themselves, or answer nobody here.
_NOT = frozenset({'watch', 'listen', 'stream', 'help', 'exit', 'logs', 'news-fetch', 'news-enrich', 'news-universe'})


def command_of(words: List[str]) -> Optional[tuple]:
    """``(command, sub-action, capability)`` as the parser reads the line; None when it refuses it."""
    from trader import mmr_cli as cli
    try:
        with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            args = cli.build_parser().parse_args(words)
    except SystemExit:
        return None
    command = cli._role_surface().get(args.command)
    if command is None:
        return None
    action = getattr(args, command.dest, None) if command.dest else None
    return command.canonical, command.actions.get(action, action), cli._capability_of(args.command, args)


def refusal(words: List[str]) -> Optional[str]:
    """Why this command line is not run; None when it is."""
    if not words or words[0].startswith('-'):
        return 'state a command first, e.g. "orders"; the answer is in JSON without being asked'
    if any(word in ('-h', '--help') for word in words):
        return None
    read = command_of(words)
    if read is None:
        return None                 # mmr refuses it and says why, which is what the LLM needs to know
    command, action, capability = read
    if command in _NOT or (command, action) == ('sweep', 'watch') or not (capability in _CAPABILITIES or (command, action) in _AND):
        return f'`{" ".join(part for part in (command, action) if part)}` is not for a called LLM: it reads, trades and sets its own triggers, no more'
    return None


class Actions:
    """``actions.jsonl`` of a call: a line before a command is run and one after."""

    def __init__(self, directory: Path):
        self.path, self.number = directory / 'actions.jsonl', 0

    def write(self, **line: Any) -> None:
        with open(self.path, 'a') as file:
            file.write(json.dumps({'number': self.number, 'epoch': round(time.time(), 1), **line}) + '\n')
            file.flush()
            os.fsync(file.fileno())


def run(words: List[str], actions: Actions, acts: bool) -> str:
    # In a session of its own: an order on its way is not cut off with the harness, and its answer is written down.
    process = subprocess.Popen([sys.executable, '-m', 'trader.cli_front', *([] if '--help' in words or '-h' in words else ['--json']), *words],
                               stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, start_new_session=True)
    actions.write(command=shlex.join(words), acts=acts, pid=process.pid)
    try:
        out, err = process.communicate(timeout=SECONDS)
        text, status = out.strip() or err.strip(), process.returncode
    except subprocess.TimeoutExpired:
        process.kill()
        text, status = f'no answer within {SECONDS} s: what it did is not known; read `orders` before anything else', None
    actions.write(status=status, answer=text[:500])
    return text if len(text) <= CHARS else f'{text[:CHARS]}\n... cut: {len(text)} characters in all'


def answered(command: Any, directory: Path, actions: Actions) -> tuple:
    """``(text, was it refused?)`` of one command line."""
    actions.number += 1
    try:
        words = shlex.split(str(command or ''))
        words = [word for word in (words[1:] if words[:1] == ['mmr'] else words) if word != '--json']
        why = refusal(words) if is_open(directory) else 'this call is over: nothing more is done for it'
    except ValueError as ex:
        words, why = [], f'the command cannot be read: {ex}'
    if why is not None:
        actions.write(command=str(command)[:300], refused=why)
        return why, True
    read = None if '--help' in words or '-h' in words else command_of(words)
    return run(words, actions, acts=read is not None and read[2] != 'READ'), False


def serve(directory: Path) -> None:
    actions, busy, ending = Actions(directory), [False], []
    signal.signal(signal.SIGTERM, lambda *_: ending.append(True) if busy[0] else os._exit(0))

    def answer(number: Any, **content: Any) -> None:
        print(json.dumps({'jsonrpc': '2.0', 'id': number, **content}), flush=True)

    for line in sys.stdin:
        try:
            asked: Dict[str, Any] = json.loads(line)
        except ValueError:
            continue
        number, method, given = asked.get('id'), asked.get('method'), asked.get('params') or {}
        if method == 'initialize':
            answer(number, result={'protocolVersion': given.get('protocolVersion', '2025-06-18'), 'capabilities': {'tools': {}},
                                   'serverInfo': {'name': 'mmr', 'version': '1'}})
        elif method == 'ping':
            answer(number, result={})
        elif method == 'tools/list':
            answer(number, result={'tools': [TOOL]})
        elif method == 'tools/call' and given.get('name') == 'mmr':
            busy[0] = True
            text, refused = answered((given.get('arguments') or {}).get('command'), directory, actions)
            busy[0] = False
            answer(number, result={'content': [{'type': 'text', 'text': text}], 'isError': refused})
            if ending:
                return
        elif number is not None:
            answer(number, error={'code': -32601, 'message': f'{method} is not known here'})


# ── open and shut ────────────────────────────────────────────────────────────
# The runner holds a lock on `open` for as long as the call lasts. The lock is gone with the runner, however it ended.

@contextlib.contextmanager
def opened(directory: Path) -> Iterator[None]:
    with open(directory / 'open', 'w') as file:
        fcntl.flock(file, fcntl.LOCK_EX)
        yield


def is_open(directory: Path) -> bool:
    try:
        with open(directory / 'open') as file:
            fcntl.flock(file, fcntl.LOCK_SH | fcntl.LOCK_NB)
            return False
    except BlockingIOError:
        return True
    except OSError:
        return False


def done_in(directory: Path, wait_s: float = SECONDS + 10) -> List[Dict[str, Any]]:
    """What was asked of the gate in this call: ``{command, acts, status, answer}`` or ``{command, refused}``. A command
    that still runs is waited for; one whose end nobody wrote down has the status 'unknown'."""
    until = time.monotonic() + wait_s
    while True:
        commands: Dict[int, Dict[str, Any]] = {}
        try:
            for line in (directory / 'actions.jsonl').read_text().splitlines():
                read = json.loads(line)
                commands.setdefault(read['number'], {}).update({key: value for key, value in read.items() if key not in ('number', 'epoch')})
        except OSError:
            pass
        open_ones = [each for each in commands.values() if 'refused' not in each and 'status' not in each]
        if not any(_runs(each['pid']) for each in open_ones) or time.monotonic() >= until:
            for each in open_ones:
                each['status'] = 'unknown'
            return [{key: value for key, value in each.items() if key != 'pid'} for each in commands.values()]
        time.sleep(0.2)


def _runs(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


if __name__ == '__main__':
    serve(Path(sys.argv[1]))
