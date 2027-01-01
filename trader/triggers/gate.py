"""The one tool of an LLM that ``mmr triggers run`` calls: ``mmr``, through a gate.

A tool server on standard input and output (the Model Context Protocol, as much of it as one
tool needs). The harness gets no shell, so what is refused here cannot be done. One that does
have a shell (``--unconfined``) finds this gate under the name ``mmr`` (``as_command``): the same
rules, for what is done with it.

* only the commands of ``READS`` and ``ACTS`` are run, as the parser of ``mmr`` itself reads the
  line, and each still passes ``mmr``'s own checks: the role (``MMR_ROLE``), the risk gate, approvals;
* triggers are set and removed for the agent that is called, and for no other;
* where a call may have traded before (or nobody's rights cover it) only ``READS`` and ``REDUCES`` are run: whatever
  the LLM understood, nothing is bought twice;
* every command is written down BEFORE it is started, and what came of it after, by a process of its
  own (``keep``) that no end of the harness or of this server reaches: a call that was cut off can be
  told from one that did nothing (``actions.jsonl`` of the call's directory);
* when the call is over, or its runner is gone or has lost its hold, the gate is shut. A start and the
  shutting exclude each other (``starting``): once it is shut nothing can begin any more, and what had
  begun ends within ``SECONDS``;
* no account number, key or name of a person is in an answer (``private``).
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
from typing import Any, Callable, Dict, Iterator, List, NamedTuple, Optional, Tuple

from trader.triggers import private

SECONDS, CHARS = 120, 30_000
LIMIT = 'budget.json'                    # in the directory of a call: what its LLM may lose with what it opens (`desk_trades`)
NOTE = 'note.txt'                        # and there: the note that its signals came with, for the triggers that it sets
SHUTS_AFTER_S = 45.0                     # without a sign that the runner still takes the agent's calls

TOOL = {
    'name': 'mmr',
    'description': 'Run one command of `mmr`, the command line of the trading platform, and get its answer in JSON. No shell: no pipes, no '
                   'variables, one command a call. `--help` after a command explains it.',
    'inputSchema': {'type': 'object', 'additionalProperties': False, 'required': ['command'], 'properties': {'command': {
        'type': 'string', 'description': 'What follows `mmr`, e.g. "orders" or "snapshot F --source ib --currency USD"'}}},
}


def _each(**commands: str) -> frozenset:
    """``orders=''``: the command alone; ``data='query status'``: these of its actions; ``.``: alone as well."""
    return frozenset((name.replace('_', '-'), None if action in ('', '.') else action) for name, actions in commands.items() for action in (actions.split() or ['']))


# Each of these only reads and ends by itself. What the role table calls a read is more: `depth` draws a picture and
# opens it, `listen` does not end, `data audit` can be told to write.
READS = _each(account='', orders='', fees='', portfolio='', portfolio_diff='', portfolio_risk='', portfolio_snapshot='', positions='', trades='', status='', verify='',
              market_hours='', resolve='', snapshot='', snapshot_batch='', recent='', glance='', scan='', ideas='', movers='', news='', news_search='', reconcile='', risk='',
              session='. limits', filter='show', history='list', financials='balance income cashflow ratios filing', proposals='. show',
              reservations='. list', universe='list show', group='list show', data='query status summary', options='expirations chain snapshot implied',
              forex='snapshot snapshot-all quote convert movers', strategies='. intents available inspect signals pnl fills', sweep='list show overfit',
              backtests='. list show confidence compare', triggers='. list calls results')
# And these trade, or keep what trading needs in order. Not here: what changes a limit, a filter or the roster of
# strategies, settles a reservation, repairs data, or runs a file (a backtest runs the strategy that it is given).
ACTS = _each(propose='', approve='', reject='', buy='', sell='', options='buy sell', cancel='', cancel_all='', close='', close_all_positions='', protect='',
             to_market='', resize_positions='', triggers='add remove', universe='add create', group='create add remove set')


# Of these, what cannot open or enlarge a position. (A trigger that is added then wakes a session that cannot either.)
REDUCES = _each(reject='', cancel='', cancel_all='', close='', close_all_positions='', protect='', triggers='add remove')


def commands() -> str:
    """What there is, for one that asks: `mmr --help` has fifty commands more that are not for it."""
    def names(some: frozenset) -> str:
        return ', '.join(sorted(' '.join(filter(None, each)) for each in some))
    return f'These read: {names(READS)}.\nThese act: {names(ACTS)}.\n`--help` after one of them explains it.'


class Read(NamedTuple):
    """A command line as the parser of ``mmr`` reads it; ``text``: it ends there, with its help or a refusal."""
    command: str
    action: Optional[str]
    capability: str
    args: Any
    text: str
    status: int = 0                      # of the parser: 2 for what it cannot read


def read(words: List[str]) -> Read:
    from trader import mmr_cli as cli
    said = io.StringIO()
    try:
        with contextlib.redirect_stderr(said), contextlib.redirect_stdout(said):
            args = cli.build_parser().parse_args(words)
    except SystemExit as end:
        return Read('', None, '', None, said.getvalue().strip() or 'mmr cannot read this command', int(end.code or 0))
    command = cli._role_surface()[args.command]
    action = getattr(args, command.dest, None) if command.dest else None
    return Read(command.canonical, command.actions.get(action, action), cli._capability_of(args.command, args), args, '')


class Actions:
    """``actions.jsonl`` of a call."""

    def __init__(self, directory: Path):
        self.path = directory / 'actions.jsonl'
        self.typed: List[str] = []       # the command in the words of the LLM, before the gate puts its own to it

    def lines(self) -> List[Dict[str, Any]]:
        lines = []
        with contextlib.suppress(OSError):
            for line in self.path.read_text(errors='replace').splitlines():
                with contextlib.suppress(ValueError):               # one that was cut off in its writing: what is missing is not known
                    said = json.loads(line)
                    if isinstance(said, dict) and isinstance(said.get('number'), int):
                        lines.append(said)
        return lines

    def begin(self, **line: Any) -> int:
        """The first line of a command, which gives it its number: a harness with a shell can start two at once."""
        with open(self.path, 'a') as file:
            fcntl.flock(file, fcntl.LOCK_EX)
            number = max((line['number'] for line in self.lines()), default=0) + 1
            self.write(number, **line)
        return number

    def write(self, number: int, **line: Any) -> None:
        # Begins on a line of its own, whatever a crash left there.
        with open(self.path, 'a') as file:
            file.write('\n' * bool(file.tell()) + json.dumps({'number': number, 'epoch': round(time.time(), 1), **line}))
            file.flush()
            os.fsync(file.fileno())


def keep(directory: Path, number: int, words: List[str]) -> None:
    """Run one command to its end and write that down. In a session of its own: an order on its way is not cut off
    with the harness, and it has its limit whoever is left to wait for it."""
    with open(directory / f'{number}.out', 'w') as out, open(directory / f'{number}.err', 'w') as err:
        process = subprocess.Popen([sys.executable, '-m', 'trader.cli_front', '--json', *words], stdin=subprocess.DEVNULL, stdout=out, stderr=err, process_group=0)
        with contextlib.suppress(OSError):                          # it runs: whatever can be written, it is seen to its end
            Actions(directory).write(number, child=process.pid)
        try:
            status: Optional[int] = process.wait(SECONDS)
        except subprocess.TimeoutExpired:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            status = None
    said, cut_off = '', False
    with contextlib.suppress(Exception):                     # how it ended is written down, whatever its words are; and not of an answer that takes long to look through
        if all((directory / f'{number}.{name}').stat().st_size < 1_000_000 for name in ('out', 'err')):
            whole = next((text for name in ('out', 'err') if (text := answer_of(directory, number, name=name))), '')
            said = whole[:500]
            cut_off = status != 0 and (told := json.loads(whole)) is not None and isinstance(told, dict) and told.get('cut_off') is True
    Actions(directory).write(number, status=status, answer=said, **({'cut_off': True} if cut_off else {}))      # IBKR was out of reach: nothing was sent


def answer_of(directory: Path, number: int, most: int = 0, name: str = '') -> str:
    """What the command printed, or one of the two streams of it (``name``), without anything of a person (``private``), and
    then the first ``most`` characters, as a document that says so: a key that is cut in two would be known no more."""
    for each in [name] if name else ('out', 'err'):
        path = directory / f'{number}.{each}'
        if (size := path.stat().st_size) > private.MOST:
            return json.dumps({'cut': f'an answer of {size} bytes is not shown: ask for less of it'})
        text = private.answer(path.read_text(errors='replace').strip())
        if text:
            return text if not most or len(text) <= most else json.dumps({'cut': f'the first {most} of {len(text)} characters', 'text': text[:most]}, ensure_ascii=False)
    return ''


class Ran(NamedTuple):
    text: str                            # the answer, or why it was not run
    failed: bool
    number: int = 0                      # 0: it was not run
    status: Optional[int] = None


def run(directory: Path, agent: str, command: Any, only_reduces: bool = False) -> Ran:
    """One command line of ``mmr``, as a text or in words."""
    actions = Actions(directory)

    def refused(why: str) -> Ran:
        actions.begin(command=private.without(command if isinstance(command, str) else shlex.join(command or ()))[:300], refused=private.without(why)[:300])
        return Ran(private.without(why), True)
    try:
        words = shlex.split(command) if isinstance(command, str) else list(command or ())
    except ValueError as ex:
        return refused(f'the command cannot be read: {ex}')
    words = actions.typed = [word for word in (words[1:] if words[:1] == ['mmr'] else words) if word != '--json']
    if words in ([], ['--help'], ['-h'], ['help']):
        return Ran(commands(), False)
    if words[0].startswith('-'):
        return refused('state a command first, e.g. "orders"; the answer is in JSON without being asked')
    line = read(words)
    if line.text:
        return Ran(private.without(line.text)[:CHARS], False, 0, line.status)     # its help, or what is wrong with it: nothing is run
    said = (line.command, line.action)
    if not (said in ACTS or (said in READS and line.capability == 'READ')):
        return refused(f'`{" ".join(part for part in said if part)}` is not for a called LLM: it reads, trades and sets its own triggers, no more')
    if only_reduces and said not in REDUCES and said not in READS:
        return refused(f'`{" ".join(part for part in said if part)}` can open or enlarge a position, and this call may not: see `only_reduces`. You can cancel, close and protect')
    if line.command == 'triggers' and getattr(line.args, 'agent', None) != agent:
        words = [*words[:2], '--as', agent, *words[2:]] if line.action else ['triggers', 'list', '--as', agent]
        if (theirs := read(words).args.agent) != agent:      # it states one itself
            return refused(f'these are the triggers of {theirs}, and you are {agent}')
    if said == ('triggers', 'add') and not getattr(line.args, 'note', '') and (directory / NOTE).exists():
        words = [*words, '--note', (directory / NOTE).read_text()]
    if not (directory / LIMIT).exists():
        return _carry_out(directory, actions, said, words, only_reduces, refused)
    from trader.triggers.desk_trades import Budget
    budget = Budget.of(directory, agent)                     # one that is there and cannot be read is an error: nothing is run then
    if said not in Budget.ASKED:
        ran = _carry_out(directory, actions, said, words, only_reduces, refused)
        with contextlib.suppress(OSError):
            budget.after(said, ran.text)
        return ran
    with budget.ledger.held() as alone:                      # until it was sent: two desks do not both take what is left
        if not is_open(directory):
            return refused('this call is over: nothing more is done for it')
        judged = budget.judge(said, line.args, words)
        if judged.refused:
            return refused(judged.refused)
        words = judged.words
        if judged.line and judged.line['kind'] == 'trade' and not alone:
            return refused('another desk is trading just now: nothing was sent. Try it again')
        if judged.line:
            budget.ledger.write(**judged.line)           # before it is sent: what is lost in between is asked for, and not forgotten
        ran = _carry_out(directory, actions, said, words, only_reduces, refused)
        with contextlib.suppress(OSError):
            budget.after(said, ran.text)
    return ran


def _carry_out(directory: Path, actions: Actions, said: Tuple[str, Optional[str]], words: List[str], only_reduces: bool, refused: Callable[[str], Ran]) -> Ran:
    with starting(directory, shuts=False):
        if not is_open(directory):
            return refused('this call is over: nothing more is done for it')
        # What was typed stands beside what is run: with the note of the call and the desk's name in it the next call read its mandate six times.
        number = actions.begin(command=shlex.join(words), acts=said in ACTS, **({} if actions.typed == words else {'typed': shlex.join(actions.typed)}))
        # A trigger that this call sets asks for no more than this call may do: or it could wake one that repeats the purchase.
        keeper = subprocess.Popen([sys.executable, '-m', 'trader.triggers.gate', 'keep', str(directory), str(number), *words], stdin=subprocess.DEVNULL,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True,
                                  env={**os.environ, 'MMR_TRIGGER_CALL': '1', **({'MMR_TRIGGER_ONLY_REDUCES': '1'} if only_reduces else {})})
    # From here on it was run, whatever else fails: what came of it is what its keeper wrote down, and nothing else is said of it.
    try:
        with contextlib.suppress(OSError):
            actions.write(number, pid=keeper.pid)
        end = _end_of(actions, number, keeper)
        if end.get('status') is not None:
            try:
                return Ran(answer_of(directory, number, CHARS), False, number, end['status'])
            except OSError:                                  # the beginning of it stands beside its status
                if end.get('answer'):
                    return Ran(json.dumps({'cut': 'the beginning of the answer: the rest cannot be read', 'status': end['status'], 'text': end['answer']}), False, number, end['status'])
                why = f'it ended with status {end["status"]} and its answer cannot be read'
        else:
            why = f'no answer within {SECONDS} s'
    except Exception as ex:                                  # noqa: BLE001
        why = f'its answer cannot be read ({type(ex).__name__})'
    return Ran(f'UNKNOWN: {why}, and what it did is not known. Read `orders` and `portfolio` before anything else, and do not send it again', True, number)


def _end_of(actions: Actions, number: int, keeper: subprocess.Popen) -> Dict[str, Any]:
    """What the keeper wrote down at the end; nothing or no status: the command may have done anything."""
    until = time.monotonic() + SECONDS + 15.0
    while True:
        over = time.monotonic() > until
        with contextlib.suppress(Exception):                 # it cannot be waited for: it still writes down what comes of it
            keeper.wait(max(0.1, until - time.monotonic()))
            over = True
        end = next((line for line in reversed(actions.lines()) if line['number'] == number and 'status' in line), None)
        if end is not None or over:
            return end or {}
        time.sleep(0.1)


def as_command(directory: Path, agent: str, words: List[str], only_reduces: bool) -> int:
    """``mmr`` as a harness with a shell of its own finds it: the whole answer, and the status of the command."""
    private.without('')                                      # what is to be taken out is known before anything is done
    try:
        ran = run(directory, agent, words, only_reduces)
    except Exception as ex:                                  # as in `serve`: then it was not run
        ran = Ran(private.without(f'it was not run ({type(ex).__name__}: {ex})'), True)
    if not ran.failed and ran.number:
        with contextlib.suppress(OSError):
            for text, stream in [(answer_of(directory, ran.number, name=name), stream) for name, stream in (('out', sys.stdout), ('err', sys.stderr))]:
                if text:
                    print(text, file=stream)
            return ran.status or 0
        print(ran.text)                                      # what could be read of it
        return ran.status or 0
    status = 1 if ran.failed else ran.status or 0
    print(json.dumps({'success': False, 'message': ran.text}) if status else ran.text)
    return status


def put_as_command(directory: Path, agent: str, only_reduces: bool, role: str) -> Path:
    """The directory with that ``mmr``, to be first on the PATH. The role stands in it: not every harness hands on its environment."""
    place = directory / 'bin'
    place.mkdir(exist_ok=True)
    words = [sys.executable, '-m', 'trader.triggers.gate', 'command', str(directory), agent, 'only-reduces' if only_reduces else 'all']
    (place / 'mmr').write_text(f'#!/bin/sh\n{f"export MMR_ROLE={shlex.quote(role)}" if role else ":"}\nexec {shlex.join(words)} "$@"\n')
    (place / 'mmr').chmod(0o700)
    return place


def serve(directory: Path, agent: str, only_reduces: bool) -> None:
    def answer(number: Any, **content: Any) -> None:
        print(json.dumps({'jsonrpc': '2.0', 'id': number, **content}), flush=True)

    private.without('')                                      # what is to be taken out is known before anything is done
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
            try:
                text, failed = run(directory, agent, str((given.get('arguments') or {}).get('command') or ''), only_reduces)[:2]
            except Exception as ex:                          # it could not be written down, or not be started: then it was not run
                text, failed = private.without(f'it was not run ({type(ex).__name__}: {ex})'), True
            answer(number, result={'content': [{'type': 'text', 'text': text}], 'isError': failed})
        elif number is not None:
            answer(number, error={'code': -32601, 'message': f'{method} is not known here'})


# ── open and shut ────────────────────────────────────────────────────────────

def leave_note(directory: Path, call: Dict[str, Any]) -> None:
    """What a desk may do stands in the note of the trigger that calls it. A trigger that the called LLM set without one called it
    again with "trade by the mandate" and no mandate (2026-12-28): it has the note of this call. Of two signals with two notes both."""
    notes = list(dict.fromkeys(str(each['note']).strip() for each in call['signals'] if str(each.get('note') or '').strip()))
    if notes:
        (directory / NOTE).write_text(both if len(both := '\n'.join(notes)) <= 4000 else notes[0])       # what a --note may have


class Gate:
    """The runner's side. It holds a lock on ``open`` for as long as the call lasts - the lock is gone with the runner,
    however it ended - and the file is as old as the last sign (``still``) that the agent's calls are its own."""

    def __init__(self, directory: Path):
        self.directory = directory
        self.file = open(directory / 'open', 'w')
        fcntl.flock(self.file, fcntl.LOCK_EX)

    def still(self) -> None:
        with contextlib.suppress(OSError):
            os.utime(self.directory / 'open')

    def shut(self) -> None:
        """Nothing can begin after this."""
        with contextlib.suppress(OSError):
            os.unlink(self.directory / 'open')
        with starting(self.directory, shuts=True):
            self.file.close()


@contextlib.contextmanager
def starting(directory: Path, shuts: bool) -> Iterator[None]:
    """A command is being started, or none can be: never both."""
    with open(directory / 'starting', 'w') as file:
        fcntl.flock(file, fcntl.LOCK_EX if shuts else fcntl.LOCK_SH)
        yield


def is_open(directory: Path) -> bool:
    try:
        with open(directory / 'open') as file:
            if not -5.0 < time.time() - os.fstat(file.fileno()).st_mtime < SHUTS_AFTER_S:
                return False                 # this machine may have slept for an hour as well
    except OSError:
        return False
    return is_held(directory)


def bounded(directory: Path, seconds: float, line: List[str]) -> int:
    """The harness, for as long as its runner is there and for ``seconds`` at most: a runner that was killed stops nobody,
    and what it had called would go on, paid for and with nothing left to do."""
    process, until = subprocess.Popen(line), time.monotonic() + seconds
    while process.returncode is None and time.monotonic() < until and is_held(directory):
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.wait(0.5)
    if process.returncode is not None:
        return process.returncode if process.returncode >= 0 else 128 - process.returncode
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    for number, wait in ((signal.SIGTERM, 5.0), (signal.SIGKILL, 0.0)):              # this process as well, at last
        process.send_signal(number)                          # where a sandbox refuses the group
        with contextlib.suppress(OSError):
            os.killpg(0, number)
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.wait(wait)
    return 1


def is_held(directory: Path) -> bool:
    """Is the runner of this call there?"""
    try:
        with open(directory / 'open') as file:
            fcntl.flock(file, fcntl.LOCK_SH | fcntl.LOCK_NB)
            return False
    except BlockingIOError:
        return True
    except OSError:
        return False


def done_in(directory: Path) -> List[Dict[str, Any]]:
    """What was asked of the gate in this call: ``{command, typed, acts, status, answer}`` (``typed``: the words of the LLM, where the gate added to them) or ``{command, refused}``. After the
    gate was shut: a command without an end is waited for until it has one, or its processes are certainly gone, or
    its time is over; what is left then is killed. One whose end nobody wrote down has the status 'unknown'."""
    actions = Actions(directory)
    while True:
        commands: Dict[int, Dict[str, Any]] = {}
        for line in actions.lines():
            commands.setdefault(line['number'], {'epoch': line['epoch']}).update({key: value for key, value in line.items() if key not in ('number', 'epoch')})
        known = [each for each in commands.values() if 'command' in each]
        open_ones = [each for each in known if 'refused' not in each and 'status' not in each]
        # Without a number of its process (it could not be written) nothing says that it is gone but its time.
        left = [each for each in open_ones if time.time() < each['epoch'] + SECONDS + 15.0
                and ('pid' not in each or any(_runs(each[name]) for name in ('pid', 'child') if name in each))]
        if not left:
            for each in open_ones:
                for name in ('pid', 'child'):
                    if name in each and _runs(each[name], certainly=True):
                        with contextlib.suppress(ProcessLookupError, PermissionError):
                            os.killpg(each[name], signal.SIGKILL)
                each['status'] = 'unknown'
            return [{key: value for key, value in each.items() if key not in ('pid', 'child', 'epoch')} for each in known]
        time.sleep(0.2)


def _runs(pid: int, certainly: bool = False) -> bool:
    """Is it there, and one of ours? A number is given to another process some day. What cannot be found out is
    ``certainly`` False, and otherwise True: then it is waited for."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return not certainly
    try:
        said = Path(f'/proc/{pid}/cmdline').read_text() if os.path.isdir('/proc/self') else subprocess.run(
            ['ps', '-o', 'command=', '-p', str(pid)], capture_output=True, text=True).stdout
    except OSError:
        said = ''
    return any(name in said for name in ('trader.triggers.gate', 'trader.cli_front')) if said.strip() else not certainly


if __name__ == '__main__':
    if sys.argv[1] == 'keep':
        keep(Path(sys.argv[2]), int(sys.argv[3]), sys.argv[4:])
    elif sys.argv[1] == 'bounded':
        sys.exit(bounded(Path(sys.argv[2]), float(sys.argv[3]), sys.argv[4:]))
    elif sys.argv[1] == 'command':
        sys.exit(as_command(Path(sys.argv[2]), sys.argv[3], sys.argv[5:], sys.argv[4] == 'only-reduces'))
    else:
        serve(Path(sys.argv[1]), sys.argv[2], sys.argv[3:] == ['only-reduces'])
