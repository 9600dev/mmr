"""``mmr triggers run``: call an LLM for every call of an agent, one after the other.

For when no session is open to ``wait``. It runs where the harness is installed and logged in (this
machine, not the container), takes a call from the same inbox, hands it to a FRESH session on its
standard input and writes down what came of it. A session knows what it is told: the call, the
agent's own note, and what the last few calls came to. It acts through one tool and has no other
(``gate.py``).

A call is begun, at the service and in the journal, before the harness starts. One that was handed
over and never begun is simply made. One that was begun and has no end may have traded, and is never
made again. A session is called ONCE to put right what was left half done: it is told what is known to
have run, and its tool cancels, closes and protects but opens nothing. If that has no end either, the
call is closed as UNKNOWN and the next session is told. After three failures in a row the runner ends:
something is wrong that another call does not repair.

A trigger is a request of whoever set it, and is carried out with the rights of that shell
(``MMR_ROLE``) or of the runner's, whichever are less.

Everything about a call is in its directory, ``~/.local/share/mmr/agents/NAME/calls/TIME-NUMBER``: the
prompt, every command with what it answered, what the harness said. ``runs.jsonl`` has a line when
a call is begun and one when it is over.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, IO, List, Optional, Protocol, Set

from trader.triggers import briefing, gate, private

FAILURES_IN_A_ROW = 3
REMEMBERED = 5
ENDS_WITHIN_S = 20.0                     # a harness that is told to end, before it is killed
KEPT_S, READ_AT_MOST = 90 * 86400.0, 1_000_000

@dataclass
class Answer:
    ok: bool
    text: str
    cost: Optional[float] = None         # in USD; None: the harness does not say
    session: str = ''


@dataclass(frozen=True)
class Harness:
    argv: Callable[[Dict[str, Any], List[str], Path], List[str]]           # of the options, the gate's command line and the call's directory
    read: Callable[[str], Answer]
    confined: bool = True


def _claude(options: Dict[str, Any], tool: List[str], directory: Path) -> List[str]:
    # The gate and nothing else: --restricted leaves out this user's own settings, --tools "" every tool of its own.
    config = directory / 'mcp.json'
    config.write_text(json.dumps({'mcpServers': {'mmr': {'command': tool[0], 'args': tool[1:]}}}))
    return ['claude', '-p', '--output-format', 'json', '--restricted', '--strict-mcp-config', '--mcp-config', str(config), '--tools', '',
            '--permission-mode', 'dontAsk', '--no-session-persistence', '--allowedTools', 'mcp__mmr__mmr', '--max-budget-usd', f'{options["max_usd"]:g}',
            *(['--model', options['model']] if options['model'] else [])]


def _read_claude(text: str) -> Answer:
    said = json.loads(text)
    words = str(said.get('result') or '')
    return Answer(said.get('subtype') == 'success' and not said.get('is_error') and bool(words.strip()), words or str(said.get('subtype') or 'it said nothing'),
                  said.get('total_cost_usd'), str(said.get('session_id') or ''))


# What `codex exec` hands its model besides the servers it is told of, and can be told not to: sub-agents (each would be
# paid for and none watched), the user's apps and plugins, pictures from this disk, the web. Left are a script engine
# without files or network and `apply_patch`, which a read-only sandbox refuses: neither reaches a shell or an order.
# Read from its request to the model, not asked of it (codex 0.180.0, 2026-12-23: scripts/harness_requests.py).
_CODEX_WITHOUT = ('shell_tool', 'view_image', 'sleep_tool', 'apps', 'plugins', 'goals', 'hooks', 'image_generation', 'browser_use', 'computer_use',
                  'tool_suggest', 'model_catalog_lookup', 'model_catalog_in_context')
# And what it says of this machine: where it was started, the time zone, the directory of its skills in that of a person.
_CODEX_SAYS_NOT = {'include_environment_context': False, 'include_permissions_instructions': False, 'skills.include_instructions': False, 'skills.bundled.enabled': False}


def _codex(options: Dict[str, Any], tool: List[str], _directory: Path) -> List[str]:
    # No shell, no settings of this user; the gate is told what of the environment `mmr` reads (names only: this line can be read in `ps`).
    names = [name for name in sorted(options['environment']) if name in ('PATH', 'HOME', 'TRADER_CONFIG') or name.startswith(('MMR_', 'ZMQ_', 'PYTHONPATH'))
             or name.endswith('_API_KEY')]
    settings = {'approval_policy': 'never', 'mcp_servers.mmr.command': tool[0], 'mcp_servers.mmr.args': tool[1:], 'mcp_servers.mmr.env_vars': names,
                'mcp_servers.mmr.tool_timeout_sec': gate.SECONDS + 10, 'mcp_servers.mmr.default_tools_approval_mode': 'approve', **_CODEX_SAYS_NOT}
    return ['codex', 'exec', '--skip-git-repo-check', '--ephemeral', '--ignore-user-config', '--ignore-rules', '--sandbox', 'read-only',
            '--no-subagents', '--web-search', 'disabled', *(word for name in _CODEX_WITHOUT for word in ('--disable', name)), *(word for name, value in settings.items() for word in ('-c', f'{name}={json.dumps(value)}')),
            *(['--model', options['model']] if options['model'] else []), '-']


def _read_text(text: str) -> Answer:
    return Answer(bool(text.strip()), text.strip() or 'it said nothing')


HARNESSES = {'claude': Harness(_claude, _read_claude), 'codex': Harness(_codex, _read_text)}


def harness_of(name: str, unconfined: bool = False) -> Harness:
    """A known one, or a command line: it is given the prompt on standard input and prints its answer."""
    if name in HARNESSES:
        if not shutil.which(name):
            raise ValueError(f'{name} is not installed on this machine, or not on the PATH of this shell')
        return HARNESSES[name]
    words = shlex.split(name)
    if not words or not shutil.which(words[0]):
        raise ValueError(f'--with is {", ".join(HARNESSES)}, or a command that reads the prompt on standard input; not {name!r}')
    if not unconfined:
        raise ValueError(f'{words[0]} runs with everything it can do on this machine: its `mmr` is the one that {" and ".join(HARNESSES)} are held to, '
                         f'but MMR cannot keep it from anything else. Say --unconfined if that is what you want')
    return Harness(lambda _options, _tool, _directory: words, _read_text, confined=False)


def outcome_of(answer: Answer) -> str:
    lines = [line.strip() for line in answer.text.strip().splitlines() if line.strip()]
    said = next((line.lstrip('*# ').partition(':')[2].strip(' *') for line in reversed(lines) if line.lstrip('*# ').upper().startswith('OUTCOME')), '')
    return private.without(said or (lines[-1] if lines else 'it said nothing'))[:400]        # and only then cut


def acted(commands: List[Dict[str, Any]]) -> List[str]:
    """The commands that were more than reading, as they were typed, with their status where it is not 0."""
    return [each.get('typed', each['command']) + ('' if each['status'] == 0 else f' [{"what it did is not known" if each["status"] in (None, "unknown") else "failed"}]')
            for each in commands if each.get('acts')][:30]


def stop(process: subprocess.Popen) -> None:
    """The harness and all it started: told to end, then killed. A command of ``mmr`` that is under way is in a
    session of its own and comes to its end."""
    for number, seconds in ((signal.SIGTERM, ENDS_WITHIN_S), (signal.SIGKILL, 5.0)):
        try:
            os.killpg(process.pid, number)
        except (ProcessLookupError, PermissionError):
            break
        until = time.monotonic() + seconds
        while time.monotonic() < until:
            process.poll()                       # a leader that ended is a member of its group until it was asked for
            try:
                os.killpg(process.pid, 0)
            except (ProcessLookupError, PermissionError):
                break
            time.sleep(0.05)
    process.poll()


def rights(call: Dict[str, Any]) -> tuple:
    """``(role, why it may only reduce)``: those of this shell and of every shell that set one of the triggers, together.
    What a session that could only reduce has asked for can only reduce."""
    own, asked = (os.environ.get('MMR_ROLE') or 'operator').strip().lower(), [*call['signals'], *call.get('dropped', [])]
    roles = sorted({own, *(each.get('asked_as', 'operator') for each in asked)} - {'operator'})
    return (roles[0] if roles else ''), (
        f'it was asked for by {" and ".join(roles)}, who may not do the same things' if len(roles) > 1 else
        'a session that could only reduce positions set this trigger; a person can set it anew' if any(each.get('only_reduces') for each in asked) else '')


def call_harness(harness: Harness, options: Dict[str, Any], prompt: str, directory: Path, agent: str, desk: 'Desk', role: str = '', only_reduces: bool = False) -> Answer:
    """Everything the harness started has ended, or can do nothing more, when this returns or raises."""
    tool = [sys.executable, '-m', 'trader.triggers.gate', str(directory), agent, *(['only-reduces'] if only_reduces else [])]
    # `mmr` is this installation's, wherever the harness looks for it first; for one with a shell it is the gate.
    first = Path(sys.executable).parent if harness.confined else gate.put_as_command(directory, agent, only_reduces, role)
    environment = {**os.environ, 'MMR_TRIGGER_CALL': '1', 'PATH': os.pathsep.join([str(first), os.environ.get('PATH', '')]), **({'MMR_ROLE': role} if role else {})}
    (directory / 'prompt.txt').write_text(prompt)
    until, stopped = time.time() + options['time_s'], ''
    # Both real harnesses tell their model where they were started, and the directory of a call is in that of a person, with their name.
    nowhere = tempfile.mkdtemp(prefix='mmr-', dir='/tmp')
    if budget := options.get('budget'):
        budget.leave(directory)                              # the gate reads it there; a harness that MMR confines cannot write
    desk.gate = gate.Gate(directory)
    try:
        with open(directory / 'prompt.txt') as asked, open(directory / 'answer.txt', 'w') as out, open(directory / 'errors.txt', 'w') as err:
            line = harness.argv({**options, 'environment': environment}, tool, directory)
            process = subprocess.Popen([sys.executable, '-m', 'trader.triggers.gate', 'bounded', str(directory), str(options['time_s'] + 60.0), *line], stdin=asked, stdout=out, stderr=err, cwd=nowhere, env=environment, start_new_session=True)
            try:
                while process.poll() is None and not stopped:
                    stopped = desk.lost or (f'stopped after {options["time_s"]:g} s without an end' if time.time() >= until else '')
                    time.sleep(0.05)
            finally:
                desk.gate.shut()                         # first: what is told to end does nothing more meanwhile
                stop(process)
    finally:
        desk.gate.shut()
        desk.gate = None
        shutil.rmtree(nowhere, ignore_errors=True)
    if stopped:
        return Answer(False, stopped)
    said, wrong = ((directory / name).open(errors='replace').read(READ_AT_MOST) for name in ('answer.txt', 'errors.txt'))
    try:
        answer = harness.read(said)
    except (ValueError, AttributeError):
        answer = Answer(False, said.strip() or wrong.strip() or 'it said nothing')
    if process.returncode != 0:
        answer.ok, answer.text = False, (said.strip() and answer.text) or wrong.strip()[-2000:] or f'ended with status {process.returncode}'
    return answer


class Journal:
    """``runs.jsonl`` of an agent, and the lock that keeps a second runner of the agent on this machine out."""

    def __init__(self, directory: Path, now: float):
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.directory = directory
        self.lock: IO = open(directory / 'lock', 'w')
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.lock.close()
            raise ValueError(f'a runner of this agent is active already ({directory})') from None
        self.path = directory / 'runs.jsonl'
        self.runs: Dict[str, Dict[str, Any]] = {}                          # run -> the last that was written of it
        for line in self._read(self.path):
            self.runs[line['run']] = line
        self._forget(now)

    def _forget(self, now: float) -> None:
        """What is older than 90 days, at the start and once a day."""
        self.tidied, self.runs = now, {run: line for run, line in self.runs.items() if now - line['epoch'] < KEPT_S}
        written = self.path.with_suffix('.new')
        written.write_text(''.join(json.dumps(line) + '\n' for line in self.runs.values()))
        os.replace(written, self.path)
        for old in (self.directory / 'calls').glob('*'):
            if now - old.stat().st_mtime > KEPT_S:
                shutil.rmtree(old, ignore_errors=True)

    @staticmethod
    def _read(path: Path) -> List[Dict[str, Any]]:
        lines = []
        for line in path.read_text().splitlines() if path.exists() else []:
            try:
                lines.append(json.loads(line))
            except ValueError:
                pass                             # cut off in the middle of its writing: the line before it says that it was begun
        return lines

    def write(self, run: str, **line: Any) -> None:
        self.runs[run] = {'run': run, **line}
        with open(self.path, 'a') as file:
            file.write(json.dumps(self.runs[run]) + '\n')
            file.flush()
            os.fsync(file.fileno())
        if line['epoch'] - self.tidied > 86400:
            self._forget(line['epoch'])

    def place_of(self, run: str) -> Path:
        directory = self.directory / 'calls' / run
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        return directory

    def last(self) -> List[Dict[str, Any]]:
        return [self.runs[run] for run in sorted(self.runs) if 'outcome' in self.runs[run]][-REMEMBERED:]

    def spent(self, now: float, but: str = '') -> float:
        """In 24 hours. A call whose cost nobody stated - it was cut off, or the harness does not say - counts as the most it could have cost.
        ``but``: without what was set aside for this one, which is set aside anew."""
        return sum(line['may_cost'] if line.get('cost') is None else line['cost'] for run, line in self.runs.items()
                   if now - line['epoch'] < 86400 and not (run == but and 'outcome' not in line))

    def close(self) -> None:
        self.lock.close()


MADE_AGAIN = 4                               # times at most that a call is made again because IBKR was lost in the one before
LOST_IN_IT = 'the connection to IBKR was lost while an earlier session had this call, and what that had opened is not opened twice'


def run_of(call: Dict[str, Any]) -> str:
    """The name of a call for the journal: with its time, for the numbers begin again with another database."""
    return f'{time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(call["given_at"]))}-{call["call"]}'


class Desk(Protocol):
    """What the runner asks of the service (``cli._Desk``)."""
    lost: str                                # why the calls of the agent are no longer this runner's
    gate: Optional[gate.Gate]                # of the call that is being made: it is told that they are

    def next_call(self, new: bool) -> Dict[str, Any]: ...
    def out_of_reach(self) -> str: ...           # why nothing can be asked of IBKR or sent to it now; '' when it can, or nobody knows
    def in_full(self, call: Dict[str, Any]) -> Dict[str, Any]: ...
    def begin(self, call: int) -> bool: ...
    def finish(self, call: int, outcome: str) -> None: ...


def _fits(spent: float, options: Dict[str, Any]) -> bool:
    return spent + options['max_usd'] <= options['max_usd_per_day'] + 1e-9


def run(agent: str, harness: Harness, options: Dict[str, Any], directory: Path, desk: Desk, say: Callable[[str], None],
        clock: Callable[[], float] = time.time, sleep: Callable[[float], None] = time.sleep) -> int:
    """Until nothing is watched any more, or three calls in a row failed (the answer is then 1)."""
    journal, failures, said = Journal(directory, clock()), 0, ''
    unstarted: Set[int] = set()              # begun by this runner, perhaps, and its harness never was
    began, ran_out = clock(), set()

    def once(words: str) -> None:
        nonlocal said
        if words != said:
            say(words)
        said = words

    def over(name: str, call: Dict[str, Any], outcome: str, commands: List[Dict[str, Any]], **more: Any) -> None:
        journal.write(name, call=call['call'], epoch=clock(), at=call.get('now'), outcome=outcome[:1000], commands=acted(commands), **more)
        tell(call, outcome[:1000])

    def tell(call: Dict[str, Any], outcome: str) -> None:
        try:
            desk.finish(call['call'], outcome)
        except (ConnectionError, TimeoutError) as ex:
            say(f'{ex}; the outcome is told when it answers')

    try:
        while failures < FAILURES_IN_A_ROW:
            # Asked before a call is taken: one that waited for tomorrow's money would be about today's prices.
            # What was begun or handed over before is dealt with all the same.
            spent = journal.spent(clock())
            room = _fits(spent, options)
            try:
                call = desk.next_call(new=room)
                if call['call'] is None:
                    for each in call.get('expired', []):         # nobody is called for it: who reads this is told, and the LLM with its next call
                        if each['expired_at'] >= began and (each['trigger'], each['expired_at']) not in ran_out:
                            ran_out.add((each['trigger'], each['expired_at']))
                            say(f'{each["trigger"]} ended: {each["why"]}' if each.get('why') else f'{each["trigger"]} ran out without having fired')
                    if not call['watching'] and not call['still_waiting']:
                        say(f'nothing is watched any more: {call.get("why") or "every trigger has fired, expired or been removed"}')
                        return 0
                    once((call.get('why') or 'nothing has fired yet') if room else f'{spent:.2f} USD were spent in 24 hours: a call that may cost '
                         f'{options["max_usd"]:g} does not fit into {options["max_usd_per_day"]:g} a day. What fires waits')
                    sleep(0 if room else 60)
                    continue
                name = run_of(call)
                before, ran_before = journal.runs.get(name, {}), []
                while before.get('lost_ibkr'):       # while a session had this call: each that had it has a line of its own
                    ran_before += before.get('commands') or []
                    call = {**call, 'lost_ibkr': True, 'it_ran': ran_before or 'nothing that is known of', 'it_said': before['outcome'], 'only_reduces': LOST_IN_IT}
                    name += '-again'
                    before = journal.runs.get(name, {})
                # What this runner wrote down counts as well as what the service remembers: a service that was set back to an earlier state knows of no beginning.
                fresh = call['call'] in unstarted or not (call['begun'] or 'epoch' in before)
                if not fresh and ('epoch' in before or not call.get('lost_ibkr')) and ('outcome' not in before or before.get('cut_off')):
                    ran = acted(gate.done_in(journal.place_of(name)))
                    if 'epoch' in before:
                        journal.write(**{**before, 'cut_off': True, 'outcome': 'UNKNOWN: it was cut off' + (f'. It ran: {"; ".join(ran)}' if ran else ''), 'commands': ran})
                    call = {**call, 'it_ran': ran_before + ran or 'nothing that is known of', 'only_reduces': 'an earlier session was given this call and did not come to its end'}
                    name += '-again'
                    before = journal.runs.get(name, {})
                if 'outcome' in before:              # it was made, and the service did not hear how it ended
                    tell(call, before['outcome'])
                    continue
                if not _fits(journal.spent(clock(), but=name), options):
                    once('a call that was handed over before waits for the money of another day')
                    sleep(60)
                    continue
                if away := desk.out_of_reach():
                    # A last call of the day that closes what is open was made into nothing: every close was refused, and the desk was over.
                    once(f'{away}: call {call["call"]} waits until it is back')
                    sleep(10)
                    continue
                call = desk.in_full(call)
                # Written down with what it may cost, and then begun at the service: from here on it is not fresh to anybody else.
                journal.write(name, call=call['call'], epoch=clock(), at=call['now'], may_cost=options['max_usd'])
                if fresh:
                    unstarted.add(call['call'])
                began = desk.begin(call['call'])
            except (ConnectionError, TimeoutError) as ex:
                once(f'{ex}; it is asked again every 10 s')
                sleep(10)
                continue
            unstarted.discard(call['call'])
            if not began:
                commands = gate.done_in(journal.place_of(name))
                ran = '; '.join(acted(commands))
                once(f'call {call["call"]} was cut off twice')
                over(name, call, 'UNKNOWN: it was begun twice and has no end. ' + (f'It ran: {ran}' if ran else 'Read the orders'), commands,
                     cost=None, may_cost=before.get('may_cost', 0.0))
                failures += 1
                continue
            role, why = rights(call)
            if why and not call.get('only_reduces'):
                call['only_reduces'] = why
            once(f'call {call["call"]}{"" if fresh else " was cut off, and is looked after"}: ' + '; '.join(what for signal in call['signals'] for what in signal['what']))
            started, answer, place, ended, lost = clock(), Answer(False, 'stopped by hand'), journal.place_of(name), False, ''
            try:
                words = briefing.prompt(agent, call, journal.last(), harness.confined, briefing.instructions())
                gate.leave_note(place, call)
                answer = call_harness(harness, options, words, place, agent, desk, role, bool(call.get('only_reduces')))
                ended = not desk.lost
            except (OSError, ValueError) as ex:
                answer = Answer(False, str(ex) if isinstance(ex, ValueError) else f'{type(ex).__name__}: {ex}')
            finally:                                    # Ctrl-C as well: what was done is written down
                commands = gate.done_in(place)
                ran = '; '.join(acted(commands))
                outcome = outcome_of(answer) if answer.ok else f'FAILED: {outcome_of(answer)}' + (f'. It ran: {ran}' if ran else '')
                say(f'  {outcome}  [{clock() - started:.0f} s' + (f', {answer.cost:.{2 if answer.cost >= 0.1 else 4}f} USD' if answer.cost is not None else '') + ']')
                if ended:
                    lost = 'MMR was cut off from IBKR' if any(each.get('cut_off') for each in commands) else desk.out_of_reach()
                more = {'cost': answer.cost, 'may_cost': options['max_usd'], 'seconds': round(clock() - started, 1), 'session': answer.session}
                if lost and name.count('-again') < MADE_AGAIN:
                    # Not told to the service as done: it gives the call again, and that waits until IBKR can be reached.
                    say(f'  {lost} in this call: it is made again when that is over, to close, cancel and protect')
                    journal.write(name, call=call['call'], epoch=clock(), at=call.get('now'), outcome=f'{lost} in this call. {outcome}'[:1000], commands=acted(commands), lost_ibkr=True, **more)
                else:
                    if lost:
                        outcome = f'UNKNOWN: {lost} in this call, and in the {MADE_AGAIN} that were to look after it. Something of it can be open: read `mmr orders` and `mmr portfolio`. {outcome}'
                        say(f'  {outcome[:230]}')
                    over(name, call, outcome, commands, **more)
                if budget := options.get('budget'):
                    with contextlib.suppress(Exception):     # the record waits for nobody: what is missing of it is asked for with the next call
                        budget.over(answer.text if answer.ok else '')
            failures = failures if lost else 0 if answer.ok else failures + 1
        say(f'{failures} calls in a row failed: the runner ends. {directory} has what they said')
        return 1
    finally:
        journal.close()
