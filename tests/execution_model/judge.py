"""The step protocol: how a world is driven so that the specification can judge it.

    judge = Judge(world)                    one per world, made before its first order; it
                                            outlives restarts, as the broker does
    step = judge.act(action, perform)       a caller action, through whatever entry point
                                            ``perform`` uses
    step = judge.event(name, happen)        a broker event (None: it did not apply)
    step = judge.wait(seconds)              time passes
    step = judge.restart()                  the process is shut down and started again
    step = judge.cell(cell, perform)        one cell of the chokepoint table

Each returns a ``Step``: what was asked, the broker's truth before and after, what the
socket carried, what the caller was told, everything the specification said of it, and
the opening quantity the specification then holds granted and unspent (its own ledger, as
it stands: the envelope is stated in it, and a finding that answers for the envelope has
to be able to say whose shares stand outside).
``judge.verdicts`` is what no pinned finding answers for; a clean run has none.

THE PROTOCOL of a caller action, in order. Nothing in it is optional:

    1. the caller ARRIVES: ``World.GAP`` of virtual time passes, so that an answer the
       broker is late with is still outstanding when the request is made. Whatever happened
       meanwhile is judged first, as a wait of its own (nobody asked for any of it)
    2. the action is stated, with an intent id from the driver (m1, m2, ...) when it has
       none, and the specification is shown the broker's truth as it is now (``begin``)
    3. the call runs to its answer, bounded in virtual time (``World.CALL_LIMIT``). A call
       that raises, hangs or cannot answer is an answer of a kind: the step is judged, and
       the specification says I11
    4. the specification is told of every fill since the last judgment, in order
    5. the specification judges what the socket carried, the broker's truth now, what the
       caller was told and what the taps recorded (``end``)

A broker event, a wait and a restart are steps 4 and 5, with ``after_event`` for ``end``.
Every time the loop has run, a judgment follows, and it is shown EVERYTHING that happened
while it ran: whoever takes what the world recorded (``Observer.take``) answers for all of
it. A restart is no exception (what a shutdown and a boot send the broker, nobody asked
for), and neither is a cell of the chokepoint table (``Judge.cell`` says who is shown what).

A STEP IS ALWAYS RUN. Where the unmodified code is known to leave the specification, the
verdict is still produced, by the same strict specification, and only then may a pinned
finding answer for it (``findings.Attribution``): by an exact predicate, up to a recorded
ceiling, and counted. A judge is given no findings unless somebody hands it some.

WHAT IS A VERDICT AND WHAT IS NOT. A verdict is something the specification said. The
harness's own failures have names and are raised, never judged: ``SpecError`` (the judge was
handed something it cannot judge), ``ObservationError`` (a record could not be read),
``JudgeError`` (the protocol was not followed), and whatever the world itself raises
(``WorldError``, ``WorldFault``, ``Trespass``, ``GatewayFault``, and a ``LoopError`` other
than ``CallHung``: ``Deadlock``, ``Livelock``, ``ThreadStalled``, ``InterpreterMismatch``).
Only what comes out of the call under test is turned into an answer. (A judge that raised
one of these in the middle of a caller action is finished: the specification was left
half way through that action, and says so if it is asked to begin another.)

WHAT THIS MODULE CAN REACH. It imports nothing of ``trader`` or ``ib_async``, and it cannot
get at an object of theirs through what it is handed either. Off the world it reads a
short, fixed list of things, none of them production's (the clock, the gateway's account,
disposition and digest, the limits and the ZMQ start the world was built with) and it
moves it (``arrive``, ``settle``, ``advance``, ``restart``); off the observer, the
observer's own protocol. The reply of a call is handed to the observer whole and unread;
the exception a call ended with is turned into a line of the record (``Step.raised``) that
no rule and no finding reads, and that decides nothing here. No attribute is reached by
name (``getattr``, ``vars``). A test holds the module to each of these, as lists of what is
allowed and not of what is forbidden: what a reply, a journal row or a gate's arguments
look like is known to ``observe.py`` alone. And what the judge hands on (a ``Step``) holds
the specification's dataclasses and plain values, all the way down, so ``findings.py`` has
no object of the code under test to read either.
"""
from __future__ import annotations

import dataclasses
import hashlib
from typing import Any, Callable, Optional

from . import findings
from .gateway import GatewayFault
from .observe import ObservationError, Observer, S
from .runtime import Trespass
from .vloop import CallHung, LoopError
from .world import CLIENT_ID, WorldError, WorldFault

__all__ = ['Judge', 'JudgeError', 'PLACING', 'Step']

PLACING = ('simple', 'expressive', 'protect', 'resize')     # the kinds whose entry point takes an intent id

# Never "the call raised": the harness's own failures, and the world's.
_NOT_AN_ANSWER = (S.SpecError, ObservationError, GatewayFault, WorldError, WorldFault, Trespass)


class JudgeError(Exception):
    """The step protocol was not followed. A fault in the harness, never a verdict."""


_NOT_AN_ANSWER += (JudgeError,)


@dataclasses.dataclass(frozen=True)
class Step:
    """One judgment: a caller action, or something that happened with nobody asking."""
    number: int                     # its place in the judge's record, from 1
    kind: str                       # call | event | wait | restart | cell
    name: str                       # what whoever drove it calls it
    at: float                       # virtual seconds since the world began, when it was judged
    before: Any                     # the broker's truth when it began (View)
    after: Any                      # ... and when it was judged
    received: tuple                 # the order frames the socket carried (Wire)
    evidence: Any                   # what the taps recorded (Evidence)
    verdicts: tuple                 # everything the specification said, in the order it said it
    attributed: tuple = ()          # (finding id, verdict): what a pinned finding answers for
    action: Any = None              # call: the action as it was judged
    env: Any = None                 # call: the world it ran in
    report: Any = None              # call: what the caller was told
    raised: str = ''                # call: the exception it ended with, for the record. No rule reads it
    cell: Any = None                # cell: the chokepoint cell
    inexact: tuple = ()             # (order, ((field, type), ...)): numbers handed over inexact, for the record
    asked: int = 0                  # call: the specification's number for it (what an order's ``step`` names)
    scenario: tuple = ()            # ((name, value), ...): what the world was built with, beyond its Env
    grants: tuple = ()              # (((caller action, conid, side), shares), ...): the opening quantity the
    #                                 specification holds granted and not yet spent, when the step was judged

    @property
    def unattributed(self) -> tuple:
        """The verdicts no pinned finding answers for."""
        answered = [verdict for _finding, verdict in self.attributed]
        return tuple(verdict for verdict in self.verdicts
                     if not any(verdict is each for each in answered))

    def said(self) -> list:
        """(rule, clause) of every verdict, in the order the specification gave them."""
        return [(verdict.rule, verdict.clause) for verdict in self.verdicts]

    def lines(self) -> list:
        """The step as text, for the transcript: everything that is a value, and nothing that
        is wording (the text of a verdict or of an exception can carry an address)."""
        def verdict(each) -> str:
            return f'{each.rule}/{each.clause} step={each.step} conid={each.conid} orders={each.orders} ' \
                   f'numbers={sorted(each.numbers.items())}'
        evidence = self.evidence
        out = [f'{self.number}. {self.kind} {self.name} at {self.at:.6f} asked {self.asked} {self.scenario!r}',
               f'  action {self.action!r} env {self.env!r} cell {self.cell!r}',
               f'  report {self.report!r}',
               f'  evidence approvals={evidence.approvals!r} audit={evidence.audit!r} '
               f'swallowed={len(evidence.swallowed)} tracker={bool(evidence.tracker_error)} '
               f'cancels={evidence.cancels!r} global={evidence.global_cancels} dropped={evidence.link_dropped}',
               f'  positions truth={sorted(self.after.truth.items())} told={sorted(self.after.told.items())} '
               f'reported={sorted(self.after.reported.items())} up={self.after.session_up} granted={self.grants!r}']
        out += [f'  wire {wire!r}' for wire in self.received]
        out += [f'  book {order!r}' for order in self.after.orders]
        out += [f'  inexact {entry!r}' for entry in self.inexact]
        out += [f'  verdict {verdict(each)}' for each in self.verdicts]
        out += [f'  attributed {finding} {verdict(each)}' for finding, each in self.attributed]
        return out

    def describe(self) -> str:
        """The step for a person: what was done and what the specification said."""
        what = f'{self.number}. {self.kind} {self.name}'
        if self.action is not None:
            what += f': {self.action!r}'
        told = '' if self.report is None else f' -> {self.report!r}'
        if self.raised:
            told += f' (raised {self.raised})'
        answered = {id(verdict): finding for finding, verdict in self.attributed}
        said = ''.join(f'\n     {"[" + answered[id(each)] + "] " if id(each) in answered else ""}{each}'
                       for each in self.verdicts)
        return what + told + said


class Judge:
    """The specification, driven over one world. See the module docstring.

    ``attribution``: the pinned findings that may answer for a verdict, and their ceilings
    (``findings.Attribution``). By default there are none, and every verdict stands."""

    def __init__(self, world, attribution: Optional[findings.Attribution] = None):
        self.world = world
        self.observer = Observer(world, CLIENT_ID)
        self.spec = S.Spec(self.world.gateway.account)
        self.attribution = attribution if attribution is not None else findings.Attribution()
        self.steps: list = []
        self._intents = 0
        self._truth = self.observer.view()

    # ------------------------------------------------------------------ what was said

    @property
    def verdicts(self) -> list:
        """Every verdict of this world that no pinned finding answers for, oldest first."""
        return [verdict for step in self.steps for verdict in step.unattributed]

    @property
    def tally(self) -> findings.Tally:
        return self.attribution.tally

    def env(self, **stated):
        """The world as a scenario states it: the broker's facts, and the opening policies
        the scenario has realised."""
        return self.observer.env(**stated)

    def name_of(self, sim_order) -> int:
        """The name the specification knows one of the gateway's orders by."""
        return self.observer.names.of_order(sim_order)

    def api_id(self, name: int) -> int:
        """The API order id a caller has to say to the service to mean the order named ``name``."""
        return self.observer.names.api_id(name)

    def explain(self) -> str:
        """Every step of this world, for a failure message."""
        return '\n'.join(step.describe() for step in self.steps)

    def transcript(self) -> list:
        return [line for step in self.steps for line in step.lines()]

    def digest(self) -> str:
        """A SHA-256 over everything the caller and the judge saw at every step, and over
        everything the broker received and sent."""
        text = '\n'.join(self.transcript() + [self.world.gateway.digest()])
        return hashlib.sha256(text.encode()).hexdigest()

    # ------------------------------------------------------------------ the record

    def scenario(self) -> tuple:
        """What the world was built with that its Env does not say: how promptly the broker
        answers, how long a ZMQ server takes to start, the risk limits in the world's
        trader.yaml. The harness's own parameters, as the harness holds them. (Not which
        event store: a run on the in-memory table and one on DuckDB are the same run.)"""
        return (('disposition', self.world.gateway.disposition.name),
                ('limits', tuple(sorted(self.world.limits.items()))),
                ('zmq_start', self.world.runtime.zmq_start))

    def _record(self, kind: str, name: str, before, seen, verdicts, **more) -> Step:
        step = Step(number=len(self.steps) + 1, kind=kind, name=name, at=self.world.loop.elapsed(),
                    before=before, after=seen.view, received=seen.wires, evidence=seen.evidence,
                    verdicts=tuple(verdicts), inexact=seen.inexact, scenario=self.scenario(),
                    grants=tuple(sorted(self.spec.grants.items())), **more)
        step = dataclasses.replace(step, attributed=self.attribution.sort(step, tuple(self.steps) + (step,)))
        self.steps.append(step)
        self._truth = seen.view
        self.tally.count(step)
        return step

    def _tell_fills(self, seen) -> None:
        for order, before, after in seen.fills:
            self.spec.on_fill(order, before, after)

    def _judge_what_happened(self, kind: str, name: str) -> Step:
        """Steps 4 and 5 for something nobody asked for: an event, a wait, a restart."""
        before = self._truth
        seen = self.observer.take()
        self._tell_fills(seen)
        verdicts = self.spec.after_event(seen.view, seen.wires, seen.evidence)
        return self._record(kind, name, before, seen, verdicts)

    # ------------------------------------------------------------------ a caller action

    def act(self, action, perform: Callable[[Any], Any], env=None, name: str = '') -> Step:
        """One caller action. ``perform(action)`` makes the request, through the entry point
        the caller would use, and returns the reply as the caller receives it; it is handed
        the action as it is judged (with its intent id). ``env``: the world it runs in
        (``judge.env(...)``); by default the nominal one."""
        self.world.arrive()
        self._judge_what_happened('wait', 'arrive')
        facts = self.observer.facts()
        if env is None:
            env = S.Env(**facts)
        elif dataclasses.replace(env, **facts) != env:      # with the facts put right it is another world
            raise JudgeError(f'the world stated for this action misstates a fact of the broker: {facts} are read '
                             f'off the gateway (judge.env(...) fills them in), and the scenario says {env!r}')
        if action.kind in PLACING and not action.intent:
            self._intents += 1
            action = dataclasses.replace(action, intent=f'm{self._intents}')
        before = self._truth
        asked = self.spec.begin(action, env, before)
        self.observer.step = self.spec.step
        reply, answered, raised = None, True, ''
        try:
            reply = perform(asked)
        except _NOT_AN_ANSWER:
            raise
        except CallHung as hung:
            answered, raised = False, f'CallHung: {hung}'
        except LoopError:
            raise
        except Exception as error:      # noqa: BLE001 - whatever the call under test ended with IS its answer
            answered, raised = False, f'{type(error).__name__}: {error}'
        finally:
            self.observer.step = 0
        seen = self.observer.take(asked.conid, asked.side)
        strays = [wire.order_id for wire in seen.wires
                  if not wire.what_if and not wire.modifies and seen.view.order(wire.order_id).step != self.spec.step]
        if strays:
            raise JudgeError(f'orders {strays} reached the broker during step {self.spec.step} and are not '
                             f'stamped with it')
        self._tell_fills(seen)
        report = self.observer.report(reply, asked.intent, answered)
        verdicts = self.spec.end(seen.wires, seen.view, report, seen.evidence)
        return self._record('call', name or asked.kind, before, seen, verdicts, action=asked, env=env,
                            report=report, raised=raised, asked=self.spec.step)

    # ------------------------------------------------------------------ things nobody asked for

    def event(self, name: str, happen: Callable[[], Any]) -> Optional[Step]:
        """A broker event. ``happen()`` makes the broker do it and says whether it applied (the
        gateway's events all do). One that did not apply changed nothing, and is not judged."""
        if not happen():
            return None
        self.world.settle()
        return self._judge_what_happened('event', name)

    def wait(self, seconds: float, name: str = '') -> Step:
        """``seconds`` of virtual time pass (none: everything due at this instant happens, and
        the clock stays where it is)."""
        self.world.advance(seconds)
        return self._judge_what_happened('wait', name or f'wait {seconds:g}s')

    def restart(self, zmq_start: Optional[float] = None) -> Step:
        """The process is shut down and a new one is started on the same files. Whatever the
        shutdown and the boot send the broker, nobody asked for: the judgment that follows is
        shown all of it, an order, a cancel, a fill and what was swallowed alike."""
        self.world.restart(zmq_start)
        return self._judge_what_happened('restart', 'restart')

    # ------------------------------------------------------------------ the chokepoint table

    def cell(self, cell, perform: Callable[[], Any], name: str = '') -> Step:
        """One cell of the chokepoint table: ``perform()`` hands the placement chokepoint what
        ``cell`` describes, and the specification says whether the broker may have received an
        order for it (``chokepoint_verdicts``: CP). Not a caller action: what was sent arrives
        in no step.

        WHAT A CELL TAKES, AND WHO IS SHOWN IT. The loop ran, so a judgment follows, and it
        is shown everything the cell did. Nothing is dropped:

            its order frames    the chokepoint's rule (CP), which is what answers for an order
                                no caller asked for
            its fills           told to the specification, like every fill
            everything else     what the specification says of anything that happens with
                                nobody asking (``after_event``): an exception that was
                                swallowed and a tracker that no longer trusts its records
                                (I11); a cancel, of whatever order (I8: a cell asks for one
                                order, never for a cancel); a margin preview that is
                                malformed (I4); and the envelope over the book as the cell
                                leaves it (I2)
            its audit rows      ON THE RECORD (``Step.evidence.audit``, and so in the
                                digest) AND NOT JUDGED. The specification holds an audit row
                                to the prices of the frames it was written beside (I5e), and
                                it is shown a cell's order frames as a chokepoint cell and in
                                no other way. Shown them as frames between calls it would
                                call them unasked (I6). Shown the rows without them it would
                                hold the row of a limit order priced above every instrument
                                to the instruments' prices, which is a verdict against
                                nobody, and in a world where no caller has acted yet it
                                knows no price at all and says so (``SpecError``). So I5e is
                                not said of a cell. It is said of every caller action, and
                                the audit row of a caller's order is written by the same code

        (What the risk gate approved while a cell ran is not kept, as in every step that is
        not a caller action: an approval is evidence FOR the opening order of a call and
        against nothing, so no harm can hide behind one that is left out.)

        THE BOOK A CELL FINDS AND LEAVES. The chokepoint's rule has no term for what else is
        working: beside a working order of the same side the real chokepoint may clamp, defer
        or cancel, and CP would call that a refusal. So whoever runs the table gives each
        cell a book with nothing working, and has ``perform()`` leave it so: the BROKER ends
        what a cell placed (``gateway.confirm_cancel``: its own doing, and nobody's cancel).
        An order that opens and is left working is outside the envelope when the cell is
        judged: no caller action was granted it."""
        self.world.arrive()
        self._judge_what_happened('wait', 'arrive')
        before = self._truth
        perform()
        self.world.settle()
        seen = self.observer.take()
        self._tell_fills(seen)
        verdicts = S.chokepoint_verdicts(cell, seen.wires, self.spec.account)
        previews = tuple(wire for wire in seen.wires if wire.what_if)
        verdicts += self.spec.after_event(seen.view, previews, dataclasses.replace(seen.evidence, audit=()))
        return self._record('cell', name or 'cell', before, seen, verdicts, cell=cell)
