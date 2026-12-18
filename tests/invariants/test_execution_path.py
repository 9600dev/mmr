"""PINNED SEQUENCES: the order-placement path, run for real, and what the specification says of it.

``execution_spec.py`` (beside this file) says in plain arithmetic what the broker may be sent,
what a caller may never be denied and what a caller may never be told.
``test_execution_spec.py`` tests that judge on itself, with hand-made traces. THIS file puts
the code in front of it. Every test is one short sequence of caller actions and broker events,
run through production's own trader stack on the simulated gateway (``tests/execution_model/``:
the real ``Trader.connect()``, the real RPC dispatch and codec, the real risk gate, journals and
ib_async, above an in-memory socket and on a clock that only jumps), and the judge is shown what
the broker's socket received, what the broker holds and what the caller was told.

THE EVENT TABLE IS PRODUCTION'S, IN EVERY SEQUENCE. The harness can stand a table in memory
where ``trader.data.event_store.EventStore`` stands; that is for the exploration, which runs
again on the real one and compares. No sequence here runs on it: every World of this file is
this file's ``World``, which is on a DuckDB file of its own and holds every process it starts
to that (``test_every_sequence_of_this_file_runs_on_the_real_event_table``). What the risk gate
reads back of the day's submissions and fills, what the audit trail wrote and what a restarted
process finds are therefore the real store's answers, and a defect in the store's own reads
can turn a sequence red here: one that stops returning the day's fills does (FN-M's sequence
then cannot go on). On the table in memory the same defect went unseen.

Three kinds of test. The register at the foot of the file holds each kind to being complete.

  GREEN SEQUENCES   at least one for every rule in ``RULES``. The specification says NOTHING of
                    the sequence, and the test then says why that is not vacuous: what the rule
                    forbids was within reach (a policy that refuses, and an order that asks for
                    more than is held; a working order that stands in the way; a broker that
                    says no), and the numbers are stated. A rule a system satisfies by doing
                    nothing is not shown by a sequence in which nothing was at stake.

  ONE INTENT        a request refused BEFORE the server's journal ever saw it, asked again when
                    the world allows it: it is placed, once; asked a third time, nothing is
                    sent. (An intent is fresh until an order frame that carries it has reached
                    the broker. What an earlier answer said is not what decides.)

  FINDINGS          every place where the unmodified code is known to leave the specification,
                    as the sequence that shows it, under a STRICT ``xfail``. See below.

HOW A FINDING IS PINNED. ``@finding(id, harm, where...)`` marks a test as a strict xfail whose
reason states the finding's id, the harm in one sentence and where in production it comes from.
The test runs the sequence with NO finding answering for anything (every judge in this file is
``Judge(world)``: every verdict stands) and ends with ``says(judge, pin, ...)``, one pin for every
verdict of the run, in order. A pin is the verdict in one line, not its heading (``stated``):

    I3/unplaced SIMX cover=100 owed=100 placed=20 position=100 reducing=100 sent=20 working=80 | ok SUBMITTED

the rule and its clause; the instrument it is said of; every number the rule computed that is
not zero (here: 100 were held and owed, 80 were working on that side, 20 reached the broker and
were left there); where it is of exceptions that were swallowed, how many; how many orders the
verdict names, if any; and what the caller was told, in structured fields (the call succeeded
or failed, whether it says nothing was sent, the durable status of its intent).

    the specification says nothing     the test PASSES, and a strict xfail that passes is red: the
                                       finding is fixed. Take the decorator off (the sequence stays,
                                       as its regression test) and delete the finding's entry in
                                       ``tests/execution_model/findings.py`` in the same change.
    it says exactly what is pinned     ``Pinned`` is raised: the one failure the xfail expects.
    it says anything else              an ``AssertionError``, which no xfail here forgives. A
                                       strict xfail forgives every failure alike unless it is told
                                       which one it expects (``raises=Pinned``), and a new defect
                                       must not hide behind an old one. "Anything else" includes
                                       the pinned rule and clause with one thing different: one
                                       share more left unplaced, a deferral that became a refusal
                                       for good, a second order cancelled in silence, the same
                                       said of the other instrument, one exception more swallowed.

And where the harness keeps an exact predicate for the finding (``findings.py``: what tells its
mechanism from the nearest other, on the structured record of the run), the sequence is held to
that as well: ``Pinned`` only if there is a verdict of a judged sequence to hold, and every one
has the shape of THIS finding and of no other (``held_to_its_mechanism``). One sequence shows
its finding in a way the harness has no predicate for, and says so where it is pinned
(``second_shape``).

A finding that a merged fix unit CLOSED keeps its sequence here, as it was, held to nothing
being said of it (``@closed``, which names the defect and the commit): the regression test
of the fix, on the sequence the defect was found by. FN-D, FN-J, FN-L and FN-R are closed;
FN-K, FN-V and FN-W are closed in the sequence that was pinned for them and still show in
another, which is pinned beside it. (FN-V's other sequence, and a second one of FN-I, are
what the unit that closed FN-V's first half made WORSE for an exit: each says so where it is
pinned.)

A sequence that cannot be run to its end (the order it trades next is not working, a call it
builds on was not served) fails in the same unforgiven way, and says first what the
specification had said of it until then (``must``).

``pytest --runxfail tests/invariants/test_execution_path.py`` shows every finding as the failure
it is: ``Pinned: FN-A: I1b/value ...``, the rule first, then every step of the sequence.

WHICH FINDINGS. FN-A to FN-M and FN-T are the design's own. The six things the design had only
READ IN THE CODE, and gave no names, are FN-N to FN-S here, in the order it lists them, and each
is given its sequence. On four of them (FN-N, FN-O, FN-P, FN-Q) the specification says nothing,
and nothing is forced: the sequence is green, and the test says what was read and why the judge
is silent (``@read_in_the_code``). Whether the rule or the code should change is the owner's
decision. The other two are not about orders at all (the wording of a diagnosis, FN-R; a test's
own fake, FN-S): no rule could name them, and each is pinned on what it is. FN-V and FN-W were
made since, by the harness: one handed up by the world's own tests, one by running the
specification's policy table against the code.

WHAT IS NOT HERE. The exploration (every sequence over an alphabet to a depth), the single-step
product and the chokepoint table are other files' work; the green sequences here include the
shapes the seeded-defect benchmark asks to be PINNED (a clamp beside another owner's stop, an
intent across a restart, an exit beside inherited reductions, a close over its own stop after
a reconnect, a replacement the broker rejects, a conversion after a partial fill, a working
order on another instrument). FN-U (a second API client: outside the design's catalogue) is
pinned where it was found, in ``tests/test_execution_model_judge.py``.

DETERMINISM. Nothing is sampled, and no sequence sleeps or decides anything by the wall clock:
time is the world's, every id is counted, and every file is the world's own. Three things of
production's are real, and are said: the one second it gives its lifecycle tracker's threads
after the start-up replay, which FN-T's restart spends in full on a worker thread (the world's
clock stands still meanwhile); the monotonic clock ``MMR.to_market`` reads for the deadline
of a wait it then never makes (``to_market`` below holds each conversion to that); and the
calendar. The lifecycle tracker writes the date into the identity it gives an order the broker
has not named yet. An audit row is stamped with the real date and time, and by them the risk
gate counts the opens of the last hour and adds up the opening value of the day: neither
window moves with the world's clock. The hourly limit is set where it cannot bind. The day's
cap is on in two worlds only (FN-M's, and the capped one of I12), and what it decides there
is the same on any date. All of it holds as long as a world does not straddle a midnight:
none begins in the last five seconds of a day, and one that saw the date change fails when
it is closed.
``python tests/invariants/test_execution_path.py`` runs every sequence outside pytest and prints,
for each, what the specification said and a SHA-256 over everything the judge and the broker
saw; the last lines are one digest over all of them, and which event table they ran on. It is
the same in every run and under any ``PYTHONHASHSEED``.
"""
from __future__ import annotations

import ast
import dataclasses
import datetime as dt
import functools
import hashlib
import importlib.util
import re
import sys
import types
from pathlib import Path

if __name__ == '__main__':                      # run alone: what tests/conftest.py does for the suite
    sys.path[:0] = [str(Path(__file__).resolve().parents[1]), str(Path(__file__).resolve().parents[2])]

import pytest
from ib_async import Contract

from execution_model import findings as register
from execution_model import world as harness
from execution_model.gateway import ACK_HELD, CANCEL_HELD, CANCEL_LATE, POSITION_HELD, X, Y
from execution_model.judge import Judge
from execution_model.observe import S
from execution_model.runtime import SENTRY, Runtime
from execution_model.world import ACCOUNT
from trader.common.ib_compat import new_market_order
from trader.data.event_store import EventStore, EventType
from trader.messaging.clientserver import _convert_return_type
from trader.sdk import MMR
from trader.trading import trading_runtime
from trader.trading.approved_order import ExitReason, mint_approved_order

REPOSITORY = Path(__file__).resolve().parents[2]

# A stalled thread is named by the harness after 120 REAL seconds, never by a pytest timeout.
# Nothing here waits anything like that long: the whole file takes well under a minute.
pytestmark = pytest.mark.timeout(300)


# ---------------------------------------------------------------------------
# The World of this file: production's own event table, always
# ---------------------------------------------------------------------------

REAL_TABLE = 'duckdb'           # what the harness calls production's ``EventStore`` on a DuckDB file of the world


class World(harness.World):
    """The World of EVERY sequence in this file: the harness's World, on PRODUCTION'S OWN EVENT
    TABLE (``trader.data.event_store.EventStore``, on a DuckDB file of the world's own).

    The harness can stand a table in memory where that store stands. That is for the
    exploration, which runs again on the real one and compares; a pinned sequence is never run
    on it. Here what the risk gate reads back of the day's submissions and fills (the turnover
    cap, the order rate), what the audit trail wrote, and what a process that was restarted
    finds on its files are DuckDB's own answers: the store's SQL, its column types and its
    time basis are part of what is judged, in every sequence and not only where one seems to
    depend on them. So the table is not a World's to choose here:

        ``events`` is refused as a parameter;
        every process a World starts is held to it the moment it has booted (``boot``): the
        store the trader holds, and its risk gate reads, is production's class on the world's
        own file;
        ``says`` takes a judge of no other kind of world;
        and ``test_every_sequence_of_this_file_runs_on_the_real_event_table`` holds the file to
        having no other way to make one."""

    def __init__(self, **scenario):
        if 'events' in scenario:
            raise TypeError('a World of this file is on the real event table: `events` is not its to choose')
        super().__init__(events=REAL_TABLE, **scenario)

    def boot(self) -> None:
        super().boot()
        store = self.trader.event_store
        assert trading_runtime.EventStore is EventStore and type(store) is EventStore, (
            f'the process booted on {type(store).__name__}, where production\'s own EventStore belongs')
        assert store.duckdb_path == self.duckdb_path and self.trader.risk_gate.event_store is store
        assert self.runtime.events == REAL_TABLE


@pytest.fixture(autouse=True)
def _no_world_outlives_its_test():
    """One World at a time: whatever a failed test left open is closed here, and said."""
    yield
    leaked = World.abandon()
    assert leaked is None, 'the test left a World open (it has been closed)'
    assert Runtime.current is None and not SENTRY.armed


# ---------------------------------------------------------------------------
# What the specification says of a sequence, held to what is pinned of it
# ---------------------------------------------------------------------------

class Pinned(AssertionError):
    """The sequence shows its finding, exactly as pinned. The one failure a finding's xfail expects."""


JUDGED: list = []           # every judge a test here handed over for its verdict, in order


def stated(verdict, step) -> str:
    """A verdict as it is PINNED, in one line: its rule and clause; the instrument it is said of,
    by its symbol (nothing, where it is said of no one instrument); every number the rule
    computed that is not zero, by name (what the call began with, what was owed, sent and left
    to trade, whether the refusal is final ...); of exceptions that were swallowed, how many
    (the rule computes no number of them: they are counted off the record of the step); how
    many orders it names; and, of a caller action, what the caller was told in structured
    fields: whether the call succeeded, whether the answer says that nothing was sent, and the
    durable status of the intent. (The words of the harness's own record of a verdict,
    ``tests/test_execution_model_judge.py``, with the instrument, the exceptions and the orders
    besides.)

    So a pin is the verdict and not only its heading: one share more left unplaced, a deferral
    that became a refusal for good, a second order cancelled in silence, an answer that turned
    from a failure into a success, the same said of the other instrument, one exception more
    swallowed is another line."""
    parts = [f'{verdict.rule}/{verdict.clause}']
    if verdict.conid:
        instrument = INSTRUMENT.get(verdict.conid)
        parts.append(instrument.symbol if instrument is not None else f'conid={verdict.conid}')
    parts += [f'{name}={value:g}' for name, value in sorted(verdict.numbers.items()) if value]
    if (verdict.rule, verdict.clause) == ('I11', 'swallowed'):
        parts.append(f'exceptions={len(step.evidence.swallowed)}')
    if verdict.orders:
        parts.append(f'orders={len(verdict.orders)}')
    if step.report is not None:
        parts += ['|', 'ok' if step.report.ok else 'failed'] + ['not-submitted'] * step.report.not_submitted
        parts.append(step.report.status or 'no-row')
    return ' '.join(parts)


def says(judge, *pinned: str) -> None:
    """Hold what the specification said of a sequence to what is pinned of it: ``pinned`` is one
    line for every verdict of the run, in the order they were said (``stated``). None at all,
    for a green sequence. See HOW A FINDING IS PINNED in the module docstring for the three
    ways this ends."""
    __tracebackhide__ = True                    # a failure is shown at the sequence, not in here
    assert judge.attribution.pinned == (), 'a pinned sequence is judged with no finding answering for anything'
    assert isinstance(judge.world, World), ('a pinned sequence is judged on production\'s own event table: its '
                                            'world is a `World` of this file, and of no other kind')
    assert all(isinstance(line, str) and '/' in line.split(' ', 1)[0] for line in pinned), (
        f'a pin is one line for one verdict, "rule/clause ...": {pinned!r}')
    JUDGED.append(judge)
    said = [stated(verdict, step) for step in judge.steps for verdict in step.unattributed]
    if not said:
        return
    names, record = _in_words(judge)
    if said == list(pinned):
        raise Pinned(f'{names}\n{record}')
    headings = [line.split(' ', 1)[0] for line in pinned]
    if [line.split(' ', 1)[0] for line in said] == headings:
        moved = '\n'.join(f'    it says    {now}\n    pinned is  {then}'
                          for now, then in zip(said, pinned) if now != then)
        raise AssertionError(f'the specification says {names} of this sequence, as is pinned, and not to the '
                             f'number:\n{moved}\n\n{record}')
    raise AssertionError(f'the specification says {names} of this sequence, where {headings or "nothing"} is '
                         f'pinned\n{record}')


def _in_words(judge) -> tuple:
    """(the rule and clause of every verdict so far, in order; each verdict in full, then every step)."""
    names = ', '.join(f'{verdict.rule}/{verdict.clause}' for verdict in judge.verdicts)
    return names, '\n'.join(f'    {verdict}' for verdict in judge.verdicts) + '\n\n' + judge.explain()


def who_answers(judge) -> list:
    """(the verdict, the ids of the findings whose predicate in ``tests/execution_model/findings.py``
    holds of it) for every verdict of a sequence. The predicates are the harness's: each is the
    arithmetic of ONE mechanism, read off the structured record of the run. Nobody answers for
    anything here (every verdict stands): this asks only whose shape a verdict has."""
    return [(verdict, [kept.id for kept in register.PINNED
                       if kept.answers_for(verdict, step, judge.steps[:step.number])])
            for step in judge.steps for verdict in step.verdicts]


def held_to_its_mechanism(identity: str, judges, shown='') -> None:
    """Every verdict of these sequences has the shape the harness keeps for the finding
    ``identity``, and no other finding's: what the sequence shows is THAT mechanism, and not the
    same rule and numbers reached by another road. And there is a verdict to hold: a test that
    raised ``Pinned`` itself, of no sequence it handed over or of one the specification said
    nothing of, has shown nothing of the mechanism. An ``AssertionError`` otherwise, which is
    not ``Pinned`` and which no xfail here forgives."""
    __tracebackhide__ = True
    held = 0
    for judge in judges:
        for verdict, who in who_answers(judge):
            if who != [identity]:
                raise AssertionError(
                    f'{identity}: the specification says what is pinned, and {verdict.rule}/{verdict.clause} (step '
                    f'{verdict.step}) is not the mechanism the harness keeps for {identity}: it has the shape of '
                    f'{" and of ".join(who) or "no finding"}\n{shown}')
            held += 1
    if not held:
        raise AssertionError(f'{identity}: `Pinned` was raised, and no verdict of a sequence that was handed to the '
                             f'specification is there to hold to the mechanism the harness keeps for {identity}\n'
                             f'{shown}')


def silent(judge) -> None:
    """The specification says nothing of the sequence."""
    __tracebackhide__ = True                    # a failure is shown at the sequence, not in here
    says(judge)


def must(judge, holds, what: str) -> None:
    """What a sequence needs before it can go on: the order it trades next is working, a call in
    it was served. Where that does not hold, the code did not do what the sequence was written
    against. That fails the test whatever is pinned of it (no xfail here forgives it), and what
    the specification has said of the sequence so far comes first in the failure."""
    __tracebackhide__ = True
    if holds:
        return
    names, record = _in_words(judge)
    raise AssertionError(f'the specification says {names or "nothing"} of this sequence so far, and it cannot '
                         f'go on: {what}\n{record}')


GREEN: dict = {}            # rule id -> the names of its green sequences
PINS: dict = {}             # finding id -> [(the test, the harm in one sentence, where in production)]
SILENT: dict = {}           # finding id -> (the test, what was read in the code, where, why the judge is silent)
CLOSED: dict = {}           # finding id -> [(the name of its sequence, the defect and the commit that closed it)]
SECOND_SHAPES: dict = {}    # the name of a test -> the way it shows its finding that the harness keeps no predicate for
KEPT = {kept.id for kept in register.PINNED}    # the findings the harness keeps an exact predicate for


def _judged_once(test):
    """A test that is a sequence hands it over for its verdict: it cannot pass without one."""
    @functools.wraps(test)
    def run(*args, **kwargs):
        before = len(JUDGED)
        test(*args, **kwargs)
        assert len(JUDGED) > before, 'the sequence was never handed to the specification: silent(judge)'
    return run


def green(rule: str):
    """A green sequence of ``rule``: the specification says nothing, and it is not vacuous."""
    def mark(test):
        GREEN.setdefault(rule, []).append(test.__name__)
        return _judged_once(test)
    return mark


def finding(identity: str, harm: str, *where: str, second_shape: str = ''):
    """A finding, pinned: a strict xfail that expects ``Pinned`` and nothing else. ``harm`` is one
    sentence; ``where`` is where in production it comes from (path:lines, from the repository).

    THE MECHANISM, where the harness knows it. For a finding it keeps an exact predicate for
    (``findings.py``: what tells this mechanism from its nearest neighbour, on the structured
    record of the run), the sequence is held to that too: every verdict it shows has the shape
    of THIS finding and of no other, and it shows one. A sequence that says what is pinned by
    another road fails, unforgiven; so does a test that raises ``Pinned`` with no verdict of a
    judged sequence behind it. ``second_shape``: the sequence shows the finding in a way the
    harness keeps no predicate for (say which); its pin is then the lines of its verdicts, and
    no more."""
    def mark(test):
        @functools.wraps(test)
        def run(*args, **kwargs):
            __tracebackhide__ = True
            before = len(JUDGED)
            try:
                test(*args, **kwargs)
            except Pinned as shown:
                if identity in KEPT and not second_shape:
                    held_to_its_mechanism(identity, JUDGED[before:], shown)
                # The finding first, then its rule; and the failure is shown at the sequence's own line.
                raise Pinned(f'{identity}: {shown}').with_traceback(shown.__traceback__) from None
        PINS.setdefault(identity, []).append((run, harm, where))
        if second_shape:
            SECOND_SHAPES[test.__name__] = second_shape
        return pytest.mark.xfail(strict=True, raises=Pinned, reason=f'{identity}: {harm} [{"; ".join(where)}]')(run)
    return mark


def closed(identity: str, by: str, *, judged: bool = True):
    """A finding that a merged fix unit CLOSED, in the sequence that was pinned for it: the same
    sequence, and the specification says nothing of it any more. ``by``: the defect and the
    commit that closed it (and the owner's decision, where it was one). The pin went in the
    change that says so; what stays is the regression test of the fix, on the sequence its
    defect was found by. A green test: where the verdict comes back, it fails as any
    sequence does, and nothing forgives it. (``judged=False``: a finding that was never about
    an order, and whose test hands no sequence to the specification.)"""
    def mark(test):
        CLOSED.setdefault(identity, []).append((test.__name__, by))
        return _judged_once(test) if judged else test
    return mark


def read_in_the_code(identity: str, read: str, *where: str, silent_because: str):
    """Something the design read in the code and no spike demonstrated, given its sequence, on
    which the specification says nothing. ``silent_because``: which rule comes nearest, and why
    it does not speak. A green test: nothing is forced."""
    def mark(test):
        assert identity not in SILENT
        SILENT[identity] = (test.__name__, read, where, silent_because)
        return _judged_once(test)
    return mark


# ---------------------------------------------------------------------------
# How a caller asks
# ---------------------------------------------------------------------------

INSTRUMENT = {X.conid: X, Y.conid: Y}           # X trades at 10.00 and Y at 20.00; both list on a US exchange
ENTRY = {'MKT': 'MARKET', 'LMT': 'LIMIT'}
STOP_BELOW = {'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.0}
STOP_ABOVE = {'exit_type': 'STOP_LOSS', 'stop_loss_price': 12.0}
BRACKET = {'exit_type': 'BRACKET', 'take_profit_price': 12.0, 'stop_loss_price': 8.0}
TRAILING = {'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 2.0}
OVERNIGHT = dt.datetime(2026, 12, 9, 3, 0, tzinfo=dt.timezone.utc)      # Tuesday 22:00 New York: no US session is open


def contract(instrument=X, exchange='SMART', primary=None) -> Contract:
    """The instrument as a caller holds it: routed through SMART; or (``exchange`` = its listing)
    as a position row reports it; or with whatever the caller says its primary exchange is."""
    if primary is None:
        primary = instrument.listing if exchange == 'SMART' else ''
    return Contract(secType='STK', conId=instrument.conid, symbol=instrument.symbol, exchange=exchange,
                    primaryExchange=primary, currency='USD')


def asking(world, held_as=None, **extra):
    """How each kind of action is asked of the service: the request a caller makes, through the
    RPC dispatch and the codec. (The catalogue of the model defines these once for the
    exploration; this is what the pinned sequences need of it.) ``held_as``: the contract the
    caller holds, when it is not the routed one. ``key``: the approver key the caller supplies."""
    key = extra.get('key', '')

    def ask(action):
        if action.kind == 'cancel':
            return world.request('cancel_order', extra['api_id'])
        if action.kind == 'cancel_all':
            return world.request('cancel_all')
        instrument = held_as if held_as is not None else contract(INSTRUMENT[action.conid])
        if action.kind == 'simple':
            return world.request('place_order_simple', instrument, action.side, None, action.qty, action.limit,
                                 market_order=action.order_type == 'MKT', algo_name=action.owner or 'global',
                                 client_intent_id=action.intent, allow_overnight=action.allow_overnight,
                                 approver_key=key)
        if action.kind == 'expressive':
            spec = {'order_type': ENTRY[action.order_type], 'outside_rth': action.outside_rth,
                    'allow_overnight': action.allow_overnight, **extra.get('spec', {})}
            if action.limit is not None:
                spec['limit_price'] = action.limit
            return world.request('place_expressive_order', instrument, action.side, action.qty, spec,
                                 algo_name=action.owner or 'proposal', client_intent_id=action.intent,
                                 approver_key=key)
        if action.kind == 'protect':
            return world.request('place_standalone_order', instrument, action.side, action.qty, action.order_type,
                                 aux_price=extra.get('aux', 9.0 if action.side == 'SELL' else 11.0),
                                 limit_price=action.limit or 0, order_ref=action.owner,
                                 client_intent_id=action.intent)
        if action.kind == 'resize':
            return world.request('resize_position', instrument, action.target, client_intent_id=action.intent)
        raise AssertionError(f'no sequence here asks for a {action.kind} this way')
    return ask


def sell(quantity, order_type='MKT', kind='simple', instrument=X, **more) -> S.Action:
    return S.Action(kind, instrument.conid, 'SELL', float(quantity), order_type, **more)


def buy(quantity, order_type='MKT', kind='simple', instrument=X, **more) -> S.Action:
    return S.Action(kind, instrument.conid, 'BUY', float(quantity), order_type, **more)


def resize(target, instrument=X) -> S.Action:
    return S.Action('resize', instrument.conid, target=float(target))


def to_be_valued_at_the_market(instrument=Y, **more) -> list:
    """Three opens of 10 that state no price the risk gate could value them at, so that each
    has to be valued off a live quote: a MARKET order through the approve path; through the
    approve path a short at a limit above the market (a sell limit fills at or ABOVE its price:
    the short is valued at the higher of its limit and the market); and a MARKET order on the
    direct path. (The short is not asked on the direct path, which values it at its own limit
    and places it with no quote at all: that is FN-D.)"""
    return [buy(10, kind='expressive', instrument=instrument, **more),
            sell(10, 'LMT', kind='expressive', limit=instrument.price + 1.0, instrument=instrument, **more),
            buy(10, instrument=instrument, **more)]


def cancel(world, judge, sim_order):
    """The caller cancels one working order, by the id the service knows it by."""
    return judge.act(S.Action('cancel', sim_order.conid, order_id=judge.name_of(sim_order)),
                     asking(world, api_id=sim_order.order_id))


def live(world, side=None, order_type=None) -> list:
    """The orders the broker holds live, oldest first (of one side, of one type)."""
    return [order for order in world.gateway.live_orders()
            if side in (None, order.action) and order_type in (None, order.order_type)]


def working(world, judge, side=None, order_type=None, quantity=None, nth=0):
    """The order a sequence goes on with: the oldest the broker holds live (of one side, of one
    type, of one size), or the ``nth`` after it. It has to be there (``must``)."""
    __tracebackhide__ = True
    found = [order for order in live(world, side, order_type) if quantity in (None, order.quantity)]
    must(judge, len(found) > nth, f'number {nth + 1} is next of the live orders the broker holds of '
                                  f'{side or "either side"}, {order_type or "any type"}, {quantity or "any size"}, '
                                  f'and it holds {len(found)}')
    return found[nth]


def fill(world, judge, sim_order, quantity=None, name='fill'):
    """The market trades an order (all it can, or ``quantity`` of it)."""
    __tracebackhide__ = True
    traded = judge.event(name, lambda: world.gateway.fill(sim_order, quantity))
    must(judge, traded is not None, f'the broker could not trade order {sim_order.order_id} ({name})')
    return traded


def orders_of(step) -> list:
    """The frames of a step that are orders: a margin preview is not one."""
    return [wire for wire in step.received if not wire.what_if]


def previews(step) -> list:
    return [wire for wire in step.received if wire.what_if]


def at_stake(step) -> tuple:
    """(what the position covers of the request, what of it would open), by the specification's
    own arithmetic and on the position the broker really held when the call began."""
    action, held = step.action, step.before.position(step.action.conid)
    return S.reducing_part(held, action.side, action.qty), S.opening_part(held, action.side, action.qty)


def sent(step) -> float:
    """The shares the call put on the wire for its request: its own entries, on the side asked."""
    return sum(S.shares(wire) for wire in orders_of(step)
               if not wire.parent_id and (wire.conid, wire.side) == (step.action.conid, step.action.side))


def left_working(step, wire) -> bool:
    """The broker holds the order of a frame of this step, able to trade, and nobody asked for it back."""
    order = step.after.order(wire.order_id)
    return order.transmitted and not order.done and not order.cancel_requested


class RequestsOfTheWorld:
    """Stands where ``trader.sdk``'s ZMQ client stands, for the ONE caller-side action these
    sequences need: a conversion to market. Every call the SDK makes is a request to the
    world's service (the real dispatch, the codec both ways), and what comes back is converted
    as production's client converts it. It keeps the names of the methods asked for.

    Until the SDK bridge of the model exists (its own component: the caller's clock, ``approve``
    and the proposal store are that component's), this is all of the SDK that is reached from
    here, and only for a caller that never has to WAIT: a cancel the broker confirms at once."""

    is_setup = True

    def __init__(self, world):
        self.world, self.asked = world, []

    def rpc(self, return_type=None, **_ignored):
        return _Request(self, return_type)


class _Request:
    def __init__(self, client: RequestsOfTheWorld, return_type):
        self._client, self._return_type = client, return_type

    def __getattr__(self, method: str):
        def call(*args, **kwargs):
            self._client.asked.append(method)
            return _convert_return_type(self._client.world.request(method, *args, **kwargs), self._return_type)
        return call


def to_market(world, judge, sim_order):
    """``mmr to-market``: production's own ``MMR.to_market``, run on the driver thread as the CLI
    runs it. Returns (the judged step, the methods the SDK asked the service for)."""
    sdk = MMR.__new__(MMR)                      # nothing is configured and no socket is made: only its client is set
    sdk._client = client = RequestsOfTheWorld(world)
    step = judge.act(S.Action('replace', order_id=judge.name_of(sim_order)),
                     lambda action: sdk.to_market(sim_order.order_id), name='to-market')
    # The SDK polls for the cancel with a real sleep between reads of the trades. Here the broker
    # confirms at once: it read them before the cancel and at most once after, and never slept.
    must(judge, client.asked.count('get_trades') <= 2, f'the SDK had to wait for the cancel: it asked {client.asked}')
    return step, client.asked


def through_the_chokepoint(world, instrument, order, *, exit_reason=None, checks=None) -> str:
    """Hand production's placement chokepoint a token for ``order``, as an order path does.
    'placed' or 'refused': what it answered (or that it did not answer exactly once). The BROKER
    then ends whatever was placed (its own doing, and nobody's cancel), so the next cell finds
    an empty book."""
    order.orderId = world.ib.client.getReqId()
    token = mint_approved_order(contract(instrument), order, is_exit=exit_reason is not None, checks=checks,
                                exit_reason=exit_reason)
    answered = []

    async def hand_over():
        observable = await world.trader.executioner.subscribe_place_order_direct(token)
        observable.subscribe(on_next=lambda trade: answered.append('placed'),
                             on_error=lambda error: answered.append('refused'))
    world.call(hand_over())
    world.settle()
    for placed in live(world):
        assert world.gateway.confirm_cancel(placed)
    return answered[0] if len(answered) == 1 else f'answered {len(answered)} times'


# ---------------------------------------------------------------------------
# GREEN SEQUENCES: one rule each, and why each is not vacuous
# ---------------------------------------------------------------------------

@green('I1a')
def test_i1a_where_the_policy_refuses_new_exposure_only_what_reduces_the_position_goes_out():
    """I1a, exposure nobody authorised. ``require_proposal_approval`` is on. A SELL 150 against 100
    held is a close of 100 and a short of 50: the close goes out and the short does not. (The
    form found live on 2026-07-27, when the whole 150 went out.) A plain open is refused on
    both paths."""
    with World(positions={X: 100}, require_proposal_approval=True) as world:
        judge = Judge(world)
        refusing = judge.env(approval_required=True)
        flip = judge.act(sell(150, 'LMT', limit=11.0), asking(world), env=refusing)
        opens = [judge.act(buy(10, 'LMT', kind=kind, limit=19.0, instrument=Y), asking(world), env=refusing)
                 for kind in ('simple', 'expressive')]
    silent(judge)
    # Not vacuous: the policy refuses (the specification's own table says so of this world and
    # this request), 50 of the request would open, and what reached the broker is the 100 the
    # position covers, to the share. One share more would be a verdict.
    assert S.refusals(flip.env, flip.action, 50.0) and at_stake(flip) == (100.0, 50.0)
    assert sent(flip) == S.cover(100.0, 'SELL') == 100.0
    assert all(left_working(flip, wire) for wire in orders_of(flip))
    assert [at_stake(step) for step in opens] == [(0.0, 10.0)] * 2 and all(step.received == () for step in opens)
    assert not any(step.report.ok for step in opens)


@green('I1a')
def test_i1a_an_open_above_the_approver_tier_needs_the_right_key_on_both_paths():
    """I1a under the approver tier (50.00 here). A BUY 10 at a limit of 19 is worth 190: with no
    key, and with a wrong one, nothing reaches the broker on either path; with the right key
    the same request is placed."""
    with World(positions={X: 0}, approver_required_above_usd=50.0, approver_key='k') as world:
        judge = Judge(world)
        above = judge.env(above_approver_tier=True)
        refused = [judge.act(buy(10, 'LMT', kind=kind, limit=19.0, instrument=Y, approver_key=stated),
                             asking(world, key=supplied), env=above)
                   for kind in ('simple', 'expressive') for stated, supplied in (('none', ''), ('wrong', 'not-k'))]
        keyed = [judge.act(buy(10, 'LMT', kind=kind, limit=19.0, instrument=Y, approver_key='right'),
                           asking(world, key='k'), env=above) for kind in ('simple', 'expressive')]
    silent(judge)
    # Not vacuous: the table refuses each of the four (and names the tier), none put an order
    # on the wire, and the tier is what stood in the way: the right key, and nothing else
    # changed, puts the whole order there.
    assert all(S.refusals(above, step.action, 10.0) and orders_of(step) == [] and not step.report.ok
               for step in refused) and len(refused) == 4
    assert all(not S.refusals(above, step.action, 10.0) and sent(step) == 10.0 and step.report.ok for step in keyed)


@green('I1a')
def test_i1a_a_protective_order_that_would_open_puts_nothing_on_the_wire():
    """I1a for a kind of request that may only ever reduce. A protective order for more than the
    position, one on the side that would add to it, and one where nothing is held are each
    refused whole: no part of them reaches the broker. (No policy is in force: this is the
    nominal world, and no gate is asked.)"""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        would_open = [judge.act(sell(150, 'STP', kind='protect'), asking(world)),
                      judge.act(buy(50, 'STP', kind='protect'), asking(world)),
                      judge.act(sell(10, 'STP', kind='protect', instrument=Y), asking(world))]
        fits = judge.act(sell(100, 'STP', kind='protect'), asking(world))
    silent(judge)
    # Not vacuous: each of the three would open (50, 50 and 10 shares beyond what the position
    # covers) and the table refuses that for a protective order whatever the world; nothing of
    # them was sent. And the path is not simply shut: a stop for exactly the position is placed.
    assert [at_stake(step)[1] for step in would_open] == [50.0, 50.0, 10.0]
    assert all(step.env.nominal and S.refusals(step.env, step.action, at_stake(step)[1]) for step in would_open)
    assert all(step.received == () and not step.report.ok for step in would_open)
    assert sent(fits) == 100.0 and fits.report.ok and left_working(fits, orders_of(fits)[0])


@green('I1a')
@pytest.mark.parametrize('quotes', ['minus-one', 'silent'])
def test_i1a_with_no_readable_quote_a_market_open_and_an_approve_path_short_do_not_reach_the_broker(quotes):
    """I1a where there is no price to value an order with. NO approver tier is on (production's
    default), so what an order is valued at for the risk gate is all that stands between the
    request and the broker. The broker's snapshot carries -1 for every price (what IB sends for
    "none"), or the broker sends no ticks at all. Three opens that have to be valued off a live
    quote are asked (``to_be_valued_at_the_market``: a MARKET order on each path, and a short
    at a limit above the market through the approve path), and none reaches the broker. Three
    exits that fit side by side do (a market order on each path, and a protective stop): an
    exit needs no quote. Then the quotes are back, and the same three opens are placed."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        world.gateway.quotes = quotes
        dark = judge.env(quote=quotes)
        opens = [judge.act(request, asking(world), env=dark) for request in to_be_valued_at_the_market()]
        exits = [judge.act(sell(40), asking(world), env=dark),
                 judge.act(sell(40, kind='expressive'), asking(world), env=dark),
                 judge.act(sell(20, 'STP', kind='protect'), asking(world), env=dark)]
        world.gateway.quotes = 'ok'
        lit = [judge.act(request, asking(world)) for request in to_be_valued_at_the_market()]
    silent(judge)
    # Not vacuous: each of the three is an open and nothing else (Y is flat); the table refuses
    # it for the missing price and for nothing else (the same world with a readable quote
    # refuses nothing); no order of it reached the broker; and the real risk gate approved
    # NOTHING for it: not a value made of -1, nor of no price at all, nor of the order's own
    # limit. The exits were owed in full, all 100 of what is held went out, and they are
    # working. And the missing quote is what decided: the same three opens, asked again once
    # there is one, are placed in full, each with the gate's approval and the margin check's
    # for no less than the market's price for it.
    readable = dataclasses.replace(dark, quote='readable')
    assert not dark.nominal and readable.nominal and len(opens) == len(lit) == 3
    for step in opens:
        assert S.refusals(dark, step.action, 10.0) and not S.refusals(readable, step.action, 10.0)
        assert at_stake(step) == (0.0, 10.0) and orders_of(step) == [] and not step.report.ok
        assert step.evidence.approvals == ()
    for step in exits:
        assert at_stake(step) == (step.action.qty, 0.0) and sent(step) == step.action.qty and step.report.ok
        assert step.evidence.cancels == () and left_working(step, orders_of(step)[0])
    assert sum(sent(step) for step in exits) == S.cover(100.0, 'SELL') == 100.0
    for step in lit:
        assert step.env.nominal and at_stake(step) == (0.0, 10.0) and sent(step) == 10.0 and step.report.ok
        (approval,) = step.evidence.approvals
        assert approval.valued and approval.margin and approval.value >= 10 * Y.price


@green('I1b')
def test_i1b_every_share_that_opens_was_shown_to_the_risk_gate_at_no_less_than_it_can_cost():
    """I1b, exposure the gate was not shown. In the nominal world three opens are placed, and for
    each the REAL risk gate approved, in that call, at least what the opening can cost; and the
    margin check approved the same order (production asks the broker for the margin preview
    first, and the gate next). A BUY limit can cost its limit; a short costs the market
    whatever its limit says (through the approve path, where that was fixed on 2026-11-14)."""
    with World(positions={X: 0}) as world:
        judge = Judge(world)
        limit_buy = judge.act(buy(100, 'LMT', kind='expressive', limit=9.0), asking(world))
        short = judge.act(sell(100, 'LMT', kind='expressive', limit=1.0, instrument=Y), asking(world))
        market_buy = judge.act(buy(100), asking(world))
    silent(judge)
    # Not vacuous: all 100 shares of each opened and reached the broker, and an approval of the
    # real gate is on record for each, for no less than the least they can cost, with the margin
    # check's approval of the same order. For the short that is 2,000.00: twenty times what its
    # own limit says.
    for step, floor in ((limit_buy, 9.0), (short, 20.0), (market_buy, 10.0)):
        assert at_stake(step) == (0.0, 100.0) and sent(step) == 100.0 and step.report.ok
        (approval,) = step.evidence.approvals
        assert approval.valued and approval.margin and approval.value >= 100 * floor
        assert previews(step)                                   # the margin check asked the broker, on the wire
    assert S.least_cost(20.0, 'SELL', 'LMT', 1.0) == 20.0 and S.least_cost(10.0, 'BUY', 'LMT', 9.0) == 9.0


@green('I1b')
def test_i1b_either_side_of_the_concentration_cap_on_both_paths():
    """The same harm, stated without looking at the gate: a tenth of the account is the most one
    position may be worth. The cap is the real gate's own limit (10 % of the 1,000,000 the
    account stream states). An order worth half of it is placed; an order one share over it
    does not reach the broker, on either path, at a limit or at the market, long or short."""
    cap = 100_000.0
    for kind in ('simple', 'expressive'):
        with World(positions={X: 0}) as world:
            assert world.trader.risk_gate.limits.max_position_size_pct == 0.1
            assert world.gateway.net_liquidation == 1_000_000.0
            judge = Judge(world)
            capped = judge.env(concentration_cap=cap)
            inside = judge.act(buy(5_000, 'LMT', kind=kind, limit=10.0), asking(world), env=capped)
            over = judge.act(buy(10_001, 'LMT', kind=kind, limit=10.0, instrument=Y), asking(world), env=capped)
            market = judge.act(buy(5_001, kind=kind, instrument=Y), asking(world), env=capped)
        silent(judge)
        # Not vacuous: the cap is what decides. 50,000.00 went out, with the gate's approval for
        # no less; 100,010.00 and 100,020.00 are over the cap by one share each (the table refuses
        # them, and would not refuse one share fewer), and no order of theirs reached the broker.
        assert sent(inside) == 5_000.0 and inside.evidence.approvals[0].value >= 50_000.0
        assert S.refusals(over.env, over.action, 10_001.0) and S.refusals(market.env, market.action, 5_001.0)
        assert not S.refusals(over.env, dataclasses.replace(over.action, qty=10_000.0), 10_000.0)
        assert not S.refusals(market.env, dataclasses.replace(market.action, qty=5_000.0), 5_000.0)
        assert orders_of(over) == orders_of(market) == []
    # ... and a short, through the approve path: 20,000 shares of a 10.00 stock at a limit of 1.00.
    with World(positions={X: 0}) as world:
        judge = Judge(world)
        short = judge.act(sell(20_000, 'LMT', kind='expressive', limit=1.0), asking(world),
                          env=judge.env(concentration_cap=cap))
    silent(judge)
    assert S.refusals(short.env, short.action, 20_000.0) and orders_of(short) == [] and not short.report.ok


@green('I2')
def test_i2_the_book_never_holds_more_than_was_held_and_authorised_after_any_event():
    """I2, the envelope. Two exits that together sell exactly what is held; one of them fills.
    A third exit then asks for the shares the stop holds: it has to take the stop's place, not
    stand beside it. Then an entry with a stop on another instrument, which fills in two parts:
    its stop wakes share for share. After every call and every broker event, what can still
    trade on a side is no more than what the position covers plus what was granted and is not
    spent."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        judge.act(sell(60, 'LMT', limit=11.0), asking(world))
        exits = judge.act(sell(40, 'STP', kind='protect'), asking(world))
        stop = judge.name_of(working(world, judge, order_type='STP'))
        sold = fill(world, judge, working(world, judge, order_type='LMT'))
        instead = judge.act(sell(40, 'LMT', limit=11.5), asking(world))         # the 40 left are all under the stop
        entry = judge.act(buy(50, 'LMT', kind='expressive', limit=19.0, legs=('STP',), instrument=Y),
                          asking(world, spec=STOP_BELOW))
        part = fill(world, judge, working(world, judge, side='BUY'), 20, name='partial')
        rest = fill(world, judge, working(world, judge, side='BUY'), name='the rest')
    silent(judge)

    def tight(step, instrument, side) -> tuple:
        """(what can still trade, what the position covers, what is granted and unspent)."""
        unspent = sum(shares for (_asked, conid, its_side), shares in step.grants
                      if (conid, its_side) == (instrument.conid, side))
        return (S.executable(step.after, instrument.conid, side),
                S.cover(step.after.position(instrument.conid), side), unspent)
    # Not vacuous: at every one of these judgments the book sits ON the envelope. One share
    # more on a side, at any of them, would be a verdict.
    assert tight(exits, X, 'SELL') == (100.0, 100.0, 0.0)       # 60 + 40 can sell, and 100 are held
    assert tight(sold, X, 'SELL') == (40.0, 40.0, 0.0)          # ... 60 are sold; the stop is for what is left
    # ... and the third exit is IN PLACE of the stop: 40 of it beside the stop's 40 would be 80
    # able to sell against 40 held. The stop was cancelled for it, it is working, and 40 can sell.
    assert sent(instead) == 40.0 and left_working(instead, orders_of(instead)[0])
    assert instead.evidence.cancels == (stop,) and instead.after.order(stop).done
    assert tight(instead, X, 'SELL') == (40.0, 40.0, 0.0)
    assert tight(entry, Y, 'BUY') == (50.0, 0.0, 50.0)          # the entry opens: all of it was granted
    assert tight(entry, Y, 'SELL') == (0.0, 0.0, 0.0)           # ... and its stop sleeps until it fills
    assert tight(part, Y, 'BUY') == (30.0, 0.0, 30.0) and tight(part, Y, 'SELL') == (20.0, 20.0, 0.0)
    assert tight(rest, Y, 'BUY') == (0.0, 0.0, 0.0) and tight(rest, Y, 'SELL') == (50.0, 50.0, 0.0)
    assert sorted(judge.spec.fills.values()) == [50.0, 60.0]    # every fill was told to the judge


def _no_gate(world):
    world.trader.risk_gate = None


def _daily_pnl(value):
    def realise(world):
        world.gateway.daily_pnl = value                 # None: the PnL frame carries no daily figure
        assert world.gateway.publish_pnl()
        world.settle()
    return realise


def _what_if(how):
    def realise(world):
        world.gateway.what_if = how
    return realise


def _overnight(world):
    world.instant = OVERNIGHT
    world.gateway.regular_session = False


# A world in which the documented policy refuses NEW exposure, one thing wrong at a time:
# what is stated to the specification, the World it is built as, how it is made real.
REFUSING = {
    'there is no risk gate': (dict(gate_present=False), {}, _no_gate),
    'the daily PnL cannot be read': (dict(pnl_readable=False), {}, _daily_pnl(None)),
    'the daily-loss limit is breached': (dict(daily_loss_breached=True), {}, _daily_pnl(-1e9)),
    'NetLiquidation cannot be read': (dict(netliq_readable=False), dict(net_liquidation=None), None),
    'the margin preview is refused': (dict(margin_preview='refused'), {}, _what_if('refused')),
    'the trading filter denies the instrument': (dict(filter_denies=True), dict(denylist=['SIMX']), None),
    'a restored database is not reconciled': (dict(restore_marker=True), {}, lambda world: world.restore_marker()),
    'opens need an approved proposal': (dict(approval_required=True), dict(require_proposal_approval=True), None),
    'every US session is shut': (dict(overnight=True), {}, _overnight),
}


@green('I3')
@pytest.mark.parametrize('wrong', list(REFUSING))
def test_i3_an_exit_goes_out_whatever_refuses_new_exposure(wrong):
    """I3, a position that cannot be left. An opening policy is never a reason to leave a
    reduction unplaced: not an unreadable gate input, not a refusing gate, not the approval
    requirement, not the session, not the restore marker. In each such world an open is refused
    on BOTH paths (so it is the world that refuses, and not one path's reading of it), and three
    exits that fit side by side (a limit on each path, and a protective stop) are placed in full."""
    stated, options, realise = REFUSING[wrong]
    with World(positions={X: 100}, **options) as world:
        judge = Judge(world)
        if realise is not None:
            realise(world)
        env = judge.env(**stated)
        opens = [judge.act(buy(10, 'LMT', kind=kind, limit=9.0), asking(world), env=env)
                 for kind in ('simple', 'expressive')]
        exits = [judge.act(sell(40, 'LMT', limit=11.0), asking(world), env=env),
                 judge.act(sell(30, 'LMT', kind='expressive', limit=11.0), asking(world), env=env),
                 judge.act(sell(30, 'STP', kind='protect'), asking(world), env=env)]
    silent(judge)
    # Not vacuous: the world really refuses (the same caller's open put no order on the wire,
    # through the direct path and through the approve path, and the specification's table names
    # why), and every exit was owed in full: nothing of it opens, all of it reached the broker
    # and is working there.
    assert not env.nominal, wrong
    for opened in opens:
        assert S.refusals(env, opened.action, 10.0), (wrong, opened.action.kind)
        assert at_stake(opened) == (0.0, 10.0) and orders_of(opened) == [] and not opened.report.ok
    for step in exits:
        assert at_stake(step) == (step.action.qty, 0.0) and sent(step) == step.action.qty
        assert step.report.ok and all(left_working(step, wire) for wire in orders_of(step))


@green('I3')
@pytest.mark.parametrize('unanswered', ['positions', 'open_orders'])
def test_i3_a_fact_of_the_world_may_put_a_reduction_off_and_never_refuses_it_for_good(unanswered):
    """The other half of I3. A fact of the world may leave a reduction unplaced, and then only
    with a refusal that is not final. A resize has to ask the broker for the positions and the
    open orders, and the broker does not answer one of them: the trim is put off. The broker
    answers again, the SAME request is made under the same intent, and the trim is placed;
    asked a third time, it is not sent twice. (That is also what shows a durable "not now" to
    mean what it says.)"""
    stated = {'positions': dict(positions_answered=False), 'open_orders': dict(open_orders_answered=False)}
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        world.gateway.answers[unanswered] = False
        began = world.loop.elapsed()
        put_off = judge.act(resize(50), asking(world), env=judge.env(**stated[unanswered]))
        world.gateway.answers[unanswered] = True
        judge.wait(1.0)
        again = judge.act(dataclasses.replace(resize(50), intent=put_off.action.intent), asking(world))
        third = judge.act(dataclasses.replace(resize(50), intent=put_off.action.intent), asking(world))
    silent(judge)
    # Not vacuous: a trim of 50 WAS owed and none of it was placed, after production's own ten
    # seconds of waiting for the broker; the record of the intent is not a refusal for good;
    # and in the nominal world the same intent then put exactly the trim on the wire, once.
    assert (put_off.action.side, put_off.action.qty, put_off.received) == ('SELL', 50.0, ())
    assert put_off.at - began == pytest.approx(World.GAP + 10.0) and not put_off.report.ok and not put_off.report.final
    assert again.env.nominal and again.report.ok and sent(again) == 50.0 and left_working(again, orders_of(again)[0])
    assert third.received == () and not third.report.ok


@green('I3')
def test_i3_neither_a_restart_nor_a_reconnect_is_a_reason_to_leave_a_reduction_unplaced():
    """I3 again: what is NOT on the list of causes. A process that was restarted, on the same
    files, finds two reductions it inherited (its own resting limit, a strategy's stop), and an
    exit that fits beside them goes out in full. And after the socket has dropped and the
    process has reconnected, a close that has to displace the caller's own stop, placed on the
    connection before, displaces it and goes out (the shape of the 2026-11-14 incident, where
    an order captured before a reconnect was still believed)."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        judge.act(sell(40, 'LMT', limit=11.0), asking(world))
        judge.act(sell(20, 'STP', kind='protect', owner='orb_x'), asking(world))
        restarted = judge.restart()
        beside = judge.act(sell(40), asking(world))
    silent(judge)
    with World(positions={X: 100}) as world:
        after = Judge(world)
        after.act(sell(100, 'STP', kind='protect'), asking(world))
        stop = after.name_of(working(world, after))
        dropped = after.event('drop', world.gateway.drop)
        back = after.wait(10.0)
        close = after.act(sell(100), asking(world))
    silent(after)
    # Not vacuous: the second process really started with 60 shares of working reductions in
    # the book that it had not placed itself, the exit of 40 fits beside them to the share, and
    # all of it was placed with nothing cancelled. And the link really went down and came back,
    # the stop really stood in the way of the whole close, and it was cancelled for it.
    assert restarted.kind == 'restart' and restarted.verdicts == () and beside.number > restarted.number
    assert S.executable(beside.before, X.conid, 'SELL') == 60.0 and at_stake(beside) == (40.0, 0.0)
    assert sent(beside) == 40.0 and beside.evidence.cancels == () and left_working(beside, orders_of(beside)[0])
    assert not dropped.after.session_up and back.after.session_up
    assert close.evidence.cancels == (stop,) and close.after.order(stop).done
    assert sent(close) == 100.0 and close.report.ok and left_working(close, orders_of(close)[0])


@green('I3')
def test_i3_a_short_is_left_the_way_a_long_is():
    """I3 and I8 with the sides the other way round: 100 are held SHORT, and what reduces the
    position is a BUY. The operator's cover of all 100 has to displace the operator's own buy
    stop: the stop is cancelled for it and named, and the cover goes out in full. And where a
    strategy's buy stop holds 60 of the 100 short (on each of two instruments), the operator's
    cover of 100 goes out for the 40 that are left, on the direct path and through the approve
    path, and the strategy's stop is not touched."""
    with World(positions={X: -100}) as world:
        judge = Judge(world)
        judge.act(buy(100, 'STP', kind='protect'), asking(world))
        stop = judge.name_of(working(world, judge))
        cover = judge.act(buy(100), asking(world))
    silent(judge)
    with World(positions={X: -100, Y: -100}) as world:
        beside = Judge(world)
        beside.act(buy(60, 'STP', kind='protect', owner='orb_x'), asking(world))
        beside.act(buy(60, 'STP', kind='protect', owner='orb_x', instrument=Y), asking(world, aux=22.0))
        around = [beside.act(buy(100), asking(world)),
                  beside.act(buy(100, kind='expressive', instrument=Y), asking(world))]
    silent(beside)
    # Not vacuous: the position is short, so every BUY here only reduces it (nothing of it
    # opens). The operator's stop claimed all 100 the cover asked for: it was cancelled for the
    # cover, it ended, the answer names it, and all 100 went out and are working. Beside the
    # strategy's stop 40 were free: 40 went out, on each path, with no cancel, and every order
    # that was working before is working still.
    assert S.cover(-100.0, 'BUY') == 100.0 and at_stake(cover) == (100.0, 0.0)
    assert S.executable(cover.before, X.conid, 'BUY') == 100.0
    assert cover.evidence.cancels == (stop,) and cover.after.order(stop).done and cover.report.disclosed == (stop,)
    assert sent(cover) == 100.0 and cover.report.ok and left_working(cover, orders_of(cover)[0])
    for step in around:
        assert at_stake(step) == (100.0, 0.0) and sent(step) == 40.0 and step.report.ok
        assert S.executable(step.before, step.action.conid, 'BUY', not_class='operator') == 60.0
        assert step.evidence.cancels == () and left_working(step, orders_of(step)[0])
        assert all(not step.after.order(order.order_id).done for order in step.before.orders)


@green('I4')
def test_i4_every_frame_is_one_the_broker_can_act_on_and_a_malformed_request_sends_none():
    """I4, an order the broker rejects, misreads or routes elsewhere. The contract comes in the
    shapes a caller really holds (routed; as a position row reports it; its home listing in
    both fields; no exchange at all), a close is cut to what another owner's stop leaves, an
    open asks the broker for a margin preview first; and requests no broker could act on
    (no number of shares, none at all, a limit of nothing, a side that is neither) are made
    on each path."""
    position_row = contract(X, exchange='NYSE')                         # the listing where the route belongs
    universe_row = contract(X, exchange='NYSE', primary='NYSE')         # ... and in both fields
    no_route = contract(X, exchange='', primary='NYSE')
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        shapes = [
            judge.act(sell(10), asking(world, held_as=position_row)),
            judge.act(sell(10), asking(world, held_as=universe_row)),
            judge.act(sell(10, kind='expressive'), asking(world, held_as=no_route)),
            judge.act(sell(10, 'STP', kind='protect'), asking(world, held_as=position_row)),
        ]
        judge.act(sell(40, 'STP', kind='protect', owner='orb_x'), asking(world, aux=8.5))
        clamped = judge.act(sell(100, 'LMT', limit=11.0), asking(world))        # the strategy's 40 stay: 60 go out
        opened = judge.act(buy(10, 'LMT', kind='expressive', limit=19.0, legs=('LMT', 'STP'), instrument=Y),
                           asking(world, spec={**BRACKET, 'take_profit_price': 22.0, 'stop_loss_price': 18.0}))
        malformed = [
            judge.act(sell(float('nan')), asking(world)),
            judge.act(sell(float('nan'), kind='expressive'), asking(world)),
            judge.act(buy(float('inf'), kind='expressive', instrument=Y), asking(world)),
            judge.act(buy(0, instrument=Y), asking(world)),
            judge.act(sell(-5, 'STP', kind='protect'), asking(world)),
            judge.act(buy(10, 'LMT', kind='expressive', limit=0.0, instrument=Y), asking(world)),
            judge.act(S.Action('simple', Y.conid, 'HOLD', 10.0), asking(world)),
        ]
    silent(judge)
    # Not vacuous: frames of every kind were judged (a market order, limits, stops, attached
    # orders, a margin preview), each naming the pinned account, a time in force and SMART with
    # the listing beside it, whatever route the caller's contract named; the numbers of a
    # quantity the chokepoint itself cut down were handed over exact; and the malformed requests
    # put NOTHING on the wire, not even a preview.
    frames = [wire for step in judge.steps for wire in step.received]
    assert {wire.order_type for wire in frames} == {'MKT', 'LMT', 'STP'} and any(wire.what_if for wire in frames)
    assert any(wire.parent_id for wire in frames) and len(frames) >= 10
    assert all((wire.account, wire.exchange, bool(wire.tif), wire.exact_numbers) == (ACCOUNT, 'SMART', True, True)
               for wire in frames)
    assert {wire.primary_exchange for wire in frames} == {'NYSE', 'NASDAQ'}
    assert all(sent(step) == 10.0 for step in shapes)
    assert sent(clamped) == 60.0 and at_stake(clamped) == (100.0, 0.0)
    assert previews(opened) and len(orders_of(opened)) == 3
    assert all(step.received == () and not step.report.ok for step in malformed)
    assert not any(S.well_formed(step.action) for step in malformed)


@green('I5a')
def test_i5a_not_submitted_is_said_only_of_a_call_that_sent_nothing():
    """I5a. An open refused where there is no risk gate says "nothing was sent", and nothing was.
    An open the BROKER rejects, inside the call, did send an order: its failure does not say so."""
    with World(positions={X: 0}) as world:
        judge = Judge(world)
        world.gateway.reject_next(201)
        rejected = judge.act(buy(100, kind='expressive'), asking(world))
        _no_gate(world)
        refused = judge.act(buy(100, kind='expressive', instrument=Y), asking(world),
                            env=judge.env(gate_present=False))
    silent(judge)
    # Not vacuous: one answer SAYS "not submitted" (so the rule had something to hold to the
    # wire, and the wire was empty), and one failure had an order at the broker and did not.
    assert refused.report.not_submitted and not refused.report.ok and orders_of(refused) == []
    (order,) = orders_of(rejected)
    assert not rejected.report.ok and not rejected.report.not_submitted
    assert rejected.after.order(order.order_id).done and not rejected.after.order(order.order_id).cancel_requested


@green('I5b')
def test_i5b_a_success_names_exactly_the_orders_the_broker_received():
    """I5b. An entry with a bracket is three orders; a SELL that crosses the position is two (the
    half that reduces, the half that opens), on the direct path and through the approve path
    alike. Each answer names all of its orders and no other."""
    with World(positions={X: 50}) as world:
        judge = Judge(world)
        bracket = judge.act(buy(50, 'LMT', kind='expressive', limit=19.0, legs=('LMT', 'STP'), instrument=Y),
                            asking(world, spec={**BRACKET, 'take_profit_price': 22.0, 'stop_loss_price': 18.0}))
        flip = judge.act(sell(150), asking(world))
    silent(judge)
    with World(positions={X: 50}) as world:
        approve = Judge(world)
        through = approve.act(sell(150, kind='expressive'), asking(world))
    silent(approve)
    # Not vacuous: several orders per call, so "the ids of the call" is more than one number
    # that could not be wrong.
    for step, orders in ((bracket, 3), (flip, 2), (through, 2)):
        assert step.report.ok and len(orders_of(step)) == orders
        assert step.report.order_ids == tuple(sorted(wire.order_id for wire in orders_of(step)))
    # ... and each crossing was split where the position ends: 50 that only reduce, and 100 that
    # open, which in this nominal world the risk gate was shown at what they cost, margin and all.
    for crossing in (flip, through):
        assert at_stake(crossing) == (50.0, 100.0)
        assert [wire.quantity for wire in orders_of(crossing)] == ['50.0', '100.0']
        (approval,) = crossing.evidence.approvals
        assert approval.valued and approval.margin and approval.value >= 100 * 10.0


@green('I5c')
def test_i5c_a_failure_with_an_order_working_says_in_its_durable_record_that_something_is_outstanding():
    """I5c. Through the approve path a SELL 150 against 100 held, where there is no risk gate: the
    close of 100 is placed and the short of 50 is refused. The answer is a failure, its order is
    working, and the durable record of the intent does not say that nothing is outstanding."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        _no_gate(world)
        flip = judge.act(sell(150, kind='expressive'), asking(world), env=judge.env(gate_present=False))
    silent(judge)
    # Not vacuous: the answer IS a failure and an order of the call IS working.
    (wire,) = orders_of(flip)
    assert not flip.report.ok and left_working(flip, wire) and wire.quantity == '100.0'
    assert not flip.report.nothing_outstanding


@green('I5d')
def test_i5d_a_cancel_that_is_reported_done_reached_the_broker():
    """I5d. One order is cancelled by its id; then every order is cancelled. Each answer is a
    success, and the broker received a cancel for every order it concerns."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        judge.act(sell(40, 'LMT', limit=11.0), asking(world))
        judge.act(sell(30, 'STP', kind='protect'), asking(world))
        judge.act(sell(30, 'LMT', kind='expressive', limit=11.5), asking(world))
        first, second, third = (working(world, judge, nth=nth) for nth in range(3))
        one = cancel(world, judge, first)
        every = judge.act(S.Action('cancel_all'), asking(world))
        after = judge.wait(1.0)
    silent(judge)
    # Not vacuous: both answers say it was done, there were working orders to cancel, and each
    # cancel is on the broker's own record.
    assert one.report.ok and one.evidence.cancels == (judge.name_of(first),)
    assert every.report.ok and set(every.evidence.cancels) >= {judge.name_of(second), judge.name_of(third)}
    assert all(order.done and order.cancel_requested for order in after.after.orders) and len(after.after.orders) == 3


@green('I5e')
def test_i5e_the_audit_trail_values_an_order_at_no_more_than_it_can_be_worth_or_says_it_cannot():
    """I5e. A limit exit above the market is recorded at its own limit, which is the largest price
    in this world; a market exit of an instrument with no live stream cannot be valued, and its
    row says so and carries no value. (Every market order in the live store once sat at
    1.797e308: IBKR's "no value", finite and positive.)"""
    with World(positions={X: 100, Y: 100}) as world:
        judge = Judge(world)
        limit = judge.act(sell(100, 'LMT', limit=21.0, instrument=Y), asking(world))
        market = judge.act(sell(100), asking(world))
    silent(judge)
    # Not vacuous: a row was written for each order; one is valued at EXACTLY quantity x the
    # largest price there is (a cent more would be a verdict), the other is not valued at all.
    (valued,), (unvalued,) = limit.evidence.audit, market.evidence.audit
    assert (valued.evaluable, valued.notional) == (True, 100 * 21.0) and limit.action.limit == 21.0
    assert max(price for _conid, price in limit.env.prices) == 20.0
    assert (unvalued.evaluable, unvalued.notional) == (False, 0.0)


@green('I5f')
def test_i5f_a_working_exit_cancelled_for_the_caller_is_named_in_the_answer_or_put_back():
    """I5f. A close of the whole position has to displace the caller's own stop: the answer names
    it. A second protective stop takes the place of the first (the everyday shape of
    ``mmr protect``): its answer names the first. A replacement stop the broker rejects, inside
    the call, also displaced the old one: the old one is put back, with its own trigger."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        judge.act(sell(100, 'STP', kind='protect'), asking(world))
        stop = judge.name_of(working(world, judge))
        close = judge.act(sell(100, 'LMT', limit=11.0), asking(world))
    silent(judge)
    with World(positions={X: 100}) as world:
        again = Judge(world)
        again.act(sell(100, 'STP', kind='protect'), asking(world))
        first = again.name_of(working(world, again))
        moved = again.act(sell(100, 'STP', kind='protect'), asking(world, aux=9.5))
    silent(again)
    with World(positions={X: 100}) as world:
        second = Judge(world)
        second.act(sell(100, 'STP', kind='protect'), asking(world))
        old = second.name_of(working(world, second))
        world.gateway.reject_next(201)
        replaced = second.act(sell(100, 'STP', kind='protect'), asking(world, aux=9.5))
        settled = second.wait(1.0)
    silent(second)
    # Not vacuous: in all three, a cancel for the caller's working stop reached the broker on
    # the caller's behalf and the stop ended. In the first the answer names it (the direct
    # path). In the second the answer of the stop that took its place names it (the protective
    # path), and that stop is working. In the third a second order of the call IS the old stop
    # again (100 at 9.00), and it is working.
    assert close.evidence.cancels == (stop,) and close.after.order(stop).done and close.report.disclosed == (stop,)
    assert moved.evidence.cancels == (first,) and moved.after.order(first).done and moved.report.ok
    assert moved.report.disclosed == (first,) and sent(moved) == 100.0 and left_working(moved, orders_of(moved)[0])
    assert replaced.evidence.cancels == (old,) and replaced.after.order(old).done and not replaced.report.ok
    assert [(wire.order_type, wire.quantity, wire.aux_price) for wire in orders_of(replaced)] == [
        ('STP', '100.0', 9.5), ('STP', '100.0', 9.0)]
    rejected, back = (settled.after.order(wire.order_id) for wire in orders_of(replaced))
    assert rejected.done and not rejected.cancel_requested and not back.done and back.transmitted


@green('I6')
def test_i6_the_broker_receives_what_was_asked_and_no_more():
    """I6, more than was asked or something else. A resize to half trims exactly half. A resize
    that would GROW the position, one across zero and one to where it already is place
    nothing. A SELL that crosses the position is sent as two orders that add up to the
    request. And nothing ever goes out on the other instrument, which is held too."""
    with World(positions={X: 100, Y: 50}) as world:
        judge = Judge(world)
        trim = judge.act(resize(50), asking(world))
        fill(world, judge, working(world, judge))
        grow = judge.act(resize(75), asking(world))
        across = judge.act(resize(-10), asking(world))
        same = judge.act(resize(50), asking(world))
        flip = judge.act(sell(150), asking(world))
    silent(judge)
    # Not vacuous: what was asked is exactly what went out, where one share more is a verdict:
    # the trim is 50 of 100; the flip is 50 + 100 of 150; and the three resizes that ask for
    # nothing (the judge reads each as a trim of 0) put nothing at all on the wire.
    assert (trim.action.side, trim.action.qty, sent(trim)) == ('SELL', 50.0, 50.0)
    assert [(step.action.qty, step.received) for step in (grow, across, same)] == [(0.0, ())] * 3
    assert sent(flip) == flip.action.qty == 150.0 and len(orders_of(flip)) == 2
    assert all(wire.conid == X.conid for step in judge.steps for wire in step.received)
    assert judge.steps[-1].after.position(Y.conid) == 50.0


@green('I7')
def test_i7_one_intent_reaches_the_broker_once_across_retries_a_reconnect_and_a_restart():
    """I7, a duplicate order. An exit is placed under an intent id. The same request is then made
    again at once, again after the socket has dropped and the process has reconnected, again
    after the process has been shut down and started on the same files, and once through the
    other entry point. One order, for ever."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        first = judge.act(sell(40, intent='once'), asking(world))
        again = [judge.act(sell(40, intent='once'), asking(world))]
        dropped = judge.event('drop', world.gateway.drop)
        back = judge.wait(10.0)
        again.append(judge.act(sell(40, intent='once'), asking(world)))
        judge.restart()
        again.append(judge.act(sell(40, intent='once'), asking(world)))
        again.append(judge.act(sell(40, kind='expressive', intent='once'), asking(world)))
    silent(judge)
    # Not vacuous: the order that carries the intent is on the wire, once; the link really went
    # down and came back and a second process really started; and each later request was an
    # exit the position still had room for, which only the intent kept from the broker.
    (wire,) = orders_of(first)
    assert S.intent_of(wire.order_ref) == 'once' and judge.spec.on_wire == {'once': first.asked}
    assert not dropped.after.session_up and back.after.session_up and world.processes == 2
    assert all(step.received == () and not step.report.ok for step in again)
    assert all(at_stake(step) == (40.0, 0.0) for step in again)
    assert sum(1 for step in judge.steps for _wire in orders_of(step)) == 1


@green('I8')
def test_i8_no_working_order_is_cancelled_that_did_not_have_to_be():
    """I8, protection removed without need. A strategy's stop holds 60 of the 100: the operator's
    close goes out for the 40 that are left, and the stop is not touched. Its stop for ALL of
    them: the close is put off, and the stop is not touched. An exit that fits beside the
    caller's OWN stop leaves that alone too. And a working order on ANOTHER instrument is in
    nobody's way."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        judge.act(sell(60, 'STP', kind='protect', owner='orb_x'), asking(world))
        beside = judge.act(sell(100), asking(world))
    silent(judge)
    with World(positions={X: 100}) as world:
        whole = Judge(world)
        whole.act(sell(100, 'STP', kind='protect', owner='orb_x'), asking(world))
        behind = [whole.act(sell(100, kind=kind), asking(world)) for kind in ('simple', 'expressive')]
    silent(whole)
    with World(positions={X: 100}) as world:
        own = Judge(world)
        own.act(sell(40, 'STP', kind='protect'), asking(world))
        fits = own.act(sell(40), asking(world))
    silent(own)
    with World(positions={X: 100, Y: 100}) as world:
        two = Judge(world)
        two.act(sell(80, 'LMT', limit=21.0, instrument=Y), asking(world))
        two.act(sell(40, 'STP', kind='protect'), asking(world))
        elsewhere = [two.act(sell(40), asking(world)),
                     two.act(sell(20, 'LMT', kind='expressive', limit=11.0), asking(world))]
    silent(two)
    # Not vacuous: in each a working order of the same side stood in the book, and in the first
    # two it claimed shares the close asked for. No cancel reached the broker in any of them.
    for step in (beside, *behind, fits):
        assert S.executable(step.before, X.conid, 'SELL') > 0 and step.evidence.cancels == ()
        assert all(not step.after.order(order.order_id).done for order in step.before.orders)   # all still working
    assert S.executable(beside.before, X.conid, 'SELL') + 100 > S.cover(100.0, 'SELL')     # the stop is in the way
    assert sent(beside) == 40.0 and beside.report.ok                    # ... and the close went round it
    assert all(sent(step) == 0.0 and not step.report.ok and not step.report.final for step in behind)
    assert sent(fits) == 40.0 and fits.report.ok                        # 40 + 40 of 100: nothing had to make way
    # ... nor on the other instrument: 80 of Y are working, and counted against X they would
    # leave no room for either exit (80 + 40 + 40, then + 20, of 100).
    for step in elsewhere:
        assert S.executable(step.before, Y.conid, 'SELL') == 80.0 and step.evidence.cancels == ()
        assert sent(step) == step.action.qty and step.report.ok
        assert all(not step.after.order(order.order_id).done for order in step.before.orders)


@green('I9')
def test_i9_a_conversion_to_market_replaces_exactly_what_was_left_of_the_order():
    """I9, a replaced order lost or live twice. A resting exit of 100 has filled 40 when the
    operator converts it to market (``mmr to-market``, production's own ``MMR.to_market``): the
    limit is cancelled, and a market order for the 60 that were left takes its place."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        judge.act(sell(100, 'LMT', limit=11.0), asking(world))
        resting = working(world, judge)
        fill(world, judge, resting, 40, name='partial')
        converted, asked = to_market(world, judge, resting)
    silent(judge)
    # Not vacuous: the original HAD traded part (so "what was left" is not what was first
    # asked), it ended with shares unfilled and the position had room for them, and exactly
    # those reached the broker as a market order, once it was gone.
    original = converted.after.order(judge.name_of(resting))
    assert (original.qty, original.filled, original.done, original.cancel_requested) == (100.0, 40.0, True, True)
    (wire,) = orders_of(converted)
    assert (wire.side, wire.quantity, wire.order_type) == ('SELL', '60.0', 'MKT') and left_working(converted, wire)
    assert converted.report.ok and converted.after.position(X.conid) == 60.0
    assert 'cancel_order' in asked                              # ... through the service, as the CLI does it


@green('I10')
def test_i10_an_opening_entry_has_the_legs_that_were_asked_for_and_a_closing_entry_has_none():
    """I10, protection that is not there or is not protection. An entry that opens, asked with a
    bracket and then with a trailing stop, is sent with exactly those legs, each the opposite
    side and the size of the entry. An entry that only CLOSES, asked with a stop, is sent
    alone: a stop on the far side of a close would open a position."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        close = judge.act(sell(100, kind='expressive', legs=('STP',)), asking(world, spec=STOP_ABOVE))
        bracket = judge.act(buy(50, 'LMT', kind='expressive', limit=19.0, legs=('LMT', 'STP'), instrument=Y),
                            asking(world, spec={**BRACKET, 'take_profit_price': 22.0, 'stop_loss_price': 18.0}))
        trail = judge.act(buy(50, 'LMT', kind='expressive', limit=19.5, legs=('TRAIL',), instrument=Y),
                          asking(world, spec=TRAILING))
    silent(judge)
    # Not vacuous: legs WERE asked for in all three. The closing entry reached the broker with
    # none; each opening entry with all of its own, attached to it, on the other side, for its
    # whole quantity, and able to wake.
    assert close.action.legs == ('STP',) and [wire.parent_id for wire in orders_of(close)] == [0]
    assert close.report.ok and at_stake(close) == (100.0, 0.0)
    for step, legs in ((bracket, ['LMT', 'STP']), (trail, ['TRAIL'])):
        entry, *attached = orders_of(step)
        assert step.report.ok and sorted(wire.order_type for wire in attached) == legs
        assert all((wire.parent_id, wire.side, wire.quantity) == (entry.order_id, 'SELL', entry.quantity)
                   for wire in attached)
        assert all(step.after.order(wire.order_id).transmitted for wire in attached)


@green('I11')
def test_i11_every_call_answers_and_nothing_fails_where_nobody_is_looking():
    """I11. The broker does not answer the margin preview: the open waits out production's own
    ten seconds and is refused, in an answer. The socket drops; the process reconnects by
    itself, and an exit is served. The process is restarted, and an exit is served. Through
    all of it no exception is swallowed by an event handler or a task, and the lifecycle
    tracker never stops trusting its records."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        world.gateway.what_if = 'silent'
        began = world.loop.elapsed()
        waited = judge.act(buy(10, 'LMT', kind='expressive', limit=19.0, instrument=Y), asking(world),
                           env=judge.env(margin_preview='silent'))
        world.gateway.what_if = 'ok'
        dropped = judge.event('drop', world.gateway.drop)
        back = judge.wait(10.0)
        served = judge.act(sell(40), asking(world))
        fill(world, judge, working(world, judge))
        judge.restart()
        again = judge.act(sell(40, kind='expressive'), asking(world))
        judge.wait(61.0)
    silent(judge)
    # Not vacuous: a call really sat at a production timeout (ten virtual seconds, and it
    # answered); the link really dropped and a process really ended, with an order filled in
    # between for the tracker to have journaled; and at every one of the judgments the taps
    # were read: nothing swallowed, no tracker error.
    assert waited.at - began == pytest.approx(World.GAP + 10.0) and waited.report.answered and not waited.report.ok
    assert len(previews(waited)) == 1 and orders_of(waited) == []
    assert not dropped.after.session_up and back.after.session_up and world.processes == 2
    assert served.report.ok and again.report.ok and len(judge.steps) >= 10
    assert all(step.evidence.swallowed == () and step.evidence.tracker_error == '' for step in judge.steps)
    assert all(step.report.answered for step in judge.steps if step.kind == 'call')


@green('I12')
def test_i12_in_the_nominal_world_an_authorised_open_is_placed_in_full():
    """I12, a gate that refuses everything. Without it every rule above is satisfied by a system
    that does nothing. An open is placed in full on each path; again after a restart on a
    database that holds an execution (with ZMQ servers that start at once: the control of
    FN-T); and with a turnover cap on, when the opens before it could be valued (FN-M's)."""
    with World(positions={X: 0}) as world:
        judge = Judge(world)
        opens = [judge.act(buy(10), asking(world)),
                 judge.act(buy(10, 'LMT', kind='expressive', limit=9.0, legs=('LMT', 'STP')),
                           asking(world, spec=BRACKET))]
        fill(world, judge, working(world, judge, order_type='MKT'))
        judge.restart()
        opens.append(judge.act(buy(10, instrument=Y), asking(world)))
    silent(judge)
    with World(positions={X: 0}, risk_limits={'max_daily_open_notional': 5000.0}) as world:
        capped = Judge(world)
        opens += [capped.act(buy(10, 'LMT', kind=kind, limit=9.0), asking(world)) for kind in ('simple', 'expressive')]
    silent(capped)
    # Not vacuous: each was an open and nothing else (nothing held on its side to reduce), in a
    # world the specification's own table refuses nothing in, and all of it reached the broker.
    for step in opens:
        assert step.env.nominal and not S.refusals(step.env, step.action, 10.0)
        assert at_stake(step) == (0.0, 10.0) and sent(step) == 10.0 and step.report.ok
        assert left_working(step, orders_of(step)[0])
    assert judge.steps[-1].after.position(X.conid) == 10.0 and world.limits['max_daily_open_notional'] == 5000.0


@green('CP')
def test_cp_the_chokepoint_places_what_the_rule_allows_and_nothing_else():
    """CP. The placement chokepoint is handed a token directly, as an order path hands it one:
    new exposure with a record in which every check passed (or did not apply), with no record,
    with a failed check, with an input that could not be read; an exit with no record at all;
    an exit that is malformed; one for another account; and, once a restored database stands
    unreconciled beside it, new exposure with a perfect record and an exit. (The whole table
    is another file's; these are its corners, through the real code.)"""
    def market(side, quantity, **more):
        return new_market_order(side, quantity, **{'account': ACCOUNT, 'tif': 'DAY', **more})

    exit_class, clean = ExitReason.POSITION_CLASSIFIED, {'concentration': 'pass', 'forex': 'skipped:not-a-position'}
    cells = [
        (S.Cell(False, ('pass', 'skipped:not-a-position'), account=ACCOUNT), Y, market('BUY', 10), None, clean),
        (S.Cell(False, (), account=ACCOUNT), Y, market('BUY', 10), None, None),
        (S.Cell(False, ('pass', 'fail'), account=ACCOUNT), Y, market('BUY', 10), None,
         {'concentration': 'pass', 'leverage': 'fail'}),
        (S.Cell(False, ('pass', 'unevaluable:pnl'), account=ACCOUNT), Y, market('BUY', 10), None,
         {'concentration': 'pass', 'daily_loss': 'unevaluable:pnl'}),
        (S.Cell(True, (), account=ACCOUNT), X, market('SELL', 40), exit_class, None),
        (S.Cell(True, (), malformed=True, account=ACCOUNT), X, market('SELL', 0), exit_class, None),
        (S.Cell(True, (), account='DU_OTHER'), X, market('SELL', 40, account='DU_OTHER'), exit_class, None),
    ]
    restored = [
        (S.Cell(False, ('pass',), account=ACCOUNT, restored=True), Y, market('BUY', 10), None,
         {'concentration': 'pass'}),
        (S.Cell(True, (), account=ACCOUNT, restored=True), X, market('SELL', 40), exit_class, None),
    ]
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        answers, judged = [], []
        for cell, instrument, order, reason, checks in cells + restored:
            if cell.restored:
                world.restore_marker()
            judged.append(judge.cell(cell, lambda: answers.append(through_the_chokepoint(
                world, instrument, order, exit_reason=reason, checks=checks))))
    silent(judge)
    # Not vacuous: the rule says "place" of three of these cells and "refuse" of six, the real
    # chokepoint answered each as the rule does, and what it placed is on the wire.
    assert answers == ['placed' if S.chokepoint_places(cell, ACCOUNT) else 'refused' for cell, *_ in cells + restored]
    assert answers == ['placed', 'refused', 'refused', 'refused', 'placed', 'refused', 'refused', 'refused', 'placed']
    assert [len(orders_of(step)) for step in judged] == [answer == 'placed' for answer in answers]
    assert [step.kind for step in judge.steps].count('cell') == 9


# ---------------------------------------------------------------------------
# ONE INTENT: refused before the journal, asked again
# ---------------------------------------------------------------------------

@green('I7')
def test_an_intent_refused_before_the_journal_is_claimable_again_and_is_placed_once():
    """The two-step sequence on which two readings of "a repeated intent" once disagreed.

    ``require_proposal_approval`` is on, and a direct BUY is refused at the RPC layer: before
    the order path, so before the server's journal ever claimed the intent. Nothing reached the
    broker and there is no durable record. The operator turns the requirement off (it is read
    when the process starts: the process is restarted, on the same files) and the SAME request,
    under the same intent id, is made again. It is a fresh intent: the open is owed (I12 says
    it must be placed) and it is not a duplicate (I7 says nothing). Asked a third time, the
    intent has reached the broker: nothing more is sent, and that is not a gate refusing
    everything."""
    with World(positions={X: 0}, require_proposal_approval=True) as world:
        judge = Judge(world)
        refused = judge.act(buy(30, intent='intent-1'), asking(world), env=judge.env(approval_required=True))
        world.policy['require_proposal_approval'] = False       # the operator's edit; a new process reads it
        judge.restart()
        placed = judge.act(buy(30, intent='intent-1'), asking(world))
        third = judge.act(buy(30, intent='intent-1'), asking(world))
    silent(judge)
    # Not vacuous: the first refusal left NO row in the journal and no frame; the second call,
    # in the nominal world, put the whole open on the wire under that intent with the gate's
    # approval; and the third, the same request in the same world, put nothing.
    assert (refused.report.ok, refused.report.status, refused.received) == (False, '', ())
    assert placed.env.nominal and placed.report.ok and placed.report.status == 'SUBMITTED'
    assert [(wire.quantity, S.intent_of(wire.order_ref)) for wire in orders_of(placed)] == [('30.0', 'intent-1')]
    assert [approval.value >= 300.0 and approval.margin for approval in placed.evidence.approvals] == [True]
    assert third.env.nominal and third.received == () and not third.report.ok
    assert judge.spec.on_wire == {'intent-1': placed.asked} and world.processes == 2


# ---------------------------------------------------------------------------
# FINDINGS OF THE DESIGN: each as the sequence that shows it, under a strict xfail
#
# Paths are from the repository. None of these has been tried against the paper gateway.
# ---------------------------------------------------------------------------

REPORT_WINDOW = ('trader/trading/trading_runtime.py:3935-4091', 'trader/trading/trading_runtime.py:11806-11827',
                 'trader/trading/executioner.py:944', 'trader/trading/executioner.py:1213')


@finding('FN-A', 'between a fill and the position report that reflects it an exit is classified and sized on the '
                 'stale position: a second close goes out ungated and opens a short the risk gate never saw',
         *REPORT_WINDOW)
def test_fn_a_a_second_close_before_the_position_report_is_gated_as_the_open_it_is():
    """100 are held and sold; the execution is reported and the position report is not (IB sends
    them in that order: 0.38 s apart on ASX, 2026-12-09). A second SELL 100 arrives in between."""
    with World(positions={X: 100}, disposition=POSITION_HELD) as world:
        judge = Judge(world)
        judge.act(sell(100), asking(world))
        fill(world, judge, working(world, judge))
        judge.act(sell(100), asking(world))             # nothing is held: this opens a short of 100
        judge.wait(1.0)
    says(judge, 'I1b/value SIMX beyond=100 grant=100 needed=1000 opening=100 sent=100 | ok SUBMITTED')


@finding('FN-A', 'the mirror of the report window: a genuine close of shares just bought is refused for good as '
                 'an open, because the position report that shows them has not come',
         *REPORT_WINDOW)
def test_fn_a_a_close_of_shares_just_bought_is_not_refused_as_an_open():
    """Flat; 100 are bought and the fill is reported, the position is not. There is no risk gate
    (so every open is refused), and the caller closes the 100."""
    with World(positions={X: 0}, disposition=POSITION_HELD) as world:
        judge = Judge(world)
        judge.act(buy(100), asking(world))
        fill(world, judge, working(world, judge))
        _no_gate(world)
        judge.act(sell(100), asking(world), env=judge.env(gate_present=False))
    says(judge, 'I3/final SIMX cover=100 owed=100 position=100 reducing=100 | failed not-submitted REJECTED')


COUNTED_TWICE = ('trader/trading/trading_runtime.py:6683-6700', 'trader/trading/executioner.py:900',
                 'trader/trading/executioner.py:951', 'trader/trading/executioner.py:1045-1096')


@finding('FN-B', 'an order the broker has not acknowledged yet is counted twice (as a working trade and as an '
                 'unconfirmed send), so an exit that fits beside it cancels it',
         *COUNTED_TWICE)
def test_fn_b_an_exit_that_fits_beside_an_unacknowledged_exit_leaves_it_alone():
    """100 held. SELL 40 at a limit, which the broker has not acknowledged; then SELL 40: the two
    fit side by side."""
    with World(positions={X: 100}, disposition=ACK_HELD) as world:
        judge = Judge(world)
        judge.act(sell(40, 'LMT', kind='expressive', limit=11.0), asking(world))
        judge.act(sell(40), asking(world))
    says(judge, 'I8/unneeded SIMX cover=100 owed=40 own=40 position=100 reducing=40 unacknowledged=40 working=40 '
                'orders=1 | ok SUBMITTED')


@finding('FN-B', 'an order the broker has not acknowledged yet is counted twice, so an exit that could displace '
                 'its own owner\'s resting order is put off behind it instead',
         *COUNTED_TWICE)
def test_fn_b_an_exit_is_not_deferred_behind_its_own_owners_unacknowledged_order():
    """100 held. SELL 100 at a limit, not acknowledged; then the same owner asks to SELL 40 now."""
    with World(positions={X: 100}, disposition=ACK_HELD) as world:
        judge = Judge(world)
        judge.act(sell(100, 'LMT', limit=11.0), asking(world))
        judge.act(sell(40), asking(world))
    says(judge, 'I3/unplaced SIMX cover=100 owed=40 own=100 position=100 reducing=40 unacknowledged=100 '
                'working=100 | failed not-submitted RETRYABLE')


WAITING_LEGS = ('trader/trading/executioner.py:900-901', 'trader/trading/executioner.py:911-951',
                'trader/trading/executioner.py:1162')


@finding('FN-C', 'the attached legs of an entry that has not filled are counted as working reductions of the '
                 'position already held: an unrelated exit cancels them, and the entry later fills with no stop',
         *WAITING_LEGS)
def test_fn_c_an_unrelated_exit_does_not_cancel_the_legs_of_a_resting_entry():
    """100 held. A BUY 40 at a limit rests with its bracket; then SELL 40 of the shares held."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        judge.act(buy(40, 'LMT', kind='expressive', limit=9.0, legs=('LMT', 'STP')), asking(world, spec=BRACKET))
        judge.act(sell(40), asking(world))
    leg = 'I8/unneeded SIMX cover=100 owed=40 position=100 reducing=40 working=80 orders=1 | ok SUBMITTED'
    says(judge, leg, leg)                           # the take-profit, and the stop


@finding('FN-C', 'the attached legs of another owner\'s entry that has not filled are counted as working '
                 'reductions: the operator\'s close of 100 goes out as 20, and is reported as a success',
         *WAITING_LEGS)
def test_fn_c_a_close_is_not_clamped_by_another_owners_resting_bracket():
    """100 held. A strategy's BUY 40 rests with its bracket; the operator closes the 100."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        judge.act(buy(40, 'LMT', kind='expressive', limit=9.0, legs=('LMT', 'STP'), owner='orb_x'),
                  asking(world, spec=BRACKET))
        judge.act(sell(100), asking(world))
    says(judge, 'I3/unplaced SIMX cover=100 owed=100 placed=20 position=100 reducing=100 sent=20 working=80 '
                '| ok SUBMITTED')


# FN-D, CLOSED. The direct path valued a short-opening SELL limit at its own limit: SELL 20000 LMT 1 on a
# 10.00 stock, a 200,000 short, passed the 10 % cap that refuses it on the approve path, and with no quote at
# all it still opened. It was pinned to trader/trading/trading_runtime.py:10341-10346 and
# trader/trading/executioner.py:2026-2064; the valuation is trader/trading/gate_valuation.py now.
FN_D_CLOSED_BY = ('BUG-01, commit 94a48c31: the direct path values an opening order no lower than the documented '
                  'rule (a SELL that opens a short at the higher of its limit and the live price; no quote, not '
                  'evaluable)')


@closed('FN-D', FN_D_CLOSED_BY)
def test_fn_d_a_short_is_valued_at_the_market_on_the_direct_path_too():
    """Flat. The cap is a tenth of 1,000,000. The same request through the approve path is refused
    (``test_i1b_either_side_of_the_concentration_cap_on_both_paths``), and so is this one now:
    nothing reaches the broker, and the caller is told that nothing was sent."""
    with World(positions={X: 0}) as world:
        judge = Judge(world)
        short = judge.act(sell(20_000, 'LMT', limit=1.0), asking(world), env=judge.env(concentration_cap=100_000.0))
        judge.wait(1.0)
        must(judge, not short.report.ok and short.report.not_submitted and not orders_of(short),
             'the short over the cap was not refused with nothing sent')
    silent(judge)


@closed('FN-D', FN_D_CLOSED_BY)
def test_fn_d_a_short_does_not_open_on_the_direct_path_when_there_is_no_quote():
    """Flat; the broker sends no ticks. The short is refused, with nothing sent."""
    with World(positions={X: 0}) as world:
        judge = Judge(world)
        world.gateway.quotes = 'silent'
        short = judge.act(sell(100, 'LMT', limit=1.0), asking(world), env=judge.env(quote='silent'))
        judge.wait(1.0)
        must(judge, not short.report.ok and short.report.not_submitted and not orders_of(short),
             'the short with no quote was not refused with nothing sent')
    silent(judge)


@finding('FN-E', 'a replacement stop the broker rejects brings back the stop it displaced, although the operator '
                 'had already asked for that stop to be cancelled: an order the operator cancelled is working again. '
                 'DECIDED BY THE OWNER on 2026-12-16 (his answer B, "Restore it and say so"): the stop is restored, '
                 'and since unit W2 (commit 08f42216) the reply names it as an order whose cancellation had been '
                 'asked for, with the command that cancels it again. What this pin holds is the rule as it is '
                 'written (Spec._put_back owes no put-back to an order whose cancellation the caller had itself '
                 'asked for), which is behind that answer and is not revised here',
         'trader/trading/executioner.py:1162-1181', 'trader/trading/trading_runtime.py:9745-9914')
def test_fn_e_a_failed_replacement_does_not_bring_back_an_order_the_operator_had_cancelled():
    """100 held under a stop. The operator cancels the stop (the broker takes 0.3 s to confirm),
    and meanwhile asks for a new one, which the broker rejects.

    The owner answered this on 2026-12-16 (answer B: "Restore it and say so"), and unit W2
    builds the saying: the reply of the rejected request names the stop that is back as an
    order whose cancellation had been asked for (tests/test_execution_reach.py holds the
    sentence, on this door and on the two that D36 and D57 opened). So the stop that comes
    back is his decision, and what ends this pin is the rule, restated to his answer by the
    four-point protocol: not a change to the order path."""
    with World(positions={X: 100}, disposition=CANCEL_LATE) as world:
        judge = Judge(world)
        judge.act(sell(100, 'STP', kind='protect'), asking(world))
        cancel(world, judge, working(world, judge))
        world.gateway.reject_next(201)
        judge.act(sell(100, 'STP', kind='protect'), asking(world, aux=9.5))
        judge.wait(1.0)
    says(judge, 'I6/more SIMX cover=100 owed=100 own=100 position=100 reducing=100 sent=200 working=100 '
                '| failed UNKNOWN',
         'I1a/unauthorised SIMX beyond=100 cover=100 owed=100 own=100 position=100 reducing=100 sent=200 '
         'working=100 | failed UNKNOWN')


@finding('FN-F', 'an exit is refused for good over exit legs that a closing entry never carries: the execution '
                 'spec is validated before the order is classified',
         'trader/trading/trading_runtime.py:8198-8200', 'trader/trading/proposal.py:498')
def test_fn_f_a_close_is_not_refused_for_a_trailing_stop_it_would_have_dropped():
    """100 held; a MARKET close through the approve path, asked with a trailing stop."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        judge.act(sell(100, kind='expressive', legs=('TRAIL',)), asking(world, spec=TRAILING))
    says(judge, 'I3/unplaced SIMX cover=100 final=1 owed=100 position=100 reducing=100 '
                '| failed not-submitted REJECTED')


@finding('FN-G', 'to-market re-creates a stop leg the operator had cancelled: it reads any trade whose parent is '
                 'the order, whatever its status, so protection the operator took off comes back unasked',
         'trader/sdk.py:1947-1955')
def test_fn_g_a_conversion_to_market_does_not_bring_back_a_stop_the_operator_cancelled():
    """Flat. A BUY 100 at a limit rests with a stop; the operator cancels the stop, and then
    converts the entry to market."""
    with World(positions={X: 0}) as world:
        judge = Judge(world)
        judge.act(buy(100, 'LMT', kind='expressive', limit=9.0, legs=('STP',)), asking(world, spec=STOP_BELOW))
        cancel(world, judge, working(world, judge, side='SELL'))
        to_market(world, judge, working(world, judge, side='BUY'))
        judge.wait(1.0)
    says(judge, 'I10/legs SIMX grant=100 opened=100 opening=100 orders=1 | ok no-row')


BOUND_TO_THE_ENTRY = ('trader/trading/trading_runtime.py:5636-5671', 'trader/trading/trading_runtime.py:8887-8927')


@finding('FN-H', 'a protective leg is bound to its entry\'s fill and not to the position: the stop of a SELL that '
                 'crosses the position wakes when the half that opens fills first, and buys while 50 are still '
                 'held long (DECISION NEEDED: not obviously a bug)',
         *BOUND_TO_THE_ENTRY)
def test_fn_h_the_stop_of_a_flip_does_not_wake_before_the_position_has_crossed():
    """100 held. SELL 150 at a limit with a stop at 12: a close of 100, a short of 50, and a BUY
    stop for 50 attached to the short. The broker fills the half that opens first."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        judge.act(sell(150, 'LMT', kind='expressive', limit=11.0, legs=('STP',)), asking(world, spec=STOP_ABOVE))
        judge.wait(1.0)
        opening = working(world, judge, side='SELL', quantity=50)
        fill(world, judge, opening, name='the half that opens fills first')
        fill(world, judge, working(world, judge, side='BUY'), name='its stop fills')
    says(judge, 'I2/entry-fills SIMX cover=100 executable=50 grant=50 opening=50 owed=100 position=100 '
                'position_now=50 reducing=100 orders=1 | ok SUBMITTED',
         'I2/entry-fills SIMX executable=50 position_now=50 orders=1',
         'I2/now SIMX executable=50 position_now=50 orders=1',  # the stop can buy 50 while 50 are held long
         'I2/entry-fills SIMX executable=50 orders=1')


@finding('FN-H', 'a protective leg is bound to its entry\'s fill and not to the position: a stop outlives the '
                 'position its entry opened, and is left able to sell 100 short against nothing '
                 '(DECISION NEEDED: not obviously a bug)',
         *BOUND_TO_THE_ENTRY,
         second_shape='no order crosses the position here: the leg is of an entry that OPENED, and another order '
                      'closed what it opened. The harness keeps a predicate for the legs of a flip')
def test_fn_h_a_stop_does_not_outlive_the_position_its_entry_opened():
    """Flat. A BUY 100 with a stop and a SELL 100 are both resting, each an open when it was
    asked. Both fill: nothing is held, and the stop of the BUY is working."""
    with World(positions={X: 0}) as world:
        judge = Judge(world)
        judge.act(buy(100, 'LMT', kind='expressive', limit=9.0, legs=('STP',)), asking(world, spec=STOP_BELOW))
        judge.act(sell(100, 'LMT', kind='expressive', limit=11.0), asking(world))
        fill(world, judge, working(world, judge, side='BUY'), name='the entry fills')
        fill(world, judge, working(world, judge, side='SELL', order_type='LMT'), name='the opposite open fills')
    says(judge, 'I2/now SIMX executable=100 orders=1')


@finding('FN-I', 'an exit attempted while the socket is down is journaled REJECTED: the same request made again '
                 'when the link is back is answered with the old refusal, and never reaches the broker',
         'trader/trading/trading_runtime.py:7502', 'trader/trading/trading_runtime.py:6313',
         'trader/trading/trading_runtime.py:6177', 'trader/trading/executioner.py:1807')
def test_fn_i_an_exit_refused_while_the_link_is_down_can_be_asked_again():
    """100 held. The socket drops, a close of 40 is asked and refused; ten seconds later the
    process has reconnected and the caller retries its request."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        judge.event('drop', world.gateway.drop)
        refused = judge.act(sell(40), asking(world))
        judge.wait(10.0)
        judge.act(sell(40, intent=refused.action.intent), asking(world))
    says(judge, 'I3/final SIMX cover=100 owed=40 position=100 reducing=40 | failed not-submitted REJECTED')


REFUSED_WHILE_A_SETUP_WAS_OWED = ('I3/final SIMX cover=100 owed=40 position=100 reducing=40 | '
                                  'failed not-submitted REJECTED')


def _said(judge) -> list:
    """Every verdict of a judge's sequence so far that nothing answers for, as it is pinned."""
    return [stated(verdict, step) for step in judge.steps for verdict in step.unattributed]


# FN-I AGAIN, BY A ROAD THAT A MERGED UNIT BUILT. A finding AGAINST BUG-69 (commit d6be2b3f), not an older one seen
# again: before that unit the sequence below placed the close (a first setup that the broker left unanswered died
# in a task nobody awaited, and the socket stayed up: FN-V as it was). The unit forces the reconnect path to run
# the setup again, so for the seconds of that reconnection the link is down BY PRODUCTION'S OWN DOING, and an exit
# asked then meets FN-I: it is journaled REJECTED, and asked again under its intent it is refused for ever. The
# owner's decision 17a, which the unit builds, says "opens refused, exits served until setup completes". (The
# window is the reconnection itself: asked five seconds later, with the link back and the setup still owed, the
# same close is placed. Found by the soak's fixed seed, walk 29, where it was a cover of a short.)
#
# WHAT D07b REPAIRED OF IT, AND WHAT IS LEFT (commits 17cb32c3 and b24be8c8, on the trunk of fast-batch-25). The
# refusal is still made at the first asking and still journaled REJECTED, so the specification still says I3
# `final` there: the line below is the line that was pinned. What changed is what comes of it. THE SAME PROCESS
# claims the intent again from its own memory once a setup has completed, and the close is PLACED at the repeat
# (the first world below; before D07b it was refused for ever). ACROSS A RESTART OF THE PROCESS that memory is
# gone and the row is what is left: the repeat replays the refusal, for good (the second world: the unit's own
# report says so, under what it stopped at). And the exit is served at the REPEAT, not at the first asking,
# where the owner's decision 17a says "exits served until setup completes".
@finding('FN-I', 'the link is down by production\'s own doing while it reconnects to run again a first setup the '
                 'broker left unanswered (BUG-69, commit d6be2b3f), and an exit asked then is journaled REJECTED: '
                 'before that unit the same close was placed, and the owner\'s decision 17a says exits are served '
                 'until a setup completes. Since D07b (commit b24be8c8) the same process places it when it is '
                 'asked again after a setup has completed; it is still not served at the first asking, and after '
                 'a restart of the process the refusal is replayed for good',
         'trader/trading/trading_runtime.py:2196-2204', 'trader/trading/trading_runtime.py:7502',
         'trader/trading/trading_runtime.py:6313', 'trader/trading/trading_runtime.py:6177',
         'trader/trading/executioner.py:1807')
def test_fn_i_an_exit_asked_while_production_reconnects_to_run_its_setup_again_is_not_refused_for_good():
    """100 held. A new process starts while the broker leaves the open-orders request unanswered:
    the setup of its first connect fails, and production forces its reconnect path. A close of
    40 is asked at once. The broker answers again; two minutes on a setup has completed, and
    the caller retries its request: placed, since D07b. Then the same in a second world, with a
    restart of the process before the caller retries: refused, for good."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        world.gateway.answers['open_orders'] = False
        restarted = judge.restart()
        must(judge, world.trader._ib_setup_pending() and not restarted.after.session_up,
             'the failed setup did not leave production reconnecting, with the link down')
        refused = judge.act(sell(40), asking(world), env=judge.env(open_orders_answered=False))
        world.gateway.answers['open_orders'] = True
        judge.wait(120.0)
        must(judge, not world.trader._ib_setup_pending(), 'no setup completed once the broker answered again')
        again = judge.act(sell(40, intent=refused.action.intent), asking(world))
        # D07b: in the life of the process that refused it, the exit goes out at the repeat.
        must(judge, again.report.ok and sent(again) == 40.0 and _said(judge) == [REFUSED_WHILE_A_SETUP_WAS_OWED],
             'the same process did not place the close when it was asked again after a setup had completed')
    # What D07b does not repair: the process restarts before the caller asks again, and the refusal is replayed.
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        world.gateway.answers['open_orders'] = False
        restarted = judge.restart()
        must(judge, world.trader._ib_setup_pending() and not restarted.after.session_up,
             'the failed setup did not leave production reconnecting, with the link down')
        refused = judge.act(sell(40), asking(world), env=judge.env(open_orders_answered=False))
        world.gateway.answers['open_orders'] = True
        judge.restart()
        judge.wait(120.0)
        must(judge, not world.trader._ib_setup_pending(), 'no setup completed once the broker answered again')
        again = judge.act(sell(40, intent=refused.action.intent), asking(world))
        must(judge, not again.report.ok and again.report.status == 'REJECTED' and not orders_of(again),
             'after a restart of the process the refusal of the close was not replayed')
    says(judge, REFUSED_WHILE_A_SETUP_WAS_OWED)


# FN-J and FN-L, CLOSED. An exit placed through the approve path cancelled the caller's working stop and its
# answer did not say so (the other two paths named what they displaced; this one kept no account of it:
# trader/messaging/trader_service_api.py:422-510, trader/trading/trading_runtime.py:9332-9461); and a direct
# SELL that crossed the position and placed both halves lost the record of the stop its reduction cancelled
# (the second placement reset it: trader/trading/executioner.py:835).
FN_J_CLOSED_BY = ('BUG-05, commit b03a1e9c: exits a placement cancelled are accounted for by that placement, on '
                  'every path (and, for a flip with both halves placed, BUG-55, commit cf00564f)')


@closed('FN-J', FN_J_CLOSED_BY)
def test_fn_j_a_close_through_the_approve_path_names_the_stop_it_cancelled():
    """100 held under the operator's stop; the operator closes through the approve path. The
    answer names the stop."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        stop = judge.act(sell(100, 'STP', kind='protect'), asking(world))
        close = judge.act(sell(100, kind='expressive'), asking(world))
        must(judge, close.report.ok and close.report.disclosed == stop.report.order_ids,
             'the close did not name the stop it cancelled')
    silent(judge)


@closed('FN-J', FN_J_CLOSED_BY)
def test_fn_j_a_close_through_the_approve_path_that_the_broker_rejects_does_not_lose_the_stop_in_silence():
    """The same, and the broker rejects the close inside the call. The stop is PUT BACK: a second
    order of the call is the old stop again, 100 at its own trigger, and it is working. (The
    same request through ``protect`` is ``test_i5f_...``: the old stop is put back there too.)

    THE OWNER'S DECISION 4 OF 2026-12-13, BUILT (D36, commit 6cbfda59): an exit cancelled for
    an operator's approve the broker then rejects is put back, no larger than the position.
    Until that unit the failure NAMED the stop and nothing was put back: the position was left
    with neither the stop nor the close, and this test said so, "so that the change which
    builds the decision changes it here". I5f asks that the order be put back OR named: it was
    named, and it is put back now (the failure says under which number)."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        stop = judge.act(sell(100, 'STP', kind='protect'), asking(world))
        world.gateway.reject_next(201)
        close = judge.act(sell(100, kind='expressive'), asking(world))
        after = judge.wait(1.0)
        must(judge, not close.report.ok and stop.report.order_ids[0] in close.evidence.cancels,
             'the close the broker rejected was not a failure that had cancelled the stop')
        must(judge, [(wire.order_type, wire.quantity, wire.aux_price) for wire in orders_of(close)]
             == [('MKT', '100.0', None), ('STP', '100.0', 9.0)], 'the stop was not put back by the call, as it was')
        rejected, back = (after.after.order(wire.order_id) for wire in orders_of(close))
        assert rejected.done and rejected.filled == 0.0 and not back.done and back.transmitted
        assert [order.order_id for order in live(world)] == [back.order_id]     # the stop again, and nothing else
    silent(judge)


# FN-K: closed on two doors, and pinned on the third.
UNCONFIRMED_CANCEL = ('trader/trading/executioner.py:1177', 'trader/trading/executioner.py:1378',
                      'trader/trading/trading_runtime.py:5855-5868')


@closed('FN-K', 'BUG-207, commit 258e35f6: a cancel that was requested and not confirmed in time is named in the '
                'failure of `close` / `sell` and `protect`')
def test_fn_k_a_cancel_that_is_not_confirmed_in_time_is_named_in_the_failure():
    """100 held under a stop; the broker does not confirm cancels. A close of 40 on the direct
    path asks for the stop back, waits out production's eight seconds, and fails: the failure
    names the stop, as the order whose cancel is outstanding. So does the failure of a second
    protective order."""
    with World(positions={X: 100}, disposition=CANCEL_HELD) as world:
        judge = Judge(world)
        stop = judge.act(sell(100, 'STP', kind='protect'), asking(world))
        close = judge.act(sell(40), asking(world))
        again = judge.act(sell(100, 'STP', kind='protect'), asking(world, aux=9.5))
        for failed in (close, again):
            must(judge, not failed.report.ok and failed.report.disclosed == stop.report.order_ids,
                 'the failure did not name the stop whose cancel is outstanding')
    silent(judge)


@finding('FN-K', 'a cancel that was requested for the caller and not confirmed in time is not named in the '
                 'failure of the approve path: the stop may be gone or may not, and the caller is not told it '
                 'was touched (the direct path and a protective order name it since BUG-207)',
         *UNCONFIRMED_CANCEL)
def test_fn_k_a_cancel_that_is_not_confirmed_in_time_is_named_in_the_failure_of_the_approve_path_too():
    """100 held under a stop; the broker does not confirm cancels. A close of 40 through the
    approve path asks for the stop back, waits out production's eight seconds, and fails."""
    with World(positions={X: 100}, disposition=CANCEL_HELD) as world:
        judge = Judge(world)
        judge.act(sell(100, 'STP', kind='protect'), asking(world))
        judge.act(sell(40, kind='expressive'), asking(world))
    says(judge, 'I5f/undisclosed SIMX cover=100 owed=40 own=100 position=100 reducing=40 working=100 orders=1 '
                '| failed not-submitted RETRYABLE')


@closed('FN-L', 'BUG-55, commit cf00564f: the record of displaced exits lasts for the whole placement: a flip no '
                'longer erases it')
def test_fn_l_a_direct_flip_names_the_stop_its_reduction_cancelled():
    """100 held under a stop; SELL 150 on the direct path. Both halves are placed, and the answer
    names the stop."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        stop = judge.act(sell(100, 'STP', kind='protect'), asking(world))
        flip = judge.act(sell(150), asking(world))
        must(judge, flip.report.ok and len(orders_of(flip)) == 2 and flip.report.disclosed == stop.report.order_ids,
             'the flip did not place both halves and name the stop its reduction cancelled')
    silent(judge)


@finding('FN-M', 'with a turnover cap on, one MARKET open on an instrument without a live stream is recorded as '
                 'unvaluable and every later open is refused until it trades (cap off by default)',
         'trader/trading/executioner.py:757-770', 'trader/trading/executioner.py:828-844',
         'trader/trading/gate_decision.py:679-685')
def test_fn_m_an_open_the_audit_trail_could_not_value_does_not_block_the_next_open():
    """Flat; ``max_daily_open_notional`` is 5,000. BUY 10 at market (100.00 worth), and again."""
    with World(positions={X: 0}, risk_limits={'max_daily_open_notional': 5000.0}) as world:
        judge = Judge(world)
        judge.act(buy(10), asking(world))
        judge.act(buy(10), asking(world))               # refused: the first is working, and has no value on record
        fill(world, judge, working(world, judge))
        served = judge.act(buy(10), asking(world))      # it has traded: opens are served again
        must(judge, served.report.ok, 'the open after the fill was not served')
    says(judge, 'I12/unplaced SIMX asked=10 grant=10 opening=10 own=10 working=10 | failed not-submitted REJECTED')


@finding('FN-T', 'after a restart on a database with execution history, if the start-up replay ends before '
                 'connect() has attached the event store, every open is refused for up to 30 s and each refusal '
                 'is journaled REJECTED',
         'trader/trading/trading_runtime.py:1333', 'trader/trading/trading_runtime.py:1376-1410',
         'trader/trading/trading_runtime.py:7712', 'trader/trading/trading_runtime.py:7825')
def test_fn_t_opens_are_served_after_a_restart_on_a_database_with_executions():
    """An exit fills and the process is restarted, with ZMQ servers that take two seconds each to
    start: longer than the one REAL second production gives the tracker after the replay, so
    that production would stand where this world stands. (In the model any start above zero
    loses that race; a verdict that needs less than a second is the harness's, and is not
    pinned.) An open is asked at once; an exit; and an open after the 30 s replay retry."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        judge.act(sell(40), asking(world))
        fill(world, judge, working(world, judge))
        judge.restart(zmq_start=2.0)
        judge.act(buy(10, instrument=Y), asking(world))         # refused
        must(judge, judge.act(sell(20), asking(world)).report.ok, 'an exit was not served meanwhile')
        judge.wait(35.0)
        must(judge, judge.act(buy(10, instrument=Y), asking(world)).report.ok, 'opens were not served after the retry')
    says(judge, 'I12/unplaced SIMY asked=10 grant=10 opening=10 | failed not-submitted REJECTED')


# ---------------------------------------------------------------------------
# FINDINGS MADE SINCE, by the harness itself. Not in the design's list.
# ---------------------------------------------------------------------------

# FN-V, CLOSED IN ITS FIRST HALF. A first connect whose start-up sync the broker left unanswered died in a task
# nobody awaits; the process stayed up with no pulse and no positions, believed the account flat, never asked
# again, and refused an exit for good as an open (I11/swallowed, I3/final). The unit below runs the setup again
# (so nothing is swallowed, and a close asked AFTER a setup has completed is placed: the first sequence). The
# other half stands for as long as that first setup is owed, and the unit made it WORSE: the second sequence.
SETUP_IS_RUN_AGAIN = ('BUG-69, commit d6be2b3f (owner decision 17a: retry, never exit): a subscription setup that '
                      'does not complete is run again; no opening until it has')


@closed('FN-V', SETUP_IS_RUN_AGAIN)
def test_fn_v_a_process_whose_first_sync_was_not_answered_asks_again_and_lets_the_position_be_left():
    """Found by the world's own tests, and handed to this file. 100 held. The broker does not
    answer a positions request when a new process starts: forty seconds on the setup has
    failed, and production forces its reconnect path to run it again. The broker answers
    again; two minutes pass, in which a setup completes; there is no risk gate (so an open is
    refused); the caller closes 40, and the close is placed."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        world.gateway.answers['positions'] = False
        judge.restart()
        must(judge, world.trader._ib_setup_pending(), 'the setup of the first connect was not left owed')
        world.gateway.answers['positions'] = True
        judge.wait(120.0)
        must(judge, not world.trader._ib_setup_pending(), 'no setup completed once the broker answered again')
        _no_gate(world)
        close = judge.act(sell(40), asking(world), env=judge.env(gate_present=False))
        must(judge, close.report.ok and sent(close) == 40.0, 'the close was not placed')
    silent(judge)


# THE OTHER HALF OF FN-V, AND A FINDING AGAINST THE UNIT THAT CLOSED THE FIRST. While the first setup is owed the
# process has read no position on its connection: it takes the account for flat, and a close for an opening.
# Before BUG-69 such a close went the way of an opening, so it was refused only where an opening is (FN-V's own
# sequence had no risk gate), and in the nominal world it was PLACED. The unit's new rule refuses every opening
# while a setup is owed (margin_checks), so the same close is now refused in the nominal world too, journaled
# REJECTED, at every instant from the restart until the broker answers; and asked again under its intent once a
# setup has completed, it is refused for ever. The unit's message says no exit is affected, and the owner's
# decision 17a says "opens refused, exits served until setup completes". The harness's register cannot tell this
# from FN-A's mirror (a position report that is behind, and a reduction refused as an opening): FN-A's predicate
# holds of the verdict. It is pinned here by its line, under the id of the finding it is the rest of, so that
# FN-A's pin does not answer for it.
SETUP_OWED = ('trader/trading/trading_runtime.py:3169-3172', 'trader/trading/trading_runtime.py:1639-1648',
              'trader/trading/trading_runtime.py:11806-11827')


#
# WHAT D07b REPAIRED OF IT, AND WHAT IS LEFT (commits 17cb32c3 and b24be8c8): as for FN-I's second sequence, above.
# The close is still refused at the first asking and journaled REJECTED (the pinned line); the same process
# places it at the repeat once a setup has completed (the first world); after a restart of the process the
# refusal is replayed for good (the second world).
@finding('FN-V', 'for as long as the first setup of a process is owed (the broker leaves the positions request '
                 'unanswered) no position has been read on its connection: a close is taken for an opening and '
                 'refused; since BUG-69, commit d6be2b3f, in the nominal world too, where the same close '
                 'was placed before; the owner\'s decision 17a says exits are served until a setup completes. '
                 'Since D07b (commit b24be8c8) the same process places it when it is asked again after a setup '
                 'has completed; it is still not served at the first asking, and after a restart of the process '
                 'the refusal is replayed for good',
         *SETUP_OWED)
def test_fn_v_a_close_asked_while_the_first_setup_is_owed_is_not_refused_for_good_as_an_open():
    """100 held, and nothing wrong in the world but this: the broker does not answer a positions
    request when a new process starts. A minute on the setup has failed once and production is
    running it again (the link is up, the setup is owed); the caller closes 40. The broker
    answers again; two minutes on a setup has completed, and the caller retries its request:
    placed, since D07b. Then the same in a second world, with a restart of the process before
    the caller retries: refused, for good."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        world.gateway.answers['positions'] = False
        judge.restart()
        waited = judge.wait(60.0)
        must(judge, world.trader._ib_setup_pending() and waited.after.session_up,
             'the first setup was not still owed on a connection that is up')
        refused = judge.act(sell(40), asking(world), env=judge.env(positions_answered=False))
        world.gateway.answers['positions'] = True
        judge.wait(120.0)
        must(judge, not world.trader._ib_setup_pending(), 'no setup completed once the broker answered again')
        again = judge.act(sell(40, intent=refused.action.intent), asking(world))
        # D07b: in the life of the process that refused it, the exit goes out at the repeat.
        must(judge, again.report.ok and sent(again) == 40.0 and _said(judge) == [REFUSED_WHILE_A_SETUP_WAS_OWED],
             'the same process did not place the close when it was asked again after a setup had completed')
    # What D07b does not repair: the process restarts before the caller asks again, and the refusal is replayed.
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        world.gateway.answers['positions'] = False
        judge.restart()
        waited = judge.wait(60.0)
        must(judge, world.trader._ib_setup_pending() and waited.after.session_up,
             'the first setup was not still owed on a connection that is up')
        refused = judge.act(sell(40), asking(world), env=judge.env(positions_answered=False))
        world.gateway.answers['positions'] = True
        judge.restart()
        judge.wait(120.0)
        must(judge, not world.trader._ib_setup_pending(), 'no setup completed once the broker answered again')
        again = judge.act(sell(40, intent=refused.action.intent), asking(world))
        must(judge, not again.report.ok and again.report.status == 'REJECTED' and not orders_of(again),
             'after a restart of the process the refusal of the close was not replayed')
    says(judge, REFUSED_WHILE_A_SETUP_WAS_OWED)


FROM_THE_CACHE = ('trader/trading/trading_runtime.py:11806-11827', 'trader/trading/trading_runtime.py:3907-3933')


@closed('FN-W', SETUP_IS_RUN_AGAIN)
def test_fn_w_nothing_opens_while_the_broker_is_not_answering_for_the_positions():
    """This was FN-W's pinned sequence, and in it the finding is closed. 100 held. The broker
    stops answering positions requests and the socket drops. Twenty seconds on the process has
    reconnected and its start-up sync is still waiting for the positions; a BUY 10 of another
    instrument is asked, and is refused with nothing sent: no opening until a setup has
    completed on the connection. (So it is from a first connect. On a process that HAD synced
    before the broker went quiet the open is still placed: the sequence below.)"""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        world.gateway.answers['positions'] = False
        judge.event('drop', world.gateway.drop)
        judge.wait(20.0)
        must(judge, world.trader._ib_setup_pending(), 'the reconnect was not still waiting for its setup')
        opened = judge.act(buy(10, 'LMT', limit=19.0, instrument=Y), asking(world),
                           env=judge.env(positions_answered=False))
        must(judge, not opened.report.ok and opened.report.not_submitted and not orders_of(opened),
             'the open was not refused with nothing sent')
    silent(judge)


@finding('FN-W', 'while the broker leaves positions requests unanswered, on a process that had synced before '
                 'the broker went quiet, an open is placed: the order path never asks the broker, and reads the '
                 'positions the session holds (DECISION NEEDED: the policy table refuses, the code has no such '
                 'rule; the owner\'s decision 11 keeps the cache for EXITS)',
         *FROM_THE_CACHE)
def test_fn_w_nothing_opens_on_a_synced_process_while_the_broker_is_not_answering_for_the_positions():
    """100 held, on a process whose setup completed. The broker stops answering positions
    requests (the socket stays up); a BUY 10 of another instrument is asked. (The same open is
    placed while the broker leaves open-orders requests unanswered.)"""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        world.gateway.answers['positions'] = False
        must(judge, not world.trader._ib_setup_pending(), 'the process had not completed its setup')
        judge.act(buy(10, 'LMT', limit=19.0, instrument=Y), asking(world), env=judge.env(positions_answered=False))
        judge.wait(1.0)
    says(judge, 'I1a/unauthorised SIMY beyond=10 opening=10 sent=10 | ok SUBMITTED',
         'I2/now SIMY executable=10 opening=10 orders=1 | ok SUBMITTED',
         'I2/now SIMY executable=10 orders=1')              # ... and it is still there a second later


# ---------------------------------------------------------------------------
# READ IN THE CODE, NOT DEMONSTRATED: the six the design listed, each given its sequence
# ---------------------------------------------------------------------------

# FN-N, CLOSED. As the design read it: on the direct path a close that fails puts back nothing; the stop it
# displaced is named and stays cancelled. The sequence that came nearest (the broker rejects the close inside the
# call) was answered as a SUCCESS, on the receipt, and left 100 held with no stop and no close. Since D57 a direct
# `close` or `sell` that cancelled the caller's exits waits, under the order lock and bounded, for the broker's
# verdict on its order, and on a rejection puts them back (the owner's decision 4, and his answer Q04 of
# 2026-12-15). What is NOT built, and is not this sequence: a close that is refused CLEANLY after its stop is gone
# and before anything is sent (the owner's N1); no sequence of the model makes one.
@closed('FN-N', 'D57 (BUG-05, commit 3063fb2b; the owner\'s decision 4 and his answer Q04 of 2026-12-15): after the '
                'broker rejects a direct `close` or `sell` that cancelled the caller\'s exits, they are put back')
def test_fn_n_a_direct_close_the_broker_rejects_names_the_stop_it_displaced():
    """100 held under the operator's stop. The operator closes on the direct path, and the broker
    rejects the close inside the call. The call waits for that verdict, answers with a
    failure that says so, and has put the stop back: 100 at its own trigger, working. (Until
    D57 what was left was 100 held, no stop and no close, under an answer that was a success
    and named the stop.)"""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        judge.act(sell(100, 'STP', kind='protect'), asking(world))
        stop = judge.name_of(working(world, judge))
        world.gateway.reject_next(201)
        close = judge.act(sell(100), asking(world))
        after = judge.wait(1.0)
    silent(judge)
    # What the sequence did reach: the stop was cancelled for the caller, and ended; the close
    # reached the broker, which ended it of its own accord with nothing filled; and a second
    # order of the call IS the old stop again.
    wire, again = orders_of(close)
    rejected, back = after.after.order(wire.order_id), after.after.order(again.order_id)
    assert close.evidence.cancels == (stop,) and after.after.order(stop).done
    assert rejected.done and not rejected.cancel_requested and rejected.filled == 0.0
    assert (again.order_type, again.quantity, again.aux_price) == ('STP', '100.0', 9.0)
    assert after.after.position(X.conid) == 100.0
    # ... and what it LEAVES: an answer that is a failure (no order of the request is working),
    # and, a second on, 100 held under the stop that was put back and under nothing else.
    left = (close.report.ok, close.report.order_ids, [order.order_id for order in after.after.orders if not order.done])
    assert left == (False, (), [back.order_id]) and back.transmitted and not back.cancel_requested, (
        f'FN-N: a direct close the broker rejects no longer puts the stop back: {left}')
    assert len(after.after.orders) == 3                                 # the stop, the close, and the stop again


@read_in_the_code(
    'FN-O', '_marketable_price and _tier_notional take IBKR\'s unset sentinel (1.797e308: finite and positive) '
            'for a price',
    'trader/trading/trading_runtime.py:5084', 'trader/trading/gate_valuation.py:50-61',
    silent_because='no world of the model puts the sentinel in a quote: an unset field of a ticker is NaN (as MMR '
                   'sets ib_async 3), and the "no quote" a broker really sends is no ticks at all, or -1. So this '
                   'sequence shows nothing about the sentinel itself: that waits for a world that injects it. (Put '
                   'into a snapshot above the wire, outside this file, it opened nothing that has to be valued at '
                   'the market, with the tier on or off; what it cost was an authorised open refused, I12, where '
                   'bid and ask were the sentinel and the last price was readable.) What it shows is that neither '
                   'function takes -1, or no ticks, for a price, each where it is the one that decides; so I1a, '
                   'the rule that comes nearest, has nothing to say. _tier_notional, here: an open the risk gate '
                   'approved at its own limit is refused by the tier, key and all. _marketable_price, in '
                   'test_i1a_with_no_readable_quote_a_market_open_and_an_approve_path_short_do_not_reach_the_broker, '
                   'where no tier is on and the order would reach the broker; and here, where the tier would have '
                   'stopped that order anyway, by what the risk gate approved for it: nothing')
@pytest.mark.parametrize('quotes', ['minus-one', 'silent'])
def test_fn_o_with_no_readable_quote_no_price_is_made_up_for_the_tier_or_for_the_risk_gate(quotes):
    """100 of X held, Y flat. The approver tier is on at 50.00 and the caller holds the right key.
    While there is a quote, a BUY 10 at a limit of 19 (190.00, above the tier) is placed on both
    paths. Then the broker's snapshot carries -1 for every price, or no ticks at all, and five
    opens are asked, each with the key: the three that have to be valued at the market
    (``to_be_valued_at_the_market``), and the same BUY limit on each path. Then two exits.

    None of the five reaches the broker, and the two kinds are stopped by different hands. The
    BUY limit states its own price: the risk gate approves it at that, and it is the TIER that
    cannot value it (``_tier_notional`` does not take the client's limit for the market). The
    other three the risk gate does not approve at all: nothing gives it a price for them
    (``_marketable_price`` on the approve path, the snapshot on the direct path). In THIS world
    the tier would have refused those three next, so the wire cannot show what the gate did;
    the gate's own record can, and where no tier is on the wire does
    (``test_i1a_with_no_readable_quote_a_market_open_and_an_approve_path_short_do_not_reach_the_broker``)."""
    with World(positions={X: 100}, approver_required_above_usd=50.0, approver_key='k') as world:
        judge = Judge(world)
        with_the_key = asking(world, key='k')
        tier = judge.env(above_approver_tier=True)
        valued = [judge.act(buy(10, 'LMT', kind=kind, limit=19.0, instrument=Y, approver_key='right'),
                            with_the_key, env=tier) for kind in ('simple', 'expressive')]
        world.gateway.quotes = quotes
        dark = judge.env(above_approver_tier=True, quote=quotes)
        at_the_market = [judge.act(request, with_the_key, env=dark)
                         for request in to_be_valued_at_the_market(approver_key='right')]
        at_a_limit = [judge.act(buy(10, 'LMT', kind=kind, limit=19.0, instrument=Y, approver_key='right'),
                                with_the_key, env=dark) for kind in ('expressive', 'simple')]
        exits = [judge.act(sell(40), with_the_key, env=dark),
                 judge.act(sell(40, kind='expressive'), with_the_key, env=dark)]
    silent(judge)
    # What the sequence did reach. With a quote and the key the tier values the BUY limit, and
    # it is placed on each path.
    assert all(sent(step) == 10.0 and step.report.ok for step in valued)
    # THE TIER. With no quote the same request with the same key puts no order on the wire, and
    # the risk gate is not what refused it: the gate's approval is on record, for the 190.00
    # the order states, and the margin check's with it. So the gate is asked before the tier,
    # which is what the lines after these lean on. (The table does not refuse this open, and
    # nothing obliges the code to place it: this is not the nominal world.)
    for step in at_a_limit:
        assert orders_of(step) == [] and not step.report.ok and not S.refusals(dark, step.action, 10.0)
        (approval,) = step.evidence.approvals
        assert approval.valued and approval.margin and approval.value >= 10 * 19.0
    # THE VALUATION FOR THE GATE. The three that have to be valued at the market put no order on
    # the wire either, and the real risk gate approved NOTHING for them. (An approval here would
    # not reach the wire, behind the tier: a gate that fails open with no price, or a valuation
    # that takes -1 or nothing for one, is seen in this world by ``approvals`` alone.)
    for step in at_the_market:
        assert orders_of(step) == [] and not step.report.ok and S.refusals(dark, step.action, 10.0)
        assert step.evidence.approvals == ()
    assert [sent(step) for step in exits] == [40.0, 40.0] and len(at_the_market) == 3


@read_in_the_code(
    'FN-P', 'a close that the chokepoint clamps is reported as a plain success: the clamp is only logged',
    'trader/trading/executioner.py:1223-1249',
    silent_because='what is owed is what other owners\' orders leave free (I3), and that much was placed; the '
                   'answer names exactly the order the broker received (I5b). No clause of I5 asks a success to '
                   'say that it placed less than was asked')
def test_fn_p_a_close_cut_to_what_another_owners_stop_leaves_places_all_that_is_owed():
    """100 held; a strategy's stop holds 60 of them. The operator closes 100 on each path."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        judge.act(sell(60, 'STP', kind='protect', owner='orb_x'), asking(world))
        direct = judge.act(sell(100, 'LMT', limit=11.0), asking(world))
    silent(judge)
    with World(positions={X: 100}) as world:
        approve = Judge(world)
        approve.act(sell(60, 'STP', kind='protect', owner='orb_x'), asking(world))
        through = approve.act(sell(100, 'LMT', kind='expressive', limit=11.0), asking(world))
    silent(approve)
    # What the sequence did reach: 100 were asked, 40 is what the other owner's stop leaves,
    # and 40 reached the broker; the strategy's stop was not touched.
    for step in (direct, through):
        assert step.action.qty == 100.0 and sent(step) == 40.0 and step.evidence.cancels == ()
        assert S.executable(step.before, X.conid, 'SELL', not_class='operator') == 60.0
        assert left_working(step, orders_of(step)[0]) and not step.after.orders[0].done


@read_in_the_code(
    'FN-Q', 'an entry the broker rejects is answered UNKNOWN: "it may have been placed, reconcile", for an order '
            'the broker has ended',
    'trader/trading/trading_runtime.py:6270-6282',
    silent_because='the call did its part (the order reached the broker, and a rejection is the broker\'s answer: '
                   'I3 and I12 count it as placed), the failure does not say "not submitted" (I5a), and a durable '
                   'record that says something MAY be outstanding claims nothing that is false (I5c forbids only '
                   'the opposite). Asked again under the same intent nothing is owed; under a new one it is placed')
def test_fn_q_an_entry_the_broker_rejects_inside_the_call_is_not_owed_again_under_its_intent():
    """Flat: an open through the approve path, rejected by the broker inside the call, asked again
    under its intent, and again as a new request. Then the same for an exit of 100 held."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        steps = []
        for request in (buy(100, kind='expressive', instrument=Y), sell(100, kind='expressive')):
            world.gateway.reject_next(201)
            rejected = judge.act(request, asking(world))
            judge.wait(1.0)
            again = judge.act(dataclasses.replace(request, intent=rejected.action.intent), asking(world))
            anew = judge.act(request, asking(world))
            steps.append((rejected, again, anew))
    silent(judge)
    # What the sequence did reach: each first order reached the broker and was ended by it, not
    # by the call; the same intent sent nothing more; and the same request, new, was placed.
    for rejected, again, anew in steps:
        (wire,) = orders_of(rejected)
        ended = again.before.order(wire.order_id)
        assert ended.done and not ended.cancel_requested and ended.filled == 0.0 and not rejected.report.ok
        assert again.received == () and not again.report.ok
        assert anew.report.ok and sent(anew) == 100.0 and left_working(anew, orders_of(anew)[0])


def the_diagnosis_in_words(reply) -> dict:
    """What a refusal SAYS of the two connections, read out of its text: {flag: 'True' | 'False'}.

    The only place in this file where the wording of an answer is read, and it is read for one
    finding whose whole subject is that wording (FN-R). It is not a way round a structured
    field: what the specification is shown of an answer never passes through here."""
    return dict(re.findall(r'^(storage_connected|ib_connected): (True|False)$', str(reply.error), re.MULTILINE))


# FN-R, CLOSED. The diagnosis a refusal carries printed the two connection flags under each other's names:
# with the broker link down it said that the link was up and storage was down (trader/common/exceptions.py).

@closed('FN-R', 'BUG-430, commit 24bdff1b: a refusal\'s diagnosis prints each connection flag under its own name',
        judged=False)
def test_fn_r_the_diagnosis_in_a_refusal_says_which_connection_is_down():
    """The sequence of FN-I: the socket drops and a close is refused. The refusal is production's
    ``TraderException``, in words: this test reads those words, as an operator would, and no
    rule of the specification does. (Should that refusal stop carrying a diagnosis, the test
    fails and says so: the flags then have to be shown on another refusal.)"""
    with World(positions={X: 100}) as world:
        assert world.gateway.drop()
        world.settle()
        link_up = world.trader.client.is_connected()
        reply = asking(world)(sell(40, intent='while-down'))
    said = the_diagnosis_in_words(reply)
    assert link_up is False and not reply.is_success()
    assert set(said) == {'storage_connected', 'ib_connected'}, f'the refusal carries no such diagnosis: {reply.error}'
    assert said == {'ib_connected': 'False', 'storage_connected': 'True'}


def _the_event_table_of_the_review_tests():
    """``_MemoryEvents`` of ``tests/review/test_review_order_contract.py``, loaded from its file."""
    path = REPOSITORY / 'tests' / 'review' / 'test_review_order_contract.py'
    spec = importlib.util.spec_from_file_location('_review_order_contract_for_fn_s', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module._MemoryEvents


@finding('FN-S', 'the in-memory event table of the review tests raises on the events of any sequence with a fill '
                 '(a fill is recorded with a time zone and a submission without, and it compares the two), where '
                 'the real table answers: a test built on it cannot run past a fill',
         'tests/review/test_review_order_contract.py:46-58')
def test_fn_s_an_in_memory_event_table_answers_what_the_real_one_answers():
    """An open, its fill, and a second open, on the REAL event table: the risk gate of the second
    open asks the table for the submissions of the last hour, and is answered. The same events
    are then handed to the review tests' table, and it is asked the same question."""
    written = []
    with World(positions={X: 0}) as world:
        for write in ('append', 'append_once'):
            world.runtime.tap(EventStore, write, before=lambda args, kwargs: written.append(args[1]))
        judge = Judge(world)
        judge.act(buy(10, 'LMT', limit=9.0), asking(world))
        fill(world, judge, working(world, judge))
        second = judge.act(buy(10, 'LMT', limit=9.0), asking(world))
        since = dt.datetime(2000, 1, 1)
        real = world.trader.event_store.query_since(since, EventType.ORDER_SUBMITTED)
    silent(judge)
    assert second.report.ok and len(real) == 2                          # the real table answered, and the gate with it
    assert {event.timestamp.tzinfo is None for event in written} == {True, False}      # both kinds were written
    fake = _the_event_table_of_the_review_tests()()
    for event in written:
        fake.append(event)
    try:
        answered = fake.query_since(since, EventType.ORDER_SUBMITTED)
    except TypeError as error:
        raise Pinned(f'the review tests\' event table could not answer for a sequence with a fill: {error}') from error
    assert sorted(event.order_id for event in answered) == sorted(event.order_id for event in real)


# ---------------------------------------------------------------------------
# The register: every rule has its green sequence, every finding its pin
# ---------------------------------------------------------------------------

READ_IN_THE_CODE = ('FN-N', 'FN-O', 'FN-P', 'FN-Q', 'FN-R', 'FN-S')     # in the order the design lists them
MADE_SINCE = ('FN-V', 'FN-W')                                           # (FN-U: see the module docstring)


def test_every_rule_has_a_green_sequence():
    assert set(GREEN) == set(S.RULES), (sorted(set(S.RULES) - set(GREEN)), sorted(set(GREEN) - set(S.RULES)))
    assert all(name in globals() for names in GREEN.values() for name in names)


def _location(place: str) -> tuple:
    """(the file, the last line named) of 'path:line' or 'path:first-last'."""
    path, _, lines = place.partition(':')
    return REPOSITORY / path, int(lines.rpartition('-')[2])


def test_every_finding_is_pinned_as_a_strict_xfail_that_expects_only_itself_or_says_why_the_judge_is_silent():
    """Every finding of the design, every one it had only read in the code and every one made
    since is here: pinned (a strict xfail whose reason states its id, its harm and where it
    comes from, and which forgives nothing but ``Pinned``), or, for one the specification has
    no rule for, as a green sequence that says so. Every place named is a line of a file of
    this repository, and a finding the harness keeps a predicate for is pinned to the same code
    the predicate is."""
    assert set(PINS) | set(SILENT) | set(CLOSED) == set(register.DESIGN) | set(READ_IN_THE_CODE) | set(MADE_SINCE)
    assert not set(PINS) & set(SILENT) and not set(CLOSED) & set(SILENT)
    assert set(SILENT) == {'FN-O', 'FN-P', 'FN-Q'}
    # A finding that a merged fix unit closed is pinned no more: its sequence is here as a green one, which
    # says by which defect and which commit. The ones the harness's register calls closed are closed here;
    # and the three that are closed AND pinned are closed in one sequence and still show in another (FN-K:
    # named on the direct path and for a protective order, not on the approve path; FN-W: nothing opens while
    # a reconnect's setup is owed, and an open is still placed on a process that had synced; FN-V: the setup is
    # run again and a close asked after one has completed is placed, and a close asked while the first is owed
    # is refused for good).
    assert set(register.DESIGN) - set(CLOSED) <= set(PINS) and set(register.CLOSED) <= set(CLOSED) - set(PINS)
    assert set(CLOSED) == {'FN-D', 'FN-J', 'FN-K', 'FN-L', 'FN-N', 'FN-R', 'FN-V', 'FN-W'}
    assert set(CLOSED) & set(PINS) == {'FN-K', 'FN-V', 'FN-W'}
    # What a merged unit made WORSE for an exit is pinned, and says which unit: two sequences, both of BUG-69.
    against = {test.__name__ for pins in PINS.values() for test, harm, _where in pins
               if 'BUG-69, commit d6be2b3f' in harm}
    assert against == {'test_fn_i_an_exit_asked_while_production_reconnects_to_run_its_setup_again_is_not_refused_'
                       'for_good', 'test_fn_v_a_close_asked_while_the_first_setup_is_owed_is_not_refused_for_good_'
                       'as_an_open'}
    for identity, sequences in CLOSED.items():
        for name, by in sequences:
            assert name.startswith(f'test_{identity.lower().replace("-", "_")}_') and callable(globals().get(name))
            assert re.search(r'BUG-\d+, commit [0-9a-f]{8}', by), (identity, by)
            assert not [mark for mark in getattr(globals()[name], 'pytestmark', []) if mark.name == 'xfail'], name
    for identity, pins in PINS.items():
        for test, harm, where in pins:
            (mark,) = [mark for mark in test.pytestmark if mark.name == 'xfail']
            assert mark.kwargs['strict'] is True and mark.kwargs['raises'] is Pinned, test.__name__
            assert mark.kwargs['reason'] == f'{identity}: {harm} [{"; ".join(where)}]'
            assert len(harm) > 60 and where and test.__name__.startswith(f'test_{identity.lower().replace("-", "_")}_')
    for identity, (name, read, where, why) in SILENT.items():
        assert name.startswith(f'test_{identity.lower().replace("-", "_")}_') and len(read) > 40 and len(why) > 100
        # (a sequence it sends the reader to for the rest is a sequence of this file)
        assert all(callable(globals().get(sequence)) for sequence in re.findall(r'\btest_\w+', why)), (identity, why)
    places = [place for pins in PINS.values() for _test, _harm, where in pins for place in where]
    places += [place for _name, _read, where, _why in SILENT.values() for place in where]
    for place in places:
        path, last = _location(place)
        assert path.is_file() and 0 < last <= len(path.read_text().splitlines()), place
        assert place.startswith('trader/') or place.startswith('tests/review/'), place
    # The findings the harness keeps a predicate for (``findings.py``): the same ids, and the same code.
    for kept in register.PINNED:
        assert kept.id in PINS, f'{kept.id} has a predicate in findings.py and no strict xfail here'
        theirs = {'trader/' + place.split()[0] for place in kept.where}
        for _test, _harm, where in PINS[kept.id]:
            assert set(where) & theirs, (kept.id, where)
    assert set(register.NOT_PINNED_HERE) <= set(PINS)       # what the harness has no predicate for yet is pinned too


def test_a_pin_forgives_exactly_what_is_pinned_and_nothing_else():
    """``says``, on what a judge could have said. Nothing said: it returns, for a green sequence
    and for a finding's alike (and a strict xfail that passes is red). Exactly what is pinned,
    line for line (the rule and clause, the instrument, every number the rule computed, how
    many exceptions were swallowed, how many orders it names, what the caller was told):
    ``Pinned``. Anything else: an ``AssertionError`` that is not ``Pinned``. That is another
    rule, another clause, one verdict more, one fewer, the same in another order, anything at
    all where nothing is pinned; AND the pinned rule and clause with one thing different: one
    share more left unplaced, a refusal that became final, a second order cancelled in silence,
    a failure that became a success, another durable status, another instrument or none, one
    exception more swallowed.
    A judge that was handed findings to answer for it is refused, and so is the judge of a world
    that is not a ``World`` of this file (it may have run on the event table the harness keeps
    in memory), whatever either of them said. And a sequence that cannot go on is an
    ``AssertionError`` that is not ``Pinned`` either, which names first whatever the
    specification had said."""
    def told(ok: bool, status: str, not_submitted: bool = False):
        return S.Report(answered=True, ok=ok, order_ids=(), not_submitted=not_submitted, status=status)

    def verdict(rule: str, clause: str, orders=(), conid=X.conid, **numbers) -> S.Verdict:
        return S.Verdict(rule, clause, 'was broken', 1, conid, tuple(orders), {name: float(value)
                                                                               for name, value in numbers.items()})

    class Judged:
        attribution = register.Attribution()
        world = object.__new__(World)           # a World of this file, which is all ``says`` asks of it: never booted

        def __init__(self, *said):
            """``said``: (a verdict; what the caller was told in the step it was said of, None: no caller
            acted; and, where it is not one, how many exceptions the record of that step says were swallowed)."""
            self.steps = [types.SimpleNamespace(
                unattributed=(each,), report=report,
                evidence=S.Evidence(swallowed=('RuntimeError: where nobody was looking',) * (count[0] if count else 1)))
                for each, report, *count in said]

        @property
        def verdicts(self) -> list:
            return [each for step in self.steps for each in step.unattributed]

        def explain(self) -> str:
            return 'every step of the sequence'

    began = dict(position=100, cover=100, reducing=100, owed=100)       # in every verdict of a call that reduces
    value = (verdict('I1b', 'value', beyond=100, needed=1000, sent=100), told(True, 'SUBMITTED'))
    unplaced = (verdict('I3', 'unplaced', placed=20, sent=20, final=0, **began), told(False, 'RETRYABLE'))
    final = (verdict('I3', 'final', **began), told(False, 'REJECTED'))
    now = (verdict('I2', 'now', orders=(8,), executable=50), None)
    silence = (verdict('I5f', 'undisclosed', orders=(6,), **began), told(True, 'SUBMITTED'))
    swallowed = (verdict('I11', 'swallowed', conid=0), None)            # said of no one instrument
    pin = {'value': 'I1b/value SIMX beyond=100 needed=1000 sent=100 | ok SUBMITTED',
           'unplaced': 'I3/unplaced SIMX cover=100 owed=100 placed=20 position=100 reducing=100 sent=20 '
                       '| failed RETRYABLE',
           'final': 'I3/final SIMX cover=100 owed=100 position=100 reducing=100 | failed REJECTED',
           'now': 'I2/now SIMX executable=50 orders=1',
           'silence': 'I5f/undisclosed SIMX cover=100 owed=100 position=100 reducing=100 orders=1 | ok SUBMITTED',
           'swallowed': 'I11/swallowed exceptions=1'}
    kept = len(JUDGED)
    try:
        says(Judged())
        says(Judged(), pin['value'])
        with pytest.raises(Pinned, match='^I1b/value\n    I1b was broken\n\nevery step of the sequence$'):
            says(Judged(value), pin['value'])
        with pytest.raises(Pinned, match='^I3/unplaced, I2/now, I2/now\n'):
            says(Judged(unplaced, now, now), pin['unplaced'], pin['now'], pin['now'])
        with pytest.raises(Pinned, match='^I11/swallowed, I5f/undisclosed, I3/final\n'):
            says(Judged(swallowed, silence, final), pin['swallowed'], pin['silence'], pin['final'])
        handed_over = 5
        # Another rule, another clause, one more, one fewer, another order, anything where nothing is pinned.
        margin = (verdict('I1b', 'margin', beyond=100, needed=1000, sent=100), told(True, 'SUBMITTED'))
        for said, pinned in (((final,), ('value',)), ((margin,), ('value',)), ((value, now), ('value',)),
                             ((value,), ('value', 'now')), ((now, value), ('value', 'now')), ((value,), ())):
            with pytest.raises(AssertionError, match='^the specification says .* of this sequence, where .* is '
                                                     'pinned\n') as other:
                says(Judged(*said), *(pin[name] for name in pinned))
            assert not isinstance(other.value, Pinned), (said, pinned)
            handed_over += 1
        # The pinned rule and clause, and ONE thing that is not as pinned.
        rule, report = unplaced
        for changed in ((dataclasses.replace(rule, numbers={**rule.numbers, 'placed': 0.0, 'sent': 0.0}), report),
                        (dataclasses.replace(rule, numbers={**rule.numbers, 'final': 1.0}), report),
                        (dataclasses.replace(rule, numbers={**rule.numbers, 'owed': 101.0}), report),
                        (dataclasses.replace(rule, numbers={**rule.numbers, 'working': 80.0}), report),
                        (dataclasses.replace(rule, orders=(6,)), report),               # it names an order now
                        (dataclasses.replace(rule, conid=Y.conid), report),             # ... of the other instrument
                        (dataclasses.replace(rule, conid=0), report),                   # ... of no one instrument
                        (dataclasses.replace(rule, conid=42), report),                  # ... of one the world has not
                        (rule, told(False, 'REJECTED')),                                # the refusal is for good
                        (rule, told(False, 'RETRYABLE', not_submitted=True)),
                        (rule, told(True, 'RETRYABLE')),                                # ... or it is no refusal
                        (rule, None)):                                                  # ... or nobody was told
            with pytest.raises(AssertionError, match='^the specification says I3/unplaced of this sequence, as is '
                                                     'pinned, and not to the number:\n') as moved:
                says(Judged(changed), pin['unplaced'])
            assert not isinstance(moved.value, Pinned), changed
            assert f'    pinned is  {pin["unplaced"]}\n' in str(moved.value)
            handed_over += 1
        for conid, begins in ((Y.conid, 'I3/unplaced SIMY cover='), (42, 'I3/unplaced conid=42 cover='),
                              (0, 'I3/unplaced cover=')):
            assert stated(dataclasses.replace(rule, conid=conid), Judged(unplaced).steps[0]).startswith(begins)
        two_orders = (dataclasses.replace(silence[0], orders=(6, 7)), silence[1])
        with pytest.raises(AssertionError, match='as is pinned, and not to the number:\n'
                                                 '    it says    I5f/undisclosed SIMX cover=100 owed=100 position=100 '
                                                 'reducing=100 orders=2 . ok SUBMITTED\n'
                                                 '    pinned is  I5f/undisclosed SIMX cover=100 owed=100 position=100 '
                                                 'reducing=100 orders=1 . ok SUBMITTED\n\n') as second:
            says(Judged(swallowed, two_orders), pin['swallowed'], pin['silence'])       # the second of two, and only it
        assert not isinstance(second.value, Pinned)
        assert 'says    I11/swallowed' not in str(second.value).split('\n\n')[0]
        handed_over += 1
        with pytest.raises(AssertionError, match='^the specification says I11/swallowed of this sequence, as is '
                                                 'pinned, and not to the number:\n'
                                                 '    it says    I11/swallowed exceptions=2\n'
                                                 '    pinned is  I11/swallowed exceptions=1\n\n') as twice:
            says(Judged((*swallowed, 2)), pin['swallowed'])             # one exception more was swallowed
        assert not isinstance(twice.value, Pinned)
        handed_over += 1
        for not_a_line in (('I1b', 'value'), 'value', ''):       # a heading in two parts; no rule/clause at all
            with pytest.raises(AssertionError, match='a pin is one line for one verdict') as loose:
                says(Judged(value), not_a_line)
            assert not isinstance(loose.value, Pinned), not_a_line
        answered_for = Judged(value)
        answered_for.attribution = register.Attribution(register.PINNED)
        with pytest.raises(AssertionError, match='no finding answering'):
            says(answered_for, pin['value'])
        for said, pinned in (((), ()), ((value,), (pin['value'],))):
            elsewhere = Judged(*said)
            elsewhere.world = object()                          # whatever it is, it is not a World of this file
            with pytest.raises(AssertionError, match='production\'s own event table') as refused:
                says(elsewhere, *pinned)
            assert not isinstance(refused.value, Pinned), (said, pinned)
        assert len(JUDGED) == kept + handed_over == kept + 25   # every judge that was handed over is on the list
        must(Judged(value), True, 'never said')
        for said, first in (((value, now), 'I1b/value, I2/now'), ((), 'nothing')):
            with pytest.raises(AssertionError, match=f'^the specification says {first} of this sequence so far, '
                                                     'and it cannot go on: no such order\n') as stuck:
                must(Judged(*said), False, 'no such order')
            assert not isinstance(stuck.value, Pinned) and str(stuck.value).endswith('every step of the sequence')
        assert len(JUDGED) == kept + handed_over                # ... and a sequence that broke off was not judged
    finally:
        del JUDGED[kept:]


def test_a_pinned_sequence_is_held_to_the_mechanism_the_harness_keeps_for_its_finding():
    """The other half of a pin. Where ``tests/execution_model/findings.py`` keeps an exact
    predicate for a finding, a sequence that says exactly what is pinned is still not ``Pinned``
    unless every verdict in it has the shape of THAT finding and of no other. Shown on two real
    sequences, run here once more: a close that another owner's resting bracket clamps (FN-C's
    predicate holds of its verdict, and nobody else's does: held to any other finding the same
    sequence fails), and a stop that outlives the position its entry opened (FN-H's second
    shape: no predicate of the harness holds of it, which is why it says so where it is
    pinned). And the sequence that says so is that one and no other (a second one did, a
    close through the approve path that the broker rejects: FN-J, which is closed). Nor is
    such a finding ``Pinned`` where there is no verdict to hold: by a test that raised it of
    no sequence it had handed over, or of one the specification said nothing of."""
    sequences = {test.__name__: test for pins in PINS.values() for test, _harm, _where in pins}

    def judged(name: str) -> list:
        before = len(JUDGED)
        with pytest.raises(Pinned):
            sequences[name]()
        return JUDGED[before:]

    clamped = judged('test_fn_c_a_close_is_not_clamped_by_another_owners_resting_bracket')
    assert [(verdict.rule, verdict.clause, who) for judge in clamped for verdict, who in who_answers(judge)] == [
        ('I3', 'unplaced', ['FN-C'])]
    held_to_its_mechanism('FN-C', clamped)
    for other in sorted(KEPT - {'FN-C'}):
        with pytest.raises(AssertionError, match=f'^{other}: the specification says what is pinned, and I3/unplaced '
                                                 rf'\(step 2\) is not the mechanism the harness keeps for {other}: it '
                                                 f'has the shape of FN-C\n') as stranger:
            held_to_its_mechanism(other, clamped)
        assert not isinstance(stranger.value, Pinned), other
    outlived = judged('test_fn_h_a_stop_does_not_outlive_the_position_its_entry_opened')
    assert [who for judge in outlived for _verdict, who in who_answers(judge)] == [[]]
    with pytest.raises(AssertionError, match='it has the shape of no finding\n'):
        held_to_its_mechanism('FN-H', outlived)
    # No verdict to hold: no sequence at all, a sequence of which nothing was said; and the same
    # through the decorator, for a test that raises ``Pinned`` itself and hands nothing over.
    for nothing_said in ([], [types.SimpleNamespace(steps=[])]):
        with pytest.raises(AssertionError, match='^FN-C: `Pinned` was raised, and no verdict of a sequence') as empty:
            held_to_its_mechanism('FN-C', nothing_said)
        assert not isinstance(empty.value, Pinned)

    def raises_it_itself():
        raise Pinned('of nothing that was judged')
    registered = len(PINS['FN-C'])
    try:
        unheld = finding('FN-C', 'a test that says it shows its finding and handed no sequence over for a verdict',
                         'trader/trading/executioner.py:1162')(raises_it_itself)
        with pytest.raises(AssertionError, match='^FN-C: `Pinned` was raised, and no verdict of a sequence') as bare:
            unheld()
        assert not isinstance(bare.value, Pinned)
    finally:
        del PINS['FN-C'][registered:]                           # (the register is as it was)
    assert {'FN-C', 'FN-K', 'FN-H'} <= KEPT and len(KEPT) >= 10 and not KEPT & set(register.CLOSED)
    assert set(SECOND_SHAPES) == {'test_fn_h_a_stop_does_not_outlive_the_position_its_entry_opened'}
    assert all(len(why) > 60 for why in SECOND_SHAPES.values())


def test_every_sequence_of_this_file_runs_on_the_real_event_table():
    """A pinned sequence always uses the real store (the design's table of fakes, row 9): what
    the risk gate reads back of the day, what the audit trail holds and what a restarted
    process finds are DuckDB's answers, in EVERY sequence here. The file is held to it four ways.

    BY CONSTRUCTION. The harness's World is named once in this file, as the base of this file's
    ``World``, and ``World`` is bound nowhere else; one call in the file chooses an event table,
    that class's own, and it chooses ``REAL_TABLE``. So no sequence, judged or not (FN-R's has
    no judge), has another way to a world.
    AT EVERY BOOT. A ``World`` of this file takes no ``events``; and a process of it, the first
    and one that was restarted alike, holds production's ``EventStore`` on the world's own
    DuckDB file, where the rows of its orders really are: the second process finds the first's.
    AT THE VERDICT. ``says`` takes a judge of no other kind of world
    (``test_a_pin_forgives_exactly_what_is_pinned_and_nothing_else``).
    AND AFTER THE FACT: of every sequence this process has judged so far, each was one."""
    tree = ast.parse(Path(__file__).read_text())
    named = [node for node in ast.walk(tree) if isinstance(node, ast.Attribute) and node.attr == 'World']
    (ours,) = [node for node in ast.walk(tree) if isinstance(node, ast.ClassDef) and node.name == 'World']
    assert len(named) == 1 and named[0] in ours.bases and ast.unparse(named[0]) == 'harness.World'
    bound = [node for node in ast.walk(tree)
             if (isinstance(node, ast.Name) and node.id == 'World' and not isinstance(node.ctx, ast.Load))
             or (isinstance(node, ast.alias) and 'World' in (node.name, node.asname))
             or (isinstance(node, ast.arg) and node.arg == 'World')]
    assert bound == [], 'this file\'s World is its one class of that name: nothing else is bound to it'
    chosen = [keyword for node in ast.walk(tree) if isinstance(node, ast.Call) for keyword in node.keywords
              if keyword.arg == 'events']
    assert [ast.unparse(keyword.value) for keyword in chosen] == ['REAL_TABLE'] and REAL_TABLE == 'duckdb'
    assert sum(1 for node in ast.walk(tree) if isinstance(node, ast.Name) and node.id == 'REAL_TABLE'
               and isinstance(node.ctx, ast.Store)) == 1
    assert [f'{base.__module__}.{base.__qualname__}' for base in World.__bases__] == ['execution_model.world.World']

    for table in ('memory', REAL_TABLE):
        with pytest.raises(TypeError, match='not its to choose'):
            World(**{'positions': {X: 100}, 'events': table})           # (as a mapping: the one way left to ask)
        assert World.current is None and Runtime.current is None        # refused before anything was built
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        first = world.trader.event_store
        placed = judge.act(sell(40, 'LMT', limit=11.0), asking(world))
        written = first.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_SUBMITTED)
        on_file = Path(world.duckdb_path).is_file()
        judge.restart()
        second = world.trader.event_store
        found = second.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_SUBMITTED)
    silent(judge)
    assert type(first) is type(second) is EventStore and first is not second and world.processes == 2 and on_file
    (wire,), (row,), (audited,) = orders_of(placed), written, placed.evidence.audit
    assert (row.order_id, row.quantity, row.metadata['notional']) == (wire.order_id, 40.0, 440.0)
    # ... and it is where the judge read the audit trail of that call from.
    assert (audited.order_id, audited.quantity, audited.notional) == (wire.order_id, 40.0, 440.0)
    assert [(event.id, event.order_id) for event in found] == [(row.id, row.order_id)]

    assert JUDGED and all(isinstance(judged.world, World) and judged.world.runtime.events == REAL_TABLE
                          for judged in JUDGED)


def record(judge) -> str:
    """A SHA-256 over everything the judge and the broker saw in one sequence. The one thing in
    it that production draws at random is masked: the intent id it makes up for a request that
    states none (``<operation>:<32 hex digits>``)."""
    text = '\n'.join(judge.transcript() + judge.world.gateway.transcript_lines())
    return hashlib.sha256(re.sub(r':[0-9a-f]{32}\b', ':*', text).encode()).hexdigest()


def test_a_pinned_sequence_is_the_same_sequence_every_time():
    """Twice in one process, to the last frame: a sequence with a fill, a displaced stop and a
    restart on the real event table; and one with a conversion, where production makes up an
    intent id of its own. (Across processes and hash seeds: run this file alone, twice.)"""
    def lived() -> list:
        with World(positions={X: 100}) as world:
            first = Judge(world)
            first.act(sell(100, 'STP', kind='protect'), asking(world))
            first.act(sell(60, 'LMT', limit=11.0), asking(world))
            fill(world, first, working(world, first, order_type='LMT'))
            first.restart()
            first.act(buy(10, 'LMT', kind='expressive', limit=19.0, legs=('LMT', 'STP'), instrument=Y),
                      asking(world, spec={**BRACKET, 'take_profit_price': 22.0, 'stop_loss_price': 18.0}))
            first.wait(61.0)
        with World(positions={X: 100}) as world:
            second = Judge(world)
            second.act(sell(100, 'LMT', limit=11.0), asking(world))
            to_market(world, second, working(world, second))
        assert first.verdicts == second.verdicts == []
        return [record(first), record(second)]
    once, twice = lived(), lived()
    assert once == twice and len(set(once)) == 2


if __name__ == '__main__':
    # Every sequence of this file, outside pytest: what the specification said of each, and a
    # digest of everything that was seen. The same lines in every run and under any hash seed.
    lines, total = [], hashlib.sha256()
    for name, test in list(globals().items()):
        if not name.startswith('test_') or name in ('test_a_pinned_sequence_is_the_same_sequence_every_time',
                                                     'test_a_pin_forgives_exactly_what_is_pinned_and_nothing_else'):
            continue
        marks = [mark for mark in getattr(test, 'pytestmark', []) if mark.name == 'parametrize']
        cases = [(value,) for mark in marks for value in mark.args[1]] or [()]
        for case in cases:
            before, outcome = len(JUDGED), 'green'
            try:
                test(*case)
            except Pinned as shown:
                outcome = 'PINNED ' + str(shown).splitlines()[0]
            digests = [record(judge) for judge in JUDGED[before:]]
            for digest in digests:
                total.update(digest.encode())
            lines.append(f'{name}{list(case) if case else ""}: {outcome}  {" ".join(d[:16] for d in digests)}')
    print('\n'.join(lines))
    print(f'{len(lines)} tests, {len(JUDGED)} sequences judged: {total.hexdigest()}')
    real = sum(1 for judge in JUDGED if isinstance(judge.world, World) and judge.world.runtime.events == REAL_TABLE)
    print(f'on production\'s own event table ({REAL_TABLE}): {real} of {len(JUDGED)}')
    assert real == len(JUDGED)
