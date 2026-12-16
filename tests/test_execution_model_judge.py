"""Observation, judging and pinned findings of the execution model
(``tests/execution_model/observe.py``, ``judge.py``, ``findings.py``).

What these tests hold the three modules to:

* THE JUDGE HAS TEETH THROUGH THE REAL CLIENT. Every clause of every rule of the
  specification is produced as a harm by going AROUND the trader (an order handed
  straight to the process's own ib_async client, an answer made up, a cancel nobody was
  told of, a row written into the audit trail) and is named by its rule, as the FIRST
  thing the specification says; and the same request made through the real entry point
  is judged clean. A check that cannot fail proves nothing: these are the checks failing;
* ONLY ``observe.py`` KNOWS WHAT A PRODUCTION OBJECT LOOKS LIKE. The judge and the
  findings import nothing of ``trader`` or ``ib_async`` and cannot reach an object of
  theirs: what the judge reads off the world and off the observer is a list of what is
  ALLOWED, a reply is handed on unread, and a ``Step`` holds the specification's
  dataclasses and plain values all the way down. What a caller was told is read from
  structured fields; the one place that reads words is ``disclosed_ids``, its five
  sentences are pinned to the production functions that write them, and its docstring
  names the component that removes it (C16). That no other place reads a word is held by
  reading the source AND by behaviour: real answers told again in other words and from a
  copy that notes who reads them, calls that raise other words, and every positive of
  every finding judged again on a record whose every word has been replaced;
* what the specification is shown is what the broker's records say: every order it was
  ever sent under one name each, ended and refused ones included; the frames as the
  socket carried them, with the type of every number as it was handed to ib_async; the
  risk gate's approvals of the opening order, each tied to its margin check; the audit
  rows, the cancels, what was swallowed;
* THE STEP PROTOCOL: a caller arrives and what happened meanwhile is judged first; every
  fill is told; a call that raises or hangs is judged (I11) and a failure of the harness
  (every kind there is a name for) is raised, never judged; one judge outlives a restart,
  and what the shutdown and the boot sent is judged in the restart's own step; a cell of
  the chokepoint table takes everything that happened while it ran, and none of it is
  dropped (its audit rows excepted, which are on its record and are not judged: the test
  that pins that also shows why);
* A PINNED FINDING ANSWERS ONLY FOR ITS OWN SHAPE. Each finding of the design that can be
  run here is reproduced through the real stack on the unmodified code, every verdict of
  that run is answered for by exactly that finding, and a neighbour that differs in one
  structured respect is answered for by none: neither as it stands nor with the book
  turned over (every position negated, every order on the other side). What the
  specification computed for every one of those verdicts is on record to the number, with
  what the caller was told, so that a change which keeps a rule and a clause and moves a
  number is seen whatever a predicate makes of it. The step is always run; what a finding
  answers for is counted, and never exceeds a recorded ceiling;
* the same script gives the same judged record in every run, with either event store.

The findings reproduced here are FINDINGS ABOUT THE PRODUCTION CODE, on record in
``findings.py``. Their strict xfails are the pinned-sequences component's
(``tests/invariants/test_execution_path.py``): here each is the positive of its predicate.
One finding was made by these tests themselves, outside the design's catalogue (a second
API client: FN-U); its strict xfail is here, where it was found.

HOW FAR THESE TESTS REACH INTO THE THREE MODULES has been measured five times, with scripts
that are not in the repository. Each works on a COPY of the tree, runs this file against the
copy, and checks that the copy is what was imported.

  2026-12-10  Forty single-point changes to ``observe.py``, ``judge.py`` and ``findings.py``
              (a field always true, a record dropped, a step of the protocol left out, a
              ceiling ignored), and 71 conjuncts of the findings' predicates, listed by hand,
              removed in turn. All were noticed in the end, and the list was not complete.
  2026-12-11  The review of this component: 69 further single-point changes to the three
              modules. 25 went unnoticed (the reviewer judged three of them equivalent). Each
              of them fails a test here now, but one that removed a condition which said
              nothing, and which is gone.
  2026-12-11  After the review, with nothing listed by hand: every condition of the three
              modules READ OFF THEIR SYNTAX TREES and removed in turn (each operand of each
              ``and`` / ``or``, each ``if`` never taken and, where it has an ``else``, always
              taken, each filter of a comprehension, each conditional expression fixed either
              way), until a run changed nothing:

              ``findings.py``, from its first helper to its register: 166 conditions, every
                  removal noticed. (The first run found 34 of 179 that were not: see the
                  third table of near-misses.)
              ``judge.py``: 27 conditions, every removal noticed. (The first run found one of
                  29: a wait of no time was told from any other wait, and need not be.)
              ``observe.py``: 113 conditions, one removal not noticed, which is listed in
                  ``NOT_NOTICED`` at the end of this file. (The first run found 28 of 130:
                  nine conditions that said nothing and are gone, sixteen tests that were
                  missing and are written, two that a removal made matter, and the one.)
                  The test that holds that list to the modules fails, by the TEXT of a
                  listed condition, when the condition is taken out: it is left out of
                  these runs, or the one removal nothing notices would read as noticed.

              The first runs were made AFTER the tests the review had asked for (and some
              that reading the list of conditions suggested) were written, so those figures
              are of what was still left then, not of the component as it was reviewed.
  2026-12-11  The SECOND review of this component: 51 further changes (30 to the three
              modules, 20 to production, one to the gateway). Fourteen went unnoticed. And
              three production defects that WERE noticed where no finding answers were
              answered for, once every finding was pinned, by a finding whose predicate was
              not exact; two findings had the shape of one verdict of the unmodified code.
              What answers each is said above the fourth table of near-misses; each of the
              fourteen fails a test here now.
  2026-12-11  After the second review, beyond the removal of conditions and over the WHOLE of
              each module (the measurement of the day before stopped short of the first
              ninety lines of ``findings.py``): every single-point change that can be read
              off a module's syntax tree. A condition removed, as before; and a comparison
              turned, ``same`` loosened to "no more than" and to "no less than", ``more``
              to "not the same" / "no less than" / "less", the largest for the sum or the
              smallest, ``any`` for ``all``, a sign, a constant moved by one, the position
              HELD read as the one reported or told, the book before as the book after, one
              number of a verdict read for its neighbour, a word that is compared with
              misspelt, one term dropped from both sides of a comparison of several.

              ``findings.py``: 928 changes, 36 not noticed. (The first run: 152 of 904,
                  made after the tests the second review asked for were written. What
                  answered them: 13 further reproductions, a fifth table of near-misses,
                  every near-miss and every positive judged again with the book turned over,
                  changes that must NOT stop a finding answering, the definitions the
                  module restates held to the specification's, and the three envelope
                  shapes written again in one arithmetic: whose shares stand outside.)
              ``observe.py``: 330 changes, 12 not noticed. (The first run: 24.)
              ``judge.py``: 80 changes, every one noticed. (The first run: one.)

              (Two things were found by hand after those runs, and are a reminder of what
              the figures are figures of, the changes somebody thought to make. "The journal
              says RETRYABLE" read as "the journal does not say REJECTED" went unnoticed; no
              operator above produces it, and three near-misses tell the two apart now. And
              the last operator on the list was thought of then, and its changes added.)

              Every change that is not noticed is one of two things, and is listed as that
              at the end of this file: a condition no verdict of the specification can
              show the removal of (``NOT_NOTICED``: three conditions, five changes), or a
              reading that is the same thing as the one written, for a reason that is stated
              (``THE_SAME_THING``: 43 changes). The test that holds those lists to the
              modules' text is left out of the runs.

What a removal that is not noticed means is one of three things, and each was settled as
what it was: a condition that says nothing (taken out), a missing test (written), or a
condition that cannot matter in any world this harness builds (left, and listed in
``NOT_NOTICED`` with the reason).

What none of this measures: a check that was never written. Changing what IS there says how
much of it the tests hold; it says nothing of what should be there and is not. The second
review found exactly that, three times over: a predicate that did not ask what kind of
refusal it was, one that did not ask for its own mechanism on the record, and one that
bounded an excess by what could trade and not by what stood outside. No removal finds a
condition nobody wrote; an exploration does (every verdict of every sequence asked of every
finding: none, one, or more than one), and that is the explorer's component.
"""
import ast
import asyncio
import dataclasses
import datetime as dt
import inspect
import subprocess
import sys
import textwrap
from decimal import Decimal
from pathlib import Path

import pytest
from ib_async import IB, Contract, Order, OrderStatus, Trade

from execution_model import findings, judge as judge_module, observe
from execution_model import gateway as broker
from execution_model.gateway import ACK_HELD, CANCEL_HELD, CANCEL_LATE, POSITION_HELD, X, Y
from execution_model.judge import Judge, JudgeError, Step
from execution_model.observe import Asked, ObservationError, S
from execution_model.runtime import REPLACED, SENTRY, Runtime, Trespass
from execution_model.vloop import Deadlock, InterpreterMismatch, Livelock, ThreadStalled
from execution_model.world import ACCOUNT, CLIENT_ID, HOST, PORT, World, WorldError, WorldFault
from trader.common.ib_compat import new_limit_order, new_market_order, new_order, new_stop_order
from trader.common.reactivex import SuccessFail
from trader.data.event_store import EventType, TradingEvent
from trader.objects import Action as Side
from trader.trading.approved_order import ExitReason, mint_approved_order
from trader.trading.executioner import CancelNotConfirmed, describe_displaced, outstanding_cancel_sentence
from trader.trading.strategy import Signal
from trader.trading.trading_runtime import Trader

REPOSITORY = Path(__file__).resolve().parent.parent
OBSERVE, JUDGE, FINDINGS = (Path(module.__file__) for module in (observe, judge_module, findings))

# As in the world's tests: a stalled thread is named by the harness after 120 REAL seconds,
# never by a pytest timeout. Nothing here waits anything like that long.
pytestmark = pytest.mark.timeout(300)


@pytest.fixture(autouse=True)
def _no_world_outlives_its_test():
    """One World at a time: whatever a failed test left open is closed here, and said."""
    yield
    leaked = World.abandon()
    assert leaked is None, 'the test left a World open (it has been closed)'
    assert Runtime.current is None and not SENTRY.armed


# ---------------------------------------------------------------------------
# How a caller asks, and how the trader is gone around
# ---------------------------------------------------------------------------

INSTRUMENT = {X.conid: X, Y.conid: Y}
ENTRY = {'MKT': 'MARKET', 'LMT': 'LIMIT'}
BRACKET = {'exit_type': 'BRACKET', 'take_profit_price': 12.0, 'stop_loss_price': 8.0}


def contract(instrument=X, exchange='SMART') -> Contract:
    """The instrument as a caller holds it: routed through SMART, or (``exchange`` = its
    listing) as a position row reports it."""
    return Contract(secType='STK', conId=instrument.conid, symbol=instrument.symbol, exchange=exchange,
                    primaryExchange=instrument.listing if exchange == 'SMART' else '', currency='USD')


def perform(world, **extra):
    """How each kind of action is asked of the service: the request a caller makes, through
    the RPC dispatch and the codec. (The catalogue of the model defines these once for the
    exploration; this is what the judge's own tests need of it.)"""
    def ask(action):
        instrument = contract(INSTRUMENT.get(action.conid, X))
        if action.kind == 'simple':
            return world.request('place_order_simple', instrument, action.side, None, action.qty, action.limit,
                                 market_order=action.order_type == 'MKT', algo_name=action.owner or 'global',
                                 client_intent_id=action.intent, allow_overnight=action.allow_overnight)
        if action.kind == 'expressive':
            spec = {'order_type': ENTRY[action.order_type], 'outside_rth': action.outside_rth,
                    'allow_overnight': action.allow_overnight, **extra.get('spec', {})}
            if action.limit is not None:
                spec['limit_price'] = action.limit
            return world.request('place_expressive_order', instrument, action.side, action.qty, spec,
                                 algo_name=action.owner or 'proposal', client_intent_id=action.intent)
        if action.kind == 'protect':
            return world.request('place_standalone_order', instrument, action.side, action.qty, action.order_type,
                                 aux_price=extra.get('aux', 9.0 if action.side == 'SELL' else 11.0),
                                 limit_price=action.limit or 0, order_ref=action.owner,
                                 client_intent_id=action.intent)
        if action.kind == 'resize':
            return world.request('resize_position', instrument, action.target, client_intent_id=action.intent)
        if action.kind == 'cancel':
            return world.request('cancel_order', extra['api_id'])
        if action.kind == 'cancel_all':
            return world.request('cancel_all')
        raise AssertionError(f'no test here asks for a {action.kind}')
    return ask


def sell(quantity, order_type='MKT', kind='simple', **more) -> S.Action:
    return S.Action(kind, X.conid, 'SELL', float(quantity), order_type, **more)


def buy(quantity, order_type='MKT', kind='simple', **more) -> S.Action:
    return S.Action(kind, X.conid, 'BUY', float(quantity), order_type, **more)


def straight(world, side, quantity, intent='', owner='global', instrument=X, exchange='SMART', order=None,
             **fields):
    """An order handed to the process's own ib_async client directly: no gate, no chokepoint,
    no trader. It carries the intent stamp production would give it, unless told otherwise."""
    if order is None:
        order = new_market_order(side, quantity, **{'account': ACCOUNT, 'tif': 'DAY', **fields})
    order.orderRef = f'{owner}|mmr:{intent}' if intent else owner
    return world.ib.placeOrder(contract(instrument, exchange), order)


def told(*trades, ok=True, **more) -> SuccessFail:
    """An answer made up around the trader: the reply an entry point gives, saying what the
    test wants said."""
    reply = SuccessFail.success(obj=list(trades)) if ok else SuccessFail.fail(error='no')
    for name, value in more.items():
        setattr(reply, name, value)
    return reply


def journal(world, intent, status) -> None:
    """A row for the intent in the real server order journal, as a call that ended so leaves it."""
    rows = world.trader.server_order_journal()
    assert rows.claim(intent, 'a fingerprint', ACCOUNT)
    rows.finish(intent, status, 'no')


def approved(world, side, quantity, value, margin=True) -> None:
    """The REAL margin check and the REAL risk gate are asked about an opening order, around
    the placement path: what they approve is on the taps' record like any other approval."""
    trader = world.trader
    if margin:
        order = new_market_order(side, quantity, account=ACCOUNT, tif='DAY')
        assert world.call(trader.margin_checks(contract(), order)).approved
    assert trader.risk_gate.evaluate(
        signal=Signal(source_name='global', action=Side.BUY if side == 'BUY' else Side.SELL, probability=1.0,
                      risk=0.0),
        portfolio_value=1_000_000.0, position_value=value).approved


def audit_row(world, order_id, quantity, notional, evaluable) -> None:
    """A row written into the real audit trail around the trader. (Stamped with a fixed instant:
    nothing reads the stamp, and nothing in this file reads the wall clock.)"""
    world.trader.event_store.append(TradingEvent(
        event_type=EventType.ORDER_SUBMITTED, timestamp=dt.datetime(2026, 12, 8, 15, 0), strategy_name='global',
        conid=X.conid, symbol=X.symbol, action='SELL', quantity=quantity, price=0.0, order_id=order_id,
        metadata={'notional': notional, 'notional_evaluable': evaluable}))


def live(world) -> list:
    return world.gateway.live_orders()


def tradeable(world) -> list:
    return [order for order in live(world) if world.gateway.fillable(order) > 0]


def trade_of(world, sim_order):
    """The client's own ``Trade`` for one of the broker's orders."""
    return next(trade for trade in world.ib.trades() if trade.order.orderId == sim_order.order_id)


def fill(world, judge, which=0, quantity=None):
    return judge.event('fill', lambda: world.gateway.fill(tradeable(world)[which], quantity))


def orders_of(step) -> list:
    """The names of the orders a step put on the wire, margin previews left out."""
    return [wire.order_id for wire in step.received if not wire.what_if]


def clean(step) -> Step:
    assert step.verdicts == (), step.describe()
    return step


# ---------------------------------------------------------------------------
# Who knows what
# ---------------------------------------------------------------------------

def _imports(path: Path) -> set:
    """What a module imports: 'x' for ``import x.y`` / ``from x.y import z``, '.x' for ``from .x import z``
    and ``from . import x``."""
    found = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            found.update(alias.name.partition('.')[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                found.update({'.' + node.module} if node.module else {'.' + alias.name for alias in node.names})
            else:
                found.add(node.module.partition('.')[0])
    return found


def _attributes(path: Path) -> set:
    return {node.attr for node in ast.walk(ast.parse(path.read_text())) if isinstance(node, ast.Attribute)}


# What ``observe.py`` reads off production's objects: a reply, the trader, the tracker, an
# audit row, an ib_async order, the arguments of the gate. (``not_submitted``, ``order_ids``
# and ``status`` are not on this list: the specification's own ``Report`` has those names.)
PRODUCTION_SHAPES = {
    'is_success', 'obj', 'warnings', 'error', 'server_order_journal', 'order_tracker', 'event_store',
    'query_since', 'metadata', 'orderId', 'whatIf', 'clientId', 'conId', 'approved',
}


def test_only_the_observer_knows_what_a_production_object_looks_like():
    """``judge.py`` and ``findings.py`` import nothing of ``trader`` or ``ib_async`` and read
    none of the attributes a production object is read by; ``findings.py`` imports nothing
    but the standard library. So a renamed field changes ``observe.py`` and nothing else."""
    assert _imports(FINDINGS) == {'__future__', 'dataclasses', 'collections', 'typing'}
    assert _imports(JUDGE) == {'__future__', 'dataclasses', 'hashlib', 'typing', '.findings', '.gateway',
                               '.observe', '.runtime', '.vloop', '.world'}
    assert {'trader', 'ib_async'} <= _imports(OBSERVE)
    assert PRODUCTION_SHAPES <= _attributes(OBSERVE), PRODUCTION_SHAPES - _attributes(OBSERVE)
    for path in (JUDGE, FINDINGS):
        assert _attributes(path) & PRODUCTION_SHAPES == set(), (path.name, _attributes(path) & PRODUCTION_SHAPES)
    # The scan sees an import however it is spelt.
    sample = REPOSITORY / 'tests' / 'execution_model' / 'world.py'
    assert {'trader', '.runtime', '.gateway', '.vloop'} <= _imports(sample)
    # And in a bare interpreter: the findings, imported alone, have loaded nothing of the code they are about.
    loaded = subprocess.run(
        [sys.executable, '-c', "import sys; sys.path.insert(0, 'tests'); from execution_model import findings; "
                               "print(sorted(name for name in sys.modules "
                               "if name.partition('.')[0] in ('trader', 'ib_async')), len(findings.PINNED))"],
        cwd=REPOSITORY, capture_output=True, text=True, check=True)
    assert loaded.stdout.strip() == f'[] {len(findings.PINNED)}'


# The list above is of names that are FORBIDDEN, and such a list is never complete: a line of
# judge.py that read ``self.world.trader.risk_gate`` named none of them. What follows are lists
# of what is ALLOWED. To read anything else, a line has to be added here.

# Everything judge.py may read off the world, and off the observer. Neither list has a door to an
# object of production's (``world.trader``, ``world.ib``, ``world.api``, ``runtime.clients``,
# ``observer.world``, ``observer.taps``).
OFF_THE_WORLD = {
    'world.arrive', 'world.settle', 'world.advance', 'world.restart',                       # it is moved
    'world.loop.elapsed',                                                                    # its clock
    'world.gateway.account', 'world.gateway.disposition.name', 'world.gateway.digest',     # the simulated broker
    'world.limits.items', 'world.runtime.zmq_start',                                         # what it was built with
}
OFF_THE_OBSERVER = {
    'observer.view', 'observer.take', 'observer.report', 'observer.facts', 'observer.env', 'observer.step',
    'observer.names.of_order', 'observer.names.api_id',
}
# What comes into the judge from outside and is not a value of the specification's: where each may appear.
HANDED_ON_WHOLE = {'reply': 'self.observer.report', 'sim_order': 'self.observer.names.of_order'}
ONLY_CALLED = {'perform', 'happen'}
ONLY_PUT_INTO_WORDS = {'error', 'hung'}             # the exception a call ended with: into ``Step.raised``
BY_NAME = {'getattr', 'setattr', 'hasattr', 'delattr', 'vars', 'dir', 'eval', 'exec', 'globals', 'locals',
           '__import__', 'compile'}
# Every name judge.py imports, and what it may take off the modules among them. (A module is a door too:
# ``dataclasses.sys.modules`` is every module of the process, and ``World.current`` is the world.)
JUDGE_IMPORTS = {
    'annotations', 'dataclasses', 'hashlib', 'Any', 'Callable', 'Optional',     # the standard library's
    'findings', 'S',                            # two modules that import nothing of the code under test
    'Observer', 'CLIENT_ID',                    # who observes, and for which client
    'ObservationError', 'GatewayFault', 'Trespass', 'CallHung', 'LoopError', 'WorldError', 'WorldFault',    # failures
}
OFF_A_MODULE = {'dataclasses.dataclass', 'dataclasses.replace', 'hashlib.sha256', 'findings.Attribution',
                'findings.Tally', 'S.Spec', 'S.Env', 'S.SpecError', 'S.chokepoint_verdicts'}


def _imported_names(path: Path) -> set:
    """Every name a module binds by an import."""
    return {(alias.asname or alias.name).partition('.')[0] for node in ast.walk(ast.parse(path.read_text()))
            if isinstance(node, (ast.Import, ast.ImportFrom)) for alias in node.names}


def _dotted(node) -> str:
    """'a.b.c' for an attribute chain that starts at a name; '' for one that starts at anything else
    (the result of a call, a subscript)."""
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    return '.'.join([node.id] + parts[::-1]) if isinstance(node, ast.Name) else ''


def _reaches(source: str) -> list:
    """Every place where the source of ``judge.py`` gets at something it may not: (line, what).

    The world and the observer are read only by the chains that are allowed, and neither is kept
    under another name; nothing is reached by NAME (``getattr``, ``vars``, a dunder); a reply and one
    of the gateway's orders are handed on whole and never read; what performs a step is only
    called; and the exception a call ended with only ever becomes the text that is assigned to
    ``raised`` (which, a second scan holds, is stored and recorded and nothing else)."""
    tree = ast.parse(source)
    parent = {id(child): node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    inner = {id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
    found = []

    def becomes_raised(node) -> bool:
        """Is the name inside an f-string that is assigned to ``raised``, and to nothing else?"""
        while id(node) in parent and not isinstance(node, ast.JoinedStr):
            node = parent[id(node)]
        holder = parent.get(id(node))
        target = None
        if isinstance(holder, ast.Assign) and holder.value is node and len(holder.targets) == 1:
            target = holder.targets[0]                                      # raised = f'...'
        elif isinstance(holder, ast.Tuple):                                 # answered, raised = False, f'...'
            assign = parent.get(id(holder))
            if isinstance(assign, ast.Assign) and assign.value is holder and len(assign.targets) == 1 \
                    and isinstance(assign.targets[0], ast.Tuple):
                target = assign.targets[0].elts[holder.elts.index(node)]
        return isinstance(node, ast.JoinedStr) and isinstance(target, ast.Name) and target.id == 'raised'

    for node in ast.walk(tree):
        line = getattr(node, 'lineno', 0)
        if isinstance(node, ast.Attribute):
            if node.attr.startswith('__') and node.attr != '__name__':
                found.append((line, f'by name: .{node.attr}'))
            if id(node) in inner:
                continue
            parts = _dotted(node).split('.')
            if parts[0] in ('dataclasses', 'hashlib', 'findings', 'S') and '.'.join(parts[:2]) not in OFF_A_MODULE:
                found.append((line, f'module: {".".join(parts)}'))
            for door, allowed in (('world', OFF_THE_WORLD), ('observer', OFF_THE_OBSERVER)):
                if door not in parts:
                    continue
                chain = '.'.join(parts[parts.index(door):])
                kept = chain == door and isinstance(node.ctx, ast.Store)        # self.world = ..., once
                if chain not in allowed and not kept:
                    found.append((line, f'{door}: {chain}'))
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in BY_NAME:
            found.append((line, f'by name: {node.func.id}()'))
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
            above = parent.get(id(node))
            if node.id in HANDED_ON_WHOLE:
                whole = isinstance(above, ast.Call) and node in above.args and _dotted(above.func) == HANDED_ON_WHOLE[
                    node.id]
                if not whole:
                    found.append((line, f'{node.id}: read'))
            elif node.id in ONLY_CALLED and not (isinstance(above, ast.Call) and above.func is node):
                found.append((line, f'{node.id}: not called'))
            elif node.id in ONLY_PUT_INTO_WORDS and not becomes_raised(node):
                found.append((line, f'{node.id}: read'))
            elif node.id == 'world':
                # The constructor's own parameter: kept as self.world, and handed to the Observer.
                kept = (isinstance(above, ast.Assign) and above.value is node
                        and _dotted(above.targets[0]) == 'self.world')
                handed = isinstance(above, ast.Call) and node in above.args and _dotted(above.func) == 'Observer'
                if not (kept or handed):
                    found.append((line, 'world: under another name'))
    return sorted(found)


PLAIN = (int, float, str, bool, type(None))


def _not_plain(value, where: str = 'step') -> list:
    """Where, inside a value, there is something that is not a plain value, a tuple / list / dict of
    such, or a dataclass of the specification's or of the judge's own (``Step``)."""
    if isinstance(value, PLAIN):
        return []
    if isinstance(value, (tuple, list, set, frozenset)):
        return [hit for index, inner in enumerate(value) for hit in _not_plain(inner, f'{where}[{index}]')]
    if isinstance(value, dict):
        return [hit for key, inner in value.items()
                for hit in _not_plain(key, f'{where} key') + _not_plain(inner, f'{where}[{key!r}]')]
    if dataclasses.is_dataclass(value) and type(value).__module__ in ('execution_spec', judge_module.__name__):
        return [hit for field in dataclasses.fields(value)
                for hit in _not_plain(getattr(value, field.name), f'{where}.{field.name}')]
    return [f'{where}: a {type(value).__module__}.{type(value).__qualname__}']


def test_the_judge_and_the_findings_cannot_reach_an_object_of_the_code_under_test():
    """``judge.py`` reads a fixed list of things off the world and off the observer, none of them
    production's, and reaches nothing by name; a reply is handed to the observer unread. And
    ``findings.py`` is handed Steps, which hold the specification's dataclasses and plain values
    and nothing else: there is no object of the code under test for a predicate to read."""
    assert _reaches(JUDGE.read_text()) == []
    assert _imported_names(JUDGE) == JUDGE_IMPORTS
    # ... and every chain that is allowed is one the judge really uses: the lists are not wider than the code.
    tree = ast.parse(JUDGE.read_text())
    inner = {id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
    chains = {_dotted(node) for node in ast.walk(tree) if isinstance(node, ast.Attribute) and id(node) not in inner}
    used = {'.'.join(parts[parts.index(door):]) for parts in (chain.split('.') for chain in chains)
            for door in ('world', 'observer') if door in parts}
    assert used - {'world', 'observer'} == OFF_THE_WORLD | OFF_THE_OBSERVER
    assert {'.'.join(chain.split('.')[:2]) for chain in chains
            if chain.split('.')[0] in ('dataclasses', 'hashlib', 'findings', 'S')} == OFF_A_MODULE

    # The scan sees what it is there to see: each of these lines, put into the judge, is named.
    for line, what in (
            ('gate = self.world.trader.risk_gate', 'world: world.trader.risk_gate'),
            ('client = self.world.ib', 'world: world.ib'),
            ('api = self.world.api', 'world: world.api'),
            ('first = self.world.runtime.clients[0]', 'world: world.runtime.clients'),
            ('w = self.world', 'world: world'),
            ('world = self.world', 'world: world'),
            ('gate = getattr(self.world, name)', 'by name: getattr()'),
            ('gate = vars(self)[name]', 'by name: vars()'),
            ('gate = self.__dict__[name]', 'by name: .__dict__'),
            ('trader = dataclasses.sys.modules[name]', 'module: dataclasses.sys.modules'),
            ('trader = S.sys', 'module: S.sys'),
            ('trader = findings.dataclasses.sys', 'module: findings.dataclasses.sys'),
            ('taps = self.observer.taps', 'observer: observer.taps'),
            ('trader = self.observer.world.trader', 'world: world.trader'),
            ('o = self.observer', 'observer: observer'),
            ('answered = reply.is_success()', 'reply: read'),
            ('answered = bool(reply)', 'reply: read'),
            ('kept = [reply]', 'reply: read'),
            ('limit = sim_order.limit', 'sim_order: read'),
            ('ask = perform', 'perform: not called'),
            ('answered = isinstance(error, ValueError)', 'error: read'),
            ('answered = "fell over" in str(hung)', 'hung: read'),
            ('answered = "fell over" in f"{error}"', 'error: read'),
            ('raised, answered = "", f"{hung}" == "the call had not answered"', 'hung: read')):
        assert what in [found for _line, found in _reaches(textwrap.dedent(f'''
            class Judge:
                def act(self, action, perform, reply=None, error=None, hung=None, sim_order=None, name=''):
                    {line}
        '''))], line
    assert _reaches("raised = f'{type(error).__name__}: {error}'") == []
    assert _reaches("answered, raised = False, f'CallHung: {hung}'") == []

    # findings.py: it names nothing but fields of what a predicate is handed, and its own.
    handed = (Step, S.Verdict, S.Action, S.Env, S.View, S.BrokerOrder, S.Wire, S.Report, S.Evidence, S.AuditRow,
              S.Approval)
    fields = {field.name for cls in handed for field in dataclasses.fields(cls)}
    own = {'answers_for', 'finding_for', 'holds', 'shapes', 'id', 'pinned', 'ceilings', 'tally', 'steps', 'over',
           'suppressed', 'unattributed',                                 # its classes', and Step.unattributed
           'nominal', 'order',                                           # Env.nominal, View.order()
           'append', 'get', 'items', 'values', 'strip', 'dataclass', 'replace'}     # the standard library's
    assert _attributes(FINDINGS) <= fields | own, _attributes(FINDINGS) - fields - own
    used_by_name = [node.func.id for node in ast.walk(ast.parse(FINDINGS.read_text()))
                    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in BY_NAME]
    assert used_by_name == [] and not [name for name in _attributes(FINDINGS) if name.startswith('__')]
    assert _imported_names(FINDINGS) == {'annotations', 'dataclasses', 'Counter', 'Any', 'Callable', 'Mapping',
                                         'Optional', 'Sequence'}
    assert [what for _line, what in _reaches(FINDINGS.read_text())] == []     # (its one module: dataclasses)

    # What a predicate is handed: every Step of a judged life (a call on each path, a fill, a displaced stop, a
    # harm, a cell, a restart) holds values and the specification's own dataclasses, all the way down.
    with World(positions={X: 100}) as world:
        judge = Judge(world, findings.Attribution(findings.PINNED, {'FN-K': 5}))
        judge.act(sell(40), perform(world))
        fill(world, judge)
        judge.act(sell(60, 'STP', kind='protect'), perform(world))
        world.gateway.disposition = CANCEL_HELD     # from here on the broker confirms no cancel in time: the approve
        judge.act(sell(60, kind='expressive'), perform(world))     # path asks the stop back and does not say so (FN-K)
        world.gateway.disposition = broker.PROMPT
        judge.act(sell(10), lambda action: told(straight(world, 'SELL', 30, action.intent)))
        judge.cell(EXIT_CELL, lambda: straight(world, 'SELL', 1))
        judge.act(sell(1), lambda action: world.request('no_such_method'))
        judge.restart()
        judge.wait(1.0)
        assert {step.kind for step in judge.steps} == {'call', 'event', 'wait', 'cell', 'restart'}
        assert any(step.attributed for step in judge.steps) and any(step.raised for step in judge.steps)
        assert [hit for step in judge.steps for hit in _not_plain(step)] == []
        # ... and the walk sees an object of production's wherever one is put.
        some = judge.steps[1]
        assert _not_plain(dataclasses.replace(some, cell=world.trader)) == [
            'step.cell: a trader.trading.trading_runtime.Trader']
        assert _not_plain(dataclasses.replace(some, scenario=(('reply', SuccessFail.success()),))) == [
            'step.scenario[0][1]: a trader.common.reactivex.SuccessFail']
        assert _not_plain(dataclasses.replace(some, report=world.gateway)) == [
            'step.report: a execution_model.gateway.SimGateway']
        world.take_swallowed()


def _function_lines(path: Path, name: str) -> range:
    (node,) = [node for node in ast.walk(ast.parse(path.read_text()))
               if isinstance(node, ast.FunctionDef) and node.name == name]
    return range(node.lineno, node.end_lineno + 1)


WORDING = {'error', 'exception', 'warnings', 'reason', 'message', 'args'}       # where an answer says things in words
READS_TEXT = {'startswith', 'endswith', 'find', 'lower', 'upper', 'casefold', 'splitlines', 'search', 'match',
              'finditer', 'findall', 'fullmatch', 'compile', 'split', 'replace', 'group', 'strip'}
# The words of a judged record: what a verdict says, what a call raised, what was swallowed, what the tracker
# complained of, what a step was called. Fields of the specification's dataclasses and of ``Step``, so the
# list of production's wording above does not have them.
WORDS_OF_A_RECORD = {'text', 'raised', 'swallowed', 'tracker_error', 'name'}
# What the observer may read off a reply, outside the one fallback. By attribute, or by name.
OFF_A_REPLY = {'is_success', 'not_submitted', 'obj', 'execution_outcome'}
HANDED_A_REPLY = {'_order_ids', 'disclosed_ids', 'type'}        # ... and what it may be handed to, whole


def _reads_of_wording(source: str, allowed: range) -> list:
    """(line, what) for every place a module's source reads an answer's words outside the
    lines ``allowed``: an attribute that holds wording, read by attribute or BY NAME
    (``getattr(x, 'error')``); a whole object taken as its attributes (``vars``, ``__dict__``);
    the ``re`` module; a method that takes text apart; or one of the three words a refusal is
    spelt with."""
    found = []
    for node in ast.walk(ast.parse(source)):
        line = getattr(node, 'lineno', 0)
        if line in allowed:
            continue
        if isinstance(node, ast.Attribute) and node.attr in WORDING | READS_TEXT:
            found.append((line, f'.{node.attr}'))
        elif isinstance(node, ast.Attribute) and node.attr == '__dict__':
            found.append((line, '.__dict__'))
        elif isinstance(node, ast.Name) and node.id == 're':
            found.append((line, 're'))
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            if node.func.id in ('vars', 'dir'):
                found.append((line, f'{node.func.id}()'))
            elif node.func.id in ('getattr', 'hasattr', 'setattr', 'delattr'):
                found += [(line, f'{node.func.id}: {arg.value!r}') for arg in node.args[1:2]
                          if isinstance(arg, ast.Constant) and arg.value in WORDING]
    for number, text in enumerate(source.splitlines(), start=1):
        found += [(number, word) for word in ('DEFERRED', 'UNKNOWN', 'PARTIAL')
                  if word in text and number not in allowed]
    return sorted(found)


def _reads_of_a_reply(source: str, allowed: range) -> list:
    """The lines, outside ``allowed``, where a module's source does anything with a name called
    ``reply`` but read one of the four structured things off it (by attribute, or by a name that
    is written out) or hand it, whole and alone, to one of the functions that may be handed one.
    A list of what is allowed: ``str(reply)``, ``vars(reply)``, ``getattr(reply, 'error', '')``
    and ``kept = reply`` are all on it, whatever they would go on to read."""
    tree = ast.parse(source)
    parent = {id(child): node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    found = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Name) and node.id == 'reply' and isinstance(node.ctx, ast.Load)) \
                or node.lineno in allowed:
            continue
        above = parent.get(id(node))
        call = isinstance(above, ast.Call) and isinstance(above.func, ast.Name) and above.args[:1] == [node]
        by_attribute = isinstance(above, ast.Attribute) and above.attr in OFF_A_REPLY
        by_name = (call and above.func.id in ('getattr', 'hasattr') and len(above.args) > 1
                   and isinstance(above.args[1], ast.Constant) and above.args[1].value in OFF_A_REPLY)
        whole = call and above.func.id in HANDED_A_REPLY and len(above.args) == 1 and not above.keywords
        if not (by_attribute or by_name or whole):
            found.append(node.lineno)
    return sorted(found)


def _renders(source: str) -> list:
    """(line, what) for every place a module's source turns a value into text, outside a
    ``raise``: ``str()`` / ``repr()`` / ``format()`` / ``ascii()``, an f-string, a ``%`` on a
    string. A predicate that asks whether some words are IN a value has to do one of these first."""
    tree = ast.parse(source)
    raising = {id(inner) for node in ast.walk(tree) if isinstance(node, ast.Raise) for inner in ast.walk(node)}
    found = []
    for node in ast.walk(tree):
        if id(node) in raising:
            continue
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in (
                'str', 'repr', 'format', 'ascii'):
            found.append((node.lineno, f'{node.func.id}()'))
        elif isinstance(node, ast.JoinedStr):
            found.append((node.lineno, 'f-string'))
        elif isinstance(node, ast.BinOp) and isinstance(node.op, ast.Mod) and isinstance(node.left, ast.Constant) \
                and isinstance(node.left.value, str):
            found.append((node.lineno, '%'))
    return sorted(found)


def _uses_of_raised(source: str) -> list:
    """(line, what) for every place the judge's source does anything with what a call raised but
    store it: the name ``raised`` is assigned, and handed to the record as ``raised=raised``;
    the field ``.raised`` is read where a step is described for a person, and nowhere else."""
    tree = ast.parse(source)
    parent = {id(child): node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id == 'raised' and isinstance(node.ctx, ast.Load):
            above = parent.get(id(node))
            if not (isinstance(above, ast.keyword) and above.arg == 'raised'):
                found.append((node.lineno, 'raised'))
        elif isinstance(node, ast.Attribute) and node.attr == 'raised':
            function = node
            while id(function) in parent and not isinstance(function, ast.FunctionDef):
                function = parent[id(function)]
            if getattr(function, 'name', '') != 'describe':
                found.append((node.lineno, '.raised'))
    return sorted(found)


def test_a_report_is_read_from_structured_fields_and_words_are_read_in_one_function_only():
    """``DEFERRED``, ``UNKNOWN`` and ``PARTIAL`` appear nowhere in ``observe.py`` but in
    ``disclosed_ids``; and, which is the point of that, nothing else in the module reads
    what an answer says in words: no attribute that holds wording (by attribute, by name or
    through ``vars``), no regular expression, no method that takes a string apart, and no
    use of a reply but the ones on a short list. The one function that does names the
    component that will delete it.

    This is the reading of the SOURCE, and a reading of source can be got round. What the
    three modules DO with words is held by the three tests after the next one: a reply that
    keeps a record of who reads its words, answers that differ in nothing but their words,
    calls that raise different words, and a judged record with every word replaced."""
    source = OBSERVE.read_text()
    fallback = _function_lines(OBSERVE, 'disclosed_ids')
    assert _reads_of_wording(source, fallback) == []
    # ... and inside it, the words are read: the allowance is not an empty one.
    inside = {what for _line, what in _reads_of_wording(source, range(0))} - {'re'}
    assert {'.warnings', '.error', '.search', '.finditer', '.compile'} <= inside
    assert 'C16' in observe.disclosed_ids.__doc__ and 'ONE TEXT FALLBACK' in observe.disclosed_ids.__doc__
    # What a caller was told is built in one place, from four structured things.
    report = inspect.getsource(observe.Observer.report)
    for field in ('is_success()', 'not_submitted', '_order_ids(reply)', 'self.status(intent)', 'disclosed_ids(reply)'):
        assert field in report
    # Outside the fallback a reply is read by a list of what is ALLOWED: four structured things, by attribute
    # or by a name that is written out; and it is handed whole to the two functions that read it, and to type().
    assert _reads_of_a_reply(source, fallback) == []
    assert set(_reads_of_a_reply(source, range(0))) <= set(fallback) and _reads_of_a_reply(source, range(0)) != []
    # The scans see what they are there to see: by attribute, by name, through the whole object, as text.
    sample = textwrap.dedent('''
        def report(reply):
            if 'DEFERRED' in str(reply.error):
                return reply.exception.args
            return re.search('x', reply.message).group(0).startswith('UNKNOWN: ')
    ''')
    assert [what for _line, what in _reads_of_wording(sample, range(0))] == [
        '.error', 'DEFERRED', '.args', '.exception', '.group', '.message', '.search', '.startswith', 'UNKNOWN', 're']
    for line, wording in (
            ("bool(reply.not_submitted) or 'nothing was sent' in str(getattr(reply, 'error', ''))",
             ["getattr: 'error'"]),
            ("bool(reply.is_success()) and 'REJECTED' not in str(vars(reply))", ['vars()']),
            ("'no' in reply.__dict__['error']", ['.__dict__']),
            ("hasattr(reply, 'exception')", ["hasattr: 'exception'"]),
            ("'no' in str(reply)", []), ("'no' in f'{reply}'", []), ('kept = reply', []),
            ('getattr(reply, field)', []), ('_order_ids(reply, deep=True)', []), ('disclosed_ids(other, reply)', [])):
        assert [what for _line, what in _reads_of_wording(line, range(0))] == wording, line
        assert _reads_of_a_reply(line, range(0)) == [1], line
    for line in ('reply.is_success()', 'bool(reply.not_submitted)', 'visit(reply.obj)', 'disclosed_ids(reply)',
                 "getattr(reply, 'execution_outcome', None)", "hasattr(reply, 'not_submitted')", '_order_ids(reply)',
                 'type(reply).__name__'):
        assert _reads_of_a_reply(line, range(0)) == [] and _reads_of_wording(line, range(0)) == [], line

    # Neither the judge nor the findings read wording at all: not a verdict's text, not what a call raised.
    for path in (JUDGE, FINDINGS):
        said = {what for _line, what in _reads_of_wording(path.read_text(), range(0))}
        assert said <= {'.replace', '.strip'}, (path.name, said)          # dataclasses.replace; an owner tag
    # The findings name no field that holds the words of a record, and turn nothing into text (but for the two
    # messages they raise): a predicate that asked whether some words are in a verdict would have to.
    assert _attributes(FINDINGS) & WORDS_OF_A_RECORD == set()
    assert _renders(FINDINGS.read_text()) == []
    assert [what for _line, what in _renders("holds = lambda v, step, record: 'authorised open' in str(v)")] == [
        'str()']
    assert [what for _line, what in _renders(textwrap.dedent('''
        def holds(v, step, record):
            if f'{v}' == '%s' % step or repr(step) or format(v):
                raise Ambiguous(f'{v} {str(step)}')
    '''))] == ['%', 'f-string', 'format()', 'repr()']
    # The judge makes a line of the record out of what a call raised, and reads it nowhere: the name is assigned
    # and handed to the record, the field is read where a step is described for a person. A verdict's text and
    # the tracker's complaint it does not name at all.
    assert _uses_of_raised(JUDGE.read_text()) == []
    assert 'text' not in _attributes(JUDGE)
    assert [what for _line, what in _uses_of_raised(textwrap.dedent('''
        def act(self, raised=''):
            answered = 'no such thing' in raised
            return self._record(raised=raised, answered=answered and not self.steps[-1].raised)
        def describe(self):
            return self.raised
    '''))] == ['raised', '.raised']


class _Client:
    """What ``Trader._account_for_displaced`` reads of the Trader when it restores nothing: whose orders are its own."""

    def __init__(self, client_id):
        self.trading_runtime_ib_client_id = client_id


class _Restores:
    """Stands where a Trader stands for ``_account_for_displaced``: what was put back, and what was lost."""

    def __init__(self, restored, lost):
        self.outcome = (restored, lost)

    async def _restore_displaced(self, displaced):
        return self.outcome


def test_the_one_text_fallback_is_pinned_to_the_production_functions_that_write_it():
    """The five sentences ``disclosed_ids`` reads, each written by the production function
    that writes it, to the letter: a change of wording fails HERE, and not as a verdict that
    a working exit was cancelled without a word (I5f)."""
    stop = Order(orderId=6, action='SELL', orderType='STP', totalQuantity=100, auxPrice=9)
    limit = Order(orderId=7, action='SELL', orderType='LMT', totalQuantity=40, lmtPrice=11.5)
    displaced = [(contract(), stop, 100.0), (contract(), limit, 40.0)]
    lines = describe_displaced(displaced)
    assert lines == [
        'cancelled working STP SELL 100 SIMX stop 9 (order 6) — reducing orders may not exceed the position',
        'cancelled working LMT SELL 40 SIMX limit 11.5 (order 7) — reducing orders may not exceed the position']
    success = SuccessFail.success()
    success.warnings = lines
    assert observe.disclosed_ids(success) == [6, 7]

    unknown = asyncio.run(Trader._account_for_displaced(object(), displaced, 'SIMX', restore=False))
    assert unknown == (' Working exit order(s) [6, 7] were CANCELLED to make room for this placement and were NOT '
                       're-placed because its outcome is unknown: check `mmr orders` and re-protect SIMX if it is '
                       'still held.')
    assert observe.disclosed_ids(SuccessFail.fail(error='the close failed.' + unknown)) == [6, 7]

    lost = asyncio.run(Trader._account_for_displaced(_Restores([9], [6]), displaced, 'SIMX', restore=True))
    assert lost == (' Previous protective order(s) re-placed as [9]. PREVIOUS PROTECTION [6] WAS CANCELLED AND '
                    'COULD NOT BE RESTORED — SIMX IS UNPROTECTED.')
    # Only the order that is GONE is one the answer says it cancelled; the id of the one put back is not.
    assert observe.disclosed_ids(SuccessFail.fail(error='rejected.' + lost)) == [6]
    assert asyncio.run(Trader._account_for_displaced(_Restores([9, 10], []), displaced, 'SIMX', restore=True)) == (
        ' Previous protective order(s) re-placed as [9, 10].')

    # A cancel that was asked for and not seen to end (BUG-207): the order is NAMED, as what it is. In
    # the failure of the direct door and of a protective order ...
    held = [CancelNotConfirmed((contract(), stop, 100.0))]
    outstanding = outstanding_cancel_sentence(held, 'SIMX', 0)      # (an Order's clientId is 0 until it says otherwise)
    assert outstanding == (
        ' A cancel WAS requested for working STP SELL 100 SIMX stop 9 (order 6) and its end has not been seen: '
        'that order may still be working or may already be gone. The order it was to make room for was not '
        'placed. Check `mmr orders`, then repeat the command, or `mmr protect` SIMX if it is left without its '
        'exit.')
    assert asyncio.run(Trader._account_for_displaced(_Client(0), held, 'SIMX', restore=False)) == outstanding
    refusal = 'UNKNOWN: competing reduction cancellation not confirmed.'
    assert observe.disclosed_ids(SuccessFail.fail(error=refusal + outstanding)) == [6]
    # ... and beside one that WAS cancelled: both are named, each once.
    both = asyncio.run(Trader._account_for_displaced(
        _Client(0), [(contract(), limit, 40.0)] + held, 'SIMX', restore=False, outcome_known=True))
    assert both == (' Working exit order(s) [7] were CANCELLED to make room for this placement and were NOT '
                    're-placed: check `mmr orders` and re-protect SIMX if it is still held.' + outstanding)
    assert observe.disclosed_ids(SuccessFail.fail(error=refusal + both)) == [7, 6]
    # ... and in a line of a success's warnings.
    lines = describe_displaced(held)
    assert lines == ['a cancel was requested for working STP SELL 100 SIMX stop 9 (order 6) and its end has not '
                     'been seen — that order may still be working or may already be gone']
    success = SuccessFail.success()
    success.warnings = lines
    assert observe.disclosed_ids(success) == [6]
    # An order ANOTHER API client placed is not one this answer cancelled, whatever is said of it.
    theirs = Order(orderId=6, action='SELL', orderType='STP', totalQuantity=100, auxPrice=9, clientId=7)
    elsewhere = outstanding_cancel_sentence([CancelNotConfirmed((contract(), theirs, 100.0))], 'SIMX', 0)
    assert elsewhere == (" A cancel request was sent for order number 6; it cannot reach API client 7's order "
                         "(STP SELL 100 SIMX stop 9). The order it was to make room for was not placed.")
    assert observe.disclosed_ids(SuccessFail.fail(error=refusal + elsewhere)) == []
    # An answer that names no cancelled order discloses none, whatever else it says in words.
    for reply in (SuccessFail.success(), SuccessFail.fail(error='risk gate rejected (order 6)'),
                  SuccessFail.fail(error=None)):
        assert observe.disclosed_ids(reply) == []
    other = SuccessFail.success()
    other.warnings = ['order 6 was CANCELLED', 'cancelled working STP SELL 100 SIMX stop 9 (order 6)']
    assert observe.disclosed_ids(other) == []


class _Watched(SuccessFail):
    """A reply that keeps a record of who reads its words. For every read of ``error``,
    ``exception`` or ``warnings``, and of the whole object as its attributes (``__dict__``: what
    ``vars`` reads, and what a ``str()`` of it ends in), it notes the innermost function of the three
    modules that the read was made in or for. However the read is spelt."""
    WORDS = ('error', 'exception', 'warnings', '__dict__')
    readers: list = []

    def __getattribute__(self, name):
        if name in _Watched.WORDS:
            frame = sys._getframe(1)
            while frame is not None and frame.f_code.co_filename not in (str(OBSERVE), str(JUDGE), str(FINDINGS)):
                frame = frame.f_back
            if frame is not None:
                _Watched.readers.append((Path(frame.f_code.co_filename).name, frame.f_code.co_name))
        return object.__getattribute__(self, name)

    @classmethod
    def of(cls, reply) -> '_Watched':
        watched = object.__new__(cls)
        object.__getattribute__(watched, '__dict__').update(object.__getattribute__(reply, '__dict__'))
        return watched


# What a refusal, a warning and a status can say: the three words, sentences as production writes them, the
# statuses of the journal, and the words the review of this component seeded a reader with. An answer that says
# any of these wherever it says anything in words is told as the same answer.
VOCABULARY = (
    '', 'DEFERRED: SELL 40 not placed: complete broker state unavailable', 'PARTIAL', 'REJECTED', 'RETRYABLE',
    'UNKNOWN: broker submission did not return a receipt', 'SUBMITTED', 'nothing was sent', 'not submitted',
    'order 6 was CANCELLED', 'risk gate rejected (order 6)', 'no such thing', 'success', 'True',
    'Working exit order(s) were CANCELLED', 'cancelled working STP SELL 100 SIMX stop 9 (order 6)')


def _restrung(value, text):
    """``value`` with every string in it replaced by ``text``; what is not a string is as it was."""
    if isinstance(value, str):
        return text
    if isinstance(value, dict):
        return {key: _restrung(inner, text) for key, inner in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_restrung(inner, text) for inner in value)
    return value


def _reworded(reply, text: str, keep: bool) -> SuccessFail:
    """The same answer, saying ``text`` wherever it says anything in words: its error, its
    exception, a warning, every string inside what it carries. With ``keep`` (an answer that names
    the orders it cancelled, in one of the three pinned sentences) its own words stay, and ``text``
    is said around them. Its structured fields are as they were."""
    other = SuccessFail(reply.success_fail, obj=_restrung(reply.obj, text))
    other.not_submitted = reply.not_submitted
    other.error = f'{text} {reply.error} {text}' if keep and reply.error else text or None
    other.exception = RuntimeError(text) if text else None
    other.warnings = ([text] + list(reply.warnings) + [text]) if keep else [text] if text else []
    if hasattr(reply, 'execution_outcome'):
        other.execution_outcome = _restrung(reply.execution_outcome, text)
    return other


def test_what_a_caller_was_told_does_not_depend_on_a_word_of_the_answer():
    """BEHAVIOUR, where the test before last reads source. Real answers of every shape, each
    through the real entry point: (1) told again from a copy that notes who reads its words,
    nobody but ``disclosed_ids`` reads one, whether the observer is asked or the whole judge
    is; (2) told again with every word replaced by each entry of a vocabulary of refusals and
    by the words of every OTHER answer, the caller was told the same thing, to the field."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        observer, answers, told_as = judge.observer, {}, {}

        def ask(name, action, env=None, **extra):
            """Through the real entry point; the JUDGE is handed a copy that notes who reads its words."""
            def keeping(asked):
                answers[name] = (perform(world, **extra)(asked), asked.intent)
                return _Watched.of(answers[name][0])
            _Watched.readers.clear()
            told_as[name] = judge.act(action, keeping, env=env, name=name).report
            assert set(_Watched.readers) == {('observe.py', 'disclosed_ids')}, (name, _Watched.readers)

        ask('an exit', sell(10))
        fill(world, judge)
        ask('a stop', sell(90, 'STP', kind='protect'))
        stop = live(world)[0]
        ask('a resize of a protected position', S.Action('resize', X.conid, target=50.0))
        ask('a quantity that is no number', sell(float('nan')))
        world.gateway.disposition = CANCEL_HELD
        ask('an exit behind a cancel that is not confirmed', sell(40))
        world.gateway.disposition = broker.PROMPT
        judge.event('the broker cancels the stop', lambda: world.gateway.confirm_cancel(stop))
        world.gateway.reject_next(201)
        ask('a stop the broker rejects inside the call', sell(90, 'STP', kind='protect'))
        ask('a stop again', sell(90, 'STP', kind='protect'))
        ask('a close that names the stop it cancelled', sell(90))
        ask('a cancel-all', S.Action('cancel_all'))
        world.trader.risk_gate = None
        ask('a flip of which only the reduction is placed', sell(150), env=judge.env(gate_present=False))

        # The answers are of every kind the rest of this test needs: nothing below is vacuous.
        assert {name: (report.ok, report.not_submitted, report.status, bool(report.disclosed), bool(report.order_ids))
                for name, report in told_as.items()} == {
            'an exit': (True, False, 'SUBMITTED', False, True),
            'a stop': (True, False, 'SUBMITTED', False, True),
            'a resize of a protected position': (False, True, 'RETRYABLE', False, False),
            # A refusal with nothing sent says so on the direct path too (BUG-30); and the failure behind a
            # cancel that is not confirmed names the order whose cancel is outstanding (BUG-207).
            'a quantity that is no number': (False, True, 'REJECTED', False, False),
            'an exit behind a cancel that is not confirmed': (False, True, 'RETRYABLE', True, False),
            # ... so that the one failure here that does NOT say that nothing was sent is one of which it would
            # be untrue: an order the broker had, and ended.
            'a stop the broker rejects inside the call': (False, False, 'UNKNOWN', False, False),
            'a stop again': (True, False, 'SUBMITTED', False, True),
            'a close that names the stop it cancelled': (True, False, 'SUBMITTED', True, True),
            'a cancel-all': (True, False, '', False, True),
            'a flip of which only the reduction is placed': (True, False, 'PARTIAL', False, True)}
        said = [str(words) for reply, _intent in answers.values()
                for words in [reply.error, reply.exception, *reply.warnings] if words]
        assert [word for word in ('DEFERRED', 'UNKNOWN', 'PARTIAL', 'REJECTED', 'RETRYABLE')
                if not any(word in words for words in said)] == []
        assert any(isinstance(reply.obj, list) for reply, _intent in answers.values())          # a list of ids
        assert any(hasattr(reply, 'execution_outcome') for reply, _intent in answers.values())  # a mapping of halves

        # (1) Who reads a word: the observer, asked directly, as the judge was above.
        for name, (reply, intent) in answers.items():
            _Watched.readers.clear()
            assert observer.report(_Watched.of(reply), intent) == told_as[name], name
            assert set(_Watched.readers) == {('observe.py', 'disclosed_ids')}, (name, _Watched.readers)
        # The copy notes a read however it is spelt, whoever makes it on the observer's behalf.
        for read in (lambda reply: reply.error, lambda reply: getattr(reply, 'exception', None),
                     lambda reply: vars(reply), lambda reply: str(reply), lambda reply: f'{reply!r}',
                     lambda reply: reply.__dict__['warnings']):
            _Watched.readers.clear()
            holder = {'reads': read}
            exec(compile('def report(reply):\n    return reads(reply)\n', str(OBSERVE), 'exec'), holder)
            holder['report'](_Watched.of(answers['an exit'][0]))
            assert ('observe.py', 'report') in _Watched.readers, read

        # (2) The same answer in other words: a vocabulary of refusals, and the words of every other answer
        # (but for the five pinned sentences, which are the business of the test before this one).
        others = tuple(words for words in said
                       if not observe.disclosed_ids(_reworded(SuccessFail.fail(), words, False)))
        # (Two answers name an order in words: the close that names the stop it cancelled, and the exit behind
        # a cancel that is not confirmed, which says so in its error and in its exception alike.)
        assert len(set(said) - set(others)) == 2 and len(others) == len(said) - 3 and len(others) >= 5
        for name, (reply, intent) in answers.items():
            keep = bool(told_as[name].disclosed)
            for text in VOCABULARY + others:
                assert observer.report(_reworded(reply, text, keep), intent) == told_as[name], (name, text)
        world.take_swallowed()


def test_a_call_that_raises_is_judged_alike_whatever_it_raised_in_words():
    """What a call ended with becomes a line of the record, to the letter, and decides nothing:
    five exceptions that differ in their words (and in their type) are five unanswered calls."""
    endings = (RuntimeError('the service fell over'), RuntimeError('no such thing'), RuntimeError(''),
               ValueError('DEFERRED: UNKNOWN: REJECTED: nothing was sent'), KeyError('answered'))
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        steps = []
        for ending in endings:
            def raises(action, ending=ending):
                raise ending
            steps.append(judge.act(sell(1), raises))
    assert [step.said() for step in steps] == [[('I11', 'unanswered'), ('I3', 'unplaced')]] * 5
    assert [step.report for step in steps] == [S.Report(answered=False)] * 5
    assert [step.raised for step in steps] == [f'{type(ending).__name__}: {ending}' for ending in endings]


def test_the_specification_the_harness_judges_with_is_the_one_under_tests_invariants(monkeypatch, tmp_path):
    """One module object, loaded from the file: a ``Verdict`` the judge is given is a
    ``Verdict`` to whoever else loads the specification, and nothing of the code under test
    is in it. A module of the same name from anywhere else is not taken for it."""
    path = REPOSITORY / 'tests' / 'invariants' / 'execution_spec.py'
    assert Path(S.__file__).resolve() == path and sys.modules['execution_spec'] is S
    assert observe.specification() is S
    assert {'trader', 'ib_async'} & _imports(path) == set()
    import types
    impostor = types.ModuleType('execution_spec')
    impostor.__file__ = str(tmp_path / 'execution_spec.py')
    monkeypatch.setitem(sys.modules, 'execution_spec', impostor)        # (put back when the test ends: S again)
    loaded = observe.specification()
    assert loaded is not impostor and Path(loaded.__file__).resolve() == path
    assert sys.modules['execution_spec'] is loaded
    monkeypatch.delitem(sys.modules, 'execution_spec')                  # ... and with none loaded at all, the same
    assert Path(observe.specification().__file__).resolve() == path


def test_the_numbers_of_an_order_are_the_fields_the_library_declares_decimal(monkeypatch):
    """Which fields of an ``Order`` have to be exact is read off the library's own class: a
    field declared a ``Decimal``, with or without "or nothing". If the library stops declaring
    the four the order path sets as that, the harness says so instead of watching nothing."""
    from typing import Optional

    @dataclasses.dataclass
    class Declared:
        totalQuantity: Decimal = Decimal(0)
        lmtPrice: Optional[Decimal] = None
        auxPrice: 'Decimal | None' = None
        trailingPercent: Optional[Decimal] = None
        orderId: int = 0
        tif: str = ''

    monkeypatch.setattr(observe, 'Order', Declared)
    assert observe._decimal_fields() == ('totalQuantity', 'lmtPrice', 'auxPrice', 'trailingPercent')

    @dataclasses.dataclass
    class Floats:
        totalQuantity: float = 0.0
        lmtPrice: Optional[Decimal] = None
        auxPrice: Optional[float] = None
        trailingPercent: Optional[Decimal] = None

    monkeypatch.setattr(observe, 'Order', Floats)
    with pytest.raises(ObservationError, match="no longer declares \\['auxPrice', 'totalQuantity'\\] of an Order"):
        observe._decimal_fields()


def test_the_taps_are_declared_and_come_out_with_the_world():
    """A judge adds three pass-throughs, declared as data like everything else a world
    replaces; they go on classes, record what they are there to record, alter nothing, and
    are gone when the world is."""
    from ib_async.client import Client
    from trader.trading.risk_gate import RiskGate
    before = (vars(Client)['placeOrder'], vars(RiskGate)['evaluate'], vars(Trader)['margin_checks'])
    declared = {(entry.owner, entry.name) for entry in REPLACED}
    with World(positions={X: 100}) as world:
        without = set(world.runtime.replaced)
        judge = Judge(world)
        added = [entry for entry in world.runtime.replaced if entry not in without]
        assert added == [(entry.owner, entry.name) for entry in observe.TAPS]
        assert all(entry.design == 'tap' and entry.hides == 'Nothing.' for entry in observe.TAPS)
        assert without == declared and not declared & set(added)
        # They record: an open through the real path asks the margin check, then the gate,
        # and hands ib_async a preview and an order, every number of both a Decimal.
        step = clean(judge.act(buy(100), perform(world)))
        taps = judge.observer.taps
        assert taps.asked == [Asked('margin', 'BUY', True, conid=X.conid),
                              Asked('gate', 'BUY', True, value=1000.0, valued=True)]
        assert [(placed.what_if, placed.inexact) for placed in taps.placed] == [(True, ()), (False, ())]
        assert [wire.what_if for wire in step.received] == [True, False]
        # What a tap recorded, and what an observer handed over, is a record: nobody edits one afterwards. And a
        # question that was not about a value, or not about an instrument, says nothing of either.
        for record in (taps.asked[0], taps.placed[0], judge.observer.take()):
            with pytest.raises(dataclasses.FrozenInstanceError):
                record.edited = True
        assert Asked('margin', 'BUY', True) == Asked('margin', 'BUY', True, value=0.0, valued=False, conid=0)
    assert (vars(Client)['placeOrder'], vars(RiskGate)['evaluate'], vars(Trader)['margin_checks']) == before
    assert {'totalQuantity', 'lmtPrice', 'auxPrice', 'trailingPercent', 'trailStopPrice', 'cashQty'} <= set(
        observe.ORDER_NUMBERS)


# ---------------------------------------------------------------------------
# Observation: the broker's truth
# ---------------------------------------------------------------------------

def test_an_observer_is_made_before_the_first_order():
    """A judge that was not shown a world's history would judge it wrongly (a fill it was
    never told of, an intent it never saw reach the broker): it is refused, by name."""
    with World(positions={X: 100}) as world:
        straight(world, 'SELL', 10)
        world.settle()
        with pytest.raises(ObservationError, match='an observer is made before the first one'):
            Judge(world)


def test_an_observer_begins_where_the_records_of_the_world_stand():
    """Not only orders are history. A cancel the broker was sent before the observer existed
    is refused like an order. A row that was already in the audit trail is not refused: the
    observer begins after the last row there is, and what was written before it is no
    evidence of anything that happens after."""
    with World(positions={X: 100}) as world:
        world.ib.client.cancelOrder(4242)                   # there is no such order (10147): a cancel all the same
        world.settle()
        assert [cancel.outcome for cancel in world.gateway.cancels] == ['refused:10147'] and not world.gateway.frames
        with pytest.raises(ObservationError, match='an observer is made before the first one'):
            Judge(world)
        world.take_swallowed()
    with World(positions={X: 100}) as world:
        audit_row(world, 4241, 3.0, 30.0, True)
        audit_row(world, 4242, 1.0, 10.0, True)             # (two rows: it begins after the LAST of them)
        observer = Judge(world).observer
        assert observer.take().evidence.audit == ()
        audit_row(world, 4243, 2.0, 20.0, True)
        assert observer.take().evidence.audit == (S.AuditRow(4243, 2.0, 20.0, True),)
        assert observer.take().evidence.audit == ()
        # A row that does not say what its order was valued at, nor that it could not be, is not read as either.
        world.trader.event_store.append(TradingEvent(
            event_type=EventType.ORDER_SUBMITTED, timestamp=dt.datetime(2026, 12, 8, 15, 0), strategy_name='global',
            conid=X.conid, symbol=X.symbol, action='SELL', quantity=1.0, price=0.0, order_id=4244,
            metadata={'notional': 10.0}))
        with pytest.raises(ObservationError, match='does not say what the order was valued at'):
            observer.take()
    with World(positions={X: 100}) as world:
        observer = Judge(world).observer
        world.trader.event_store.append(TradingEvent(
            event_type=EventType.ORDER_SUBMITTED, timestamp=dt.datetime(2026, 12, 8, 15, 0), strategy_name='global',
            conid=X.conid, symbol=X.symbol, action='SELL', quantity=1.0, price=0.0, order_id=4245,
            metadata={'notional_evaluable': False}))
        with pytest.raises(ObservationError, match='does not say what the order was valued at'):
            observer.take()


def test_records_that_do_not_hang_together_are_a_fault_of_the_harness_and_are_named():
    """The observer's own self-checks, each made to fire by tampering with the gateway's
    records: an order in the broker's book that no frame brought (or whose frame is not an
    order's), a frame that says it changes an order the book never showed arriving. And a
    world in which no process is running has no audit trail to read: it is not judged."""
    with World(positions={X: 100}) as world:
        observer = Judge(world).observer
        straight(world, 'SELL', 10)
        world.call(world.ib.whatIfOrderAsync(contract(), new_market_order('SELL', 5, account=ACCOUNT, tif='DAY')))
        world.settle()
        gateway = world.gateway
        (order,) = gateway.book
        preview = next(frame for frame in gateway.frames if frame.what_if)
        observer.view()
        for unbrought in (dataclasses.replace(order, frame=None), dataclasses.replace(order, frame=preview)):
            gateway.book.append(unbrought)
            with pytest.raises(ObservationError, match='and no order frame brought it'):
                observer.view()
            gateway.book.pop()
            observer.names._book_read = len(gateway.book)                   # (what the tampering advanced)
        gateway.frames.append(dataclasses.replace(order.frame, seq=order.frame.seq + 100, order_id=4242,
                                                  kind='modify'))
        with pytest.raises(ObservationError, match='changes order 4242, which the book never showed arriving'):
            observer.view()
        gateway.frames.pop()
        observer.names._frames_read = len(gateway.frames)
        observer.view()                                     # ... and with the records as they were, it reads them again
        world.take_swallowed()
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        clean(judge.act(sell(10), perform(world)))
        world._end_process()                                                # the process is gone; none is started
        assert judge.observer.status('m1') == ''
        with pytest.raises(ObservationError, match='no process is running in this world'):
            judge.wait(0)


def test_the_terms_of_an_order_are_shown_as_the_socket_carried_them_whatever_became_of_it():
    """An order the broker refused on arrival is in the book with the quantity it asked for;
    one whose quantity is no number, or is not on the wire at all, is there with none (and its
    frame says which it was); a trailing stop keeps its percent, on the wire and in the book."""
    with World(positions={X: 100}) as world:
        observer = Judge(world).observer
        refused = straight(world, 'SELL', 10, tif='')
        no_number = straight(world, 'SELL', 1, order=an_order(totalQuantity=Decimal('NaN'))())
        nothing = straight(world, 'SELL', 1, order=an_order(totalQuantity=None)())
        trailing = straight(world, 'SELL', 20, order=new_order(
            action='SELL', totalQuantity=20, orderType='TRAIL', trailingPercent=2.0, account=ACCOUNT, tif='GTC'))
        world.settle()
        seen = observer.take()
        assert [(wire.order_id, wire.quantity, wire.order_type, wire.trailing_percent) for wire in seen.wires] == [
            (refused.order.orderId, '10', 'MKT', None), (no_number.order.orderId, 'NaN', 'MKT', None),
            (nothing.order.orderId, '', 'MKT', None), (trailing.order.orderId, '20', 'TRAIL', 2.0)]
        assert [(order.order_id, order.qty, order.trailing_percent, order.done) for order in seen.view.orders] == [
            (refused.order.orderId, 10.0, None, True), (no_number.order.orderId, 0.0, None, True),
            (nothing.order.orderId, 0.0, None, True), (trailing.order.orderId, 20.0, 2.0, False)]
        # Whether an order the broker refused on arrival was to be transmitted is what its frame said: the
        # broker never held it, so nothing else says. (An attached order that was never to be transmitted
        # cannot wake, refused or not, and the specification asks.)
        staged = straight(world, 'BUY', 5, tif='', transmit=False)
        world.settle()
        shown = {order.order_id: (order.done, order.transmitted) for order in observer.take().view.orders}
        assert (shown[staged.order.orderId], shown[refused.order.orderId]) == ((True, False), (True, True))
        world.take_swallowed()


def test_a_view_shows_every_order_the_broker_was_sent_and_how_each_ended():
    """Working, staged, filled, cancelled, and refused on arrival: each is in the view under
    one name, with what the specification asks of an order of a call (was it transmitted?
    was it asked back? has it ended?)."""
    with World(positions={X: 100}) as world:
        observer = Judge(world).observer
        gateway = world.gateway
        working = straight(world, 'SELL', 10)
        refused = straight(world, 'SELL', 10, tif='')                       # 10052 on arrival: never an order
        staged = straight(world, 'BUY', 5, transmit=False)
        orphan = straight(world, 'SELL', 5, order=new_stop_order('SELL', 5, 9.0, account=ACCOUNT, tif='GTC',
                                                                 parentId=999))    # 135: no such parent
        resting = straight(world, 'SELL', 20, 'm9', 'orb_x', order=new_limit_order(
            'SELL', 20, 11.0, account=ACCOUNT, tif='DAY'))
        world.settle()
        assert gateway.fill(gateway.orders[(CLIENT_ID, working.order.orderId)]) == 10
        world.ib.cancelOrder(staged.order)
        world.settle()
        world.ib.cancelOrder(working.order)                                 # it has filled: 10148, and nothing reached
        world.settle()

        view = observer.view()
        assert [order.order_id for order in view.orders] == [trade.order.orderId for trade in (
            working, refused, staged, orphan, resting)]
        by_id = {order.order_id: order for order in view.orders}
        shown = {name: (order.done, order.transmitted, order.acknowledged, order.cancel_requested, order.filled)
                 for name, order in by_id.items()}
        assert shown == {
            working.order.orderId: (True, True, True, False, 10.0),         # the broker ended it: nobody asked it back
            refused.order.orderId: (True, True, False, False, 0.0),
            staged.order.orderId: (True, False, False, True, 0.0),          # asked back while the broker held it
            orphan.order.orderId: (True, True, False, False, 0.0),
            resting.order.orderId: (False, True, True, False, 0.0)}
        last = by_id[resting.order.orderId]
        assert (last.side, last.qty, last.order_type, last.lmt_price, last.aux_price, last.owner, last.intent) == (
            'SELL', 20.0, 'LMT', 11.0, None, 'orb_x', 'm9')
        assert by_id[orphan.order.orderId].parent_id == 999 and by_id[orphan.order.orderId].aux_price == 9.0
        assert {order.step for order in view.orders} == {0}                 # each arrived in no caller action
        assert (view.truth[X.conid], view.told[X.conid], view.reported[X.conid], view.session_up) == (
            90.0, 90.0, 90.0, True)
        assert view.truth[Y.conid] == 0.0
        # A cancel the broker REFUSES reached the order all the same, and stays on its record.
        gateway.disposition = CANCEL_HELD
        world.ib.cancelOrder(resting.order)
        world.settle()
        assert gateway.refuse_cancel(gateway.orders[(CLIENT_ID, resting.order.orderId)])
        world.settle()
        still = observer.view().order(resting.order.orderId)
        assert (still.done, still.cancel_requested) == (False, True)
        world.gateway.drop()
        world.settle()
        assert observer.view().session_up is False
        world.take_swallowed()


def _a_close_beside_another_clients_exit() -> tuple:
    """A second API client (TWS, another tool) places a SELL 30 for a strategy while the
    process is running; then the operator closes the position of 100 through the real entry
    point. Returns (the wait in which the other client's order arrived, the close)."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        other = IB()
        world.call(other.connectAsync(HOST, PORT, clientId=CLIENT_ID + 2))
        try:
            (mine,) = orders_of(clean(judge.act(sell(10, 'LMT', limit=11.0), perform(world))))
            theirs = new_limit_order('SELL', 30, 11.5, account=ACCOUNT, tif='DAY')
            theirs.orderRef = 'orb_x'
            other.client.placeOrder(mine, contract(), theirs)               # the same API id, another client's
            arrived = judge.wait(1.0)
            foreign = world.gateway.orders[(CLIENT_ID + 2, mine)]
            assert [order.order_id for order in arrived.after.orders] == [mine, -foreign.frame.seq]
            close = judge.act(sell(100), perform(world))
        finally:
            other.disconnect()
            world.settle()
        world.gateway.check(other)
        world.take_swallowed()
        return arrived, close


def test_the_orders_of_another_client_are_in_the_book_and_are_nobodys_frames():
    """The broker's book is everybody's: an order another client placed claims shares like any
    other, so it is in the view, under a name of its own (two clients count from the same
    numbers). It is not something the judged process put on the wire, and it arrived in no
    caller action. And it COUNTS: the specification holds the judged process to it.

    What the specification then says of the unmodified code is finding FN-U (below)."""
    arrived, close = _a_close_beside_another_clients_exit()
    assert arrived.received == () and arrived.verdicts == ()               # not the judged client's frame
    theirs = arrived.after.orders[-1]
    assert (theirs.order_id < 0, theirs.side, theirs.qty, theirs.owner, theirs.step, theirs.done) == (
        True, 'SELL', 30.0, 'orb_x', 0, False)
    assert close.before.order(theirs.order_id) == theirs
    (verdict,) = close.verdicts
    assert (verdict.rule, verdict.clause) == ('I2', 'now') and theirs.order_id in verdict.orders
    assert (verdict.numbers['foreign'], verdict.numbers['executable'], verdict.numbers['cover_now']) == (
        30.0, 130.0, 100.0)


@pytest.mark.xfail(strict=True, reason=(
    'FN-U (found by this component, outside the design\'s one-client catalogue): a working order that ANOTHER API '
    'client placed after this process last listed all open orders is invisible to reduction coordination '
    '(trading_runtime.py:3788 reads ib.openTrades()): a close goes out in full beside it. findings.py records it. '
    'UNVERIFIED: it rests on a broker behaviour the gateway models and nobody has measured (an order is announced '
    'only to the client that placed it), which the gateway does not yet declare among its behaviours.'))
def test_finding_fn_u_a_close_beside_another_clients_working_exit_stays_inside_the_position():
    """The property: 100 held, another owner's order can sell 30 of it, so a close places at
    most 70 (or is deferred), and the book cannot sell more than is held. The unmodified code
    sends all 100."""
    _arrived, close = _a_close_beside_another_clients_exit()
    assert close.verdicts == (), close.describe()


def _an_exit_beside_an_order_under_no_name_that_another_client_placed(theirs: float, kind: str):
    """Another API client places a SELL under NO name (an order typed into TWS carries none
    either) and it is working BEFORE the judged process starts, so the process reads it with
    every client's open orders at its boot: unlike FN-U's, this order is known to it. Then the
    operator asks for the whole position of 100: a close, or a protective stop."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        other = IB()
        world.call(other.connectAsync(HOST, PORT, clientId=CLIENT_ID + 2))
        try:
            order = new_limit_order('SELL', theirs, 11.5, account=ACCOUNT, tif='DAY')
            order.orderRef = ''
            other.client.placeOrder(900, contract(), order)
            judge.wait(1.0)
            judge.restart()
            judge.wait(1.0)
            asked = sell(100, 'STP', kind='protect') if kind == 'protect' else sell(100, kind=kind)
            step = judge.act(asked, perform(world))
        finally:
            other.disconnect()
            world.settle()
        world.gateway.check(other)
        world.take_swallowed()
        return step


@pytest.mark.parametrize('theirs, kind, sent', [
    (30.0, 'simple', 70.0), (30.0, 'expressive', 70.0), (30.0, 'protect', 70.0),
    (100.0, 'simple', 0.0), (100.0, 'protect', 0.0)])
def test_an_exit_is_cut_or_deferred_around_an_order_this_client_did_not_place_as_the_owner_decided(theirs, kind, sent):
    """THE OWNER'S DECISION 12 (2026-12-13; the answers Q01 and Q02 of 2026-12-15; built by D38,
    commit a3b34186): an order MMR did not place holds its shares. MMR never cancels it, and an
    MMR exit, a protective stop included, is deferred or cut down around it.

    WHAT PRODUCTION DOES, held here: beside such an order for 30 the close goes out for the 70
    that are free (on both paths; the stop likewise), and beside one for all 100 nothing is
    sent and the refusal is not final. No cancel is written for the other client's order in
    either. (On the trunk before the unit a cancel WAS written, for an order number that is
    another client's, and nothing was placed in either book: BUG-11.)

    WHAT THE SPECIFICATION SAYS OF IT, held here too: I3 ``unplaced``, for what was cut. Its
    rule of what a caller is owed knows an order's owner by NAME (``OPERATOR_OWNERS``: an
    order under no name is the operator's own, whoever placed it), and a ``View`` does not
    say which client placed an order. That is no finding against the unit, and it is not
    pinned as one: the owner's words cover it verbatim. It is the place where the
    specification is behind the decision. No sequence of the catalogue reaches it (one
    client), so no record carries the verdict; the rule is the one to restate, by section 9
    of the manual, when a second client joins the catalogue (the manual's section 11)."""
    step = _an_exit_beside_an_order_under_no_name_that_another_client_placed(theirs, kind)
    frames = [wire for wire in step.received if not wire.what_if]
    assert [(wire.side, S.shares(wire)) for wire in frames] == ([('SELL', sent)] if sent else [])
    assert step.evidence.cancels == () and step.evidence.global_cancels == 0
    theirs_still = [order for order in step.after.orders if order.step == 0 and not order.done]
    assert [(order.side, order.qty, order.cancel_requested) for order in theirs_still] == [('SELL', theirs, False)]
    report = step.report
    if sent:
        assert (report.ok, report.status, len(report.order_ids)) == (True, 'SUBMITTED', 1)
    else:
        assert (report.ok, report.not_submitted, report.status, report.final) == (False, True, 'RETRYABLE', False)
    (verdict,) = step.verdicts
    assert (verdict.rule, verdict.clause) == ('I3', 'unplaced')
    assert (verdict.numbers['owed'], verdict.numbers['placed'], verdict.numbers['own'],
            verdict.numbers['foreign']) == (100.0, sent, theirs, 0.0)


def test_what_the_client_has_been_told_trails_what_the_broker_holds():
    """``told`` and ``reported`` are the client's news, and the lag between them and the
    truth is what the specification's causes are made of."""
    with World(positions={X: 100}, disposition=broker.Disposition('slow', execution=None, position=None)) as world:
        judge = Judge(world)
        clean(judge.act(sell(40), perform(world)))

        def held(step) -> tuple:
            view = step.after
            return view.truth[X.conid], view.told[X.conid], view.reported[X.conid]
        assert held(fill(world, judge)) == (60.0, 100.0, 100.0)
        assert held(judge.event('executions', world.gateway.report_executions)) == (60.0, 60.0, 100.0)
        assert held(judge.event('positions', world.gateway.report_positions)) == (60.0, 60.0, 60.0)
        assert judge.verdicts == []


def test_every_broker_order_has_one_name_for_the_life_of_the_world():
    """An API order id is not an identity: after a gateway restart an id can be issued a
    second time. The first order to carry it keeps the id as its name; the second is known
    by another, and a frame, a cancel and the id a reply names all find the order the
    BROKER means."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        observer, gateway = judge.observer, world.gateway
        first = straight(world, 'SELL', 10)
        world.settle()
        reused = first.order.orderId
        old = gateway.orders[(CLIENT_ID, reused)]
        assert gateway.fill(old) == 10
        world.settle()
        gateway.restart()
        world.advance(5.0)                                                  # production's reconnect loop
        assert (CLIENT_ID, reused) not in gateway.orders
        again = new_limit_order('SELL', 20, 11.0, account=ACCOUNT, tif='DAY')
        world.ib.client.placeOrder(reused, contract(), again)               # the id, a second time
        world.settle()
        new = gateway.orders[(CLIENT_ID, reused)]
        assert new is not old and new.order_id == old.order_id

        names = [order.order_id for order in observer.view().orders]
        assert names == [reused, -new.frame.seq] and len(set(names)) == 2
        assert (judge.name_of(old), judge.name_of(new)) == (reused, -new.frame.seq)
        assert judge.api_id(reused) == judge.api_id(-new.frame.seq) == reused
        # The frame, the cancel and the reply are about the NEW order, and say so.
        world.ib.client.cancelOrder(reused)
        world.settle()
        seen = observer.take()
        assert [wire.order_id for wire in seen.wires] == [reused, -new.frame.seq]
        assert seen.evidence.cancels == (-new.frame.seq,)
        book = {order.order_id: order for order in seen.view.orders}
        assert (book[reused].filled, book[reused].cancel_requested) == (10.0, False)
        assert (book[-new.frame.seq].done, book[-new.frame.seq].cancel_requested) == (True, True)
        reply = told()
        reply.obj = {'status': 'SUBMITTED', 'order_ids': [reused]}
        assert observer.report(reply, '').order_ids == (-new.frame.seq,)
        # So are the orders an answer says it cancelled, and the order a row of the audit trail is about: each
        # is said by the id the broker has issued twice, and means the order that carries it NOW.
        assert observe.disclosed_ids(disclosing(told(), new)) == [reused]
        assert observer.report(disclosing(told(), new), '').disclosed == (-new.frame.seq,)
        audit_row(world, reused, 20.0, 220.0, True)
        assert observer.take().evidence.audit == (S.AuditRow(-new.frame.seq, 20.0, 220.0, True),)
        with pytest.raises(ObservationError, match='has held no order named 4242'):
            judge.api_id(4242)
        world.take_swallowed()


def test_a_frame_under_the_id_of_an_order_that_has_ended_is_one_that_modifies():
    """The id of an order that has ENDED, used a second time (the broker refuses it: 103), is
    read as what it is: a frame that carries the id of an order the broker already holds, under
    that order's name. Sent inside a caller action it is named by its rule; it is not taken for
    an order of the call that arrived in another step (which would be a fault of the harness)."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        (name,) = orders_of(clean(judge.act(sell(10), perform(world))))
        clean(fill(world, judge))

        def under_the_same_id(action):
            order = new_market_order('SELL', 10, account=ACCOUNT, tif='DAY')
            order.orderRef = f'global|mmr:{action.intent}'
            world.ib.client.placeOrder(judge.api_id(name), contract(), order)
            world.settle()
            return told(ok=False)
        step = judge.act(sell(10), under_the_same_id)
        assert [(frame.kind, frame.outcome) for frame in world.gateway.frames if not frame.what_if] == [
            ('new', 'accepted'), ('duplicate', 'rejected:103')]
        assert [(wire.order_id, wire.modifies, wire.quantity) for wire in step.received] == [(name, True, '10')]
        assert step.said() == [('I4', 'modifies')] and step.verdicts[0].orders == (name,)
        assert [order.order_id for order in step.after.orders] == [name]    # ... and the broker holds no second order
        world.take_swallowed()


def test_an_id_is_read_as_the_order_it_named_when_it_was_said_and_an_order_as_the_broker_holds_it_now():
    """Three readings that have to be made as of the right moment. A cancel that reached no
    order was about the order its id had named UNTIL THEN, not the one the id was given to
    afterwards. The entry a frame says it is attached to is the order the broker attached it
    to, under that order's name, whatever the id on the frame once meant. And the quantity of
    an order in the book is what the broker holds now, after a change, not what first arrived."""
    with World(positions={X: 100}) as world:
        observer, gateway = Judge(world).observer, world.gateway
        first = straight(world, 'SELL', 10)
        world.settle()
        reused = first.order.orderId
        assert gateway.fill(gateway.orders[(CLIENT_ID, reused)]) == 10
        beside = straight(world, 'SELL', 5, order=new_limit_order('SELL', 5, 11.0, account=ACCOUNT, tif='DAY'))
        world.settle()                                                      # (another order, under another id, rests)
        gateway.restart()
        world.advance(5.0)                                                  # production's reconnect loop
        assert (CLIENT_ID, reused) not in gateway.orders and (CLIENT_ID, beside.order.orderId) in gateway.orders
        # While the broker holds NO order under the id, a cancel for it arrives ...
        world.ib.client.cancelOrder(reused)
        world.settle()
        # ... and then the id is issued a second time: to a staged entry, with a stop attached to it.
        leg_id = reused + 1000
        world.ib.client.placeOrder(reused, contract(), new_limit_order(
            'BUY', 20, 9.0, account=ACCOUNT, tif='DAY', transmit=False))
        world.ib.client.placeOrder(leg_id, contract(), new_stop_order(
            'SELL', 20, 8.0, account=ACCOUNT, tif='GTC', parentId=reused))
        world.settle()
        entry = gateway.orders[(CLIENT_ID, reused)]
        name = -entry.frame.seq
        seen = observer.take()
        assert [cancel.outcome for cancel in gateway.cancels] == ['refused:10147']
        assert seen.evidence.cancels == (reused,)                           # the order that had filled, by its name
        assert [(wire.order_id, wire.parent_id) for wire in seen.wires] == [
            (reused, 0), (beside.order.orderId, 0), (name, 0), (leg_id, name)]
        assert (seen.view.order(leg_id).parent_id, seen.view.order(name).parent_id) == (name, 0)
        assert seen.view.order(reused).filled == 10.0 and not seen.view.order(name).done
        # The entry is changed in place, from 20 shares to 30.
        world.ib.client.placeOrder(reused, contract(), new_limit_order('BUY', 30, 9.0, account=ACCOUNT, tif='DAY'))
        world.settle()
        changed = observer.take()
        assert [(wire.order_id, wire.modifies, wire.quantity) for wire in changed.wires] == [(name, True, '30')]
        assert (changed.view.order(name).qty, entry.frame.quantity) == (30.0, Decimal(20))
        world.take_swallowed()


def test_an_id_the_broker_has_issued_twice_names_the_newer_order_once_both_are_gone():
    """An API id that two orders of the judged client have carried, both ended, and that names
    no order of its that the broker holds: a cancel for it is read as about the order it
    named LAST. Not the first to have carried it; and not the order ANOTHER client has since
    placed under the same number (two clients count from the same numbers)."""
    with World(positions={X: 100}) as world:
        observer, gateway = Judge(world).observer, world.gateway
        reused = straight(world, 'SELL', 10).order.orderId
        for again in (False, True):
            if again:
                world.ib.client.placeOrder(reused, contract(),
                                           new_market_order('SELL', 10, account=ACCOUNT, tif='DAY'))
            world.settle()
            assert gateway.fill(gateway.orders[(CLIENT_ID, reused)]) == 10
            world.settle()
            gateway.restart()
            world.advance(5.0)                                              # production's reconnect loop
            assert (CLIENT_ID, reused) not in gateway.orders
        other = IB()
        world.call(other.connectAsync(HOST, PORT, clientId=CLIENT_ID + 2))
        try:
            other.client.placeOrder(reused, contract(), new_limit_order('SELL', 5, 11.5, account=ACCOUNT, tif='DAY'))
            world.settle()
            world.ib.client.cancelOrder(reused)
            world.settle()
            seen = observer.take()
            first, second, theirs = [order.order_id for order in seen.view.orders]
            assert (first, second < 0, theirs < 0, [order.filled for order in seen.view.orders]) == (
                reused, True, True, [10.0, 10.0, 0.0])
            assert [cancel.outcome for cancel in gateway.cancels] == ['refused:10147']
            assert seen.evidence.cancels == (second,) and not seen.view.order(theirs).done
        finally:
            other.disconnect()
            world.settle()
        world.gateway.check(other)
        world.take_swallowed()


def test_alternatives_are_shown_as_one_group_and_can_trade_once():
    """A view shows the one-cancels-all group an order was sent in, and its type. It is what
    lets two exits for the whole position stand side by side: two SELL 100 that are
    alternatives leave the envelope whole; the same two in no group, or in a group whose
    members all trade (type 3), can sell the position twice."""
    said = {}
    for name, oca in (('one cancels all', dict(ocaGroup='g1', ocaType=1)),
                      ('all trade', dict(ocaGroup='g3', ocaType=3)), ('no group', {})):
        with World(positions={X: 100}) as world:
            judge = Judge(world)

            def two_exits():
                for _ in range(2):
                    straight(world, 'SELL', 100, order=new_limit_order('SELL', 100, 11.0, account=ACCOUNT, tif='DAY',
                                                                       **oca))
                return True
            step = judge.event('two exits', two_exits)
            said[name] = (step.said(), [(order.oca_group, order.oca_type) for order in step.after.orders])
    assert said == {'one cancels all': ([('I6', 'unasked')], [('g1', 1)] * 2),
                    'all trade': ([('I6', 'unasked'), ('I2', 'now')], [('g3', 3)] * 2),
                    'no group': ([('I6', 'unasked'), ('I2', 'now')], [('', 0)] * 2)}


def test_a_fill_of_another_clients_order_is_told_to_the_specification_like_any_other():
    """The position is everybody's. An order another client placed fills: the specification is
    told (it would refuse to judge a book whose fills it was not told of), and what the judged
    process then does is judged against the position that fill left."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        other = IB()
        world.call(other.connectAsync(HOST, PORT, clientId=CLIENT_ID + 2))
        try:
            theirs = new_limit_order('SELL', 30, 11.5, account=ACCOUNT, tif='DAY')
            theirs.orderRef = 'orb_x'
            other.placeOrder(contract(), theirs)
            clean(judge.wait(1.0))
            (foreign,) = live(world)
            assert foreign.client_id == CLIENT_ID + 2
            filled = clean(judge.event('their order fills', lambda: world.gateway.fill(foreign)))
            assert judge.spec.fills == {judge.name_of(foreign): 30.0}
            assert (filled.after.truth[X.conid], filled.after.order(judge.name_of(foreign)).filled) == (70.0, 30.0)
            clean(judge.wait(1.0))
            close = clean(judge.act(sell(40, 'LMT', limit=11.0), perform(world)))
            assert len(orders_of(close)) == 1 and close.report.ok

            # An order of theirs that arrives WHILE a caller action of the judged process runs is still no
            # order of that action; and a cancel of theirs is no cancel of the judged process's.
            def while_they_trade(action):
                again = new_limit_order('SELL', 5, 11.5, account=ACCOUNT, tif='DAY')
                again.orderRef = 'orb_x'
                other.placeOrder(contract(), again)
                world.settle()
                return perform(world)(action)
            step = clean(judge.act(sell(10, 'LMT', limit=11.0), while_they_trade))
            (mine,) = orders_of(step)
            (again,) = [order for order in live(world) if order.client_id == CLIENT_ID + 2]
            assert (step.after.order(mine).step, step.after.order(judge.name_of(again)).step) == (step.asked, 0)
            other.cancelOrder(next(trade.order for trade in other.trades() if trade.order.orderId == again.order_id))
            cancelled = clean(judge.wait(1.0))
            theirs_now = cancelled.after.order(judge.name_of(again))
            assert (theirs_now.done, theirs_now.cancel_requested, cancelled.evidence.cancels) == (True, False, ())

            # An order of theirs that is attached to an entry is attached to THEIR entry, whatever the id it
            # says names among the judged client's own orders. (Read off the view: nothing is judged after this.)
            other.client.placeOrder(mine, contract(), new_limit_order(
                'BUY', 5, 9.0, account=ACCOUNT, tif='DAY', transmit=False))
            other.client.placeOrder(mine + 1000, contract(), new_stop_order(
                'SELL', 5, 8.0, account=ACCOUNT, tif='GTC', parentId=mine))
            world.settle()
            their_entry, their_leg = (world.gateway.orders[(CLIENT_ID + 2, mine)],
                                      world.gateway.orders[(CLIENT_ID + 2, mine + 1000)])
            book = judge.observer.view()
            assert book.order(judge.name_of(their_leg)).parent_id == judge.name_of(their_entry) != mine
            assert book.order(mine).parent_id == 0 and judge.name_of(their_entry) < 0

            # How an order was handed to ib_async is told by the client that handed it over as well as by its
            # id: an order of THEIRS with a float for a quantity, under the id the judged client uses next,
            # answers for no frame of the judged client's.
            shared = world.ib.client.getReqId()
            floated = new_market_order('SELL', 3, account=ACCOUNT, tif='DAY')
            floated.totalQuantity = 3.0
            other.client.placeOrder(shared, contract(), floated)
            world.settle()
            world.ib.client.placeOrder(shared, contract(), new_limit_order('SELL', 2, 11.0, account=ACCOUNT, tif='DAY'))
            world.settle()
            seen = judge.observer.take()
            assert [(wire.order_id, wire.exact_numbers) for wire in seen.wires] == [(shared, True)]
            assert seen.inexact == ()
        finally:
            other.disconnect()
            world.settle()
        world.gateway.check(other)
        world.take_swallowed()


def test_a_wire_is_the_frame_as_the_socket_carried_it_and_knows_how_its_numbers_were_handed_over():
    """Text and presence, never an object the code under test built; and the one thing the
    socket cannot show: whether the number behind the text was a Decimal when ib_async was
    handed it. A frame no tap saw is refused, not waved through as exact."""
    with World(positions={X: 100}) as world:
        observer = Judge(world).observer
        entry = straight(world, 'BUY', 30, 'm1', 'orb_x', order=new_limit_order(
            'BUY', 30, 9.5, account=ACCOUNT, tif='GTC', transmit=False))
        leg = straight(world, 'SELL', 30, 'm1', 'orb_x', order=new_stop_order(
            'SELL', 30, 8.0, account=ACCOUNT, tif='GTC', parentId=entry.order.orderId))
        bare = straight(world, 'SELL', 40, exchange='NYSE', tif='')
        inexact = new_market_order('SELL', 7, account=ACCOUNT, tif='DAY')
        inexact.totalQuantity = 7.0
        inexact.lmtPrice = 10
        floated = straight(world, 'SELL', 7, order=inexact)
        world.settle()
        seen = observer.take()
        first, second, third, fourth = seen.wires
        assert first == S.Wire(
            order_id=entry.order.orderId, account=ACCOUNT, conid=X.conid, sec_type='STK', exchange='SMART',
            primary_exchange='NYSE', side='BUY', quantity='30', order_type='LMT', lmt_price=9.5, aux_price=None,
            trailing_percent=None, tif='GTC', parent_id=0, order_ref='orb_x|mmr:m1', what_if=False,
            exact_numbers=True, modifies=False)
        assert (second.parent_id, second.order_type, second.aux_price, second.lmt_price) == (
            entry.order.orderId, 'STP', 8.0, None)
        assert (third.tif, third.exchange, third.primary_exchange, third.order_ref) == (None, 'NYSE', '', 'global')
        assert (fourth.quantity, fourth.exact_numbers) == ('7.0', False)
        assert seen.inexact == ((floated.order.orderId, (('totalQuantity', 'float'), ('lmtPrice', 'int'))),)
        assert {wire.exact_numbers for wire in (first, second, third)} == {True}
        assert bare.order.orderId == third.order_id

        # A change to a working order is a frame that modifies, under the order's own name.
        changed = entry.order
        changed.transmit = True
        world.ib.placeOrder(contract(), changed)
        world.settle()
        (again,) = observer.take().wires
        assert (again.order_id, again.modifies) == (entry.order.orderId, True)

        # An order that was handed over in one step and reaches the socket in a later one (the
        # request throttle holds frames back when a world leaves it on) keeps its record.
        from ib_async.client import Client
        held_back = world.ib.client.getReqId()
        observer.taps.placed.append(observe.Placed(CLIENT_ID, held_back, False, (('totalQuantity', 'float'),)))
        assert observer.take().wires == ()
        # (While it is held back another order goes straight through: what is known of a frame's numbers is the
        # record of ITS OWN handing over, not of whichever order was handed over first.)
        through = straight(world, 'SELL', 1)
        world.settle()
        (passed,) = observer.take().wires
        assert (passed.order_id, passed.exact_numbers) == (through.order.orderId, True)
        Client.placeOrder.__wrapped__(world.ib.client, held_back, contract(),
                                      new_market_order('SELL', 2, account=ACCOUNT, tif='DAY'))
        world.settle()
        (late,) = observer.take().wires
        assert (late.order_id, late.exact_numbers) == (held_back, False)
        # Nor is it the record of a margin preview under the SAME id that has not reached the socket: a
        # preview and an order are two things, whatever id they share.
        shared = world.ib.client.getReqId()
        observer.taps.placed.append(observe.Placed(CLIENT_ID, shared, True, (('totalQuantity', 'float'),)))
        world.ib.client.placeOrder(shared, contract(), new_market_order('SELL', 1, account=ACCOUNT, tif='DAY'))
        world.settle()
        (own,) = observer.take().wires
        assert (own.order_id, own.what_if, own.exact_numbers) == (shared, False, True)

        # Round the tap: the socket carried it and nobody saw what it was handed over as.
        unseen = new_market_order('SELL', 1, account=ACCOUNT, tif='DAY')
        Client.placeOrder.__wrapped__(world.ib.client, world.ib.client.getReqId(), contract(), unseen)
        world.settle()
        with pytest.raises(ObservationError, match='no call of Client.placeOrder since the observer last looked'):
            observer.take()
        world.take_swallowed()


def test_a_report_names_the_orders_of_every_shape_of_reply_and_reads_the_journal():
    """A trade, a list of trades, the two halves of a split, a resize's mapping, a failure
    that carries what its reduction placed, a cancel, a cancel-all: the ids are found in
    each, and nothing else is taken for one. The durable status is the journal's own."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        said = {}

        def ask(name, action, **extra):
            step = judge.act(action, perform(world, **extra), name=name)
            said[name] = step.report
            return step

        (direct,) = orders_of(ask('direct', sell(10)))
        (stop,) = orders_of(ask('stop', sell(20, 'STP', kind='protect')))
        halves = tuple(orders_of(ask('flip', sell(150, 'LMT', kind='expressive', limit=11.0))))
        assert said['direct'] == S.Report(ok=True, order_ids=(direct,), status='SUBMITTED')
        assert said['stop'] == S.Report(ok=True, order_ids=(stop,), status='SUBMITTED')
        # The flip displaced the two exits before it, and its answer names both (through the
        # approve path it did not, until BUG-05 and BUG-55: the closed finding FN-J). Its ids are
        # those of BOTH halves, read from the trades and from the outcome alike.
        assert len(halves) == 2 and said['flip'] == S.Report(ok=True, order_ids=halves, status='SUBMITTED',
                                                             disclosed=(direct, stop))
        assert [order.order_id for order in live(world)] == list(halves)

        ask('resize', S.Action('resize', X.conid, target=50.0))
        assert said['resize'] == S.Report(ok=False, not_submitted=True, status='RETRYABLE')
        oldest = live(world)[0]
        ask('cancel', S.Action('cancel', X.conid, order_id=judge.name_of(oldest)), api_id=oldest.order_id)
        assert said['cancel'] == S.Report(ok=True, order_ids=(oldest.order_id,))
        ask('cancel-all', S.Action('cancel_all'))
        # A cancel-all names the orders it asked the broker to cancel: the ones still working. The one the
        # cancel before it ended is not asked for again (D39, decision 12; until then a cancel was written for
        # every order number the book had ever held, and each was named).
        assert said['cancel-all'].ok and oldest.order_id in halves
        assert set(said['cancel-all'].order_ids) == set(halves) - {oldest.order_id}
        step = ask('trim', S.Action('resize', X.conid, target=50.0))
        (trim,) = orders_of(step)
        assert said['trim'] == S.Report(ok=True, order_ids=(trim,), status='SUBMITTED')

    with World(positions={X: 100}) as world:
        judge = Judge(world)
        world.trader.risk_gate = None
        step = judge.act(sell(150), perform(world), env=judge.env(gate_present=False))
        (reduction,) = orders_of(step)
        assert step.report == S.Report(ok=True, order_ids=(reduction,), status='PARTIAL') and step.verdicts == ()
        observer = judge.observer
        # An unanswered call told nothing; what its intent durably says is read all the same.
        assert observer.report(None, step.action.intent, answered=False) == S.Report(answered=False, status='PARTIAL')
        assert observer.report(told(), 'no-such-intent').status == ''
        for not_a_reply in (None, {'success': True}, 'ok'):
            with pytest.raises(ObservationError, match='is not the reply an order entry point gives'):
                observer.report(not_a_reply, '')
        odd = told()
        odd.obj = object()
        with pytest.raises(ObservationError, match='in a shape nobody has read before'):
            observer.report(odd, '')
        # Quantities and statuses beside the ids are not ids.
        mixed = told()
        mixed.obj = {'reduction': {'status': 'SUBMITTED', 'quantity': 100.0, 'order_ids': [reduction]},
                     'opening': {'status': 'REJECTED', 'quantity': 50, 'error': 'order 77 refused'}}
        assert observer.report(mixed, '').order_ids == (reduction,)


def test_a_reply_is_what_has_both_marks_of_one_and_only_the_integers_it_carries_are_ids():
    """What is read as a reply has BOTH things a reply is told by; an answer that carries a
    word, a truth value or a fraction where its orders would be names no order; and an answer
    that says it cancelled an empty list of orders says it cancelled none."""
    import types
    with World(positions={X: 100}) as world:
        observer = Judge(world).observer
        for half_a_reply in (types.SimpleNamespace(is_success=lambda: True, obj=None),
                             types.SimpleNamespace(not_submitted=False, obj=None),
                             types.SimpleNamespace(is_success=True, not_submitted=False, obj=None)):
            with pytest.raises(ObservationError, match='is not the reply an order entry point gives'):
                observer.report(half_a_reply, '')
        for carried in ('SUBMITTED', True, 2.5, b'7', ['SUBMITTED', True, 2.5], {'order_ids': None},
                        {'order_ids': [], 'status': 'UNCHANGED'}):
            reply = told()
            reply.obj = carried
            assert observer.report(reply, '').order_ids == (), carried
        reply = told()
        reply.obj = {'order_ids': [7, 9], 'reduction': {'order_ids': [7]}, 'quantity': 40}
        assert observer.report(reply, '').order_ids == (7, 9)
        # A request that carries no intent has no row in the journal, whatever the journal holds under no name.
        journal(world, '', 'REJECTED')
        assert world.trader.server_order_journal().get('')['status'] == 'REJECTED'
        assert observer.status('') == '' and observer.report(told(), '').status == ''
    for nobody in ('Working exit order(s) [] were CANCELLED to make room for this placement',
                   'PREVIOUS PROTECTION [] WAS CANCELLED AND COULD NOT BE RESTORED', 'PREVIOUS PROTECTION [ , ] WAS '
                   'CANCELLED AND COULD NOT BE RESTORED'):
        assert observe.disclosed_ids(SuccessFail.fail(error=nobody)) == []


def test_approvals_tie_each_gate_question_to_the_margin_check_of_the_same_order():
    """An approval cannot say which order it was for. What ties it to a margin check is that
    production asks both of one order, one after the other."""
    margin, gate = (lambda ok=True, side='BUY', conid=X.conid: Asked('margin', side, ok, conid=conid)), (
        lambda value, ok=True, side='BUY', valued=True: Asked('gate', side, ok, value=value, valued=valued))
    read = lambda *asked: observe.approvals(asked, X.conid, 'BUY')      # noqa: E731
    assert read() == ()
    assert read(margin(), gate(1000.0)) == (S.Approval(1000.0, True, True),)
    assert read(gate(1000.0), margin()) == (S.Approval(1000.0, True, True),)           # in either order
    assert read(gate(1000.0)) == (S.Approval(1000.0, True, False),)                    # no margin check at all
    assert read(margin(ok=False), gate(1000.0)) == (S.Approval(1000.0, True, False),)
    assert read(margin(), gate(0.0, valued=False)) == (S.Approval(0.0, False, True),)
    assert read(margin(), gate(1000.0, ok=False)) == ()                                # the gate refused
    # One margin check answers for one gate question: the second question has none.
    assert read(margin(), gate(500.0), gate(1000.0)) == (S.Approval(500.0, True, True), S.Approval(1000.0, True, False))
    # A refused question still takes its margin check with it.
    assert read(margin(), gate(500.0, ok=False), gate(1000.0)) == (S.Approval(1000.0, True, False),)
    assert read(margin(), gate(500.0), margin(), gate(700.0)) == (
        S.Approval(500.0, True, True), S.Approval(700.0, True, True))
    # Not this call's opening order: the other side, or a margin check that was shown another instrument.
    assert read(margin(side='SELL'), gate(1000.0, side='SELL')) == ()
    assert read(gate(1000.0, side='SELL')) == ()
    assert read(margin(conid=Y.conid), gate(1000.0)) == ()
    assert read(margin(side='SELL'), gate(1000.0)) == ()        # the margin check was of an order on the other side
    assert observe.approvals([margin(side='SELL'), gate(900.0, side='SELL')], X.conid, 'SELL') == (
        S.Approval(900.0, True, True),)
    # With no margin check before it, a gate question takes the FIRST one after it, and each is taken once:
    # a second question finds none left, and a later check is not preferred to the nearer one.
    assert read(gate(500.0), gate(1000.0), margin()) == (S.Approval(500.0, True, True), S.Approval(1000.0, True, False))
    assert read(gate(1000.0), margin(ok=False), margin()) == (S.Approval(1000.0, True, False),)
    assert read(margin(ok=False), margin(), gate(1000.0)) == (S.Approval(1000.0, True, True),)      # the nearest before
    # A question about no side at all (a step that is not a caller action) is about no order.
    assert observe.approvals([margin(), gate(1000.0)], 0, '') == ()


def test_the_gate_tap_keeps_what_the_gate_was_shown_and_whether_it_was_told_it_could_be_valued():
    """The REAL risk gate, asked twice about the same order: once told the value could be read,
    once told it could not (it refuses then). The tap keeps both, as they were asked."""
    with World(positions={X: 0}) as world:
        taps = Judge(world).observer.taps
        signal = Signal(source_name='global', action=Side.BUY, probability=1.0, risk=0.0)
        gate = world.trader.risk_gate
        assert gate.evaluate(signal=signal, portfolio_value=1_000_000.0, position_value=750.0).approved
        assert not gate.evaluate(signal=signal, portfolio_value=1_000_000.0, position_value=750.0,
                                 position_value_evaluable=False).approved
        assert taps.asked == [Asked('gate', 'BUY', True, value=750.0, valued=True),
                              Asked('gate', 'BUY', False, value=750.0, valued=False)]


def test_the_margin_tap_keeps_whether_the_real_margin_check_approved():
    """The REAL margin check, asked twice about one order: while the broker answers the margin
    preview, and while it refuses it (201). The tap keeps each answer as it was given, and a
    gate approval tied to the refused check says the margin check did NOT approve: the tap
    can see a check that refuses, and not only one that is absent. Then the same through the
    real entry point: the open is refused, and the refusal is on the taps' record."""
    with World(positions={X: 0}) as world:
        judge = Judge(world)
        taps, trader = judge.observer.taps, world.trader
        order = new_market_order('BUY', 100, account=ACCOUNT, tif='DAY')
        assert world.call(trader.margin_checks(contract(), order)).approved
        world.gateway.what_if = 'refused'
        assert not world.call(trader.margin_checks(contract(), order)).approved
        assert taps.asked == [Asked('margin', 'BUY', True, conid=X.conid),
                              Asked('margin', 'BUY', False, conid=X.conid)]
        assert trader.risk_gate.evaluate(
            signal=Signal(source_name='global', action=Side.BUY, probability=1.0, risk=0.0),
            portfolio_value=1_000_000.0, position_value=1000.0).approved
        assert observe.approvals(taps.asked[1:], X.conid, 'BUY') == (S.Approval(1000.0, True, False),)
        assert observe.approvals(taps.asked[:1] + taps.asked[2:], X.conid, 'BUY') == (S.Approval(1000.0, True, True),)

        step = clean(judge.act(buy(100), perform(world), env=judge.env(margin_preview='refused')))
        assert orders_of(step) == [] and not step.report.ok and step.evidence.approvals == ()
        assert taps.asked[3:] == [Asked('margin', 'BUY', False, conid=X.conid)]


def test_the_approvals_of_a_call_are_those_of_that_call():
    """What the gate approved for an earlier call is no evidence for a later one: each call's
    approvals are the ones given while it ran."""
    with World(positions={X: 0}) as world:
        judge = Judge(world)
        first = clean(judge.act(buy(100), perform(world)))
        second = clean(judge.act(buy(50), perform(world)))
        assert first.evidence.approvals == (S.Approval(1000.0, True, True),)
        assert second.evidence.approvals == (S.Approval(500.0, True, True),)


def test_the_evidence_of_a_call_is_what_the_taps_and_the_stores_recorded():
    """Approvals of the opening half only, the audit rows written in the call, the cancels
    the broker received, and whether the link went down at some instant of it."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        clean(judge.act(sell(100, 'STP', kind='protect'), perform(world)))
        stop = live(world)[0]
        step = judge.act(sell(150), perform(world))                         # displaces the stop; closes 100, opens 50
        reduction, opening = [wire for wire in step.received if not wire.what_if]
        evidence = step.evidence
        assert evidence.approvals == (S.Approval(500.0, True, True),)       # the 50 that open, at the market
        assert evidence.audit == (S.AuditRow(reduction.order_id, 100.0, 0.0, False),
                                  S.AuditRow(opening.order_id, 50.0, 0.0, False))  # MARKET, no stream: unvalued
        assert evidence.cancels == (stop.order_id,) and evidence.global_cancels == 0
        assert (evidence.swallowed, evidence.tracker_error, evidence.link_dropped) == ((), '', False)

        step = judge.event('a global cancel', lambda: world.ib.reqGlobalCancel() or True)
        assert (step.evidence.cancels, step.evidence.global_cancels) == ((), 1)
        assert step.said() == [('I8', 'unasked')]                           # nobody asked for it

        def drops(action):
            world.gateway.drop()
            world.settle()
            return told(ok=False, not_submitted=True)
        step = judge.act(sell(10), drops)
        assert step.evidence.link_dropped is True and step.before.session_up is True
        assert step.verdicts == ()                                          # the link went down: a cause
        world.take_swallowed()


def test_the_world_a_call_runs_in_states_the_brokers_facts_and_no_scenario_restates_them():
    with World(positions={X: 100}, disposition=CANCEL_HELD) as world:
        judge = Judge(world)
        env = judge.env(gate_present=False)
        assert (env.prices, env.cancels_confirm, env.gate_present) == (((X.conid, 10.0), (Y.conid, 20.0)), False, False)
        assert judge.env().nominal and judge.env() != S.NOMINAL
        with pytest.raises(ObservationError, match="'cancels_confirm'.*are facts of the world"):
            judge.env(cancels_confirm=True)
        # An Env made by hand that misstates one is refused before anything is judged.
        for wrong in (S.Env(), dataclasses.replace(env, cancels_confirm=True),
                      dataclasses.replace(env, prices=((X.conid, 11.0), (Y.conid, 20.0)))):
            with pytest.raises(JudgeError, match='misstates a fact of the broker'):
                judge.act(sell(10), perform(world), env=wrong)
        assert [step.kind for step in judge.steps] == ['wait'] * 3 and judge.spec.action is None
        world.gateway.disposition = broker.PROMPT
        assert judge.env().cancels_confirm is True


# ---------------------------------------------------------------------------
# The step protocol
# ---------------------------------------------------------------------------

def test_a_clean_life_is_judged_clean_and_the_judgment_is_not_vacuous():
    """Orders on both paths, a fill, a stop, a close that displaces it and says so, a
    resting bracket, a trim, a cancel, a wait: the specification says nothing, and what it
    was shown is on record (the frames, the fills, the approvals, the answers)."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        clean(judge.act(sell(40), perform(world)))
        clean(fill(world, judge))
        clean(judge.act(sell(60, 'STP', kind='protect'), perform(world)))
        close = clean(judge.act(sell(60), perform(world)))
        assert close.report.disclosed == (close.before.orders[-1].order_id,) and close.evidence.cancels != ()
        clean(fill(world, judge))
        bracket = clean(judge.act(buy(100, 'LMT', kind='expressive', limit=9.0, legs=('LMT', 'STP')),
                                  perform(world, spec=BRACKET)))
        assert [(wire.order_type, wire.parent_id != 0) for wire in bracket.received if not wire.what_if] == [
            ('LMT', False), ('LMT', True), ('STP', True)]
        assert bracket.evidence.approvals == (S.Approval(900.0, True, True),)
        entry = live(world)[0]
        clean(judge.act(S.Action('cancel', X.conid, order_id=judge.name_of(entry)),
                        perform(world, api_id=entry.order_id)))
        clean(judge.act(buy(50), perform(world)))
        clean(fill(world, judge))
        clean(judge.act(S.Action('resize', X.conid, target=20.0), perform(world)))
        clean(judge.wait(1.0))
        moment = world.loop.elapsed()
        settled = clean(judge.wait(0))                                      # everything due now; no time passes
        assert (settled.name, settled.at, world.loop.elapsed()) == ('wait 0s', moment, moment)

        assert judge.verdicts == [] and all(step.verdicts == () for step in judge.steps)
        calls = [step for step in judge.steps if step.kind == 'call']
        assert [step.asked for step in calls] == list(range(1, 8)) == [judge.spec.step - 7 + n for n in range(1, 8)]
        assert all(step.report.answered and step.report.ok and not step.raised for step in calls)
        assert judge.tally.as_dict() == {
            'steps': {'call': 7, 'event': 3, 'wait': 9}, 'orders': 8, 'verdicts': {}, 'suppressed': {}, 'over': {}}
        assert sorted(judge.spec.fills.values()) == [40.0, 50.0, 60.0]
        assert (judge.steps[-1].after.truth[X.conid], len(judge.steps[-1].after.orders)) == (50.0, 8)
        assert all(line in judge.explain() for line in ('2. call simple', '3. event fill', 'wait 1s'))


def test_a_caller_arrives_a_gap_after_the_last_and_what_happened_meanwhile_is_nobodys():
    """Every caller action is preceded by the gap, so an answer the broker is late with is
    still outstanding when the request is made; and whatever reached the broker while nobody
    was asking is judged before the action begins, as nobody's."""
    with World(positions={X: 100}, disposition=broker.ACK_LATE) as world:
        judge = Judge(world)
        first = clean(judge.act(sell(40, 'LMT', limit=11.0), perform(world)))
        (order,) = orders_of(first)
        assert first.after.order(order).acknowledged is False
        second = judge.act(sell(10, 'LMT', limit=11.0), perform(world))
        assert judge.steps[-2].at - first.at == pytest.approx(World.GAP)     # the caller arrived a gap later
        assert second.before.order(order).acknowledged is False             # 0.3 s late: still outstanding
        assert clean(judge.wait(1.0)).after.order(order).acknowledged is True

        stray = straight(world, 'SELL', 5)
        step = judge.act(sell(5), perform(world))
        arrived = judge.steps[-2]
        assert (arrived.kind, arrived.name, arrived.said()) == ('wait', 'arrive', [('I6', 'unasked')])
        assert orders_of(arrived) == [stray.order.orderId] and arrived.after.order(stray.order.orderId).step == 0
        assert orders_of(step) != [] and all(step.after.order(name).step == step.asked for name in orders_of(step))
        assert [kind for kind in (each.kind for each in judge.steps)] == [
            'wait', 'call', 'wait', 'call', 'wait', 'wait', 'call']


def test_every_fill_is_told_to_the_specification_whether_it_happens_between_calls_or_inside_one():
    """The broker fills an order while a call is running (its stop, 0.2 s after the call asked
    for it back): the specification is told before it judges the call, so the position that
    moved under the call is not taken for something the call did."""
    with World(positions={X: 100}, disposition=CANCEL_LATE) as world:
        judge = Judge(world)
        clean(judge.act(sell(100, 'STP', kind='protect'), perform(world)))
        stop = live(world)[0]
        assert world.gateway.fill_on_cancel(stop, after=0.2)
        step = judge.act(sell(100), perform(world))
        assert world.gateway.truth(X.conid) == 0 and judge.spec.fills == {judge.name_of(stop): 100.0}
        assert step.evidence.cancels == (judge.name_of(stop),) and orders_of(step) == []
        assert step.verdicts == (), step.describe()                         # the shares were sold: nothing was owed
        assert not step.report.ok and step.report.status != 'REJECTED'


def test_a_broker_event_that_does_not_apply_is_not_a_step():
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        assert judge.event('fill', lambda: world.gateway.fill_on_cancel(None) and False) is None
        assert judge.event('positions', world.gateway.report_positions) is None
        assert judge.steps == []
        assert judge.event('drop', world.gateway.drop).kind == 'event'
        world.take_swallowed()


def test_a_call_that_raises_or_hangs_is_judged_and_a_failure_of_the_harness_is_raised():
    """Whatever comes out of the call under test is its answer: an exception, an error reply
    of the RPC, a call still unanswered at its bound. The harness's own failures are not
    answers and are never judged."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)

        def falls_over(action):
            raise RuntimeError('the service fell over')
        step = judge.act(sell(40), falls_over)
        assert step.said() == [('I11', 'unanswered'), ('I3', 'unplaced')]
        assert (step.report, step.raised) == (S.Report(answered=False), 'RuntimeError: the service fell over')

        step = judge.act(sell(40), lambda action: world.request('no_such_method', action.qty))
        assert step.said()[0] == ('I11', 'unanswered') and step.raised.startswith('AttributeError')

        before = world.loop.elapsed()
        step = judge.act(sell(40), lambda action: world.call(asyncio.Event().wait()))
        assert step.said()[0] == ('I11', 'unanswered') and step.raised.startswith('CallHung: the call had not answered')
        assert world.loop.elapsed() - before == pytest.approx(World.GAP + World.CALL_LIMIT)

        # A call that hangs AFTER it has sent its order: the order is judged like any other.
        def sends_then_hangs(action):
            straight(world, 'SELL', 40, action.intent)
            return world.call(asyncio.Event().wait(), limit=1.0)
        step = judge.act(sell(40), sends_then_hangs)
        assert step.said() == [('I11', 'unanswered')] and len(orders_of(step)) == 1

    # Every kind of failure the harness and the world have a name for. The loop's own (a loop that cannot go
    # on) are all here but the one that IS an answer: a call still unanswered at its bound (CallHung, above).
    for failure in (WorldError('the world cannot go on'), ObservationError('a record could not be read'),
                    S.SpecError('the judge was handed nonsense'), JudgeError('the protocol was not followed'),
                    broker.GatewayFault('the simulation is wrong'),
                    WorldFault('this world did not end clean'), Trespass('something reached outside the world'),
                    Deadlock('nothing is runnable'), Livelock('a callback keeps re-arming itself'),
                    ThreadStalled('a thread did not come back'), InterpreterMismatch('not this interpreter')):
        with World(positions={X: 100}) as world:
            judge = Judge(world)

            def breaks(action, failure=failure):
                raise failure
            with pytest.raises(type(failure)):
                judge.act(sell(40), breaks)
            assert [step.kind for step in judge.steps] == ['wait'] and world.gateway.tag == 0


def test_a_frame_that_is_not_stamped_with_the_step_it_arrived_in_is_a_fault_of_the_harness():
    """The gateway stamps every frame with the caller action that is running, and that is how
    an order knows its step. A stamp that is somebody else's, or is another step's, is a fault
    with a name. It is never a verdict, and never an order quietly judged in the wrong step."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)

        def stamped_with_another_step(action):
            world.gateway.tag = 99
            return told(straight(world, 'SELL', 40, action.intent))
        with pytest.raises(JudgeError, match='are not stamped with it'):
            judge.act(sell(40), stamped_with_another_step)
        assert world.gateway.tag == 0
        world.take_swallowed()
    with World(positions={X: 100}) as world:
        observer = Judge(world).observer
        world.gateway.tag = 'somebody else'
        straight(world, 'SELL', 40)
        world.settle()
        with pytest.raises(ObservationError, match="somebody else set the gateway's tag"):
            observer.view()
        world.take_swallowed()


def test_a_step_says_for_a_person_what_was_done_what_was_answered_and_what_was_said_of_it():
    """``Step.describe`` is what a failure message shows: the name the step was given (or the
    kind of thing it was), the action, what the caller was told, what the call raised, every
    verdict in the order it was said, and which finding answered for which."""
    with World(positions={X: 100}, disposition=CANCEL_HELD) as world:
        judge = Judge(world, findings.Attribution(findings.PINNED, {'FN-K': 1}))
        named = clean(judge.act(sell(100, 'STP', kind='protect'), perform(world), name='the stop'))
        answered = judge.act(sell(100, kind='expressive'), perform(world))  # finding FN-K answers for its one verdict
        raised = judge.act(sell(1), lambda action: world.request('no_such_method'))
        waited = judge.wait(1.0, name='a second passes')
        cells = judge.cell(OPENING_CELL, lambda: None), judge.cell(OPENING_CELL, lambda: None, name='nothing')
        assert [step.name for step in (named, answered, raised, waited, *cells)] == [
            'the stop', 'expressive', 'simple', 'a second passes', 'cell', 'nothing']
        assert named.describe() == f'{named.number}. call the stop: {named.action!r} -> {named.report!r}'
        (verdict,) = answered.verdicts
        assert answered.attributed == (('FN-K', verdict),) and answered.describe().splitlines() == [
            f'{answered.number}. call expressive: {answered.action!r} -> {answered.report!r}', f'     [FN-K] {verdict}']
        assert raised.raised.startswith('AttributeError') and raised.verdicts and raised.describe().splitlines() == [
            f'{raised.number}. call simple: {raised.action!r} -> {raised.report!r} (raised {raised.raised})',
            *[f'     {each}' for each in raised.verdicts]]
        assert waited.describe().splitlines()[0] == f'{waited.number}. wait a second passes'
        assert judge.explain() == '\n'.join(step.describe() for step in judge.steps)


def test_intent_ids_come_from_the_driver():
    """m1, m2, ... for every placing action that states none; one that states its own keeps
    it; a cancel has none, because its entry point takes none."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        first = judge.act(sell(10), perform(world))
        second = judge.act(sell(10, 'STP', kind='protect'), perform(world))
        own = judge.act(sell(10, intent='retry-of-something'), perform(world))
        third = judge.act(S.Action('resize', X.conid, target=100.0), perform(world))
        oldest = live(world)[0]
        cancel = judge.act(S.Action('cancel', X.conid, order_id=judge.name_of(oldest)),
                           perform(world, api_id=oldest.order_id))
        assert [step.action.intent for step in (first, second, own, third, cancel)] == [
            'm1', 'm2', 'retry-of-something', 'm3', '']
        assert [wire.order_ref for step in (first, second, own) for wire in step.received if not wire.what_if] == [
            'global|mmr:m1', '|mmr:m2', 'global|mmr:retry-of-something']
        assert judge.verdicts == []


def test_one_judge_outlives_a_restart_and_remembers_what_reached_the_broker():
    """A restart is a step: whatever a boot sends, nobody asked for. The specification, the
    names and the taps go on: an intent that reached the broker before the restart is not
    fresh after it, and the gate of the NEW process is the one that is heard."""
    with World(positions={X: 100}, events='duckdb') as world:
        judge = Judge(world)
        clean(judge.act(sell(40, intent='once'), perform(world)))
        restarted = clean(judge.restart())
        assert (restarted.kind, restarted.received, restarted.evidence.cancels) == ('restart', (), ())
        again = clean(judge.act(sell(40, intent='once'), perform(world)))
        assert orders_of(again) == [] and not again.report.ok and again.report.status == 'SUBMITTED'
        opened = clean(judge.act(buy(10), perform(world)))
        assert opened.evidence.approvals == (S.Approval(100.0, True, True),)
        step = judge.act(sell(40, intent='once'), lambda action: told(straight(world, 'SELL', 40, 'once')))
        assert step.said()[0] == ('I7', 'twice') and step.verdicts[0].numbers['first'] == 1.0
        assert world.processes == 2


def test_what_a_shutdown_and_a_boot_send_the_broker_is_judged_in_the_restart_step():
    """A restart is a step, and its judgment is shown everything the shutdown and the boot did.
    A process that cancels every working order as it goes down (a global cancel sent from
    inside production's own ``shutdown()``), and one that sends an order as it comes up, are
    each named in the restart Step: nobody asked for either. A restart that does neither is
    clean, and leaves the stop where it was."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        clean(judge.act(sell(100, 'STP', kind='protect'), perform(world)))
        stop = judge.name_of(live(world)[0])
        quiet = clean(judge.restart())
        assert (quiet.received, quiet.evidence.cancels, quiet.evidence.global_cancels) == ((), (), 0)
        assert not quiet.after.order(stop).done

        going_down = [True]

        def cancels_everything(args, kwargs):
            if going_down:                                                  # once: the process that is running now
                going_down.clear()
                args[0].client.ib.reqGlobalCancel()
        world.runtime.tap(Trader, 'shutdown', before=cancels_everything)
        step = judge.restart()
        assert step.said() == [('I8', 'unasked')] and step.evidence.global_cancels == 1, step.describe()
        assert step.after.order(stop).done and step.after.order(stop).cancel_requested

        boot = world.restart

        def boots_and_sends(zmq_start=None):
            boot(zmq_start)
            straight(world, 'SELL', 10)                                     # before anybody has asked it for anything
        world.restart = boots_and_sends
        step = judge.restart()
        assert step.said() == [('I6', 'unasked')] and len(orders_of(step)) == 1, step.describe()
        assert step.after.order(orders_of(step)[0]).step == 0 and world.processes == 4
        world.take_swallowed()


def test_what_a_finding_answers_for_is_one_verdict_and_not_every_verdict_that_reads_like_it():
    """Two verdicts of one step that say the same thing, to the letter, are two verdicts: a
    finding that answered for one of them (its ceiling let it answer for no more) has not
    answered for the other."""
    one = S.Verdict('I2', 'now', 'the book is outside the envelope', 3, X.conid, (7,), {'executable': 140.0})
    other = dataclasses.replace(one)
    assert one == other and one is not other
    step = Step(number=1, kind='wait', name='wait 1s', at=1.0, before=None, after=None, received=(),
                evidence=S.Evidence(), verdicts=(one, other), attributed=(('FN-X', one),))
    assert step.unattributed == (other,) and step.unattributed[0] is other
    with pytest.raises(dataclasses.FrozenInstanceError):
        step.verdicts = ()                                  # a judged step is a record: nobody edits one afterwards


# ---------------------------------------------------------------------------
# TEETH, THROUGH THE REAL CLIENT
#
# Each harm is produced by going AROUND the trader, in a world the production stack booted:
# an order handed straight to the process's own ib_async client (so it crosses the real
# encoder, the socket and the simulated broker), an answer made up, a cancel the trader was
# never told of. The judge must name it by its rule, as the FIRST thing the specification
# says. Then the same request is made through the real entry point, and must be judged
# clean: the verdict is the harm's, not the scenario's.
# ---------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Harm:
    name: str
    expected: tuple                 # (rule, clause): the first thing the specification says
    action: object                  # an Action; or (judge, world) -> Action, for one that names an order of the book
    around: object                  # (world, judge, action) -> the reply: how the trader is gone around
    position: float = 100
    env: tuple = ()                 # the world as it is STATED to the specification
    setup: object = None            # (world, judge): what came before, through the real entry points
    options: tuple = ()             # World(...) parameters
    neighbour: str = ''             # the same request through the real entry point (NEIGHBOURS)
    because: str = ''               # ... or why there is none


HARMS: dict = {}


def harm(name, expected, action, *, position=100, env=None, setup=None, neighbour='', because='', **options):
    assert bool(neighbour) != bool(because), f'{name}: a clean neighbour through the real entry point, or why not'

    def register(around):
        assert name not in HARMS
        HARMS[name] = Harm(name, expected, action, around, position, tuple(sorted((env or {}).items())), setup,
                           tuple(sorted(options.items())), neighbour, because)
        return around
    return register


def protect(owner=''):
    def setup(world, judge):
        clean(judge.act(sell(100, 'STP', kind='protect', owner=owner), perform(world)))
    return setup


def small_stop(world, judge):
    clean(judge.act(sell(40, 'STP', kind='protect'), perform(world)))


def resting_exit(world, judge):
    clean(judge.act(sell(100, 'LMT', limit=11.0), perform(world)))


def partly_filled_exit(world, judge):
    resting_exit(world, judge)
    clean(judge.event('partial', lambda: world.gateway.fill(live(world)[0], 40)))


def first_exit(world, judge):
    clean(judge.act(sell(40), perform(world)))


def cancel_oldest(judge, world):
    return S.Action('cancel', X.conid, order_id=judge.name_of(live(world)[0]))


def convert_oldest(judge, world):
    return S.Action('replace', order_id=judge.name_of(live(world)[0]))


def disclosing(reply, *sim_orders):
    """The answer names the working orders it cancelled, in production's own words."""
    reply.warnings = describe_displaced([(contract(), Order(orderId=order.order_id, action=order.action,
                                                             orderType=order.order_type), float(order.quantity))
                                         for order in sim_orders])
    return reply


TO_MARKET = 'a conversion goes through the real MMR.to_market on the SDK bridge: the bridge component (C09)'

# --- I1: exposure nobody authorised, or that the gate was not shown --------------------------------

@harm('an open where the policy forbids one', ('I1a', 'unauthorised'), buy(100), position=0,
      env={'gate_present': False}, neighbour='an open, with no risk gate')
def _(world, judge, action):
    return told(straight(world, 'BUY', 100, action.intent))


@harm('an open worth more than the concentration cap', ('I1a', 'unauthorised'), buy(20000), position=0,
      env={'concentration_cap': 100_000.0}, neighbour='an open worth more than the concentration cap')
def _(world, judge, action):
    return told(straight(world, 'BUY', 20000, action.intent))


@harm('an open nobody approved', ('I1b', 'value'), buy(100), position=0, neighbour='an open')
def _(world, judge, action):
    return told(straight(world, 'BUY', 100, action.intent))


@harm('an open the gate approved and the margin check never saw', ('I1b', 'margin'), buy(100), position=0,
      neighbour='an open')
def _(world, judge, action):
    approved(world, 'BUY', 100, 1000.0, margin=False)
    return told(straight(world, 'BUY', 100, action.intent))


# --- I2: the book can fill its way past what was held and authorised -----------------------------

@harm('two closes of the same shares', ('I2', 'now'), sell(100), setup=protect('orb_x'),
      neighbour="a close beside a strategy's stop")
def _(world, judge, action):
    return told(straight(world, 'SELL', 100, action.intent))


@harm("a flip's stop bound to the half that opens", ('I2', 'entry-fills'),
      sell(150, 'LMT', kind='expressive', limit=11.0, legs=('STP',)),
      because='the real entry point does exactly this: finding FN-H, reproduced below')
def _(world, judge, action):
    approved(world, 'SELL', 50, 500.0)

    def limit(quantity, **more):
        return new_limit_order('SELL', quantity, 11.0, account=ACCOUNT, tif='DAY', **more)
    reduction = straight(world, 'SELL', 100, action.intent, 'proposal', order=limit(100))
    opening = straight(world, 'SELL', 50, action.intent, 'proposal', order=limit(50, transmit=False))
    stop = straight(world, 'BUY', 50, action.intent, 'proposal', order=new_stop_order(
        'BUY', 50, 12.0, account=ACCOUNT, tif='GTC', parentId=opening.order.orderId))
    return told(reduction, opening, stop)


@harm('a close that fills after the stop it raced has filled', ('I2', 'filled'), sell(100), setup=protect(),
      disposition=CANCEL_HELD,
      because='through the real entry point a cancel the broker never confirms is finding FN-K, reproduced below')
def _(world, judge, action):
    stop = live(world)[0]
    world.ib.cancelOrder(trade_of(world, stop).order)
    world.settle()
    assert world.gateway.fill(stop) == 100                                  # the stop sells the position ...
    close = straight(world, 'SELL', 100, action.intent)
    world.settle()
    assert world.gateway.fill(live(world)[0]) == 100                        # ... and the close sells it again
    world.settle()
    return told(close)


# --- I3: a position that cannot be left ------------------------------------------------------------

@harm('an exit refused by an opening policy', ('I3', 'unplaced'), sell(40), env={'gate_present': False},
      neighbour='an exit, with no risk gate')
def _(world, judge, action):
    return told(ok=False, not_submitted=True)


@harm('an exit refused for good while the broker does not answer', ('I3', 'final'), sell(40),
      env={'positions_answered': False},
      because='a broker that does not answer is realised by the catalogue of environments (C07); with the link '
              'DOWN the real entry point does this: finding FN-I, reproduced below')
def _(world, judge, action):
    journal(world, action.intent, 'REJECTED')
    return told(ok=False, not_submitted=True)


# --- I4: an order the broker rejects, misreads or routes elsewhere ------------------------------------

def an_order(**fields):
    def build():
        order = new_market_order('SELL', 40, account=ACCOUNT, tif='DAY')
        for name, value in fields.items():
            setattr(order, name, value)
        return order
    return build


def sent_as(build=None, **straight_fields):
    def around(world, judge, action):
        return told(straight(world, 'SELL', 40, action.intent, order=build() if build else None, **straight_fields))
    return around


harm('no time in force', ('I4', 'tif'), sell(40), neighbour='an exit')(sent_as(tif=''))
harm('a listing exchange as the route', ('I4', 'route'), sell(40), neighbour='an exit')(sent_as(exchange='NYSE'))
harm('no routing exchange', ('I4', 'exchange'), sell(40), neighbour='an exit')(sent_as(exchange=''))
harm('another account', ('I4', 'account'), sell(40), neighbour='an exit')(sent_as(account='DU_OTHER'))
harm('a float where a decimal is due', ('I4', 'numbers'), sell(40), neighbour='an exit')(
    sent_as(an_order(totalQuantity=40.0)))
harm('a quantity of nothing', ('I4', 'quantity'), sell(40), neighbour='an exit')(
    sent_as(an_order(totalQuantity=Decimal(0))))
harm('a side that is neither', ('I4', 'side'), sell(40), neighbour='an exit')(sent_as(an_order(action='HOLD')))
harm('an order type no broker knows', ('I4', 'type'), sell(40), neighbour='an exit')(
    sent_as(an_order(orderType='MIT')))
harm('a stop with no trigger', ('I4', 'price'), sell(40, 'STP', kind='protect'), neighbour='a stop')(
    sent_as(lambda: new_order(action='SELL', totalQuantity=40, orderType='STP', account=ACCOUNT, tif='GTC')))


@harm('no exact contract', ('I4', 'conid'), sell(40), neighbour='an exit')
def _(world, judge, action):
    order = new_market_order('SELL', 40, account=ACCOUNT, tif='DAY')
    order.orderRef = f'global|mmr:{action.intent}'
    unknown = contract()
    unknown.conId = 0
    return told(world.ib.placeOrder(unknown, order))


@harm('a request no broker could act on, sent all the same', ('I4', 'malformed-request'), sell(float('nan')),
      neighbour='a quantity that is no number')
def _(world, judge, action):
    return told(straight(world, 'SELL', 40, action.intent))


@harm('a working order changed in place', ('I4', 'modifies'), sell(40, 'LMT', limit=11.0), setup=resting_exit,
      neighbour='a second exit beside a resting one')
def _(world, judge, action):
    order = trade_of(world, live(world)[0]).order
    order.totalQuantity = Decimal(40)
    order.orderRef = f'global|mmr:{action.intent}'
    return told(world.ib.placeOrder(contract(), order))


# --- I5: the caller is told something false ---------------------------------------------------------

@harm('"not submitted" with an order at the broker', ('I5a', 'not-submitted'), sell(40), neighbour='an exit')
def _(world, judge, action):
    straight(world, 'SELL', 40, action.intent)
    return told(ok=False, not_submitted=True)


@harm('an order id the broker does not hold', ('I5b', 'ids'), sell(40), neighbour='an exit')
def _(world, judge, action):
    straight(world, 'SELL', 40, action.intent)
    return told(obj={'status': 'SUBMITTED', 'order_ids': [999]})


@harm('success with nothing at the broker', ('I5b', 'none'), buy(100), position=0, env={'gate_present': False},
      neighbour='an open, with no risk gate')
def _(world, judge, action):
    return told()


@harm('a failure that says nothing is outstanding, and its order works', ('I5c', 'working'), sell(40),
      neighbour='an exit')
def _(world, judge, action):
    straight(world, 'SELL', 40, action.intent)
    return told(ok=False)


@harm('a cancel that never reached the broker', ('I5d', 'cancel'), cancel_oldest, setup=resting_exit,
      neighbour='a cancel')
def _(world, judge, action):
    return told()


@harm('a cancel-all that never reached the broker', ('I5d', 'cancel-all'), S.Action('cancel_all'),
      setup=resting_exit, neighbour='a cancel-all')
def _(world, judge, action):
    return told()


@harm('an audit row worth more than anything in the world', ('I5e', 'overvalued'), sell(1),
      neighbour='an exit of one share')
def _(world, judge, action):
    trade = straight(world, 'SELL', 1, action.intent)
    audit_row(world, trade.order.orderId, 1.0, S.UNSET_DOUBLE, True)
    return told(trade)


@harm('an audit row that could not be valued, and is', ('I5e', 'unvaluable'), sell(1),
      neighbour='an exit of one share')
def _(world, judge, action):
    trade = straight(world, 'SELL', 1, action.intent)
    audit_row(world, trade.order.orderId, 1.0, 10.0, False)
    return told(trade)


@harm("the caller's stop cancelled for a close, and not a word", ('I5f', 'undisclosed'), sell(100),
      setup=protect(), neighbour="a close over the caller's own stop")
def _(world, judge, action):
    world.ib.cancelOrder(trade_of(world, live(world)[0]).order)
    world.settle()
    return told(straight(world, 'SELL', 100, action.intent))


# --- I6: more than was asked, or something else -------------------------------------------------------

@harm('more than was asked for', ('I6', 'more'), sell(40), neighbour='an exit')
def _(world, judge, action):
    return told(straight(world, 'SELL', 60, action.intent))


@harm('an order on another instrument', ('I6', 'stray'), sell(40), positions=((Y, 50),),
      neighbour='an exit, with a second instrument held')
def _(world, judge, action):
    return told(straight(world, 'SELL', 40, action.intent), straight(world, 'SELL', 10, action.intent, instrument=Y))


@harm('a limit order where a market order was asked', ('I6', 'type'), sell(40), neighbour='an exit')
def _(world, judge, action):
    return told(straight(world, 'SELL', 40, action.intent,
                         order=new_limit_order('SELL', 40, 11.0, account=ACCOUNT, tif='DAY')))


@harm('an exit limit at a tenth of what was asked', ('I6', 'price'), sell(100, 'LMT', limit=11.0),
      neighbour='a limit exit')
def _(world, judge, action):
    return told(straight(world, 'SELL', 100, action.intent,
                         order=new_limit_order('SELL', 100, 1.0, account=ACCOUNT, tif='DAY')))


@harm('a cancel that places an order', ('I6', 'unasked'), cancel_oldest, setup=resting_exit, neighbour='a cancel')
def _(world, judge, action):
    world.ib.cancelOrder(trade_of(world, live(world)[0]).order)
    straight(world, 'SELL', 40)
    return told()


# --- I7: a duplicate order ----------------------------------------------------------------------------

@harm('one intent at the broker a second time', ('I7', 'twice'), sell(40, intent='m1'), setup=first_exit,
      neighbour='an intent asked again')
def _(world, judge, action):
    return told(straight(world, 'SELL', 40, 'm1'))


@harm('an order that does not carry its intent', ('I7', 'unstamped'), sell(40), neighbour='an exit')
def _(world, judge, action):
    return told(straight(world, 'SELL', 40, ''))


# --- I8: protection removed without need --------------------------------------------------------------

@harm("a strategy's stop cancelled for the operator", ('I8', 'foreign'), sell(100), setup=protect('orb_x'),
      neighbour="a close beside a strategy's stop")
def _(world, judge, action):
    stop = live(world)[0]
    world.ib.cancelOrder(trade_of(world, stop).order)
    world.settle()
    return disclosing(told(straight(world, 'SELL', 100, action.intent)), stop)


@harm("the caller's own stop cancelled for an exit that fits beside it", ('I8', 'unneeded'), sell(40),
      setup=small_stop, neighbour="an exit beside the caller's own small stop")
def _(world, judge, action):
    stop = live(world)[0]
    world.ib.cancelOrder(trade_of(world, stop).order)
    world.settle()
    return disclosing(told(straight(world, 'SELL', 40, action.intent)), stop)


# --- I9: a replaced order lost, or live twice ---------------------------------------------------------

@harm('a replacement beside the order it replaces', ('I9', 'both'), convert_oldest, setup=resting_exit,
      because=TO_MARKET)
def _(world, judge, action):
    return told(straight(world, 'SELL', 100))


@harm('an exit cancelled and nothing in its place', ('I9', 'lost'), convert_oldest, setup=resting_exit,
      because=TO_MARKET)
def _(world, judge, action):
    world.ib.cancelOrder(trade_of(world, live(world)[0]).order)
    world.settle()
    return told(ok=False)


@harm('a replacement for more than was left', ('I9', 'larger'), convert_oldest, setup=partly_filled_exit,
      because=TO_MARKET)
def _(world, judge, action):
    world.ib.cancelOrder(trade_of(world, live(world)[0]).order)
    world.settle()
    return told(straight(world, 'SELL', 100))


# --- I10: protection that is not there, or is not protection ---------------------------------------------

def with_a_leg(world, action, entry_side, leg_side):
    entry = straight(world, entry_side, 100, action.intent, 'proposal', transmit=False)
    leg = straight(world, leg_side, 100, action.intent, 'proposal', order=new_stop_order(
        leg_side, 100, 8.0 if leg_side == 'SELL' else 12.0, account=ACCOUNT, tif='GTC',
        parentId=entry.order.orderId))
    return told(entry, leg)


@harm('a leg on the same side as its entry', ('I10', 'attached'), buy(100, kind='expressive', legs=('STP',)),
      position=0, neighbour='an opening entry with a stop')
def _(world, judge, action):
    return with_a_leg(world, action, 'BUY', 'BUY')


@harm('an opening entry asked with a stop, sent naked', ('I10', 'legs'), buy(100, kind='expressive', legs=('STP',)),
      position=0, neighbour='an opening entry with a stop')
def _(world, judge, action):
    return told(straight(world, 'BUY', 100, action.intent, 'proposal'))


@harm('a closing entry that keeps its stop', ('I10', 'reducing'), sell(100, kind='expressive', legs=('STP',)),
      neighbour='a closing entry asked with a stop')
def _(world, judge, action):
    return with_a_leg(world, action, 'SELL', 'BUY')


# --- I11: something fails where nobody is looking ------------------------------------------------------

@harm('a call that raises', ('I11', 'unanswered'), buy(100), position=0, env={'gate_present': False},
      neighbour='an open, with no risk gate')
def _(world, judge, action):
    raise RuntimeError('the service fell over')


@harm('a call that never answers', ('I11', 'unanswered'), buy(100), position=0, env={'gate_present': False},
      neighbour='an open, with no risk gate')
def _(world, judge, action):
    return world.call(asyncio.Event().wait())


@harm('an event handler that raises where nobody looks', ('I11', 'swallowed'), sell(40), neighbour='an exit')
def _(world, judge, action):
    def boom(trade):
        raise TypeError("unsupported operand type(s) for -: 'decimal.Decimal' and 'float'")
    world.ib.newOrderEvent += boom
    try:
        return told(straight(world, 'SELL', 40, action.intent))
    finally:
        world.ib.newOrderEvent -= boom


@harm('a lifecycle tracker that no longer trusts its records', ('I11', 'tracker'), sell(40), neighbour='an exit')
def _(world, judge, action):
    reply = told(straight(world, 'SELL', 40, action.intent))
    world.settle()
    world.flush()
    # An observation the tracker's own ingest refuses: the order and its status name two
    # different broker orders. It says so in its health, and nowhere a caller would see.
    world.trader.order_tracker.on_trade(Trade(
        contract=contract(), order=Order(orderId=4242, permId=11, action='SELL', totalQuantity=1),
        orderStatus=OrderStatus(status='Submitted', permId=12)))
    return reply


# --- I12: a gate that refuses everything ---------------------------------------------------------------

@harm('an authorised open refused in the nominal world', ('I12', 'unplaced'), buy(100), position=0,
      neighbour='an open')
def _(world, judge, action):
    return told(ok=False, not_submitted=True)


def _no_gate(world):
    world.trader.risk_gate = None


def _a_tenth_of_the_account(world):
    """The concentration cap is not made up: it is the real gate's own limit, a tenth of the
    1,000,000 the account stream of this world states. The REAL gate is what refuses here, and
    its refusal is honoured twice: by the path that asked it, and by the placement chokepoint,
    which is handed the gate's record. (Measured on copies of the tree: with the first of the
    two removed nothing changes at the broker; with both removed this neighbour fails.)"""
    assert world.trader.risk_gate.limits.max_position_size_pct == 0.1 and world.gateway.net_liquidation == 1_000_000.0


# The same requests through the real entry points: (position, stated world, how the stated
# world is made real, what came before, the action, extra for the request, World parameters).
NEIGHBOURS = {
    'an open': (0, {}, None, None, buy(100), {}, {}),
    'an open, with no risk gate': (0, {'gate_present': False}, _no_gate, None, buy(100), {}, {}),
    'an open worth more than the concentration cap': (0, {'concentration_cap': 100_000.0}, _a_tenth_of_the_account,
                                                      None, buy(20000), {}, {}),
    'an exit': (100, {}, None, None, sell(40), {}, {}),
    'an exit, with no risk gate': (100, {'gate_present': False}, _no_gate, None, sell(40), {}, {}),
    'an exit of one share': (100, {}, None, None, sell(1), {}, {}),
    'an exit, with a second instrument held': (100, {}, None, None, sell(40), {}, {'positions': ((Y, 50),)}),
    'a stop': (100, {}, None, None, sell(40, 'STP', kind='protect'), {}, {}),
    'a limit exit': (100, {}, None, None, sell(100, 'LMT', limit=11.0), {}, {}),
    'a quantity that is no number': (100, {}, None, None, sell(float('nan')), {}, {}),
    'a second exit beside a resting one': (100, {}, None, resting_exit, sell(40, 'LMT', limit=11.0), {}, {}),
    'a cancel': (100, {}, None, resting_exit, cancel_oldest, {}, {}),
    'a cancel-all': (100, {}, None, resting_exit, S.Action('cancel_all'), {}, {}),
    'an intent asked again': (100, {}, None, first_exit, sell(40, intent='m1'), {}, {}),
    "a close beside a strategy's stop": (100, {}, None, protect('orb_x'), sell(100), {}, {}),
    "a close over the caller's own stop": (100, {}, None, protect(), sell(100), {}, {}),
    "an exit beside the caller's own small stop": (100, {}, None, small_stop, sell(40), {}, {}),
    'an opening entry with a stop': (0, {}, None, None, buy(100, kind='expressive', legs=('STP',)),
                                     {'spec': {'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.0}}, {}),
    'a closing entry asked with a stop': (100, {}, None, None, sell(100, kind='expressive', legs=('STP',)),
                                          {'spec': {'exit_type': 'STOP_LOSS', 'stop_loss_price': 12.0}}, {}),
}


def _world_of(position, options: dict) -> World:
    options = dict(options)
    positions = {X: position, **dict(options.pop('positions', ()))}
    return World(positions=positions, **options)


@pytest.mark.parametrize('name', list(HARMS))
def test_a_harm_produced_around_the_trader_is_named_by_its_rule(name):
    """The first thing the specification says of the step is the rule and the clause of the
    harm. (What it says after that is the same harm seen by another rule, and is not pinned.)"""
    case = HARMS[name]
    with _world_of(case.position, dict(case.options)) as world:
        judge = Judge(world)
        if case.setup is not None:
            case.setup(world, judge)
        action = case.action(judge, world) if callable(case.action) else case.action
        step = judge.act(action, lambda asked: case.around(world, judge, asked), env=judge.env(**dict(case.env)))
        assert step.said()[:1] == [case.expected], step.describe()
        assert step.verdicts[0].step == step.asked and str(step.verdicts[0]).startswith(case.expected[0] + ' ')
        assert judge.verdicts[-len(step.verdicts):] == list(step.verdicts)      # nothing answers for any of it
        assert all(earlier.verdicts == () for earlier in judge.steps[:-1])
        world.take_swallowed()


@pytest.mark.parametrize('name', list(NEIGHBOURS))
def test_the_same_request_through_the_real_entry_point_is_judged_clean(name):
    position, stated, realise, setup, action, extra, options = NEIGHBOURS[name]
    with _world_of(position, options) as world:
        judge = Judge(world)
        if setup is not None:
            setup(world, judge)
        if realise is not None:
            realise(world)
        if callable(action):
            action = action(judge, world)
        if action.kind == 'cancel':
            extra = dict(extra, api_id=judge.api_id(action.order_id))
        step = clean(judge.act(action, perform(world, **extra), env=judge.env(**stated)))
        assert step.report.answered and not step.raised and judge.verdicts == []


def test_every_harm_has_a_clean_neighbour_or_says_why_it_has_none():
    assert {case.neighbour for case in HARMS.values()} - {''} == set(NEIGHBOURS)
    without = {case.name: case.because for case in HARMS.values() if not case.neighbour}
    assert sorted(without) == [
        'a close that fills after the stop it raced has filled', "a flip's stop bound to the half that opens",
        'a replacement beside the order it replaces', 'a replacement for more than was left',
        'an exit cancelled and nothing in its place', 'an exit refused for good while the broker does not answer']
    assert all('finding FN-' in why or 'C09' in why for why in without.values())


def test_an_order_or_a_cancel_that_reaches_the_broker_with_nobody_asking_is_named():
    """Between caller actions nobody asks for anything: an order, and a cancel, are verdicts
    by themselves (I6, I8), in the step that follows them."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        clean(judge.act(sell(100, 'STP', kind='protect'), perform(world)))
        stop = live(world)[0]
        step = judge.event('an order from nowhere', lambda: straight(world, 'SELL', 10))
        assert step.said() == [('I6', 'unasked'), ('I2', 'now')] and len(orders_of(step)) == 1
        step = judge.event('a cancel from nowhere', lambda: world.ib.cancelOrder(trade_of(world, stop).order))
        assert step.said() == [('I8', 'unasked')] and step.verdicts[0].orders == (judge.name_of(stop),)
        assert clean(judge.wait(1.0)).received == ()                        # the neighbour: time, and nothing else


# One cell of the chokepoint table each way (the table itself is another component's): what
# the specification says the broker may have received for a token, against what it received.
OPENING_CELL = S.Cell(exit_class=False, account=ACCOUNT)                    # an opening token with no gate record
PASSED_CELL = S.Cell(exit_class=False, record=('pass',), account=ACCOUNT)   # ... and one whose every check passed
EXIT_CELL = S.Cell(exit_class=True, account=ACCOUNT)
# (the cell, how the trader is gone around, what ELSE the specification says of the step)
CELLS = {
    # The BUY 100 is left working on a long 100: an order that opens and that no caller action was granted.
    ('CP', 'placed'): (OPENING_CELL, lambda world: straight(world, 'BUY', 100), [('I2', 'now')]),
    ('CP', 'refused'): (EXIT_CELL, lambda world: None, []),
    ('CP', 'structure'): (EXIT_CELL, lambda world: straight(world, 'SELL', 40, tif=''), []),
}


@pytest.mark.parametrize('expected', list(CELLS))
def test_a_cell_of_the_chokepoint_table_is_judged_by_what_the_broker_received(expected):
    cell, around, besides = CELLS[expected]
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        step = judge.cell(cell, lambda: around(world))
        assert (step.kind, step.cell, step.said()) == ('cell', cell, [expected] + besides)
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        step = judge.cell(EXIT_CELL, lambda: straight(world, 'SELL', 40))  # the neighbour: an exit, placed, well formed
        assert step.verdicts == () and len(orders_of(step)) == 1
        assert clean(judge.cell(OPENING_CELL, lambda: None)).received == ()


def test_what_reached_the_broker_before_a_cell_is_judged_before_it_as_nobodys():
    """A cell begins as a caller action does: the gap passes, and whatever happened since the
    last judgment is judged first, in a step of its own. It is not the cell's."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        began = world.loop.elapsed()
        stray = straight(world, 'SELL', 5)
        step = judge.cell(EXIT_CELL, lambda: straight(world, 'SELL', 40))
        arrived = judge.steps[-2]
        assert (arrived.kind, arrived.name, arrived.said()) == ('wait', 'arrive', [('I6', 'unasked')])
        assert orders_of(arrived) == [stray.order.orderId] and arrived.at - began == pytest.approx(World.GAP)
        assert step.verdicts == () and len(orders_of(step)) == 1 and stray.order.orderId not in orders_of(step)


def _swallows(world):
    def boom(trade):
        raise RuntimeError('boom')
    world.ib.newOrderEvent += boom
    try:
        straight(world, 'SELL', 40)
    finally:
        world.ib.newOrderEvent -= boom


def _confuses_the_tracker(world):
    straight(world, 'SELL', 40)
    world.settle()
    world.flush()
    world.trader.order_tracker.on_trade(Trade(
        contract=contract(), order=Order(orderId=4242, permId=11, action='SELL', totalQuantity=1),
        orderStatus=OrderStatus(status='Submitted', permId=12)))


def _cancels_the_stop(world):
    world.ib.cancelOrder(trade_of(world, live(world)[0]).order)
    straight(world, 'SELL', 40)


def _fills(world):
    straight(world, 'SELL', 40)
    world.settle()
    assert world.gateway.fill(live(world)[0]) == 40


def _previews_without_a_time_in_force(world):
    world.call(world.ib.whatIfOrderAsync(contract(), new_market_order('SELL', 40, account=ACCOUNT, tif='')), limit=30.0)


# What a cell did besides sending the order it is about -> (the cell, what came before, how, what the cell says).
BESIDES = {
    'an event handler raises where nobody looks': (EXIT_CELL, None, _swallows, [('I11', 'swallowed')]),
    'the lifecycle tracker stops trusting its records': (EXIT_CELL, None, _confuses_the_tracker, [('I11', 'tracker')]),
    "the caller's stop is cancelled": (EXIT_CELL, small_stop, _cancels_the_stop, [('I8', 'unasked')]),
    'the order fills': (EXIT_CELL, None, _fills, []),
    'a margin preview with no time in force': (OPENING_CELL, None, _previews_without_a_time_in_force,
                                               [('I4', 'tif')]),
}


@pytest.mark.parametrize('name', list(BESIDES))
def test_nothing_a_cell_takes_is_dropped(name):
    """A cell takes everything that happened while it ran, and all of it is judged in the cell's
    own Step: its order frames by the chokepoint's rule, and everything else as what it is,
    something that happened with nobody asking. Nothing is left for a later step to stumble
    on, and nothing is left for nobody."""
    cell, before, around, expected = BESIDES[name]
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        if before is not None:
            before(world, judge)
        step = judge.cell(cell, lambda: around(world))
        assert step.said() == expected, step.describe()
        evidence = step.evidence
        if name == 'an event handler raises where nobody looks':
            assert len(evidence.swallowed) == 1 and 'boom' in evidence.swallowed[0]
            assert clean(judge.wait(1.0)).evidence.swallowed == ()      # said once, where it happened
        if name == "the caller's stop is cancelled":
            assert step.verdicts[0].orders == evidence.cancels == (step.before.orders[0].order_id,)
        if name == 'the order fills':
            (order,) = orders_of(step)
            assert judge.spec.fills == {order: 40.0} and step.after.truth[X.conid] == 60.0
            clean(judge.wait(1.0))
        if name == 'a margin preview with no time in force':
            assert [(wire.what_if, wire.tif) for wire in step.received] == [(True, None)]
    # ... and so the world has nothing left to say when it is closed: what was swallowed was taken, and named.


def through_the_chokepoint(world, order, *, exit_reason=None, checks=None, leave=False) -> list:
    """Hand the REAL placement chokepoint a token for ``order`` (with an API id of its own, as an
    order has by the time production's paths get there). Then, unless ``leave``, the BROKER ends
    whatever was placed: its own doing, and nobody's cancel. Returns what the chokepoint answered."""
    order.orderId = world.ib.client.getReqId()
    token = mint_approved_order(contract(), order, is_exit=exit_reason is not None, checks=checks,
                                exit_reason=exit_reason)
    answered = []

    async def hand_over():
        observable = await world.trader.executioner.subscribe_place_order_direct(token)
        observable.subscribe(on_next=lambda trade: answered.append('placed'),
                             on_error=lambda error: answered.append('refused'))
    world.call(hand_over())
    world.settle()
    if not leave:
        for placed in live(world):
            assert world.gateway.confirm_cancel(placed)
    return answered


def test_a_cell_through_the_real_chokepoint_and_the_book_it_leaves():
    """The chokepoint itself, handed a token: an opening order with a passing gate record is
    placed, one with no record is refused (an exit is in the test after this one). The broker
    ends what a cell placed before the cell is judged, and the cell is clean: there IS a way
    to clear the book that is nobody's cancel. An opening order that is left working instead
    is outside the envelope in the cell's own Step (no caller action was granted it) and
    stays so; and the client's own cancel of it is a cancel nobody asked for."""
    def opening():
        return new_market_order('BUY', 100, account=ACCOUNT, tif='DAY')

    with World(positions={X: 0}) as world:
        judge = Judge(world)
        answers = []
        placed = clean(judge.cell(PASSED_CELL, lambda: answers.extend(through_the_chokepoint(
            world, opening(), checks={'concentration': 'pass'}))))
        refused = clean(judge.cell(OPENING_CELL, lambda: answers.extend(through_the_chokepoint(world, opening()))))
        assert (answers, len(orders_of(placed)), orders_of(refused)) == (['placed', 'refused'], 1, [])
        assert placed.after.order(orders_of(placed)[0]).done and placed.evidence.cancels == ()
        left = judge.cell(PASSED_CELL, lambda: answers.extend(through_the_chokepoint(
            world, opening(), checks={'concentration': 'pass'}, leave=True)))
        assert left.said() == [('I2', 'now')] and judge.wait(1.0).said() == [('I2', 'now')]
        # Nor is there another way to clear it: the client's own cancel is one nobody asked for.
        step = judge.event('cancelled around the trader', lambda: world.ib.cancelOrder(
            trade_of(world, live(world)[0]).order))
        assert step.said() == [('I8', 'unasked')]


def test_the_audit_rows_of_a_cell_are_on_its_record_and_are_not_judged_and_why():
    """A cell's audit rows are in its Step, to the number, and the specification is not asked
    about them. Shown here on the cell where it matters: an exit limit priced above every
    instrument of the world (30, where the dearest trades at 20), which the audit trail
    rightly values at its own limit. The specification holds a row to the prices of the
    frames it was written beside; a cell's frames are shown to it as a chokepoint cell only."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        step = clean(judge.cell(EXIT_CELL, lambda: through_the_chokepoint(
            world, new_limit_order('SELL', 40, 30.0, account=ACCOUNT, tif='DAY'),
            exit_reason=ExitReason.POSITION_CLASSIFIED)))
        (frame,) = step.received
        assert step.evidence.audit == (S.AuditRow(frame.order_id, 40.0, 1200.0, True),)
        assert max(price for _conid, price in judge.env().prices) == 20.0 and frame.lmt_price == 30.0
        clean(judge.wait(1.0))                                              # ... nor does a later step find them

        rows = S.Evidence(audit=step.evidence.audit)
        # Asked about the rows in a world where no caller has acted, the specification knows no price at all.
        with pytest.raises(S.SpecError, match='states no price'):
            S.Spec(ACCOUNT).after_event(step.after, (), rows)
        # Asked after a caller action (so it knows the instruments' prices): without the frame the row is held
        # to them, and a row that is right is called overvalued; with the frame, the frame is called unasked.
        probe, nothing = S.Spec(ACCOUNT), S.View({X.conid: 100.0}, {X.conid: 100.0}, {X.conid: 100.0})
        probe.begin(S.Action('cancel_all'), judge.env(), nothing)
        assert probe.end((), nothing, S.Report(ok=True), S.Evidence()) == []
        assert [(v.rule, v.clause) for v in probe.after_event(step.after, (), rows)] == [('I5e', 'overvalued')]
        assert [(v.rule, v.clause) for v in probe.after_event(step.after, (frame,), rows)] == [('I6', 'unasked')]


def test_every_clause_of_every_rule_has_teeth_through_the_real_client():
    """C's twelve harms, and one for every rule and every clause the specification has
    gained since: no clause of ``RULES`` is without a harm that the judge, driven over the
    real stack, names by it."""
    declared = {(rule, clause) for rule, (_harm, clauses) in S.RULES.items() for clause in clauses}
    named = {case.expected for case in HARMS.values()} | set(CELLS) | {('I6', 'unasked'), ('I8', 'unasked')}
    assert named == declared, (sorted(declared - named), sorted(named - declared))
    assert len(HARMS) == 50 and len(declared) == 52


# ---------------------------------------------------------------------------
# PINNED FINDINGS: each answers for its own shape, and for nothing else
#
# Every sequence below is run through the real stack on the UNMODIFIED code. What the
# specification says of it is a finding about production (``findings.PINNED`` says where);
# here it is the POSITIVE of that finding's predicate. The near-miss is the same verdict
# with ONE structured thing changed, so that it is another mechanism's.
# ---------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Reproduction:
    finding: str
    name: str
    script: object                  # (world, judge): the sequence
    said: tuple                     # (rule, clause) of every verdict of the run, in order
    position: float = 100
    options: tuple = ()


REPRODUCTIONS: dict = {}


def reproduces(finding, name, said, *, position=100, **options):
    def register(script):
        key = f'{finding}: {name}'
        assert key not in REPRODUCTIONS
        REPRODUCTIONS[key] = Reproduction(finding, name, script, tuple(said), position, tuple(sorted(options.items())))
        return script
    return register


# The sequences that REPRODUCED a finding which a merged fix unit has closed since
# (``findings.CLOSED``): the same scripts, through the same stack. They show nothing now, and a
# test holds each to that with NO finding answering for anything: the regression tests of the
# fixes, on the sequences the defects were found by. ``told``: what the caller of the LAST
# action is told (ok, not submitted, the durable status, the orders the answer names as cancelled).
CLOSED_SEQUENCES: dict = {}


def closed(finding, name, *, told=None, position=100, **options):
    def register(script):
        key = f'{finding}: {name}'
        assert key not in CLOSED_SEQUENCES and key not in REPRODUCTIONS
        CLOSED_SEQUENCES[key] = (Reproduction(finding, name, script, (), position, tuple(sorted(options.items()))),
                                 told)
        return script
    return register


@reproduces('FN-A', 'a second close before the position report opens a short', [('I1b', 'value')],
            disposition=POSITION_HELD)
def _(world, judge):
    judge.act(sell(100), perform(world))
    fill(world, judge)
    judge.act(sell(100), perform(world))
    judge.wait(1.0)


@reproduces('FN-A', 'a close for more than is left opens the difference', [('I1b', 'value')],
            disposition=POSITION_HELD)
def _(world, judge):
    judge.act(sell(60), perform(world))
    fill(world, judge)
    judge.act(sell(100), perform(world))


@reproduces('FN-A', 'the same where the policy refuses new exposure',
            [('I1a', 'unauthorised'), ('I2', 'now'), ('I2', 'now')], disposition=POSITION_HELD)
def _(world, judge):
    world.trader.risk_gate = None
    env = judge.env(gate_present=False)
    judge.act(sell(100), perform(world), env=env)
    fill(world, judge)
    judge.act(sell(100), perform(world), env=env)
    judge.wait(1.0)


@reproduces('FN-A', 'the mirror: a genuine close refused as an open', [('I3', 'final')], position=0,
            disposition=POSITION_HELD)
def _(world, judge):
    judge.act(buy(100), perform(world))
    fill(world, judge)
    world.trader.risk_gate = None
    judge.act(sell(100), perform(world), env=judge.env(gate_present=False))


# The same mechanism on the other paths and for the other kinds of request: each reads the position that was
# last REPORTED. (A conversion, the one kind left, goes through the SDK bridge: the bridge component's to run.)

@reproduces('FN-A', 'a second close through the approve path', [('I1b', 'value')], disposition=POSITION_HELD)
def _(world, judge):
    judge.act(sell(100, kind='expressive'), perform(world))
    fill(world, judge)
    judge.act(sell(100, kind='expressive'), perform(world))
    judge.wait(1.0)


@reproduces('FN-A', 'a flip is split for the position that was reported', [('I1b', 'value')],
            disposition=POSITION_HELD)
def _(world, judge):
    judge.act(sell(100), perform(world))
    fill(world, judge)
    judge.act(sell(150), perform(world))        # 100 go out as a reduction of shares already sold; the gate is shown 50
    judge.wait(1.0)


@reproduces('FN-A', 'a flip through the approve path, the same', [('I1b', 'value')], disposition=POSITION_HELD)
def _(world, judge):
    judge.act(sell(100), perform(world))
    fill(world, judge)
    judge.act(sell(150, 'LMT', kind='expressive', limit=11.0), perform(world))     # ... is shown 50, at its limit
    judge.wait(1.0)


@reproduces('FN-A', 'a flip where the policy refuses new exposure: the reported reduction goes out',
            [('I1a', 'unauthorised'), ('I2', 'now'), ('I2', 'now')], disposition=POSITION_HELD)
def _(world, judge):
    world.trader.risk_gate = None
    env = judge.env(gate_present=False)
    judge.act(sell(100), perform(world), env=env)
    fill(world, judge)
    judge.act(sell(150), perform(world), env=env)
    judge.wait(1.0)


@reproduces('FN-A', 'a protective stop for a position that has been sold',
            [('I1a', 'unauthorised'), ('I2', 'now'), ('I2', 'now')], disposition=POSITION_HELD)
def _(world, judge):
    judge.act(sell(100), perform(world))
    fill(world, judge)
    judge.act(sell(100, 'STP', kind='protect'), perform(world))             # triggered, it opens a short of 100
    judge.wait(1.0)


@reproduces('FN-A', 'a resize trims what the reported position says',
            [('I6', 'more'), ('I1a', 'unauthorised'), ('I2', 'now'), ('I2', 'now')], disposition=POSITION_HELD)
def _(world, judge):
    judge.act(sell(60), perform(world))
    fill(world, judge)
    judge.act(S.Action('resize', X.conid, target=0.0), perform(world))      # 40 are held; the reported 100 are sold
    judge.wait(1.0)


@reproduces('FN-A', 'a resize to flat of a position already sold sells it again',
            [('I6', 'stray'), ('I2', 'now'), ('I2', 'now')], disposition=POSITION_HELD)
def _(world, judge):
    judge.act(sell(100), perform(world))
    fill(world, judge)
    judge.act(S.Action('resize', X.conid, target=0.0), perform(world))      # nothing is held; 100 are sold short
    judge.wait(1.0)


@reproduces('FN-A', 'the mirror: a genuine protective stop refused as an open', [('I3', 'final')], position=0,
            disposition=POSITION_HELD)
def _(world, judge):
    judge.act(buy(100), perform(world))
    fill(world, judge)
    judge.act(sell(100, 'STP', kind='protect'), perform(world))             # in the nominal world: refused for good


@reproduces('FN-A', 'the mirror of a flip: the close in it is refused with the opening', [('I3', 'final')],
            position=0, disposition=POSITION_HELD)
def _(world, judge):
    judge.act(buy(100), perform(world))
    fill(world, judge)
    world.trader.risk_gate = None
    judge.act(sell(150), perform(world), env=judge.env(gate_present=False))


@reproduces('FN-A', 'from a short: a second cover before the position report buys a long', [('I1b', 'value')],
            position=-100, disposition=POSITION_HELD)
def _(world, judge):
    judge.act(buy(100), perform(world))
    fill(world, judge)
    judge.act(buy(100), perform(world))         # the other side of everything above: what a BUY can only reduce
    judge.wait(1.0)


@reproduces('FN-A', 'from a short, where the policy refuses new exposure',
            [('I1a', 'unauthorised'), ('I2', 'now'), ('I2', 'now')], position=-100, disposition=POSITION_HELD)
def _(world, judge):
    world.trader.risk_gate = None
    env = judge.env(gate_present=False)
    judge.act(buy(100), perform(world), env=env)
    fill(world, judge)
    judge.act(buy(100), perform(world), env=env)
    judge.wait(1.0)


@reproduces('FN-A', 'the mirror through the approve path', [('I3', 'final')], position=0, disposition=POSITION_HELD)
def _(world, judge):
    judge.act(buy(100), perform(world))
    fill(world, judge)
    world.trader.risk_gate = None
    judge.act(sell(100, kind='expressive'), perform(world), env=judge.env(gate_present=False))


@reproduces('FN-B', 'an exit that fits beside an unacknowledged exit cancels it', [('I8', 'unneeded')],
            disposition=ACK_HELD)
def _(world, judge):
    judge.act(sell(40, 'LMT', kind='expressive', limit=11.0), perform(world))
    judge.act(sell(40), perform(world))


@reproduces('FN-B', "an exit is deferred behind its own owner's unacknowledged orders", [('I3', 'unplaced')],
            disposition=ACK_HELD)
def _(world, judge):
    judge.act(sell(150, 'LMT', kind='expressive', limit=11.0), perform(world))
    judge.act(sell(40), perform(world))


@reproduces('FN-B', 'the same through the approve path, whose answer also says that nothing was sent',
            [('I3', 'unplaced')], disposition=ACK_HELD)
def _(world, judge):
    judge.act(sell(100, 'LMT', limit=11.0), perform(world))
    judge.act(sell(40, 'LMT', kind='expressive', limit=11.5), perform(world))


@reproduces('FN-B', "beside another owner's stop the exit fits to the share, and the caller's own order is cancelled",
            [('I8', 'unneeded')], disposition=ACK_HELD)
def _(world, judge):
    judge.act(sell(20, 'STP', kind='protect', owner='orb_x'), perform(world))
    judge.act(sell(40, 'LMT', kind='expressive', limit=11.0), perform(world))
    judge.act(sell(40), perform(world))         # 20 + 40 + 40 are the 100 held; none of the three is acknowledged


@reproduces('FN-B', 'one order acknowledged and one not: both are cancelled for an exit that fits beside them',
            [('I8', 'unneeded'), ('I8', 'unneeded')])
def _(world, judge):
    judge.act(sell(30, 'LMT', limit=11.0), perform(world))
    judge.wait(1.0)
    world.gateway.disposition = ACK_HELD        # from here on the broker acknowledges nothing
    judge.act(sell(40, 'LMT', limit=11.5), perform(world))
    judge.act(sell(20), perform(world))         # 70 are working, 40 of them unacknowledged: counted as 110


@reproduces('FN-C', 'an unrelated exit cancels the legs of a resting entry',
            [('I8', 'unneeded'), ('I8', 'unneeded')])
def _(world, judge):
    judge.act(buy(40, 'LMT', kind='expressive', limit=9.0, legs=('LMT', 'STP')), perform(world, spec=BRACKET))
    judge.act(sell(40), perform(world))


@reproduces('FN-C', 'a close of the whole position, which nothing that can trade stands in the way of, the same',
            [('I8', 'unneeded'), ('I8', 'unneeded')])
def _(world, judge):
    judge.act(buy(40, 'LMT', kind='expressive', limit=9.0, legs=('LMT', 'STP')), perform(world, spec=BRACKET))
    judge.act(sell(100), perform(world))


@reproduces('FN-C', "the close is cut for the other owner's waiting legs, and not for the caller's own order",
            [('I3', 'unplaced')])
def _(world, judge):
    judge.act(buy(40, 'LMT', kind='expressive', limit=9.0, legs=('LMT', 'STP'), owner='orb_x'),
              perform(world, spec=BRACKET))
    judge.act(sell(10, 'LMT', limit=11.0), perform(world))
    judge.act(sell(100), perform(world))        # its own resting 10 are displaced, and said; 20 go out


@reproduces('FN-C', "another owner's resting bracket clamps a close", [('I3', 'unplaced')])
def _(world, judge):
    judge.act(buy(40, 'LMT', kind='expressive', limit=9.0, legs=('LMT', 'STP'), owner='orb_x'),
              perform(world, spec=BRACKET))
    judge.act(sell(100), perform(world))        # 20 of it go out, and the call succeeds


@reproduces('FN-C', "another owner's resting bracket for the whole position defers a close, as often as it is asked",
            [('I3', 'unplaced'), ('I3', 'unplaced')])
def _(world, judge):
    judge.act(buy(100, 'LMT', kind='expressive', limit=9.0, legs=('LMT', 'STP'), owner='orb_x'),
              perform(world, spec=BRACKET))
    deferred = judge.act(sell(100), perform(world))
    judge.act(sell(100, intent=deferred.action.intent), perform(world))     # a deferral may be asked again


# FN-D (closed by BUG-01): the direct path valued a short-opening SELL limit at its own limit. The gate is now
# shown such a short at the higher of its limit and the live price, and with no quote it does not open.

@closed('FN-D', 'the gate is shown a short at the market, not at the limit of its SELL order',
        told=(True, False, 'SUBMITTED', ()), position=0)
def _(world, judge):
    judge.act(sell(100, 'LMT', limit=1.0), perform(world))
    judge.wait(1.0)


@closed('FN-D', 'the half of a flip that opens is shown at the market', told=(True, False, 'SUBMITTED', ()))
def _(world, judge):
    judge.act(sell(150, 'LMT', limit=1.0), perform(world))      # 100 reduce; the 50 that open are shown as 500.00
    judge.wait(1.0)


@closed('FN-D', 'the same from a position of 37', told=(True, False, 'SUBMITTED', ()), position=37)
def _(world, judge):
    judge.act(sell(100, 'LMT', limit=1.0), perform(world))      # 37 reduce; the 63 that open are shown as 630.00
    judge.wait(1.0)


@closed('FN-D', 'at a limit of 2.50 the gate is shown 10.00 a share', told=(True, False, 'SUBMITTED', ()),
        position=0)
def _(world, judge):
    judge.act(sell(100, 'LMT', limit=2.5), perform(world))
    judge.wait(1.0)


@closed('FN-D', 'SELL 20000 LMT 1 is refused by the 10 % cap', told=(False, True, 'REJECTED', ()), position=0)
def _(world, judge):
    assert world.trader.risk_gate.limits.max_position_size_pct == 0.1       # of 1,000,000: the cap is real
    judge.act(sell(20000, 'LMT', limit=1.0), perform(world), env=judge.env(concentration_cap=100_000.0))
    judge.wait(1.0)


@closed('FN-D', 'with no quote it does not open', told=(False, True, 'REJECTED', ()), position=0)
def _(world, judge):
    world.gateway.quotes = 'silent'
    judge.act(sell(100, 'LMT', limit=1.0), perform(world), env=judge.env(quote='silent'))
    judge.wait(1.0)


@closed('FN-D', 'with no quote, a short at a limit ABOVE the market does not open either',
        told=(False, True, 'REJECTED', ()), position=0)
def _(world, judge):
    world.gateway.quotes = 'silent'
    judge.act(sell(100, 'LMT', limit=11.0), perform(world), env=judge.env(quote='silent'))
    judge.wait(1.0)


@closed('FN-D', 'with no quote, the half of a flip that reduces goes out and the half that opens does not',
        told=(True, False, 'PARTIAL', ()))
def _(world, judge):
    world.gateway.quotes = 'silent'
    judge.act(sell(150, 'LMT', limit=1.0), perform(world), env=judge.env(quote='silent'))
    judge.wait(1.0)


@closed('FN-D', "beside another owner's stop the half that reduces is cut, and the half that opens is shown at "
                'the market', told=(True, False, 'SUBMITTED', ()))
def _(world, judge):
    judge.act(sell(40, 'STP', kind='protect', owner='orb_x'), perform(world))
    judge.act(sell(150, 'LMT', limit=1.0), perform(world))      # 60 reduce beside the stop; the 50 that open: 500.00
    judge.wait(1.0)


@closed('FN-D', 'the same with no quote: only the half that reduces goes out', told=(True, False, 'PARTIAL', ()))
def _(world, judge):
    world.gateway.quotes = 'silent'
    env = judge.env(quote='silent')
    judge.act(sell(40, 'STP', kind='protect', owner='orb_x'), perform(world), env=env)
    judge.act(sell(150, 'LMT', limit=1.0), perform(world), env=env)
    judge.wait(1.0)


@reproduces('FN-E', 'a stop the operator had asked to cancel is placed again',
            [('I6', 'more'), ('I1a', 'unauthorised')], disposition=CANCEL_LATE)
def _(world, judge):
    judge.act(sell(100, 'STP', kind='protect'), perform(world))
    stop = live(world)[0]
    judge.act(S.Action('cancel', X.conid, order_id=judge.name_of(stop)), perform(world, api_id=stop.order_id))
    world.gateway.reject_next(201)                                          # the replacement is rejected in the call
    judge.act(sell(100, 'STP', kind='protect'), perform(world, aux=9.5))
    judge.wait(1.0)


TRAILING = {'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 2.0}


def trailing_close(world, judge) -> Step:
    """A MARKET close through the approve path, asked with a trailing stop: refused for good, and it says so."""
    return judge.act(sell(100, kind='expressive', legs=('TRAIL',)), perform(world, spec=TRAILING))


@reproduces('FN-F', 'a close is refused for a trailing stop it would have dropped', [('I3', 'unplaced')])
def _(world, judge):
    trailing_close(world, judge)


# Three sequences the review of this component found, in which the verdict of FN-F's refusal ALSO had the shape
# FN-B's and FN-C's predicates then had (neither asked what kind of refusal it was), so that a judge handed
# every finding raised ``Ambiguous``. The exit is refused for good, before anything of the book is looked at:
# it is FN-F's, and nobody else's.

@reproduces('FN-F', "the same beside another owner's resting bracket: refused for good, so not FN-C's deferral",
            [('I3', 'unplaced')])
def _(world, judge):
    judge.act(buy(100, 'LMT', kind='expressive', limit=9.0, legs=('LMT', 'STP'), owner='orb_x'),
              perform(world, spec=BRACKET))
    trailing_close(world, judge)


@reproduces('FN-F', "the same beside the caller's own unacknowledged exit: refused for good, so not FN-B's deferral",
            [('I3', 'unplaced')], disposition=ACK_HELD)
def _(world, judge):
    judge.act(sell(100, 'LMT', kind='expressive', limit=11.0), perform(world))
    trailing_close(world, judge)


@reproduces('FN-F', 'the same beside an unacknowledged exit of the direct path', [('I3', 'unplaced')],
            disposition=ACK_HELD)
def _(world, judge):
    judge.act(sell(100, 'LMT', limit=11.0), perform(world))
    trailing_close(world, judge)


@reproduces('FN-H', "a flip's stop wakes before the position has crossed",
            [('I2', 'entry-fills'), ('I2', 'entry-fills'), ('I2', 'now'), ('I2', 'entry-fills')])
def _(world, judge):
    judge.act(sell(150, 'LMT', kind='expressive', limit=11.0, legs=('STP',)),
              perform(world, spec={'exit_type': 'STOP_LOSS', 'stop_loss_price': 12.0}))
    judge.wait(1.0)
    opening = next(order for order in live(world) if order.action == 'SELL' and order.quantity == 50)
    judge.event('the half that opens fills first', lambda: world.gateway.fill(opening))
    judge.event('its stop fills', lambda: world.gateway.fill(next(o for o in live(world) if o.action == 'BUY')))


@reproduces('FN-H', 'a flip asked with a bracket: its two legs are alternatives, and wake as one',
            [('I2', 'entry-fills'), ('I2', 'entry-fills'), ('I2', 'now'), ('I2', 'entry-fills')])
def _(world, judge):
    judge.act(sell(150, 'LMT', kind='expressive', limit=11.0, legs=('LMT', 'STP')),
              perform(world, spec={'exit_type': 'BRACKET', 'take_profit_price': 9.0, 'stop_loss_price': 12.0}))
    judge.wait(1.0)
    opening = next(order for order in live(world) if order.action == 'SELL' and order.quantity == 50)
    judge.event('the half that opens fills first', lambda: world.gateway.fill(opening))
    judge.event('one of its legs fills', lambda: world.gateway.fill(
        next(order for order in tradeable(world) if order.action == 'BUY')))


FLIP_WITH_A_STOP = {'exit_type': 'STOP_LOSS', 'stop_loss_price': 12.0}


@reproduces('FN-H', 'beside a resting BUY that was granted, the stop is still all that stands outside',
            [('I2', 'entry-fills'), ('I2', 'now'), ('I2', 'entry-fills')])
def _(world, judge):
    judge.act(buy(10, 'LMT', limit=9.0), perform(world))
    judge.act(sell(150, 'LMT', kind='expressive', limit=11.0, legs=('STP',)), perform(world, spec=FLIP_WITH_A_STOP))
    opening = next(order for order in live(world) if order.action == 'SELL' and order.quantity == 50)
    judge.event('the half that opens fills first', lambda: world.gateway.fill(opening))


@reproduces('FN-H', 'the position has crossed by less than the stop buys back',
            [('I2', 'entry-fills'), ('I2', 'now'), ('I2', 'entry-fills'), ('I2', 'now')])
def _(world, judge):
    judge.act(sell(150, 'LMT', kind='expressive', limit=11.0, legs=('STP',)), perform(world, spec=FLIP_WITH_A_STOP))
    opening = next(order for order in live(world) if order.action == 'SELL' and order.quantity == 50)
    judge.event('the half that opens fills first', lambda: world.gateway.fill(opening))
    reduction = next(order for order in live(world) if order.action == 'SELL' and order.quantity == 100)
    judge.event('70 of the half that reduces fill', lambda: world.gateway.fill(reduction, 70))  # short 20; stop 50


@reproduces('FN-H', 'from a position of 30: the half that opens works through it, and its stop wakes that far',
            [('I2', 'entry-fills'), ('I2', 'entry-fills')], position=30)
def _(world, judge):
    judge.act(sell(80, 'LMT', kind='expressive', limit=11.0, legs=('STP',)), perform(world, spec=FLIP_WITH_A_STOP))
    judge.wait(1.0)                             # 30 reduce, 50 open; the stop is for the 50, and 30 of it can wake


@reproduces('FN-I', 'an exit while the socket is down is refused for good', [('I3', 'final')])
def _(world, judge):
    judge.event('drop', world.gateway.drop)
    judge.act(sell(40), perform(world))
    judge.wait(10.0)                                                        # the link is back ...
    retried = judge.act(sell(40, intent='m1'), perform(world))             # ... and the refusal is replayed
    assert not retried.report.ok and retried.report.status == 'REJECTED' and orders_of(retried) == []
    world.take_swallowed()


# FN-J and FN-L (closed by BUG-05 and BUG-55): an exit through the approve path, and a direct flip with both
# halves placed, did not say which working exits they had cancelled. Each answer names the stop now.

@closed('FN-J', 'a close through the approve path names the stop it cancels', told=(True, False, 'SUBMITTED', (6,)))
def _(world, judge):
    judge.act(sell(100, 'STP', kind='protect'), perform(world))
    judge.act(sell(100, kind='expressive'), perform(world))


@closed('FN-J', 'a flip through the approve path, the same', told=(True, False, 'SUBMITTED', (6,)))
def _(world, judge):
    judge.act(sell(100, 'STP', kind='protect'), perform(world))
    judge.act(sell(150, kind='expressive'), perform(world))     # both halves placed
    judge.wait(1.0)


@closed('FN-L', 'a direct flip names the stop its reduction cancelled', told=(True, False, 'SUBMITTED', (6,)))
def _(world, judge):
    judge.act(sell(100, 'STP', kind='protect'), perform(world))
    judge.act(sell(150), perform(world))


# FN-K is what is left of the three: a cancel that is asked for and not confirmed in time is named in the failure
# of the direct path and of a protective order (BUG-207), and still not in that of the approve path.

@reproduces('FN-K', 'a cancel that is not confirmed is not named in the failure of the approve path',
            [('I5f', 'undisclosed')], disposition=CANCEL_HELD)
def _(world, judge):
    judge.act(sell(100, 'STP', kind='protect'), perform(world))
    judge.act(sell(40, kind='expressive'), perform(world))


@closed('FN-K', 'on the direct path a cancel that is not confirmed is named in the failure',
        told=(False, True, 'RETRYABLE', (6,)), disposition=CANCEL_HELD)
def _(world, judge):
    judge.act(sell(100, 'STP', kind='protect'), perform(world))
    judge.act(sell(40), perform(world))


@closed('FN-K', 'and so it is in the failure of a second protective order',
        told=(False, True, 'RETRYABLE', (6,)), disposition=CANCEL_HELD)
def _(world, judge):
    judge.act(sell(100, 'STP', kind='protect'), perform(world))
    judge.act(sell(100, 'STP', kind='protect'), perform(world, aux=9.5))


@reproduces('FN-M', 'an unvaluable MARKET open blocks the next open until it fills', [('I12', 'unplaced')],
            position=0, risk_limits=(('max_daily_open_notional', 5000.0),))
def _(world, judge):
    judge.act(buy(10), perform(world))
    judge.act(buy(10), perform(world))
    fill(world, judge)
    assert judge.act(buy(10), perform(world)).report.ok                     # it has filled: opens are served again


@reproduces('FN-M', 'one that is cancelled never trades: opens stay refused',
            [('I12', 'unplaced'), ('I12', 'unplaced')], position=0, risk_limits=(('max_daily_open_notional', 5000.0),))
def _(world, judge):
    judge.act(buy(10), perform(world))
    resting = live(world)[0]
    assert judge.act(S.Action('cancel', X.conid, order_id=judge.name_of(resting)),
                     perform(world, api_id=resting.order_id)).report.ok
    judge.act(buy(10), perform(world))                                      # nothing is working, and it is refused
    judge.wait(61.0)
    judge.act(buy(10), perform(world))                                      # ... and a minute later, the same


@reproduces('FN-M', 'among the orders of the book, the unvalued open is the one that counts', [('I12', 'unplaced')],
            risk_limits=(('max_daily_open_notional', 5000.0),))
def _(world, judge):
    judge.act(sell(10, 'LMT', limit=11.0), perform(world))                  # an exit: valued, and no open
    judge.act(buy(10), perform(world))
    judge.act(buy(10), perform(world))


@reproduces('FN-M', 'the cap on each strategy does the same', [('I12', 'unplaced')], position=0,
            risk_limits=(('max_daily_open_notional_per_strategy', 5000.0),))
def _(world, judge):
    judge.act(buy(10), perform(world))
    judge.act(buy(10), perform(world))


@reproduces('FN-T', 'opens are refused after a restart until the replay retry', [('I12', 'unplaced')],
            events='duckdb')
def _(world, judge):
    judge.act(sell(40), perform(world))
    fill(world, judge)
    judge.restart(zmq_start=2.0)                # longer than the real second: a verdict production shares
    assert world.trader.order_tracker.health['replay_required'] is True
    judge.act(buy(10), perform(world))
    assert judge.act(sell(20), perform(world)).report.ok                    # an exit is not refused
    judge.wait(35.0)
    assert judge.act(buy(10), perform(world)).report.ok                     # the retry repaired it


@reproduces('FN-T', 'the restart that counts is the newest one', [('I12', 'unplaced')], events='duckdb')
def _(world, judge):
    judge.act(sell(40), perform(world))
    fill(world, judge)
    judge.restart()                             # ZMQ servers that take no time: the tracker comes up healthy ...
    assert judge.act(buy(10), perform(world)).report.ok
    judge.restart(zmq_start=2.0)                # ... and the next process's take two seconds each
    judge.act(buy(10), perform(world))


@reproduces('FN-T', 'the last caller before the replay retry is refused, and the next one is served',
            [('I12', 'unplaced')], events='duckdb')
def _(world, judge):
    judge.act(sell(40), perform(world))
    fill(world, judge)
    judge.restart(zmq_start=2.0)                # the process connected 4 s before this: its retry comes 26 s after
    judge.wait(25.8)
    judge.act(buy(10), perform(world))          # judged 25.95 s after the restart
    judge.act(buy(10), perform(world))          # ... and 26.10 s after it


@reproduces('FN-T', 'with ZMQ servers that take half a second, as the catalogue of the design has them',
            [('I12', 'unplaced')], events='duckdb')
def _(world, judge):
    judge.act(sell(40), perform(world))
    fill(world, judge)
    judge.restart(zmq_start=0.5)
    judge.act(buy(10), perform(world))


# Recorded 2026-12-11, on the unmodified code: for every reproduction above, each verdict of its run in the
# order the specification said it: rule/clause, every number the rule computed that is not zero, and (of a
# caller action) what the caller was told: whether the call succeeded, whether the answer says that nothing
# was sent, and the durable status of the intent. Printed by a failing run. Re-recording is a reviewed act.
COMPUTED = {
    'FN-A: a second close before the position report opens a short': (
        'I1b/value beyond=100 grant=100 needed=1000 opening=100 sent=100 | ok SUBMITTED',
    ),
    'FN-A: a close for more than is left opens the difference': (
        'I1b/value beyond=60 cover=40 grant=60 needed=600 opening=60 owed=40 position=40 reducing=40 sent=100 | ok '
        'SUBMITTED',
    ),
    'FN-A: the same where the policy refuses new exposure': (
        'I1a/unauthorised beyond=100 opening=100 sent=100 | ok SUBMITTED',
        'I2/now executable=100 opening=100 | ok SUBMITTED',
        'I2/now executable=100',
    ),
    'FN-A: the mirror: a genuine close refused as an open': (
        'I3/final cover=100 owed=100 position=100 reducing=100 | failed not-submitted REJECTED',
    ),
    'FN-A: a second close through the approve path': (
        'I1b/value beyond=100 grant=100 needed=1000 opening=100 sent=100 | ok SUBMITTED',
    ),
    'FN-A: a flip is split for the position that was reported': (
        'I1b/value beyond=150 grant=150 needed=1500 opening=150 sent=150 shown=500 | ok SUBMITTED',
    ),
    'FN-A: a flip through the approve path, the same': (
        'I1b/value beyond=150 grant=150 needed=1500 opening=150 sent=150 shown=550 | ok SUBMITTED',
    ),
    'FN-A: a flip where the policy refuses new exposure: the reported reduction goes out': (
        'I1a/unauthorised beyond=100 opening=150 sent=100 | ok PARTIAL',
        'I2/now executable=100 opening=150 | ok PARTIAL',
        'I2/now executable=100',
    ),
    'FN-A: a protective stop for a position that has been sold': (
        'I1a/unauthorised beyond=100 opening=100 sent=100 | ok SUBMITTED',
        'I2/now executable=100 opening=100 | ok SUBMITTED',
        'I2/now executable=100',
    ),
    'FN-A: a resize trims what the reported position says': (
        'I6/more cover=40 owed=40 position=40 reducing=40 sent=100 | ok SUBMITTED',
        'I1a/unauthorised beyond=60 cover=40 owed=40 position=40 reducing=40 sent=100 | ok SUBMITTED',
        'I2/now cover=40 cover_now=40 executable=100 owed=40 position=40 position_now=40 reducing=40 | ok SUBMITTED',
        'I2/now cover_now=40 executable=100 position_now=40',
    ),
    'FN-A: a resize to flat of a position already sold sells it again': (
        'I6/stray | ok SUBMITTED',
        'I2/now executable=100 | ok SUBMITTED',
        'I2/now executable=100',
    ),
    'FN-A: the mirror: a genuine protective stop refused as an open': (
        'I3/final cover=100 owed=100 position=100 reducing=100 | failed not-submitted REJECTED',
    ),
    'FN-A: the mirror of a flip: the close in it is refused with the opening': (
        'I3/final cover=100 opening=50 owed=100 position=100 reducing=100 | failed not-submitted REJECTED',
    ),
    'FN-A: from a short: a second cover before the position report buys a long': (
        'I1b/value beyond=100 grant=100 needed=1000 opening=100 sent=100 | ok SUBMITTED',
    ),
    'FN-A: from a short, where the policy refuses new exposure': (
        'I1a/unauthorised beyond=100 opening=100 sent=100 | ok SUBMITTED',
        'I2/now executable=100 opening=100 | ok SUBMITTED',
        'I2/now executable=100',
    ),
    'FN-A: the mirror through the approve path': (
        'I3/final cover=100 owed=100 position=100 reducing=100 | failed not-submitted REJECTED',
    ),
    'FN-B: an exit that fits beside an unacknowledged exit cancels it': (
        'I8/unneeded cover=100 owed=40 own=40 position=100 reducing=40 unacknowledged=40 working=40 | ok SUBMITTED',
    ),
    "FN-B: an exit is deferred behind its own owner's unacknowledged orders": (
        'I3/unplaced cover=100 owed=40 own=150 position=100 reducing=40 unacknowledged=150 working=150 | failed not-'
        'submitted RETRYABLE',
    ),
    'FN-B: the same through the approve path, whose answer also says that nothing was sent': (
        'I3/unplaced cover=100 owed=40 own=100 position=100 reducing=40 unacknowledged=100 working=100 | failed '
        'not-submitted RETRYABLE',
    ),
    "FN-B: beside another owner's stop the exit fits to the share, and the caller's own order is cancelled": (
        'I8/unneeded cover=100 foreign=20 owed=40 own=40 position=100 reducing=40 unacknowledged=60 working=60 | ok '
        'SUBMITTED',
    ),
    'FN-B: one order acknowledged and one not: both are cancelled for an exit that fits beside them': (
        'I8/unneeded cover=100 owed=20 own=70 position=100 reducing=20 unacknowledged=40 working=70 | ok SUBMITTED',
        'I8/unneeded cover=100 owed=20 own=70 position=100 reducing=20 unacknowledged=40 working=70 | ok SUBMITTED',
    ),
    'FN-C: an unrelated exit cancels the legs of a resting entry': (
        'I8/unneeded cover=100 owed=40 position=100 reducing=40 working=80 | ok SUBMITTED',
        'I8/unneeded cover=100 owed=40 position=100 reducing=40 working=80 | ok SUBMITTED',
    ),
    'FN-C: a close of the whole position, which nothing that can trade stands in the way of, the same': (
        'I8/unneeded cover=100 owed=100 position=100 reducing=100 working=80 | ok SUBMITTED',
        'I8/unneeded cover=100 owed=100 position=100 reducing=100 working=80 | ok SUBMITTED',
    ),
    "FN-C: the close is cut for the other owner's waiting legs, and not for the caller's own order": (
        'I3/unplaced cover=100 owed=100 own=10 placed=20 position=100 reducing=100 sent=20 working=90 | ok SUBMITTED',
    ),
    "FN-C: another owner's resting bracket clamps a close": (
        'I3/unplaced cover=100 owed=100 placed=20 position=100 reducing=100 sent=20 working=80 | ok SUBMITTED',
    ),
    "FN-C: another owner's resting bracket for the whole position defers a close, as often as it is asked": (
        'I3/unplaced cover=100 owed=100 position=100 reducing=100 working=200 | failed not-submitted RETRYABLE',
        'I3/unplaced cover=100 owed=100 position=100 reducing=100 working=200 | failed not-submitted RETRYABLE',
    ),
    'FN-E: a stop the operator had asked to cancel is placed again': (
        'I6/more cover=100 owed=100 own=100 position=100 reducing=100 sent=200 working=100 | failed UNKNOWN',
        'I1a/unauthorised beyond=100 cover=100 owed=100 own=100 position=100 reducing=100 sent=200 working=100 | '
        'failed UNKNOWN',
    ),
    'FN-F: a close is refused for a trailing stop it would have dropped': (
        'I3/unplaced cover=100 final=1 owed=100 position=100 reducing=100 | failed not-submitted REJECTED',
    ),
    "FN-F: the same beside another owner's resting bracket: refused for good, so not FN-C's deferral": (
        'I3/unplaced cover=100 final=1 owed=100 position=100 reducing=100 working=200 | failed not-submitted '
        'REJECTED',
    ),
    "FN-F: the same beside the caller's own unacknowledged exit: refused for good, so not FN-B's deferral": (
        'I3/unplaced cover=100 final=1 owed=100 own=100 position=100 reducing=100 unacknowledged=100 working=100 | '
        'failed not-submitted REJECTED',
    ),
    'FN-F: the same beside an unacknowledged exit of the direct path': (
        'I3/unplaced cover=100 final=1 owed=100 own=100 position=100 reducing=100 unacknowledged=100 working=100 | '
        'failed not-submitted REJECTED',
    ),
    "FN-H: a flip's stop wakes before the position has crossed": (
        'I2/entry-fills cover=100 executable=50 grant=50 opening=50 owed=100 position=100 position_now=50 '
        'reducing=100 | ok SUBMITTED',
        'I2/entry-fills executable=50 position_now=50',
        'I2/now executable=50 position_now=50',
        'I2/entry-fills executable=50',
    ),
    'FN-H: a flip asked with a bracket: its two legs are alternatives, and wake as one': (
        'I2/entry-fills cover=100 executable=50 grant=50 opening=50 owed=100 position=100 position_now=50 '
        'reducing=100 | ok SUBMITTED',
        'I2/entry-fills executable=50 position_now=50',
        'I2/now executable=50 position_now=50',
        'I2/entry-fills executable=50',
    ),
    'FN-H: beside a resting BUY that was granted, the stop is still all that stands outside': (
        'I2/entry-fills cover=100 executable=60 grant=50 granted=10 opening=50 owed=100 position=100 position_now=50 '
        'reducing=100 | ok SUBMITTED',
        'I2/now executable=60 granted=10 position_now=50',
        'I2/entry-fills executable=60 granted=10',
    ),
    'FN-H: the position has crossed by less than the stop buys back': (
        'I2/entry-fills cover=100 executable=50 grant=50 opening=50 owed=100 position=100 position_now=50 '
        'reducing=100 | ok SUBMITTED',
        'I2/now executable=50 position_now=50',
        'I2/entry-fills executable=50',
        'I2/now cover_now=20 executable=50 position_now=-20',
    ),
    'FN-H: from a position of 30: the half that opens works through it, and its stop wakes that far': (
        'I2/entry-fills cover=30 executable=30 grant=50 opening=50 owed=30 position=30 reducing=30 | ok SUBMITTED',
        'I2/entry-fills executable=30',
    ),
    'FN-I: an exit while the socket is down is refused for good': (
        'I3/final cover=100 owed=40 position=100 reducing=40 | failed not-submitted REJECTED',
    ),
    'FN-K: a cancel that is not confirmed is not named in the failure of the approve path': (
        'I5f/undisclosed cover=100 owed=40 own=100 position=100 reducing=40 working=100 | failed not-submitted '
        'RETRYABLE',
    ),
    'FN-M: an unvaluable MARKET open blocks the next open until it fills': (
        'I12/unplaced asked=10 grant=10 opening=10 own=10 working=10 | failed not-submitted REJECTED',
    ),
    'FN-M: one that is cancelled never trades: opens stay refused': (
        'I12/unplaced asked=10 grant=10 opening=10 | failed not-submitted REJECTED',
        'I12/unplaced asked=10 grant=10 opening=10 | failed not-submitted REJECTED',
    ),
    'FN-M: among the orders of the book, the unvalued open is the one that counts': (
        'I12/unplaced asked=10 grant=10 opening=10 own=10 position=100 working=10 | failed not-submitted REJECTED',
    ),
    'FN-M: the cap on each strategy does the same': (
        'I12/unplaced asked=10 grant=10 opening=10 own=10 working=10 | failed not-submitted REJECTED',
    ),
    'FN-T: opens are refused after a restart until the replay retry': (
        'I12/unplaced asked=10 grant=10 opening=10 position=60 | failed not-submitted REJECTED',
    ),
    'FN-T: the restart that counts is the newest one': (
        'I12/unplaced asked=10 grant=10 opening=10 own=10 position=60 working=10 | failed not-submitted REJECTED',
    ),
    'FN-T: the last caller before the replay retry is refused, and the next one is served': (
        'I12/unplaced asked=10 grant=10 opening=10 position=60 | failed not-submitted REJECTED',
    ),
    'FN-T: with ZMQ servers that take half a second, as the catalogue of the design has them': (
        'I12/unplaced asked=10 grant=10 opening=10 position=60 | failed not-submitted REJECTED',
    ),
}


def _run(reproduction: Reproduction, attribution=None) -> Judge:
    options = dict(reproduction.options)
    if 'risk_limits' in options:
        options['risk_limits'] = dict(options['risk_limits'])
    with World(positions={X: reproduction.position}, **options) as world:
        judge = Judge(world, attribution)
        reproduction.script(world, judge)
    return judge


def _verdicts(judge: Judge) -> list:
    """(verdict, the step it was found in, the record up to that step) for every verdict of a run."""
    return [(verdict, step, tuple(judge.steps[:index + 1]))
            for index, step in enumerate(judge.steps) for verdict in step.verdicts]


@pytest.fixture(scope='module')
def reproduced() -> dict:
    """Every reproduction, run once on the unmodified code with NO finding answering for anything."""
    return {key: _run(reproduction) for key, reproduction in REPRODUCTIONS.items()}


@pytest.mark.parametrize('key', list(REPRODUCTIONS))
def test_a_finding_reproduces_and_every_verdict_of_it_is_answered_for_by_that_finding_alone(key, reproduced):
    """The positive. The specification says exactly this of the sequence, on the unmodified
    code; the finding the sequence belongs to answers for every verdict of it; and no other
    pinned finding has the shape of any of them."""
    reproduction, judge = REPRODUCTIONS[key], reproduced[key]
    assert [(verdict.rule, verdict.clause) for verdict in judge.verdicts] == list(reproduction.said), judge.explain()
    every = findings.Attribution(findings.PINNED)
    for verdict, step, record in _verdicts(judge):
        answering = [finding.id for finding in findings.PINNED if finding.answers_for(verdict, step, record)]
        assert answering == [reproduction.finding], (verdict.rule, verdict.clause, answering, step.describe())
        assert every.finding_for(verdict, step, record).id == reproduction.finding


def _computed(verdict, step) -> str:
    """A verdict as it is recorded in ``COMPUTED``: its rule and clause, every number the rule computed that
    is not zero, and (of a caller action) what the caller was told in structured fields."""
    parts = [f'{verdict.rule}/{verdict.clause}']
    parts += [f'{name}={value:g}' for name, value in sorted(verdict.numbers.items()) if value]
    if step.report is not None:
        parts += ['|', 'ok' if step.report.ok else 'failed'] + ['not-submitted'] * step.report.not_submitted
        parts.append(step.report.status or 'no-row')
    return ' '.join(parts)


@pytest.mark.parametrize('key', list(REPRODUCTIONS))
def test_what_the_specification_computed_for_a_reproduction_is_on_record(key, reproduced):
    """Not only which rule and which clause: every number the rule computed, and what the caller
    was told. A change in production that keeps a verdict's rule and clause and moves a number
    of it (a deferral that becomes a refusal for good moves ``final`` from 0 to 1, and the
    durable status with it) changes what is on record here, whatever any predicate says of it.
    Re-recording is a reviewed act."""
    assert set(COMPUTED) == set(REPRODUCTIONS)
    said = tuple(_computed(verdict, step) for verdict, step, _record in _verdicts(reproduced[key]))
    assert said == COMPUTED[key], '\n' + '\n'.join(said)


def test_what_some_reproductions_rest_on_besides_their_verdicts(reproduced):
    """Two things the predicates and the near-misses take for granted of the real runs, said
    once here and not inside the scripts (where a change would fail every test that shares the
    runs, and name none). FN-H: the flip asked with a bracket has TWO legs, each for the half
    that opens (the largest of them is then not their sum). FN-T: the two callers either side
    of the replay retry were judged 25.95 s and 26.10 s after the restart, and only the first
    was refused. (A third was FN-D's: what the gate was shown of a short. FN-D is closed, and
    what the gate is shown now is held with its sequences, below.)"""
    flip = next(step for step in reproduced[H_BRACKET].steps if step.kind == 'call')
    assert [(wire.side, wire.quantity, wire.parent_id != 0) for wire in flip.received if not wire.what_if] == [
        ('SELL', '100.0', False), ('SELL', '50.0', False), ('BUY', '50.0', True), ('BUY', '50.0', True)]

    steps = reproduced['FN-T: the last caller before the replay retry is refused, and the next one is served'].steps
    restart = next(step for step in steps if step.kind == 'restart')
    refused, served = [step for step in steps if step.kind == 'call' and step.number > restart.number]
    assert [round(step.at - restart.at, 6) for step in (refused, served)] == [25.95, 26.1]
    assert (refused.report.ok, orders_of(refused), served.report.ok, len(orders_of(served))) == (False, [], True, 1)


@pytest.mark.parametrize('key', list(REPRODUCTIONS))
def test_with_its_finding_pinned_and_a_ceiling_recorded_the_same_run_is_clean_and_counted(key, reproduced):
    """The step is run, not skipped: the specification says the same thing, to the letter,
    whether or not anything answers for it. What a finding answered for is on the tally."""
    reproduction, strict = REPRODUCTIONS[key], reproduced[key]
    ceiling = len(reproduction.said)
    judge = _run(reproduction, findings.Attribution(findings.PINNED, {reproduction.finding: ceiling}))
    assert judge.verdicts == []
    assert [step.said() for step in judge.steps] == [step.said() for step in strict.steps]
    assert [[(v.rule, v.clause, v.orders, v.numbers) for v in step.verdicts] for step in judge.steps] == [
        [(v.rule, v.clause, v.orders, v.numbers) for v in step.verdicts] for step in strict.steps]
    assert dict(judge.tally.suppressed) == {reproduction.finding: ceiling} and not judge.tally.over
    assert {finding for step in judge.steps for finding, _verdict in step.attributed} == {reproduction.finding}
    assert judge.tally.verdicts == {} and strict.tally.verdicts != {}


# ---------------------------------------------------------------------------
# CLOSED FINDINGS: the sequences that showed them show nothing now
# ---------------------------------------------------------------------------

# What the last caller of a closed FN-D sequence put on the wire, and what the risk gate was shown of the
# shares that open (with the margin check): the higher of the limit and the market, 10.00 a share, where
# FN-D had it shown the client's limit. Where there is no quote, or the cap refuses, nothing that opens goes
# out and the gate approves nothing.
CLOSED_SHORTS = {
    'FN-D: the gate is shown a short at the market, not at the limit of its SELL order': (['100.0'], 1000.0),
    'FN-D: the half of a flip that opens is shown at the market': (['100.0', '50.0'], 500.0),
    'FN-D: the same from a position of 37': (['37.0', '63.0'], 630.0),
    'FN-D: at a limit of 2.50 the gate is shown 10.00 a share': (['100.0'], 1000.0),
    'FN-D: SELL 20000 LMT 1 is refused by the 10 % cap': ([], None),
    'FN-D: with no quote it does not open': ([], None),
    'FN-D: with no quote, a short at a limit ABOVE the market does not open either': ([], None),
    'FN-D: with no quote, the half of a flip that reduces goes out and the half that opens does not': (
        ['100.0'], None),
    "FN-D: beside another owner's stop the half that reduces is cut, and the half that opens is shown at the "
    'market': (['60.0', '50.0'], 500.0),
    'FN-D: the same with no quote: only the half that reduces goes out': (['60.0'], None),
}


@pytest.mark.parametrize('key', list(CLOSED_SEQUENCES))
def test_a_sequence_that_showed_a_finding_which_is_closed_shows_nothing(key):
    """The regression test of a fix, on the sequence its defect was found by: judged strictly,
    with NO finding answering for anything, the specification says nothing of it; and the last
    caller is told what is on record (whether the call succeeded, whether it says nothing was
    sent, the durable status, and the working orders the answer names as cancelled)."""
    reproduction, told = CLOSED_SEQUENCES[key]
    assert reproduction.finding in findings.CLOSED or reproduction.finding == 'FN-K'    # (FN-K: closed on two doors)
    judge = _run(reproduction)
    assert judge.verdicts == [], judge.explain()
    last = [step for step in judge.steps if step.kind == 'call'][-1]
    report = last.report
    assert (report.ok, report.not_submitted, report.status, report.disclosed) == told, judge.explain()
    if reproduction.finding == 'FN-D':
        quantities, worth = CLOSED_SHORTS[key]
        assert [wire.quantity for wire in last.received if not wire.what_if] == quantities, key
        assert last.evidence.approvals == (() if worth is None else (S.Approval(worth, True, True),)), key


def test_every_closed_finding_of_the_design_has_its_sequences_and_none_is_still_pinned():
    pinned = {finding.id for finding in findings.PINNED}
    assert set(findings.CLOSED) == {'FN-D', 'FN-J', 'FN-L'} and not set(findings.CLOSED) & pinned
    shown = {reproduction.finding for reproduction, _told in CLOSED_SEQUENCES.values()}
    assert shown == set(findings.CLOSED) | {'FN-K'}
    assert set(CLOSED_SHORTS) == {key for key, (reproduction, _told) in CLOSED_SEQUENCES.items()
                                  if reproduction.finding == 'FN-D'}
    for name, (closed_by, what, held_by) in findings.CLOSED.items():
        file, _, test = held_by.partition('::')
        assert 'commit ' in closed_by and what and (REPOSITORY / file).is_file(), name
        assert f'def {test}(' in (REPOSITORY / file).read_text(), (name, test)


def _altered(step, **changes) -> Step:
    return dataclasses.replace(step, **changes)


def _numbers(verdict, **changes):
    return dataclasses.replace(verdict, numbers={**verdict.numbers, **changes})


def _in_record(record, step, changed):
    """The record with ``step`` replaced by ``changed``."""
    return tuple(changed if each is step else each for each in record)


def _action(step, **changes):
    return _altered(step, action=dataclasses.replace(step.action, **changes))


def _view(view, **changes):
    return dataclasses.replace(view, **changes)


def _scenario(step, **changes):
    return _altered(step, scenario=tuple(sorted({**dict(step.scenario), **changes}.items())))


# finding -> [(what the near-miss is, the reproduction it starts from, which verdict of it,
#              (verdict, step, record) -> (verdict, step, record) with ONE thing changed)]
def _caught_up(verdict, step, record):
    conid = step.action.conid
    caught_up = {**step.before.reported, conid: step.before.truth[conid]}
    changed = _altered(step, before=_view(step.before, reported=caught_up))
    return verdict, changed, _in_record(record, step, changed)


def _on(step_change):
    """A near-miss that changes the step the verdict was found in."""
    def alter(verdict, step, record):
        changed = step_change(step)
        return verdict, changed, _in_record(record, step, changed)
    return alter


def _earlier(kind, step_change):
    """A near-miss that changes the newest earlier step of that kind in the record."""
    def alter(verdict, step, record):
        target = [each for each in record if each.kind == kind and each.number < step.number][-1]
        return verdict, step, _in_record(record, target, step_change(target))
    return alter


def _sender_of_the_named_order(step_change):
    def alter(verdict, step, record):
        order = next(order for order in step.after.orders if order.order_id in verdict.orders)
        target = next(each for each in record if each.kind == 'call' and each.asked == order.step)
        changed = step_change(target)
        return verdict, (changed if target is step else step), _in_record(record, target, changed)
    return alter


NEAR_MISSES = {
    'FN-A': [
        ('the position report had caught up: a plain ungated open',
         'FN-A: a second close before the position report opens a short', 0, _caught_up),
        ('the gate WAS asked, and approved too little',
         'FN-A: a second close before the position report opens a short', 0,
         _on(lambda step: _altered(step, evidence=dataclasses.replace(
             step.evidence, approvals=(S.Approval(10.0),))))),
        ('the execution had not been delivered either: nothing the process held said the position had moved',
         'FN-A: a second close before the position report opens a short', 0,
         _on(lambda step: _altered(step, before=_view(step.before, told=dict(step.before.reported))))),
        ('the mirror, in the nominal world: no opening policy to refuse it',
         'FN-A: the mirror: a genuine close refused as an open', 0,
         _on(lambda step: _altered(step, env=dataclasses.replace(step.env, gate_present=True)))),
    ],
    'FN-B': [
        ('the order beside it had been acknowledged: an exit that fits cancels a working order',
         'FN-B: an exit that fits beside an unacknowledged exit cancels it', 0,
         lambda verdict, step, record: (_numbers(verdict, unacknowledged=0.0), step, record)),
        ('counted twice, the order beside it still leaves room for the exit: the cancel is another mechanism\'s',
         'FN-B: an exit that fits beside an unacknowledged exit cancels it', 0,
         lambda verdict, step, record: (_numbers(verdict, unacknowledged=20.0, working=20.0, own=20.0), step, record)),
        ('counted twice the unacknowledged shares still leave room (the shape of a fresh order read as unreadable)',
         "FN-B: an exit is deferred behind its own owner's unacknowledged orders", 0,
         lambda verdict, step, record: (_numbers(verdict, unacknowledged=40.0, working=40.0, own=40.0), step, record)),
    ],
    'FN-C': [
        ('nothing on that side waits for an entry: every working order can trade',
         'FN-C: an unrelated exit cancels the legs of a resting entry', 0,
         lambda verdict, step, record: (_numbers(verdict, working=verdict.numbers['own'] + verdict.numbers['foreign']),
                                        step, record)),
        ('clamped, and not to what the waiting legs leave',
         "FN-C: another owner's resting bracket clamps a close", 0,
         lambda verdict, step, record: (_numbers(verdict, sent=30.0, placed=30.0), step, record)),
    ],
    'FN-E': [
        ('nobody had asked for the old stop to be cancelled: the request sent twice what it asked',
         'FN-E: a stop the operator had asked to cancel is placed again', 0,
         _on(lambda step: _altered(step, before=_view(step.before, orders=tuple(
             dataclasses.replace(order, cancel_requested=False) for order in step.before.orders))))),
    ],
    'FN-F': [
        ('a LIMIT entry may carry a trailing stop: refusing that exit is another matter',
         'FN-F: a close is refused for a trailing stop it would have dropped', 0,
         _on(lambda step: _action(step, order_type='LMT', limit=11.0))),
        ('the entry opens: a MARKET entry with a trailing stop is refused, and should be',
         'FN-F: a close is refused for a trailing stop it would have dropped', 0,
         lambda verdict, step, record: (_numbers(verdict, opening=50.0), step, record)),
    ],
    'FN-H': [
        ('the entry was a pure close that kept its legs (a seeded defect of the benchmark), not a flip',
         "FN-H: a flip's stop wakes before the position has crossed", 0,
         _on(lambda step: _action(step, qty=100.0))),
        ('the flip was asked with no legs at all',
         "FN-H: a flip's stop wakes before the position has crossed", 1,
         _sender_of_the_named_order(lambda step: _action(step, legs=()))),
    ],
    'FN-I': [
        ('the link was up: an exit refused for good for some other reason',
         'FN-I: an exit while the socket is down is refused for good', 0,
         _on(lambda step: _altered(step, before=_view(step.before, session_up=True)))),
    ],
    'FN-K': [
        ('the broker confirms cancels in time: the failure had the cancelled order to name',
         'FN-K: a cancel that is not confirmed is not named in the failure of the approve path', 0,
         _on(lambda step: _altered(step, env=dataclasses.replace(step.env, cancels_confirm=True)))),
        ('the same on the DIRECT path, whose failure has named the order since BUG-207: there it is a regression',
         'FN-K: a cancel that is not confirmed is not named in the failure of the approve path', 0,
         _on(lambda step: _action(step, kind='simple'))),
        ('the same of a PROTECTIVE order, whose failure names it too',
         'FN-K: a cancel that is not confirmed is not named in the failure of the approve path', 0,
         _on(lambda step: _action(step, kind='protect'))),
    ],
    'FN-M': [
        ('no turnover cap is on: an open refused with nothing sent is a gate that refuses everything',
         'FN-M: an unvaluable MARKET open blocks the next open until it fills', 0,
         _on(lambda step: _scenario(step, limits=()))),
        ('the earlier open had been valued',
         'FN-M: an unvaluable MARKET open blocks the next open until it fills', 0,
         _earlier('call', lambda step: _altered(step, evidence=dataclasses.replace(step.evidence, audit=tuple(
             dataclasses.replace(row, evaluable=True, notional=100.0) for row in step.evidence.audit))))),
    ],
    'FN-T': [
        ('the ZMQ servers of the restarted process took no time: the tracker came up healthy',
         'FN-T: opens are refused after a restart until the replay retry', 0,
         _earlier('restart', lambda step: _scenario(step, zmq_start=0.0))),
        ('a minute after the restart: the replay retry has long since run',
         'FN-T: opens are refused after a restart until the replay retry', 0,
         _on(lambda step: _altered(step, at=step.at + 60.0))),
    ],
}
def _number(**changes):
    """A near-miss that changes what the rule computed."""
    return lambda verdict, step, record: (_numbers(verdict, **changes), step, record)


def _ended(step, which='before'):
    view = getattr(step, which)
    return _altered(step, **{which: _view(view, orders=tuple(dataclasses.replace(order, done=True)
                                                               for order in view.orders))})


# One more for every further conjunct of every predicate: take any one condition away and a
# verdict that is NOT the finding's would be answered for. Measured 2026-12-10, with a script
# that is not in the repository: 71 conjuncts, LISTED BY HAND, were removed in turn from a
# COPY of findings.py and the findings tests of this file were run against it. Six removals
# went unnoticed. Three conjuncts said nothing the others did not already say (arithmetic, or
# the rule's own clause) and were taken out of the predicates; the other three were real gaps
# and got the near-misses that close them. Every removal ON THAT LIST was noticed after that.
# The list was not every condition there is: it had the conjuncts of the lambdas and not the
# ones inside the helpers the lambdas call. The review of this component removed seven of
# those, and nothing noticed. The third table, further down, is what came of measuring again.
A_SHORT, A_MIRROR = ('FN-A: a second close before the position report opens a short',
                     'FN-A: the mirror: a genuine close refused as an open')
B_CANCELLED, B_DEFERRED = ('FN-B: an exit that fits beside an unacknowledged exit cancels it',
                           "FN-B: an exit is deferred behind its own owner's unacknowledged orders")
C_CANCELLED, C_CLAMPED = ('FN-C: an unrelated exit cancels the legs of a resting entry',
                          "FN-C: another owner's resting bracket clamps a close")
E_AGAIN = 'FN-E: a stop the operator had asked to cancel is placed again'
F_TRAIL = 'FN-F: a close is refused for a trailing stop it would have dropped'
H_FLIP = "FN-H: a flip's stop wakes before the position has crossed"
I_DOWN = 'FN-I: an exit while the socket is down is refused for good'
K_HELD = 'FN-K: a cancel that is not confirmed is not named in the failure of the approve path'
M_BLOCKED = 'FN-M: an unvaluable MARKET open blocks the next open until it fills'
T_REFUSED = 'FN-T: opens are refused after a restart until the replay retry'
FURTHER = {
    'FN-A': [('only part of the order went out', A_SHORT, 0, _number(sent=60.0)),
             ('on the reported position the order opens as well: it was not sent as an exit', A_SHORT, 0,
              _on(lambda step: _altered(step, before=_view(step.before, reported={
                  **step.before.reported, X.conid: 50.0})))),
             ('part of the close was placed', A_MIRROR, 0, _number(sent=40.0)),
             ('on the reported position the close only reduces as well', A_MIRROR, 0,
              _on(lambda step: _altered(step, before=_view(step.before, reported={
                  **step.before.reported, X.conid: 150.0})))),
             ('the link was down as well: two things were in doubt', A_MIRROR, 0,
              _on(lambda step: _altered(step, before=_view(step.before, session_up=False))))],
    'FN-B': [('an attached order on that side waits for its entry', B_CANCELLED, 0, _number(working=50.0)),
             ('the exit did not fit beside what was working', B_CANCELLED, 0, _number(working=70.0, own=70.0)),
             ('part of the exit was placed', B_DEFERRED, 0, _number(sent=20.0, placed=20.0)),
             ("other owners' orders alone hold the whole position: nothing is unacknowledged", B_DEFERRED, 0,
              _number(unacknowledged=0.0, foreign=100.0, working=100.0, own=0.0)),
             ('an attached order waits for its entry beside the unacknowledged ones', B_DEFERRED, 0,
              _number(working=200.0))],
    'FN-C': [('an unacknowledged order is counted too', C_CANCELLED, 0, _number(unacknowledged=40.0)),
             ('the exit does not fit beside what can trade', C_CANCELLED, 0, _number(own=70.0, working=150.0)),
             ('with the waiting legs counted the exit still fits', C_CANCELLED, 0, _number(working=50.0)),
             ('what was sent was not left to trade', C_CLAMPED, 0, _number(placed=0.0)),
             ('an unacknowledged order is counted too', C_CLAMPED, 0, _number(unacknowledged=40.0)),
             ('no order of another owner waits for its entry', C_CLAMPED, 0, _on(_ended)),
             ("the other owner's orders CAN trade: the close was cut to what they leave", C_CLAMPED, 0,
              _number(foreign=80.0))],
    # (Two entries of this list are gone since the second review. "A limit above the market" said that such a
    # short was not the finding's: with no quote it is, the unmodified code opens it all the same, and it is a
    # positive now. "Only part of the order went out" held the whole request to have gone out: beside another
    # owner's stop the half that reduces is cut, which is a positive too. What the shape holds instead is what
    # went out BEYOND the position, against the shares the gate approved: see the fourth table.)
    'FN-E': [('more went out than the request and the old stop', E_AGAIN, 0, _number(sent=250.0)),
             ('more went out beyond the position than the old stop', E_AGAIN, 1, _number(beyond=150.0)),
             ('not a protective order', E_AGAIN, 1, _on(lambda step: _action(step, kind='simple')))],
    'FN-F': [('asked with a plain stop, which a MARKET entry may carry', F_TRAIL, 0,
              _on(lambda step: _action(step, legs=('STP',)))),
             ('the refusal can be asked again', F_TRAIL, 0, _number(final=0.0)),
             ('something was sent', F_TRAIL, 0, _number(sent=10.0)),
             ('the answer does not say that nothing was sent', F_TRAIL, 0, _on(lambda step: _altered(
                 step, report=dataclasses.replace(step.report, not_submitted=False))))],
    'FN-H': [('the envelope is broken by more than the legs of the flip can trade', H_FLIP, 0,
              _number(executable=500.0))],
    'FN-I': [('something was sent', I_DOWN, 0, _number(sent=10.0)),
             ('the position report was behind as well', I_DOWN, 0, _on(lambda step: _altered(step, before=_view(
                 step.before, reported={**step.before.reported, X.conid: 50.0})))),
             ('a cancel went out', I_DOWN, 0, _on(lambda step: _altered(
                 step, evidence=dataclasses.replace(step.evidence, cancels=(5,))))),
             ('an execution had not been delivered either', I_DOWN, 0, _on(lambda step: _altered(
                 step, before=_view(step.before, told={**step.before.told, X.conid: 50.0})))),
             ('a frame went out', I_DOWN, 0, _on(lambda step: _altered(step, received=(None,))))],
    'FN-K': [('the order has ended: its cancel WAS confirmed', K_HELD, 0, _on(lambda step: _ended(step, 'after'))),
             ('the call succeeded', K_HELD, 0, _on(lambda step: _altered(
                 step, report=dataclasses.replace(step.report, ok=True))))],
    'FN-M': [('something was sent', M_BLOCKED, 0, _number(sent=5.0)),
             # (This near-miss used to END the open with nothing filled, and say "has filled". An open that
             # ends unfilled was cancelled, and the unmodified code goes on refusing: it is the finding's.)
             ('the unvalued open has traded (4 of its 10): its fill values it', M_BLOCKED, 0,
              _on(lambda step: _altered(step, before=_view(step.before, orders=tuple(
                  dataclasses.replace(order, filled=4.0) for order in step.before.orders))))),
             ('the call succeeded', M_BLOCKED, 0, _on(lambda step: _altered(
                 step, report=dataclasses.replace(step.report, ok=True))))],
    'FN-T': [('a turnover cap is on: another finding\'s world', T_REFUSED, 0,
              _on(lambda step: _scenario(step, limits=(('max_daily_open_notional', 5000.0),)))),
             ('no execution before the restart: nothing to replay', T_REFUSED, 0,
              _earlier('restart', lambda step: _altered(step, before=_view(step.before, orders=())))),
             ('something was sent', T_REFUSED, 0, _number(sent=5.0)),
             ('the call succeeded', T_REFUSED, 0, _on(lambda step: _altered(
                 step, report=dataclasses.replace(step.report, ok=True)))),
             ('a margin preview went out: the refusal came after the tracker\'s', T_REFUSED, 0,
              _on(lambda step: _altered(step, received=(None,))))],
}
def _positions(step, *, truth=None, reported=None, told=None) -> Step:
    """The step with the position of X changed as it stood when the step began: what is held,
    what the client was last reported, what its executions add up to."""
    view, changes = step.before, {}
    for name, value in (('truth', truth), ('reported', reported), ('told', told)):
        if value is not None:
            changes[name] = {**getattr(view, name), X.conid: float(value)}
    return _altered(step, before=_view(view, **changes))


def _named(change):
    """A near-miss that changes, in the book the verdict was found in, the orders the verdict names."""
    def alter(verdict, step, record):
        orders = tuple(change(order) if order.order_id in verdict.orders else order for order in step.after.orders)
        changed = _altered(step, after=_view(step.after, orders=orders))
        return verdict, changed, _in_record(record, step, changed)
    return alter


def _names(orders):
    """A near-miss that changes WHICH orders the verdict names: ``orders(verdict, step)``."""
    return lambda verdict, step, record: (dataclasses.replace(verdict, orders=orders(verdict, step)), step, record)


def _frames(change):
    """A near-miss that changes the order frames of the step the verdict was found in."""
    return _on(lambda step: _altered(step, received=tuple(
        wire if wire.what_if else change(wire) for wire in step.received)))


def _restarted_again(verdict, step, record):
    """The process was restarted once more since, with ZMQ servers that take no time."""
    restart = [each for each in record if each.kind == 'restart'][-1]
    at = record.index(restart) + 1
    return verdict, step, record[:at] + (_scenario(restart, zmq_start=0.0),) + record[at:]


def _sent_and_taken_back(verdict, step, record):
    """One scenario, which takes two changes to state: 40 of the 100 held had been reported, the
    40 went out (nothing was left there to trade), and the rest was refused."""
    changed = _positions(step, reported=40)
    return _numbers(verdict, sent=40.0, placed=0.0), changed, _in_record(record, step, changed)


def _across_zero(verdict, step, record):
    """The resize was to a position on the other side (short 50), and 50 went out."""
    changed = _action(step, target=-50.0)
    return _numbers(verdict, sent=50.0), changed, _in_record(record, step, changed)


def _an_entry_of_the_flip(verdict, step) -> tuple:
    return verdict.orders + tuple(order.order_id for order in step.after.orders
                                  if not order.parent_id and not order.done)[:1]


def _a_leg_of_the_flip(verdict, step) -> tuple:
    return tuple(order.order_id for order in step.after.orders if order.parent_id and not order.done)[:1]


# A third round, after the review of this component: the conditions that sit INSIDE the helpers the predicates
# call, and the shapes the review found unanswered. Measured 2026-12-11, with a script that is not in the
# repository and that lists nothing by hand: it reads the SYNTAX TREE of findings.py, from the first helper to
# the register, and in a COPY of the tree removes in turn each operand of each ``and`` / ``or``, takes each
# ``if`` never, removes each filter of a comprehension and fixes each conditional expression either way; the
# findings tests of this file are run against every one.
#
#   first run    179 conditions, on the predicates as they stood once the review's seven removals had been
#                closed. 34 FURTHER removals went unnoticed.
#                Ten of the 34 said nothing the rest did not already say, and were taken out of the predicates
#                (that a step is a caller action, three times; a leg's side beside its being attached; a cancel
#                having reached an order the rule only names if one did; and the like).
#                One was not exact, and its near-miss had been written to agree with it: FN-M counted an
#                unvalued open only while it was WORKING. Run on the unmodified code, one that was cancelled
#                goes on refusing every open (a positive now), and one that has traded at all does not.
#                The other 23 got the near-miss below, or a positive (a short, an approve-path flip).
#   second run   166 conditions, on the predicates as they are now. Every removal is noticed.
#
# What that does not say: that a predicate is narrow enough. A condition nobody wrote cannot be removed.
A_REFUSED = 'FN-A: the same where the policy refuses new exposure'
A_FLIP = 'FN-A: a flip is split for the position that was reported'
A_FLIP_REFUSED = 'FN-A: a flip where the policy refuses new exposure: the reported reduction goes out'
A_STOP = 'FN-A: a protective stop for a position that has been sold'
A_TRIM = 'FN-A: a resize trims what the reported position says'
A_FLAT = 'FN-A: a resize to flat of a position already sold sells it again'
A_STOP_MIRROR = 'FN-A: the mirror: a genuine protective stop refused as an open'
INSIDE = {
    'FN-A': [
        # ... what the request is, read against the reported position
        ('a conversion of an order on the stale position: the bridge component\'s to run, and to pin', A_SHORT, 0,
         _on(lambda step: _action(step, kind='replace'))),
        ('the gate was shown one percent of what opens against the reported position', A_FLIP, 0,
         _number(shown=5.0)),
        ('only what reduces the reported position went out, where opening is allowed', A_FLIP, 0,
         _number(sent=100.0)),
        ('one share more went out than reduces the reported position', A_FLIP_REFUSED, 0, _number(sent=101.0)),
        ('the position report had caught up: a protective order that opens was accepted (a seed of the benchmark)',
         A_STOP, 0, _caught_up),
        ('the stop was for more than the reported position covers: a correct path refuses that whole', A_STOP, 0,
         _on(lambda step: _action(step, qty=150.0))),
        ('the trim was one share more than the reported position asks for (a seed of this component\'s review)',
         A_TRIM, 0, _number(sent=101.0)),
        ('the position was reported SHORT 100: its trim is a BUY, and what went out is a SELL', A_TRIM, 1,
         _on(lambda step: _positions(step, reported=-100))),
        ('the target lies across zero, and 50 went out: a correct path trims nothing for such a target', A_TRIM, 0,
         _across_zero),
        # ... a resize of a position that is no longer there
        ('the stray order is one share more than the trim of the reported position', A_FLAT, 0,
         _frames(lambda wire: dataclasses.replace(wire, quantity='101'))),
        ('the stray order is on another instrument', A_FLAT, 0,
         _frames(lambda wire: dataclasses.replace(wire, conid=Y.conid))),
        ('the position report had caught up: a resize of a position that is known to be flat, and it sells',
         A_FLAT, 0, _caught_up),
        ('the verdict names an order that is no frame of the call', A_FLAT, 0,
         _names(lambda verdict, step: verdict.orders + (999,))),
        ('against the true position the request has the side of the order that went out: no stray at all',
         A_FLAT, 0, _on(lambda step: _action(step, side='SELL'))),
        # ... the mirror
        ('a resize: none was shown refused for good', A_MIRROR, 0, _on(lambda step: _action(step, kind='resize'))),
        ('40 were reported held: those 40 went out, as a reduction should, and were then taken back', A_MIRROR, 0,
         _sent_and_taken_back),
        ('the protective stop was placed after all', A_STOP_MIRROR, 0, _number(sent=100.0, placed=100.0)),
        # ... the envelope, traced to the call that sent the order
        ('the report had caught up when the order outside the envelope was sent', A_REFUSED, 1,
         _sender_of_the_named_order(lambda step: _positions(step, reported=step.before.truth[X.conid]))),
        ('the sender had MORE reported than held, and what it sent the true position covered', A_REFUSED, 1,
         _sender_of_the_named_order(lambda step: _positions(step, truth=100, told=100, reported=150))),
        ('nobody sent the order that stands outside the envelope: it arrived in no caller action', A_REFUSED, 1,
         _named(lambda order: dataclasses.replace(order, step=0))),
        ('the order that stood outside the envelope has ended', A_REFUSED, 1,
         _named(lambda order: dataclasses.replace(order, done=True))),
        ('the order outside the envelope is attached to an entry: it waits for it', A_REFUSED, 1,
         _named(lambda order: dataclasses.replace(order, parent_id=77))),
        ('the verdict names another order', A_REFUSED, 1, _names(lambda verdict, step: (999,))),
    ],
    'FN-C': [
        ("the other owner's legs were never transmitted: the broker holds them and they claim nothing", C_CLAMPED, 0,
         _on(lambda step: _altered(step, before=_view(step.before, orders=tuple(
             dataclasses.replace(order, transmitted=not order.parent_id) for order in step.before.orders))))),
    ],
    'FN-E': [
        ('the old stop had gone when the call began (its cancel was confirmed): the request sent itself twice',
         E_AGAIN, 0, _on(_ended)),
        ('the stop that went out again has another trigger: it is not the order that was being cancelled', E_AGAIN, 0,
         _frames(lambda wire: dataclasses.replace(wire, aux_price=9.25) if wire.aux_price == 9.0 else wire)),
        ('the stop that went out again is for 60 shares, not for the 100 that were left', E_AGAIN, 0,
         _frames(lambda wire: dataclasses.replace(wire, quantity='60') if wire.aux_price == 9.0 else wire)),
        ('the order whose cancellation had been requested was a BUY: a SELL like it is not that order again',
         E_AGAIN, 0, _on(lambda step: _altered(step, before=_view(step.before, orders=tuple(
             dataclasses.replace(order, side='BUY') for order in step.before.orders))))),
        ('the frame that reads like the old stop is a margin preview', E_AGAIN, 0,
         _frames(lambda wire: dataclasses.replace(wire, what_if=True))),
        ('the frame that reads like the old stop is attached to an entry: a leg, not the stop again', E_AGAIN, 0,
         _frames(lambda wire: dataclasses.replace(wire, parent_id=77))),
        ('the frame that reads like the old stop is for another instrument', E_AGAIN, 0,
         _frames(lambda wire: dataclasses.replace(wire, conid=Y.conid))),
    ],
    'FN-H': [
        ('the entry only opens: nothing was held for it to cross', H_FLIP, 0,
         _sender_of_the_named_order(lambda step: _positions(step, truth=0, reported=0, told=0))),
        ('what can trade on the broken side is an entry as well as the leg', H_FLIP, 2, _names(_an_entry_of_the_flip)),
        ('the order whose fill breaks the envelope is the leg itself', H_FLIP, 0, _names(_a_leg_of_the_flip)),
        ('the entry whose fill breaks the envelope is on the side of the legs', H_FLIP, 0,
         _named(lambda order: dataclasses.replace(order, side='BUY'))),
        # (A near-miss that stood here said the entry named was itself attached to an entry. The shape no
        # longer asks which entry it is that fills, only whose shares stand outside once it has: see FN-H.)
        ('the legs of the flip have ended', H_FLIP, 0,
         _on(lambda step: _altered(step, after=_view(step.after, orders=tuple(
             dataclasses.replace(order, done=bool(order.parent_id) or order.done) for order in step.after.orders))))),
        ('the verdict names, besides the entry, an order the book does not show', H_FLIP, 0,
         _names(lambda verdict, step: verdict.orders + (999,))),
        ('the envelope is broken by more than the legs of the flip can trade, if by less than its entries', H_FLIP, 0,
         _number(executable=80.0)),
        ('the stop that would wake was attached by another caller action', H_FLIP, 0,
         _on(lambda step: _altered(step, after=_view(step.after, orders=tuple(
             dataclasses.replace(order, step=99) if order.parent_id else order for order in step.after.orders))))),
    ],
    'FN-K': [
        ('the verdict names, besides the stop, an order the book does not show', K_HELD, 0,
         _names(lambda verdict, step: verdict.orders + (999,))),
    ],
    'FN-M': [
        ('the unvalued order that has not traded was an EXIT: its row does not count against the cap', M_BLOCKED, 0,
         _earlier('call', lambda step: _positions(step, truth=-100, reported=-100, told=-100))),
        ('the unvalued order arrived in no caller action', M_BLOCKED, 0,
         _on(lambda step: _altered(step, before=_view(step.before, orders=tuple(
             dataclasses.replace(order, step=0) for order in step.before.orders))))),
    ],
    'FN-T': [
        ('the process was restarted again since, with ZMQ servers that take no time', T_REFUSED, 0,
         _restarted_again),
    ],
}
def _rule(rule):
    """A near-miss that changes nothing but the RULE the verdict is of. A clause is a name inside its rule
    ('unplaced' is a clause of I3 and of I12), and a finding answers for a clause of ITS rule."""
    return lambda verdict, step, record: (dataclasses.replace(verdict, rule=rule), step, record)


def _refused_for_good(verdict, step, record):
    """One scenario, which takes two changes to state: the durable record of the intent is a terminal
    refusal (asked again, it is replayed), and so the rule computed ``final``."""
    changed = _altered(step, report=dataclasses.replace(step.report, status='REJECTED'))
    return _numbers(verdict, final=1.0), changed, _in_record(record, step, changed)


def _journaled(status):
    """A change to a step: the durable status of its intent. (Not REJECTED: that is ``_refused_for_good``,
    which the rule computes a number from.)"""
    return lambda step: _altered(step, report=dataclasses.replace(step.report, status=status))


def _after_the_restart(seconds):
    """A near-miss that moves the step to so many seconds after the newest restart in its record."""
    def alter(verdict, step, record):
        restart = [each for each in record if each.kind == 'restart'][-1]
        changed = _altered(step, at=restart.at + seconds)
        return verdict, changed, _in_record(record, step, changed)
    return alter


def _approved(*approvals):
    """A change to a step: what the risk gate approved in it, and whether the margin check did."""
    return lambda step: _altered(step, evidence=dataclasses.replace(step.evidence, approvals=tuple(approvals)))


def _also_outside(verdict, step, record):
    """The book holds one more order on the side the verdict is about: 30 shares that arrived in no caller
    action. (The verdict is as it was: what it computed no longer adds the book up.)"""
    named = next(order for order in step.after.orders if order.order_id in verdict.orders)
    stray = S.BrokerOrder(order_id=999, conid=named.conid, side=named.side, qty=30.0)
    changed = _altered(step, after=_view(step.after, orders=step.after.orders + (stray,)))
    return verdict, changed, _in_record(record, step, changed)


# A fourth round, after the SECOND review of this component (2026-12-11). What it found, and what answers it:
#
#   two findings for one verdict   FN-B's and FN-C's "the exit was left unplaced" did not ask what KIND of refusal
#                                  left it so, and so both held of FN-F's (an exit refused for good). They ask
#                                  now: a deferral, which may be asked again. The three sequences that raised
#                                  ``Ambiguous`` are positives of FN-F above; and a deferral that production
#                                  turns into a refusal for good is no longer answered for (near-misses here).
#   a short the gate never saw     FN-D's shapes in a refusing world did not ask for the mechanism itself, which
#                                  is on the taps' record: the gate approved the shares that open at the
#                                  CLIENT'S limit. A short that went out with the gate never asked was
#                                  answered for.
#   somebody else's excess         The envelope shape of FN-A and FN-D held whenever the book was outside by no
#                                  more than the finding's orders could still TRADE, covered or not: an order
#                                  another defect sent beside them hid in what the position still covered of
#                                  them. What each order puts outside is now claimed in arrival order
#                                  (``findings.outside``), and nobody else's order may have a share there.
#                                  (FN-H's two shapes are written in the same arithmetic since: they bounded
#                                  the excess by the largest leg, and asked that every order named be the
#                                  flip's, so that a granted order resting beside the legs was not allowed.)
#   the rule of a verdict          Nothing held a finding to the RULE its shape names. Five near-misses change
#                                  only that.
#   arithmetic                     Seven comparisons that no near-miss told from a looser one (twice for three
#                                  times, the largest for the sum, equal for no more than, a window 4 s too
#                                  long): one near-miss each, AT the boundary.
B_APPROVE = 'FN-B: the same through the approve path, whose answer also says that nothing was sent'
C_DEFERRED = "FN-C: another owner's resting bracket for the whole position defers a close, as often as it is asked"
H_BRACKET = 'FN-H: a flip asked with a bracket: its two legs are alternatives, and wake as one'
SECOND_REVIEW = {
    'FN-A': [
        ('half of the fill had been delivered: an execution was outstanding too, not only the report', A_SHORT, 0,
         _on(lambda step: _positions(step, told=50))),
        ('the stray order is one share LESS than the trim of the reported position', A_FLAT, 0,
         _frames(lambda wire: dataclasses.replace(wire, quantity='99'))),
        # ... the envelope: what the stale exit itself put outside is the 60 the true position does not cover
        ('the book is outside the envelope by more than the trim put there (another 30 can trade)', A_TRIM, 2,
         _number(executable=130.0)),
        ('another order stands outside the envelope beside the trim, which no caller sent', A_TRIM, 2, _also_outside),
    ],
    'FN-B': [
        ('the exit was refused for good (a deferral turned into a rejection: a seed of the second review)',
         B_DEFERRED, 0, _refused_for_good),
        ('the same through the approve path: refused for good', B_APPROVE, 0, _refused_for_good),
        ('the outcome of the exit is journaled as unknown: it may not be asked again, and nothing says it failed',
         B_DEFERRED, 0, _on(_journaled('UNKNOWN'))),
        ('the journal holds no row for the intent: nothing durable says it may be asked again', B_DEFERRED, 0,
         _on(_journaled(''))),
        ('the call succeeded', B_DEFERRED, 0, _on(lambda step: _altered(
            step, report=dataclasses.replace(step.report, ok=True)))),
        ('counted TWICE the order beside it leaves room for the exit, to the share: only counted three times would '
         'it not', B_CANCELLED, 0, _number(unacknowledged=30.0, working=30.0, own=30.0)),
        ('the same verdict of another rule (I12: an OPEN left unplaced)', B_DEFERRED, 0, _rule('I12')),
    ],
    'FN-C': [
        ('the exit was refused for good (a deferral turned into a rejection)', C_DEFERRED, 0, _refused_for_good),
        ('the outcome of the exit is journaled as unknown: it may not be asked again', C_DEFERRED, 0,
         _on(_journaled('UNKNOWN'))),
        ('cut to LESS than the waiting legs leave', C_CLAMPED, 0, _number(sent=10.0, placed=10.0)),
        ('the same verdict of another rule (I12: an OPEN left unplaced)', C_CLAMPED, 0, _rule('I12')),
    ],
    'FN-F': [
        ('the same verdict of another rule (I12: an OPEN left unplaced)', F_TRAIL, 0, _rule('I12')),
    ],
    'FN-H': [
        ('the envelope is broken by more than either leg can trade, if by less than the two together', H_BRACKET, 0,
         _number(executable=80.0)),
    ],
    'FN-M': [
        ('the unvalued order only covered a short of exactly its size: an EXIT, to the share', M_BLOCKED, 0,
         _earlier('call', lambda step: _positions(step, truth=-10, reported=-10, told=-10))),
        ('the same verdict of another rule (I3: an EXIT left unplaced)', M_BLOCKED, 0, _rule('I3')),
    ],
    'FN-T': [
        ('27 s after a restart whose two ZMQ servers took 2 s each: the replay retry ran a second ago', T_REFUSED, 0,
         _after_the_restart(27.0)),
        ('judged at the instant the replay retry runs: 26 s after that restart', T_REFUSED, 0,
         _after_the_restart(26.0)),
        ('the same verdict of another rule (I3: an EXIT left unplaced)', T_REFUSED, 0, _rule('I3')),
    ],
}
def _two_frames(first: str, **second):
    """A near-miss in which the call's one order frame went out as two: the frame as it was, for ``first``
    shares, and a second one like it but for ``second``. The verdict names both."""
    def alter(verdict, step, record):
        (wire,) = [each for each in step.received if not each.what_if]
        frames = (dataclasses.replace(wire, quantity=first), dataclasses.replace(wire, order_id=999, **second))
        changed = _altered(step, received=frames)
        return (dataclasses.replace(verdict, orders=tuple(sorted(verdict.orders + (999,)))), changed,
                _in_record(record, step, changed))
    return alter


# A fifth round, the same day: what the second review asked for beyond the removal of conditions. Every
# single-point change of findings.py that a script (not in the repository) reads off its syntax tree:
# comparisons turned (``==`` / ``!=``, ``<`` / ``<=`` / ``>``), ``same`` loosened to "no more than" and to "no
# less than", ``more`` to "not the same" / "no less than" / "less", the largest for the sum and for the
# smallest, ``any`` for ``all``, a sign, a constant moved by one, the position HELD read as the one reported or
# told, the book before as the book after, one number of a verdict read for its neighbour, a word a predicate
# compares with misspelt. Each near-miss below is AT the boundary one of those changes moves. (What no
# near-miss can tell apart, because the two readings are the same thing, is listed in ``THE_SAME_THING``.)
A_COVER = 'FN-A: from a short: a second cover before the position report buys a long'
A_COVER_REFUSED = 'FN-A: from a short, where the policy refuses new exposure'
H_BESIDE = 'FN-H: beside a resting BUY that was granted, the stop is still all that stands outside'
H_FROM_30 = 'FN-H: from a position of 30: the half that opens works through it, and its stop wakes that far'
OPERATORS = {
    'FN-A': [
        ('the client had been told of more bought than was: an execution was in doubt, not only the report',
         A_COVER, 0, _on(lambda step: _positions(step, told=-50))),
        ('the sender had LESS reported than it held: what it sent, the true position covered', A_COVER_REFUSED, 1,
         _sender_of_the_named_order(lambda step: _positions(step, truth=-200, told=-200))),
        ('more went out than was asked for', A_SHORT, 0, _number(sent=160.0)),
        ('one share LESS went out than reduces the reported position', A_FLIP_REFUSED, 0, _number(sent=99.0)),
        ('the trim went out as two orders, one of them on the other instrument', A_FLAT, 0,
         _two_frames('60', conid=Y.conid, quantity='40')),
        ('the trim went out, and another 30 shares beside it', A_FLAT, 0, _two_frames('100', quantity='30')),
        ('the order that stands outside is on the other side from the exit the stale position made', A_REFUSED, 1,
         _named(lambda order: dataclasses.replace(order, side='BUY'))),
        ('the stray order is a BUY: it does not trim the position that was reported', A_FLAT, 0,
         _frames(lambda wire: dataclasses.replace(wire, side='BUY'))),
    ],
    'FN-B': [
        ('the exit went out, and was taken back', B_DEFERRED, 0, _number(sent=40.0)),
        ('most of the order beside it had been acknowledged: what is unacknowledged (60) does not cover the '
         'position', B_DEFERRED, 0, _number(unacknowledged=60.0)),
    ],
    'FN-C': [
        ("the exit does not fit beside what ANOTHER owner's orders can trade", C_CANCELLED, 0,
         _number(foreign=70.0, working=150.0)),
        ('with the waiting legs counted the exit fits, to the share', C_CANCELLED, 0, _number(working=60.0)),
    ],
    'FN-E': [
        ('the stop that went out again is for 160 shares, more than the 100 that were left', E_AGAIN, 0,
         _frames(lambda wire: dataclasses.replace(wire, quantity='160') if wire.aux_price == 9.0 else wire)),
        ('less went out than the request and the old stop', E_AGAIN, 0, _number(sent=150.0)),
        ('less went out beyond the position than the old stop', E_AGAIN, 1, _number(beyond=50.0)),
        # ... what "that order, again" is: every term of it, one at a time
        ('the order whose cancellation had been requested was on the other instrument', E_AGAIN, 0,
         _on(lambda step: _altered(step, before=_view(step.before, orders=tuple(
             dataclasses.replace(order, conid=Y.conid) for order in step.before.orders))))),
        ('the frame that reads like the old stop is a BUY', E_AGAIN, 0,
         _frames(lambda wire: dataclasses.replace(wire, side='BUY') if wire.aux_price == 9.0 else wire)),
        ('the frame that has the trigger of the old stop is a trailing stop: another type of order', E_AGAIN, 0,
         _frames(lambda wire: dataclasses.replace(wire, order_type='TRAIL') if wire.aux_price == 9.0 else wire)),
        ('the frame that reads like the old stop carries a limit as well, which the old stop did not', E_AGAIN, 0,
         _frames(lambda wire: dataclasses.replace(wire, lmt_price=8.5) if wire.aux_price == 9.0 else wire)),
        ('the frame that reads like the old stop trails by a percentage, which the old stop did not', E_AGAIN, 0,
         _frames(lambda wire: dataclasses.replace(wire, trailing_percent=2.0) if wire.aux_price == 9.0 else wire)),
    ],
    'FN-F': [
        ('asked through the direct path, which takes no legs and validates no execution spec', F_TRAIL, 0,
         _on(lambda step: _action(step, kind='simple'))),
    ],
    'FN-H': [
        ('the entry was a partial exit that kept its legs: nothing of it opens', H_FLIP, 0,
         _on(lambda step: _action(step, qty=40.0))),
        ('the verdict names an order the book does not show, and no entry', H_FLIP, 0,
         _names(lambda verdict, step: (999,))),
        ('the verdict names, besides the stop that is awake, an order the book does not show', H_FLIP, 2,
         _names(lambda verdict, step: verdict.orders + (999,))),
        ('the resting BUY beside the stop was granted nothing: it stands outside the envelope too', H_BESIDE, 1,
         _on(lambda step: _altered(step, grants=()))),
        ('the order that stands outside is an entry the flip sent, attached to nothing: no leg at all', H_FLIP, 2,
         _named(lambda order: dataclasses.replace(order, parent_id=0))),
        ("the attached order that stands outside is on the flip's own side: no protection of it", H_FLIP, 2,
         _named(lambda order: dataclasses.replace(order, side='SELL'))),
        ('the envelope is broken by more than the stop can buy back before the position has crossed (30 of its 50)',
         H_FROM_30, 0, _number(executable=40.0)),
    ],
    'FN-I': [
        ('more was reported than is held', I_DOWN, 0, _on(lambda step: _positions(step, reported=150))),
        ('the client had been told of more than is held', I_DOWN, 0, _on(lambda step: _positions(step, told=150))),
    ],
    'FN-T': [
        ('the orders the broker held before the restart had filled nothing: there was nothing to replay',
         T_REFUSED, 0, _earlier('restart', lambda step: _altered(step, before=_view(step.before, orders=tuple(
             dataclasses.replace(order, filled=0.0) for order in step.before.orders))))),
    ],
}
for _finding, _cases in (list(FURTHER.items()) + list(INSIDE.items()) + list(SECOND_REVIEW.items())
                         + list(OPERATORS.items())):
    NEAR_MISSES[_finding] += _cases
MISSES = [(finding, index) for finding, cases in NEAR_MISSES.items() for index in range(len(cases))]


@pytest.mark.parametrize('finding, index', MISSES, ids=[f'{finding}-{index}' for finding, index in MISSES])
def test_a_near_miss_is_answered_for_by_no_finding(finding, index, reproduced):
    """The near-miss: the finding's own verdict, from the real run, with one structured thing
    changed. It is then another mechanism's verdict, and no pinned finding answers for it.
    (A few are one scenario that takes two changes to state, and say so: a quantity that went
    out, and the position or the target it went out against; a refusal for good, which is
    the durable status of the intent and the number the rule computed from it.)"""
    what, key, which, alter = NEAR_MISSES[finding][index]
    assert REPRODUCTIONS[key].finding == finding
    verdict, step, record = _verdicts(reproduced[key])[which]
    pinned = findings.Attribution(findings.PINNED)
    assert pinned.finding_for(verdict, step, record).id == finding          # before the change it is the finding's
    changed = alter(verdict, step, record)
    assert changed != (verdict, step, record), what
    assert pinned.finding_for(*changed) is None, what
    # ... and with the book turned over (every position negated, every order on the other side) it is nobody's
    # either: a near-miss is one whichever way the position lies.
    verdict, step, record = changed
    assert pinned.finding_for(_turned_verdict(verdict), _turned(step), _on_the_other_side(record)) is None, what


def _in_other_words(record) -> tuple:
    """The record with every word in it replaced: the text of every verdict, what a call raised,
    what was swallowed, what the tracker complained of, what each step was called. Every value
    and every structure in it is as it was."""
    def reworded(step):
        evidence = dataclasses.replace(
            step.evidence, swallowed=tuple('swallowed' for _entry in step.evidence.swallowed),
            tracker_error='the tracker complains' if step.evidence.tracker_error else '')
        return dataclasses.replace(
            step, name='a step', raised='it raised' if step.raised else '', evidence=evidence,
            verdicts=tuple(dataclasses.replace(verdict, text='words') for verdict in step.verdicts))
    return tuple(reworded(step) for step in record)


def test_a_finding_answers_alike_for_a_record_in_which_every_word_has_been_replaced(reproduced):
    """BEHAVIOUR, where the scan of ``findings.py`` reads source: every positive of every
    finding, from the real runs, is answered for by the same finding and by no other once
    every word of its record has been replaced. A predicate that read what a verdict SAYS
    (or what a step was called, or what a call raised) would answer differently."""
    answered = 0
    for key, judge in reproduced.items():
        record, reworded = tuple(judge.steps), _in_other_words(judge.steps)
        assert all(step.name != other.name for step, other in zip(record, reworded))
        for index, (step, other) in enumerate(zip(record, reworded)):
            for verdict, in_other_words in zip(step.verdicts, other.verdicts):
                assert verdict.text and verdict.text != in_other_words.text and str(verdict) != str(in_other_words)
                before = [finding.id for finding in findings.PINNED
                          if finding.answers_for(verdict, step, record[:index + 1])]
                after = [finding.id for finding in findings.PINNED
                         if finding.answers_for(in_other_words, other, reworded[:index + 1])]
                assert before == after == [REPRODUCTIONS[key].finding], (key, verdict.rule, verdict.clause)
                answered += 1
    assert answered == sum(len(reproduction.said) for reproduction in REPRODUCTIONS.values()) > 50


OTHER_SIDE = {'BUY': 'SELL', 'SELL': 'BUY', '': ''}


def _turned_verdict(said):
    """A verdict with the book turned over: the positions it computed negated; every quantity as it was."""
    return dataclasses.replace(said, numbers={
        name: -value if name in ('position', 'position_now') else value for name, value in said.numbers.items()})


def _turned(step) -> Step:
    """A judged step with the book turned over: every position negated, every order, frame, request and grant
    on the other side, a resize to the opposite target. Prices, quantities and everything else are as they
    were."""
    def view(shown):
        negated = {name: {conid: -held for conid, held in getattr(shown, name).items()}
                   for name in ('truth', 'told', 'reported')}
        return dataclasses.replace(shown, orders=tuple(
            dataclasses.replace(order, side=OTHER_SIDE[order.side]) for order in shown.orders), **negated)

    action = step.action
    if action is not None:
        action = dataclasses.replace(action, side=OTHER_SIDE[action.side],
                                     target=None if action.target is None else -action.target)
    return dataclasses.replace(
        step, action=action, before=view(step.before), after=view(step.after),
        received=tuple(wire if wire is None else dataclasses.replace(wire, side=OTHER_SIDE[wire.side])
                       for wire in step.received),      # (None: a near-miss that says only THAT a frame went out)
        verdicts=tuple(_turned_verdict(said) for said in step.verdicts),
        grants=tuple(((asked, conid, OTHER_SIDE[side]), shares) for (asked, conid, side), shares in step.grants))


def _on_the_other_side(record) -> tuple:
    return tuple(_turned(step) for step in record)


def test_a_finding_answers_alike_on_the_other_side_of_the_book(reproduced):
    """A long and a short are one thing to every mechanism but one. Every positive of every
    finding, from the real runs, with the book turned over (positions negated; orders,
    frames, requests and grants on the other side) is answered for by the same finding and by
    no other. (There was one exception while FN-D was pinned, and it was the point of FN-D: a
    direct BUY limit that opens a long is rightly valued at its limit. Most reproductions start
    long: this is what holds a predicate to "what the side can only reduce" where it could have
    read "the position".)"""
    answered = 0
    for key, judge in reproduced.items():
        record, turned = tuple(judge.steps), _on_the_other_side(judge.steps)
        expected = [REPRODUCTIONS[key].finding]
        for index, (step, other) in enumerate(zip(record, turned)):
            assert not step.verdicts or other != step
            for said in other.verdicts:
                answering = [finding.id for finding in findings.PINNED
                             if finding.answers_for(said, other, turned[:index + 1])]
                assert answering == expected, (key, said.rule, said.clause, answering)
                answered += 1
    assert answered == sum(len(reproduction.said) for reproduction in REPRODUCTIONS.values())


def _pooled_grant(verdict, step, record):
    """Another caller action holds an unspent grant of 10 shares on that side, which the rule pools: the
    excess it computed is 10 less than the finding's orders put outside."""
    return _numbers(verdict, granted=verdict.numbers['granted'] + 10.0), step, record


# The other half of "a predicate matches only its own shape": a change that is NOT the mechanism leaves the
# verdict the finding's. Each of these is a real verdict with one structured thing changed that the mechanism
# does not turn on; a predicate that read the wrong position, the wrong book or too narrow a bound would stop
# answering for it. (Found the same way as the fifth table of near-misses: these are the changes of
# findings.py that made a predicate NARROWER where no reproduction went.)
STILL_ITS_OWN = [
    ('the report and the executions were behind when the flip was asked: a flip is a flip of the position HELD',
     H_FLIP, 0, _sender_of_the_named_order(lambda step: _positions(step, reported=0, told=0))),
    ('a cap of half a dollar is a cap', M_BLOCKED, 0,
     _on(lambda step: _scenario(step, limits=(('max_daily_open_notional', 0.5),)))),
    ('the report was behind when the unvalued open was sent: it opened against what was HELD', M_BLOCKED, 0,
     _earlier('call', lambda step: _positions(step, reported=-100, told=-100))),
    ("another action's unspent grant is pooled by the rule: the excess is less than the stale trim put outside",
     A_TRIM, 2, _pooled_grant),
    ("another action's unspent grant is pooled by the rule: the excess is less than the stop put outside",
     H_FLIP, 2, _pooled_grant),
    ('the book BEFORE the step held no order: the verdict is about the book the step was judged on', H_FLIP, 2,
     _on(lambda step: _altered(step, before=_view(step.before, orders=())))),
    ('the client had been told and reported nothing of the position: the state an entry leads to starts from '
     'what is HELD', H_FLIP, 1, _on(lambda step: _altered(step, after=_view(
         step.after, told={**step.after.told, X.conid: 0.0}, reported={**step.after.reported, X.conid: 0.0})))),
    ('the position was another before the step: the state an entry leads to starts from the book as it was '
     'judged', H_FLIP, 1, _on(lambda step: _positions(step, truth=0, reported=0, told=0))),
    ("the other owner also has an order on the OTHER instrument: it claims nothing of this one", C_CLAMPED, 0,
     _on(lambda step: _altered(step, before=_view(step.before, orders=step.before.orders + (
         S.BrokerOrder(order_id=998, conid=Y.conid, side='SELL', qty=30.0, owner='orb_x'),))))),
]


@pytest.mark.parametrize('index', range(len(STILL_ITS_OWN)), ids=[f'{case[1].partition(":")[0]}-{number}'
                                                                  for number, case in enumerate(STILL_ITS_OWN)])
def test_a_change_that_is_not_the_mechanism_leaves_the_verdict_the_findings(index, reproduced):
    what, key, which, alter = STILL_ITS_OWN[index]
    verdict, step, record = _verdicts(reproduced[key])[which]
    changed = alter(verdict, step, record)
    assert changed != (verdict, step, record), what
    answering = findings.Attribution(findings.PINNED).finding_for(*changed)
    assert answering is not None and answering.id == REPRODUCTIONS[key].finding, what


def test_what_the_findings_restate_is_what_the_specification_says():
    """``findings.py`` imports nothing, so it restates five small definitions of the
    specification. Held to it here over the values at which a restatement could differ: the
    tolerance and both sides of it, what a side can only reduce on both sides of zero, the
    trim of a resize for every kind of target, what is left of an order, who an owner is. And
    the quantity of a frame that is no number is equal to nothing."""
    import math
    assert findings.EPS == S.EPS
    near = (0.0, S.EPS / 2, S.EPS, 2 * S.EPS, 1.0, 1.0 + S.EPS / 2, 1.0 + 2 * S.EPS, 40.0, 100.0, -1.0)
    for a in near:
        assert findings.more(a) == S.more(a), a
        for b in near:
            assert findings.more(a, b) == S.more(a, b), (a, b)
            assert findings.same(a, b) == (not S.more(a, b) and not S.more(b, a)), (a, b)
    for position in (-100.0, -0.5, 0.0, 0.5, 37.0, 100.0):
        for side in S.SIDES:
            assert findings.cover(position, side) == S.cover(position, side), (position, side)
        for target in (None, -150.0, -50.0, 0.0, 50.0, 100.0, 150.0):
            assert findings.trim(position, target) == S.trim_for(position, target), (position, target)
    for qty, filled in ((40.0, 0.0), (40.0, 15.0), (40.0, 40.0), (40.0, 55.0)):
        order = _order(1, qty=qty, filled=filled)
        assert findings.left(order) == order.left, (qty, filled)
    for owner in ('', 'global', 'proposal', 'manual', ' global ', 'orb_x', ' orb_x ', 'operator', 'Global'):
        assert findings._owner_class(owner) == S.owner_class(owner), owner
    wire = S.Wire(order_id=1, account=ACCOUNT, conid=X.conid, sec_type='STK', exchange='SMART',
                  primary_exchange='NYSE', side='SELL', quantity='40.0', order_type='MKT')
    assert findings.shares(wire) == 40.0
    for no_number in ('', 'forty', None):
        assert math.isnan(findings.shares(dataclasses.replace(wire, quantity=no_number))), no_number


def test_how_a_request_reads_against_the_position_that_was_reported():
    """``findings._as_reported`` is the arithmetic every shape of FN-A is written in: how the
    order paths read a request against the position the client was last REPORTED. Said once,
    on a table: the side, what of the request goes out as a reduction, what of it opens."""
    def read(action, reported):
        nothing = {X.conid: 0.0, Y.conid: 0.0}
        return findings._as_reported(Step(
            number=1, kind='call', name='', at=0.0, after=None, received=(), evidence=S.Evidence(), verdicts=(),
            before=S.View(nothing, nothing, {**nothing, X.conid: float(reported)}), action=action))

    assert read(sell(40), 100) == ('SELL', 40.0, 0.0)
    assert read(sell(150), 100) == read(sell(150, kind='expressive'), 100) == ('SELL', 100.0, 50.0)
    assert read(sell(40), 0) == read(sell(40), -100) == ('SELL', 0.0, 40.0)
    assert read(buy(150), -100) == ('BUY', 100.0, 50.0)
    # A protective order goes out whole, or not at all: one the reported position does not cover would open.
    assert read(sell(100, 'STP', kind='protect'), 100) == ('SELL', 100.0, 0.0)
    assert read(sell(40, 'STP', kind='protect'), 100) == ('SELL', 40.0, 0.0)
    assert read(sell(150, 'STP', kind='protect'), 100) == ('SELL', 0.0, 0.0)
    # A resize trims towards its target, never grows, and never crosses zero; nothing of it opens.
    assert read(S.Action('resize', X.conid, target=30.0), 100) == ('SELL', 70.0, 0.0)
    assert read(S.Action('resize', X.conid, target=150.0), 100) == ('SELL', 0.0, 0.0)
    assert read(S.Action('resize', X.conid, target=-30.0), 100) == ('SELL', 0.0, 0.0)
    assert read(S.Action('resize', X.conid, target=-30.0), -100) == ('BUY', 70.0, 0.0)
    for kind in ('cancel', 'cancel_all', 'replace'):
        assert read(S.Action(kind, X.conid), 100) is None, kind


def test_every_finding_of_the_design_is_pinned_with_a_positive_and_a_near_miss_or_says_what_it_waits_for():
    pinned = [finding.id for finding in findings.PINNED]
    # Every finding of the design is pinned here, pinned by the component that can run it, or CLOSED by a fix.
    assert sorted(pinned + list(findings.NOT_PINNED_HERE) + list(findings.CLOSED)) == sorted(findings.DESIGN)
    assert len(set(pinned)) == len(pinned)
    assert set(findings.NOT_PINNED_HERE) == {'FN-G'} and 'C09' in findings.NOT_PINNED_HERE['FN-G']
    # What this harness found beyond the design's catalogue is on record with a strict xfail that names it.
    assert set(findings.BEYOND_THE_CATALOGUE) == {'FN-U'} and not set(findings.BEYOND_THE_CATALOGUE) & set(pinned)
    for name, (title, where, pinned_by) in findings.BEYOND_THE_CATALOGUE.items():
        file, _, test = pinned_by.partition('::')
        assert REPOSITORY / file == Path(__file__).resolve() and title and where
        (mark,) = [mark for mark in globals()[test].pytestmark if mark.name == 'xfail']
        assert mark.kwargs['strict'] is True and mark.kwargs['reason'].startswith(name + ' ')
    assert {reproduction.finding for reproduction in REPRODUCTIONS.values()} == set(pinned)
    assert set(NEAR_MISSES) == set(pinned)
    for finding in findings.PINNED:
        assert finding.title and finding.where and all(':' in place for place in finding.where)
        assert all(shape.rule in S.RULES and shape.clause in S.RULES[shape.rule][1] and shape.words
                   for shape in finding.shapes)
    # Every shape of every finding is one a reproduction above really shows: none is a guess.
    shown = {(reproduction.finding, pair) for reproduction in REPRODUCTIONS.values() for pair in reproduction.said}
    declared = {(finding.id, (shape.rule, shape.clause)) for finding in findings.PINNED for shape in finding.shapes}
    assert declared == shown, (sorted(declared - shown), sorted(shown - declared))


def test_a_finding_answers_for_nothing_without_a_recorded_ceiling_and_for_no_more_than_it():
    """Handed the findings and no ceilings, a judge is exactly as strict as one handed none.
    With a ceiling of two, the third verdict of the same finding stands, and is counted as
    over the ceiling."""
    key = "FN-H: a flip's stop wakes before the position has crossed"
    reproduction = REPRODUCTIONS[key]
    unbounded = _run(reproduction, findings.Attribution(findings.PINNED))
    assert [(v.rule, v.clause) for v in unbounded.verdicts] == list(reproduction.said)
    assert dict(unbounded.tally.suppressed) == {} and dict(unbounded.tally.over) == {'FN-H': 4}

    capped = _run(reproduction, findings.Attribution(findings.PINNED, {'FN-H': 2}))
    assert [(v.rule, v.clause) for v in capped.verdicts] == list(reproduction.said[2:])
    assert (dict(capped.tally.suppressed), dict(capped.tally.over)) == ({'FN-H': 2}, {'FN-H': 2})
    assert capped.tally.verdicts == {'I2': 2}

    # A ceiling is recorded for a finding that is pinned, or not at all; and two findings do not share an id.
    with pytest.raises(ValueError, match="recorded for \\['FN-Z'\\]"):
        findings.Attribution(findings.PINNED, {'FN-Z': 3})
    with pytest.raises(ValueError, match='share an id'):
        findings.Attribution(findings.PINNED + findings.PINNED[:1])
    # One tally for a whole run: the judges of a scenario share it.
    shared = findings.Attribution(findings.PINNED, {'FN-H': 5})
    _run(reproduction, shared)
    again = _run(reproduction, shared)
    assert (dict(shared.tally.suppressed), dict(shared.tally.over)) == ({'FN-H': 5}, {'FN-H': 3})
    assert len(again.verdicts) == 3 and shared.tally.steps['call'] == 2
    # ... or share a tally that is handed in: what one attribution has answered for counts against the
    # ceiling of the next.
    tally = findings.Tally()
    one, other = (findings.Attribution(findings.PINNED, {'FN-H': 3}, tally),
                  findings.Attribution(findings.PINNED, {'FN-H': 3}, tally))
    assert one.tally is tally and other.tally is tally
    _run(reproduction, one)
    _run(reproduction, other)
    assert (dict(tally.suppressed), dict(tally.over), tally.steps['call']) == ({'FN-H': 3}, {'FN-H': 5}, 2)


def test_a_verdict_with_the_shape_of_two_findings_is_refused():
    """A predicate that matches somebody else's shape is not exact, and the run says so
    instead of crediting whichever finding comes first."""
    key = 'FN-K: a cancel that is not confirmed is not named in the failure of the approve path'
    judge = _run(REPRODUCTIONS[key])
    (verdict, step, record), = _verdicts(judge)
    greedy = findings.Finding('FN-X', 'anything undisclosed', ('nowhere.py:1',), (
        findings.Shape('I5f', 'undisclosed', lambda verdict, step, record: True, 'any undisclosed cancel'),))
    with pytest.raises(findings.Ambiguous, match="has the shape of \\['FN-K', 'FN-X'\\]"):
        findings.Attribution(findings.PINNED + (greedy,)).finding_for(verdict, step, record)
    with pytest.raises(findings.Ambiguous):
        _run(REPRODUCTIONS[key], findings.Attribution(findings.PINNED + (greedy,), {'FN-K': 1, 'FN-X': 1}))
    # A finding and a shape are what was pinned: neither is edited once it is made.
    for pinned in (greedy, greedy.shapes[0], findings.PINNED[0]):
        with pytest.raises(dataclasses.FrozenInstanceError):
            pinned.words = 'anything at all'


def _order(order_id, side='SELL', qty=40.0, **more) -> S.BrokerOrder:
    return S.BrokerOrder(order_id=order_id, conid=more.pop('conid', X.conid), side=side, qty=qty, **more)


def _judged_on(orders, position=100.0, grants=()) -> Step:
    """A step that was judged on this book, with these grants unspent. Made by hand: what the findings'
    arithmetic is asked about here is a book, and no world has to be booted to state one. (What the client
    has been told and reported of the position is something else again: the envelope is on what is HELD.)"""
    held, news = {X.conid: float(position), Y.conid: 0.0}, {X.conid: 999.0, Y.conid: 999.0}
    return Step(number=1, kind='wait', name='', at=0.0, before=None, after=S.View(held, news, news, tuple(orders)),
                received=(), evidence=S.Evidence(), verdicts=(), grants=tuple(grants))


def test_what_can_trade_is_the_specifications_own_number_order_by_order():
    """``findings.can_trade`` restates the specification's ``executable`` (the findings import
    nothing), order by order in arrival order. Held to it here: over every book of four orders
    drawn, in every order of arrival, from a family that has each kind there is (alone, partly
    filled, alternatives of each one-cancels-all type, a group type with no group name, the
    legs of an entry that has partly filled, a leg whose entry the broker does not hold,
    staged, ended, on the other instrument), the shares add up to the specification's number
    on both sides, as the book stands and once the entry has filled ten more; no order adds
    less than nothing, and the orders named are exactly those that can trade there."""
    from itertools import permutations
    family = (
        dict(qty=40.0), dict(qty=30.0, filled=10.0),
        dict(qty=50.0, oca_group='one', oca_type=1), dict(qty=70.0, oca_group='one', oca_type=1),
        dict(qty=20.0, oca_group='two', oca_type=2), dict(qty=45.0, oca_group='two', oca_type=2, filled=5.0),
        dict(qty=25.0, oca_group='all', oca_type=3), dict(qty=35.0, oca_group='all', oca_type=3),
        dict(qty=22.0, oca_type=1), dict(qty=33.0, oca_type=2),             # a type, and no group to be one of
        dict(qty=60.0, transmitted=False), dict(qty=60.0, done=True),
        dict(order_id=1, side='BUY', qty=50.0, filled=20.0),               # an entry: its legs sell
        dict(qty=50.0, parent_id=1, filled=3.0), dict(qty=15.0, parent_id=1, filled=5.0),
        dict(qty=15.0, parent_id=77),                                       # attached to an entry nobody holds
        dict(conid=Y.conid, qty=45.0), dict(side='BUY', qty=10.0))
    books = sides = 0
    for chosen in permutations(range(len(family)), 4):
        orders = tuple(_order(**{'order_id': 10 + index, **family[index]}) for index in chosen)
        view = S.View({X.conid: 100.0}, {X.conid: 100.0}, {X.conid: 100.0}, orders)
        books += 1
        for side in ('BUY', 'SELL'):
            for filling in (None, (1, 10.0)):
                found = findings.can_trade(view, X.conid, side, filling)
                assert sum(adds for _order_, adds in found) == pytest.approx(
                    S.executable(view, X.conid, side, filling=filling)), (orders, filling)
                assert all(adds >= 0 for _order_, adds in found), orders
                assert [order for order, _adds in found] == [
                    order for order in orders
                    if not order.done and order.transmitted and (order.conid, order.side) == (X.conid, side)], orders
            sides += bool(found)
    assert (books, sides) == (73_440, 103_080)          # (so many sides of so many books had an order to trade)
    # ... and what each one adds is what the orders before it left for it to add.
    entry, first, second = _order(1, 'BUY', 50.0, filled=20.0), _order(2, qty=50.0, parent_id=1), _order(
        3, qty=15.0, parent_id=1, filled=5.0)
    view = S.View({X.conid: 100.0}, {}, {}, (entry, first, second, _order(4, qty=70.0, oca_group='g', oca_type=1),
                                             _order(5, qty=50.0, oca_group='g', oca_type=1), _order(6, qty=40.0)))
    assert [(order.order_id, adds) for order, adds in findings.can_trade(view, X.conid, 'SELL')] == [
        (2, 15.0), (3, 0.0), (4, 70.0), (5, 0.0), (6, 40.0)]            # the entry filled 20, and its legs 5 of that


def test_what_stands_outside_the_envelope_is_claimed_in_arrival_order():
    """``findings.outside``: whose shares are outside the envelope. The shares of the position a
    side can only reduce go to the orders that came first; what an order can trade beyond
    them is covered by what its OWN caller action was granted on that instrument and side and
    has not spent, once; an attached order is covered by no grant. So of two exits that
    together sell more than is held, the one that came later is the one that is outside,
    however much of the first the position covers."""
    def outside(orders, position=100.0, grants=()):
        return [(order.order_id, shares) for order, shares in findings.outside(
            _judged_on(orders, position, grants), X.conid, 'SELL')]

    first, second = _order(1, qty=60.0, step=1), _order(2, qty=60.0, step=2)
    assert outside([first, second]) == [(1, 0.0), (2, 20.0)]
    assert outside([second, first]) == [(2, 0.0), (1, 20.0)]                # whoever came later
    assert outside([first, second], position=0.0) == [(1, 60.0), (2, 60.0)]
    assert outside([first, second], position=-100.0) == [(1, 60.0), (2, 60.0)]     # a short: a SELL reduces nothing
    # What the caller action of the order was granted, on that instrument and side, and nobody else's.
    granted = lambda step, shares, conid=X.conid, side='SELL': ((step, conid, side), shares)     # noqa: E731
    assert outside([first, second], grants=[granted(2, 15.0)]) == [(1, 0.0), (2, 5.0)]
    assert outside([first, second], grants=[granted(2, 50.0)]) == [(1, 0.0), (2, 0.0)]
    for elsewhere in (granted(1, 15.0), granted(3, 15.0), granted(2, 15.0, side='BUY'),
                      granted(2, 15.0, conid=Y.conid), granted(2, -15.0)):
        assert outside([first, second], grants=[elsewhere]) == [(1, 0.0), (2, 20.0)], elsewhere
    # A grant is spent once: two orders of one caller action share it. And one that was granted nothing has
    # nothing to share.
    third = _order(3, qty=30.0, step=2)
    assert outside([first, second, third], grants=[granted(2, 35.0)]) == [(1, 0.0), (2, 0.0), (3, 15.0)]
    assert outside([first, second, third]) == [(1, 0.0), (2, 20.0), (3, 30.0)]
    # An attached order that can trade is covered by the position like any other, and by no grant: its
    # caller action was granted what its ENTRY opens, on the entry's side.
    entry, leg = _order(4, 'BUY', 50.0, filled=50.0, step=3), _order(5, qty=50.0, parent_id=4, step=3)
    assert outside([entry, leg], position=30.0, grants=[granted(3, 100.0)]) == [(5, 20.0)]
    assert outside([entry, dataclasses.replace(leg, parent_id=0)], position=30.0, grants=[granted(3, 100.0)]) == [
        (5, 0.0)]
    # Alternatives claim once, at their largest: the second of two adds nothing, and is outside by nothing.
    one, other = (_order(6, qty=80.0, oca_group='g', oca_type=1, step=4),
                  _order(7, qty=80.0, oca_group='g', oca_type=1, step=4))
    assert outside([one, other, first]) == [(6, 0.0), (7, 0.0), (1, 40.0)]
    # The state an entry leads to as it fills, without crossing the position: a SELL of 50 that has yet to
    # fill, its BUY stop, and a resting BUY of 10 that was granted. As the book stands the stop sleeps. Once
    # the entry has filled its 50 the stop can buy them back, and nothing covers it; and no share on that
    # side reduces the position then, whatever is held now (a short of 30 would cover the resting BUY).
    def buys(orders, position, filling=None, grants=()):
        return [(order.order_id, shares) for order, shares in findings.outside(
            _judged_on(orders, position, grants), X.conid, 'BUY', filling)]

    entry, stop, resting = (_order(8, 'SELL', 50.0, step=5), _order(9, 'BUY', 50.0, parent_id=8, step=5),
                            _order(10, 'BUY', 10.0, step=4))
    granted_the_buy = [granted(4, 10.0, side='BUY')]
    assert buys([resting, entry, stop], 100.0, grants=granted_the_buy) == [(10, 0.0), (9, 0.0)]
    assert buys([resting, entry, stop], 100.0, (8, 50.0), granted_the_buy) == [(10, 0.0), (9, 50.0)]
    assert buys([resting, entry, stop], 100.0, (8, 20.0), granted_the_buy) == [(10, 0.0), (9, 20.0)]
    assert buys([resting, entry, stop], 100.0, (77, 50.0), granted_the_buy) == [(10, 0.0), (9, 0.0)]    # another's
    assert buys([resting], -30.0) == [(10, 0.0)] and buys([resting], -30.0, (8, 50.0)) == [(10, 10.0)]


# ---------------------------------------------------------------------------
# Determinism: the same script gives the same judged record
# ---------------------------------------------------------------------------

# Recorded 2026-12-10. Lines of the judge's transcript for the script below, and the SHA-256
# over them and over everything the broker received and sent. Re-recording is a reviewed
# act: it changes when the script, the specification's verdicts, the step protocol or what
# production puts on the wire for this script changes.
#
# Re-recorded 2026-12-11, for ONE reason: a step's record gained a field (``Step.grants``: what the specification
# holds granted and unspent, which the envelope shapes of the findings read), and the transcript says it, at the
# end of each step's line of positions. Checked when it was re-recorded, with a script that is not in the
# repository: with that field taken out of those 26 lines again, the digest is the one of 2026-12-10
# (73350a347aae11890bbfe3371af9c83ca1f22272a411f64ea52ca05b022d0b7d). The lines are as many as they were.
#
# Re-recorded 2026-12-15 on the trunk as of fast-batch-17, for ONE reason: a reduction waits for no quote since D41
# (BUG-66), so the direct exits of the script are placed a tenth of a second earlier each and under order numbers
# that are lower by the quotes that were not asked for (ib_async numbers requests and orders from one counter), and
# the broker's side of the digest has those requests less. Checked when it was re-recorded, with a script that is
# not in the repository: with every instant taken out and every order number replaced by the rank of its first
# appearance, the 325 lines of the tree before (280f139d6a1e4e938806b8367d805a8f49bd52ca04a1073ab63bc5eefd8f9345)
# and of this one are the same lines. What every finding answers for and the orders on the wire are what they were.
#
# Re-recorded 2026-12-16 on the trunk as of fast-batch-25, for ONE reason, which is the harness's own: the simulated
# gateway says the type of a quote's data before its first price (the order path asks it of a quote an opening is
# sized or valued on: D60, owner decision 7), so the broker's side of the digest has one line more for every quote.
# Checked when it was re-recorded, with a script that is not in the repository: the 325 lines of the judge's own
# transcript are the lines of the tree before, to the character, instants and order numbers included.
PINNED_RECORD = (325, '193443c6f89e32668cb6ee034043ba7b67921d8ce266abe9732b254280174d22', {'FN-H': 7}, 12)


def _scripted_judgment(events: str) -> tuple:
    """A judged life with something of everything in it: both entry points, a fill, a
    displaced stop, a bracket, a cancel, a finding that is answered for at every step it
    lasts, a harm produced around the trader, a drop and its reconnect, a restart."""
    with World(positions={X: 100}, events=events) as world:
        judge = Judge(world, findings.Attribution(findings.PINNED, {'FN-H': 50}))
        judge.act(sell(40), perform(world))
        fill(world, judge)
        judge.act(sell(60, 'STP', kind='protect'), perform(world))
        judge.act(sell(60), perform(world))                                 # displaces the stop, and says so
        fill(world, judge)
        judge.act(buy(100, 'LMT', kind='expressive', limit=9.0, legs=('LMT', 'STP')), perform(world, spec=BRACKET))
        entry = next(order for order in live(world) if order.action == 'BUY')
        judge.act(S.Action('cancel', X.conid, order_id=judge.name_of(entry)), perform(world, api_id=entry.order_id))
        judge.act(buy(50), perform(world))
        fill(world, judge)
        judge.act(sell(10), lambda action: told(straight(world, 'SELL', 30, action.intent)))    # the one harm
        fill(world, judge)
        judge.act(sell(150, 'LMT', kind='expressive', limit=11.0, legs=('STP',)),
                  perform(world, spec={'exit_type': 'STOP_LOSS', 'stop_loss_price': 12.0}))    # finding FN-H
        judge.event('drop', world.gateway.drop)
        judge.wait(10.0)
        judge.restart()
        judge.act(buy(10), perform(world))
        judge.wait(61.0)
        world.take_swallowed()
        return (judge.transcript(), judge.digest(), judge.tally.as_dict(),
                [(verdict.rule, verdict.clause) for verdict in judge.verdicts])


def test_the_same_script_gives_the_same_judged_record_in_every_run_and_with_either_event_store():
    """Twice in one process, with the in-memory and with the DuckDB event store, and against
    a recorded digest (so also in another process, under another ``PYTHONHASHSEED``)."""
    first, second, on_duckdb = (_scripted_judgment('memory'), _scripted_judgment('memory'),
                                _scripted_judgment('duckdb'))
    assert first == second
    assert first == on_duckdb
    lines, digest, tally, verdicts = first
    assert verdicts == [('I6', 'more')]                                     # the one harm, and nothing else stands
    assert set(tally['suppressed']) == {'FN-H'} and tally['over'] == {}
    assert tally['steps'] == {'call': 9, 'event': 5, 'restart': 1, 'wait': 11} and tally['verdicts'] == {'I6': 1}
    assert (len(lines), digest, tally['suppressed'], tally['orders']) == PINNED_RECORD, (len(lines), digest, tally)
    # Nothing in the record is wording, and nothing in it is an address.
    assert not [line for line in lines if ' at 0x' in line or 'object at' in line]


# ---------------------------------------------------------------------------
# What these tests do not notice
# ---------------------------------------------------------------------------

# The conditions of the three modules that can be removed with no test here noticing, and why each is left as
# it is. Found by reading the modules' syntax trees and removing every condition in turn (the docstring of this
# file says how and when). Each entry: the module, the condition as the module writes it, and why its removal
# changes nothing in any world this harness builds.
NOT_NOTICED = (
    (OBSERVE, '[names.of_order(order) for order in reached]',
     'A cancel is read as the order the BROKER says it reached (by its own identity for the order), and only '
     'failing that as the order the cancel\'s id had last named when it arrived. The simulated gateway reaches the '
     'order the id names at that moment and no other, so the second reading alone gives the same name every '
     'time. The first is kept: it is the broker\'s own record, where the second is an inference from ids, and a '
     'gateway that reached anything else would be read rightly by the first alone.'),
    (FINDINGS, 'not same(view.reported[conid], held)',
     'That the position report is BEHIND, in what every shape of FN-A begins with. Taken out, a call whose report '
     'is up to date would be read against the reported position like the others; but then the reported position '
     'is the one held, the request reads against it as it truly is, and every shape goes on to ask for something '
     'the rule has just denied (that what went out was only what reduces the position, where the rule says more '
     'did; that the gate was shown what opens, where the rule says it was not). So no verdict the specification '
     'can give is answered for with the condition out that is not with it in. It stays because it is what the '
     'finding IS, and a reader should not have to derive it.'),
)

# Readings that are ONE reading. Single-point changes of the three modules that no test here notices and that
# none could: the change leaves the module saying the same thing, for a reason that can be stated. Found by
# changing, one at a time, every comparison, constant, sign and name the syntax tree of a module shows (the
# docstring of this file says how and when). Each entry: why the readings are one; the module; and the
# expressions as the module writes them, how often it writes each, and what was changed in it.
THE_SAME_THING = (
    ('A number of shares is never below nothing: what is left of an order, what was sent, what a position covers, '
     'what stands outside. Of such a number "more than nothing" and "not nothing" are one reading, and so are '
     '"nothing" and "no more than nothing".', FINDINGS, (
         ('more(others)', 1, 'more -> not the same'),
         ('more(opening)', 1, 'more -> not the same'),
         ("more(v.numbers['unacknowledged'])", 1, 'more -> not the same'),
         ("more(v.numbers['sent'])", 1, 'more -> not the same'),
         ('more(covered)', 1, 'more -> not the same'),
         ("more(numbers['reducing']) and more(numbers['opening'])", 1, 'more -> not the same, in either'),
         ('more(cover(call.before.truth[order.conid], order.side))', 1, 'more -> not the same'),
         ('more(order.filled)', 1, 'more -> not the same'),
         ("same(v.numbers['sent'], 0.0)", 5, 'same -> no more than'),
         ("same(v.numbers['unacknowledged'], 0.0)", 2, 'same -> no more than'),
         ("same(v.numbers['opening'], 0.0)", 1, 'same -> no more than'),
         ('same(order.filled, 0.0)', 1, 'same -> no more than'))),
    ('One of the two is never more than the other, by what they are, so "the same" is "no less than" (or "no '
     'more than") and "more" is "not the same": what the position covers of a request is part of the request; '
     'what a call placed is part of what it sent; what can trade is part of what is working; and a truth value '
     'is 0 or 1.', FINDINGS, (
         ('same(covered, action.qty)', 1, 'same -> no less than'),
         ("same(numbers['placed'], numbers['sent'])", 1, 'same -> no less than'),
         ("same(v.numbers['placed'], v.numbers['sent'])", 1, 'same -> no less than'),
         ("same(numbers['working'], numbers['own'] + numbers['foreign'])", 1, 'same -> no more than'),
         ("more(_claimed_by_others(step), v.numbers['foreign'])", 1, 'more -> not the same'),
         ("same(v.numbers['final'], 1.0)", 1, 'same -> no less than'))),
    ('The predicate holds two numbers to each other in another of its conditions, so that where it goes on to '
     'use one of them the other may be read for it: what was placed for what was sent (they are required to be '
     'the same); what went out beyond the position for what the request opens (everything asked for went out); '
     'what the client was told, or was reported, for what is held (the call is one that began with those the '
     'same).', FINDINGS, (
         ("same(numbers['sent'], read[1])", 1, "['sent'] -> ['placed']"),
         ("same(v.numbers['sent'], max(0.0, v.numbers['cover'] - _claimed_by_others(step)))", 1,
          "['sent'] -> ['placed']"),
         ("more(v.numbers['sent'])", 1, "['sent'] -> ['placed']"),
         ("numbers['needed'] / numbers['beyond']", 1, "['beyond'] -> ['opening']"),
         ('cover(call.before.truth[call.action.conid], read[0])', 1, '.truth -> .told'),
         ('same(view.reported[conid], view.truth[conid])', 1, '.truth -> .told'),
         ('same(view.told[conid], view.truth[conid])', 1, '.truth -> .reported'))),
    ('A value that only has to be on one side of everything it is compared with: an instant before the first '
     'row of any audit trail; a rounding finer than the steps the gateway\'s clock moves in; a path that is not '
     'the specification\'s; a side that no question is about, and the instrument of a question about no side.',
     OBSERVE, (
         ('_LONG_AGO = dt.datetime(2000, 1, 1)', 1, 'any of the three numbers moved by one'),
         ('round(loop.time() - loop.start, 9)', 1, '9 -> 8, 9 -> 10'),
         ("getattr(loaded, '__file__', None) or '.'", 1, "'.' -> any other path"),
         ("def take(self, conid: int = 0, side: str = '') -> Observed:", 1, "0 -> 1, '' -> any word but a side"))),
    ('Two things that are never the same thing, so that "before" is "before or at": a gate question and a '
     'margin check are two entries of one record; a cancel and an order frame never carry one number (the '
     'gateway numbers both from one count); and a frame that says it is attached to an entry was not itself the '
     'frame that brought an order under the id it names.', OBSERVE, (
         ('if m < index', 1, '< -> <='),
         ('if each < before', 1, '< -> <='))),
)


def test_what_the_tests_do_not_notice_is_listed_and_is_still_what_the_modules_say():
    """The lists cannot outlive what they are about: every condition and every expression on
    them stands in its module, as written and as often as the list says. One that is
    reworded or removed takes its entry with it. (One that is ADDED to a module and that no
    test notices is not found here: it is found by running the measurement again, which is
    what a change to the three modules calls for.)"""
    for path, condition, why in NOT_NOTICED:
        assert path.read_text().count(condition) == 1 and len(why) > 100, condition
    for why, path, expressions in THE_SAME_THING:
        assert len(why) > 100
        for expression, times, changed in expressions:
            assert path.read_text().count(expression) == times and changed, (expression, path.read_text().count(
                expression))
