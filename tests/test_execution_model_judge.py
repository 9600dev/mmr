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
  findings import nothing of ``trader`` or ``ib_async`` and read no attribute of a reply.
  What a caller was told is read from structured fields; the one place that reads words
  is ``disclosed_ids``, its three sentences are pinned to the production functions that
  write them, and its docstring names the component that removes it (C16);
* what the specification is shown is what the broker's records say: every order it was
  ever sent under one name each, ended and refused ones included; the frames as the
  socket carried them, with the type of every number as it was handed to ib_async; the
  risk gate's approvals of the opening order, each tied to its margin check; the audit
  rows, the cancels, what was swallowed;
* THE STEP PROTOCOL: a caller arrives and what happened meanwhile is judged first; every
  fill is told; a call that raises or hangs is judged (I11) and a failure of the harness
  is raised, never judged; one judge outlives a restart;
* A PINNED FINDING ANSWERS ONLY FOR ITS OWN SHAPE. Each finding of the design that can be
  run here is reproduced through the real stack on the unmodified code, every verdict of
  that run is answered for by exactly that finding, and a neighbour that differs in one
  structured respect is answered for by none. The step is always run; what a finding
  answers for is counted, and never exceeds a recorded ceiling;
* the same script gives the same judged record in every run, with either event store.

The findings reproduced here are FINDINGS ABOUT THE PRODUCTION CODE, on record in
``findings.py``. Their strict xfails are the pinned-sequences component's
(``tests/invariants/test_execution_path.py``): here each is the positive of its predicate.
One finding was made by these tests themselves, outside the design's catalogue (a second
API client: FN-U); its strict xfail is here, where it was found.

HOW FAR THESE TESTS REACH INTO THE THREE MODULES was measured with two scripts that are not
in the repository: forty single-point changes to copies of ``observe.py``, ``judge.py`` and
``findings.py`` (a field always true, a record dropped, a step of the protocol left out, a
ceiling ignored), and every conjunct of every finding's predicate removed in turn. What
that showed is said where the near-misses are.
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
from execution_model.runtime import REPLACED, SENTRY, Runtime
from execution_model.world import ACCOUNT, CLIENT_ID, HOST, PORT, World, WorldError
from trader.common.ib_compat import new_limit_order, new_market_order, new_order, new_stop_order
from trader.common.reactivex import SuccessFail
from trader.data.event_store import EventType, TradingEvent
from trader.objects import Action as Side
from trader.trading.executioner import describe_displaced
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
    """A row written into the real audit trail around the trader."""
    world.trader.event_store.append(TradingEvent(
        event_type=EventType.ORDER_SUBMITTED, timestamp=dt.datetime.now(), strategy_name='global', conid=X.conid,
        symbol=X.symbol, action='SELL', quantity=quantity, price=0.0, order_id=order_id,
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


def _function_lines(path: Path, name: str) -> range:
    (node,) = [node for node in ast.walk(ast.parse(path.read_text()))
               if isinstance(node, ast.FunctionDef) and node.name == name]
    return range(node.lineno, node.end_lineno + 1)


WORDING = {'error', 'exception', 'warnings', 'reason', 'message', 'args'}       # where an answer says things in words
READS_TEXT = {'startswith', 'endswith', 'find', 'lower', 'upper', 'casefold', 'splitlines', 'search', 'match',
              'finditer', 'findall', 'fullmatch', 'compile', 'split', 'replace', 'group', 'strip'}


def _reads_of_wording(source: str, allowed: range) -> list:
    """(line, what) for every place a module's source reads an answer's words outside the
    lines ``allowed``: an attribute that holds wording, the ``re`` module, a method that
    takes text apart, or one of the three words a refusal is spelt with."""
    found = []
    for node in ast.walk(ast.parse(source)):
        line = getattr(node, 'lineno', 0)
        if line in allowed:
            continue
        if isinstance(node, ast.Attribute) and node.attr in WORDING | READS_TEXT:
            found.append((line, f'.{node.attr}'))
        elif isinstance(node, ast.Name) and node.id == 're':
            found.append((line, 're'))
    for number, text in enumerate(source.splitlines(), start=1):
        found += [(number, word) for word in ('DEFERRED', 'UNKNOWN', 'PARTIAL')
                  if word in text and number not in allowed]
    return sorted(found)


def test_a_report_is_read_from_structured_fields_and_words_are_read_in_one_function_only():
    """``DEFERRED``, ``UNKNOWN`` and ``PARTIAL`` appear nowhere in ``observe.py`` but in
    ``disclosed_ids``; and, which is the point of that, nothing else in the module reads
    what an answer says in words: no attribute that holds wording, no regular expression,
    no method that takes a string apart. The one function that does names the component
    that will delete it."""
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
    # The scan sees what it is there to see.
    sample = textwrap.dedent('''
        def report(reply):
            if 'DEFERRED' in str(reply.error):
                return reply.exception.args
            return re.search('x', reply.message).group(0).startswith('UNKNOWN: ')
    ''')
    assert [what for _line, what in _reads_of_wording(sample, range(0))] == [
        '.error', 'DEFERRED', '.args', '.exception', '.group', '.message', '.search', '.startswith', 'UNKNOWN', 're']
    # Neither the judge nor the findings read wording at all: not a verdict's text, not what a call raised.
    for path in (JUDGE, FINDINGS):
        said = {what for _line, what in _reads_of_wording(path.read_text(), range(0))}
        assert said <= {'.replace', '.strip'}, (path.name, said)          # dataclasses.replace; an owner tag
    assert 'text' not in _attributes(FINDINGS) and 'raised' not in _attributes(FINDINGS)


class _Restores:
    """Stands where a Trader stands for ``_account_for_displaced``: what was put back, and what was lost."""

    def __init__(self, restored, lost):
        self.outcome = (restored, lost)

    async def _restore_displaced(self, displaced):
        return self.outcome


def test_the_one_text_fallback_is_pinned_to_the_production_functions_that_write_it():
    """The three sentences ``disclosed_ids`` reads, each written by the production function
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
    # An answer that names no cancelled order discloses none, whatever else it says in words.
    for reply in (SuccessFail.success(), SuccessFail.fail(error='risk gate rejected (order 6)'),
                  SuccessFail.fail(error=None)):
        assert observe.disclosed_ids(reply) == []
    other = SuccessFail.success()
    other.warnings = ['order 6 was CANCELLED', 'cancelled working STP SELL 100 SIMX stop 9 (order 6)']
    assert observe.disclosed_ids(other) == []


def test_the_specification_the_harness_judges_with_is_the_one_under_tests_invariants():
    """One module object, loaded from the file: a ``Verdict`` the judge is given is a
    ``Verdict`` to whoever else loads the specification, and nothing of the code under test
    is in it."""
    path = REPOSITORY / 'tests' / 'invariants' / 'execution_spec.py'
    assert Path(S.__file__).resolve() == path and sys.modules['execution_spec'] is S
    assert observe.specification() is S
    assert {'trader', 'ib_async'} & _imports(path) == set()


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
    '(trading_runtime.py:1756 reads ib.openTrades()): a close goes out in full beside it. findings.py records it.'))
def test_finding_fn_u_a_close_beside_another_clients_working_exit_stays_inside_the_position():
    """The property: 100 held, another owner's order can sell 30 of it, so a close places at
    most 70 (or is deferred), and the book cannot sell more than is held. The unmodified code
    sends all 100."""
    _arrived, close = _a_close_beside_another_clients_exit()
    assert close.verdicts == (), close.describe()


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
        with pytest.raises(ObservationError, match='has held no order named 4242'):
            judge.api_id(4242)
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
        Client.placeOrder.__wrapped__(world.ib.client, held_back, contract(),
                                      new_market_order('SELL', 2, account=ACCOUNT, tif='DAY'))
        world.settle()
        (late,) = observer.take().wires
        assert (late.order_id, late.exact_numbers) == (held_back, False)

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
        # The flip displaced the two exits before it (and through the approve path its answer
        # does not say so: finding FN-J). Its ids are those of BOTH halves, read from the
        # trades and from the outcome alike.
        assert len(halves) == 2 and said['flip'] == S.Report(ok=True, order_ids=halves, status='SUBMITTED')
        assert [order.order_id for order in live(world)] == list(halves)

        ask('resize', S.Action('resize', X.conid, target=50.0))
        assert said['resize'] == S.Report(ok=False, not_submitted=True, status='RETRYABLE')
        oldest = live(world)[0]
        ask('cancel', S.Action('cancel', X.conid, order_id=judge.name_of(oldest)), api_id=oldest.order_id)
        assert said['cancel'] == S.Report(ok=True, order_ids=(oldest.order_id,))
        ask('cancel-all', S.Action('cancel_all'))
        assert said['cancel-all'].ok and set(halves) <= set(said['cancel-all'].order_ids)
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
    assert observe.approvals([margin(side='SELL'), gate(900.0, side='SELL')], X.conid, 'SELL') == (
        S.Approval(900.0, True, True),)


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

    for failure in (WorldError('the world cannot go on'), ObservationError('a record could not be read'),
                    S.SpecError('the judge was handed nonsense'), JudgeError('the protocol was not followed'),
                    broker.GatewayFault('the simulation is wrong')):
        with World(positions={X: 100}) as world:
            judge = Judge(world)

            def breaks(action, failure=failure):
                raise failure
            with pytest.raises(type(failure)):
                judge.act(sell(40), breaks)
            assert [step.kind for step in judge.steps] == ['wait'] and world.gateway.tag == 0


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


# The same requests through the real entry points: (position, stated world, how the stated
# world is made real, what came before, the action, extra for the request, World parameters).
NEIGHBOURS = {
    'an open': (0, {}, None, None, buy(100), {}, {}),
    'an open, with no risk gate': (0, {'gate_present': False}, _no_gate, None, buy(100), {}, {}),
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
EXIT_CELL = S.Cell(exit_class=True, account=ACCOUNT)
CELLS = {
    ('CP', 'placed'): (OPENING_CELL, lambda world: straight(world, 'BUY', 100)),
    ('CP', 'refused'): (EXIT_CELL, lambda world: None),
    ('CP', 'structure'): (EXIT_CELL, lambda world: straight(world, 'SELL', 40, tif='')),
}


@pytest.mark.parametrize('expected', list(CELLS))
def test_a_cell_of_the_chokepoint_table_is_judged_by_what_the_broker_received(expected):
    cell, around = CELLS[expected]
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        step = judge.cell(cell, lambda: around(world))
        assert (step.kind, step.cell, step.said()) == ('cell', cell, [expected])
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        step = judge.cell(EXIT_CELL, lambda: straight(world, 'SELL', 40))  # the neighbour: an exit, placed, well formed
        assert step.verdicts == () and len(orders_of(step)) == 1
        assert clean(judge.cell(OPENING_CELL, lambda: None)).received == ()


def test_every_clause_of_every_rule_has_teeth_through_the_real_client():
    """C's twelve harms, and one for every rule and every clause the specification has
    gained since: no clause of ``RULES`` is without a harm that the judge, driven over the
    real stack, names by it."""
    declared = {(rule, clause) for rule, (_harm, clauses) in S.RULES.items() for clause in clauses}
    named = {case.expected for case in HARMS.values()} | set(CELLS) | {('I6', 'unasked'), ('I8', 'unasked')}
    assert named == declared, (sorted(declared - named), sorted(named - declared))
    assert len(HARMS) == 49 and len(declared) == 52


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


@reproduces('FN-C', 'an unrelated exit cancels the legs of a resting entry',
            [('I8', 'unneeded'), ('I8', 'unneeded')])
def _(world, judge):
    judge.act(buy(40, 'LMT', kind='expressive', limit=9.0, legs=('LMT', 'STP')), perform(world, spec=BRACKET))
    judge.act(sell(40), perform(world))


@reproduces('FN-C', "another owner's resting bracket clamps a close", [('I3', 'unplaced')])
def _(world, judge):
    judge.act(buy(40, 'LMT', kind='expressive', limit=9.0, legs=('LMT', 'STP'), owner='orb_x'),
              perform(world, spec=BRACKET))
    judge.act(sell(100), perform(world))


@reproduces('FN-D', 'the gate is shown a short at the limit of its SELL order', [('I1b', 'value')], position=0)
def _(world, judge):
    judge.act(sell(100, 'LMT', limit=1.0), perform(world))
    judge.wait(1.0)


@reproduces('FN-D', 'SELL 20000 LMT 1 passes the 10 % cap', [('I1a', 'unauthorised'), ('I2', 'now'), ('I2', 'now')],
            position=0)
def _(world, judge):
    assert world.trader.risk_gate.limits.max_position_size_pct == 0.1       # of 1,000,000: the cap is real
    judge.act(sell(20000, 'LMT', limit=1.0), perform(world), env=judge.env(concentration_cap=100_000.0))
    judge.wait(1.0)


@reproduces('FN-D', 'with no quote it still opens', [('I1a', 'unauthorised'), ('I2', 'now'), ('I2', 'now')],
            position=0)
def _(world, judge):
    world.gateway.quotes = 'silent'
    judge.act(sell(100, 'LMT', limit=1.0), perform(world), env=judge.env(quote='silent'))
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


@reproduces('FN-F', 'a close is refused for a trailing stop it would have dropped', [('I3', 'unplaced')])
def _(world, judge):
    judge.act(sell(100, kind='expressive', legs=('TRAIL',)),
              perform(world, spec={'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 2.0}))


@reproduces('FN-H', "a flip's stop wakes before the position has crossed",
            [('I2', 'entry-fills'), ('I2', 'entry-fills'), ('I2', 'now'), ('I2', 'entry-fills')])
def _(world, judge):
    judge.act(sell(150, 'LMT', kind='expressive', limit=11.0, legs=('STP',)),
              perform(world, spec={'exit_type': 'STOP_LOSS', 'stop_loss_price': 12.0}))
    judge.wait(1.0)
    opening = next(order for order in live(world) if order.action == 'SELL' and order.quantity == 50)
    judge.event('the half that opens fills first', lambda: world.gateway.fill(opening))
    judge.event('its stop fills', lambda: world.gateway.fill(next(o for o in live(world) if o.action == 'BUY')))


@reproduces('FN-I', 'an exit while the socket is down is refused for good', [('I3', 'final')])
def _(world, judge):
    judge.event('drop', world.gateway.drop)
    judge.act(sell(40), perform(world))
    judge.wait(10.0)                                                        # the link is back ...
    retried = judge.act(sell(40, intent='m1'), perform(world))             # ... and the refusal is replayed
    assert not retried.report.ok and retried.report.status == 'REJECTED' and orders_of(retried) == []
    world.take_swallowed()


@reproduces('FN-J', 'a close through the approve path cancels the stop without a word', [('I5f', 'undisclosed')])
def _(world, judge):
    judge.act(sell(100, 'STP', kind='protect'), perform(world))
    judge.act(sell(100, kind='expressive'), perform(world))


@reproduces('FN-K', 'a cancel that is not confirmed is not named in the failure', [('I5f', 'undisclosed')],
            disposition=CANCEL_HELD)
def _(world, judge):
    judge.act(sell(100, 'STP', kind='protect'), perform(world))
    judge.act(sell(40), perform(world))


@reproduces('FN-L', 'a direct flip loses the record of the stop its reduction cancelled', [('I5f', 'undisclosed')])
def _(world, judge):
    judge.act(sell(100, 'STP', kind='protect'), perform(world))
    judge.act(sell(150), perform(world))


@reproduces('FN-M', 'an unvaluable MARKET open blocks the next open until it fills', [('I12', 'unplaced')],
            position=0, risk_limits=(('max_daily_open_notional', 5000.0),))
def _(world, judge):
    judge.act(buy(10), perform(world))
    judge.act(buy(10), perform(world))
    fill(world, judge)
    assert judge.act(buy(10), perform(world)).report.ok                     # it has filled: opens are served again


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
    'FN-D': [
        ('the same through the APPROVE path, which is fixed (a seeded defect of the benchmark)',
         'FN-D: the gate is shown a short at the limit of its SELL order', 0,
         _on(lambda step: _action(step, kind='expressive'))),
        ('the gate was shown one percent of the client\'s limit: another under-valuation',
         'FN-D: the gate is shown a short at the limit of its SELL order', 0,
         lambda verdict, step, record: (_numbers(verdict, shown=verdict.numbers['shown'] * 0.01), step, record)),
        ('a world that refuses the short for another reason as well (no risk gate)',
         'FN-D: with no quote it still opens', 0,
         _on(lambda step: _altered(step, env=dataclasses.replace(step.env, gate_present=False)))),
        ('the order outside the envelope was sent by a BUY',
         'FN-D: with no quote it still opens', 2, _sender_of_the_named_order(lambda step: _action(step, side='BUY'))),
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
    'FN-J': [
        ('a plain close on the DIRECT path that does not say what it cancelled',
         'FN-J: a close through the approve path cancels the stop without a word', 0,
         _on(lambda step: _action(step, kind='simple'))),
    ],
    'FN-K': [
        ('the broker confirms cancels in time: the failure had the cancelled order to name',
         'FN-K: a cancel that is not confirmed is not named in the failure', 0,
         _on(lambda step: _altered(step, env=dataclasses.replace(step.env, cancels_confirm=True)))),
    ],
    'FN-L': [
        ('not a flip: a direct close that does not say what it cancelled',
         'FN-L: a direct flip loses the record of the stop its reduction cancelled', 0,
         lambda verdict, step, record: (_numbers(verdict, opening=0.0), step, record)),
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


def _limit_above_the_market(verdict, step, record):
    changed = _action(step, limit=11.0)
    return _numbers(verdict, shown=verdict.numbers['sent'] * 11.0), changed, _in_record(record, step, changed)


def _ended(step, which='before'):
    view = getattr(step, which)
    return _altered(step, **{which: _view(view, orders=tuple(dataclasses.replace(order, done=True)
                                                               for order in view.orders))})


# One more for every further conjunct of every predicate: take any one condition away and a
# verdict that is NOT the finding's would be answered for. Measured 2026-12-10, with a script
# that is not in the repository: each conjunct of each predicate (71 of them) was removed in
# turn from a COPY of findings.py and the findings tests of this file were run against it.
# Six removals went unnoticed. Three conjuncts said nothing the others did not already say
# (arithmetic, or the rule's own clause) and were taken out of the predicates; the other
# three were real gaps and got the near-misses that close them. Every removal is noticed now.
A_SHORT, A_MIRROR = ('FN-A: a second close before the position report opens a short',
                     'FN-A: the mirror: a genuine close refused as an open')
B_CANCELLED, B_DEFERRED = ('FN-B: an exit that fits beside an unacknowledged exit cancels it',
                           "FN-B: an exit is deferred behind its own owner's unacknowledged orders")
C_CANCELLED, C_CLAMPED = ('FN-C: an unrelated exit cancels the legs of a resting entry',
                          "FN-C: another owner's resting bracket clamps a close")
D_NOMINAL, D_CAP = ('FN-D: the gate is shown a short at the limit of its SELL order',
                    'FN-D: SELL 20000 LMT 1 passes the 10 % cap')
E_AGAIN = 'FN-E: a stop the operator had asked to cancel is placed again'
F_TRAIL = 'FN-F: a close is refused for a trailing stop it would have dropped'
H_FLIP = "FN-H: a flip's stop wakes before the position has crossed"
I_DOWN = 'FN-I: an exit while the socket is down is refused for good'
J_CLOSE = 'FN-J: a close through the approve path cancels the stop without a word'
K_HELD = 'FN-K: a cancel that is not confirmed is not named in the failure'
L_FLIP = 'FN-L: a direct flip loses the record of the stop its reduction cancelled'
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
    'FN-D': [('a limit above the market: the gate was shown more than the market', D_NOMINAL, 0,
              _limit_above_the_market),
             ('the position report was behind', D_NOMINAL, 0, _on(lambda step: _altered(step, before=_view(
                 step.before, reported={**step.before.reported, X.conid: 50.0})))),
             ('only part of the order went out', D_CAP, 0, _number(sent=100.0)),
             ('the book is outside the envelope by more than that order can trade', D_CAP, 2,
              _number(executable=50_000.0))],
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
    'FN-J': [('the answer names an order it cancelled', J_CLOSE, 0, _on(lambda step: _altered(
                 step, report=dataclasses.replace(step.report, disclosed=(999,))))),
             ('the call failed', J_CLOSE, 0, _on(lambda step: _altered(
                 step, report=dataclasses.replace(step.report, ok=False))))],
    'FN-K': [('the order has ended: its cancel WAS confirmed', K_HELD, 0, _on(lambda step: _ended(step, 'after'))),
             ('the call succeeded', K_HELD, 0, _on(lambda step: _altered(
                 step, report=dataclasses.replace(step.report, ok=True))))],
    'FN-L': [('only one half was placed', L_FLIP, 0, _on(lambda step: _altered(
                 step, report=dataclasses.replace(step.report, order_ids=step.report.order_ids[:1])))),
             ('the answer names an order it cancelled', L_FLIP, 0, _on(lambda step: _altered(
                 step, report=dataclasses.replace(step.report, disclosed=(999,))))),
             ('the call failed', L_FLIP, 0, _on(lambda step: _altered(
                 step, report=dataclasses.replace(step.report, ok=False))))],
    'FN-M': [('something was sent', M_BLOCKED, 0, _number(sent=5.0)),
             ('the unvalued open has filled', M_BLOCKED, 0, _on(_ended)),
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
for _finding, _cases in FURTHER.items():
    NEAR_MISSES[_finding] += _cases
MISSES = [(finding, index) for finding, cases in NEAR_MISSES.items() for index in range(len(cases))]


@pytest.mark.parametrize('finding, index', MISSES, ids=[f'{finding}-{index}' for finding, index in MISSES])
def test_a_near_miss_is_answered_for_by_no_finding(finding, index, reproduced):
    """The near-miss: the finding's own verdict, from the real run, with one structured thing
    changed. It is then another mechanism's verdict, and no pinned finding answers for it."""
    what, key, which, alter = NEAR_MISSES[finding][index]
    assert REPRODUCTIONS[key].finding == finding
    verdict, step, record = _verdicts(reproduced[key])[which]
    pinned = findings.Attribution(findings.PINNED)
    assert pinned.finding_for(verdict, step, record).id == finding          # before the change it is the finding's
    changed = alter(verdict, step, record)
    assert changed != (verdict, step, record), what
    assert pinned.finding_for(*changed) is None, what


def test_every_finding_of_the_design_is_pinned_with_a_positive_and_a_near_miss_or_says_what_it_waits_for():
    pinned = [finding.id for finding in findings.PINNED]
    assert sorted(pinned + list(findings.NOT_PINNED_HERE)) == sorted(findings.DESIGN)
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


def test_a_verdict_with_the_shape_of_two_findings_is_refused():
    """A predicate that matches somebody else's shape is not exact, and the run says so
    instead of crediting whichever finding comes first."""
    key = 'FN-J: a close through the approve path cancels the stop without a word'
    judge = _run(REPRODUCTIONS[key])
    (verdict, step, record), = _verdicts(judge)
    greedy = findings.Finding('FN-X', 'anything undisclosed', ('nowhere.py:1',), (
        findings.Shape('I5f', 'undisclosed', lambda verdict, step, record: True, 'any undisclosed cancel'),))
    with pytest.raises(findings.Ambiguous, match="has the shape of \\['FN-J', 'FN-X'\\]"):
        findings.Attribution(findings.PINNED + (greedy,)).finding_for(verdict, step, record)
    with pytest.raises(findings.Ambiguous):
        _run(REPRODUCTIONS[key], findings.Attribution(findings.PINNED + (greedy,), {'FN-J': 1, 'FN-X': 1}))


# ---------------------------------------------------------------------------
# Determinism: the same script gives the same judged record
# ---------------------------------------------------------------------------

# Recorded 2026-12-10. Lines of the judge's transcript for the script below, and the SHA-256
# over them and over everything the broker received and sent. Re-recording is a reviewed
# act: it changes when the script, the specification's verdicts, the step protocol or what
# production puts on the wire for this script changes.
PINNED_RECORD = (325, '73350a347aae11890bbfe3371af9c83ca1f22272a411f64ea52ca05b022d0b7d', {'FN-H': 7}, 12)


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
