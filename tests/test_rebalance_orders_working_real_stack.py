"""A sleeve order that rests at the broker, on the real order stack: what is refused, and what is not.

Two things the rebalancer's own tests cannot show, because their broker is a fake behind its ports:

  * that the state `plan` and `propose` now refuse in (``ORDERS_WORKING``, BUG-09) is the state the
    REAL stack is in after `mmr approve` of a sleeve proposal: the order row the real order tracker
    keeps for an order IB is holding, read through the real ``execution_snapshot``, is a working order
    with a known fill of nothing - whatever status ib_async leaves on it (``PreSubmitted``, or
    ``ValidationError`` once IB has warned that the order waits for the open). This is the operator's
    paper check, with a scripted gateway at the socket;

  * that nothing else changes in that state. The refusal withholds a NEW batch of PENDING proposals -
    the whole batch, also one that holds nothing but a sale (`--sells-only` beside a resting BUY).
    An exit - `mmr close`, `mmr sell`, `mmr cancel`, `mmr approve` of a proposal that already exists,
    the very sale such a withheld batch would have proposed - reaches the broker exactly as it did,
    and the rebalancer itself writes nothing to the socket.

Everything between the command line and the frames ib_async writes is production code
(tests/rebalance_real_stack.py says what is scripted).
"""
from __future__ import annotations

import ast
import asyncio
import contextlib
import datetime as dt
import importlib.util
import io
import json
import sys
from pathlib import Path

import pytest

import trader
from rebalance_fakes import make_doc, write_targets
from rebalance_real_stack import PRICE, Stack, _SleeveGateway
from trader.rebalance.__main__ import main as rebalance_main
from trader.rebalance.fills import SleeveFillsStore
from trader.rebalance.plan import PositionLimits
from trader.rebalance.ports import Fill

pytestmark = pytest.mark.asyncio

RESTING = 100                      # the id ib_async gives the first order of the session


@contextlib.asynccontextmanager
async def a_sleeve_order_resting_at_the_broker(tmp_path, *, held: float = 100, warned: bool = False):
    """The account holds ``held`` AUDIT that the sleeve never bought. The sleeve's targets ask for 25:
    `propose` creates BUY 25 AUDIT, the operator approves it after the close, and IB holds the MARKET DAY
    order for the open."""
    stack = await Stack.start(tmp_path, held=held, target=25)
    try:
        code, _, err = await stack.rebalance('propose')
        assert code == 0, err
        assert stack.proposals() == [(1, 'PENDING', 'BUY', 25.0, 'AUDIT', [])]
        calls = await stack.mmr('approve', 1)
        assert [call.method for call in calls] == ['place_expressive_order']
        assert stack.sent() == ['BUY 25 AUDIT MKT DAY']
        assert stack.proposals() == [(1, 'EXECUTED', 'BUY', 25.0, 'AUDIT', [RESTING])]
        if warned:
            await stack.warns(RESTING)
        yield stack
    finally:
        stack.stop()


async def _refused(stack: Stack, command: str = 'plan') -> str:
    """`plan` / `propose` typed now: the refusal it prints. Nothing is created, nothing is sent."""
    proposals, mark = stack.proposals(), stack.mark()
    code, out, err = await stack.rebalance(command)
    assert (code, out) == (1, ''), (code, out, err)
    assert stack.proposals() == proposals and stack.sent(mark) == []
    return err


# ---------------------------------------------------------------------------
# The paper check, with a scripted gateway
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('warned, status', [(False, 'PreSubmitted'), (True, 'ValidationError')],
                         ids=['held: PreSubmitted', 'held and warned (IB 399): ValidationError'])
async def test_a_sleeve_order_held_for_the_open_refuses_plan_and_propose_until_it_fills_and_is_journaled(
        tmp_path, warned, status):
    async with a_sleeve_order_resting_at_the_broker(tmp_path, held=0, warned=warned) as stack:
        # What the runtime knows of the order: the real tracker's row, through the real snapshot.
        snapshot = await stack.call(stack.sdk.execution_snapshot, order_ids=[RESTING])
        assert [(row['orderId'], row['status'], row['filled'], row['fillQuantityKnown'], row['totalQuantity'])
                for row in snapshot['orders']] == [(RESTING, status, 0.0, True, 25.0)]
        assert snapshot['complete'] and snapshot['executions'] == []

        for command in ('plan', 'propose'):
            assert (await _refused(stack, command)).startswith(
                f'refused (ORDERS_WORKING): the broker has not reported 1 order(s) of sleeve s2p finished: '
                f'order {RESTING} (proposal #1, {status}, 0/25 filled). ')
        code, out, err = await stack.rebalance('status', '--json')
        assert code == 0 and json.loads(out)['journal']['detail'].startswith('ORDERS_WORKING: ')
        code, out, err = await stack.rebalance('reconcile', '--json')
        report = json.loads(out)
        assert code == 0 and report['inserted'] == 0
        assert [(row['order_id'], row['broker_status']) for row in report['working']] == [(RESTING, status)]

        # 09:30: the order fills. The journal is behind - said first - and after `reconcile` the sleeve
        # holds its target: there is nothing left to plan.
        await stack.fills(RESTING, 25)
        assert (await _refused(stack)).startswith('refused (UNRECONCILED_EXECUTIONS): ')
        code, out, err = await stack.rebalance('reconcile', '--json')
        assert code == 0 and json.loads(out)['inserted'] == 1 and json.loads(out)['working'] == []
        code, out, err = await stack.rebalance('plan', '--json')
        assert code == 0, err
        assert json.loads(out)['orders'] == [] and json.loads(out)['holdings_before'] == {'AUDIT': 25}
        assert stack.sent() == ['BUY 25 AUDIT MKT DAY']         # the one order the operator approved: no other


async def test_cancelling_the_resting_order_is_the_remedy_the_refusal_names(tmp_path):
    """`mmr cancel <order_id>`, then `reconcile`: the sleeve plans again, for the shares it still lacks."""
    async with a_sleeve_order_resting_at_the_broker(tmp_path, held=0) as stack:
        assert '`mmr cancel <order_id>`' in await _refused(stack)
        calls = await stack.mmr('cancel', RESTING)
        assert [(call.method, call['order_id']) for call in calls] == [('cancel_order', RESTING)]
        assert stack.sent() == ['BUY 25 AUDIT MKT DAY', f'cancel {RESTING}']
        code, out, err = await stack.rebalance('reconcile', '--json')
        assert code == 0 and json.loads(out)['working'] == []
        code, out, err = await stack.rebalance('plan', '--json')
        assert code == 0, err
        assert [(order['action'], order['quantity'], order['symbol']) for order in json.loads(out)['orders']] == [
            ('BUY', 25, 'AUDIT')]


async def test_a_cancel_the_broker_has_not_confirmed_still_holds_the_sleeve(tmp_path):
    """A cancel is a request until the broker answers: PendingCancel is not finished."""
    async with a_sleeve_order_resting_at_the_broker(tmp_path, held=0) as stack:
        stack.gateway.on_cancel = lambda order_id: stack.gateway.status(order_id, 'PendingCancel')
        await stack.mmr('cancel', RESTING)
        assert f'order {RESTING} (proposal #1, PendingCancel, 0/25 filled)' in await _refused(stack)
        await stack.says(RESTING, 'Cancelled')
        code, _, err = await stack.rebalance('plan')
        assert code == 0, err


# ---------------------------------------------------------------------------
# Exits, in the very state the refusal is raised in
# ---------------------------------------------------------------------------

EXITS = {
    'mmr close': (['close', 'AUDIT', '--yes'], ['SELL 100 AUDIT MKT DAY']),
    'mmr close, a part': (['close', 'AUDIT', '--quantity', '40', '--yes'], ['SELL 40 AUDIT MKT DAY']),
    'mmr sell at market': (['sell', 'AUDIT', '--market', '--quantity', '100'], ['SELL 100 AUDIT MKT DAY']),
    'mmr sell at a limit': (['sell', 'AUDIT', '--limit', '11', '--quantity', '30'],
                            ['SELL 30 AUDIT LMT DAY limit 11']),
}


@pytest.mark.parametrize('typed', sorted(EXITS))
async def test_an_exit_typed_while_the_sleeve_is_held_reaches_the_broker_as_typed(tmp_path, typed):
    """The account holds 100 AUDIT; the sleeve's BUY 25 rests at the broker and `plan` refuses. The
    operator's exit is one order on the wire, for the quantity typed, and the resting order is not
    touched: no cancel is sent."""
    argv, expected = EXITS[typed]
    async with a_sleeve_order_resting_at_the_broker(tmp_path, held=100) as stack:
        assert 'ORDERS_WORKING' in await _refused(stack)
        mark = stack.mark()
        calls = await stack.mmr(*argv)
        assert [call.method for call in calls] == ['place_order_simple']
        assert stack.sent(mark) == expected
        (_, request), = stack.frames(mark)
        assert (request.order.account, request.contract.conId, request.order.transmit) == (
            stack.trader.ib_account, 100, True)
        assert 'ORDERS_WORKING' in await _refused(stack)        # ... and the sleeve is still held
        assert stack.sent(mark) == expected


async def test_an_exit_proposal_that_already_exists_is_approved_while_the_sleeve_is_held(tmp_path):
    """`mmr approve <id>` of a proposal created before - here the way out the operator has while a sleeve
    order is stuck: a SELL proposed by hand into the sleeve's group."""
    stack = await Stack.start(tmp_path, held=100, target=25)
    try:
        assert (await stack.rebalance('propose'))[0] == 0                                   # 1: BUY 25, the sleeve's
        await stack.mmr('propose', 'AUDIT', 'SELL', '--market', '--quantity', '10', '--group', 'sleeve_s2p')
        assert [row[:5] for row in stack.proposals()] == [(1, 'PENDING', 'BUY', 25.0, 'AUDIT'),
                                                          (2, 'PENDING', 'SELL', 10.0, 'AUDIT')]
        await stack.mmr('approve', 1)
        assert 'ORDERS_WORKING' in await _refused(stack)
        mark = stack.mark()
        calls = await stack.mmr('approve', 2)
        assert [(call.method, call['action'], call['quantity'], call['proposal_id']) for call in calls] == [
            ('place_expressive_order', 'SELL', 10.0, 2)]
        assert stack.sent(mark) == ['SELL 10 AUDIT MKT DAY']
        assert stack.proposals()[1][:2] == (2, 'EXECUTED')
    finally:
        stack.stop()


@pytest.mark.parametrize('by_hand', ['mmr sell', 'mmr propose into the group, then mmr approve'])
async def test_the_sale_a_withheld_sells_only_batch_would_have_proposed_goes_out_when_typed_by_hand(
        tmp_path, by_hand):
    """The reach of the refusal, and where it stops. The sleeve owns 100 AUDIT (its journal holds them,
    and so does the account) and its targets ask for 25; a BUY 5 the operator tagged into the sleeve's
    group rests at the broker. `propose --sells-only` would make SELL 75 of that: a batch that repeats
    nothing that is working, which the code before the working-order check proposed, and which is now
    withheld with every other batch. The SALE is not withheld: typed by hand - either way the operator
    has - it is one order on the wire for the 75 shares, and the resting BUY is not touched."""
    stack = await Stack.start(tmp_path, held=100, target=25)
    try:
        SleeveFillsStore(stack.duckdb_path).record([Fill(                  # last month's purchase, journaled
            sleeve='s2p', ticker='AUDIT', trade_date=dt.date(2026, 9, 1), quantity=100.0, price=PRICE,
            commission=None, exec_id='0000e.1.01', order_id='1', proposal_id=0,
            recorded_at=dt.datetime(2026, 9, 1, 21, 0, tzinfo=dt.timezone.utc))])
        await stack.mmr('propose', 'AUDIT', 'BUY', '--market', '--quantity', '5', '--group', 'sleeve_s2p')
        await stack.mmr('approve', 1)
        assert stack.sent() == ['BUY 5 AUDIT MKT DAY']
        assert stack.proposals() == [(1, 'EXECUTED', 'BUY', 5.0, 'AUDIT', [RESTING])]

        mark = stack.mark()
        code, out, err = await stack.rebalance('propose', '--sells-only')
        assert (code, out) == (1, '')
        assert err.startswith('refused (ORDERS_WORKING): the broker has not reported 1 order(s) of sleeve s2p '
                              f'finished: order {RESTING} (proposal #1, PreSubmitted, 0/5 filled). ')
        assert stack.proposals() == [(1, 'EXECUTED', 'BUY', 5.0, 'AUDIT', [RESTING])] and stack.sent(mark) == []

        if by_hand == 'mmr sell':
            calls = await stack.mmr('sell', 'AUDIT', '--market', '--quantity', '75')
            assert [call.method for call in calls] == ['place_order_simple']
        else:
            await stack.mmr('propose', 'AUDIT', 'SELL', '--market', '--quantity', '75', '--group', 'sleeve_s2p')
            calls = await stack.mmr('approve', 2)
            assert [(call.method, call['action'], call['quantity'], call['proposal_id']) for call in calls] == [
                ('place_expressive_order', 'SELL', 75.0, 2)]
        assert stack.sent(mark) == ['SELL 75 AUDIT MKT DAY']                # the sale, and no cancel of the BUY
        (_, request), = stack.frames(mark)
        assert (request.order.account, request.contract.conId, request.order.transmit) == (
            stack.trader.ib_account, 100, True)
    finally:
        stack.stop()


async def test_the_rebalancer_sends_nothing_to_the_broker_whatever_it_answers(tmp_path):
    """plan, propose, status and reconcile, before and after the order is resting, journaled or not:
    the only order frames on the socket are the operator's."""
    stack = await Stack.start(tmp_path, held=100, target=25)
    try:
        for command in ('plan', 'status', 'reconcile', 'propose'):
            await stack.rebalance(command)
        assert stack.sent() == []
        await stack.mmr('approve', 1)
        for command in ('plan', 'propose', 'status', 'reconcile'):
            await stack.rebalance(command)
        await stack.fills(RESTING, 25)
        for command in ('plan', 'propose', 'status', 'reconcile', 'plan', 'propose', 'status'):
            await stack.rebalance(command)
        assert stack.sent() == ['BUY 25 AUDIT MKT DAY']
    finally:
        stack.stop()


async def test_no_module_of_the_trading_stack_imports_the_rebalancer():
    """The structural half of the same statement. What the rebalancer refuses is its own to refuse:
    nothing under ``trader/`` outside the package imports it, so no order path can reach the check."""
    package = Path(trader.__file__).resolve().parent
    importers = []
    for path in sorted(package.rglob('*.py')):
        if path.relative_to(package).parts[0] == 'rebalance':
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                names = [node.module or ''] + [f'{node.module}.{alias.name}' for alias in node.names]
            else:
                continue
            if any(name == 'trader.rebalance' or name.startswith('trader.rebalance.') for name in names):
                importers.append(str(path.relative_to(package)))
    assert importers == []


# ---------------------------------------------------------------------------
# The nightly job
# ---------------------------------------------------------------------------

def _upkeep():
    """scripts/sleeve_upkeep.py as a module (it is a script: not importable by name)."""
    if 'sleeve_upkeep' not in sys.modules:
        spec = importlib.util.spec_from_file_location(
            'sleeve_upkeep', Path(__file__).resolve().parent.parent / 'scripts' / 'sleeve_upkeep.py')
        module = importlib.util.module_from_spec(spec)
        sys.modules['sleeve_upkeep'] = module               # dataclasses resolve their module by name
        spec.loader.exec_module(module)
    return sys.modules['sleeve_upkeep']


async def test_the_nightly_jobs_monthly_dry_run_fails_while_a_sleeve_order_rests(tmp_path, monkeypatch):
    """On a month's first session `sleeve_upkeep` ends with `python -m trader.rebalance plan --sleeve S` and
    saves what it prints for the operator to review. While an order of the sleeve rests at the broker that
    step exits 1: the job reports it FAILED with the refusal, saves no plan, and is not OK."""
    upkeep = _upkeep()
    async with a_sleeve_order_resting_at_the_broker(tmp_path, held=0) as stack:
        targets_dir = tmp_path / 'by-sleeve'
        write_targets(targets_dir, make_doc(weights={'AUDIT': 25 * PRICE / 10_000.0}), sleeve_dir=True)
        monkeypatch.setenv('MMR_TARGETS_DIR', str(targets_dir))
        steps = upkeep.plan_steps(dt.date(2026, 9, 29), ['s2p'], targets_dir, first_of_month=True, skip_bars=True,
                                  reports_dir=tmp_path / 'reports')
        (dry_run,) = [step for step in steps if step.name == 'plan']
        assert list(dry_run.argv[1:]) == ['-m', 'trader.rebalance', 'plan', '--sleeve', 's2p'] and steps[-1] is dry_run

        def run(step):                                       # the job's subprocess, in this process
            out = io.StringIO()
            with contextlib.redirect_stderr(out):            # the job reads stdout and stderr as one stream
                code = rebalance_main(list(step.argv[3:]), limits=PositionLimits(), out=out,
                                      gateway_factory=lambda: _SleeveGateway(stack.sdk, {'AUDIT': PRICE}))
            return code, out.getvalue()

        outcomes = await asyncio.to_thread(upkeep.run_steps, [dry_run], run)
        ok, lines = upkeep.summarise(outcomes)
        assert not ok and outcomes[0].returncode == 1
        assert lines[0] == 'FAILED  plan [s2p] (exit 1):'
        assert lines[1].startswith('    refused (ORDERS_WORKING): the broker has not reported 1 order(s) of sleeve s2p '
                                   f'finished: order {RESTING} (proposal #1, PreSubmitted, 0/25 filled). ')
        assert len(lines) == 2 and not dry_run.save_output_to.exists()
        assert stack.sent() == ['BUY 25 AUDIT MKT DAY']
