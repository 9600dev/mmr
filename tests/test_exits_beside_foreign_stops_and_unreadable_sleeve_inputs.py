"""No exit is refused, resized, delayed or cancelled in the states fix unit C4 newly refuses or reports.

The unit changed four read paths:

* ``reconciliation.reconcile`` / ``Trader.reconcile_with_broker`` no longer count ANOTHER account's
  stop on the same instrument as protection for a position of the pinned account (BUG-138): the
  report gains ``unprotected_position``;
* the rebalancer's planner refuses a plan (``UNPRICEABLE``) when a name's price is 1e300 or more,
  ib_async's unset sentinel included (BUG-136);
* the rebalancer's adapter hands a vouched-for fill quantity that is not a number on as one, so
  ``reconcile`` refuses ``EXECUTIONS_INCOMPLETE`` instead of resolving the order as unfilled
  (BUG-137);
* the paper ledger's D13 check refuses a broker size of NaN or an infinity (BUG-128).

None of them is on a path an order takes, and this file is that sentence measured.

PART 1 - the nineteen exits of tests/test_exits_after_refused_publication.py (a plain and a partial
close, a cover and a partial cover, closes beside the caller's own working stop, both directions of
a position-crossing order - its reduction half -, an executor's close and its time exit beside its
own stop, the direct path with and without a limit, a currency, a future, an option, a protective
stop, a resize trim, a GTC limit) on the real stack of tests/test_exits_beside_reconcile.py, each
placed between two reconciles that read another account's exit-side stop on EVERY holding - the
state BUG-138 newly reports. What the gateway received is compared with a trader nobody reconciled,
in every field of every order frame, in the cancels, the replies and what was asked of market
data. Then a STRATEGY's close through the real AutoExecutor, propose / approve and handler, beside
the same reconcile, against a second stack in which nothing was reconciled.

PART 2 - the rebalancer's world of tests/test_rebalance_wrong_sleeve_exits.py (its command line and
``SdkGateway``, ``MMR.propose`` / ``approve`` and, behind the RPC seam, the real handler, Trader,
chokepoint, reduction coordination and intent journal): a sleeve's SELL proposals and the operator's
working stop, with a refused ``propose`` (the sentinel price), a refused ``reconcile`` (the
unreadable fill) and the ledger's refusal in between - and what then reaches the broker when the
SELLs are approved, against a world in which nothing was refused.

The same exits were driven on the tree before the unit (425dc378, with this file copied into it)
and the records of the two trees compared as text: the nineteen exits beside the other account's
stops and the same nineteen never reconciled (44 order frames, 6 cancels, the replies, the
market-data requests), the two strategy closes, and the sleeve's orders with nothing refused -
byte for byte identical. What the reconciles, the plan and the sleeve reconcile ANSWERED differs
between the trees, and only as the unit says (the tests here of what they answer fail on the old
tree).
"""
from __future__ import annotations

import asyncio
import contextlib
import sys
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from ib_async import Order, OrderStatus, Trade

import test_exits_after_refused_publication as at_the_broker
import test_exits_beside_reconcile as beside_reconcile
import test_rebalance_wrong_sleeve_exits as sleeve_exits
from test_executor_close_identity import HELD, native  # noqa: F401  (native is a fixture)
from test_exits_after_refused_publication import EXITS
from test_exits_beside_reconcile import book, control, control_stack  # noqa: F401  (fixtures)
from test_rebalance_gateway import order_row, snapshot_reply
from trader.lowfreq_live import ledger
from trader.rebalance.sdk_gateway import evidence_from_snapshot

OTHER_ACCOUNT = 'U_SOMEONE_ELSE'
NAN = float('nan')


# ============================================================================ part 1: reconcile

def _a_stop_of_the_other_account(contract, exit_action, order_id):
    order = Order(orderId=order_id, permId=90_000 + order_id, clientId=9, account=OTHER_ACCOUNT, action=exit_action,
                  orderType='STP', totalQuantity=5000, auxPrice=1.0, tif='GTC', orderRef='desk')
    return Trade(contract=contract, order=order, orderStatus=OrderStatus(status='Submitted'))


def _foreign_stops(positions):
    """An exit-side stop of the OTHER account on every holding: what silenced the report before."""
    return [_a_stop_of_the_other_account(position.contract, 'SELL' if float(position.position) > 0 else 'BUY',
                                         7000 + index)
            for index, position in enumerate(positions)]


def _reconcile_beside_foreign_stops(world):
    """One reconcile whose open-orders read answers with the other account's stops. The read is
    replaced for the reconcile ONLY: no placement ever runs with it replaced."""
    stops = _foreign_stops(world.trader.get_positions())
    assert len(stops) == 5
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(world.trader.client, 'get_open_orders', AsyncMock(return_value=stops))
        return beside_reconcile._reconcile(world)


@contextlib.contextmanager
def reconciled_beside_another_accounts_stops(world, seen, exit_):
    seen.append(_reconcile_beside_foreign_stops(world))
    yield
    seen.append(_reconcile_beside_foreign_stops(world))


def _named(functions):
    return [pytest.param(function, id=function.__name__) for function in functions]


def _unprotected(report):
    return sorted((finding['kind'], finding['symbol']) for finding in report['findings']
                  if finding['kind'].startswith('unprotected'))


@pytest.mark.parametrize('exit_', _named(EXITS))
def test_each_exit_reaches_the_broker_as_in_the_control_state_beside_another_accounts_stops(
        tmp_path, book, control, exit_):  # noqa: F811
    """The frames whole, the cancels in their place, the replies, the market-data requests - and
    (``drive`` itself) nothing sent or cancelled by the reconciles, and no stored row changed."""
    record = beside_reconcile.drive(tmp_path, book, reconciled_beside_another_accounts_stops, exit_)
    assert len(record['seen']) == 2
    for what in ('frames', 'replies', 'market_data', 'loop_errors'):
        assert record[what] == control[exit_][what], f'{what} differ from the control state'
    assert at_the_broker._summary(record['frames']) == [
        entry if entry[0] == 'cancel' else entry[:2] + (float(entry[2]),) + entry[3:]
        for entry in at_the_broker.SENT[exit_]]


def test_the_reconciles_beside_those_exits_are_the_state_the_unit_newly_reports(tmp_path, book):  # noqa: F811
    """The control for the comparison above (it fails on the tree before the unit): the five
    stops of the other account were READ, and every holding is still reported as it is with
    nobody's order on it - four warnings and the sleeve member's info."""
    for name in ('beside', 'quiet'):
        (tmp_path / name).mkdir()
    record = beside_reconcile.drive(tmp_path / 'beside', book, reconciled_beside_another_accounts_stops,
                                    at_the_broker.close_beside_the_callers_own_stop)
    quiet = beside_reconcile.drive(tmp_path / 'quiet', book, beside_reconcile.reconciled_before_and_after,
                                   at_the_broker.plain_close)
    before, after = record['seen']
    assert before == after and before['ib_open_orders'] == 5 and before['incomplete'] is False
    assert _unprotected(before) == sorted([
        ('unprotected_position', 'AAPL'), ('unprotected_by_design', 'BHP'), ('unprotected_position', 'EUR'),
        ('unprotected_position', 'ES'), ('unprotected_position', 'AAPL')])
    nobodys = quiet['seen'][0]
    assert nobodys['ib_open_orders'] == 0 and _unprotected(nobodys) == _unprotected(before)
    # What the unit deliberately leaves alone: proposals are matched to open orders whatever account
    # they state, so the other account's SELL stop on AAPL still holds the APPROVED SELL AAPL
    # proposal at critical - and every other finding is the one made with nobody's order anywhere.
    differing = [(ours['kind'], theirs['kind'], ours['proposal_id'])
                 for ours, theirs in zip(before['findings'], nobodys['findings']) if ours != theirs]
    assert differing == [('approved_order_working', 'approved_no_broker_record', 4)]
    assert len(before['findings']) == len(nobodys['findings'])


def reconciled_beside_another_accounts_stop(ctx):
    """The executor's stack: the trader's own reconcile, its open-orders read answering with the
    other account's SELL stop on the instrument the strategy holds."""
    stop = _a_stop_of_the_other_account(HELD, 'SELL', 7001)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(ctx.server.client, 'get_open_orders', AsyncMock(return_value=[stop]), raising=False)
        patch.setattr(ctx.server.client, 'get_executions', AsyncMock(return_value=[]), raising=False)
        return [asyncio.run(ctx.server.reconcile_with_broker())]


def test_a_strategys_close_reaches_the_broker_the_same_beside_another_accounts_stop(
        native, control_stack):  # noqa: F811
    record = beside_reconcile.strategy_close(native, reconciled_beside_another_accounts_stop)
    untouched = beside_reconcile.strategy_close(control_stack, beside_reconcile.nothing_reconciled_or_read)
    report, = record['seen']
    assert report['ib_open_orders'] == 1 and ('unprotected_position', 'AUDIT') in _unprotected(report)
    assert untouched['seen'] == []
    for what in ('sent', 'placed', 'cancels', 'proposal', 'intent'):
        assert record[what] == untouched[what], what
    sent, = record['sent']
    assert (sent['order']['action'], float(sent['order']['totalQuantity']), sent['order']['orderType']) == (
        'SELL', 4.0, 'MKT')


# ============================================================================ part 2: the sleeve

X_STOP = (sleeve_exits.AUDIT.con_id, 'SELL', 50.0, 'STP', 8.25, 'GTC', True, '')


@pytest.fixture
def world(tmp_path):
    built = sleeve_exits.World(tmp_path)
    try:
        yield built
    finally:
        built.close()


def _sells_waiting_beside_the_operators_stop(world):
    sleeve_exits._x_has_sells_waiting(world)                      # proposals 1 (OTHER 40) and 2 (AUDIT 50)
    return world.protect(50, 8.25)                                # the operator's stop on what will remain


def _what_went_out(world, stop):
    return {'sent': world.sent(), 'cancels': list(world.broker.cancels), 'working': world.working(),
            'stop': world.broker.status(stop),
            'proposals': [(row[1], row[2], row[3], row[4], row[7]) for row in world.proposals()[:2]]}


def _refused_by_the_sentinel_price(world):
    """BUG-136: a newer decision, and AUDIT's price is ib_async's unset sentinel."""
    world.file('x', 'x', weights={'AUDIT': 0.05})
    world.gateway._prices['AUDIT'] = sys.float_info.max
    stored, sent = world.stored(), world.sent()
    code, out, err, _ = world.by_name('propose', 'x')
    assert (code, out) == (1, '') and err.startswith('refused (UNPRICEABLE): no usable price for AUDIT')
    assert world.stored() == stored and world.sent() == sent and world.broker.cancels == []


def _refused_by_the_unreadable_fill(world):
    """BUG-137: the broker's row for the sleeve's first order vouches for a quantity it does not carry."""
    world.approve(1)                                              # OTHER SELL 40: EXECUTED, broker order 2
    (order_id,) = [row[7] for row in world.proposals() if row[0] == 1][0]
    reply = snapshot_reply(orders=[order_row(order_id, 'OTHER', 'SELL', 'Cancelled', filled=NAN, known=True,
                                             totalQuantity=40.0)])
    world.gateway.execution_evidence = lambda order_ids: evidence_from_snapshot(reply, order_ids)
    stored, sent = world.stored(), world.sent()
    code, out, err, _ = world.run('reconcile', '--sleeve', 'x')
    assert code == 1 and 'EXECUTIONS_INCOMPLETE' in err and 'not a finite number' in err, (code, out, err)
    assert world.stored() == stored and world.sent() == sent and world.broker.cancels == []


def _refused_by_the_ledger(world):
    """BUG-128: the paper ledger's D13 check, on the sleeve's own journal, with a size nobody could read."""
    with pytest.raises(ledger.ReconciliationError, match='could not be read'):
        ledger.reconcile_holdings({'AUDIT': 100.0, 'OTHER': 40.0}, {'AUDIT': NAN, 'OTHER': 40.0})


def _the_sleeves_exits(world, *refusals):
    stop = _sells_waiting_beside_the_operators_stop(world)
    for refusal in refusals:
        refusal(world)
    for proposal_id in (1, 2):
        if [row[4] for row in world.proposals() if row[0] == proposal_id] == ['PENDING']:
            world.approve(proposal_id)
    return _what_went_out(world, stop)


def test_the_sleeves_sells_and_the_operators_stop_with_nothing_refused(world):
    """The control: the stop, then SELL 40 OTHER and SELL 50 AUDIT beside it - nothing cancelled."""
    record = _the_sleeves_exits(world)
    assert record['sent'] == [X_STOP, *sleeve_exits.X_ORDERS] and record['cancels'] == []
    assert record['stop'] == 'Submitted' and [row[3] for row in record['proposals']] == ['EXECUTED', 'EXECUTED']


@pytest.mark.parametrize('refusals', [
    pytest.param((_refused_by_the_sentinel_price,), id='a plan refused for the sentinel price'),
    pytest.param((_refused_by_the_unreadable_fill,), id='a reconcile refused for an unreadable fill'),
    pytest.param((_refused_by_the_ledger,), id='the ledger refused an unreadable size'),
    pytest.param((_refused_by_the_ledger, _refused_by_the_sentinel_price, _refused_by_the_unreadable_fill),
                 id='all three'),
])
def test_the_sleeves_sells_reach_the_broker_unchanged_after_each_refusal_of_the_unit(
        world, tmp_path_factory, refusals):
    """R7 for this unit: in the very states it refuses, the sleeve's exits still go out, as the
    orders that go out when nothing was refused, and the operator's stop stays working."""
    record = _the_sleeves_exits(world, *refusals)
    untouched = sleeve_exits.World(tmp_path_factory.mktemp('untouched'))
    try:
        control_record = _the_sleeves_exits(untouched)
    finally:
        untouched.close()
    assert record == control_record
    assert record['sent'] == [X_STOP, *sleeve_exits.X_ORDERS] and record['cancels'] == []


def test_no_module_of_the_order_path_imports_the_paper_ledger():
    """tests/test_rebalance_wrong_sleeve_exits.py holds this for the rebalancer; the ledger is the
    unit's other package. A refusal added to it cannot refuse an order: the order path does not load it."""
    repo = Path(sleeve_exits.REPO)
    files = [path for root in sleeve_exits.ORDER_PATH for path in
             ([repo / root] if root.endswith('.py') else sorted((repo / root).rglob('*.py')))]
    assert len(files) > 40
    found = {str(path.relative_to(repo)): sorted(name for name in sleeve_exits._imports(path)
                                                 if name.startswith('trader.lowfreq_live'))
             for path in files}
    assert {name: imports for name, imports in found.items() if imports} == {}
    assert any(name.startswith('trader.lowfreq_live')
               for name in sleeve_exits._imports(repo / 'trader' / 'lowfreq_live' / '__main__.py'))
