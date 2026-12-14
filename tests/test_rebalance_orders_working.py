"""`plan` and `propose` refuse while an order of the sleeve has not finished at the broker (BUG-09).

A proposal is EXECUTED on the submission receipt. The journal check that runs before anything is sized
compared executions with the journal and never looked at what was still WORKING, so `propose` typed
while the first batch rested at the broker - MARKET DAY orders approved after the close are held until
09:30 - created the whole batch again, with no warning, and with 20 of 25 filled it proposed the last
five while they could still fill.

`check_journal_current` now refuses with ``ORDERS_WORKING`` when the dry-run reconcile lists an order
of the sleeve the broker has not reported finished. Here: the register's two cases through the command
line; the order of the refusals over the life of a batch (the journal first, then the orders, then a
plan for exactly what is missing); the text an operator reads and the commands it names; `status`
(a warning, exit 0) and `reconcile` (unchanged); whose orders count; how far the refusal reaches (the
whole batch, a `--sells-only` one that would repeat nothing included); one row per status ib_async can
leave on an order, built by the real order tracker; and the whole answer over generated histories.

The property itself - nothing is created while an order has not ended - is P15 of the sleeve spec
(tests/invariants/test_rebalance_unfinished_orders.py). Sequences are tests/test_rebalance_machine.py;
the same state on the real order stack is tests/test_rebalance_orders_working_real_stack.py.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import io
import json
import re
import shlex

import pytest
from hypothesis import event, given, settings, strategies as st
from ib_async import Contract, Order, OrderStatus, Trade

from rebalance_broker import Broker, BrokerGateway, Operator
from rebalance_fakes import (
    AS_OF, FakeGateway, evidence, executed, filled_order, journaled, make_doc, observed, receipt, write_targets,
)
from test_rebalance_gateway import receipt_row, snapshot_reply
from trader.rebalance import ports
from trader.rebalance.__main__ import build_parser, main
from trader.rebalance.fills import check_journal_current, reconcile_sleeve
from trader.rebalance.plan import PositionLimits, Refusal
from trader.rebalance.ports import Fill, ProposalRecord
from trader.rebalance.sdk_gateway import evidence_from_snapshot
from trader.trading import order_lifecycle
from trader.trading.order_lifecycle import OrderLifecycleTracker

NOW = dt.datetime(2026, 9, 29, 15, 0, tzinfo=dt.timezone.utc)
PRICES = {'AAPL': 200.0, 'MSFT': 400.0}
TODAY = ['--today', '2026-09-29']
BATCH = f'rebalance:s2p:{AS_OF}'

# What follows the list of orders, word for word.
WHAT_IT_MEANS = ("The sleeve's holdings are not final and a new batch would ask for the same shares again. Wait for "
                 'the order(s) to finish, or cancel them (`mmr cancel <order_id>`), then run '
                 '`python -m trader.rebalance reconcile --sleeve {sleeve}`. An order that `mmr orders` does not '
                 'list cannot be cancelled, and no command releases it yet')


def run(argv, gateway):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stderr(err):
        code = main(argv, gateway_factory=lambda: gateway, limits=PositionLimits(), out=out)
    return code, out.getvalue(), err.getvalue()


def refusal_of(sleeve: str, gateway) -> Refusal:
    with pytest.raises(Refusal) as refusal:
        check_journal_current(sleeve, gateway, now=NOW)
    return refusal.value


def nothing_was_created(gateway) -> bool:
    """No proposal, no group, no journal row - and nothing was priced, so nothing was sized."""
    return (gateway.propose_calls == [] and gateway.groups == {} and gateway.recorded == []
            and not {'price', 'propose', 'ensure_group', 'record_fills'} & gateway.method_names)


# ---------------------------------------------------------------------------
# The register's two cases, through the command line
# ---------------------------------------------------------------------------

def _resting_batch(status: str = 'PreSubmitted') -> FakeGateway:
    """Targets 25 AAPL and 7 MSFT of $10,000. The batch was proposed and approved after the close: both
    proposals are EXECUTED, both orders are at the broker, nothing has filled, the journal is empty."""
    return FakeGateway(
        proposals=[executed(1, 'AAPL', 'BUY', 25, source=BATCH), executed(2, 'MSFT', 'BUY', 7, source=BATCH)],
        evidence=evidence([observed(901, 'AAPL', 'BUY', status, filled=0, total=25),
                           observed(902, 'MSFT', 'BUY', status, filled=0, total=7)], []),
        positions={}, prices=PRICES)


def _twenty_of_twenty_five() -> FakeGateway:
    """... the next morning: 20 of the 25 AAPL have filled and are journaled, the order is still working;
    MSFT filled and is journaled."""
    return FakeGateway(
        proposals=[executed(1, 'AAPL', 'BUY', 25, source=BATCH), executed(2, 'MSFT', 'BUY', 7, source=BATCH)],
        evidence=evidence([observed(901, 'AAPL', 'BUY', 'Submitted', filled=20, total=25),
                           observed(902, 'MSFT', 'BUY', 'Filled', filled=7, total=7)],
                          [receipt('x1', 901, 20, 200.0), receipt('x2', 902, 7, 400.0)]),
        positions={'AAPL': 20, 'MSFT': 7}, prices=PRICES,
        rows=[journaled('x1', 'AAPL', 20), journaled('x2', 'MSFT', 7)])


@pytest.mark.parametrize('command', ['plan', 'propose'])
@pytest.mark.parametrize('status', ['PreSubmitted', 'Submitted'])
def test_a_batch_whose_orders_rest_unfilled_at_the_broker_is_not_planned_again(tmp_path, command, status):
    gateway = _resting_batch(status)
    code, out, err = run([command, str(write_targets(tmp_path)), *TODAY], gateway)
    assert (code, out) == (1, '')
    assert err == (f'refused (ORDERS_WORKING): the broker has not reported 2 order(s) of sleeve s2p finished: '
                   f'order 901 (proposal #1, {status}, 0/25 filled), order 902 (proposal #2, {status}, 0/7 filled). '
                   + WHAT_IT_MEANS.format(sleeve='s2p') + '\n')
    assert nothing_was_created(gateway) and len(gateway.proposals) == 2 and gateway.closed


@pytest.mark.parametrize('command', ['plan', 'propose'])
def test_twenty_of_twenty_five_filled_and_journaled_is_not_topped_up_while_the_order_works(tmp_path, command):
    """It used to propose BUY 5 AAPL beside the five that could still fill."""
    gateway = _twenty_of_twenty_five()
    code, out, err = run([command, str(write_targets(tmp_path)), *TODAY], gateway)
    assert (code, out) == (1, '')
    assert err.startswith('refused (ORDERS_WORKING): the broker has not reported 1 order(s) of sleeve s2p finished: '
                          'order 901 (proposal #1, Submitted, 20/25 filled). The sleeve\'s holdings are not final')
    assert 'order 902' not in err and 'MSFT' not in err              # the filled order is not waited for
    assert nothing_was_created(gateway)


def test_a_refusal_is_one_line_whatever_it_lists(tmp_path):
    """The nightly job reports the last lines of a failed step: the refusal has to be one of them."""
    for gateway in (_resting_batch(), _twenty_of_twenty_five()):
        _, _, err = run(['plan', str(write_targets(tmp_path)), *TODAY], gateway)
        assert err.count('\n') == 1 and err.endswith('yet\n')


# ---------------------------------------------------------------------------
# Over the life of a batch: the journal first, then the orders, then exactly what is missing
# ---------------------------------------------------------------------------

AFTER_HOURS = {'AAA': 50.0, 'BBB': 20.0}


class Batch:
    """Targets 100 AAA and 125 BBB of $10,000, proposed and approved: two orders at a broker that can
    fill and cancel them, behind the real command line."""

    def __init__(self, tmp_path):
        self.path = write_targets(tmp_path, make_doc(weights={'AAA': 0.5, 'BBB': 0.25}))
        self.broker = Broker()
        self.gateway = BrokerGateway(self.broker, prices=AFTER_HOURS)
        code, _, err = self.typed('propose')
        assert code == 0, err
        operator = Operator(self.gateway)
        self.aaa, self.bbb = (operator.approve(record) for record in
                              sorted(self.gateway.proposals, key=lambda record: record.symbol))

    def typed(self, command: str, *flags: str):
        if command == 'reconcile':
            return run(['reconcile', '--sleeve', 's2p', *flags], self.gateway)
        return run([command, str(self.path), *TODAY, '--band-pct', '0', *flags], self.gateway)

    def proposed(self) -> list:
        return [(record.status, record.action, record.quantity, record.symbol) for record in self.gateway.proposals]


def test_the_refusals_follow_the_orders_through_their_life(tmp_path):
    batch = Batch(tmp_path)
    both = [('EXECUTED', 'BUY', 100.0, 'AAA'), ('EXECUTED', 'BUY', 125.0, 'BBB')]

    # Approved after the close: IB holds both orders. Nothing to journal, nothing to plan.
    for command in ('plan', 'propose'):
        code, out, err = batch.typed(command)
        assert (code, out) == (1, '') and err.startswith('refused (ORDERS_WORKING): ')
        assert ('order 901 (proposal #101, PreSubmitted, 0/100 filled), '
                'order 902 (proposal #102, PreSubmitted, 0/125 filled)') in err
    code, out, _ = batch.typed('reconcile', '--json')
    assert code == 0 and json.loads(out)['inserted'] == 0 and len(json.loads(out)['working']) == 2

    # The open: 80 of 100 AAA fill, BBB fills whole. The journal is behind - that is said first, because
    # its remedy comes first.
    batch.broker.fill(batch.aaa.order_id, 80)
    batch.broker.fill(batch.bbb.order_id, 125)
    code, out, err = batch.typed('propose')
    assert (code, out) == (1, '') and err.startswith('refused (UNRECONCILED_EXECUTIONS): ')
    assert 'AAA +80, BBB +125' in err and 'ORDERS_WORKING' not in err

    # reconcile journals the part that filled and still says which order is working - as it always did.
    code, out, _ = batch.typed('reconcile', '--json')
    report = json.loads(out)
    assert code == 0 and report['inserted'] == 2 and report['holdings'] == {'AAA': 80.0, 'BBB': 125.0}
    assert report['working'] == [{'proposal_id': 101, 'order_id': 901, 'broker_status': 'Submitted',
                                  'filled': 80.0, 'total_quantity': 100.0}]

    # The journal is current; the order is not finished. BUY 20 AAA is not proposed beside the 20 working.
    for command in ('plan', 'propose'):
        code, out, err = batch.typed(command)
        assert (code, out) == (1, '') and err.startswith(
            'refused (ORDERS_WORKING): the broker has not reported 1 order(s) of sleeve s2p finished: '
            'order 901 (proposal #101, Submitted, 80/100 filled). ')
    assert batch.proposed() == both and len(batch.gateway.recorded) == 2

    # The remedy the refusal names: the order ends (here: the DAY order is cancelled), reconcile, plan.
    batch.broker.cancel(batch.aaa.order_id)
    code, out, _ = batch.typed('reconcile', '--json')
    assert code == 0 and json.loads(out)['inserted'] == 0 and json.loads(out)['working'] == []
    code, out, err = batch.typed('plan', '--json')
    assert code == 0, err
    assert [(order['action'], order['quantity'], order['symbol']) for order in json.loads(out)['orders']] == [
        ('BUY', 20, 'AAA')]
    code, _, err = batch.typed('propose')
    assert code == 0, err
    assert batch.proposed() == both + [('PENDING', 'BUY', 20.0, 'AAA')]


def test_an_order_that_fills_to_the_end_leaves_nothing_to_wait_for_once_it_is_journaled(tmp_path):
    batch = Batch(tmp_path)
    batch.broker.fill(batch.aaa.order_id, 100)
    batch.broker.fill(batch.bbb.order_id, 125)
    code, _, err = batch.typed('plan')
    assert code == 1 and err.startswith('refused (UNRECONCILED_EXECUTIONS): ')
    assert batch.typed('reconcile')[0] == 0
    code, out, err = batch.typed('plan', '--json')
    assert code == 0, err
    assert json.loads(out)['orders'] == [] and json.loads(out)['holdings_before'] == {'AAA': 100, 'BBB': 125}


# ---------------------------------------------------------------------------
# What the operator reads
# ---------------------------------------------------------------------------

def _working(count: int, status: str = 'Submitted') -> FakeGateway:
    """``count`` EXECUTED proposals T00, T01, ... each with one order at the broker, nothing filled."""
    names = [f'T{index:02d}' for index in range(count)]
    return FakeGateway(
        proposals=[executed(index, name, 'BUY', index) for index, name in enumerate(names, start=1)],
        evidence=evidence([observed(900 + index, name, 'BUY', status, filled=0, total=index)
                           for index, name in enumerate(names, start=1)], []))


def _listed(index: int, status: str = 'Submitted') -> str:
    return f'order {900 + index} (proposal #{index}, {status}, 0/{index} filled)'


def test_the_code_and_the_whole_text_for_one_order():
    refusal = refusal_of('s2p', _working(1))
    assert refusal.code == 'ORDERS_WORKING'
    assert refusal.message == ('the broker has not reported 1 order(s) of sleeve s2p finished: '
                               'order 901 (proposal #1, Submitted, 0/1 filled). ' + WHAT_IT_MEANS.format(sleeve='s2p'))
    assert str(refusal) == f'ORDERS_WORKING: {refusal.message}'


def test_exactly_twelve_orders_are_all_listed_with_no_more_clause():
    message = refusal_of('s2p', _working(12)).message
    assert message.startswith('the broker has not reported 12 order(s) of sleeve s2p finished: ' + _listed(1) + ', ')
    assert ', '.join(_listed(index) for index in range(1, 13)) + ". The sleeve's holdings" in message
    assert 'more' not in message


def test_thirteen_orders_say_one_more():
    message = refusal_of('s2p', _working(13)).message
    assert message.startswith('the broker has not reported 13 order(s) of sleeve s2p finished: ')
    assert _listed(12) + ", and 1 more. The sleeve's holdings" in message
    assert 'order 913' not in message


def test_a_long_list_is_cut_at_twelve_orders_and_says_how_many_more():
    message = refusal_of('s2p', _working(14)).message
    assert message.startswith('the broker has not reported 14 order(s) of sleeve s2p finished: ' + _listed(1) + ', ')
    assert _listed(12) + ", and 2 more. The sleeve's holdings" in message
    assert 'order 913' not in message and 'order 914' not in message


@pytest.mark.parametrize('count', [1, 2, 5, 12])
def test_each_order_is_listed_as_reconcile_lists_it(count):
    """One description of a working order, in the refusal and in reconcile's own warning: the operator
    who is told to run `reconcile` reads the same orders there."""
    gateway = _working(count, 'PendingCancel')
    (warning,) = [w for w in reconcile_sleeve('s2p', gateway, dry_run=True, now=NOW).warnings if 'still working' in w]
    listed = warning.removeprefix('still working at the broker (more executions can arrive): ')
    assert listed != warning and listed.count('order ') == count
    assert f'finished: {listed}. The sleeve' in refusal_of('s2p', gateway).message


def test_an_order_whose_fill_equals_its_total_is_listed_and_never_said_to_be_able_to_fill():
    """The broker's `Filled` was never observed: 25 of 25 are in, the status still says Submitted. It has
    not been reported finished - which is all the refusal says of any order."""
    order, got = observed(901, 'AAPL', 'BUY', 'Submitted', filled=25, total=25), receipt('x1', 901, 25, 200.0)
    gateway = FakeGateway(proposals=[executed(1, 'AAPL', 'BUY', 25)], evidence=evidence([order], [got]),
                          positions={'AAPL': 25}, rows=[journaled('x1', 'AAPL', 25)])
    message = refusal_of('s2p', gateway).message
    assert 'order 901 (proposal #1, Submitted, 25/25 filled)' in message
    assert 'has not reported 1 order(s) of sleeve s2p finished' in message
    for text in (message, refusal_of('s2p', _working(3)).message, refusal_of('s2p', _twenty_of_twenty_five()).message):
        assert 'can still fill' not in text and 'still fill' not in text


def test_an_order_with_no_status_word_is_not_finished_and_is_listed_as_unknown():
    gateway = FakeGateway(proposals=[executed(1, 'AAPL', 'BUY', 25)],
                          evidence=evidence([observed(901, 'AAPL', 'BUY', '', filled=0, total=25)], []))
    assert 'order 901 (proposal #1, unknown, 0/25 filled)' in refusal_of('s2p', gateway).message


def test_the_sleeve_named_is_the_sleeve_asked_about():
    gateway = FakeGateway(proposals=[executed(1, 'AAPL', 'BUY', 25, group='sleeve_beta')],
                          evidence=evidence([observed(901, 'AAPL', 'BUY', 'Submitted', filled=0, total=25)], []))
    message = refusal_of('beta', gateway).message
    assert 'order(s) of sleeve beta finished' in message
    assert message.endswith(WHAT_IT_MEANS.format(sleeve='beta')) and 's2p' not in message


def _mmr_parser():
    from command_harness import _the_cli          # the CLI module, imported without the operator's configuration
    return _the_cli().build_parser()


def test_every_command_the_refusal_names_exists():
    """`mmr cancel <order_id>`, `mmr orders` and `python -m trader.rebalance reconcile --sleeve s2p`: each is
    given to the parser of the program it names, a placeholder standing for a value. (The same rule as
    for every other refusal text; stated here because this one sends the operator to the trading CLI.)"""
    message = refusal_of('s2p', _working(1)).message
    commands = [part for index, part in enumerate(message.split('`')) if index % 2]
    assert commands == ['mmr cancel <order_id>', 'python -m trader.rebalance reconcile --sleeve s2p', 'mmr orders']
    mmr = _mmr_parser()
    for command in commands:
        words = shlex.split(command)
        if words[0] == 'mmr':
            argv = ['1' if word.startswith('<') and word.endswith('>') else word for word in words[1:]]
            parsed = mmr.parse_args(argv)                    # SystemExit: the CLI has no such command
            assert parsed.command == argv[0]
        else:
            assert words[:3] == ['python', '-m', 'trader.rebalance']
            parsed = build_parser().parse_args(words[3:])
            assert (parsed.cmd, parsed.sleeve, parsed.dry_run) == ('reconcile', 's2p', False)
    assert mmr.parse_args(['cancel', '901']).order_id == 901  # the id the refusal lists is what `cancel` takes
    with pytest.raises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
        mmr.parse_args(['cancel', '<order', 'id>'])           # a placeholder of two words would not be one


# ---------------------------------------------------------------------------
# status says so and exits 0; reconcile is as it was
# ---------------------------------------------------------------------------

def test_status_warns_that_the_holdings_are_not_final_and_exits_zero(tmp_path):
    write_targets(tmp_path, sleeve_dir=True)
    gateway = _twenty_of_twenty_five()
    code, out, err = run(['status', 's2p', '--targets-dir', str(tmp_path)], gateway)
    assert code == 0 and err == ''
    warning, _, rest = out.partition('\n\n')
    assert warning == ('WARNING: the holdings below are NOT current — ORDERS_WORKING: the broker has not reported '
                       '1 order(s) of sleeve s2p finished: order 901 (proposal #1, Submitted, 20/25 filled). '
                       + WHAT_IT_MEANS.format(sleeve='s2p'))
    assert 'holdings are not final' in warning
    assert rest.startswith('SLEEVE STATUS  sleeve=s2p') and 'market value $6,800.00' in rest    # 20 AAPL + 7 MSFT
    code, out, _ = run(['status', 's2p', '--targets-dir', str(tmp_path), '--json'], gateway)
    status = json.loads(out)
    assert code == 0 and status['journal']['current'] is False
    assert status['journal']['detail'].startswith('ORDERS_WORKING: the broker has not reported 1 order(s) ')
    assert {line['symbol']: line['shares'] for line in status['holdings']} == {'AAPL': 20, 'MSFT': 7}
    assert gateway.propose_calls == [] and gateway.recorded == [] and gateway.groups == {}    # status creates nothing


def test_reconcile_with_an_order_working_exits_zero_journals_the_part_and_reports_the_order():
    """What `reconcile` does is not changed: it is the command the refusal sends the operator to."""
    gateway = FakeGateway(
        proposals=[executed(1, 'AAPL', 'BUY', 25, source=BATCH)],
        evidence=evidence([observed(901, 'AAPL', 'BUY', 'Submitted', filled=20, total=25)],
                          [receipt('x1', 901, 20, 200.0)]), positions={'AAPL': 20}, prices=PRICES)
    assert refusal_of('s2p', gateway).code == 'UNRECONCILED_EXECUTIONS'              # the journal is judged first
    code, out, err = run(['reconcile', '--sleeve', 's2p'], gateway)
    assert code == 0 and err == '' and 'journaled now 1' in out
    assert 'still working at the broker: #1 (order 901, Submitted, 20/25 filled)' in out
    assert ('WARN: still working at the broker (more executions can arrive): '
            'order 901 (proposal #1, Submitted, 20/25 filled)') in out
    assert [(fill.ticker, fill.quantity) for fill in gateway.recorded] == [('AAPL', 20.0)]
    assert refusal_of('s2p', gateway).code == 'ORDERS_WORKING'                       # ... then the order
    code, out, _ = run(['reconcile', '--sleeve', 's2p', '--dry-run', '--json'], gateway)
    assert code == 0 and json.loads(out)['inserted'] == 0 and len(json.loads(out)['working']) == 1


# ---------------------------------------------------------------------------
# Whose orders count
# ---------------------------------------------------------------------------

def _two_sleeves() -> FakeGateway:
    """`s2p` bought 25 AAPL (filled, journaled). `beta` - same account, same proposal store - has BUY 7 MSFT
    at the broker, unfilled."""
    bought, bought_receipt = filled_order(901, 'AAPL', 'BUY', 25, 200.0, exec_id='x1')
    return FakeGateway(
        proposals=[executed(1, 'AAPL', 'BUY', 25),
                   executed(2, 'MSFT', 'BUY', 7, group='sleeve_beta', source='rebalance:beta:2026-08-31')],
        evidence=evidence([bought, observed(902, 'MSFT', 'BUY', 'Submitted', filled=0, total=7)], [bought_receipt]),
        positions={'AAPL': 25}, prices=PRICES, rows=[journaled('x1', 'AAPL', 25)])


def test_another_sleeves_working_order_does_not_hold_this_sleeve(tmp_path):
    gateway = _two_sleeves()
    assert check_journal_current('s2p', gateway, now=NOW) is None
    refusal = refusal_of('beta', gateway)
    assert refusal.code == 'ORDERS_WORKING' and 'order 902 (proposal #2, Submitted, 0/7 filled)' in refusal.message
    assert 'order 901' not in refusal.message and '1 order(s) of sleeve beta' in refusal.message
    code, out, err = run(['plan', str(write_targets(tmp_path)), *TODAY, '--json'], gateway)       # s2p: 25 AAPL, 7 MSFT
    assert code == 0, err
    assert [(order['action'], order['quantity'], order['symbol']) for order in json.loads(out)['orders']] == [
        ('BUY', 7, 'MSFT')]


def test_only_the_orders_asked_about_are_read_from_the_broker():
    gateway = _two_sleeves()
    check_journal_current('s2p', gateway, now=NOW)
    assert ('execution_evidence', {'order_ids': [901]}) in gateway.calls
    gateway.calls.clear()
    refusal_of('beta', gateway)
    assert ('execution_evidence', {'order_ids': [902]}) in gateway.calls


def test_a_proposal_at_the_broker_as_two_orders_waits_for_both():
    """A position-crossing SELL goes out as a reduction and a remainder; both order ids are on the proposal."""
    reduction, got = filled_order(901, 'AAPL', 'SELL', 15, 201.0, exec_id='s1')
    gateway = FakeGateway(
        proposals=[executed(1, 'AAPL', 'SELL', 25, order_ids=[901, 902])],
        evidence=evidence([reduction, observed(902, 'AAPL', 'SELL', 'PreSubmitted', filled=0, total=10)], [got]),
        rows=[journaled('s1', 'AAPL', -15)])
    refusal = refusal_of('s2p', gateway)
    assert refusal.code == 'ORDERS_WORKING'
    assert '1 order(s) of sleeve s2p finished: order 902 (proposal #1, PreSubmitted, 0/10 filled). ' in refusal.message


# ---------------------------------------------------------------------------
# What is withheld is the whole batch, whatever it would have held
# ---------------------------------------------------------------------------

def _owns_100_beside_a_buy_of_the_group(status: str) -> FakeGateway:
    """The sleeve bought 100 AAPL last month (filled, journaled); this month's targets ask for 25. The
    operator tagged a BUY 5 AAPL of their own into the sleeve's group and approved it: order 902, which
    the broker reports as ``status`` with nothing filled."""
    bought, got = filled_order(901, 'AAPL', 'BUY', 100, 200.0, exec_id='x1')
    return FakeGateway(
        proposals=[executed(1, 'AAPL', 'BUY', 100), executed(2, 'AAPL', 'BUY', 5, source='manual')],
        evidence=evidence([bought, observed(902, 'AAPL', 'BUY', status, filled=0, total=5)], [got]),
        positions={'AAPL': 100}, prices=PRICES, rows=[journaled('x1', 'AAPL', 100)])


@pytest.mark.parametrize('command', ['plan', 'propose'])
def test_a_sells_only_batch_is_withheld_with_the_rest_although_it_would_repeat_nothing(tmp_path, command):
    """The refusal says "a new batch would ask for the same shares again". That is its reason, not its
    reach: the check does not look at what the batch would hold. Here the only order that has not
    finished is a BUY 5, and the batch `--sells-only` makes is SELL 75 AAPL - a reduction of 100 shares
    held, which repeats nothing that is working, and which was planned and proposed before the
    working-order check existed. It is withheld with every other batch until the order has ended, and
    then it is the same SELL 75.

    What is withheld is a PENDING proposal of the rebalancer's, not an order. The sale itself, typed by
    hand in this very state, reaches the broker as typed:
    tests/test_rebalance_orders_working_real_stack.py."""
    path = write_targets(tmp_path)                                    # $10,000: 25 AAPL, 7 MSFT
    resting = _owns_100_beside_a_buy_of_the_group('Submitted')
    code, out, err = run([command, str(path), *TODAY, '--sells-only'], resting)
    assert (code, out) == (1, '')
    assert err == ('refused (ORDERS_WORKING): the broker has not reported 1 order(s) of sleeve s2p finished: '
                   'order 902 (proposal #2, Submitted, 0/5 filled). ' + WHAT_IT_MEANS.format(sleeve='s2p') + '\n')
    assert nothing_was_created(resting) and len(resting.proposals) == 2

    ended = _owns_100_beside_a_buy_of_the_group('Cancelled')
    code, out, err = run([command, str(path), *TODAY, '--sells-only', '--json'], ended)
    assert code == 0, err
    assert [(order['action'], order['quantity'], order['symbol']) for order in json.loads(out)['orders']] == [
        ('SELL', 75, 'AAPL')]
    assert [(record.status, record.action, record.quantity, record.symbol) for record in ended.proposals[2:]] == (
        [('PENDING', 'SELL', 75.0, 'AAPL')] if command == 'propose' else [])


# ---------------------------------------------------------------------------
# One row per status ib_async can leave on an order, as the real order tracker records it
# ---------------------------------------------------------------------------

ACCOUNT = 'DUM000001'
# status -> what the journal check answers for a sleeve whose one order (BUY 25 AAPL, order 901) carries
# it, the journal holding whatever has executed. None: not refused.
EVERY_STATUS = {
    'PendingSubmit': 'ORDERS_WORKING',
    'ApiPending': 'ORDERS_WORKING',
    'PreSubmitted': 'ORDERS_WORKING',          # a MARKET DAY order approved after the close, held for the open
    'Submitted': 'ORDERS_WORKING',
    'PendingCancel': 'ORDERS_WORKING',         # a cancel is a request until the broker answers
    'ValidationError': 'ORDERS_WORKING',       # ... the same order once IB has said so (warning 399)
    'ApiUpdate': 'ORDERS_WORKING',
    'Filled': None,
    'Cancelled': None,
    'ApiCancelled': None,
    'Inactive': None,
    # Not a broker observation (this process lost its socket): the tracker records nothing for it, and
    # an order nobody observed is not known to be unfilled.
    'Disconnected': 'JOURNAL_UNCONFIRMED',
}


def _trade(status: str, filled=None) -> Trade:
    return Trade(contract=Contract(conId=1, symbol='AAPL', secType='STK', exchange='SMART', currency='USD'),
                 order=Order(orderId=901, action='BUY', totalQuantity=25, orderType='MKT', tif='DAY',
                             account=ACCOUNT, orderRef='proposal'),
                 orderStatus=OrderStatus(orderId=901, status=status, filled=filled,
                                         remaining=None if filled is None else 25 - filled), fills=[], log=[])


def _as_the_tracker_records(*trades: Trade) -> list:
    tracker = OrderLifecycleTracker()
    try:
        for trade in trades:
            tracker.on_trade(trade)
        return tracker.snapshot()
    finally:
        tracker.close(timeout=0)


def _answer(rows: list, filled: float = 0.0):
    """The journal check's refusal code - or None - for the sleeve whose order the tracker holds as ``rows``."""
    receipts = [receipt_row('0000e.901.01', 901, filled, 200.0)] if filled else []
    gateway = FakeGateway(
        proposals=[executed(1, 'AAPL', 'BUY', 25)], positions={'AAPL': filled},
        rows=[journaled('0000e.901.01', 'AAPL', filled)] if filled else [],
        evidence=evidence_from_snapshot(snapshot_reply(orders=rows, executions=receipts), [901]))
    try:
        check_journal_current('s2p', gateway, now=NOW)
    except Refusal as refusal:
        return refusal.code
    return None


def test_the_table_has_a_row_for_every_status_ib_async_defines():
    words = {value for name, value in vars(OrderStatus).items() if isinstance(value, str) and name == value}
    assert set(EVERY_STATUS) == words, 'ib_async added or dropped an order status: give it a row here first'
    assert {word for word, answer in EVERY_STATUS.items() if answer == 'ORDERS_WORKING'} == OrderStatus.ActiveStates
    assert {word for word, answer in EVERY_STATUS.items() if answer is None} == OrderStatus.DoneStates


@pytest.mark.parametrize('status', sorted(EVERY_STATUS))
def test_what_an_order_in_each_status_does_to_the_sleeve(status):
    """Built by the real ``OrderLifecycleTracker`` from real ib_async objects, read through the production
    snapshot adapter. A filled order has its fill reported (and journaled); every other one has reported
    nothing, as ib_async 3 leaves it: ``orderStatus.filled`` is None until TWS says otherwise."""
    filled = 25 if status == 'Filled' else None
    rows = _as_the_tracker_records(_trade(status, filled))
    assert [(row['status'], row['fillQuantityKnown']) for row in rows] == (
        [] if status == 'Disconnected' else [(status, True)])
    assert _answer(rows, filled or 0.0) == EVERY_STATUS[status]


@pytest.mark.parametrize('status', sorted(OrderStatus.ActiveStates))
def test_part_filled_and_journaled_in_each_live_status_still_waits(status):
    rows = _as_the_tracker_records(_trade(status, 20))
    assert [(row['status'], row['filled'], row['fillQuantityKnown']) for row in rows] == [(status, 20.0, True)]
    assert _answer(rows, 20.0) == 'ORDERS_WORKING'


def test_a_socket_drop_after_the_broker_spoke_leaves_the_brokers_last_word_standing():
    """ib_async marks every live order ``Disconnected`` when the socket drops; the tracker keeps what the
    broker last said, so the order is still one that has not finished."""
    rows = _as_the_tracker_records(_trade('Submitted'), _trade('Disconnected'))
    assert [row['status'] for row in rows] == ['Submitted'] and _answer(rows) == 'ORDERS_WORKING'


def test_a_filled_order_whose_quantity_the_tracker_never_learned_is_unknown_not_finished():
    """`Filled` with nothing reported is not evidence of a fill (the tracker says Unknown): the journal
    cannot be confirmed, which refuses as it always did - by its own code, not as a working order."""
    rows = _as_the_tracker_records(_trade('Filled'))
    assert [(row['status'], row['brokerStatus'], row['fillQuantityKnown']) for row in rows] == [
        ('Unknown', 'Filled', False)]
    assert _answer(rows) == 'JOURNAL_UNCONFIRMED'


def test_finished_means_the_same_to_the_rebalancer_the_tracker_and_ib_async():
    """The refusal rests on ``ports.TERMINAL_ORDER_STATUSES``, a hand copy of the tracker's sets."""
    assert ports.TERMINAL_ORDER_STATUSES == order_lifecycle._FILLED | order_lifecycle._DEAD == OrderStatus.DoneStates
    for status in OrderStatus.DoneStates:
        assert observed(901, 'AAPL', 'BUY', status).terminal
    for status in OrderStatus.ActiveStates | OrderStatus.UncertainStates | {'', 'Unknown', 'NotAStatusYet'}:
        assert not observed(901, 'AAPL', 'BUY', status).terminal


# ---------------------------------------------------------------------------
# The whole answer, over generated histories
# ---------------------------------------------------------------------------

NAMES = ['AAA', 'BBB', 'CCC']
ENDED = sorted(OrderStatus.DoneStates)
_filled = st.tuples(st.just(1.0), st.sampled_from([1, 2]), st.just('Filled'))
_ended_otherwise = st.tuples(st.sampled_from([0.0, 0.5]), st.just(1), st.sampled_from(sorted(set(ENDED) - {'Filled'})))
_not_ended = st.tuples(st.sampled_from([0.0, 0.5, 1.0]), st.sampled_from([1, 2]),
                       st.sampled_from(sorted(OrderStatus.ActiveStates)))
_fates = st.one_of(_filled, _ended_otherwise, _not_ended)
_sides = st.sampled_from(['BUY', 'SELL'])
_one = st.tuples(st.sampled_from(NAMES), _sides, st.sampled_from([1.0, 7.0, 25.0, 40.0]), _fates)
_two = st.tuples(st.sampled_from(NAMES), _sides, st.sampled_from([8.0, 40.0]), _fates,
                 st.tuples(st.sampled_from([0.25, 0.5, 0.625]), _fates))
_proposals = st.one_of(_one, _two)
_flags = st.lists(st.booleans(), min_size=20, max_size=20)


class History:
    """EXECUTED proposals of ``sleeve``, what the broker did with each order - the share of it that
    executed, in how many executions, its last status - and which executions are journaled. ``beside``:
    another History whose account, proposal store and journal table this one shares."""

    def __init__(self, orders, journaled, sleeve: str = 's2p', beside: 'History | None' = None):
        self.sleeve = sleeve
        self.broker = beside.broker if beside else Broker()
        self.gateway = beside.gateway if beside else BrokerGateway(self.broker, prices=dict.fromkeys(NAMES, 50.0))
        operator, self.orders = Operator(self.gateway), []
        for symbol, action, total, fate, *second in orders:
            record = ProposalRecord(id=len(self.gateway.proposals) + 1, symbol=symbol, action=action, quantity=total,
                                    status='PENDING', source=f'rebalance:{sleeve}:2026-08-31', group=f'sleeve_{sleeve}')
            self.gateway.proposals.append(record)
            if second:
                (share, fate_of_the_second), = second
                placed = list(zip(operator.approve_in_two(record, total * share), (fate, fate_of_the_second)))
            else:
                placed = [(operator.approve(record), fate)]
            for order, (executed_share, pieces, word) in placed:
                for _ in range(pieces if executed_share else 0):
                    self.broker.fill(order.order_id, order.total * executed_share / pieces)
                order.status = word
                self.orders.append(order)
        rows = [Fill(sleeve=sleeve, ticker=order.symbol, trade_date=dt.date(2026, 9, 29),
                     quantity=order.sign * got.shares, price=got.price, commission=None, exec_id=got.exec_id,
                     order_id=str(order.order_id), proposal_id=order.proposal_id, recorded_at=NOW)
                for order in self.orders for got in order.receipts]
        # which executions the journal holds is the MODEL's own list (the flags), not read back from the
        # journal: the oracle below is written by hand and asks nothing of the code under test
        self.in_the_journal = [row for row, is_journaled in zip(rows, journaled) if is_journaled]
        self.not_in_the_journal = [row for row, is_journaled in zip(rows, journaled) if not is_journaled]
        self.gateway.record_fills(self.in_the_journal)

    def short(self) -> dict:
        """Per name and side, the signed shares of the sleeve's executions that are not rows of its journal:
        what `reconcile` would add (decision 70). Until then this was a per-name SUM set against the
        journal's sum, in which an unjournaled purchase and an unjournaled sale of one name cancel, and
        which an unjournaled sale alone never made short."""
        short: dict = {}
        for row in self.not_in_the_journal:
            key = (row.ticker, 'sold' if row.quantity < 0 else 'bought')
            short[key] = short.get(key, 0.0) + row.quantity
        return short

    def not_ended(self) -> list:
        return sorted(order.order_id for order in self.orders if order.status not in ENDED)

    def is_answered_as_its_own_orders_and_journal_say(self):
        """Today's whole answer, with its code: UNRECONCILED_EXECUTIONS when an execution of the sleeve is
        not a row of its journal - whatever is working - naming each name and side with the signed shares
        missing; else ORDERS_WORKING naming exactly the orders that have not ended; else nothing.
        Returns the code (None: not refused)."""
        short, not_ended = self.short(), self.not_ended()
        # `reconcile --dry-run` and the check are one answer: what the dry run would add is exactly the
        # executions the model did not journal - and the check refuses for them, and for nothing else
        would_add = reconcile_sleeve(self.sleeve, self.gateway, dry_run=True, now=NOW).unjournaled
        assert sorted(fill.exec_id for fill in would_add) == sorted(row.exec_id for row in self.not_in_the_journal)
        assert all(fill.sleeve == self.sleeve for fill in would_add)
        try:
            check_journal_current(self.sleeve, self.gateway, now=NOW)
        except Refusal as refusal:
            code, message = refusal.code, refusal.message
        else:
            code, message = None, ''
        if short:
            event('a name is short')
            assert code == 'UNRECONCILED_EXECUTIONS', (short, not_ended, message)
            figures = re.search(r'ticker\(s\): (.*?)\. The sleeve would be read wrong', message).group(1)
            listed = {(name, 'sold' if quantity.startswith('-') else 'bought'): float(quantity)
                      for name, quantity in re.findall(r'([A-Z]+) ([+-][0-9.e+-]+)', figures)}
            assert listed == short, message                                              # those, and no other
            assert ('would be bought again' in message) == any(side == 'bought' for _, side in short)
            assert ('still counted as held' in message) == any(side == 'sold' for _, side in short)
        elif not_ended:
            event('current, and an order has not ended')
            assert code == 'ORDERS_WORKING', (not_ended, message)
            assert f'has not reported {len(not_ended)} order(s) of sleeve {self.sleeve} finished: ' in message
            listed = re.findall(r'order (\d+) \(proposal #(\d+), ([A-Za-z]+), ', message)
            assert sorted(int(order_id) for order_id, _, _ in listed) == not_ended       # those, and no other
            by_id = {order.order_id: order for order in self.orders}
            assert all((int(proposal), status) == (by_id[int(order_id)].proposal_id, by_id[int(order_id)].status)
                       for order_id, proposal, status in listed)
        else:
            event('current, and every order has ended')
            assert code is None, message
        assert (code == 'UNRECONCILED_EXECUTIONS') == bool(would_add)                     # exactly when
        return code

    def everything_a_command_could_change(self) -> tuple:
        gateway = self.gateway
        return (list(gateway.proposals), list(gateway.recorded), json.dumps(gateway.journal, sort_keys=True),
                dict(gateway.groups))


@pytest.fixture(scope='module')
def three_names(tmp_path_factory):
    return write_targets(tmp_path_factory.mktemp('targets'),
                         make_doc(weights={'AAA': 0.25, 'BBB': 0.25, 'CCC': 0.25}))


@settings(max_examples=300, deadline=None)
@given(orders=st.lists(_proposals, min_size=1, max_size=5), journaled=_flags)
def test_the_check_passes_exactly_when_no_name_is_short_and_every_order_has_ended(orders, journaled, three_names):
    """... and whenever it does not pass, `plan` and `propose` exit 1 with that refusal having created no
    proposal and no group, written no journal row and priced nothing.

    (Short is by execution, not by sum - decision 70, BUG-124: an unjournaled SALE is short like an
    unjournaled purchase, and the two of one name do not cancel. Until then a journal that held MORE
    than executed passed here; it was finding WP16-F3 of tests/test_rebalance_machine.py.)"""
    history = History(orders, journaled)
    code = history.is_answered_as_its_own_orders_and_journal_say()
    if code is None:
        return
    before = history.everything_a_command_could_change()
    history.gateway.calls.clear()
    for command in ('plan', 'propose'):
        exit_code, out, err = run([command, str(three_names), *TODAY, '--band-pct', '0'], history.gateway)
        assert (exit_code, out) == (1, '') and err.startswith(f'refused ({code}): '), (command, exit_code, err)
    assert history.everything_a_command_could_change() == before
    assert not {'price', 'propose', 'ensure_group', 'record_fills'} & history.gateway.method_names


@settings(max_examples=150, deadline=None)
@given(mine=st.lists(_proposals, min_size=1, max_size=3), theirs=st.lists(_proposals, min_size=1, max_size=3),
       journaled=_flags, theirs_journaled=_flags)
def test_a_sleeve_is_answered_by_its_own_orders_whatever_another_sleeves_are_doing(mine, theirs, journaled,
                                                                                   theirs_journaled):
    """Two sleeves in one account, one proposal store and one journal table, trading the same names."""
    other = History(theirs, theirs_journaled, sleeve='beta')
    one = History(mine, journaled, sleeve='s2p', beside=other)
    one.is_answered_as_its_own_orders_and_journal_say()
    other.is_answered_as_its_own_orders_and_journal_say()
