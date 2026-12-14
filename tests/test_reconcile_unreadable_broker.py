"""reconcile_with_broker: what it concludes, and what it may not conclude unread.

``Trader.reconcile_with_broker`` compares APPROVED / EXECUTED proposals and the
account's positions with the broker's open orders, executions and positions,
and says what to do about a proposal that is stuck. Its one test passed three
empty lists; the three loops that turn ib_async objects into the report's rows
and every failure branch were executed by nothing.

Here the reads go through the production stack to the scripted gateway
(``tests/broker_truth_harness.py``): a working buy, a filled short sale, a
short position with and without its buy-to-cover stop, and a second account
of the same login holding and working the same instrument.

BUG-47 is held at the end: a read that FAILED was turned into "the broker has
nothing", and the report then said of an order that is working, or filled,
"no matching IB order/fill found - safe to re-evaluate". Repaired 2026-12-14
(the report names the read and says the proposal is not verified); what the
repaired report says, read by read, is tests/test_reconcile_failed_reads.py.
"""
import asyncio
from unittest.mock import AsyncMock

import pytest

from broker_truth_harness import SESSION, broker_order, broker_stack, control, stock
from trader.data.proposal_store import ProposalStore
from trader.trading.proposal import ExecutionSpec, TradeProposal

ACCOUNT, MASTER = 'DU_RECONCILE', 'U_MASTER'
AAA, BBB = stock('AAA', 111), stock('BBB', 222)


def approved(trader, symbol, action, quantity, limit) -> int:
    """A proposal whose approve() timed out: APPROVED, no order ids recorded."""
    store = ProposalStore(trader.duckdb_path)
    proposal_id = store.add(TradeProposal(symbol=symbol, action=action, quantity=float(quantity),
                                          execution=ExecutionSpec(order_type='LIMIT', limit_price=float(limit))))
    control(store.try_transition(proposal_id, 'PENDING', 'APPROVED'), 'the proposal is APPROVED')
    return proposal_id


def findings(report, proposal_id=None, symbol=None):
    return [finding for finding in report['findings']
            if (proposal_id is None or finding['proposal_id'] == proposal_id)
            and (symbol is None or finding['symbol'] == symbol)]


def working_buy(gateway):
    order = broker_order(AAA, order_id=41, perm_id=4141, account=ACCOUNT, action='BUY', quantity=100,
                         owner='proposal', intent='i-buy', lmtPrice=10)
    gateway.orders.append(order)
    return order


def filled_short_sale(gateway):
    order = broker_order(BBB, order_id=42, perm_id=4242, account=ACCOUNT, action='SELL', quantity='40.5',
                         owner='proposal', intent='i-short', lmtPrice=20)
    gateway.orders.append(order)
    gateway.execute(order, '40.5', '20.25', exec_id='short-fill', at=SESSION.at, heard=False)
    return order


# ---------------------------------------------------------------------------------------------
# With the broker readable: the three ways an APPROVED proposal can stand
# ---------------------------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_an_approved_proposal_whose_order_is_working_is_critical(tmp_path):
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        working_buy(stack.gateway)
        await stack.connect()
        proposal_id = approved(stack.trader, 'AAA', 'BUY', 100, 10)
        report = await stack.trader.reconcile_with_broker()
        finding, = findings(report, proposal_id)
        assert (finding['kind'], finding['severity'], finding['symbol']) == ('approved_order_working', 'critical', 'AAA')
        assert (report['diverged'], report['checked_proposals'], report['ib_open_orders']) == (True, 1, 1)


@pytest.mark.asyncio
async def test_an_approved_short_sale_that_has_filled_is_critical_and_says_do_not_re_approve(tmp_path):
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        filled_short_sale(stack.gateway)
        await stack.connect()
        proposal_id = approved(stack.trader, 'BBB', 'SELL', '40.5', 20)
        report = await stack.trader.reconcile_with_broker()
        finding, = findings(report, proposal_id)
        assert (finding['kind'], finding['severity']) == ('approved_likely_filled', 'critical')
        assert 'do NOT re-approve' in finding['detail']
        assert (report['ib_executions'], report['ib_open_orders']) == (1, 0)


@pytest.mark.asyncio
async def test_an_approved_proposal_the_broker_knows_nothing_of_may_be_re_evaluated(tmp_path):
    """The legitimate reading of an empty answer: the broker WAS read."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        working_buy(stack.gateway)                       # an AAA buy is working ...
        await stack.connect()
        proposal_id = approved(stack.trader, 'BBB', 'BUY', 10, 19)       # ... but nothing for this BBB proposal
        report = await stack.trader.reconcile_with_broker()
        finding, = findings(report, proposal_id)
        assert (finding['kind'], finding['severity']) == ('approved_no_broker_record', 'warning')
        assert 'safe to re-evaluate' in finding['detail']


# ---------------------------------------------------------------------------------------------
# Positions: sign, protection and the other account
# ---------------------------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_a_short_position_is_protected_by_a_buy_stop_and_reported_when_it_has_none(tmp_path):
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway = stack.gateway
        gateway.hold_position(ACCOUNT, BBB, '-40.5', '20.25')
        gateway.hold_position(ACCOUNT, AAA, 100, '10.5')
        gateway.orders.append(broker_order(AAA, order_id=31, perm_id=3131, account=ACCOUNT, action='SELL',
                                           quantity=100, order_type='STP', owner='orb', intent='i-stop',
                                           status='PreSubmitted', auxPrice=9.5))
        await stack.connect()

        report = await stack.trader.reconcile_with_broker()
        assert report['checked_positions'] == 2
        short, = findings(report, symbol='BBB')
        assert (short['kind'], short['severity']) == ('unprotected_position', 'warning')
        assert '(BUY)' in short['detail'] and '-40.5' in short['detail']
        assert findings(report, symbol='AAA') == [], 'the long has its sell stop'

        gateway.orders.append(broker_order(BBB, order_id=32, perm_id=3232, account=ACCOUNT, action='BUY',
                                           quantity='40.5', order_type='STP', owner='vwap', intent='i-cover',
                                           auxPrice=22))
        again = await stack.trader.reconcile_with_broker()
        assert again['findings'] == [] and again['diverged'] is False


@pytest.mark.asyncio
async def test_a_market_order_to_close_is_not_protection(tmp_path):
    """Long 100 AAA; the only order on its exit side is a MARKET sell that IB
    is holding for the open (what a close sent outside the regular session
    leaves behind). The report counts stops, trailing stops and limits as
    protection: until that order trades nothing bounds the loss, so the
    position is reported - and stops being reported once a stop is working."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway = stack.gateway
        gateway.hold_position(ACCOUNT, AAA, 100, '10.5')
        gateway.orders.append(broker_order(AAA, order_id=33, perm_id=3333, account=ACCOUNT, action='SELL',
                                           quantity=100, order_type='MKT', owner='close', intent='i-close',
                                           status='PreSubmitted'))
        await stack.connect()

        report = await stack.trader.reconcile_with_broker()
        assert report['ib_open_orders'] == 1, 'control: the held market order was read'
        finding, = findings(report, symbol='AAA')
        assert (finding['kind'], finding['severity']) == ('unprotected_position', 'warning')

        gateway.orders.append(broker_order(AAA, order_id=31, perm_id=3131, account=ACCOUNT, action='SELL',
                                           quantity=100, order_type='STP', owner='orb', intent='i-stop',
                                           status='PreSubmitted', auxPrice=9.5))
        again = await stack.trader.reconcile_with_broker()
        assert again['ib_open_orders'] == 2 and findings(again, symbol='AAA') == []


@pytest.mark.asyncio
async def test_positions_of_the_other_account_are_not_reconciled(tmp_path):
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        stack.gateway.hold_position(MASTER, AAA, 5000, 10)
        await stack.connect()
        report = await stack.trader.reconcile_with_broker()
        assert (report['checked_positions'], report['findings']) == (0, [])


@pytest.mark.asyncio
async def test_another_account_s_stop_does_not_protect_this_account_s_position(tmp_path):
    """Long 100 AAA here with no exit working. The master account, which
    holds AAA too, has a sell stop on it. Our position is still unprotected."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway = stack.gateway
        gateway.hold_position(ACCOUNT, AAA, 100, '10.5')
        gateway.hold_position(MASTER, AAA, 5000, 10)
        await stack.connect()
        alone = findings(await stack.trader.reconcile_with_broker(), symbol='AAA')
        control([finding['kind'] for finding in alone] == ['unprotected_position'],
                'reported as unprotected while nobody has an order on AAA')

        gateway.orders.append(broker_order(AAA, order_id=31, perm_id=9131, account=MASTER, action='SELL',
                                           quantity=5000, order_type='STP', owner='desk', client_id=9, auxPrice=9))
        beside = await stack.trader.reconcile_with_broker()
        assert [finding['kind'] for finding in findings(beside, symbol='AAA')] == ['unprotected_position']


@pytest.mark.asyncio
@pytest.mark.parametrize('order_type, price', [('STP', {'auxPrice': 9}), ('LMT', {'lmtPrice': 12}),
                                               ('TRAIL', {'auxPrice': 1})])
async def test_only_an_exit_of_the_pinned_account_ends_the_unprotected_finding(tmp_path, order_type, price):
    """BUG-138, both sides of the rule on the real stack. The master account's
    stop, limit or trailing stop on AAA is read (it is in the open-order
    count) and protects nothing here: the finding stands, a warning, and the
    report is diverged. The same order in the PINNED account ends it - the
    rule is about whose order it is, not about a second order being there."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway = stack.gateway
        gateway.hold_position(ACCOUNT, AAA, 100, '10.5')
        gateway.hold_position(MASTER, AAA, 5000, 10)
        gateway.orders.append(broker_order(AAA, order_id=31, perm_id=9131, account=MASTER, action='SELL',
                                           quantity=5000, order_type=order_type, owner='desk', client_id=9, **price))
        await stack.connect()

        report = await stack.trader.reconcile_with_broker()
        assert report['ib_open_orders'] == 1, 'control: the other account\'s order was read'
        finding, = findings(report, symbol='AAA')
        assert (finding['kind'], finding['severity']) == ('unprotected_position', 'warning')
        assert finding['detail'] == 'position 100 AAA has no protective (SELL) stop/limit order at IB'
        assert report['diverged'] is True and report['checked_positions'] == 1

        gateway.orders.append(broker_order(AAA, order_id=32, perm_id=3232, account=ACCOUNT, action='SELL',
                                           quantity=100, order_type=order_type, owner='orb', intent='i-exit',
                                           **price))
        ours = await stack.trader.reconcile_with_broker()
        assert ours['ib_open_orders'] == 2 and findings(ours, symbol='AAA') == []


@pytest.mark.asyncio
async def test_a_sleeve_member_beside_another_account_s_stop_is_unprotected_by_design(tmp_path):
    """The same position as a member of a rebalance sleeve: info, as with nobody's order on it."""
    from trader.data.position_groups import PositionGroupStore
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        groups = PositionGroupStore(stack.trader.duckdb_path)
        groups.create_group('sleeve_paper')
        groups.add_member('sleeve_paper', 'AAA')
        gateway = stack.gateway
        gateway.hold_position(ACCOUNT, AAA, 100, '10.5')
        gateway.orders.append(broker_order(AAA, order_id=31, perm_id=9131, account=MASTER, action='SELL',
                                           quantity=5000, order_type='STP', owner='desk', client_id=9, auxPrice=9))
        await stack.connect()
        finding, = findings(await stack.trader.reconcile_with_broker(), symbol='AAA')
        assert (finding['kind'], finding['severity']) == ('unprotected_by_design', 'info')


@pytest.mark.asyncio
async def test_another_account_s_working_buy_still_holds_an_approved_proposal_critical(tmp_path):
    """What BUG-138 deliberately leaves alone: proposals are matched to open
    orders without the account. Scoping that would turn `approved_order_working`
    (critical: do not re-approve) into "safe to re-evaluate" - the permitting
    direction, and the owner's."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway = stack.gateway
        gateway.orders.append(broker_order(AAA, order_id=51, perm_id=9151, account=MASTER, action='BUY',
                                           quantity=100, owner='desk', client_id=9, lmtPrice=10))
        await stack.connect()
        proposal_id = approved(stack.trader, 'AAA', 'BUY', 100, 10)
        finding, = findings(await stack.trader.reconcile_with_broker(), proposal_id=proposal_id)
        assert (finding['kind'], finding['severity']) == ('approved_order_working', 'critical')


# ---------------------------------------------------------------------------------------------
# BUG-47
# ---------------------------------------------------------------------------------------------
def nothing_at_the_broker(_gateway):
    return None


UNREADABLE = {
    'open orders unreadable, order working': (['get_open_orders'], working_buy, ('AAA', 'BUY', 100, 10)),
    'executions unreadable, order filled': (['get_executions'], filled_short_sale, ('BBB', 'SELL', '40.5', 20)),
    # The broker really has nothing for the proposal - which MMR cannot know: it read neither list.
    'neither readable, nothing at the broker': (['get_open_orders', 'get_executions'], nothing_at_the_broker,
                                                ('AAA', 'BUY', 100, 10)),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('case', list(UNREADABLE))
async def test_a_broker_that_could_not_be_read_is_not_reported_as_a_broker_with_nothing(tmp_path, case):
    """BUG-47: a failed get_open_orders() / get_executions() became an empty
    list, and reconcile_with_broker reported "no matching IB order/fill found
    - safe to re-evaluate" for an order it could not look for.

    The read that would show the proposal's order - working, filled, or
    absent - fails. The report may say it does not know; it may not tell the
    operator - or a loop - that the proposal can be approved again. (With the
    reads working the first two cases are critical findings and the third is
    the legitimate "safe to re-evaluate": the tests above.)"""
    reads, at_the_broker, proposal = UNREADABLE[case]
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        at_the_broker(stack.gateway)
        await stack.connect()
        proposal_id = approved(stack.trader, *proposal)
        for read, failure in zip(reads, (asyncio.TimeoutError('timed out'), ConnectionError('socket down'))):
            setattr(stack.trader.client, read, AsyncMock(side_effect=failure))

        report = await stack.trader.reconcile_with_broker()
        # Nothing here says what a correct report looks like - one finding for
        # the proposal, a single "broker unreadable" marker and no finding, or
        # something else: only what it may not say. (Before the repair it had
        # exactly one finding for the proposal, the one refused below.)
        for finding in findings(report, proposal_id):
            assert finding['kind'] != 'approved_no_broker_record'
            assert 'safe to re-evaluate' not in finding['detail']
