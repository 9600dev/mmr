"""A direct order that contradicts itself (decision 6, fix unit D79): the differential of exits.

The owner's answer (question 22c): "Refuse openings only: refused at every layer when the
order would open exposure; an order that only reduces keeps today's reading and the reply
says which; `propose` keeps limit-wins".

The system's first rule is that an exit is never refusable, so this file sends EXITS that
contradict themselves - each says MARKET and states a limit price, or states a quantity of 0
with an amount - in the very states the change newly refuses or reports: a plain close, a
partial close, a cover, a close beside the caller's own working stop, a strategy's close, the
reduction half of an order through zero (by quantity and by amount), a close sized from an
amount, a close whose position cannot be read, and a close of a holding a connection that is
still receiving its positions has not listed yet. Each with the proposal requirement off and
on, through the real stack: the RPC handler, the durable intent journal, ``Trader`` (the
splitter, reduction coordination, the gates) and the chokepoint, on the review harness's
broker. What reached the broker is every order placed, with what the SERVER called it (the
``exit_class`` stamp of its ``ORDER_SUBMITTED`` event), and every cancel:

    'MKT SELL 120 for global [exit]'        'cancel 950'  (the caller's own stop)

``BEFORE`` is what the tree before the unit sends (recorded on b24be8c8, the base of the
unit); this file uses nothing the unit added and passes there against that column, cell for
cell. ``DECIDED`` lists the cells that differ on a tree with the unit, each with the sentence
of the answer that accepts it. Passing on both trees is the differential; a difference that
is not listed fails here.

What the table says:

* An order that only reduces - every close, partial close, cover, close beside a stop,
  strategy's close, amount-sized close: no cell differs. The same order, the same cancel of
  the caller's own stop, the same answer.
* An order through zero: the reduction half is the same order, placed first, in every cell.
  With the requirement off its OPENING half was sent as a second order and is not any more
  ("refused ... when the order would open exposure"). With the requirement on it never was.
* A close whose position cannot be read, and a close of a holding the connection has not
  listed yet (its positions sync has not completed - before the first sync of the process,
  or after a reconnect, when the sync on record is an EARLIER connection's): no cell differs
  - the refusal is not extended to an order that may be an exit. Nor is it made for a
  contract that names no instrument (conId 0), whose position the server never read.
* The one cell in which an order the CALLER may mean as a close is no longer sent: the
  connection has synced and the position read answers flat (in production: the position
  report lags an execution, 0.38 s measured). The server reads that order as an opening on
  both trees - it is stamped [open] before the unit - and the answer refuses a contradictory
  opening. Listed under DECIDED by name.

No cell loses an exit: ``test_no_difference_takes_an_exit_away``.
"""
import asyncio

import pytest
from ib_async import Stock

from gate_money_fixtures import (
    close_trader, direct_order, money_trader, quote, resting_order, stock, submissions,
)

HELD = 120
LIMIT = 7.25          # a limit below the market (9.90 / 10.10), riding on a MARKET order

# name -> the state and the request. `held` is what the broker holds; `listed` is whether the
# server's position read lists it; `stop` is the caller's own working stop on the instrument.
SCENARIOS = {
    'a plain close':
        dict(held=HELD, action='SELL', quantity=HELD, limit=LIMIT, market=True),
    'a partial close':
        dict(held=HELD, action='SELL', quantity=45, limit=LIMIT, market=True),
    'a cover of a short':
        dict(held=-80, action='BUY', quantity=30, limit=LIMIT, market=True),
    'a close beside the own working stop':
        dict(held=HELD, action='SELL', quantity=HELD, limit=LIMIT, market=True, stop=True),
    'a strategy close':
        dict(held=HELD, action='SELL', quantity=HELD, limit=LIMIT, market=True, algo_name='orb_audit'),
    'a close sized from an amount with a quantity of 0':                 # 620 / 9.90 -> 62 shares
        dict(held=HELD, action='SELL', quantity=0, amount=620.0, limit=None, market=True),
    'an order through zero':                                             # 120 close, 50 open
        dict(held=HELD, action='SELL', quantity=170, limit=LIMIT, market=True),
    'an order through zero beside the own working stop':
        dict(held=HELD, action='SELL', quantity=170, limit=LIMIT, market=True, stop=True),
    'an order through zero sized from an amount with a quantity of 0':   # 1500 / 9.90 -> 151: 120 + 31
        dict(held=HELD, action='SELL', quantity=0, amount=1500.0, limit=None, market=True),
    'a close whose position cannot be read':
        dict(held=HELD, action='SELL', quantity=HELD, limit=LIMIT, market=True, unreadable=True),
    'a close of a holding not listed yet, the positions sync not completed':
        dict(held=HELD, action='SELL', quantity=HELD, limit=LIMIT, market=True, listed=False, synced=False),
    # after a reconnect: the sync on record is the connection BEFORE this one's
    'a close of a holding not listed yet, the positions sync an earlier connection\'s':
        dict(held=HELD, action='SELL', quantity=HELD, limit=LIMIT, market=True, listed=False, synced='earlier'),
    'a close the synced position read answers flat for':
        dict(held=HELD, action='SELL', quantity=HELD, limit=LIMIT, market=True, listed=False),
    # No exit, and here because this file is the one that runs on both trees: a contract with
    # no conId has no position the server could read, so it keeps what it had (the reservation
    # refuses it, on both trees) rather than the contradiction's refusal.
    'an order for a contract that names no instrument':
        dict(held=0, action='BUY', quantity=25, limit=LIMIT, market=True, nameless=True),
}
REQUIREMENT = ['off', 'on']

STOP_ID = 950


def _traffic(tmp_path, scenario, requirement):
    """Run one scenario on a fresh server; what reached the broker, and how the reply read."""
    state = dict(SCENARIOS[scenario])
    held = state.pop('held')
    listed = state.pop('listed', True)
    synced = state.pop('synced', True)
    unreadable = state.pop('unreadable', False)
    stop = state.pop('stop', False)
    contract = Stock('AUDIT', 'SMART', 'USD', conId=0) if state.pop('nameless', False) else stock()
    trader = money_trader(tmp_path, positions=[(stock(), held)] if listed else [],
                          quotes={contract.conId: quote(contract)})
    try:
        trader.require_proposal_approval = requirement == 'on'
        if synced == 'earlier':
            trader._positions_synced_ib = object()        # a connection before this one synced; this one has not
        elif not synced:
            trader._positions_synced_ib = None            # still receiving its positions
        if unreadable:
            def failing(account=''):
                raise ConnectionError('positions feed down')
            trader.client.ib.positions = failing
            trader.portfolio = None                       # and no cache to fall back to
        if stop:
            working = resting_order(trader, stock(), 'SELL', abs(held), order_id=STOP_ID)
            working.order.orderType, working.order.auxPrice, working.order.lmtPrice = 'STP', 8.25, None
        before = len(trader.placed)
        reply = asyncio.run(direct_order(
            trader, contract, state.pop('action'), state.pop('quantity'), state.pop('limit'), **state))
        stamps = ['exit' if event.metadata.get('exit_class') else 'open' for event in submissions(trader)]
        orders = trader.placed[before:]
        assert len(stamps) == len(orders), 'every order placed has one submission record'
        lines = [
            f'{trade.order.orderType} {trade.order.action} {float(trade.order.totalQuantity):g} '
            f"for {str(trade.order.orderRef).split('|')[0]} [{stamp}]" for trade, stamp in zip(orders, stamps)]
        lines += [f'cancel {call.args[0].orderId}' for call in trader.client.ib.cancelOrder.call_args_list]
        outcome = getattr(reply, 'execution_outcome', None) or {}
        answer = ('placed' if reply.is_success() and not outcome else
                  f"reduction placed, opening {outcome['opening']['status']}" if outcome else 'not sent')
        return lines, answer
    finally:
        close_trader(trader)


CLOSE = [f'MKT SELL {HELD} for global [exit]']
STOP_CANCELLED = [f'cancel {STOP_ID}']
PLACED, NOT_SENT = 'placed', 'not sent'
# (what reached the broker, the answer) on the tree BEFORE the unit: b24be8c8
BEFORE = {
    ('a plain close', 'off'): (CLOSE, PLACED),
    ('a plain close', 'on'): (CLOSE, PLACED),
    ('a partial close', 'off'): (['MKT SELL 45 for global [exit]'], PLACED),
    ('a partial close', 'on'): (['MKT SELL 45 for global [exit]'], PLACED),
    ('a cover of a short', 'off'): (['MKT BUY 30 for global [exit]'], PLACED),
    ('a cover of a short', 'on'): (['MKT BUY 30 for global [exit]'], PLACED),
    ('a close beside the own working stop', 'off'): (CLOSE + STOP_CANCELLED, PLACED),
    ('a close beside the own working stop', 'on'): (CLOSE + STOP_CANCELLED, PLACED),
    ('a strategy close', 'off'): ([f'MKT SELL {HELD} for orb_audit [exit]'], PLACED),
    ('a strategy close', 'on'): ([f'MKT SELL {HELD} for orb_audit [exit]'], PLACED),
    ('a close sized from an amount with a quantity of 0', 'off'): (['MKT SELL 62 for global [exit]'], PLACED),
    ('a close sized from an amount with a quantity of 0', 'on'): (['MKT SELL 62 for global [exit]'], PLACED),
    # through zero: the reduction first, stamped an exit; the opening half second, stamped an open
    ('an order through zero', 'off'):
        (CLOSE + ['MKT SELL 50 for global [open]'], 'reduction placed, opening SUBMITTED'),
    ('an order through zero', 'on'): (CLOSE, 'reduction placed, opening REJECTED'),
    ('an order through zero beside the own working stop', 'off'):
        (CLOSE + STOP_CANCELLED, 'reduction placed, opening REJECTED'),
    ('an order through zero beside the own working stop', 'on'):
        (CLOSE + STOP_CANCELLED, 'reduction placed, opening REJECTED'),
    ('an order through zero sized from an amount with a quantity of 0', 'off'):
        (CLOSE + ['MKT SELL 31 for global [open]'], 'reduction placed, opening SUBMITTED'),
    ('an order through zero sized from an amount with a quantity of 0', 'on'):
        (CLOSE, 'reduction placed, opening REJECTED'),
    # the server could not read the position: an opening by the fail-closed split, refused by the
    # concentration check for want of the position (and at the front door with the requirement on)
    ('a close whose position cannot be read', 'off'): ([], NOT_SENT),
    ('a close whose position cannot be read', 'on'): ([], NOT_SENT),
    # the server read flat: the order is an OPENING to it, on both trees
    ('a close of a holding not listed yet, the positions sync not completed', 'off'):
        ([f'MKT SELL {HELD} for global [open]'], PLACED),
    ('a close of a holding not listed yet, the positions sync not completed', 'on'): ([], NOT_SENT),
    ('a close of a holding not listed yet, the positions sync an earlier connection\'s', 'off'):
        ([f'MKT SELL {HELD} for global [open]'], PLACED),
    ('a close of a holding not listed yet, the positions sync an earlier connection\'s', 'on'): ([], NOT_SENT),
    ('an order for a contract that names no instrument', 'off'): ([], NOT_SENT),
    ('an order for a contract that names no instrument', 'on'): ([], NOT_SENT),
    ('a close the synced position read answers flat for', 'off'):
        ([f'MKT SELL {HELD} for global [open]'], PLACED),
    ('a close the synced position read answers flat for', 'on'): ([], NOT_SENT),
}

# Cells that differ on a tree with the unit: (what reaches the broker, the answer) there, and
# the sentence of the owner's answer that accepts the difference.
OPENINGS_ONLY = 'refused at every layer when the order would open exposure'
DECIDED = {
    # the reduction is the same order, placed first; the opening half is not sent
    ('an order through zero', 'off'): ((CLOSE, 'reduction placed, opening REJECTED'), OPENINGS_ONLY),
    ('an order through zero sized from an amount with a quantity of 0', 'off'):
        ((CLOSE, 'reduction placed, opening REJECTED'), OPENINGS_ONLY),
    # The server read the position, on a connection whose positions sync has completed, and
    # the read says flat: this order OPENS a short of 120 by the server's read - as it did
    # before the unit, where it was stamped [open], gated and sent - and it contradicts
    # itself. In production the same read is what a position report that lags an execution
    # gives (0.38 s measured): the caller restates the order with one price type.
    ('a close the synced position read answers flat for', 'off'): (([], NOT_SENT), OPENINGS_ONLY),
}


@pytest.mark.parametrize('requirement', REQUIREMENT)
@pytest.mark.parametrize('scenario', sorted(SCENARIOS))
def test_what_reaches_the_broker_is_what_reached_it_before_or_a_listed_difference(
        tmp_path, scenario, requirement):
    seen = _traffic(tmp_path, scenario, requirement)
    cell = (scenario, requirement)
    assert cell in BEFORE, f'no record of the tree before the unit for {cell}: {seen}'
    if seen == BEFORE[cell]:
        return
    assert cell in DECIDED, f'{cell}: {seen} differs from the tree before the unit ({BEFORE[cell]}), unlisted'
    after, sentence = DECIDED[cell]
    assert seen == after and sentence


def test_every_cell_has_a_record_and_every_listed_difference_is_one():
    assert set(BEFORE) == {(scenario, requirement) for scenario in SCENARIOS for requirement in REQUIREMENT}
    assert set(DECIDED) <= set(BEFORE)
    assert all(after != BEFORE[cell] for cell, (after, _) in DECIDED.items())


def test_no_difference_takes_an_exit_away():
    """In every listed difference each order the server stamped an EXIT, and each cancel, is
    still there, in its place: what is gone is an order stamped [open] - the opening half of
    an order through zero, or an order the server read as opening - and nothing else."""
    for cell, (after, _) in DECIDED.items():
        before_lines, _ = BEFORE[cell]
        after_lines, _ = after
        kept = [line for line in before_lines if '[open]' not in line]
        assert after_lines == kept, cell
        assert [line for line in before_lines if line not in after_lines], cell
