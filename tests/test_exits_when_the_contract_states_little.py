"""What reaches the broker for an EXIT whose contract says little about itself.

Owner decision 26 (the interim refusals for BUG-27, fix unit D84) refuses an
OPENING in two states:

* a trading-filter rule is configured and the contract leaves blank the field
  that rule reads (no symbol under a symbol rule, no security type under a
  type rule, no listing venue under a venue rule). D84 built the rule and the
  gate's question (``RiskGate.check_instrument(..., opening=True)``); the two
  opening checks of the order paths do not ask it yet (handed back: landed
  tests pin the call's shape and the refusal's words). This file holds for
  the exits either way, and was run with that line in place as well;
* the contract states a multiplier that is not a positive finite number
  ('0', '-1', 'inf', 'nan', text): the opening is then not evaluable. In
  force since D84.

"For anything that opens exposure" is the owner's sentence, and an exit is
never refusable. This file is that half, measured: the exits below are sent in
exactly those states, and what reaches the broker is what reaches it for the
same exit with a contract that describes its instrument in full. Every
expectation is written out, so the file passes unchanged on the tree before
the unit and on the tree with it - it was committed first, on the base, for
that reason.

Two stacks:

* the gate harness (``tests/gate_harness.py``: the real Trader methods, the
  real RiskGate with the filter, the real flip splitter and placement
  chokepoint, a fake broker) on BOTH order paths - a plain close, a partial
  close, the cover of a short, the reduction half of an order through zero, a
  strategy's close, and a close beside the caller's own working stop;
* the real stack of ``tests/reconnect_harness.py`` (a real ``IB`` on a
  protobuf gateway, no risk gate), for the multiplier: the nineteen exits of
  ``tests/test_exits_after_refused_publication.py`` with every instrument's
  multiplier replaced by one that is no number an order can be valued with,
  compared frame by frame with the same exits undisturbed.
"""

from __future__ import annotations

import copy
import logging

import pytest
from ib_async import Contract, Stock

import test_exits_after_refused_publication as exits
from gate_harness import PATHS, audit, gate_trader, place, placed, shut_down
from trader.trading.trading_filter import TradingFilter


def _with_multiplier(text):
    def stated():
        contract = audit()
        contract.multiplier = text
        return contract
    return stated


# conId 100 is AUDIT, a NASDAQ-listed stock. Each state is (the filter in force, the contract the
# caller sends). In the first the contract is whole and no filter is configured: the control.
STATES = {
    'described': (TradingFilter(), audit),
    # a rule of one kind, and a contract that leaves that kind blank
    'no-symbol': (TradingFilter(denylist=['AUDIT']),
                  lambda: Contract(conId=100, secType='STK', exchange='SMART',
                                   primaryExchange='NASDAQ', currency='USD')),
    'no-security-type': (TradingFilter(deny_sec_types=['STK']),
                         lambda: Contract(conId=100, symbol='AUDIT', exchange='SMART',
                                          primaryExchange='NASDAQ', currency='USD')),
    'no-listing-venue': (TradingFilter(deny_exchanges=['NASDAQ']),
                         lambda: Stock('AUDIT', 'SMART', 'USD', conId=100)),
    'no-listing-venue-allow-list': (TradingFilter(exchanges=['SMART', 'NASDAQ', 'NYSE']),
                                    lambda: Stock('AUDIT', 'SMART', 'USD', conId=100)),
    'only-a-conid': (TradingFilter(denylist=['AUDIT'], deny_sec_types=['STK'],
                                   deny_exchanges=['NASDAQ', 'NYSE']),
                     lambda: Contract(conId=100, exchange='SMART', currency='USD')),
    # a multiplier that is not a positive finite number
    'multiplier-0': (TradingFilter(), _with_multiplier('0')),
    'multiplier-negative': (TradingFilter(), _with_multiplier('-1')),
    'multiplier-inf': (TradingFilter(), _with_multiplier('inf')),
    'multiplier-nan': (TradingFilter(), _with_multiplier('nan')),
    'multiplier-text': (TradingFilter(), _with_multiplier('abc')),
}

_every_state = pytest.mark.parametrize('state', list(STATES))
_both_paths = pytest.mark.parametrize('path', PATHS)


async def _exit(path, state, held, action, quantity, *, limit=None, owner=None, durable=None, before=None):
    """Hold ``held`` AUDIT, send one order in ``state``; returns the trader
    and the reply. ``before`` runs after the book is set and before the order
    (the working stop)."""
    rule, stated = STATES[state]
    trader, books = gate_trader(durable_dir=durable)
    trader.risk_gate.trading_filter = rule
    books.hold(audit(), held)
    try:
        if before is not None:
            await before(trader, stated())
        result = await place(trader, path, stated(), action, quantity, limit=limit, algo_name=owner)
    finally:
        shut_down(trader)
    return trader, result


def _not_judged(caplog):
    """The exit-path observation said nothing: the filter was asked what it
    is asked today, and no rule of these states refuses what it can read."""
    assert 'would have been blocked by trading filter' not in caplog.text


@pytest.mark.asyncio
@_both_paths
@_every_state
async def test_a_plain_close_is_placed_whole(path, state, caplog):
    caplog.set_level(logging.WARNING)
    trader, result = await _exit(path, state, 100, 'SELL', 100)
    assert result.is_success(), result.error
    assert placed(trader) == [(100, 'SELL', 100.0, 'MKT', None)]
    _not_judged(caplog)


@pytest.mark.asyncio
@_both_paths
@_every_state
async def test_a_partial_close_is_placed_as_asked(path, state, caplog):
    caplog.set_level(logging.WARNING)
    trader, result = await _exit(path, state, 100, 'SELL', 40, limit=10.02)
    assert result.is_success(), result.error
    assert placed(trader) == [(100, 'SELL', 40.0, 'LMT', 10.02)]
    _not_judged(caplog)


@pytest.mark.asyncio
@_both_paths
@_every_state
async def test_the_cover_of_a_short_is_placed_whole(path, state, caplog):
    caplog.set_level(logging.WARNING)
    trader, result = await _exit(path, state, -25, 'BUY', 25, limit=9.98)
    assert result.is_success(), result.error
    assert placed(trader) == [(100, 'BUY', 25.0, 'LMT', 9.98)]
    _not_judged(caplog)


@pytest.mark.asyncio
@_both_paths
@_every_state
async def test_the_reduction_half_of_an_order_through_zero_is_placed(path, state):
    """Held 10, SELL 15: a close of 10 and a new short of 5. The close is the
    first order out and is the whole holding in every state. What becomes of
    the 5 is the OPENING's business (the gates' and, with D84, the two
    refusals'): if it is placed it is those 5 and nothing else."""
    trader, _ = await _exit(path, state, 10, 'SELL', 15, limit=10.02)
    orders = placed(trader)
    assert orders[:1] == [(100, 'SELL', 10.0, 'LMT', 10.02)]
    assert orders[1:] in ([], [(100, 'SELL', 5.0, 'LMT', 10.02)])


@pytest.mark.asyncio
@_both_paths
@_every_state
async def test_a_strategys_close_is_placed_whole_under_its_name(path, state, caplog):
    caplog.set_level(logging.WARNING)
    trader, result = await _exit(path, state, 100, 'SELL', 100, owner='orb_audit')
    assert result.is_success(), result.error
    assert placed(trader) == [(100, 'SELL', 100.0, 'MKT', None)]
    assert str(trader.placed[0].order.orderRef).split('|mmr:', 1)[0] == 'orb_audit'
    _not_judged(caplog)


@pytest.mark.asyncio
@_both_paths
@_every_state
async def test_a_close_beside_the_callers_own_stop_replaces_the_stop_and_is_placed_whole(tmp_path, path, state):
    """Under a durable intent (the branch production takes): a protective
    stop for the whole holding is working, then the close. The stop is placed
    in every state (a standalone stop is exit-class), it is cancelled to make
    room, and the close goes out for all 100."""
    async def a_working_stop(trader, contract):
        stop = await trader.place_standalone_order(
            contract, 'SELL', 100, 'STP', aux_price=9.0, client_intent_id='the-stop')
        assert stop.is_success(), stop.error

    trader, result = await _exit(path, state, 100, 'SELL', 100, durable=tmp_path, before=a_working_stop)
    assert result.is_success(), result.error
    assert [(row[1], row[2], row[3]) for row in placed(trader)] == [
        ('SELL', 100.0, 'STP'), ('SELL', 100.0, 'MKT')]
    stop, close = trader.placed
    assert stop.orderStatus.status in ('Cancelled', 'ApiCancelled', 'PendingCancel'), stop.orderStatus.status
    assert close.orderStatus.status not in ('Cancelled', 'ApiCancelled', 'Inactive')


# ------------------------------------------------------------------ the real stack: the multiplier

INSTRUMENTS = ('AAPL', 'BHP', 'EURUSD', 'ES', 'CALLS')
AS_LISTED = {name: getattr(exits, name) for name in INSTRUMENTS}
UNUSABLE = ('0', '-1')


def _drive(tmp_path, multiplier, exit_):
    """One world of the nineteen-exits file; once it is up (the book and the
    gateway hold the instruments as listed), every contract the exit SENDS
    states ``multiplier``."""
    def the_caller_states_a_multiplier(world):
        exits.CONTROL(world)
        if multiplier is None:
            return
        for name in INSTRUMENTS:
            stated = copy.copy(AS_LISTED[name])
            stated.multiplier = multiplier
            setattr(exits, name, stated)

    try:
        return exits.drive(tmp_path, the_caller_states_a_multiplier, exit_)
    finally:
        for name in INSTRUMENTS:
            setattr(exits, name, AS_LISTED[name])


def _without_the_stated_multiplier(frames):
    """The frames whole - contract, action, quantity, type, prices, time in
    force, account, owner, parent, transmit - except the one field the caller
    changed. (The intent id an order carries is the exit's own in both.)"""
    out = []
    for kind, what in frames:
        if kind == 'place':
            what = {**what, 'contract': {k: v for k, v in what['contract'].items() if k != 'multiplier'}}
        out.append((kind, what))
    return out


@pytest.fixture(scope='module')
def as_listed(tmp_path_factory):
    return {exit_: _drive(tmp_path_factory.mktemp(f'listed-{exit_.__name__}'), None, exit_)
            for exit_ in exits.EXITS}


@pytest.mark.parametrize('multiplier', UNUSABLE)
def test_on_the_real_stack_every_exit_reaches_the_broker_whatever_multiplier_its_contract_states(
        tmp_path, as_listed, multiplier):
    different = []
    for exit_ in exits.EXITS:
        directory = tmp_path / exit_.__name__
        directory.mkdir()
        record = _drive(directory, multiplier, exit_)
        control = as_listed[exit_]
        # the state was in force: every order that left names the multiplier the caller stated
        assert [what['contract'].get('multiplier') for kind, what in record['frames'] if kind == 'place'] == [
            float(multiplier)] * len([entry for entry in exits.SENT[exit_] if entry[0] == 'place']), exit_.__name__
        assert exits._summary(control['frames']) == [
            entry if entry[0] == 'cancel' else entry[:2] + (float(entry[2]),) + entry[3:]
            for entry in exits.SENT[exit_]], exit_.__name__
        if _without_the_stated_multiplier(record['frames']) != _without_the_stated_multiplier(control['frames']):
            different.append((exit_.__name__, 'frames', record['frames'], control['frames']))
        for what in ('replies', 'loop_errors'):
            if record[what] != control[what]:
                different.append((exit_.__name__, what, record[what], control[what]))
    assert different == [], f'{len(different)} difference(s) from the exits as listed; the first: {different[0]}'
