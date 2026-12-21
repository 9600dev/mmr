"""What reaches the broker when a proposal is approved - exits above all.

``MMR.approve`` is an exit path: every AutoExecutor close and every operator
close of a proposal goes ``propose`` -> ``approve`` -> the trader's expressive
order path. This file pins, order by order and cancel by cancel, what the
broker receives for the orders that path carries: a plain close, a partial
close, a limit exit, the cover of a short, an exit beside a working stop of
its own owner and beside another owner's, the two halves of a position-crossing
order, an amount-sized exit, a closing proposal that carries exit legs, an
option, a resume after a lost request and after a lost reply, the command
line, and the executor's own open, close, resumed close and close beside its
stop.

It was written as a DIFFERENTIAL for the repairs of 2026-12-11 to
``MMR.approve`` (BUG-06 the reviewed size, BUG-36 the log line for a lost
final transition, BUG-05 the replaced exits - and BUG-51 the never-sent flag,
which was built and taken out again): every scenario was run against the tree
before them and the tree after, and each test records what it saw
(``record_property('trace', ...)``, visible with ``--junitxml``) so that the
two runs can be laid side by side again. Where a test says UNCHANGED the two
traces were identical in every recorded respect - the orders, the cancels,
their order, the reply and the proposal rows; the expected values below are
the ones recorded BEFORE the repairs. Where it says CHANGED the comment states
what the older tree did.

Three repairs were taken back because of what this file did NOT measure at
first.

BUG-36 A also changed approve's REPLY for a lost final transition (success ->
UNKNOWN). Every executor scenario here ran with the cooldown switched off and
none sent a BUY signal after its close, so the file reported "the same orders"
while the executor, on that reply, had stopped recording the bar and the
cooldown of such a close and opened again seconds later. The last section
holds those two sequences; the reply is what it was, and is a decision for the
owner (``tests/test_approve_unrecorded_submission.py``).

BUG-36 B made ``mmr reject --all`` pending-only. The one scenario pinned for
it was a close whose approval, in flight when the reject landed, places it:
the same order either way, so the change was reported as touching rows and
text. It decides orders, in both directions. An executor close that has to be
RESUMED after the reject is stranded today and went out; and an OPENING whose
claim the reject reaches before the trader does is refused today (the server
authorises an opening only by an APPROVED row) and went out too. The second
is a stop taken away from an operator's command, which a repair may not do, so
the command is what it was. Both sequences are in the two ``reject --all``
sections, as they stand; the close that should go out is ``xfail(strict)``
with the decision (N5).

BUG-51 is the third, and the largest. approve does not flag its refusals
"Proposal #N not found" and "Proposal #N expired" as "nothing was sent"; the
repair was that flag and nothing else, and no review found the flag wrong.
But the AutoExecutor reads it, and files a flagged refusal REJECTED where it
files an unflagged one UNKNOWN - and five reviews each measured one more thing
that follows from that:

  * every executor scenario here was at first a close, or an opening from
    flat. For a pyramid ADD beside a holding, an add whose proposal is gone
    or expired stays unresolved today, and behind it every close of the
    holding waits, a second add is skipped and the holding cannot be
    retired - with its stop working throughout. With the repair the close
    goes out, cancelling that stop as its first step; a later add replaces
    the stop by one for the stack; a holding that has left the account is
    retired and its stop cancelled. In each, a protective order that is
    kept today is cancelled;
  * the stop the repair puts back while a refused close waits is a working
    reduction of the strategy's, and the trader reserves the strategy's
    shares for it against every other owner. Today there is no stop in that
    state, and an operator's ``mmr sell`` of those shares, an approved SELL
    proposal, the operator's own ``mmr protect``, a resize trim or another
    strategy's close goes out; with the repair it is DEFERRED, or sized
    down to what the stop leaves free. An exit-class order that is sent
    today is not sent, or is sent smaller;
  * a never-sent opening no longer counts as one. Today an unresolved
    opening is charged to the strategy manifest's turnover caps and holds
    the cooldown. With the repair an opening goes out that is refused today
    - on ANOTHER instrument, under a cap of one opening a day or an hour, or
    on the same one seconds later - and, once the freed add has been
    bought, an opening that is sent today is refused in its place;
  * and where the store's word is false - another approver's order for the
    proposal is at the trader, or on its way to it - a second order is sent
    once the executor's one read of the trader has failed, or has
    truthfully shown nothing yet.

The first two are the two things a repair of that pass was not to do; the
other two send orders that are not sent today; and none of it can be
separated inside ``MMR.approve``, which only sets a flag on a refusal. So the
repair is not in this tree. It is with the owner, and as built it is the
branch ``held/u05-with-bug51`` - where this file states each of those
scenarios as the repair makes it.

HERE each of them is stated as it is TODAY, which is how the tree before the
repairs left it: the sections from "The executor and a proposal that is gone
or has expired" onwards, each with the controls that show what the executor
and the trader do after a refusal that IS clean - a refusal by the trader -
and each docstring saying what the repair as built makes of the scenario.
(That repair also had approve read the row again after its expiry sweep, to
decide the flag. Today there is no such read, and the two tests about a
store that cannot be read at that moment say so.)

Everything runs for real except the broker: ``MMR.propose`` / ``approve``, the
proposal store, ``TraderServiceApi``, the ``Trader`` with its order lock,
intent journal, position-crossing split, reduction coordination and placement
chokepoint (the review harness's coordinated trader), and for the last
section the ``AutoExecutor`` with its intent store. The broker acknowledges
orders and cancels and never fills by itself.
"""
from __future__ import annotations

import argparse
import asyncio
import dataclasses
import datetime as dt
import functools
import json
import logging
import re
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pandas as pd
import pytest
from ib_async import Option, Position, Stock

from quote_support import live_now
from review.test_review_order_contract import _coordinated_trader, _stock
from test_auto_executor import (  # noqa: F401  (fixtures and the fixture's helpers)
    TS, _age_opening_fills, _freeze_clock, _native_open_with_protection, native_protection_owner,
    native_submit_owner,
)
from trader import mmr_cli as cli
from trader.common.reactivex import SuccessFail
from trader.data.event_store import EventStore
from trader.data.proposal_store import ProposalStore
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import Action
from trader.sdk import MMR
from trader.strategy.auto_executor import BarWork
from trader.trading.order_lifecycle import OrderLifecycleTracker
from trader.trading.position_sizing import PortfolioState
from trader.trading.proposal import ExecutionSpec
from trader.trading.risk_gate import RiskGate, RiskLimits

ACCOUNT = 'DU_REVIEW_FAKE'
STOCK, OPTION = 100, 200          # conIds


# --------------------------------------------------------------------------
# The wire: every order and every cancel the broker receives, in order
# --------------------------------------------------------------------------

def _owner(reference: str) -> str:
    """``<owner>|mmr:<intent>`` with the random part of an intent id removed."""
    owner, _, intent = str(reference or '').partition('|mmr:')
    if intent.startswith('auto-'):
        intent = 'auto-*'
    elif intent.startswith('protective'):
        intent = 'protective-*'
    elif intent.startswith('simple:'):
        intent = 'simple:*'
    elif intent.startswith('emergency-'):
        intent = 'emergency-*'
    elif intent.startswith('resize:'):
        intent = 'resize:*'
    return f'{owner}|mmr:{intent}' if intent else owner


def _price(value):
    """A price as the order carries it; ib_async's "unset" reads as None."""
    if value is None:
        return None
    value = float(value)
    return None if value > 1e300 else value


def _order_row(contract, order) -> list:
    return ['PLACE', order.orderId, order.action, order.orderType, float(order.totalQuantity),
            _price(order.lmtPrice), _price(order.auxPrice), order.tif, bool(order.outsideRth),
            bool(order.transmit), int(order.parentId or 0), bool(order.ocaGroup), _owner(order.orderRef),
            contract.secType, contract.conId, contract.exchange, order.account]


def placed(order_id, action, order_type, quantity, *, limit=None, stop=None, tif='DAY', outside_rth=True,
           owner='proposal|mmr:proposal:1', sec_type='STK', con_id=STOCK) -> list:
    """An order as the broker received it: transmitted, no parent, no OCA group, routed SMART."""
    return ['PLACE', order_id, action, order_type, float(quantity), limit, stop, tif, outside_rth,
            True, 0, False, owner, sec_type, con_id, 'SMART', ACCOUNT]


def cancelled(order_id) -> list:
    return ['CANCEL', order_id]


def record_the_wire(server) -> list:
    wire: list = []
    place = server.client.subscribe_place_order.side_effect
    cancel = server.client.ib.cancelOrder.side_effect

    async def recording_place(contract, order):
        result = await place(contract, order)
        wire.append(_order_row(contract, order))
        return result

    def recording_cancel(order, *args, **kwargs):
        wire.append(cancelled(order.orderId))
        return cancel(order, *args, **kwargs)

    server.client.subscribe_place_order.side_effect = recording_place
    server.client.ib.cancelOrder.side_effect = recording_cancel
    return wire


# --------------------------------------------------------------------------
# The stack: real SDK, proposal store, API and Trader over the fake broker
# --------------------------------------------------------------------------

class Stack:
    def __init__(self, tmp_path, *, held, contract=None):
        server = _coordinated_trader(tmp_path, held=held)
        self.contract = contract or _stock()
        if contract is not None:
            ticker = SimpleNamespace(contract=contract, last=10, close=10, ask=10, bid=10)
            server.get_positions = lambda: [Position(server.ib_account, contract, server.inventory, 10)]
            server.client.ib.tickers = lambda: [ticker]
            server.client.get_snapshot = AsyncMock(return_value=ticker)
        previous = server.order_tracker
        previous.close(timeout=1)
        if previous._journal is not None:
            previous._journal.close()
        if previous._temporary is not None:
            previous._temporary.cleanup()
        server.event_store = EventStore(server.duckdb_path)
        server.order_tracker = OrderLifecycleTracker(server.event_store)
        server.risk_gate = RiskGate(RiskLimits(), server.event_store)
        server.require_proposal_approval = True           # the deployed setting
        self.server = server
        self.api = TraderServiceApi(server)
        self.proposals = ProposalStore(server.duckdb_path)
        self.lose: list = []       # ('request' | 'reply', exception): what becomes of the next placement call
        self.before_the_trader_acts = None

        def place_expressive_order(**kwargs):
            if self.lose and self.lose[0][0] == 'request':
                raise self.lose.pop(0)[1]
            if self.before_the_trader_acts is not None:
                self.before_the_trader_acts()
            result = asyncio.run(self.api.place_expressive_order(**kwargs))
            if self.lose and self.lose[0][0] == 'reply':
                raise self.lose.pop(0)[1]
            return result

        self.rpc = SimpleNamespace(
            place_expressive_order=place_expressive_order,
            execution_snapshot=lambda **kwargs: asyncio.run(self.api.execution_snapshot(**kwargs)),
            get_snapshot=lambda contract, generic: live_now(server.client.ib.tickers()[0]),
            get_fx_rates=lambda: {'USD': 1.0},
            get_account_values=lambda: {},
            get_positions=lambda: server.get_positions(),
            get_trades=lambda: {},
        )
        sdk = MMR.__new__(MMR)
        sdk._prop_store = self.proposals
        sdk._client = SimpleNamespace(is_setup=True, rpc=lambda **kwargs: self.rpc)
        # The catalogue and the proposal-time quote are external seams; the
        # SDK's own matching, proposing and approving run as they are.
        sdk.resolve = lambda symbol, **kwargs: (
            [self.contract] if symbol in (self.contract.conId, self.contract.symbol) else [])
        sdk.snapshot = lambda *args, **kwargs: None
        sdk._get_portfolio_state = lambda: PortfolioState()
        self.sdk = sdk
        self.wire = record_the_wire(server)

    def propose(self, action, *, quantity=None, amount=None, execution=None, metadata=None) -> int:
        proposal_id, _, _ = self.sdk.propose(
            symbol=self.contract.symbol, action=action, quantity=quantity, amount=amount,
            execution=execution or ExecutionSpec(order_type='MARKET', exit_type='NONE'),
            sec_type=self.contract.secType, exchange=self.contract.exchange, currency=self.contract.currency,
            metadata={'con_id': self.contract.conId, **(metadata or {})})
        return proposal_id

    def working_stop(self, quantity, *, owner='') -> int:
        """A GTC stop working at the broker, placed through the trader for ``owner``
        ('' is the operator)."""
        stop = asyncio.run(self.server.place_standalone_order(
            self.contract, 'SELL', quantity, 'STP', aux_price=8, order_ref=owner))
        assert stop.is_success(), stop.error
        return stop.obj.order.orderId

    def rows(self) -> list:
        return [[p.id, p.action, p.status, p.order_ids] for p in sorted(self.proposals.query(), key=lambda p: p.id)]

    def working(self) -> list:
        return [trade.order.orderId for trade in self.server.placed if trade.orderStatus.status == 'Submitted']

    def close(self):
        server = self.server
        server.order_tracker.close(timeout=1)
        if server.order_tracker._journal is not None:
            server.order_tracker._journal.close()
        journal = getattr(server, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()
        if server.order_tracker._temporary is not None:
            server.order_tracker._temporary.cleanup()


@pytest.fixture
def stack(tmp_path):
    made = []

    def make(**kwargs) -> Stack:
        made.append(Stack(tmp_path, **kwargs))
        return made[-1]

    yield make
    for one in made:
        one.close()


def _trace(record_property, wire, **facts) -> None:
    """Leave what this scenario saw where a run with --junitxml can be compared with another."""
    record_property('trace', json.dumps(dict(wire=wire, **facts), default=str, sort_keys=True))


def _reply(reply) -> dict:
    error = None if reply.error is None else str(reply.error)
    if error is not None:
        # A journal claim quoted in an error carries a clock reading and a hash.
        error = re.sub(r"'created_at': [0-9.]+", "'created_at': T", error)
        error = re.sub(r"'fingerprint': '[0-9a-f]+'", "'fingerprint': F", error)
        error = re.sub(r'created \d{4}-\d\d-\d\d \d\d:\d\d', 'created D', error)
    return dict(success=reply.is_success(), flagged=reply.not_submitted, error=error,
                obj=reply.obj if isinstance(reply.obj, (list, dict)) or reply.obj is None else repr(reply.obj),
                replaced=list(reply.warnings or []))


def _option():
    return Option('AUDIT', '20261218', 200, 'C', 'SMART', multiplier='100', currency='USD', conId=OPTION)


def _long_ago(store, proposal_id, days=3) -> None:
    """The proposal was written ``days`` ago: past the 24 h TTL."""
    stamp = dt.datetime.now() - dt.timedelta(days=days)
    store.db.execute('UPDATE trade_proposals SET created_at = ?, updated_at = ? WHERE id = ?',
                     [stamp, stamp, proposal_id], fetch='none')


def _the_read_after_the_sweep_fails_once(store, error) -> list:
    """Arm ``store``: the first ``get`` after its next ``expire_stale`` raises
    ``error``; every other read answers. Returns the list that failure is
    recorded in (the id that was asked for)."""
    real_sweep, real_get = store.expire_stale, store.get
    swept, failed = [], []

    def sweep(ttl, *args, **kwargs):
        expired = real_sweep(ttl, *args, **kwargs)
        swept.append(True)
        return expired

    def get(proposal_id):
        if swept and not failed:
            failed.append(proposal_id)
            raise error
        return real_get(proposal_id)

    store.expire_stale, store.get = sweep, get
    return failed


def _undated(text: str) -> str:
    """A refusal that quotes the proposal's creation minute, without the minute."""
    return re.sub(r'created \d{4}-\d\d-\d\d \d\d:\d\d', 'created D', text)


def _command(capsys, handler, *args) -> str:
    """What one `mmr ...` command prints, as the command runs it: log records
    are switched off (``main()`` does that for every command without
    ``--debug``), so the output is the command's own."""
    capsys.readouterr()
    logging.disable(logging.CRITICAL)
    try:
        handler(*args)
    finally:
        logging.disable(logging.NOTSET)
    return ' '.join(capsys.readouterr().out.split())


# --------------------------------------------------------------------------
# UNCHANGED: one approval, one order (or none), exactly as before
# --------------------------------------------------------------------------

# name -> (position held, instrument, the proposal, the orders the broker receives)
ONE_ORDER = {
    'a plain close': (100, _stock, dict(action='SELL', quantity=100),
                      [placed(1, 'SELL', 'MKT', 100)]),
    'a partial close': (100, _stock, dict(action='SELL', quantity=40),
                        [placed(1, 'SELL', 'MKT', 40)]),
    'a limit exit, good till cancelled, regular hours only': (
        100, _stock, dict(action='SELL', quantity=100, execution=ExecutionSpec(
            order_type='LIMIT', limit_price=12.0, exit_type='NONE', tif='GTC', outside_rth=False)),
        [placed(1, 'SELL', 'LMT', 100, limit=12.0, tif='GTC', outside_rth=False)]),
    'the cover of a short': (-50, _stock, dict(action='BUY', quantity=50),
                             [placed(1, 'BUY', 'MKT', 50)]),
    'a partial cover': (-50, _stock, dict(action='BUY', quantity=20),
                        [placed(1, 'BUY', 'MKT', 20)]),
    'an exit sized by an amount': (100, _stock, dict(action='SELL', amount=500.0),     # 500 at 10.00
                                   [placed(1, 'SELL', 'MKT', 50)]),
    'a closing proposal that carries a stop-loss leg': (       # the leg of a closing entry is dropped
        100, _stock, dict(action='SELL', quantity=100, execution=ExecutionSpec(
            order_type='MARKET', exit_type='STOP_LOSS', stop_loss_price=11.0)),
        [placed(1, 'SELL', 'MKT', 100)]),
    'an option close': (3, _option, dict(action='SELL', quantity=3),
                        [placed(1, 'SELL', 'MKT', 3, sec_type='OPT', con_id=OPTION)]),
    'the cover of a short option': (-2, _option, dict(action='BUY', quantity=2),
                                    [placed(1, 'BUY', 'MKT', 2, sec_type='OPT', con_id=OPTION)]),
    "a strategy's exit": (100, _stock, dict(action='SELL', quantity=100, metadata={'strategy': 'orb_audit'}),
                          [placed(1, 'SELL', 'MKT', 100, owner='orb_audit|mmr:proposal:1')]),
    'an opening, authorised by its approved proposal': (       # not an exit: the control beside them
        0, _stock, dict(action='BUY', quantity=5),
        [placed(1, 'BUY', 'MKT', 5)]),
}


@pytest.mark.parametrize('name', list(ONE_ORDER))
def test_an_approved_proposal_sends_the_one_order_it_always_sent(stack, record_property, name):
    held, instrument, proposal, expected = ONE_ORDER[name]
    s = stack(held=held, contract=None if instrument is _stock else instrument())
    proposal_id = s.propose(**proposal)

    reply = s.sdk.approve(proposal_id)

    _trace(record_property, s.wire, reply=_reply(reply), rows=s.rows())
    assert s.wire == expected
    assert reply.is_success() and reply.obj == [1] and reply.warnings == []
    assert s.rows() == [[1, proposal['action'], 'EXECUTED', [1]]]


def test_the_command_line_sends_the_same_close(stack, record_property, capsys, monkeypatch):
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli, '_exit_code', 0)
    s = stack(held=100)
    proposal_id = s.propose('SELL', quantity=100)

    said = _command(capsys, cli._handle_approve, s.sdk,
                    cli.build_parser().parse_args(['approve', str(proposal_id)]))

    _trace(record_property, s.wire, said=said, rows=s.rows())
    assert s.wire == ONE_ORDER['a plain close'][3]
    assert said == 'Proposal #1 approved and submitted. Order IDs: [1]' and cli._exit_code == 0
    assert s.rows() == [[1, 'SELL', 'EXECUTED', [1]]]


# --------------------------------------------------------------------------
# UNCHANGED: an exit beside a working stop
# --------------------------------------------------------------------------

def test_an_exit_replaces_the_working_stop_of_its_own_owner(stack, record_property):
    """The operator's stop on 100 shares, then an approved close of the 100:
    the stop is cancelled to make room and the close goes out - in that order."""
    s = stack(held=100)
    stop_id = s.working_stop(100)

    reply = s.sdk.approve(s.propose('SELL', quantity=100))

    _trace(record_property, s.wire, reply=_reply(reply), rows=s.rows())
    assert s.wire == [placed(1, 'SELL', 'STP', 100, stop=8.0, tif='GTC', owner='|mmr:protective-*'),
                      cancelled(stop_id),
                      placed(2, 'SELL', 'MKT', 100)]
    assert reply.is_success() and reply.obj == [2] and s.working() == [2]
    assert s.rows() == [[1, 'SELL', 'EXECUTED', [2]]]


def test_a_strategys_exit_replaces_that_strategys_stop(stack, record_property):
    s = stack(held=100)
    stop_id = s.working_stop(100, owner='orb_audit')

    reply = s.sdk.approve(s.propose('SELL', quantity=100, metadata={'strategy': 'orb_audit'}))

    _trace(record_property, s.wire, reply=_reply(reply), rows=s.rows())
    assert s.wire == [placed(1, 'SELL', 'STP', 100, stop=8.0, tif='GTC', owner='orb_audit|mmr:protective-*'),
                      cancelled(stop_id),
                      placed(2, 'SELL', 'MKT', 100, owner='orb_audit|mmr:proposal:1')]
    assert reply.is_success() and reply.obj == [2] and s.working() == [2]


def test_an_exit_beside_another_owners_stop_is_deferred_and_the_stop_stays(stack, record_property):
    """Another owner's stop reserves the shares: the operator's close is
    DEFERRED before anything is cancelled or sent, the server says nothing
    was sent, and the stop is still working."""
    s = stack(held=100)
    stop_id = s.working_stop(100, owner='orb_audit')

    reply = s.sdk.approve(s.propose('SELL', quantity=100))

    _trace(record_property, s.wire, reply=_reply(reply), rows=s.rows())
    assert s.wire == [placed(1, 'SELL', 'STP', 100, stop=8.0, tif='GTC', owner='orb_audit|mmr:protective-*')]
    assert s.working() == [stop_id]
    assert not reply.is_success() and reply.not_submitted is True
    assert str(reply.error) == (
        'DEFERRED: SELL 100 not placed: all 100 held are reserved by working reductions owned elsewhere '
        '[1 (owner orb_audit)]; that owner must retire them (or cancel them explicitly) before this close')
    assert s.rows() == [[1, 'SELL', 'FAILED', []]]


# --------------------------------------------------------------------------
# UNCHANGED: a position-crossing order
# --------------------------------------------------------------------------

def test_both_halves_of_a_position_crossing_order_go_out_reduction_first(stack, record_property):
    s = stack(held=2)

    reply = s.sdk.approve(s.propose('SELL', quantity=3))

    _trace(record_property, s.wire, reply=_reply(reply), rows=s.rows())
    assert s.wire == [placed(1, 'SELL', 'MKT', 2), placed(2, 'SELL', 'MKT', 1)]
    assert reply.is_success() and reply.obj == [1, 2]
    assert reply.execution_outcome == {
        'reduction': {'status': 'SUBMITTED', 'quantity': 2.0, 'order_ids': [1]},
        'opening': {'status': 'SUBMITTED', 'quantity': 1.0, 'order_ids': [2]}}
    assert s.rows() == [[1, 'SELL', 'EXECUTED', [1, 2]]]


def test_the_reduction_half_goes_out_when_the_opening_half_is_refused(stack, record_property):
    """No gate to authorise the opening remainder: it is refused, and the
    reduction - the exit - is placed all the same."""
    s = stack(held=2)
    proposal_id = s.propose('SELL', quantity=3)
    s.server.risk_gate = None

    reply = s.sdk.approve(proposal_id)

    _trace(record_property, s.wire, reply=_reply(reply), rows=s.rows())
    assert s.wire == [placed(1, 'SELL', 'MKT', 2)]
    assert not reply.is_success() and reply.not_submitted is False
    assert str(reply.error).startswith('PARTIAL: flip split: reduction 2 submitted, but the opening remainder of 1 '
                                       'was refused: risk gate unavailable')
    assert reply.obj['reduction'] == {'status': 'SUBMITTED', 'quantity': 2.0, 'order_ids': [1]}
    assert reply.obj['opening']['status'] == 'REJECTED'
    assert s.rows() == [[1, 'SELL', 'FAILED', [1]]]


# --------------------------------------------------------------------------
# UNCHANGED: a resume
# --------------------------------------------------------------------------

def test_a_resume_after_the_request_never_arrived_sends_the_exit_once(stack, record_property):
    s = stack(held=100)
    proposal_id = s.propose('SELL', quantity=100)
    s.lose.append(('request', TimeoutError('the request never arrived')))
    first = s.sdk.approve(proposal_id)
    assert not first.is_success() and first.not_submitted is False and s.wire == []

    reply = s.sdk.approve(proposal_id, resume=True)

    _trace(record_property, s.wire, reply=_reply(reply), rows=s.rows())
    assert s.wire == [placed(1, 'SELL', 'MKT', 100)]
    assert reply.is_success() and reply.obj == [1]
    assert s.rows() == [[1, 'SELL', 'EXECUTED', [1]]]


def test_a_resume_after_the_reply_was_lost_sends_nothing_more(stack, record_property):
    s = stack(held=100)
    proposal_id = s.propose('SELL', quantity=100)
    s.lose.append(('reply', TimeoutError('the reply was lost')))
    first = s.sdk.approve(proposal_id)
    assert not first.is_success() and s.wire == [placed(1, 'SELL', 'MKT', 100)]

    reply = s.sdk.approve(proposal_id, resume=True)

    _trace(record_property, s.wire, reply=_reply(reply), rows=s.rows())
    assert s.wire == [placed(1, 'SELL', 'MKT', 100)], 'the exit was sent a second time'
    assert not reply.is_success() and reply.not_submitted is False
    assert str(reply.error).startswith('UNKNOWN: intent proposal:1 already claimed; reconcile reserved broker orders')
    assert s.rows() == [[1, 'SELL', 'APPROVED', []]]


# --------------------------------------------------------------------------
# UNCHANGED: a claim retired while the order is in flight
# --------------------------------------------------------------------------

def test_a_close_whose_claim_is_retired_in_flight_goes_out_as_it_always_did(stack, record_property):
    """BUG-36 A, UNCHANGED: an operator's ``reject`` retires the claim before
    the trader has journalled the intent; the close is then placed - the same
    single order as ever - and approve hands its id to the caller beside a row
    reading FAILED with no order ids. The two traces are identical.

    What the repair added is one ERROR line (asserted in
    tests/test_approve_unrecorded_submission.py). Whether that reply should
    be the success it is, is the decision recorded there; this test asserts
    only what holds either way - the order, its id, the row."""
    s = stack(held=100)
    proposal_id = s.propose('SELL', quantity=100)
    rejected = []
    s.before_the_trader_acts = lambda: rejected.append(s.sdk.reject(proposal_id, 'operator: looks stale'))

    reply = s.sdk.approve(proposal_id)

    _trace(record_property, s.wire, reply=_reply(reply), rows=s.rows())
    assert rejected == [True]
    assert s.wire == [placed(1, 'SELL', 'MKT', 100)]
    assert reply.obj == [1] and reply.not_submitted is False
    assert s.rows() == [[1, 'SELL', 'FAILED', []]]


# --------------------------------------------------------------------------
# UNCHANGED: `reject --all` reaches a proposal an approver has just claimed
# --------------------------------------------------------------------------
#
# `mmr reject --all` lists the PENDING rows and then calls MMR.reject for each
# id. A row an approver has claimed since the listing is APPROVED by then, and
# MMR.reject does its other job on it: retire a claim that has no broker
# evidence. When the reject lands before the trader has the request, there is
# none - the claim is marked FAILED and the command prints "rejected".
#
# One of the approve repairs made the command pending-only (BUG-36 B: only the
# PENDING -> REJECTED swap, the claimed row left alone and reported "could not
# be rejected") and was TAKEN BACK because of what that does to orders. It had
# been described as touching rows and text. Measured on both trees, with the
# claim left alone:
#
#   - the close below went out as it does here, with a true ledger, and the
#     executor's close that is stranded today went out too (the executor
#     section of this file): in the exit's favour;
#   - but an OPENING went out that the trader refuses today. With the
#     approval requirement on - the deployed setting - the server authorises
#     an opening only by a row that reads APPROVED, so the retired claim
#     stops it ("Opening authorization refused", nothing sent); with the claim
#     left alone BUY 5 was placed, and so was the opening half of a
#     position-crossing sell.
#
# So the change takes a stop away from an operator's command: `reject --all`
# that reaches a just-claimed opening before the trader does, stops it today.
# A repair of that pass may report or refuse; it may not permit. Whether a
# reject may retire a claim that is in flight, and what `reject --all` owes a
# proposal that was pending when it was listed, is the owner's decision (N5).
# Until then the command is what it was, and these tests are what it does.

def _reject_all_reaches_it_before_the_trader_does(s, capsys) -> list:
    """`reject --all` has taken its listing (the proposal is PENDING in it)
    and reaches the proposal after the approver's claim, before the trader
    has the request. Returns the list its output is recorded in."""
    listed = s.proposals.query(status='PENDING')
    assert [p.status for p in listed] == ['PENDING']
    said = []

    def the_reject_reaches_it_now():
        real_query = s.proposals.query
        s.proposals.query = lambda *_args, **_kwargs: listed          # the listing it took earlier
        try:
            said.append(_command(capsys, cli._handle_reject, s.sdk,
                                 argparse.Namespace(all=True, reason='cleanup', proposal_id=None)))
        finally:
            s.proposals.query = real_query

    s.before_the_trader_acts = the_reject_reaches_it_now
    return said


def test_a_close_that_reject_all_reaches_at_the_claim_goes_out_and_the_ledger_does_not_show_it(
        stack, record_property, monkeypatch, capsys):
    """An exit needs no approved proposal at the server: the close is placed
    although its claim has just been retired - the single order it always
    was - and its id is handed to the caller beside a row that reads FAILED
    with no order ids. (BUG-36: the loss is logged at ERROR since the
    repairs; the reject itself is decision N5, and so is whether that reply
    should be a success - as in the section above, nothing here asserts that
    it is.)"""
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli, '_exit_code', 0)
    s = stack(held=100)
    proposal_id = s.propose('SELL', quantity=100)
    said = _reject_all_reaches_it_before_the_trader_does(s, capsys)

    reply = s.sdk.approve(proposal_id)

    _trace(record_property, s.wire, reply=_reply(reply), rows=s.rows(), said=said, exit_code=cli._exit_code)
    assert s.wire == [placed(1, 'SELL', 'MKT', 100)]
    assert reply.obj == [1] and reply.not_submitted is False
    assert said == ['Proposal #1 rejected'] and cli._exit_code == 0
    assert s.rows() == [[1, 'SELL', 'FAILED', []]]


NOT_AUTHORISED = ('Opening authorization refused: proposal is not APPROVED or does not match the exact submitted '
                  'contract, quantity and execution')

# name -> (position held, the proposal, what the broker receives)
OPENINGS_THE_REJECT_REACHED = {
    'an opening on a flat book': (0, dict(action='BUY', quantity=5), []),
    'an addition to a long': (100, dict(action='BUY', quantity=5), []),
    'a position-crossing sell: the reduction goes out, the opening half does not': (
        2, dict(action='SELL', quantity=3), [placed(1, 'SELL', 'MKT', 2)]),
}


@pytest.mark.parametrize('name', list(OPENINGS_THE_REJECT_REACHED))
def test_an_opening_that_reject_all_reaches_at_the_claim_is_not_placed(
        stack, record_property, monkeypatch, capsys, name):
    """The stop that pending-only `reject --all` took away. The claim is
    retired before the trader has the request; the trader then finds no
    APPROVED proposal for the opening and refuses it. Nothing is sent for an
    opening or an addition; of a position-crossing sell the reduction - the
    exit - is placed and the opening remainder is not.

    With the claim left alone (BUG-36 B, taken back) the wire was BUY 5,
    BUY 5 and SELL 2 + SELL 1."""
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli, '_exit_code', 0)
    held, proposal, expected = OPENINGS_THE_REJECT_REACHED[name]
    s = stack(held=held)
    assert s.server.require_proposal_approval is True
    proposal_id = s.propose(**proposal)
    said = _reject_all_reaches_it_before_the_trader_does(s, capsys)

    reply = s.sdk.approve(proposal_id)

    _trace(record_property, s.wire, reply=_reply(reply), rows=s.rows(), said=said, exit_code=cli._exit_code)
    assert s.wire == expected, 'an opening went out for a proposal that `reject --all` had reached'
    assert said == ['Proposal #1 rejected'] and cli._exit_code == 0
    assert not reply.is_success()
    assert s.rows() == [[1, proposal['action'], 'FAILED', []]]
    assert s.proposals.get(proposal_id).rejection_reason == 'cleanup'
    if not expected:
        assert reply.not_submitted is True and str(reply.error) == NOT_AUTHORISED
    else:
        assert reply.not_submitted is False
        assert reply.obj['reduction'] == {'status': 'SUBMITTED', 'quantity': 2.0, 'order_ids': [1]}
        assert (reply.obj['opening']['status'], reply.obj['opening']['quantity']) == ('REJECTED', 1.0)


# --------------------------------------------------------------------------
# UNCHANGED: a stale proposal whose row cannot be read once it is swept
# --------------------------------------------------------------------------

def test_a_stale_close_is_refused_in_the_same_words_when_its_row_cannot_be_read_after_the_sweep(
        stack, record_property, capsys, monkeypatch):
    """UNCHANGED: the closing proposal is past its TTL when it is approved,
    AND the proposal store cannot be read right after the sweep that expires
    it. Nothing reaches the broker and `mmr approve` prints the refusal it
    always printed, with the exit code it always had. approve answers as
    soon as it has swept: it does not read the row again, so the read that
    would have failed is not made.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - approve would decide its flag by a second read of
    the row, after the sweep, and this would be a double fault. For one
    revision of that repair the read was unguarded, and this command
    crashed with the store's error ("database is locked") where it had said
    "expired"; guarded, it prints this refusal. What the reply itself
    carries is tests/test_approve_refusal_flag.py."""
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli, '_exit_code', 0)
    s = stack(held=100)
    proposal_id = s.propose('SELL', quantity=100)
    _long_ago(s.proposals, proposal_id)
    failed = _the_read_after_the_sweep_fails_once(s.proposals, OSError('database is locked'))

    said = _undated(_command(capsys, cli._handle_approve, s.sdk,
                             cli.build_parser().parse_args(['approve', str(proposal_id)])))

    _trace(record_property, s.wire, said=said, exit_code=cli._exit_code, rows=s.rows())
    assert s.wire == []
    assert said == ('Approve #1 failed: Proposal #1 expired: created D, older than proposal_ttl_hours (24h). '
                    'Re-propose with current prices.')
    assert cli._exit_code == 1
    assert s.rows() == [[1, 'SELL', 'EXPIRED', []]]
    assert failed == [], 'approve read the row again after the sweep'


# --------------------------------------------------------------------------
# CHANGED: what the repairs did to an order, a reply or a record
# --------------------------------------------------------------------------

def test_changed_an_exit_is_sized_by_its_reviewed_quantity_not_by_a_metadata_key(stack, record_property):
    """BUG-06. Reviewed as SELL 10 of the 100 held, carrying
    ``metadata['submission_quantity'] = 100``. The older tree sent SELL 100:
    with the approval requirement on, the server places a reduction whatever
    the stored proposal says, so the key decided how much of the holding went."""
    s = stack(held=100)
    proposal_id = s.propose('SELL', quantity=10, metadata={'submission_quantity': 100.0})

    reply = s.sdk.approve(proposal_id)

    _trace(record_property, s.wire, reply=_reply(reply), rows=s.rows())
    assert s.wire == [placed(1, 'SELL', 'MKT', 10)]
    assert reply.is_success() and s.rows() == [[1, 'SELL', 'EXECUTED', [1]]]
    assert s.proposals.get(proposal_id).metadata['submission_quantity'] == 10.0


# --------------------------------------------------------------------------
# UNCHANGED, and with the owner: the refusal of an expired proposal (BUG-51)
# --------------------------------------------------------------------------

def test_an_expired_closing_proposal_sends_nothing_and_its_refusal_is_not_flagged(stack, record_property):
    """Nothing reaches the broker, and the refusal does not say so: it is
    not flagged "nothing was sent". That is BUG-51 - the executor files an
    unflagged refusal UNKNOWN and never retries an exit it proposed (the
    executor sections below).

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the same refusal, of the same words, would be
    flagged."""
    s = stack(held=100)
    proposal_id = s.propose('SELL', quantity=100)
    long_ago = dt.datetime.now() - dt.timedelta(days=3)
    s.proposals.db.execute('UPDATE trade_proposals SET created_at = ?, updated_at = ? WHERE id = ?',
                           [long_ago, long_ago, proposal_id], fetch='none')

    reply = s.sdk.approve(proposal_id)

    _trace(record_property, s.wire, reply=_reply(reply), rows=s.rows())
    assert s.wire == []
    assert not reply.is_success() and reply.not_submitted is False
    assert 'expired' in str(reply.error) and s.rows() == [[1, 'SELL', 'EXPIRED', []]]


# --------------------------------------------------------------------------
# The executor: UNCHANGED at the broker
# --------------------------------------------------------------------------

EXECUTOR = 'native_submit|mmr:auto-*'


def _state(ctx) -> dict:
    position = ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)
    return dict(
        intents=[[intent['kind'], intent['status'], intent['payload'].get('proposal_id'),
                  intent['payload'].get('order_ids')]
                 for intent in ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId)],
        rows=[[p.id, p.action, p.status, p.order_ids] for p in sorted(ctx.proposals.query(), key=lambda p: p.id)],
        inventory=float(ctx.server.inventory), holding=position['quantity'] if position else None)


def _open_and_fill(ctx) -> None:
    ctx.manager._process_signal(ctx.work())
    entry, = [trade for trade in ctx.server.placed if trade.order.action == 'BUY']
    ctx.fill(entry)
    ctx.manager.manage_positions()


def _manage_and_fill_the_close(ctx, passes=4) -> None:
    for _pass in range(passes):
        ctx.manager.manage_positions()
    closes = [trade for trade in ctx.server.placed
              if trade.order.action == 'SELL' and trade.order.orderType == 'MKT']
    if closes:
        ctx.fill(closes[-1])
        for _pass in range(passes):
            ctx.manager.manage_positions()


def test_the_executor_opens_and_closes_with_one_order_each(native_submit_owner, record_property):  # noqa: F811
    ctx = native_submit_owner
    wire = record_the_wire(ctx.server)
    _open_and_fill(ctx)

    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    _manage_and_fill_the_close(ctx)

    _trace(record_property, wire, **_state(ctx))
    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)]
    assert _state(ctx) == dict(
        intents=[['OPEN', 'FILLED', 1, [1]], ['CLOSE', 'FILLED', 2, [2]]],
        rows=[[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'EXECUTED', [2]]], inventory=100.0, holding=None)


def test_the_executors_resumed_close_sends_the_recorded_proposal_once(
        native_submit_owner, monkeypatch, record_property):  # noqa: F811
    """The close's first attempt is answered with a transient UNKNOWN from
    inside the trader (nothing reserved). Once the trader affirms a retry is
    safe the executor RESUMES the same proposal: its quantity column, which is
    what the first attempt recorded. One SELL of the holding, and no third
    proposal."""
    ctx = native_submit_owner
    wire = record_the_wire(ctx.server)
    _open_and_fill(ctx)
    real = ctx.server._place_expressive_order
    raised = []

    @functools.wraps(real)
    async def transient_once(*args, **kwargs):
        if not raised:
            raised.append(1)
            raise RuntimeError('UNKNOWN: cancellation coordination pending; no order submitted')
        return await real(*args, **kwargs)

    monkeypatch.setattr(ctx.server, '_place_expressive_order', transient_once)
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    assert ctx.proposals.get(2).status == 'APPROVED' and ctx.proposals.get(2).metadata['submission_quantity'] == 4.0

    _manage_and_fill_the_close(ctx)

    _trace(record_property, wire, **_state(ctx))
    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)]
    assert _state(ctx) == dict(
        intents=[['OPEN', 'FILLED', 1, [1]], ['CLOSE', 'FILLED', 2, [2]]],
        rows=[[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'EXECUTED', [2]]], inventory=100.0, holding=None)


def test_the_executors_close_cancels_its_own_stop_and_then_sells(native_protection_owner, record_property):  # noqa: F811
    ctx = native_protection_owner
    wire = record_the_wire(ctx.server)
    _native_open_with_protection(ctx, quantity=40)

    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    _manage_and_fill_the_close(ctx)

    _trace(record_property, wire, **_state(ctx))
    assert wire == [placed(1, 'BUY', 'MKT', 40, owner=EXECUTOR),
                    placed(2, 'SELL', 'STP', 40, stop=9.2, tif='GTC', owner=EXECUTOR),
                    cancelled(2),
                    placed(3, 'SELL', 'MKT', 40, owner=EXECUTOR)]
    assert _state(ctx) == dict(
        intents=[['OPEN', 'FILLED', 1, [1]], ['PROTECTIVE', 'CANCELLED', None, [2]], ['CLOSE', 'FILLED', 2, [3]]],
        rows=[[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'EXECUTED', [3]]], inventory=100.0, holding=None)


def _retire_the_claim_while_the_order_is_in_flight(ctx, monkeypatch):
    place = ctx.rpc.place_expressive_order

    def placed_then_the_claim_is_retired(**kwargs):
        result = place(**kwargs)
        assert ctx.proposals.try_transition(kwargs['proposal_id'], 'APPROVED', 'FAILED',
                                            rejection_reason='operator: looks stale')
        return result

    monkeypatch.setattr(ctx.rpc, 'place_expressive_order', placed_then_the_claim_is_retired)
    return place


def test_the_executors_close_is_sold_once_when_its_claim_is_retired_in_flight(
        native_submit_owner, monkeypatch, record_property):  # noqa: F811
    """BUG-36 A, seen from the broker: the same two orders as a close whose
    row was recorded. (The executor's bookkeeping for such a close - what it
    answers the NEXT signal - is the last section of this file.)"""
    ctx = native_submit_owner
    wire = record_the_wire(ctx.server)
    _open_and_fill(ctx)
    place = _retire_the_claim_while_the_order_is_in_flight(ctx, monkeypatch)

    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    monkeypatch.setattr(ctx.rpc, 'place_expressive_order', place)
    _manage_and_fill_the_close(ctx)

    _trace(record_property, wire, **_state(ctx))
    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)]
    assert _state(ctx) == dict(
        intents=[['OPEN', 'FILLED', 1, [1]], ['CLOSE', 'FILLED', 2, [2]]],
        rows=[[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'FAILED', []]], inventory=100.0, holding=None)


def test_the_executors_opening_is_bought_once_when_its_claim_is_retired_in_flight(
        native_submit_owner, monkeypatch, record_property):  # noqa: F811
    ctx = native_submit_owner
    wire = record_the_wire(ctx.server)
    place = _retire_the_claim_while_the_order_is_in_flight(ctx, monkeypatch)

    ctx.manager._process_signal(ctx.work())
    monkeypatch.setattr(ctx.rpc, 'place_expressive_order', place)
    for _pass in range(3):
        ctx.manager.manage_positions()
    ctx.manager._process_signal(ctx.work(bar_ts=TS + pd.Timedelta(minutes=1)))      # a second signal: no second lot
    buy, = [trade for trade in ctx.server.placed if trade.order.action == 'BUY']
    ctx.fill(buy)
    for _pass in range(3):
        ctx.manager.manage_positions()

    _trace(record_property, wire, **_state(ctx))
    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR)]
    assert _state(ctx) == dict(
        intents=[['OPEN', 'FILLED', 1, [1]]], rows=[[1, 'BUY', 'FAILED', []]], inventory=104.0, holding=4.0)


# What the broker has received for a protected holding of 40 once its close
# has cancelled the executor's own stop: the entry, the stop, the cancel.
PROTECTED_AND_THE_STOP_CANCELLED = [placed(1, 'BUY', 'MKT', 40, owner=EXECUTOR),
                                    placed(2, 'SELL', 'STP', 40, stop=9.2, tif='GTC', owner=EXECUTOR),
                                    cancelled(2)]


def _close_failures(caplog) -> list:
    """The executor's audit lines for a submission it could not file as
    working: its own "CLOSE FAILED" line, or the traceback line of an
    exception out of the SDK."""
    return [_undated(record.getMessage()) for record in caplog.records
            if record.levelno >= logging.ERROR and record.getMessage().startswith('auto-executor:')]


def test_the_executors_stale_close_is_filed_as_it_always_was_when_its_row_cannot_be_read_after_the_sweep(
        native_protection_owner, monkeypatch, record_property, caplog):  # noqa: F811
    """The stale proposal of the operator section, met by the executor's
    close of a protected holding: the proposal it has just written is past
    the TTL when it is approved (a store clock ahead of the executor's, a
    TTL of minutes), AND the store cannot be read right after the sweep.

    UNCHANGED - the stranded holding included. approve answers the expiry
    refusal without the flag and without reading the row again, and the
    executor files what it files for every close whose proposal has
    expired: the intent UNKNOWN with the refusal's own text, a close_failed
    decision row, the "CLOSE FAILED - position remains OPEN" line. The stop
    it cancelled for the close is not re-placed (an active close blocks
    protective repair) and no later pass sends anything: the trader never
    saw the intent, so it never affirms that a retry is safe. That is where
    BUG-51 leaves every close whose proposal has expired ("a close whose
    own proposal is gone or has expired", below).

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - approve would read the row again after the sweep
    to decide its flag, that read would fail here, and the close would be
    left exactly as it is today: the one expired close that repair does not
    reach. For one revision of it the read was unguarded: the wire and the
    UNKNOWN were the same, but the intent then carried the store's error
    ("database is locked"), no decision row was written, and the line was
    the traceback of "submission UNKNOWN" instead."""
    ctx = native_protection_owner
    wire = record_the_wire(ctx.server)
    _native_open_with_protection(ctx, quantity=40)
    real_propose = ctx.sdk.propose
    failed = []

    def propose_a_close_that_is_stale_when_it_is_approved(**kwargs):
        result = real_propose(**kwargs)
        if kwargs.get('action') == 'SELL' and not failed:
            _long_ago(ctx.proposals, result[0])
            failed.append(_the_read_after_the_sweep_fails_once(ctx.proposals, OSError('database is locked')))
        return result

    monkeypatch.setattr(ctx.sdk, 'propose', propose_a_close_that_is_stale_when_it_is_approved, raising=False)

    with caplog.at_level(logging.ERROR):
        ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    after_the_signal = dict(wire=list(wire), **_state(ctx))
    for _pass in range(6):
        ctx.manager.manage_positions()

    decisions = [(action, decision, _undated(reason)) for action, decision, reason in _decisions(ctx)]
    closing, = ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='CLOSE')
    filed_with = _undated(str(closing['payload'].get('error')))
    lines = _close_failures(caplog)
    _trace(record_property, wire, after_the_signal=after_the_signal, decisions=decisions, filed_with=filed_with,
           lines=lines, **_state(ctx))
    refusal = 'Proposal #2 expired: created D, older than proposal_ttl_hours (24h). Re-propose with current prices.'
    stranded = dict(
        intents=[['OPEN', 'FILLED', 1, [1]], ['PROTECTIVE', 'CANCELLED', None, [2]], ['CLOSE', 'UNKNOWN', 2, None]],
        rows=[[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'EXPIRED', []]], inventory=140.0, holding=40.0)
    assert after_the_signal == dict(wire=PROTECTED_AND_THE_STOP_CANCELLED, **stranded)
    assert wire == PROTECTED_AND_THE_STOP_CANCELLED and _state(ctx) == stranded, 'six more passes changed something'
    assert filed_with == refusal
    assert decisions == [('BUY', 'open', 'proposal #1; awaiting fills'), ('SELL', 'close_failed', refusal)]
    assert lines == ['auto-executor: CLOSE FAILED - position remains OPEN for native_submit conId 100 '
                     f'(outcome UNKNOWN): {refusal}']
    assert failed == [[]], 'approve read the row again after the sweep'


# --------------------------------------------------------------------------
# The executor: `reject --all` reaches a proposal it has just claimed
# --------------------------------------------------------------------------
#
# The operator section above, met by the executor's own proposals. UNCHANGED,
# both of them - the change that would have moved them (`reject --all`
# pending-only, BUG-36 B) was taken back, and these two sequences are why it
# cuts both ways:
#
#   an OPENING    today the claim is retired, the trader finds no APPROVED
#                 proposal and refuses the opening cleanly; the executor files
#                 it REJECTED and a later signal opens. With the claim left
#                 alone the BUY went out on the first signal: an opening the
#                 trader refuses today.
#   a CLOSE that  the retired claim WAS the end of it: once the trader said a
#   has to be     retry is safe, every resume of the recorded proposal was
#   resumed       answered "is FAILED, not PENDING" - unflagged, so UNKNOWN
#                 again, one close_failed row a pass - and the holding had
#                 neither an exit nor the stop that was cancelled for it. With
#                 the claim left alone the resume placed SELL MKT 40 and the
#                 holding ended flat.
#
# The second was wrong on both trees. `reject --all` is as it was; what ended
# it is the executor (owner decisions 18 and 19, fix unit D11): the resume is
# tried once and refused, and on the next pass the attempt is filed as the
# refusal it was - the TRADER's journal shows the close's claim ended with no
# reserved order - and the close is attempted again under a new proposal. The
# test that states what should happen was xfail(strict) until then; the
# record beside it says what happens now.

def _reject_all_reaches_the_executors_proposal(ctx, monkeypatch, capsys, action) -> tuple:
    """`reject --all` takes its listing while the executor's ``action``
    proposal is PENDING, and reaches it after the executor's claim, before
    the trader has the request. Returns (what it listed, what it printed)."""
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli, '_exit_code', 0)
    # Before it retires a claim MMR.reject asks the trader for evidence; the
    # fixture's RPC seam lacks that one call. There is none: the trader has
    # not seen the request yet.
    monkeypatch.setattr(ctx.rpc, 'get_trades', lambda: {}, raising=False)
    real_propose = ctx.sdk.propose
    listed, said = [], []

    def propose_and_reject_all_lists_it(**kwargs):
        result = real_propose(**kwargs)
        if kwargs.get('action') == action and not listed:
            listed.extend(ctx.proposals.query(status='PENDING'))
        return result

    monkeypatch.setattr(ctx.sdk, 'propose', propose_and_reject_all_lists_it, raising=False)
    place = ctx.rpc.place_expressive_order

    def the_reject_reaches_it_before_the_trader_does(**kwargs):
        if kwargs.get('action') == action and not said:
            real_query = ctx.proposals.query
            ctx.proposals.query = lambda *_args, **_kwargs: listed        # the listing it took earlier
            try:
                said.append(_command(capsys, cli._handle_reject, ctx.sdk,
                                     argparse.Namespace(all=True, reason='cleanup', proposal_id=None)))
            finally:
                ctx.proposals.query = real_query
        return place(**kwargs)

    monkeypatch.setattr(ctx.rpc, 'place_expressive_order', the_reject_reaches_it_before_the_trader_does)
    return listed, said


def test_the_executors_opening_that_reject_all_reaches_at_the_claim_is_refused_and_a_later_signal_opens(
        native_submit_owner, monkeypatch, record_property, capsys):  # noqa: F811
    ctx = native_submit_owner
    assert ctx.server.require_proposal_approval is True
    wire = record_the_wire(ctx.server)
    listed, said = _reject_all_reaches_the_executors_proposal(ctx, monkeypatch, capsys, 'BUY')

    ctx.manager._process_signal(ctx.work())
    after_the_first_signal = dict(wire=list(wire), decisions=_decisions(ctx), **_state(ctx))
    for _pass in range(3):
        ctx.manager.manage_positions()
    ctx.manager._process_signal(ctx.work(bar_ts=TS + pd.Timedelta(minutes=1)))

    _trace(record_property, wire, said=said, listed=[p.id for p in listed],
           after_the_first_signal=after_the_first_signal, decisions=_decisions(ctx), **_state(ctx))
    assert [p.id for p in listed] == [1] and said == ['Proposal #1 rejected']
    assert after_the_first_signal == dict(
        wire=[], decisions=[('BUY', 'open_failed', NOT_AUTHORISED)],
        intents=[['OPEN', 'REJECTED', 1, None]], rows=[[1, 'BUY', 'FAILED', []]], inventory=100.0, holding=None), (
        'the opening went out although `reject --all` had reached its proposal')
    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR)]
    assert _state(ctx) == dict(
        intents=[['OPEN', 'REJECTED', 1, None], ['OPEN', 'WORKING', 2, [1]]],
        rows=[[1, 'BUY', 'FAILED', []], [2, 'BUY', 'EXECUTED', [1]]], inventory=100.0, holding=None)


def _the_executors_close_is_reached_at_the_claim_and_has_to_be_resumed(ctx, monkeypatch, capsys) -> dict:
    """A protected holding of 40. The executor closes it: cancels its stop,
    proposes, claims; `reject --all` reaches the proposal at the claim; the
    trader answers that first request with a transient UNKNOWN that reserved
    nothing; the executor's later passes resume what they can."""
    wire = record_the_wire(ctx.server)
    _native_open_with_protection(ctx, quantity=40)
    listed, said = _reject_all_reaches_the_executors_proposal(ctx, monkeypatch, capsys, 'SELL')
    real = ctx.server._place_expressive_order
    raised = []

    @functools.wraps(real)
    async def transient_once(*args, **kwargs):
        if not raised:
            raised.append(1)
            raise RuntimeError('UNKNOWN: cancellation coordination pending; no order submitted')
        return await real(*args, **kwargs)

    monkeypatch.setattr(ctx.server, '_place_expressive_order', transient_once)

    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    after_the_signal = dict(wire=list(wire), **_state(ctx))
    closing, = ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='CLOSE')
    retry_safe = ctx.sdk.execution_snapshot(intent_id=closing['intent_id'])['retry_safe']
    _manage_and_fill_the_close(ctx)
    decisions = [(action, decision, re.sub(r'intent auto-[0-9a-f]+', 'intent auto-*', reason))
                 for action, decision, reason in _decisions(ctx)]
    return dict(wire=wire, said=said, listed=[p.id for p in listed], raised=len(raised),
                after_the_signal=after_the_signal, retry_safe=retry_safe, decisions=decisions, **_state(ctx))


TRANSIENT = 'RETRYABLE: intent auto-*: UNKNOWN: cancellation coordination pending; no order submitted'


def test_the_executors_close_that_reject_all_reaches_at_the_claim_and_has_to_be_resumed_the_record(
        native_protection_owner, monkeypatch, record_property, capsys):  # noqa: F811
    """What happens. The claim is retired as before, and the resume of the
    recorded proposal is tried and refused as before. Until owner decisions
    18 and 19 were built that was repeated on every pass and the close never
    went out (this record said so: four refusals, 40 shares, no exit, no
    stop). Now the pass after the refused resume files the attempt as a
    refusal - the trader's journal shows its claim ended RETRYABLE with no
    reserved order - and the close goes out under a new proposal."""
    seen = _the_executors_close_is_reached_at_the_claim_and_has_to_be_resumed(
        native_protection_owner, monkeypatch, capsys)

    _trace(record_property, **seen)
    # The first attempt: the stop cancelled, the claim retired at once, the
    # trader's transient answer, and its word that a retry is safe.
    assert seen['listed'] == [2] and seen['said'] == ['Proposal #2 rejected'] and seen['raised'] == 1
    assert seen['after_the_signal'] == dict(
        wire=PROTECTED_AND_THE_STOP_CANCELLED,
        intents=[['OPEN', 'FILLED', 1, [1]], ['PROTECTIVE', 'CANCELLED', None, [2]], ['CLOSE', 'UNKNOWN', 2, None]],
        rows=[[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'FAILED', []]], inventory=140.0, holding=40.0)
    assert seen['retry_safe'] is True
    assert seen['decisions'][:2] == [('BUY', 'open', 'proposal #1; awaiting fills'),
                                     ('SELL', 'close_failed', TRANSIENT)]
    # The next pass resumes the recorded proposal and is refused, unflagged - once.
    assert seen['decisions'][2] == ('SELL', 'close_failed', 'Proposal #2 is FAILED, not PENDING')
    # The pass after it files that attempt as a refusal, on the trader's journal ...
    action, decision, reason = seen['decisions'][3]
    assert (action, decision) == ('SELL', 'close_failed')
    assert reason.startswith("nothing was sent for this close: proposal #2 is FAILED and cannot be resumed; the "
                             "trader's journal shows its claim ended RETRYABLE with no reserved order")
    # ... and the close is attempted again, under a new proposal: one SELL, flat.
    assert seen['decisions'][4:] == [('SELL', 'close', 'proposal #3; awaiting fills')]
    assert seen['wire'] == PROTECTED_AND_THE_STOP_CANCELLED + [placed(3, 'SELL', 'MKT', 40, owner=EXECUTOR)]
    assert seen['rows'] == [[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'FAILED', []], [3, 'SELL', 'EXECUTED', [3]]]
    assert sorted(intent[:3] for intent in seen['intents'] if intent[0] == 'CLOSE') == [
        ['CLOSE', 'FILLED', 3], ['CLOSE', 'REJECTED', 2]]
    assert (seen['inventory'], seen['holding']) == (100.0, None)


# (A strict xfail, 'decision needed: N5 (BUG-36, the undecided part; U05 review)', until fix unit D11:
# the reject still retires the claim - that half of BUG-36 is decision 42's - and the close goes out
# all the same, because the executor now files the resume that cannot be made as a refusal.)
def test_an_executor_close_that_reject_all_reached_at_the_claim_still_goes_out(
        native_protection_owner, monkeypatch, record_property, capsys):  # noqa: F811
    """What should happen whichever way the reject is decided: the exit is
    sent once and the holding ends flat."""
    seen = _the_executors_close_is_reached_at_the_claim_and_has_to_be_resumed(
        native_protection_owner, monkeypatch, capsys)

    _trace(record_property, **seen)
    assert seen['wire'] == PROTECTED_AND_THE_STOP_CANCELLED + [placed(3, 'SELL', 'MKT', 40, owner=EXECUTOR)]
    assert (seen['inventory'], seen['holding']) == (100.0, None)


# --------------------------------------------------------------------------
# The executor and a proposal that is gone or has expired: what the
# scenarios below share
# --------------------------------------------------------------------------
#
# BUG-51: two of approve's refusals - "Proposal #N not found" and "Proposal
# #N expired" - are not flagged "nothing was sent", and the executor, the
# flag's one reader, files an unflagged refusal UNKNOWN where it files a
# flagged one REJECTED. An UNKNOWN attempt is never over: it is not retried,
# and whatever the executor holds back behind an unresolved attempt stays
# held back. A REJECTED one is over.
#
# BUG-51 IS WITH THE OWNER. A repair that flags the two refusals was built
# (the branch held/u05-with-bug51) and is not in this tree, because of what
# five reviews measured the executor and the trader then do. Flagged, the
# two refusals are filed as a refusal by the TRADER is filed today, and (the
# letters are the review reports'; (d) there is BUG-06)
#
#   (a) the strategy's own close is retried and sold, once - what the repair
#       was for;
#   (b) while such a close waits for its next attempt its stop is put back;
#   (c) a refused opening frees its key: a later BUY signal opens, also
#       inside the cooldown;
#   (e) behind a refused pyramid ADD the holding's close goes out, a later
#       add is bought and a vanished holding is retired - each cancelling a
#       stop that keeps working today;
#   (f) behind the stop of (b), an exit of ANOTHER owner for those shares,
#       which is sent today, is DEFERRED or sized down;
#   (g) a refused opening is not charged to the strategy's turnover caps: an
#       opening on another instrument goes out that is refused today, and
#       one that is sent today is refused;
#   (h) beside the stop of (b), an opening that is sent today is refused at
#       the open-order limit;
#   and where the store's word is false - an order for the proposal IS at
#   the trader, or on its way to it - a second order is sent.
#
# (a) is an exit that is stuck today. (f) is an exit that is sent today and
# would not be; (e) cancels a protective order that is kept today; (c), (g)
# and the last one send an order that is not sent today. Which of that the
# repair may bring with it is the owner's to say.
#
# So every scenario below is stated AS IT IS TODAY - on this tree, and the
# same on the tree before the approve repairs - and its docstring says what
# the repair as built makes of it. Each of those statements was measured on
# that branch, and is asserted there by the test of the same scenario (the
# fifth review's findings, which that branch does not pin, say so where
# they are quoted). The scenarios are the executor's own proposal, deleted
# ('gone') or past the 24 h TTL ('expired') between its propose and its
# approve, beside the executor's own disaster stop: 40 shares bought (order
# 1) and SELL STP 40 at 9.20, good till cancelled (order 2). The controls
# beside them - the same sequence with the refusal coming from the trader,
# or with no close asked for - are what the repair as built makes those
# scenarios equal to.

PROTECTED = PROTECTED_AND_THE_STOP_CANCELLED[:2]        # the entry and the stop, as the broker received them
FLAT = dict(holding=None, lots=None, tracked_stop=None, working_stops=[], inventory=100.0)
BY_THE_TRADER = 'refused by the trader'       # the control: a refusal that says "nothing was sent" today
NOT_FLAGGED = ('gone', 'expired')             # the two refusals of BUG-51: approve's own, about its own store


def _refusal(how, proposal_id=2) -> str:
    """approve's words for a proposal that is gone, or past its TTL."""
    if how == 'gone':
        return f'Proposal #{proposal_id} not found'
    return (f'Proposal #{proposal_id} expired: created D, older than proposal_ttl_hours (24h). '
            'Re-propose with current prices.')


def _the_next_proposals_do_not_survive(ctx, monkeypatch, action, how, *, times=1, only_the_strategys=False) -> list:
    """The next ``times`` proposals the executor writes for ``action`` do not
    survive to their approval: 'gone' - the row is deleted (a store older
    than the executor's journal); 'expired' - it is past the 24 h TTL by the
    store's clock. Returns the list their numbers are recorded in.

    ``only_the_strategys``: a proposal somebody else writes through the same
    SDK (an operator's own `mmr propose`) is left alone, however few of the
    ``times`` the executor has used."""
    real_propose = ctx.sdk.propose
    spoiled = []

    def propose_and_the_row_does_not_survive(**kwargs):
        result = real_propose(**kwargs)
        if only_the_strategys and (kwargs.get('metadata') or {}).get('strategy') != ctx.owner:
            return result
        if kwargs.get('action') == action and len(spoiled) < times:
            spoiled.append(result[0])
            if how == 'gone':
                assert ctx.proposals.delete(result[0])
            else:
                _long_ago(ctx.proposals, result[0])
        return result

    monkeypatch.setattr(ctx.sdk, 'propose', propose_and_the_row_does_not_survive, raising=False)
    return spoiled


def _holding(ctx) -> dict:
    """What the executor holds for the strategy, the stop it tracks for the
    holding, the stops working at the broker, and the account's position."""
    position = ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)
    return dict(
        holding=position['quantity'] if position else None,
        lots=position.get('lots') if position else None,
        tracked_stop=position.get('protective_order_id') if position else None,
        working_stops=[[trade.order.orderId, float(trade.order.totalQuantity)] for trade in ctx.server.placed
                       if trade.order.orderType == 'STP' and trade.orderStatus.status == 'Submitted'],
        inventory=float(ctx.server.inventory))


def _in_that_order(*intents) -> list:
    return sorted((list(intent) for intent in intents), key=repr)


def _intents(ctx) -> list:
    """The executor's intents for the holding - [kind, status, proposal,
    order ids] - in a fixed order (the journal lists them by last update)."""
    return _in_that_order(*(
        [intent['kind'], intent['status'], intent['payload'].get('proposal_id'), intent['payload'].get('order_ids')]
        for intent in ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId)))


def _rows(ctx) -> list:
    return [[p.id, p.action, p.status, p.order_ids] for p in sorted(ctx.proposals.query(), key=lambda p: p.id)]


def _decided(ctx) -> list:
    """The executor's decision rows, without a creation minute or the random part of an intent id."""
    return [(action, decision, re.sub(r'intent auto-[0-9a-f]+', 'intent auto-*', _undated(reason)))
            for action, decision, reason in _decisions(ctx)]


def _seen(ctx, wire) -> dict:
    return dict(wire=list(wire), intents=_intents(ctx), **_holding(ctx))


def _a_protected_holding(ctx, **opened_with) -> list:
    """40 shares bought and filled, and the executor's stop working beside
    them. Returns the wire: every order and cancel the broker receives."""
    wire = record_the_wire(ctx.server)
    ctx.manager._process_signal(ctx.work(quantity=40, **opened_with))
    entry, = ctx.server.placed
    ctx.fill(entry)
    ctx.manager.manage_positions()
    assert wire == PROTECTED
    assert _holding(ctx) == dict(holding=40.0, lots=1, tracked_stop=2, working_stops=[[2, 40.0]], inventory=140.0)
    return wire


def _passes(ctx, count) -> None:
    for _pass in range(count):
        ctx.manager.manage_positions()


def _a_sell_signal(ctx, minute=2):
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=minute)))


def _a_time_exit(ctx):
    """The bar on which the holding's ``max_hold_bars=5`` has run out."""
    ctx.manager._process_bar(BarWork(ctx.owner, ctx.contract.conId, TS + pd.Timedelta(minutes=6), 6))


def _an_operators_close(ctx) -> dict:
    """`mmr close` of a strategy's holding is handed to that strategy's
    executor; this is what the executor answers it."""
    report = ctx.manager._operator_close_on_worker(ctx.owner, ctx.contract.conId, 'operator says so')
    return dict(status=report['status'], order_ids=report['order_ids'], detail=_undated(report['detail']))


# The three ways the close of a holding is asked for. They meet in
# AutoExecutor._advance_close. name -> (what the holding is opened with, the request)
CLOSES = {
    'a SELL signal': ({}, _a_sell_signal),
    'a time exit': (dict(max_hold_bars=5), _a_time_exit),
    "an operator's close": ({}, _an_operators_close),
}

# The executor spaces the attempts of a refused close: the first retry on the
# next pass, then 5 s, 10 s, ... of wall clock apart. A test's passes take
# milliseconds or, on a busy machine, seconds; the two helpers below take the
# second wait out of the clock's hands.

def _the_wait_after_a_second_refusal_outlasts_the_test(ctx, monkeypatch) -> None:
    monkeypatch.setattr(ctx.manager, 'RETRY_BACKOFF_S', (0.0, 3600.0, 3600.0, 3600.0, 3600.0, 3600.0))


def _the_wait_has_run_out(ctx) -> None:
    waits = ctx.manager._volatile('_retry_backoff', dict)
    for key, (failures, _due) in list(waits.items()):
        waits[key] = (failures, time.monotonic() - 1.0)


# --------------------------------------------------------------------------
# The executor: a close whose own proposal is gone or has expired (BUG-51)
# --------------------------------------------------------------------------
#
# Classes (a) and (b), as a FIRST attempt and beside the stop
# (tests/test_approve_refusal_flag.py has the resume of a recorded proposal,
# with stops switched off).
#
# Today, in every scenario of this section: the close cancels the stop,
# approve refuses without the flag, and the close is filed UNKNOWN - on that
# pass and on every later one, because the trader never saw the intent and
# so never says that a retry is safe. BUY 40, SELL STP 40, CANCEL 2 and
# nothing more: 40 shares with neither an exit nor a stop, until an operator
# resolves the intent.
#
# With the repair as built the refusal says that nothing was sent: the
# attempt is REJECTED, the exit request moves to a new attempt, and a
# holding whose close has been refused twice gets its stop back for as long
# as it waits.

# 40 shares, and the stop cancelled for a close that is UNKNOWN for good.
STRANDED = dict(
    wire=PROTECTED_AND_THE_STOP_CANCELLED,
    intents=_in_that_order(['OPEN', 'FILLED', 1, [1]], ['PROTECTIVE', 'CANCELLED', None, [2]],
                           ['CLOSE', 'UNKNOWN', 2, None]),
    holding=40.0, lots=1, tracked_stop=None, working_stops=[], inventory=140.0)


@pytest.mark.parametrize('how', ['gone', 'expired'])
@pytest.mark.parametrize('route', list(CLOSES))
def test_a_protected_holdings_close_whose_proposal_is_gone_or_expired_is_never_sent_and_its_stop_stays_cancelled(
        native_protection_owner, monkeypatch, record_property, route, how):  # noqa: F811
    """A SELL signal, a time exit and an operator's `mmr close`, each as the
    first attempt of the close of a protected holding.

    The stop is cancelled, the refusal is filed UNKNOWN with approve's own
    words, and that is all: no later pass retries, nothing is sold, the stop
    is not put back - BUY 40, SELL STP 40, CANCEL 2 and no more, 40 shares
    held. The operator is told PENDING with the refusal, both times they
    ask.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the refusal would be filed REJECTED, the next pass
    would retry under a new proposal, and exactly one SELL MKT 40 (order 3)
    would go out: flat; the operator told SUBMITTED [3] when they ask
    again."""
    ctx = native_protection_owner
    opened_with, close = CLOSES[route]
    wire = _a_protected_holding(ctx, **opened_with)
    _the_next_proposals_do_not_survive(ctx, monkeypatch, 'SELL', how)

    answered = [close(ctx)]
    refused = _seen(ctx, wire)
    ctx.manager.manage_positions()
    retried = _seen(ctx, wire)
    if route == "an operator's close":
        answered.append(close(ctx))                 # the operator asks again
    _manage_and_fill_the_close(ctx)

    _trace(record_property, wire, refused=refused, retried=retried, answered=answered, decisions=_decided(ctx),
           intents=_intents(ctx), rows=_rows(ctx), **_holding(ctx))
    # The first attempt: the stop cancelled for it, the refusal, nothing sold.
    assert refused == STRANDED
    # The next pass: no new attempt, no new proposal - and no stop.
    assert retried == STRANDED, 'the pass after the refusal changed something'
    # And so it stays, through four more passes and the operator's second request.
    assert _seen(ctx, wire) == STRANDED
    assert _decided(ctx) == [('BUY', 'open', 'proposal #1; awaiting fills'),
                             ('SELL', 'close_failed', _refusal(how))]
    assert _rows(ctx) == [[1, 'BUY', 'EXECUTED', [1]]] + ([[2, 'SELL', 'EXPIRED', []]] if how == 'expired' else [])
    if route == "an operator's close":
        assert answered == [dict(status='PENDING', order_ids=[], detail=_refusal(how))] * 2


def _a_close_whose_proposals_would_be_refused_twice(ctx, monkeypatch) -> tuple:
    """The first two closing proposals are past their TTL when they are
    approved; a third would be fresh. The SELL signal's attempt is refused -
    and today it is the only one: the executor writes no second proposal.
    (With the repair as built the next pass's retry is refused too, and the
    executor then waits before it tries again.) Returns (the wire, what was
    seen two passes after the signal)."""
    wire = _a_protected_holding(ctx)
    _the_wait_after_a_second_refusal_outlasts_the_test(ctx, monkeypatch)
    _the_next_proposals_do_not_survive(ctx, monkeypatch, 'SELL', 'expired', times=2)
    _a_sell_signal(ctx)
    _passes(ctx, 2)
    return wire, _seen(ctx, wire)


def test_no_stop_is_put_back_and_nothing_is_sold_after_a_close_whose_proposal_had_expired(
        native_protection_owner, monkeypatch, record_property):  # noqa: F811
    """Two passes after the refused close the holding has no stop, three
    passes later it still has none, and when a wait would be over nothing
    is sold: BUY 40, SELL STP 40, CANCEL 2 and no more, the first attempt
    UNKNOWN for good. One proposal was written for the close, and one
    refusal recorded.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the cause would last for two attempts; while the
    executor waits before the third the holding would have its stop again
    (a new SELL STP 40 at 9.20, order 3), and when the wait is over the
    close would cancel THAT stop and sell: CANCEL 3, SELL MKT 40, flat."""
    ctx = native_protection_owner
    wire, waiting = _a_close_whose_proposals_would_be_refused_twice(ctx, monkeypatch)

    _passes(ctx, 3)
    still_waiting = _seen(ctx, wire)
    _the_wait_has_run_out(ctx)
    _manage_and_fill_the_close(ctx)

    _trace(record_property, wire, waiting=waiting, still_waiting=still_waiting, decisions=_decided(ctx),
           intents=_intents(ctx), rows=_rows(ctx), **_holding(ctx))
    assert waiting == STRANDED
    assert still_waiting == waiting, 'three more passes changed something'
    assert _seen(ctx, wire) == STRANDED, 'a stop was put back, or something was sold'
    assert _rows(ctx) == [[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'EXPIRED', []]]
    assert _decided(ctx) == [('BUY', 'open', 'proposal #1; awaiting fills'),
                             ('SELL', 'close_failed', _refusal('expired', 2))]


def test_no_stop_is_there_to_fire_after_a_close_whose_proposal_had_expired_and_a_later_sell_signal_changes_nothing(
        native_protection_owner, monkeypatch, record_property):  # noqa: F811
    """While the close is UNKNOWN there is no stop at the broker that could
    fire, and the strategy saying SELL again, three bars later, changes
    nothing: no new attempt, no decision row - 40 shares held without an
    exit or a stop.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the stop that was put back (order 3) would be
    there; firing while the close waits, it would sell the 40, no SELL MKT
    would follow, and the later SELL signal would find the strategy flat."""
    ctx = native_protection_owner
    wire, waiting = _a_close_whose_proposals_would_be_refused_twice(ctx, monkeypatch)
    fired = [trade for trade in ctx.server.placed
             if trade.order.orderType == 'STP' and trade.orderStatus.status == 'Submitted']

    for stop in fired:
        ctx.fill(stop)
    _the_wait_has_run_out(ctx)
    _passes(ctx, 5)
    _a_sell_signal(ctx, minute=5)
    _passes(ctx, 3)

    _trace(record_property, wire, waiting=waiting, fired=[stop.order.orderId for stop in fired],
           decisions=_decided(ctx), intents=_intents(ctx), rows=_rows(ctx), **_holding(ctx))
    assert waiting == STRANDED and fired == [], 'a stop was working while the close was unresolved'
    assert _seen(ctx, wire) == STRANDED
    assert _decided(ctx) == [('BUY', 'open', 'proposal #1; awaiting fills'),
                             ('SELL', 'close_failed', _refusal('expired', 2))]


# name -> the account's position after the refused close
BY_THE_RETRY = {
    'the account holds 25': 25.0,
    'the account holds none': 0.0,
    'the position cannot be read, then reads 30': float('nan'),
}


@pytest.mark.parametrize('by_the_retry', list(BY_THE_RETRY))
def test_a_close_whose_proposal_is_gone_is_not_sent_whatever_the_account_holds_afterwards(
        native_protection_owner, monkeypatch, record_property, by_the_retry):  # noqa: F811
    """The strategy owns 40 of the account's 140. Its close is refused (the
    proposal is gone); afterwards the ACCOUNT's position changes - to 25, to
    none, to unreadable and then 30. Nothing is sent in any of the three:
    BUY 40, SELL STP 40, CANCEL 2, the close UNKNOWN.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the close would be retried and sized again
    against the account at the retry: 25 held, SELL 25; none held, nothing;
    unreadable, nothing until it reads 30, then SELL 30 - never the 40 the
    refused attempt was sized for."""
    ctx = native_protection_owner
    position = BY_THE_RETRY[by_the_retry]
    wire = _a_protected_holding(ctx)
    _the_next_proposals_do_not_survive(ctx, monkeypatch, 'SELL', 'gone')
    _a_sell_signal(ctx)
    refused = _seen(ctx, wire)

    ctx.server.inventory = position
    _passes(ctx, 4)
    after_four_passes = list(wire)
    if position != position:
        ctx.server.inventory = 30.0
    _manage_and_fill_the_close(ctx)

    _trace(record_property, wire, refused=refused, after_four_passes=after_four_passes, intents=_intents(ctx),
           rows=_rows(ctx))
    assert refused == STRANDED
    assert after_four_passes == PROTECTED_AND_THE_STOP_CANCELLED
    assert wire == PROTECTED_AND_THE_STOP_CANCELLED, 'something was sent for a close that is UNKNOWN'
    assert _intents(ctx) == STRANDED['intents'] and _rows(ctx) == [[1, 'BUY', 'EXECUTED', [1]]]
    assert ctx.server.inventory == (30.0 if position != position else position), 'the account was sold from'


# --------------------------------------------------------------------------
# The executor: somebody else's exit for the shares of a strategy whose own
# close is unresolved (BUG-51)
# --------------------------------------------------------------------------
#
# Classes (f) and (h): what the stop of class (b) would hold back.
#
# A strategy's working stop is a working reduction of the strategy's, and
# the trader reserves the strategy's shares for it against every OTHER owner
# of an exit on that instrument ("reserved by working reductions owned
# elsewhere", TradeExecutioner). That is the rule for any strategy's stop.
# The controls of this section are a holding nobody has asked to close, and
# a close the TRADER refused twice - which is retried today, and waits with
# its stop put back (order 3).
#
# A close whose own proposal was gone or expired is not in that state today.
# It is UNKNOWN, the stop it cancelled is not put back and no stop is
# working - so the shares are free, and an exit somebody else sends for them
# goes out: the operator's `mmr sell`, an approved SELL proposal, the
# operator's own `mmr protect`, a trim by `mmr resize-positions`, another
# strategy's close. The holding is unprotected, and an exit by hand works.
#
# With the repair as built it is the other way round. The close is retried
# and its stop is put back between attempts, as after a refusal by the
# trader - and behind that stop each of those exits is DEFERRED, nothing
# sent, or, where the account holds more than the strategy does, sized down
# to what the stop leaves free. An exit-class order that is sent today is
# not sent, or is sent smaller: the first thing a repair of that pass was
# not to do. It is not separable from the stop that protects the holding
# while its close waits, and the strategy's own exit is never held by it
# (the close cancels it first); whether an operator's exit may wait behind
# a stop that is there only because of the repair is the owner's to say.
#
# The fifth review measured two more things that stop does, on the branch
# (they are pinned on neither tree). Its send is not acknowledged - the
# link drops: then there is no stop, the strategy's close waits behind the
# unconfirmed send for good, and every exit by hand is DEFERRED ("reserved
# ... by unconfirmed earlier sends") until an operator settles the
# reservation, where today `mmr sell` is placed. And another strategy that
# then buys the instrument gets its own stop sized to what the first stop
# leaves free - SELL STP 5 for a holding of 10, cancelled and re-placed on
# every pass - where today it is SELL STP 10, placed once.

NEVER_ASKED = 'nobody has asked for a close'

# A holding whose close the TRADER refused twice: the stop is back (order
# 3) while the executor waits before its third attempt. With the repair as
# built this is also the state of a close whose proposals were gone or
# expired; today that close is STRANDED.
THE_STOP_AGAIN = placed(3, 'SELL', 'STP', 40, stop=9.2, tif='GTC', owner=EXECUTOR)
WAITING_WITH_ITS_STOP_BACK = dict(
    wire=PROTECTED_AND_THE_STOP_CANCELLED + [THE_STOP_AGAIN],
    intents=_in_that_order(['OPEN', 'FILLED', 1, [1]], ['PROTECTIVE', 'CANCELLED', None, [2]],
                           ['CLOSE', 'REJECTED', 2, None], ['CLOSE', 'REJECTED', 3, None],
                           ['PROTECTIVE', 'WORKING', None, [3]]),
    holding=40.0, lots=1, tracked_stop=3, working_stops=[[3, 40.0]], inventory=140.0)


def _the_trader_refuses_the_strategys_next_closes(ctx, monkeypatch, times=2) -> list:
    """The control: the next ``times`` closes of the strategy reach the
    trader, which refuses each cleanly - a refusal the executor files
    REJECTED today. Anybody else's order is placed as it is. Returns the
    list the refusals are recorded in."""
    real = ctx.server._place_expressive_order
    refused = []

    @functools.wraps(real)
    async def refuse_the_close(*args, **kwargs):
        action = args[1] if len(args) > 1 else kwargs.get('action')
        if str(action) == 'SELL' and kwargs.get('algo_name') == ctx.owner and len(refused) < times:
            refused.append(1)
            return SuccessFail.fail(error='the trader says no to this close')
        return await real(*args, **kwargs)

    monkeypatch.setattr(ctx.server, '_place_expressive_order', refuse_the_close)
    return refused


def _a_holding_whose_close_waits(ctx, monkeypatch, how, *, the_account_holds, the_cause_lasts=False) -> list:
    """The strategy's 40 beside its stop, and what has become of its close.
    NEVER_ASKED: no close was asked for. BY_THE_TRADER: the trader refused
    it twice and it waits for a third attempt, its stop put back. 'gone' or
    'expired': its closing proposals do not survive to their approval - the
    next two, or with ``the_cause_lasts`` every one; today the first refusal
    leaves the close UNKNOWN and no second proposal is ever written. The
    account then holds ``the_account_holds`` shares of the instrument.
    Returns the wire."""
    wire = _a_protected_holding(ctx)
    _the_wait_after_a_second_refusal_outlasts_the_test(ctx, monkeypatch)
    if how == BY_THE_TRADER:
        _the_trader_refuses_the_strategys_next_closes(ctx, monkeypatch)
    elif how != NEVER_ASKED:
        _the_next_proposals_do_not_survive(ctx, monkeypatch, 'SELL', how, times=99 if the_cause_lasts else 2,
                                           only_the_strategys=True)
    if how != NEVER_ASKED:
        _a_sell_signal(ctx)
    _passes(ctx, 2)
    ctx.server.inventory = float(the_account_holds)
    _passes(ctx, 1)
    return wire


def _answered(reply) -> dict:
    """What the trader, or approve, answered an order that did not come from
    the executor: whether it was placed, in which words it was not, and the
    order that reached the broker."""
    error = None if reply.error is None else re.sub(r'intent simple:[0-9a-f]+', 'intent simple:*', str(reply.error))
    placed_as = reply.obj
    order = getattr(placed_as, 'order', None)
    if order is not None:
        placed_as = [order.orderId, order.action, order.orderType, float(order.totalQuantity)]
    return dict(placed=reply.is_success(), error=error, order=placed_as)


def _mmr_sell(ctx, quantity) -> dict:
    """`mmr sell AUDIT --market --quantity N`: the call the command makes."""
    return _answered(asyncio.run(ctx.api.place_order_simple(
        contract=ctx.contract, action='SELL', equity_amount=None, quantity=quantity, limit_price=None,
        market_order=True)))


def _an_approved_sell_proposal(ctx, quantity) -> dict:
    """`mmr propose AUDIT SELL --market --quantity N`, then `mmr approve`."""
    proposal_id, _, _ = ctx.sdk.propose(
        symbol=ctx.contract.symbol, action='SELL', quantity=quantity,
        execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'), sec_type=ctx.contract.secType,
        exchange=ctx.contract.exchange, currency=ctx.contract.currency, metadata={'con_id': ctx.contract.conId})
    return _answered(ctx.sdk.approve(proposal_id))


def _mmr_protect(ctx, quantity) -> dict:
    """`mmr protect AUDIT --stop 8.5`: the operator's own stop for the shares."""
    return _answered(asyncio.run(ctx.api.place_standalone_order(
        contract=ctx.contract, action='SELL', quantity=quantity, order_type='STP', aux_price=8.5, tif='GTC')))


def _mmr_cancel(ctx, order_id) -> bool:
    """`mmr cancel N`: the call the command makes."""
    return ctx.api.cancel_order(order_id).is_success()


# an exit somebody other than the strategy sends for the shares ->
#   (the call, the words in front of the trader's verdict when it defers, what the answer names when the
#    order is placed as order 3, that order as the broker receives it)
ANOTHER_OWNERS_EXIT = {
    '`mmr sell`': (_mmr_sell, 'RETRYABLE: intent simple:*: ', [3, 'SELL', 'MKT', 40.0],
                   placed(3, 'SELL', 'MKT', 40, owner='global|mmr:simple:*')),
    'an approved SELL proposal': (_an_approved_sell_proposal, '', [3],
                                  placed(3, 'SELL', 'MKT', 40, owner='proposal|mmr:proposal:3')),
    '`mmr protect`': (_mmr_protect, '', [3, 'SELL', 'STP', 40.0],
                      placed(3, 'SELL', 'STP', 40, stop=8.5, tif='GTC', owner='|mmr:protective-*')),
}


def _deferred_behind(stop_id, quantity=40) -> str:
    return (f'DEFERRED: SELL {quantity} not placed: all {quantity} held are reserved by working reductions owned '
            f'elsewhere [{stop_id} (owner native_submit)]; that owner must retire them (or cancel them explicitly) '
            'before this close')


def _another_owners_exit_of_the_strategys_shares(ctx, monkeypatch, how, path) -> dict:
    wire = _a_holding_whose_close_waits(ctx, monkeypatch, how, the_account_holds=40)
    waiting = _seen(ctx, wire)
    send = ANOTHER_OWNERS_EXIT[path][0]
    answer = send(ctx, 40)
    _passes(ctx, 2)
    return dict(wire=wire, waiting=waiting, answer=answer, **_holding(ctx))


@pytest.mark.parametrize('how', NOT_FLAGGED)
@pytest.mark.parametrize('path', list(ANOTHER_OWNERS_EXIT))
def test_another_owners_exit_of_the_strategys_shares_is_placed_while_the_strategys_own_close_is_unknown(
        native_protection_owner, monkeypatch, record_property, path, how):  # noqa: F811
    """The account holds nothing but the strategy's 40. Its close was
    refused (the proposal gone, or expired) and is UNKNOWN: BUY 40, SELL
    STP 40, CANCEL 2, no stop working. Now somebody else sends an exit for
    those shares - the operator's `mmr sell`, an approved SELL proposal,
    the operator's own `mmr protect`. It is PLACED, as order 3: SELL MKT
    40, or the operator's SELL STP 40 at 8.50. The strategy's own close
    stays UNKNOWN.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the strategy's close would have been refused
    twice and be waiting with its stop back (SELL STP 40, order 3), and
    this exit would NOT be placed: "DEFERRED: SELL 40 not placed: all 40
    held are reserved by working reductions owned elsewhere [3 (owner
    native_submit)] ...", as in the two controls below."""
    seen = _another_owners_exit_of_the_strategys_shares(native_protection_owner, monkeypatch, how, path)

    _trace(record_property, **seen)
    _send, _prefix, named, the_exit = ANOTHER_OWNERS_EXIT[path]
    assert seen['waiting'] == dict(STRANDED, inventory=40.0)
    assert seen['answer'] == dict(placed=True, error=None, order=named)
    assert seen['wire'] == PROTECTED_AND_THE_STOP_CANCELLED + [the_exit], 'not the one exit, placed whole'
    # The strategy's holding is as it was: attributed, its own close unresolved, no stop of its own.
    assert (seen['holding'], seen['tracked_stop']) == (40.0, None)
    assert seen['working_stops'] == ([[3, 40.0]] if path == '`mmr protect`' else [])


@pytest.mark.parametrize('how', [NEVER_ASKED, BY_THE_TRADER])
@pytest.mark.parametrize('path', list(ANOTHER_OWNERS_EXIT))
def test_another_owners_exit_of_a_strategys_shares_is_deferred_behind_its_stop_on_both_trees(
        native_protection_owner, monkeypatch, record_property, path, how):  # noqa: F811
    """The two controls, UNCHANGED - the same trace before and after the
    approve repairs. A holding nobody has asked to close has its first stop
    (order 2); one whose close the TRADER refused twice has the stop that
    was put back (order 3). Either way the other owner's exit is DEFERRED
    behind it. BUG-51 is about which refusals of a close put the stop back,
    not about what a strategy's stop does to somebody else's exit."""
    seen = _another_owners_exit_of_the_strategys_shares(native_protection_owner, monkeypatch, how, path)

    _trace(record_property, **seen)
    prefix = ANOTHER_OWNERS_EXIT[path][1]
    stop = 2 if how == NEVER_ASKED else 3
    before = PROTECTED if how == NEVER_ASKED else WAITING_WITH_ITS_STOP_BACK['wire']
    assert seen['waiting']['wire'] == before and seen['waiting']['working_stops'] == [[stop, 40.0]]
    if how == BY_THE_TRADER:
        assert seen['waiting'] == dict(WAITING_WITH_ITS_STOP_BACK, inventory=40.0)
    assert seen['answer'] == dict(placed=False, error=prefix + _deferred_behind(stop), order=None)
    assert seen['wire'] == before, 'something reached the broker'
    assert (seen['holding'], seen['tracked_stop'], seen['working_stops']) == (40.0, stop, [[stop, 40.0]])


@pytest.mark.parametrize('how', ['gone', 'expired', NEVER_ASKED, BY_THE_TRADER])
@pytest.mark.parametrize('quantity', [100, 120])
def test_another_owners_sell_goes_out_whole_unless_a_stop_of_the_strategy_is_working(
        native_protection_owner, monkeypatch, record_property, quantity, how):  # noqa: F811
    """The account holds 140: 100 of the operator's and the strategy's 40.
    The operator sells 100, or 120, with `mmr sell`.

    Where the strategy's close was refused for a proposal that was gone or
    expired, no stop is working (the wire before the sell is BUY 40, SELL
    STP 40, CANCEL 2, the close UNKNOWN): the sell is order 3 and is placed
    whole - SELL MKT 100, and SELL MKT 120.

    The other four cases are the controls: beside the stop of a holding
    nobody has asked to close, and of one whose close the trader refused
    twice, 100 fit and go out whole; of 120 the trader places 100 - what
    the stop leaves free - and answers success.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the first four cases would be the trace of the
    second control: the stop put back (order 3), and the sell placed as
    order 4 - SELL MKT 100, also where 120 were asked for."""
    ctx = native_protection_owner
    wire = _a_holding_whose_close_waits(ctx, monkeypatch, how, the_account_holds=140)
    before = list(wire)

    answer = _mmr_sell(ctx, quantity)
    _passes(ctx, 2)

    _trace(record_property, wire, before=before, answer=answer, **_holding(ctx))
    if how in NOT_FLAGGED:
        assert before == PROTECTED_AND_THE_STOP_CANCELLED
        assert answer == dict(placed=True, error=None, order=[3, 'SELL', 'MKT', float(quantity)])
        assert wire == before + [placed(3, 'SELL', 'MKT', quantity, owner='global|mmr:simple:*')]
        assert (_holding(ctx)['holding'], _holding(ctx)['working_stops']) == (40.0, [])
        return
    stop = 2 if how == NEVER_ASKED else 3
    assert before == (PROTECTED if how == NEVER_ASKED else WAITING_WITH_ITS_STOP_BACK['wire'])
    sold = 100.0                                # what the strategy's stop leaves free of the 140
    assert answer == dict(placed=True, error=None, order=[stop + 1, 'SELL', 'MKT', sold])
    assert wire == before + [placed(stop + 1, 'SELL', 'MKT', sold, owner='global|mmr:simple:*')]
    assert (_holding(ctx)['holding'], _holding(ctx)['working_stops']) == (40.0, [[stop, 40.0]]), (
        "the strategy's holding or its stop was touched")


ANOTHER_STRATEGY = 'another_strategy'


@pytest.mark.parametrize('how', ['gone', 'expired', NEVER_ASKED, BY_THE_TRADER])
def test_another_strategys_close_goes_out_whole_unless_a_stop_of_the_first_strategy_is_working(
        native_protection_owner, monkeypatch, record_property, how):  # noqa: F811
    """"Every other owner" includes another strategy. Two strategies hold
    the instrument - this one 40, another one 10, each beside its own stop -
    and the account is then left with 45 (shares were sold outside the
    executor). The OTHER strategy says SELL, and its own stop is cancelled
    for its close.

    Where the first strategy's close was refused for a proposal that was
    gone or expired, none of the first strategy's stops is working (CANCEL
    2, the close UNKNOWN), and the other strategy's SELL MKT 10 goes out
    whole, as order 5.

    The other two cases are the controls: beside the first strategy's stop
    - its first, or the one put back after the trader refused its close
    twice - the trader places 5 of the 10: what that stop leaves free.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the first two cases would be the second
    control's trace: the first strategy's stop put back (order 5) and the
    other strategy's close placed as SELL MKT 5 (order 6)."""
    ctx = native_protection_owner
    wire = _a_protected_holding(ctx)
    ctx.manager._process_signal(ctx.work(strategy_name=ANOTHER_STRATEGY, quantity=10))
    ctx.fill(ctx.server.placed[-1])
    ctx.manager.manage_positions()
    two_holdings = list(wire)
    _the_wait_after_a_second_refusal_outlasts_the_test(ctx, monkeypatch)
    if how == BY_THE_TRADER:
        _the_trader_refuses_the_strategys_next_closes(ctx, monkeypatch)
    elif how != NEVER_ASKED:
        _the_next_proposals_do_not_survive(ctx, monkeypatch, 'SELL', how, times=2, only_the_strategys=True)
    if how != NEVER_ASKED:
        _a_sell_signal(ctx)
    _passes(ctx, 2)
    ctx.server.inventory = 45.0
    _passes(ctx, 1)
    before = list(wire)

    ctx.manager._process_signal(ctx.work(strategy_name=ANOTHER_STRATEGY, action=Action.SELL,
                                         bar_ts=TS + pd.Timedelta(minutes=3)))
    _passes(ctx, 3)

    _trace(record_property, wire, before=before, **_holding(ctx))
    theirs = 'another_strategy|mmr:auto-*'
    assert two_holdings == PROTECTED + [placed(3, 'BUY', 'MKT', 10, owner=theirs),
                                        placed(4, 'SELL', 'STP', 10, stop=9.2, tif='GTC', owner=theirs)]
    if how in NOT_FLAGGED:
        assert before == two_holdings + [cancelled(2)], "a stop of the first strategy's was put back"
        assert wire == before + [cancelled(4), placed(5, 'SELL', 'MKT', 10, owner=theirs)]
        assert (_holding(ctx)['holding'], _holding(ctx)['working_stops']) == (40.0, [])
        return
    put_back = [] if how == NEVER_ASKED else [cancelled(2),
                                             placed(5, 'SELL', 'STP', 40, stop=9.2, tif='GTC', owner=EXECUTOR)]
    assert before == two_holdings + put_back
    first_stop, their_close = (2, 5) if how == NEVER_ASKED else (5, 6)
    assert wire == before + [cancelled(4), placed(their_close, 'SELL', 'MKT', 5, owner=theirs)]
    assert (_holding(ctx)['holding'], _holding(ctx)['working_stops']) == (40.0, [[first_stop, 40.0]]), (
        "the first strategy's holding or its stop was touched")


@pytest.mark.parametrize('how', NOT_FLAGGED)
def test_while_every_closing_proposal_is_refused_the_executor_sends_nothing_and_an_exit_by_hand_goes_out(
        native_protection_owner, monkeypatch, record_property, how):  # noqa: F811
    """The cause lasts: every closing proposal of the strategy is gone, or
    expired, by the time it is approved. The account holds only the
    strategy's 40. After the refusal the operator (1) asks the strategy's
    executor to close the holding (`mmr close`), (2) sells the 40 directly
    (`mmr sell`), (3) asks the executor again.

    The executor answers PENDING both times, with the words of the ONE
    refusal there was, and sends nothing: the close is UNKNOWN, no new
    attempt is made for either request, and there is no stop. The direct
    SELL MKT 40 is placed (order 3). An exit by hand goes out, and the
    holding is unprotected until it does.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - it would be the other way round. Each request
    through the executor would be a NEW attempt at once: the stop cancelled
    for it, approve refusing, the operator answered PENDING, the next pass
    putting the stop back (CANCEL 3, SELL STP 40 as order 4; then CANCEL 4,
    order 5). The direct sell would be DEFERRED behind the stop of the
    moment: no exit by hand would go out while the cause lasts, and the
    holding would have a stop at the end of every pass."""
    ctx = native_protection_owner
    wire = _a_holding_whose_close_waits(ctx, monkeypatch, how, the_account_holds=40, the_cause_lasts=True)
    waiting = _seen(ctx, wire)

    first = _an_operators_close(ctx)
    asked = _seen(ctx, wire)
    _passes(ctx, 2)
    direct = _mmr_sell(ctx, 40)
    second = _an_operators_close(ctx)
    _passes(ctx, 2)

    _trace(record_property, wire, waiting=waiting, first=first, asked=asked, direct=direct, second=second,
           decisions=_decided(ctx), intents=_intents(ctx), rows=_rows(ctx), **_holding(ctx))
    assert waiting == dict(STRANDED, inventory=40.0)
    assert first == dict(status='PENDING', order_ids=[], detail=_refusal(how, 2))
    assert asked == waiting, "the operator's request changed something"
    assert direct == dict(placed=True, error=None, order=[3, 'SELL', 'MKT', 40.0])
    assert second == first
    assert wire == PROTECTED_AND_THE_STOP_CANCELLED + [placed(3, 'SELL', 'MKT', 40, owner='global|mmr:simple:*')], (
        'the executor sent something, or the exit by hand did not go out')
    assert _holding(ctx) == dict(holding=40.0, lots=1, tracked_stop=None, working_stops=[], inventory=40.0)
    assert _intents(ctx) == STRANDED['intents']
    assert _decided(ctx) == [('BUY', 'open', 'proposal #1; awaiting fills'), ('SELL', 'close_failed', _refusal(how))]
    assert _rows(ctx) == [[1, 'BUY', 'EXECUTED', [1]]] + ([[2, 'SELL', 'EXPIRED', []]] if how == 'expired' else [])


@pytest.mark.parametrize('how', NOT_FLAGGED)
def test_a_time_exit_whose_proposal_is_gone_or_expired_is_attempted_once_and_no_later_bar_tries_again(
        native_protection_owner, monkeypatch, record_property, how):  # noqa: F811
    """The same lasting cause, met by a time exit: ``max_hold_bars`` has run
    out, and every closing proposal is gone, or expired. The first bar's
    attempt cancels the stop and is refused; the close is UNKNOWN from then
    on. The two bars after it attempt nothing and no pass puts a stop back:
    BUY 40, SELL STP 40, CANCEL 2 and no more, one refusal recorded.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - each bar would ask again and be a new attempt at
    once: the stop of the moment cancelled, approve refusing, the pass after
    the bar putting a stop back. Over the three bars: CANCEL 2, SELL STP 40
    (order 3), CANCEL 3, order 4, CANCEL 4, order 5 - one cancel and one
    new stop a bar, the holding without a stop from the bar to the next
    pass, and nothing sold."""
    ctx = native_protection_owner
    wire = _a_protected_holding(ctx, max_hold_bars=5)
    _the_wait_after_a_second_refusal_outlasts_the_test(ctx, monkeypatch)
    _the_next_proposals_do_not_survive(ctx, monkeypatch, 'SELL', how, times=99, only_the_strategys=True)

    stops = []
    for bar in (6, 7, 8):
        ctx.manager._process_bar(BarWork(ctx.owner, ctx.contract.conId, TS + pd.Timedelta(minutes=bar), bar))
        on_the_bar = _holding(ctx)['working_stops']
        ctx.manager.manage_positions()
        stops.append([bar, on_the_bar, _holding(ctx)['working_stops']])

    _trace(record_property, wire, stops=stops, decisions=_decided(ctx), intents=_intents(ctx), **_holding(ctx))
    # [the bar, the stops working after the bar, and after the pass that follows it]
    assert stops == [[6, [], []], [7, [], []], [8, [], []]]
    assert _seen(ctx, wire) == STRANDED, 'a later bar tried again, or a stop was put back'
    assert _decided(ctx) == [('BUY', 'open', 'proposal #1; awaiting fills'), ('SELL', 'close_failed', _refusal(how))]


def _mmr_resize(ctx, target) -> dict:
    """`mmr resize-positions`, for this one position: the trader's
    server-coordinated trim of the account's position to ``target`` shares."""
    return _answered(asyncio.run(ctx.api.resize_position(contract=ctx.contract, target_quantity=target)))


@pytest.mark.parametrize('how', ['gone', 'expired', NEVER_ASKED, BY_THE_TRADER])
def test_a_resize_trim_of_the_position_goes_out_unless_a_stop_of_the_strategy_is_working(
        native_protection_owner, monkeypatch, record_property, how):  # noqa: F811
    """The account holds 140: 100 of the operator's and the strategy's 40.
    `mmr resize-positions` asks the trader to trim the position to 120.

    Where the strategy's close was refused for a proposal that was gone or
    expired, no exit is working on the position (CANCEL 2, the close
    UNKNOWN), and the trim goes out: SELL MKT 20, order 3.

    The other two cases are the controls. The trader does not trim a
    position that has a working exit on that side - "DEFERRED: 1 working
    SELL order(s) protect this position ... No orders changed" - although
    the 20 would fit beside the strategy's stop.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the first two cases would be the second
    control's trace: the stop put back (order 3) and the trim DEFERRED."""
    ctx = native_protection_owner
    wire = _a_holding_whose_close_waits(ctx, monkeypatch, how, the_account_holds=140)
    before = list(wire)

    answer = _mmr_resize(ctx, 120)
    _passes(ctx, 2)

    _trace(record_property, wire, before=before, answer=answer, **_holding(ctx))
    if how in NOT_FLAGGED:
        assert before == PROTECTED_AND_THE_STOP_CANCELLED
        assert answer == dict(placed=True, error=None, order=dict(
            status='SUBMITTED', order_ids=[3], target_quantity=120, protection='NO_EXISTING_PROTECTION'))
        assert wire == before + [placed(3, 'SELL', 'MKT', 20, outside_rth=False, owner='|mmr:resize:*')]
        assert (_holding(ctx)['holding'], _holding(ctx)['working_stops']) == (40.0, [])
        return
    stop = 2 if how == NEVER_ASKED else 3
    assert before == (PROTECTED if how == NEVER_ASKED else WAITING_WITH_ITS_STOP_BACK['wire'])
    assert answer['placed'] is False and answer['order'] is None
    assert answer['error'] == (
        'DEFERRED: 1 working SELL order(s) protect this position and there is no handoff to a trim: IB refuses '
        'to add a working order to an OCA group (error 10327). No orders changed. Cancel or replace the '
        'protection explicitly (cancel / protect), or use close')
    assert wire == before, 'a trim went out beside the stop'
    assert (_holding(ctx)['holding'], _holding(ctx)['working_stops']) == (40.0, [[stop, 40.0]])


# -- ... and an exit by hand beside a strategy's stop ------------------------
#
# What an operator can do by hand beside ANY strategy's working stop
# (NEVER_ASKED, the control): cancel the stop, and sell the shares in the
# moment before the executor's next pass - about a second in production, so
# in practice with strategy_service stopped. One pass later the executor
# has put a stop back and the sell is DEFERRED behind it.
#
# Today that is not the state of a holding whose close was refused for a
# proposal that was gone or expired: there is no stop to cancel, none comes
# back, and `mmr sell` goes out whenever it is sent. With the repair as
# built it would be, for as long as the cause lasts - and these two tests
# are then what an operator can still do.

@pytest.mark.parametrize('how', ['gone', 'expired', NEVER_ASKED])
def test_by_hand_the_shares_are_sold_before_the_executors_next_pass_with_a_stop_to_cancel_first_or_none(
        native_protection_owner, monkeypatch, record_property, how):  # noqa: F811
    """`mmr cancel` of the strategy's working stop, then `mmr sell` of the
    40, with no pass of the executor in between: SELL MKT 40 is placed. The
    executor's passes after it place nothing; when the sell has filled the
    holding is retired, and the account is flat.

    The control, a holding nobody has asked to close: the stop is order 2,
    its cancel succeeds, the sell is order 3 (and the trader refuses the
    executor a new stop beside the working sell).

    Where the strategy's close was refused for a proposal that was gone or
    expired, there is no stop to cancel - `mmr cancel 3` answers that there
    is no such order - and the same SELL MKT 40 is placed, as order 3.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the first two cases would be as the control with
    the stop that was put back: CANCEL 3, then SELL MKT 40 as order 4."""
    ctx = native_protection_owner
    wire = _a_holding_whose_close_waits(ctx, monkeypatch, how, the_account_holds=40)
    before = list(wire)
    stop = 2 if how == NEVER_ASKED else 3

    cancelled_by_hand = _mmr_cancel(ctx, stop)
    answer = _mmr_sell(ctx, 40)
    _passes(ctx, 3)
    after_three_passes = list(wire)
    for sell in [trade for trade in ctx.server.placed
                 if trade.order.orderType == 'MKT' and trade.orderStatus.status == 'Submitted']:
        ctx.fill(sell)
    _age_opening_fills(ctx.manager)             # the position report has long caught up with the entry's fill
    _passes(ctx, 3)

    _trace(record_property, wire, before=before, cancelled_by_hand=cancelled_by_hand, answer=answer,
           after_three_passes=after_three_passes, intents=_intents(ctx), **_holding(ctx))
    if how in NOT_FLAGGED:
        by_hand = [placed(3, 'SELL', 'MKT', 40, owner='global|mmr:simple:*')]
        assert before == PROTECTED_AND_THE_STOP_CANCELLED
        assert cancelled_by_hand is False, 'there was a stop to cancel'
        assert answer == dict(placed=True, error=None, order=[3, 'SELL', 'MKT', 40.0])
        assert after_three_passes == before + by_hand, 'the executor placed something beside the sell'
        assert wire == before + by_hand
        assert _holding(ctx) == dict(FLAT, inventory=0.0)
        return
    by_hand = [cancelled(stop), placed(stop + 1, 'SELL', 'MKT', 40, owner='global|mmr:simple:*')]
    assert cancelled_by_hand is True
    assert answer == dict(placed=True, error=None, order=[stop + 1, 'SELL', 'MKT', 40.0])
    assert after_three_passes == before + by_hand, 'the executor placed something beside the sell'
    assert wire == before + by_hand
    assert _holding(ctx) == dict(FLAT, inventory=0.0)


@pytest.mark.parametrize('how', ['gone', 'expired', NEVER_ASKED])
def test_by_hand_one_pass_later_the_sell_is_deferred_only_where_the_executor_has_put_a_stop_back(
        native_protection_owner, monkeypatch, record_property, how):  # noqa: F811
    """The same, with ONE pass of the executor between the operator's
    cancel and their sell.

    The control, a holding nobody has asked to close: a new stop is working
    (order 3) and the sell is DEFERRED behind it. A stop cancelled by hand
    loses the race with the executor, for any holding of a strategy.

    Where the strategy's close was refused for a proposal that was gone or
    expired, no stop is there to cancel or to come back - the executor's
    pass places nothing - and SELL MKT 40 is placed (order 3).

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the first two cases would be as the control: the
    stop that was put back cancelled by hand (CANCEL 3), a new one working
    one pass later (order 4), and the sell DEFERRED behind it."""
    ctx = native_protection_owner
    wire = _a_holding_whose_close_waits(ctx, monkeypatch, how, the_account_holds=40)
    before = list(wire)
    stop = 2 if how == NEVER_ASKED else 3

    cancelled_by_hand = _mmr_cancel(ctx, stop)
    _passes(ctx, 1)
    answer = _mmr_sell(ctx, 40)

    _trace(record_property, wire, before=before, cancelled_by_hand=cancelled_by_hand, answer=answer,
           intents=_intents(ctx), **_holding(ctx))
    if how in NOT_FLAGGED:
        assert before == PROTECTED_AND_THE_STOP_CANCELLED
        assert cancelled_by_hand is False, 'there was a stop to cancel'
        assert answer == dict(placed=True, error=None, order=[3, 'SELL', 'MKT', 40.0])
        assert wire == before + [placed(3, 'SELL', 'MKT', 40, owner='global|mmr:simple:*')], (
            'the executor put a stop back, or the sell did not go out')
        assert _holding(ctx) == dict(holding=40.0, lots=1, tracked_stop=None, working_stops=[], inventory=40.0)
        return
    assert cancelled_by_hand is True
    assert wire == before + [cancelled(stop),
                             placed(stop + 1, 'SELL', 'STP', 40, stop=9.2, tif='GTC', owner=EXECUTOR)]
    assert answer == dict(placed=False, error='RETRYABLE: intent simple:*: ' + _deferred_behind(stop + 1), order=None)
    assert _holding(ctx) == dict(holding=40.0, lots=1, tracked_stop=stop + 1, working_stops=[[stop + 1, 40.0]],
                                 inventory=40.0)


@pytest.mark.parametrize('how', ['gone', 'expired', NEVER_ASKED, BY_THE_TRADER])
def test_an_opening_at_the_open_order_limit_is_refused_only_while_a_stop_of_the_strategy_is_working(
        native_protection_owner, monkeypatch, record_property, how):  # noqa: F811
    """One more thing a working order does, whoever it belongs to: it is
    counted (class (h)). The risk gate refuses an OPENING while the account
    has ``max_open_orders`` working orders (15 unless configured), and the
    count is of every working order in the book, stops included. With the
    limit at 1, the operator proposes and approves BUY 5 on the instrument.

    Where the strategy's close was refused for a proposal that was gone or
    expired, nothing is working (the close UNKNOWN, its stop cancelled):
    the count is 0 and BUY MKT 5 is placed, as order 3.

    The other two cases are the controls: the strategy's stop is the one
    working order, and the opening is refused - "max open orders exceeded:
    1 >= 1".

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the first two cases would be the second
    control's trace: the stop put back, and this OPENING, which is sent
    today, refused at the limit. (And the other way round wherever that
    repair cancels a stop that is kept today. In general every order that
    is working, and every opening that goes out, with the repair and not
    without it is also COUNTED by the gates that count - this limit and
    the manifest's caps, and, as the fifth review measured, the risk
    gate's hourly order rate and daily opening notional - so a later
    opening can be refused on account of it.)

    The harness's risk inputs carry a fixed open-order count of 0; for this
    test the count is the book's own, the expression
    ``Trader.gather_risk_inputs`` uses."""
    ctx = native_protection_owner
    wire = _a_holding_whose_close_waits(ctx, monkeypatch, how, the_account_holds=140)
    before = list(wire)
    ctx.server.risk_gate = RiskGate(RiskLimits(max_open_orders=1), ctx.server.event_store)
    fixed = ctx.server.gather_risk_inputs
    monkeypatch.setattr(ctx.server, 'gather_risk_inputs', lambda: dataclasses.replace(
        fixed(), open_order_count=ctx.server.book.get_open_order_count()))
    working = ctx.server.book.get_open_order_count()

    proposal_id, _, _ = ctx.sdk.propose(
        symbol=ctx.contract.symbol, action='BUY', quantity=5,
        execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'), sec_type=ctx.contract.secType,
        exchange=ctx.contract.exchange, currency=ctx.contract.currency, metadata={'con_id': ctx.contract.conId})
    answer = _answered(ctx.sdk.approve(proposal_id))

    _trace(record_property, wire, before=before, working=working, answer=answer, **_holding(ctx))
    if how in NOT_FLAGGED:
        assert before == PROTECTED_AND_THE_STOP_CANCELLED and working == 0, 'an order is working'
        assert answer == dict(placed=True, error=None, order=[3])
        assert wire == before + [placed(3, 'BUY', 'MKT', 5, owner='proposal|mmr:proposal:3')]
        return
    assert working == 1, "the strategy's stop is the one working order"
    assert answer == dict(placed=False, error='Risk gate: max open orders exceeded: 1 >= 1', order=None)
    assert wire == before, 'an opening went out at the open-order limit'


# --------------------------------------------------------------------------
# The executor: the emergency route after a close that is UNKNOWN, and the
# strategy's next BUY signal (BUG-51)
# --------------------------------------------------------------------------
#
# Class (a) again: the executor's fourth exit route, and what follows a
# close that is over.
#
# The executor has a fourth exit route beside the SELL signal, the time exit
# and the operator's close: a SELL it could not put through its durable
# journal is remembered and sent through the trader's reduce-only endpoint.
# That route sizes nothing while an attempt of the holding is unresolved
# ("unresolved broker execution"), so today it is not sent behind a close
# that is UNKNOWN because its proposal was gone or expired. After a close
# the TRADER refused it goes out - once - and what it does with the stop
# that was put back is what that route does with any stop: sold beside it
# where the account has room (and the stop is cancelled once that SELL is
# seen filled - the owner's answer of 2026-12-15, "Cancel after the fill";
# until then it was left working afterwards),
# cancelled first where it has none. With the repair as built that is what
# it does after a close whose proposal was gone or expired, too.
#
# And a strategy whose close is UNKNOWN still holds its shares: its next
# BUY signal is skipped. With the repair as built the close has gone out,
# the strategy is flat, and it trades on.

# when the emergency exit is asked for -> (passes of the executor since the close's first refusal, what the
# account holds). After a close the TRADER refused: refused once, its stop cancelled and not yet put back;
# refused twice, the stop put back, room beside it in the account; refused twice, the stop put back, no room.
BEFORE_THE_EMERGENCY = {
    'right after the first refusal, 140 in the account': (0, 140),
    'two passes later, 140 in the account': (2, 140),
    'two passes later, 40 in the account': (2, 40),
}


@pytest.mark.parametrize('how', ['gone', 'expired', BY_THE_TRADER])
@pytest.mark.parametrize('state', list(BEFORE_THE_EMERGENCY))
def test_an_emergency_exit_after_a_close_that_was_refused_goes_out_once_unless_that_close_is_unknown(
        native_protection_owner, monkeypatch, record_property, state, how):  # noqa: F811
    """A SELL that cannot use the durable journal, after the strategy's
    close was refused.

    The control - closes the TRADER refused. SELL MKT 40 goes out through
    the reduce-only endpoint - once; a later pass sends no second exit - and
    the holding is closed when it fills:

      refused once (the stop cancelled, not yet back)   SELL MKT 40, order 3; flat
      refused twice, room beside the stop (140 held)    SELL MKT 40, order 4, BESIDE the stop that was
                                                        put back; once it is seen filled, CANCEL 3 -
                                                        the stop is not left over the account's other
                                                        100 shares (the owner's answer of 2026-12-15,
                                                        "Cancel after the fill"; it was left working)
      refused twice, no room (40 held)                  CANCEL 3, then SELL MKT 40, order 4; flat

    Where the closing proposal was gone or expired, nothing is attempted in
    any of the three states (they differ there only in what the account
    holds: the close was refused once, no second attempt is made and no
    stop is put back). The emergency sizing refuses - "unresolved broker
    execution", because the close is UNKNOWN - and the request stays
    remembered, unattempted. The wire stays BUY 40, SELL STP 40, CANCEL 2:
    no exit by this route either, and no stop.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - those six cases would be the control's trace,
    the stop's cancel after the fill included."""
    ctx = native_protection_owner
    passes, account = BEFORE_THE_EMERGENCY[state]
    wire = _a_protected_holding(ctx)
    _the_wait_after_a_second_refusal_outlasts_the_test(ctx, monkeypatch)
    if how == BY_THE_TRADER:
        _the_trader_refuses_the_strategys_next_closes(ctx, monkeypatch, times=2 if passes else 1)
    else:
        _the_next_proposals_do_not_survive(ctx, monkeypatch, 'SELL', how, times=2)
    _a_sell_signal(ctx)
    _passes(ctx, passes)
    ctx.server.inventory = float(account)
    _passes(ctx, 1 if passes else 0)
    before = _seen(ctx, wire)

    _a_sell_that_cannot_use_the_journal(ctx, monkeypatch, minute=3)
    attempted, emergency = list(wire), _emergency_exit(ctx)
    _passes(ctx, 3)
    _fill_the_working_market_sells(ctx)
    _passes(ctx, 3)

    _trace(record_property, wire, before=before, attempted=attempted, emergency=emergency, intents=_intents(ctx),
           **_holding(ctx))
    if how in NOT_FLAGGED:
        stranded = dict(STRANDED, inventory=float(account))
        assert before == stranded
        assert emergency is False and _emergency_exit(ctx) is False, 'the emergency exit was attempted'
        assert attempted == PROTECTED_AND_THE_STOP_CANCELLED
        assert _seen(ctx, wire) == stranded, 'something was sent, or a stop was put back'
        return
    waiting = PROTECTED_AND_THE_STOP_CANCELLED + ([THE_STOP_AGAIN] if passes else [])
    the_exit = placed(4 if passes else 3, 'SELL', 'MKT', 40, owner=EMERGENCY)
    assert before['wire'] == waiting and before['working_stops'] == ([[3, 40.0]] if passes else [])
    assert emergency is True, 'the emergency exit was not attempted'
    if account == 140:
        assert attempted == waiting + [the_exit], 'the stop was touched before the exit had filled'
        # Sent BESIDE the stop that was put back; that stop is cancelled once the exit is seen filled.
        after_the_fill = [cancelled(3)] if passes else []
    else:
        assert attempted == waiting + [cancelled(3), the_exit]
        after_the_fill = []
    assert wire == attempted + after_the_fill, 'a second exit went out, or the stop was touched again'
    assert _holding(ctx) == dict(holding=None, lots=None, tracked_stop=None, working_stops=[],
                                 inventory=account - 40.0)
    assert _emergency_exit(ctx) is None, 'the emergency request was not released'


@pytest.mark.parametrize('how', NOT_FLAGGED)
def test_after_a_close_whose_proposal_was_gone_or_expired_the_strategy_still_holds_and_its_next_buy_signal_is_skipped(
        native_protection_owner, monkeypatch, record_property, how):  # noqa: F811
    """What follows from the close not going out. The strategy still holds
    its 40 - no exit, no stop, the close UNKNOWN - and a BUY signal on a
    later bar is skipped ("already holding", no pyramiding): BUY 40, SELL
    STP 40, CANCEL 2 and no more.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the close would have been retried and sold (SELL
    MKT 40, order 3), the strategy would be flat, and that BUY signal would
    open again: BUY MKT 4 (order 4), and its stop when that has filled
    (SELL STP 4, order 5). Every later order of the strategy on the
    instrument is one that is not sent today."""
    ctx = native_protection_owner
    wire = _a_protected_holding(ctx)
    _the_next_proposals_do_not_survive(ctx, monkeypatch, 'SELL', how)
    _a_sell_signal(ctx)
    ctx.manager.manage_positions()
    _manage_and_fill_the_close(ctx)
    closed = _seen(ctx, wire)

    ctx.manager._process_signal(ctx.work(bar_ts=TS + pd.Timedelta(minutes=10)))
    for entry in [trade for trade in ctx.server.placed
                  if trade.order.action == 'BUY' and trade.orderStatus.status == 'Submitted']:
        ctx.fill(entry)
    _passes(ctx, 2)

    _trace(record_property, wire, closed=closed, decisions=_decided(ctx), intents=_intents(ctx), **_holding(ctx))
    assert closed == STRANDED, 'the close went out'
    assert _seen(ctx, wire) == STRANDED, 'the BUY signal opened, or something else was sent'
    assert _decided(ctx) == [('BUY', 'open', 'proposal #1; awaiting fills'),
                             ('SELL', 'close_failed', _refusal(how)),
                             ('BUY', 'skip', 'already holding — no pyramiding')]


# --------------------------------------------------------------------------
# The executor: what an ADD whose proposal is gone or has expired holds
# back (BUG-51)
# --------------------------------------------------------------------------
#
# Class (e). The flag of BUG-51 would be set for an executor OPENING too,
# and a REJECTED opening frees its key where an UNKNOWN one keeps it. For an
# opening from flat that is "a later BUY signal can open"
# (tests/test_approve_refusal_flag.py). For a pyramid ADD beside a holding
# it is more: an unresolved add is what the executor holds a holding's
# exits, its next add and its retirement behind.
#
# Today. The add whose proposal is gone or expired is filed UNKNOWN and
# keeps the key. Behind it
#   - a SELL signal, a time exit and an operator's close each leave a close
#     WAITING, pass after pass (AutoExecutor._advance_close does not size an
#     exit while an opening is unresolved); `mmr close` is answered PENDING;
#   - a second add signal is skipped ("unresolved execution intent reserves
#     exposure");
#   - a holding that has left the account stays attributed;
#   - the executor's emergency route sizes nothing ("unresolved broker
#     execution");
# and through all of it the wire stays BUY 40, SELL STP 40: the stop keeps
# working. It ends when the add is resolved, by the executor's rule for an
# opening left without an order (AutoExecutor._resolve_unsubmitted_open,
# which judges only intents of an EARLIER process). Measured with the
# executor recreated on its journals: if the proposal is EXPIRED the add is
# retired at that start of strategy_service ("never approved") and the
# waiting close goes out - CANCEL 2, SELL MKT 40; if the row is gone the
# reservation stays (a recorded proposal the store no longer has proves
# nothing: tests/invariants/test_submission_outcome.py) until an operator
# resolves the intent.
#
# With the repair as built the add is REJECTED at once, as an add the
# TRADER refused is today (the controls of this section), and
#   - the close goes out: CANCEL 2, SELL MKT 40 - the stop cancelled as the
#     first step of the holding's own exit;
#   - a later add buys, and the stop is replaced by one for the stack;
#   - a holding the broker's position report no longer shows is retired and
#     its stop cancelled - whether or not that report is right;
#   - the emergency route sells the holding beside its stop.
# The first is in the exit's favour, the second is an ADD, the third
# believes the broker's position report - and in each a protective order
# that keeps working today is cancelled. It is not separable in
# MMR.approve: a missing row has no side to read, and whether an intent is
# an opening, an add or a close is known to AutoExecutor._submit_intent
# alone. Whether a never-sent add may keep holding a holding's exits back -
# and whether a missing row may free an opening's key at all, which the
# executor's own restart rule does not accept as proof - is the owner's to
# say.

def _the_trader_refuses_the_next_buy(ctx, monkeypatch) -> list:
    """The control: the add reaches the trader, which refuses it cleanly -
    a refusal the executor files REJECTED today. Returns the list the
    refusal is recorded in."""
    real = ctx.server._place_expressive_order
    refused = []

    @functools.wraps(real)
    async def refuse_the_add(*args, **kwargs):
        action = args[1] if len(args) > 1 else kwargs.get('action')
        if str(action) == 'BUY' and not refused:
            refused.append(1)
            return SuccessFail.fail(error='the trader says no to this add')
        return await real(*args, **kwargs)

    monkeypatch.setattr(ctx.server, '_place_expressive_order', refuse_the_add)
    return refused


# how the add was refused -> (the words it is filed with, its proposal row afterwards)
THE_ADD = {
    'gone': (_refusal('gone'), []),
    'expired': (_refusal('expired'), [[2, 'BUY', 'EXPIRED', []]]),
    BY_THE_TRADER: ('the trader says no to this add', [[2, 'BUY', 'FAILED', []]]),
}
HELD_AND_THE_ADD_REFUSED = [['OPEN', 'FILLED', 1, [1]], ['OPEN', 'REJECTED', 2, None]]       # by the trader: over
HELD_AND_THE_ADD_UNKNOWN = [['OPEN', 'FILLED', 1, [1]], ['OPEN', 'UNKNOWN', 2, None]]        # gone, expired: unresolved
A_CLOSE_WAITING = ['CLOSE', 'WAITING', None, None]
# The holding behind an add that is UNKNOWN: nothing sent, its first stop working.
HELD_BEHIND_AN_UNKNOWN_ADD = dict(
    wire=PROTECTED, intents=_in_that_order(*HELD_AND_THE_ADD_UNKNOWN, ['PROTECTIVE', 'WORKING', None, [2]]),
    holding=40.0, lots=1, tracked_stop=2, working_stops=[[2, 40.0]], inventory=140.0)
WAITING_BEHIND_AN_UNKNOWN_ADD = dict(
    HELD_BEHIND_AN_UNKNOWN_ADD,
    intents=_in_that_order(*HELD_AND_THE_ADD_UNKNOWN, ['PROTECTIVE', 'WORKING', None, [2]], A_CLOSE_WAITING))
DURABLE_REQUEST = ('the close is a durable request and is retried every management pass; '
                   '`mmr strategies intents --strategy native_submit` shows what it waits for')


def _a_protected_holding_and_an_add_that_is_refused(ctx, monkeypatch, how, **opened_with) -> list:
    """A strategy that may add once holds 40 beside its stop. Its ADD (BUY 1,
    one bar later) is refused: the proposal is gone or past its TTL when it
    is approved - or, the control, the trader refuses it. Returns the wire."""
    wire = _a_protected_holding(ctx, **opened_with)
    if how == BY_THE_TRADER:
        _the_trader_refuses_the_next_buy(ctx, monkeypatch)
    else:
        _the_next_proposals_do_not_survive(ctx, monkeypatch, 'BUY', how)
    ctx.manager._process_signal(ctx.work(quantity=1, bar_ts=TS + pd.Timedelta(minutes=1), pyramid_max_adds=1))
    return wire


@pytest.mark.parametrize('how', NOT_FLAGGED)
def test_an_add_whose_proposal_is_gone_or_expired_is_filed_unknown_and_the_stop_is_untouched(
        native_protection_owner, monkeypatch, record_property, how):  # noqa: F811
    """(a) The refusal itself. Nothing reaches the trader for the add, let
    alone the broker; the stop is neither cancelled nor replaced, on the
    signal or on the passes after it; the add is filed UNKNOWN with
    approve's words - which is what everything else in this section turns
    on.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the same wire and the same stop, and the add
    filed REJECTED."""
    ctx = native_protection_owner
    wire = _a_protected_holding_and_an_add_that_is_refused(ctx, monkeypatch, how)
    on_the_signal = _seen(ctx, wire)

    _passes(ctx, 3)

    words, row = THE_ADD[how]
    _trace(record_property, wire, on_the_signal=on_the_signal, decisions=_decided(ctx), intents=_intents(ctx),
           rows=_rows(ctx), **_holding(ctx))
    held = HELD_BEHIND_AN_UNKNOWN_ADD
    assert on_the_signal == held
    assert _seen(ctx, wire) == held, 'three passes after the refused add changed something'
    assert [(str(call['action']), call['quantity']) for call in ctx.rpc_calls] == [('BUY', 40)], (
        'a request for the add reached the trader')
    assert ctx.cancel_calls == [] and len(ctx.protection_calls) == 1
    assert _decided(ctx) == [('BUY', 'open', 'proposal #1; awaiting fills'), ('BUY', 'open_failed', words)]
    assert _rows(ctx) == [[1, 'BUY', 'EXECUTED', [1]]] + row


def _a_close_behind_a_refused_add(ctx, monkeypatch, how, route) -> dict:
    opened_with, close = CLOSES[route]
    wire = _a_protected_holding_and_an_add_that_is_refused(ctx, monkeypatch, how, **opened_with)
    _passes(ctx, 2)
    before = _seen(ctx, wire)
    answered = close(ctx)
    asked = _seen(ctx, wire)
    _manage_and_fill_the_close(ctx)
    return dict(wire=wire, before=before, answered=answered, asked=asked, decisions=_decided(ctx),
                intents=_intents(ctx), rows=_rows(ctx), **_holding(ctx))


def _the_close_went_out_and_the_holding_is_flat(seen, how, route) -> None:
    words, row = THE_ADD[how]
    stop_cancelled = ['PROTECTIVE', 'CANCELLED', None, [2]]
    the_close = [cancelled(2), placed(3, 'SELL', 'MKT', 40, owner=EXECUTOR)]
    assert seen['before'] == dict(
        wire=PROTECTED, intents=_in_that_order(*HELD_AND_THE_ADD_REFUSED, ['PROTECTIVE', 'WORKING', None, [2]]),
        holding=40.0, lots=1, tracked_stop=2, working_stops=[[2, 40.0]], inventory=140.0)
    # Asked for, the close goes out at once: the stop cancelled, then the whole holding sold.
    assert seen['asked'] == dict(
        wire=PROTECTED + the_close,
        intents=_in_that_order(*HELD_AND_THE_ADD_REFUSED, stop_cancelled, ['CLOSE', 'WORKING', 3, [3]]),
        holding=40.0, lots=1, tracked_stop=None, working_stops=[], inventory=140.0)
    if route == "an operator's close":
        assert seen['answered'] == dict(status='SUBMITTED', order_ids=[3], detail='')
    # Filled: flat, sold exactly once.
    assert seen['wire'] == PROTECTED + the_close, 'more than the one close reached the broker'
    assert {key: seen[key] for key in FLAT} == FLAT
    assert seen['intents'] == _in_that_order(*HELD_AND_THE_ADD_REFUSED, stop_cancelled, ['CLOSE', 'FILLED', 3, [3]])
    assert seen['decisions'] == [('BUY', 'open', 'proposal #1; awaiting fills'), ('BUY', 'open_failed', words),
                                 ('SELL', 'close', 'proposal #3; awaiting fills')]
    assert seen['rows'] == [[1, 'BUY', 'EXECUTED', [1]]] + row + [[3, 'SELL', 'EXECUTED', [3]]]


@pytest.mark.parametrize('how', NOT_FLAGGED)
@pytest.mark.parametrize('route', list(CLOSES))
def test_a_close_behind_an_add_whose_proposal_was_gone_or_expired_waits_and_the_stop_keeps_working(
        native_protection_owner, monkeypatch, record_property, route, how):  # noqa: F811
    """(b) The close of the 40, asked for by a SELL signal, by a time exit
    and by an operator's `mmr close`, after an add whose proposal was gone or
    expired. The add is UNKNOWN, so the close is WAITING - asked for, and on
    each of the four passes after it - and no proposal is written for it.
    The wire is unchanged - BUY 40, SELL STP 40 - and the stop keeps
    working; `mmr close` is answered PENDING.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the add would be over and the close would go out:
    CANCEL 2, SELL MKT 40 (order 3), flat; the operator answered SUBMITTED
    [3] - as in the control below. A protective order that is kept today
    would be cancelled, as the first step of the exit it is holding back."""
    seen = _a_close_behind_a_refused_add(native_protection_owner, monkeypatch, how, route)

    _trace(record_property, **seen)
    words, row = THE_ADD[how]
    assert seen['before'] == HELD_BEHIND_AN_UNKNOWN_ADD
    # Asked for, the close waits: nothing is cancelled, nothing is sold.
    assert seen['asked'] == WAITING_BEHIND_AN_UNKNOWN_ADD
    if route == "an operator's close":
        assert seen['answered'] == dict(status='PENDING', order_ids=[], detail=DURABLE_REQUEST)
    # Four passes later it still waits, behind the stop that is still working.
    assert {key: seen[key] for key in WAITING_BEHIND_AN_UNKNOWN_ADD} == WAITING_BEHIND_AN_UNKNOWN_ADD
    assert seen['decisions'] == [('BUY', 'open', 'proposal #1; awaiting fills'), ('BUY', 'open_failed', words)]
    assert seen['rows'] == [[1, 'BUY', 'EXECUTED', [1]]] + row


def test_a_close_behind_an_add_the_trader_refused_goes_out_the_same_way_on_both_trees(
        native_protection_owner, monkeypatch, record_property):  # noqa: F811
    """The control for (b), UNCHANGED: an add the trader refuses cleanly is
    filed REJECTED, and the SELL signal after it goes out - CANCEL 2, SELL
    MKT 40, flat; the same trace before and after the approve repairs.
    BUG-51 is about which refusals of an add count as clean, not about what
    a cleanly refused add holds back."""
    seen = _a_close_behind_a_refused_add(native_protection_owner, monkeypatch, BY_THE_TRADER, 'a SELL signal')

    _trace(record_property, **seen)
    _the_close_went_out_and_the_holding_is_flat(seen, BY_THE_TRADER, 'a SELL signal')


@pytest.mark.parametrize('how', NOT_FLAGGED)
def test_a_later_add_after_one_whose_proposal_was_gone_or_expired_is_skipped_and_the_stop_for_40_keeps_working(
        native_protection_owner, monkeypatch, record_property, how):  # noqa: F811
    """(c) The strategy signals the add again on a later bar. It is skipped
    ("unresolved execution intent reserves exposure"), the stop for 40 is
    untouched, and the close of the SELL signal after it waits behind the
    first add: BUY 40, SELL STP 40 and no more.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the second add would be bought, BUY MKT 1 (order
    3), once; when it fills the stop for 40 would be cancelled and a stop
    for the stack of 41 placed (CANCEL 2, SELL STP 41, order 4); and the
    SELL signal after it would cancel that stop and sell the 41: flat."""
    ctx = native_protection_owner
    wire = _a_protected_holding_and_an_add_that_is_refused(ctx, monkeypatch, how)
    _passes(ctx, 2)

    ctx.manager._process_signal(ctx.work(quantity=1, bar_ts=TS + pd.Timedelta(minutes=2), pyramid_max_adds=1))
    bought = list(wire)
    for add in [trade for trade in ctx.server.placed
                if trade.order.action == 'BUY' and trade.orderStatus.status == 'Submitted']:
        ctx.fill(add)
    _passes(ctx, 4)
    stacked = _seen(ctx, wire)
    _a_sell_signal(ctx, minute=3)
    _manage_and_fill_the_close(ctx)

    words, row = THE_ADD[how]
    _trace(record_property, wire, bought=bought, stacked=stacked, decisions=_decided(ctx), intents=_intents(ctx),
           rows=_rows(ctx), **_holding(ctx))
    assert bought == PROTECTED, 'the second add was bought'
    assert stacked == HELD_BEHIND_AN_UNKNOWN_ADD, 'the stop for 40 was touched'
    assert _seen(ctx, wire) == WAITING_BEHIND_AN_UNKNOWN_ADD, 'the close went out, or the stop was touched'
    assert _decided(ctx) == [('BUY', 'open', 'proposal #1; awaiting fills'), ('BUY', 'open_failed', words),
                             ('BUY', 'skip', 'unresolved execution intent reserves exposure')]
    assert _rows(ctx) == [[1, 'BUY', 'EXECUTED', [1]]] + row


def _the_holding_leaves_the_account_behind_a_refused_add(ctx, monkeypatch, how) -> dict:
    """Long after the refused add the account no longer has the instrument
    (the shares were sold outside the executor): the broker reports a
    position of 0 while the stop for 40 is still working."""
    wire = _a_protected_holding_and_an_add_that_is_refused(ctx, monkeypatch, how)
    _passes(ctx, 2)
    _age_opening_fills(ctx.manager)             # the position report has long caught up with the entry's fill
    ctx.server.inventory = 0.0
    _passes(ctx, 3)
    return dict(wire=wire, decisions=_decided(ctx), intents=_intents(ctx), rows=_rows(ctx), **_holding(ctx))


def _the_holding_is_retired_and_its_stop_cancelled(seen) -> None:
    assert seen['wire'] == PROTECTED + [cancelled(2)], 'the executor sold something, or left the stop working'
    assert {key: seen[key] for key in FLAT} == dict(FLAT, inventory=0.0)
    assert seen['intents'] == _in_that_order(*HELD_AND_THE_ADD_REFUSED, ['PROTECTIVE', 'CANCELLED', None, [2]])


@pytest.mark.parametrize('how', NOT_FLAGGED)
def test_a_holding_that_has_left_the_account_stays_attributed_behind_an_add_whose_proposal_was_gone_or_expired(
        native_protection_owner, monkeypatch, record_property, how):  # noqa: F811
    """The third thing an unresolved add holds back, and no close is
    involved: the executor's own retirement of a holding the broker no
    longer shows. Nothing happens. The add is UNKNOWN - an entry that might
    still fill - so the holding stays attributed and its stop stays
    working, a SELL stop for 40 over an account that holds none of them:
    BUY 40, SELL STP 40.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the holding would be retired and its stop
    cancelled (CANCEL 2), nothing sold - as in the control below."""
    seen = _the_holding_leaves_the_account_behind_a_refused_add(native_protection_owner, monkeypatch, how)

    _trace(record_property, **seen)
    assert {key: seen[key] for key in HELD_BEHIND_AN_UNKNOWN_ADD} == dict(HELD_BEHIND_AN_UNKNOWN_ADD, inventory=0.0), (
        'the holding was retired, or its stop cancelled')
    assert seen['decisions'] == [('BUY', 'open', 'proposal #1; awaiting fills'),
                                 ('BUY', 'open_failed', THE_ADD[how][0])]


def test_a_holding_that_has_left_the_account_is_retired_the_same_way_behind_an_add_the_trader_refused(
        native_protection_owner, monkeypatch, record_property):  # noqa: F811
    """The control, UNCHANGED: the holding is retired and its stop
    cancelled (CANCEL 2); the same trace before and after the approve
    repairs."""
    seen = _the_holding_leaves_the_account_behind_a_refused_add(native_protection_owner, monkeypatch, BY_THE_TRADER)

    _trace(record_property, **seen)
    _the_holding_is_retired_and_its_stop_cancelled(seen)


NOT_ACKNOWLEDGED = 'UNKNOWN: intent auto-*: UNKNOWN: broker submission did not return a receipt: Not connected'


@pytest.mark.parametrize('how', ['gone', 'expired', BY_THE_TRADER])
def test_a_close_behind_a_refused_add_and_a_link_that_drops_on_its_sell_the_record(
        native_protection_owner, monkeypatch, record_property, how):  # noqa: F811
    """What the close of (b) can cost where it goes out, as it stands.

    The control, behind an add the TRADER refused: the link drops while the
    close's SELL is being sent. The stop is already cancelled, the trader
    cannot say whether the order went out, and the close is UNKNOWN - on
    that pass and on every later one. 40 shares with neither an exit nor a
    stop, until somebody reconciles the intent. That is the state of ANY
    executor close whose send ends UNKNOWN.

    Behind an add whose proposal was gone or expired it does not get that
    far: the close is WAITING behind the UNKNOWN add, no SELL is sent for
    the link to drop on - no exit either - and the stop is still working.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the first two cases would be the control's
    trace: the stop cancelled, the close UNKNOWN, neither stop nor exit."""
    ctx = native_protection_owner
    wire = _a_protected_holding_and_an_add_that_is_refused(ctx, monkeypatch, how)
    _passes(ctx, 2)
    place = ctx.server.client.subscribe_place_order.side_effect
    dropped = []

    async def the_link_drops_on_the_first_market_sell(contract, order):
        if order.action == 'SELL' and order.orderType == 'MKT' and not dropped:
            dropped.append(float(order.totalQuantity))
            raise ConnectionError('Not connected')
        return await place(contract, order)

    monkeypatch.setattr(ctx.server.client.subscribe_place_order, 'side_effect',
                        the_link_drops_on_the_first_market_sell)

    _a_sell_signal(ctx)
    on_the_signal = _seen(ctx, wire)
    _passes(ctx, 4)
    _the_wait_has_run_out(ctx)
    _passes(ctx, 4)

    _trace(record_property, wire, on_the_signal=on_the_signal, dropped=dropped, decisions=_decided(ctx),
           intents=_intents(ctx), rows=_rows(ctx), **_holding(ctx))
    if how in NOT_FLAGGED:
        assert dropped == [], 'a SELL was sent for the close'
        assert on_the_signal == WAITING_BEHIND_AN_UNKNOWN_ADD
        assert _seen(ctx, wire) == WAITING_BEHIND_AN_UNKNOWN_ADD, 'eight more passes changed something'
        assert _decided(ctx)[-1] == ('BUY', 'open_failed', THE_ADD[how][0])
        return
    stranded = dict(
        wire=PROTECTED_AND_THE_STOP_CANCELLED,
        intents=_in_that_order(*HELD_AND_THE_ADD_REFUSED, ['PROTECTIVE', 'CANCELLED', None, [2]],
                               ['CLOSE', 'UNKNOWN', 3, None]),
        holding=40.0, lots=1, tracked_stop=None, working_stops=[], inventory=140.0)
    assert dropped == [40.0]
    assert on_the_signal == stranded
    assert _seen(ctx, wire) == stranded, 'eight more passes changed something'
    assert _decided(ctx)[-1] == ('SELL', 'close_failed', NOT_ACKNOWLEDGED)


# -- ... and what the other three can cost -----------------------------------
#
# The record above is the cost of (b) by a SELL signal. The fourth review of
# the repair measured three more: of the later add, of the retirement, and
# of (b) by the executor's fourth exit route. Each is existing behaviour
# behind an add the TRADER refused - the control, the third case of each
# test below. Behind an add whose proposal was gone or expired none of them
# is reached today, and the stop for 40 keeps working; with the repair as
# built each would be reached in that state too.

def _the_link_drops_on_the_stacks_stop(ctx, monkeypatch) -> list:
    """The first stop for more than the 40 is not acknowledged: the link
    drops while it is being sent. Returns the list its size is recorded in."""
    place = ctx.server.client.subscribe_place_order.side_effect
    dropped = []

    async def the_link_drops(contract, order):
        if order.orderType == 'STP' and float(order.totalQuantity) > 40 and not dropped:
            dropped.append(float(order.totalQuantity))
            raise ConnectionError('Not connected')
        return await place(contract, order)

    monkeypatch.setattr(ctx.server.client.subscribe_place_order, 'side_effect', the_link_drops)
    return dropped


def _filed_with(ctx, kind, status) -> list:
    """What the executor's ``kind`` intents in ``status`` are filed with."""
    return [re.sub(r'intent auto-[0-9a-f]+', 'intent auto-*', str(intent['payload'].get('error')))
            for intent in ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind=kind)
            if intent['status'] == status]


@pytest.mark.parametrize('how', ['gone', 'expired', BY_THE_TRADER])
def test_a_later_add_and_a_link_that_drops_on_the_stacks_stop_the_record(
        native_protection_owner, monkeypatch, record_property, how):  # noqa: F811
    """What the later add of (c) can cost where it is bought, as it stands
    - an ADD, and not in any exit's favour.

    The control, behind an add the TRADER refused. The add is signalled
    again and fills (BUY MKT 1, order 3); the stop for 40 is cancelled to
    be replaced by one for the stack (CANCEL 2); and that send is not
    acknowledged - the link drops. The new stop is filed UNKNOWN with no
    order id, and nothing is sent on the ten passes after it: 41 shares
    with no stop. And with no exit: a SELL signal then leaves a close
    WAITING on every pass, and an operator's close through the executor is
    answered PENDING - AutoExecutor._advance_close does not release
    protection behind a stop whose acknowledgment was lost. It ends when
    somebody reconciles that intent. That is what an unacknowledged stop
    of a stack does.

    Behind an add whose proposal was gone or expired the add is never
    bought: the second signal is skipped ("unresolved execution intent
    reserves exposure"), no stop is sent for the link to drop on, the wire
    stays BUY 40, SELL STP 40, and the stop for 40 keeps working - with the
    close of the SELL signal WAITING behind the unresolved add, and the
    operator answered PENDING.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the first two cases would be the control's
    trace: 41 shares with neither a stop nor an exit."""
    ctx = native_protection_owner
    wire = _a_protected_holding_and_an_add_that_is_refused(ctx, monkeypatch, how)
    _passes(ctx, 2)
    dropped = _the_link_drops_on_the_stacks_stop(ctx, monkeypatch)

    ctx.manager._process_signal(ctx.work(quantity=1, bar_ts=TS + pd.Timedelta(minutes=2), pyramid_max_adds=1))
    for add in [trade for trade in ctx.server.placed
                if trade.order.action == 'BUY' and trade.orderStatus.status == 'Submitted']:
        ctx.fill(add)
    _passes(ctx, 10)
    unprotected = _seen(ctx, wire)
    filed_with = _filed_with(ctx, 'PROTECTIVE', 'UNKNOWN')
    _a_sell_signal(ctx, minute=4)
    _passes(ctx, 4)
    answered = _an_operators_close(ctx)
    _passes(ctx, 4)

    _trace(record_property, wire, dropped=dropped, unprotected=unprotected, filed_with=filed_with,
           answered=answered, decisions=_decided(ctx), intents=_intents(ctx), **_holding(ctx))
    if how in NOT_FLAGGED:
        assert dropped == [] and filed_with == [], 'a stop for the stack was sent'
        assert unprotected == HELD_BEHIND_AN_UNKNOWN_ADD, 'the second add was bought, or the stop for 40 touched'
        assert answered == dict(status='PENDING', order_ids=[], detail=DURABLE_REQUEST)
        assert _seen(ctx, wire) == WAITING_BEHIND_AN_UNKNOWN_ADD
        assert _decided(ctx)[-1] == ('BUY', 'skip', 'unresolved execution intent reserves exposure')
        return
    stacked = [['OPEN', 'FILLED', 3, [3]], ['PROTECTIVE', 'CANCELLED', None, [2]], ['PROTECTIVE', 'UNKNOWN', None, None]]
    bought_and_unprotected = dict(
        wire=PROTECTED + [placed(3, 'BUY', 'MKT', 1, owner=EXECUTOR), cancelled(2)],
        intents=_in_that_order(*HELD_AND_THE_ADD_REFUSED, *stacked),
        holding=41.0, lots=2, tracked_stop=None, working_stops=[], inventory=141.0)
    assert dropped == [41.0]
    assert unprotected == bought_and_unprotected
    assert filed_with == [NOT_ACKNOWLEDGED]
    # The exits that are asked for afterwards: nothing is sent for either.
    assert answered == dict(
        status='PENDING', order_ids=[],
        detail=('the close is a durable request and is retried every management pass; '
                '`mmr strategies intents --strategy native_submit` shows what it waits for'))
    assert _seen(ctx, wire) == dict(
        bought_and_unprotected,
        intents=_in_that_order(*HELD_AND_THE_ADD_REFUSED, *stacked, ['CLOSE', 'WAITING', None, None])), (
        'something was sent, or the stack got a stop, after the unacknowledged one')


@pytest.mark.parametrize('how', ['gone', 'expired', BY_THE_TRADER])
def test_a_position_report_that_wrongly_reads_zero_behind_a_refused_add_the_record(
        native_protection_owner, monkeypatch, record_property, how):  # noqa: F811
    """What the retirement can cost where it happens, as it stands: it
    believes the broker's position report. Long after the refused add that
    report reads 0 for three passes although the shares are there (and 140
    again afterwards).

    The control, behind an add the TRADER refused - a holding with no
    unresolved opening: the stop is cancelled (CANCEL 2) and the holding
    closed in the executor's books; the 40 shares stay in the account,
    attributed to nobody and with no stop, and the strategy's later SELL
    signal finds it flat - a no-op.

    Behind an add whose proposal was gone or expired the holding and its
    stop are kept through the wrong report: the add is UNKNOWN, an entry
    that might still fill, and absence is not believed behind one. (The
    SELL signal then leaves a close WAITING behind that add.)

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the first two cases would be the control's
    trace: the holding retired, 40 shares with no owner and no stop."""
    ctx = native_protection_owner
    wire = _a_protected_holding_and_an_add_that_is_refused(ctx, monkeypatch, how)
    _passes(ctx, 2)
    _age_opening_fills(ctx.manager)             # the position report has long caught up with the entry's fill

    ctx.server.inventory = 0.0                  # what the report says; the 140 shares are there
    _passes(ctx, 3)
    reads_zero = _seen(ctx, wire)
    ctx.server.inventory = 140.0                # and the report is right again
    _passes(ctx, 4)
    _a_sell_signal(ctx, minute=5)
    _passes(ctx, 3)

    _trace(record_property, wire, reads_zero=reads_zero, decisions=_decided(ctx), intents=_intents(ctx),
           **_holding(ctx))
    if how in NOT_FLAGGED:
        assert reads_zero == dict(HELD_BEHIND_AN_UNKNOWN_ADD, inventory=0.0), 'the wrong report was believed'
        assert _seen(ctx, wire) == WAITING_BEHIND_AN_UNKNOWN_ADD, (
            'the holding was retired, its stop cancelled, or something was sold')
        assert _decided(ctx)[-1] == ('BUY', 'open_failed', THE_ADD[how][0])
        return
    retired = dict(wire=PROTECTED + [cancelled(2)],
                   intents=_in_that_order(*HELD_AND_THE_ADD_REFUSED, ['PROTECTIVE', 'CANCELLED', None, [2]]),
                   holding=None, lots=None, tracked_stop=None, working_stops=[])
    assert reads_zero == dict(retired, inventory=0.0)
    assert _seen(ctx, wire) == dict(retired, inventory=140.0), (
        'the holding came back, a stop was placed, or something was sold')
    last = _decided(ctx)[-1]
    assert last[:2] == ('SELL', 'skip') and 'flat' in last[2]


def _a_sell_that_cannot_use_the_journal(ctx, monkeypatch, minute=2) -> None:
    """The executor's fourth exit route: a SELL that arrives while the
    durable journal cannot be used is remembered as an emergency exit and
    sent through the trader's reduce-only endpoint - driven here as
    tests/test_auto_executor.py drives it."""
    monkeypatch.setattr(ctx.rpc, 'emergency_close_position',
                        lambda **kwargs: asyncio.run(ctx.api.emergency_close_position(**kwargs)), raising=False)
    ctx.manager._remember_emergency_exit(ctx.owner, ctx.contract.conId, TS + pd.Timedelta(minutes=minute),
                                         'SELL signal (local state unavailable)')
    ctx.manager._snapshot_cache = None
    ctx.manager._retry_emergency_exits()


def _emergency_exit(ctx):
    """None when no emergency exit is remembered for the holding, else
    whether it has been attempted."""
    with ctx.manager._view_lock:
        remembered = ctx.manager._emergency_exits.get((ctx.owner, ctx.contract.conId))
    return None if remembered is None else bool(remembered['attempted'])


EMERGENCY = 'native_submit|mmr:emergency-*'


def _fill_the_working_market_sells(ctx) -> None:
    for sell in [trade for trade in ctx.server.placed if trade.order.action == 'SELL'
                 and trade.order.orderType == 'MKT' and trade.orderStatus.status == 'Submitted']:
        ctx.fill(sell)


@pytest.mark.parametrize('how', ['gone', 'expired', BY_THE_TRADER])
def test_an_emergency_exit_behind_a_refused_add_the_record(
        native_protection_owner, monkeypatch, record_property, how):  # noqa: F811
    """(b) by the fourth route: a SELL the executor could not put through
    its durable journal, sent through the trader's reduce-only endpoint.

    The control, behind an add the TRADER refused: it goes out - SELL MKT
    40, order 3 - WITHOUT cancelling the stop: the account holds 140, so
    there is room beside it. When it has filled the holding is closed, and
    SELL STP 40 (order 2) is cancelled - CANCEL 2, after the fill and not
    before - so that it is not left working over the account's other 100
    shares (the owner's answer of 2026-12-15, "Cancel after the fill";
    until then it was still working three passes later). That is what the
    emergency route does.

    Behind an add whose proposal was gone or expired it is not attempted:
    the emergency sizing refuses ("unresolved broker execution" - the add
    is UNKNOWN), the request stays remembered, nothing is sent, and the
    holding keeps its 40 and its stop.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the first two cases would be the control's
    trace: sold beside the stop, which is cancelled after the fill."""
    ctx = native_protection_owner
    wire = _a_protected_holding_and_an_add_that_is_refused(ctx, monkeypatch, how)
    _passes(ctx, 2)

    _a_sell_that_cannot_use_the_journal(ctx, monkeypatch)
    attempted = dict(_seen(ctx, wire), emergency=_emergency_exit(ctx))
    _passes(ctx, 3)
    _fill_the_working_market_sells(ctx)
    _passes(ctx, 3)

    _trace(record_property, wire, attempted=attempted, emergency=_emergency_exit(ctx), decisions=_decided(ctx),
           intents=_intents(ctx), **_holding(ctx))
    if how in NOT_FLAGGED:
        assert attempted == dict(HELD_BEHIND_AN_UNKNOWN_ADD, emergency=False), 'the emergency exit was attempted'
        assert _seen(ctx, wire) == HELD_BEHIND_AN_UNKNOWN_ADD, 'something was sold, or the stop was touched'
        assert _emergency_exit(ctx) is False, 'the emergency request is not waiting any more'
        return
    held = _in_that_order(*HELD_AND_THE_ADD_REFUSED, ['PROTECTIVE', 'WORKING', None, [2]])
    sold_beside_the_stop = PROTECTED + [placed(3, 'SELL', 'MKT', 40, owner=EMERGENCY)]
    assert attempted == dict(wire=sold_beside_the_stop, intents=held, holding=40.0, lots=1, tracked_stop=2,
                             working_stops=[[2, 40.0]], inventory=140.0, emergency=True)
    assert wire == sold_beside_the_stop + [cancelled(2)], (
        'the stop was not cancelled after the fill, or more than the one exit went out')
    assert _holding(ctx) == dict(holding=None, lots=None, tracked_stop=None, working_stops=[],
                                 inventory=100.0), 'the holding is not closed, or its stop is still working'
    assert _intents(ctx) == _in_that_order(*HELD_AND_THE_ADD_REFUSED, ['PROTECTIVE', 'CANCELLED', None, [2]],
                                           ['CLOSE', 'FILLED', None, [3]])
    assert _emergency_exit(ctx) is None, 'the emergency request was not released'


# --------------------------------------------------------------------------
# The executor: what an OPENING whose proposal is gone or has expired counts
# against (BUG-51)
# --------------------------------------------------------------------------
#
# Classes (c) and (g). An unresolved opening is counted as an opening by
# two more rails, and neither is about the instrument it was for:
#
#   the strategy's turnover caps   AutoExecutor._manifest_gate charges
#       max_opening_orders_per_day / _per_hour with every opening attempt of
#       the STRATEGY - whatever the instrument - that is not REJECTED
#       (tests/test_state_manifest_contract_gaps.py: an UNKNOWN submission
#       reserves turnover; a refusal before approval never spends it);
#   the cooldown                    IntentStore.submitted_recently skips a
#       REJECTED opening and counts an UNKNOWN one.
#
# So today an opening whose proposal was gone or expired spends the
# strategy's turnover budget and arms the cooldown, although nothing was
# sent. With the repair as built it does neither - as an opening the TRADER
# refused does neither today (the controls) - and an opening goes out that
# is refused today: on ANOTHER instrument, under a declared risk envelope,
# or on the same one seconds later. And once the freed add has been bought,
# it is the add that spends the hour's budget, and the opening on the other
# instrument - which is sent today - is refused. The cap admits one opening
# an hour either way; which one, differs. It is the OPEN half of BUG-51
# again, and part of what the owner decides with it.

OTHER_STOCK = 300                  # conId of a second instrument the strategy trades


def _a_second_instrument(ctx, monkeypatch) -> None:
    """The fake broker, the catalogue and the quotes know a second stock,
    of which the account holds none."""
    first, second = ctx.contract, Stock('BRAVO', 'SMART', 'USD', conId=OTHER_STOCK)

    def quote(contract):
        which = first if contract.conId == first.conId else second
        return live_now(SimpleNamespace(contract=which, last=10, close=10, ask=10, bid=10))

    monkeypatch.setattr(ctx.server, 'get_positions', lambda: [
        Position(ctx.server.ib_account, first, ctx.server.inventory, 10),
        Position(ctx.server.ib_account, second, 0.0, 10)])
    monkeypatch.setattr(ctx.server.client.ib, 'tickers', lambda: [quote(first), quote(second)])
    monkeypatch.setattr(ctx.server.client, 'get_snapshot',
                        AsyncMock(side_effect=lambda contract, *args, **kwargs: quote(contract)))
    monkeypatch.setattr(ctx.sdk, 'resolve', lambda symbol, **kwargs: [
        contract for contract in (first, second) if symbol in (contract.conId, contract.symbol)], raising=False)
    monkeypatch.setattr(ctx.rpc, 'get_snapshot', lambda contract, generic: quote(contract))
    monkeypatch.setattr(ctx.rpc, 'resolve_contract', lambda contract: [
        known for known in (first, second) if contract.symbol == known.symbol or contract.conId == known.conId])


def _openings(ctx) -> list:
    """Every opening attempt of the strategy, on either instrument:
    [conId, status, proposal, order ids], oldest first."""
    attempts = sorted(ctx.manager.intents.all(strategy=ctx.owner, kind='OPEN'),
                      key=lambda intent: intent['payload'].get('intent_created_at', 0.0))
    return [[intent['conid'], intent['status'], intent['payload'].get('proposal_id'),
             intent['payload'].get('order_ids')] for intent in attempts]


# the strategy's declared cap -> (the manifest field, the executor's words when it is reached)
TURNOVER_CAPS = {
    'one opening a day': (dict(manifest_max_opens_per_day=1),
                          'manifest: max_opening_orders_per_day 1 reached (1 opens in last 24h)'),
    'one opening an hour': (dict(manifest_max_opens_per_hour=1),
                            'manifest: max_opening_orders_per_hour 1 reached (1 opens in last hour)'),
}


def _an_opening_on_another_instrument_after_a_refused_opening(ctx, monkeypatch, how, cap) -> dict:
    """Flat. The strategy's opening on the first instrument is refused (its
    proposal gone or expired - or, the control, by the trader); one bar
    later it signals BUY on the second instrument."""
    wire = record_the_wire(ctx.server)
    _a_second_instrument(ctx, monkeypatch)
    declared, _reached = TURNOVER_CAPS[cap]
    if how == BY_THE_TRADER:
        _the_trader_refuses_the_next_buy(ctx, monkeypatch)
    else:
        _the_next_proposals_do_not_survive(ctx, monkeypatch, 'BUY', how)
    ctx.manager._process_signal(ctx.work(**declared))
    refused = dict(wire=list(wire), openings=_openings(ctx))
    ctx.manager._process_signal(ctx.work(conid=OTHER_STOCK, bar_ts=TS + pd.Timedelta(minutes=1), **declared))
    _passes(ctx, 3)
    return dict(wire=wire, refused=refused, openings=_openings(ctx), decisions=_decided(ctx), rows=_rows(ctx))


def _a_refused_opening(how, proposal_id=1) -> tuple:
    """(the words an opening from flat is refused in, its proposal row afterwards)."""
    if how == BY_THE_TRADER:
        return 'the trader says no to this add', [[proposal_id, 'BUY', 'FAILED', []]]
    return _refusal(how, proposal_id), ([[proposal_id, 'BUY', 'EXPIRED', []]] if how == 'expired' else [])


def _the_other_instruments_opening_went_out(seen, how) -> None:
    words, row = _a_refused_opening(how)
    assert seen['refused'] == dict(wire=[], openings=[[STOCK, 'REJECTED', 1, None]])
    assert seen['wire'] == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR, con_id=OTHER_STOCK)], (
        'the opening on the other instrument did not go out exactly once')
    assert seen['openings'] == [[STOCK, 'REJECTED', 1, None], [OTHER_STOCK, 'WORKING', 2, [1]]]
    assert seen['decisions'] == [('BUY', 'open_failed', words), ('BUY', 'open', 'proposal #2; awaiting fills')]
    assert seen['rows'] == row + [[2, 'BUY', 'EXECUTED', [1]]]


@pytest.mark.parametrize('how', NOT_FLAGGED)
@pytest.mark.parametrize('cap', list(TURNOVER_CAPS))
def test_an_opening_on_another_instrument_is_refused_under_a_turnover_cap_after_one_whose_proposal_was_gone_or_expired(
        native_submit_owner, monkeypatch, record_property, cap, how):  # noqa: F811
    """The strategy declares a turnover cap of ONE opening - a day, or an
    hour. Its opening on the first instrument is refused: the proposal is
    gone, or expired. One bar later it signals BUY on a second instrument.
    That opening is REFUSED - "manifest: max_opening_orders_per_day 1
    reached (1 opens in last 24h)", or the hourly words - and nothing
    reaches the broker: the first attempt is UNKNOWN, and an unresolved
    attempt is charged to the cap.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the first attempt would be REJECTED and spend
    nothing, and BUY MKT 4 would go out on the second instrument (order 1)
    - as in the control below: an opening that the strategy's declared
    envelope refuses today."""
    seen = _an_opening_on_another_instrument_after_a_refused_opening(
        native_submit_owner, monkeypatch, how, cap)

    _trace(record_property, **seen)
    words, row = _a_refused_opening(how)
    _declared, reached = TURNOVER_CAPS[cap]
    assert seen['refused'] == dict(wire=[], openings=[[STOCK, 'UNKNOWN', 1, None]])
    assert seen['wire'] == [], 'the opening on the other instrument went out'
    assert seen['openings'] == [[STOCK, 'UNKNOWN', 1, None]]
    assert seen['decisions'] == [('BUY', 'open_failed', words), ('BUY', 'refused', reached)]
    assert seen['rows'] == row


@pytest.mark.parametrize('cap', list(TURNOVER_CAPS))
def test_an_opening_on_another_instrument_goes_out_the_same_way_after_an_opening_the_trader_refused(
        native_submit_owner, monkeypatch, record_property, cap):  # noqa: F811
    """The control, UNCHANGED: an opening the trader refuses cleanly is
    REJECTED and spends none of the budget, and BUY MKT 4 goes out on the
    second instrument - the same trace before and after the approve
    repairs. BUG-51 is about which refusals of an opening count as clean."""
    seen = _an_opening_on_another_instrument_after_a_refused_opening(
        native_submit_owner, monkeypatch, BY_THE_TRADER, cap)

    _trace(record_property, **seen)
    _the_other_instruments_opening_went_out(seen, BY_THE_TRADER)


def _two_hours_pass(ctx) -> None:
    """Every opening attempt so far, and every decision row, is two hours
    old: outside an hourly window, inside a daily one."""
    for intent in ctx.manager.intents.all(strategy=ctx.owner, kind='OPEN'):
        ctx.manager.intents.update(intent, **{
            stamp: intent['payload'][stamp] - 7200.0 for stamp in ('submitted_at', 'receipt_observed_at')
            if isinstance(intent['payload'].get(stamp), (int, float))})
    ctx.manager.state.db.execute('UPDATE auto_exec_bar_log SET created = created - INTERVAL 2 HOUR', [],
                                 fetch='none')


@pytest.mark.parametrize('how', ['gone', 'expired', BY_THE_TRADER])
def test_under_one_opening_an_hour_either_the_later_add_or_the_opening_on_another_instrument_goes_out(
        native_protection_owner, monkeypatch, record_property, how):  # noqa: F811
    """The other direction. Cap: one opening an hour. The strategy holds 40
    beside its stop; an add was refused more than an hour ago. Now it
    signals the add again and, a bar later, BUY on a second instrument.

    Where the first add's proposal was gone or expired, the second add is
    skipped ("unresolved execution intent reserves exposure" - the first is
    UNKNOWN) and the opening on the second instrument is SENT: BUY MKT 4
    there, as order 3 - the hour's one opening.

    The third case is the control - an add the TRADER refused. The add is
    bought - BUY MKT 1, order 3 - and IT is the hour's one opening: the BUY
    on the second instrument is refused, "manifest:
    max_opening_orders_per_hour 1 reached (1 opens in last hour)".

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the first two cases would be the control's
    trace: an opening that is sent today would be refused, and one that is
    not sent today would go out; one opening in the hour either way."""
    ctx = native_protection_owner
    _a_second_instrument(ctx, monkeypatch)
    wire = _a_protected_holding_and_an_add_that_is_refused(ctx, monkeypatch, how)
    _passes(ctx, 2)
    _two_hours_pass(ctx)
    declared, reached = TURNOVER_CAPS['one opening an hour']

    ctx.manager._process_signal(ctx.work(quantity=1, bar_ts=TS + pd.Timedelta(minutes=130), pyramid_max_adds=1,
                                         **declared))
    ctx.manager._process_signal(ctx.work(conid=OTHER_STOCK, bar_ts=TS + pd.Timedelta(minutes=131), **declared))

    _trace(record_property, wire, openings=_openings(ctx), decisions=_decided(ctx), **_holding(ctx))
    words, _row = THE_ADD[how]
    if how in NOT_FLAGGED:
        assert wire == PROTECTED + [placed(3, 'BUY', 'MKT', 4, owner=EXECUTOR, con_id=OTHER_STOCK)], (
            'the opening on the other instrument was not the one opening of the hour')
        assert _openings(ctx) == [[STOCK, 'FILLED', 1, [1]], [STOCK, 'UNKNOWN', 2, None],
                                  [OTHER_STOCK, 'WORKING', 3, [3]]]
        assert _decided(ctx) == [('BUY', 'open', 'proposal #1; awaiting fills'), ('BUY', 'open_failed', words),
                                 ('BUY', 'skip', 'unresolved execution intent reserves exposure'),
                                 ('BUY', 'open', 'proposal #3; awaiting fills')]
        assert (_holding(ctx)['holding'], _holding(ctx)['working_stops']) == (40.0, [[2, 40.0]])
        return
    assert wire == PROTECTED + [placed(3, 'BUY', 'MKT', 1, owner=EXECUTOR)], (
        'the add was not the one opening of the hour')
    assert _openings(ctx) == [[STOCK, 'FILLED', 1, [1]], [STOCK, 'REJECTED', 2, None], [STOCK, 'WORKING', 3, [3]]]
    assert _decided(ctx) == [('BUY', 'open', 'proposal #1; awaiting fills'), ('BUY', 'open_failed', words),
                             ('BUY', 'open', 'proposal #3; awaiting fills'), ('BUY', 'refused', reached)]
    assert (_holding(ctx)['holding'], _holding(ctx)['working_stops']) == (40.0, [[2, 40.0]])


@pytest.mark.parametrize('how', ['gone', 'expired', BY_THE_TRADER])
def test_a_buy_signal_on_the_next_bar_after_a_refused_opening_is_held_by_the_cooldown_only_if_that_opening_is_unknown(
        native_submit_owner, monkeypatch, record_property, how):  # noqa: F811
    """The production cooldown, 300 s. Flat; the opening is refused; the
    strategy signals BUY again on the next bar, seconds later.

    Where the proposal was gone or expired, that signal is answered
    "cooldown active" (the first attempt is UNKNOWN, and an unresolved
    opening holds the cooldown) and nothing is sent.

    The third case is the control - an opening the TRADER refused: BUY MKT
    4 goes out (order 1). An opening that was refused cleanly never armed
    the cooldown.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the first two cases would be the control's
    trace: the BUY opens on the next bar, inside the cooldown."""
    ctx = native_submit_owner
    ctx.manager.cooldown_seconds = PRODUCTION_COOLDOWN
    wire = record_the_wire(ctx.server)
    if how == BY_THE_TRADER:
        _the_trader_refuses_the_next_buy(ctx, monkeypatch)
    else:
        _the_next_proposals_do_not_survive(ctx, monkeypatch, 'BUY', how)

    ctx.manager._process_signal(ctx.work())
    refused = dict(wire=list(wire), openings=_openings(ctx))
    ctx.manager._process_signal(ctx.work(bar_ts=TS + pd.Timedelta(minutes=1)))
    _passes(ctx, 2)

    _trace(record_property, wire, refused=refused, openings=_openings(ctx), decisions=_decided(ctx))
    words, _row = _a_refused_opening(how)
    if how in NOT_FLAGGED:
        assert refused == dict(wire=[], openings=[[STOCK, 'UNKNOWN', 1, None]])
        assert wire == [], 'the BUY signal opened inside the cooldown'
        assert _openings(ctx) == [[STOCK, 'UNKNOWN', 1, None]]
        assert _decided(ctx) == [('BUY', 'open_failed', words), ('BUY', 'skip', 'cooldown active')]
        return
    assert refused == dict(wire=[], openings=[[STOCK, 'REJECTED', 1, None]])
    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR)]
    assert _decided(ctx) == [('BUY', 'open_failed', words), ('BUY', 'open', 'proposal #2; awaiting fills')]


# --------------------------------------------------------------------------
# The executor: an order that IS at the broker while approve answers "not
# found" (BUG-51, where the store's word is false)
# --------------------------------------------------------------------------
#
# The proof the repair as built rests its flag on is "this store holds no
# claim for the id". A store can say that falsely - a row deleted, a store
# rewound to before the proposal (BUG-83) - while an order for the proposal
# is at the broker. These are the scenarios in which it does: between the
# executor's propose and its approve ANOTHER approver (an operator's
# `approve --all`) claims the proposal and places it - under the executor's
# intent id, which the proposal carries - and then the row is gone. The
# executor's own approve answers "not found".
#
# Today that answer is not flagged and the intent is filed UNKNOWN - and an
# UNKNOWN intent is asked about at the trader on every pass until its order
# is found, and then adopted. One SELL, one BUY, in every scenario of this
# section: the order at the trader when the executor first asks (the first
# two tests); that one read failing (the third); and the order reaching
# the trader only after the refusal was filed (the last three).
#
# With the repair as built the answer is flagged. The order still outranks
# the flag where the executor's ONE read of the trader, made before it
# files the refusal, shows it: the first two tests leave the same trace
# there. Where that read fails, or truthfully shows nothing because the
# other approver's request is merely slower than the executor, the intent
# is filed REJECTED, a REJECTED intent is never asked about again, and a
# second order follows: the close is retried - SELL 4 twice, the second out
# of shares the strategy does not own (the account ends at 96) - or the
# next BUY signal buys a second lot (108). It is the harm
# tests/invariants/test_submission_outcome.py names ("freed wrongly, an
# order that DID reach the broker is joined by a second one"). On that
# branch the third and fourth test here are xfail(strict) for it; in this
# tree they pass, and they are what any repair of BUG-51 has to keep true.

def _another_approver_places_it_and_the_row_is_gone(ctx, monkeypatch, action, *, filled) -> list:
    """Returns the list the other approver's reply is recorded in."""
    real_propose = ctx.sdk.propose
    others = []

    def propose_and_another_approver_is_faster(**kwargs):
        result = real_propose(**kwargs)
        if kwargs.get('action') == action and not others:
            other = ctx.sdk.approve(result[0])
            others.append(_reply(other))
            if filled:
                for trade in [t for t in ctx.server.placed if t.order.orderId in (other.obj or [])]:
                    ctx.fill(trade)
            assert ctx.proposals.delete(result[0], force=True)
        return result

    monkeypatch.setattr(ctx.sdk, 'propose', propose_and_another_approver_is_faster, raising=False)
    return others


def _the_trader_cannot_be_asked_about_an_intent_once(ctx, monkeypatch) -> list:
    """The next intent-scoped execution snapshot fails (the link, a timeout);
    every other read answers. Returns the list the failure is recorded in."""
    snapshot = ctx.rpc.execution_snapshot
    failed = []

    def unreadable_once(**kwargs):
        if kwargs.get('intent_id') and not failed:
            failed.append(kwargs['intent_id'])
            raise ConnectionError('the execution snapshot cannot be read at this moment')
        return snapshot(**kwargs)

    monkeypatch.setattr(ctx.rpc, 'execution_snapshot', unreadable_once)
    return failed


def _a_close_whose_row_is_gone_while_its_order_is_at_the_broker(ctx, monkeypatch, filled, *, unreadable_once) -> dict:
    wire = record_the_wire(ctx.server)
    _open_and_fill(ctx)
    others = _another_approver_places_it_and_the_row_is_gone(ctx, monkeypatch, 'SELL', filled=filled)
    real_propose = ctx.sdk.propose
    failed = []

    def propose_and_then_the_trader_cannot_be_asked(**kwargs):
        result = real_propose(**kwargs)
        if unreadable_once and kwargs.get('action') == 'SELL' and not failed:
            failed.append(_the_trader_cannot_be_asked_about_an_intent_once(ctx, monkeypatch))
        return result

    monkeypatch.setattr(ctx.sdk, 'propose', propose_and_then_the_trader_cannot_be_asked, raising=False)

    _a_sell_signal(ctx, minute=1)
    on_the_signal = dict(wire=list(wire), **_state(ctx))
    _passes(ctx, 5)
    _the_wait_has_run_out(ctx)
    _manage_and_fill_the_close(ctx)
    _a_sell_signal(ctx, minute=3)               # the strategy says SELL again later
    _passes(ctx, 3)
    return dict(wire=wire, others=others, on_the_signal=on_the_signal, failed=[len(reads) for reads in failed],
                decisions=_decided(ctx), **_state(ctx))


ONE_BUY_AND_ONE_SELL = [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)]


@pytest.mark.parametrize('filled', [False, True], ids=['working', 'filled'])
def test_a_close_whose_row_is_gone_while_its_order_is_at_the_broker_is_adopted_and_sold_once(
        native_submit_owner, monkeypatch, record_property, filled):  # noqa: F811
    """UNCHANGED. The other approver's SELL 4 is at the broker - working, or
    already filled - when the executor's approve finds no row. The executor
    adopts that order under the close's intent: no second SELL on the passes
    after it, the holding flat once it has filled, the account back at 100,
    and a later SELL signal a no-op.

    The refusal is unflagged and the order is found by the executor's read
    of the trader. (With the repair as built - branch held/u05-with-bug51 -
    the same trace: the refusal flagged, and the order at the broker
    outranking the flag.)"""
    seen = _a_close_whose_row_is_gone_while_its_order_is_at_the_broker(
        native_submit_owner, monkeypatch, filled, unreadable_once=False)

    _trace(record_property, **seen)
    assert seen['others'] == [dict(success=True, flagged=False, error=None, obj=[2], replaced=[])]
    assert seen['on_the_signal']['wire'] == ONE_BUY_AND_ONE_SELL
    assert seen['on_the_signal']['intents'][-1][:2] == ['CLOSE', 'FILLED' if filled else 'WORKING']
    assert seen['wire'] == ONE_BUY_AND_ONE_SELL, 'the holding was sold twice'
    assert seen['intents'] == [['OPEN', 'FILLED', 1, [1]], ['CLOSE', 'FILLED', 2, [2]]]
    assert seen['rows'] == [[1, 'BUY', 'EXECUTED', [1]]]
    assert (seen['inventory'], seen['holding']) == (100.0, None)
    last = seen['decisions'][-1]
    assert last[:2] == ('SELL', 'skip') and 'flat' in last[2]


def _an_opening_whose_row_is_gone_while_its_order_is_at_the_broker(
        ctx, monkeypatch, filled, *, unreadable_once) -> dict:
    wire = record_the_wire(ctx.server)
    others = _another_approver_places_it_and_the_row_is_gone(ctx, monkeypatch, 'BUY', filled=filled)
    real_propose = ctx.sdk.propose
    failed = []

    def propose_and_then_the_trader_cannot_be_asked(**kwargs):
        result = real_propose(**kwargs)
        if unreadable_once and not failed:
            failed.append(_the_trader_cannot_be_asked_about_an_intent_once(ctx, monkeypatch))
        return result

    monkeypatch.setattr(ctx.sdk, 'propose', propose_and_then_the_trader_cannot_be_asked, raising=False)

    ctx.manager._process_signal(ctx.work())
    on_the_signal = dict(wire=list(wire), **_state(ctx))
    _passes(ctx, 4)
    ctx.manager._process_signal(ctx.work(bar_ts=TS + pd.Timedelta(minutes=2)))       # a second BUY signal
    _passes(ctx, 3)
    for trade in ctx.server.placed:
        if trade.order.action == 'BUY' and trade.orderStatus.status == 'Submitted':
            ctx.fill(trade)
    _passes(ctx, 3)
    ctx.manager._process_signal(ctx.work(bar_ts=TS + pd.Timedelta(minutes=4)))       # and a third
    _passes(ctx, 3)
    return dict(wire=wire, others=others, on_the_signal=on_the_signal, failed=[len(reads) for reads in failed],
                decisions=_decided(ctx), **_state(ctx))


@pytest.mark.parametrize('filled', [False, True], ids=['working', 'filled'])
def test_an_opening_whose_row_is_gone_while_its_order_is_at_the_broker_is_adopted_and_bought_once(
        native_submit_owner, monkeypatch, record_property, filled):  # noqa: F811
    """UNCHANGED. The same for an opening: the other approver's BUY 4 is
    adopted under the opening's intent, and the two BUY signals after it buy
    nothing more - one lot of 4, the account at 104.

    (With the repair as built - branch held/u05-with-bug51 - the same
    trace.)"""
    seen = _an_opening_whose_row_is_gone_while_its_order_is_at_the_broker(
        native_submit_owner, monkeypatch, filled, unreadable_once=False)

    _trace(record_property, **seen)
    assert seen['others'] == [dict(success=True, flagged=False, error=None, obj=[1], replaced=[])]
    assert seen['on_the_signal']['wire'] == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR)]
    assert seen['on_the_signal']['intents'] == [['OPEN', 'FILLED' if filled else 'WORKING', 1, [1]]]
    assert seen['wire'] == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR)], 'a second lot was bought'
    assert seen['intents'] == [['OPEN', 'FILLED', 1, [1]]] and seen['rows'] == []
    assert (seen['inventory'], seen['holding']) == (104.0, 4.0)


@pytest.mark.parametrize('filled', [False, True], ids=['working', 'filled'])
@pytest.mark.parametrize('kind', ['a close', 'an opening'])
def test_an_order_at_the_broker_is_adopted_even_when_the_trader_cannot_be_asked_at_that_moment(
        native_submit_owner, monkeypatch, record_property, kind, filled):  # noqa: F811
    """The two scenarios above with one more fault: the executor's read of
    the trader, made right after the refusal, fails once. The intent stays
    UNKNOWN, the next pass asks again, finds the order and adopts it: one
    SELL of the holding, or one lot bought.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - nothing would outrank the flag once that ONE read
    has failed: the intent filed REJECTED and never asked about again, the
    close retried - SELL 4 twice, the second out of shares the strategy
    does not own (the account ends at 96) - or a second lot bought by the
    next BUY signal (108). Three faults at once, the first two of them
    BUG-83's. There this test is xfail(strict), 'decision needed'; the
    remedy it pins - a refusal that rests on the proposal store alone is
    filed REJECTED only once the trader has answered for the intent - is
    the executor's, not approve's."""
    scenario = (_a_close_whose_row_is_gone_while_its_order_is_at_the_broker if kind == 'a close'
                else _an_opening_whose_row_is_gone_while_its_order_is_at_the_broker)
    seen = scenario(native_submit_owner, monkeypatch, filled, unreadable_once=True)

    _trace(record_property, **seen)
    assert seen['failed'] == [1], 'the read after the refusal is the one that was made to fail'
    if kind == 'a close':
        assert seen['on_the_signal']['intents'] == [['OPEN', 'FILLED', 1, [1]], ['CLOSE', 'UNKNOWN', 2, None]]
        assert seen['wire'] == ONE_BUY_AND_ONE_SELL, 'the holding was sold twice'
        assert seen['intents'] == [['OPEN', 'FILLED', 1, [1]], ['CLOSE', 'FILLED', 2, [2]]]
        assert (seen['inventory'], seen['holding']) == (100.0, None)
    else:
        assert seen['on_the_signal']['intents'] == [['OPEN', 'UNKNOWN', 1, None]]
        assert seen['wire'] == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR)], 'a second lot was bought'
        assert seen['intents'] == [['OPEN', 'FILLED', 1, [1]]]
        assert (seen['inventory'], seen['holding']) == (104.0, 4.0)


# -- ... and when the order is still on its way ------------------------------
#
# The order does not have to BE at the trader when the executor first asks,
# and no read has to fail for it not to be: the other approver's request can
# simply be slower than the executor. Then the trader answers, truthfully,
# that it has no order for the intent, and the order arrives afterwards.
# Today the intent is UNKNOWN, so the next pass asks again and adopts it.
# With the repair as built the refusal is filed REJECTED on that first,
# truthful answer, and the order that then arrives is joined by a second
# one - the item above with one fault less; a remedy that waits for the
# trader's answer does not cover it, because for a row that is GONE there
# is no proof to wait for ("a recorded proposal the store no longer has
# proves nothing": tests/invariants/test_submission_outcome.py, of the
# executor's own restart rule). A row that READS EXPIRED was never claimed
# and cannot be in this state.


def _another_approver_claims_it_and_its_request_is_slow(ctx, monkeypatch, action) -> tuple:
    """Between the executor's propose and its approve another approver claims
    the proposal. Its request to the trader does not arrive: its own RPC
    times out with the request still on its way. Then the row is gone.
    Returns (the requests on their way, what the other approver was told,
    the call that delivers a request to the trader)."""
    real_propose = ctx.sdk.propose
    deliver = ctx.rpc.place_expressive_order
    on_their_way, others = [], []

    def the_request_is_slow(**kwargs):
        on_their_way.append(dict(kwargs))
        raise TimeoutError('RPC timed out; the request is still on its way')

    def propose_and_another_approver_claims_it(**kwargs):
        result = real_propose(**kwargs)
        if kwargs.get('action') == action and not others:
            monkeypatch.setattr(ctx.rpc, 'place_expressive_order', the_request_is_slow)
            other = ctx.sdk.approve(result[0])
            monkeypatch.setattr(ctx.rpc, 'place_expressive_order', deliver)
            others.append(dict(success=other.is_success(), flagged=other.not_submitted,
                               row=ctx.proposals.get(result[0]).status))
            assert ctx.proposals.delete(result[0], force=True)
        return result

    monkeypatch.setattr(ctx.sdk, 'propose', propose_and_another_approver_claims_it, raising=False)
    return on_their_way, others, deliver


@pytest.mark.parametrize('filled', [False, True], ids=['working', 'filled'])
def test_a_close_whose_order_reaches_the_trader_after_the_refusal_was_filed_is_adopted_and_sold_once(
        native_submit_owner, monkeypatch, record_property, filled):  # noqa: F811
    """The executor has filed "not found" - nothing was at the trader when
    it asked - and THEN the other approver's SELL 4 arrives and is placed
    (working, or filled at once). The close was filed UNKNOWN: the next
    pass finds the order under the close's intent and adopts it - one SELL
    of the holding, the account back at 100.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the close would have been filed REJECTED on the
    trader's truthful "no order yet" and be retried under a new proposal:
    SELL 4 twice, the second out of shares the strategy does not own (the
    account ends at 96), with no read failing. There this test is
    xfail(strict), 'decision needed'."""
    ctx = native_submit_owner
    wire = record_the_wire(ctx.server)
    _open_and_fill(ctx)
    on_their_way, others, deliver = _another_approver_claims_it_and_its_request_is_slow(ctx, monkeypatch, 'SELL')

    _a_sell_signal(ctx, minute=1)
    filed = dict(wire=list(wire), **_state(ctx))
    arrived = [[trade.order.orderId for trade in deliver(**request).obj] for request in on_their_way]
    if filled:
        _fill_the_working_market_sells(ctx)
    _passes(ctx, 5)
    _the_wait_has_run_out(ctx)
    _manage_and_fill_the_close(ctx)
    _fill_the_working_market_sells(ctx)         # whatever else is working at the broker fills too
    _passes(ctx, 2)

    _trace(record_property, wire, others=others, filed=filed, arrived=arrived, decisions=_decided(ctx),
           **_state(ctx))
    assert others == [dict(success=False, flagged=False, row='APPROVED')]
    assert filed['wire'] == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR)], 'something was at the broker already'
    assert filed['intents'] == [['OPEN', 'FILLED', 1, [1]], ['CLOSE', 'UNKNOWN', 2, None]]
    assert arrived == [[2]], "the other approver's request did not place the one SELL"
    assert wire == ONE_BUY_AND_ONE_SELL, 'the holding was sold twice'
    assert _state(ctx)['intents'] == [['OPEN', 'FILLED', 1, [1]], ['CLOSE', 'FILLED', 2, [2]]]
    assert (ctx.server.inventory, _state(ctx)['holding']) == (100.0, None)


def test_an_opening_whose_request_reaches_the_trader_after_the_refusal_was_filed_is_refused_there(
        native_submit_owner, monkeypatch, record_property):  # noqa: F811
    """UNCHANGED, with the approval requirement on - the deployed setting.
    The same sequence for an executor opening: when the other approver's
    request arrives the row is gone, and the trader - which then authorises
    an opening only by a row that reads APPROVED - refuses it. Nothing
    reaches the broker, with or without the repair of BUG-51. (What follows
    for the strategy's next BUY signal is the key of the sections above:
    kept today, freed by the repair as built.)"""
    ctx = native_submit_owner
    assert ctx.server.require_proposal_approval is True
    wire = record_the_wire(ctx.server)
    on_their_way, others, deliver = _another_approver_claims_it_and_its_request_is_slow(ctx, monkeypatch, 'BUY')

    ctx.manager._process_signal(ctx.work())
    arrived = [_reply(deliver(**request)) for request in on_their_way]
    _passes(ctx, 3)

    _trace(record_property, wire, others=others, arrived=arrived, rows=_rows(ctx))
    assert others == [dict(success=False, flagged=False, row='APPROVED')]
    assert [(reply['success'], reply['error']) for reply in arrived] == [(False, NOT_AUTHORISED)]
    assert wire == [], 'an opening reached the broker'


def test_an_opening_whose_request_reaches_the_trader_after_the_refusal_was_filed_is_adopted_where_no_approval_is_needed(
        native_submit_owner, monkeypatch, record_property):  # noqa: F811
    """The same sequence with the approval requirement OFF - the shipped
    default (config_defaults/trader.yaml). The trader then needs no APPROVED
    row for an opening: the other approver's late request IS placed, BUY
    MKT 4 (order 1), under the executor's intent id. The opening was filed
    UNKNOWN: the next pass finds the order and adopts it, and the
    strategy's next BUY signal is skipped ("already holding") - one lot,
    the account at 104.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the opening would have been filed REJECTED on the
    trader's truthful "no order yet", never asked about again, and the next
    BUY signal would buy again: BUY MKT 4 twice, the account at 108, the
    executor knowing of 4. (Measured there by the fifth review; that
    branch has no test for it.)"""
    ctx = native_submit_owner
    ctx.server.require_proposal_approval = False
    wire = record_the_wire(ctx.server)
    on_their_way, others, deliver = _another_approver_claims_it_and_its_request_is_slow(ctx, monkeypatch, 'BUY')

    ctx.manager._process_signal(ctx.work())
    filed = dict(wire=list(wire), **_state(ctx))
    arrived = [[trade.order.orderId for trade in deliver(**request).obj] for request in on_their_way]
    for buy in [trade for trade in ctx.server.placed
                if trade.order.action == 'BUY' and trade.orderStatus.status == 'Submitted']:
        ctx.fill(buy)
    _passes(ctx, 4)
    ctx.manager._process_signal(ctx.work(bar_ts=TS + pd.Timedelta(minutes=2)))       # the strategy says BUY again
    for buy in [trade for trade in ctx.server.placed
                if trade.order.action == 'BUY' and trade.orderStatus.status == 'Submitted']:
        ctx.fill(buy)
    _passes(ctx, 3)

    _trace(record_property, wire, others=others, filed=filed, arrived=arrived, decisions=_decided(ctx),
           **_state(ctx))
    assert others == [dict(success=False, flagged=False, row='APPROVED')]
    assert filed == dict(wire=[], intents=[['OPEN', 'UNKNOWN', 1, None]], rows=[], inventory=100.0, holding=None)
    assert arrived == [[1]], "the other approver's request did not place the one BUY"
    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR)], 'a second lot was bought'
    assert _state(ctx) == dict(intents=[['OPEN', 'FILLED', 1, [1]]], rows=[], inventory=104.0, holding=4.0)
    assert _decided(ctx) == [('BUY', 'open_failed', 'Proposal #1 not found'),
                             ('BUY', 'skip', 'already holding — no pyramiding')]


# --------------------------------------------------------------------------
# The executor: what a BUY signal does after a close
# --------------------------------------------------------------------------
#
# Two rails stand between a close and the next opening of the same strategy
# and instrument: the cooldown (300 s in production, opens only) and the
# per-bar record (one execution per bar). Both are written by the executor
# when a submission SUCCEEDS. Every scenario above runs on a fixture that
# builds the executor with cooldown_seconds=0, and none sends a BUY signal
# after its close - so none of them could see either rail.
#
# The tree before the repairs: BUY 4, SELL 4 and no more, whether or not the
# close's claim was retired while its order was in flight. That wire is what
# the four tests below expect.
#
# The first repair of BUG-36 A (0c17449) answered a lost final transition with
# an UNKNOWN failure where approve had answered success. The executor then
# adopts the order by its receipt and leaves _submit_intent through a return
# that writes neither rail - and the BUY below went out: BUY 4, SELL 4, BUY 4,
# an opening the tree before the repair refuses. That reply was taken back
# (approve answers what it always answered; the loss is logged), and the two
# claim-retired cases, which were xfail(strict) for one commit, pass again.
# Whoever changes that reply - or what the executor does when it adopts an
# order by its receipt - meets these four tests first. The return that writes
# neither rail is pinned at the end of this section, as it stands.

PRODUCTION_COOLDOWN = 300.0         # AutoExecutor's constructor default

_CLAIM = [pytest.param(False, id='claim-recorded'),
          pytest.param(True, id='claim-retired-in-flight')]


def test_the_cooldown_used_below_is_the_one_the_running_executor_has():
    """StrategyRuntime builds its AutoExecutor without naming a cooldown, so
    the constructor default IS production's; the fixture passes 0."""
    import inspect
    from trader.strategy.auto_executor import AutoExecutor
    from trader.strategy.strategy_runtime import StrategyRuntime
    assert inspect.signature(AutoExecutor.__init__).parameters['cooldown_seconds'].default == PRODUCTION_COOLDOWN
    built = inspect.getsource(StrategyRuntime)
    assert 'AutoExecutor(' in built and 'cooldown_seconds' not in built


def _the_opening_was_long_ago(ctx, seconds=1000.0) -> None:
    """Move the opening into the past - the cooldown clock it armed and the
    time its intent was submitted - so that the only thing that can hold the
    next opening inside the cooldown is the CLOSE."""
    ctx.manager._last_exec = {key: at - seconds for key, at in ctx.manager._last_exec.items()}
    for intent in ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='OPEN'):
        ctx.manager.intents.update(intent, submitted_at=intent['payload']['submitted_at'] - seconds)


def _decisions(ctx) -> list:
    return [tuple(row) for row in ctx.manager.state.db.execute(
        'SELECT action, decision, reason FROM auto_exec_bar_log WHERE strategy=? ORDER BY created',
        [ctx.owner], fetch='all')]


def _close_on(ctx, monkeypatch, bar, *, retired) -> None:
    """A SELL signal on ``bar`` closes the holding; with ``retired`` the
    claim of its proposal is retired while the order is in flight."""
    place = _retire_the_claim_while_the_order_is_in_flight(ctx, monkeypatch) if retired else None
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=bar))
    if place is not None:
        monkeypatch.setattr(ctx.rpc, 'place_expressive_order', place)
    _manage_and_fill_the_close(ctx)
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None, 'the holding was not closed'
    assert ctx.proposals.get(2).status == ('FAILED' if retired else 'EXECUTED')


@pytest.mark.parametrize('retired', _CLAIM)
def test_a_buy_signal_seconds_after_the_executors_close_is_held_by_the_cooldown(
        native_submit_owner, monkeypatch, record_property, retired):  # noqa: F811
    """The production cooldown. A holding opened long ago is closed; a BUY
    signal follows on the next bar, seconds later. It is refused - "cooldown
    active" - and nothing more reaches the broker."""
    ctx = native_submit_owner
    wire = record_the_wire(ctx.server)
    _open_and_fill(ctx)
    ctx.manager.cooldown_seconds = PRODUCTION_COOLDOWN
    _the_opening_was_long_ago(ctx)
    _close_on(ctx, monkeypatch, TS + pd.Timedelta(minutes=1), retired=retired)

    ctx.manager._process_signal(ctx.work(bar_ts=TS + pd.Timedelta(minutes=2)))
    for _pass in range(2):
        ctx.manager.manage_positions()

    _trace(record_property, wire, decisions=_decisions(ctx), **_state(ctx))
    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)], (
        'an opening went out inside the cooldown of the close')
    assert _decisions(ctx)[-1] == ('BUY', 'skip', 'cooldown active')
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None and ctx.server.inventory == 100


@pytest.mark.parametrize('retired', _CLAIM)
def test_a_buy_signal_on_the_bar_of_the_executors_close_is_held_by_the_bar_record(
        native_submit_owner, monkeypatch, record_property, retired):  # noqa: F811
    """One execution per bar, with the cooldown out of the way (the fixture's
    0). The close is recorded against its bar; a BUY signal on that same bar
    is refused - "already executed for bar" - and nothing more reaches the
    broker."""
    ctx = native_submit_owner
    assert ctx.manager.cooldown_seconds == 0
    wire = record_the_wire(ctx.server)
    _open_and_fill(ctx)
    bar = (TS + pd.Timedelta(minutes=1)).tz_localize('UTC')     # as the executor is handed it: an aware instant
    _close_on(ctx, monkeypatch, bar, retired=retired)

    ctx.manager._process_signal(ctx.work(bar_ts=bar))
    for _pass in range(2):
        ctx.manager.manage_positions()

    _trace(record_property, wire, decisions=_decisions(ctx), **_state(ctx))
    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)], (
        'an opening went out on the bar of the close')
    assert _decisions(ctx)[-1] == ('BUY', 'skip', f'already executed for bar {bar}')
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None and ctx.server.inventory == 100


# -- ... and after a close the executor ADOPTS by its receipt ----------------
#
# When the reply to a close is lost, or its result cannot be recorded, approve
# answers UNKNOWN, the executor finds the order at the broker and adopts it
# under the close's intent. The close itself is whole (first test). Until
# BUG-325 was repaired that take-over wrote NEITHER rail, and the BUY signal
# after it was not held: BUY 4, SELL 4, BUY 4, inside the production cooldown
# and on the bar of the close alike. The take-over now writes the cooldown
# clock (AutoExecutor._note_taken_over), and the cooldown cases of the second
# test hold: in the running executor the cooldown is 300 s.
#
# The bar record is NOT written, and its two cases stay expected failures for
# the owner. The per-bar rule skips every later signal of the bar, a SELL
# included: the row that would hold the BUY below would also hold a second
# SELL signal on that bar after the broker ended the taken-over close
# Cancelled with the holding still open - an exit the tree sends at the
# signal (tests/test_c39_exits_reach_the_broker.py, measured against it).
#
# It is pinned here because it is what the decision about BUG-36 A turns on.
# approve can only answer UNKNOWN for a lost final transition - which is what
# the execution contract says of a result that could not be recorded - once a
# close answered that way is held: by the cooldown it now is; by the bar
# record it is not.

_THE_BAR_RECORD_OF_AN_ADOPTED_CLOSE_IS_A_DECISION = pytest.mark.xfail(strict=True, reason=(
    'decision needed: new (C39 review; decide with decision 115 / BUG-36 A) - a close the executor takes over '
    "from the broker's record (its reply was lost, or its result could not be recorded) starts the cooldown "
    "clock and writes no 'close' row in the per-bar log. With the cooldown at 0, or once it is over, a BUY "
    'signal on the bar of that close opens again: BUY 4, SELL 4, BUY 4. The row would hold that BUY only by '
    'also holding an exit: executed_for_bar() skips every later signal of the bar, so after the broker ended '
    'the taken-over close Cancelled (unfilled or partly filled) a second SELL signal on that bar, which today '
    'places the replacement SELL at the signal, would wait for the next management pass - and for the end of '
    "the close's retry backoff (up to 60 s) when one is running "
    '(tests/test_c39_exits_reach_the_broker.py::test_a_second_sell_on_the_bar_of_a_taken_over_close_the_'
    'broker_cancelled_sells_at_the_signal). An acknowledged close has that hold today, bounded to one pass '
    'because its receipt clears the backoff. The owner chooses: the same hold for a taken-over close (with '
    'the backoff cleared at the take-over), or the bar left unheld as it is here'))


def _the_reply_is_lost(ctx, monkeypatch) -> None:
    place = ctx.rpc.place_expressive_order
    lost = []

    def placed_and_the_reply_is_lost(**kwargs):
        result = place(**kwargs)
        if not lost:
            lost.append(True)
            raise TimeoutError('RPC timed out after the trader placed')
        return result

    monkeypatch.setattr(ctx.rpc, 'place_expressive_order', placed_and_the_reply_is_lost)


def _the_result_cannot_be_recorded(ctx, monkeypatch) -> None:
    real = ctx.proposals.try_transition
    raised = []

    def the_write_raises(id, from_status, to_status, **kwargs):
        if (from_status, to_status) == ('APPROVED', 'EXECUTED') and not raised:
            raised.append(True)
            raise RuntimeError('duckdb: could not write the proposal row')
        return real(id, from_status, to_status, **kwargs)

    monkeypatch.setattr(ctx.proposals, 'try_transition', the_write_raises)


_ADOPTED = {'the reply is lost': _the_reply_is_lost,
            'the result cannot be recorded': _the_result_cannot_be_recorded}


def _a_close_adopted_by_its_receipt(ctx, monkeypatch, how, bar, *, production_cooldown) -> list:
    wire = record_the_wire(ctx.server)
    _open_and_fill(ctx)
    if production_cooldown:
        ctx.manager.cooldown_seconds = PRODUCTION_COOLDOWN
        _the_opening_was_long_ago(ctx)
    _ADOPTED[how](ctx, monkeypatch)
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=bar))
    _manage_and_fill_the_close(ctx)
    return wire


@pytest.mark.parametrize('how', list(_ADOPTED))
def test_a_close_adopted_by_its_receipt_is_sold_once_and_ends_flat(
        native_submit_owner, monkeypatch, record_property, how):  # noqa: F811
    """UNCHANGED, and whole: one SELL of the holding, filed under the close's
    intent although approve answered UNKNOWN; the holding flat; the proposal's
    claim kept (APPROVED) for reconciliation, as the contract says."""
    ctx = native_submit_owner
    wire = _a_close_adopted_by_its_receipt(ctx, monkeypatch, how, TS + pd.Timedelta(minutes=1),
                                           production_cooldown=False)

    _trace(record_property, wire, decisions=_decisions(ctx), **_state(ctx))
    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)]
    assert _state(ctx) == dict(
        intents=[['OPEN', 'FILLED', 1, [1]], ['CLOSE', 'FILLED', 2, [2]]],
        rows=[[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'APPROVED', []]], inventory=100.0, holding=None)


@pytest.mark.parametrize('rail', [
    'the cooldown', pytest.param('the bar record', marks=_THE_BAR_RECORD_OF_AN_ADOPTED_CLOSE_IS_A_DECISION)])
@pytest.mark.parametrize('how', list(_ADOPTED))
def test_a_buy_signal_after_a_close_adopted_by_its_receipt_is_held(
        native_submit_owner, monkeypatch, record_property, how, rail):  # noqa: F811
    """What the two tests above state for a close that was answered with
    success, asked of a close the executor adopted by its receipt: a BUY
    signal seconds later (production cooldown), or on the bar of the close
    (cooldown 0), sends nothing more."""
    ctx = native_submit_owner
    bar = TS + pd.Timedelta(minutes=1)
    wire = _a_close_adopted_by_its_receipt(ctx, monkeypatch, how, bar, production_cooldown=rail == 'the cooldown')

    ctx.manager._process_signal(ctx.work(bar_ts=bar if rail == 'the bar record' else TS + pd.Timedelta(minutes=2)))
    for _pass in range(2):
        ctx.manager.manage_positions()

    _trace(record_property, wire, decisions=_decisions(ctx), **_state(ctx))
    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)], (
        'an opening went out after the close')
