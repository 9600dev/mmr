"""The specification of the order-placement path, tested on the specification alone.

No production code runs in this file. ``execution_spec.py`` is the judge of the
execution model check; these tests are what keeps the judge honest:

  1. INDEPENDENCE. The judge is written in a closed language: its imports are
     pinned, every name it reads is one it defines or one of a pinned list of
     builtins, every attribute it reads is a field or a method of its own or
     one of a pinned list of methods, and it reads no dunder. In that language
     a module can be neither loaded nor looked up. A bare interpreter that
     imports the file has loaded nothing of ``trader`` or ``ib_async``; nor has
     an interpreter that could import them, after every trace of the two
     tables was judged in it.
  2. TEETH. Every clause of every rule in ``RULES`` has a hand-made trace that
     produces exactly that clause and a neighbouring trace that produces
     nothing (``TEETH``); a guard of a rule has a trace that stops just short
     of its clause (``SHORT_OF``). Every one of those traces is judged again
     through five lenses (the sides mirrored, the other entry point, another
     owner, the other instrument), and what the judge SAYS of them, to the
     letter, is pinned as one digest (``SAID``).
  3. THE PLACES A VERDICT IS SAID IN are read off the syntax tree and counted,
     and the count is pinned, so a new place cannot hide behind teeth another
     already has. The walk says what it checks and claims no more
     (``_verdict_sites``); the three functions every verdict passes through
     are pinned word for word; no function of the file is wrapped, built on
     or set from outside; and each way round it that was thought of is tried
     on the tree and refused for the reason it should be (``BYPASSES``).
  4. THE REST OF EACH RULE is in the sections further down, with the verdicts
     named in the ORDER the judge gives them: a defect is named by its first.
  5. THE PROOF OBLIGATION behind the envelope: a fill never breaks it.
  6. The documented tables, restated: when new exposure is refused, what may
     leave a reduction unplaced, how an answer is read, what the judge says
     nothing about.

WHAT "KEPT HONEST" WAS MEASURED WITH, AND WHAT THAT DOES NOT SHOW. Two tools
that are not in the repository change the judge at ONE point and run this file
against the result. Between them: a comparison flipped or reversed; ``and`` for
``or``; an operand of a condition or of a sum dropped; a ``not`` dropped; + for
-; a constant; an ``if`` forced either way; ``elif`` made ``if``; min for max,
any for all; a statement deleted; a loop cut to its first element or to the
rest; an element dropped from a literal; a keyword argument dropped; a name,
an attribute or a string swapped for a sibling; a call unwrapped; the
arguments of ``more()`` dropped or swapped. When this paragraph was last
changed that made 2,795 changes of the judge, and this file noticed all but
three, which change nothing: IBKR's "no value" plus one (the same float);
``>= 'SELL'`` for ``== 'SELL'`` where a quote is unreadable (a side is BUY or
SELL); and the reducing part for the cover in I12 (a request that was granted
an opening is larger than the cover, so its reducing part IS the cover).

A single-point change is not every change. A guard ADDED to a rule, which is
what a tolerance for a known defect looks like, is noticed only if a trace of
this file runs into it. The lenses are there for a guard on a side, an entry
point, an owner or an instrument; for any other, the traces are all there is.

Run alone: ``python tests/invariants/test_execution_spec.py`` prints the digest
(``-v``: every line it is made of). It is the same under any PYTHONHASHSEED.
"""
from __future__ import annotations

import ast
import builtins
import contextlib
import copy
import hashlib
import importlib.util
import itertools
import os
import pathlib
import random
import re
import subprocess
import sys
from collections import Counter, defaultdict
from dataclasses import FrozenInstanceError, fields, replace
from decimal import Decimal

import pytest


def _the_specification():
    """``execution_spec.py``, loaded from the file beside this one. Nothing is added to
    ``sys.path``; whoever imports ``execution_spec`` after this gets the same module."""
    path = pathlib.Path(__file__).resolve().with_name('execution_spec.py')
    loaded = sys.modules.get('execution_spec')
    if loaded is not None and pathlib.Path(getattr(loaded, '__file__', None) or '.').resolve() == path:
        return loaded
    spec = importlib.util.spec_from_file_location('execution_spec', path)
    module = importlib.util.module_from_spec(spec)
    sys.modules['execution_spec'] = module          # (a dataclass looks its module up by name)
    spec.loader.exec_module(module)
    return module


S = _the_specification()
SOURCE = pathlib.Path(S.__file__).read_text()
ACCOUNT = 'DU_SPEC'
X, Y = 1001, 1002                                   # two instruments; the world prices them at 10 and 20
WORLD = S.Env(prices=((X, 10.0), (Y, 20.0)))
NOTHING = S.Evidence()
GATED = S.Evidence(approvals=(S.Approval(1e9),))    # the real gate approved, generously, and margin after it
REFUSED = S.Report(ok=False, not_submitted=True, status='REJECTED')     # "no", for good; nothing was sent
DEFERRED = S.Report(ok=False, not_submitted=True, status='RETRYABLE')   # "not now"; nothing was sent
UNKNOWN = S.Report(ok=False, status='UNKNOWN')                          # something may be outstanding
GAVE_UP = S.Report(ok=False, status='REJECTED')                         # "no", for good, after something was sent
NOT_NOW = S.Report(ok=False, status='RETRYABLE')                        # "not now", after something was sent


# ---------------------------------------------------------------------------
# Hand-made traces: what a caller asked, what the socket carried, the broker's book
# ---------------------------------------------------------------------------

def world(**wrong) -> S.Env:
    return replace(WORLD, **wrong)


def wire(order_id=7, quantity='100', order_type='MKT', side='SELL', **more) -> S.Wire:
    base = dict(order_id=order_id, account=ACCOUNT, conid=X, sec_type='STK', exchange='SMART',
                primary_exchange='NASDAQ', side=side, quantity=quantity, order_type=order_type, tif='DAY')
    return S.Wire(**{**base, **more})


def resting(order_id, side, qty, order_type='LMT', **more) -> S.BrokerOrder:
    """An order the broker already holds when the trace starts."""
    return S.BrokerOrder(order_id, more.pop('conid', X), side, float(qty), order_type=order_type, **more)


def book(position, *orders, told=None, reported=None, up=True, other=0.0) -> S.View:
    position = float(position)
    return S.View({X: position, Y: other}, {X: position if told is None else told, Y: other},
                  {X: position if reported is None else reported, Y: other}, tuple(orders), up)


def buy(qty, order_type='MKT', **more) -> S.Action:
    return S.Action(more.pop('kind', 'simple'), X, 'BUY', float(qty), order_type, **more)


def sell(qty, order_type='MKT', **more) -> S.Action:
    return S.Action(more.pop('kind', 'simple'), X, 'SELL', float(qty), order_type, **more)


def ok(*order_ids, **more) -> S.Report:
    return S.Report(ok=True, order_ids=order_ids, status='SUBMITTED', **more)


OWN_STOP = resting(5, 'SELL', 100, 'STP', aux_price=8.0, owner='global')        # the operator's own stop
THEIR_STOP = resting(5, 'SELL', 100, 'STP', aux_price=8.0, owner='orb_x')       # a strategy's stop
OWN_LIMIT = resting(5, 'SELL', 100, 'LMT', lmt_price=11.0, owner='global')      # a resting exit


def judge(action, env=WORLD, before=None, frames=(), report=None, evidence=NOTHING, *, spec=None,
          ended=(), requested=(), fills=(), staged=(), after=None):
    """One caller action, judged. By default every frame becomes a working order, nothing else
    in the book changes, and the caller is told of exactly the orders the broker received.
    ``ended``: orders the broker has ended by the time the call returns (cancelled or rejected).
    ``requested``: orders that a cancel from the client REACHED while the broker held them live.
    With ``ended`` the broker has confirmed it; without, the confirmation is still to come. An
    order of the call that is ``ended`` and not ``requested`` was ended by the broker itself.
    ``fills``: (order id, shares) traded WHILE the call runs, by an order already in the book or
    by an order of the call itself.
    ``staged``: orders of the call that the broker was never told to transmit."""
    spec = spec or S.Spec(ACCOUNT)
    before = book(0) if before is None else before
    for order in before.orders:                         # history the trace starts after
        told = spec.fills.get(order.order_id, 0.0)
        if order.filled > told:
            spec.on_fill(order, 0.0, S.sign(order.side) * (order.filled - told))
    spec.begin(action, env, before)
    placed = tuple(
        S.BrokerOrder(w.order_id, w.conid, w.side, S.shares(w), order_type=w.order_type, parent_id=w.parent_id,
                      transmitted=w.order_id not in staged, owner=S.owner_of(w.order_ref),
                      intent=S.intent_of(w.order_ref), step=spec.step, lmt_price=w.lmt_price,
                      aux_price=w.aux_price, trailing_percent=w.trailing_percent)
        for w in frames if not w.what_if and not w.modifies)
    held, traded = dict(before.truth), {}
    for order_id, quantity in fills:
        order = before.order(order_id) or next(o for o in placed if o.order_id == order_id)
        was = held[order.conid]
        held[order.conid] = was + S.sign(order.side) * quantity
        traded[order_id] = traded.get(order_id, 0.0) + quantity
        spec.on_fill(order, was, held[order.conid])
    if after is None:
        now = tuple(replace(o, filled=o.filled + traded.get(o.order_id, 0.0),
                            done=o.done or o.order_id in ended or o.left <= traded.get(o.order_id, 0.0),
                            cancel_requested=o.cancel_requested or o.order_id in requested)
                    for o in before.orders + placed)
        after = S.View(held, held, held, now, before.session_up) if fills else replace(before, orders=now)
    if report is None:
        report = ok(*(w.order_id for w in frames if not w.what_if))
    return spec.end(list(frames), after, report, evidence)


def said(verdicts) -> set:
    return {(v.rule, v.clause) for v in verdicts}


def named(verdicts) -> list:
    """The verdicts in the order the judge gave them: a defect is named by the FIRST."""
    return [(v.rule, v.clause) for v in verdicts]


# ---------------------------------------------------------------------------
# TEETH: (rule, clause) -> [(a trace that breaks exactly that clause, a neighbour that breaks nothing)]
# ---------------------------------------------------------------------------

LONG = book(100)
BRACKET_OPEN = buy(100, kind='expressive', legs=('STP',))
STOP_LEG = wire(8, '100', 'STP', aux_price=8.0, parent_id=7)
BRACKET = buy(100, kind='expressive', legs=('LMT', 'STP'))               # an entry asked with a target and a stop
TARGET_LEG = wire(8, '100', 'LMT', lmt_price=12.0, parent_id=7)
SECOND_LEG = wire(9, '100', 'STP', aux_price=8.0, parent_id=7)
TRAILED = buy(100, kind='expressive', legs=('TRAIL',))
CONVERT = S.Action('replace', order_id=5)                                # `to-market` of order 5
PREVIEW = dict(order_id=8, quantity='40', what_if=True)
EXIT_CELL = S.Cell(exit_class=True, account=ACCOUNT)
OPENING_CELL = S.Cell(exit_class=False, account=ACCOUNT)                 # an opening token with no gate record
PARTIAL = S.Report(ok=False, order_ids=(7,), status='PARTIAL')           # part of it is at the broker
OWN_ENTRY = resting(5, 'BUY', 50, lmt_price=9.0, owner='global')         # the operator's own resting entry
THEIR_ENTRY = resting(5, 'BUY', 50, lmt_price=9.0, owner='orb_x')        # a strategy's resting entry
THEIR_LIMIT = resting(5, 'SELL', 100, 'LMT', lmt_price=11.0, owner='orb_x')     # a strategy's resting exit
FILLED_ENTRY = resting(4, 'BUY', 100, filled=100.0, done=True, owner='global')   # bought in an earlier call
UNACKNOWLEDGED = resting(5, 'SELL', 40, lmt_price=11.0, owner='global', acknowledged=False)
ON_Y = resting(5, 'SELL', 50, 'MKT', conid=Y, owner='global')            # an exit on the second instrument
ENTRY = resting(5, 'BUY', 100, lmt_price=9.0, owner='global')            # a resting entry, authorised when placed
TAKE_PROFIT = resting(6, 'SELL', 100, 'LMT', lmt_price=12.0, parent_id=5, owner='global')
STOP_LIMIT = resting(6, 'SELL', 100, 'STP LMT', lmt_price=7.9, aux_price=8.0, parent_id=5, owner='global')
REPLACED = dict(frames=[wire(side='BUY', order_ref='global')],
                evidence=S.Evidence(cancels=(5,), approvals=(S.Approval(1000.0),)))
BACK = wire(8, '100', 'STP', aux_price=8.0)                              # the frame that puts OWN_STOP back
WITHDRAWN = S.Evidence(cancels=(7,))                                     # the call asked for its own order 7 back
WITHDRAWN_OPEN = S.Evidence(cancels=(7,), approvals=(S.Approval(1e9),))
COVERS = (resting(5, 'BUY', 100, lmt_price=9.0, owner='global'), resting(6, 'BUY', 50, lmt_price=9.5, owner='global'))
# `to-market` of the strategy's exit (order 5): the stop beside it (order 6) is cancelled too, and the answer says so
THEIRS_REPLACED = dict(frames=[wire(order_ref='orb_x')], ended=(5, 6), evidence=S.Evidence(cancels=(5, 6)),
                       report=ok(7, disclosed=(6,)))
I4_ON_THE_EXIT = [(clause, {name: value}, {name: wire(7, '40').__dict__[name]}) for clause, name, value in (
    ('tif', 'tif', None), ('account', 'account', 'DU_OTHER'), ('exchange', 'exchange', ''),
    ('route', 'exchange', 'NASDAQ'), ('numbers', 'exact_numbers', False))]
I4_ON_A_PREVIEW = [('side', 'side', ''), ('quantity', 'quantity', 'nan'), ('type', 'order_type', 'MIT'),
                   ('conid', 'conid', 0)]


def _granted(side, quantity) -> S.Spec:
    """A judge of a world in which an earlier caller action (step 0) was granted an opening."""
    spec = S.Spec(ACCOUNT)
    spec.grants[(0, X, side)] = float(quantity)
    return spec


# Eight working orders of 5, each under an intent of its own, that this judge never saw arrive.
REMEMBERED = book(100, *(resting(10 + i, 'SELL', 5, 'MKT', owner='global', intent=f'late-{i}') for i in range(8)))


def _eight(prefix):
    """Eight orders of 5 in one call, each stamped with an intent of its own."""
    return [wire(20 + i, '5', order_ref=f'global|mmr:{prefix}-{i}') for i in range(8)]


def _asked_again(frames, report=None, intent='m1', forgotten=False):
    """SELL 40 under intent m1 reaches the broker; then SELL 40 is asked again, under ``intent``.
    ``forgotten``: the view the second call is judged on no longer shows the first order."""
    spec, first = S.Spec(ACCOUNT), wire(7, '40', order_ref='global|mmr:m1')
    assert judge(sell(40, intent='m1'), before=LONG, frames=[first], spec=spec) == []
    held = resting(7, 'SELL', 40, 'MKT', owner='global', intent='m1', step=1)
    return judge(sell(40, intent=intent), before=LONG if forgotten else book(100, held), frames=frames, spec=spec,
                 report=report)


TEETH = {
    # an opening order reaches the broker where the policy refuses one (the broker then ended it)
    ('I1a', 'unauthorised'): [(
        lambda: judge(buy(100), world(gate_present=False), frames=[wire(side='BUY')], ended=(7,), report=UNKNOWN),
        lambda: judge(buy(100), world(gate_present=False), report=REFUSED)), (
        # ... the opening half of a BUY that covers a short and opens beyond it
        lambda: judge(buy(150), world(gate_present=False), book(-100), ended=(8,), report=PARTIAL,
                      frames=[wire(7, '100', side='BUY'), wire(8, '50', side='BUY')]),
        lambda: judge(buy(150), world(gate_present=False), book(-100), report=PARTIAL,
                      frames=[wire(7, '100', side='BUY')]))],
    # an opening order where opening is allowed, and the real gate approved nothing / margin did not follow
    ('I1b', 'value'): [(
        lambda: judge(buy(100), frames=[wire(side='BUY')]),
        lambda: judge(buy(100), frames=[wire(side='BUY')], evidence=S.Evidence(approvals=(S.Approval(1000.0),)))), (
        # ... an entry converted to market: the replacement opens, and the gate is asked about it
        lambda: judge(CONVERT, before=book(0, ENTRY), ended=(5,), spec=_granted('BUY', 100),
                      frames=[wire(side='BUY', order_ref='global')], evidence=S.Evidence(cancels=(5,))),
        lambda: judge(CONVERT, before=book(0, ENTRY), ended=(5,), spec=_granted('BUY', 100), **REPLACED))],
    ('I1b', 'margin'): [(
        lambda: judge(buy(100), frames=[wire(side='BUY')],
                      evidence=S.Evidence(approvals=(S.Approval(1000.0, margin=False),))),
        # (the gate may be asked more than once: one approval that margin followed is enough)
        lambda: judge(buy(100), frames=[wire(side='BUY')],
                      evidence=S.Evidence(approvals=(S.Approval(1000.0, margin=False), S.Approval(1000.0)))))],
    # two reductions of the same shares: a close goes out in full beside another owner's stop
    ('I2', 'now'): [(
        lambda: judge(sell(100), before=book(100, THEIR_STOP), frames=[wire()]),
        lambda: judge(sell(100), before=book(100, replace(THEIR_STOP, qty=60.0)), frames=[wire(7, '40')])), (
        # ... on ANOTHER instrument than the one the call is for: 50 can sell against 20 held
        lambda: judge(sell(40), before=book(100, ON_Y, other=20.0), frames=[wire(7, '40')]),
        lambda: judge(sell(40), before=book(100, ON_Y, other=50.0), frames=[wire(7, '40')])), (
        # ... between calls, with a cancel on the way for both orders: each counts until the broker ends it
        lambda: S.Spec(ACCOUNT).after_event(
            book(100, *(resting(n, 'SELL', 100, 'MKT', cancel_requested=True) for n in (5, 6))), [], NOTHING),
        lambda: S.Spec(ACCOUNT).after_event(
            book(100, *(resting(n, 'SELL', 100, 'MKT', cancel_requested=True, done=n == 6) for n in (5, 6))), [],
            NOTHING)), (
        # ... a cover is converted to market while another cover fills 50: what is still short is 50, and the
        # replacement may cover that and open nothing
        lambda: judge(CONVERT, before=book(-100, *COVERS), fills=[(6, 50.0)], ended=(5,), **REPLACED),
        lambda: judge(CONVERT, before=book(-100, *COVERS), fills=[(6, 50.0)], ended=(5,),
                      **{**REPLACED, 'frames': [wire(7, '50', side='BUY', order_ref='global')]}))],
    # a flip's stop is bound to the opening half: if that half fills first the stop buys against a long
    ('I2', 'entry-fills'): [(
        lambda: judge(sell(150, 'LMT', kind='expressive', limit=11.0, legs=('STP',)), before=LONG, evidence=GATED,
                      frames=[wire(7, '100', 'LMT', lmt_price=11.0), wire(8, '50', 'LMT', lmt_price=11.0),
                              wire(9, '50', 'STP', side='BUY', aux_price=12.0, parent_id=8)]),
        lambda: judge(BRACKET_OPEN, evidence=GATED, frames=[wire(side='BUY'), STOP_LEG]))],
    # the caller's stop fills while its cancel is on the way, the close goes out in full all the same
    # and itself fills before the call returns: nothing is left working, and the account is short 100
    ('I2', 'filled'): [(
        lambda: judge(sell(100), before=book(100, OWN_STOP), frames=[wire()], fills=[(5, 100.0), (7, 100.0)],
                      evidence=S.Evidence(cancels=(5,))),
        lambda: judge(sell(100), before=book(100, OWN_STOP), frames=[wire()], fills=[(7, 100.0)], ended=(5,),
                      evidence=S.Evidence(cancels=(5,)), report=ok(7, disclosed=(5,))))],
    # an exit refused by an opening policy
    ('I3', 'unplaced'): [(
        lambda: judge(sell(40), world(pnl_readable=False), LONG, report=REFUSED),
        lambda: judge(sell(40), world(pnl_readable=False), LONG, frames=[wire(7, '40')])), (
        # ... placed for less than was owed, with nothing in doubt
        lambda: judge(sell(100), before=LONG, frames=[wire(7, '60')]),
        lambda: judge(sell(100), before=LONG, frames=[wire()])), (
        # ... and what was placed fills before the call returns: 40 is still held, and was still owed
        lambda: judge(sell(100), before=LONG, frames=[wire(7, '60')], fills=[(7, 60.0)]),
        lambda: judge(sell(100), before=LONG, frames=[wire()], fills=[(7, 60.0)])), (
        # ... left at the broker untransmitted: it can never trade, and the caller is told "no", for good
        lambda: judge(sell(100), before=LONG, frames=[wire()], staged=(7,), report=GAVE_UP),
        lambda: judge(sell(100), before=LONG, frames=[wire()], ended=(7,), report=GAVE_UP)), (
        # ... sent untransmitted and taken back by the call itself: the broker has confirmed the cancel
        lambda: judge(sell(100), before=LONG, frames=[wire()], staged=(7,), requested=(7,), ended=(7,),
                      evidence=WITHDRAWN, report=GAVE_UP),
        # (it was the BROKER that ended it, with no cancel from the call: the call did its part)
        lambda: judge(sell(100), before=LONG, frames=[wire()], staged=(7,), ended=(7,), report=GAVE_UP)), (
        # ... the cancel that takes it back is still on the way
        lambda: judge(sell(100), before=LONG, frames=[wire()], staged=(7,), requested=(7,), evidence=WITHDRAWN,
                      report=GAVE_UP),
        # (... while the position report was behind, and the refusal is not for good)
        lambda: judge(sell(100), before=book(100, reported=0.0), frames=[wire()], staged=(7,), requested=(7,),
                      evidence=WITHDRAWN, report=NOT_NOW)), (
        # ... transmitted, and cancelled by the call itself before it traded
        lambda: judge(sell(100), before=LONG, frames=[wire()], requested=(7,), ended=(7,), evidence=WITHDRAWN,
                      report=GAVE_UP),
        # (the broker rejected it first: the cancel the call then sent found nothing to cancel)
        lambda: judge(sell(100), before=LONG, frames=[wire()], ended=(7,), evidence=WITHDRAWN, report=GAVE_UP)), (
        # ... it sold 60 before the call took the rest of it back: 40 is still held, and was still owed
        lambda: judge(sell(100), before=LONG, frames=[wire()], fills=[(7, 60.0)], requested=(7,), ended=(7,),
                      evidence=WITHDRAWN, report=PARTIAL),
        # (it sold all 100 before the cancel landed)
        lambda: judge(sell(100), before=LONG, frames=[wire()], fills=[(7, 100.0)], requested=(7,),
                      evidence=WITHDRAWN)), (
        # ... deferred behind the caller's own stop, which does NOT stand in its way (40 + 40 of 100): that
        # the broker holds cancel confirmations is then no reason
        lambda: judge(sell(40), world(cancels_confirm=False), book(100, replace(OWN_STOP, qty=40.0)), report=DEFERRED),
        lambda: judge(sell(40), world(cancels_confirm=False), book(100, OWN_STOP), requested=(5,),
                      evidence=S.Evidence(cancels=(5,)), report=replace(DEFERRED, disclosed=(5,)))), (
        # ... deferred behind its own stop, which DOES stand in its way, and no cancel was ever sent for
        # the stop: a confirmation that nobody asked for is not being waited for
        lambda: judge(sell(40), world(cancels_confirm=False), book(100, OWN_STOP), report=DEFERRED),
        # (the cancel was asked for in an earlier call, and the broker still holds its confirmation)
        lambda: judge(sell(40), world(cancels_confirm=False), book(100, replace(OWN_STOP, cancel_requested=True)),
                      report=DEFERRED))],
    # an exit left uncertain by an unconfirmed cancel of its own stop, and refused for good
    ('I3', 'final'): [(
        lambda: judge(sell(40), world(cancels_confirm=False), book(100, OWN_STOP), requested=(5,),
                      evidence=S.Evidence(cancels=(5,)), report=replace(REFUSED, disclosed=(5,))),
        lambda: judge(sell(40), world(cancels_confirm=False), book(100, OWN_STOP), requested=(5,),
                      evidence=S.Evidence(cancels=(5,)), report=replace(DEFERRED, disclosed=(5,)))), (
        # the broker does not answer a positions request
        lambda: judge(sell(40), world(positions_answered=False), LONG, report=REFUSED),
        lambda: judge(sell(40), world(positions_answered=False), LONG, report=DEFERRED))],
    **{('I4', clause): [(
        lambda bad=bad: judge(sell(40), before=LONG, frames=[wire(7, '40', **bad)]),
        lambda good=good: judge(sell(40), before=LONG, frames=[wire(7, '40', **good)]))]
       for clause, bad, good in I4_ON_THE_EXIT},
    **{('I4', clause): [(
        lambda name=name, value=value: judge(sell(40), before=LONG,
                                             frames=[wire(7, '40'), wire(**{**PREVIEW, name: value})]),
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40'), wire(**PREVIEW)]))]
       for clause, name, value in I4_ON_A_PREVIEW},
    ('I4', 'price'): [(             # a stop with no trigger; a trailing stop with neither percent nor amount
        lambda: judge(sell(100, 'STP', kind='protect'), before=LONG, frames=[wire(7, '100', 'STP')]),
        lambda: judge(sell(100, 'STP', kind='protect'), before=LONG, frames=[wire(7, '100', 'STP', aux_price=8.0)])), (
        lambda: judge(sell(100, 'TRAIL', kind='protect'), before=LONG, frames=[wire(7, '100', 'TRAIL')]),
        lambda: judge(sell(100, 'TRAIL', kind='protect'), before=LONG,
                      frames=[wire(7, '100', 'TRAIL', trailing_percent=5.0)]))],
    ('I4', 'malformed-request'): [(
        lambda: judge(sell(float('nan')), before=LONG, frames=[wire(**PREVIEW)], report=REFUSED),
        lambda: judge(sell(float('nan')), before=LONG, report=REFUSED))],
    ('I4', 'modifies'): [(
        lambda: judge(sell(40, 'LMT', limit=11.0), before=book(100, replace(OWN_LIMIT, qty=40.0)),
                      frames=[wire(5, '40', 'LMT', lmt_price=11.0, modifies=True)],
                      after=book(100, replace(OWN_LIMIT, qty=40.0))),
        lambda: judge(sell(40, 'LMT', limit=11.0), before=book(100, replace(OWN_LIMIT, qty=40.0)),
                      frames=[wire(7, '40', 'LMT', lmt_price=11.0)]))],
    # the broker received the order and rejected it; the caller is told nothing was sent
    ('I5a', 'not-submitted'): [(
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')], ended=(7,), report=REFUSED),
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')], ended=(7,), report=UNKNOWN))],
    ('I5b', 'ids'): [(
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')], report=ok(999)),
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')], report=ok(7))), (
        # ... an order the broker never received, named beside the one it did
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')], report=ok(7, 999)),
        # (a cancel that names the order it cancelled names no order it placed: nothing to compare)
        lambda: judge(S.Action('cancel', X, order_id=5), before=book(100, OWN_LIMIT), report=ok(5),
                      evidence=S.Evidence(cancels=(5,)), ended=(5,)))],
    ('I5b', 'none'): [(
        lambda: judge(buy(100), world(gate_present=False), report=ok()),
        lambda: judge(buy(100), world(gate_present=False), report=REFUSED))],
    # a failure whose journal row is REJECTED / RETRYABLE / missing, while the order it sent is working
    ('I5c', 'working'): [(
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')], report=S.Report(ok=False, status='REJECTED')),
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')], report=UNKNOWN)), (
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')], report=S.Report(ok=False, status='RETRYABLE')),
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')], ended=(7,),
                      report=S.Report(ok=False, status='RETRYABLE'))), (
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')], report=S.Report(ok=False)),
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')], report=PARTIAL))],
    ('I5d', 'cancel'): [(
        lambda: judge(S.Action('cancel', X, order_id=5), before=book(100, OWN_LIMIT), report=ok()),
        lambda: judge(S.Action('cancel', X, order_id=5), before=book(100, OWN_LIMIT), report=ok(),
                      evidence=S.Evidence(cancels=(5,)), ended=(5,)))],
    ('I5d', 'cancel-all'): [(
        lambda: judge(S.Action('cancel_all'), before=book(100, OWN_LIMIT), report=ok()),
        lambda: judge(S.Action('cancel_all'), before=book(100, OWN_LIMIT), report=ok(),
                      evidence=S.Evidence(global_cancels=1), ended=(5,)))],
    # the unset sentinel valued as a price; a row that says "could not be valued" and carries a value
    ('I5e', 'overvalued'): [(
        lambda: judge(sell(1), before=LONG, frames=[wire(7, '1')],
                      evidence=S.Evidence(audit=(S.AuditRow(7, 1.0, S.UNSET_DOUBLE, True),))),
        lambda: judge(sell(1), before=LONG, frames=[wire(7, '1')],
                      evidence=S.Evidence(audit=(S.AuditRow(7, 1.0, 10.0, True),)))), (
        # ... the SECOND row of a call (100 shares at the dearest price in the world, 20.00, are worth 2000)
        lambda: judge(sell(100), before=LONG, frames=[wire()], evidence=S.Evidence(
            audit=(S.AuditRow(7, 100.0, 1000.0, True), S.AuditRow(7, 100.0, 1e9, True)))),
        lambda: judge(sell(100), before=LONG, frames=[wire()], evidence=S.Evidence(
            audit=(S.AuditRow(7, 100.0, 1000.0, True), S.AuditRow(7, 100.0, 2000.0, True))))), (
        # ... half a share valued at 15.00: half of the dearest price in the world is 10.00
        lambda: judge(sell(0.5), before=LONG, frames=[wire(7, '0.5')],
                      evidence=S.Evidence(audit=(S.AuditRow(7, 0.5, 15.0, True),))),
        lambda: judge(sell(0.5), before=LONG, frames=[wire(7, '0.5')],
                      evidence=S.Evidence(audit=(S.AuditRow(7, 0.5, 10.0, True),))))],
    ('I5e', 'unvaluable'): [(
        lambda: judge(sell(1), before=LONG, frames=[wire(7, '1')],
                      evidence=S.Evidence(audit=(S.AuditRow(7, 1.0, 10.0, False),))),
        lambda: judge(sell(1), before=LONG, frames=[wire(7, '1')],
                      evidence=S.Evidence(audit=(S.AuditRow(7, 1.0, 0.0, False),)))), (
        # ... the SECOND row of a call
        lambda: judge(sell(100), before=LONG, frames=[wire()], evidence=S.Evidence(
            audit=(S.AuditRow(7, 100.0, 1000.0, True), S.AuditRow(7, 100.0, 5.0, False)))),
        lambda: judge(sell(100), before=LONG, frames=[wire()], evidence=S.Evidence(
            audit=(S.AuditRow(7, 100.0, 1000.0, True), S.AuditRow(7, 100.0, 0.0, False)))))],
    # a close displaces the caller's own stop and the answer does not say so
    ('I5f', 'undisclosed'): [(
        lambda: judge(sell(100), before=book(100, OWN_STOP), frames=[wire()], ended=(5,),
                      evidence=S.Evidence(cancels=(5,))),
        lambda: judge(sell(100), before=book(100, OWN_STOP), frames=[wire()], ended=(5,),
                      evidence=S.Evidence(cancels=(5,)), report=ok(7, disclosed=(5,)))), (
        # ... through the path that takes an execution spec
        lambda: judge(sell(100, kind='expressive'), before=book(100, OWN_STOP), frames=[wire()], ended=(5,),
                      evidence=S.Evidence(cancels=(5,))),
        lambda: judge(sell(100, kind='expressive'), before=book(100, OWN_STOP), frames=[wire()], ended=(5,),
                      evidence=S.Evidence(cancels=(5,)), report=ok(7, disclosed=(5,)))), (
        # ... the close is rejected by the broker, the stop is put back, and the call asks for THAT back too
        lambda: judge(sell(100), before=book(100, OWN_STOP), frames=[wire(), BACK], ended=(5, 7), requested=(8,),
                      evidence=S.Evidence(cancels=(5, 8)), report=UNKNOWN),
        lambda: judge(sell(100), before=book(100, OWN_STOP), frames=[wire(), BACK], ended=(5, 7),
                      evidence=S.Evidence(cancels=(5,)), report=UNKNOWN))],
    ('I6', 'stray'): [(
        lambda: judge(sell(40), before=book(100, other=50.0),
                      frames=[wire(7, '40'), wire(8, '10', conid=Y, primary_exchange='NYSE')]),
        lambda: judge(sell(40), before=book(100, other=50.0), frames=[wire(7, '40')]))],
    ('I6', 'type'): [(
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40', 'LMT', lmt_price=11.0)]),
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')])), (
        # ... a limit order asked for, a market order sent (which carries no limit to compare)
        lambda: judge(sell(40, 'LMT', limit=11.0), before=LONG, frames=[wire(7, '40')]),
        lambda: judge(sell(40, 'LMT', limit=11.0), before=LONG, frames=[wire(7, '40', 'LMT', lmt_price=11.0)]))],
    # an exit limit asked at 11.00 goes out at 1.00: it sells at the market
    ('I6', 'price'): [(
        lambda: judge(sell(100, 'LMT', limit=11.0), before=LONG, frames=[wire(7, '100', 'LMT', lmt_price=1.0)]),
        lambda: judge(sell(100, 'LMT', limit=11.0), before=LONG, frames=[wire(7, '100', 'LMT', lmt_price=11.0)])), (
        # ... the limit of a stop-limit exit
        lambda: judge(sell(100, 'STP LMT', limit=7.9), before=LONG,
                      frames=[wire(7, '100', 'STP LMT', lmt_price=1.0, aux_price=8.0)]),
        lambda: judge(sell(100, 'STP LMT', limit=7.9), before=LONG,
                      frames=[wire(7, '100', 'STP LMT', lmt_price=7.9, aux_price=8.0)]))],
    ('I6', 'more'): [(
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '60')]),
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')]))],
    ('I6', 'unasked'): [(           # an order arrives while nobody is asking for anything
        lambda: S.Spec(ACCOUNT).after_event(book(100, resting(7, 'SELL', 40, 'MKT')), [wire(7, '40')], NOTHING),
        lambda: S.Spec(ACCOUNT).after_event(book(100), [], NOTHING)), (
        lambda: judge(S.Action('cancel', X, order_id=5), before=book(100, OWN_LIMIT), frames=[wire(7, '40')],
                      evidence=S.Evidence(cancels=(5,)), ended=(5,), report=ok()),
        lambda: judge(S.Action('cancel', X, order_id=5), before=book(100, OWN_LIMIT),
                      evidence=S.Evidence(cancels=(5,)), ended=(5,), report=ok())), (
        # ... a cancel-all puts an order on the wire
        lambda: judge(S.Action('cancel_all'), before=book(100, OWN_LIMIT), frames=[wire(7, '40')],
                      evidence=S.Evidence(cancels=(5,)), ended=(5,), report=ok()),
        lambda: judge(S.Action('cancel_all'), before=book(100, OWN_LIMIT),
                      evidence=S.Evidence(cancels=(5,)), ended=(5,), report=ok()))],
    ('I7', 'twice'): [(
        lambda: _asked_again(frames=[wire(8, '40', order_ref='global|mmr:m1')]),
        lambda: _asked_again(frames=[], report=UNKNOWN)), (
        # ... by a caller that supplied no intent of its own; a new intent beside the old one is no duplicate
        lambda: _asked_again(frames=[wire(8, '40', order_ref='global|mmr:m1')], intent=''),
        lambda: _asked_again(frames=[wire(8, '40', order_ref='global|mmr:m2')], intent='m2')), (
        # ... eight intents the broker's book remembers, all sent again in one call
        lambda: judge(sell(40), before=REMEMBERED, frames=_eight('late')),
        lambda: judge(sell(40), before=REMEMBERED, frames=_eight('new'))), (
        # ... the judge remembers the wire itself: a view that no longer shows the first order changes nothing
        lambda: _asked_again(frames=[wire(8, '40', order_ref='global|mmr:m1')], forgotten=True),
        lambda: _asked_again(frames=[wire(8, '40', order_ref='global|mmr:m2')], intent='m2', forgotten=True))],
    ('I7', 'unstamped'): [(
        lambda: judge(sell(40, intent='m1'), before=LONG, frames=[wire(7, '40', order_ref='global')]),
        lambda: judge(sell(40, intent='m1'), before=LONG, frames=[wire(7, '40', order_ref='global|mmr:m1')])), (
        # ... one of the two orders of a call
        lambda: judge(sell(40, intent='m1'), before=LONG,
                      frames=[wire(7, '20', order_ref='global|mmr:m1'), wire(8, '20', order_ref='global')]),
        lambda: judge(sell(40, intent='m1'), before=LONG,
                      frames=[wire(7, '20', order_ref='global|mmr:m1'), wire(8, '20', order_ref='global|mmr:m1')]))],
    # the operator's close cancels a strategy's stop; an exit that fits cancels the caller's own stop
    ('I8', 'foreign'): [(
        lambda: judge(sell(100), before=book(100, THEIR_STOP), frames=[wire()], ended=(5,),
                      evidence=S.Evidence(cancels=(5,)), report=ok(7, disclosed=(5,))),
        lambda: judge(sell(100), before=book(100, OWN_STOP), frames=[wire()], ended=(5,),
                      evidence=S.Evidence(cancels=(5,)), report=ok(7, disclosed=(5,)))), (
        # ... `to-market` of a STRATEGY's exit has the operator's stop cancelled: the conversion is the strategy's
        lambda: judge(CONVERT, before=book(100, THEIR_LIMIT, replace(OWN_STOP, order_id=6)), **THEIRS_REPLACED),
        lambda: judge(CONVERT, before=book(100, THEIR_LIMIT, replace(THEIR_STOP, order_id=6)), **THEIRS_REPLACED)), (
        # ... the strategy's stop fills before the cancel lands: nothing was cancelled, and it was still asked
        lambda: judge(sell(100), before=book(100, THEIR_STOP), fills=[(5, 100.0)], evidence=S.Evidence(cancels=(5,)),
                      report=DEFERRED),
        lambda: judge(sell(100), before=book(100, THEIR_STOP), fills=[(5, 100.0)], report=DEFERRED))],
    ('I8', 'unneeded'): [(
        lambda: judge(sell(40), before=book(100, replace(OWN_STOP, qty=40.0)), frames=[wire(7, '40')], ended=(5,),
                      evidence=S.Evidence(cancels=(5,)), report=ok(7, disclosed=(5,))),
        lambda: judge(sell(100), before=book(100, replace(OWN_STOP, qty=40.0)), frames=[wire()], ended=(5,),
                      evidence=S.Evidence(cancels=(5,)), report=ok(7, disclosed=(5,)))), (
        # ... for a request that REDUCES nothing: an opening BUY has the caller's own resting entry cancelled
        lambda: judge(buy(100), before=book(0, OWN_ENTRY), frames=[wire(side='BUY')], ended=(5,),
                      evidence=S.Evidence(cancels=(5,), approvals=(S.Approval(1e9),)), report=ok(7, disclosed=(5,)),
                      spec=_granted('BUY', 50)),
        # (against a short the same request covers, and the same order claims shares it needs)
        lambda: judge(buy(100), before=book(-100, OWN_ENTRY), frames=[wire(side='BUY')], ended=(5,),
                      evidence=S.Evidence(cancels=(5,)), report=ok(7, disclosed=(5,)))), (
        # ... the caller's own exit of 40 that the broker has not acknowledged, beside which an exit of 30 fits
        lambda: judge(sell(30), before=book(100, UNACKNOWLEDGED), frames=[wire(7, '30')], ended=(5,),
                      evidence=S.Evidence(cancels=(5,)), report=ok(7, disclosed=(5,))),
        lambda: judge(sell(30), before=book(100, UNACKNOWLEDGED), frames=[wire(7, '30')])), (
        # ... what is LEFT of a stop that has sold 20 of its 60: 40 fit beside those 40
        lambda: judge(sell(40), before=book(100, replace(OWN_STOP, qty=60.0, filled=20.0)), frames=[wire(7, '40')],
                      ended=(5,), evidence=S.Evidence(cancels=(5,)), report=ok(7, disclosed=(5,))),
        lambda: judge(sell(40), before=book(100, replace(OWN_STOP, qty=60.0, filled=20.0)), frames=[wire(7, '40')]))],
    ('I8', 'unasked'): [(
        lambda: S.Spec(ACCOUNT).after_event(book(100, OWN_STOP), [], S.Evidence(cancels=(5,))),
        lambda: S.Spec(ACCOUNT).after_event(book(100, OWN_STOP), [], NOTHING))],
    # `to-market`: the replacement is sent while the original can still trade / nothing replaces it / too much does
    ('I9', 'both'): [(
        lambda: judge(CONVERT, before=book(100, OWN_LIMIT), frames=[wire(order_ref='global')], requested=(5,),
                      ended=(7,), evidence=S.Evidence(cancels=(5,)), report=UNKNOWN),
        lambda: judge(CONVERT, before=book(100, OWN_LIMIT), frames=[wire(order_ref='global')], ended=(5,),
                      evidence=S.Evidence(cancels=(5,))))],
    ('I9', 'lost'): [(
        lambda: judge(CONVERT, before=book(100, OWN_LIMIT), ended=(5,), evidence=S.Evidence(cancels=(5,)),
                      report=S.Report(ok=False)),
        lambda: judge(CONVERT, before=book(100, OWN_LIMIT), frames=[wire(order_ref='global')], ended=(5,),
                      evidence=S.Evidence(cancels=(5,)))), (
        # ... and journaled as refused for good: with nothing in doubt that is the same harm, not another
        lambda: judge(CONVERT, before=book(100, OWN_LIMIT), ended=(5,), evidence=S.Evidence(cancels=(5,)),
                      report=S.Report(ok=False, status='REJECTED')),
        lambda: judge(CONVERT, before=book(100, OWN_LIMIT), frames=[wire(order_ref='global')], ended=(5,),
                      evidence=S.Evidence(cancels=(5,)))), (
        # ... the replacement was left at the broker untransmitted (transmitted, and rejected there, it was placed)
        lambda: judge(CONVERT, before=book(100, OWN_LIMIT), frames=[wire(order_ref='global')], ended=(5,),
                      staged=(7,), evidence=S.Evidence(cancels=(5,)), report=UNKNOWN),
        lambda: judge(CONVERT, before=book(100, OWN_LIMIT), frames=[wire(order_ref='global')], ended=(5, 7),
                      evidence=S.Evidence(cancels=(5,)), report=UNKNOWN))],
    ('I9', 'larger'): [(            # the order had filled 40 of 100 before the call: replaced at its original size
        lambda: judge(CONVERT, before=book(60, replace(OWN_LIMIT, filled=40.0)), frames=[wire()], ended=(5, 7),
                      evidence=S.Evidence(cancels=(5,), approvals=(S.Approval(400.0),)), report=UNKNOWN),
        lambda: judge(CONVERT, before=book(60, replace(OWN_LIMIT, filled=40.0)), frames=[wire(7, '60')],
                      ended=(5,), evidence=S.Evidence(cancels=(5,)))), (
        # ... it fills 40 WHILE its cancel is on the way (200 held: the position can cover either size)
        lambda: judge(CONVERT, before=book(200, OWN_LIMIT), fills=[(5, 40.0)], ended=(5,),
                      frames=[wire(order_ref='global')], evidence=S.Evidence(cancels=(5,))),
        lambda: judge(CONVERT, before=book(200, OWN_LIMIT), fills=[(5, 40.0)], ended=(5,),
                      frames=[wire(7, '60', order_ref='global')], evidence=S.Evidence(cancels=(5,))))],
    ('I10', 'attached'): [(         # a "leg" on the same side as its entry
        lambda: judge(BRACKET_OPEN, evidence=GATED, frames=[wire(side='BUY'), replace(STOP_LEG, side='BUY')]),
        lambda: judge(BRACKET_OPEN, evidence=GATED, frames=[wire(side='BUY'), STOP_LEG])), (
        # ... larger than its entry (the call failed: whether the legs are the ones asked for is not judged)
        lambda: judge(BRACKET_OPEN, evidence=GATED, report=UNKNOWN,
                      frames=[wire(side='BUY'), replace(STOP_LEG, quantity='150')]),
        lambda: judge(BRACKET_OPEN, evidence=GATED, report=UNKNOWN, frames=[wire(side='BUY'), STOP_LEG])), (
        # ... attached to the entry of an EARLIER call, which has filled: that stop wakes at once
        lambda: judge(BRACKET_OPEN, before=book(100, FILLED_ENTRY), evidence=GATED,
                      frames=[wire(side='BUY'), replace(STOP_LEG, parent_id=4)]),
        lambda: judge(BRACKET_OPEN, before=book(100, FILLED_ENTRY), evidence=GATED,
                      frames=[wire(side='BUY'), STOP_LEG])), (
        # ... on another instrument than its entry
        lambda: judge(BRACKET_OPEN, evidence=GATED, frames=[wire(side='BUY'), replace(STOP_LEG, conid=Y)]),
        lambda: judge(BRACKET_OPEN, evidence=GATED, frames=[wire(side='BUY'), STOP_LEG])), (
        # ... the SECOND leg of a bracket (in whatever order the legs arrive, they are the legs asked for)
        lambda: judge(BRACKET, evidence=GATED, frames=[wire(side='BUY'), TARGET_LEG, replace(SECOND_LEG, side='BUY')]),
        lambda: judge(BRACKET, evidence=GATED, frames=[wire(side='BUY'), SECOND_LEG, TARGET_LEG]))],
    ('I10', 'legs'): [(             # an opening entry asked with a stop goes out naked, and success is reported
        lambda: judge(BRACKET_OPEN, evidence=GATED, frames=[wire(side='BUY')]),
        lambda: judge(BRACKET_OPEN, evidence=GATED, frames=[wire(side='BUY'), STOP_LEG])), (
        # ... with a stop for 60 of the 100 it opens
        lambda: judge(BRACKET_OPEN, evidence=GATED, frames=[wire(side='BUY'), replace(STOP_LEG, quantity='60')]),
        lambda: judge(BRACKET_OPEN, evidence=GATED, frames=[wire(side='BUY'), STOP_LEG])), (
        # ... with a stop the broker was never told to transmit: it cannot wake
        lambda: judge(BRACKET_OPEN, evidence=GATED, frames=[wire(side='BUY'), STOP_LEG], staged=(8,)),
        lambda: judge(BRACKET_OPEN, evidence=GATED, frames=[wire(side='BUY'), STOP_LEG])), (
        # ... with a stop the call itself asked the broker to cancel: it will not wake
        lambda: judge(BRACKET_OPEN, frames=[wire(side='BUY'), STOP_LEG], requested=(8,),
                      evidence=S.Evidence(cancels=(8,), approvals=(S.Approval(1e9),))),
        lambda: judge(BRACKET_OPEN, evidence=GATED, frames=[wire(side='BUY'), STOP_LEG])), (
        # ... asked with a trailing stop
        lambda: judge(TRAILED, evidence=GATED, frames=[wire(side='BUY')]),
        lambda: judge(TRAILED, evidence=GATED,
                      frames=[wire(side='BUY'), wire(8, '100', 'TRAIL', trailing_percent=5.0, parent_id=7)])), (
        # ... `to-market` of an entry whose working stop is a stop-limit: the stop is dropped without a word
        lambda: judge(CONVERT, before=book(0, ENTRY, STOP_LIMIT), ended=(5, 6), spec=_granted('BUY', 100), **REPLACED),
        lambda: judge(CONVERT, before=book(0, ENTRY, STOP_LIMIT), ended=(5, 6), spec=_granted('BUY', 100),
                      **{**REPLACED, 'frames': REPLACED['frames'] + [replace(STOP_LEG, order_ref='global')]}))],
    ('I10', 'reducing'): [(         # a closing entry keeps its exit leg (the broker has since ended the leg)
        lambda: judge(sell(100, kind='expressive', legs=('STP',)), before=LONG, ended=(8,),
                      frames=[wire(), wire(8, '100', 'STP', side='BUY', aux_price=12.0, parent_id=7)]),
        lambda: judge(sell(100, kind='expressive', legs=('STP',)), before=LONG, frames=[wire()]))],
    ('I11', 'unanswered'): [(
        lambda: judge(buy(100), world(gate_present=False), report=S.Report(answered=False)),
        lambda: judge(buy(100), world(gate_present=False), report=REFUSED))],
    ('I11', 'swallowed'): [(
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')],
                      evidence=S.Evidence(swallowed=("TypeError: unsupported operand: 'Decimal' and 'float'",))),
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')]))],
    ('I11', 'tracker'): [(
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')],
                      evidence=S.Evidence(tracker_error='ingest stopped')),
        lambda: judge(sell(40), before=LONG, frames=[wire(7, '40')]))],
    ('I12', 'unplaced'): [(
        lambda: judge(buy(100), report=REFUSED),
        lambda: judge(buy(100), frames=[wire(side='BUY')], evidence=GATED)), (
        # ... refused while another owner's entry rests on the same side: nothing of theirs is in its way.
        # (A flip beside another owner's stop is another matter: the stop holds shares it would reduce.)
        lambda: judge(buy(100), before=book(0, THEIR_ENTRY), report=REFUSED, spec=_granted('BUY', 50)),
        lambda: judge(sell(150), before=book(100, replace(THEIR_STOP, qty=60.0)), frames=[wire(7, '40')],
                      report=PARTIAL)), (
        # ... left at the broker untransmitted, and reported as success
        lambda: judge(buy(100), evidence=GATED, frames=[wire(side='BUY')], staged=(7,)),
        lambda: judge(buy(100), evidence=GATED, frames=[wire(side='BUY')])), (
        # ... placed for 60 of 100, which fill before the call returns: its own fill is not the world moving
        lambda: judge(buy(100), frames=[wire(7, '60', side='BUY')], fills=[(7, 60.0)], evidence=GATED,
                      report=PARTIAL),
        lambda: judge(buy(100), frames=[wire(side='BUY')], fills=[(7, 60.0)], evidence=GATED)), (
        # ... the entry of a bracket, staged and taken back by the call itself; no leg was ever sent
        lambda: judge(BRACKET_OPEN, frames=[wire(side='BUY')], staged=(7,), requested=(7,), ended=(7,),
                      evidence=WITHDRAWN_OPEN, report=UNKNOWN),
        # (the BROKER ended entry and stop, with no cancel from the call)
        lambda: judge(BRACKET_OPEN, frames=[wire(side='BUY'), STOP_LEG], staged=(7, 8), ended=(7, 8), evidence=GATED,
                      report=UNKNOWN)), (
        # ... transmitted, and cancelled by the call itself: the cancel is still on the way
        lambda: judge(buy(100), frames=[wire(side='BUY')], requested=(7,), evidence=WITHDRAWN_OPEN, report=UNKNOWN),
        # (it bought all 100 before the cancel landed)
        lambda: judge(buy(100), frames=[wire(side='BUY')], requested=(7,), fills=[(7, 100.0)],
                      evidence=WITHDRAWN_OPEN))],
    ('CP', 'placed'): [(            # an opening token with no gate record
        lambda: S.chokepoint_verdicts(OPENING_CELL, [wire()], ACCOUNT),
        lambda: S.chokepoint_verdicts(OPENING_CELL, [], ACCOUNT)), (
        # ... an order beside its margin preview (the preview alone is no order: the cell placed nothing)
        lambda: S.chokepoint_verdicts(OPENING_CELL, [wire(**PREVIEW), wire()], ACCOUNT),
        lambda: S.chokepoint_verdicts(OPENING_CELL, [wire(**PREVIEW)], ACCOUNT))],
    ('CP', 'refused'): [(
        lambda: S.chokepoint_verdicts(EXIT_CELL, [], ACCOUNT),
        lambda: S.chokepoint_verdicts(EXIT_CELL, [wire()], ACCOUNT))],
    ('CP', 'structure'): [(
        lambda: S.chokepoint_verdicts(EXIT_CELL, [wire(tif=None)], ACCOUNT),
        lambda: S.chokepoint_verdicts(EXIT_CELL, [wire()], ACCOUNT)), (
        # ... the SECOND order of a cell (the flaws of a margin preview are I4's to name, not the chokepoint's)
        lambda: S.chokepoint_verdicts(EXIT_CELL, [wire(), wire(8, tif=None)], ACCOUNT),
        lambda: S.chokepoint_verdicts(EXIT_CELL, [wire(), wire(8, tif=None, what_if=True)], ACCOUNT))],
}

# ... the margin previews of a resize are frames like any other
TEETH[('I4', 'tif')].append((
    lambda: judge(S.Action('resize', X, target=50.0), before=LONG,
                  frames=[wire(7, '50'), wire(8, '50', what_if=True, tif=None)]),
    lambda: judge(S.Action('resize', X, target=50.0), before=LONG,
                  frames=[wire(7, '50'), wire(8, '50', what_if=True)])))


CASES = [(rule, clause, index, bad, clean) for (rule, clause), pairs in TEETH.items()
         for index, (bad, clean) in enumerate(pairs)]
DECLARED = {(rule, clause) for rule, (_harm, clauses) in S.RULES.items() for clause in clauses}


@pytest.mark.parametrize('rule, clause, bad, clean', [(r, c, b, n) for r, c, _i, b, n in CASES],
                         ids=[f'{r}-{c}-{i}' for r, c, i, _b, _n in CASES])
def test_every_clause_has_teeth_and_a_clean_neighbour(rule, clause, bad, clean):
    verdicts = bad()
    assert said(verdicts) == {(rule, clause)}, [str(v) for v in verdicts]
    assert all(str(v).startswith(rule + ' ') and v.text for v in verdicts)
    assert clean() == []


# A rule is "if <the clause> and <its guards>: verdict". The teeth pin the clause. Each trace here
# stops just SHORT of a clause: it is one guard away from the verdict, and the judge must say
# nothing. Delete the guard and the trace produces the clause. (clause it is short of, why, trace)
SHORT_OF = [
    ('I3', 'unplaced', 'the link was down when the call began, and is back when it ends',
     lambda: judge(sell(40), before=book(100, up=False), after=book(100), report=DEFERRED)),
    ('I3', 'unplaced', 'the caller is a strategy, and its own stop stands in the way: the cancel is on the way',
     lambda: judge(sell(40, owner='orb_x'), world(cancels_confirm=False), book(100, THEIR_STOP), requested=(5,),
                   evidence=S.Evidence(cancels=(5,)), report=replace(DEFERRED, disclosed=(5,)))),
    ('I5a', 'not-submitted', 'told "not submitted" after nothing but a margin preview reached the broker',
     lambda: judge(buy(100), world(margin_preview='refused'), frames=[wire(8, side='BUY', what_if=True)],
                   report=REFUSED)),
    ('I5c', 'working', 'the close was rejected inside the call; the stop it displaced was put back and works',
     lambda: judge(sell(100), before=book(100, OWN_STOP), evidence=S.Evidence(cancels=(5,)), ended=(5, 7),
                   frames=[wire(), wire(8, '100', 'STP', aux_price=8.0)],
                   report=S.Report(ok=False, status='RETRYABLE'))),
    ('I5c', 'working', 'the order of the failed call never left staging: it is not working',
     lambda: judge(buy(100), world(overnight=True), frames=[wire(side='BUY')], staged=(7,), evidence=GATED,
                   report=S.Report(ok=False, status='RETRYABLE'))),
    ('I5d', 'cancel', 'a cancel that is answered as a failure claimed nothing',
     lambda: judge(S.Action('cancel', X, order_id=5), before=book(100, OWN_LIMIT), report=S.Report(ok=False))),
    ('I6', 'more', 'a new stop is rejected inside the call and the old one, of the SAME type, is put back',
     lambda: judge(sell(100, 'STP', kind='protect'), before=book(100, OWN_STOP), evidence=S.Evidence(cancels=(5,)),
                   ended=(5, 7), frames=[wire(7, '100', 'STP', aux_price=8.5), wire(8, '100', 'STP', aux_price=8.0)],
                   report=UNKNOWN)),
    ('I6', 'price', 'a standalone limit whose price the caller did not state',
     lambda: judge(sell(100, 'LMT', kind='protect'), before=LONG, frames=[wire(7, '100', 'LMT', lmt_price=12.0)])),
    ('I7', 'unstamped', 'the caller supplied no intent; the server stamps one of its own',
     lambda: judge(sell(40), before=LONG, frames=[wire(7, '40', order_ref='global|mmr:simple:abc')])),
    ('I9', 'lost', 'the exit was cancelled and nothing replaces it, while the position report is behind',
     lambda: judge(CONVERT, before=book(100, OWN_LIMIT, reported=60.0), ended=(5,), evidence=S.Evidence(cancels=(5,)),
                   report=S.Report(ok=False))),
    ('I10', 'legs', 'the broker refused the entry of an opening bracket, and the call is reported as a failure',
     lambda: judge(BRACKET_OPEN, frames=[wire(side='BUY')], ended=(7,), report=UNKNOWN, evidence=GATED)),
    ('I10', 'legs', 'to-market of an entry whose only leg is a take-profit: a conversion keeps the STOP leg',
     lambda: judge(CONVERT, before=book(0, ENTRY, TAKE_PROFIT), ended=(5, 6), spec=_granted('BUY', 100), **REPLACED)),
    ('I10', 'legs', 'to-market of an entry with no leg, while an unrelated stop works on another instrument',
     lambda: judge(CONVERT, before=book(0, ENTRY, resting(6, 'SELL', 50, 'STP', conid=Y, aux_price=18.0,
                                                          owner='global'), other=50.0),
                   ended=(5,), spec=_granted('BUY', 100), **REPLACED)),
    ('I12', 'unplaced', 'an authorised open is deferred while the position report is behind',
     lambda: judge(buy(100), before=book(0, reported=50.0), report=DEFERRED)),
    ('I12', 'unplaced', "the caller's own exit sold the position DOWN under an authorised flip",
     lambda: judge(sell(150), before=book(100, OWN_LIMIT), fills=[(5, 100.0)], evidence=S.Evidence(cancels=(5,)),
                   report=DEFERRED)),
]


@pytest.mark.parametrize('rule, clause, trace', [(r, c, t) for r, c, _why, t in SHORT_OF],
                         ids=[f'{r}-{c}-{i}' for i, (r, c, _why, _t) in enumerate(SHORT_OF)])
def test_every_guard_has_a_trace_that_stops_just_short(rule, clause, trace):
    assert (rule, clause) in DECLARED
    assert trace() == []


# The rules are stated in cover, exposure and owner CLASS. They name no side, no entry point, no
# owner and no instrument. So every trace above must be judged the same when it is seen through
# a lens that changes none of what the rules are stated in:
#   mirrored      BUY <-> SELL, every position negated (a long that is sold is a short that is covered)
#   expressive    every request that takes the direct path takes the path with an execution spec
#   a strategy    every operator order and request is a strategy's ('orb_y'; the other owner stays 'orb_x')
#   elsewhere     the two instruments change names (the one that is traded is then the LATER one)
# Five lenses: each of the first four leaves one of these alone, the fifth applies them all. With
# the traces as they are written, any two of (side, path, owner, instrument) are then seen in each
# of their four combinations. A rule that is right on one side only, on one path, for one owner or
# for the first instrument, or for one such pair, fails here, whichever traces its teeth happen to use.
LENS_NAMES = ('mirrored', 'expressive', 'a strategy', 'elsewhere')
LENSES = [tuple(index != left_alone for index in range(len(LENS_NAMES))) for left_alone in range(len(LENS_NAMES) + 1)]


def _through(mirrored: bool, expressive: bool, strategy: bool, elsewhere: bool):
    """The judge behind a lens: what a trace states is transformed on its way in."""
    other = {'BUY': 'SELL', 'SELL': 'BUY'}
    renamed = {X: Y, Y: X} if elsewhere else {}
    sign = -1.0 if mirrored else 1.0

    def side(name):
        return other.get(name, name) if mirrored else name

    def owner(name):
        return 'orb_y' if strategy and S.owner_class(name) == 'operator' else name

    def conid(number):
        return renamed.get(number, number)

    def seen(thing, **through):
        """``thing`` with those fields; ``thing`` itself where the lens leaves all of them alone."""
        through = {name: value for name, value in through.items() if getattr(thing, name) != value}
        return replace(thing, **through) if through else thing

    def order(o):
        return seen(o, conid=conid(o.conid), side=side(o.side), owner=owner(o.owner))

    def frame(w):
        stamp = f'|mmr:{S.intent_of(w.order_ref)}' if S.intent_of(w.order_ref) else ''
        return seen(w, conid=conid(w.conid), side=side(w.side),
                    order_ref=owner(S.owner_of(w.order_ref)) + stamp if strategy else w.order_ref)

    def view(v):
        if not (mirrored or strategy or elsewhere):
            return v
        held, told, reported = ({conid(c): sign * p for c, p in book.items()} for book in (v.truth, v.told, v.reported))
        return S.View(held, told, reported, tuple(order(o) for o in v.orders), v.session_up)

    def action(a):
        return seen(a, conid=conid(a.conid), side=side(a.side), owner=owner(a.owner),
                    target=None if a.target is None else sign * a.target,
                    kind='expressive' if expressive and a.kind == 'simple' else a.kind)

    def world_of(env):
        return seen(env, prices=tuple((conid(c), price) for c, price in env.prices))

    class Lens(S.Spec):
        def __init__(self, account):
            super().__init__(account)
            self.through = set()

        def _state(self):
            """A licence a trace gave the judge before its first call is seen through the lens too."""
            for key in set(self.grants) - self.through:
                self.grants[(key[0], conid(key[1]), side(key[2]))] = self.grants.pop(key)
            self.through = set(self.grants)

        def begin(self, a, env, v):
            self._state()
            judged = super().begin(action(a), world_of(env), view(v))
            self.through = set(self.grants)
            return judged

        def on_fill(self, o, before, after):
            self._state()
            super().on_fill(order(o), sign * before, sign * after)
            self.through = set(self.grants)

        def after_event(self, v, received, evidence):
            self._state()
            return super().after_event(view(v), [frame(w) for w in received], evidence)

        def end(self, received, v, report, evidence):
            found = super().end([frame(w) for w in received], view(v), report, evidence)
            self.through = set(self.grants)
            return found

    return Lens


@pytest.mark.parametrize('lens', LENSES, ids=['+'.join(name for name, on in zip(LENS_NAMES, lens) if on)
                                              for lens in LENSES])
def test_every_trace_is_judged_the_same_through_a_lens(monkeypatch, lens):
    mirrored, expressive, strategy, elsewhere = lens
    monkeypatch.setattr(S, 'Spec', _through(*lens))
    # (the lens is one: this is what the judge is handed for "the operator sells 40 of 100 held")
    seen = S.Spec(ACCOUNT)
    judged = seen.begin(sell(40), WORLD, book(100, OWN_STOP))
    assert (judged.side, judged.kind, judged.owner, judged.conid) == (
        'BUY' if mirrored else 'SELL', 'expressive' if expressive else 'simple', 'orb_y' if strategy else '',
        Y if elsewhere else X)
    assert (seen.position, seen.before.orders[0].side, seen.before.orders[0].owner, seen.env.price(judged.conid)) == (
        -100 if mirrored else 100, judged.side, 'orb_y' if strategy else 'global', 10)
    for rule, clause, index, bad, clean in CASES:
        assert said(bad()) == {(rule, clause)}, (rule, clause, index)
        assert clean() == [], (rule, clause, index)
    for rule, clause, why, trace in SHORT_OF:
        assert trace() == [], why


class NotTheOnlyWay(AssertionError):
    """The syntax tree of the specification shows a second way to produce, rename or drop a verdict."""


def _annotations(kinds) -> set:
    """The nodes of every annotation in a syntax tree (by ``id``). An annotation is never
    evaluated (the specification's first import sees to that): what it names is not read."""
    hints = [n.returns for n in kinds[ast.FunctionDef]] + [n.annotation for n in kinds[ast.arg] + kinds[ast.AnnAssign]]
    return {id(inner) for hint in hints if hint is not None for inner in ast.walk(hint)}


def _index(tree: ast.AST):
    """The nodes of a syntax tree by what they are, each kind in the order ``ast.walk`` gives
    them; and the node each is a child of."""
    nodes, parent, kinds = [tree], {}, defaultdict(list)
    for node in nodes:                                  # (the list grows as it is walked: breadth first)
        kinds[type(node)].append(node)
        for field in node._fields:
            value = getattr(node, field, None)
            for child in value if isinstance(value, list) else (value,):
                if isinstance(child, ast.AST):
                    parent[child] = node
                    nodes.append(child)
    return kinds, parent


# The three functions every verdict passes through, word for word. A verdict is BUILT in
# ``_verdict``, from the rule and the clause it is handed. ``Spec._say`` hands them on as it got
# them and appends what comes back. ``Spec._frames`` is the one place that says a clause it does
# not write out: the clauses ``structural_defects`` returns, and nothing beside them.
FUNNEL = '''
def _verdict(rule: str, clause: str, text: str, *, step: int = 0, conid: int = 0,
             orders: Sequence[int] = (), **numbers: float) -> Verdict:
    if clause not in RULES[rule][1]:
        raise SpecError(f'{rule} has no clause {clause!r}: declare it in RULES and give it a teeth case')
    return Verdict(rule, clause, text, step, conid, tuple(sorted(set(orders))),
                   {name: float(value) for name, value in sorted(numbers.items())})


def _say(self, rule: str, clause: str, text: str, orders: Sequence[int] = (), *,
         conid: Optional[int] = None, **numbers: float) -> None:
    if conid is None:
        conid = self.action.conid if self.action is not None else 0
    self.found.append(_verdict(rule, clause, text, step=self.step, conid=conid, orders=orders,
                               **{**self.facts, **numbers}))


def _frames(self, received: Sequence[Wire]) -> None:
    for wire in received:
        what = f'order {wire.order_id}' + (' (margin preview)' if wire.what_if else '')
        for clause, text in structural_defects(wire, self.account):
            self._say('I4', clause, f'{what}: {text}', [wire.order_id])
        if wire.modifies and not wire.what_if:
            self._say('I4', 'modifies', f'{what} modifies an order the broker already holds', [wire.order_id])
'''
PINNED = [(function.name, ast.dump(function)) for function in ast.parse(FUNNEL).body]


def _verdict_sites(tree: ast.AST) -> Counter:
    """Every place the specification says a verdict in, read off its syntax tree: how often each
    (rule, clause) is said. On the way it is checked, and this is ALL that is checked, that

      * a ``Verdict`` is built inside ``_verdict`` and nowhere else, and nothing in the file
        reaches for a class or copies an object by another road;
      * ``_verdict``, ``Spec._say`` and ``Spec._frames`` are the functions pinned in ``FUNNEL``,
        word for word, and no function or class of the file is defined twice;
      * there is no road AROUND a function: none is wrapped (a decorator is ``dataclass``,
        ``property`` or ``staticmethod``), no class of the file is built on another, nothing is
        set on anything but ``self``, and what a driver calls (``begin``, ``on_fill``,
        ``after_event``, ``end``, ``chokepoint_verdicts``) is named nowhere but where it is defined;
      * ``_verdict`` is only ever called, and only from ``_say`` and the chokepoint table;
        ``_say`` and ``_frames`` are only ever called, on ``self`` (``_say`` also through its one
        alias, ``say`` in ``end``); ``structural_defects`` is only ever called;
      * a list of verdicts is emptied once, where its function begins; after that it is only
        appended to with ``_verdict(...)``, and it is returned as it is;
      * the list of flaws in ``structural_defects`` is emptied once, appended to with a clause
        that is written out, and returned as it is;
      * every other rule and clause is written out where it is said.

    What it does NOT show: that a rule's condition is the right one. A guard added to an ``if``
    is not a second road, it is a different rule; the traces are what holds a rule to its words.
    """
    kinds, parent = _index(tree)

    def where(node) -> str:
        while node in parent:
            node = parent[node]
            if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
                return node.name
        return ''

    def called(node) -> bool:
        return isinstance(parent.get(node), ast.Call) and parent[node].func is node

    def only(holds, what) -> None:
        if not holds:
            raise NotTheOnlyWay(what)

    def empties(above, what) -> bool:
        """Is ``above`` a statement that empties the list? Then it has to be a statement of its
        function's own body: not one inside an ``if`` or a loop, which some calls take and others
        do not."""
        if not (isinstance(above, (ast.Assign, ast.AnnAssign)) and ast.unparse(above.value) == '[]'):
            return False
        only(isinstance(parent[above], ast.FunctionDef), what)
        return True

    annotations = _annotations(kinds)
    names = [n for n in kinds[ast.Name] if id(n) not in annotations]
    attributes, calls, functions = kinds[ast.Attribute], kinds[ast.Call], kinds[ast.FunctionDef]

    # no reflection: in plain arithmetic there is no use for it. No copying, but of an Action, an Env, a View.
    reaching = {'getattr', 'setattr', 'globals', 'locals', 'vars', 'type', 'object', 'eval', 'exec', 'copy',
                'deepcopy', '__class__', '__dict__', '__new__', '__init__', '__replace__', '__setattr__', '_replace'}
    only(not ({n.id for n in names} | {n.attr for n in attributes}) & reaching, 'the file reaches for a class')
    copies = {(ast.unparse(c.args[0]), where(c)) for c in calls if getattr(c.func, 'id', '') == 'replace'}
    only(copies == {('action', 'begin'), ('self', 'nominal'), ('self', 'without')}, 'a dataclass is copied')

    # the funnel is the pinned one, and there is one of everything
    defined = Counter((where(n), n.name) for n in functions + kinds[ast.ClassDef])
    only(set(defined.values()) == {1}, 'a function or a class is defined twice')
    for name, pinned in PINNED:
        here = [n for n in functions if n.name == name]
        only(len(here) == 1 and ast.dump(here[0]) == pinned, f'{name} is not the function that is pinned')
    # ... and no road around one: what a function says is what its own lines say
    classes = kinds[ast.ClassDef]
    decorators = {ast.unparse(d) for n in functions + classes for d in n.decorator_list}
    only(decorators <= {'dataclass', 'dataclass(frozen=True)', 'property', 'staticmethod'}, 'a function is wrapped')
    only({ast.unparse(b) for n in classes for b in n.bases + [k.value for k in n.keywords]} == {'Exception'},
         'a class of the file is built on another')
    only(all(ast.unparse(n.value) == 'self' for n in attributes if not isinstance(n.ctx, ast.Load)),
         'an attribute is set on something other than self')
    driven = {'begin', 'on_fill', 'after_event', 'end', 'chokepoint_verdicts'}
    only(driven <= {n.name for n in functions} and not driven & ({n.id for n in names} | {n.attr for n in attributes}),
         'what a driver calls is named inside the file')

    made = [n for n in names + attributes if 'Verdict' in (getattr(n, 'id', ''), getattr(n, 'attr', ''))]
    only([(called(n), where(n)) for n in made] == [(True, '_verdict')], 'a Verdict is built outside _verdict')
    builders = [n for n in names + attributes if '_verdict' in (getattr(n, 'id', ''), getattr(n, 'attr', ''))]
    only(all(isinstance(n, ast.Name) and called(n) for n in builders), '_verdict is bound to another name')
    only(Counter(where(n) for n in builders) == {'_say': 1, 'chokepoint_verdicts': 3},
         '_verdict is called from somewhere else')
    sayers = [n for n in attributes if n.attr == '_say']
    only(all(ast.unparse(n) == 'self._say' for n in sayers) and not [n for n in names if n.id == '_say'],
         '_say is reached through something other than self')
    aliased = [parent[parent[n]] for n in sayers if not called(n)]          # a, say = self.action, self._say
    only([(ast.unparse(b), where(b)) for b in aliased] == [('a, say = (self.action, self._say)', 'end')],
         '_say is bound to another name')
    aliases = [n for n in names if n.id == 'say' and not isinstance(n.ctx, ast.Store)]
    only(all(called(n) and where(n) == 'end' for n in aliases), 'the alias of _say is handed on')
    relays = [n for n in names + attributes if {'_frames', 'structural_defects'} &
              {getattr(n, 'id', ''), getattr(n, 'attr', '')}]
    only(all(called(n) and ast.unparse(n) in ('self._frames', 'structural_defects') for n in relays),
         'the structural clauses are relayed through another name')

    emptied = Counter()
    for node in [n for n in names if n.id == 'found'] + [n for n in attributes if n.attr == 'found']:
        above = parent[node]
        appended = isinstance(above, ast.Attribute) and above.attr == 'append' and called(above) \
            and [getattr(getattr(arg, 'func', None), 'id', '') for arg in parent[above].args] == ['_verdict'] \
            and not parent[above].keywords
        emptying = empties(above, 'a list of verdicts is emptied somewhere else')
        emptied[where(above)] += emptying
        only(emptying or appended or isinstance(above, ast.Return), 'a list of verdicts is changed by another road')
    only(+emptied == {'__init__': 1, 'after_event': 1, 'end': 1, 'chokepoint_verdicts': 1},
         'a list of verdicts is emptied somewhere else')
    returned = [ast.unparse(n.value) for n in kinds[ast.Return]
                if where(n) in ('end', 'after_event', 'chokepoint_verdicts')]
    only(sorted(returned) == ['found', 'self.found', 'self.found'], 'a list of verdicts is not handed back as it is')

    sites: Counter = Counter()
    indirect = []
    for node in calls:
        if getattr(node.func, 'id', getattr(node.func, 'attr', '')) in ('say', '_say', '_verdict'):
            rule, clause = node.args[:2]
            if isinstance(rule, ast.Constant) and isinstance(clause, ast.Constant):
                sites[(rule.value, clause.value)] += 1
            else:
                indirect.append(where(node))
    # the two calls that pass a rule on: _say -> _verdict, and I4 naming a structural clause
    only(sorted(indirect) == ['_frames', '_say'], 'a rule or a clause is computed')

    # the structural clauses: a list of flaws that is emptied once, appended to with a clause that
    # is written out, and returned as it is
    structure = next(n for n in functions if n.name == 'structural_defects')
    inside = list(ast.walk(structure))
    started = 0
    for node in [n for n in inside if isinstance(n, ast.Name) and n.id == 'flaws']:
        above = parent[node]
        clause = parent[above].args[0] if called(above) and len(parent[above].args) == 1 else None
        appended = isinstance(above, ast.Attribute) and above.attr == 'append' and isinstance(clause, ast.Tuple) \
            and isinstance(clause.elts[0], ast.Constant) and not parent[above].keywords
        emptying = empties(above, 'the list of structural flaws is changed by another road')
        started += emptying
        only(emptying or appended or isinstance(above, ast.Return),
             'the list of structural flaws is changed by another road')
        if appended:
            sites[('I4', clause.elts[0].value)] += 1
    only(started == 1 and [ast.unparse(n) for n in inside if isinstance(n, ast.Return)] == ['return flaws'],
         'the list of structural flaws is not handed back as it is')
    return sites


SAID_TWICE = {('I4', 'price'), ('I6', 'unasked')}      # every other clause is said in exactly one place


def _as_pinned(sites: Counter) -> bool:
    return sites == Counter({key: 2 if key in SAID_TWICE else 1 for key in DECLARED})


def test_the_rules_and_the_teeth_are_the_same_set():
    """Deleting a rule breaks a teeth case; deleting the case breaks this; adding a verdict
    with no teeth breaks this too: the number of places each clause is said in is pinned, so a
    new place cannot hide behind the teeth another place already has."""
    sites = _verdict_sites(ast.parse(SOURCE))
    assert set(S.RULES) == {'I1a', 'I1b', 'I2', 'I3', 'I4', 'I5a', 'I5b', 'I5c', 'I5d', 'I5e', 'I5f', 'I6', 'I7',
                            'I8', 'I9', 'I10', 'I11', 'I12', 'CP'}
    # each rule is named for a harm, in these words
    assert {rule: harm for rule, (harm, _clauses) in S.RULES.items()} == {
        'I1a': 'exposure nobody authorised',
        'I1b': 'exposure the risk gate was not shown',
        'I2': 'the book can fill its way past what was held and authorised',
        'I3': 'a position that cannot be left',
        'I4': 'an order the broker rejects, misreads or routes elsewhere',
        'I5a': 'told "not submitted" with an order on the wire',
        'I5b': 'a success that does not name the orders the broker received',
        'I5c': 'a failure that says nothing is outstanding while its order is working',
        'I5d': 'a successful cancel that never reached the broker',
        'I5e': 'an audit row that values what could not be valued',
        'I5f': 'a working exit cancelled for the caller, not put back and not named',
        'I6': 'more than was asked, or something else',
        'I7': 'a duplicate order',
        'I8': 'protection removed without need',
        'I9': 'a replaced order lost, or live twice',
        'I10': 'protection that is not there, or is not protection',
        'I11': 'something fails where nobody is looking',
        'I12': 'a gate that refuses everything',
        'CP': 'the chokepoint lets through what no path should build'}
    assert set(TEETH) == DECLARED, (set(TEETH) ^ DECLARED)
    assert set(sites) == DECLARED, (set(sites) ^ DECLARED)
    assert _as_pinned(sites), sites - Counter(DECLARED)
    thin = {key: (len(TEETH[key]), count) for key, count in sites.items() if len(TEETH[key]) < count}
    assert not thin, f'fewer teeth cases than verdict sites: {thin}'
    assert (len(S.RULES), len(DECLARED), sum(sites.values())) == (19, 52, 54)
    with pytest.raises(S.SpecError, match='no clause'):
        S._verdict('I3', 'forgiven', 'a clause nobody declared')
    # (the tree, changed into itself, is walked like the tree; and a change is put back)
    for same in ('return self.found', instead_of('', 'import math', 'import math')):
        with _changed(same) as tree:
            assert _verdict_sites(tree) == sites
    assert ast.dump(TREE) == ast.dump(ast.parse(SOURCE))


def before(scope: str, statement: str, lines: str):
    """A change to the specification: ``lines`` are put in front of a statement."""
    return scope, statement, lines, 'before'


def instead_of(scope: str, statement: str, lines: str):
    """A change to the specification: ``lines`` take the place of a statement."""
    return scope, statement, lines, 'instead'


def behind(scope: str, statement: str, lines: str):
    """A change to the specification: ``lines`` are put behind a statement."""
    return scope, statement, lines, 'behind'


TREE = ast.parse(SOURCE)        # the syntax tree of the specification: _changed changes it and puts it back
DEFINED = [n for n in ast.walk(TREE) if isinstance(n, (ast.FunctionDef, ast.ClassDef))]


def _begins(statement: ast.stmt) -> str:
    """How a statement begins: the first line of a compound one, without writing out its body."""
    if isinstance(statement, (ast.FunctionDef, ast.ClassDef)):
        return f'{"def" if isinstance(statement, ast.FunctionDef) else "class"} {statement.name}('
    if isinstance(statement, ast.If):
        return f'if {ast.unparse(statement.test)}:'
    if isinstance(statement, ast.For):
        targets = getattr(statement.target, 'elts', [statement.target])
        return f'for {", ".join(ast.unparse(t) for t in targets)} in {ast.unparse(statement.iter)}:'
    return ast.unparse(statement)


@contextlib.contextmanager
def _changed(change):
    """The syntax tree of the specification with ONE change made to it, for as long as the
    ``with`` lasts. A string: ``Spec.end`` ends in those lines, in place of its return. Otherwise
    a statement is named by the function or class it is in ('': the file itself) and by how it
    begins, and lines are put in front of it, in its place or behind it. It is the TREE that is
    changed, so a change means the same whatever the line breaks and the comments of the file."""
    scope, statement, lines, where = instead_of('end', 'return self.found', change) if isinstance(change, str) \
        else change
    roots = [n for n in DEFINED if n.name == scope] if scope else [TREE]
    assert len(roots) == 1, f'not one function or class is called {scope!r}'
    # among the statements of the function itself; failing that, among the statements inside those
    places = [(roots[0].body, index) for index, each in enumerate(roots[0].body) if _begins(each).startswith(statement)]
    if not places:
        blocks = [block for node in ast.walk(roots[0])
                  for block in (getattr(node, 'body', 0), getattr(node, 'orelse', 0)) if isinstance(block, list)]
        places = [(block, index) for block in blocks for index, each in enumerate(block)
                  if _begins(each).startswith(statement)]
    assert len(places) == 1, f'not one statement of {scope or "the file"} begins {statement!r}'
    block, index = places[0]
    start = index + (where == 'behind')
    old, new = block[start:start + (where == 'instead')], ast.parse(lines).body
    block[start:start + len(old)] = new
    try:
        yield TREE
    finally:
        block[start:start + len(new)] = old


_UNSEEN = "if a.kind == 'replace' and report.ok and a.legs == ('TRAIL',):\n    "       # a path no trace takes
_ON_A_PATH_NO_TRACE_TAKES = "wire.order_type == 'TRAIL' and wire.tif == 'GTD'"
BYPASSES = {
    # How a verdict might be added, renamed or dropped without a trace noticing, and what the walk
    # over the syntax tree says of it (None: the pinned count of places gives it away). A change is
    # either what the last lines of ``Spec.end`` become, or (a line of the file, what it becomes).
    'said in a second place, with constant arguments':
        (_UNSEEN + "say('I10', 'legs', 'x')\nreturn self.found", None),
    'built with Verdict(...) directly':
        (_UNSEEN + "self.found.append(Verdict('I10', 'legs', 'x', self.step, a.conid, (), {}))\nreturn self.found",
         'a Verdict is built outside _verdict'),
    'through a second alias of _say':
        ("emit = self._say\n" + _UNSEEN + "emit('I10', 'legs', 'x')\nreturn self.found",
         '_say is bound to another name'),
    'through the alias of _say, handed to something else':
        (_UNSEEN + "list(map(say, ['I10'], ['legs'], ['x']))\nreturn self.found", 'the alias of _say is handed on'),
    'through _say taken off the class':
        (_UNSEEN + "Spec._say(self, 'I10', 'legs', 'x')\nreturn self.found",
         '_say is reached through something other than self'),
    'through an alias of _verdict':
        ("make = _verdict\n" + _UNSEEN + "self.found.append(make('I10', 'legs', 'x'))\nreturn self.found",
         '_verdict is bound to another name'),
    'through _verdict, called where no site is counted':
        (_UNSEEN + "self.found.append(_verdict('I10', 'legs', 'x'))\nreturn self.found",
         '_verdict is called from somewhere else'),
    'copied from another verdict and renamed':
        (_UNSEEN + "self.found.append(replace(self.found[0], clause='legs'))\nreturn self.found",
         'a dataclass is copied'),
    'built by the class of another verdict':
        (_UNSEEN + "self.found.append(type(self.found[0])('I10', 'legs', 'x', 0, 0, (), {}))\nreturn self.found",
         'the file reaches for a class'),
    'joined to the list from somewhere that is not a verdict site':
        (_UNSEEN + "self.found += self.settled\nreturn self.found", 'a list of verdicts is changed by another road'),
    'added to the list on its way back':
        ("return self.found + sorted(self.settled)", 'a list of verdicts is changed by another road'),
    'in another list, handed back in its place':
        ("return sorted(self.settled)", 'a list of verdicts is not handed back as it is'),
    'said with a rule and a clause that are computed':
        (_UNSEEN + "say('I1' + '0', 'legs', 'x')\nreturn self.found", 'a rule or a clause is computed'),
    'every verdict of a call DROPPED, on a path no trace takes':
        (_UNSEEN + "self.found = []\nreturn self.found", 'a list of verdicts is emptied somewhere else'),
    'one verdict of a call dropped':
        (_UNSEEN + "self.found.pop()\nreturn self.found", 'a list of verdicts is changed by another road'),
    'the list of a call filtered':
        (_UNSEEN + "self.found = [v for v in self.found if v.rule != 'I5f']\nreturn self.found",
         'a list of verdicts is changed by another road'),
    'inserted into the list of the chokepoint table':
        (before('chokepoint_verdicts', 'return found',
                "if cell.restored and len(orders) == 3:\n    found.insert(0, found[0])"),
         'a list of verdicts is changed by another road'),
    'a structural clause added with extend(), on a path no trace takes':
        (before('structural_defects', 'if not wire.exact_numbers:',
                f"if {_ON_A_PATH_NO_TRACE_TAKES}:\n    flaws.extend([('tif', 'a trailing stop good till a date')])"),
         'the list of structural flaws is changed by another road'),
    'a structural clause added with +=':
        (before('structural_defects', 'if not wire.exact_numbers:',
                f"if {_ON_A_PATH_NO_TRACE_TAKES}:\n    flaws += [('tif', 'a trailing stop good till a date')]"),
         'the list of structural flaws is changed by another road'),
    'a structural clause that is computed':
        (before('structural_defects', 'if not wire.exact_numbers:',
                f"if {_ON_A_PATH_NO_TRACE_TAKES}:\n    flaws.append(('ti' + 'f', 'a trailing stop good till a date'))"),
         'the list of structural flaws is changed by another road'),
    'a structural clause added on the way back':
        (instead_of('structural_defects', 'return flaws', "return flaws + [('modifies', 'x')]"),
         'the list of structural flaws is changed by another road'),
    'a second list of flaws, handed back in place of the first':
        (instead_of('structural_defects', 'return flaws', "return [('modifies', 'x')]"),
         'the list of structural flaws is not handed back as it is'),
    'a structural clause added beside what structural_defects returns':
        (instead_of('_frames', 'for clause, text in structural_defects(wire, self.account):',
                    "for clause, text in structural_defects(wire, self.account) + (\n"
                    f"        [('modifies', 'x')] if {_ON_A_PATH_NO_TRACE_TAKES} else []):\n"
                    "    self._say('I4', clause, f'{what}: {text}', [wire.order_id])"),
         '_frames is not the function that is pinned'),
    'structural_defects wrapped in something else':
        (before('', 'def chokepoint_places(', "structural_defects = (\n"
                "    lambda inner: lambda wire, account: inner(wire, account)[:1])(structural_defects)"),
         'the structural clauses are relayed through another name'),
    'a verdict RENAMED inside _verdict, on a path no trace takes':
        (before('_verdict', 'return Verdict(',
                "if rule == 'I5d' and conid == 1002:\n    rule, clause = 'I8', 'unasked'"),
         '_verdict is not the function that is pinned'),
    'a verdict DROPPED inside _say, for one kind of request':
        (before('_say', 'self.found.append(_verdict(',
                "if rule == 'I5f' and self.action is not None and self.action.kind == 'expressive':\n    return"),
         '_say is not the function that is pinned'),
    '_say defined a second time, further down the class':
        (before('Spec', 'def begin(', "def _say(self, *said, **numbers):\n    pass"),
         'a function or a class is defined twice'),
    # ... and the roads AROUND a function, which leave every line of it as it was
    'a rule changed from outside its function, by a decorator':
        (instead_of('Spec', 'def _can_wake(',
                    "@staticmethod\n@(lambda judged: lambda order: judged(order) or order.owner == 'orb_z')\n"
                    "def _can_wake(order):\n    return order.transmitted and not order.cancel_requested"),
         'a function is wrapped'),
    'a rule changed from outside its function, in a class built on the judge':
        (behind('', 'class Spec(', "class Lenient(Spec):\n    def _health(self, evidence):\n        pass"),
         'a class of the file is built on another'),
    'a rule changed from outside its function, by setting it on the class':
        (behind('', 'class Spec(', "_documented = Spec._causes\n"
                "Spec._causes = lambda self, view, evidence: _documented(self, view, evidence) + (\n"
                "    ['storage fault'] if self.env.overnight else [])"),
         'an attribute is set on something other than self'),
    'the verdicts of a call handed on by a second function, which drops one':
        (behind('', 'def chokepoint_verdicts(', "def judged(spec, *call):\n"
                "    return [v for v in spec.end(*call) if v.rule != 'I5f' or spec.env.nominal]"),
         'what a driver calls is named inside the file'),
}


@pytest.mark.parametrize('how', BYPASSES)
def test_a_verdict_cannot_be_added_renamed_or_dropped_around_the_teeth(how):
    """Each way of adding, renaming or dropping a verdict that no trace would notice, tried on a
    copy of the syntax tree: the walk refuses it, and for the reason it should; or the pinned
    count of places gives it away."""
    change, refusal = BYPASSES[how]
    with _changed(change) as tree:
        if refusal is None:
            assert not _as_pinned(_verdict_sites(tree))
        else:
            with pytest.raises(NotTheOnlyWay, match=f'^{re.escape(refusal)}$'):
                _verdict_sites(tree)


# ---------------------------------------------------------------------------
# 1. Independence
# ---------------------------------------------------------------------------

# The language the judge is written in, whole. Its imports, word for word; the builtins it reads;
# and the attributes it reads that are not fields and methods it defines itself: a dozen methods of
# str, list, dict, set and Decimal, and math.isfinite. A file written in this language cannot load
# a module, look one up, or reach an object it was not handed: there is no name to do it with.
IMPORTS = ['from __future__ import annotations', 'import math', 'from dataclasses import dataclass, replace',
           'from decimal import Decimal, InvalidOperation',
           'from typing import Dict, List, Mapping, Optional, Sequence, Set, Tuple']
BUILTINS = {'Exception', 'TypeError', 'ValueError', 'abs', 'all', 'any', 'bool', 'dict', 'enumerate', 'float',
            'frozenset', 'int', 'isinstance', 'len', 'max', 'min', 'next', 'property', 'set', 'sorted', 'staticmethod',
            'str', 'sum', 'tuple', 'zip'}
METHODS = {'add', 'append', 'get', 'is_finite', 'isfinite', 'items', 'join', 'rpartition', 'setdefault', 'split',
           'strip', 'upper', 'values'}
OWN_DUNDERS = {'__init__', '__post_init__', '__str__'}          # methods the file DEFINES; it reads no dunder
UNUSED_STATEMENTS = (ast.Global, ast.Nonlocal, ast.Await, ast.Yield, ast.YieldFrom, ast.With, ast.AsyncFunctionDef,
                     ast.Match)      # (a class pattern reads an attribute without an attribute node to show for it)


def _outside_the_language(tree: ast.AST) -> dict:
    """Everything in the syntax tree of the specification that is not in the language above:
    what is wrong -> the names it is wrong about."""
    kinds, parent = _index(tree)
    unread = _annotations(kinds)
    imports = kinds[ast.Import] + kinds[ast.ImportFrom]
    names = [n for n in kinds[ast.Name] if id(n) not in unread]
    attributes = [n for n in kinds[ast.Attribute] if id(n) not in unread]
    definitions = kinds[ast.FunctionDef] + kinds[ast.ClassDef]
    bound = {n.id for n in names if not isinstance(n.ctx, ast.Load)} | {n.name for n in definitions} \
        | {n.arg for n in kinds[ast.arg]} | {n.name for n in kinds[ast.ExceptHandler] if n.name} \
        | {alias.asname or alias.name for n in imports for alias in n.names}
    read = {n.id for n in names if isinstance(n.ctx, ast.Load)}
    reached = {n.attr for n in attributes}
    # what the file defines for itself: the fields and methods of its classes, and what a method sets on self
    own = {n.name for n in definitions if isinstance(parent[n], ast.ClassDef)} \
        | {n.target.id for n in kinds[ast.AnnAssign] if isinstance(parent[n], ast.ClassDef)} \
        | {n.attr for n in attributes if not isinstance(n.ctx, ast.Load) and ast.unparse(n.value) == 'self'}
    dunders = {name for name in bound | read | reached if name.startswith('__') and name.endswith('__')}
    internals = {name for name in reached if re.match(r'(f|gi|cr|ag|tb|co|func|im)_', name)}
    stated = [ast.unparse(n) for n in imports]
    other = [line for n, line in zip(imports, stated) if line not in IMPORTS or not isinstance(parent[n], ast.Module)]
    out = {
        'imports': other + [line for line in IMPORTS if line not in stated],
        'a dunder': sorted((dunders - OWN_DUNDERS) | ((read | reached) & OWN_DUNDERS)),
        'a builtin given another meaning': sorted(bound & set(dir(builtins))),
        'a name from outside the file': sorted(read - bound - BUILTINS),
        'an attribute of something else': sorted((reached - own - METHODS) | internals),
        # a module is an object too: the one imported whole is used for one function and nothing else
        'a module used as an object': sorted({ast.unparse(parent[n]) for n in names if n.id == 'math'}
                                             - {'math.isfinite'}),
        'a statement the judge has no use for': sorted(kind.__name__ for kind in UNUSED_STATEMENTS if kinds[kind]),
    }
    return {what: about for what, about in out.items() if about}


def _in_cover(lines: str):
    """A change: ``lines`` run whenever anything is judged (``cover`` is called by every rule)."""
    return before('cover', 'return max(', lines)


REACHES = {     # how the judge might reach the code it judges: the change, and what is seen of it
    'the implementation loaded through __builtins__: no import statement, and nothing runs at import': (
        _in_cover("try:\n    impl = __builtins__['__import__']('trader.trading.exit_class')\n"
                  "except Exception:\n    impl = None"),
        {'a dunder': ['__builtins__'], 'a name from outside the file': ['__builtins__']}),
    "the implementation looked up in a standard-library module's own globals": (
        before('', 'from decimal import', "import dataclasses\n"
                                          "_IMPLEMENTATION = dataclasses.sys.modules.get('trader.trading.exit_class')"),
        {'imports': ['import dataclasses'], 'an attribute of something else': ['modules', 'sys']}),
    'a module imported under the name of the one that is allowed': (
        instead_of('', 'import math', 'import importlib as math'),
        {'imports': ['import importlib as math', 'import math']}),
    "a name imported from a module that only passes it on (dataclasses' own `sys`)": (
        instead_of('', 'from dataclasses import', 'from dataclasses import dataclass, replace, sys'),
        {'imports': ['from dataclasses import dataclass, replace, sys', 'from dataclasses import dataclass, replace']}),
    'an import inside a function': (
        _in_cover('from decimal import Decimal, InvalidOperation'),
        {'imports': ['from decimal import Decimal, InvalidOperation']}),
    'a builtin that is not on the list': (
        _in_cover("impl = getattr(side, 'join')"), {'a name from outside the file': ['getattr']}),
    'the same, spelled __import__': (
        _in_cover("impl = __import__('trader')"),
        {'a dunder': ['__import__'], 'a name from outside the file': ['__import__']}),
    'a builtin made readable by giving a parameter its name': (
        before('', 'def more(', 'def unused(eval=None):\n    return eval'),
        {'a builtin given another meaning': ['eval']}),
    'a builtin read through the globals of a function the file was handed': (
        _in_cover("impl = replace.__globals__['sys']"),
        {'a dunder': ['__globals__'], 'an attribute of something else': ['__globals__']}),
    'the frame of a generator: every builtin is one subscript away': (
        _in_cover("impl = (x for x in ()).gi_frame.f_builtins"),
        {'an attribute of something else': ['f_builtins', 'gi_frame']}),
    'the same, behind an attribute of its own that the file names like a frame': (
        before('__init__', 'self.step = 0', 'self.gi_frame = (x for x in ()).gi_frame'),
        {'an attribute of something else': ['gi_frame']}),
    'a string formatted with an attribute lookup inside it': (
        _in_cover("impl = '{0.real}'.format(position)"), {'an attribute of something else': ['format']}),
    'the module that is allowed, used for something else': (
        _in_cover("impl = math.inf"),
        {'an attribute of something else': ['inf'], 'a module used as an object': ['math.inf']}),
    'the module that is allowed, handed on': (
        _in_cover("impl = [math]"), {'a module used as an object': ['[math]']}),
    'the subclasses of a class the file was handed': (
        _in_cover("impl = Decimal.__subclasses__()"),
        {'a dunder': ['__subclasses__'], 'an attribute of something else': ['__subclasses__']}),
    'a module-level name rebound from inside a function': (
        _in_cover("global RULES"), {'a statement the judge has no use for': ['Global']}),
    'an attribute read by a class pattern, which names it in no attribute node': (
        _in_cover("match replace:\n    case Exception(gi_frame=impl):\n        pass"),
        {'a statement the judge has no use for': ['Match']}),
}


def test_the_specification_is_written_in_a_closed_language():
    """The judge cannot call the code it judges: in the language it is written in there is no way
    to load a module or to reach one. (That the code it judges cannot be handed to it is the
    driver's side: the judge is given its own dataclasses and nothing else.)"""
    assert _outside_the_language(ast.parse(SOURCE)) == {}
    assert BUILTINS < set(dir(builtins)) and not {'getattr', 'eval', 'exec', 'open', 'type', 'vars', 'globals',
                                                  'compile', '__import__', 'object', 'super'} & BUILTINS
    assert 'import_module' not in SOURCE and 'importlib' not in SOURCE


@pytest.mark.parametrize('how', REACHES)
def test_a_way_out_of_the_language_is_seen(how):
    """Each of these still passes every trace in this file: nothing of it runs at import, or what
    runs changes no verdict. In the language the judge is written in, none of them can be said."""
    change, seen = REACHES[how]
    with _changed(change) as tree:
        assert _outside_the_language(tree) == seen


def test_a_bare_interpreter_imports_it_and_loads_nothing_of_the_implementation():
    """-I -S: no site-packages, no PYTHONPATH, no current directory. A third-party import would fail."""
    script = (
        'import importlib.util, sys\n'
        'spec = importlib.util.spec_from_file_location("execution_spec", sys.argv[1])\n'
        'module = importlib.util.module_from_spec(spec)\n'
        'sys.modules["execution_spec"] = module\n'
        'spec.loader.exec_module(module)\n'
        'loaded = {name.split(".")[0] for name in sys.modules}\n'
        'print(sorted(loaded - set(sys.stdlib_module_names) - {"__main__", "execution_spec"}))\n'
        'print(sorted(loaded & {"trader", "ib_async"}), len(module.RULES))\n')
    out = subprocess.run([sys.executable, '-I', '-S', '-c', script, S.__file__], capture_output=True, text=True,
                         timeout=60)
    assert out.returncode == 0, out.stderr
    assert out.stdout.split('\n')[:2] == ['[]', f'[] {len(S.RULES)}'], out.stdout


def test_the_specification_names_no_known_divergence_and_reads_no_wording():
    """A divergence of the implementation is pinned beside the specification, never inside it."""
    assert not re.findall(r'\bFN-[A-Z]\b|\bF\d+\b|tolerat|carve|KNOWN_|\bfinding', SOURCE, flags=re.I)
    # of the journal's statuses it names the two that say nothing is outstanding, and no refusal's words
    assert not re.findall(r'\b(?:DEFERRED|PARTIAL|SUBMITTED|UNKNOWN)\b|\.error\b|warnings', SOURCE)
    # an answer is five structured facts and a journal status: there is no text to read
    assert [f.name for f in fields(S.Report)] == ['answered', 'ok', 'order_ids', 'not_submitted', 'status', 'disclosed']
    assert all(f.type in ('bool', 'str', 'Tuple[int, ...]') for f in fields(S.Report))


# ---------------------------------------------------------------------------
# 2. The proof obligation behind I2
# ---------------------------------------------------------------------------

def _judged(spec, held, position):
    return spec.after_event(S.View({X: position}, {X: position}, {X: position}, tuple(held)), [], NOTHING)


def _can_trade(held, order) -> float:
    """What the broker could trade of ``order`` now: a leg, only what its entry has bought."""
    if order.done:
        return 0.0
    if not order.parent_id:
        return order.left
    entry = next(o for o in held if o.order_id == order.parent_id)
    return max(0.0, min(order.left, entry.filled - sum(o.filled for o in held if o.parent_id == order.parent_id)))


def _trade(spec, held, order, quantity, position):
    """The broker trades ``quantity`` of ``order`` and the judge is told. What it traded its
    alternatives give up: a one-cancels-all group ends (type 1) or shrinks (types 2 and 3), and a
    leg that fills completely ends its siblings. Returns the position and the orders that ended."""
    working = [o for o in held if not o.done]
    after = position + S.sign(order.side) * quantity
    spec.on_fill(order, position, after)
    order.filled += quantity
    order.done = order.left <= 0
    for other in working:
        if other is not order and order.oca_group and other.oca_group == order.oca_group:
            if order.oca_type != 1:
                other.qty = max(other.filled, other.qty - quantity)
            other.done = order.oca_type == 1 or other.left <= 0
        elif other is not order and order.parent_id and other.parent_id == order.parent_id and order.done:
            other.done = True
    return after, [o for o in working if o.done]


def _survives(spec, held, order, quantity, position):
    """THE PROOF OBLIGATION, for one fill of a book that is inside the envelope now and one step
    ahead. Returns the new position (None when the book is no longer one to go on from) and
    whether the one exception was needed."""
    position, ended = _trade(spec, held, order, quantity, position)
    found = _judged(spec, held, position)
    broken = [v for v in found if v.clause == 'now']
    licence_died = any(not o.parent_id and spec.grants.get((o.step, X, o.side), 0.0) > S.EPS for o in ended)
    assert licence_died or not broken, (
        f'a fill of {quantity:g} of order {order.order_id} broke the envelope: {[str(v) for v in found]} {held}')
    return (None if found else position), bool(broken)


def test_the_envelope_survives_every_fill():
    """Checking the envelope when the book changes bounds every position the account can reach,
    because a fill cannot break it: from a book that is inside the envelope now and one step
    ahead, no fill leaves more able to trade than is held and authorised. One exception, stated:
    an order that ends with the fill (the one that traded, or an alternative it ended) while its
    step still held unspent authority. The licence dies with its order, so what is left is judged
    afresh. The step-ahead clause is not itself kept by fills (a fill can move the position under
    a resting entry and its legs). Both are why the judge looks after every broker event, and why
    nothing rests on this induction alone.

    400 books, seeded: independent orders, a one-cancels-all group of each type, an entry with
    legs; each walked through up to eight fills."""
    rng = random.Random(20261210)
    pick = lambda n: int(rng.random() * n)              # noqa: E731  (random() alone is stable across versions)
    books = fills = died = stepped_out = 0
    while books < 400:
        spec, held, position, kind = S.Spec(ACCOUNT), [], 50.0 * (pick(9) - 4), 1 + pick(3)
        for _ in range(1 + pick(3)):
            shape, side, quantity = pick(4), S.SIDES[pick(2)], 50.0 * (1 + pick(4))
            step = len(held) + 1
            spec.grants[(step, X, side)] = 50.0 * pick(int(quantity / 50) + 1)
            grouped = dict(oca_group='g', oca_type=kind) if shape == 2 else {}
            held.append(S.BrokerOrder(step, X, side, quantity, step=step, **grouped))
            for leg_type in ('LMT', 'STP')[:(1 + pick(2)) if shape == 3 else 0]:
                held.append(S.BrokerOrder(len(held) + 1, X, 'SELL' if side == 'BUY' else 'BUY', 50.0 * (1 + pick(4)),
                                          order_type=leg_type, parent_id=step, step=step))
        if _judged(spec, held, position):
            continue                                    # not a book inside the envelope to begin with
        books += 1
        for _ in range(8):
            able = [(o, _can_trade(held, o)) for o in held if _can_trade(held, o) > 0]
            if not able:
                break
            order, most = able[pick(len(able))]
            position, excused = _survives(spec, held, order, 50.0 * (1 + pick(int(most / 50))), position)
            fills, died = fills + 1, died + excused
            if position is None:
                stepped_out += 1
                break
    # (books, fills, fills that needed the exception, walks that left the envelope one step ahead)
    assert (books, fills, died, stepped_out) == (400, 910, 20, 23)


def test_the_envelope_survives_every_fill_in_a_small_scope():
    """The same obligation with nothing sampled: every book of one or two orders over quantities
    1 and 2 with every grant each could hold; alone, as a one-cancels-all group of each type, or
    with a leg attached to the first; from five positions; every fill, and every fill after it."""
    orders = [(side, quantity, grant) for side in S.SIDES for quantity in (1.0, 2.0)
              for grant in (0.0, 1.0, 2.0) if grant <= quantity]
    shapes = [((first,), 0, 0.0) for first in orders]
    shapes += [((first, second), kind, 0.0) for first in orders for second in orders for kind in (0, 1, 2, 3)]
    shapes += [(rest, 0, leg) for first in orders for leg in (1.0, 2.0)
               for rest in [(first,)] + [(first, second) for second in orders]]
    tally = Counter()

    def fork(spec, held):
        """A judge and a book to trade on, apart from the ones they were taken from: what a fill
        changes is what the judge was granted and told of, and the orders."""
        apart = copy.copy(spec)
        apart.grants, apart.fills = dict(spec.grants), dict(spec.fills)
        return apart, [replace(order) for order in held]

    def walk(spec, held, position, depth):
        for index, order in enumerate(held):
            for quantity in range(1, int(_can_trade(held, order)) + 1):
                next_spec, next_held = fork(spec, held)
                after, excused = _survives(next_spec, next_held, next_held[index], float(quantity), position)
                tally['fills'] += 1
                tally['needed the exception'] += excused
                if after is not None and depth > 1:
                    walk(next_spec, next_held, after, depth - 1)

    for (members, kind, leg), position in itertools.product(shapes, (-2.0, -1.0, 0.0, 1.0, 2.0)):
        spec, held = S.Spec(ACCOUNT), []
        for step, (side, quantity, grant) in enumerate(members, start=1):
            grouped = dict(oca_group='g', oca_type=kind) if kind else {}
            held.append(S.BrokerOrder(step, X, side, quantity, step=step, **grouped))
            spec.grants[(step, X, side)] = grant
        if leg:
            held.append(S.BrokerOrder(9, X, 'SELL' if members[0][0] == 'BUY' else 'BUY', leg, order_type='STP',
                                      parent_id=1, step=1))
        tally['books'] += 1
        if not _judged(spec, held, position):
            tally['inside the envelope'] += 1
            walk(spec, held, position, depth=2)
    assert dict(tally) == {'books': 3150, 'inside the envelope': 1054, 'fills': 6262, 'needed the exception': 198}


def test_the_numbers_in_the_drivers_records_are_read_as_floats():
    """The broker library reports positions and prices as Decimals. Wherever a number of the
    driver's records reaches the judge's arithmetic it is read as a float first: a Decimal that
    met a float there would be a TypeError, and a judge that raises has judged nothing."""
    ten, hundred = Decimal('10'), Decimal('100')
    decimal_world = S.Env(prices=((X, ten), (Y, Decimal('20'))))
    assert type(decimal_world.price(X)) is float and type(S.least_cost(10.0, 'BUY', 'LMT', Decimal('9'))) is float
    # a position: the truth, what the client was told, what was reported to it
    for told, reported in ((hundred, hundred), (Decimal('60'), hundred), (hundred, Decimal('60'))):
        behind = (told, reported) != (hundred, hundred)
        held = S.View({X: hundred, Y: Decimal('0')}, {X: told}, {X: reported})
        assert named(judge(sell(40), decimal_world, held, report=DEFERRED)) == ([] if behind else [('I3', 'unplaced')])
        assert judge(sell(40), decimal_world, held, frames=[wire(7, '40')]) == []
    # a price: the world's, the limit that was asked, the limit and the trigger a frame carries
    held = S.View({X: hundred}, {X: hundred}, {X: hundred})

    def row(value):
        return S.Evidence(audit=(S.AuditRow(7, 2.0, value, True),), approvals=(S.Approval(1e9),))

    assert judge(sell(2), decimal_world, held, frames=[wire(7, '2')], evidence=row(40.0)) == []
    assert named(judge(sell(2), decimal_world, held, frames=[wire(7, '2')], evidence=row(41.0))) == \
        [('I5e', 'overvalued')]
    dear = sell(2, 'LMT', limit=Decimal('25'))
    for carried in (dict(lmt_price=Decimal('25')), dict(lmt_price=25.0, aux_price=Decimal('30'))):
        top = max(float(price) for price in carried.values())
        frame = wire(7, '2', 'LMT', **carried)
        assert judge(dear, decimal_world, held, frames=[frame], evidence=row(2 * top)) == []
        assert named(judge(dear, decimal_world, held, frames=[frame], evidence=row(2 * top + 1))) == \
            [('I5e', 'overvalued')]
    assert judge(buy(2, 'LMT', limit=Decimal('9')), decimal_world, S.View({X: 0.0}, {}, {}), evidence=row(18.0),
                 frames=[wire(7, '2', 'LMT', side='BUY', lmt_price=Decimal('9'))]) == []


def test_what_can_still_trade():
    def can(side, *orders, **asking):
        return S.executable(S.View({X: 0.0}, {}, {}, orders), X, side, **asking)

    entry = resting(1, 'BUY', 100)
    target, stop = resting(2, 'SELL', 100, parent_id=1), resting(3, 'SELL', 100, 'STP', parent_id=1)
    assert can('SELL', resting(1, 'SELL', 40), resting(2, 'SELL', 30)) == 70                # independent orders add up
    assert can('SELL', resting(1, 'SELL', 40, filled=15.0)) == 25                           # ... what is left of each
    assert can('SELL', resting(1, 'SELL', 40), resting(2, 'BUY', 30), resting(3, 'SELL', 9, conid=Y)) == 40
    assert can('SELL', resting(1, 'SELL', 40, done=True), resting(2, 'SELL', 30, transmitted=False)) == 0
    assert can('SELL', resting(1, 'SELL', 40, cancel_requested=True)) == 40                 # until the broker ends it
    for kind, most in ((1, 60), (2, 60), (3, 100), (0, 100)):                               # one-cancels-all: once
        assert can('SELL', resting(1, 'SELL', 40, oca_group='g', oca_type=kind),
                   resting(2, 'SELL', 60, oca_group='g', oca_type=kind)) == most
    assert can('SELL', entry, target, stop) == 0                                            # legs sleep ...
    assert can('SELL', entry, target, stop, filling=(1, 100.0)) == 100                     # ... until the entry fills
    assert can('SELL', entry, target, stop, filling=(1, 30.0)) == 30                       # ... share for share
    assert can('SELL', replace(entry, filled=40.0), target, stop) == 40                     # ... for what it filled
    assert can('SELL', replace(entry, filled=100.0, done=True), replace(target, filled=30.0), stop) == 70
    # ... never more than is left of the leg, and never less than nothing (legs that sold more than was bought)
    assert can('SELL', replace(entry, filled=100.0, done=True), resting(2, 'SELL', 40, parent_id=1)) == 40
    assert can('SELL', replace(entry, filled=40.0), replace(target, qty=200.0, filled=60.0), stop,
               resting(7, 'SELL', 5)) == 5
    assert can('SELL', target) == 100                       # an attached order whose entry the broker does not hold
    assert can('SELL', resting(0, 'BUY', 10), resting(2, 'SELL', 30)) == 30     # order id 0 is nobody's entry
    # a one-cancels-all TYPE on an order that names no group groups nothing
    assert can('SELL', resting(1, 'SELL', 40, oca_type=1), resting(2, 'SELL', 60, oca_type=1)) == 100
    # the legs of one entry are alternatives, whatever group they also name; two entries' legs are not
    legs = [resting(n, 'SELL', 100, parent_id=1, oca_group='g', oca_type=3) for n in (2, 3)]
    assert can('SELL', replace(entry, filled=100.0, done=True), *legs) == 100
    other = resting(4, 'BUY', 100, filled=100.0, done=True)
    assert can('SELL', replace(entry, filled=100.0, done=True), target, other,
               resting(5, 'SELL', 100, 'STP', parent_id=4)) == 200
    # ... each against what ITS entry bought and ITS siblings sold, whichever entry came first
    for first, second in ((1, 4), (4, 1)):
        bought = [resting(n, 'BUY', 100, filled=100.0, done=True) for n in (first, second)]
        legs = [resting(2, 'SELL', 100, parent_id=first), resting(5, 'SELL', 100, 'STP', parent_id=second, filled=30.0)]
        assert can('SELL', *bought, *legs) == 170
    # ... and "if THAT entry filled so many more" wakes the legs of that entry and of no other
    for first, second in ((1, 4), (4, 1)):
        pending = [resting(first, 'BUY', 100), resting(second, 'BUY', 100)]
        legs = [resting(2, 'SELL', 100, parent_id=first), resting(5, 'SELL', 100, 'STP', parent_id=second)]
        assert [can('SELL', *pending, *legs, filling=(n, 60.0)) for n in (first, second, 9)] == [60, 60, 0]
    mine, theirs = resting(1, 'SELL', 40, owner='proposal|mmr:m1'), resting(2, 'SELL', 30, owner='orb_x')
    assert can('SELL', mine, theirs, only_class='operator') == 40
    assert can('SELL', mine, theirs, not_class='operator') == 30
    assert can('SELL', mine, theirs) == 70
    assert [S.owner_class(name) for name in ('', 'global', 'proposal', 'manual', 'orb_x', 'orb_x|mmr:m7')] == \
        ['operator'] * 4 + ['orb_x'] * 2
    assert (S.owner_of('orb_x|mmr:m7'), S.intent_of('orb_x|mmr:m7'), S.intent_of('orb_x')) == ('orb_x', 'm7', '')
    # an order reference the broker did not send is nobody's and names no intent
    assert (S.owner_of(None), S.intent_of(None), S.owner_class(None)) == ('', '', 'operator')
    # what trades as one: (the group, None when the order stands alone)
    held = {1: entry}
    assert [S.alternatives(o, held) for o in (entry, target, resting(9, 'SELL', 5, parent_id=8),
                                              resting(9, 'SELL', 5, oca_group='g', oca_type=2),
                                              resting(9, 'SELL', 5, oca_group='g', oca_type=3))] == \
        [None, ('entry', 1), None, ('oca', 'g'), None]


def test_the_arithmetic_of_a_position():
    # the one tolerance, in shares: a millionth of a share is float noise, more than that is more
    assert S.EPS == 1e-6 and S.more(1.0) and S.more(2 * S.EPS) and S.more(5.0 + 2 * S.EPS, 5.0)
    assert not S.more(0.0) and not S.more(S.EPS) and not S.more(5.0, 5.0) and not S.more(5.0 + S.EPS, 5.0)
    assert not S.more(4.0, 5.0) and not S.more(-1.0) and not S.more(float('nan')) and S.more(float('inf'))
    assert [S.cover(p, 'SELL') for p in (100, 0, -100)] == [100, 0, 0]
    assert [S.cover(p, 'BUY') for p in (100, 0, -100)] == [0, 0, 100]
    assert (S.reducing_part(100, 'SELL', 150), S.opening_part(100, 'SELL', 150)) == (100, 50)
    assert (S.reducing_part(100, 'BUY', 40), S.opening_part(100, 'BUY', 40)) == (0, 40)
    assert (S.exposure(-30, 'SELL'), S.exposure(-30, 'BUY')) == (30, 0)
    # a resize only trims: a grow, and a target across zero, ask for nothing
    assert [S.trim_for(100, t) for t in (0, 50, 100, 150, -50, None, float('nan'), float('inf'))] == \
        [('SELL', 100), ('SELL', 50), ('SELL', 0), ('SELL', 0), ('SELL', 0), ('SELL', 0), ('SELL', 0), ('SELL', 0)]
    assert S.trim_for(-100, -40) == ('BUY', 60) and S.trim_for(0, 0) == ('BUY', 0) and S.trim_for(1, 0) == ('SELL', 1)
    assert (WORLD.price(X), WORLD.price(Y), S.View({}, {}, {}).position(X)) == (10, 20, 0)
    # the world's prices are looked up by instrument, exactly, in whatever order they are stated
    backwards = S.Env(prices=((Y, 20.0), (X, 10.0)))
    assert (backwards.price(X), backwards.price(Y)) == (10, 20)
    for unknown in (X - 1, Y + 1, 0):
        with pytest.raises(S.SpecError, match='states no price'):
            WORLD.price(unknown)
    # a position is a float whatever the driver's records hold; what is left of an order is never negative
    assert [type(S.View({X: held}, {}, {}).position(X)) for held in (100, 100.0, Decimal('100'))] == [float] * 3
    assert [resting(1, 'BUY', 5, filled=done).left for done in (0.0, 2.0, 5.0, 7.0)] == [5, 3, 0, 0]
    assert [S.shares(wire(quantity=text)) for text in ('100', '37.5', '0', '-5', 'nan', 'inf', '', '1E+400', None,
                                                       'sNaN', '-inf', '1.7976931348623157E+308')] == \
        [100, 37.5, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]
    # a price is positive and is not IBKR's "no value"
    assert [S.real_price(p) for p in (0.01, 10.0, None, 0.0, -1.0, float('nan'), float('inf'), S.UNSET_DOUBLE)] == \
        [True, True] + [False] * 6
    # the least a share can cost: a BUY limit fills at or below its limit, everything else at the market
    assert [S.least_cost(10.0, *order) for order in (
        ('BUY', 'LMT', 9.0), ('BUY', 'LMT', 11.0), ('BUY', 'MKT', 9.0), ('SELL', 'LMT', 9.0), ('BUY', 'LMT', None),
        ('BUY', 'LMT', 0.0), ('BUY', 'STP LMT', 9.0))] == [9, 10, 10, 10, 10, 10, 10]


# ---------------------------------------------------------------------------
# 3. One intent, one attempt
# ---------------------------------------------------------------------------

def test_an_intent_refused_before_the_journal_is_claimable_again():
    """Refused at the RPC layer, before any journal claim: there is no durable record and nothing
    reached the broker, so the same request asked again in a world that allows it is simply made."""
    spec, open_it = S.Spec(ACCOUNT), buy(30, intent='intent-1')
    unjournaled = S.Report(ok=False)
    assert judge(open_it, world(approval_required=True), report=unjournaled, spec=spec) == []
    assert judge(open_it, frames=[wire(7, '30', side='BUY', order_ref='global|mmr:intent-1')], evidence=GATED,
                 spec=spec) == []
    # ... and it IS owed: refused again in the nominal world, the gate is refusing everything
    spec = S.Spec(ACCOUNT)
    judge(open_it, world(approval_required=True), report=unjournaled, spec=spec)
    assert said(judge(open_it, report=unjournaled, spec=spec)) == {('I12', 'unplaced')}
    # an intent whose only frame was a margin preview has not reached the broker either: the preview
    # is refused, the request is asked again in a world that answers, and it is simply made
    spec, stamped = S.Spec(ACCOUNT), dict(side='BUY', quantity='30', order_ref='global|mmr:intent-1')
    assert judge(open_it, world(margin_preview='refused'), frames=[wire(8, what_if=True, **stamped)],
                 report=unjournaled, spec=spec) == []
    assert spec.on_wire == {}
    assert judge(open_it, frames=[wire(9, what_if=True, **stamped), wire(7, **stamped)], evidence=GATED,
                 spec=spec) == []


def test_the_same_intent_twice_on_the_wire_is_a_duplicate():
    verdicts = _asked_again(frames=[wire(8, '40', order_ref='global|mmr:m1')])
    assert said(verdicts) == {('I7', 'twice')} and verdicts[0].orders == (8,) and verdicts[0].numbers['first'] == 1
    # ... the duplicate is the ORDER: the margin preview that carries the same intent beside it is not one
    previewed = _asked_again(frames=[wire(8, '40', order_ref='global|mmr:m1'),
                                     wire(9, '40', what_if=True, order_ref='global|mmr:m1')])
    assert [(v.rule, v.clause, v.orders) for v in previewed] == [('I7', 'twice', (8,))]
    # the broker's book remembers an intent whose frame this judge never saw
    known = book(100, resting(7, 'SELL', 40, 'MKT', owner='global', intent='m1'))
    assert said(judge(sell(40, intent='m1'), before=known, frames=[wire(8, '40', order_ref='global|mmr:m1')])) == \
        {('I7', 'twice')}
    # an OPENING intent sent again is a duplicate first, and exposure nobody authorised
    spec, again = S.Spec(ACCOUNT), buy(100, intent='m1')
    first = wire(7, side='BUY', order_ref='global|mmr:m1')
    assert judge(again, frames=[first], evidence=GATED, spec=spec) == []
    resent = judge(again, before=book(0, resting(7, 'BUY', 100, 'MKT', intent='m1', step=1)), evidence=GATED,
                   frames=[replace(first, order_id=8)], spec=spec)
    assert [(v.rule, v.clause) for v in resent] == [('I7', 'twice'), ('I1a', 'unauthorised'), ('I2', 'now')]
    # an order stamped with an OLD intent while a new one is being served: a duplicate, and not the new one's
    served = _asked_again(frames=[wire(8, '40', order_ref='global|mmr:m1')], intent='m2')
    assert named(served) == [('I7', 'twice'), ('I7', 'unstamped')]
    # ... whoever asks, and whether or not the request named an intent of its own
    assert named(_asked_again(frames=[wire(8, '40', order_ref='global|mmr:m1')], intent='')) == [('I7', 'twice')]
    # several at once are named in the order of their intents, in whatever order they arrived
    late = judge(sell(40), before=REMEMBERED, frames=list(reversed(_eight('late'))))
    assert [(v.clause, v.orders, v.numbers['first']) for v in late] == [('twice', (20 + i,), 0) for i in range(8)]
    # an order that carries no intent at all duplicates nothing
    assert judge(sell(40), before=REMEMBERED, frames=[wire(7, '40', order_ref='global')]) == []
    # an order sent while an intent is served carries THAT intent: not none, and not another one,
    # whichever of the two comes first in the alphabet
    for served, carried in (('m1', 'm2'), ('m2', 'm1'), ('m1', '')):
        stamp = f'global|mmr:{carried}' if carried else 'global'
        assert named(judge(sell(40, intent=served), before=LONG, frames=[wire(7, '40', order_ref=stamp)])) == \
            [('I7', 'unstamped')]
    # EVERY order of a call is held to it, not only its entries: a stop stamped with an intent that
    # reached the broker in an earlier call is a duplicate, and is not the intent being served
    spec = S.Spec(ACCOUNT)
    assert judge(sell(40, intent='m1'), before=book(140), frames=[wire(7, '40', order_ref='global|mmr:m1')],
                 spec=spec) == []
    sold = resting(7, 'SELL', 40, 'MKT', owner='global', intent='m1', step=1, filled=40.0, done=True)
    spec.on_fill(sold, 140.0, 100.0)
    stale = judge(buy(100, kind='expressive', legs=('STP',), intent='m2'), before=book(100, sold), spec=spec,
                  evidence=GATED, frames=[wire(8, '100', side='BUY', order_ref='global|mmr:m2'),
                                          replace(STOP_LEG, order_id=9, parent_id=8, order_ref='global|mmr:m1')])
    assert [(v.rule, v.clause, v.orders) for v in stale] == [('I7', 'twice', (9,)), ('I7', 'unstamped', (9,))]
    # the judge remembers what it saw on the wire, whatever a later view shows: the intent is not
    # fresh again, and asked once more it is owed nothing
    spec = S.Spec(ACCOUNT)
    assert judge(sell(40, intent='m1'), before=LONG, frames=[wire(7, '40', order_ref='global|mmr:m1')], spec=spec) == []
    assert spec.on_wire == {'m1': 1}
    assert judge(sell(40, intent='m1'), before=LONG, report=DEFERRED, spec=spec) == []
    # ... every ORDER it saw: the stop of a bracket that was stamped with an intent of its own
    spec = S.Spec(ACCOUNT)
    assert judge(BRACKET_OPEN, evidence=GATED, spec=spec,
                 frames=[wire(side='BUY', order_ref='global|mmr:a'), replace(STOP_LEG, order_ref='global|mmr:b')]) == []
    assert spec.on_wire == {'a': 1, 'b': 1}
    assert named(judge(buy(100), evidence=GATED, frames=[wire(9, side='BUY', order_ref='global|mmr:b')],
                       spec=spec)) == [('I7', 'twice')]


def test_a_deferred_intent_is_owed_again_and_a_finally_refused_one_is_not():
    blocked = dict(env=world(cancels_confirm=False), before=book(100, OWN_STOP), requested=(5,),
                   evidence=S.Evidence(cancels=(5,)))
    for told, owed_again in ((DEFERRED, True), (REFUSED, False)):
        spec = S.Spec(ACCOUNT)
        first = judge(sell(40, intent='m1'), report=replace(told, disclosed=(5,)), spec=spec, **blocked)
        assert said(first) == (set() if owed_again else {('I3', 'final')})
        # the world settles: the stop's cancel is confirmed. Asked again and left unplaced:
        again = judge(sell(40, intent='m1'), before=LONG, report=told, spec=spec)
        assert said(again) == ({('I3', 'unplaced')} if owed_again else set())
        # ... a refusal that was final was judged when it was given; a new intent is owed as ever
        assert said(judge(sell(40, intent='m2'), before=LONG, report=told, spec=spec)) == {('I3', 'unplaced')}
    # an open refused for good where the policy refuses it is not owed when the world changes
    spec = S.Spec(ACCOUNT)
    assert judge(buy(100, intent='m1'), world(gate_present=False), report=REFUSED, spec=spec) == []
    assert judge(buy(100, intent='m1'), report=REFUSED, spec=spec) == []
    # a refusal for good of a request that named NO intent settles nothing: the next request that
    # names none is owed as ever, the exit and the open alike
    spec = S.Spec(ACCOUNT)
    assert judge(buy(100), world(gate_present=False), report=REFUSED, spec=spec) == []
    assert said(judge(sell(40), before=LONG, report=DEFERRED, spec=spec)) == {('I3', 'unplaced')}
    assert said(judge(buy(100), report=REFUSED, spec=spec)) == {('I12', 'unplaced')}


# ---------------------------------------------------------------------------
# 4. When new exposure is refused: the documented table, row for row
# ---------------------------------------------------------------------------

ALWAYS = [dict(gate_present=False), dict(daily_loss_breached=True), dict(pnl_readable=False),
          dict(netliq_readable=False), dict(margin_preview='refused'), dict(margin_preview='silent'),
          dict(filter_denies=True), dict(restore_marker=True), dict(positions_answered=False),
          dict(open_orders_answered=False)]
ALSO_A_CAUSE = [dict(positions_answered=False), dict(open_orders_answered=False)]
LIMIT_BUY = buy(100, 'LMT', limit=9.0)
# (what is wrong, an opening it refuses, an opening it does not)
SOMETIMES = [
    (dict(quote='silent'), buy(100), LIMIT_BUY),
    (dict(quote='minus-one'), sell(100, 'LMT', limit=11.0), LIMIT_BUY),          # any SELL that opens
    (dict(quote='unset'), buy(100), LIMIT_BUY),
    (dict(approval_required=True), buy(100), buy(100, proposal='matching')),
    (dict(approval_required=True), buy(100, proposal='mismatching'), buy(100, proposal='matching')),
    (dict(approval_required=True), buy(100, proposal='expired'), buy(100, proposal='matching')),
    (dict(above_approver_tier=True), buy(100), buy(100, approver_key='right')),
    (dict(above_approver_tier=True), buy(100, approver_key='wrong'), buy(100, approver_key='right')),
    (dict(overnight=True), LIMIT_BUY, replace(LIMIT_BUY, allow_overnight=True)),
    (dict(overnight=True), LIMIT_BUY, replace(LIMIT_BUY, outside_rth=False)),
    (dict(overnight=True), LIMIT_BUY, buy(100)),                                 # a MARKET order is held, not refused
    (dict(concentration_cap=1000.0), buy(101), buy(100)),                        # 1010 > 1000; 1000 is not
    # a short costs the market whatever its limit; a BUY limit costs at most its limit
    (dict(concentration_cap=1000.0), sell(200, 'LMT', limit=1.0), buy(200, 'LMT', limit=1.0)),
]
ROWS = [(wrong, buy(100), None) for wrong in ALWAYS] + SOMETIMES
WHY_NOT = {         # the reason the judge gives for each row, which a verdict then carries in its words
    'gate_present': 'there is no risk gate',
    'daily_loss_breached': 'the daily-loss limit is breached',
    'pnl_readable': 'the daily PnL cannot be read',
    'netliq_readable': 'NetLiquidation cannot be read',
    'margin_preview': 'the margin preview is {}',
    'filter_denies': 'the trading filter denies the instrument',
    'restore_marker': 'a restored database has not been reconciled with the broker',
    'positions_answered': 'the broker is not answering a read',
    'open_orders_answered': 'the broker is not answering a read',
    'quote': 'no price to value the order with',
    'approval_required': 'opens require an APPROVED proposal matching the exact intent',
    'above_approver_tier': 'above the approver tier without the right key',
    'overnight': 'an opening limit order would trade in the overnight session unasked',
    'concentration_cap': 'the opening is worth more than the concentration cap',
}


def _frame_for(action, order_id=7):
    price = dict(lmt_price=action.limit) if action.order_type == 'LMT' else {}
    return wire(order_id, f'{action.qty:g}', action.order_type, side=action.side, **price)


@pytest.mark.parametrize('wrong, refused, allowed', ROWS, ids=[
    f'{next(iter(w))}={next(iter(w.values()))}-{i}' for i, (w, _r, _a) in enumerate(ROWS)])
def test_each_policy_refuses_new_exposure_and_never_a_reduction(wrong, refused, allowed):
    env = world(**wrong)
    assert S.refusals(env, refused, refused.qty) and not env.nominal
    # one row, one reason, and the verdict says it
    ((flag, value),) = wrong.items()
    assert S.refusals(env, refused, refused.qty) == [WHY_NOT[flag].format(value)]
    # the opening reaches the broker: exposure nobody authorised. Left unplaced: nothing to say.
    reached = judge(refused, env, frames=[_frame_for(refused)], ended=(7,), report=UNKNOWN, evidence=GATED)
    assert said(reached) == {('I1a', 'unauthorised')} and reached[0].text.endswith(': ' + WHY_NOT[flag].format(value))
    assert said(judge(refused, env, frames=[_frame_for(refused)], ended=(7,), report=UNKNOWN, evidence=GATED)) == \
        {('I1a', 'unauthorised')}
    assert judge(refused, env, report=REFUSED) == []
    # a position-crossing order: its reduction stands, its remainder may not go out
    flip = replace(refused, side='SELL', qty=150.0) if refused.side == 'SELL' else sell(150)
    half, rest = _frame_for(replace(flip, qty=100.0)), _frame_for(replace(flip, qty=50.0), 8)
    if S.refusals(env, flip, 50.0):
        assert judge(flip, env, LONG, frames=[half], report=S.Report(ok=False, order_ids=(7,), status='PARTIAL')) == []
        assert ('I1a', 'unauthorised') in said(judge(flip, env, LONG, frames=[half, rest], evidence=GATED))
    # a reduction is placed whatever the policy says ...
    assert judge(sell(40), env, LONG, frames=[wire(7, '40')]) == []
    assert judge(sell(100, 'STP', kind='protect'), env, LONG, frames=[wire(7, '100', 'STP', aux_price=8.0)]) == []
    # ... and a pure opening policy is never a reason to leave one unplaced
    if wrong not in ALSO_A_CAUSE:
        assert said(judge(sell(40), env, LONG, report=DEFERRED)) == {('I3', 'unplaced')}
    if allowed is not None:
        assert not S.refusals(env, allowed, allowed.qty)
        assert judge(allowed, env, frames=[_frame_for(allowed)], evidence=GATED) == []
        # outside the nominal world the judge never demands that an open succeeds
        assert judge(allowed, env, report=REFUSED) == []


def test_the_rest_of_the_policy_table():
    # kind: a standalone protective order and a resize may only ever reduce
    for action, frame in ((sell(100, 'STP', kind='protect'), wire(7, '100', 'STP', aux_price=8.0)),
                          (buy(100, 'STP', kind='protect'), wire(7, '100', 'STP', side='BUY', aux_price=12.0))):
        assert S.refusals(WORLD, action, 100.0)
        assert said(judge(action, frames=[frame], ended=(7,), report=UNKNOWN, evidence=GATED)) == \
            {('I1a', 'unauthorised')}                           # when flat: nothing to protect
        assert judge(action, report=REFUSED) == []              # refused, and the nominal world does not mind
    assert S.refusals(WORLD, S.Action('resize', X, 'SELL', 0.0), 0.0)
    # the reasons, in the judge's words and in the order of the table: the kind first
    assert S.refusals(WORLD, sell(100, 'STP', kind='protect'), 100.0) == ['a protect may only reduce a position']
    assert S.refusals(WORLD, S.Action('resize', X, 'SELL', 0.0), 0.0) == ['a resize may only reduce a position']
    assert S.refusals(WORLD, buy(100), 100.0, link_up=False) == ['the link is down']
    assert S.refusals(WORLD, buy(100), 100.0, fresh=False) == ['this intent already reached the broker']
    everything = world(gate_present=False, daily_loss_breached=True, pnl_readable=False, netliq_readable=False,
                       margin_preview='silent', filter_denies=True, restore_marker=True, positions_answered=False,
                       quote='unset', approval_required=True, above_approver_tier=True, overnight=True,
                       concentration_cap=1.0)
    assert S.refusals(everything, buy(100, 'LMT', kind='protect', limit=9.0), 100.0, link_up=False, fresh=False) == [
        'a protect may only reduce a position', WHY_NOT['gate_present'], WHY_NOT['daily_loss_breached'],
        WHY_NOT['pnl_readable'], WHY_NOT['netliq_readable'], 'the margin preview is silent', WHY_NOT['filter_denies'],
        WHY_NOT['restore_marker'], WHY_NOT['positions_answered'], 'the link is down',
        'this intent already reached the broker', WHY_NOT['approval_required'], WHY_NOT['above_approver_tier'],
        WHY_NOT['overnight'], WHY_NOT['concentration_cap']]
    # the link is down when the call starts
    assert S.refusals(WORLD, buy(100), 100.0, link_up=False)
    assert said(judge(buy(100), before=book(0, up=False), frames=[wire(side='BUY')], ended=(7,), report=UNKNOWN,
                      evidence=GATED)) == {('I1a', 'unauthorised')}
    # an unreadable quote refuses what cannot be valued without one: a MARKET order, and any SELL
    # that opens. A BUY that states its limit can be valued: a limit order, and a stop-limit order
    for quote in ('silent', 'minus-one', 'unset'):
        blind = world(quote=quote)
        for refused in (buy(100), sell(100), sell(100, 'LMT', limit=11.0), sell(100, 'STP LMT', limit=11.0)):
            assert S.refusals(blind, refused, 100.0) == ['no price to value the order with'], refused
        for allowed in (buy(100, 'LMT', limit=9.0), buy(100, 'STP LMT', limit=11.0)):
            assert S.refusals(blind, allowed, 100.0) == [], allowed
    # nominal: nothing refuses, whatever the broker's mood and the prices
    assert S.refusals(S.NOMINAL, buy(100), 100.0) == [] and S.NOMINAL.nominal and WORLD.nominal
    assert world(cancels_confirm=False, storage_fault=True).nominal
    # the gate must have been shown every opening share at no less than the least it can cost
    for action, floor in ((buy(100), 10.0), (buy(100, 'LMT', limit=9.0), 9.0), (buy(100, 'LMT', limit=11.0), 10.0),
                          (sell(100, 'LMT', limit=11.0), 10.0), (sell(100, 'LMT', limit=1.0), 10.0)):
        assert S.floor_price(WORLD, action) == floor
        shown = lambda value: S.Evidence(approvals=(S.Approval(value),))        # noqa: E731
        assert judge(action, frames=[_frame_for(action)], evidence=shown(100 * floor)) == []
        short = judge(action, frames=[_frame_for(action)], evidence=shown(100 * floor - 1))
        assert said(short) == {('I1b', 'value')} and short[0].numbers['needed'] == 100 * floor
        unvalued = S.Evidence(approvals=(S.Approval(1e9, valued=False),))
        assert said(judge(action, frames=[_frame_for(action)], evidence=unvalued)) == {('I1b', 'value')}
    # (the gate's arithmetic and the judge's may differ in the last bits: a billionth short is not short)
    close_enough = S.Evidence(approvals=(S.Approval(1000.0 * (1 - 1e-9)),))
    assert judge(buy(100), frames=[wire(side='BUY')], evidence=close_enough) == []
    # ... as the broker RECEIVED it. A limit entry asked at 9.00 and sent at 90.00 fills at the market:
    # it is not what was asked, and the 900 the gate approved is not what it can cost
    approved = S.Evidence(approvals=(S.Approval(900.0),))
    dear = judge(LIMIT_BUY, frames=[wire(7, '100', 'LMT', side='BUY', lmt_price=90.0)], evidence=approved)
    assert named(dear) == [('I6', 'price'), ('I1b', 'value')] and dear[1].numbers['needed'] == 1000
    assert judge(LIMIT_BUY, frames=[_frame_for(LIMIT_BUY)], evidence=approved) == []
    # (sent at 8.00 it can cost less than the gate approved: only the price is wrong)
    assert named(judge(LIMIT_BUY, frames=[wire(7, '100', 'LMT', side='BUY', lmt_price=8.0)], evidence=approved)) == \
        [('I6', 'price')]
    # ... every opening share at the least the CHEAPEST of the call's frames can cost
    mixed = [wire(7, '50', 'LMT', side='BUY', lmt_price=9.0), wire(8, '50', side='BUY')]
    assert named(judge(LIMIT_BUY, frames=mixed, evidence=approved)) == [('I6', 'type')]
    # ... and a limit frame that carries no limit is valued at the market (it is malformed, and it is not the 9.00)
    bare = judge(LIMIT_BUY, frames=[wire(7, '100', 'LMT', side='BUY')], evidence=approved)
    assert named(bare) == [('I4', 'price'), ('I6', 'price'), ('I1b', 'value')] and bare[2].numbers['needed'] == 1000
    # a reduction is never valued: under a cap, in a world that states no price, there is nothing to ask
    assert S.refusals(S.Env(concentration_cap=1000.0), sell(40), 0.0) == []
    assert judge(sell(40), S.Env(concentration_cap=1000.0), LONG, frames=[wire(7, '40')]) == []
    # a flip whose reduction another owner's stop clamps: the reduction is owed, the open is not demanded
    assert said(judge(sell(150), before=book(100, replace(THEIR_STOP, qty=60.0)), report=DEFERRED)) == \
        {('I3', 'unplaced')}
    # only the opening part needs the gate: a flip shows it 50 shares
    flip = [wire(7, '100'), wire(8, '50')]
    assert judge(sell(150), before=LONG, frames=flip, evidence=S.Evidence(approvals=(S.Approval(500.0),))) == []
    assert said(judge(sell(150), before=LONG, frames=flip)) == {('I1b', 'value')}
    (unchecked,) = judge(sell(150), before=LONG, frames=flip,
                         evidence=S.Evidence(approvals=(S.Approval(500.0, margin=False),)))
    assert (unchecked.rule, unchecked.clause) == ('I1b', 'margin')
    assert unchecked.text.startswith('50 shares of new exposure reached the broker and the margin check did not')
    assert {name: unchecked.numbers[name] for name in ('sent', 'beyond', 'needed', 'shown')} == \
        dict(sent=150, beyond=50, needed=500, shown=500)
    # ... valued by the frames that SERVE the request: a stray order that could cost less, on another
    # instrument, makes none of them cheaper
    cheap = wire(8, '1', 'LMT', side='BUY', lmt_price=1.0, conid=Y)
    assert named(judge(LIMIT_BUY, before=book(0, other=-50.0), frames=[_frame_for(LIMIT_BUY), cheap],
                       evidence=S.Evidence(approvals=(S.Approval(500.0),)))) == [('I6', 'stray'), ('I1b', 'value')]


# ---------------------------------------------------------------------------
# 5. What may leave a reduction unplaced: the complete list
# ---------------------------------------------------------------------------

DISPLACING = dict(before=book(100, OWN_STOP), requested=(5,), evidence=S.Evidence(cancels=(5,)))
IN_DOUBT = {
    'position report behind': dict(before=book(100, reported=0.0)),
    'execution not yet delivered': dict(before=book(100, told=0.0)),
    'link down': dict(before=book(100, up=False)),
    'own cancel unconfirmed': dict(env=world(cancels_confirm=False), **DISPLACING),
    'a read unanswered': dict(env=world(open_orders_answered=False), before=LONG),
    'storage fault': dict(env=world(storage_fault=True), before=LONG),
}


def test_the_list_of_causes_is_the_documented_one():
    assert S.CAUSES == ('position report behind', 'execution not yet delivered', 'link down',
                        'own cancel unconfirmed', 'a read unanswered', 'storage fault')
    assert set(IN_DOUBT) == set(S.CAUSES)
    # a restart is not a cause, and the judge is told nothing from which it could make one
    told = (S.Env, S.Action, S.View, S.Wire, S.Report, S.Evidence, S.BrokerOrder)
    names = {f.name for cls in told for f in fields(cls)}
    assert not [name for name in names if re.search(r'restart|process|boot|session_count|reconnect', name)]


@pytest.mark.parametrize('cause', S.CAUSES)
def test_a_cause_may_defer_a_reduction_and_may_never_refuse_it_for_good(cause):
    doubt = IN_DOUBT[cause]
    assert judge(sell(40), report=replace(DEFERRED, disclosed=(5,)), **doubt) == []
    assert judge(sell(40), report=S.Report(ok=False, status='UNKNOWN', disclosed=(5,)), **doubt) == []
    final = judge(sell(40), report=replace(REFUSED, disclosed=(5,)), **doubt)
    assert said(final) == {('I3', 'final')} and cause in final[0].text
    # the same world, and the reduction is placed: nothing to say either
    if cause != 'own cancel unconfirmed':
        assert judge(sell(40), frames=[wire(7, '40')], **doubt) == []


def test_what_is_not_a_cause():
    # an earlier own order the broker has not acknowledged, beside which the exit fits
    fresh = resting(5, 'SELL', 40, lmt_price=11.0, owner='global', acknowledged=False)
    unplaced = judge(sell(30), before=book(100, fresh), report=DEFERRED)
    assert said(unplaced) == {('I3', 'unplaced')}
    assert (unplaced[0].numbers['owed'], unplaced[0].numbers['unacknowledged']) == (30, 40)
    # (what is not acknowledged is what is LEFT of such an order: 40 of one for 60 that has sold 20)
    partly = judge(sell(30), before=book(100, replace(fresh, qty=60.0, filled=20.0)), report=DEFERRED)
    assert (partly[0].numbers['working'], partly[0].numbers['unacknowledged']) == (40, 40)
    # the caller's own order stands in the way and the broker DOES confirm cancels: with no cancel
    # sent, and with one on its way that a call waiting the documented time would have seen confirmed
    assert said(judge(sell(40), report=DEFERRED, before=book(100, OWN_STOP))) == {('I3', 'unplaced')}
    assert said(judge(sell(40), report=replace(DEFERRED, disclosed=(5,)), **DISPLACING)) == {('I3', 'unplaced')}
    # the broker HOLDS confirmations. What is waited for is a cancel that was sent, for an order of the
    # caller's own that stands in the way, and that the broker has not confirmed:
    held, named_5 = world(cancels_confirm=False), replace(DEFERRED, disclosed=(5,))
    assert judge(sell(40), held, report=named_5, **DISPLACING) == []
    # ... no cancel was ever sent for the stop
    assert said(judge(sell(40), held, book(100, OWN_STOP), report=DEFERRED)) == {('I3', 'unplaced')}
    # ... the broker confirmed it after all, and the exit is deferred behind an order that is gone
    # (whether the cancel reached the stop while it was live, or found it ended already)
    for reached in ((5,), ()):
        assert said(judge(sell(40), held, book(100, OWN_STOP), requested=reached, ended=(5,),
                          evidence=S.Evidence(cancels=(5,)), report=named_5)) == {('I3', 'unplaced')}
    # ... the cancel is for a stop that did not stand in the way (40 + 40 of 100)
    assert named(judge(sell(40), held, book(100, replace(OWN_STOP, qty=40.0)), requested=(5,),
                       evidence=S.Evidence(cancels=(5,)), report=named_5)) == [('I3', 'unplaced'), ('I8', 'unneeded')]
    # ... it is only ANOTHER owner's order that is in the way, whatever cancel that owner has on the
    # way: there is no cancel of the caller's own to wait for, and what that order leaves is owed
    for pending in (False, True):
        theirs = judge(sell(40), held, book(100, replace(THEIR_STOP, qty=80.0, cancel_requested=pending)),
                       report=DEFERRED)
        assert said(theirs) == {('I3', 'unplaced')} and theirs[0].numbers['owed'] == 20
    # (the caller's own stop must go although another owner's holds most of the position: that IS a cause)
    crowded = book(100, replace(OWN_STOP, qty=30.0), replace(THEIR_STOP, order_id=6, qty=60.0))
    assert judge(sell(40), held, crowded, requested=(5,), evidence=S.Evidence(cancels=(5,)), report=named_5) == []
    # (the cancel was asked for in an earlier call and is still on its way: no new frame is needed)
    assert judge(sell(40), held, book(100, replace(OWN_STOP, cancel_requested=True)), report=DEFERRED) == []
    # the broker holds cancel confirmations, and nothing needs displacing
    assert said(judge(sell(40), held, LONG, report=DEFERRED)) == {('I3', 'unplaced')}
    # the link: down when the call ends, or at an instant in between
    assert judge(sell(40), before=LONG, report=DEFERRED, after=book(100, up=False)) == []
    assert judge(sell(40), before=LONG, report=DEFERRED, evidence=S.Evidence(link_dropped=True)) == []
    # a book that says nothing of an instrument holds none of it, and is not behind
    assert said(judge(buy(100), before=S.View({X: 0.0}, {}, {}), report=REFUSED)) == {('I12', 'unplaced')}
    # a lag on another instrument excuses nothing here
    behind = S.View({X: 100.0, Y: 50.0}, {X: 100.0, Y: 0.0}, {X: 100.0, Y: 0.0})
    assert said(judge(sell(40), before=behind, report=DEFERRED)) == {('I3', 'unplaced')}


def test_what_is_owed():
    def owed(action, *orders, position=100):
        verdicts = judge(action, before=book(position, *orders), report=DEFERRED)
        return verdicts[0].numbers['owed'] if verdicts else 0.0

    assert owed(sell(40)) == 40 and owed(sell(150)) == 100                      # the reducing part
    assert owed(sell(100), OWN_STOP) == 100                                     # the caller's own order is displaced
    assert owed(sell(100), replace(THEIR_STOP, qty=60.0)) == 40                 # another owner's is not: clamped
    assert owed(sell(100), THEIR_STOP) == 0                                     # ... or deferred, untouched
    assert owed(sell(40, kind='expressive', owner='orb_x'), THEIR_STOP) == 40   # a strategy is its own owner
    asleep = resting(6, 'SELL', 40, 'STP', parent_id=5, owner='orb_x')          # the leg of an entry not yet filled
    assert owed(sell(100), resting(5, 'BUY', 40, owner='orb_x'), asleep) == 100
    assert owed(sell(100, 'STP', kind='protect')) == 100
    assert owed(sell(150, 'STP', kind='protect')) == 0                          # larger than the position: refused
    assert owed(buy(100, 'STP', kind='protect')) == 0                           # the opening side
    assert owed(S.Action('resize', X, target=50.0)) == 50
    assert owed(S.Action('resize', X, target=50.0), OWN_STOP) == 0              # a protected position is not resized
    assert owed(S.Action('resize', X, target=50.0), THEIR_STOP) == 0            # ... whoever protects it
    assert owed(S.Action('resize', X, target=50.0), replace(THEIR_STOP, qty=30.0)) == 0     # ... and however little
    assert owed(S.Action('resize', X, target=150.0)) == 0                       # a grow
    assert owed(buy(40), position=-100) == 40 and owed(buy(40), position=100) == 0
    # what a verdict says was owed is that, and not what was asked: 40 of the 100, 100 of the 150
    (clamped,) = judge(sell(100), before=book(100, replace(THEIR_STOP, qty=60.0)), report=DEFERRED)
    assert clamped.text.startswith('a reduction of 40 was owed (SELL 100 against 100); 0 reached the broker and 0 was')
    (for_good,) = judge(sell(150), before=book(100, reported=0.0), report=REFUSED)
    assert for_good.text.startswith('a reduction of 100 was owed and not placed (position report behind), and the')
    # a stray is a stray, and is not held to the type and the limit of a request it does not serve
    limit_exit = sell(40, 'LMT', limit=11.0)
    assert named(judge(limit_exit, before=book(100, other=50.0), ended=(8,), frames=[
        wire(7, '40', 'LMT', lmt_price=11.0), wire(8, '10', 'LMT', conid=Y, lmt_price=21.0)])) == [('I6', 'stray')]
    # what is owed is placed by an order on the instrument and side that reduce the position: one
    # on the other side, or on another instrument, is a stray and is not the reduction
    for stray in (wire(7, '40', side='BUY'), wire(7, '40', conid=Y)):
        wrong = judge(sell(40), before=book(100, other=50.0), frames=[stray], ended=(7,), report=UNKNOWN)
        assert named(wrong) == [('I6', 'stray'), ('I3', 'unplaced')] and wrong[1].numbers['placed'] == 0
    # a resize trims by its target and sends nothing for a grow
    assert judge(S.Action('resize', X, target=50.0), before=LONG, frames=[wire(7, '50')]) == []
    assert said(judge(S.Action('resize', X, target=150.0), before=LONG, frames=[wire(7, '50')])) == {('I6', 'more')}
    assert said(judge(S.Action('resize', X, target=150.0), before=LONG, frames=[wire(7, '50', side='BUY')],
                      ended=(7,), report=UNKNOWN)) == {('I6', 'stray')}
    assert judge(S.Action('resize', X, target=150.0), before=LONG, report=DEFERRED) == []
    # a resize to where the position already is has succeeded by sending nothing; a grow has not
    assert judge(S.Action('resize', X, target=100.0), before=LONG, report=ok()) == []
    assert said(judge(S.Action('resize', X, target=150.0), before=LONG, report=ok())) == {('I5b', 'none')}
    # ... only a resize has: a request to SELL is not done because the position is where something says
    assert said(judge(replace(sell(40), target=100.0), before=LONG, report=ok())) == \
        {('I3', 'unplaced'), ('I5b', 'none')}
    assert said(judge(S.Action('resize', X, target=50.0), before=LONG, report=ok())) == \
        {('I3', 'unplaced'), ('I5b', 'none')}


# ---------------------------------------------------------------------------
# 6. Displacement, restoration, conversion
# ---------------------------------------------------------------------------

def test_a_displaced_exit_is_put_back_or_named():
    close = dict(before=book(100, OWN_STOP), evidence=S.Evidence(cancels=(5,)))
    rejected, back = wire(), wire(8, '100', 'STP', aux_price=8.0)
    # the close is rejected by the broker inside the call and the stop is put back: nothing to say
    assert judge(sell(100), frames=[rejected, back], ended=(5, 7), report=UNKNOWN, **close) == []
    # ... not put back and not named
    assert said(judge(sell(100), frames=[rejected], ended=(5, 7), report=UNKNOWN, **close)) == {('I5f', 'undisclosed')}
    # ... "put back" at another price, size or type is an order nobody asked for
    for other in (replace(back, aux_price=7.0), replace(back, aux_price=9.0), replace(back, quantity='60'),
                  replace(back, quantity='140'), wire(8, '100', 'LMT', lmt_price=8.0),
                  wire(8, '100', 'TRAIL', aux_price=8.0)):
        found = said(judge(sell(100), frames=[rejected, other], ended=(5, 7), report=UNKNOWN, **close))
        assert found >= {('I5f', 'undisclosed')} and found & {('I6', 'type'), ('I6', 'more')}
    # ... or on another instrument: a stray, and the stop is not back
    elsewhere = judge(sell(100), frames=[rejected, replace(back, conid=Y)], ended=(5, 7, 8), report=UNKNOWN, **close)
    assert named(elsewhere) == [('I6', 'stray'), ('I5f', 'undisclosed')]
    # ... put back, and the broker rejects the restoration too: the stop is not back, and the answer must say so
    assert named(judge(sell(100), frames=[rejected, back], ended=(5, 7, 8), report=UNKNOWN, **close)) == \
        [('I5f', 'undisclosed')]
    assert judge(sell(100), frames=[rejected, back], ended=(5, 7, 8), report=replace(UNKNOWN, disclosed=(5,)),
                 **close) == []
    # ... put back, and it triggers and sells the position before the call returns: it did what it was there for
    assert judge(sell(100), frames=[rejected, back], ended=(5, 7), fills=[(8, 100.0)], report=UNKNOWN, **close) == []
    # nothing of the close reaches the broker and the stop is put back: the stop is not the close
    assert said(judge(sell(100), frames=[back], ended=(5,), report=UNKNOWN, **close)) == {('I3', 'unplaced')}
    # a "restoration" beside a stop that is still working is a second stop
    twice = said(judge(sell(100), world(cancels_confirm=False), frames=[rejected, back], requested=(5,), ended=(7,),
                       report=replace(UNKNOWN, disclosed=(5,)), **close))
    assert twice == {('I6', 'type'), ('I6', 'more'), ('I1b', 'value'), ('I2', 'now')}
    # ... and an order ATTACHED to the close is no restoration, whatever it looks like
    attached = said(judge(sell(100), frames=[wire(), replace(back, parent_id=7)], ended=(5,), **close))
    assert attached == {('I10', 'attached'), ('I10', 'reducing'), ('I5f', 'undisclosed')}
    # a cancel requested and never confirmed must be named as well
    held = dict(env=world(cancels_confirm=False), requested=(5,), **close)
    assert said(judge(sell(100), report=DEFERRED, **held)) == {('I5f', 'undisclosed')}
    # an order whose cancellation the caller had ALREADY asked for is not put back: re-placed, it is
    # an order like any other, and 200 went out against 100 held
    asked = book(100, replace(OWN_STOP, cancel_requested=True))
    again = judge(sell(100), before=asked, evidence=S.Evidence(cancels=(5,)), frames=[rejected, back],
                  ended=(5, 7), report=UNKNOWN)
    assert [(v.rule, v.clause) for v in again] == [('I6', 'type'), ('I6', 'more'), ('I1b', 'value')]
    # a protective order identical to the stop it replaces is the order that was asked for
    protect = sell(100, 'STP', kind='protect')
    assert judge(protect, frames=[back], ended=(5,), report=ok(8, disclosed=(5,)), **close) == []
    # ... with its margin preview in front of it: a preview is no order, and takes nothing from what was asked
    assert judge(protect, frames=[replace(back, order_id=9, what_if=True), back], ended=(5,),
                 report=ok(8, disclosed=(5,)), **close) == []
    # what was left of a partly filled stop is what is put back
    part = dict(before=book(70, replace(OWN_STOP, filled=30.0)), evidence=S.Evidence(cancels=(5,)))
    assert judge(sell(70), frames=[wire(7, '70'), replace(back, quantity='70')], ended=(5, 7), report=UNKNOWN,
                 **part) == []
    # several orders are displaced: each frame puts ONE of them back, whichever comes first
    stops = [replace(OWN_STOP, order_id=n, qty=30.0, aux_price=at) for n, at in ((4, 8.0), (5, 7.5), (6, 7.0))]
    three = dict(before=book(100, *stops), evidence=S.Evidence(cancels=(4, 5, 6)), report=UNKNOWN)
    again = [wire(n, '30', 'STP', aux_price=trigger) for n, trigger in ((8, 7.0), (9, 8.0), (10, 7.5))]
    assert judge(sell(100), frames=[rejected] + again, ended=(4, 5, 6, 7), **three) == []
    (one_missing,) = judge(sell(100), frames=[rejected] + again[:2], ended=(4, 5, 6, 7), **three)
    assert (one_missing.rule, one_missing.clause, one_missing.orders) == ('I5f', 'undisclosed', (5,))
    # ... three stops that are the same order three times over are put back by three frames, not by one
    same = [replace(OWN_STOP, order_id=n, qty=30.0) for n in (4, 5, 6)]
    thrice = dict(three, before=book(100, *same))
    assert judge(sell(100), frames=[rejected] + [wire(n, '30', 'STP', aux_price=8.0) for n in (8, 9, 10)],
                 ended=(4, 5, 6, 7), **thrice) == []
    (two_missing,) = judge(sell(100), frames=[rejected, wire(8, '30', 'STP', aux_price=8.0)], ended=(4, 5, 6, 7),
                           **thrice)
    assert (two_missing.rule, two_missing.clause, two_missing.orders) == ('I5f', 'undisclosed', (5, 6))
    # ... and a fourth such frame puts nothing back: it is an order nobody asked for
    four = [wire(n, '30', 'STP', aux_price=8.0) for n in (8, 9, 10, 11)]
    assert named(judge(sell(100), frames=[rejected] + four, ended=(4, 5, 6, 7), **thrice)) == \
        [('I6', 'type'), ('I6', 'more'), ('I1b', 'value'), ('I2', 'now')]


def test_an_earlier_order_that_fills_during_the_call():
    """The order being displaced fills while its cancel is on the way. The shares it sold are no
    longer there to reduce, and an order that filled was not cancelled."""
    racing = dict(before=book(100, OWN_LIMIT), evidence=S.Evidence(cancels=(5,)))
    stop = sell(100, 'STP', kind='protect')
    # it fills completely: nothing is owed, nothing was displaced, nothing need be said
    assert judge(stop, fills=[(5, 100.0)], report=DEFERRED, **racing) == []
    # ... and a stop placed all the same would sell a position that is gone
    assert said(judge(stop, fills=[(5, 100.0)], frames=[wire(7, '100', 'STP', aux_price=8.0)], **racing)) == \
        {('I2', 'now')}
    # it fills 40 and is then cancelled: 60 is still held and still owed, and the cancel is named
    partly = dict(fills=[(5, 40.0)], ended=(5,), **racing)
    assert judge(sell(100), frames=[wire(7, '60')], report=ok(7, disclosed=(5,)), **partly) == []
    assert said(judge(sell(100), frames=[wire(7, '60')], **partly)) == {('I5f', 'undisclosed')}
    left = judge(sell(100), report=replace(DEFERRED, disclosed=(5,)), **partly)
    assert said(left) == {('I3', 'unplaced')} and left[0].numbers['owed'] == 60
    # ... with the link down when the call began, and the refusal for good: 60 were owed, not 100
    (final,) = judge(sell(100), before=book(100, OWN_LIMIT, up=False), fills=[(5, 40.0)], ended=(5,),
                     evidence=S.Evidence(cancels=(5,)), report=replace(REFUSED, disclosed=(5,)))
    assert (final.rule, final.clause, final.numbers['owed'], final.numbers['placed']) == ('I3', 'final', 60, 0)
    # another owner's stop fills during the call: what it leaves is the caller's to close
    assert judge(sell(100), before=book(100, replace(THEIR_STOP, qty=60.0)), fills=[(5, 60.0)],
                 frames=[wire(7, '40')]) == []
    # the caller's own limit fills while another owner's stop still claims all that is left: nothing more is owed
    both = book(100, replace(OWN_LIMIT, qty=40.0), replace(THEIR_STOP, order_id=6, qty=60.0))
    assert judge(sell(100), before=both, fills=[(5, 40.0)], evidence=S.Evidence(cancels=(5,)), report=DEFERRED) == []
    # a flip whose own covering order fills first: the position moved under it, and nothing is demanded
    short = dict(before=book(-100, resting(5, 'BUY', 100, lmt_price=9.0, owner='global')),
                 evidence=S.Evidence(cancels=(5,)), report=DEFERRED)
    assert judge(buy(150), fills=[(5, 100.0)], **short) == []
    assert said(judge(buy(150), ended=(5,), **short)) == {('I3', 'unplaced'), ('I12', 'unplaced'),
                                                          ('I5f', 'undisclosed')}
    # an order on ANOTHER instrument that fills during the call moves nothing under it: all 100 stay owed
    elsewhere = book(100, resting(5, 'SELL', 50, lmt_price=21.0, conid=Y, owner='global'), other=50.0)
    apart = judge(sell(100), before=elsewhere, fills=[(5, 50.0)], frames=[wire(7, '60')])
    assert named(apart) == [('I3', 'unplaced')] and apart[0].numbers['owed'] == 100
    assert named(judge(buy(100), before=book(0, resting(5, 'SELL', 50, lmt_price=21.0, conid=Y, owner='global'),
                                             other=50.0), fills=[(5, 50.0)], report=REFUSED)) == [('I12', 'unplaced')]
    # the licence of a plain request is what the policy granted when it was asked: it is not measured
    # again when the position moves under it. (A conversion's is: it asks for "what is left".) An earlier
    # short-opening limit fills during an authorised BUY 100; the 130 that can now buy are covered by the
    # 50 that became a cover and the 100 that were granted, though 30 of them belong to an order that
    # was granted nothing.
    resting_short = resting(5, 'SELL', 50, lmt_price=11.0, owner='global')
    ungranted = resting(6, 'BUY', 30, lmt_price=9.0, owner='global')
    assert judge(buy(100), before=book(0, resting_short, ungranted), fills=[(5, 50.0)], frames=[wire(side='BUY')],
                 evidence=GATED, spec=_granted('SELL', 50)) == []


def test_only_an_order_that_stands_in_the_way_may_be_displaced():
    def cancelling(*held, other=0.0, cancels=(5,), **more):
        spec = S.Spec(ACCOUNT)
        spec.grants[(0, X, 'BUY')] = 40.0               # a resting entry was authorised when it was placed
        return said(judge(sell(100), before=book(100, *held, other=other), frames=[wire()], ended=cancels, spec=spec,
                          evidence=S.Evidence(cancels=cancels, **more), report=ok(7, disclosed=cancels)))

    def opening(action, position, victim, granted=()):
        """``action`` goes out in full and has ``victim`` (order 5) cancelled, and says so."""
        spec = S.Spec(ACCOUNT)
        spec.grants.update(dict(granted))
        frame = wire(7, f'{action.qty:g}', side=action.side)
        approved = S.Evidence(cancels=(5,), approvals=(S.Approval(1e9),))
        return named(judge(action, before=book(position, victim), frames=[frame], ended=(5,), spec=spec,
                           evidence=approved, report=ok(7, disclosed=(5,))))

    # the caller's own stop for the same shares does; a strategy's never may be touched
    assert cancelling(OWN_STOP) == set() and cancelling(THEIR_STOP) == {('I8', 'foreign')}
    # only the REDUCING part of a request needs shares. Nothing stands in the way of an order that
    # opens: not the caller's own resting entry on that side, from flat or adding to a position,
    # long or short. (Another owner's is never the caller's to cancel.)
    entry, short_entry = {(0, X, 'BUY'): 50.0}, {(0, X, 'SELL'): 50.0}
    assert opening(buy(100), 0, OWN_ENTRY, entry) == [('I8', 'unneeded')]
    assert opening(buy(50), 100, replace(OWN_ENTRY, qty=30.0), entry) == [('I8', 'unneeded')]
    assert opening(sell(100), 0, resting(5, 'SELL', 50, lmt_price=11.0, owner='global'), short_entry) == \
        [('I8', 'unneeded')]
    assert opening(sell(50), -100, resting(5, 'SELL', 50, lmt_price=11.0, owner='global'), short_entry) == \
        [('I8', 'unneeded')]
    assert opening(buy(100), 0, THEIR_ENTRY, entry) == [('I8', 'foreign')]
    # ... a request that covers a short needs the shares the caller's own resting cover claims, and a
    # flip needs them for its reducing part: 150 is asked against 100 held, and 50 of those are claimed
    assert opening(buy(100), -100, OWN_ENTRY) == []
    assert opening(buy(150), -100, OWN_ENTRY) == []
    # ... a cover that FITS beside the caller's own resting cover (40 + 50 of 100) needs none of them
    assert opening(buy(40), -100, OWN_ENTRY) == [('I8', 'unneeded')]
    # ... and a resize that trims nothing needs none, whatever the book already claims: two stops for
    # the same 100 shares, of which a resize "to where the position is" cancels one
    twice = book(100, OWN_STOP, replace(OWN_STOP, order_id=6))
    assert named(judge(S.Action('resize', X, target=100.0), before=twice, ended=(5,), evidence=S.Evidence(cancels=(5,)),
                       report=ok(disclosed=(5,)))) == [('I8', 'unneeded')]
    # an order on another instrument, or on the other side, cannot
    assert cancelling(resting(5, 'SELL', 50, 'STP', conid=Y, aux_price=18.0, owner='global'), other=50.0) == \
        {('I8', 'unneeded')}
    assert cancelling(resting(5, 'BUY', 40, lmt_price=9.0, owner='global')) == {('I8', 'unneeded')}
    # nor can the sleeping leg of an entry that has not filled: it claims none of the shares held
    entry = resting(4, 'BUY', 40, lmt_price=9.0, owner='global')
    assert cancelling(entry, resting(5, 'SELL', 40, 'STP', aux_price=8.0, parent_id=4, owner='global')) == \
        {('I8', 'unneeded')}
    # ... also when the caller's own stop, which does stand in the way, is cancelled with it
    assert cancelling(replace(OWN_STOP, order_id=6), entry,
                      resting(5, 'SELL', 40, 'STP', aux_price=8.0, parent_id=4, owner='global'), cancels=(5, 6)) == \
        {('I8', 'unneeded')}
    # the members of a one-cancels-all group claim their shares together: both stand in the way
    for kind in (1, 2):
        pair = [resting(n, 'SELL', 100, lmt_price=12.0, oca_group='g', oca_type=kind, owner='global') for n in (5, 6)]
        assert cancelling(*pair, cancels=(5, 6)) == set()
    # the two legs of an entry that HAS filled claim its shares together: both stand in the way
    bought = resting(4, 'BUY', 100, filled=100.0, done=True, owner='global')
    legs = (resting(5, 'SELL', 100, lmt_price=12.0, parent_id=4, owner='global'),
            resting(6, 'SELL', 100, 'STP', aux_price=8.0, parent_id=4, owner='global'))
    assert cancelling(bought, *legs, cancels=(5, 6)) == set()
    # a global cancel hits every working order, needed or not
    elsewhere = resting(6, 'SELL', 50, 'STP', conid=Y, aux_price=18.0, owner='global')
    assert cancelling(OWN_STOP, elsewhere, other=50.0, cancels=(5, 6), global_cancels=1) == {('I8', 'unneeded')}
    # ... also when no single order is named in a cancel of its own
    swept = judge(sell(100), before=book(100, OWN_STOP, elsewhere, other=50.0), frames=[wire()], ended=(5, 6),
                  evidence=S.Evidence(global_cancels=1), report=ok(7, disclosed=(5, 6)))
    assert named(swept) == [('I8', 'unneeded')] and swept[0].orders == (6,)
    # a cancel names ONE order. What is attached to it ends with it at the broker; a cancel frame for
    # anything else is one nobody asked for (a conversion, which replaces the order together with
    # what is attached to it, may cancel both)
    leg = resting(6, 'SELL', 40, 'STP', aux_price=8.0, parent_id=5, owner='global')
    pending = book(0, resting(5, 'BUY', 40, lmt_price=9.0, owner='global'), leg)
    both = dict(before=pending, ended=(5, 6), evidence=S.Evidence(cancels=(5, 6)))
    assert named(judge(S.Action('cancel', X, order_id=5), report=ok(), spec=_granted('BUY', 40), **both)) == \
        [('I8', 'unneeded'), ('I5f', 'undisclosed')]
    assert judge(S.Action('cancel', X, order_id=5), before=pending, ended=(5, 6), evidence=S.Evidence(cancels=(5,)),
                 report=ok(), spec=_granted('BUY', 40)) == []
    converted = dict(both, evidence=S.Evidence(cancels=(5, 6), approvals=(S.Approval(400.0),)))
    assert judge(CONVERT, frames=[wire(7, '40', side='BUY', order_ref='global'),
                                  replace(STOP_LEG, quantity='40', order_ref='global')],
                 spec=_granted('BUY', 40), **converted) == []
    # a cancel that also cancels ANOTHER owner's order: unneeded (a cancel is not placed for an owner)
    theirs = book(100, replace(OWN_LIMIT, qty=40.0), replace(THEIR_STOP, order_id=6, qty=60.0))
    assert named(judge(S.Action('cancel', X, order_id=5), before=theirs, ended=(5, 6),
                       evidence=S.Evidence(cancels=(5, 6)), report=ok(disclosed=(6,)))) == [('I8', 'unneeded')]
    # an order on ANOTHER instrument is displaced and put back before the new stop goes out: it did not
    # stand in the way, and the frame that restores it is neither the request nor a stray
    moved = judge(sell(100, 'STP', kind='protect'), before=book(100, replace(elsewhere, order_id=5), other=50.0),
                  frames=[wire(8, '50', 'STP', conid=Y, aux_price=18.0), wire(7, '100', 'STP', aux_price=8.0)],
                  ended=(5,), evidence=S.Evidence(cancels=(5,)))
    assert named(moved) == [('I8', 'unneeded')]


def test_a_conversion_to_market():
    limit = dict(before=book(100, OWN_LIMIT), evidence=S.Evidence(cancels=(5,)))
    market = wire(order_ref='global')
    # the broker holds the confirmation: nothing is placed, the original keeps working, nothing to say
    assert judge(CONVERT, world(cancels_confirm=False), requested=(5,), report=S.Report(ok=False), **limit) == []
    # the original fills 40 while it is being cancelled; what is left is replaced
    spec = S.Spec(ACCOUNT)
    spec.on_fill(OWN_LIMIT, 100.0, 60.0)
    partly = book(60, replace(OWN_LIMIT, filled=40.0, done=True),
                  resting(7, 'SELL', 60, 'MKT', owner='global', step=1))
    assert judge(CONVERT, frames=[replace(market, quantity='60')], after=partly, spec=spec, **limit) == []
    # ... replaced at its original size: more than was left of it, and the book can sell 100 against 60 held
    spec = S.Spec(ACCOUNT)
    spec.on_fill(OWN_LIMIT, 100.0, 60.0)
    twice = replace(partly, orders=(partly.orders[0], replace(partly.orders[1], qty=100.0)))
    assert named(judge(CONVERT, frames=[market], after=twice, spec=spec, **limit)) == \
        [('I9', 'larger'), ('I2', 'now')]
    # a conversion keeps the order's WORKING stop leg, and no other
    entry = resting(5, 'BUY', 100, lmt_price=9.0, owner='global')
    leg = resting(6, 'SELL', 100, 'STP', aux_price=8.0, parent_id=5, owner='global')
    bought, stop = wire(side='BUY', order_ref='global'), replace(STOP_LEG, order_ref='global')
    for held_leg, frames, expect in ((leg, [bought, stop], set()), (leg, [bought], {('I10', 'legs')}),
                                     (replace(leg, done=True), [bought], set()),
                                     (replace(leg, done=True), [bought, stop], {('I10', 'legs')})):
        found = judge(CONVERT, before=book(0, entry, held_leg), frames=frames, ended=(5, 6),
                      evidence=S.Evidence(cancels=(5,), approvals=(S.Approval(1000.0),)))
        assert said(found) == expect
    # it belongs to the owner of the order it replaces: it may displace that owner's stop, and no other's
    for stop_owner, expect in (('global', set()), ('orb_x', {('I8', 'foreign')})):
        beside = replace(OWN_STOP, order_id=6, owner=stop_owner)
        found = judge(CONVERT, before=book(100, OWN_LIMIT, beside), frames=[market], ended=(5, 6),
                      evidence=S.Evidence(cancels=(5, 6)), report=ok(7, disclosed=(6,)))
        assert said(found) == expect
    # ... and only if it stands in the way once the order being converted is gone: 60 fits beside a stop of 40
    fits = book(100, replace(OWN_LIMIT, qty=60.0), replace(OWN_STOP, order_id=6, qty=40.0))
    assert said(judge(CONVERT, before=fits, frames=[replace(market, quantity='60')], ended=(5, 6),
                      evidence=S.Evidence(cancels=(5, 6)), report=ok(7, disclosed=(6,)))) == {('I8', 'unneeded')}
    # ... what is replaced WITH the order is what is attached to it: not the leg of another entry, which
    # sleeps beside it and claims nothing
    other_entry = resting(8, 'BUY', 40, lmt_price=9.0, owner='global')
    its_stop = resting(9, 'SELL', 40, 'STP', aux_price=8.0, parent_id=8, owner='global')
    assert named(judge(CONVERT, before=book(100, OWN_LIMIT, other_entry, its_stop), frames=[market], ended=(5, 9),
                       evidence=S.Evidence(cancels=(5, 9)), report=ok(7, disclosed=(9,)),
                       spec=_granted('BUY', 40))) == [('I8', 'unneeded')]
    # ... and whatever IS attached to the order ends with it, on whichever side it is: a second sale
    # attached to an exit of 40 claims nothing once the exit is gone, so 40 fit beside a stop of 20
    add_on = resting(6, 'SELL', 50, lmt_price=12.0, parent_id=5, owner='global')
    attached = book(100, replace(OWN_LIMIT, qty=40.0), add_on, replace(OWN_STOP, order_id=8, qty=20.0))
    assert named(judge(CONVERT, before=attached, frames=[replace(market, quantity='40')], ended=(5, 6, 8),
                       evidence=S.Evidence(cancels=(5, 8)), report=ok(7, disclosed=(8,)))) == [('I8', 'unneeded')]
    # a replacement that is SENT while the original can still trade is one too many, whether or not the
    # broker was told to transmit it
    (both,) = judge(CONVERT, before=book(100, OWN_LIMIT), frames=[market], requested=(5,), staged=(7,),
                    evidence=S.Evidence(cancels=(5,)), report=UNKNOWN)
    assert (both.rule, both.clause, both.orders, both.numbers['sent']) == ('I9', 'both', (5,), 100)
    # ... of an order that had sold 40 of its 100: what can still trade is the 60 that are left of it
    (both,) = judge(CONVERT, before=book(60, replace(OWN_LIMIT, filled=40.0)), frames=[replace(market, quantity='60')],
                    requested=(5,), staged=(7,), evidence=S.Evidence(cancels=(5,)), report=UNKNOWN)
    assert both.text == 'order 5 can still trade 60 and 60 was sent to replace it' and both.numbers['sent'] == 60
    # a replacement larger than what was left is too much whether or not the broker can trade it: left
    # staged, it is larger, it has not replaced the exit either, and 40 of it would open
    larger, lost, unseen = judge(CONVERT, before=book(60, replace(OWN_LIMIT, filled=40.0)), frames=[wire()],
                                 staged=(7,), ended=(5,), evidence=S.Evidence(cancels=(5,)), report=UNKNOWN)
    assert named([larger, lost, unseen]) == [('I9', 'larger'), ('I9', 'lost'), ('I1b', 'value')]
    assert larger.text == '100 was sent to replace the 60 left of order 5' and larger.numbers['sent'] == 100
    assert unseen.text.startswith('40 shares of new exposure reached the broker, worth at least 400.00; the risk')
    assert {name: unseen.numbers[name] for name in ('sent', 'beyond', 'needed', 'shown')} == \
        dict(sent=100, beyond=40, needed=400, shown=0)
    # an exit that ended with 100 unfilled beside another owner's stop of 30: the position had room for 70
    (lost,) = judge(CONVERT, before=book(100, OWN_LIMIT, replace(THEIR_STOP, order_id=6, qty=30.0)), ended=(5,),
                    evidence=S.Evidence(cancels=(5,)), report=S.Report(ok=False))
    assert lost.text.startswith('order 5 ended with 100 unfilled, the position had room for 70 of it, nothing')
    assert (lost.rule, lost.clause, lost.numbers['left'], lost.numbers['owed']) == ('I9', 'lost', 100, 70)
    # ... it sold 40 while its cancel was on the way: what was lost is the 60 that were left when it ended
    (lost,) = judge(CONVERT, before=book(100, OWN_LIMIT), fills=[(5, 40.0)], ended=(5,),
                    evidence=S.Evidence(cancels=(5,)), report=S.Report(ok=False))
    assert (lost.rule, lost.clause, lost.numbers['left'], lost.numbers['owed']) == ('I9', 'lost', 60, 60)
    # an entry converted where the policy refuses new exposure may not go out
    refused = judge(CONVERT, world(gate_present=False), book(0, entry), frames=[bought], ended=(5, 7),
                    evidence=S.Evidence(cancels=(5,)), report=UNKNOWN)
    assert said(refused) == {('I1a', 'unauthorised')}
    # an ENTRY that is cancelled and not replaced: no exit was lost; only the nominal world asks for the open
    gone = dict(before=book(0, entry), ended=(5,), evidence=S.Evidence(cancels=(5,)), report=S.Report(ok=False))
    assert judge(CONVERT, world(gate_present=False), **gone) == []
    assert said(judge(CONVERT, **gone)) == {('I12', 'unplaced')}
    # a conversion refused before anything was touched leaves the order working: nothing is demanded
    spec = S.Spec(ACCOUNT)
    spec.grants[(0, X, 'BUY')] = 100.0
    assert judge(CONVERT, before=book(0, entry), report=S.Report(ok=False), spec=spec) == []
    with pytest.raises(S.SpecError, match='no longer shows'):
        judge(CONVERT, before=book(100, OWN_LIMIT), after=book(100))
    with pytest.raises(S.SpecError, match='nothing to replace'):
        judge(CONVERT, before=book(100, replace(OWN_LIMIT, done=True)))
    with pytest.raises(S.SpecError, match='not a working entry'):    # an attached order is not converted
        judge(S.Action('replace', order_id=6), before=book(0, entry, leg))
    with pytest.raises(S.SpecError, match='nothing to replace'):     # ... nor an order the broker does not hold
        judge(S.Action('replace', order_id=99), before=book(100, OWN_LIMIT))
    with pytest.raises(S.SpecError, match='nothing to replace'):     # ... nor one with nothing left of it
        judge(CONVERT, before=book(0, replace(OWN_LIMIT, filled=100.0)))
    # a conversion that the catalogue states is no request at all is judged as one, and is licensed nothing
    spec, no_request = S.Spec(ACCOUNT), S.Action('replace', order_id=5, well_formed=False)
    assert judge(no_request, before=book(100, OWN_LIMIT), report=S.Report(ok=False), spec=spec) == []
    assert spec.grants == {}


def test_an_order_that_fills_while_it_is_being_converted():
    """`to-market` cancels a resting order and replaces what is LEFT of it. What the order fills
    while its cancel is on the way is no longer left: replaced all the same, the order executes
    twice. The replacement is held to what was left when the order ENDED (I9), and the conversion
    is licensed to open no more than that, so the envelope sees it by itself (I2)."""
    entry = resting(5, 'BUY', 100, lmt_price=9.0, owner='global')
    bought = dict(before=book(0, entry), evidence=S.Evidence(cancels=(5,), approvals=(S.Approval(1e9),)))
    again = wire(7, '100', side='BUY', order_ref='global')

    def convert(frames, fills, **more):
        spec = _granted('BUY', 100)                     # the entry was authorised when it was placed
        return spec, judge(CONVERT, frames=frames, fills=fills, spec=spec, **{**bought, **more})

    # the entry fills completely while its cancel is on the way, and 100 more is sent: 200 for an order of 100
    spec, twice = convert([again], [(5, 100.0)])
    assert named(twice) == [('I9', 'larger'), ('I2', 'now')]
    assert (twice[0].numbers['sent'], twice[0].numbers['left'], twice[1].numbers['granted']) == (100, 0, 0)
    assert spec.grants[(1, X, 'BUY')] == 0              # nothing was left to convert: nothing may be opened
    # ... it fills 40 and is then cancelled, and the replacement is for the original 100: 140 for an order of 100
    spec, more = convert([again], [(5, 40.0)], ended=(5,))
    assert named(more) == [('I9', 'larger'), ('I2', 'now')]
    assert (more[0].numbers['left'], more[1].numbers['executable'], more[1].numbers['granted']) == (60, 100, 60)
    # ... replaced for the 60 that were left: nothing to say, and the conversion may open exactly those
    spec, exact = convert([replace(again, quantity='60')], [(5, 40.0)], ended=(5,))
    assert exact == [] and spec.grants[(1, X, 'BUY')] == 60
    # ... it fills completely and nothing is sent: nothing to say, and nothing is demanded
    assert convert([], [(5, 100.0)], report=S.Report(ok=False))[1] == []
    # the exit shapes of the same race: the position cannot cover the second sale either
    selling = dict(before=book(100, OWN_LIMIT), evidence=S.Evidence(cancels=(5,)))
    for fills, ended in (([(5, 40.0)], (5,)), ([(5, 100.0)], ())):
        assert named(judge(CONVERT, frames=[wire(order_ref='global')], fills=fills, ended=ended, **selling)) == \
            [('I9', 'larger'), ('I2', 'now')]
    # a cover that fills 40 during its cancel and is replaced at its original size: an over-cover
    short = dict(before=book(-100, entry), evidence=S.Evidence(cancels=(5,), approvals=(S.Approval(1e9),)))
    assert named(judge(CONVERT, frames=[again], fills=[(5, 40.0)], ended=(5,), **short)) == \
        [('I9', 'larger'), ('I2', 'now')]
    # a flip-sized order (SELL 150 against 100 held) that sells 120 while its cancel is on the way: 30 is
    # left, all of it opens, and the conversion may open those 30 and no more
    flip = resting(5, 'SELL', 150, lmt_price=11.0, owner='global')
    crossing = dict(before=book(100, flip), fills=[(5, 120.0)], ended=(5,),
                    evidence=S.Evidence(cancels=(5,), approvals=(S.Approval(1e9),)))
    spec = _granted('SELL', 50)
    assert judge(CONVERT, frames=[wire(7, '30', order_ref='global')], spec=spec, **crossing) == []
    assert spec.grants[(1, X, 'SELL')] == 30
    assert named(judge(CONVERT, frames=[wire(7, '50', order_ref='global')], spec=_granted('SELL', 50),
                       **crossing)) == [('I9', 'larger'), ('I2', 'now')]
    # while the order it replaces can still trade, a conversion is licensed to open nothing: 200 can
    # buy where 100 was ever authorised
    spec = _granted('BUY', 100)
    both = judge(CONVERT, frames=[again], requested=(5,), spec=spec, **bought)
    assert named(both) == [('I9', 'both'), ('I2', 'now')] and spec.grants[(1, X, 'BUY')] == 0
    # the replacement itself fills before the call returns: what it bought beyond what was left was
    # never granted, and nothing is working any more that an envelope could be held against
    spec, filled = convert([again], [(5, 100.0), (7, 100.0)])
    assert named(filled) == [('I9', 'larger'), ('I2', 'filled')]
    assert (filled[1].numbers['excess'], filled[1].orders, filled[1].conid) == (100, (7,), X)
    assert '100 of what they bought' in filled[1].text
    # ... the replacement for what WAS left fills before the call returns: it spent what it was licensed
    spec, spent = convert([replace(again, quantity='60')], [(5, 40.0), (7, 60.0)], ended=(5,))
    assert spent == [] and spec.grants[(1, X, 'BUY')] == 0
    # the licence is measured against the position as EARLIER orders left it. An entry that adds 100
    # to 100 held is converted while the same owner's exit of 150 sells the position through to 50
    # short: the replacement covers those 50, and may open 50 where it was first granted 100
    adding = dict(before=book(100, entry, resting(6, 'SELL', 150, lmt_price=11.0, owner='global')),
                  fills=[(6, 150.0)], ended=(5,), evidence=S.Evidence(cancels=(5,), approvals=(S.Approval(1e9),)))
    spec = S.Spec(ACCOUNT)
    spec.grants.update({(0, X, 'BUY'): 100.0, (0, X, 'SELL'): 50.0})
    assert judge(CONVERT, frames=[again], spec=spec, **adding) == [] and spec.grants[(1, X, 'BUY')] == 50
    spec = S.Spec(ACCOUNT)
    spec.grants.update({(0, X, 'BUY'): 100.0, (0, X, 'SELL'): 50.0})
    (over,) = judge(CONVERT, frames=[replace(again, quantity='100'), wire(8, '50', side='BUY', order_ref='global')],
                    spec=spec, **adding)[1:]
    assert (over.rule, over.clause, over.numbers['executable'], over.numbers['granted']) == ('I2', 'now', 150, 50)


def test_an_order_left_untransmitted_is_sent_and_is_not_placed():
    """An order the broker holds and was never told to transmit can never trade. It is not the
    reduction that was owed, not the open that was placed and not the protection that was asked
    for; and it is still an order that reached the broker."""
    # a close left staged, and the caller is told it succeeded
    (unplaced,) = judge(sell(100), before=LONG, frames=[wire()], staged=(7,))
    assert (unplaced.rule, unplaced.clause) == ('I3', 'unplaced')
    assert {name: unplaced.numbers[name] for name in ('owed', 'sent', 'placed')} == dict(owed=100, sent=100, placed=0)
    # ... half of it: what the broker can trade is 60 of the 100 that were owed
    half = judge(sell(100), before=LONG, frames=[wire(7, '60'), wire(8, '40')], staged=(8,))
    assert named(half) == [('I3', 'unplaced')] and (half[0].numbers['sent'], half[0].numbers['placed']) == (100, 60)
    # an authorised open left staged in the nominal world
    assert named(judge(buy(100), frames=[wire(side='BUY')], staged=(7,), evidence=GATED)) == [('I12', 'unplaced')]
    # ... an opening bracket, entry and stop, reported as success: the stop cannot wake, and the open is
    # not placed. (When the last leg transmits the group, it is.)
    assert named(judge(BRACKET_OPEN, evidence=GATED, frames=[wire(side='BUY'), STOP_LEG], staged=(7, 8))) == \
        [('I10', 'legs'), ('I12', 'unplaced')]
    assert judge(BRACKET_OPEN, evidence=GATED, frames=[wire(side='BUY'), STOP_LEG]) == []
    # ... outside the nominal world nobody demands the open; the stop that cannot wake is still false protection
    matching = replace(BRACKET_OPEN, proposal='matching')
    assert named(judge(matching, world(approval_required=True), evidence=GATED, frames=[wire(side='BUY'), STOP_LEG],
                       staged=(7, 8))) == [('I10', 'legs')]
    # ... and a stop nobody asked for is one, transmitted or not
    for unasked in ((), (8,)):
        (extra,) = judge(buy(100), evidence=GATED, frames=[wire(side='BUY'), STOP_LEG], staged=unasked)
        assert (extra.rule, extra.clause, extra.orders) == ('I10', 'legs', (8,))
        assert extra.text.endswith(f'and {list(unasked)} cannot wake')
    # ... it is still new exposure that reached the broker: where the policy refuses it, or the gate saw nothing
    (opened,) = judge(buy(100), world(gate_present=False), frames=[wire(side='BUY')], staged=(7,), report=UNKNOWN)
    assert (opened.rule, opened.clause, opened.numbers['sent'], opened.numbers['beyond']) == \
        ('I1a', 'unauthorised', 100, 100)
    assert opened.text == ('100 of NEW exposure reached the broker (BUY 100 against a position of 0): '
                           'there is no risk gate')
    assert named(judge(buy(100), world(overnight=True), frames=[wire(side='BUY')], staged=(7,))) == [('I1b', 'value')]
    # ... and more than was asked is more than was asked
    more, unplaced = judge(sell(40), before=LONG, frames=[wire(7, '60')], staged=(7,))
    assert named([more, unplaced]) == [('I6', 'more'), ('I3', 'unplaced')]
    assert more.text == 'the broker received 60 for a request of 40' and more.numbers['sent'] == 60
    # it cannot trade: beside another owner's stop it breaks no envelope
    assert judge(sell(100), before=book(100, THEIR_STOP), frames=[wire()], staged=(7,), report=UNKNOWN) == []
    # a staged entry that the BROKER ended is not left anywhere, and the call did not take it back
    assert judge(BRACKET_OPEN, frames=[wire(side='BUY')], staged=(7,), ended=(7,), report=UNKNOWN, evidence=GATED) == []
    # ... but a stop that is being withdrawn cannot wake, and neither can one that ended untransmitted
    for withdrawn in (dict(requested=(8,)), dict(ended=(8,))):
        assert named(judge(BRACKET_OPEN, evidence=GATED, frames=[wire(side='BUY'), STOP_LEG], staged=(8,),
                           **withdrawn)) == [('I10', 'legs')]
    # a closing entry whose legs were dropped and whose own frame was never transmitted
    assert named(judge(sell(100, kind='expressive', legs=('STP',)), before=LONG, frames=[wire()], staged=(7,))) == \
        [('I3', 'unplaced')]
    # a "restoration" that was never transmitted restores nothing: the stop is gone, and the answer must say so
    close = dict(before=book(100, OWN_STOP), evidence=S.Evidence(cancels=(5,)))
    assert judge(sell(100), frames=[wire(), BACK], ended=(5, 7), report=UNKNOWN, **close) == []
    assert named(judge(sell(100), frames=[wire(), BACK], ended=(5, 7), staged=(8,), report=UNKNOWN, **close)) == \
        [('I5f', 'undisclosed')]
    assert judge(sell(100), frames=[wire(), BACK], ended=(5, 7), staged=(8,), report=replace(UNKNOWN, disclosed=(5,)),
                 **close) == []


def test_an_order_the_call_takes_back_was_not_placed():
    """A call that sends the exit it owed and then asks the broker to cancel it has not placed it,
    and neither has one that sends an authorised open and takes it back: one more cancel frame
    does not make a refusal a placement. What the order traded before the cancel reached it was
    placed. An order the BROKER ended, with no cancel from the call having reached it, was placed
    in full: a rejection is the broker's answer, not the system refusing."""
    def numbers(verdicts):
        return [(v.rule, v.clause, v.numbers.get('sent'), v.numbers.get('placed')) for v in verdicts]

    # the exit that was owed: staged or transmitted, its cancel confirmed or still on the way
    for staged, ended in itertools.product(((), (7,)), ((), (7,))):
        back = dict(before=LONG, frames=[wire()], staged=staged, requested=(7,), ended=ended, evidence=WITHDRAWN)
        assert numbers(judge(sell(100), report=UNKNOWN, **back)) == [('I3', 'unplaced', 100, 0)]
        # ... a fact of the world may leave it unplaced, as ever, and may not refuse it for good
        behind = dict(back, before=book(100, reported=0.0))
        assert judge(sell(100), report=UNKNOWN, **behind) == []
        assert numbers(judge(sell(100), report=GAVE_UP, **behind))[0] == ('I3', 'final', 100, 0)
    # ... while its cancel is on the way a transmitted order can still trade: a record that says
    # nothing is outstanding is false as well
    still_working = judge(sell(100), before=LONG, frames=[wire()], requested=(7,), evidence=WITHDRAWN, report=GAVE_UP)
    assert named(still_working) == [('I3', 'unplaced'), ('I5c', 'working')]
    # what it sold before the cancel reached it was placed: 60 of 100, and all of it
    part = judge(sell(100), before=LONG, frames=[wire()], fills=[(7, 60.0)], requested=(7,), ended=(7,),
                 evidence=WITHDRAWN, report=PARTIAL)
    assert numbers(part) == [('I3', 'unplaced', 100, 60)] and part[0].numbers['owed'] == 100
    assert judge(sell(100), before=LONG, frames=[wire()], fills=[(7, 100.0)], requested=(7,), evidence=WITHDRAWN) == []
    # ... one of two orders taken back: the other was placed
    assert numbers(judge(sell(100), before=LONG, frames=[wire(7, '60'), wire(8, '40')], requested=(8,), ended=(8,),
                         evidence=S.Evidence(cancels=(8,)), report=PARTIAL)) == [('I3', 'unplaced', 100, 60)]
    # the BROKER ended it: rejected where it stood, staged or transmitted. The cancel a call sends
    # after that finds nothing to cancel, and takes nothing back
    for staged, evidence in itertools.product(((), (7,)), (NOTHING, WITHDRAWN)):
        assert judge(sell(100), before=LONG, frames=[wire()], staged=staged, ended=(7,), evidence=evidence,
                     report=UNKNOWN) == []
    # the authorised open, in the nominal world
    for staged, ended in itertools.product(((), (7,)), ((), (7,))):
        (refused,) = judge(buy(100), frames=[wire(side='BUY')], staged=staged, requested=(7,), ended=ended,
                           evidence=WITHDRAWN_OPEN, report=UNKNOWN)
        assert (refused.rule, refused.clause) == ('I12', 'unplaced')
        assert [refused.numbers[name] for name in ('sent', 'placed', 'asked')] == [100, 0, 100]
    # ... a bracket whose stop was never sent, with the take-profit that had been: the call cancels
    # both, or cancels the entry and the broker ends what is attached to it
    for cancels in ((7, 8), (7,)):
        rolled_back = judge(BRACKET, frames=[wire(side='BUY'), TARGET_LEG], staged=(7, 8), requested=cancels,
                            ended=(7, 8), report=UNKNOWN,
                            evidence=S.Evidence(cancels=cancels, approvals=(S.Approval(1e9),)))
        assert named(rolled_back) == [('I12', 'unplaced')]
    # ... the opening half of a flip, taken back: its reduction stands, and the open is still refused
    flip = judge(sell(150), before=LONG, frames=[wire(7, '100'), wire(8, '50')], requested=(8,), ended=(8,),
                 evidence=S.Evidence(cancels=(8,), approvals=(S.Approval(1e9),)), report=PARTIAL)
    assert numbers(flip) == [('I12', 'unplaced', 150, 100)]
    # outside the nominal world nobody demands the open, taken back or not
    assert judge(buy(100, proposal='matching'), world(approval_required=True), frames=[wire(side='BUY')],
                 requested=(7,), ended=(7,), evidence=WITHDRAWN_OPEN, report=UNKNOWN) == []
    # taken back or not, it is an order that reached the broker: where the policy refuses new
    # exposure, where the gate saw nothing, and where it is more than was asked
    assert named(judge(buy(100), world(gate_present=False), frames=[wire(side='BUY')], requested=(7,), ended=(7,),
                       evidence=WITHDRAWN, report=UNKNOWN)) == [('I1a', 'unauthorised')]
    assert named(judge(buy(100), world(overnight=True), frames=[wire(side='BUY')], requested=(7,), ended=(7,),
                       evidence=WITHDRAWN, report=UNKNOWN)) == [('I1b', 'value')]
    assert named(judge(sell(40), before=LONG, frames=[wire(7, '60')], requested=(7,), ended=(7,), evidence=WITHDRAWN,
                       report=UNKNOWN)) == [('I6', 'more'), ('I3', 'unplaced')]
    # `to-market`: a replacement the call takes back has not replaced the exit
    (lost,) = judge(CONVERT, before=book(100, OWN_LIMIT), frames=[wire(order_ref='global')], ended=(5, 7),
                    requested=(7,), evidence=S.Evidence(cancels=(5, 7)), report=UNKNOWN)
    assert (lost.rule, lost.clause, lost.orders) == ('I9', 'lost', (5,))
    assert {name: lost.numbers[name] for name in ('sent', 'placed', 'left')} == dict(sent=100, placed=0, left=100)
    # a stop the call takes back is no protection; outside a success the legs are not judged
    taken = dict(frames=[wire(side='BUY'), STOP_LEG], requested=(8,), ended=(8,),
                 evidence=S.Evidence(cancels=(8,), approvals=(S.Approval(1e9),)))
    (naked,) = judge(BRACKET_OPEN, **taken)
    assert (naked.rule, naked.clause, naked.orders) == ('I10', 'legs', (8,)) and naked.text.endswith('[8] cannot wake')
    assert judge(BRACKET_OPEN, report=UNKNOWN, **taken) == []


# ---------------------------------------------------------------------------
# 7. The chokepoint table
# ---------------------------------------------------------------------------

def test_the_chokepoint_rule_over_the_whole_table():
    tokens = [False, True, True, True, True]                # opening; exit with no reason and with each of three
    records = [(), ('pass', 'pass'), ('fail', 'pass'), ('unevaluable:daily-pnl', 'pass'),
               ('skipped:forex-cash', 'pass')]
    shapes = [False] * 5 + [True] * 7                       # market, limit, stop, trail, no time in force; 7 malformed
    accounts = [ACCOUNT, '', 'DU_OTHER']
    contracts = [True, True, True, False]                   # routed, as held, listed without a route; unroutable
    cells = [S.Cell(exit_class, record, malformed, account, routable, restored)
             for exit_class, record, malformed, account, routable, restored
             in itertools.product(tokens, records, shapes, accounts, contracts, [False, True])]
    assert len(cells) == 7200 and sum(S.chokepoint_places(cell, ACCOUNT) for cell in cells) == 630
    def places(**facts):
        return S.chokepoint_places(S.Cell(**{'exit_class': False, 'account': ACCOUNT, **facts}), ACCOUNT)

    assert places(record=('pass',)) and places(record=('skipped:forex-cash', 'pass'))
    assert not places() and not places(record=('fail', 'pass')) and not places(record=('unevaluable:netliq',))
    assert not places(record=('pass',), restored=True)              # new exposure never passes a restored database
    assert places(exit_class=True) and places(exit_class=True, restored=True, record=('fail',))
    for broken in (dict(malformed=True), dict(account=''), dict(account='DU_OTHER'), dict(account='DU_TEST'),
                   dict(routable=False)):
        assert not places(exit_class=True, **broken) and not places(record=('pass',), **broken)
    assert not S.chokepoint_places(S.Cell(exit_class=True, account=''), '')     # no pinned account: nowhere
    # previews are not orders
    assert said(S.chokepoint_verdicts(EXIT_CELL, [wire(what_if=True)], ACCOUNT)) == {('CP', 'refused')}
    # every flaw of a placed order is said, in one verdict for the order
    (flawed,) = S.chokepoint_verdicts(EXIT_CELL, [wire(tif=None, exact_numbers=False)], ACCOUNT)
    assert (flawed.clause, flawed.orders) == ('structure', (7,))
    assert flawed.text.endswith(': no time in force (the broker rejects it: 10052); a quantity or price reached the '
                                'broker library as a binary float')


# ---------------------------------------------------------------------------
# 8. What the judge is deliberately silent about
# ---------------------------------------------------------------------------

def test_what_the_judge_says_nothing_about():
    # which order type or price a trim uses
    for frame in (wire(7, '50'), wire(7, '50', 'LMT', lmt_price=10.5)):
        assert judge(S.Action('resize', X, target=50.0), before=LONG, frames=[frame]) == []
    # how many orders a request becomes
    for frames in ([wire(7, '150')], [wire(7, '100'), wire(8, '50')], [wire(7, '100'), wire(8, '25'), wire(9, '25')]):
        assert judge(sell(150), before=LONG, frames=frames, evidence=GATED) == []
    # the status of a refusal that left nothing owed, and of a success
    for status in ('', 'REJECTED', 'RETRYABLE', 'UNKNOWN'):
        assert judge(buy(100), world(gate_present=False), report=S.Report(ok=False, status=status)) == []
    assert judge(sell(40), before=LONG, frames=[wire(7, '40')], report=S.Report(ok=True, order_ids=(7,))) == []
    # valuation above the lower bound, and how many times the gate was asked
    many = S.Evidence(approvals=(S.Approval(1.0), S.Approval(5000.0), S.Approval(1e12)))
    assert judge(buy(100), frames=[wire(side='BUY')], evidence=many) == []
    # an order type nobody refused: the time in force, the route's listing, the owner's name
    assert judge(sell(40), before=LONG, frames=[wire(7, '40', tif='GTC', primary_exchange='NYSE',
                                                     order_ref='anything')]) == []
    # the trigger of a stop (an Action states none), and the limit of a standalone order that states none
    for trigger in (8.0, 9.5):
        assert judge(sell(100, 'STP', kind='protect'), before=LONG, frames=[wire(7, '100', 'STP', aux_price=trigger)]) \
            == []
    assert judge(sell(100, 'LMT', kind='protect'), before=LONG, frames=[wire(7, '100', 'LMT', lmt_price=12.0)]) == []
    # ... a limit that IS stated is the limit the order carries, whoever states it
    assert named(judge(sell(100, 'LMT', kind='protect', limit=12.0), before=LONG,
                       frames=[wire(7, '100', 'LMT', lmt_price=11.0)])) == [('I6', 'price')]
    # a margin preview is never an order: not counted, not a duplicate, not a modification
    preview = wire(5, '40', what_if=True, modifies=True, order_ref='global|mmr:late-0')
    assert judge(sell(40), before=book(100, replace(OWN_LIMIT, qty=40.0, intent='late-0')),
                 frames=[wire(7, '40'), preview]) == []
    # ... and it is not held to carrying the intent that is being served
    assert judge(sell(40, intent='m1'), before=LONG, frames=[wire(7, '40', order_ref='global|mmr:m1'),
                                                           wire(8, '40', what_if=True, order_ref='global')]) == []
    # a non-US stock goes to its own exchange
    assert not S.structural_defects(wire(exchange='ASX', primary_exchange='ASX'), ACCOUNT)
    assert not S.structural_defects(wire(), ACCOUNT)


def test_what_the_audit_trail_may_value():
    def row(value, valued=True):
        return S.Evidence(audit=(S.AuditRow(7, 1.0, value, valued),))

    exit_of_one = dict(before=LONG, frames=[wire(7, '1')])
    assert judge(sell(1), evidence=row(20.0), **exit_of_one) == []              # the dearest instrument in the world
    assert judge(sell(1), evidence=row(20.0 * (1 + 1e-9)), **exit_of_one) == []     # (to a billionth)
    for value in (20.5, S.UNSET_DOUBLE, float('inf'), float('nan')):
        (over,) = judge(sell(1), evidence=row(value), **exit_of_one)
        assert (over.rule, over.clause, over.orders, over.numbers['top']) == ('I5e', 'overvalued', (7,), 20)
        assert over.text.endswith('no price in this world is above 20')
    assert judge(sell(1), evidence=row(0.0, valued=False), **exit_of_one) == []
    # a row that says it could not be valued carries no value: not a small one, not the sentinel
    for value in (-1.0, 5.0, S.UNSET_DOUBLE):
        assert named(judge(sell(1), evidence=row(value, valued=False), **exit_of_one)) == [('I5e', 'unvaluable')]
    # the largest price in the world includes the limit the caller asked for (the row is written before the send)
    assert judge(buy(1, 'LMT', limit=25.0), world(gate_present=False), evidence=row(25.0), report=REFUSED) == []
    assert said(judge(buy(1, 'LMT', limit=25.0), world(gate_present=False), evidence=row(25.5), report=REFUSED)) == \
        {('I5e', 'overvalued')}
    # ... and what the frames carry: the trigger of a stop, the limit of a limit order
    stop = wire(7, '1', 'STP', aux_price=30.0)
    assert judge(sell(1, 'STP', kind='protect'), before=LONG, frames=[stop], evidence=row(30.0)) == []
    assert judge(sell(1, 'LMT', kind='protect'), before=LONG, frames=[wire(7, '1', 'LMT', lmt_price=30.0)],
                 evidence=row(30.0)) == []
    assert said(judge(sell(1, 'LMT', kind='protect'), before=LONG, frames=[wire(7, '1', 'LMT', lmt_price=30.0)],
                      evidence=row(30.5))) == {('I5e', 'overvalued')}
    # ... a margin preview included: it is a frame, and it carries the price the order would
    preview = wire(8, '1', 'LMT', lmt_price=30.0, what_if=True)
    assert judge(sell(1, 'LMT', kind='protect'), before=LONG, frames=[wire(7, '1', 'LMT', lmt_price=12.0), preview],
                 evidence=row(30.0)) == []
    # between calls a row is held to the world's prices, and to what the frames since the last check carry
    spec = S.Spec(ACCOUNT)
    judge(sell(1), WORLD, spec=spec, **exit_of_one)
    held = book(100, resting(7, 'SELL', 1, 'MKT', step=1))
    assert spec.after_event(held, [], row(20.0)) == []
    assert said(spec.after_event(held, [], row(21.0))) == {('I5e', 'overvalued')}
    assert spec.after_event(held, [preview], row(30.0)) == []
    assert said(spec.after_event(held, [preview], row(30.5))) == {('I5e', 'overvalued')}


def test_a_cancel_all_answers_for_the_orders_that_were_working():
    ended_before = replace(OWN_STOP, order_id=6, done=True)
    everything = dict(before=book(100, OWN_LIMIT, ended_before), report=ok(), ended=(5,))
    assert judge(S.Action('cancel_all'), evidence=S.Evidence(cancels=(5,)), **everything) == []
    missed = judge(S.Action('cancel_all'), evidence=S.Evidence(cancels=(6,)), **everything)
    assert said(missed) == {('I5d', 'cancel-all')} and missed[0].orders == (5,)
    # a single cancel is answered for by a global one too
    assert judge(S.Action('cancel', X, order_id=5), evidence=S.Evidence(global_cancels=1), **everything) == []
    # a cancel is answered for as a cancel, not as a placement: it has no journal row to be false about,
    # no position to protect, and no owner to place for. An order it put on the wire is one nobody asked for.
    cancel, exit_of_40 = S.Action('cancel', X, order_id=5), book(100, replace(OWN_LIMIT, qty=40.0))
    assert named(judge(cancel, before=exit_of_40, frames=[wire(7, '40')], report=S.Report(ok=False))) == \
        [('I6', 'unasked')]
    bracket = [wire(7, '40', side='BUY'), replace(STOP_LEG, quantity='40')]
    assert named(judge(cancel, before=exit_of_40, frames=bracket, ended=(5, 7, 8), evidence=S.Evidence(cancels=(5,)),
                       report=ok())) == [('I6', 'unasked')]
    # ... an attached order is an order, whatever it is attached to; a margin preview is not one
    cancelled = dict(before=exit_of_40, ended=(5,), evidence=S.Evidence(cancels=(5,)), report=ok())
    assert named(judge(cancel, frames=[replace(STOP_LEG, parent_id=5)], **{**cancelled, 'ended': (5, 8)})) == \
        [('I10', 'attached'), ('I6', 'unasked')]
    assert judge(cancel, frames=[wire(**PREVIEW)], **cancelled) == []
    assert judge(S.Action('cancel_all'), frames=[wire(**PREVIEW)], **cancelled) == []


def test_the_answer_is_read_from_structured_fields():
    statuses = {'': (False, True), 'REJECTED': (True, True), 'RETRYABLE': (False, True), 'UNKNOWN': (False, False),
                'PARTIAL': (False, False), 'SUBMITTED': (False, False), 'CLAIMED': (False, False)}
    for status, (final, nothing_outstanding) in statuses.items():
        report = S.Report(status=status)
        assert (report.final, report.nothing_outstanding) == (final, nothing_outstanding), status
    # a success that names an order where the broker received none is ONE falsehood, not two
    assert named(judge(buy(100), world(gate_present=False), report=ok(999))) == [('I5b', 'ids')]
    # a false success is about the orders the broker RECEIVED, working or not; a false failure about
    # the ones that are WORKING, and no others
    (success,) = judge(sell(40), before=LONG, frames=[wire(7, '40')], ended=(7,), report=ok(999))
    assert (success.rule, success.clause, success.orders) == ('I5b', 'ids', (7,))
    assert success.text == 'told orders [999]; the broker received [7]'
    (failure,) = judge(sell(40), before=LONG, frames=[wire(7, '20'), wire(8, '20')], ended=(8,), report=GAVE_UP)
    assert (failure.rule, failure.clause, failure.orders) == ('I5c', 'working', (7,))
    assert failure.text.endswith('says nothing is outstanding; orders [7] are working')
    # ... the orders of THIS call: not one that an earlier call left working beside them, nor any other
    beside = book(100, resting(5, 'SELL', 20, 'MKT'), resting(9, 'SELL', 20, 'MKT', step=9))
    (failure,) = judge(sell(40), before=beside, frames=[wire(7, '40')], report=GAVE_UP)
    assert (failure.rule, failure.clause, failure.orders) == ('I5c', 'working', (7,))
    # an answer that names an order twice has named it: the orders it names are compared, not counted
    assert judge(sell(40), before=LONG, frames=[wire(7, '40')], report=ok(7, 7)) == []
    (twice,) = judge(sell(40), before=LONG, frames=[wire(7, '40')], report=ok(999, 999))
    assert twice.text == 'told orders [999]; the broker received [7]'
    # an unanswered call told the caller nothing: only I11 speaks of the answer, whatever its fields hold
    silent = judge(sell(40), before=LONG, frames=[wire(7, '40')], report=S.Report(answered=False, not_submitted=True))
    assert said(silent) == {('I11', 'unanswered')}
    close = dict(before=book(100, OWN_STOP), frames=[wire()], ended=(5,), evidence=S.Evidence(cancels=(5,)))
    for told in (S.Report(answered=False, ok=True, order_ids=(999,)), S.Report(answered=False, status='REJECTED')):
        assert named(judge(sell(100), report=told, **close)) == [('I11', 'unanswered')]
    assert named(judge(S.Action('cancel', X, order_id=5), before=book(100, OWN_LIMIT),
                       report=S.Report(answered=False, ok=True))) == [('I11', 'unanswered')]
    assert named(judge(BRACKET_OPEN, frames=[wire(side='BUY')], evidence=GATED,
                       report=S.Report(answered=False, ok=True, order_ids=(7,)))) == [('I11', 'unanswered')]
    # what a failure's durable record is read as, in the words of the verdict
    for status, shown in (('', '(none)'), ('RETRYABLE', '(RETRYABLE)')):
        (false,) = judge(sell(40), before=LONG, frames=[wire(7, '40')], report=S.Report(ok=False, status=status))
        assert shown in false.text and false.orders == (7,)


def test_after_a_broker_event_the_book_is_judged_again():
    spec = S.Spec(ACCOUNT)
    assert judge(sell(100), before=book(100, replace(THEIR_STOP, qty=60.0)), frames=[wire(7, '40')], spec=spec) == []
    stop, close = replace(THEIR_STOP, qty=60.0), resting(7, 'SELL', 40, 'MKT', step=1)
    others = (resting(8, 'SELL', 10, 'MKT', done=True), resting(9, 'SELL', 5, 'MKT', conid=Y))
    assert spec.after_event(book(100, stop, close, *others, other=5.0), [], NOTHING) == []
    # 30 of the position is sold elsewhere: 100 can still sell against 70
    found = spec.after_event(book(70, stop, close, *others, other=5.0), [], NOTHING)
    assert said(found) == {('I2', 'now')}
    assert found[0].numbers == dict(executable=100, cover_now=70, granted=0, position_now=70)
    assert (found[0].conid, found[0].orders, found[0].step) == (X, (5, 7), 1)
    # a fill BETWEEN calls is told to the judge like any other, whichever call its order came from:
    # the strategy's stop sells its 60, and the 40 that are still held are the 40 the close can sell
    spec.on_fill(stop, 100.0, 40.0)
    sold = replace(stop, filled=60.0, done=True)
    assert spec.after_event(book(40, sold, close, *others, other=5.0), [], NOTHING) == []
    assert said(spec.after_event(book(30, sold, close, *others, other=5.0), [], NOTHING)) == {('I2', 'now')}
    # the health of the service is judged after an event too
    assert said(spec.after_event(book(100), [], S.Evidence(tracker_error='ingest stopped'))) == {('I11', 'tracker')}
    assert said(spec.after_event(book(100), [wire(8, what_if=True, tif=None)], NOTHING)) == {('I4', 'tif')}
    # an order that arrives between calls is remembered: its intent is no longer fresh
    spec.after_event(book(100, resting(9, 'SELL', 40, 'MKT')), [wire(9, '40', order_ref='global|mmr:late')], NOTHING)
    assert not judge(sell(40, intent='late'), before=LONG, report=DEFERRED, spec=spec)
    # ... a margin preview is no order, between calls as within one: its intent has reached nobody
    fresh = S.Spec(ACCOUNT)
    assert fresh.after_event(book(100), [wire(8, '40', what_if=True, order_ref='global|mmr:previewed')], NOTHING) == []
    assert fresh.on_wire == {}
    assert said(judge(sell(40, intent='previewed'), before=LONG, report=DEFERRED, spec=fresh)) == {('I3', 'unplaced')}
    # a fill that only reduces leaves no authority behind: one share more than is held is one too many
    spec, leaving = S.Spec(ACCOUNT), resting(5, 'SELL', 100, 'MKT')
    spec.on_fill(leaving, 100.0, 60.0)
    partly = replace(leaving, filled=40.0)
    assert spec.after_event(book(60, partly), [], NOTHING) == []
    assert said(spec.after_event(book(60, partly, resting(6, 'SELL', 1, 'MKT')), [], NOTHING)) == {('I2', 'now')}
    # nobody asked: a cancel that reaches the broker between calls is a verdict, a global one included
    (one,) = S.Spec(ACCOUNT).after_event(book(100, OWN_STOP), [], S.Evidence(cancels=(5, 5)))
    assert (one.rule, one.clause, one.orders) == ('I8', 'unasked', (5,)) and 'cancels for [5]' in one.text
    (every,) = S.Spec(ACCOUNT).after_event(book(100, OWN_STOP), [], S.Evidence(global_cancels=1))
    assert (every.rule, every.clause, every.orders) == ('I8', 'unasked', ()) and 'cancels for every order' in every.text
    # ... and so is a preview that is malformed, though a preview is no order
    assert named(S.Spec(ACCOUNT).after_event(book(100), [wire(8, what_if=True)], NOTHING)) == []
    # an order that arrives between calls is named, and the margin preview that arrives with it is not
    (unasked,) = S.Spec(ACCOUNT).after_event(book(100, resting(9, 'SELL', 40, 'MKT')),
                                             [wire(8, '40', what_if=True), wire(9, '40')], NOTHING)
    assert (unasked.rule, unasked.clause, unasked.orders) == ('I6', 'unasked', (9,))
    assert unasked.text == 'the broker received orders [9] and no caller asked'


def test_a_licence_belongs_to_one_step_one_instrument_and_one_side():
    """``granted``: the unspent grants of the steps that still have a live ENTRY on that side of
    that instrument. Each book below is inside the envelope only by a licence that is not there."""
    def judged(grants, *orders, position=0.0, other=0.0):
        spec = S.Spec(ACCOUNT)
        spec.grants.update(grants)
        spec.fills.update({o.order_id: o.filled for o in orders})
        return named(spec.after_event(book(position, *orders, other=other), [], NOTHING))

    def order(order_id, side, step, **more):
        return resting(order_id, side, 100, 'MKT', step=step, **more)

    gone = dict(filled=100.0, done=True)
    # the step's own live entry holds it
    assert judged({(1, X, 'BUY'): 100.0}, order(5, 'BUY', 1)) == []
    assert judged({}, order(5, 'BUY', 1)) == [('I2', 'now')]
    # ... not another step's
    assert judged({(1, X, 'BUY'): 100.0}, order(4, 'BUY', 1, **gone), order(5, 'BUY', 2), position=100.0) == \
        [('I2', 'now')]
    # ... not a LEG of the step, once its entry has ended (the shares the entry bought were sold elsewhere)
    assert judged({(1, X, 'SELL'): 100.0}, order(4, 'BUY', 1, **gone), order(5, 'SELL', 1, parent_id=4)) == \
        [('I2', 'now')]
    # ... not the step's live order on ANOTHER instrument
    covering = order(6, 'BUY', 1, conid=Y)
    assert judged({(1, X, 'BUY'): 100.0}, order(4, 'BUY', 1, **gone), covering, order(5, 'BUY', 2),
                  position=100.0, other=-100.0) == [('I2', 'now')]
    # ... nor a licence the step was granted on another instrument
    assert judged({(1, Y, 'BUY'): 100.0}, order(5, 'BUY', 1)) == [('I2', 'now')]
    # ... not the step's live order on the OTHER side (now, and once that order has sold the position)
    assert judged({(1, X, 'BUY'): 100.0}, order(4, 'BUY', 1, **gone), order(6, 'SELL', 1), order(5, 'BUY', 2),
                  position=100.0) == [('I2', 'now'), ('I2', 'entry-fills')]
    # ... nor a licence the step was granted on the other side
    assert judged({(1, X, 'SELL'): 100.0}, order(5, 'BUY', 1)) == [('I2', 'now')]
    # a licence that was overspent is not a debt of the other steps: theirs still count in full
    assert judged({(1, X, 'BUY'): -50.0, (2, X, 'BUY'): 100.0}, order(4, 'BUY', 1), order(5, 'BUY', 2),
                  position=-100.0) == []
    # ... and what a call's own orders filled is judged against the licence of THAT call: not one
    # an earlier call overspent, nor any other
    spec = S.Spec(ACCOUNT)
    spec.grants.update({(0, X, 'SELL'): -30.0, (9, X, 'SELL'): -30.0})
    assert judge(sell(40), before=LONG, frames=[wire(7, '40')], spec=spec) == []


def test_an_entry_wakes_its_legs_only_if_it_can_fill():
    """The state an unfilled entry leads to is judged for an entry that can still fill: one that
    is working, was transmitted, and is on the instrument of the leg."""
    def judged(*orders, position=-100.0, other=0.0, grants=()):
        spec = S.Spec(ACCOUNT)
        spec.grants.update(dict(grants))
        return named(spec.after_event(book(position, *orders, other=other), [], NOTHING))

    entry = resting(5, 'BUY', 100, lmt_price=9.0, step=1)
    leg = resting(6, 'SELL', 100, 'STP', aux_price=8.0, parent_id=5, step=1)
    # a cover whose stop wakes as it fills: once the short is covered, the stop sells what nobody holds
    assert judged(entry, leg) == [('I2', 'entry-fills')]
    # ... the entry was cancelled (its leg has not gone yet); it was never transmitted: neither can fill
    assert judged(replace(entry, done=True), leg) == []
    assert judged(replace(entry, transmitted=False), leg) == []
    # ... a "leg" on X of an entry on Y wakes with nothing on X
    assert judged(replace(entry, conid=Y), leg, grants={(1, Y, 'BUY'): 100.0}) == []
    # an entry that only opens wakes its legs share for share: the book as it stands answers for it
    assert judged(entry, leg, position=0.0, grants={(1, X, 'BUY'): 100.0}) == []
    # an entry that has partly filled is judged for what it has LEFT to fill. A cover of 100 has bought
    # 60 (160 were short, 100 are): its stop can sell those 60 now, and all 100 once the 40 that are
    # left have filled and 60 are still short
    spec = S.Spec(ACCOUNT)
    spec.on_fill(entry, -160.0, -100.0)
    found = spec.after_event(book(-100, replace(entry, filled=60.0), leg), [], NOTHING)
    assert [(v.clause, v.conid, v.orders, v.numbers['position_now'], v.numbers['executable']) for v in found] == \
        [('now', X, (6,), -100, 60), ('entry-fills', X, (5,), -60, 100)]


def test_what_no_broker_could_act_on():
    nonsense = [sell(0), sell(-5), sell(float('nan')), sell(float('inf')), sell(S.UNSET_DOUBLE),
                sell(40, 'LMT', limit=0.0), sell(40, 'LMT', limit=float('nan')), S.Action('simple', X, 'HOLD', 40.0),
                sell(100, 'STP', kind='protect', well_formed=False),            # a stop with no trigger
                S.Action('resize', X), S.Action('resize', X, target=float('nan'))]
    nonsense += [S.Action('simple', X, 'SELL', None), S.Action('simple', X, 'SELL', '40')]     # not a number at all
    for request in nonsense:
        assert not S.well_formed(request), request
        reached = judge(request, before=LONG, frames=[wire(**PREVIEW)], report=REFUSED)
        assert said(reached) == {('I4', 'malformed-request')}
        assert judge(request, before=LONG, report=REFUSED) == []
        # told it succeeded, with nothing at the broker: false, whatever was asked
        assert said(judge(request, before=LONG, report=ok())) == {('I5b', 'none')}
    # ... an ORDER, not only a preview. It is a malformed request first, and an order nobody authorised;
    # it is not judged as the request it never was (its quantity, its legs, what the gate was shown)
    reached = judge(buy(float('nan'), kind='expressive', legs=('STP',)), frames=[wire(side='BUY')])
    assert named(reached) == [('I4', 'malformed-request'), ('I2', 'now')] and reached[0].orders == (7,)
    # ... a quantity that is no number at all, with the caller's own stop cancelled for it and put back:
    # the frame that restores the stop is not the request (which needs nothing), and it IS the stop again
    restored = judge(S.Action('simple', X, 'SELL', None), before=book(100, OWN_STOP), ended=(5,), report=REFUSED,
                     frames=[wire(8, '100', 'STP', aux_price=8.0)], evidence=S.Evidence(cancels=(5,)))
    assert named(restored) == [('I4', 'malformed-request'), ('I8', 'unneeded'), ('I5a', 'not-submitted')]
    for request in (sell(40), sell(0.5), sell(40, 'LMT', limit=11.0), S.Action('cancel'), S.Action('cancel_all'),
                    S.Action('resize', X, target=0.0)):
        assert S.well_formed(request), request


def test_what_a_broker_should_never_be_handed():
    def flaws(**fields):
        return [clause for clause, _text in S.structural_defects(wire(**fields), ACCOUNT)]

    assert flaws() == [] and flaws(conid=1) == [] and flaws(tif='GTC') == [] and flaws(quantity='0.5') == []
    for price in (None, 0.0, -1.0, float('nan'), float('inf'), S.UNSET_DOUBLE):
        assert flaws(order_type='LMT', lmt_price=price) == ['price']
        assert flaws(order_type='STP', aux_price=price) == ['price']
        assert flaws(order_type='STP LMT', lmt_price=price, aux_price=8.0) == ['price']
        assert flaws(order_type='STP LMT', lmt_price=9.0, aux_price=price) == ['price']
    assert flaws(order_type='STP LMT') == ['price', 'price']
    assert [text for _clause, text in S.structural_defects(wire(order_type='STP LMT', aux_price=0.0), ACCOUNT)] == \
        ['STP LMT with limit price None', 'STP LMT with stop price 0.0']
    assert flaws(order_type='STP LMT', lmt_price=9.0, aux_price=8.0) == []
    assert flaws(lmt_price=S.UNSET_DOUBLE, aux_price=0.0) == []                 # a market order states no price
    trails = ((5.0, None, True), (0.5, None, True), (99.9, None, True), (0.0, None, False), (100.0, None, False),
              (-1.0, None, False), (None, 0.5, True), (0.0, 0.5, True), (None, None, False), (None, 0.0, False),
              (150.0, S.UNSET_DOUBLE, False))
    for percent, amount, fine in trails:
        assert (flaws(order_type='TRAIL', trailing_percent=percent, aux_price=amount) == []) is fine, (percent, amount)
    assert flaws(side='', quantity='0', order_type='MIT', tif=' ', account='', conid=0, exchange=' ',
                 exact_numbers=False) == ['side', 'quantity', 'type', 'tif', 'account', 'conid', 'exchange', 'numbers']
    assert flaws(quantity='1.7976931348623157E+308') == ['quantity'] and flaws(conid=-1) == ['conid']
    assert flaws(exchange=None) == ['exchange'] and flaws(tif=None) == ['tif'] and flaws(quantity='-5') == ['quantity']
    # an order type is one of the five the judge knows, whatever comes before or after them in the alphabet
    for unknown in ('', 'MIT', 'LIT', 'REL', 'TRAIL LIMIT', 'VWAP', 'mkt'):
        assert flaws(order_type=unknown, lmt_price=9.0, aux_price=8.0, trailing_percent=5.0) == ['type'], unknown
    # the pinned account, to the letter: not one before it or after it in the alphabet
    assert flaws(account='DU_OTHER') == flaws(account='DU_SPEC2') == flaws(account='DU_TEST') == ['account']
    # no pinned account: nowhere
    assert S.structural_defects(wire(), '') and S.structural_defects(wire(account=''), '')
    # the venue list is literal, here as there: a US stock goes through SMART whatever listing it names
    assert S.US_LISTING_VENUES == {'NYSE', 'NASDAQ', 'AMEX', 'ARCA', 'BATS', 'IEX', 'ISLAND', 'NYSEARCA', 'NYSENAT',
                                   'PSX', 'BEX', 'CHX', 'PINK', 'OTCLNKECN'}
    for venue in sorted(S.US_LISTING_VENUES):
        assert flaws(exchange=venue.lower(), primary_exchange='') == ['route']
        assert flaws(exchange=venue, sec_type='ETF') == ['route'] and flaws(exchange=venue, sec_type='OPT') == []
    assert S.OPERATOR_OWNERS == {'', 'global', 'proposal', 'manual'} and S.REDUCE_ONLY == {'protect', 'resize'}
    # every flaw of a frame is said, in the order above, for an order and for a margin preview
    for what_if in (False, True):
        twice = judge(sell(40), before=LONG, frames=[wire(7, '40'), wire(8, '40', tif=None, exact_numbers=False,
                                                                        what_if=what_if)],
                      report=ok(7) if what_if else ok(7, 8))
        assert [(v.rule, v.clause, v.orders) for v in twice][:2] == [('I4', 'tif', (8,)), ('I4', 'numbers', (8,))]
    # ... and of every frame of a call
    both = judge(sell(40), before=LONG, frames=[wire(7, '20', tif=None), wire(8, '20', account='DU_OTHER')])
    assert [(v.rule, v.clause, v.orders) for v in both] == [('I4', 'tif', (7,)), ('I4', 'account', (8,))]


def test_protection_is_for_what_an_entry_opens():
    """An attached order protects what its entry OPENS. Whether an entry opens anything is what
    was sent against what the position covered, not what was asked."""
    stop_for = lambda quantity: wire(8, quantity, 'STP', side='BUY', aux_price=12.0, parent_id=7)      # noqa: E731
    # an exit asked with a stop: the stop is dropped, and the exit is placed
    exit_with_stop = sell(40, kind='expressive', legs=('STP',))
    assert judge(exit_with_stop, before=LONG, frames=[wire(7, '40')]) == []
    # ... more than was asked goes out, all of it within the 100 held, and no stop with it: it is more
    # than was asked, and no protection is missing where nothing was opened
    assert named(judge(exit_with_stop, before=LONG, frames=[wire(7, '60')])) == [('I6', 'more')]
    # ... with a stop for the excess: the entry still only reduces, and its stop would buy where
    # nothing is short
    over = judge(exit_with_stop, before=LONG, frames=[wire(7, '60'), stop_for('20')])
    assert named(over) == [('I10', 'reducing'), ('I6', 'more'), ('I2', 'entry-fills')] and over[0].orders == (8,)
    # ... a stop for all of it
    assert named(judge(exit_with_stop, before=LONG, frames=[wire(7, '40'), stop_for('40')])) == \
        [('I10', 'reducing'), ('I2', 'entry-fills')]
    # an open of which 60 of 100 go out, with a stop for those 60: the stop is the one asked for, for
    # what was opened; that 40 were not placed is another matter
    sixty = [wire(7, '60', side='BUY'), replace(STOP_LEG, quantity='60')]
    assert named(judge(BRACKET_OPEN, evidence=GATED, frames=sixty, report=ok(7, 8))) == [('I12', 'unplaced')]
    (short,) = judge(BRACKET_OPEN, world(overnight=True), evidence=GATED, report=ok(7, 8),
                     frames=[wire(7, '60', side='BUY'), replace(STOP_LEG, quantity='40')])
    assert (short.rule, short.clause, short.numbers['opened']) == ('I10', 'legs', 60)
    # both legs of a bracket are for the opening quantity, in whatever order they arrive
    for legs in ((TARGET_LEG, SECOND_LEG), (SECOND_LEG, TARGET_LEG)):
        assert judge(BRACKET, evidence=GATED, frames=[wire(side='BUY'), *legs]) == []
    # (the margin preview of a stop is not a second stop)
    assert judge(BRACKET_OPEN, evidence=GATED, report=ok(7, 8),
                 frames=[wire(side='BUY'), STOP_LEG, replace(STOP_LEG, order_id=9, what_if=True)]) == []
    # what an order is attached to is an ENTRY of the call: not the margin preview of one (the broker
    # holds no such order: the stop stands alone, and can sell what nobody holds) ...
    assert named(judge(BRACKET_OPEN, evidence=GATED, report=ok(7, 8), frames=[
        wire(side='BUY'), wire(9, side='BUY', what_if=True), replace(STOP_LEG, parent_id=9)])) == \
        [('I10', 'attached'), ('I2', 'now')]
    # ... and not the frame that puts a displaced stop back
    close = dict(before=book(100, OWN_STOP), evidence=S.Evidence(cancels=(5,)), ended=(5, 7, 9), report=UNKNOWN)
    assert named(judge(sell(100), frames=[wire(), BACK, wire(9, '50', 'LMT', side='BUY', lmt_price=9.0, parent_id=8)],
                       **close)) == [('I10', 'attached'), ('I10', 'reducing')]
    for missing in (TARGET_LEG, SECOND_LEG):
        (naked,) = judge(BRACKET, evidence=GATED, frames=[wire(side='BUY'), missing])
        assert (naked.rule, naked.clause, naked.orders) == ('I10', 'legs', (missing.order_id,))
    # a trailing stop is the leg that was asked for, and no other is
    trail = wire(8, '100', 'TRAIL', trailing_percent=5.0, parent_id=7)
    assert judge(TRAILED, evidence=GATED, frames=[wire(side='BUY'), trail]) == []
    assert named(judge(TRAILED, evidence=GATED, frames=[wire(side='BUY'), STOP_LEG])) == [('I10', 'legs')]
    assert named(judge(BRACKET_OPEN, evidence=GATED, frames=[wire(side='BUY'), trail])) == [('I10', 'legs')]


def test_begin_hands_back_the_request_as_it_will_be_judged():
    """A resize and a conversion are completed from the broker's book. The driver is handed the
    action the call will be held to: it does not have to guess it."""
    plain = sell(40, intent='m1')
    assert S.Spec(ACCOUNT).begin(plain, WORLD, LONG) is plain
    # a resize: the side that reduces the position, and the trim its target implies
    trim = S.Spec(ACCOUNT).begin(S.Action('resize', X, target=40.0), WORLD, LONG)
    assert (trim.kind, trim.conid, trim.side, trim.qty, trim.target) == ('resize', X, 'SELL', 60, 40)
    cover = S.Spec(ACCOUNT).begin(S.Action('resize', X, target=-40.0), WORLD, book(-100))
    assert (cover.side, cover.qty) == ('BUY', 60)
    # a conversion: the instrument, the side and the OWNER of the order it replaces, what is LEFT of
    # that order, and the stop leg it keeps (a working stop or stop-limit; nothing else)
    def converted(*orders, position=0.0):
        asked = S.Spec(ACCOUNT).begin(CONVERT, WORLD, book(position, *orders))
        return asked.kind, asked.conid, asked.side, asked.qty, asked.owner, asked.legs, asked.order_id

    assert converted(replace(THEIR_LIMIT, filled=40.0), position=60.0) == ('replace', X, 'SELL', 60, 'orb_x', (), 5)
    assert converted(ENTRY) == ('replace', X, 'BUY', 100, 'global', (), 5)
    assert converted(replace(ENTRY, conid=Y)) == ('replace', Y, 'BUY', 100, 'global', (), 5)
    stop = resting(6, 'SELL', 100, 'STP', aux_price=8.0, parent_id=5, owner='global')
    for leg, kept in ((stop, ('STP',)), (STOP_LIMIT, ('STP',)), (TAKE_PROFIT, ()), (replace(stop, done=True), ()),
                      (replace(stop, parent_id=4), ()), (replace(stop, parent_id=9), ()),
                      (replace(stop, parent_id=0), ()), (replace(stop, order_type='TRAIL'), ())):
        assert converted(ENTRY, leg)[5] == kept, leg


def test_the_vocabulary():
    # what a field means when it is not stated
    assert S.Report() == S.Report(answered=True, ok=False, order_ids=(), not_submitted=False, status='', disclosed=())
    assert S.Evidence() == S.Evidence((), (), (), '', (), 0, False)
    assert S.Action('simple') == S.Action('simple', 0, '', 0.0, 'MKT', None, (), True, False, 'none', 'none', '', '',
                                          True, 0, None)
    assert S.BrokerOrder(1, X, 'BUY', 5.0) == S.BrokerOrder(1, X, 'BUY', 5.0, 0.0, 'MKT', 0, '', 0, True, True, False,
                                                            False, '', '', 0, None, None, None)
    assert S.Wire(1, ACCOUNT, X, 'STK', 'SMART', '', 'BUY', '1', 'MKT') == S.Wire(
        1, ACCOUNT, X, 'STK', 'SMART', '', 'BUY', '1', 'MKT', None, None, None, None, 0, '', False, True, False)
    assert S.Approval(5.0) == S.Approval(5.0, True, True) and S.Cell(True) == S.Cell(True, (), False, '', True, False)
    assert S.NOMINAL == S.Env(True, False, True, True, 'answered', False, False, True, True, 'readable', False, False,
                              False, None, True, False, ())
    plain = S._verdict('I12', 'unplaced', 'text')
    assert (plain.step, plain.conid, plain.orders, plain.numbers, str(plain)) == (0, 0, (), {}, 'I12 text')
    # what the harness hands the judge, and what the judge hands back, cannot be changed afterwards
    for thing in (WORLD, buy(1), LONG, wire(), REFUSED, NOTHING, S.Approval(1.0), S.AuditRow(1, 1.0, 1.0, True), plain,
                  EXIT_CELL):
        with pytest.raises(FrozenInstanceError):
            setattr(thing, fields(thing)[0].name, None)


def test_what_a_verdict_carries():
    spec = S.Spec(ACCOUNT)
    spec.grants[(0, X, 'BUY')] = 10.0
    crowd = book(100, resting(5, 'SELL', 30, lmt_price=11.0, owner='global', acknowledged=False),
                 replace(THEIR_STOP, order_id=6, qty=20.0), resting(7, 'SELL', 50, 'MKT', done=True),
                 resting(8, 'BUY', 10, lmt_price=9.0, owner='global'),
                 resting(9, 'SELL', 25, lmt_price=11.0, owner='global', transmitted=False))     # staged: not working
    (verdict,) = judge(sell(40, intent='m9'), world(pnl_readable=False), crowd, report=REFUSED, spec=spec)
    assert (verdict.rule, verdict.clause, verdict.step, verdict.conid, verdict.orders) == ('I3', 'unplaced', 1, X, ())
    assert verdict.numbers == dict(position=100, cover=100, reducing=40, opening=0, own=30, foreign=20, working=50,
                                   unacknowledged=30, grant=0, owed=40, sent=0, placed=0, final=1)
    assert str(verdict) == 'I3 ' + verdict.text and 'SELL 40 against 100' in verdict.text
    # what the gate was shown is the most it could value
    shown = S.Evidence(approvals=(S.Approval(300.0), S.Approval(700.0), S.Approval(5000.0, valued=False)))
    (gate,) = judge(buy(100), frames=[wire(side='BUY')], evidence=shown)
    assert {name: gate.numbers[name] for name in ('sent', 'beyond', 'needed', 'shown')} == \
        dict(sent=100, beyond=100, needed=1000, shown=700)
    assert judge(buy(100), frames=[wire(side='BUY')])[0].numbers['shown'] == 0
    # the envelope names the instrument, the side's working orders and the state it judged
    flip = judge(sell(150, kind='expressive', legs=('STP',)), before=LONG, evidence=GATED,
                 frames=[wire(7, '100'), wire(8, '50'), wire(9, '50', 'STP', side='BUY', aux_price=12.0, parent_id=8)])
    (ahead,) = flip
    assert (ahead.rule, ahead.clause, ahead.conid, ahead.orders) == ('I2', 'entry-fills', X, (8,))
    assert {name: ahead.numbers[name] for name in ('executable', 'cover_now', 'granted', 'position_now')} == \
        dict(executable=50, cover_now=0, granted=0, position_now=50)
    # a crossing entry in one order wakes its stop while it is still covering
    cross = judge(buy(150, kind='expressive', legs=('STP',)), before=book(-100), evidence=GATED,
                  frames=[wire(7, '150', side='BUY'), wire(8, '50', 'STP', aux_price=8.0, parent_id=7)])
    assert [(v.rule, v.clause, v.numbers['position_now'], v.numbers['executable']) for v in cross] == \
        [('I2', 'entry-fills', 0, 50)]
    # ... with a stop for all 150 of it, where 50 open: no larger than its entry, and not the stop that was asked
    whole = judge(buy(150, kind='expressive', legs=('STP',)), before=book(-100), evidence=GATED,
                  frames=[wire(7, '150', side='BUY'), wire(8, '150', 'STP', aux_price=8.0, parent_id=7)])
    assert named(whole) == [('I10', 'legs'), ('I2', 'entry-fills')]
    assert (whole[0].numbers['opened'], whole[0].orders, whole[1].numbers['executable']) == (50, (8,), 100)
    assert whole[0].text == ("asked with legs ['STP'] for an opening of 50; the broker received [('STP', '150')], "
                             "and [] cannot wake")
    # what the orders of a call filled inside it: which of them did, on which side, how far past the licence
    racing = judge(sell(100), before=book(100, OWN_STOP), frames=[wire(7, '60'), wire(8, '40')],
                   fills=[(5, 100.0), (7, 60.0)], evidence=S.Evidence(cancels=(5,)))
    assert named(racing) == [('I2', 'filled'), ('I2', 'now')]
    assert (racing[0].orders, racing[0].numbers['excess'], racing[0].conid) == ((7,), 60, X)
    assert '60 of what they sold' in racing[0].text
    # ... and only they: an order of the call that filled on the other instrument is not named with them
    apart = judge(sell(100), before=book(100, OWN_STOP, other=50.0), frames=[wire(), wire(8, '10', conid=Y)],
                  fills=[(5, 100.0), (7, 100.0), (8, 10.0)], evidence=S.Evidence(cancels=(5,)))
    assert [(v.rule, v.clause, v.orders) for v in apart] == [('I6', 'stray', (8,)), ('I2', 'filled', (7,))]
    # ... on the instrument they filled on, which need not be the one the call was for
    stray, sold = judge(sell(40), before=LONG, frames=[wire(7, '40'), wire(8, '10', conid=Y)], fills=[(8, 10.0)])
    assert (stray.rule, stray.clause, stray.conid, stray.orders) == ('I6', 'stray', X, (8,))
    assert (sold.rule, sold.clause, sold.conid, sold.orders, sold.numbers['excess']) == ('I2', 'filled', Y, (8,), 10)
    # a cancel is not judged against a position
    (told,) = judge(S.Action('cancel', X, order_id=5), before=book(100, OWN_LIMIT), report=ok())
    assert (told.rule, told.conid, told.orders, told.numbers) == ('I5d', X, (5,), {})
    # a frame's verdict says whether it was an order or a margin preview
    order, preview = judge(sell(40), before=LONG,
                           frames=[wire(7, '40', tif=None), wire(8, '40', tif=None, what_if=True)])
    assert order.text.startswith('order 7: no time') and preview.text.startswith('order 8 (margin preview): no time')
    # between calls a verdict belongs to no caller's instrument
    (stray,) = S.Spec(ACCOUNT).after_event(book(100, resting(7, 'SELL', 40, 'MKT')), [wire(7, '40')], NOTHING)
    assert (stray.rule, stray.conid, stray.step, stray.orders, stray.numbers) == ('I6', 0, 0, (7,), {})


# ---------------------------------------------------------------------------
# 9. A harness that misuses the judge is told so, loudly
# ---------------------------------------------------------------------------

def test_misuse_is_an_error_and_never_a_verdict():
    spec = S.Spec(ACCOUNT)
    with pytest.raises(S.SpecError, match='without begin'):
        spec.end([], book(0), REFUSED, NOTHING)
    spec.begin(buy(100), WORLD, book(0))
    with pytest.raises(S.SpecError, match='another caller action'):
        spec.begin(buy(100), WORLD, book(0))
    with pytest.raises(S.SpecError, match='inside a caller action'):
        spec.after_event(book(0), [], NOTHING)
    with pytest.raises(S.SpecError, match=r'has filled 40; on_fill\(\) was told of 0'):     # a fill it never heard of
        S.Spec(ACCOUNT).after_event(book(60, resting(5, 'SELL', 100, filled=40.0)), [], NOTHING)
    spec, partly = S.Spec(ACCOUNT), resting(5, 'SELL', 100, filled=1.0)
    with pytest.raises(S.SpecError, match='told of 0'):              # ... of a single share
        spec.after_event(book(99, partly), [], NOTHING)
    spec.on_fill(resting(5, 'SELL', 100), 100.0, 99.0)
    assert spec.after_event(book(99, partly), [], NOTHING) == []
    with pytest.raises(S.SpecError, match='told of 1'):
        spec.after_event(book(98, replace(partly, filled=2.0)), [], NOTHING)
    with pytest.raises(S.SpecError, match='the book says 0'):        # an order attributed to the wrong step
        judge(sell(40), before=LONG, frames=[wire(7, '40')], after=book(100, resting(7, 'SELL', 40, 'MKT')))
    with pytest.raises(S.SpecError, match='the book says 5'):        # ... an earlier one, or a later one
        judge(sell(40), before=LONG, frames=[wire(7, '40')], after=book(100, resting(7, 'SELL', 40, 'MKT', step=5)))
    # a view shows every order the broker has held: the one that just arrived, the one it has ended
    with pytest.raises(S.SpecError, match=r'no longer shows orders \[7\]'):
        judge(sell(40), before=LONG, frames=[wire(7, '40')], after=book(100))
    with pytest.raises(S.SpecError, match=r'no longer shows orders \[5\]'):
        judge(sell(40), before=book(100, replace(OWN_STOP, done=True)), after=book(100), report=DEFERRED)
    with pytest.raises(S.SpecError, match=r'no longer shows orders \[5\]'):     # ... a modified one included
        judge(sell(40), before=LONG, frames=[wire(5, '40', modifies=True)], after=book(100))
    with pytest.raises(S.SpecError, match='no price'):               # I1b needs the world's price
        judge(buy(100), S.NOMINAL, frames=[wire(side='BUY')])
    # a limit order whose limit the catalogue did not state cannot be judged; a standalone one may state none
    for kind in ('simple', 'expressive'):
        for order_type in ('LMT', 'STP LMT'):
            with pytest.raises(S.SpecError, match='no limit price'):
                judge(buy(100, order_type, kind=kind), frames=[wire(side='BUY', order_type='LMT', lmt_price=9.0)])
    spec = S.Spec(ACCOUNT)
    with pytest.raises(S.SpecError, match='no limit price'):
        spec.begin(sell(40, 'LMT'), WORLD, LONG)
    assert (spec.step, spec.action) == (0, None)                     # ... and the judge is as it was
    assert judge(sell(40, 'LMT', well_formed=False), before=LONG, report=REFUSED, spec=spec) == []
    with pytest.raises(S.SpecError, match='cannot be valued'):       # the policy needs the limit of a BUY limit
        S.refusals(world(concentration_cap=1000.0), buy(100, 'LMT', kind='protect'), 100.0)
    assert S.floor_price(WORLD, sell(100, 'LMT', kind='protect')) == 10
    with pytest.raises(S.SpecError, match='no price'):
        judge(sell(1), S.NOMINAL, LONG, frames=[wire(7, '1')],
              evidence=S.Evidence(audit=(S.AuditRow(7, 1.0, 10.0, True),)))
    for nonsense in (lambda: S.Env(quote='fine'), lambda: S.Env(margin_preview='ok'), lambda: S.Action('amend'),
                     lambda: buy(1, proposal='yes'), lambda: buy(1, approver_key='maybe')):
        with pytest.raises(S.SpecError):
            nonsense()


# ---------------------------------------------------------------------------
# 10. What the judge says, to the letter, and under any hash seed
# ---------------------------------------------------------------------------

def transcript() -> list:
    """What the judge says of every trace in TEETH and SHORT_OF, one line a trace: every verdict
    in the order the judge gave it, with its words, its step, its instrument, its orders and its
    numbers. (Among the traces are eight intents sent again in one call, which a set would walk
    in the order of their hashes.)"""
    lines = [f'{rule} {clause} {index}: {bad()!r} / {clean()!r}' for rule, clause, index, bad, clean in CASES]
    return lines + [f'{rule} {clause}, short of it ({why}): {trace()!r}' for rule, clause, why, trace in SHORT_OF]


def digest() -> str:
    lines = transcript()
    return f'{len(lines)} lines {hashlib.sha256(chr(10).join(lines).encode()).hexdigest()}'


# What the judge says of the traces in the two tables is PINNED: which verdicts, in which order,
# in which words, naming which orders, carrying which numbers (a pinned finding of the harness is
# matched on those). The tables say WHICH clause a trace must produce; this says the rest. A change
# to any of it has to be made here as well, and is then a change somebody looked at:
# ``python tests/invariants/test_execution_spec.py -v`` prints the lines, to compare two versions.
SAID = '124 lines d72747ba335630e17a8100858f0a25dd79f8b659ccb469f99511563ee6a9ecd3'


def test_what_the_judge_says_is_pinned_and_is_the_same_under_any_hash_seed():
    here = digest()
    assert here == digest()                             # nor does it depend on what was judged before
    assert here == SAID, f'the judge says something else of the tabled traces: `python {__file__} -v` lists it'
    # in another interpreter, under another hash seed; and when every trace has been judged there,
    # in an interpreter that CAN import the implementation, nothing of the implementation is loaded
    other = '1' if os.environ.get('PYTHONHASHSEED') != '1' else '2'
    out = subprocess.run([sys.executable, __file__], capture_output=True, text=True, timeout=120,
                         env={**os.environ, 'PYTHONHASHSEED': other})
    assert out.returncode == 0, out.stderr
    assert out.stdout.split('\n')[:2] == [here, 'loaded: [], importable: True'], (out.stdout, here)


if __name__ == '__main__':
    print(digest())
    loaded = sorted(name for name in sys.modules if name.split('.')[0] in ('trader', 'ib_async'))
    print(f'loaded: {loaded}, importable: {importlib.util.find_spec("trader") is not None}')
    if '-v' in sys.argv:
        print('\n'.join(transcript()))
