"""Decision 48 as a difference: what the five notices changed, and that nothing else moved.

The owner's answer (2026-12-13): "404, 481, 10233, 131, 10018 are notices;
110 and 321 stay rejections when the order never worked; 105, 329, 434, 492
and other 399 texts keep today's verdict". It was built by adding five codes
to one table of ``ib_informational`` that two functions read:
``is_live_order_notice`` (which decides, through ``order_acceptance.classify``,
whether a just-placed protective order was rejected) and ``ib_log_level``.

This file holds the change against those two functions as they stood before
it - frozen copies, their tables written out:

* THE TWO FUNCTIONS, over every integer code from -100 to 12,000 and every
  text of interest: the answers are what they were, except
  ``is_live_order_notice`` for the five (False -> True) and ``ib_log_level``
  for the five (ERROR -> WARNING).
* THE STACK. One order scenario is run twice on the real stack - the RPC
  handlers, ``Trader``, the chokepoint, reduction coordination, the
  acceptance wait and the restore, on a real ib_async ``IB`` with a scripted
  gateway (``tests/ib_boundary_harness.py``) - once under the functions as
  they stood and once as they are. Every frame that places or cancels an
  order, every reply and what is left working are compared.

  - Every door that is NOT a protective order writes the same frames and
    answers the same, whichever of the five the broker says about the order
    and whenever it says it: a close, a partial close, a limit close, the
    cover of a short, a close beside the owner's working stop, a strategy's
    close (beside its own stop too), the emergency close, a resize trim, an
    option, both halves of an order that crosses the position, an opening
    order with its legs. A notice said about an exit's own order refuses,
    delays, resizes and cancels nothing.
  - On the protective door the scenarios that changed are exactly those in
    which one of the five stands behind the marker of an order that never
    worked, and what changed is written out per scenario: the reply (a
    rejection that named a live order -> placed), the stop that is no longer
    put back, and the cancel of the live replacement that is no longer sent.
    110 and 321, the warnings the decision left alone, the notices MMR knew
    already and the five on an order that had worked: frame for frame as
    before.
* AN EXIT THAT ARRIVES DURING THE WAIT. A protective placement waits for IB's
  verdict under the account's order lock, and a notice is no verdict. What
  the decision costs an exit is time - and whatever the position does in
  that time (next point). EVERY protective order one request
  places or puts back - the replacement, and each exit it had displaced when
  the replacement is refused - that draws one of the five takes its own
  acceptance wait: until IB's word, or the whole of it (4 s) when IB says
  nothing more. It used to be called rejected at once. The waits add up
  inside one hold of the lock, and an exit queued behind the request leaves
  when the last has ended: up to 4 s x (1 + the exits put back), where it
  left after about 0.2 s. The exits put back wait for each other too: the
  second of two is back at the broker one wait after the first, where both
  were back at once. It is the wait every protective order IB says
  nothing about took before and takes now, one per order. The REQUEST is the
  same request; what goes out is what the position read when the wait ends
  makes of it. While the position stands still that is the exit that went
  out before, the same frame, whole - and one close that was DEFERRED before,
  behind the unconfirmed put-back of a falsely rejected replacement, is sent.
  Held with the production wait on a virtual clock (the seconds of
  acceptance wait that pass before the queued exit's frame), for the
  replacement and for the put-back half.
* A REQUEST JUDGED WHEN THE WAIT ENDS. When the position CHANGES while the
  request is queued - a fill reported late, an order typed into TWS - the
  request is judged against the position as it reads when the lock is free:
  at the end of the wait, where it was judged about 0.2 s after it arrived.
  What goes out is then not what went out before: a close of 100 that sold
  100 becomes SELL 60 with its opening part refused, or nothing at all ("no
  share of this order reduces the position held now", the kept trailing stop
  left working), or SELL 60 and an opening SELL 40, or one opening SELL 100
  beside the kept trailing stop. In each case it is what a request queued
  behind a replacement that drew 2109 did before and does now. (This file
  said, until its second review, that the queued exit goes out "the same
  frame, whole" and that nothing refuses or defers it. True of a position
  that stands still; false of these.)
* A REPLACEMENT THAT TRADES INSIDE THE WAIT. A kept order can trade before it
  has a verdict; a rejected one was cancelled first. With IB's status ahead
  of the execution receipt the order is accepted and what is held then is
  closed. With the receipt ahead of any status the fill is logged under the
  marker - and is acceptance all the same (the owner's answer of 2026-12-15,
  "A fill is acceptance"): nothing is cancelled and nothing put back. Until
  then it read as a rejection: the remainder was cancelled and the old stop
  put back at its old size - 100 shares of stop over the 70 that were left,
  or over a flat position. 2109 goes the same way under both rules; the five
  used to be in another race, a fill crossing the cancel of the false
  rejection, which ended in that oversized stop.
* A CANCEL THAT ARRIVES DURING THE WAIT. `cancel-all` takes no lock. One that
  arrives while a noticed replacement waits for IB's word ends the
  replacement. That is the operator's own cancel and no rejection (the
  owner's answer of 2026-12-15): `protect` answers that the new order was
  cancelled by a cancel request, names the exit it had displaced, and puts
  nothing back - nothing is working, as nothing was before (then, the
  restore had happened at the notice and the cancel-all took the restored
  stop with it). Until that answer the ended order read as a rejection and
  the old stop was put back AFTER the cancel-all. As behind a replacement IB
  says nothing about. All of it when the broker confirms
  the cancel INSIDE the wait: confirmed after it, `protect` has answered
  success showing PendingCancel, nothing is put back, and no stop is working
  where the old one had been put back before. A socket that drops in the wait
  is no verdict either: the order is kept and `protect` answers success.
* AN ORDER THE BROKER ENDS AFTER THE WAIT. The other side of keeping the
  order: a refusal puts the displaced stop back only while `protect` is still
  waiting for IB's word. A kept order that the broker ends later - a hold
  that fails, or the operator's own cancel confirmed late - leaves the stock
  with no stop, where before the old stop had been put back at the notice. As
  for a replacement that drew a notice MMR knew before, or nothing at all,
  under both rules.
* THE EXECUTOR, under both: the same orders reach the broker; what changed is
  how its own stop is filed on the pass that placed it (UNKNOWN on an
  "IB REJECTED" reply about a live stop -> WORKING), and that this pass - the
  executor's one worker, which waits for the reply - is held for the stop's
  acceptance wait when the stop draws one of the five and nothing more.

The base tree (9081610) and the tree with the decision were also compared
directly, scenario by scenario, when the decision was built, again in real
time with the production wait after its first review (the seconds quoted in
``TestAnExitThatArrivesDuringTheWait``), and by its second review, whose
scenarios - a position that changes during the wait, a replacement that
trades inside it, a cancel confirmed after it - are the last three classes
before the executor's; this file is the part of those comparisons that
stays.
"""
import asyncio
import datetime as dt
import logging
import re
import sys
from decimal import Decimal
from types import SimpleNamespace

import pandas as pd
import pytest
from google.protobuf.json_format import MessageToDict
from ib_async._pb import PlaceOrderRequest_pb2
from ib_async.objects import Execution

from ib_boundary_harness import close_trader
from review.test_review_order_contract import _stock
from test_auto_executor import (TS, Action, _freeze_clock, _native_protection_intents,  # noqa: F401 (fixtures)
                                native_protection_owner, native_submit_owner)
from test_open_order_count_and_exits import CALL, _traffic, _world
from trader.data.event_store import EventType
from trader.listeners import ib_informational
from trader.strategy.execution_intents import IntentStore
from trader.trading import order_acceptance

FIVE = (131, 404, 481, 10018, 10233)
HOLD_NEEDLE = 'will not be placed at the exchange until'
HOLD = ('Order Message:\nSELL 100 AUDIT NYSE\nWarning: Your order will not be placed at the exchange until '
        '2026-12-09 09:30:00 US/Eastern')
OUTSIDE_RTH = ("Order Event Warning:Attribute 'Outside Regular Trading Hours' is ignored based on the order type "
               'and destination.')
# What the gateway says, by name: (code, text as IBKR words it).
SAYS = {
    '404': (404, 'Shares for this order are not immediately available for short sale. The order will be held '
                 'while we attempt to locate the shares.'),
    '481': (481, 'Order size was reduced.'),
    '10233': (10233, 'Defaults were inherited from CASH preset during the creation of this order.'),
    '131': (131, 'The sweep-to-fill flag and display size are only valid for US stocks routed through SMART, '
                 'and will be ignored.'),
    '10018': (10018, 'Orders use EV warning.'),
    '434': (434, 'The order size cannot be zero.'),
    '399, another text': (399, 'Order Message: something IB has never been seen to say'),
    '399, the hold': (399, HOLD),
    '2109': (2109, OUTSIDE_RTH),
    '110': (110, 'The price does not conform to the minimum price variation for this contract.'),
    '321': (321, "Error validating request.-'bN' : cause - Missing order exchange"),
}


# --------------------------------------------------------------------------
# The two functions as they stood before decision 48
# --------------------------------------------------------------------------

def _notice_before(code, message=''):
    """``ib_informational.is_live_order_notice`` before decision 48."""
    try:
        number = int(code)
    except (TypeError, ValueError, OverflowError):
        return False
    if 2100 <= number < 2200 or number in (2109, 10349):
        return True
    text = str(message or '')
    return number == 399 and HOLD_NEEDLE in text


def _level_before(code, message=''):
    """``ib_informational.ib_log_level`` before decision 48."""
    if code in (2104, 2106, 2107, 2158) or code in (202,):
        return logging.DEBUG
    if code in (2103, 2105, 2108, 2119, 2157) or code in (2109, 10349):
        return logging.INFO
    for info_code, needle in ((162, 'API scanner subscription cancelled'), (365, 'No scanner subscription found'),
                              (10148, 'cannot be cancelled, state: Cancelled')):
        if code == info_code and needle in (message or ''):
            return logging.INFO
    if code in (10089, 310) or 2100 <= code < 2200:
        return logging.WARNING
    if code == 399 and HOLD_NEEDLE in (message or ''):
        return logging.WARNING
    return logging.ERROR


def _as_they_stood(patch):
    """Put both functions back as they stood, for every reader of them."""
    patch.setattr(ib_informational, 'is_live_order_notice', _notice_before)
    patch.setattr(order_acceptance, 'is_live_order_notice', _notice_before)
    patch.setattr(ib_informational, 'ib_log_level', _level_before)


TEXTS = ('', 'x', HOLD, f'Warning 399, reqId 101: {HOLD}', OUTSIDE_RTH, HOLD_NEEDLE, HOLD_NEEDLE[:-1],
         'Info 10349: Order TIF was set to DAY based on order preset.',
         'OrderId 2476 that needs to be cancelled cannot be cancelled, state: Cancelled.',
         'OrderId 2476 that needs to be cancelled cannot be cancelled, state: Filled.',
         'Historical Market Data Service error message:API scanner subscription cancelled: 1054',
         'No scanner subscription found for ticker id:1053', *(text for _, text in SAYS.values()))


class TestTheTwoFunctions:
    def test_the_copies_are_patched_into_every_module_that_holds_the_functions(self):
        # The stack comparison below is only a comparison if nothing keeps reading the new function while
        # the old one is patched in: every module of the package that holds either by name is one of the
        # two _as_they_stood patches (the log level is read through the module everywhere else).
        holders = {(name, attribute) for name, module in list(sys.modules.items())
                   if name.startswith('trader.') and module is not None
                   for attribute in ('is_live_order_notice', 'ib_log_level')
                   if getattr(module, attribute, None) in (ib_informational.is_live_order_notice,
                                                           ib_informational.ib_log_level)}
        assert holders == {('trader.listeners.ib_informational', 'is_live_order_notice'),
                           ('trader.listeners.ib_informational', 'ib_log_level'),
                           ('trader.trading.order_acceptance', 'is_live_order_notice')}

    def test_the_notice_rule_changed_for_the_five_and_for_nothing_else(self):
        changed = set()
        for code in range(-100, 12_001):
            for text in TEXTS:
                before, after = _notice_before(code, text), ib_informational.is_live_order_notice(code, text)
                if before != after:
                    assert (before, after) == (False, True), (code, text)
                    changed.add(code)
                else:
                    assert code not in FIVE
        assert sorted(changed) == list(FIVE)

    def test_the_log_level_changed_for_the_five_and_for_nothing_else(self):
        # "Nothing else" is said of decision 48. One later change is on record and is not
        # that decision's: since 2026-12-21 IB's "connectivity restored - data maintained"
        # (1102) is a WARNING too (ib_informational.RESTORED_CODES; it says nothing about
        # an order, which tests/test_ib_error_logging.py holds). Named here, so that this
        # test still fails for any OTHER code whose level moves.
        later = {1102}
        changed = set()
        for code in range(-100, 12_001):
            for text in TEXTS:
                before, after = _level_before(code, text), ib_informational.ib_log_level(code, text)
                if before != after:
                    assert (before, after) == (logging.ERROR, logging.WARNING), (code, text)
                    changed.add(code)
                else:
                    assert code not in FIVE
        assert sorted(changed - later) == list(FIVE)
        assert changed >= later

    @pytest.mark.parametrize('code', [None, '', 'abc', ' 2109 ', '399', '4o4', 2109.0, 399.5, Decimal('10349'),
                                      True, False, (), [404], {404}, float('nan'), float('inf'), 2109j, b'abc',
                                      b'405', -404, 4040, 10 ** 30], ids=repr)
    def test_a_code_that_is_not_one_of_the_five_is_answered_as_before_however_it_is_written(self, code):
        for text in ('', HOLD, None, 0):
            assert ib_informational.is_live_order_notice(code, text) is _notice_before(code, text)

        def level(function, text):
            try:
                return function(code, text)
            except TypeError as ex:                 # a code that cannot be compared or hashed: as before
                return type(ex)
        for text in ('', HOLD, None):
            assert level(ib_informational.ib_log_level, text) == level(_level_before, text)

    @pytest.mark.parametrize('code', ['404', ' 481 ', 131.0, Decimal('10233'), '10018', b'404'], ids=repr)
    def test_one_of_the_five_written_another_way_is_one_of_the_five(self, code):
        # Read with int(), as the rule always read a code.
        assert _notice_before(code, '') is False and ib_informational.is_live_order_notice(code, '') is True

    def test_nothing_reads_the_level_to_decide_the_verdict(self):
        # The verdict changed through the notice rule alone: with only the LEVEL put back, classify answers
        # as it does today; with only the RULE put back, as it did before.
        from types import SimpleNamespace

        def marked(code):
            return SimpleNamespace(orderStatus=SimpleNamespace(status='ValidationError'),
                                   log=[SimpleNamespace(status='ValidationError', errorCode=code, message='m')])
        for code in FIVE:
            assert order_acceptance.classify(marked(code)) == ('UNCONFIRMED', 'ValidationError')
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(ib_informational, 'ib_log_level', _level_before)
            for code in FIVE:
                assert order_acceptance.classify(marked(code)) == ('UNCONFIRMED', 'ValidationError')
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(order_acceptance, 'is_live_order_notice', _notice_before)
            for code in FIVE:
                assert order_acceptance.classify(marked(code)) == ('REJECTED', 'ValidationError: m')


# --------------------------------------------------------------------------
# The stack: one scenario, observed under both
# --------------------------------------------------------------------------

HEALTHY = ('healthy', '')


def _install(gateway, say):
    """``say(request) -> (what, when)`` scripts what the broker says about
    each placed order; cancels are confirmed. A gateway never takes, or ends
    a second time, an order whose cancel it has confirmed."""
    loop = asyncio.get_running_loop()
    cancelled = set()

    def unless_cancelled(order_id, action):
        return lambda: None if order_id in cancelled else action()

    def on_place(request):
        what, when = say(request)
        order_id = request.orderId
        if what == 'healthy':
            gateway.accept(order_id, 'Submitted')
            return
        code, text = SAYS[what]
        if when == 'after it worked':
            gateway.accept(order_id, 'Submitted')
            gateway.error(order_id, code, text)
        elif when == 'and nothing more':
            gateway.error(order_id, code, text)
        elif when == 'then taken':
            gateway.error(order_id, code, text)
            loop.call_later(0.05, unless_cancelled(order_id, lambda: gateway.accept(order_id, 'PreSubmitted')))
        elif when == 'then ended':
            gateway.error(order_id, code, text)
            loop.call_later(0.05, unless_cancelled(order_id, lambda: gateway.status(order_id, 'Cancelled')))
        elif when == 'numbered first':               # TWS has numbered the order; no working status
            gateway.status(order_id, 'PendingSubmit')
            gateway.error(order_id, code, text)
        elif when == 'then made smaller':            # what 481 says: the order comes back at 60, working
            def echo_smaller():
                smaller = PlaceOrderRequest_pb2.PlaceOrderRequest()
                smaller.CopyFrom(request)
                smaller.order.totalQuantity = '60'
                gateway._perm_id += 1
                gateway.open_order(smaller, 'PreSubmitted', perm_id=gateway._perm_id)
            gateway.error(order_id, code, text)
            loop.call_later(0.05, unless_cancelled(order_id, echo_smaller))
        else:
            raise AssertionError(when)

    def on_cancel(order_id):
        cancelled.add(order_id)
        gateway.status(order_id, 'Cancelled')

    gateway.on_place, gateway.on_cancel = on_place, on_cancel


def _clean(text):
    return re.sub(r'[0-9a-f]{32}', '<intent>', str(text or ''))


def _reply(result):
    def show(value):
        status = getattr(getattr(value, 'orderStatus', None), 'status', None)
        if status is not None:
            return status
        if isinstance(value, (list, tuple)):
            return [show(item) for item in value]
        if isinstance(value, dict):
            return {str(key): show(item) for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))}
        return _clean(value) if isinstance(value, str) else (
            value if isinstance(value, (int, float, bool, type(None))) else type(value).__name__)
    return {'ok': bool(result.is_success()), 'error': _clean(result.error),
            'warnings': [_clean(line) for line in (getattr(result, 'warnings', None) or [])],
            'not_submitted': bool(getattr(result, 'not_submitted', False)), 'shows': show(getattr(result, 'obj', None))}


async def _observe(directory, world, steps, say):
    """Everything one scenario did: the reply of each step, every frame that
    places or cancels an order (in full), and the orders left working."""
    trader, api, ib, gateway = await _world(directory, others=None, **world)
    trader.ACCEPTANCE_TIMEOUT_S = 0.3
    # The expressive path waits up to 8 s for a status that settles its entry (the tracker's verdict, which
    # does not read the notice rule). An order the broker says a notice about "and nothing more" never
    # settles it: the same wait, cut short, so that a scenario does not take sixteen seconds.
    settle = trader.order_tracker.wait_decisive
    trader.order_tracker.wait_decisive = lambda order_id, timeout=8.0, **kwargs: settle(order_id, timeout=0.2, **kwargs)
    try:
        _install(gateway, say)
        start = len(gateway.sent)
        replies = []
        for step in steps:
            replies.append(_reply(await step(trader, api)))
            await asyncio.sleep(0.1)                     # what the broker says late has landed
        return {
            'replies': replies,
            'traffic': _traffic(gateway, start),
            'working': [(t.order.orderId, t.order.orderType, str(t.order.action), float(t.order.totalQuantity),
                         t.orderStatus.status) for t in ib.openTrades()],
        }
    finally:
        close_trader(trader)


def _orders(seen):
    """The traffic in short: (order type, action, quantity) or ('cancel', which placed order)."""
    placed, out = [], []
    for kind, what in seen['traffic']:
        if kind == 'place':
            placed.append(what['orderId'])
            out.append((what['order']['orderType'], what['order']['action'], float(what['order']['totalQuantity'])))
        else:
            out.append(('cancel', placed.index(what)))
    return out


async def _under_both(tmp_path, scenario):
    """``(as the functions stood, as they are)`` for one scenario."""
    world, steps, say = scenario
    with pytest.MonkeyPatch.context() as patch:
        _as_they_stood(patch)
        before = await _observe(tmp_path / 'before', world, steps, say())
    return before, await _observe(tmp_path / 'after', world, steps, say())


# the requests, as the RPC handlers receive them
def _expressive(action, quantity, spec=None, contract=None, **owner):
    return lambda trader, api: api.place_expressive_order(
        contract or _stock(), action, quantity, spec or {'order_type': 'MARKET'}, **owner)


def _direct(action, quantity, limit=None):
    return lambda trader, api: api.place_order_simple(
        _stock(), action, equity_amount=None, quantity=quantity, limit_price=limit, market_order=limit is None)


def _standalone(order_type, quantity=100, action='SELL', **order):
    return lambda trader, api: api.place_standalone_order(_stock(), action, quantity, order_type, **order)


STOP = _standalone('STP', aux_price=8)
TRAIL = _standalone('TRAIL', trailing_percent=5)
STRATEGY_STOP = _standalone('STP', aux_price=9.2, order_ref='orb_x', client_intent_id='orb_x-stop-1')


# who the broker says it about (each returns a fresh `say` per run)
def _every(script):
    return lambda: (lambda request: script)


def _only(order_type, script):
    return lambda: (lambda request: script if request.order.orderType == order_type else HEALTHY)


def _restored(script):
    """The first STP is taken; the TRAIL that replaces it is refused (321
    ends a new order); the STP MMR then puts back draws ``script``."""
    def fresh():
        stops = []

        def say(request):
            if request.order.orderType == 'TRAIL':
                return ('321', 'and nothing more')
            stops.append(request.orderId)
            return HEALTHY if len(stops) == 1 else script
        return say
    return fresh


# --------------------------------------------------------------------------
# Every door that is not a protective order
# --------------------------------------------------------------------------

BRACKET = {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'BRACKET',
           'take_profit_price': 12.5, 'stop_loss_price': 8.25}
STOP_LEG = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.25}

# name -> (the position, the steps, which order the broker speaks about, what it must send)
OTHER_DOORS = {
    'close, expressive path': (dict(held=100), [_expressive('SELL', 100, algo_name='global', client_intent_id='c-1')],
                               _every, [('MKT', 'SELL', 100.0)]),
    'close, direct path': (dict(held=100), [_direct('SELL', 100)], _every, [('MKT', 'SELL', 100.0)]),
    'partial close, expressive path': (dict(held=100), [_expressive('SELL', 40, algo_name='global')], _every,
                                       [('MKT', 'SELL', 40.0)]),
    'partial close, direct path': (dict(held=100), [_direct('SELL', 40)], _every, [('MKT', 'SELL', 40.0)]),
    'limit close': (dict(held=100), [_expressive('SELL', 100, {'order_type': 'LIMIT', 'limit_price': 11.0},
                                                 algo_name='global')], _every, [('LMT', 'SELL', 100.0)]),
    'cover of a short, expressive path': (dict(held=-100), [_expressive('BUY', 100, algo_name='global')], _every,
                                          [('MKT', 'BUY', 100.0)]),
    'cover of a short, direct path': (dict(held=-100), [_direct('BUY', 100)], _every, [('MKT', 'BUY', 100.0)]),
    "close beside the owner's working stop": (
        dict(held=100), [STOP, _expressive('SELL', 100, algo_name='global')], lambda script: _only('MKT', script),
        [('STP', 'SELL', 100.0), ('cancel', 0), ('MKT', 'SELL', 100.0)]),
    "direct close beside the owner's working stop": (
        dict(held=100), [STOP, _direct('SELL', 100)], lambda script: _only('MKT', script),
        [('STP', 'SELL', 100.0), ('cancel', 0), ('MKT', 'SELL', 100.0)]),
    "a strategy's close": (dict(held=100), [_expressive('SELL', 100, algo_name='orb_x',
                                                        client_intent_id='orb_x-exit-1')], _every,
                           [('MKT', 'SELL', 100.0)]),
    "a strategy's close beside its own stop": (
        dict(held=100), [STRATEGY_STOP, _expressive('SELL', 100, algo_name='orb_x', client_intent_id='orb_x-exit-1')],
        lambda script: _only('MKT', script), [('STP', 'SELL', 100.0), ('cancel', 0), ('MKT', 'SELL', 100.0)]),
    'emergency close': (dict(held=100), [lambda trader, api: api.emergency_close_position(
        100, 100.0, 'orb_x', 'orb_x-emergency-1')], _every, [('MKT', 'SELL', 100.0)]),
    'resize trim': (dict(held=100), [lambda trader, api: api.resize_position(_stock(), 60.0, 'resize-1')], _every,
                    [('MKT', 'SELL', 40.0)]),
    'close of an option': (dict(held=100, calls_held=2), [_expressive('SELL', 2, contract=CALL, algo_name='global')],
                           _every, [('MKT', 'SELL', 2.0)]),
    'a crossing order, expressive path': (
        dict(held=100), [_expressive('SELL', 150, algo_name='global', client_intent_id='flip-1')], _every,
        [('MKT', 'SELL', 100.0), ('MKT', 'SELL', 50.0)]),
    'a crossing order, direct path': (dict(held=100), [_direct('SELL', 150)], _every,
                                      [('MKT', 'SELL', 100.0), ('MKT', 'SELL', 50.0)]),
    'an opening bracket': (dict(held=0), [_expressive('BUY', 10, BRACKET, algo_name='global')], _every,
                           [('LMT', 'BUY', 10.0), ('LMT', 'SELL', 10.0), ('STP', 'SELL', 10.0)]),
    'an opening market order with a stop leg': (
        dict(held=0), [_expressive('BUY', 10, STOP_LEG, algo_name='global')], _every,
        [('MKT', 'BUY', 10.0), ('STP', 'SELL', 10.0)]),
    'a direct opening limit order': (dict(held=0), [_direct('BUY', 10, limit=10.0)], _every, [('LMT', 'BUY', 10.0)]),
}
# Each door hears one of the five - a different one from door to door, so that all five and both moments
# are spread over the doors: before its order's first status and not a word more (the moment that mattered
# on the protective door), or after the order worked.
_WHEN = ('and nothing more', 'after it worked')
OTHER_DOOR_CASES = [(name, (str(FIVE[index % 5]), _WHEN[index % 2]))
                    for index, name in enumerate(sorted(OTHER_DOORS))]
# ... and the two notices a sell order is likeliest to draw, at that moment, on the exits an operator and a
# strategy use most.
OTHER_DOOR_CASES += [(name, (what, 'and nothing more'))
                     for name in ('close, direct path', 'close, expressive path', "a strategy's close",
                                  'emergency close', 'a crossing order, expressive path')
                     for what in ('404', '481') if (name, (what, 'and nothing more')) not in OTHER_DOOR_CASES]


class TestEveryDoorThatIsNotAProtectiveOrder:
    def test_the_cases_cover_every_door_and_each_of_the_five_at_both_moments(self):
        assert {name for name, _ in OTHER_DOOR_CASES} == set(OTHER_DOORS)
        assert {script for _, script in OTHER_DOOR_CASES} >= {
            (str(code), when) for code in FIVE for when in _WHEN}
        assert len(OTHER_DOOR_CASES) == len(set(OTHER_DOOR_CASES))

    @pytest.mark.parametrize('name, script', OTHER_DOOR_CASES, ids=lambda value: (
        value if isinstance(value, str) else ' '.join(value)))
    @pytest.mark.asyncio
    async def test_it_sends_and_answers_the_same_under_both(self, tmp_path, name, script):
        world, steps, who, expected = OTHER_DOORS[name]
        before, after = await _under_both(tmp_path, (world, steps, who(script)))
        assert after['traffic'] == before['traffic']            # every field of every frame, and every cancel
        assert after['replies'] == before['replies']
        assert after['working'] == before['working']
        # ... and it is the exit it says it is: the notice refused, delayed, resized and cancelled nothing
        assert _orders(after) == expected
        assert all(reply['ok'] for reply in after['replies']), after['replies']


# --------------------------------------------------------------------------
# The protective door
# --------------------------------------------------------------------------

STOP_THEN_TRAIL = (dict(held=100), [STOP, TRAIL])
REPLACED = [('STP', 'SELL', 100.0), ('cancel', 0), ('TRAIL', 'SELL', 100.0)]
PUT_BACK = [*REPLACED, ('cancel', 1), ('STP', 'SELL', 100.0)]          # the live replacement cancelled, the stop re-placed

# Unchanged: (the scenario, who hears what) -> frame for frame as before.
UNCHANGED = {
    # K2: one of the five on an order that had already worked
    **{f'the replacement draws {code} after it worked': (*STOP_THEN_TRAIL, _only('TRAIL', (str(code), 'after it worked')))
       for code in FIVE},
    # K3: 110 and 321 stay rejections when the order never worked - ended by ib_async, or numbered and marked
    'the replacement is refused with 110': (*STOP_THEN_TRAIL, _only('TRAIL', ('110', 'and nothing more'))),
    'the replacement is refused with 321': (*STOP_THEN_TRAIL, _only('TRAIL', ('321', 'and nothing more'))),
    'the replacement draws 110 after TWS numbered it': (*STOP_THEN_TRAIL, _only('TRAIL', ('110', 'numbered first'))),
    'the replacement draws 321 after TWS numbered it': (*STOP_THEN_TRAIL, _only('TRAIL', ('321', 'numbered first'))),
    # K4: the warnings the decision left alone
    'the replacement draws 434': (*STOP_THEN_TRAIL, _only('TRAIL', ('434', 'and nothing more'))),
    'the replacement draws 399 with another text': (
        *STOP_THEN_TRAIL, _only('TRAIL', ('399, another text', 'and nothing more'))),
    # the notices MMR knew before the decision
    'the replacement draws 2109': (*STOP_THEN_TRAIL, _only('TRAIL', ('2109', 'and nothing more'))),
    'the replacement draws the 399 hold': (*STOP_THEN_TRAIL, _only('TRAIL', ('399, the hold', 'then taken'))),
    # and a gateway that says nothing unusual
    'the replacement is taken': (*STOP_THEN_TRAIL, _only('TRAIL', HEALTHY)),
}


class TestTheProtectiveDoor:
    @pytest.mark.parametrize('name', sorted(UNCHANGED))
    @pytest.mark.asyncio
    async def test_what_the_decision_did_not_name_goes_as_before(self, tmp_path, name):
        before, after = await _under_both(tmp_path, UNCHANGED[name])
        assert after == before

    @pytest.mark.parametrize('code', FIVE)
    @pytest.mark.asyncio
    async def test_a_replacement_that_draws_the_notice_and_nothing_more_is_kept(self, tmp_path, code):
        # K1. Before: called rejected, the old stop put back, the live replacement cancelled by that restore.
        before, after = await _under_both(tmp_path, (*STOP_THEN_TRAIL, _only('TRAIL', (str(code), 'and nothing more'))))
        text = SAYS[str(code)][1]
        assert _orders(before) == PUT_BACK
        assert before['replies'][1]['ok'] is False
        assert f'IB REJECTED protective TRAIL SELL 100 AUDIT (order 101): ValidationError: Warning {code}, ' \
               f'reqId 101: {text}' in before['replies'][1]['error']
        assert 'Previous protective order(s) re-placed as [102]' in before['replies'][1]['error']
        assert before['working'] == [(102, 'STP', 'SELL', 100.0, 'Submitted')]

        assert _orders(after) == REPLACED                       # nothing put back, the replacement not cancelled
        assert after['replies'][1]['ok'] is True and after['replies'][1]['error'] == ''
        assert after['replies'][1]['shows'] == 'ValidationError'
        assert any('cancelled working STP SELL 100 AUDIT' in line for line in after['replies'][1]['warnings'])
        assert after['working'] == [(101, 'TRAIL', 'SELL', 100.0, 'ValidationError')]
        # what both sent up to the replacement is the same, frame for frame
        assert after['traffic'] == before['traffic'][:3] and after['replies'][0] == before['replies'][0]

    @pytest.mark.parametrize('code', [404, 481])
    @pytest.mark.asyncio
    async def test_a_replacement_that_draws_the_notice_and_is_then_taken_is_the_one_order_working(self, tmp_path, code):
        before, after = await _under_both(tmp_path, (*STOP_THEN_TRAIL, _only('TRAIL', (str(code), 'then taken'))))
        assert _orders(before) == PUT_BACK and before['replies'][1]['ok'] is False
        assert before['working'] == [(102, 'STP', 'SELL', 100.0, 'Submitted')]
        assert _orders(after) == REPLACED and after['replies'][1]['ok'] is True
        assert after['replies'][1]['shows'] == 'PreSubmitted'
        assert after['working'] == [(101, 'TRAIL', 'SELL', 100.0, 'PreSubmitted')]

    @pytest.mark.parametrize('code', [481, 10233])
    @pytest.mark.asyncio
    async def test_a_noticed_replacement_the_broker_then_ends_is_restored_under_both(self, tmp_path, code):
        # The old stop comes back either way. Before, at once - and the restore cancelled the replacement
        # the broker was about to end; now, when the broker has ended it (no cancel is sent for it).
        before, after = await _under_both(tmp_path, (*STOP_THEN_TRAIL, _only('TRAIL', (str(code), 'then ended'))))
        assert _orders(before) == PUT_BACK
        assert _orders(after) == [*REPLACED, ('STP', 'SELL', 100.0)]
        for seen in (before, after):
            assert seen['replies'][1]['ok'] is False
            assert 'IB REJECTED protective TRAIL SELL 100 AUDIT' in seen['replies'][1]['error']
            assert 'Previous protective order(s) re-placed as [102]' in seen['replies'][1]['error']
            assert seen['working'] == [(102, 'STP', 'SELL', 100.0, 'Submitted')]
        assert after['traffic'][-1] == before['traffic'][-1]    # the stop put back is the same order

    @pytest.mark.parametrize('code', [404, 131])
    @pytest.mark.asyncio
    async def test_a_first_stop_that_draws_the_notice_is_reported_placed(self, tmp_path, code):
        # Nothing to displace: the same single frame under both, and the stop live at the broker under
        # both. What changed is what the caller is told about it.
        before, after = await _under_both(tmp_path, (dict(held=100), [STOP], _every((str(code), 'and nothing more'))))
        assert after['traffic'] == before['traffic'] and _orders(after) == [('STP', 'SELL', 100.0)]
        assert after['working'] == before['working'] == [(100, 'STP', 'SELL', 100.0, 'ValidationError')]
        assert before['replies'][0]['ok'] is False and 'IB REJECTED protective STP' in before['replies'][0]['error']
        assert after['replies'][0]['ok'] is True and after['replies'][0]['error'] == ''

    @pytest.mark.asyncio
    async def test_a_strategys_stop_that_draws_the_notice_is_reported_placed(self, tmp_path):
        before, after = await _under_both(
            tmp_path, (dict(held=100), [STRATEGY_STOP], _every(('481', 'and nothing more'))))
        assert after['traffic'] == before['traffic'] and _orders(after) == [('STP', 'SELL', 100.0)]
        assert after['working'] == before['working'] == [(100, 'STP', 'SELL', 100.0, 'ValidationError')]
        assert before['replies'][0]['ok'] is False and after['replies'][0]['ok'] is True

    @pytest.mark.parametrize('code', [404, 10018])
    @pytest.mark.asyncio
    async def test_a_stop_put_back_that_draws_the_notice_is_reported_put_back(self, tmp_path, code):
        # The restored exit. The same frames under both, and the re-placed stop live under both; before,
        # the reply said the old protection could not be restored and the position was unprotected.
        before, after = await _under_both(tmp_path, (*STOP_THEN_TRAIL, _restored((str(code), 'and nothing more'))))
        assert after['traffic'] == before['traffic']
        assert _orders(after) == [*REPLACED, ('STP', 'SELL', 100.0)]
        assert after['working'] == before['working'] == [(102, 'STP', 'SELL', 100.0, 'ValidationError')]
        assert 'COULD NOT BE RESTORED' in before['replies'][1]['error']
        assert 'AUDIT IS UNPROTECTED' in before['replies'][1]['error']
        assert 'Previous protective order(s) re-placed as [102]' in after['replies'][1]['error']
        assert 'UNPROTECTED' not in after['replies'][1]['error']
        for seen in (before, after):                         # the replacement itself was refused under both
            assert seen['replies'][1]['ok'] is False
            assert 'IB REJECTED protective TRAIL SELL 100 AUDIT' in seen['replies'][1]['error']

    @pytest.mark.asyncio
    async def test_the_cover_side_a_buy_stop_replaced_on_a_short(self, tmp_path):
        scenario = (dict(held=-100), [_standalone('STP', action='BUY', aux_price=12),
                                      _standalone('TRAIL', action='BUY', trailing_percent=5)],
                    _only('TRAIL', ('404', 'and nothing more')))
        before, after = await _under_both(tmp_path, scenario)
        assert _orders(before) == [('STP', 'BUY', 100.0), ('cancel', 0), ('TRAIL', 'BUY', 100.0), ('cancel', 1),
                                   ('STP', 'BUY', 100.0)]
        assert _orders(after) == [('STP', 'BUY', 100.0), ('cancel', 0), ('TRAIL', 'BUY', 100.0)]
        assert before['replies'][1]['ok'] is False and after['replies'][1]['ok'] is True
        assert after['working'] == [(101, 'TRAIL', 'BUY', 100.0, 'ValidationError')]

    @pytest.mark.asyncio
    async def test_a_replacement_the_broker_made_smaller_is_kept_at_the_size_the_broker_gave_it(self, tmp_path):
        # 481 as its text reads: "Order size was reduced", and the order comes back SMALLER and working -
        # 60 of the 100 asked for. (What IB really sends after a 481 has not been measured.) Before: called
        # rejected at the notice, the old 100-share stop put back, the live replacement cancelled. Now the
        # 60-share trailing stop is kept and the reply is success. Nothing compares the size that works
        # with the size asked for - the owner's to decide (the plan's C19): 40 shares have no stop, and the
        # WARNING line for the 481 is the only trace of it.
        made_smaller = _only('TRAIL', ('481', 'then made smaller'))
        before, after = await _under_both(tmp_path / 'protect', (*STOP_THEN_TRAIL, made_smaller))
        assert _orders(before) == PUT_BACK and before['replies'][1]['ok'] is False
        assert before['working'] == [(102, 'STP', 'SELL', 100.0, 'Submitted')]
        assert _orders(after) == REPLACED
        assert after['replies'][1]['ok'] is True and after['replies'][1]['error'] == ''
        assert after['replies'][1]['shows'] == 'PreSubmitted'
        assert after['working'] == [(101, 'TRAIL', 'SELL', 60.0, 'PreSubmitted')]
        # the reply does not say so: its only lines name the stop that was replaced
        assert after['replies'][1]['warnings'] and all(
            'cancelled working STP SELL 100 AUDIT' in line for line in after['replies'][1]['warnings'])

        # The exit, under both: a full close cancels what protects the stock - the stop put back, before;
        # the smaller trailing stop, now - and sells all 100.
        close = _expressive('SELL', 100, algo_name='global')
        before, after = await _under_both(tmp_path / 'close', (dict(held=100), [STOP, TRAIL, close], made_smaller))
        assert _orders(before) == [*PUT_BACK, ('cancel', 2), ('MKT', 'SELL', 100.0)]
        assert _orders(after) == [*REPLACED, ('cancel', 1), ('MKT', 'SELL', 100.0)]
        for seen in (before, after):
            assert seen['replies'][2]['ok'] is True and seen['replies'][2]['error'] == ''
            assert [status for *_, status in seen['working']] == ['Submitted']       # the close, and nothing else
        sold_before, sold_after = before['traffic'][-1][1], after['traffic'][-1][1]
        assert {**sold_after, 'orderId': None} == {**sold_before, 'orderId': None}  # the same frame, but for its id

    @pytest.mark.parametrize('close', ['expressive path', 'direct path'])
    @pytest.mark.asyncio
    async def test_a_close_beside_a_stop_that_drew_the_notice_cancels_it_and_sells_under_both(self, tmp_path, close):
        # R7: the exit in the very state the decision is about. The stop that drew the notice is live under
        # both rules, whatever its own reply said, and the close that follows does what a close does.
        sell = _expressive('SELL', 100, algo_name='global') if close == 'expressive path' else _direct('SELL', 100)
        before, after = await _under_both(
            tmp_path, (dict(held=100), [STOP, sell], _only('STP', ('404', 'and nothing more'))))
        assert after['traffic'] == before['traffic']
        assert _orders(after) == [('STP', 'SELL', 100.0), ('cancel', 0), ('MKT', 'SELL', 100.0)]
        assert after['replies'][1] == before['replies'][1] and after['replies'][1]['ok'] is True
        assert after['working'] == before['working'] == [(101, 'MKT', 'SELL', 100.0, 'Submitted')]
        assert (before['replies'][0]['ok'], after['replies'][0]['ok']) == (False, True)   # only the stop's own reply


# --------------------------------------------------------------------------
# An exit that arrives while the noticed order waits for IB's word
# --------------------------------------------------------------------------

async def _exit_behind_a_replacement(directory, says, exit_request):
    """A working stop is replaced by a trailing stop; at the moment the
    trailing stop's frame is written - the protective placement is in flight
    and holds the account's order lock - ``exit_request`` arrives. ``says`` is
    what the broker says about the trailing stop (``None``: not a word).
    Returns ``(what happened, in order; the exit's frame without its ids;
    the two replies)``."""
    trader, api, ib, gateway = await _world(directory, others=None, held=100, calls_held=2)
    trader.ACCEPTANCE_TIMEOUT_S = 0.3
    happened, frames = [], []
    replacement_sent = asyncio.Event()

    async def the_exit():
        await replacement_sent.wait()
        result = await exit_request(trader, api)
        happened.append(f'the exit answered ok={result.is_success()}')
        return result

    def on_place(request):
        order = MessageToDict(request)
        happened.append(f"sent {order['order']['orderType']} {order['order']['action']} "
                        f"{float(order['order']['totalQuantity']):g}")
        if request.order.orderType == 'TRAIL':
            replacement_sent.set()
            if says is not None:
                gateway.error(request.orderId, *SAYS[says])
        else:
            gateway.accept(request.orderId, 'Submitted')
            if request.order.orderType == 'MKT':
                order.pop('orderId', None)
                order['order'] = {key: value for key, value in order['order'].items()
                                  if key not in ('orderId', 'orderRef')}
                frames.append(order)

    def on_cancel(order_id):
        happened.append('cancel')
        gateway.status(order_id, 'Cancelled')

    try:
        stop = await api.place_standalone_order(_stock(), 'SELL', 100, 'STP', aux_price=8)
        assert stop.is_success(), stop.error
        gateway.on_place, gateway.on_cancel = on_place, on_cancel
        # The exit is its own request (a task of its own, as an RPC request is), started here and released
        # by the replacement's frame.
        exit_task = asyncio.ensure_future(the_exit())
        protected = await api.place_standalone_order(_stock(), 'SELL', 100, 'TRAIL', trailing_percent=5)
        happened.append(f'protect answered ok={protected.is_success()}')
        closed = await exit_task
        assert happened[:2] == ['cancel', 'sent TRAIL SELL 100']          # the displaced stop, then the replacement
        return happened[2:], frames, (protected, closed)
    finally:
        close_trader(trader)


QUEUED_EXITS = {
    'close of an option': _expressive('SELL', 2, contract=CALL, algo_name='global'),
    'close of the protected stock, direct path': _direct('SELL', 100),
    'close of the protected stock, expressive path': _expressive('SELL', 100, algo_name='global'),
}


class _WaitClock:
    """The acceptance wait on a virtual clock. It stands in for
    ``time.monotonic`` and ``asyncio.sleep`` INSIDE ``order_acceptance`` and
    nowhere else: each poll of ``await_acceptance`` advances it by the poll's
    length, fires what fell due, and lets the event loop turn - so that what
    the broker said lands and a request that arrived meanwhile runs up to the
    order lock. ``now`` therefore counts seconds of ACCEPTANCE WAIT and nothing
    else (no cancel confirmation, no journal write): the quantity decision 48
    changed, in the unit its texts use, with no wall clock in an assertion."""

    def __init__(self, patch):
        self.now = 0.0
        self._due = []
        patch.setattr(order_acceptance, 'time', SimpleNamespace(monotonic=lambda: self.now))
        patch.setattr(order_acceptance, 'asyncio', SimpleNamespace(sleep=self.sleep))

    async def sleep(self, seconds):
        self.now += seconds
        for item in [item for item in self._due if item[0] <= self.now + 1e-6]:
            self._due.remove(item)
            item[1]()
        await asyncio.sleep(0)

    def at(self, when, action):
        self._due.append((when, action))

    async def run_out(self):
        """No wait is running: the clock runs on until everything scheduled
        on it has happened, in the order of its seconds."""
        while self._due:
            await self.sleep(max(0.0, min(when for when, _ in self._due) - self.now))


WAIT = 4.0                              # production's acceptance wait: the 4.0 Trader waits when nothing overrides it
A_POLL_OR_TWO = 0.25                    # an order whose verdict is there at once may still cost a 50 ms poll
TAKEN = ('taken', None)                 # the broker takes the order at once
NOT_A_WORD = (None, None)               # the broker says nothing about it


def _says(what, then=None, after=None):
    """What the broker says about one order: ``what`` (a name in ``SAYS``) at
    once and, with ``then`` ('taken' / 'ended'), IB's next word ``after``
    seconds of acceptance wait later."""
    return (what, None if then is None else (after, then))


async def _reprotect(directory, clock, replacement, put_back=TAKEN, *, exits=1, queued=None, operator=None,
                     until=None):
    """100 shares protected by a stop (``exits=1``), or by a stop for 60 and a
    take-profit for 40 (``exits=2``), are protected anew with ONE trailing stop
    for 100, which displaces them. The broker answers the trailing stop with
    ``replacement`` and every exit MMR puts back with ``put_back``.

    ``queued`` is an exit request that arrives when the trailing stop's frame
    is written: the protective placement is in flight and holds the account's
    order lock. ``operator`` is something the operator does one second after
    that frame - inside the acceptance wait when one is running then, and
    otherwise once `protect` has answered. ``until``: once `protect` has
    answered, the clock runs on to that many seconds after the frame, so that
    what the broker says later than any wait has been said.

    Runs with the PRODUCTION acceptance wait on ``clock``. Every event comes
    with the seconds of acceptance wait that had passed since the trailing
    stop's frame."""
    trader, api, ib, gateway = await _world(directory, others=None, held=100, calls_held=2)
    del trader.ACCEPTANCE_TIMEOUT_S                      # the harness's short wait; from here on, production's
    assert not hasattr(trader, 'ACCEPTANCE_TIMEOUT_S')
    happened, frames, ended, acted, origin = [], [], set(), [], []
    replacement_sent = asyncio.Event()

    def note(what):
        happened.append((round(clock.now - origin[0], 2) if origin else None, what))

    def broker(order_id, script):
        first, later = script
        if first == 'taken':
            gateway.accept(order_id, 'Submitted')
        elif first is not None:
            gateway.error(order_id, *SAYS[first])
        if later is not None:
            after, what = later

            def next_word():                             # never about an order whose cancel it has confirmed
                if order_id in ended:
                    return
                if what == 'taken':
                    gateway.accept(order_id, 'PreSubmitted')
                else:
                    ended.add(order_id)
                    gateway.status(order_id, 'Cancelled')
            clock.at(clock.now + after, next_word)

    def act():
        note('the operator acts')
        acted.append(operator(api, gateway))

    def on_place(request):
        kind = request.order.orderType
        if kind == 'TRAIL':
            origin.append(clock.now)
            replacement_sent.set()
            if operator is not None:
                clock.at(clock.now + 1.0, act)
        note(f'sent {kind} {request.order.action} {float(request.order.totalQuantity):g}')
        if kind == 'MKT':                                # the exit: taken, and its frame kept without its ids
            gateway.accept(request.orderId, 'Submitted')
            order = MessageToDict(request)
            order.pop('orderId', None)
            order['order'] = {key: value for key, value in order['order'].items()
                              if key not in ('orderId', 'orderRef')}
            frames.append(order)
        else:
            broker(request.orderId, replacement if kind == 'TRAIL' else put_back)

    def on_cancel(order_id):
        ended.add(order_id)
        note('cancel')
        gateway.status(order_id, 'Cancelled')

    async def the_exit():
        await replacement_sent.wait()
        result = await queued(trader, api)
        note(f'the exit answered ok={result.is_success()}')
        return result

    try:
        for kind, quantity, price in ([('STP', 100, dict(aux_price=8))] if exits == 1 else
                                      [('STP', 60, dict(aux_price=8)), ('LMT', 40, dict(limit_price=14))]):
            first = await api.place_standalone_order(_stock(), 'SELL', quantity, kind, **price)
            assert first.is_success(), first.error
        gateway.on_place, gateway.on_cancel = on_place, on_cancel
        # The exit is its own request (a task of its own, as an RPC request is), released by the
        # replacement's frame.
        exit_task = asyncio.ensure_future(the_exit()) if queued is not None else None
        protected = await api.place_standalone_order(_stock(), 'SELL', 100, 'TRAIL', trailing_percent=5)
        note(f'protect answered ok={protected.is_success()}')
        closed = await exit_task if exit_task is not None else None
        if operator is not None and not acted:           # no wait was running at that second: the clock runs on
            await clock.sleep(origin[0] + 1.0 - clock.now)
        if until is not None and clock.now < origin[0] + until:
            await clock.sleep(origin[0] + until - clock.now)
        await asyncio.sleep(0.1)                         # what the broker says late has landed
        # first the cancel of each displaced exit, then the replacement's frame at second zero
        assert happened[:exits + 1] == [(None, 'cancel')] * exits + [(0.0, 'sent TRAIL SELL 100')], happened
        later = happened[exits + 1:]
        return SimpleNamespace(
            events=[what for _, what in later],
            at=lambda start: next((seconds for seconds, what in later if what.startswith(start)), None),
            frames=frames, protected=protected, closed=closed, acted=acted,
            working=[(t.order.orderId, t.order.orderType, float(t.order.totalQuantity), t.orderStatus.status)
                     for t in ib.openTrades()])
    finally:
        close_trader(trader)


async def _reprotect_under_both(tmp_path, *scenario, **options):
    """``(as the functions stood, as they are)`` for one ``_reprotect``."""
    seen = []
    for directory, rule in (('before', _as_they_stood), ('after', None)):
        with pytest.MonkeyPatch.context() as patch:
            if rule is not None:
                rule(patch)
            seen.append(await _reprotect(tmp_path / directory, _WaitClock(patch), *scenario, **options))
    return seen


def _waits_that_changed(five):
    """Scenarios in which one of the five stands behind the marker of a
    protective order that never worked: ``name -> (what the broker says about
    the trailing stop, about each exit MMR puts back, how many exits the
    trailing stop displaced, the seconds of acceptance wait before a queued
    exit's frame as the functions stood, and as they are)``."""
    return {
        'the replacement draws it and nothing more':
            (_says(five), TAKEN, 1, 0.0, WAIT),
        'the replacement draws it and is taken 0.3 s later':
            (_says(five, 'taken', 0.3), TAKEN, 1, 0.0, 0.3),
        'the replacement is refused with 321 and the stop put back draws it and nothing more':
            (_says('321'), _says(five), 1, 0.0, WAIT),
        'the replacement is refused with 321 and both exits put back draw it and nothing more':
            (_says('321'), _says(five), 2, 0.0, 2 * WAIT),
        'the replacement draws it, the broker ends it 3.5 s later, and both exits put back draw it and nothing more':
            (_says(five, 'ended', 3.5), _says(five), 2, 0.0, 3.5 + 2 * WAIT),
        'the replacement draws it, the broker ends it 3.5 s later, and not a word about the stop put back':
            (_says(five, 'ended', 3.5), NOT_A_WORD, 1, WAIT, 3.5 + WAIT),
    }


# The same seconds under both: the notices MMR knew before the decision and an order IB says nothing about
# took these waits before and take them now, one per order; a warning the decision left alone and a real
# refusal took none and take none. ``name -> (replacement, put-back, exits displaced, seconds)``.
WAITS_THAT_DID_NOT_CHANGE = {
    'the replacement draws 2109 and nothing more': (_says('2109'), TAKEN, 1, WAIT),
    'not a word about the replacement': (NOT_A_WORD, TAKEN, 1, WAIT),
    'the replacement is refused with 321 and both exits put back draw 2109 and nothing more':
        (_says('321'), _says('2109'), 2, 2 * WAIT),
    'the replacement is refused with 321 and not a word about either exit put back':
        (_says('321'), NOT_A_WORD, 2, 2 * WAIT),
    'the replacement draws 2109, the broker ends it 3.5 s later, and both exits put back draw 2109 and nothing more':
        (_says('2109', 'ended', 3.5), _says('2109'), 2, 3.5 + 2 * WAIT),
    'the replacement draws 434 and nothing more': (_says('434'), TAKEN, 1, 0.0),
    'the replacement is refused with 321 and the stop put back is taken': (_says('321'), TAKEN, 1, 0.0),
    'the replacement is taken': (TAKEN, TAKEN, 1, 0.0),
}


class TestAnExitThatArrivesDuringTheWait:
    """A protective placement waits for IB's verdict under the account's order
    lock (`protect` has no server deadline), so an order that arrives
    meanwhile queues behind it. A notice is no verdict. EVERY protective order
    the request places or puts back - the replacement, and each exit it had
    displaced when the replacement is refused - that draws one of the five
    now takes its own acceptance wait: until IB's word, or the whole of it
    (4 s) when IB says nothing more. It used to be called rejected at once.
    The waits add up inside one hold of the lock: up to 4 s x (1 + the exits
    put back) before a queued exit leaves, where the lock was free about 0.2 s
    after the notice. (When the decision was built this was stated as "up to
    4 s", and for the replacement alone. Both were wrong.) And what waits is
    not only a queued request: each exit put back is waited for before the
    next is placed, so the second of two displaced exits is back at the broker
    one wait later than it was.

    Measured with the production wait in real time, the tree before the
    decision against the tree with it - the queued exit's frame, in seconds
    after the replacement's frame:
      the replacement draws the notice and nothing more          0.1-0.2 ->  4.1
      ... and is taken 0.3 s later                               0.1-0.3 ->  0.3-0.4
      refused with 321; the stop put back draws the notice
        and nothing more                                         0.1     ->  4.1
      the same with two exits put back                           0.1-0.2 ->  8.2-8.3
      the replacement draws the notice, the broker ends it
        3.5 s later, both exits put back draw the notice         0.1-0.3 -> 11.7-11.8
      ... and IB says nothing about the one stop put back        4.2     ->  7.6
    It is the wait a protective order that drew 2109, or about which IB said
    nothing at all, took before and takes now, one per order: 4.1 s, 8.1-8.4 s
    behind two such put-backs, and 11.6-11.8 s behind such a replacement that
    the broker ends 3.5 s later and two such put-backs - on both trees.

    What the REQUEST is does not change, and no line of the decision
    refuses, defers or resizes it. What goes OUT is what the position read at
    the end of the wait makes of the request. In every test of this class the
    position stands still, and there the exit goes out as it went out before:
    the same frame, whole, as soon as the request ahead of it has its answer -
    and in one case more than before: a close that used to be deferred behind
    the unconfirmed put-back of a falsely rejected replacement is sent. When
    the position changes while the request is queued, what goes out can be a
    smaller exit, an opening, or nothing: ``TestARequestJudgedWhenTheWaitEnds``.
    (Until the second review of the decision this paragraph read "What the
    exit IS does not change ... the same frame, whole ... The decision makes
    nothing refuse or defer it", without the condition. Wrong for a position
    that moves.) The seconds in the tests below are seconds of ACCEPTANCE WAIT
    on a virtual clock, with the production wait."""

    @pytest.mark.parametrize('name', sorted(QUEUED_EXITS))
    @pytest.mark.parametrize('code', ['404', '481'])
    @pytest.mark.asyncio
    async def test_it_goes_out_whole_when_the_wait_ends_under_both(self, tmp_path, name, code):
        with pytest.MonkeyPatch.context() as patch:
            _as_they_stood(patch)
            before, frames_before, (protected_before, closed_before) = await _exit_behind_a_replacement(
                tmp_path / 'before', code, QUEUED_EXITS[name])
        after, frames_after, (protected_after, closed_after) = await _exit_behind_a_replacement(
            tmp_path / 'after', code, QUEUED_EXITS[name])

        # the exit: one frame, the same under both, and answered success
        assert len(frames_after) == 1 and frames_after == frames_before
        assert closed_before.is_success() and closed_after.is_success(), (closed_before.error, closed_after.error)
        # and under both it left after the protective placement had its answer (the lock)
        for happened in (before, after):
            sent = next(index for index, event in enumerate(happened) if event.startswith('sent MKT'))
            assert any(event.startswith('protect answered') for event in happened[:sent]), happened
        # what the protective placement did meanwhile is what changed
        assert not protected_before.is_success() and 'IB REJECTED protective TRAIL' in protected_before.error
        assert protected_after.is_success(), protected_after.error
        assert 'sent STP SELL 100' in before and 'sent STP SELL 100' not in after        # the stop put back
        # the stock's own close makes room for itself as a close does: it cancels what protects the stock
        # (the stop that was put back, before; the kept trailing stop, now) - one cancel after the answer
        if name != 'close of an option':
            for happened in (before, after):
                answered = next(i for i, event in enumerate(happened) if event.startswith('protect answered'))
                assert happened[answered + 1:answered + 3] == ['cancel', 'sent MKT SELL 100'], happened

    @pytest.mark.parametrize('says', ['2109', None], ids=['2109', 'not a word'])
    @pytest.mark.asyncio
    async def test_it_is_the_wait_every_silent_protective_order_already_took(self, tmp_path, says):
        # Behind a trailing stop that drew 2109, or about which IB said nothing: the same sequence under both
        # rules, and the same sequence as behind one of the five now - the exit after the answer.
        with pytest.MonkeyPatch.context() as patch:
            _as_they_stood(patch)
            before, frames_before, _ = await _exit_behind_a_replacement(
                tmp_path / 'before', says, QUEUED_EXITS['close of an option'])
        after, frames_after, _ = await _exit_behind_a_replacement(
            tmp_path / 'after', says, QUEUED_EXITS['close of an option'])
        noticed, frames_noticed, _ = await _exit_behind_a_replacement(
            tmp_path / 'noticed', '404', QUEUED_EXITS['close of an option'])
        assert before == after == noticed == ['protect answered ok=True', 'sent MKT SELL 2',
                                              'the exit answered ok=True']
        assert frames_before == frames_after == frames_noticed and len(frames_after) == 1

    # -- the put-back half: the replacement is refused for real, and what MMR puts back draws the notice ----

    @pytest.mark.parametrize('name', sorted(QUEUED_EXITS))
    @pytest.mark.parametrize('exits', [1, 2], ids=['one stop put back', 'two exits put back'])
    @pytest.mark.parametrize('code', ['404', '481'])
    @pytest.mark.asyncio
    async def test_behind_exits_put_back_that_drew_the_notice_it_goes_out_whole_under_both(
            self, tmp_path, name, exits, code):
        before, after = await _reprotect_under_both(
            tmp_path, _says('321'), _says(code), exits=exits, queued=QUEUED_EXITS[name])
        put_back = ['sent STP SELL 100'] if exits == 1 else ['sent STP SELL 60', 'sent LMT SELL 40']
        old_ids, new_ids = list(range(100, 100 + exits)), list(range(101 + exits, 101 + 2 * exits))

        # the exit: one frame, the same under both, answered success ...
        assert len(after.frames) == 1 and after.frames == before.frames
        assert before.closed.is_success() and after.closed.is_success(), (before.closed.error, after.closed.error)
        for seen in (before, after):
            # ... written after `protect` had put the exits back and answered. The stock's own close then
            # makes room for itself as a close does: it cancels each exit that was put back, live under both.
            answered = seen.events.index('protect answered ok=False')
            assert seen.events[:answered] == put_back
            sells = 'sent MKT SELL 2' if name == 'close of an option' else 'sent MKT SELL 100'
            cancels = [] if name == 'close of an option' else ['cancel'] * exits
            assert seen.events[answered + 1:answered + 2 + len(cancels)] == [*cancels, sells], seen.events
            # the replacement was refused for real, under both
            assert 'IB REJECTED protective TRAIL SELL 100 AUDIT' in seen.protected.error
            assert 'Error 321' in seen.protected.error

        # What changed is what `protect` says about the exits it put back, and when it says it. Before: lost,
        # at once - about orders that were live. Now: re-placed, when each has had its own acceptance wait.
        assert f'PREVIOUS PROTECTION {old_ids} WAS CANCELLED AND COULD NOT BE RESTORED' in before.protected.error
        assert 'AUDIT IS UNPROTECTED' in before.protected.error
        assert f'Previous protective order(s) re-placed as {new_ids}' in after.protected.error
        assert 'UNPROTECTED' not in after.protected.error and 'COULD NOT BE RESTORED' not in after.protected.error
        assert 0.0 <= before.at('sent MKT') < A_POLL_OR_TWO
        assert exits * WAIT <= after.at('sent MKT') < exits * WAIT + A_POLL_OR_TWO
        assert before.at('protect answered') <= before.at('sent MKT')
        assert exits * WAIT <= after.at('protect answered') <= after.at('sent MKT')

    @pytest.mark.parametrize('says', ['404', '481', '10233', '131', '10018', '2109', '434'])
    @pytest.mark.asyncio
    async def test_the_second_exit_put_back_waits_for_the_first(self, tmp_path, says):
        # It is not only a queued request that waits. The exits a refused replacement had displaced are put
        # back one after the other, each waited for, so the SECOND - here the take-profit behind the stop; it
        # is the stop when the take-profit was placed first - is back at the broker when the first has had
        # its wait. Before the decision both were back at once (and both reported lost, live as they were);
        # now the second is not working for four seconds more. As behind exits put back that draw 2109,
        # before the decision and after it; a warning the decision left alone costs no wait under either.
        before, after = await _reprotect_under_both(tmp_path, _says('321'), _says(says), exits=2)
        for seen in (before, after):
            assert seen.events == ['sent STP SELL 60', 'sent LMT SELL 40', 'protect answered ok=False']
            assert seen.at('sent STP') < A_POLL_OR_TWO
            assert [(kind, quantity) for _, kind, quantity, _ in seen.working] == [('STP', 60.0), ('LMT', 40.0)]
        waited = {'2109': (WAIT, WAIT), '434': (0.0, 0.0)}.get(says, (0.0, WAIT))
        for seen, wait in zip((before, after), waited):
            assert wait <= seen.at('sent LMT') < wait + A_POLL_OR_TWO
            assert 2 * wait <= seen.at('protect answered') < 2 * wait + A_POLL_OR_TWO

    # -- the seconds --------------------------------------------------------------------------------

    @pytest.mark.parametrize('name', sorted(_waits_that_changed('')))
    @pytest.mark.parametrize('code', [str(code) for code in FIVE])
    @pytest.mark.asyncio
    async def test_the_seconds_of_acceptance_wait_before_it_leaves(self, tmp_path, name, code):
        # One acceptance wait for every protective order placed or put back that draws the notice: until
        # IB's word, the whole wait when there is none. Before, such an order cost no wait at all.
        replacement, put_back, exits, seconds_before, seconds_after = _waits_that_changed(code)[name]
        before, after = await _reprotect_under_both(
            tmp_path, replacement, put_back, exits=exits, queued=QUEUED_EXITS['close of an option'])
        assert seconds_before <= before.at('sent MKT') < seconds_before + A_POLL_OR_TWO
        assert seconds_after <= after.at('sent MKT') < seconds_after + A_POLL_OR_TWO
        # the bound, under both: one wait for the replacement and one for each exit put back
        for seen in (before, after):
            assert seen.at('sent MKT') < WAIT * (1 + exits) + A_POLL_OR_TWO
            # and the exit is the exit: one frame, the same under both, after `protect` answered
            assert seen.closed.is_success(), seen.closed.error
            assert seen.at('protect answered') <= seen.at('sent MKT')
            assert seen.events[-2:] == ['sent MKT SELL 2', 'the exit answered ok=True'], seen.events
        assert len(after.frames) == 1 and after.frames == before.frames

    def test_the_longest_of_them_is_one_wait_for_the_replacement_and_one_for_each_exit_put_back(self):
        # The table's own arithmetic: nothing in it exceeds 4 s x (1 + the exits put back), the worst row
        # comes within half a second of it, and "up to 4 s" - the bound first stated - is exceeded.
        rows = [*_waits_that_changed('404').values()]
        assert all(after <= WAIT * (1 + exits) for _, _, exits, _, after in rows)
        assert max(after for *_, after in rows) == 11.5 and WAIT * (1 + 2) - 11.5 == 0.5
        assert sum(after > WAIT for *_, after in rows) == 3
        assert all(before <= WAIT for _, _, _, before, _ in rows)

    @pytest.mark.parametrize('name', sorted(WAITS_THAT_DID_NOT_CHANGE))
    @pytest.mark.asyncio
    async def test_the_waits_the_decision_did_not_change(self, tmp_path, name):
        # ... among them the very waits above, behind 2109 or silence: 4 s, 8 s and 11.5 s under both.
        replacement, put_back, exits, seconds = WAITS_THAT_DID_NOT_CHANGE[name]
        before, after = await _reprotect_under_both(
            tmp_path, replacement, put_back, exits=exits, queued=QUEUED_EXITS['close of an option'])
        for seen in (before, after):
            assert seconds <= seen.at('sent MKT') < seconds + A_POLL_OR_TWO
            assert seen.closed.is_success(), seen.closed.error
        assert after.events == before.events
        assert len(after.frames) == 1 and after.frames == before.frames
        assert after.working == before.working

    @pytest.mark.parametrize('code', ['404', '10233'])
    @pytest.mark.asyncio
    async def test_a_close_that_was_deferred_behind_the_stop_put_back_is_sent(self, tmp_path, code):
        # With the position standing still this is the one place where the decision changes whether a queued
        # exit is SENT, and it is in the exit's favour. (With the position moving there are others, and not in
        # its favour: TestARequestJudgedWhenTheWaitEnds.)
        # The replacement draws the notice and nothing more, and IB says nothing about a stop MMR puts
        # back. Before: the replacement was called rejected, the old stop put back and waited for; the close
        # of the stock then found that unconfirmed put-back holding its shares and was DEFERRED. Now nothing
        # is put back: the close cancels the kept replacement and sells.
        before, after = await _reprotect_under_both(
            tmp_path, _says(code), NOT_A_WORD, queued=QUEUED_EXITS['close of the protected stock, direct path'])
        assert before.events == ['cancel', 'sent STP SELL 100', 'protect answered ok=False',
                                 'the exit answered ok=False']
        assert before.frames == [] and 'DEFERRED: SELL 100 not placed' in before.closed.error
        assert 'unconfirmed earlier sends' in before.closed.error
        assert WAIT <= before.at('the exit answered') < WAIT + A_POLL_OR_TWO

        assert after.events[:3] == ['protect answered ok=True', 'cancel', 'sent MKT SELL 100']
        assert after.closed.is_success(), after.closed.error
        assert len(after.frames) == 1 and float(after.frames[0]['order']['totalQuantity']) == 100.0
        assert after.frames[0]['order']['action'] == 'SELL' and after.frames[0]['order']['orderType'] == 'MKT'
        assert WAIT <= after.at('sent MKT') < WAIT + A_POLL_OR_TWO


# --------------------------------------------------------------------------
# A cancel that arrives while the noticed order waits for IB's word
# --------------------------------------------------------------------------

def _cancel_all(api, gateway):
    return api.cancel_all()


def _cancel_the_replacement(api, gateway):
    return api.cancel_order([r.orderId for r in gateway.place_requests() if r.order.orderType == 'TRAIL'][-1])


def _drop_the_socket(api, gateway):
    gateway.drop_socket()


def _without_cancels(events):
    return [event for event in events if event != 'cancel']


def _cancelled_by_request(protected, displaced='[100]'):
    """`protect`'s reply about a new order that a cancel request ended inside
    its wait: a failure that says so, calls nothing rejected and names the
    exits the order had displaced, which are not put back."""
    assert not protected.is_success()
    assert ('protective TRAIL SELL 100 AUDIT (order 101) is NOT working: it was cancelled by a cancel request '
            '(Cancelled). ') in protected.error
    assert (f'Working exit order(s) {displaced} were CANCELLED to make room for this placement and were NOT '
            're-placed: check `mmr orders` and re-protect AUDIT if it is still held.') in protected.error
    assert 'REJECTED' not in protected.error and 're-placed as' not in protected.error


class TestACancelThatArrivesDuringTheWait:
    """`cancel` and `cancel-all` take no lock: they act at once, also while a
    protective placement is waiting for IB's verdict. One second after the
    replacement's frame the operator cancels.

    Before the decision a replacement that drew one of the five had no wait:
    it was called rejected at the notice, the restore put the old stop back
    (cancelling the live replacement) and `protect` had answered. A cancel-all
    a second later took the restored stop with it: nothing was left working.

    Now the cancel-all arrives INSIDE the wait and ends the replacement. Until
    2026-12-15 the ended order read as a rejection ("IB REJECTED protective
    TRAIL ... Cancelled ...") and the stop the replacement had displaced was
    put back AFTER the cancel-all: one stop was working (measured in real
    time, tree against tree: nothing working -> the old STP 100 working, put
    back at 1.05-1.07 s). The owner's answer of that day: "your own cancel
    inside the wait is not read as a rejection". `protect` now answers a
    failure that says the new order was cancelled by a cancel request and
    names the exit it had displaced; nothing is put back, and nothing is
    working - what the cancel-all asked for. The same behind a replacement
    that drew 2109 or about which IB said nothing.

    In every test of this class the broker confirms a cancel at once - INSIDE
    the wait. Confirmed when the wait is over, `protect` has answered success
    before (``TestACancelTheBrokerConfirmsAfterTheWait``).

    The last two tests are the other thing that can reach a waiting order
    without the lock: the socket to the gateway drops."""

    @pytest.mark.parametrize('code', [str(code) for code in FIVE])
    @pytest.mark.asyncio
    async def test_a_cancel_all_one_second_after_the_notice_ends_the_replacement_and_nothing_is_put_back(
            self, tmp_path, code):
        # Revised 2026-12-15 (the owner: "your own cancel inside the wait is not read as a rejection"). The
        # second half held: 'the operator acts', 'sent STP SELL 100', 'protect answered ok=False', with "IB
        # REJECTED ... Cancelled ... re-placed as [102]" and STP 100 working after the operator's cancel-all.
        before, after = await _reprotect_under_both(tmp_path, _says(code), TAKEN, operator=_cancel_all)

        # Before decision 48: restored at the notice, answered, and then everything cancelled.
        assert _without_cancels(before.events) == ['sent STP SELL 100', 'protect answered ok=False',
                                                   'the operator acts']
        assert f'ValidationError: Warning {code}, reqId 101' in before.protected.error
        assert 'Previous protective order(s) re-placed as [102]' in before.protected.error
        assert before.acted[0].is_success() and 102 in before.acted[0].obj         # the restored stop went with it
        assert before.working == []

        # Now: the cancel-all finds the replacement waiting and ends it. Nothing is put back.
        assert _without_cancels(after.events) == ['the operator acts', 'protect answered ok=False']
        assert after.at('the operator acts') == 1.0
        _cancelled_by_request(after.protected)
        assert after.acted[0].is_success() and 101 in after.acted[0].obj           # the waiting replacement ...
        assert 102 not in after.acted[0].obj                                       # ... and no stop: none existed
        assert after.working == []

    @pytest.mark.parametrize('replacement', [_says('2109'), NOT_A_WORD], ids=['2109', 'not a word'])
    @pytest.mark.asyncio
    async def test_it_is_what_a_cancel_all_does_behind_a_silent_replacement(self, tmp_path, replacement):
        # (revised 2026-12-15 with the test above: the three used to end with the old stop put back)
        before, after = await _reprotect_under_both(tmp_path, replacement, TAKEN, operator=_cancel_all)
        with pytest.MonkeyPatch.context() as patch:              # ... and behind one of the five, as they are
            noticed = await _reprotect(tmp_path / 'noticed', _WaitClock(patch), _says('404'), TAKEN,
                                       operator=_cancel_all)
        assert before.events == after.events == noticed.events
        assert _without_cancels(after.events) == ['the operator acts', 'protect answered ok=False']
        assert before.working == after.working == noticed.working == []
        for seen in (before, after, noticed):
            _cancelled_by_request(seen.protected)

    @pytest.mark.asyncio
    async def test_behind_a_warning_the_decision_left_alone_a_cancel_all_leaves_nothing_under_both(self, tmp_path):
        before, after = await _reprotect_under_both(tmp_path, _says('434'), TAKEN, operator=_cancel_all)
        assert before.events == after.events
        assert _without_cancels(after.events) == ['sent STP SELL 100', 'protect answered ok=False',
                                                  'the operator acts']
        assert before.working == after.working == []

    @pytest.mark.parametrize('code', ['404', '481'])
    @pytest.mark.asyncio
    async def test_a_cancel_of_the_replacement_is_a_cancel_and_the_old_stop_is_not_put_back(self, tmp_path, code):
        # `cancel N` of the trailing stop. Before decision 48 the replacement was gone already and the old
        # stop back when the cancel arrived. Now the cancel is what ends the replacement - and, since the
        # owner's answer of 2026-12-15, that is the operator's cancel and no rejection: the old stop is not
        # put back after it. (Until then this test held "the same single stop is working either way".)
        before, after = await _reprotect_under_both(tmp_path, _says(code), TAKEN, operator=_cancel_the_replacement)
        assert _without_cancels(before.events) == ['sent STP SELL 100', 'protect answered ok=False',
                                                   'the operator acts']
        assert before.working == [(102, 'STP', 100.0, 'Submitted')]
        assert 'Previous protective order(s) re-placed as [102]' in before.protected.error
        assert _without_cancels(after.events) == ['the operator acts', 'protect answered ok=False']
        _cancelled_by_request(after.protected)
        assert after.working == []

    @pytest.mark.parametrize('code', ['404', '481'])
    @pytest.mark.asyncio
    async def test_a_socket_that_drops_during_the_wait_ends_nothing(self, tmp_path, code):
        # Not a cancel, and not a verdict either: one second after the replacement's frame the socket to the
        # gateway drops, and ib_async marks every live order of the session Disconnected - a fact about this
        # process's transport. Now that finds the replacement waiting: it is kept, nothing is cancelled and
        # nothing put back, and `protect` answers success with the status as it stands. Before, the restore
        # had long happened (the live replacement cancelled, the old stop put back).
        before, after = await _reprotect_under_both(tmp_path, _says(code), TAKEN, operator=_drop_the_socket)
        assert _without_cancels(before.events) == ['sent STP SELL 100', 'protect answered ok=False',
                                                   'the operator acts']
        assert before.events.count('cancel') == 1                         # the live replacement, by the restore
        assert after.events == ['the operator acts', 'protect answered ok=True']
        assert after.protected.is_success() and after.protected.obj.order.orderType == 'TRAIL'
        assert after.protected.obj.orderStatus.status == 'Disconnected'
        assert WAIT <= after.at('protect answered') < WAIT + A_POLL_OR_TWO

    @pytest.mark.parametrize('replacement', [_says('2109'), NOT_A_WORD], ids=['2109', 'not a word'])
    @pytest.mark.asyncio
    async def test_as_a_socket_drop_already_went_behind_a_silent_replacement(self, tmp_path, replacement):
        before, after = await _reprotect_under_both(tmp_path, replacement, TAKEN, operator=_drop_the_socket)
        for seen in (before, after):
            assert seen.events == ['the operator acts', 'protect answered ok=True']
            assert seen.protected.obj.orderStatus.status == 'Disconnected'


# --------------------------------------------------------------------------
# An order the broker ends after the wait
# --------------------------------------------------------------------------

LATER = WAIT + 2.0                      # two seconds after any acceptance wait of the order has ended


class TestAnOrderTheBrokerEndsAfterTheWait:
    """The other side of keeping the order. A refusal by the broker puts the
    displaced stop back only while `protect` is still waiting for IB's word;
    once the wait has ended the order is kept and the request has answered.
    If the broker then ends the kept order - a hold that fails - nothing is
    put back: no order protects the stock, and the request that could have
    said so answered success before. That is what happens to any working stop
    the broker cancels later, and to a replacement that drew 2109, or nothing
    at all, under both rules. Before the decision the question did not arise for the
    five: the replacement was called rejected at the notice and the old stop
    was back long before the broker ended anything. Whether a kept order that
    dies before it ever worked should bring the old stop back is the owner's;
    this is what the decision as taken does.

    Measured in real time with the production wait, tree against tree: the
    replacement draws 404 / 481, the broker says nothing more for the wait and
    ends the order at 6 s. At 7.5 s the old STP 100 is working on the tree
    before the decision (put back at 0.1 s, `protect` answered "IB REJECTED")
    and NOTHING is working on this one (`protect` answered success at 4.0 s).
    Behind 2109 or no word at all, nothing is working on either.

    The operator can bring the same about: `cancel N` of the waiting
    replacement, confirmed by the broker when the wait is over
    (``TestACancelTheBrokerConfirmsAfterTheWait``)."""

    @pytest.mark.parametrize('code', [str(code) for code in FIVE])
    @pytest.mark.asyncio
    async def test_a_kept_replacement_the_broker_ends_later_leaves_no_stop(self, tmp_path, code):
        before, after = await _reprotect_under_both(
            tmp_path, _says(code, 'ended', LATER), TAKEN, until=LATER + 1.0)
        # Before: rejected at the notice, the old stop back (the restore cancelled the replacement, so the
        # broker ends nothing later).
        assert before.events == ['cancel', 'sent STP SELL 100', 'protect answered ok=False']
        assert before.working == [(102, 'STP', 100.0, 'Submitted')]
        # Now: kept, answered success when the wait ended - and then ended by the broker. Not a frame follows.
        assert after.events == ['protect answered ok=True']
        assert WAIT <= after.at('protect answered') < WAIT + A_POLL_OR_TWO
        assert after.working == []

    @pytest.mark.parametrize('replacement', [_says('2109', 'ended', LATER), _says(None, 'ended', LATER)],
                             ids=['2109', 'not a word'])
    @pytest.mark.asyncio
    async def test_as_behind_a_notice_mmr_knew_or_no_word_at_all_under_both(self, tmp_path, replacement):
        before, after = await _reprotect_under_both(tmp_path, replacement, TAKEN, until=LATER + 1.0)
        for seen in (before, after):
            assert seen.events == ['protect answered ok=True']
            assert WAIT <= seen.at('protect answered') < WAIT + A_POLL_OR_TWO
            assert seen.working == []

    @pytest.mark.parametrize('code', ['404', '481'])
    @pytest.mark.asyncio
    async def test_an_exit_put_back_that_the_broker_ends_later_was_reported_re_placed(self, tmp_path, code):
        # The same for an exit MMR puts back after a real refusal (321). Nothing is working in the end under
        # either rule. Before, `protect` had said so at the notice - about a stop that was live then. Now it
        # says the stop was re-placed, when the stop's own wait has ended; the broker ends it two seconds
        # later.
        before, after = await _reprotect_under_both(
            tmp_path, _says('321'), _says(code, 'ended', LATER), until=LATER + 1.0)
        assert before.events == after.events == ['sent STP SELL 100', 'protect answered ok=False']
        assert before.working == after.working == []
        assert 'PREVIOUS PROTECTION [100] WAS CANCELLED AND COULD NOT BE RESTORED' in before.protected.error
        assert before.at('protect answered') < A_POLL_OR_TWO
        assert 'Previous protective order(s) re-placed as [102]' in after.protected.error
        assert 'UNPROTECTED' not in after.protected.error
        assert WAIT <= after.at('protect answered') < WAIT + A_POLL_OR_TWO


# --------------------------------------------------------------------------
# What else happens while the noticed order waits for IB's word
# --------------------------------------------------------------------------

TRAILING_STOP = ('TRAIL', dict(trailing_percent=5))
TAKE_PROFIT = ('LMT', dict(limit_price=14))
CROSSES_A_CANCEL = 'or as soon as a cancel for it is requested'


async def _protect_again(directory, clock, says, *, new=TRAILING_STOP, approval=False, queued=None, meanwhile=(),
                         close_out=False):
    """100 shares protected by a stop are protected anew with ONE order for
    100 (``new``: a trailing stop, or a take-profit limit), which displaces the
    stop. The broker says ``says`` about the new order at once (a name in
    ``SAYS``; ``None``: not a word) and of itself nothing more. Every other
    order it takes at once. It confirms a cancel at once (unless ``meanwhile``
    says later) with the quantity that had traded, as IB reports a cancelled
    order; it answers the cancel of an order that has filled with 10148; and
    it never fills, or ends a second time, an order that is over.

    ``meanwhile`` is what else happens, each ``(seconds, what, ...)``: seconds
    of acceptance wait after the new order's frame - inside the wait when one
    is running at that second, and otherwise once `protect` has answered (the
    clock then runs on until all of it has happened):

      (2.0, 'position', '60')          the broker reports the stock position
                                       ('0': gone)
      (1.0, 'trades', 30, 'status first')
                                       30 of the new order execute: IB's
                                       orderStatus, then the execution receipt
      (1.0, 'trades', 30, 'receipt first')
                                       ... the receipt alone, before any status
      (1.0, 'trades', 30, ..., CROSSES_A_CANCEL)
                                       ... at that second, or at the moment a
                                       cancel for the order is requested if
                                       that comes first: a fill that crosses
                                       the cancel on the wire
      (1.0, 'cancel', 3.5)             the operator cancels the new order
                                       (`cancel N`); the broker confirms that
                                       cancel 3.5 s later

    ``queued`` is a request that arrives when the new order's frame is
    written: the protective placement is in flight and holds the account's
    order lock. ``approval``: the stack requires an approved proposal for
    opening exposure (``require_proposal_approval``). ``close_out``: when all
    of the above is over, the broker's position report catches up with what
    traded - 100 less every share the stock's SELL orders executed - and the
    operator closes what is held then, as `mmr close` does: a direct SELL of
    the position as it is read.

    Runs with the PRODUCTION acceptance wait on ``clock``; every event comes
    with the seconds of acceptance wait since the new order's frame."""
    trader, api, ib, gateway = await _world(directory, others=None, held=100)
    del trader.ACCEPTANCE_TIMEOUT_S                      # the harness's short wait; from here on, production's
    assert not hasattr(trader, 'ACCEPTANCE_TIMEOUT_S')
    if approval:
        trader.require_proposal_approval = True
    kind, price = new
    happened, frames, market_orders, acted, origin = [], [], [], [], []
    over, filled, traded, crossing, late = set(), set(), {}, {}, {}
    new_order_sent = asyncio.Event()

    def note(what):
        happened.append((round(clock.now - origin[0], 2) if origin else None, what))

    def report_position(size):
        gateway.position_rows[:] = [row for row in gateway.position_rows if row[1].conId != _stock().conId]
        gateway.position_rows.append((trader.ib_account, _stock(), size, 10.0))
        gateway.position(trader.ib_account, _stock(), size)
        note(f'the broker reports the stock position {size}')

    def execute(order_id, shares, messages):
        if order_id in over:
            return
        crossing.pop(order_id, None)
        trade = ib.wrapper.trades[(gateway.client_id, order_id)]
        done = traded.get(order_id, 0) + shares
        traded[order_id] = done
        note(f'{shares:g} of the new order trade')
        if messages == 'status first':                   # the usual order of IB's two messages
            if done >= float(trade.order.totalQuantity):
                over.add(order_id)
                filled.add(order_id)
            gateway.status(order_id, 'Filled' if order_id in filled else 'Submitted', filled=done)
        else:
            assert messages == 'receipt first', messages
        # The execution receipt, as ib_async's own decoder hands it to the wrapper.
        ib.wrapper.execDetails(-1, trade.contract, Execution(
            execId=f'0000e.{order_id}.{len(trade.fills) + 1:02d}',
            time=dt.datetime(2026, 12, 8, 14, 31, tzinfo=dt.timezone.utc), acctNumber=trade.order.account,
            exchange='SCRIPTED', side='SLD', shares=Decimal(str(shares)), price=Decimal('10'),
            permId=trade.orderStatus.permId or trade.order.permId, clientId=gateway.client_id, orderId=order_id,
            cumQty=Decimal(str(done)), avgPrice=Decimal('10'), orderRef=trade.order.orderRef))

    def confirm(order_id):
        if order_id in over:
            return
        over.add(order_id)
        gateway.status(order_id, 'Cancelled', filled=traded.get(order_id, 0))

    def operator_cancels(order_id, confirmed_after):
        note('the operator cancels the new order')
        if order_id not in over:
            late[order_id] = confirmed_after
        acted.append(api.cancel_order(order_id))

    def on_place(request):
        order_id, placed_kind = request.orderId, request.order.orderType
        if placed_kind == kind and not origin:
            origin.append(clock.now)
            new_order_sent.set()
            for seconds, what, *details in meanwhile:
                if what == 'position':
                    clock.at(clock.now + seconds, lambda size=details[0]: report_position(size))
                elif what == 'trades':
                    shares, messages = details[:2]
                    if details[2:] == [CROSSES_A_CANCEL]:
                        crossing[order_id] = (shares, messages)
                    else:
                        assert not details[2:], details
                    clock.at(clock.now + seconds, lambda s=shares, m=messages: execute(order_id, s, m))
                elif what == 'cancel':
                    clock.at(clock.now + seconds, lambda after=details[0]: operator_cancels(order_id, after))
                else:
                    raise AssertionError(what)
            note(f'sent {placed_kind} {request.order.action} {float(request.order.totalQuantity):g}')
            if says is not None:
                gateway.error(order_id, *SAYS[says])
            return
        note(f'sent {placed_kind} {request.order.action} {float(request.order.totalQuantity):g}')
        gateway.accept(order_id, 'Submitted')
        if placed_kind == 'MKT':                         # an exit (or what became of one): its frame, without its ids
            order = MessageToDict(request)
            order.pop('orderId', None)
            order['order'] = {key: value for key, value in order['order'].items()
                              if key not in ('orderId', 'orderRef')}
            frames.append(order)
            market_orders.append(order_id)

    def on_cancel(order_id):
        note('cancel')
        if order_id in crossing:                         # the fill crosses the cancel: the order trades first
            execute(order_id, *crossing[order_id])
        if order_id in filled:                           # as IB answers the cancel of an order that has filled
            gateway.error(order_id, 10148, f'OrderId {order_id} that needs to be cancelled cannot be cancelled, '
                                           'state: Filled.')
        elif late.get(order_id) is not None:

            def confirm_late():
                note('the broker confirms the cancel')
                confirm(order_id)
            clock.at(clock.now + late.pop(order_id), confirm_late)
        else:
            confirm(order_id)

    async def the_queued_request():
        await new_order_sent.wait()
        result = await queued(trader, api)
        note(f'the exit answered ok={result.is_success()}')
        return result

    def working():
        return [(t.order.orderId, t.order.orderType, float(t.order.totalQuantity), t.orderStatus.status)
                for t in ib.openTrades()]

    try:
        first = await api.place_standalone_order(_stock(), 'SELL', 100, 'STP', aux_price=8)
        assert first.is_success(), first.error
        gateway.on_place, gateway.on_cancel = on_place, on_cancel
        # The queued request is its own request (a task of its own, as an RPC request is), released by the
        # new order's frame.
        queued_task = asyncio.ensure_future(the_queued_request()) if queued is not None else None
        protected = await api.place_standalone_order(_stock(), 'SELL', 100, kind, **price)
        shown = getattr(getattr(protected.obj, 'orderStatus', None), 'status', None)
        note(f'protect answered ok={protected.is_success()}')
        when_answered = working()
        closed = await queued_task if queued_task is not None else None
        await clock.run_out()                            # whatever had not happened yet happens now
        await asyncio.sleep(0.1)                         # what the broker says late has landed
        closed_out = None
        if close_out:
            executed = sum(float(fill.execution.shares) for trade in ib.trades()
                           if trade.contract.conId == _stock().conId and trade.order.action == 'SELL'
                           for fill in trade.fills)
            report_position(f'{100 - executed:g}')
            held = [float(p.position) for p in ib.positions() if p.contract.conId == _stock().conId]
            if held and held[0] > 0:
                closed_out = await api.place_order_simple(
                    _stock(), 'SELL', equity_amount=None, quantity=held[0], limit_price=None, market_order=True)
                note(f'the close answered ok={closed_out.is_success()}')
            else:
                note('nothing is held: nothing to close')
            await asyncio.sleep(0.1)
        # first the cancel of the displaced stop, then the new order's frame at second zero
        assert happened[:2] == [(None, 'cancel'), (0.0, f'sent {kind} SELL 100')], happened
        later = happened[2:]
        # How the chokepoint filed each MARKET order: the stamp of its ORDER_SUBMITTED event.
        exit_class = {event.order_id: bool((event.metadata or {}).get('exit_class'))
                      for event in trader.event_store.query_by_order_ids(market_orders)
                      if event.event_type == EventType.ORDER_SUBMITTED}
        return SimpleNamespace(
            events=[what for _, what in later],
            at=lambda start: next((seconds for seconds, what in later if what.startswith(start)), None),
            frames=frames,
            placed_as=['an exit' if exit_class[order_id] else 'an opening' for order_id in market_orders],
            protected=protected, shown=shown, when_answered=when_answered, closed=closed, closed_out=closed_out,
            acted=acted, working=working(),
            held=[float(p.position) for p in ib.positions() if p.contract.conId == _stock().conId])
    finally:
        close_trader(trader)


async def _protect_again_under_both(tmp_path, says, **options):
    """``(as the functions stood, as they are)`` for one ``_protect_again``."""
    seen = []
    for directory, rule in (('before', _as_they_stood), ('after', None)):
        with pytest.MonkeyPatch.context() as patch:
            if rule is not None:
                rule(patch)
            seen.append(await _protect_again(tmp_path / directory, _WaitClock(patch), says, **options))
    return seen


def _sells(seen):
    """The MARKET orders one scenario sent: ``(quantity, 'an exit' / 'an
    opening')`` - how the chokepoint filed each (the ``exit_class`` stamp of
    its ORDER_SUBMITTED event)."""
    for frame in seen.frames:
        assert (frame['order']['orderType'], frame['order']['action']) == ('MKT', 'SELL'), frame
    return [(float(frame['order']['totalQuantity']), placed) for frame, placed in zip(seen.frames, seen.placed_as)]


def _but_for_its_size(frame):
    return {**frame, 'order': {**frame['order'], 'totalQuantity': None}}


def _words(result):
    """What a reply says besides ok / not ok ('' when nothing), without its intent id."""
    return _clean(result.error)


A_CLOSE = {'direct path': _direct('SELL', 100), 'expressive path': _expressive('SELL', 100, algo_name='global')}

# A close of all 100 shares is requested when the trailing stop's frame is written, and two seconds later the
# broker reports another position. ``name -> (how it runs; what follows `protect`'s answer as the functions
# are; the MARKET orders that makes; what the close is told - ok, and words of its reply; what is left
# working)``.
JUDGED_WHEN_THE_WAIT_ENDS = {
    'an opening needs an approved proposal; direct close; the position falls to 60': (
        dict(approval=True, queued=A_CLOSE['direct path'], meanwhile=[(2.0, 'position', '60')]),
        ['cancel', 'sent MKT SELL 60', 'the exit answered ok=True'],
        [(60.0, 'an exit')],
        (True, 'PARTIAL: reduction SUBMITTED; opening REJECTED: opening exposure requires an approved proposal'),
        [(102, 'MKT', 60.0, 'Submitted')]),
    'an opening needs an approved proposal; direct close; the position is reported gone': (
        dict(approval=True, queued=A_CLOSE['direct path'], meanwhile=[(2.0, 'position', '0')]),
        ['the exit answered ok=False'],
        [],
        (False, 'Opening exposure requires an approved proposal (this request carries no authority to open): '
                'no share of this order reduces the position held now'),
        [(101, 'TRAIL', 100.0, 'ValidationError')]),
    'direct close; the position falls to 60': (
        dict(queued=A_CLOSE['direct path'], meanwhile=[(2.0, 'position', '60')]),
        ['cancel', 'sent MKT SELL 60', 'sent MKT SELL 40', 'the exit answered ok=True'],
        [(60.0, 'an exit'), (40.0, 'an opening')],
        (True, ''),
        [(102, 'MKT', 60.0, 'Submitted'), (103, 'MKT', 40.0, 'Submitted')]),
    'expressive close; the position is reported gone': (
        dict(queued=A_CLOSE['expressive path'], meanwhile=[(2.0, 'position', '0')]),
        ['sent MKT SELL 100', 'the exit answered ok=True'],
        [(100.0, 'an opening')],
        (True, ''),
        [(101, 'TRAIL', 100.0, 'ValidationError'), (102, 'MKT', 100.0, 'Submitted')]),
}


class TestARequestJudgedWhenTheWaitEnds:
    """What the wait can cost an exit besides time. A request that queues
    behind a protective placement is JUDGED when the account's order lock is
    free: how much of it reduces the position, how much would open exposure
    and whether the stack lets that part through are read from the position
    as it is THEN. (The owner's decision 3 - an exit whose position has
    shrunk is placed as requested - is about an exit that has been classified,
    under the order lock; a request that still waits for the lock has not
    been.) Before the decision the lock was free about 0.15 s after a
    replacement drew one of the five. Now it is free when the acceptance wait
    ends, and whatever happens to the position in between - a fill reported
    late, an order typed into TWS, another client - is part of what the
    request is judged against.

    Measured in real time with the production wait, the tree before the
    decision (9081610) against the tree with it: a stop replaced by a
    trailing stop that draws 404 / 481 and nothing more, a close of all 100
    requested 20 ms after the trailing stop's frame, and the broker reporting
    another position 2 s after that frame.

      an opening needs an approved proposal (require_proposal_approval):
        direct close, the position falls to 60
            before: MKT SELL 100, 0.13 s after the request
            now:    MKT SELL 60, 4.07-4.09 s after the request; the reply is
                    "PARTIAL: reduction SUBMITTED; opening REJECTED: ..."
        direct close, the position is reported gone
            before: MKT SELL 100, 0.14 s after the request
            now:    NOTHING is sent (answered at 4.0 s: "REJECTED: ... no
                    share of this order reduces the position held now"); the
                    kept trailing stop stays working
      no such requirement:
        direct close, the position falls to 60
            before: MKT SELL 100, 0.13-0.14 s after the request
            now:    MKT SELL 60 and then MKT SELL 40 as an opening, at
                    4.08-4.15 s
        expressive close, the position is reported gone
            before: the stop cancelled, MKT SELL 100 as an exit, at
                    0.13-0.14 s
            now:    MKT SELL 100 as an OPENING at 4.02-4.04 s, beside the
                    kept TRAIL SELL 100, which stays working

    In all four the tree with the decision does exactly what BOTH trees do
    behind a trailing stop that drew 2109 (and behind one that drew 434 both
    trees still sell 100 at 0.13-0.22 s).

    So: the REQUEST is the same request, and no line of the decision
    refuses, defers or resizes it. What goes OUT is what the position read
    at the end of the wait makes of it - and that can be a smaller exit, an
    opening, or nothing, where the exit went out whole before. (Until its
    second review this file said that the exit goes out "the same frame,
    whole" and that nothing refuses or defers it. That holds while the
    position stands still, and not otherwise.) Whether an exit may wait
    behind a protective order's acceptance at all is with the owner, together
    with the time itself."""

    @pytest.mark.parametrize('name', sorted(JUDGED_WHEN_THE_WAIT_ENDS))
    @pytest.mark.parametrize('code', [str(code) for code in FIVE])
    @pytest.mark.asyncio
    async def test_what_goes_out_is_what_the_position_read_then_makes_of_the_request(self, tmp_path, name, code):
        options, then, sells, (ok, words), left = JUDGED_WHEN_THE_WAIT_ENDS[name]
        size = options['meanwhile'][0][2]
        before, after = await _protect_again_under_both(tmp_path, code, **options)

        # Before: the replacement was called rejected at the notice and the stop put back, the lock was free
        # at once, and the close was judged against the 100 shares held then. It cancelled the stop that had
        # been put back and sold all 100 as an exit. The broker's report came two seconds later.
        assert before.events == ['cancel', 'sent STP SELL 100', 'protect answered ok=False', 'cancel',
                                 'sent MKT SELL 100', 'the exit answered ok=True',
                                 f'the broker reports the stock position {size}']
        assert _sells(before) == [(100.0, 'an exit')] and before.at('sent MKT') < A_POLL_OR_TWO
        assert before.closed.is_success() and _words(before.closed) == ''
        assert before.working == [(103, 'MKT', 100.0, 'Submitted')]

        # Now: the replacement is kept and waited for. The report arrives two seconds into the wait, and the
        # close is judged when the wait has ended - against the position as it reads then.
        assert after.events == [f'the broker reports the stock position {size}', 'protect answered ok=True', *then]
        assert after.at('the broker reports') == 2.0
        assert WAIT <= after.at('protect answered') <= after.at('the exit answered') < WAIT + A_POLL_OR_TWO
        assert after.protected.is_success() and after.shown == 'ValidationError'
        assert _sells(after) == sells
        assert after.closed.is_success() is ok and words in _words(after.closed)
        assert words or _words(after.closed) == ''
        assert bool(getattr(after.closed, 'not_submitted', False)) is (not sells)   # nothing sent, and said so
        assert after.working == left
        # The request is the same request: every order made of it is the order of before, but for its size.
        for frame in after.frames:
            assert _but_for_its_size(frame) == _but_for_its_size(before.frames[0])

    @pytest.mark.parametrize('name', sorted(JUDGED_WHEN_THE_WAIT_ENDS))
    @pytest.mark.asyncio
    async def test_as_behind_a_notice_mmr_knew_under_both(self, tmp_path, name):
        # The twin: the same request behind a trailing stop that drew 2109 is judged when that order's wait
        # has ended - before the decision and after it, with the outcome one of the five has now. (A trailing
        # stop about which IB says NOTHING is no twin here: it is an unconfirmed send, which holds its shares,
        # and the stock's own close behind it is deferred while there is a position to reduce - another rule,
        # the same before and after.)
        options, then, sells, (ok, words), left = JUDGED_WHEN_THE_WAIT_ENDS[name]
        size = options['meanwhile'][0][2]
        before, after = await _protect_again_under_both(tmp_path, '2109', **options)
        for seen in (before, after):
            assert seen.events == [f'the broker reports the stock position {size}', 'protect answered ok=True', *then]
            assert WAIT <= seen.at('protect answered') <= seen.at('the exit answered') < WAIT + A_POLL_OR_TWO
            assert _sells(seen) == sells
            assert seen.closed.is_success() is ok and words in _words(seen.closed)
            assert seen.working == left
        assert after.frames == before.frames


def _trading(shares, messages, crosses=False):
    """``shares`` of the new order execute one second into its wait: 30 of a
    trailing stop for 100, or all 100 of a take-profit limit. Then the
    position report catches up and what is held is closed."""
    return dict(new=TRAILING_STOP if shares < 100 else TAKE_PROFIT, close_out=True,
                meanwhile=[(1.0, 'trades', shares, messages, *([CROSSES_A_CANCEL] if crosses else []))])


# As the functions stood, a replacement that drew one of the five never traded: it was called rejected at the
# notice, the restore cancelled it and put the old stop back - 100 shares of stop over 100 held - and the close
# that follows cancels that stop and sells all 100.
REJECTED_BEFORE_IT_COULD_TRADE = ['cancel', 'sent STP SELL 100', 'protect answered ok=False',
                                  'the broker reports the stock position 100', 'cancel', 'sent MKT SELL 100',
                                  'the close answered ok=True']
# As the functions are - and behind 2109 under both: ``(shares, how IB says so) -> (what happens; the status
# `protect` shows, None when it answers IB REJECTED; what is working when it answers; what is left working in
# the end; what is held in the end)``.
TRADED_INSIDE_THE_WAIT = {
    (30, 'status first'): (
        ['30 of the new order trade', 'protect answered ok=True', 'the broker reports the stock position 70',
         'cancel', 'sent MKT SELL 70', 'the close answered ok=True'],
        'Submitted', [(101, 'TRAIL', 100.0, 'Submitted')], [(102, 'MKT', 70.0, 'Submitted')], [70.0]),
    (100, 'status first'): (
        ['100 of the new order trade', 'protect answered ok=True', 'the broker reports the stock position 0',
         'nothing is held: nothing to close'],
        'Filled', [], [], []),
    # A fill is acceptance (the owner's answer of 2026-12-15): the receipt alone is enough. Until then these
    # two rows read "cancel, sent STP SELL 100, protect answered ok=False" - the remainder of an order that
    # had traded cancelled, and the old stop back at 100 over 70 held, or over a flat position. (The script
    # sends no status after the receipt, so the order still shows the marker it carried.)
    (30, 'receipt first'): (
        ['30 of the new order trade', 'protect answered ok=True', 'the broker reports the stock position 70',
         'cancel', 'sent MKT SELL 70', 'the close answered ok=True'],
        'ValidationError', [(101, 'TRAIL', 100.0, 'ValidationError')], [(102, 'MKT', 70.0, 'Submitted')], [70.0]),
    (100, 'receipt first'): (
        ['100 of the new order trade', 'protect answered ok=True', 'the broker reports the stock position 0',
         'nothing is held: nothing to close'],
        'ValidationError', [(101, 'LMT', 100.0, 'ValidationError')], [(101, 'LMT', 100.0, 'ValidationError')], []),
}


def _what_happened(seen):
    return (seen.events, seen.shown, seen.when_answered, seen.working, seen.held)


class TestAReplacementThatTradesInsideTheWait:
    """A noticed replacement is kept, so it can TRADE before it has a verdict
    - which it never could while the notice was read as a rejection: the
    restore cancelled it at the notice. What follows depends on the order in
    which IB's two messages for an execution arrive.

    (i) The orderStatus first, then the execution receipt (the usual order).
    The status is a working one: the order is accepted, `protect` answers
    success (Submitted / Filled), nothing is put back, and a close of what is
    then held goes out - MKT SELL 70 after 30 traded, nothing after a complete
    fill. Before the decision the order had been cancelled before it could
    trade: 100 shares of stop over 100 held, and the close sold 100.

    (ii) The receipt BEFORE any status. ib_async logs "Fill 30@10" under the
    marker the order still carries, with error code 0. A fill is acceptance
    (the owner's answer of 2026-12-15): `protect` answers success at the
    receipt, nothing of the order is cancelled and the old stop is not put
    back; the close of what is then held sells 70 after 30 traded, and
    nothing after a complete fill. Until that answer a marker entry that is
    no notice was a hard one whatever it said, so `protect` answered "IB
    REJECTED protective ...: ValidationError: Fill 30@10 ... re-placed as
    [102]", the restore cancelled the remainder of an order that had TRADED
    and put the old stop back at its old size: STP SELL 100 over 70 held -
    and, after a complete fill, over a FLAT position with nothing to close.

    Both are, frame for frame, what happens behind 2109: the decision moved
    the five into that class, and the answer of 2026-12-15 took the receipt-
    first race out of the class as a whole. The tree before decision 48 had
    its own way to a stop larger than the position for the five - a fill
    that crosses the cancel of the falsely rejected replacement on the wire
    (the last test) left the old stop, 100 shares of it, over what remained:
    over a flat position when the fill was complete. That race is the false
    rejection's, is gone with it, and is what the last test still records.

    Measured in real time, tree against tree (the replacement trades 150 ms
    after the notice), and held here with the production wait on the virtual
    clock, the replacement trading one second into its wait.

    The scripted gateway confirms a cancel with the quantity that had traded,
    as IB reports a cancelled order. (Confirmed with 0 after an execution, the
    order journal keeps the order's reservation and every later exit is
    DEFERRED behind it - the script's doing, not the stack's.)"""

    @pytest.mark.parametrize('shares', [30, 100], ids=['30 of it', 'all of it'])
    @pytest.mark.parametrize('code', [str(code) for code in FIVE])
    @pytest.mark.asyncio
    async def test_the_status_first_it_is_kept_and_what_is_held_then_is_closed(self, tmp_path, shares, code):
        before, after = await _protect_again_under_both(tmp_path, code, **_trading(shares, 'status first'))
        kind = 'TRAIL' if shares < 100 else 'LMT'

        assert before.events == REJECTED_BEFORE_IT_COULD_TRADE
        assert f'IB REJECTED protective {kind} SELL 100 AUDIT (order 101): ValidationError: Warning {code}, ' \
               'reqId 101' in before.protected.error
        assert before.when_answered == [(102, 'STP', 100.0, 'Submitted')] and before.held == [100.0]
        assert _sells(before) == [(100.0, 'an exit')]

        assert _what_happened(after) == TRADED_INSIDE_THE_WAIT[(shares, 'status first')]
        assert after.protected.is_success() and _words(after.protected) == ''
        assert 1.0 <= after.at('protect answered') < 1.0 + A_POLL_OR_TWO     # at IB's word, not at the wait's end
        assert 'sent STP SELL 100' not in after.events                       # nothing is put back
        assert _sells(after) == ([(70.0, 'an exit')] if shares < 100 else [])

    @pytest.mark.parametrize('shares', [30, 100], ids=['30 of it', 'all of it'])
    @pytest.mark.parametrize('code', [str(code) for code in FIVE])
    @pytest.mark.asyncio
    async def test_the_receipt_before_any_status_is_acceptance_and_nothing_is_cancelled_or_put_back(
            self, tmp_path, shares, code):
        # Revised 2026-12-15 on the owner's answer "A fill is acceptance". Until then the second half of this
        # test held today's defect: `protect` answered "IB REJECTED ...: ValidationError: Fill 30@10 ...
        # re-placed as [102]", and STP SELL 100 was working over 70 held, or over a flat position.
        before, after = await _protect_again_under_both(tmp_path, code, **_trading(shares, 'receipt first'))
        kind = 'TRAIL' if shares < 100 else 'LMT'

        # Before decision 48: rejected at the notice, before the order could trade. The stop put back fits
        # the position.
        assert before.events == REJECTED_BEFORE_IT_COULD_TRADE
        assert before.when_answered == [(102, 'STP', 100.0, 'Submitted')] and before.held == [100.0]
        assert _sells(before) == [(100.0, 'an exit')]

        # Now: kept, it trades, and the receipt is acceptance - at IB's word, not at the wait's end.
        assert _what_happened(after) == TRADED_INSIDE_THE_WAIT[(shares, 'receipt first')]
        assert after.protected.is_success() and _words(after.protected) == ''
        assert after.protected.obj.order.orderType == kind
        assert 1.0 <= after.at('protect answered') < 1.0 + A_POLL_OR_TWO
        assert 'sent STP SELL 100' not in after.events                       # the old stop is not put back
        assert after.events[:2] == [f'{shares} of the new order trade', 'protect answered ok=True']  # no cancel
        # What is held then is closed whole: 70 after 30 traded, nothing after a complete fill.
        assert _sells(after) == ([(70.0, 'an exit')] if shares < 100 else [])
        assert all(order_type != 'STP' for _, order_type, _, _ in after.working)

    @pytest.mark.parametrize('shares, messages', sorted(TRADED_INSIDE_THE_WAIT))
    @pytest.mark.parametrize('crosses', [False, True], ids=['as scripted', 'a fill that may cross a cancel'])
    @pytest.mark.asyncio
    async def test_as_behind_a_notice_mmr_knew_under_both(self, tmp_path, shares, messages, crosses):
        # The twin: a replacement that drew 2109 and trades inside its wait, before the decision and after it.
        # (MMR sends no cancel for it before it trades, so a fill has no cancel to cross.)
        before, after = await _protect_again_under_both(tmp_path, '2109', **_trading(shares, messages, crosses))
        assert _what_happened(before) == _what_happened(after) == TRADED_INSIDE_THE_WAIT[(shares, messages)]
        assert before.frames == after.frames
        assert _words(before.protected) == _words(after.protected)

    @pytest.mark.parametrize('shares, messages', sorted(TRADED_INSIDE_THE_WAIT))
    @pytest.mark.parametrize('code', ['404', '481'])
    @pytest.mark.asyncio
    async def test_before_the_decision_a_fill_that_crossed_the_cancel_ended_the_same_way(
            self, tmp_path, shares, messages, code):
        # The race the five were in before: the notice read as a rejection, the restore cancelled the live
        # replacement - and the order traded although its cancel was on the way. The old stop was put back at
        # its old size while the position report still read 100.
        before, after = await _protect_again_under_both(tmp_path, code, **_trading(shares, messages, crosses=True))
        assert before.events[:4] == ['cancel', f'{shares} of the new order trade', 'sent STP SELL 100',
                                     'protect answered ok=False']
        assert f'ValidationError: Warning {code}, reqId 101' in before.protected.error
        assert before.when_answered == [(102, 'STP', 100.0, 'Submitted')]
        if shares < 100:                                         # 100 shares of stop over 70; the close sells 70
            assert before.held == [70.0] and _sells(before) == [(70.0, 'an exit')]
            assert before.events[4:] == ['the broker reports the stock position 70', 'cancel', 'sent MKT SELL 70',
                                         'the close answered ok=True']
        else:                                                    # a stop for 100 working over a flat position
            assert before.held == [] and before.frames == []
            assert before.events[4:] == ['the broker reports the stock position 0',
                                         'nothing is held: nothing to close']
            assert before.working == [(102, 'STP', 100.0, 'Submitted')]
        # Now nothing is cancelled before the order trades: it goes as it goes without a crossing.
        assert _what_happened(after) == TRADED_INSIDE_THE_WAIT[(shares, messages)]


class TestACancelTheBrokerConfirmsAfterTheWait:
    """`cancel N` of the waiting replacement, again - with the broker's
    confirmation arriving when the wait is over. A cancel is a request until
    the broker confirms it; the order is ``PendingCancel`` meanwhile, and that
    is no verdict.

    Confirmed INSIDE the wait, `protect` answers that the new order was
    cancelled by a cancel request and nothing is put back (``TestACancelThat
    ArrivesDuringTheWait``; until the owner's answer of 2026-12-15 the ended
    replacement read as a rejection and the old stop came back). Confirmed AFTER the
    wait, `protect` has answered success showing PendingCancel, nothing is put
    back when the confirmation comes, and NOTHING is working - where before
    the decision the old stop had been put back at the notice. It is "an order
    the broker ends after the wait" reached by the operator's own cancel, and
    it is what happens behind 2109 or no word at all under both rules.

    Measured in real time, tree against tree (acceptance wait 0.4 s, `cancel
    N` 250 ms after the replacement's frame, the broker confirming 400 ms
    later): the old STP 100 working ("re-placed as [102]") on the tree before
    the decision, nothing working on the tree with it; behind 2109 nothing
    working on either."""

    # the operator cancels one second into the wait; the broker confirms that many seconds later
    INSIDE, AFTER = 2.5, 3.5

    @pytest.mark.parametrize('code', [str(code) for code in FIVE])
    @pytest.mark.asyncio
    async def test_no_stop_is_working_where_the_old_one_was_put_back(self, tmp_path, code):
        before, after = await _protect_again_under_both(tmp_path, code, meanwhile=[(1.0, 'cancel', self.AFTER)])

        # Before: rejected at the notice and the old stop put back. The cancel, a second later, names an
        # order that is over.
        assert _without_cancels(before.events) == ['sent STP SELL 100', 'protect answered ok=False',
                                                   'the operator cancels the new order']
        assert 'Previous protective order(s) re-placed as [102]' in before.protected.error
        assert before.working == [(102, 'STP', 100.0, 'Submitted')]

        # Now: the cancel finds the replacement waiting. The wait ends with the cancel unconfirmed.
        assert after.events == ['the operator cancels the new order', 'cancel', 'protect answered ok=True',
                                'the broker confirms the cancel']
        assert after.at('the operator cancels') == 1.0 and after.at('the broker confirms') == 1.0 + self.AFTER
        assert WAIT <= after.at('protect answered') < WAIT + A_POLL_OR_TWO
        assert after.protected.is_success() and after.shown == 'PendingCancel'
        assert after.when_answered == [(101, 'TRAIL', 100.0, 'PendingCancel')]
        assert after.working == [] and after.held == [100.0]       # 100 shares, and no order protects them

    @pytest.mark.parametrize('says', ['2109', None], ids=['2109', 'not a word'])
    @pytest.mark.asyncio
    async def test_as_behind_a_notice_mmr_knew_or_no_word_at_all_under_both(self, tmp_path, says):
        before, after = await _protect_again_under_both(tmp_path, says, meanwhile=[(1.0, 'cancel', self.AFTER)])
        for seen in (before, after):
            assert seen.events == ['the operator cancels the new order', 'cancel', 'protect answered ok=True',
                                   'the broker confirms the cancel']
            assert WAIT <= seen.at('protect answered') < WAIT + A_POLL_OR_TWO
            assert seen.shown == 'PendingCancel' and seen.working == [] and seen.held == [100.0]

    @pytest.mark.parametrize('says', ['404', '481', '2109', None], ids=['404', '481', '2109', 'not a word'])
    @pytest.mark.asyncio
    async def test_confirmed_inside_the_wait_it_is_a_cancel_and_nothing_is_put_back(self, tmp_path, says):
        # The other side of the line, on the same script: the confirmation half a second before the wait would
        # have ended. As the functions are, for one of the five and for the notices MMR knew alike. (Until
        # the owner's answer of 2026-12-15 the old stop was put back here: 'sent STP SELL 100' and "IB
        # REJECTED ... Cancelled ... re-placed as [102]".)
        with pytest.MonkeyPatch.context() as patch:
            seen = await _protect_again(tmp_path, _WaitClock(patch), says, meanwhile=[(1.0, 'cancel', self.INSIDE)])
        assert seen.events == ['the operator cancels the new order', 'cancel', 'the broker confirms the cancel',
                               'protect answered ok=False']
        assert 1.0 + self.INSIDE <= seen.at('protect answered') < 1.0 + self.INSIDE + A_POLL_OR_TWO < WAIT
        _cancelled_by_request(seen.protected)
        assert seen.working == [] and seen.held == [100.0]


# --------------------------------------------------------------------------
# The executor
# --------------------------------------------------------------------------

def _stops_come_back_marked(ctx, monkeypatch, code, text):
    from ib_async.objects import TradeLogEntry
    place = ctx.server.client.subscribe_place_order.side_effect

    async def place_and_mark(contract, order):
        result = await place(contract, order)
        if order.orderType == 'STP':
            trade = next(t for t in ctx.server.placed if t.order.orderId == order.orderId)
            trade.log.append(TradeLogEntry(dt.datetime(2026, 12, 8, tzinfo=dt.timezone.utc), 'ValidationError',
                                           f'Warning {code}, reqId {order.orderId}: {text}', code))
            trade.orderStatus.status = 'ValidationError'
            ctx.server.book.add_update_trade(trade)
            ctx.server.order_tracker.on_trade(trade)
            assert ctx.server.order_tracker.flush(timeout=1)
        return result

    monkeypatch.setattr(ctx.server.client.subscribe_place_order, 'side_effect', place_and_mark)


def _stops_come_back_unanswered(ctx, monkeypatch):
    """The broker says nothing about a stop: it stays as ib_async made it."""
    place = ctx.server.client.subscribe_place_order.side_effect

    async def place_and_hear_nothing(contract, order):
        result = await place(contract, order)
        if order.orderType == 'STP':
            trade = next(t for t in ctx.server.placed if t.order.orderId == order.orderId)
            trade.orderStatus.status = 'PendingSubmit'
            ctx.server.book.add_update_trade(trade)
            ctx.server.order_tracker.on_trade(trade)
            assert ctx.server.order_tracker.flush(timeout=1)
        return result

    monkeypatch.setattr(ctx.server.client.subscribe_place_order, 'side_effect', place_and_hear_nothing)


def _placed(ctx):
    return [(str(t.order.action), t.order.orderType, float(t.order.totalQuantity), t.orderStatus.status)
            for t in ctx.server.placed]


def _close_intents(ctx):
    store = IntentStore(ctx.path)
    try:
        return store.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='CLOSE')
    finally:
        store.journal.close()


class TestTheExecutor:
    @pytest.mark.parametrize('rule', ['as the functions stood', 'as they are'])
    def test_its_stop_draws_the_notice_and_its_orders_are_the_same_under_both(
            self, native_protection_owner, monkeypatch, rule):
        ctx = native_protection_owner
        if rule == 'as the functions stood':
            _as_they_stood(monkeypatch)
        _stops_come_back_marked(ctx, monkeypatch, *SAYS['404'])
        ctx.manager._process_signal(ctx.work(quantity=40))
        opening, = ctx.server.placed
        ctx.fill(opening)

        ctx.manager.manage_positions()                       # places the protective stop

        assert _placed(ctx) == [('BUY', 'MKT', 40.0, 'Filled'), ('SELL', 'STP', 40.0, 'ValidationError')]
        stop = ctx.server.placed[1]
        protective, = _native_protection_intents(ctx)
        if rule == 'as the functions stood':                 # filed on a reply that said IB REJECTED a live stop
            assert protective['status'] == 'UNKNOWN'
            assert 'IB REJECTED protective STP SELL 40 AUDIT' in protective['payload']['error']
        else:
            assert protective['status'] == 'WORKING' and protective['payload']['order_ids'] == [stop.order.orderId]

        for _ in range(3):                                   # later passes place no second stop under either
            ctx.manager.manage_positions()
        assert len(ctx.server.placed) == 2 and len(ctx.protection_calls) == 1 and ctx.cancel_calls == []
        protective, = _native_protection_intents(ctx)
        assert protective['status'] == 'WORKING' and protective['payload']['order_ids'] == [stop.order.orderId]

        ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))

        assert _placed(ctx) == [('BUY', 'MKT', 40.0, 'Filled'), ('SELL', 'STP', 40.0, 'Cancelled'),
                                ('SELL', 'MKT', 40.0, 'Submitted')]
        assert ctx.cancel_calls == [stop.order.orderId]
        closing, = _close_intents(ctx)
        assert closing['status'] == 'WORKING'
        assert closing['payload']['order_ids'] == [ctx.server.placed[-1].order.orderId]

    # What the broker says about the executor's stop -> the seconds of acceptance wait its pass is held
    # for: (as the functions stood, as they are).
    HELD_FOR = {
        '404': (0.0, WAIT), '481': (0.0, WAIT), '10233': (0.0, WAIT), '131': (0.0, WAIT), '10018': (0.0, WAIT),
        '2109': (WAIT, WAIT), 'not a word': (WAIT, WAIT),
        '434': (0.0, 0.0), 'taken': (0.0, 0.0),
    }

    @pytest.mark.parametrize('rule', ['as the functions stood', 'as they are'])
    @pytest.mark.parametrize('says', sorted(HELD_FOR))
    def test_the_pass_that_places_its_stop_is_held_for_the_stops_acceptance_wait(
            self, native_protection_owner, monkeypatch, rule, says):
        # The executor has ONE worker, and it waits for the reply to the placement of its stop: signals, time
        # exits and closes of its other holdings are served when that reply is in. A stop that draws one of
        # the five and then nothing now takes the acceptance wait before the reply (4 s, production's - this
        # fixture overrides nothing), where the reply - "IB REJECTED", about a live stop - came at once. It
        # is the time a stop that drew 2109, or about which IB said nothing, held the pass before and holds
        # it now.
        ctx = native_protection_owner
        clock = _WaitClock(monkeypatch)
        if rule == 'as the functions stood':
            _as_they_stood(monkeypatch)
        if says == 'not a word':
            _stops_come_back_unanswered(ctx, monkeypatch)
        elif says != 'taken':
            _stops_come_back_marked(ctx, monkeypatch, *SAYS[says])
        ctx.manager._process_signal(ctx.work(quantity=40))
        opening, = ctx.server.placed
        ctx.fill(opening)
        assert clock.now == 0.0                              # an entry is not waited for here

        ctx.manager.manage_positions()                       # places the protective stop, and waits for the reply

        assert [(str(t.order.action), t.order.orderType, float(t.order.totalQuantity)) for t in ctx.server.placed] \
            == [('BUY', 'MKT', 40.0), ('SELL', 'STP', 40.0)]
        assert len(ctx.protection_calls) == 1
        expected = self.HELD_FOR[says][rule == 'as they are']
        assert expected <= clock.now < expected + A_POLL_OR_TWO
