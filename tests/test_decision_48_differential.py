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
  the decision costs an exit is time. EVERY protective order one request
  places or puts back - the replacement, and each exit it had displaced when
  the replacement is refused - that draws one of the five takes its own
  acceptance wait: until IB's word, or the whole of it (4 s) when IB says
  nothing more. It used to be called rejected at once. The waits add up
  inside one hold of the lock, and an exit queued behind the request leaves
  when the last has ended: up to 4 s x (1 + the exits put back), where it
  left after about 0.2 s. It is the wait every protective order IB says
  nothing about took before and takes now, one per order. Where the exit
  went out before it goes out now, the same frame, whole; and one close that
  was DEFERRED before - behind the unconfirmed put-back of a falsely rejected
  replacement - is sent. Held with the production wait on a virtual clock
  (the seconds of acceptance wait that pass before the queued exit's frame),
  for the replacement and for the put-back half.
* A CANCEL THAT ARRIVES DURING THE WAIT. `cancel-all` takes no lock. One that
  arrives while a noticed replacement waits for IB's word ends the
  replacement, the ended order reads as a rejection, and the stop it had
  displaced is put back AFTER the cancel-all: one stop is working where
  nothing was (before, the restore had happened at the notice and the
  cancel-all took the restored stop with it). As behind a replacement IB
  says nothing about, before and after. A socket that drops in the wait is
  no verdict either: the order is kept and `protect` answers success.
* AN ORDER THE BROKER ENDS AFTER THE WAIT. The other side of keeping the
  order: a refusal puts the displaced stop back only while `protect` is still
  waiting for IB's word. A kept order that the broker ends later - a hold
  that fails - leaves the stock with no stop, where before the old stop had
  been put back at the notice. As for a replacement that drew a notice MMR
  knew before, or nothing at all, under both rules.
* THE EXECUTOR, under both: the same orders reach the broker; what changed is
  how its own stop is filed on the pass that placed it (UNKNOWN on an
  "IB REJECTED" reply about a live stop -> WORKING), and that this pass - the
  executor's one worker, which waits for the reply - is held for the stop's
  acceptance wait when the stop draws one of the five and nothing more.

The base tree (4e44d43) and the tree with the decision were also compared
directly, scenario by scenario, when the decision was built, and again in
real time with the production wait after its review (the seconds quoted in
``TestAnExitThatArrivesDuringTheWait``); this file is the part of that
comparison that stays.
"""
import asyncio
import logging
import re
import sys
from decimal import Decimal
from types import SimpleNamespace

import pandas as pd
import pytest
from google.protobuf.json_format import MessageToDict
from ib_async._pb import PlaceOrderRequest_pb2

from ib_boundary_harness import close_trader
from review.test_review_order_contract import _stock
from test_auto_executor import (TS, Action, _freeze_clock, _native_protection_intents,  # noqa: F401 (fixtures)
                                native_protection_owner, native_submit_owner)
from test_open_order_count_and_exits import CALL, _traffic, _world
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
        changed = set()
        for code in range(-100, 12_001):
            for text in TEXTS:
                before, after = _level_before(code, text), ib_informational.ib_log_level(code, text)
                if before != after:
                    assert (before, after) == (logging.ERROR, logging.WARNING), (code, text)
                    changed.add(code)
                else:
                    assert code not in FIVE
        assert sorted(changed) == list(FIVE)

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
    4 s", and for the replacement alone. Both were wrong.)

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

    What the exit IS does not change. Wherever it went out before it goes
    out now: the same frame, whole, as soon as the request ahead of it has its
    answer. The decision makes nothing refuse or defer it, and in one case
    the reverse: a close that used to be deferred behind the unconfirmed
    put-back of a falsely rejected replacement is sent. The seconds in the
    tests below are seconds of ACCEPTANCE WAIT on a virtual clock, with the
    production wait."""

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
        # The one place the decision changes whether a queued exit is SENT, and it is in the exit's favour.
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


class TestACancelThatArrivesDuringTheWait:
    """`cancel` and `cancel-all` take no lock: they act at once, also while a
    protective placement is waiting for IB's verdict. One second after the
    replacement's frame the operator cancels.

    Before the decision a replacement that drew one of the five had no wait:
    it was called rejected at the notice, the restore put the old stop back
    (cancelling the live replacement) and `protect` had answered. A cancel-all
    a second later took the restored stop with it: nothing was left working.

    Now the cancel-all arrives INSIDE the wait. It ends the replacement, the
    ended order reads as a rejection ("IB REJECTED protective TRAIL ...
    Cancelled ...") and the stop the replacement had displaced is put back
    AFTER the cancel-all: one stop is working. It is what a cancel-all did
    before, and does now, behind a replacement that drew 2109 or about which
    IB said nothing. Measured in real time with the production wait, tree
    against tree, the cancel-all one second after the replacement's frame:
    nothing working -> the old STP 100 working, put back at 1.05-1.07 s.

    The last two tests are the other thing that can reach a waiting order
    without the lock: the socket to the gateway drops."""

    @pytest.mark.parametrize('code', [str(code) for code in FIVE])
    @pytest.mark.asyncio
    async def test_a_cancel_all_one_second_after_the_notice_is_followed_by_the_put_back(self, tmp_path, code):
        before, after = await _reprotect_under_both(tmp_path, _says(code), TAKEN, operator=_cancel_all)

        # Before: restored at the notice, answered, and then everything cancelled.
        assert _without_cancels(before.events) == ['sent STP SELL 100', 'protect answered ok=False',
                                                   'the operator acts']
        assert f'ValidationError: Warning {code}, reqId 101' in before.protected.error
        assert 'Previous protective order(s) re-placed as [102]' in before.protected.error
        assert before.acted[0].is_success() and 102 in before.acted[0].obj         # the restored stop went with it
        assert before.working == []

        # Now: the cancel-all finds the replacement waiting; the old stop comes back after it.
        assert _without_cancels(after.events) == ['the operator acts', 'sent STP SELL 100',
                                                  'protect answered ok=False']
        assert after.at('the operator acts') == 1.0
        # (what follows "Cancelled" in the reason is not this test's: whether a rejection's reason may quote a
        # notice is the owner's decision 56)
        assert 'IB REJECTED protective TRAIL SELL 100 AUDIT (order 101): Cancelled' in after.protected.error
        assert 'Previous protective order(s) re-placed as [102]' in after.protected.error
        assert after.acted[0].is_success() and 101 in after.acted[0].obj           # the waiting replacement ...
        assert 102 not in after.acted[0].obj                                       # ... and no stop: none existed yet
        assert after.working == [(102, 'STP', 100.0, 'Submitted')]

    @pytest.mark.parametrize('replacement', [_says('2109'), NOT_A_WORD], ids=['2109', 'not a word'])
    @pytest.mark.asyncio
    async def test_it_is_what_a_cancel_all_already_did_behind_a_silent_replacement(self, tmp_path, replacement):
        before, after = await _reprotect_under_both(tmp_path, replacement, TAKEN, operator=_cancel_all)
        with pytest.MonkeyPatch.context() as patch:              # ... and behind one of the five, as they are
            noticed = await _reprotect(tmp_path / 'noticed', _WaitClock(patch), _says('404'), TAKEN,
                                       operator=_cancel_all)
        assert before.events == after.events == noticed.events
        assert _without_cancels(after.events) == ['the operator acts', 'sent STP SELL 100',
                                                  'protect answered ok=False']
        assert before.working == after.working == noticed.working == [(102, 'STP', 100.0, 'Submitted')]
        for seen in (before, after):
            assert 'IB REJECTED protective TRAIL SELL 100 AUDIT (order 101): Cancelled.' in seen.protected.error
            assert 'Previous protective order(s) re-placed as [102]' in seen.protected.error

    @pytest.mark.asyncio
    async def test_behind_a_warning_the_decision_left_alone_a_cancel_all_leaves_nothing_under_both(self, tmp_path):
        before, after = await _reprotect_under_both(tmp_path, _says('434'), TAKEN, operator=_cancel_all)
        assert before.events == after.events
        assert _without_cancels(after.events) == ['sent STP SELL 100', 'protect answered ok=False',
                                                  'the operator acts']
        assert before.working == after.working == []

    @pytest.mark.parametrize('code', ['404', '481'])
    @pytest.mark.asyncio
    async def test_a_cancel_of_the_replacement_leaves_the_old_stop_working_under_both(self, tmp_path, code):
        # `cancel N` of the trailing stop. Before, the replacement was gone already and the old stop back
        # when the cancel arrived; now the cancel is what ends the replacement, and the old stop is put back
        # after it. The same single stop is working either way.
        before, after = await _reprotect_under_both(tmp_path, _says(code), TAKEN, operator=_cancel_the_replacement)
        assert _without_cancels(before.events) == ['sent STP SELL 100', 'protect answered ok=False',
                                                   'the operator acts']
        assert _without_cancels(after.events) == ['the operator acts', 'sent STP SELL 100',
                                                  'protect answered ok=False']
        assert before.working == after.working == [(102, 'STP', 100.0, 'Submitted')]
        for seen in (before, after):
            assert 'Previous protective order(s) re-placed as [102]' in seen.protected.error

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
    Behind 2109 or no word at all, nothing is working on either."""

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
# The executor
# --------------------------------------------------------------------------

def _stops_come_back_marked(ctx, monkeypatch, code, text):
    import datetime as dt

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
