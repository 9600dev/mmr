"""The daily-PnL feed, over every interleaving of the events that can hit it.

The daily-loss limit is only as good as the number it is given. ``Trader``
takes that number from one IB account-PnL subscription and marks it evaluable
only on a receipt: a callback, for the object the current request registered,
on the current IB connection, carrying a real number. tests/
test_account_pnl_contract.py pins twenty-seven chosen sequences of that. This
file states the rule over ALL sequences:

    daily PnL is evaluable exactly when the most recent callback on the
    CURRENT subscription carried a finite value — and then it IS that value.

The machine drives the production handlers themselves (the subscription setup,
the IB error handler for 1100 / 1101 / 1102 and farm warnings, the connected
and disconnected event handlers, ``reconnect``) against the ``AccountIB`` fake
of the contract tests. Its model is two facts read off the fake broker, never
off the code under test: which PnL object is registered on the current IB
connection, and what the last callback on that object carried.

HARM: an opening order is judged against a daily PnL that is stale (from before
a disconnect, an upstream loss or a replaced connection), belongs to another
account, or was never a number — so a day's loss already past the limit is
read as zero.
"""

from __future__ import annotations

import asyncio
import math
import sys
from types import SimpleNamespace

import pytest
from hypothesis import settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, precondition, rule
from ib_async import PnL

from test_account_pnl_contract import ACCOUNT, AccountIB
from trader.objects import Action
from trader.trading.risk_gate import RiskGate, RiskLimits
from trader.trading.strategy import Signal
from trader.trading.trading_runtime import Trader

MAX_DAILY_LOSS = 1_000.0

_finite = st.one_of(
    st.sampled_from([0.0, -0.0, 25.0, -25.0, -999.99, -1_000.0, -1_000.01, -50_000.0, 1e12, 7, -3]),
    st.floats(min_value=-1e9, max_value=1e9, allow_nan=False, allow_infinity=False))
_not_a_number = st.sampled_from([
    float('nan'), float('inf'), float('-inf'), sys.float_info.max, -sys.float_info.max,
    None, 'unavailable', True, False])


class _NoEvents:
    def query_since(self, since, event_type=None):
        return []


class AccountPnLFeed(RuleBasedStateMachine):
    def __init__(self):
        super().__init__()
        trader = object.__new__(Trader)
        trader.ib_account = ACCOUNT
        trader.client = SimpleNamespace(ib=AccountIB())
        trader.book = SimpleNamespace(get_open_order_count=lambda *_: 0)
        trader.get_positions = lambda: []
        trader.get_pnl = lambda: []
        trader.risk_gate = RiskGate(RiskLimits(max_daily_loss=MAX_DAILY_LOSS), _NoEvents())
        trader._ib_upstream_connected = True
        trader._ib_upstream_error = ''
        trader._main_loop = None
        self.trader = trader
        # The model: the object registered on the current connection, and what
        # the most recent callback on it carried (None: nothing usable).
        self.item = None
        self.receipt = None
        self.retired = []            # (connection, object) pairs that are no longer current
        self.evaluable_seen = 0

    def teardown(self):
        self.trader._invalidate_account_pnl()

    # -- the model ---------------------------------------------------------
    def _registered(self):
        return self.trader.client.ib.active.get((ACCOUNT, ''))

    def _resync(self):
        """A new registration is a new subscription: it starts with no receipt."""
        registered = self._registered()
        if registered is not self.item:
            if self.item is not None:
                self.retired.append((self.item_connection, self.item))
            self.item = registered
            self.item_connection = self.trader.client.ib
            self.receipt = None

    @staticmethod
    def _usable(value):
        return (isinstance(value, (int, float)) and not isinstance(value, bool)
                and math.isfinite(value) and abs(value) < sys.float_info.max)

    # -- the events ----------------------------------------------------------
    @initialize()
    def start(self):
        self._resync()

    @rule()
    def subscribe(self):
        self.trader._ensure_account_pnl_subscription()
        self._resync()

    @rule(value=st.one_of(_finite, _not_a_number))
    def subscribe_and_the_broker_answers_inside_the_request(self, value):
        """IB can deliver the first callback before reqPnL has returned."""
        connection = self.trader.client.ib
        answered = []

        def answer(item):
            answered.append(item)
            connection.emit(item, value)

        connection.on_request = answer
        try:
            self.trader._ensure_account_pnl_subscription()
        finally:
            connection.on_request = None
        self._resync()
        if answered and answered[-1] is self.item:
            self.receipt = float(value) if self._usable(value) else None

    @rule(value=_finite, own=st.one_of(_finite, _not_a_number),
          order=st.sampled_from(['look-alike-only', 'look-alike-then-own', 'own-then-look-alike']))
    def subscribe_and_a_look_alike_is_delivered_inside_the_request(self, value, own, order):
        """While reqPnL is still running, the broker also delivers a callback
        for an object that LOOKS like this account's total (same account, no
        model) and is not the object the request goes on to return. Only the
        returned object's own callback is a receipt, whichever came last."""
        connection = self.trader.client.ib
        answered = []

        def answer(item):
            answered.append(item)
            if order == 'own-then-look-alike':
                connection.emit(item, own)
            connection.pnlEvent.emit(PnL(account=ACCOUNT, modelCode='', dailyPnL=value))
            if order == 'look-alike-then-own':
                connection.emit(item, own)

        connection.on_request = answer
        try:
            self.trader._ensure_account_pnl_subscription()
        finally:
            connection.on_request = None
        self._resync()
        if answered and answered[-1] is self.item and order != 'look-alike-only':
            self.receipt = float(own) if self._usable(own) else None

    @precondition(lambda self: self._registered() is not None)
    @rule(value=_finite)
    def callback_with_a_number(self, value):
        self._resync()
        self.trader.client.ib.emit(self.item, value)
        self.receipt = float(value)

    @precondition(lambda self: self._registered() is not None)
    @rule(value=_not_a_number)
    def callback_without_a_number(self, value):
        self._resync()
        self.trader.client.ib.emit(self.item, value)
        self.receipt = None

    @precondition(lambda self: bool(self.retired))
    @rule(data=st.data(), value=_finite)
    def callback_for_a_subscription_that_is_no_longer_current(self, data, value):
        connection, item = data.draw(st.sampled_from(self.retired))
        connection.emit(item, value)

    @rule(kind=st.sampled_from(['another-account', 'a-model-subset', 'a-look-alike-object']), value=_finite)
    def callback_that_is_not_this_accounts_total(self, kind, value):
        receipt = PnL(account=ACCOUNT, modelCode='', dailyPnL=value)
        if kind == 'another-account':
            receipt.account = 'DU_SOMEONE_ELSE'
        elif kind == 'a-model-subset':
            receipt.modelCode = 'subset'
        self.trader.client.ib.pnlEvent.emit(receipt)

    @rule()
    def upstream_lost(self):
        self.trader._on_ib_error(SimpleNamespace(errorCode=1100, errorString='connectivity lost'))
        self._resync()

    @rule(code=st.sampled_from([1101, 1102]))
    def upstream_restored(self, code):
        self.trader._on_ib_error(SimpleNamespace(errorCode=code, errorString='connectivity restored'))
        self._resync()

    @rule(code=st.sampled_from([2103, 2105, 2157, 2104, 2106, 2158]))
    def one_data_farm_reports(self, code):
        """Routine, and not about the account: it must change nothing."""
        before = self.trader.gather_risk_inputs()
        self.trader._on_ib_error(SimpleNamespace(errorCode=code, errorString='farm status:usfarm'))
        assert self.trader.gather_risk_inputs() == before
        self._resync()

    @rule()
    def socket_drops(self):
        """The socket is gone and ib_async says so; the reconnect loop is the
        rules below."""
        self.trader.client.ib.connected = False
        self.trader._reconnecting = True
        asyncio.run(self.trader.disconnected_event())
        self._resync()

    @rule()
    def the_same_connection_comes_back(self):
        self.trader.client.ib.connected = True
        self._connected()

    @rule()
    def a_new_connection_replaces_the_old_one(self):
        self.trader.client.ib = AccountIB()
        self._connected()

    @rule()
    def the_connection_object_is_replaced_before_anything_is_told(self):
        self.trader.client.ib = AccountIB()
        self._resync()

    @rule()
    def the_operator_forces_a_reconnect(self):
        self.trader.reconnect()
        self._resync()

    def _connected(self):
        # connected_event binds the account feed BEFORE its coalescing guard;
        # holding the guard keeps the rest of service setup out of this test.
        self.trader._in_connected_event = True
        asyncio.run(self.trader.connected_event())
        self._resync()

    # -- the rule ------------------------------------------------------------
    @invariant()
    def evaluable_exactly_on_a_fresh_finite_receipt_and_then_it_is_that_value(self):
        self._resync()
        inputs = self.trader.gather_risk_inputs()
        fresh = self.item is not None and self.receipt is not None
        assert inputs.daily_pnl_evaluable is fresh, (
            f'daily PnL evaluable={inputs.daily_pnl_evaluable} (value {inputs.daily_pnl!r}); the most '
            f'recent callback on the current subscription carried {self.receipt!r}')
        if fresh:
            assert inputs.daily_pnl == self.receipt
            self.evaluable_seen += 1
        else:
            assert inputs.daily_pnl == 0.0

    @invariant()
    def an_open_is_judged_on_that_number_or_refused_for_want_of_it(self):
        inputs = self.trader.gather_risk_inputs()
        verdict = self.trader.risk_gate.evaluate(
            Signal(source_name='account-pnl-machine', action=Action.BUY, probability=1.0, risk=0.0),
            open_order_count=inputs.open_order_count, daily_pnl=inputs.daily_pnl,
            daily_pnl_evaluable=inputs.daily_pnl_evaluable, portfolio_value=inputs.portfolio_value,
            portfolio_value_evaluable=inputs.portfolio_value_evaluable, position_value=100.0)
        if self.item is None or self.receipt is None:
            assert verdict.approved is False
            assert verdict.checks['daily_loss'] == 'unevaluable:daily-pnl'
        else:
            assert verdict.approved is (self.receipt >= -MAX_DAILY_LOSS)
            assert verdict.checks['daily_loss'] == ('pass' if verdict.approved else 'fail')


AccountPnLFeed.TestCase.settings = settings(
    max_examples=150, stateful_step_count=30, deadline=None)
TestAccountPnLFeed = AccountPnLFeed.TestCase


def test_the_machine_reaches_an_evaluable_daily_pnl():
    """The rule above is only worth something if "evaluable" is reachable in
    the machine; a model that never subscribes would satisfy it for ever."""
    machine = AccountPnLFeed()
    try:
        machine.start()
        machine.subscribe()
        machine.callback_with_a_number(-25.0)
        machine.evaluable_exactly_on_a_fresh_finite_receipt_and_then_it_is_that_value()
        assert machine.evaluable_seen == 1
        assert machine.trader.gather_risk_inputs().daily_pnl == -25.0
        # ... and each kind of revocation takes it away again.
        for revoke in (machine.upstream_lost, machine.socket_drops,
                       machine.the_connection_object_is_replaced_before_anything_is_told,
                       machine.the_operator_forces_a_reconnect,
                       lambda: machine.callback_without_a_number(float('nan'))):
            machine.a_new_connection_replaces_the_old_one()
            machine.callback_with_a_number(40.0)
            assert machine.trader.gather_risk_inputs().daily_pnl_evaluable is True
            revoke()
            assert machine.trader.gather_risk_inputs().daily_pnl_evaluable is False
            machine.evaluable_exactly_on_a_fresh_finite_receipt_and_then_it_is_that_value()
    finally:
        machine.teardown()


@pytest.mark.parametrize('order, own, expected', [
    # only the look-alike was delivered: there is no receipt, whatever it carried
    ('look-alike-only', 0.0, (0.0, False)),
    # the request's own object answered too: its value is the receipt, in either order
    ('look-alike-then-own', -5_000.0, (-5_000.0, True)),
    ('own-then-look-alike', -5_000.0, (-5_000.0, True)),
    # ... and when its own answer was not a number, the look-alike does not stand in for it
    ('own-then-look-alike', float('nan'), (0.0, False)),
    ('look-alike-then-own', None, (0.0, False)),
])
def test_a_look_alike_delivered_inside_the_request_is_never_the_receipt(order, own, expected):
    """Pinned, the scripted form of the machine's rule. The look-alike carries
    +25. The account's own figure, where there is one, is a loss of 5,000 —
    five times the limit. An open judged on the look-alike's number would be
    approved: on a day already past its loss limit, or on a day whose loss was
    never read."""
    machine = AccountPnLFeed()
    try:
        machine.start()
        machine.subscribe_and_a_look_alike_is_delivered_inside_the_request(25.0, own, order)
        inputs = machine.trader.gather_risk_inputs()
        assert (inputs.daily_pnl, inputs.daily_pnl_evaluable) == expected
        machine.evaluable_exactly_on_a_fresh_finite_receipt_and_then_it_is_that_value()
        machine.an_open_is_judged_on_that_number_or_refused_for_want_of_it()
        verdict = machine.trader.risk_gate.evaluate(
            Signal(source_name='account-pnl-machine', action=Action.BUY, probability=1.0, risk=0.0),
            daily_pnl=inputs.daily_pnl, daily_pnl_evaluable=inputs.daily_pnl_evaluable,
            portfolio_value=100_000.0, position_value=100.0)
        assert verdict.approved is False
    finally:
        machine.teardown()
