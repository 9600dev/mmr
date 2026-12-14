"""``set_risk_limits`` - the RPC that rewrites every live gate threshold.

Any peer that can reach :42001 may call it (through ``mmr risk`` only the
operator: since decision 13 the CLI's role gate refuses `risk` with a limit
flag to a restricted ``MMR_ROLE``; the RPC itself checks no role and no key),
and what it writes is the object the pre-trade risk gate reads on
the next order. It had no test: no file under ``tests/`` named it, and its
body was executed by none of 9,740 tests. Applying the values without
validating them, applying none of them while echoing success, and applying
them one by one so that a bad value leaves the earlier ones in force each
passed everything (gap register G26; S13-D48, S03-D03).

The NaN case is the one that has already happened here: a NaN limit converts
cleanly to float and every comparison against it is False, so the check it
belongs to answers "not breached" for ever (2026-11-14).

Driven through ``TraderServiceApi`` over the review harness - the real
``Trader``, ``RiskGate``, executioner and placement chokepoint - and through
``RPCServer._handle_request`` with a plain kwargs dict, which is how the
values arrive off the wire.
"""

import asyncio
import dataclasses
import datetime as dt
import logging
import math

from types import SimpleNamespace
from typing import Any, Dict

import msgpack
import pytest

from hypothesis import given, HealthCheck, settings, strategies as st
from review.test_review_order_contract import _stock, _trader
from trader.messaging import clientserver as cs
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.risk_gate import RiskInputs, RiskLimits


NAV = 250_000.0
STARTED = dt.datetime(2026, 12, 8, 9, 0)


@pytest.fixture
def trader():
    """A flat account, NAV 250,000, down 500 on the day, three orders already working.

    The margin preview answers 1,000 of initial margin against 250,000 of
    equity: leverage 0.004x, cushion 99.6%.
    """
    harness = _trader(held=0, portfolio_value=NAV)
    harness.startup_time = STARTED      # a refusal on the direct path is reported with it
    harness.gather_risk_inputs = lambda: RiskInputs(
        open_order_count=3, daily_pnl=-500.0, daily_pnl_evaluable=True,
        portfolio_value=NAV, portfolio_value_evaluable=True)
    harness.check_order_margin.return_value = {'initMarginAfter': 1_000.0, 'equityWithLoanAfter': NAV}
    quote = SimpleNamespace(contract=_stock(), last=10.0, close=9.9, ask=10.05, bid=9.95)
    harness.client.get_snapshot.return_value = quote
    harness.client.ib.tickers = lambda: [quote]
    yield harness
    harness.order_tracker.close(timeout=1)


def _limits(trader) -> Dict[str, Any]:
    return dataclasses.asdict(trader.risk_gate.limits)


async def _open(trader):
    """BUY 50 at about 10: 502.50 of a 250,000 account = 0.2% of NAV."""
    return await TraderServiceApi(trader).place_order_simple(
        _stock(), 'BUY', None, 50, None, True, algo_name='global')


# ----------------------------------------------------------------------------- applied, and read back

def test_valid_values_are_applied_to_the_live_limits_and_returned(trader):
    before = _limits(trader)
    reply = TraderServiceApi(trader).set_risk_limits(
        max_daily_loss=750, max_open_orders=7, max_position_size_pct=0.25)
    assert (trader.risk_gate.limits.max_daily_loss, trader.risk_gate.limits.max_open_orders,
            trader.risk_gate.limits.max_position_size_pct) == (750.0, 7, 0.25)
    # everything not named is untouched
    assert _limits(trader) == {**before, 'max_daily_loss': 750.0, 'max_open_orders': 7,
                               'max_position_size_pct': 0.25}
    # the reply is the limits as they now are, and the read endpoint agrees
    assert reply == _limits(trader) == TraderServiceApi(trader).get_risk_limits()


def test_each_value_takes_the_type_of_its_limit(trader):
    """A count stays an int and a dollar figure a float, whatever spelling arrives."""
    TraderServiceApi(trader).set_risk_limits(max_open_orders=9.0, max_signals_per_hour='40',
                                              max_daily_loss=2000, max_leverage='2.5')
    limits = trader.risk_gate.limits
    assert (limits.max_open_orders, type(limits.max_open_orders)) == (9, int)
    assert (limits.max_signals_per_hour, type(limits.max_signals_per_hour)) == (40, int)
    assert (limits.max_daily_loss, type(limits.max_daily_loss)) == (2000.0, float)
    assert (limits.max_leverage, type(limits.max_leverage)) == (2.5, float)


def test_changing_nothing_changes_nothing_and_says_nothing(trader, caplog):
    before = _limits(trader)
    with caplog.at_level(logging.WARNING):
        assert TraderServiceApi(trader).set_risk_limits() == before
    assert _limits(trader) == before
    assert 'risk limits changed' not in caplog.text


def test_a_change_is_logged_with_what_it_was_and_what_it_is(trader, caplog):
    """The WARNING is the only record of a runtime change: nothing is persisted, no event is written."""
    with caplog.at_level(logging.WARNING):
        TraderServiceApi(trader).set_risk_limits(max_daily_loss=750, max_open_orders=7)
    line, = [record.getMessage() for record in caplog.records if 'risk limits changed' in record.getMessage()]
    assert "'max_daily_loss': (1000.0, 750.0)" in line
    assert "'max_open_orders': (15, 7)" in line
    assert 'NOT persisted' in line


# ----------------------------------------------------------------------------- the gate reads what was written

# limit -> (a value at which the order below is refused, the words of that refusal,
#           the loosest value that still refuses is one side of it, the other admits)
_EFFECT = {
    # 502.50 / 250,000 = 0.201% of NAV
    'max_position_size_pct': (0.002, 'position concentration too high', 0.0021),
    # three orders are already working: the count must stay BELOW the limit
    'max_open_orders': (3, 'max open orders exceeded', 4),
    # no order submitted this hour yet
    'max_signals_per_hour': (0, 'order rate limit exceeded', 1),
    # the day stands at -500: a loss limit of 499.99 is breached, 500 is not
    'max_daily_loss': (499.99, 'daily loss limit exceeded', 500.0),
    # 1,000 / 250,000 = 0.004x
    'max_leverage': (0.0039, 'post-trade leverage', 0.004),
    # (250,000 - 1,000) / 250,000 = 99.6%
    'min_margin_cushion': (0.9961, 'margin cushion', 0.996),
}


# The account's ceiling on opening orders per hour (decision 27 (4)) bounds what the account has
# ALREADY submitted and is off at 0: no value of it refuses the first order of an empty hour, which
# is what the rows of the table are made of. It is shown to take effect through the RPC, with an
# order submitted first, in tests/test_account_order_ceiling.py
# (test_a_ceiling_set_through_the_rpc_is_the_ceiling_the_next_order_meets).
_SHOWN_WITH_A_HISTORY = {'max_opening_orders_per_hour'}


def test_the_table_covers_every_limit_the_gate_enforces_per_order():
    """Walked: a limit added to RiskLimits must be shown to take effect through the RPC."""
    per_order = {field.name for field in dataclasses.fields(RiskLimits)
                 if not field.name.startswith('max_daily_open_notional')}
    assert _SHOWN_WITH_A_HISTORY <= per_order
    assert set(_EFFECT) == per_order - _SHOWN_WITH_A_HISTORY


@pytest.mark.asyncio
@pytest.mark.parametrize('limit', sorted(_EFFECT))
async def test_a_limit_set_through_the_rpc_is_the_limit_the_next_order_meets(trader, limit):
    """Tightened: the same order is refused by THAT check. Set back one notch: it is placed."""
    tight, words, loose = _EFFECT[limit]
    api = TraderServiceApi(trader)

    api.set_risk_limits(**{limit: tight})
    refused = await _open(trader)
    assert not refused.is_success() and words in str(refused.error), refused.error
    assert trader.placed == []

    api.set_risk_limits(**{limit: loose})
    placed = await _open(trader)
    assert placed.is_success(), placed.error
    assert [(t.order.action, float(t.order.totalQuantity)) for t in trader.placed] == [('BUY', 50.0)]


@pytest.mark.asyncio
async def test_an_exit_is_placed_whatever_the_limits_are_set_to():
    """Limits bound opens. No value an RPC peer can write refuses a reduction."""
    harness = _trader(held=100, portfolio_value=NAV)
    harness.startup_time = STARTED
    harness.gather_risk_inputs = lambda: RiskInputs(
        open_order_count=3, daily_pnl=-500.0, daily_pnl_evaluable=True,
        portfolio_value=NAV, portfolio_value_evaluable=True)
    try:
        api = TraderServiceApi(harness)
        api.set_risk_limits(max_position_size_pct=0, max_open_orders=0, max_signals_per_hour=0,
                            max_daily_loss=0, max_leverage=0, min_margin_cushion=1)
        result = await api.place_order_simple(_stock(), 'SELL', None, 100, None, True)
        assert result.is_success(), result.error
        assert [(t.order.action, float(t.order.totalQuantity)) for t in harness.placed] == [('SELL', 100.0)]
    finally:
        harness.order_tracker.close(timeout=1)


# ----------------------------------------------------------------------------- refused, whole

_NONSENSE = {
    'a NaN': {'max_daily_loss': float('nan')},
    'a NaN fraction': {'max_position_size_pct': float('nan')},
    'an infinity': {'max_leverage': float('inf')},
    'minus infinity': {'max_daily_loss': float('-inf')},
    'a negative': {'max_daily_loss': -1},
    'a negative count': {'max_open_orders': -3},
    'a fraction above 1': {'max_position_size_pct': 5},
    'a cushion above 1': {'min_margin_cushion': 1.5},
    'an unknown limit': {'no_such_limit': 1},
    'a limit that is almost a name': {'max_daily_losses': 100},
    # a limit is named exactly: no other case, no padding - nothing that is not a limit is taken for one
    'a limit name in upper case': {'MAX_OPEN_ORDERS': 7},
    'a limit name after a space': {' max_open_orders': 7},
    'a limit name followed by a space': {'max_open_orders ': 7},
    'a fractional count': {'max_open_orders': 2.5},
    'a boolean': {'max_daily_loss': True},
    'a boolean count': {'max_open_orders': False},
    'text that is not a number': {'max_leverage': 'lots'},
    'the text nan': {'max_daily_loss': 'nan'},
}


@pytest.mark.parametrize('label', sorted(_NONSENSE))
@pytest.mark.parametrize('valid_first', [True, False])
def test_one_bad_value_refuses_the_whole_update(trader, label, valid_first):
    """Sent beside a valid change, before it and after it: ValueError, and NOTHING is applied."""
    before = _limits(trader)
    valid = {'max_leverage': 3.0} if 'max_leverage' not in _NONSENSE[label] else {'max_open_orders': 40}
    update = {**valid, **_NONSENSE[label]} if valid_first else {**_NONSENSE[label], **valid}
    with pytest.raises(ValueError):
        TraderServiceApi(trader).set_risk_limits(**update)
    assert _limits(trader) == before, 'a refused update must not be half applied'
    assert all(not isinstance(value, float) or math.isfinite(value) for value in _limits(trader).values())


def test_a_missing_value_is_refused_too(trader):
    before = _limits(trader)
    with pytest.raises((TypeError, ValueError)):
        TraderServiceApi(trader).set_risk_limits(max_leverage=3.0, max_daily_loss=None)
    assert _limits(trader) == before


@pytest.mark.asyncio
async def test_a_refused_update_leaves_the_gate_as_it_was(trader):
    """The NaN that would switch the concentration check off never reaches the gate."""
    api = TraderServiceApi(trader)
    api.set_risk_limits(max_position_size_pct=0.002)
    with pytest.raises(ValueError):
        api.set_risk_limits(max_daily_loss=5000, max_position_size_pct=float('nan'))
    refused = await _open(trader)
    assert 'position concentration too high' in str(refused.error)
    assert trader.placed == []


# ----------------------------------------------------------------------------- for ALL updates

_FIELDS = {field.name: field.default for field in dataclasses.fields(RiskLimits)}
_FRACTIONS = {'max_position_size_pct', 'min_margin_cushion'}


def _valid_value(name):
    if isinstance(_FIELDS[name], int):
        return st.integers(min_value=0, max_value=10_000)
    if name in _FRACTIONS:
        return st.floats(min_value=0.0, max_value=1.0, allow_nan=False)
    return st.floats(min_value=0.0, max_value=1e12, allow_nan=False)


def _invalid_value(name):
    choices = [st.just(float('nan')), st.just(float('inf')), st.just(float('-inf')), st.booleans(),
               st.floats(max_value=-1e-9, min_value=-1e12, allow_nan=False), st.just('seven')]
    if isinstance(_FIELDS[name], int):
        choices.append(st.floats(min_value=0.01, max_value=99.99).filter(lambda value: value != int(value)))
    if name in _FRACTIONS:
        choices.append(st.floats(min_value=1.0000001, max_value=1e6, allow_nan=False))
    return st.one_of(choices)


@st.composite
def _updates(draw, with_nonsense: bool):
    """An ordered kwargs dict: valid changes, and (optionally) at least one refusable entry."""
    names = draw(st.lists(st.sampled_from(sorted(_FIELDS)), unique=True, max_size=len(_FIELDS)))
    entries = [(name, draw(_valid_value(name))) for name in names]
    if with_nonsense:
        bad = draw(st.lists(st.sampled_from(sorted(_FIELDS) + ['max_everything', '']), unique=True,
                            min_size=1, max_size=3))
        entries = [(name, value) for name, value in entries if name not in bad]
        entries += [(name, draw(_invalid_value(name)) if name in _FIELDS else 1) for name in bad]
    return dict(draw(st.permutations(entries)))


@given(update=_updates(with_nonsense=False))
@settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
def test_for_all_valid_updates_exactly_the_named_limits_change(update):
    gate = SimpleNamespace(limits=RiskLimits())
    before = dataclasses.asdict(gate.limits)
    reply = TraderServiceApi(SimpleNamespace(risk_gate=gate)).set_risk_limits(**update)
    after = dataclasses.asdict(gate.limits)
    assert reply == after
    assert {name: after[name] for name in update} == {name: type(_FIELDS[name])(value)
                                                      for name, value in update.items()}
    assert {name: after[name] for name in after if name not in update} == {
        name: before[name] for name in before if name not in update}
    assert all(type(after[name]) is type(_FIELDS[name]) for name in after)


@given(update=_updates(with_nonsense=True))
@settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
def test_for_all_updates_with_a_bad_entry_nothing_changes_in_any_order(update):
    """All or nothing, for ALL mixes of valid and invalid entries in ALL orders."""
    gate = SimpleNamespace(limits=RiskLimits(max_daily_loss=1234.5, max_open_orders=6))
    before = dataclasses.asdict(gate.limits)
    with pytest.raises(ValueError):
        TraderServiceApi(SimpleNamespace(risk_gate=gate)).set_risk_limits(**update)
    assert dataclasses.asdict(gate.limits) == before


# ----------------------------------------------------------------------------- as it arrives off the wire

class _Socket:
    def __init__(self):
        self.sent = []

    async def send_multipart(self, frames):
        self.sent.append(msgpack.unpackb(frames[-1], raw=False, strict_map_key=False))


def _over_the_wire(trader, kwargs):
    server = cs.RPCServer(instance=TraderServiceApi(trader), zmq_rpc_server_port=1)
    server.socket = _Socket()
    try:
        # the request is packed and unpacked exactly as a peer's would be
        request = cs.unpack(cs.pack({'method': 'set_risk_limits', 'args': [], 'kwargs': kwargs, 'req_id': 'r'}))
        asyncio.run(server._handle_request(b'peer', request))
    finally:
        server.ctx.term()
    reply, = server.socket.sent
    return reply


def test_the_endpoint_takes_its_values_as_keyword_arguments_off_the_wire(trader):
    reply = _over_the_wire(trader, {'max_daily_loss': 750, 'max_open_orders': 7})
    assert reply['error'] is False
    assert reply['result'] == _limits(trader)
    assert (trader.risk_gate.limits.max_daily_loss, trader.risk_gate.limits.max_open_orders) == (750.0, 7)


@pytest.mark.parametrize('kwargs', [
    {'max_leverage': 3.0, 'max_daily_loss': float('nan')},
    {'max_leverage': 3.0, 'max_position_size_pct': 5},
    {'max_leverage': 3.0, 'max_open_orders': 2.5},
    {'max_leverage': 3.0, 'no_such_limit': 1},
    {'max_leverage': 3.0, 'max_daily_loss': True},
])
def test_a_bad_value_off_the_wire_is_an_error_reply_and_changes_nothing(trader, kwargs):
    before = _limits(trader)
    reply = _over_the_wire(trader, kwargs)
    assert reply['error'] is True and reply['exc_type'] == 'ValueError', reply
    assert _limits(trader) == before
