"""``debug`` on the direct order path is retired: accepted on the wire, ignored with a warning.

``debug`` is a parameter of the ``place_order_simple`` RPC and of ``MMR.buy`` /
``MMR.sell``. Until 2026-12 a caller who set it got a LIMIT order moved away
from the market in the order builder ("if debug, move the buy/sell by 10%"): a
SELL limit was built at 1.1 of its limit and a BUY limit - multiplied by 0.9
TWICE - at 0.81 of it, both rounded to cents (the second half of BUG-61). The
rounding had a consequence of its own: a limit small enough had no price left
and the order was refused as malformed before anything was sent or cancelled
(a BUY limit under about 0.0062, a SELL limit under about 0.0046).

THE OWNER RETIRED THE FLAG (decision 57 of 2026-12-13: "removed from the order
path; argument accepted on the wire and ignored with a warning"). This file
held 58 tests of what ``debug`` did; it now holds what the answer says:

  1. ``TradeExecutioner.helper_create_order`` has no ``debug`` parameter and
     moves no price: a limit order is built at the limit it was given;
  2. the RPC still accepts ``debug``; when it is true the handler logs ONE
     WARNING and the order is built, classified, gated and placed exactly as
     the same request without it - the same orders at the broker, the same
     cancels, the same reply, the same audit rows, the same working set;
  3. ``MMR.buy`` / ``MMR.sell`` keep the parameter in its positional slot and
     warn when it is true. (The answer's plan also had the SDK stop SENDING
     the argument. That part is not built: the wire shape of every SDK order
     - "the eight arguments it always had" - is pinned by tests the plan does
     not name, so the SDK goes on handing the caller's value to the server,
     which ignores it.);
  4. the durable intent of a direct order is fingerprinted as it was: ``debug``
     stays a parameter of ``Trader.place_order_simple`` and
     ``Trader._place_order_simple``, carries the caller's value into the hashed
     arguments, and is read by nothing. A direct order deferred before the
     flag was retired is the same intent when it is repeated after it.

WHAT IS DIFFERENT FOR A CALLER THAT SENDS ``debug=True`` (nothing in the CLI,
the helpers or the dashboard does: the last test here reads the tree for it).
The order is the one the same request without the flag has always produced:

  * a SELL limit goes out at its limit, not ten per cent above it, and a BUY
    limit at its limit, not at 0.81 of it;
  * a limit under a cent is no longer refused for the flag. Short 40 with the
    operator's own BUY STP 40 working, BUY 40 LIMIT 0.006 with ``debug``: until
    2026-12 refused and the stop left working; now the cover is placed at
    0.006 and placing it cancels the stop to make room - as for every cover,
    and as for this one without the flag on any tree. The section "Under a
    cent" holds those rows, each beside its twin without the flag.

The exits of this change, compared with the tree before it, are in
``tests/test_debug_retired_exits.py``.

Real stack (``tests/staged_broker.py``); the assertions are on what the
broker was sent.
"""
import ast
import datetime as dt
import inspect
import logging
import re
from pathlib import Path
from types import SimpleNamespace

import pytest
from hypothesis import example, given, settings, strategies as st

from non_stock_harness import sdk_over
from staged_broker import ACCOUNT, audit, other, staged_stack
from trader.common.reactivex import SuccessFail
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import Action
from trader.sdk import MMR
from trader.trading.executioner import TradeExecutioner
from trader.trading.trading_runtime import Trader

REPOSITORY = Path(__file__).resolve().parents[1]

# The sentence both warnings carry (the RPC handler's and the SDK's).
RETIRED = 'debug is retired and ignored: the order is built at the price asked for'

# Limits under a cent. With the flag, until 2026-12: a BUY at the first five had no price
# left (0.81 of it rounds to 0.00) and was refused, at 0.0062 it was built at one cent; a
# SELL under about 0.0046 had none either (1.1 of 0.0045 rounds to 0.00).
UNDER_A_CENT = [0.005, 0.0055, 0.0056, 0.006, 0.0061, 0.0062]
SELL_UNDER_A_CENT = [0.004, 0.0045, 0.0046, 0.006]


@pytest.fixture(scope='module')
def builder(tmp_path_factory):
    """One stack for the order builder alone: it reads the trader's account and nothing else."""
    stack = staged_stack(tmp_path_factory.mktemp('debug-builder'), held=100, other_held=-40)
    yield stack
    stack.close()


def _build(stack, **overrides):
    arguments = dict(contract=audit(), action=Action.BUY,
                     latest_tick=SimpleNamespace(bid=9.98, ask=10.02, last=10.0),
                     equity_amount=None, quantity=37, limit_price=None, market_order=True,
                     stop_loss_percentage=0.0, algo_name='global')
    arguments.update(overrides)
    return stack.trader.executioner.helper_create_order(**arguments).order


def _retired_warnings(caplog):
    return [record for record in caplog.records
            if record.levelno == logging.WARNING and RETIRED in record.getMessage()]


# ---------------------------------------------------------------------------
# Rule 1: the builder has no flag and moves no price
# ---------------------------------------------------------------------------

def test_the_order_builder_takes_no_debug_argument(builder):
    """Not a parameter, by name or by position: nothing can ask the builder to move a
    price, and a caller that still tries is told by the interpreter."""
    parameters = list(inspect.signature(TradeExecutioner.helper_create_order).parameters)
    assert 'debug' not in parameters
    assert parameters[-1] == 'algo_name', 'a parameter was added after algo_name, where debug used to sit'
    with pytest.raises(TypeError, match='debug'):
        _build(builder, market_order=False, limit_price=100.0, debug=True)
    with pytest.raises(TypeError):
        builder.trader.executioner.helper_create_order(
            audit(), Action.BUY, SimpleNamespace(bid=9.98, ask=10.02, last=10.0), None, 37, 100.0, False,
            0.0, 'global', True)


@pytest.mark.parametrize('action', [Action.BUY, Action.SELL])
@pytest.mark.parametrize('limit', [100.0, 20.0, 12.0, 1234.56, 0.5, 0.01])
def test_a_limit_order_is_built_at_the_limit_it_was_given(builder, action, limit):
    """100 stays 100: not 110 (a SELL under the flag) and not 81 (a BUY under it)."""
    order = _build(builder, action=action, market_order=False, limit_price=limit)
    assert (order.orderType, float(order.lmtPrice), float(order.totalQuantity)) == ('LMT', limit, 37.0)


@settings(max_examples=600, deadline=None)
@given(cents=st.integers(min_value=1, max_value=100_000_000), action=st.sampled_from([Action.BUY, Action.SELL]),
       quantity=st.integers(min_value=1, max_value=10_000))
@example(cents=10_000, action=Action.BUY, quantity=37)
@example(cents=10_000, action=Action.SELL, quantity=37)
@example(cents=1, action=Action.BUY, quantity=1)
def test_for_every_limit_in_cents_the_price_built_is_the_limit(builder, cents, action, quantity):
    limit = cents / 100
    order = _build(builder, action=action, quantity=quantity, market_order=False, limit_price=limit)
    assert float(order.lmtPrice) == limit
    assert (order.action, float(order.totalQuantity), order.orderType, order.tif, order.account) == (
        str(action), float(quantity), 'LMT', 'DAY', ACCOUNT)


@pytest.mark.parametrize('action, limit', [(Action.BUY, limit) for limit in UNDER_A_CENT]
                         + [(Action.SELL, limit) for limit in SELL_UNDER_A_CENT])
def test_a_limit_under_a_cent_is_built_at_that_limit(builder, action, limit):
    """The limits the shading used to round to no price at all."""
    order = _build(builder, action=action, market_order=False, limit_price=limit)
    assert (order.orderType, float(order.lmtPrice)) == ('LMT', limit)


@pytest.mark.parametrize('action, shares', [(Action.BUY, 39.0), (Action.SELL, 40.0)])
def test_an_amount_at_a_limit_is_sized_at_the_quote_and_built_at_the_limit(builder, action, shares):
    """400 dollars at an ask of 10.02 are 39 shares, at a bid of 9.98 are 40; the limit is
    the one named."""
    order = _build(builder, action=action, quantity=None, equity_amount=400.0, market_order=False,
                   limit_price=10.0)
    assert (float(order.totalQuantity), order.orderType, float(order.lmtPrice)) == (shares, 'LMT', 10.0)


@pytest.mark.parametrize('action', [Action.BUY, Action.SELL])
@pytest.mark.parametrize('size', [dict(quantity=37), dict(quantity=None, equity_amount=400.0)],
                         ids=['a-quantity', 'an-amount'])
def test_a_market_order_has_no_price(builder, action, size):
    order = _build(builder, action=action, **size)
    assert order.orderType == 'MKT' and order.lmtPrice is None


# ---------------------------------------------------------------------------
# Rule 2: through the RPC, a request and the same request with the flag
# ---------------------------------------------------------------------------

def _sent(stack):
    """Every order as it crossed the IB adapter."""
    return [(s.symbol, s.action, s.quantity, s.order_type, s.limit_price, s.aux_price, s.trailing_percent,
             s.parent_id, s.transmit, s.tif, s.owner) for s in stack.broker.sent]


def _working(stack):
    """What is at the exchange: (side, quantity, type, limit, stop price, trailing percent)."""
    return [(s.action, s.quantity, s.order_type, s.limit_price, s.aux_price, s.trailing_percent)
            for s in stack.broker.working()]


def _audit_rows(stack):
    """Every row of the audit trail, without the instant it was written at and without the
    request id the server draws for a protective order placed beforehand (the direct
    request's own id is given, so it is compared)."""
    rows = stack.trader.event_store.query_since(dt.datetime(2000, 1, 1))
    return sorted(
        (str(row.event_type), row.strategy_name, row.conid, row.symbol, row.action, row.quantity, row.price,
         row.order_id, re.sub(r'protective:[0-9a-f]{32}', 'protective:<drawn>',
                              repr(sorted((row.metadata or {}).items(), key=repr))))
        for row in rows)


def _reply(result):
    trade = result.obj
    order = getattr(trade, 'order', None)
    return dict(
        success=result.is_success(), error=None if result.error is None else str(result.error),
        not_submitted=result.not_submitted, warnings=list(result.warnings),
        outcome=getattr(result, 'execution_outcome', None),
        intent=getattr(result, 'client_intent_id', None),
        order=None if order is None else (
            order.orderId, order.action, float(order.totalQuantity), order.orderType,
            None if order.lmtPrice is None else float(order.lmtPrice), order.tif, order.orderRef))


async def _outcome(folder, flag, caplog, *, contract, action, quantity=None, amount=None, limit=None,
                   held=0, other_held=0, protective=(), approval_required=False):
    """One real stack, the caller's own protective orders (if any), one direct request, and
    everything that can be seen of it afterwards. ``flag`` is ``{}`` or ``{'debug': True}``."""
    folder.mkdir()
    stack = staged_stack(folder, held=held, other_held=other_held, gate=True)
    try:
        stack.trader.require_proposal_approval = approval_required
        placed = [await stack.api.place_standalone_order(contract(), action, size, kind, **prices)
                  for kind, size, prices in protective]
        assert all(reply.is_success() for reply in placed), [reply.error for reply in placed]
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            result = await stack.api.place_order_simple(
                contract(), action, amount, quantity, limit, market_order=limit is None,
                client_intent_id='direct:the-pair', **flag)
        journal = stack.journal('direct:the-pair') or {}
        return dict(
            sent=_sent(stack), cancels=list(stack.broker.cancels), working=_working(stack),
            protective=[stack.broker.status(reply.obj.order.orderId) for reply in placed],
            reply=_reply(result), audit=_audit_rows(stack),
            journal={key: value for key, value in journal.items()
                     if key not in ('fingerprint', 'created_at', 'updated_at')},
            told=len(_retired_warnings(caplog)))
    finally:
        stack.close()


async def _pair(tmp_path, caplog, **request):
    """The request without the flag, then with it, each on a stack of its own. Returns the
    first outcome after asserting that the second is the same in everything but the one
    WARNING."""
    plain = await _outcome(tmp_path / 'plain', {}, caplog, **request)
    flagged = await _outcome(tmp_path / 'flagged', {'debug': True}, caplog, **request)
    assert plain.pop('told') == 0, 'a request without the flag is told nothing about it'
    assert flagged.pop('told') == 1, 'a request with the flag is told once that it is ignored'
    assert flagged == plain
    return plain


# The requests of the pair: every kind of direct order, as an exit and as an opening.
OWN_STOP = [('STP', 40, dict(aux_price=24.0))]
OWN_TRAIL_AND_STOP = [('TRAIL', 20, dict(trailing_percent=5.0)), ('STP', 20, dict(aux_price=24.0))]

REQUESTS = {
    'close of a long, LIMIT': dict(contract=audit, action='SELL', quantity=100, limit=12.0, held=100),
    'part of a long, LIMIT': dict(contract=audit, action='SELL', quantity=40, limit=9.5, held=100),
    'close of a long, MARKET': dict(contract=audit, action='SELL', quantity=100, held=100),
    'close of a long, an amount at MARKET': dict(contract=audit, action='SELL', amount=500.0, held=100),
    'close of a long, an amount at a LIMIT': dict(contract=audit, action='SELL', amount=500.0, limit=12.0, held=100),
    'cover of a short, LIMIT': dict(contract=other, action='BUY', quantity=40, limit=20.5, other_held=-40),
    'part of a short, LIMIT': dict(contract=other, action='BUY', quantity=15, limit=20.5, other_held=-40),
    'cover of a short, MARKET': dict(contract=other, action='BUY', quantity=40, other_held=-40),
    'cover beside the caller\'s own stop, LIMIT': dict(
        contract=other, action='BUY', quantity=40, limit=20.5, other_held=-40, protective=OWN_STOP),
    'flip of a long, LIMIT': dict(contract=audit, action='SELL', quantity=150, limit=12.0, held=100),
    'flip of a short, LIMIT': dict(contract=other, action='BUY', quantity=60, limit=20.5, other_held=-40),
    'flip of a long where an opening needs a proposal, LIMIT': dict(
        contract=audit, action='SELL', quantity=150, limit=12.0, held=100, approval_required=True),
    'close where an opening needs a proposal, LIMIT': dict(
        contract=audit, action='SELL', quantity=100, limit=12.0, held=100, approval_required=True),
    'an opening BUY, LIMIT': dict(contract=audit, action='BUY', quantity=10, limit=9.5),
    'an opening SELL, LIMIT': dict(contract=audit, action='SELL', quantity=10, limit=12.0),
    'an opening BUY, MARKET': dict(contract=audit, action='BUY', quantity=10),
    'an opening BUY, an amount at a LIMIT': dict(contract=audit, action='BUY', amount=400.0, limit=10.0),
    'an opening where one needs a proposal: refused': dict(
        contract=audit, action='BUY', quantity=10, limit=9.5, approval_required=True),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('name', sorted(REQUESTS))
async def test_a_request_with_debug_is_the_same_request_without_it_and_one_warning(tmp_path, caplog, name):
    """The same orders at the broker, the same cancels, the same reply, the same audit
    rows, the same durable intent, the same working set - and one WARNING."""
    await _pair(tmp_path, caplog, **REQUESTS[name])


@pytest.mark.asyncio
@pytest.mark.parametrize('action, limit, held, was', [
    ('SELL', 12.0, 100, 13.2),           # ten per cent up, under the flag
    ('BUY', 20.0, -40, 16.2),            # shaded twice: 0.81 of the limit
])
async def test_a_debug_exit_goes_out_at_the_limit_it_names(tmp_path, caplog, action, limit, held, was):
    """A SELL exit with a limit of 12.00 went out at 13.20 under the flag and a BUY cover
    with a limit of 20.00 at 16.20: both further from the market than was asked. Each now
    goes out at its limit."""
    contract = audit if action == 'SELL' else other
    seen = await _pair(tmp_path, caplog, contract=contract, action=action, quantity=abs(held), limit=limit,
                       held=held if action == 'SELL' else 0, other_held=held if action == 'BUY' else 0)
    assert seen['reply']['success']
    assert [(row[1], row[2], row[3], row[4]) for row in seen['sent']] == [(action, float(abs(held)), 'LMT', limit)]
    assert was != limit


@pytest.mark.asyncio
async def test_the_warning_says_what_happens_to_the_order(tmp_path, caplog):
    stack = staged_stack(tmp_path, held=100, gate=True)
    try:
        with caplog.at_level(logging.WARNING):
            result = await stack.api.place_order_simple(audit(), 'SELL', None, 100, 12.0, market_order=False,
                                                        debug=True)
        assert result.is_success(), result.error
        said, = _retired_warnings(caplog)
        assert said.levelno == logging.WARNING and 'place_order_simple' in said.getMessage()
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('falsy', [False, 0, None, ''])
async def test_a_debug_that_is_not_set_is_not_warned_about(tmp_path, caplog, falsy):
    stack = staged_stack(tmp_path, held=100, gate=True)
    try:
        with caplog.at_level(logging.WARNING):
            result = await stack.api.place_order_simple(audit(), 'SELL', None, 100, 12.0, market_order=False,
                                                        debug=falsy)
        assert result.is_success(), result.error
        assert _retired_warnings(caplog) == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# Under a cent: the orders the flag used to refuse are placed like their twins
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['an-open', 'a-cover'])
@pytest.mark.parametrize('limit', UNDER_A_CENT)
async def test_a_debug_buy_limit_under_a_cent_is_placed_at_its_limit(tmp_path, caplog, kind, limit):
    """With nothing beside it, an opening and a cover alike. Under the flag the first five
    limits were refused as malformed (no price left) and 0.0062 went out at one cent."""
    contract = other if kind == 'a-cover' else audit
    seen = await _pair(tmp_path, caplog, contract=contract, action='BUY', quantity=10, limit=limit,
                       other_held=-40 if kind == 'a-cover' else 0)
    assert seen['reply']['success'], seen['reply']['error']
    assert [(row[0], row[1], row[2], row[3], row[4]) for row in seen['sent']] == [
        (contract().symbol, 'BUY', 10.0, 'LMT', limit)]
    assert seen['cancels'] == []


@pytest.mark.asyncio
@pytest.mark.parametrize('limit', SELL_UNDER_A_CENT)
async def test_a_debug_sell_exit_under_a_cent_is_placed_at_its_limit(tmp_path, caplog, limit):
    """The SELL side of the same state: 1.1 of a limit under about 0.0046 rounded to no
    price and the exit was refused for the flag."""
    seen = await _pair(tmp_path, caplog, contract=audit, action='SELL', quantity=100, limit=limit, held=100)
    assert seen['reply']['success'], seen['reply']['error']
    assert [(row[1], row[2], row[3], row[4]) for row in seen['sent']] == [('SELL', 100.0, 'LMT', limit)]


@pytest.mark.asyncio
@pytest.mark.parametrize('quantity', [40, 15])
@pytest.mark.parametrize('limit', UNDER_A_CENT)
async def test_a_debug_cover_under_a_cent_displaces_the_callers_own_stop_like_its_twin(
        tmp_path, caplog, quantity, limit):
    """Short 40 OTHER, the operator's own BUY STP 40 at 24.00 working. A BUY LIMIT that
    covers all of the short, or 15 of it: placed at its limit, and placing a reduction
    cancels the caller's own working exits to make room - with the flag exactly as without
    it. (Under the flag, below 0.0062: refused, the stop left working.)"""
    seen = await _pair(tmp_path, caplog, contract=other, action='BUY', quantity=quantity, limit=limit,
                       other_held=-40, protective=OWN_STOP)
    assert seen['reply']['success'], seen['reply']['error']
    assert seen['cancels'] == [1] and seen['protective'] == ['Cancelled']
    assert seen['working'] == [('BUY', float(quantity), 'LMT', limit, None, None)]


@pytest.mark.asyncio
@pytest.mark.parametrize('limit', UNDER_A_CENT)
async def test_a_debug_cover_under_a_cent_displaces_a_trailing_stop_and_a_stop_like_its_twin(
        tmp_path, caplog, limit):
    seen = await _pair(tmp_path, caplog, contract=other, action='BUY', quantity=40, limit=limit,
                       other_held=-40, protective=OWN_TRAIL_AND_STOP)
    assert seen['reply']['success'], seen['reply']['error']
    assert seen['cancels'] == [1, 2] and seen['protective'] == ['Cancelled'] * 2
    assert seen['working'] == [('BUY', 40.0, 'LMT', limit, None, None)]


@pytest.mark.asyncio
@pytest.mark.parametrize('limit', UNDER_A_CENT)
async def test_a_debug_flip_under_a_cent_sends_both_halves_like_its_twin(tmp_path, caplog, limit):
    """Short 40 with the operator's own stop, BUY 60: 40 cover, 20 open a long. The stop
    is displaced by the cover; both halves go out at the limit named."""
    seen = await _pair(tmp_path, caplog, contract=other, action='BUY', quantity=60, limit=limit,
                       other_held=-40, protective=OWN_STOP)
    assert seen['reply']['success'], seen['reply']['error']
    assert seen['cancels'] == [1] and seen['protective'] == ['Cancelled']
    assert seen['working'] == [('BUY', 40.0, 'LMT', limit, None, None), ('BUY', 20.0, 'LMT', limit, None, None)]


# ---------------------------------------------------------------------------
# Rule 3: the SDK keeps the parameter where it was, and says that it does nothing
# ---------------------------------------------------------------------------

class _Server:
    """Stands where trader_service stands and keeps every order exactly as the SDK handed
    it over - the arguments it NAMED, before the endpoint's defaults fill in the rest."""

    def __init__(self):
        self.orders = []

    def place_order_simple(self, *args, **kwargs):
        self.orders.append((args, kwargs))
        return SuccessFail.success(obj=None)


def _sdk():
    server = _Server()
    mmr = sdk_over(server)
    mmr._contract_map['AUDIT'] = audit()
    return mmr, server


def _the_order(server):
    """The one order the SDK handed over, without the flag itself and without the request
    id the SDK draws for it."""
    (args, kwargs), = server.orders
    assert args == ()
    return {name: value for name, value in kwargs.items() if name not in ('debug', 'client_intent_id')}


@pytest.mark.parametrize('verb', ['buy', 'sell'])
def test_the_sdk_warns_when_debug_is_set_and_sends_the_order_it_sends_without_it(verb, caplog, monkeypatch):
    monkeypatch.delenv('MMR_APPROVER_KEY', raising=False)
    seen = {}
    for debug in (False, True):
        mmr, server = _sdk()
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            assert getattr(mmr, verb)('AUDIT', quantity=10, limit_price=12.0, debug=debug).is_success()
        seen[debug] = _the_order(server)
        assert len(_retired_warnings(caplog)) == (1 if debug else 0)
    assert seen[True] == seen[False]
    assert (seen[True]['action'], seen[True]['quantity'], seen[True]['limit_price'],
            seen[True]['market_order']) == (verb.upper(), 10, 12.0, False)


@pytest.mark.parametrize('verb', ['buy', 'sell'])
def test_debug_keeps_its_positional_slot_in_buy_and_sell(verb, caplog, monkeypatch):
    """``mmr.buy(symbol, amount, quantity, limit_price, market, stop_loss_percentage,
    debug, sec_type, ...)``: a caller that passes its arguments by position goes on naming
    the same things - the eighth is still the security type."""
    monkeypatch.delenv('MMR_APPROVER_KEY', raising=False)
    parameters = [name for name in inspect.signature(getattr(MMR, verb)).parameters if name != 'self']
    assert parameters[:8] == ['symbol', 'amount', 'quantity', 'limit_price', 'market',
                              'stop_loss_percentage', 'debug', 'sec_type']
    mmr, server = _sdk()
    with caplog.at_level(logging.WARNING):
        assert getattr(mmr, verb)('AUDIT', None, 10, 12.0, False, 0.0, True, 'STK').is_success()
    order = _the_order(server)
    assert order['contract'].secType == 'STK' and order['quantity'] == 10 and order['limit_price'] == 12.0
    assert len(_retired_warnings(caplog)) == 1


# ---------------------------------------------------------------------------
# Rule 4: the durable intent of a direct order is fingerprinted as it was
# ---------------------------------------------------------------------------

# The fingerprint of each request's durable intent, MEASURED ON THE TREE BEFORE THE FLAG WAS
# RETIRED (7986a417, through this stack: `stack.journal(id)['fingerprint']`). The checksum is
# taken over the arguments Trader._place_order_simple is bound with, defaults applied, so a
# parameter dropped from that signature - `debug`, now that nothing reads it - changes every
# one of them, and a direct exit that was deferred before the upgrade is then refused as
# "intent ID reused with a different account or payload" when it is repeated after it.
FINGERPRINTS = {
    'close, MARKET': (dict(action='SELL', quantity=100), 
                      '7d8973249f49023e494abbf14ed3d58d749ed9c47f04aa9d92eaab3d430b7039'),
    'close, LIMIT': (dict(action='SELL', quantity=100, limit=12.0), 
                     '542974b0c70768cc829de4150c627f92943f72e27a7817b105915c15837bc0f8'),
    'close, LIMIT, debug': (dict(action='SELL', quantity=100, limit=12.0, debug=True), 
                            'b1bb8f81ae066ac3e235e6fd6201f17018a3d7a1bab399bd548be82b32129847'),
    'an amount, MARKET': (dict(action='SELL', amount=500.0), 
                          'a37deb897265c57d16fdca41bf7fafb9fbde5d1436e5d57ef2fc64d2f83f951d'),
    'an opening, LIMIT': (dict(action='BUY', quantity=10, limit=9.5), 
                          '8b4a2de2149f42c6f049f1a7ae4f0fa8d036496e3cb90cea6ff11b01212a7e53'),
}


async def _fingerprint(stack, intent_id, *, action, quantity=None, amount=None, limit=None, **flag):
    result = await stack.api.place_order_simple(audit(), action, amount, quantity, limit,
                                                market_order=limit is None, client_intent_id=intent_id, **flag)
    assert result.is_success(), result.error
    return stack.journal(intent_id)['fingerprint']


@pytest.mark.asyncio
@pytest.mark.parametrize('name', sorted(FINGERPRINTS))
async def test_the_fingerprint_of_a_direct_intent_is_what_it_was_before_the_flag_was_retired(tmp_path, name):
    request, before = FINGERPRINTS[name]
    stack = staged_stack(tmp_path, held=100, gate=True)
    try:
        assert await _fingerprint(stack, 'direct:fingerprint', **request) == before
    finally:
        stack.close()


def test_debug_stays_where_it_was_in_the_two_signatures_the_fingerprint_is_taken_over():
    """Read by nothing, kept for the checksum: the same name, the same slot, the same
    default in ``Trader.place_order_simple`` and ``Trader._place_order_simple``."""
    for function in (Trader.place_order_simple, Trader._place_order_simple):
        parameters = inspect.signature(function).parameters
        names = [name for name in parameters if name != 'self']
        assert names.index('debug') == 8 and names[7] == 'algo_name' and names[9] == 'skip_risk_gate'
        assert parameters['debug'].default is False
    assert [name for name in inspect.signature(Trader._place_order_simple).parameters if name != 'self'] == [
        'contract', 'action', 'equity_amount', 'quantity', 'limit_price', 'market_order',
        'stop_loss_percentage', 'algo_name', 'debug', 'skip_risk_gate', 'approver_key', 'allow_open',
        'allow_overnight']


@pytest.mark.asyncio
@pytest.mark.parametrize('name', ['close, LIMIT', 'close, LIMIT, debug', 'close, MARKET'])
async def test_a_direct_exit_deferred_before_the_flag_was_retired_is_placed_when_it_is_repeated(tmp_path, name):
    """The journal row is written as the tree before this change wrote it - the id claimed
    under that tree's fingerprint, the attempt filed RETRYABLE with nothing reserved (what a
    DEFERRED close leaves) - and the same request is repeated under its id on this tree. It
    is the same intent: claimed again and placed, with ``debug`` and without."""
    request, before = FINGERPRINTS[name]
    stack = staged_stack(tmp_path, held=100, gate=True)
    try:
        journal = stack.trader.server_order_journal()
        assert journal.claim('direct:deferred-before', before, ACCOUNT)
        journal.finish('direct:deferred-before', 'RETRYABLE', error='DEFERRED: a working order of another owner')
        assert stack.broker.sent == []

        flag = {key: value for key, value in request.items() if key == 'debug'}
        result = await stack.api.place_order_simple(
            audit(), 'SELL', None, 100, request.get('limit'), market_order=request.get('limit') is None,
            client_intent_id='direct:deferred-before', **flag)

        assert result.is_success(), result.error
        assert [(s.action, s.quantity, s.order_type, s.limit_price) for s in stack.broker.sent] == [
            ('SELL', 100.0, 'LMT' if request.get('limit') else 'MKT', request.get('limit'))]
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# Who sets debug
# ---------------------------------------------------------------------------

# The order-entry calls that still take ``debug``:
# MMR.buy / sell -> MMR._place_order -> the RPC -> Trader.place_order_simple ->
# Trader._place_order_simple, which reads it for nothing.
# TradeExecutioner.helper_create_order no longer takes it.
_ORDER_ENTRY = {
    'buy': (MMR,), 'sell': (MMR,), '_place_order': (MMR,),
    'place_order_simple': (TraderServiceApi, Trader), '_place_order_simple': (Trader,),
}


def _debug_positions():
    """Where ``debug`` sits when it is passed by position, read from the signatures
    themselves so that a parameter added in front of it cannot make this scan read
    another argument."""
    positions = {}
    for name, owners in _ORDER_ENTRY.items():
        found = set()
        for owner in owners:
            parameters = [parameter for parameter in inspect.signature(getattr(owner, name)).parameters
                          if parameter != 'self']
            found.add(parameters.index('debug'))
        positions[name] = found
    return positions


def _debug_arguments(tree, positions):
    """Every value handed to a ``debug`` parameter of an order-entry call in one module."""
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        name = node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, 'id', None)
        if name not in positions:
            continue
        for keyword in node.keywords:
            if keyword.arg == 'debug':
                yield node.lineno, keyword.value
        for position in positions[name]:
            if len(node.args) > position:
                yield node.lineno, node.args[position]


def test_no_production_caller_turns_debug_on():
    """Every order-entry call in the tree hands on the ``debug`` it was given or the
    constant False; the day one of them says True (or wires a command-line flag to it),
    a caller is being warned about an argument it never typed, and this names the line.
    (While the flag moved a price, that line would have built a price nobody typed.)"""
    positions = _debug_positions()
    offenders, seen = [], 0
    for folder in ('trader', 'skills', 'web', 'scripts', 'pycron', 'strategies'):
        for path in sorted((REPOSITORY / folder).rglob('*.py')):
            for line, value in _debug_arguments(ast.parse(path.read_text(), filename=str(path)), positions):
                seen += 1
                handed_on = isinstance(value, ast.Name) and value.id == 'debug'
                off = isinstance(value, ast.Constant) and value.value is False
                if not (handed_on or off):
                    offenders.append(f'{path.relative_to(REPOSITORY)}:{line}: debug={ast.unparse(value)}')
    assert seen >= 7, 'the scan no longer finds the order-entry calls it is about'
    assert offenders == []


def test_nothing_on_the_order_path_reads_debug_but_the_two_warnings():
    """``debug`` is LOADED for a warning or a hand-over and for nothing else: the RPC
    handler's ``if debug:`` and its hand-over to the Trader; ``Trader.place_order_simple``'s
    hand-over to ``_place_order_simple`` (once by position, once in the hashed keywords);
    the SDK's ``if debug:`` and its hand-over to the RPC, and the hand-overs of ``buy`` /
    ``sell``. Nothing passes it to the order builder, and ``_place_order_simple`` - where
    the order is built - does not read it at all."""
    def loads(owner, name):
        source = inspect.getsource(getattr(owner, name))
        tree = ast.parse('class _:\n' + source if source.startswith('    ') else source)
        return sum(1 for node in ast.walk(tree)
                   if isinstance(node, ast.Name) and node.id == 'debug' and isinstance(node.ctx, ast.Load))

    assert loads(Trader, '_place_order_simple') == 0
    assert loads(Trader, 'place_order_simple') == 2
    assert loads(TraderServiceApi, 'place_order_simple') == 2
    assert loads(MMR, '_place_order') == 2
    assert loads(MMR, 'buy') == 1 and loads(MMR, 'sell') == 1
    assert 'debug' not in inspect.getsource(TradeExecutioner.helper_create_order).replace('`debug`', '').replace(
        'logging.debug', '')
