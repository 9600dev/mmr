"""A number written onto an existing Order goes through ``set_order_number``.

ib_async 3 holds an Order's quantities and prices as ``Decimal | None``. Only
the constructor coerces: a plain ``order.totalQuantity = 60.0`` leaves a float
on a field every other reader (ib_async's own arithmetic included) expects to
be a Decimal, and a NaN, an infinity or IBKR's unset sentinel assigned that
way stays on the Order instead of becoming "unset".
``ib_compat.set_order_number`` applies the constructor's coercion.

MMR writes a number onto an existing Order in six places. No test looked at
any of them: plain assignment at each passed the whole suite, the type gate
flags three of the six, and one (the stop re-placed after a rejected
replacement) is flagged by nothing.

* The static pin: under ``trader/`` (and ``web/``, ``pycron/``) no statement
  assigns to an attribute named after one of Order's Decimal fields, and no
  ``setattr`` names one - outside ``ib_compat``. The six ``set_order_number``
  sites are listed, so a seventh is a decision somebody makes here.
* The behaviour at the three sites an order reaches the wire from: after a
  clamp, a trailing stop and a restore, what the Order holds is a Decimal
  equal to the number decided, and that number is what was sent.
"""
import ast
import asyncio
import os
import pathlib
from decimal import Decimal

import pytest
from ib_async.order import _DECIMAL_FIELDS

from ib_boundary_harness import close_trader, trader_on_real_ib
from review.test_review_order_contract import _stock

REPO = pathlib.Path(__file__).resolve().parent.parent
ORDER_NUMBER_FIELDS = frozenset(_DECIMAL_FIELDS)

# (file, enclosing function, field) of every set_order_number call, as of this writing.
WRITE_SITES = {
    ('trader/trading/executioner.py', '_coordinate_reduction', 'totalQuantity'),      # the clamp
    ('trader/trading/trading_runtime.py', '_place_expressive_order', 'trailingPercent'),
    ('trader/trading/trading_runtime.py', '_place_expressive_order', 'auxPrice'),
    ('trader/trading/trading_runtime.py', '_place_standalone_order', 'trailingPercent'),
    ('trader/trading/trading_runtime.py', '_place_standalone_order', 'auxPrice'),
    ('trader/trading/trading_runtime.py', '_restore_displaced', 'totalQuantity'),       # the re-placed stop
}

reads_source = pytest.mark.skipif('MUTANT_UNDER_TEST' in os.environ, reason='reads source text; not under mutmut')


def _sources():
    for root in ('trader', 'web', 'pycron'):
        for path in sorted((REPO / root).rglob('*.py')):
            yield str(path.relative_to(REPO)), ast.parse(path.read_text())


def _enclosing_functions(tree):
    """node -> name of the innermost function that contains it."""
    owner = {}

    def walk(node, name):
        for child in ast.iter_child_nodes(node):
            inner = child.name if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)) else name
            owner[child] = inner
            walk(child, inner)

    walk(tree, '<module>')
    return owner


@reads_source
class TestNoPlainAssignmentToAnOrdersNumbers:
    def test_the_fields_are_the_ones_ib_async_coerces(self):
        assert {'totalQuantity', 'lmtPrice', 'auxPrice', 'trailingPercent', 'trailStopPrice', 'cashQty',
                'lmtPriceOffset', 'percentOffset', 'filledQuantity'} <= ORDER_NUMBER_FIELDS

    def test_nothing_assigns_to_an_attribute_named_after_one(self):
        offenders = []
        for name, tree in _sources():
            if name == 'trader/common/ib_compat.py':
                continue
            for node in ast.walk(tree):
                targets = []
                if isinstance(node, ast.Assign):
                    targets = node.targets
                elif isinstance(node, (ast.AugAssign, ast.AnnAssign)):
                    targets = [node.target]
                for target in targets:
                    for leaf in (target.elts if isinstance(target, (ast.Tuple, ast.List)) else [target]):
                        if isinstance(leaf, ast.Attribute) and leaf.attr in ORDER_NUMBER_FIELDS:
                            offenders.append(f'{name}:{node.lineno}: {ast.unparse(leaf)} = ...')
                if (isinstance(node, ast.Call) and getattr(node.func, 'id', getattr(node.func, 'attr', '')) in
                        ('setattr', '__setattr__') and len(node.args) >= 2
                        and isinstance(node.args[1], ast.Constant) and node.args[1].value in ORDER_NUMBER_FIELDS):
                    offenders.append(f'{name}:{node.lineno}: {ast.unparse(node)}')
        assert offenders == [], (
            'a quantity or price is assigned to an order attribute directly; use '
            f'ib_compat.set_order_number(order, field, value): {offenders}')

    def test_the_write_sites_are_the_six_listed(self):
        found = set()
        for name, tree in _sources():
            owner = _enclosing_functions(tree)
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and getattr(node.func, 'id', getattr(node.func, 'attr', '')) == 'set_order_number':
                    field = node.args[1]
                    assert isinstance(field, ast.Constant) and field.value in ORDER_NUMBER_FIELDS, (
                        f'{name}:{node.lineno}: set_order_number must name the field literally')
                    found.add((name, owner[node], field.value))
        assert found == WRITE_SITES

    def test_the_helper_is_the_only_setattr_on_an_order_in_ib_compat(self):
        tree = ast.parse((REPO / 'trader/common/ib_compat.py').read_text())
        owner = _enclosing_functions(tree)
        setattrs = {owner[node] for node in ast.walk(tree)
                    if isinstance(node, ast.Call) and getattr(node.func, 'id', '') == 'setattr'}
        assert setattrs == {'set_order_number', 'new_ticker'}


# ---------------------------------------------------------------------------
# The three sites an order reaches the wire from
# ---------------------------------------------------------------------------

@pytest.fixture
def stack(tmp_path):
    made = []

    def build(**kwargs):
        trader, ib, gateway = trader_on_real_ib(tmp_path, **kwargs)
        trader.ACCEPTANCE_TIMEOUT_S = 2.0
        trader.executioner._cancel_wait_timeout = 1.0
        made.append(trader)
        return trader, ib, gateway

    yield build
    for trader in made:
        close_trader(trader)


_NUMBERS = ('totalQuantity', 'lmtPrice', 'auxPrice', 'trailingPercent')


def _watch_sends(ib, gateway, then):
    """Record what each Order HOLDS at the moment its frame is written -
    before the gateway's echo of the order can replace any field - and then
    let ``then(request)`` answer as the gateway."""
    held = {}

    def on_place(request):
        order = ib.wrapper.trades[(7, request.orderId)].order
        held[request.orderId] = {name: getattr(order, name) for name in _NUMBERS}
        then(request)

    gateway.on_place = on_place
    return held


def _is(value, number):
    return type(value) is Decimal and value == Decimal(repr(float(number)))


class TestWhatTheOrderHoldsAfterTheWrite:
    @pytest.mark.asyncio
    async def test_a_clamped_quantity(self, stack):
        trader, ib, gateway = stack(held=100)
        held = _watch_sends(ib, gateway, lambda request: gateway.accept(request.orderId, 'Submitted'))
        gateway.foreign_order(9001, _stock(), quantity=40, client_id=3, owner='orb_other')

        result = await trader.place_expressive_order(
            _stock(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='orb_x', client_intent_id='clamp-1')

        assert result.is_success(), result.error
        request, = gateway.place_requests()
        assert Decimal(request.order.totalQuantity) == 60
        assert _is(held[request.orderId]['totalQuantity'], 60.0)

    @pytest.mark.parametrize('kind, sent', [('percent', dict(trailing_percent=2.5)), ('amount', dict(aux_price=1.75))])
    @pytest.mark.asyncio
    async def test_a_standalone_trailing_stop(self, stack, kind, sent):
        trader, ib, gateway = stack(held=100)
        held = _watch_sends(ib, gateway, lambda request: gateway.accept(request.orderId, 'PreSubmitted'))

        result = await trader.place_standalone_order(_stock(), 'SELL', 100, 'TRAIL', **sent)

        assert result.is_success(), result.error
        request, = gateway.place_requests()
        order = held[request.orderId]
        if kind == 'percent':
            assert request.order.trailingPercent == 2.5 and not request.order.HasField('auxPrice')
            assert _is(order['trailingPercent'], 2.5) and order['auxPrice'] is None
        else:
            assert request.order.auxPrice == 1.75 and not request.order.HasField('trailingPercent')
            assert _is(order['auxPrice'], 1.75) and order['trailingPercent'] is None

    @pytest.mark.parametrize('kind, spec', [
        ('percent', dict(trailing_stop_percent=2.5)), ('amount', dict(trailing_stop_amount=1.75))])
    @pytest.mark.asyncio
    async def test_the_trailing_leg_of_an_opening_order(self, stack, kind, spec):
        from trader.trading.risk_gate import RiskGate, RiskLimits
        trader, ib, gateway = stack(held=0)
        trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
        held = _watch_sends(ib, gateway, lambda request: gateway.accept(request.orderId, 'Submitted'))

        result = await trader.place_expressive_order(
            _stock(), 'BUY', 10, {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'TRAILING_STOP', **spec},
            algo_name='global', client_intent_id='trail-leg')

        assert result.is_success(), result.error
        entry, leg = gateway.place_requests()
        assert (entry.order.orderType, leg.order.orderType, leg.order.action) == ('LMT', 'TRAIL', 'SELL')
        order = held[leg.orderId]
        if kind == 'percent':
            assert leg.order.trailingPercent == 2.5 and _is(order['trailingPercent'], 2.5) and order['auxPrice'] is None
        else:
            assert leg.order.auxPrice == 1.75 and _is(order['auxPrice'], 1.75) and order['trailingPercent'] is None

    @pytest.mark.asyncio
    async def test_a_stop_re_placed_at_what_remained_of_it(self, stack):
        # A stop for 100 has filled 40 (60 held, 60 of the stop working). Its
        # replacement is rejected, so the stop is put back - at 60, not 100.
        trader, ib, gateway = stack(held=100)
        loop = asyncio.get_running_loop()

        def answer(request):
            if request.order.orderType == 'TRAIL':
                loop.call_later(0.05, lambda: gateway.error(request.orderId, 321, 'Missing order exchange'))
            else:
                gateway.accept(request.orderId, 'PreSubmitted')

        held = _watch_sends(ib, gateway, answer)
        stop = await trader.place_standalone_order(_stock(), 'SELL', 100, 'STP', aux_price=8)
        assert stop.is_success(), stop.error
        stop_id = stop.obj.order.orderId
        gateway.status(stop_id, 'PreSubmitted', filled=40, remaining=60)
        gateway.position(trader.ib_account, _stock(), '60')
        gateway.on_cancel = lambda order_id: gateway.status(order_id, 'Cancelled', filled=40, remaining=60)

        result = await trader.place_standalone_order(_stock(), 'SELL', 60, 'TRAIL', trailing_percent=5)

        assert not result.is_success() and 're-placed' in result.error, result.error
        sent = gateway.place_requests()
        assert [request.order.orderType for request in sent] == ['STP', 'TRAIL', 'STP']
        assert (Decimal(sent[2].order.totalQuantity), sent[2].order.auxPrice) == (60, 8.0)
        assert _is(held[sent[2].orderId]['totalQuantity'], 60.0) and _is(held[sent[2].orderId]['auxPrice'], 8.0)
        assert [(t.order.orderType, t.order.totalQuantity) for t in ib.openTrades()] == [('STP', Decimal('60.0'))]
