"""Exits in a currency pair while the position cannot be read: the differential (owner's answer of 2026-12-15).

``tests/test_pair_position_unread.py`` has the rule: an order in a currency
pair that reaches the OPENING branch of its order path while the position
read made to value it fails is refused. The first rule of the system is that
an exit is never refusable, so this file says what the change did to every
order the server classifies as an EXIT, and to every order that is in truth
one.

Seven kinds of exit in EUR.GBP - a plain close, a partial close at a limit,
a close beside the account's own working stop, a position-crossing order, a
strategy's close as `approve` sends it, the cover of a short, a protective
stop - go through the real stack (the RPC handlers, the Trader on its durable
intent branch, the splitter, the gate, reduction coordination, the
chokepoint) on both order paths, in five states of the position read and
three of the approval tier, TWICE: on this tree, and on the tree before the
change. What reached the broker is compared order by order.

"The tree before" is this tree with ``Trader.aggregate_position_value``
answering not-a-number where it now raises - the only thing the change gave
the order path. It was checked against that tree itself: this file, run on
the base tree with ``MMR_EXIT_DIFFERENTIAL_DUMP=<file>``, writes for every
cell exactly the record this tree's "before" column holds (the file imports
nothing the change added, so that it runs there; 180 of 180 cells equal).

WHAT THE COMPARISON SAYS.

  * Every order the server classified as an exit, and every cancel, is
    identical in every cell (``test_no_order_the_server_calls_an_exit_differs``).
  * Where the position READS, and in the states the answer does not cover (a
    row with no size), nothing at all differs.
  * While the read FAILS the server cannot classify anything as an exit: a
    close is an opening to it, before the change and after. Those orders -
    in truth closes - were placed and are refused. That is the cost the
    owner's answer names: "a forex close typed as a plain sell is refused
    during a failed read - new with the tier off". Nothing is cancelled for
    them: the working stop keeps working.
  * When only the valuation's read fails (the server read the position,
    split a crossing order and sent its reduction), the reduction is the
    order it was and the opening half is refused, as a stock's is.
  * A protective stop is refused while the read fails, as it was: it was
    never placed on a position nobody could read.

HARM: a close, a cover or a strategy's exit that the server knows to be one
and that does not go out, goes out smaller, or cancels a working stop it
would not have cancelled.
"""
import json
import math
import os

import pytest
from ib_async import Position

from non_stock_harness import coordinated_trader, pair, run
from non_stock_harness import retire_traders  # noqa: F401  (autouse: stops every Trader that harness built)
from trader.data.event_store import EventType
from trader.messaging.trader_service_api import TraderServiceApi

try:                                                   # absent on the tree before the change
    from trader.trading.executioner import OpeningPositionUnreadError
except ImportError:                                    # pragma: no cover - the base tree
    OpeningPositionUnreadError = None

PAIR = pair()
HELD = 50_000
STRATEGY = 'orb_eurgbp'


# ---------------------------------------------------------------------------
# The exits
# ---------------------------------------------------------------------------

async def _order(api, path, action, quantity, limit=None, owner=None):
    if path == 'direct':
        return await api.place_order_simple(PAIR, action, None, quantity, limit, limit is None, 0.0)
    spec = {'order_type': 'MARKET'} if limit is None else {'order_type': 'LIMIT', 'limit_price': limit}
    return await api.place_expressive_order(PAIR, action, quantity, spec, **({'algo_name': owner} if owner else {}))


async def _a_plain_close(api, path):
    return await _order(api, path, 'SELL', HELD)


async def _a_partial_close_at_a_limit(api, path):
    return await _order(api, path, 'SELL', 20_000, limit=0.85)


async def _a_close_beside_a_working_stop(api, path):
    return await _order(api, path, 'SELL', HELD)


async def _a_position_crossing_order(api, path):
    return await _order(api, path, 'SELL', 70_000)


async def _a_strategys_close(api, path):
    return await _order(api, path, 'SELL', HELD, owner=STRATEGY)


async def _the_cover_of_a_short(api, path):
    return await _order(api, path, 'BUY', HELD)


async def _a_protective_stop(api, path):
    return await api.place_standalone_order(PAIR, 'SELL', HELD, 'STP', aux_price=0.80)


# exit -> (signed holding, the paths it has, a stop working before it)
EXITS = {
    _a_plain_close: (HELD, ('direct', 'expressive'), False),
    _a_partial_close_at_a_limit: (HELD, ('direct', 'expressive'), False),
    _a_close_beside_a_working_stop: (HELD, ('direct', 'expressive'), True),
    _a_position_crossing_order: (HELD, ('direct', 'expressive'), False),
    _a_strategys_close: (HELD, ('expressive',), False),
    _the_cover_of_a_short: (-HELD, ('direct', 'expressive'), False),
    _a_protective_stop: (HELD, ('standalone',), False),
}


# ---------------------------------------------------------------------------
# The states of the position read, and of the approval tier
# ---------------------------------------------------------------------------

def _reads(trader):
    pass


def _the_read_fails(trader):
    def failed():
        raise ConnectionError('positions unavailable')
    trader.get_positions = failed


def _the_read_fails_and_the_orders_cannot_be_listed(trader):
    _the_read_fails(trader)

    def unlisted():
        raise ConnectionError('socket closed')
    trader.client.ib.openTrades = unlisted


def _only_the_valuations_read_fails(trader):
    trader._opening_position_read = lambda conid: (None, None)


def _a_row_with_no_size(trader):
    trader.get_positions = lambda: [Position(trader.ib_account, PAIR, None, 1.0)]


STATES = {
    'the position reads': _reads,
    'the read fails': _the_read_fails,
    'the read fails and the orders cannot be listed': _the_read_fails_and_the_orders_cannot_be_listed,
    "only the valuation's read fails": _only_the_valuations_read_fails,
    'a row with no size': _a_row_with_no_size,                       # not covered by the answer
}
FAILED = ('the read fails', 'the read fails and the orders cannot be listed')

# name -> the threshold in USD (None: the tier is off). No key is ever sent.
TIERS = {'tier off': None, 'tier on, the order under it': 10_000_000.0, 'tier on, the order above it': 1_000.0}


def _the_tree_before(trader):
    """``aggregate_position_value`` as it answered before the change: not a
    number where it now raises. On the base tree there is nothing to undo."""
    if OpeningPositionUnreadError is None:
        return
    valued = trader.aggregate_position_value

    def as_it_was(*args, **kwargs):
        try:
            return valued(*args, **kwargs)
        except OpeningPositionUnreadError:
            return math.nan

    trader.aggregate_position_value = as_it_was


# ---------------------------------------------------------------------------
# One cell
# ---------------------------------------------------------------------------

def _at_the_broker(trader):
    stamps = {event.order_id: bool(event.metadata.get('exit_class'))
              for event in trader.event_store.events if event.event_type == EventType.ORDER_SUBMITTED}
    lines = []
    for trade in trader.placed:
        order = trade.order
        line = f'{order.orderType} {order.action} {float(order.totalQuantity):g}'
        if order.orderType == 'LMT':
            line += f' limit {float(order.lmtPrice):g}'
        if order.orderType == 'STP':
            line += f' stop {float(order.auxPrice):g}'
        lines.append(f'{line} ref={order.orderRef.split("|")[0]!r} [{"exit" if stamps.get(order.orderId) else "open"}]')
    return lines


def _observe(directory, exit_order, path, state, tier, before):
    held, _paths, beside_a_stop = EXITS[exit_order]
    directory.mkdir(parents=True, exist_ok=True)
    trader = coordinated_trader(directory, PAIR, held=held, gate_enabled=True, portfolio_value=1_000_000)
    api = TraderServiceApi(trader)
    if beside_a_stop:
        stop = run(api.place_standalone_order(PAIR, 'SELL', HELD, 'STP', aux_price=0.80))
        assert stop.is_success(), stop.error
    if TIERS[tier] is not None:
        trader.approver_required_above_usd = TIERS[tier]
        trader.approver_key = 'held-by-the-approver-only'
    STATES[state](trader)
    if before:
        _the_tree_before(trader)
    reply = run(exit_order(api, path))
    return {
        'sent': _at_the_broker(trader),
        'cancels': [call.args[0].orderId for call in trader.client.ib.cancelOrder.call_args_list],
        'working': sorted(trade.order.orderId for trade in trader.placed
                          if trade.orderStatus.status not in ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive')),
        'success': bool(reply.is_success()),
    }


def _dump(record):
    target = os.environ.get('MMR_EXIT_DIFFERENTIAL_DUMP')
    if target:
        with open(target, 'a') as out:
            out.write(json.dumps(record, sort_keys=True, default=str) + '\n')


CELLS = [(exit_order, path, state, tier)
         for exit_order, (_held, paths, _stop) in EXITS.items() for path in paths
         for state in STATES for tier in TIERS]
_IDS = [f'{e.__name__.strip("_")}-{p}-{s}-{t}' for e, p, s, t in CELLS]


def _exits(observed):
    return [line for line in observed['sent'] if line.endswith('[exit]')]


def _openings(observed):
    return [line for line in observed['sent'] if line.endswith('[open]')]


def _what_the_change_does(exit_order, state, tier):
    """The whole difference the change is allowed, as a rule: which cells
    lose an OPENING order (and nothing else)."""
    if exit_order is _a_protective_stop:
        return 'nothing'                        # never asks for a valuation
    if TIERS[tier] == 1_000.0:
        return 'nothing'                        # the tier refused that opening already (no key)
    if state in FAILED:
        return 'the whole order was an opening to the server, and is refused'
    if state == "only the valuation's read fails" and exit_order is _a_position_crossing_order:
        return 'the opening half is refused'
    return 'nothing'


@pytest.mark.parametrize(('exit_order', 'path', 'state', 'tier'), CELLS, ids=_IDS)
def test_no_order_the_server_calls_an_exit_differs(tmp_path, exit_order, path, state, tier):
    now = _observe(tmp_path / 'now', exit_order, path, state, tier, before=False)
    before = _observe(tmp_path / 'before', exit_order, path, state, tier, before=True)
    _dump(dict(exit=exit_order.__name__, path=path, state=state, tier=tier, now=now, before=before))

    # The first rule, in every cell: the exits and the cancels are the same.
    assert _exits(now) == _exits(before)
    assert now['cancels'] == before['cancels']

    difference = _what_the_change_does(exit_order, state, tier)
    if difference == 'nothing':
        assert now == before
        return
    # An opening that went out and does not; nothing is sent that was not.
    prepared = 1 if EXITS[exit_order][2] else 0                      # the stop that was working beforehand
    assert now['sent'][:prepared] == before['sent'][:prepared]
    sent_before, sent_now = before['sent'][prepared:], now['sent'][prepared:]
    assert sent_now == sent_before[:len(sent_now)]
    assert set(now['working']) <= set(before['working'])
    if difference == 'the opening half is refused':
        assert len(sent_before) == 2 and sent_now == sent_before[:1]
        assert sent_now[0].endswith('[exit]') and sent_before[1].endswith('[open]')
    else:
        # Classified as an opening - whole - by the server on both trees.
        assert sent_now == [] and len(sent_before) == 1 and sent_before[0].endswith('[open]')
        assert now['success'] is False and before['success'] is True


# ---------------------------------------------------------------------------
# The cells by name
# ---------------------------------------------------------------------------

def _both(tmp_path, exit_order, path, state, tier='tier off'):
    return (_observe(tmp_path / 'before', exit_order, path, state, tier, before=True),
            _observe(tmp_path / 'now', exit_order, path, state, tier, before=False))


@pytest.mark.parametrize('path', ['direct', 'expressive'])
@pytest.mark.parametrize('state', ['the position reads', 'a row with no size'])
def test_where_the_position_reads_a_close_is_the_exit_it_was(tmp_path, path, state):
    before, now = _both(tmp_path, _a_plain_close, path, state)
    assert now == before
    assert len(now['sent']) == 1 and now['sent'][0].startswith('MKT SELL 50000 ') and now['success'] is True
    # Beside a row with no size the classifier reads a flat account: an opening, as it was.
    assert now['sent'][0].endswith('[exit]' if state == 'the position reads' else '[open]')


@pytest.mark.parametrize('path', ['direct', 'expressive'])
@pytest.mark.parametrize('state', FAILED)
def test_the_cost_the_answer_names_a_close_typed_as_a_plain_sell_during_a_failed_read(tmp_path, path, state):
    """An opening to the server on both trees ([open], never [exit]): placed
    before, refused now, and sent again once the read works it is the exit it
    always was (tests/test_pair_position_unread.py)."""
    before, now = _both(tmp_path, _a_plain_close, path, state)
    assert [line.rsplit(' ref=')[0] for line in before['sent']] == ['MKT SELL 50000'] and _exits(before) == []
    assert now['sent'] == [] and now['cancels'] == [] and now['success'] is False


@pytest.mark.parametrize('path', ['direct', 'expressive'])
@pytest.mark.parametrize('state', FAILED)
def test_the_working_stop_keeps_working_beside_the_refused_close(tmp_path, path, state):
    """Before: the SELL went out as an opening BESIDE the stop (an opening
    displaces nothing), leaving 100,000 of sells over 50,000 held. Now:
    nothing is sent, nothing is cancelled, the stop is the one order working."""
    before, now = _both(tmp_path, _a_close_beside_a_working_stop, path, state)
    assert before['cancels'] == now['cancels'] == []
    assert [line.rsplit(' ref=')[0] for line in before['sent']] == ['STP SELL 50000 stop 0.8', 'MKT SELL 50000']
    assert [line.rsplit(' ref=')[0] for line in now['sent']] == ['STP SELL 50000 stop 0.8']
    assert now['working'] == [1] and before['working'] == [1, 2]


@pytest.mark.parametrize('path', ['direct', 'expressive'])
def test_the_reduction_of_a_crossing_order_is_the_order_it_was(tmp_path, path):
    before, now = _both(tmp_path, _a_position_crossing_order, path, "only the valuation's read fails")
    assert [line.rsplit(' ref=')[0] for line in before['sent']] == ['MKT SELL 50000', 'MKT SELL 20000']
    assert now['sent'] == before['sent'][:1] and now['sent'][0].endswith('[exit]')
    assert before['sent'][1].endswith('[open]')


@pytest.mark.parametrize('state', sorted(STATES))
def test_a_protective_stop_answers_what_it_answered(tmp_path, state):
    before, now = _both(tmp_path, _a_protective_stop, 'standalone', state)
    assert now == before
    assert now['success'] is (state in ('the position reads', "only the valuation's read fails"))


def test_the_table_has_the_five_exits_the_rule_asks_for_and_every_state():
    assert {_a_plain_close, _a_partial_close_at_a_limit, _a_close_beside_a_working_stop,
            _a_position_crossing_order, _a_strategys_close} <= set(EXITS)
    assert len(CELLS) == (5 * 2 + 1 + 1) * len(STATES) * len(TIERS) == 180
    changed = [cell for cell in CELLS if _what_the_change_does(cell[0], cell[2], cell[3]) != 'nothing']
    # 11 order-path exits x 2 failed states x 2 tiers that let an opening through, + the crossing order's half.
    assert len(changed) == 11 * 2 * 2 + 2 * 2 == 48
