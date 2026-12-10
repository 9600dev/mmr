"""What the reply to a non-stock order means, and what the operator is told.

A position-crossing order is placed as two halves: the reduction always goes
out, the opening remainder faces the gates. When the remainder is refused -
or its fate is unknown - the server says so in a reply that is still a
SUCCESS object (the reduction WAS placed): ``execution_outcome`` carries both
halves and ``error`` starts with ``PARTIAL:``.

``MMR.buy`` / ``MMR.sell`` turn that reply into a failure, and answer a lost
reply with ``UNKNOWN: ... reconcile before retrying`` under a client intent
id. ``MMR.buy_option`` / ``sell_option`` do neither (BUG-73): the operator who
asked to sell 5 contracts against 3 held is told `success`, and a timed-out
option order surfaces as a raw exception.

Replies here come from the real ``TraderServiceApi`` over the review
harness's real ``Trader`` and cross the real msgpack / restricted-unpickler
round trip before the SDK sees them.
"""
import json

import pytest

from non_stock_harness import (
    coordinated_trader, definition, option, pair, placed_orders, run, sdk_over,
)
from non_stock_harness import retire_traders  # noqa: F401  (autouse: stops every Trader a test built)
from trader import mmr_cli
from trader.messaging.clientserver import pack, unpack
from trader.messaging.trader_service_api import TraderServiceApi


@pytest.fixture(autouse=True)
def _cli_state(monkeypatch):
    monkeypatch.setattr(mmr_cli, '_json_mode', False)
    monkeypatch.setattr(mmr_cli, '_exit_code', 0)
    monkeypatch.delenv('MMR_ROLE', raising=False)
    monkeypatch.delenv('MMR_APPROVER_KEY', raising=False)


OPTION_ROW = dict(conId=200, symbol='AUDIT', secType='OPT', exchange='SMART', currency='USD', multiplier='100')


class _Service:
    """trader_service as the SDK reaches it: real API, real Trader, real wire."""

    def __init__(self, trader, rows=()):
        self.trader = trader
        self.rows = list(rows)
        self.replies: list = []
        self.sent: list = []

    def resolve_symbol(self, *args, **kwargs):
        return []

    def resolve_contract(self, contract):
        return list(self.rows)

    def place_order_simple(self, **kwargs):
        self.sent.append(kwargs)
        reply = unpack(pack(run(TraderServiceApi(self.trader).place_order_simple(**kwargs))))
        self.replies.append(reply)
        return reply


def _approval_required(tmp_path, held):
    """Opens need an approved proposal: the opening half of a flip is refused."""
    trader = coordinated_trader(tmp_path, option(), held=held, gate_enabled=True)
    trader.require_proposal_approval = True
    return trader


def _no_gate(tmp_path, held):
    """The shipped default (no approval requirement) with a gate that refuses
    the opening half: here, no risk gate object at all."""
    return coordinated_trader(tmp_path, option(), held=held, gate_enabled=False)


def _opening_half_lost(tmp_path, held):
    """The opening half is sent and no receipt comes back: its fate is unknown."""
    trader = coordinated_trader(tmp_path, option(), held=held, gate_enabled=True)
    place = trader.client.subscribe_place_order.side_effect
    calls = []

    async def second_send_is_lost(contract, order):
        calls.append(order)
        if len(calls) == 2:
            raise ConnectionError('socket closed')
        return await place(contract, order)

    trader.client.subscribe_place_order.side_effect = second_send_is_lost
    return trader


HALF_REFUSED = {
    'approval required': (_approval_required, 'REJECTED'),
    'gate refuses the opening half': (_no_gate, 'REJECTED'),
    'opening half lost': (_opening_half_lost, 'UNKNOWN'),
}
# held, the order that crosses it, and the half that reduces it
CROSSINGS = {
    'sale against a long': (3, 'sell_option', 'SELL', 5, 3.0),
    'purchase against a short': (-3, 'buy_option', 'BUY', 5, 3.0),
}


def _service(tmp_path, state, held):
    build, _ = HALF_REFUSED[state]
    return _Service(build(tmp_path, held), rows=[definition(**OPTION_ROW)])


# --------------------------------------------------------------------------
# The server's reply (true today)
# --------------------------------------------------------------------------

@pytest.mark.parametrize('state', sorted(HALF_REFUSED))
@pytest.mark.parametrize('crossing', sorted(CROSSINGS))
def test_the_server_places_the_reduction_and_says_the_opening_half_was_not_placed(state, crossing, tmp_path):
    held, method, action, quantity, reduction = CROSSINGS[crossing]
    service = _service(tmp_path, state, held)
    try:
        getattr(sdk_over(service), method)('AUDIT', '2026-12-18', 200.0, 'C', quantity, limit_price=1.0)
    except Exception:
        pass                                  # what the SDK makes of it is the next section's subject
    reply, = service.replies

    # one order at the broker: the reduction, for what is held and no more
    assert placed_orders(service.trader) == [(action, reduction, 'LMT')]
    outcome = reply.execution_outcome
    assert outcome['reduction']['status'] == 'SUBMITTED' and outcome['reduction']['quantity'] == reduction
    assert outcome['opening']['status'] == HALF_REFUSED[state][1]
    assert outcome['opening']['quantity'] == quantity - reduction
    # and the reply says so in words: it is what a failure built from it reports
    assert 'PARTIAL' in str(reply.error)
    assert outcome['opening']['status'] in str(reply.error)
    assert str(outcome['opening']['error']) in str(reply.error)


@pytest.mark.parametrize('state', sorted(HALF_REFUSED))
def test_a_typed_sale_of_the_same_option_is_reported_as_a_failure_that_names_what_was_placed(state, tmp_path):
    """`mmr sell <option> --sectype OPT` goes through MMR.sell, which converts
    the very same server reply."""
    service = _service(tmp_path, state, 3)
    sdk = sdk_over(service)
    sdk._contract_map = {'AUDIT': option()}
    told = sdk.sell('AUDIT', quantity=5, limit_price=1.0, sec_type='OPT')
    assert not told.is_success()
    assert 'PARTIAL' in str(told.error) and HALF_REFUSED[state][1] in str(told.error)
    assert told.obj['reduction']['order_ids'] == [service.trader.placed[0].order.orderId]
    assert told.obj['opening']['status'] == HALF_REFUSED[state][1]
    assert told.client_intent_id == service.sent[0]['client_intent_id']


# --------------------------------------------------------------------------
# What the option commands make of it (BUG-73)
# --------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, reason='BUG-73: an option order whose opening half was refused (or is unknown) '
                                       'is returned to the caller as a success')
@pytest.mark.parametrize('state', sorted(HALF_REFUSED))
@pytest.mark.parametrize('crossing', sorted(CROSSINGS))
def test_an_option_order_whose_opening_half_was_not_placed_is_not_a_success(state, crossing, tmp_path):
    held, method, _action, quantity, _reduction = CROSSINGS[crossing]
    service = _service(tmp_path, state, held)
    told = getattr(sdk_over(service), method)('AUDIT', '2026-12-18', 200.0, 'C', quantity, limit_price=1.0)
    assert not told.is_success()


@pytest.mark.xfail(strict=True, reason='BUG-73: `mmr options sell` prints success for an order whose opening '
                                       'half was refused')
@pytest.mark.parametrize('state', sorted(HALF_REFUSED))
def test_the_operator_is_not_told_success_for_a_half_refused_option_sale(state, capsys, tmp_path):
    service = _service(tmp_path, state, 3)
    args = mmr_cli.build_parser().parse_args(
        ['--json', 'options', 'sell', 'AUDIT', '-e', '2026-12-18', '-s', '200', '-r', 'C', '-q', '5', '--limit', '1.0'])
    mmr_cli.dispatch(sdk_over(service), args)
    said = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert said['success'] is False


class _DeadLink:
    """An order RPC whose reply never arrives."""

    def __init__(self, error, rows=()):
        self.error = error
        self.rows = list(rows)
        self.sent: list = []

    def resolve_symbol(self, *args, **kwargs):
        return []

    def resolve_contract(self, contract):
        return list(self.rows)

    def place_order_simple(self, **kwargs):
        self.sent.append(kwargs)
        raise self.error


LOST = [TimeoutError('RPC place_order_simple timed out after 30s'), ConnectionError('connection reset')]


@pytest.mark.xfail(strict=True, reason='BUG-73: option orders have no UNKNOWN answer - a lost reply leaves '
                                       'buy_option / sell_option as a raw exception')
@pytest.mark.parametrize('method', ['buy_option', 'sell_option'])
@pytest.mark.parametrize('error', LOST, ids=['timeout', 'connection'])
def test_a_lost_reply_to_an_option_order_is_answered_unknown(method, error):
    link = _DeadLink(error, rows=[definition(**OPTION_ROW)])
    told = getattr(sdk_over(link), method)('AUDIT', '2026-12-18', 200.0, 'C', 1, market=True)
    assert not told.is_success()
    assert str(told.error).startswith('UNKNOWN')


@pytest.mark.xfail(strict=True, reason='BUG-73: closing a position has no UNKNOWN answer either - a lost '
                                       'reply to `close` of an option position is a raw exception, with no '
                                       'intent id to reconcile by')
@pytest.mark.parametrize('error', LOST, ids=['timeout', 'connection'])
def test_a_lost_reply_to_the_close_of_an_option_position_is_answered_unknown(error):
    link = _DeadLink(error)
    link.list_strategy_holdings = lambda conid=None: []
    sdk = sdk_over(link)
    held = option()
    sdk._contract_by_conid = {held.conId: held}
    told = sdk.close_position('AUDIT  261218C00200000', con_id=held.conId, _pos_size=-3.0)
    assert link.sent[0]['action'] == 'BUY' and link.sent[0]['quantity'] == 3.0
    assert not told.is_success()
    assert str(told.error).startswith('UNKNOWN')


# --------------------------------------------------------------------------
# The typed path's answer to a lost reply (true today), on non-stock contracts
# --------------------------------------------------------------------------

@pytest.mark.parametrize('side', ['buy', 'sell'])
@pytest.mark.parametrize('error', LOST, ids=['timeout', 'connection'])
@pytest.mark.parametrize('cached, sec_type', [(option, 'OPT'), (pair, 'CASH')], ids=['option', 'pair'])
def test_a_lost_reply_to_a_typed_order_is_answered_unknown_under_its_intent(side, error, cached, sec_type):
    link = _DeadLink(error)
    sdk = sdk_over(link)
    contract = cached()
    sdk._contract_map = {contract.symbol: contract}

    told = getattr(sdk, side)(contract.symbol, quantity=4, market=True, sec_type=sec_type)

    sent, = link.sent
    assert sent['contract'].conId == contract.conId
    assert not told.is_success()
    assert told.exception is error
    # UNKNOWN, not refused: the order may be at the broker. The intent id is
    # the handle the operator reconciles with, and it is the one that was sent.
    assert str(told.error).startswith(f"UNKNOWN: direct order intent {sent['client_intent_id']}")
    assert 'reconcile before retrying' in str(told.error)
    assert told.client_intent_id == sent['client_intent_id'] and sent['client_intent_id']
