"""`mmr close` may only reduce. (BUG-03; the owner's decision 25 of 2026-12-13; fix unit D34)

With ``require_proposal_approval`` off, a close was handed to the server free to open. The
server reads the position again under the account order lock: a close whose position had gone
by then (its stop filled, a second close landed) went on through the opening gates and,
passing them, opened the other side - `close AIG` against a flat account left a short of 11
working - and one whose position had shrunk sent the rest as a second, opening order. With
the requirement on the handler withheld the authority already (U01).

What holds now, rule by rule of the brief:

1. ``TraderServiceApi.place_order_simple`` takes ``reduce_only``. Any truthy value withholds
   the authority to open, whatever the requirement says; it is not passed on to the Trader,
   so no intent fingerprint changes; it adds no position read before the lock.
2. Under the order lock a reduce-only request is split as every direct order is: what reduces
   the position read there is placed - the very order the same request places without the
   argument - an opening part is not sent, and when no share reduces (flat, the other side,
   an unreadable position) nothing is sent and the reply says so (``not_submitted``).
3. Without the argument everything is as it was: `sell --quantity`, `buy`, every other caller.
4. ``MMR.close_position`` sends ``reduce_only=True`` and reads the reply: all placed - as it
   came; part placed - success with a note; nothing placed - a failure that states nothing
   was sent. A trader_service that does not know the argument is answered for in the same
   way - never as UNKNOWN, and never by sending the close again without the argument.
5. With the requirement on, no order reaches the broker differently.

Rules 2, 3 and 5 at the broker, old tree against new, cell by cell:
tests/test_close_reduce_only_exit_differential.py. The six cases of
tests/test_stale_portfolio_row_at_the_broker.py that this decision changes state it through
the real CLI as well.
"""
import asyncio
import inspect
import json

import pytest

from agent_surface_harness import (AccountRpc, Holding, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr, sdk_over)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from test_direct_gate_opening_authority import (  # noqa: F401  (servers, fingerprints: fixtures)
    _at_the_broker, _direct, _hand_over, _RecordingTrader, fingerprints, servers)
from test_stale_portfolio_row_at_the_broker import AIG, FLAT_WITH_A_STALE_ROW, _observe, reported
from trader.common.reactivex import SuccessFail
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR
from trader.trading.order_split import SplitPlan
from trader.trading.trading_runtime import Trader

TRUTHY = [True, 1, 'yes', 'false', 2.5, [0]]
FALSY = [False, 0, '', None, []]


# --------------------------------------------------------------------------- 1. the handler

class _CountingTrader(_RecordingTrader):
    """``_RecordingTrader`` that also counts how often the handler asked the splitter - the
    one position read the handler makes."""

    def __init__(self, required, plan=SplitPlan(100.0, 0.0)):
        super().__init__(required, plan)
        self.looks = 0

    def split_for_order(self, contract, action, quantity):
        self.looks += 1
        return super().split_for_order(contract, action, quantity)


def _handed(trader, value, quantity=100.0):
    asyncio.run(TraderServiceApi(trader).place_order_simple(
        AIG, 'SELL', equity_amount=None, quantity=quantity, limit_price=None, market_order=True,
        **({} if value is _NOT_SENT else {'reduce_only': value})))
    return trader.handed


_NOT_SENT = object()


@pytest.mark.parametrize('value', TRUTHY, ids=repr)
@pytest.mark.parametrize('required', [False, True], ids=['requirement off', 'requirement on'])
def test_any_truthy_reduce_only_withholds_the_authority_to_open(required, value):
    """Rule 1. A wrong type can only withhold."""
    handed = _handed(_CountingTrader(required), value)
    assert [order['allow_open'] for order in handed] == [False]


@pytest.mark.parametrize('value', [_NOT_SENT] + FALSY, ids=lambda value: 'not sent' if value is _NOT_SENT else repr(value))
def test_without_the_argument_the_authority_is_what_it_was(value):
    """Rule 3, at the handler: free to open without the requirement, withheld with it."""
    assert [order['allow_open'] for order in _handed(_CountingTrader(False), value)] == [True]
    assert [order['allow_open'] for order in _handed(_CountingTrader(True), value)] == [False]


@pytest.mark.parametrize('value', [_NOT_SENT, True], ids=['not sent', 'reduce_only'])
def test_the_argument_is_not_passed_on_and_adds_no_position_read(value):
    """The Trader is handed what it always was, argument for argument, and the handler looks
    at the position exactly as often as before: never without the requirement (the split
    under the order lock decides), once with it."""
    for required, looks in ((False, 0), (True, 1)):
        trader = _CountingTrader(required)
        (order,) = _handed(trader, value)
        assert 'reduce_only' not in order
        assert sorted(order) == sorted(
            name for name in inspect.signature(Trader.place_order_simple).parameters if name != 'self')
        assert trader.looks == looks


def test_reduce_only_is_the_last_optional_argument_and_the_trader_does_not_take_it():
    parameters = inspect.signature(TraderServiceApi.place_order_simple).parameters
    assert list(parameters)[-1] == 'reduce_only' and parameters['reduce_only'].default is False
    assert 'reduce_only' not in inspect.signature(Trader.place_order_simple).parameters
    assert 'reduce_only' not in inspect.signature(Trader._place_order_simple).parameters


def test_the_early_refusal_under_the_requirement_is_the_one_it_was():
    """The requirement's own block is untouched: a request its look finds no reduction in is
    refused before the server, in the same words, with the argument and without."""
    for value in (_NOT_SENT, True):
        trader = _CountingTrader(True, plan=SplitPlan(0.0, 100.0))
        reply = asyncio.run(TraderServiceApi(trader).place_order_simple(
            AIG, 'SELL', equity_amount=None, quantity=100.0, limit_price=None, market_order=True,
            **({} if value is _NOT_SENT else {'reduce_only': value})))
        assert trader.handed == [] and not reply.is_success()
        assert reply.error.startswith('Direct order rejected: require_proposal_approval is true.')


# --------------------------------------------------------------------------- 2. the real server

UNREADABLE = 'unreadable'

# name -> (what the server reads under its lock, action, requested, the shares that reduce)
_AT_THE_LOCK = {
    'the whole close fits': (100.0, 'SELL', 100.0, 100.0),
    'the position is larger than the close': (150.0, 'SELL', 100.0, 100.0),
    'a partial close': (100.0, 'SELL', 40.0, 40.0),
    'a cover fits': (-50.0, 'BUY', 50.0, 50.0),
    'the position is smaller': (40.0, 'SELL', 100.0, 40.0),
    'a short is smaller': (-20.0, 'BUY', 50.0, 20.0),
    'the position is gone': (0.0, 'SELL', 100.0, 0.0),
    'the short is gone': (0.0, 'BUY', 50.0, 0.0),
    'the position is on the other side': (-30.0, 'SELL', 100.0, 0.0),
    'a short has turned long': (10.0, 'BUY', 50.0, 0.0),
    'the position cannot be read': (UNREADABLE, 'SELL', 100.0, 0.0),
}


def _a_server(servers, held, required):
    if held != UNREADABLE:
        return servers(held, required=required)
    server = servers(100.0, required=required)

    def positions():
        raise ConnectionError('positions unavailable')
    server.get_positions = positions
    return server


@pytest.mark.asyncio
@pytest.mark.parametrize('required', [False, True], ids=['requirement off', 'requirement on'])
@pytest.mark.parametrize('state', sorted(_AT_THE_LOCK))
async def test_a_reduce_only_request_places_what_reduces_and_nothing_else(servers, state, required):
    """Rule 2, through the real handler and Trader (journal, splitter, gate, chokepoint), in
    both configurations: nothing with an opening part is sent, and what is sent is exactly
    the reducing order the SAME request places without the argument on a server that may
    open - field for field."""
    held, action, requested, reduces = _AT_THE_LOCK[state]
    server = _a_server(servers, held, required)
    as_it_was = _a_server(servers, held, False)

    result = await _direct(server, action, requested, reduce_only=True)
    await _direct(as_it_was, action, requested)

    sent = _at_the_broker(server)
    assert all(order['exit'] is True for order in sent), f'an opening order went out: {sent}'
    assert [(order['action'], order['quantity']) for order in sent] == ([(action, reduces)] if reduces else [])
    assert sent == [order for order in _at_the_broker(as_it_was) if order['exit']]
    assert server.client.ib.cancelOrder.call_count == 0
    if not reduces:
        assert not result.is_success() and 'UNKNOWN' not in result.error
        if not required:        # (with the requirement the handler's own early refusal answers)
            assert result.not_submitted is True
            assert 'no share of this order reduces the position held now' in result.error
    elif reduces < requested:
        assert result.is_success()
        assert (result.execution_outcome['opening']['status'], result.execution_outcome['opening']['quantity']) == (
            'REJECTED', requested - reduces)
        assert result.execution_outcome['reduction']['quantity'] == reduces
    else:
        assert result.is_success() and not result.error, result.error


@pytest.mark.asyncio
async def test_without_the_argument_the_same_requests_open_as_they_did(servers):
    """Rule 3, at the broker: `sell --quantity` keeps its meaning. Without the requirement the
    rest of a crossing order, and an order nothing of which reduces, still go out as openings."""
    crossing, from_flat = servers(40.0, required=False), servers(0.0, required=False)
    await _direct(crossing, 'SELL', 100.0)
    await _direct(from_flat, 'SELL', 100.0)
    assert [(o['quantity'], o['exit']) for o in _at_the_broker(crossing)] == [(40.0, True), (60.0, False)]
    assert [(o['quantity'], o['exit']) for o in _at_the_broker(from_flat)] == [(100.0, False)]


@pytest.mark.asyncio
async def test_reduce_only_is_not_part_of_what_an_intent_is(servers, fingerprints):
    """The intent journal fingerprints the arguments of ``Trader._place_order_simple``. The
    argument is not among them: a reduce-only request is the request "may not open" - the
    same intent as that request under the requirement, sent with the argument or without -
    and a request without the argument is the intent it was (it still differs from one that
    may not open)."""
    await _direct(servers(150.0, required=True), 'SELL', 110.0, client_intent_id='the-close')
    await _direct(servers(150.0, required=True), 'SELL', 110.0, client_intent_id='the-close', reduce_only=True)
    await _direct(servers(150.0, required=False), 'SELL', 110.0, client_intent_id='the-close', reduce_only=True)
    assert len({fingerprint for _, fingerprint in fingerprints}) == 1
    await _direct(servers(150.0, required=False), 'SELL', 110.0, client_intent_id='the-close')
    assert len({fingerprint for _, fingerprint in fingerprints}) == 2


# --------------------------------------------------------------------------- 3. the SDK and the CLI

F, T = 9599491, 37018770
BOOK = (Holding('F', F, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
        Holding('T', T, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0))

NOTE = '40 of 100 were still held and are being closed; the rest was not sent: close only reduces'


def _placed(**order):
    return SuccessFail.success(obj=None)


def _part_placed(**order):
    """The server's reply when the position it read was smaller than the order."""
    reply = SuccessFail.success(obj=None)
    reply.execution_outcome = {
        'reduction': {'status': 'SUBMITTED', 'quantity': 40.0, 'order_ids': [7]},
        'opening': {'status': 'REJECTED', 'quantity': order['quantity'] - 40.0,
                    'error': 'opening exposure requires an approved proposal'}}
    reply.error = 'PARTIAL: reduction SUBMITTED; opening REJECTED: opening exposure requires an approved proposal'
    return reply


AT_THE_LOCK = ('REJECTED: intent direct:0123: Opening exposure requires an approved proposal (this request '
               'carries no authority to open): no share of this order reduces the position held now')
AT_THE_GATE = ('Direct order rejected: require_proposal_approval is true. New trades must go through propose → '
               'approve (see `mmr propose` and `mmr approve`). Orders that reduce an existing position (closes, '
               'resize trims) are exempt automatically.')
DEFERRED = 'DEFERRED: SELL 100 of conId 9599491 not placed: all held are reserved by working reductions owned elsewhere'
UNKNOWN = ('UNKNOWN: order placement did not confirm within 26s; the order MAY have been placed. Do not resend: '
           'reconcile with `mmr execution-snapshot` and `mmr reservations`')


def _refused(error, not_submitted):
    def reply(**order):
        failure = SuccessFail.fail(error=error)
        failure.not_submitted = not_submitted
        return failure
    return reply


def test_close_sends_reduce_only_and_buy_and_sell_do_not():
    """Rules 3 and 4: the argument is `close`'s alone, and it is sent only where it is set."""
    rpc = AccountRpc(BOOK)
    sdk = sdk_over(rpc)
    sdk.portfolio()
    assert sdk.close_position('F').is_success() and sdk.close_position('T', quantity=10).is_success()
    assert sdk.sell('F', quantity=100, market=True).is_success()
    assert sdk.buy('T', quantity=34, market=True).is_success()
    close_f, cover_t, sell, buy = [call.kwargs for call in rpc.made('place_order_simple')]
    assert (close_f['action'], close_f['quantity'], close_f['reduce_only']) == ('SELL', 100.0, True)
    assert (cover_t['action'], cover_t['quantity'], cover_t['reduce_only']) == ('BUY', 10.0, True)
    assert 'reduce_only' not in sell and 'reduce_only' not in buy


def test_close_all_sends_reduce_only_for_every_row():
    rpc = AccountRpc(BOOK)
    assert run_mmr(['close-all-positions', '--yes'], sdk_over(rpc)).returncode == 0
    assert [call.kwargs['reduce_only'] for call in rpc.made('place_order_simple')] == [True, True]


def test_all_of_it_placed_is_the_reply_as_it_came():
    result = sdk_over(AccountRpc(BOOK, place_order_simple=_placed)).close_position('F')
    assert result.is_success() and not result.error and result.not_submitted is False
    assert not hasattr(result, 'close_only_reduces')
    assert not [note for note in result.notes if 'close only reduces' in note]


def test_part_of_it_placed_is_a_success_that_says_so():
    result = sdk_over(AccountRpc(BOOK, place_order_simple=_part_placed)).close_position('F')
    assert result.is_success()
    assert result.notes[0] == NOTE and result.close_only_reduces == NOTE
    assert result.execution_outcome['opening']['status'] == 'REJECTED'      # the server's account is kept


@pytest.mark.parametrize(('said', 'not_submitted'), [(AT_THE_LOCK, True), (AT_THE_GATE, False)],
                         ids=['refused at the split under the lock', 'refused at the gate under the requirement'])
def test_nothing_placed_is_a_failure_that_says_nothing_was_sent(said, not_submitted):
    result = sdk_over(AccountRpc(BOOK, place_order_simple=_refused(said, not_submitted))).close_position('F')
    assert not result.is_success() and result.not_submitted is True
    assert result.error.startswith(
        'F is no longer held (or the trader could not read the position): nothing was sent')
    assert said in result.error                              # the server's own words are kept
    assert not result.error.startswith(('UNKNOWN', 'DEFERRED', 'PARTIAL'))


@pytest.mark.parametrize(('said', 'not_submitted'), [(DEFERRED, True), (UNKNOWN, False),
                                                    ('SELL quantity must be positive, got 0.0', True)],
                         ids=['deferred', 'unknown', 'structural'])
def test_any_other_refusal_is_returned_as_it_came(said, not_submitted):
    """Only "no share reduces" means the position is gone. A deferral, an unknown outcome or a
    malformed order is not reworded - and an unknown outcome is not made "nothing was sent"."""
    result = sdk_over(AccountRpc(BOOK, place_order_simple=_refused(said, not_submitted))).close_position('F')
    assert not result.is_success()
    assert result.error == said and result.not_submitted is not_submitted


def test_the_cli_prints_the_note_of_a_close_that_was_only_partly_placed():
    """`close`: in the JSON reply's existing ``notes``, and nowhere else in it."""
    result = run_mmr(['--json', 'close', 'F', '--yes'], sdk_over(AccountRpc(BOOK, place_order_simple=_part_placed)))
    reply = json.loads(result.stdout[result.stdout.index('{'):])
    assert reply['success'] is True and reply['notes'][0] == NOTE
    assert set(reply) == {'success', 'symbol', 'quantity', 'order_id', 'broker_status', 'ib_messages', 'replaced',
                          'message', 'notes'}
    for_people = run_mmr(['close', 'F', '--yes'], sdk_over(AccountRpc(BOOK, place_order_simple=_part_placed)))
    assert f'note: {NOTE}' in for_people.flat and for_people.returncode == 0


def test_close_all_prints_the_note_under_the_row_it_is_about():
    def reply(**order):
        return _part_placed(**order) if int(order['contract'].conId) == F else _placed(**order)

    result = run_mmr(['close-all-positions', '--yes'], sdk_over(AccountRpc(BOOK, place_order_simple=reply)))
    assert result.flat.count('close only reduces') == 1
    assert f'Close F: submitted note: {NOTE}' in result.flat
    assert 'Close T: submitted' in result.flat and 'NOT confirmed closed' not in result.flat
    assert result.returncode == 0


def test_close_all_names_a_row_that_was_no_longer_held_and_goes_on():
    rpc = AccountRpc(BOOK, place_order_simple=lambda **order: (
        _refused(AT_THE_LOCK, True)(**order) if int(order['contract'].conId) == F else _placed(**order)))
    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))
    assert 'Close F: failed — F is no longer held (or the trader could not read the position): nothing was sent' \
        in result.flat
    assert 'Close T: submitted' in result.flat
    assert '1 of 2 position(s) NOT confirmed closed: F.' in result.flat and result.returncode == 1


# --------------------------------------------------------------------------- a service older than the client

def _a_service_before_the_unit(placed):
    """``place_order_simple`` with the parameters it had before ``reduce_only``. Called with
    the argument it raises what Python raises when the real handler is bound - and the real
    server sends that back as a TypeError with the same sentence."""
    def place_order_simple(contract, action, equity_amount, quantity, limit_price, market_order=False,
                           stop_loss_percentage=0.0, algo_name='global', debug=False, skip_risk_gate=False,
                           approver_key='', client_intent_id='', allow_overnight=False):
        placed.append((action, quantity))
        return SuccessFail.success(obj=None)
    return place_order_simple


def test_an_older_service_is_told_apart_and_nothing_is_sent_twice():
    """The host CLI runs from the checkout and the service from the container: after a pull on
    the host and before the service is restarted EVERY `mmr close` meets this. The call fails
    when its arguments are bound - the handler is never entered - so the answer is "nothing
    was sent", with the way out; never UNKNOWN, and the close is NOT sent again without the
    argument (that is the close this decision removes)."""
    placed = []
    rpc = AccountRpc(BOOK, place_order_simple=_a_service_before_the_unit(placed))
    sdk = sdk_over(rpc)

    result = sdk.close_position('F')

    assert placed == [] and len(rpc.made('place_order_simple')) == 1, 'the close was sent again'
    assert not result.is_success() and result.not_submitted is True
    assert 'UNKNOWN' not in result.error and 'MAY have been placed' not in result.error
    assert result.error == ('close F: this trader_service does not know reduce-only close; restart it on the '
                            'current code, or use `mmr sell F --quantity 100 --market`. Nothing was sent.')
    assert isinstance(result.exception, TypeError)
    # A short is covered with a BUY: the command it names is the one that exits.
    cover = sdk.close_position('T')
    assert '`mmr buy T --quantity 34 --market`' in cover.error and cover.not_submitted is True
    # ... and that command works against the same service.
    assert sdk.sell('F', quantity=100, market=True).is_success()
    assert placed == [('SELL', 100)]


def test_the_cli_says_so_and_close_all_goes_on_to_the_next_row():
    placed = []
    rpc = AccountRpc(BOOK, place_order_simple=_a_service_before_the_unit(placed))
    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))
    assert placed == [] and len(rpc.made('place_order_simple')) == 2            # each row asked once
    assert result.flat.count('this trader_service does not know reduce-only close') == 2
    assert 'UNKNOWN' not in result.flat and result.returncode == 1
    assert '2 of 2 position(s) NOT confirmed closed' in result.flat


@pytest.mark.parametrize('ending', [
    TypeError("place_order_simple() got an unexpected keyword argument 'debug'"),
    TypeError("unsupported operand type(s) for +: 'int' and 'str'"),
    TimeoutError('RPC place_order_simple timed out after 30s'),
    RuntimeError("RPC error (Boom): unexpected keyword argument 'reduce_only'"),
], ids=['another argument', 'a TypeError inside the handler', 'no answer', 'not a TypeError'])
def test_any_other_failure_of_the_call_is_still_unknown(ending):
    """Exactly that error and no other: everything else that ends the call still means the
    order may have been placed, and is still sent once."""
    def raises(**order):
        raise ending

    rpc = AccountRpc(BOOK, place_order_simple=raises)
    result = sdk_over(rpc).close_position('F')
    assert len(rpc.made('place_order_simple')) == 1
    assert not result.is_success() and result.not_submitted is False
    assert result.error.startswith('UNKNOWN: close SELL 100 F:') and 'the order MAY have been placed' in result.error


def test_the_rule_for_the_older_service_is_the_exception_python_raises():
    def before(contract, action):
        return None

    with pytest.raises(TypeError) as raised:
        before(contract=None, action='SELL', reduce_only=True)
    assert MMR._service_does_not_know_reduce_only(raised.value)
    assert not MMR._service_does_not_know_reduce_only(TypeError('reduce_only must be a bool'))


# --------------------------------------------------------------------------- 4. the real stack

@pytest.mark.asyncio
@pytest.mark.parametrize('requirement', [False, True], ids=['requirement off', 'requirement on'])
async def test_close_of_a_position_that_has_gone_answers_never_sent_in_the_servers_real_words(tmp_path, requirement):
    """The SDK tells "no share reduces" by the sentence the server answers with. This is the
    real server - CLI-free: ``MMR.close_position`` over the real handler and Trader - in both
    configurations, so that sentence and the SDK's reading of it cannot drift apart."""
    state = dict(FLAT_WITH_A_STALE_ROW, requirement=requirement)
    seen = await _observe(tmp_path, state, [lambda mmr: mmr.close_position('AIG')])
    result = seen.replies[-1]
    assert seen.calls == [('place_order_simple', 'SELL', 11.0)] and seen.sent == [] and seen.working == []
    assert not result.is_success() and result.not_submitted is True
    assert result.error.startswith(
        'AIG is no longer held (or the trader could not read the position): nothing was sent')
    assert ('require_proposal_approval is true' if requirement else
            'no share of this order reduces the position held now') in result.error


@pytest.mark.asyncio
@pytest.mark.parametrize('requirement', [False, True], ids=['requirement off', 'requirement on'])
async def test_close_of_a_position_that_halved_answers_success_with_the_note(tmp_path, requirement):
    state = dict(FLAT_WITH_A_STALE_ROW, requirement=requirement)
    seen = await _observe(tmp_path, state, [lambda mmr: mmr.close_position('AIG')], moment=reported(AIG, '5'))
    result = seen.replies[-1]
    assert seen.sent == ['MKT SELL 5 AIG DAY for global [exit]']
    assert result.is_success()
    assert result.notes == ['5 of 11 were still held and are being closed; the rest was not sent: close only reduces']


@pytest.mark.asyncio
async def test_sell_of_the_same_states_is_what_it_was(tmp_path):
    """`sell --quantity` keeps its meaning: with the requirement off the short of the stale row
    and the rest beside a smaller position still go out as openings."""
    gone = await _observe(tmp_path / 'gone', FLAT_WITH_A_STALE_ROW,
                          [lambda mmr: mmr.portfolio(), 'sell AIG --quantity 11 --market'])
    assert gone.sent == ['MKT SELL 11 AIG DAY for global [opening]']
    halved = await _observe(tmp_path / 'halved', FLAT_WITH_A_STALE_ROW,
                            [lambda mmr: mmr.portfolio(), 'sell AIG --quantity 11 --market'],
                            moment=reported(AIG, '5'))
    assert halved.sent == ['MKT SELL 5 AIG DAY for global [exit]', 'MKT SELL 6 AIG DAY for global [opening]']
